//! Convergence tests for the streaming EC balance sync.
//!
//! Unlike `ec_sync_race`, these tests are not about contention: they post
//! transactions and wait for the hosted outbox-driven job to fold the
//! deltas into the eventually-consistent sets on its own. Covered:
//! a nested hierarchy converging transitively with continuous (not
//! one-shot) sync, the first-run bootstrap folding pre-existing history
//! without replaying the outbox backlog, a restarted ledger resuming
//! from its stored checkpoint, and a full at-least-once replay (rewound
//! checkpoint) leaving balances untouched.

mod helpers;

use rand::distr::{Alphanumeric, SampleString};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

use cala_ledger::{account::*, account_set::*, tx_template::*, *};

use helpers::{await_settled, CONVERGENCE_TIMEOUT};

/// Poll the sync job's stored checkpoint until it reaches `expected`.
///
/// Runtime (non-macro) query on purpose: `job_executions` belongs to the
/// job crate, so keeping it out of the sqlx offline cache avoids coupling
/// the workspace build to a foreign table.
async fn await_checkpoint_at_least(pool: &sqlx::PgPool, expected: i64) -> anyhow::Result<i64> {
    let deadline = std::time::Instant::now() + CONVERGENCE_TIMEOUT;
    loop {
        let checkpoint = sqlx::query_scalar::<_, Option<i64>>(
            "SELECT (execution_state_json->>'sequence')::BIGINT FROM job_executions WHERE job_type = 'ec_balance_sync'",
        )
        .fetch_optional(pool)
        .await?
        .flatten();
        if let Some(sequence) = checkpoint {
            if sequence >= expected {
                return Ok(sequence);
            }
        }
        anyhow::ensure!(
            std::time::Instant::now() < deadline,
            "timed out waiting for checkpoint >= {expected}, last seen {checkpoint:?}",
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

async fn post(
    cala: &CalaLedger,
    tx_code: &str,
    journal_id: JournalId,
    sender: AccountId,
    recipient: AccountId,
    amount: Decimal,
) -> anyhow::Result<()> {
    let mut params = Params::new();
    params.insert("journal_id", journal_id.to_string());
    params.insert("sender", sender);
    params.insert("recipient", recipient);
    params.insert("amount", amount);
    cala.post_transaction(TransactionId::new(), tx_code, params)
        .await?;
    Ok(())
}

fn new_ec_set(name: &str, journal_id: JournalId) -> NewAccountSet {
    NewAccountSet::builder()
        .id(AccountSetId::new())
        .name(name)
        .journal_id(journal_id)
        .balance_rollup(BalanceRollup::EventuallyConsistent)
        .build()
        .unwrap()
}

fn new_account(name: &str) -> NewAccount {
    let code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    NewAccount::builder()
        .id(uuid::Uuid::now_v7())
        .name(format!("{name} {code}"))
        .code(code)
        .build()
        .unwrap()
}

#[tokio::test]
async fn ec_balances_converge_without_explicit_recalc() -> anyhow::Result<()> {
    // Isolated database: this test asserts convergence driven purely by the
    // hosted job, so it must be the only poller instance and must not sit
    // behind the shared database's outbox backlog.
    let pool = helpers::init_isolated_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let journal = cala.journals().create(helpers::test_journal()).await?;

    let sender = cala
        .accounts()
        .create(new_account("EC streaming sender"))
        .await?;
    let member_one = cala
        .accounts()
        .create(new_account("EC streaming member one"))
        .await?;
    let member_two = cala
        .accounts()
        .create(new_account("EC streaming member two"))
        .await?;

    let child_set = cala
        .account_sets()
        .create(new_ec_set("EC streaming child", journal.id()))
        .await?;
    let parent_set = cala
        .account_sets()
        .create(new_ec_set("EC streaming parent", journal.id()))
        .await?;

    cala.account_sets()
        .add_member(child_set.id(), member_one.id())
        .await?;
    cala.account_sets()
        .add_member(child_set.id(), member_two.id())
        .await?;
    cala.account_sets()
        .add_member(parent_set.id(), child_set.id())
        .await?;

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::simple_template_with_date_default(&tx_code))
        .await?;

    // First wave: a single post converges both the child set and,
    // transitively, the parent set — with no recalculate_* call anywhere.
    post(
        &cala,
        &tx_code,
        journal.id(),
        sender.id(),
        member_one.id(),
        dec!(7),
    )
    .await?;
    await_settled(&cala, journal.id(), child_set.id(), dec!(7)).await?;
    await_settled(&cala, journal.id(), parent_set.id(), dec!(7)).await?;

    // Second wave: the sync must keep folding new activity, not just
    // catch up once.
    post(
        &cala,
        &tx_code,
        journal.id(),
        sender.id(),
        member_two.id(),
        dec!(5),
    )
    .await?;
    post(
        &cala,
        &tx_code,
        journal.id(),
        sender.id(),
        member_one.id(),
        dec!(3),
    )
    .await?;
    await_settled(&cala, journal.id(), child_set.id(), dec!(15)).await?;
    await_settled(&cala, journal.id(), parent_set.id(), dec!(15)).await?;

    // Cross-check against the members' own (synchronously maintained)
    // balances.
    let usd: Currency = "USD".parse().unwrap();
    let sum = cala
        .balances()
        .find(journal.id(), member_one.id(), usd)
        .await?
        .settled()
        + cala
            .balances()
            .find(journal.id(), member_two.id(), usd)
            .await?
            .settled();
    assert_eq!(sum, dec!(15));

    cala.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn bootstrap_folds_history_without_replaying_outbox() -> anyhow::Result<()> {
    let pool = helpers::init_isolated_pool().await?;

    // Accrue EC history with the sync job disabled, simulating a deployment
    // that upgrades an existing ledger to the streaming sync.
    let idle = CalaLedger::init(
        CalaLedgerConfig::builder()
            .pool(pool.clone())
            .exec_migrations(false)
            .exec_ec_sync(false)
            .build()?,
    )
    .await?;

    let journal = idle.journals().create(helpers::test_journal()).await?;
    let sender = idle
        .accounts()
        .create(new_account("EC bootstrap sender"))
        .await?;
    let member = idle
        .accounts()
        .create(new_account("EC bootstrap member"))
        .await?;
    let set = idle
        .account_sets()
        .create(new_ec_set("EC bootstrap set", journal.id()))
        .await?;
    idle.account_sets()
        .add_member(set.id(), member.id())
        .await?;
    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    idle.tx_templates()
        .create(helpers::simple_template_with_date_default(&tx_code))
        .await?;
    post(
        &idle,
        &tx_code,
        journal.id(),
        sender.id(),
        member.id(),
        dec!(7),
    )
    .await?;
    post(
        &idle,
        &tx_code,
        journal.id(),
        sender.id(),
        member.id(),
        dec!(3),
    )
    .await?;
    idle.shutdown().await?;

    let head = sqlx::query_scalar::<_, i64>(
        "SELECT COALESCE(MAX(sequence), 0) FROM cala_persistent_outbox_events",
    )
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(head > 0, "history must have produced outbox events");

    // A fresh ledger with the sync enabled has no checkpoint: its first run
    // must fold the history via the watermark catch-up and start streaming
    // from the captured head instead of replaying `head` events.
    let cala = CalaLedger::init(
        CalaLedgerConfig::builder()
            .pool(pool.clone())
            .exec_migrations(false)
            .build()?,
    )
    .await?;
    await_settled(&cala, journal.id(), set.id(), dec!(10)).await?;
    // The checkpoint seeds at the captured head rather than crawling up
    // from zero. It may land slightly past `head`: the catch-up fold's own
    // `BalanceUpdated` outbox events are published after the head was
    // captured, and the stream consumes them as no-ops.
    let checkpoint = await_checkpoint_at_least(&pool, head).await?;

    // The bootstrap must hand over to a live stream, not a one-shot fold.
    post(
        &cala,
        &tx_code,
        journal.id(),
        sender.id(),
        member.id(),
        dec!(5),
    )
    .await?;
    await_settled(&cala, journal.id(), set.id(), dec!(15)).await?;
    await_checkpoint_at_least(&pool, checkpoint + 1).await?;

    cala.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn sync_resumes_from_checkpoint_after_restart() -> anyhow::Result<()> {
    let pool = helpers::init_isolated_pool().await?;

    let first = CalaLedger::init(
        CalaLedgerConfig::builder()
            .pool(pool.clone())
            .exec_migrations(false)
            .build()?,
    )
    .await?;

    let journal = first.journals().create(helpers::test_journal()).await?;
    let sender = first
        .accounts()
        .create(new_account("EC resume sender"))
        .await?;
    let member = first
        .accounts()
        .create(new_account("EC resume member"))
        .await?;
    let set = first
        .account_sets()
        .create(new_ec_set("EC resume set", journal.id()))
        .await?;
    first
        .account_sets()
        .add_member(set.id(), member.id())
        .await?;
    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    first
        .tx_templates()
        .create(helpers::simple_template_with_date_default(&tx_code))
        .await?;

    post(
        &first,
        &tx_code,
        journal.id(),
        sender.id(),
        member.id(),
        dec!(7),
    )
    .await?;
    await_settled(&first, journal.id(), set.id(), dec!(7)).await?;
    let checkpoint = await_checkpoint_at_least(&pool, 1).await?;
    first.shutdown().await?;

    // Events accrue while no sync job is running.
    let idle = CalaLedger::init(
        CalaLedgerConfig::builder()
            .pool(pool.clone())
            .exec_migrations(false)
            .exec_ec_sync(false)
            .build()?,
    )
    .await?;
    post(
        &idle,
        &tx_code,
        journal.id(),
        sender.id(),
        member.id(),
        dec!(5),
    )
    .await?;
    idle.shutdown().await?;

    // A restarted ledger picks up the stored checkpoint (no re-bootstrap)
    // and folds the events it missed while down.
    let second = CalaLedger::init(
        CalaLedgerConfig::builder()
            .pool(pool.clone())
            .exec_migrations(false)
            .build()?,
    )
    .await?;
    await_settled(&second, journal.id(), set.id(), dec!(12)).await?;
    await_checkpoint_at_least(&pool, checkpoint + 1).await?;

    second.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn replay_after_checkpoint_rewind_is_idempotent() -> anyhow::Result<()> {
    let pool = helpers::init_isolated_pool().await?;

    let first = CalaLedger::init(
        CalaLedgerConfig::builder()
            .pool(pool.clone())
            .exec_migrations(false)
            .build()?,
    )
    .await?;

    let journal = first.journals().create(helpers::test_journal()).await?;
    let sender = first
        .accounts()
        .create(new_account("EC replay sender"))
        .await?;
    let member = first
        .accounts()
        .create(new_account("EC replay member"))
        .await?;
    let set = first
        .account_sets()
        .create(new_ec_set("EC replay set", journal.id()))
        .await?;
    first
        .account_sets()
        .add_member(set.id(), member.id())
        .await?;
    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    first
        .tx_templates()
        .create(helpers::simple_template_with_date_default(&tx_code))
        .await?;

    post(
        &first,
        &tx_code,
        journal.id(),
        sender.id(),
        member.id(),
        dec!(7),
    )
    .await?;
    post(
        &first,
        &tx_code,
        journal.id(),
        sender.id(),
        member.id(),
        dec!(3),
    )
    .await?;
    await_settled(&first, journal.id(), set.id(), dec!(10)).await?;

    // Drain the stream fully before snapshotting, so the replay below
    // covers every event the first run already folded.
    let head = sqlx::query_scalar::<_, i64>(
        "SELECT COALESCE(MAX(sequence), 0) FROM cala_persistent_outbox_events",
    )
    .fetch_one(&pool)
    .await?;
    await_checkpoint_at_least(&pool, head).await?;
    let usd: cala_ledger::Currency = "USD".parse().unwrap();
    let before = first.balances().find(journal.id(), set.id(), usd).await?;
    first.shutdown().await?;

    // Rewind the checkpoint to zero, simulating the worst-case
    // at-least-once redelivery: the next run re-streams the entire
    // outbox history.
    sqlx::query(
        r#"UPDATE job_executions SET execution_state_json = '{"sequence": 0}' WHERE job_type = 'ec_balance_sync'"#,
    )
    .execute(&pool)
    .await?;

    let second = CalaLedger::init(
        CalaLedgerConfig::builder()
            .pool(pool.clone())
            .exec_migrations(false)
            .build()?,
    )
    .await?;
    // The replayed folds are watermark-based no-ops; once the checkpoint
    // catches back up, the balance must be byte-for-byte what it was.
    await_checkpoint_at_least(&pool, head).await?;
    let after = second.balances().find(journal.id(), set.id(), usd).await?;
    assert_eq!(before.settled(), after.settled());
    assert_eq!(
        before.details.version, after.details.version,
        "replay must not create new balance snapshots"
    );

    second.shutdown().await?;
    Ok(())
}
