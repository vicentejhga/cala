//! Convergence test for the streaming EC balance sync.
//!
//! Unlike `ec_recalc_race`, this test never calls `recalculate_balances_*`:
//! it posts transactions and waits for the hosted outbox-driven job to fold
//! the deltas into the eventually-consistent sets on its own. It covers a
//! nested hierarchy (EC parent set containing an EC child set) to verify
//! that the transitive member mapping converges every ancestor, and posts
//! a second wave to verify the sync is continuous rather than one-shot.

mod helpers;

use rand::distr::{Alphanumeric, SampleString};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

use cala_ledger::{account::*, account_set::*, balance::error::BalanceError, tx_template::*, *};

const CONVERGENCE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

async fn await_settled(
    cala: &CalaLedger,
    journal_id: JournalId,
    account_id: impl Into<AccountId> + std::fmt::Debug + Copy,
    expected: Decimal,
) -> anyhow::Result<()> {
    let usd: Currency = "USD".parse().unwrap();
    let deadline = std::time::Instant::now() + CONVERGENCE_TIMEOUT;
    loop {
        let settled = match cala.balances().find(journal_id, account_id, usd).await {
            Ok(balance) => balance.settled(),
            Err(BalanceError::NotFound(..)) => Decimal::ZERO,
            Err(e) => return Err(e.into()),
        };
        if settled == expected {
            return Ok(());
        }
        anyhow::ensure!(
            std::time::Instant::now() < deadline,
            "timed out waiting for {account_id:?} to converge: got {settled}, expected {expected}",
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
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
        .create(
            NewAccountSet::builder()
                .id(AccountSetId::new())
                .name("EC streaming child")
                .journal_id(journal.id())
                .balance_rollup(BalanceRollup::EventuallyConsistent)
                .build()
                .unwrap(),
        )
        .await?;
    let parent_set = cala
        .account_sets()
        .create(
            NewAccountSet::builder()
                .id(AccountSetId::new())
                .name("EC streaming parent")
                .journal_id(journal.id())
                .balance_rollup(BalanceRollup::EventuallyConsistent)
                .build()
                .unwrap(),
        )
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

    let post = |recipient: AccountId, amount: Decimal| {
        let cala = cala.clone();
        let tx_code = tx_code.clone();
        let journal_id = journal.id();
        let sender_id = sender.id();
        async move {
            let mut params = Params::new();
            params.insert("journal_id", journal_id.to_string());
            params.insert("sender", sender_id);
            params.insert("recipient", recipient);
            params.insert("amount", amount);
            cala.post_transaction(TransactionId::new(), &tx_code, params)
                .await
        }
    };

    // First wave: a single post converges both the child set and,
    // transitively, the parent set — with no recalculate_* call anywhere.
    post(member_one.id(), dec!(7)).await?;
    await_settled(&cala, journal.id(), child_set.id(), dec!(7)).await?;
    await_settled(&cala, journal.id(), parent_set.id(), dec!(7)).await?;

    // Second wave: the sync must keep folding new activity, not just
    // catch up once.
    post(member_two.id(), dec!(5)).await?;
    post(member_one.id(), dec!(3)).await?;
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
