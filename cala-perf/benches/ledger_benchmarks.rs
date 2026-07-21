use criterion::{criterion_group, criterion_main, Criterion};
use tokio::runtime::{Builder, Runtime};

use std::hint::black_box;

use cala_ledger::{balance::error::BalanceError, AccountSetId, CalaLedger, Currency, JournalId};
use rust_decimal::Decimal;

use cala_perf::{
    attach_velocity_to_account, init_accounts, init_accounts_with_account_sets_depth, init_cala,
    init_isolated_cala, init_journal,
    templates::{multi_layer_template, simple_transfer},
};

/// Poll until the EC set's settled USD balance equals `expected`.
///
/// Equality (not `>=`) is an exact oracle here: the benchmarks post
/// single-threaded, so the members' synchronously maintained balances
/// are stable while we wait and overshoot would mean double-counting.
async fn await_ec_settled(
    cala: &CalaLedger,
    journal_id: JournalId,
    account_set_id: AccountSetId,
    expected: Decimal,
) {
    const DEADLINE: std::time::Duration = std::time::Duration::from_secs(30);
    let usd: Currency = "USD".parse().unwrap();
    let started = std::time::Instant::now();
    loop {
        match cala.balances().find(journal_id, account_set_id, usd).await {
            Ok(balance) if balance.settled() == expected => return,
            Ok(_) => {}
            Err(BalanceError::NotFound(..)) => {}
            Err(e) => panic!("await_ec_settled: {e}"),
        }
        if started.elapsed() > DEADLINE {
            panic!("await_ec_settled: set {account_set_id} did not reach {expected} within {DEADLINE:?}");
        }
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
}

/// Read the member accounts' (synchronously maintained) settled USD
/// balances and wait until both EC sets have folded up to them.
async fn await_ec_sets_converged(
    cala: &CalaLedger,
    journal_id: JournalId,
    sender_id: cala_ledger::AccountId,
    recipient_id: cala_ledger::AccountId,
    sender_set_id: AccountSetId,
    recipient_set_id: AccountSetId,
) {
    let usd: Currency = "USD".parse().unwrap();
    let sender_settled = cala
        .balances()
        .find(journal_id, sender_id, usd)
        .await
        .unwrap()
        .settled();
    let recipient_settled = cala
        .balances()
        .find(journal_id, recipient_id, usd)
        .await
        .unwrap()
        .settled();
    await_ec_settled(cala, journal_id, sender_set_id, sender_settled).await;
    await_ec_settled(cala, journal_id, recipient_set_id, recipient_settled).await;
}

fn create_single_worker_runtime() -> Runtime {
    Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap()
}

/// Shut the ledger down and drop it *inside* the runtime.
///
/// `CalaLedger` hosts the background job poller, whose `Drop` spawns a
/// shutdown task and therefore panics when the ledger is dropped on the
/// benchmark's main thread, outside any Tokio context. Shutting down
/// explicitly also releases the unique EC sync job claim right away
/// instead of leaving it orphaned until the poller's lost-job interval.
fn teardown(rt: &Runtime, cala: CalaLedger) {
    rt.block_on(async move {
        cala.shutdown().await.unwrap();
        drop(cala);
    });
}

fn post_simple_transaction(c: &mut Criterion) {
    let rt = create_single_worker_runtime();

    let (cala, journal, sender, recipient) = rt.block_on(async {
        let cala = init_cala().await.unwrap();
        simple_transfer::init(&cala).await.unwrap();
        let journal = init_journal(&cala, false).await.unwrap();
        let (sender, recipient) = init_accounts(&cala, false).await.unwrap();
        (cala, journal, sender, recipient)
    });

    c.bench_function("1. post_simple_transaction", |b| {
        b.to_async(&rt).iter(|| async {
            simple_transfer::execute(
                black_box(&cala),
                black_box(journal.id()),
                black_box(sender.id()),
                black_box(recipient.id()),
            )
            .await
            .unwrap()
        })
    });

    teardown(&rt, cala);
}

fn post_multi_layer_transaction(c: &mut Criterion) {
    let rt = create_single_worker_runtime();

    let (cala, journal, sender, recipient) = rt.block_on(async {
        let cala = init_cala().await.unwrap();
        multi_layer_template::init(&cala).await.unwrap();
        let journal = init_journal(&cala, false).await.unwrap();
        let (sender, recipient) = init_accounts(&cala, false).await.unwrap();
        (cala, journal, sender, recipient)
    });

    c.bench_function("2. post_multi_layer_transaction", |b| {
        b.to_async(&rt).iter(|| async {
            multi_layer_template::execute(
                black_box(&cala),
                black_box(journal.id()),
                black_box(sender.id()),
                black_box(recipient.id()),
            )
            .await
            .unwrap()
        })
    });

    teardown(&rt, cala);
}

fn post_simple_transaction_with_effective_balances(c: &mut Criterion) {
    let rt = create_single_worker_runtime();

    let (cala, journal, sender, recipient) = rt.block_on(async {
        let cala = init_cala().await.unwrap();
        simple_transfer::init(&cala).await.unwrap();
        let journal = init_journal(&cala, true).await.unwrap();
        let (sender, recipient) = init_accounts(&cala, false).await.unwrap();
        (cala, journal, sender, recipient)
    });

    c.bench_function("3. post_simple_transaction_with_effective_balances", |b| {
        b.to_async(&rt).iter(|| async {
            simple_transfer::execute(
                black_box(&cala),
                black_box(journal.id()),
                black_box(sender.id()),
                black_box(recipient.id()),
            )
            .await
            .unwrap()
        })
    });

    teardown(&rt, cala);
}

fn post_simple_transaction_with_velocity(c: &mut Criterion) {
    let rt = create_single_worker_runtime();

    let (cala, journal, sender, recipient) = rt.block_on(async {
        let cala = init_cala().await.unwrap();
        simple_transfer::init(&cala).await.unwrap();
        let journal = init_journal(&cala, false).await.unwrap();
        let (sender, recipient) = init_accounts(&cala, true).await.unwrap();
        attach_velocity_to_account(&cala, sender.id(), 100_000_000)
            .await
            .unwrap();
        (cala, journal, sender, recipient)
    });

    c.bench_function("4. post_simple_transaction_with_velocity", |b| {
        b.to_async(&rt).iter(|| async {
            simple_transfer::execute(
                black_box(&cala),
                black_box(journal.id()),
                black_box(sender.id()),
                black_box(recipient.id()),
            )
            .await
            .unwrap()
        })
    });

    teardown(&rt, cala);
}

fn post_simple_transaction_with_skipped_velocity(c: &mut Criterion) {
    let rt = create_single_worker_runtime();

    let (cala, journal, sender, recipient) = rt.block_on(async {
        let cala = init_cala().await.unwrap();
        simple_transfer::init(&cala).await.unwrap();
        let journal = init_journal(&cala, false).await.unwrap();
        let (sender, recipient) = init_accounts(&cala, false).await.unwrap();
        attach_velocity_to_account(&cala, sender.id(), 0)
            .await
            .unwrap();
        (cala, journal, sender, recipient)
    });

    c.bench_function("4. post_simple_transaction_with_skipped_velocity", |b| {
        b.to_async(&rt).iter(|| async {
            simple_transfer::execute(
                black_box(&cala),
                black_box(journal.id()),
                black_box(sender.id()),
                black_box(recipient.id()),
            )
            .await
            .unwrap()
        })
    });

    teardown(&rt, cala);
}

fn post_simple_transaction_with_hit_velocity(c: &mut Criterion) {
    let rt = create_single_worker_runtime();

    let (cala, journal, sender, recipient) = rt.block_on(async {
        let cala = init_cala().await.unwrap();
        simple_transfer::init(&cala).await.unwrap();
        let journal = init_journal(&cala, false).await.unwrap();
        let (sender, recipient) = init_accounts(&cala, true).await.unwrap();
        attach_velocity_to_account(&cala, sender.id(), 0)
            .await
            .unwrap();
        (cala, journal, sender, recipient)
    });

    c.bench_function("6. post_simple_transaction_with_hit_velocity", |b| {
        b.to_async(&rt).iter(|| async {
            simple_transfer::execute(
                black_box(&cala),
                black_box(journal.id()),
                black_box(sender.id()),
                black_box(recipient.id()),
            )
            .await
            .unwrap_err();
        })
    });

    teardown(&rt, cala);
}

fn post_simple_transaction_with_one_account_set(c: &mut Criterion) {
    let rt = create_single_worker_runtime();

    let (cala, journal, sender, recipient, _sender_set, _recipient_set) = rt.block_on(async {
        let cala = init_cala().await.unwrap();
        simple_transfer::init(&cala).await.unwrap();
        let journal = init_journal(&cala, false).await.unwrap();
        let (sender, recipient, sender_set, recipient_set) =
            init_accounts_with_account_sets_depth(&cala, &journal, false, 1, false)
                .await
                .unwrap();
        (cala, journal, sender, recipient, sender_set, recipient_set)
    });

    c.bench_function("7. post_simple_transaction_with_one_account_set", |b| {
        b.to_async(&rt).iter(|| async {
            simple_transfer::execute(
                black_box(&cala),
                black_box(journal.id()),
                black_box(sender.id()),
                black_box(recipient.id()),
            )
            .await
            .unwrap()
        })
    });

    teardown(&rt, cala);
}

fn post_simple_transaction_with_five_account_set(c: &mut Criterion) {
    let rt = create_single_worker_runtime();

    let (cala, journal, sender, recipient, _sender_set, _recipient_set) = rt.block_on(async {
        let cala = init_cala().await.unwrap();
        simple_transfer::init(&cala).await.unwrap();
        let journal = init_journal(&cala, false).await.unwrap();
        let (sender, recipient, sender_set, recipient_set) =
            init_accounts_with_account_sets_depth(&cala, &journal, false, 5, false)
                .await
                .unwrap();
        (cala, journal, sender, recipient, sender_set, recipient_set)
    });

    c.bench_function("8. post_simple_transaction_with_five_account_sets", |b| {
        b.to_async(&rt).iter(|| async {
            simple_transfer::execute(
                black_box(&cala),
                black_box(journal.id()),
                black_box(sender.id()),
                black_box(recipient.id()),
            )
            .await
            .unwrap()
        })
    });

    teardown(&rt, cala);
}

fn post_simple_transaction_with_ec_account_set(c: &mut Criterion) {
    let rt = create_single_worker_runtime();

    let (cala, journal, sender, recipient, _sender_set, _recipient_set) = rt.block_on(async {
        let cala = init_cala().await.unwrap();
        simple_transfer::init(&cala).await.unwrap();
        let journal = init_journal(&cala, false).await.unwrap();
        let (sender, recipient, sender_set, recipient_set) =
            init_accounts_with_account_sets_depth(&cala, &journal, false, 1, true)
                .await
                .unwrap();
        (cala, journal, sender, recipient, sender_set, recipient_set)
    });

    c.bench_function("9. post_simple_transaction_with_ec_account_set", |b| {
        b.to_async(&rt).iter(|| async {
            simple_transfer::execute(
                black_box(&cala),
                black_box(journal.id()),
                black_box(sender.id()),
                black_box(recipient.id()),
            )
            .await
            .unwrap()
        })
    });

    teardown(&rt, cala);
}

fn post_and_await_ec_convergence(c: &mut Criterion) {
    let rt = create_single_worker_runtime();

    let (cala, journal, sender, recipient, sender_set, recipient_set) = rt.block_on(async {
        let cala = init_isolated_cala().await.unwrap();
        simple_transfer::init(&cala).await.unwrap();
        let journal = init_journal(&cala, false).await.unwrap();
        let (sender, recipient, sender_set, recipient_set) =
            init_accounts_with_account_sets_depth(&cala, &journal, false, 1, true)
                .await
                .unwrap();
        (cala, journal, sender, recipient, sender_set, recipient_set)
    });

    let sender_set_id = sender_set.id();
    let recipient_set_id = recipient_set.id();

    // Streaming successor of the retired "post_and_recalculate" benchmark:
    // instead of paying an explicit recalculate call, each iteration
    // measures the full post -> outbox -> hosted fold -> visible balance
    // round trip for a single transaction.
    c.bench_function("10. post_and_await_ec_convergence", |b| {
        b.to_async(&rt).iter(|| async {
            simple_transfer::execute(
                black_box(&cala),
                black_box(journal.id()),
                black_box(sender.id()),
                black_box(recipient.id()),
            )
            .await
            .unwrap();
            await_ec_sets_converged(
                black_box(&cala),
                journal.id(),
                sender.id(),
                recipient.id(),
                sender_set_id,
                recipient_set_id,
            )
            .await;
        })
    });

    teardown(&rt, cala);
}

fn post_burst_and_await_ec_convergence(c: &mut Criterion) {
    const BURST_SIZE: usize = 10;

    let rt = create_single_worker_runtime();

    let (cala, journal, sender, recipient, sender_set, recipient_set) = rt.block_on(async {
        let cala = init_isolated_cala().await.unwrap();
        simple_transfer::init(&cala).await.unwrap();
        let journal = init_journal(&cala, false).await.unwrap();
        let (sender, recipient, sender_set, recipient_set) =
            init_accounts_with_account_sets_depth(&cala, &journal, false, 1, true)
                .await
                .unwrap();
        (cala, journal, sender, recipient, sender_set, recipient_set)
    });

    let sender_set_id = sender_set.id();
    let recipient_set_id = recipient_set.id();

    // Streaming successor of the retired "post_and_batch_recalculate"
    // benchmark: a burst of posts converges under a single (or few)
    // micro-batched folds, so dividing the iteration time by BURST_SIZE
    // shows the amortized per-post cost of keeping EC sets fresh —
    // compare against #10, where every post pays a full fold round trip.
    c.bench_function("11. post_burst_and_await_ec_convergence", |b| {
        b.to_async(&rt).iter(|| async {
            for _ in 0..BURST_SIZE {
                simple_transfer::execute(
                    black_box(&cala),
                    black_box(journal.id()),
                    black_box(sender.id()),
                    black_box(recipient.id()),
                )
                .await
                .unwrap();
            }
            await_ec_sets_converged(
                black_box(&cala),
                journal.id(),
                sender.id(),
                recipient.id(),
                sender_set_id,
                recipient_set_id,
            )
            .await;
        })
    });

    teardown(&rt, cala);
}

criterion_group!(
    benches,
    post_simple_transaction,
    post_multi_layer_transaction,
    post_simple_transaction_with_effective_balances,
    post_simple_transaction_with_one_account_set,
    post_simple_transaction_with_five_account_set,
    post_simple_transaction_with_velocity,
    post_simple_transaction_with_skipped_velocity,
    post_simple_transaction_with_hit_velocity,
    post_simple_transaction_with_ec_account_set,
    post_and_await_ec_convergence,
    post_burst_and_await_ec_convergence,
);
criterion_main!(benches);
