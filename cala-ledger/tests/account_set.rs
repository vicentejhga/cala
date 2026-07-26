mod helpers;

use rand::distr::{Alphanumeric, SampleString};

use cala_ledger::{
    account::*, account_set::error::AccountSetError, account_set::*, tx_template::*, *,
};

#[tokio::test]
async fn errors_on_collision() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let (one, two) = helpers::test_accounts();
    let one = cala.accounts().create(one).await.unwrap();
    let two = cala.accounts().create(two).await.unwrap();

    let new_journal = helpers::test_journal();
    let journal = cala.journals().create(new_journal).await.unwrap();

    let set_one = NewAccountSet::builder()
        .id(AccountSetId::new())
        .name("SET ONE")
        .journal_id(journal.id())
        .balance_rollup(BalanceRollup::Synchronous)
        .build()
        .unwrap();
    let set_one = cala.account_sets().create(set_one).await.unwrap();

    let set_two = NewAccountSet::builder()
        .id(AccountSetId::new())
        .name("SET TWO")
        .journal_id(journal.id())
        .balance_rollup(BalanceRollup::Synchronous)
        .build()
        .unwrap();
    let set_two = cala.account_sets().create(set_two).await.unwrap();

    let parent = NewAccountSet::builder()
        .id(AccountSetId::new())
        .name("parent")
        .journal_id(journal.id())
        .balance_rollup(BalanceRollup::Synchronous)
        .build()
        .unwrap();
    let parent = cala.account_sets().create(parent).await.unwrap();

    // Cannot add the same account twice
    let res = cala.account_sets().add_member(set_one.id(), one.id()).await;
    assert!(res.is_ok());
    let res = cala.account_sets().add_member(set_one.id(), one.id()).await;
    assert!(res.is_err());

    // Cannot add an account included in child
    let res = cala
        .account_sets()
        .add_member(parent.id(), set_one.id())
        .await;
    assert!(res.is_ok());
    let res = cala.account_sets().add_member(parent.id(), one.id()).await;
    assert!(res.is_err());

    let res = cala.account_sets().add_member(set_two.id(), two.id()).await;
    assert!(res.is_ok());
    let res = cala.account_sets().add_member(parent.id(), two.id()).await;
    assert!(res.is_ok());

    // Cannot add an account included in sibling
    let res = cala.account_sets().add_member(set_one.id(), two.id()).await;
    assert!(res.is_err());

    // remove one from set_one
    let res = cala
        .account_sets()
        .remove_member(set_one.id(), one.id())
        .await;
    assert!(res.is_ok());

    // can add one to parent set
    let res = cala.account_sets().add_member(parent.id(), one.id()).await;
    assert!(res.is_ok());

    Ok(())
}

#[tokio::test]
async fn balances() -> anyhow::Result<()> {
    let btc: Currency = "BTC".parse().unwrap();

    let pool = helpers::init_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let new_journal = helpers::test_journal();
    let journal = cala.journals().create(new_journal).await.unwrap();

    let (sender, receiver) = helpers::test_accounts();
    let sender_account = cala.accounts().create(sender).await.unwrap();
    let recipient_account = cala.accounts().create(receiver).await.unwrap();

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    let new_template = helpers::currency_conversion_template(&tx_code);
    cala.tx_templates().create(new_template).await.unwrap();

    let recipient_set = cala
        .account_sets()
        .create(
            NewAccountSet::builder()
                .id(AccountSetId::new())
                .name("Recipient Set")
                .journal_id(journal.id())
                .balance_rollup(BalanceRollup::Synchronous)
                .build()
                .unwrap(),
        )
        .await
        .unwrap();
    let sender_set = cala
        .account_sets()
        .create(
            NewAccountSet::builder()
                .id(AccountSetId::new())
                .name("Sender Set")
                .journal_id(journal.id())
                .balance_rollup(BalanceRollup::Synchronous)
                .build()
                .unwrap(),
        )
        .await
        .unwrap();
    let parent_set = cala
        .account_sets()
        .create(
            NewAccountSet::builder()
                .id(AccountSetId::new())
                .name("Parent")
                .journal_id(journal.id())
                .balance_rollup(BalanceRollup::Synchronous)
                .build()
                .unwrap(),
        )
        .await
        .unwrap();

    // Wire the hierarchy up *before* any posts so the no-history rule
    // is satisfied for every membership change.
    cala.account_sets()
        .add_member(recipient_set.id(), recipient_account.id())
        .await
        .unwrap();
    cala.account_sets()
        .add_member(sender_set.id(), sender_account.id())
        .await
        .unwrap();
    cala.account_sets()
        .add_member(parent_set.id(), recipient_set.id())
        .await
        .unwrap();
    cala.account_sets()
        .add_member(parent_set.id(), sender_set.id())
        .await
        .unwrap();

    let mut params = Params::new();
    params.insert("journal_id", journal.id().to_string());
    params.insert("sender", sender_account.id());
    params.insert("recipient", recipient_account.id());
    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await
        .unwrap();

    // Each direct parent fold-up matches its single member exactly.
    let recipient_balance = cala
        .balances()
        .find(journal.id(), recipient_account.id(), btc)
        .await?;
    let recipient_set_balance = cala
        .balances()
        .find(journal.id(), recipient_set.id(), btc)
        .await?;
    assert_eq!(recipient_balance.settled(), recipient_set_balance.settled());
    assert_eq!(
        recipient_balance.details.entry_id,
        recipient_set_balance.details.entry_id
    );

    let sender_balance = cala
        .balances()
        .find(journal.id(), sender_account.id(), btc)
        .await?;
    let sender_set_balance = cala
        .balances()
        .find(journal.id(), sender_set.id(), btc)
        .await?;
    assert_eq!(sender_balance.settled(), sender_set_balance.settled());
    assert_eq!(
        sender_balance.details.entry_id,
        sender_set_balance.details.entry_id
    );

    // The grandparent receives both sides of the same transaction, so
    // its settled balance is zero.
    let parent_balance = cala
        .balances()
        .find(journal.id(), parent_set.id(), btc)
        .await?;
    assert_eq!(parent_balance.settled(), rust_decimal::Decimal::ZERO);

    let query_args = es_entity::PaginatedQueryArgs {
        first: 2,
        after: None,
    };
    let ret = cala
        .entries()
        .list_for_account_set_id(
            recipient_set.id(),
            query_args,
            es_entity::ListDirection::Ascending,
        )
        .await?;

    assert!(!ret.entities.is_empty());
    Ok(())
}

#[tokio::test]
async fn account_set_update() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let new_journal = helpers::test_journal();
    let journal = cala.journals().create(new_journal).await.unwrap();

    // create account set
    let initial_name = Alphanumeric.sample_string(&mut rand::rng(), 32);
    let new_account_set = NewAccountSet::builder()
        .id(AccountSetId::new())
        .name(initial_name.clone())
        .journal_id(journal.id())
        .balance_rollup(BalanceRollup::Synchronous)
        .build()?;

    let mut account_set = cala.account_sets().create(new_account_set).await?;
    assert_eq!(initial_name, account_set.values().name);

    // update account set name and description
    let updated_name = Alphanumeric.sample_string(&mut rand::rng(), 32);
    let mut builder = AccountSetUpdate::default();
    builder.name(updated_name.clone()).build()?;
    if account_set.update(builder).did_execute() {
        cala.account_sets().persist(&mut account_set).await?;
    }
    assert_eq!(updated_name, account_set.values().name);
    Ok(())
}

#[tokio::test]
async fn members_pagination() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;
    let new_journal = helpers::test_journal();
    let journal = cala.journals().create(new_journal).await.unwrap();

    let (one, two) = helpers::test_accounts();
    let account_one = cala.accounts().create(one).await.unwrap();
    let account_two = cala.accounts().create(two).await.unwrap();

    let set_one = NewAccountSet::builder()
        .id(AccountSetId::new())
        .name("SET ONE")
        .journal_id(journal.id())
        .balance_rollup(BalanceRollup::Synchronous)
        .build()
        .unwrap();
    let set_one = cala.account_sets().create(set_one).await.unwrap();
    let set_two = NewAccountSet::builder()
        .id(AccountSetId::new())
        .name("SET TWO")
        .journal_id(journal.id())
        .balance_rollup(BalanceRollup::Synchronous)
        .build()
        .unwrap();
    let set_two = cala.account_sets().create(set_two).await.unwrap();

    let parent = NewAccountSet::builder()
        .id(AccountSetId::new())
        .name("parent")
        .journal_id(journal.id())
        .balance_rollup(BalanceRollup::Synchronous)
        .build()
        .unwrap();
    let parent = cala.account_sets().create(parent).await.unwrap();

    cala.account_sets()
        .add_member(parent.id(), account_two.id())
        .await
        .unwrap();

    cala.account_sets()
        .add_member(parent.id(), set_one.id())
        .await
        .unwrap();

    cala.account_sets()
        .add_member(parent.id(), account_one.id())
        .await
        .unwrap();

    cala.account_sets()
        .add_member(parent.id(), set_two.id())
        .await
        .unwrap();

    let query_args = es_entity::PaginatedQueryArgs {
        first: 2,
        after: None,
    };

    let ret = cala
        .account_sets()
        .list_members_by_created_at(parent.id(), query_args)
        .await?;

    assert_eq!(ret.entities.len(), 2);
    assert!(ret.has_next_page);
    assert_eq!(
        ret.entities[0].id.clone(),
        AccountSetMemberId::from(set_two.id())
    );
    assert_eq!(
        ret.entities[1].id.clone(),
        AccountSetMemberId::from(account_one.id())
    );

    let query_args = es_entity::PaginatedQueryArgs {
        first: 2,
        after: Some(AccountSetMemberByCreatedAtCursor::from(&ret.entities[0])),
    };

    let ret = cala
        .account_sets()
        .list_members_by_created_at(parent.id(), query_args)
        .await?;
    assert_eq!(ret.entities.len(), 2);
    assert!(ret.has_next_page);
    assert_eq!(
        ret.entities[0].id.clone(),
        AccountSetMemberId::from(account_one.id())
    );
    assert_eq!(
        ret.entities[1].id.clone(),
        AccountSetMemberId::from(set_one.id())
    );

    let query_args = es_entity::PaginatedQueryArgs {
        first: 2,
        after: Some(AccountSetMemberByCreatedAtCursor::from(&ret.entities[1])),
    };

    let ret = cala
        .account_sets()
        .list_members_by_created_at(parent.id(), query_args)
        .await?;
    assert_eq!(ret.entities.len(), 1);
    assert!(!ret.has_next_page);
    assert_eq!(
        ret.entities[0].id.clone(),
        AccountSetMemberId::from(account_two.id())
    );

    Ok(())
}

#[tokio::test]
async fn list_members_by_external_id() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let cala = CalaLedger::init(
        CalaLedgerConfig::builder()
            .pool(pool)
            .exec_migrations(false)
            .build()?,
    )
    .await?;

    let journal = cala.journals().create(helpers::test_journal()).await?;
    let parent = cala
        .account_sets()
        .create(
            NewAccountSet::builder()
                .id(AccountSetId::new())
                .name("Parent Set")
                .journal_id(journal.id())
                .balance_rollup(BalanceRollup::Synchronous)
                .build()?,
        )
        .await?;

    let random = Alphanumeric.sample_string(&mut rand::rng(), 8);

    let account_ids = [
        cala.accounts()
            .create(
                NewAccount::builder()
                    .id(AccountId::new())
                    .name(Alphanumeric.sample_string(&mut rand::rng(), 8))
                    .code(Alphanumeric.sample_string(&mut rand::rng(), 8))
                    .external_id(format!("a-{random}"))
                    .build()?,
            )
            .await?,
        cala.accounts()
            .create(
                NewAccount::builder()
                    .id(AccountId::new())
                    .name(Alphanumeric.sample_string(&mut rand::rng(), 8))
                    .code(Alphanumeric.sample_string(&mut rand::rng(), 8))
                    .external_id(format!("z-{random}"))
                    .build()?,
            )
            .await?,
        cala.accounts()
            .create(
                NewAccount::builder()
                    .id(AccountId::new())
                    .name(Alphanumeric.sample_string(&mut rand::rng(), 8))
                    .code(Alphanumeric.sample_string(&mut rand::rng(), 8))
                    .build()?,
            )
            .await?,
    ];

    for account in &account_ids {
        cala.account_sets()
            .add_member(parent.id(), account.id())
            .await?;
    }

    let query_args = es_entity::PaginatedQueryArgs {
        first: 1,
        after: None,
    };
    let ret = cala
        .account_sets()
        .list_members_by_external_id(parent.id(), query_args)
        .await?;
    assert_eq!(ret.entities[0].external_id, Some(format!("a-{random}")));

    let query_args = es_entity::PaginatedQueryArgs {
        first: 1,
        after: Some(AccountSetMemberByExternalIdCursor::from(&ret.entities[0])),
    };
    let ret = cala
        .account_sets()
        .list_members_by_external_id(parent.id(), query_args)
        .await?;
    assert_eq!(ret.entities[0].external_id, Some(format!("z-{random}")));

    let query_args = es_entity::PaginatedQueryArgs {
        first: 1,
        after: Some(AccountSetMemberByExternalIdCursor::from(&ret.entities[0])),
    };
    let ret = cala
        .account_sets()
        .list_members_by_external_id(parent.id(), query_args)
        .await?;
    assert_eq!(ret.entities[0].external_id, None);

    Ok(())
}

#[tokio::test]
async fn eventually_consistent_balances() -> anyhow::Result<()> {
    use cala_ledger::balance::BalanceSnapshot;
    use sqlx::Row as _;

    let btc: Currency = "BTC".parse().unwrap();

    let pool = helpers::init_isolated_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool.clone())
        .exec_migrations(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let journal = cala
        .journals()
        .create(helpers::test_journal())
        .await
        .unwrap();

    let (sender, receiver) = helpers::test_accounts();
    let sender_account = cala.accounts().create(sender).await.unwrap();
    let recipient_account = cala.accounts().create(receiver).await.unwrap();

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::currency_conversion_template(&tx_code))
        .await
        .unwrap();

    // Create inline set for reference comparison
    let inline_set = NewAccountSet::builder()
        .id(AccountSetId::new())
        .name("Inline Set")
        .journal_id(journal.id())
        .balance_rollup(BalanceRollup::Synchronous)
        .build()
        .unwrap();
    let inline_set = cala.account_sets().create(inline_set).await.unwrap();

    // Create eventually_consistent set
    let ec_set = NewAccountSet::builder()
        .id(AccountSetId::new())
        .name("EC Set")
        .journal_id(journal.id())
        .balance_rollup(BalanceRollup::EventuallyConsistent)
        .build()
        .unwrap();
    let ec_set = cala.account_sets().create(ec_set).await.unwrap();

    // Add recipient to both sets (no existing balance → no-op entries)
    cala.account_sets()
        .add_member(inline_set.id(), recipient_account.id())
        .await
        .unwrap();
    cala.account_sets()
        .add_member(ec_set.id(), recipient_account.id())
        .await
        .unwrap();

    // --- First batch: post 2 transactions ---
    for _ in 0..2 {
        let mut params = Params::new();
        params.insert("journal_id", journal.id().to_string());
        params.insert("sender", sender_account.id());
        params.insert("recipient", recipient_account.id());
        cala.post_transaction(TransactionId::new(), &tx_code, params)
            .await
            .unwrap();
    }

    // The hosted sync folds the EC set on its own; wait for it to catch
    // up with the synchronously maintained inline reference.
    let inline_bal = cala
        .balances()
        .find(journal.id(), inline_set.id(), btc)
        .await?;
    helpers::await_settled_currency(&cala, journal.id(), ec_set.id(), btc, inline_bal.settled())
        .await?;
    let ec_bal = cala.balances().find(journal.id(), ec_set.id(), btc).await?;
    assert_eq!(inline_bal.settled(), ec_bal.settled());
    assert_eq!(inline_bal.details.version, ec_bal.details.version);

    // --- Second batch: post 2 more transactions ---
    for _ in 0..2 {
        let mut params = Params::new();
        params.insert("journal_id", journal.id().to_string());
        params.insert("sender", sender_account.id());
        params.insert("recipient", recipient_account.id());
        cala.post_transaction(TransactionId::new(), &tx_code, params)
            .await
            .unwrap();
    }

    // The sync must keep folding incrementally, not just catch up once.
    let inline_bal_2 = cala
        .balances()
        .find(journal.id(), inline_set.id(), btc)
        .await?;
    helpers::await_settled_currency(
        &cala,
        journal.id(),
        ec_set.id(),
        btc,
        inline_bal_2.settled(),
    )
    .await?;
    let ec_bal_2 = cala.balances().find(journal.id(), ec_set.id(), btc).await?;
    assert_eq!(inline_bal_2.settled(), ec_bal_2.settled());
    assert_eq!(inline_bal_2.details.version, ec_bal_2.details.version);

    // Verify balance_history counts match across ALL currencies
    let inline_account_id = AccountId::from(&inline_set.id());
    let ec_account_id = AccountId::from(&ec_set.id());

    let inline_count: i64 = sqlx::query(
        "SELECT COUNT(*) as cnt FROM cala_balance_history WHERE account_id = $1 AND journal_id = $2",
    )
    .bind(inline_account_id)
    .bind(journal.id())
    .fetch_one(&pool)
    .await?
    .try_get("cnt")?;

    let ec_count: i64 = sqlx::query(
        "SELECT COUNT(*) as cnt FROM cala_balance_history WHERE account_id = $1 AND journal_id = $2",
    )
    .bind(ec_account_id)
    .bind(journal.id())
    .fetch_one(&pool)
    .await?
    .try_get("cnt")?;

    assert_eq!(
        inline_count, ec_count,
        "EC set should have same number of balance_history rows as inline set"
    );

    // Verify each BTC snapshot's running balance matches
    let inline_history = sqlx::query(
        "SELECT values FROM cala_balance_history WHERE account_id = $1 AND journal_id = $2 AND currency = $3 ORDER BY version",
    )
    .bind(inline_account_id)
    .bind(journal.id())
    .bind(btc.code())
    .fetch_all(&pool)
    .await?;

    let ec_history = sqlx::query(
        "SELECT values FROM cala_balance_history WHERE account_id = $1 AND journal_id = $2 AND currency = $3 ORDER BY version",
    )
    .bind(ec_account_id)
    .bind(journal.id())
    .bind(btc.code())
    .fetch_all(&pool)
    .await?;

    assert_eq!(
        inline_history.len(),
        ec_history.len(),
        "BTC history count mismatch"
    );
    for (inline_row, ec_row) in inline_history.iter().zip(ec_history.iter()) {
        let i_snap: BalanceSnapshot =
            serde_json::from_value(inline_row.try_get::<serde_json::Value, _>("values")?)?;
        let e_snap: BalanceSnapshot =
            serde_json::from_value(ec_row.try_get::<serde_json::Value, _>("values")?)?;
        assert_eq!(
            i_snap.version, e_snap.version,
            "version mismatch at v{}",
            i_snap.version
        );
        assert_eq!(
            i_snap.settled.dr_balance, e_snap.settled.dr_balance,
            "settled dr mismatch at v{}",
            i_snap.version
        );
        assert_eq!(
            i_snap.settled.cr_balance, e_snap.settled.cr_balance,
            "settled cr mismatch at v{}",
            i_snap.version
        );
        assert_eq!(
            i_snap.entry_id, e_snap.entry_id,
            "entry_id mismatch at v{}",
            i_snap.version
        );
    }

    cala.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn shared_member_hierarchy_converges() -> anyhow::Result<()> {
    let btc: Currency = "BTC".parse().unwrap();

    let pool = helpers::init_isolated_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let journal = cala
        .journals()
        .create(helpers::test_journal())
        .await
        .unwrap();

    let (sender, receiver) = helpers::test_accounts();
    let sender_account = cala.accounts().create(sender).await.unwrap();
    let recipient_account = cala.accounts().create(receiver).await.unwrap();

    // Create a second leaf account that only belongs to set_b
    let extra = NewAccount::builder()
        .id(uuid::Uuid::now_v7())
        .name("Extra Account")
        .code(Alphanumeric.sample_string(&mut rand::rng(), 32))
        .build()
        .unwrap();
    let extra_account = cala.accounts().create(extra).await.unwrap();

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::currency_conversion_template(&tx_code))
        .await
        .unwrap();

    // Build 3-level hierarchy:
    //   root → [set_a, set_b]
    //   set_a has: recipient_account (exclusive)
    //   set_b has: extra_account (exclusive)
    // Members are exclusive to avoid MemberAlreadyAdded on transitive cascade.
    let set_a = NewAccountSet::builder()
        .id(AccountSetId::new())
        .name("Set A")
        .journal_id(journal.id())
        .balance_rollup(BalanceRollup::EventuallyConsistent)
        .build()
        .unwrap();
    let set_a = cala.account_sets().create(set_a).await.unwrap();

    let set_b = NewAccountSet::builder()
        .id(AccountSetId::new())
        .name("Set B")
        .journal_id(journal.id())
        .balance_rollup(BalanceRollup::EventuallyConsistent)
        .build()
        .unwrap();
    let set_b = cala.account_sets().create(set_b).await.unwrap();

    let root = NewAccountSet::builder()
        .id(AccountSetId::new())
        .name("Root")
        .journal_id(journal.id())
        .balance_rollup(BalanceRollup::EventuallyConsistent)
        .build()
        .unwrap();
    let root = cala.account_sets().create(root).await.unwrap();

    // Wire membership: each child set gets its own exclusive leaf account
    cala.account_sets()
        .add_member(set_a.id(), recipient_account.id())
        .await
        .unwrap();
    cala.account_sets()
        .add_member(set_b.id(), extra_account.id())
        .await
        .unwrap();
    cala.account_sets()
        .add_member(root.id(), set_a.id())
        .await
        .unwrap();
    cala.account_sets()
        .add_member(root.id(), set_b.id())
        .await
        .unwrap();

    // Post transactions: recipient gets BTC credits, sender gets BTC debits
    for _ in 0..3 {
        let mut params = Params::new();
        params.insert("journal_id", journal.id().to_string());
        params.insert("sender", sender_account.id());
        params.insert("recipient", recipient_account.id());
        cala.post_transaction(TransactionId::new(), &tx_code, params)
            .await
            .unwrap();
    }

    // Also post a transaction where extra_account is sender (BTC debit to extra)
    let tx_code_extra = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::currency_conversion_template(&tx_code_extra))
        .await
        .unwrap();
    for _ in 0..2 {
        let mut params = Params::new();
        params.insert("journal_id", journal.id().to_string());
        params.insert("sender", extra_account.id());
        params.insert("recipient", sender_account.id());
        cala.post_transaction(TransactionId::new(), &tx_code_extra, params)
            .await
            .unwrap();
    }

    // The leaves are maintained synchronously; the hosted sync must
    // converge each set to its own exclusive leaf and the root to the
    // transitive sum (extra is a sender, so it contributes a debit).
    let recipient_bal = cala
        .balances()
        .find(journal.id(), recipient_account.id(), btc)
        .await?;
    let extra_bal = cala
        .balances()
        .find(journal.id(), extra_account.id(), btc)
        .await?;
    helpers::await_settled_currency(
        &cala,
        journal.id(),
        set_a.id(),
        btc,
        recipient_bal.settled(),
    )
    .await?;
    helpers::await_settled_currency(&cala, journal.id(), set_b.id(), btc, extra_bal.settled())
        .await?;
    helpers::await_settled_currency(
        &cala,
        journal.id(),
        root.id(),
        btc,
        recipient_bal.settled() + extra_bal.settled(),
    )
    .await?;

    cala.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn nested_ec_descendants_converge() -> anyhow::Result<()> {
    let btc: Currency = "BTC".parse().unwrap();

    let pool = helpers::init_isolated_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let journal = cala
        .journals()
        .create(helpers::test_journal())
        .await
        .unwrap();

    let (sender, receiver) = helpers::test_accounts();
    let sender_account = cala.accounts().create(sender).await.unwrap();
    let recipient_account = cala.accounts().create(receiver).await.unwrap();

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::currency_conversion_template(&tx_code))
        .await
        .unwrap();

    // Build: root → child, child has recipient as leaf member
    let child = NewAccountSet::builder()
        .id(AccountSetId::new())
        .name("Child")
        .journal_id(journal.id())
        .balance_rollup(BalanceRollup::EventuallyConsistent)
        .build()
        .unwrap();
    let child = cala.account_sets().create(child).await.unwrap();

    let root = NewAccountSet::builder()
        .id(AccountSetId::new())
        .name("Root")
        .journal_id(journal.id())
        .balance_rollup(BalanceRollup::EventuallyConsistent)
        .build()
        .unwrap();
    let root = cala.account_sets().create(root).await.unwrap();

    cala.account_sets()
        .add_member(child.id(), recipient_account.id())
        .await
        .unwrap();
    cala.account_sets()
        .add_member(root.id(), child.id())
        .await
        .unwrap();

    // Post transactions
    for _ in 0..3 {
        let mut params = Params::new();
        params.insert("journal_id", journal.id().to_string());
        params.insert("sender", sender_account.id());
        params.insert("recipient", recipient_account.id());
        cala.post_transaction(TransactionId::new(), &tx_code, params)
            .await
            .unwrap();
    }

    // The transitive closure lets the sync fold both levels: child and
    // root each converge to the recipient's own (synchronous) balance.
    let recipient_bal = cala
        .balances()
        .find(journal.id(), recipient_account.id(), btc)
        .await?;
    helpers::await_settled_currency(
        &cala,
        journal.id(),
        child.id(),
        btc,
        recipient_bal.settled(),
    )
    .await?;
    helpers::await_settled_currency(&cala, journal.id(), root.id(), btc, recipient_bal.settled())
        .await?;

    cala.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn list_eventually_consistent_ids() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let journal = cala
        .journals()
        .create(helpers::test_journal())
        .await
        .unwrap();

    let inline_set = NewAccountSet::builder()
        .id(AccountSetId::new())
        .name("Inline Set")
        .journal_id(journal.id())
        .balance_rollup(BalanceRollup::Synchronous)
        .build()
        .unwrap();
    let inline_set = cala.account_sets().create(inline_set).await.unwrap();

    let mut expected_ec_ids = Vec::new();
    for i in 0..3 {
        let ec_set = NewAccountSet::builder()
            .id(AccountSetId::new())
            .name(format!("EC Set {i}"))
            .journal_id(journal.id())
            .balance_rollup(BalanceRollup::EventuallyConsistent)
            .build()
            .unwrap();
        let ec_set = cala.account_sets().create(ec_set).await.unwrap();
        expected_ec_ids.push(ec_set.id());
    }

    // Walk the full list in pages of 2 and collect all returned ids in order.
    let mut collected = Vec::new();
    let mut after: Option<AccountSetByIdCursor> = None;
    loop {
        let ret = cala
            .account_sets()
            .list_eventually_consistent_ids(es_entity::PaginatedQueryArgs {
                first: 2,
                after: after.take(),
            })
            .await?;
        assert!(ret.entities.len() <= 2, "page should respect `first` limit");
        collected.extend(ret.entities);
        if !ret.has_next_page {
            break;
        }
        after = ret.end_cursor;
        assert!(
            after.is_some(),
            "next page requires an end cursor when has_next_page is true"
        );
    }

    // EC ids should come out sorted by id ascending across pages.
    let mut prev: Option<AccountSetId> = None;
    for id in &collected {
        if let Some(p) = prev {
            assert!(p < *id, "ids must be strictly ascending across pages");
        }
        prev = Some(*id);
    }

    for id in &expected_ec_ids {
        assert!(
            collected.contains(id),
            "eventually consistent set {id} should be listed across pages"
        );
    }
    assert!(
        !collected.contains(&inline_set.id()),
        "inline set should not be listed as eventually consistent"
    );

    Ok(())
}

/// `add_member` must reject candidates that already have any
/// `cala_balance_history` rows in the journal: the only way to honour
/// pre-existing balance would be to fold it synchronously, but that fold
/// races with concurrent posters of *other* members for EC sets and has
/// no race-free analogue we want to maintain for non-EC sets either.
#[tokio::test]
async fn add_member_errors_when_member_has_history() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let journal = cala
        .journals()
        .create(helpers::test_journal())
        .await
        .unwrap();

    let (sender, recipient) = helpers::test_accounts();
    let sender = cala.accounts().create(sender).await.unwrap();
    let recipient = cala.accounts().create(recipient).await.unwrap();

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::currency_conversion_template(&tx_code))
        .await
        .unwrap();

    // Post once so the recipient has history before any membership change.
    let mut params = Params::new();
    params.insert("journal_id", journal.id().to_string());
    params.insert("sender", sender.id());
    params.insert("recipient", recipient.id());
    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await
        .unwrap();

    let target = cala
        .account_sets()
        .create(
            NewAccountSet::builder()
                .id(AccountSetId::new())
                .name("Target")
                .journal_id(journal.id())
                .balance_rollup(BalanceRollup::Synchronous)
                .build()
                .unwrap(),
        )
        .await
        .unwrap();

    let err = cala
        .account_sets()
        .add_member(target.id(), recipient.id())
        .await
        .err()
        .expect("add_member should fail when the member has balance history");

    match err {
        AccountSetError::MemberHasBalanceHistory {
            account_set_id,
            member_id,
        } => {
            assert_eq!(account_set_id, target.id());
            assert_eq!(member_id, recipient.id());
        }
        other => panic!("expected MemberHasBalanceHistory, got {other}"),
    }

    // Adding a fresh account with no history is still allowed.
    let fresh = cala
        .accounts()
        .create(
            NewAccount::builder()
                .id(uuid::Uuid::now_v7())
                .name("Fresh")
                .code(Alphanumeric.sample_string(&mut rand::rng(), 32))
                .build()
                .unwrap(),
        )
        .await
        .unwrap();
    cala.account_sets()
        .add_member(target.id(), fresh.id())
        .await
        .unwrap();

    Ok(())
}

/// `remove_member` must reject members that have any
/// `cala_balance_history` rows: there is no safe way to back the member's
/// past contribution out of the parent set's running balance.
#[tokio::test]
async fn remove_member_errors_when_member_has_history() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let journal = cala
        .journals()
        .create(helpers::test_journal())
        .await
        .unwrap();

    let (sender, recipient) = helpers::test_accounts();
    let sender = cala.accounts().create(sender).await.unwrap();
    let recipient = cala.accounts().create(recipient).await.unwrap();

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::currency_conversion_template(&tx_code))
        .await
        .unwrap();

    let target = cala
        .account_sets()
        .create(
            NewAccountSet::builder()
                .id(AccountSetId::new())
                .name("Target")
                .journal_id(journal.id())
                .balance_rollup(BalanceRollup::Synchronous)
                .build()
                .unwrap(),
        )
        .await
        .unwrap();

    // Add the recipient *before* it has any history (allowed) — then post
    // to it so that subsequent removal becomes a forbidden operation.
    cala.account_sets()
        .add_member(target.id(), recipient.id())
        .await
        .unwrap();

    let mut params = Params::new();
    params.insert("journal_id", journal.id().to_string());
    params.insert("sender", sender.id());
    params.insert("recipient", recipient.id());
    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await
        .unwrap();

    let err = cala
        .account_sets()
        .remove_member(target.id(), recipient.id())
        .await
        .err()
        .expect("remove_member should fail when the member has balance history");

    match err {
        AccountSetError::MemberHasBalanceHistory {
            account_set_id,
            member_id,
        } => {
            assert_eq!(account_set_id, target.id());
            assert_eq!(member_id, recipient.id());
        }
        other => panic!("expected MemberHasBalanceHistory, got {other}"),
    }

    Ok(())
}

/// The streaming sync folds EC sets only: in a mixed hierarchy the
/// non-EC descendant stays maintained inline by posters (the sync never
/// touches it), while the EC ancestor converges to the transitive sum
/// of both subtrees without double-counting.
#[tokio::test]
async fn streaming_sync_skips_non_ec_descendants() -> anyhow::Result<()> {
    let btc: Currency = "BTC".parse().unwrap();

    let pool = helpers::init_isolated_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let journal = cala
        .journals()
        .create(helpers::test_journal())
        .await
        .unwrap();

    let (sender, leaf_a) = helpers::test_accounts();
    let sender_account = cala.accounts().create(sender).await.unwrap();
    let leaf_a = cala.accounts().create(leaf_a).await.unwrap();

    // Second leaf account, exclusive to the non-EC subtree, so the
    // transitive-member closure under the EC root has distinct entries
    // for the two children (the unique constraint on
    // `cala_account_set_member_accounts` would otherwise reject adding
    // both children to the root with the same shared leaf).
    let code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    let leaf_b = NewAccount::builder()
        .id(uuid::Uuid::now_v7())
        .name(format!("Leaf B {code}"))
        .code(code)
        .build()
        .unwrap();
    let leaf_b = cala.accounts().create(leaf_b).await.unwrap();

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::currency_conversion_template(&tx_code))
        .await
        .unwrap();

    // Hierarchy:
    //   ec_root (EC)
    //     ├── ec_child     (EC,     contains leaf_a)
    //     └── inline_child (non-EC, contains leaf_b)
    let ec_root = cala
        .account_sets()
        .create(
            NewAccountSet::builder()
                .id(AccountSetId::new())
                .name("EC Root")
                .journal_id(journal.id())
                .balance_rollup(BalanceRollup::EventuallyConsistent)
                .build()
                .unwrap(),
        )
        .await
        .unwrap();
    let ec_child = cala
        .account_sets()
        .create(
            NewAccountSet::builder()
                .id(AccountSetId::new())
                .name("EC Child")
                .journal_id(journal.id())
                .balance_rollup(BalanceRollup::EventuallyConsistent)
                .build()
                .unwrap(),
        )
        .await
        .unwrap();
    let inline_child = cala
        .account_sets()
        .create(
            NewAccountSet::builder()
                .id(AccountSetId::new())
                .name("Inline Child")
                .journal_id(journal.id())
                .balance_rollup(BalanceRollup::Synchronous)
                .build()
                .unwrap(),
        )
        .await
        .unwrap();

    cala.account_sets()
        .add_member(ec_child.id(), leaf_a.id())
        .await
        .unwrap();
    cala.account_sets()
        .add_member(inline_child.id(), leaf_b.id())
        .await
        .unwrap();
    cala.account_sets()
        .add_member(ec_root.id(), ec_child.id())
        .await
        .unwrap();
    cala.account_sets()
        .add_member(ec_root.id(), inline_child.id())
        .await
        .unwrap();

    // Post to leaf_a — propagates up through the EC chain (ec_child,
    // ec_root) only as membership; posters do not write
    // `cala_current_balances` rows for EC ancestors, so both are folded
    // by the hosted sync.
    let mut params = Params::new();
    params.insert("journal_id", journal.id().to_string());
    params.insert("sender", sender_account.id());
    params.insert("recipient", leaf_a.id());
    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await
        .unwrap();

    // Post to leaf_b — propagates up through the non-EC inline_child
    // synchronously (its `cala_current_balances` row is updated by the
    // poster's fold-up). The EC ec_root ancestor is filtered out of
    // the poster fold and stays at zero.
    let mut params = Params::new();
    params.insert("journal_id", journal.id().to_string());
    params.insert("sender", sender_account.id());
    params.insert("recipient", leaf_b.id());
    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await
        .unwrap();

    // Snapshot inline_child's balance before waiting on the EC sets, so
    // we can prove the sync leaves it untouched.
    let inline_before = cala
        .balances()
        .find(journal.id(), inline_child.id(), btc)
        .await?;

    let leaf_a_bal = cala.balances().find(journal.id(), leaf_a.id(), btc).await?;
    let leaf_b_bal = cala.balances().find(journal.id(), leaf_b.id(), btc).await?;

    // The EC descendant converges to its own exclusive leaf member.
    helpers::await_settled_currency(
        &cala,
        journal.id(),
        ec_child.id(),
        btc,
        leaf_a_bal.settled(),
    )
    .await?;

    // The EC root sees both transitive leaves (leaf_a via ec_child and
    // leaf_b via inline_child), regardless of whether the path runs
    // through an EC or non-EC intermediate set — and without
    // double-counting leaf_b, which the poster already folded into
    // inline_child.
    helpers::await_settled_currency(
        &cala,
        journal.id(),
        ec_root.id(),
        btc,
        leaf_a_bal.settled() + leaf_b_bal.settled(),
    )
    .await?;

    // The non-EC descendant must be left exactly as it was — the sync
    // never writes to synchronously maintained sets.
    let inline_after = cala
        .balances()
        .find(journal.id(), inline_child.id(), btc)
        .await?;
    assert_eq!(
        inline_before.settled(),
        inline_after.settled(),
        "non-EC descendant settled balance should be untouched by the sync"
    );
    assert_eq!(
        inline_before.details.version, inline_after.details.version,
        "non-EC descendant version should not change"
    );

    cala.shutdown().await?;
    Ok(())
}
