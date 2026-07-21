//! Streaming catch-up for eventually-consistent account-set balances.
//!
//! [`EcSyncHandler`] consumes the persistent outbox stream (hosted as a
//! unique background job, see [`obix::Outbox::register_event_handler`]).
//! Every [`OutboxEventPayload::EntryCreated`] marks the EC account sets that
//! transitively contain the entry's account as needing catch-up; the handler
//! then folds any outstanding member history into those sets inside the same
//! database operation that advances the job's outbox checkpoint, so a crash
//! at any point replays the event instead of losing it.
//!
//! The fold itself is watermark-based and idempotent: replaying an event
//! whose deltas were already folded is a no-op.

use crate::outbox::OutboxEventPayload;

use super::AccountSets;

pub(crate) struct EcSyncHandler {
    account_sets: AccountSets,
}

impl EcSyncHandler {
    pub(crate) fn new(account_sets: &AccountSets) -> Self {
        Self {
            account_sets: account_sets.clone(),
        }
    }
}

impl obix::OutboxEventHandler<OutboxEventPayload> for EcSyncHandler {
    async fn handle_persistent(
        &self,
        op: &mut es_entity::DbOp<'_>,
        event: &obix::out::PersistentOutboxEvent<OutboxEventPayload>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if let Some(OutboxEventPayload::EntryCreated { entry }) = &event.payload {
            self.account_sets
                .sync_ec_balances_in_op(op, entry.journal_id, &[entry.account_id])
                .await?;
        }
        Ok(())
    }
}
