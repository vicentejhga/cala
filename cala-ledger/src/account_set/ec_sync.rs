//! Streaming catch-up for eventually-consistent account-set balances.
//!
//! A unique background job consumes the persistent outbox stream: every
//! [`OutboxEventPayload::EntryCreated`] marks the EC account sets that
//! transitively contain the entry's account as needing catch-up, and the
//! job folds any outstanding member history into those sets inside the
//! same database operation that advances its outbox checkpoint — a crash
//! at any point replays the events instead of losing them, and replays
//! are idempotent no-ops thanks to the watermark-based fold.
//!
//! Events are consumed in micro-batches: after awaiting the first event,
//! the runner drains whatever the stream has already buffered (up to
//! [`MAX_EVENTS_PER_BATCH`]), deduplicates the dirty accounts, and folds
//! once per batch. Under a write burst the fold cost is amortized across
//! the burst instead of paying one transaction per entry.
//!
//! The runner mirrors obix's stock `OutboxEventJobRunner`, with one
//! addition: on the very first run (no checkpoint yet) it does not replay
//! the whole outbox backlog. Instead it captures the current outbox head,
//! folds **all** EC sets up to "now" via the watermark catch-up, and
//! starts streaming from the captured head. Capturing the head *before*
//! the catch-up means events can overlap (harmless, idempotent) but can
//! never fall in a gap (silent staleness).

use async_trait::async_trait;
use futures::{FutureExt, StreamExt};
use serde::{Deserialize, Serialize};

use std::collections::HashMap;

use job::{
    CurrentJob, Job, JobCompletion, JobInitializer, JobRunner, JobSpawner, JobType, RetrySettings,
};

use crate::{
    outbox::{CalaMailboxTables, ObixOutbox, OutboxEventPayload},
    primitives::{AccountId, JournalId},
};

use super::AccountSets;

/// Job-type key registered with the `job` crate. `spawn_unique` deduplicates
/// on this key so at most one runner instance claims the job across all
/// processes sharing the pool.
pub(crate) const EC_SYNC_JOB_TYPE: JobType = JobType::new("ec_balance_sync");

/// Upper bound on how many outbox events a single fold transaction may
/// cover. Bounds both the transaction size and the amount of redelivered
/// work after a crash (the checkpoint only advances per batch).
const MAX_EVENTS_PER_BATCH: usize = 100;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct EcSyncJobData {}

#[derive(Default, Clone, Copy, Serialize, Deserialize)]
struct EcSyncJobState {
    sequence: obix::EventSequence,
}

/// Factory registered with `job::Jobs` that produces an [`EcSyncJobRunner`]
/// each time the runtime claims the singleton job. Holds cheap clones of
/// the outbox handle and the account-set service so every runner shares the
/// same domain state as the rest of the ledger.
pub(crate) struct EcSyncJobInitializer {
    outbox: ObixOutbox,
    account_sets: AccountSets,
}

impl EcSyncJobInitializer {
    pub(crate) fn new(outbox: &ObixOutbox, account_sets: &AccountSets) -> Self {
        Self {
            outbox: outbox.clone(),
            account_sets: account_sets.clone(),
        }
    }
}

impl JobInitializer for EcSyncJobInitializer {
    type Config = EcSyncJobData;

    fn job_type(&self) -> JobType {
        EC_SYNC_JOB_TYPE
    }

    fn retry_on_error_settings(&self) -> RetrySettings {
        RetrySettings::repeat_indefinitely()
    }

    fn init(
        &self,
        _job: &Job,
        _spawner: JobSpawner<Self::Config>,
    ) -> Result<Box<dyn JobRunner>, Box<dyn std::error::Error>> {
        Ok(Box::new(EcSyncJobRunner {
            outbox: self.outbox.clone(),
            account_sets: self.account_sets.clone(),
        }))
    }
}

struct EcSyncJobRunner {
    outbox: ObixOutbox,
    account_sets: AccountSets,
}

impl EcSyncJobRunner {
    #[tracing::instrument(name = "cala_ledger.ec_sync.bootstrap", skip_all)]
    async fn bootstrap(
        &self,
        current_job: &mut CurrentJob,
    ) -> Result<EcSyncJobState, Box<dyn std::error::Error>> {
        use obix::MailboxTables;
        let head = CalaMailboxTables::highest_known_persistent_sequence(current_job.pool()).await?;
        self.account_sets.catch_up_all_ec_balances().await?;
        let state = EcSyncJobState { sequence: head };
        current_job.update_execution_state(state).await?;
        Ok(state)
    }
}

#[async_trait]
impl JobRunner for EcSyncJobRunner {
    async fn run(
        &self,
        mut current_job: CurrentJob,
    ) -> Result<JobCompletion, Box<dyn std::error::Error>> {
        let mut state = match current_job.execution_state::<EcSyncJobState>()? {
            Some(state) => state,
            None => self.bootstrap(&mut current_job).await?,
        };

        let mut stream = self.outbox.listen_all(Some(state.sequence));

        loop {
            tokio::select! {
                biased;
                _ = current_job.shutdown_requested() => {
                    return Ok(JobCompletion::RescheduleNow);
                }
                event = stream.next() => {
                    let first = match event {
                        Some(obix::out::OutboxEvent::Persistent(event)) => event,
                        Some(obix::out::OutboxEvent::Ephemeral(_)) => continue,
                        None => return Ok(JobCompletion::RescheduleNow),
                    };

                    // Micro-batch: drain whatever the stream has already
                    // buffered (without blocking, up to a cap) so a single
                    // fold + checkpoint transaction covers many events
                    // instead of paying one commit per event.
                    let mut dirty: HashMap<JournalId, Vec<AccountId>> = HashMap::new();
                    let mut mark = |payload: &Option<OutboxEventPayload>| {
                        if let Some(OutboxEventPayload::EntryCreated { entry }) = payload {
                            dirty
                                .entry(entry.journal_id)
                                .or_default()
                                .push(entry.account_id);
                        }
                    };
                    mark(&first.payload);
                    let mut sequence = first.sequence;
                    let mut drained = 1;
                    let mut stream_ended = false;
                    while drained < MAX_EVENTS_PER_BATCH && !stream_ended {
                        match stream.next().now_or_never() {
                            Some(Some(obix::out::OutboxEvent::Persistent(event))) => {
                                mark(&event.payload);
                                sequence = event.sequence;
                                drained += 1;
                            }
                            Some(Some(obix::out::OutboxEvent::Ephemeral(_))) => {
                                // Count ephemerals against the batch cap so
                                // a burst of them can never keep this loop
                                // spinning indefinitely.
                                drained += 1;
                            }
                            Some(None) => stream_ended = true,
                            None => break,
                        }
                    }

                    let mut op = es_entity::DbOp::init_with_clock(
                        current_job.pool(),
                        current_job.clock(),
                    )
                    .await?;
                    for (journal_id, mut account_ids) in dirty {
                        account_ids.sort_unstable();
                        account_ids.dedup();
                        self.account_sets
                            .sync_ec_balances_in_op(&mut op, journal_id, &account_ids)
                            .await?;
                    }
                    state.sequence = sequence;
                    current_job
                        .update_execution_state_in_op(&mut op, &state)
                        .await?;
                    op.commit().await?;

                    if stream_ended {
                        return Ok(JobCompletion::RescheduleNow);
                    }
                }
            }
        }
    }
}
