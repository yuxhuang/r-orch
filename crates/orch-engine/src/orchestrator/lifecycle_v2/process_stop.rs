//! Inactive cancellation and R28 replay. The committed intent and its named run supply stop
//! authority after the cancellation transaction releases the lease. A run that
//! still holds a lease is not signalled, and its intent stays pending.

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use orch_core::{
    clock::Clock,
    process::{HeldProcessManager, IdentifiedStop, ProcessIdentity, ProcessStart},
    store::{
        Caller, Entity, EntityKind, Lane, Result, Storage, StorageExt, StoreError,
        intents::{FinishOutcome, Intent, IntentPayload, check_bound},
    },
};
use tokio_util::sync::CancellationToken;

const STOP_GRACE: Duration = Duration::from_secs(5);
// Includes the Linux performer's five-second grace and ten-second reap bound,
// with a separate ceiling on readback and settlement.
const CANCEL_BOUND: Duration = Duration::from_secs(16);

type Attempt = tokio::sync::OnceCell<bool>;
pub(crate) type StopKey = (u64, String);

/// Live cancellations and their key replays share an in-flight attempt for
/// the same committed intent. After an unresolved attempt, a later retry can
/// try again. Startup uses the same performer before admissions open.
#[derive(Default)]
pub(super) struct Stops {
    active: Mutex<HashMap<StopKey, Weak<Attempt>>>,
    shutdown: CancellationToken,
}

impl Stops {
    pub(super) fn close(&self) {
        self.shutdown.cancel();
    }

    fn attempt(&self, key: &StopKey) -> Arc<Attempt> {
        let mut active = self.active.lock().expect("cancel stop attempts");
        active.retain(|_, attempt| attempt.strong_count() != 0);
        if let Some(attempt) = active.get(key).and_then(Weak::upgrade) {
            return attempt;
        }
        let attempt = Arc::new(Attempt::new());
        active.insert(key.clone(), Arc::downgrade(&attempt));
        attempt
    }

    async fn settle(
        &self,
        key: &StopKey,
        attempt: &Attempt,
        run: impl Future<Output = bool>,
    ) -> bool {
        *attempt
            .get_or_init(|| async {
                let answer = tokio::select! {
                    biased;
                    () = self.shutdown.cancelled() => false,
                    answer = run => answer,
                };
                // Already-attached callers still hold the result. A later retry
                // must look at durable state again, even before those callers wake.
                self.active
                    .lock()
                    .expect("cancel stop attempts")
                    .remove(key);
                answer
            })
            .await
    }

    pub(super) async fn cancel(
        &self,
        deps: &super::coordinator::Dependencies,
        authority: &crate::container::restart_authority::Authority,
        id: u64,
        run: &str,
    ) -> bool {
        let key = (id, run.to_owned());
        let attempt = self.attempt(&key);
        self.settle(&key, &attempt, async {
            tokio::time::timeout(CANCEL_BOUND, async {
                let storage = deps.storage.as_ref();
                let caller = &deps.caller;
                let view = storage.read(caller.clone()).await?;
                let row = view.read_intent(id).await?;
                drop(view);
                let Some(row) = row else {
                    return Ok(false);
                };
                let IntentPayload::ProcessStop { run: named } = &row.payload else {
                    return Ok(false);
                };
                if named != run {
                    return Ok(false);
                }
                if row.done_at.is_some() {
                    return Ok(true);
                }
                perform(
                    storage,
                    caller,
                    deps.process.as_ref(),
                    deps.clock.as_ref(),
                    &row,
                    |identity| identity.is_some() && authority.sample().is_ok(),
                )
                .await
                .map_err(|reason| StoreError::InvalidIntent(reason.into()))?;
                Ok::<_, StoreError>(true)
            })
            .await
            .is_ok_and(|result| matches!(result, Ok(true)))
        })
        .await
    }
}

#[cfg(test)]
mod attempt_tests {
    use super::*;

    #[tokio::test]
    async fn different_runs_never_share_an_attempt_for_the_same_intent_number() {
        let stops = Stops::default();
        let other = (1, "other_run".into());
        let committed = (1, "committed_run".into());
        let conflicting = stops.attempt(&other);
        let first = stops.attempt(&committed);
        let duplicate = stops.attempt(&committed);
        assert!(!Arc::ptr_eq(&conflicting, &first));
        assert!(Arc::ptr_eq(&first, &duplicate));
        assert!(!stops.settle(&other, &conflicting, async { false }).await);
        assert!(stops.settle(&committed, &first, async { true }).await);
        assert!(
            stops
                .settle(&committed, &duplicate, async {
                    panic!("duplicate must reuse the first result")
                })
                .await
        );
    }

    #[tokio::test]
    async fn immediate_retry_uses_a_fresh_attempt_while_a_sibling_keeps_the_old_result() {
        let stops = Stops::default();
        let key = (1, "committed_run".into());
        let first = stops.attempt(&key);
        let sibling = stops.attempt(&key);
        assert!(Arc::ptr_eq(&first, &sibling));
        assert!(!stops.settle(&key, &first, async { false }).await);
        drop(first);
        let retry = stops.attempt(&key);
        assert!(!Arc::ptr_eq(&sibling, &retry));
        assert!(stops.settle(&key, &retry, async { true }).await);
        assert!(
            !stops
                .settle(&key, &sibling, async {
                    panic!("the attached sibling must retain the failed result")
                })
                .await
        );
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct ReplayPage {
    pub(crate) next: Option<u64>,
    pub(crate) finished: usize,
    pub(crate) retained: usize,
}

/// Replay one page under the recovery owner's exclusive admission. Start each
/// pass at zero and use `next` only within that pass. Advance by examined
/// intent ID, including retained rows and other kinds. Drop the storage
/// snapshot before asking the process manager or committing any completion.
pub(crate) async fn replay_page(
    storage: &dyn Storage,
    caller: &Caller,
    processes: &dyn HeldProcessManager,
    clock: &dyn Clock,
    after: u64,
    limit: usize,
) -> Result<ReplayPage> {
    let rows = pending_page(storage, caller, after, limit).await?;
    let mut report = ReplayPage {
        next: rows
            .last()
            .filter(|_| rows.len() == limit)
            .map(|row| row.id),
        ..ReplayPage::default()
    };
    for row in rows {
        if !matches!(row.payload, IntentPayload::ProcessStop { .. }) {
            continue;
        }
        match perform(storage, caller, processes, clock, &row, |_| true).await {
            Ok(()) => report.finished += 1,
            Err(reason) => {
                tracing::warn!(intent_id = row.id, reason, "process.stop intent retained");
                report.retained += 1;
            }
        }
    }
    Ok(report)
}

/// The stops on one settled page, with the cursor of the next page if any.
/// The timer gives each attempt a separate turn. A sequential page could
/// otherwise occupy the ordinary slot for 16 * CANCEL_BOUND (256 s), plus I/O.
pub(crate) struct StopPage {
    pub(crate) stops: VecDeque<StopKey>,
    pub(crate) next: Option<u64>,
}

impl StopPage {
    pub(crate) fn new(rows: Vec<Intent>, after: u64, through: u64, limit: usize) -> Result<Self> {
        check_pending_page(&rows, after, through, limit)?;
        let next = rows
            .last()
            .filter(|row| rows.len() == limit && row.id < through)
            .map(|row| row.id);
        let stops = rows
            .into_iter()
            .filter_map(|row| match row.payload {
                IntentPayload::ProcessStop { run } => Some((row.id, run)),
                _ => None,
            })
            .collect();
        Ok(Self { stops, next })
    }
}

/// Re-read the committed stop through the same attempt owner as live cancellation.
pub(crate) async fn retry_stop(lifecycle: &super::assembly::Lifecycle, key: StopKey) {
    if !lifecycle.stop_cancelled(&key).await {
        tracing::warn!(intent_id = key.0, "process.stop intent retained");
    }
}

async fn pending_page(
    storage: &dyn Storage,
    caller: &Caller,
    after: u64,
    limit: usize,
) -> Result<Vec<Intent>> {
    check_bound(limit)?;
    let view = storage.read(caller.clone()).await?;
    let rows = view.read_pending_intents(after, limit).await?;
    check_pending_page(&rows, after, u64::MAX, limit)?;
    Ok(rows)
}

fn check_pending_page(rows: &[Intent], after: u64, through: u64, limit: usize) -> Result<()> {
    if rows.len() > limit
        || rows
            .iter()
            .any(|row| row.id <= after || row.id > through || row.done_at.is_some())
        || rows.windows(2).any(|pair| pair[0].id >= pair[1].id)
    {
        return Err(StoreError::InvalidIntent(
            "invalid pending intent page".into(),
        ));
    }
    Ok(())
}

async fn perform(
    storage: &dyn Storage,
    caller: &Caller,
    processes: &dyn HeldProcessManager,
    clock: &dyn Clock,
    row: &Intent,
    authorized: impl FnOnce(Option<&ProcessIdentity>) -> bool + Send,
) -> std::result::Result<(), &'static str> {
    let IntentPayload::ProcessStop { run } = &row.payload else {
        return Err("not a stop intent");
    };
    row.payload.validate().map_err(|_| "invalid stop intent")?;
    let identity = recorded_identity(storage, caller, run).await?;
    if !authorized(identity.as_ref()) {
        return Err("stop authority lost");
    }
    if let Some(identity) = identity {
        match processes.stop_identified(&identity, STOP_GRACE).await {
            Ok(IdentifiedStop::Stopped | IdentifiedStop::NotRunning | IdentifiedStop::Replaced) => {
            }
            Err(_) => return Err("identified stop unresolved"),
        }
    }
    let id = row.id;
    let now = clock.now_ms();
    match storage
        .transaction(caller.clone(), Lane::Entities, move |unit| {
            unit.finish_intent(id, now)
        })
        .await
    {
        Ok(FinishOutcome::Finished | FinishOutcome::AlreadyDone) => Ok(()),
        // A later pass reads committed state before repeating any effect.
        Err(_) => Err("process.stop completion unconfirmed"),
    }
}

async fn recorded_identity(
    storage: &dyn Storage,
    caller: &Caller,
    id: &str,
) -> std::result::Result<Option<ProcessIdentity>, &'static str> {
    // Native SQLite hydration compares the detail against runs.local, including
    // both PID and start identity. A projection read error cannot grant authority.
    let view = storage
        .read(caller.clone())
        .await
        .map_err(|_| "run snapshot unavailable")?;
    let record = view
        .get(EntityKind::Run, id)
        .await
        .map_err(|_| "run unreadable")?;
    let Some(Entity::Run(run)) = record.map(|record| record.entity) else {
        return Err("run missing");
    };
    if run.id != id {
        return Err("run ID mismatch");
    }
    // Every lease is asked, so the answer does not rest on the run's task ID.
    if view
        .read_leases()
        .await
        .map_err(|_| "leases unreadable")?
        .iter()
        .any(|lease| lease.run == id)
    {
        return Err("run still holds its lease");
    }
    let pid = run
        .pid
        .filter(|pid| *pid > 0 && i32::try_from(*pid).is_ok())
        .ok_or("invalid recorded PID")?;
    run.process_start
        .as_deref()
        .map(|text| {
            ProcessStart::from_recorded(text)
                .map(|start| ProcessIdentity { pid, start })
                .map_err(|_| "invalid recorded start identity")
        })
        .transpose()
}

#[cfg(test)]
mod tests;
