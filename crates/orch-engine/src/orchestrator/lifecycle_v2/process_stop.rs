//! Inactive R28 replay. The committed intent and its named run supply stop
//! authority after the cancellation transaction releases the lease. A run that
//! still holds a lease is not signalled, and its intent stays pending.

use std::time::Duration;

use orch_core::{
    clock::Clock,
    process::{HeldProcessManager, IdentifiedStop, ProcessIdentity, ProcessStart},
    store::{
        Caller, Entity, EntityKind, Lane, Result, Storage, StorageExt, StoreError,
        intents::{FinishOutcome, IntentPayload, check_bound},
    },
};

const STOP_GRACE: Duration = Duration::from_secs(5);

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
    check_bound(limit)?;
    let view = storage.read(caller.clone()).await?;
    let rows = view.read_pending_intents(after, limit).await?;
    if rows.len() > limit
        || rows
            .iter()
            .any(|row| row.id <= after || row.done_at.is_some())
        || rows.windows(2).any(|pair| pair[0].id >= pair[1].id)
    {
        return Err(StoreError::InvalidIntent(
            "invalid pending intent page".into(),
        ));
    }
    let mut report = ReplayPage {
        next: rows
            .last()
            .filter(|_| rows.len() == limit)
            .map(|row| row.id),
        ..ReplayPage::default()
    };
    drop(view);

    for row in rows {
        let IntentPayload::ProcessStop { ref run } = row.payload else {
            continue;
        };
        let id = row.id;
        let evidence = if row.payload.validate().is_ok() {
            recorded_identity(storage, caller, run).await
        } else {
            Err("invalid stop intent")
        };
        let result = match evidence {
            Ok(None) => Ok(()), // An agreeing legacy PID has no start authority.
            Ok(Some(identity)) => match processes.stop_identified(&identity, STOP_GRACE).await {
                Ok(
                    IdentifiedStop::Stopped | IdentifiedStop::NotRunning | IdentifiedStop::Replaced,
                ) => Ok(()),
                Err(_) => Err("identified stop unresolved"),
            },
            Err(reason) => Err(reason),
        };
        if let Err(reason) = result {
            tracing::warn!(intent_id = id, reason, "process.stop intent retained");
            report.retained += 1;
            continue;
        }
        let now = clock.now_ms();
        match storage
            .transaction(caller.clone(), Lane::Entities, move |unit| {
                unit.finish_intent(id, now)
            })
            .await
        {
            Ok(FinishOutcome::Finished | FinishOutcome::AlreadyDone) => report.finished += 1,
            Err(_) => {
                // This includes an unknown commit outcome. A later pass reads
                // committed state before repeating any effect.
                tracing::warn!(intent_id = id, "process.stop completion unconfirmed");
                report.retained += 1;
            }
        }
    }
    Ok(report)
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
