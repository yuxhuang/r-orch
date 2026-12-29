use std::path::PathBuf;

use super::*;
use crate::import::{
    completion::{ImportComplete, LegacyFile},
    preflight::observe_legacy_files,
};
use crate::sqlite::storage::status::import_record;

type Baseline = (ImportComplete, Vec<LegacyFile>);
type AcceptanceState = (Baseline, Option<State>);

impl SqliteStorage {
    /// Accept the current 1.0 files for a finished import and durably save
    /// dispatch off in the same transaction (R121).
    ///
    /// Only a confirmed `synchronous=FULL` `COMMIT` returns `Ok(())`. A visible
    /// read-back after a sync or unclassified commit error is refused, and the
    /// error states that the write may have committed. A retryable `SQLITE_BUSY`
    /// on `COMMIT` aborts and rolls back instead of retrying with a stale
    /// pre-commit observation.
    ///
    /// Residual concurrency boundary: the pre-commit re-observation holds
    /// bounded descriptors through the walk and revalidates identity, metadata,
    /// content hashes and recorded absences immediately before `COMMIT`, but
    /// SQLite cannot make a filesystem scan atomic with `COMMIT` against an
    /// unrelated local writer. The startup caller must supply its admitted
    /// project root and retain both ownership locks through settlement. An
    /// error must refuse startup, even if the write's outcome could not be
    /// determined. Dropping the wait after admission can lose the answer while
    /// the writer still settles the operation.
    /// With the legacy lock held, a hand edit after the final recheck that
    /// leaves different bytes makes the next ordinary start refuse and name
    /// the changed file.
    pub async fn accept_legacy_change(&self, caller: Caller, root: PathBuf) -> store::Result<()> {
        super::super::outbound::owner(&caller)?;
        let baseline = self
            .snapshot(caller.clone())
            .await?
            .call(|view| finished_import(view.tx, &view.caller.project))
            .await?;
        let (root, observed, baseline) = tokio::task::spawn_blocking(move || {
            let observed = observe_legacy_files(&root, &baseline.1)
                .map_err(|error| backend(&format!("cannot read the 1.0 baseline: {error}")))?;
            Ok::<_, StoreError>((root, observed, baseline))
        })
        .await
        .map_err(|_| backend("the read of the 1.0 baseline was lost"))??;

        let staged = Arc::new(AcceptanceEvidence::default());
        let write = staged.clone();
        let evidence = staged.clone();
        let (result, settlement) = self
            .daemon_write_settled_once(
                caller,
                store::Lane::Maintenance,
                Box::new(move |unit| {
                    let project = &unit.caller.project;
                    let apply = || {
                        if finished_import(unit.tx, project)? != baseline {
                            return Err(backend("the recorded 1.0 baseline changed").into());
                        }
                        let replacement = observed.baseline(&baseline.1);
                        replace_files(unit.tx, &baseline, &replacement)?;
                        let dispatch =
                            replace(unit.tx, read(unit.tx)?, false, OriginChange::Preserve, true)?;
                        let after = (baseline.0.clone(), replacement);
                        if finished_import(unit.tx, project)? != after {
                            return Err(backend("the new 1.0 baseline did not persist").into());
                        }
                        // Reobserve after both writes, while failure still rolls
                        // them back together.
                        let current =
                            observe_legacy_files(&root, &baseline.1).map_err(|error| {
                                backend(&format!("cannot recheck the 1.0 baseline: {error}"))
                            })?;
                        if current != observed {
                            return Err(backend("the 1.0 files changed during acceptance").into());
                        }
                        let _ = write
                            .pair
                            .set(((baseline, dispatch.before), (after, Some(dispatch.after))));
                        Ok(())
                    };
                    unit.observed(apply())
                }),
                staged,
            )
            .await;
        confirm_durable(result, settlement, evidence.is_equal())
    }
}

fn confirm_durable(
    result: store::Result<()>,
    settlement: Option<Settlement>,
    equal: bool,
) -> store::Result<()> {
    let uncertain =
        || backend("legacy acceptance durability is not confirmed; the write may have committed");
    match (result, settlement) {
        (Ok(()), Some(settlement)) if settlement.attempted == WriteOutcome::Committed => Ok(()),
        (Ok(()), _) => Err(uncertain()),
        (Err(_), Some(settlement))
            if settlement.commit_attempted
                && settlement.attempted == WriteOutcome::Unknown
                && (settlement.settled != WriteOutcome::RolledBack
                    || settlement.retry_code == Some(RetryCode::Io)
                    || equal) =>
        {
            Err(uncertain())
        }
        (Err(error), _) => Err(error),
    }
}

fn finished_import(tx: &Transaction<'_>, project: &str) -> Result<Baseline> {
    let unfinished: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM daemon_config WHERE key=?1)",
        [format!("import:{project}")],
        |row| row.get(0),
    )?;
    if unfinished {
        return Err(backend("legacy acceptance requires a finished import").into());
    }
    import_record(tx, project)?.ok_or_else(|| backend("no finished import to accept").into())
}

fn replace_files(tx: &Transaction<'_>, before: &Baseline, after: &[LegacyFile]) -> Result<()> {
    for (previous, current) in before.1.iter().zip(after).filter(|(a, b)| a != b) {
        let changed = tx.execute(
            "UPDATE import_manifest SET entity_id=?1, source_sha256=?2
             WHERE project_id=?3 AND entity='legacy_file_v1' AND entity_id=?4",
            params![
                current.entity_id().map_err(backend)?,
                current.sha256,
                before.0.project_id,
                previous.entity_id().map_err(backend)?,
            ],
        )?;
        if changed != 1 {
            return Err(backend("the recorded 1.0 file disappeared").into());
        }
    }
    Ok(())
}

#[derive(Default)]
struct AcceptanceEvidence {
    pair: OnceLock<(AcceptanceState, AcceptanceState)>,
}

impl AcceptanceEvidence {
    fn is_equal(&self) -> bool {
        self.pair
            .get()
            .is_some_and(|(before, after)| before == after)
    }
}

#[async_trait]
impl Evidence for AcceptanceEvidence {
    async fn committed(&self, snapshot: &Snapshot) -> store::Result<bool> {
        let found = snapshot
            .call(|view| {
                Ok((
                    finished_import(view.tx, &view.caller.project)?,
                    read(view.tx)?,
                ))
            })
            .await?;
        let (before, after) = self
            .pair
            .get()
            .ok_or_else(|| backend("no staged legacy acceptance"))?;
        if &found == before {
            Ok(false)
        } else if &found == after {
            Ok(true)
        } else {
            Err(backend("undecided legacy acceptance"))
        }
    }
}

#[cfg(test)]
mod tests;
