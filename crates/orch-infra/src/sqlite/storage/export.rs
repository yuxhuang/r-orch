//! R80's export and R75's standalone backup through the open storage, for the
//! owner alone. Inactive: nothing in the product calls them.
use super::*;
use crate::{
    data_dir::{
        confined::{ConfinedDir, FileAccess},
        destination::{Destination, OpenError},
    },
    sqlite::{
        DeletionExclusion,
        backup::{
            BackupRefusal, BackupRefused, Export, ExportBackup, ExportRefusal, ExportReport,
            Exported, Refused, Settlement, export,
            standalone::{self, Produced, Standalone},
        },
        connection::open_live_keeper,
        restore::is_generation,
    },
};
use rusqlite::OptionalExtension;
use std::{
    io::{self, Read},
    path::Path,
};

#[cfg(test)]
thread_local! {
    /// Runs once on a call that has the turn and is not yet admitted.
    pub(super) static UNADMITTED: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
}

/// The storage's one export or backup at a time, and the stop that seals it
/// (R139). The turn is held until the attempt has settled, and neither waits
/// for it.
#[derive(Default)]
pub(super) struct Exports {
    turn: Arc<tokio::sync::Mutex<()>>,
    /// Orders the seal with the admission of each step. Never held across
    /// I/O, so a stop does not wait on it for an export.
    phase: Mutex<ExportPhase>,
}

#[derive(Default)]
struct ExportPhase {
    sealed: bool,
    /// The admitted call that has not settled, `export` or `backup`, and what
    /// it does now, for a stop that has to say both. The turn alone sets
    /// nothing: a call not yet admitted and a close waiting have it too.
    active: Option<(&'static str, &'static str)>,
}

impl ExportPhase {
    /// The step of the admitted call, which alone asks for steps.
    fn record(&mut self, step: &'static str) {
        if let Some((_, current)) = &mut self.active {
            *current = step;
        }
    }
}

/// An admitted call's turn. Its drop ends the record and then, with the field,
/// gives the turn up.
struct Admitted<'a> {
    exports: &'a Exports,
    _turn: tokio::sync::OwnedMutexGuard<()>,
}

impl Drop for Admitted<'_> {
    fn drop(&mut self) {
        self.exports.phase().active = None;
    }
}

enum TurnRefused {
    Busy,
    Sealed,
}

/// Classify an admitted attempt once, while it still holds the turn. A loss
/// recorded after this observation remains latched for later operations.
fn admitted_refusal<T>(shared: &Shared, exports: &Exports, cause: T, stopped: T, lost: T) -> T {
    let stopping = exports.sealed() || shared.readable().is_err();
    if shared.state.failure().is_some() || shared.memory.budget().failure().is_some() {
        lost
    } else if stopping {
        stopped
    } else {
        cause
    }
}

/// Where a test stands between an admitted call and its storage. Without test
/// support it holds nothing, and every point passes.
struct Seam {
    #[cfg(any(test, feature = "test-support"))]
    hook: std::cell::RefCell<Option<crate::sqlite::test_support::ExportHook>>,
}

impl Seam {
    /// Taken at admission: a close may take the directory before a later point.
    fn of(storage: &SqliteStorage) -> Self {
        #[cfg(not(any(test, feature = "test-support")))]
        let _ = storage;
        Self {
            #[cfg(any(test, feature = "test-support"))]
            hook: std::cell::RefCell::new(
                storage
                    .owner
                    .data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .as_deref()
                    .and_then(crate::sqlite::test_support::take_export_hook),
            ),
        }
    }

    fn reach(&self, shared: &Shared, at: &'static str) -> io::Result<()> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(hook) = self.hook.borrow_mut().as_mut() {
            return hook(&crate::sqlite::test_support::ExportPoint {
                at,
                state: &shared.state,
                memory: &shared.memory,
                closing: &|| shared.readable().is_err(),
            });
        }
        #[cfg(not(any(test, feature = "test-support")))]
        let _ = (shared, at);
        Ok(())
    }
}

impl Exports {
    fn admit(&self, operation: &'static str) -> std::result::Result<Admitted<'_>, TurnRefused> {
        let turn = self.turn.clone().try_lock_owned().map_err(|_| {
            if self.sealed() {
                TurnRefused::Sealed
            } else {
                TurnRefused::Busy
            }
        })?;
        #[cfg(test)]
        if let Some(held) = UNADMITTED.take() {
            held();
        }
        let mut phase = self.phase();
        if phase.sealed {
            return Err(TurnRefused::Sealed);
        }
        phase.active = Some((operation, "starting"));
        Ok(Admitted {
            exports: self,
            _turn: turn,
        })
    }

    fn phase(&self) -> std::sync::MutexGuard<'_, ExportPhase> {
        self.phase
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Admit a step, or refuse it once the stop has begun. A step is wholly
    /// before the seal or wholly after it, the link's included.
    fn proceed(&self, step: &'static str, stopped: impl FnOnce() -> io::Error) -> io::Result<()> {
        let mut phase = self.phase();
        if phase.sealed {
            // What is left is the removal of what the attempt has made.
            phase.record("cleaning up");
            return Err(stopped());
        }
        phase.record(step);
        Ok(())
    }

    /// Record a step that follows the link, which no stop refuses.
    fn settling(&self, step: &'static str) {
        self.phase().record(step);
    }

    fn sealed(&self) -> bool {
        self.phase().sealed
    }

    /// No export starts from here on. A running one starts no further step,
    /// unless its link is already admitted. Waits for no export.
    pub(super) fn seal(&self) {
        self.phase().sealed = true;
    }

    /// The admitted call that has not settled, and its step.
    pub(super) fn pending(&self) -> Option<(&'static str, &'static str)> {
        self.phase().active
    }

    /// Wait, after [`Self::seal`], until no export holds the turn.
    pub(super) async fn settled(&self) {
        drop(self.turn.lock().await);
    }
}

impl SqliteStorage {
    /// Seal backup and export admission before the native owner drains.
    pub fn seal_backup_export(&self) {
        self.seal_exports();
    }

    /// The export or backup that was admitted and has not settled, and the step
    /// it is on, for a stop that has to say what it still waits for.
    pub fn pending_copy(&self) -> Option<(&'static str, &'static str)> {
        self.owner.exports.pending()
    }

    /// Make one backup below `backups/` and give the new directory's name. This
    /// blocks until the attempt has settled, so an async caller runs it on a
    /// blocking thread. It takes the turn that an export takes: a second copy of
    /// either kind, or a call once the stop has begun, is refused at once. A
    /// stop ends a running backup, and closing the storage waits until it has
    /// settled.
    ///
    /// `caller`, `exclusion` and `generation` are as for [`Self::export_to`].
    pub fn backup(
        &self,
        caller: Caller,
        exclusion: &DeletionExclusion,
        generation: &str,
    ) -> std::result::Result<String, BackupRefused> {
        self.backup_job(caller, exclusion, Some(generation), standalone::run)
    }

    /// Make a backup for the joined owner with the agreed generation from the
    /// locked data directory. No generation is accepted from the wire.
    pub fn backup_current_generation(
        &self,
        caller: Caller,
        exclusion: &DeletionExclusion,
    ) -> std::result::Result<String, BackupRefused> {
        self.backup_job(caller, exclusion, None, standalone::run)
    }

    /// `produce` is the measurement seam.
    #[cfg(test)]
    pub(in crate::sqlite) fn backup_with(
        &self,
        caller: Caller,
        exclusion: &DeletionExclusion,
        generation: &str,
        produce: impl FnOnce(&Standalone<'_>) -> Produced,
    ) -> std::result::Result<String, BackupRefused> {
        self.backup_job(caller, exclusion, Some(generation), produce)
    }

    fn backup_job(
        &self,
        caller: Caller,
        exclusion: &DeletionExclusion,
        generation: Option<&str>,
        produce: impl FnOnce(&Standalone<'_>) -> Produced,
    ) -> std::result::Result<String, BackupRefused> {
        // Nothing has been made while these refuse.
        let refuse = |why| BackupRefused { why, left: None };
        outbound::owner(&caller).map_err(|_| refuse(BackupRefusal::NotOwner))?;
        if generation.is_some_and(|id| !is_generation(id)) {
            return Err(refuse(BackupRefusal::Generation));
        }
        let exports = &self.owner.exports;
        let shared = &self.owner.shared;
        // Declared first, so dropped last: the record and the turn outlast the
        // keeper and this call's hold on the directory.
        let _turn = exports.admit("backup").map_err(|error| {
            refuse(match error {
                TurnRefused::Busy => BackupRefusal::Busy,
                TurnRefused::Sealed if shared.readable().is_ok() => BackupRefusal::Sealed,
                TurnRefused::Sealed => BackupRefusal::Unavailable,
            })
        })?;
        let run = || {
            let seam = Seam::of(self);
            let proceed = |step| {
                #[cfg(test)]
                crate::sqlite::backup::probe(crate::sqlite::backup::Phase::Step(step))?;
                seam.reach(shared, step)?;
                exports.proceed(step, || io::Error::other(BackupRefusal::Stopped))
            };
            let step_failed = |error| refuse(standalone::refusal(&SqliteError::Io(error)));
            seam.reach(shared, "admitted").map_err(step_failed)?;
            shared
                .available()
                .map_err(|_| refuse(BackupRefusal::Unavailable))?;
            seam.reach(shared, "taking the directory")
                .map_err(step_failed)?;
            let data = self
                .owner
                .data
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
                // Only a close takes it.
                .ok_or_else(|| refuse(BackupRefusal::Unavailable))?;
            proceed("checking the write-ahead log").map_err(step_failed)?;
            seam.reach(shared, "setting up the keeper")
                .map_err(step_failed)?;
            // Held from before the live source opens until the attempt has settled.
            let keeper = open_live_keeper(&data, &shared.memory, &proceed).map_err(|error| {
                shared.state.observe(FailureSource::Tool, &error);
                tracing::warn!(%error, "backup could not hold the database open");
                refuse(standalone::refusal(&error))
            })?;
            seam.reach(shared, "keeper ready").map_err(step_failed)?;
            // The writer may have gone while the keeper was set up.
            shared
                .available()
                .map_err(|_| refuse(BackupRefusal::Unavailable))?;
            let stored_generation;
            let generation = match generation {
                Some(id) => id,
                None => {
                    proceed("checking the generation").map_err(step_failed)?;
                    stored_generation = seam
                        .reach(shared, "reading the generation")
                        .map_err(SqliteError::Io)
                        .and_then(|()| backup_generation(&data, &keeper))
                        .map_err(|error| {
                            shared.state.observe(FailureSource::Tool, &error);
                            tracing::warn!(%error, "backup could not read the stored generation");
                            refuse(BackupRefusal::Failed)
                        })?
                        .ok_or_else(|| refuse(BackupRefusal::Generation))?;
                    &stored_generation
                }
            };
            let job = Standalone {
                data: &data,
                project: &caller.project,
                generation,
                exclusion,
                keeper: &keeper,
                state: &shared.state,
                proceed: &proceed,
            };
            produce(&job).map(|copy| copy.directory).map_err(|failed| {
                let failed = *failed;
                let left = failed.cleanup.map(|left| {
                    tracing::warn!(error = %left, "backup removal unconfirmed");
                    left.directory
                });
                tracing::warn!(error = %failed.cause, "backup refused");
                let why = standalone::refusal(&failed.cause);
                BackupRefused { why, left }
            })
        };
        run().map_err(|mut error: BackupRefused| {
            error.why = admitted_refusal(
                shared,
                exports,
                error.why,
                BackupRefusal::Stopped,
                BackupRefusal::Unavailable,
            );
            error
        })
    }

    /// Write the project's archive to `to`. This blocks until the archive is
    /// settled, so an async caller runs it on a blocking thread. A second call
    /// meanwhile, or a call once the stop has begun, is refused at once. A stop
    /// ends an export whose link is not yet admitted, and closing the storage
    /// waits until the export has settled.
    ///
    /// The caller's project is supplied by the owner boundary and must match
    /// the pinned source catalogue before a stored retry key can be disclosed.
    /// `generation` is the stored id of the data directory, and `workspaces` the
    /// project's opened workspaces directory. `started` is given R80's notice
    /// before any copy is made, and its failure stops the export. A backup still
    /// takes `exclusion`, the one the daemon's blob deletion takes.
    pub fn export_to(
        &self,
        caller: Caller,
        exclusion: &DeletionExclusion,
        generation: &str,
        workspaces: &ConfinedDir,
        to: &Path,
        started: impl FnOnce(&str) -> io::Result<()>,
    ) -> std::result::Result<ExportReport, Refused> {
        self.export_job(
            caller,
            exclusion,
            Some(generation),
            || Ok(workspaces),
            to,
            started,
        )
    }

    /// [`Self::export_to`] for the joined owner, with the agreed generation
    /// from the locked data directory, as
    /// [`Self::backup_current_generation`] takes it. `workspaces` opens the
    /// served project's directory, and only an admitted call runs it.
    pub fn export_current_generation(
        &self,
        caller: Caller,
        exclusion: &DeletionExclusion,
        workspaces: impl FnOnce() -> io::Result<ConfinedDir>,
        to: &Path,
        started: impl FnOnce(&str) -> io::Result<()>,
    ) -> std::result::Result<ExportReport, Refused> {
        self.export_job(caller, exclusion, None, workspaces, to, started)
    }

    fn export_job<W: std::borrow::Borrow<ConfinedDir>>(
        &self,
        caller: Caller,
        exclusion: &DeletionExclusion,
        generation: Option<&str>,
        workspaces: impl FnOnce() -> io::Result<W>,
        to: &Path,
        started: impl FnOnce(&str) -> io::Result<()>,
    ) -> std::result::Result<ExportReport, Refused> {
        // Nothing has been made while these refuse.
        let refuse = |why| Refused {
            why,
            backup_removed: true,
            backup_name: None,
        };
        outbound::owner(&caller).map_err(|_| refuse(ExportRefusal::NotOwner))?;
        let exports = &self.owner.exports;
        let shared = &self.owner.shared;
        // Declared first, so dropped last: the record and the turn outlast the
        // keeper and this call's hold on the directory.
        let _turn = exports.admit("export").map_err(|error| {
            refuse(match error {
                TurnRefused::Busy => ExportRefusal::Busy,
                TurnRefused::Sealed if shared.readable().is_ok() => ExportRefusal::Sealed,
                TurnRefused::Sealed => ExportRefusal::Unavailable,
            })
        })?;
        let run = || {
            let seam = Seam::of(self);
            let proceed = |step| {
                #[cfg(test)]
                crate::sqlite::backup::probe(crate::sqlite::backup::Phase::Step(step))?;
                seam.reach(shared, step)?;
                exports.proceed(step, || io::Error::other(ExportRefusal::Stopped))
            };
            let settling = |step| exports.settling(step);
            let step_failed = |error: io::Error| {
                refuse(export_step_refusal(&error).unwrap_or(ExportRefusal::Unavailable))
            };
            seam.reach(shared, "admitted").map_err(step_failed)?;
            shared
                .available()
                .map_err(|_| refuse(ExportRefusal::Unavailable))?;
            seam.reach(shared, "taking the directory")
                .map_err(step_failed)?;
            let data = self
                .owner
                .data
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
                // Only a close takes it.
                .ok_or_else(|| refuse(ExportRefusal::Unavailable))?;
            proceed("opening the destination").map_err(step_failed)?;
            let destination = Destination::open(&data, to).map_err(|error| match error {
                OpenError::Fault(fault) => refuse(ExportRefusal::Destination(fault)),
                OpenError::Io(error) => {
                    tracing::warn!(%error, "export destination could not be opened");
                    refuse(ExportRefusal::Failed)
                }
            })?;
            proceed("checking the write-ahead log").map_err(step_failed)?;
            seam.reach(shared, "setting up the keeper")
                .map_err(step_failed)?;
            // Held from before the live source opens until the attempt has settled.
            // While it is open, no close of the source or of a storage connection
            // is the last one, and its own close never checkpoints.
            let keeper = open_live_keeper(&data, &shared.memory, &proceed).map_err(|error| {
                shared.state.observe(FailureSource::Tool, &error);
                tracing::warn!(%error, "export could not hold the database open");
                refuse(match &error {
                    SqliteError::Io(error) => {
                        export_step_refusal(error).unwrap_or(ExportRefusal::Failed)
                    }
                    _ => ExportRefusal::Failed,
                })
            })?;
            seam.reach(shared, "keeper ready").map_err(step_failed)?;
            // The writer may have gone while the keeper was set up.
            shared
                .available()
                .map_err(|_| refuse(ExportRefusal::Unavailable))?;
            let stored_generation;
            let generation = match generation {
                Some(id) => id,
                None => {
                    proceed("checking the generation").map_err(step_failed)?;
                    stored_generation = seam
                        .reach(shared, "reading the generation")
                        .map_err(SqliteError::Io)
                        .and_then(|()| backup_generation(&data, &keeper))
                        .map_err(|error| {
                            shared.state.observe(FailureSource::Tool, &error);
                            tracing::warn!(%error, "export could not read the stored generation");
                            refuse(ExportRefusal::Failed)
                        })?
                        .ok_or_else(|| refuse(ExportRefusal::Generation))?;
                    &stored_generation
                }
            };
            let workspaces = workspaces().map_err(|error| {
                tracing::warn!(%error, "export could not open the workspaces directory");
                refuse(ExportRefusal::Failed)
            })?;
            let job = Export {
                data: &data,
                project: &caller.project,
                state: &shared.state,
                exclusion,
                generation,
                workspaces: workspaces.borrow(),
                destination: &destination,
                keeper: &keeper,
                proceed: &proceed,
                settling: &settling,
            };
            export(&job, started).map(report).map_err(|stopped| {
                tracing::warn!(error = %stopped, "export refused");
                Refused {
                    why: stopped.why,
                    backup_removed: stopped.backup_removed,
                    backup_name: stopped.backup_name,
                }
            })
        };
        run().map_err(|mut error: Refused| {
            error.why = admitted_refusal(
                shared,
                exports,
                error.why,
                ExportRefusal::Stopped,
                ExportRefusal::Unavailable,
            );
            error
        })
    }
}

fn export_step_refusal(error: &io::Error) -> Option<ExportRefusal> {
    error.get_ref()?.downcast_ref::<ExportRefusal>().cloned()
}

/// The row projection and the confined file read are both bounded before data
/// is brought into memory. A malformed or absent identity authorizes no copy.
fn backup_generation(data: &DataDir, keeper: &ConnectionHandle<'_>) -> Result<Option<String>> {
    let stored = keeper
        .query_row(
            "SELECT CASE WHEN typeof(value) = 'text' AND octet_length(value) = 21
                         THEN CAST(value AS BLOB) END
               FROM daemon_config WHERE key = 'generation'",
            [],
            |row| row.get::<_, Option<Vec<u8>>>(0),
        )
        .optional()?
        .flatten();
    let Some(stored) = stored
        .and_then(|id| String::from_utf8(id).ok())
        .filter(|id| is_generation(id))
    else {
        return Ok(None);
    };
    let Ok(file) = data
        .root()
        .open_file_no_mount("generation", FileAccess::Untrusted)
    else {
        return Ok(None);
    };
    let mut bytes = Vec::with_capacity(stored.len() + 1);
    if file.take(22).read_to_end(&mut bytes).is_err() || bytes != stored.as_bytes() {
        return Ok(None);
    }
    Ok(Some(stored))
}

fn report(exported: Exported) -> ExportReport {
    let backup = match exported.settlement {
        Settlement::Complete => ExportBackup::Removed,
        Settlement::BackupLeft { directory, cleanup } => {
            tracing::warn!(error = %cleanup, backup = %directory, "export backup not removed");
            ExportBackup::CleanupFailed { name: directory }
        }
        Settlement::Unconfirmed {
            directory,
            publication,
        } => {
            tracing::warn!(error = %publication, backup = %directory, "export not confirmed");
            ExportBackup::PublicationUnconfirmed { name: directory }
        }
        Settlement::Unproven { directory } => ExportBackup::Retained { name: directory },
    };
    ExportReport {
        bytes: exported.bytes,
        manifest_sha256: exported.manifest_digest,
        backup,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blob::BlobHash;

    #[test]
    fn the_report_distinguishes_confirmed_retention_from_uncertain_publication() {
        let name = String::from("synthetic-export");
        let as_report = |settlement| {
            report(Exported {
                bytes: 1,
                manifest_digest: BlobHash::of(b"synthetic"),
                settlement,
            })
        };
        let unproven = as_report(Settlement::Unproven {
            directory: name.clone(),
        });
        assert_eq!(
            unproven.backup,
            ExportBackup::Retained { name: name.clone() }
        );
        assert_eq!(unproven.notice(), Some(crate::sqlite::backup::KEPT_NOTICE));
        let unconfirmed = as_report(Settlement::Unconfirmed {
            directory: name.clone(),
            publication: io::Error::other("synthetic link or sync failure").into(),
        });
        assert_eq!(
            unconfirmed.backup,
            ExportBackup::PublicationUnconfirmed { name }
        );
        assert_eq!(
            unconfirmed.notice(),
            Some("note: the archive may have been written and the temporary backup was kept")
        );
    }
}
