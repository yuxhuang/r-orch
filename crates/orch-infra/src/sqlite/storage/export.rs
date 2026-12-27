//! R80's export and R75's standalone backup through the open storage, for the
//! owner alone. Inactive: nothing in the product calls them.
use super::*;
use crate::{
    data_dir::{
        confined::ConfinedDir,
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
use std::{io, path::Path};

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

impl Exports {
    /// `None`: another export or backup holds the turn, or the stop has begun.
    fn admit(&self, operation: &'static str) -> Option<Admitted<'_>> {
        let turn = self.turn.clone().try_lock_owned().ok()?;
        #[cfg(test)]
        if let Some(held) = UNADMITTED.take() {
            held();
        }
        let mut phase = self.phase();
        if phase.sealed {
            return None;
        }
        phase.active = Some((operation, "starting"));
        Some(Admitted {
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
    fn proceed(&self, step: &'static str) -> io::Result<()> {
        let mut phase = self.phase();
        if phase.sealed {
            // What is left is the removal of what the attempt has made.
            phase.record("cleaning up");
            return Err(io::Error::other(ExportRefusal::Unavailable));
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
        self.backup_with(caller, exclusion, generation, standalone::run)
    }

    /// `produce` is the measurement seam.
    pub(in crate::sqlite) fn backup_with(
        &self,
        caller: Caller,
        exclusion: &DeletionExclusion,
        generation: &str,
        produce: impl FnOnce(&Standalone<'_>) -> Produced,
    ) -> std::result::Result<String, BackupRefused> {
        // Nothing has been made while these refuse.
        let refuse = |why| BackupRefused { why, left: None };
        outbound::owner(&caller).map_err(|_| refuse(BackupRefusal::NotOwner))?;
        if !is_generation(generation) {
            return Err(refuse(BackupRefusal::Generation));
        }
        let exports = &self.owner.exports;
        // Declared first, so dropped last: the record and the turn outlast the
        // keeper and this call's hold on the directory.
        let _turn = exports
            .admit("backup")
            .ok_or_else(|| refuse(BackupRefusal::Unavailable))?;
        let shared = &self.owner.shared;
        shared
            .available()
            .map_err(|_| refuse(BackupRefusal::Unavailable))?;
        let data = self
            .owner
            .data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .ok_or_else(|| refuse(BackupRefusal::Unavailable))?;
        let proceed = |step| {
            #[cfg(test)]
            crate::sqlite::backup::probe(crate::sqlite::backup::Phase::Step(step))?;
            exports.proceed(step)
        };
        proceed("checking the write-ahead log").map_err(|_| refuse(BackupRefusal::Unavailable))?;
        // Held from before the live source opens until the attempt has settled.
        let keeper = open_live_keeper(&data, &shared.memory, &proceed).map_err(|error| {
            shared.state.observe(FailureSource::Tool, &error);
            tracing::warn!(%error, "backup could not hold the database open");
            refuse(match shared.state.failure() {
                None if !exports.sealed() => BackupRefusal::Failed,
                _ => BackupRefusal::Unavailable,
            })
        })?;
        // The writer may have gone while the keeper was set up.
        shared
            .available()
            .map_err(|_| refuse(BackupRefusal::Unavailable))?;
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
            // A step that the stop refused surfaces as an ordinary error.
            let why = if exports.sealed() {
                BackupRefusal::Unavailable
            } else {
                standalone::refusal(&failed.cause)
            };
            BackupRefused { why, left }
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
        // Nothing has been made while these refuse.
        let refuse = |why| Refused {
            why,
            backup_removed: true,
            backup_name: None,
        };
        outbound::owner(&caller).map_err(|_| refuse(ExportRefusal::NotOwner))?;
        let exports = &self.owner.exports;
        // Declared first, so dropped last: the record and the turn outlast the
        // keeper and this call's hold on the directory.
        let _turn = exports
            .admit("export")
            .ok_or_else(|| refuse(ExportRefusal::Unavailable))?;
        let shared = &self.owner.shared;
        shared
            .available()
            .map_err(|_| refuse(ExportRefusal::Unavailable))?;
        let data = self
            .owner
            .data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .ok_or_else(|| refuse(ExportRefusal::Unavailable))?;
        let proceed = |step| {
            #[cfg(test)]
            crate::sqlite::backup::probe(crate::sqlite::backup::Phase::Step(step))?;
            exports.proceed(step)
        };
        let settling = |step| exports.settling(step);
        let unavailable = |_| refuse(ExportRefusal::Unavailable);
        proceed("opening the destination").map_err(unavailable)?;
        let destination = Destination::open(&data, to).map_err(|error| match error {
            OpenError::Fault(fault) => refuse(ExportRefusal::Destination(fault)),
            OpenError::Io(error) => {
                tracing::warn!(%error, "export destination could not be opened");
                refuse(ExportRefusal::Failed)
            }
        })?;
        proceed("checking the write-ahead log").map_err(unavailable)?;
        // Held from before the live source opens until the attempt has settled.
        // While it is open, no close of the source or of a storage connection
        // is the last one, and its own close never checkpoints.
        let keeper = open_live_keeper(&data, &shared.memory, &proceed).map_err(|error| {
            shared.state.observe(FailureSource::Tool, &error);
            tracing::warn!(%error, "export could not hold the database open");
            refuse(match shared.state.failure() {
                None if !exports.sealed() => ExportRefusal::Failed,
                _ => ExportRefusal::Unavailable,
            })
        })?;
        // The writer may have gone while the keeper was set up.
        shared
            .available()
            .map_err(|_| refuse(ExportRefusal::Unavailable))?;
        let job = Export {
            data: &data,
            project: &caller.project,
            state: &shared.state,
            exclusion,
            generation,
            workspaces,
            destination: &destination,
            keeper: &keeper,
            proceed: &proceed,
            settling: &settling,
        };
        match export(&job, started) {
            Ok(exported) => Ok(report(exported)),
            Err(stopped) => {
                tracing::warn!(error = %stopped, "export refused");
                // Damage that this export found, or any other latch, outranks
                // the error it surfaced as.
                let why = match shared.state.failure() {
                    Some(_) => ExportRefusal::Unavailable,
                    None => stopped.why,
                };
                Err(Refused {
                    why,
                    backup_removed: stopped.backup_removed,
                    backup_name: stopped.backup_name,
                })
            }
        }
    }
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
