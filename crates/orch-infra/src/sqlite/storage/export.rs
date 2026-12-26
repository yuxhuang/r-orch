//! R80's export through the open storage, for the owner alone. Inactive:
//! nothing in the product calls it.
use super::*;
use crate::{
    data_dir::{
        confined::ConfinedDir,
        destination::{Destination, OpenError},
    },
    sqlite::{
        DeletionExclusion,
        backup::{
            Export, ExportBackup, ExportRefusal, ExportReport, Exported, Refused, Settlement,
            export,
        },
    },
};
use std::{io, path::Path};

impl SqliteStorage {
    /// Write the project's archive to `to`. This blocks until the archive is
    /// settled, so an async caller runs it on a blocking thread.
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
        let destination = Destination::open(&data, to).map_err(|error| match error {
            OpenError::Fault(fault) => refuse(ExportRefusal::Destination(fault)),
            OpenError::Io(error) => {
                tracing::warn!(%error, "export destination could not be opened");
                refuse(ExportRefusal::Failed)
            }
        })?;
        let job = Export {
            data: &data,
            project: &caller.project,
            state: &shared.state,
            exclusion,
            generation,
            workspaces,
            destination: &destination,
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
