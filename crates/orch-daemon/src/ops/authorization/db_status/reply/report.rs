use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, Instant};

use orch_core::store::{Caller, attention::DiskSubject, wal::WalBacklog};
use orch_engine::NativeReadError;
use orch_engine::container::StatusSuppliers;
use orch_engine::disk_floor::{FilesystemSpace, floor_bytes};
use orch_engine::maintenance::timer::Job;
use orch_infra::import::preflight::{LegacyState, LegacyStatusError};
use orch_infra::sqlite::{DamagedStatusRecord, StatusFileUnavailable, Synchronous};
use orch_proto::bounded::{BoundedVec, Id};
use orch_proto::error::{ErrorBody, Execution};
use orch_proto::path::WirePath;
use orch_proto::v3::db_status::{
    DbStatusFrame, JournalMode, SyncMode,
    report::{
        CompletedImport, Fact, GenerationReason, ImportRecord, JOBS, JobName, JobReason, JobRun,
        JobRuns, LegacyEntry, LegacyName, LegacyReason, PathReason, Report, ReportFields, RowCount,
        RowCounts, SizeReason, Sizes, Space, SpaceReason, SpaceValue, WalSizeReason,
    },
};
use orch_proto::v3::response::OkFrame3;

use super::{DbStatusBinding, OpContext, unreportable};
use crate::ops::authorization::joined_reads::native_error;

pub(crate) const STATUS_READ_LIMIT: Duration = Duration::from_secs(5);
pub(crate) type StatusRead = (WalBacklog, StatusSuppliers, Space);
type SpaceSample = Pin<Box<dyn Future<Output = Space> + Send>>;
pub(crate) type HostSpace = Box<dyn FnOnce(Instant) -> SpaceSample + Send>;

impl DbStatusBinding {
    pub(crate) async fn report<F>(
        &self,
        project: &str,
        connection: &OpContext,
        request: DbStatusFrame,
        read: impl FnOnce(Caller) -> F,
        commit_seq: impl FnOnce() -> u64,
    ) -> Result<OkFrame3, ErrorBody>
    where
        F: Future<Output = Result<StatusRead, NativeReadError>>,
    {
        let (ordinal, read) = self.admit(project, connection, |authority| {
            (commit_seq(), read(authority.caller.clone()))
        })?;
        let (wal, suppliers, space) = read.await.map_err(status_error)?;
        let report = encode(wal, suppliers, space)?;
        let result = serde_json::value::to_raw_value(&report).map_err(|_| unreportable())?;
        Ok(OkFrame3::applied(request.id, result, ordinal))
    }
}

pub(crate) fn status_error(error: NativeReadError) -> ErrorBody {
    if let NativeReadError::Store(store) = &error
        && let Some(damaged) = DamagedStatusRecord::from_store_error(store)
    {
        // Keep the generic storage classification and replace only its
        // message, using the fixed reason carried by the supplier.
        let original = native_error(error);
        return ErrorBody::new(original.code, &damaged.to_string(), Execution::NotExecuted);
    }
    let mut body = native_error(error);
    body.execution = Execution::NotExecuted;
    body
}

pub(crate) async fn sample_space<F, E>(
    mut sample: impl FnMut(DiskSubject) -> F,
    project: String,
    deadline: Instant,
    now: impl Fn() -> Instant,
) -> Space
where
    F: Future<Output = Result<FilesystemSpace, E>>,
{
    if now() >= deadline {
        return Space {
            data: Fact::Unavailable(SpaceReason::TimedOut),
            workspaces: Fact::Unavailable(SpaceReason::TimedOut),
        };
    }
    let data = sample(DiskSubject::DataDirectory);
    let workspaces = sample(DiskSubject::ProjectWorkspaces { project });
    let settle = |answer| match answer {
        Ok(FilesystemSpace {
            available_bytes,
            total_bytes,
        }) if available_bytes <= total_bytes => Fact::Value(SpaceValue {
            free_bytes: available_bytes,
            floor_bytes: floor_bytes(total_bytes),
        }),
        _ => Fact::Unavailable(SpaceReason::ReadFailed),
    };
    // The disk sampler owns a measurement after a waiter times out. Its
    // worker remains under the disk owner's Stop and join, as for admission.
    let settle_sample = |sample| async {
        match tokio::time::timeout_at(deadline.into(), sample).await {
            Ok(answer) if now() < deadline => settle(answer),
            _ => Fact::Unavailable(SpaceReason::TimedOut),
        }
    };
    let (data, workspaces) = tokio::join!(settle_sample(data), settle_sample(workspaces));
    Space { data, workspaces }
}

fn encode(wal: WalBacklog, suppliers: StatusSuppliers, space: Space) -> Result<Report, ErrorBody> {
    let StatusSuppliers {
        records,
        database_path,
        sizes,
        completed_jobs,
        legacy,
    } = suppliers;
    let facts = records.status;
    let database_path = match WirePath::new(database_path) {
        Ok(path) => Fact::Value(path),
        Err(_) => Fact::Unavailable(PathReason::Unrepresentable),
    };
    let generation = match records.generation {
        Some(value) => Fact::Value(Id::new(value).map_err(|_| unreportable())?),
        None => Fact::Unavailable(GenerationReason::NotRecorded),
    };
    let import_record = match records.import {
        None => ImportRecord::None,
        Some((completed, files)) => {
            let mut names = files
                .iter()
                .map(|file| legacy_name(&file.path))
                .collect::<Result<Vec<_>, _>>()?;
            names.sort();
            ImportRecord::Imported(CompletedImport {
                completed_at_ms: completed.completed_at,
                files: BoundedVec::new(names).map_err(|_| unreportable())?,
            })
        }
    };
    let legacy_changes = match legacy {
        Ok(entries) => {
            let entries = entries
                .into_iter()
                .map(|entry| {
                    let name = legacy_name(entry.name)?;
                    Ok(match entry.state {
                        LegacyState::Unchanged { bytes } => LegacyEntry::Unchanged { name, bytes },
                        LegacyState::Changed { bytes } => LegacyEntry::Changed { name, bytes },
                        LegacyState::Absent => LegacyEntry::Absent { name },
                    })
                })
                .collect::<Result<Vec<_>, ErrorBody>>()?;
            Fact::Value(BoundedVec::new(entries).map_err(|_| unreportable())?)
        }
        Err(error) => Fact::Unavailable(match error {
            LegacyStatusError::NoImport => LegacyReason::NoImport,
            LegacyStatusError::UnsafeEntry => LegacyReason::UnsafeEntry,
            LegacyStatusError::RootChanged => LegacyReason::RootChanged,
            LegacyStatusError::ReadFailed => LegacyReason::ReadFailed,
            LegacyStatusError::TimedOut => LegacyReason::TimedOut,
            LegacyStatusError::LimitReached => LegacyReason::LimitReached,
            LegacyStatusError::Stopped => return Err(status_error(NativeReadError::Stopping)),
        }),
    };
    let oldest_read_ms = wal
        .oldest_read
        .map(|age| u64::try_from(age.as_millis()))
        .transpose()
        .map_err(|_| unreportable())?;
    Report::new(ReportFields {
        tasks: facts.tasks,
        schema_version: facts.schema_version,
        journal_mode: JournalMode::new(facts.journal_mode).map_err(|_| unreportable())?,
        writer_sync: match facts.writer_sync {
            Synchronous::Normal => SyncMode::Normal,
            Synchronous::Full => SyncMode::Full,
        },
        wal_backlog_bytes: wal.bytes,
        oldest_read_ms,
        database_path,
        sizes: Sizes {
            database_bytes: size(sizes.database_bytes)?,
            blob_bytes: size(sizes.blob_bytes)?,
            wal_file_bytes: match sizes.wal_file_bytes {
                Ok(bytes) => Fact::Value(bytes),
                Err(reason) => Fact::Unavailable(match reason {
                    StatusFileUnavailable::Absent => WalSizeReason::Absent,
                    StatusFileUnavailable::ReadFailed => WalSizeReason::ReadFailed,
                    StatusFileUnavailable::TimedOut => WalSizeReason::TimedOut,
                    StatusFileUnavailable::LimitReached => WalSizeReason::LimitReached,
                }),
            },
        },
        generation,
        space,
        row_counts: RowCounts {
            project: rows(records.project_rows)?,
            daemon: rows(records.daemon_rows)?,
        },
        job_runs: JobRuns {
            since_daemon_started: JOBS.map(|job| JobRun {
                job,
                completed_at_ms: match completed_jobs.get(&supplier_job(job)) {
                    Some(&time) => Fact::Value(time),
                    None => Fact::Unavailable(JobReason::NoneSinceStart),
                },
            }),
        },
        import_record,
        legacy_changes,
    })
    .map_err(|_| unreportable())
}

fn size(answer: Result<u64, StatusFileUnavailable>) -> Result<Fact<u64, SizeReason>, ErrorBody> {
    Ok(match answer {
        Ok(bytes) => Fact::Value(bytes),
        Err(reason) => Fact::Unavailable(match reason {
            StatusFileUnavailable::Absent => return Err(unreportable()),
            StatusFileUnavailable::ReadFailed => SizeReason::ReadFailed,
            StatusFileUnavailable::TimedOut => SizeReason::TimedOut,
            StatusFileUnavailable::LimitReached => SizeReason::LimitReached,
        }),
    })
}

fn rows(entries: Vec<(&'static str, u64)>) -> Result<BoundedVec<RowCount, 64>, ErrorBody> {
    let rows = entries
        .into_iter()
        .filter(|(table, _)| *table != "tasks")
        .map(|(table, rows)| {
            Ok(RowCount {
                table: Id::new(table).map_err(|_| unreportable())?,
                rows,
            })
        })
        .collect::<Result<Vec<_>, ErrorBody>>()?;
    BoundedVec::new(rows).map_err(|_| unreportable())
}

fn legacy_name(name: &str) -> Result<LegacyName, ErrorBody> {
    match name {
        "agents/_index.json" => Ok(LegacyName::Agents),
        "context/_index.json" => Ok(LegacyName::Context),
        "goals/_index.json" => Ok(LegacyName::Goals),
        "messages/_index.json" => Ok(LegacyName::Messages),
        "state.json" => Ok(LegacyName::State),
        "tasks/_index.json" => Ok(LegacyName::Tasks),
        _ => Err(unreportable()),
    }
}

fn supplier_job(name: JobName) -> Job {
    match name {
        JobName::LeaseExpiry => Job::LeaseExpiry,
        JobName::PerformIntents => Job::PerformIntents,
        JobName::EvaluateAttention => Job::EvaluateAttention,
        JobName::ExpireRequestKeys => Job::ExpireRequestKeys,
        JobName::ExpireContext => Job::ExpireContext,
        JobName::ExpireMessages => Job::ExpireMessages,
        JobName::CheckpointWal => Job::CheckpointWal,
        JobName::PruneEvents => Job::PruneEvents,
        JobName::SweepBlobs => Job::SweepBlobs,
        JobName::ExpireAttention => Job::ExpireAttention,
        JobName::OptimizeDb => Job::OptimizeDb,
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, collections::BTreeMap};

    use orch_core::store::StoreError;
    use orch_infra::import::{
        completion::{ImportComplete, LegacyFile},
        preflight::LegacyFileStatus,
    };
    use orch_infra::sqlite::{DatabaseRecords, DatabaseStatus, StatusSizes};
    use orch_proto::{
        handshake::{CallerKind, SessionMode},
        path::MAX_PATH_BYTES,
    };

    use super::*;
    use crate::ops::authorization::tests::{PROJECT, session};

    #[tokio::test]
    async fn failed_status_replies_keep_the_four_fixed_damage_names_and_not_executed() {
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let binding = DbStatusBinding::local_owner(&connection, PROJECT);
        let frame = DbStatusFrame::decode(br#"{"id":7,"req":{"op":"db.status","args":{}}}"#)
            .expect("invented status request");
        for (reason, expected) in [
            (DamagedStatusRecord::Generation, "damaged generation"),
            (DamagedStatusRecord::Import, "damaged import record"),
            (
                DamagedStatusRecord::LeaseExpiry,
                "damaged lease expiry record",
            ),
            (DamagedStatusRecord::LeaseLineage, "damaged lease lineage"),
        ] {
            let stored = StoreError::Backend(orch_core::Error::Io {
                context: "synthetic secret from the stored row".into(),
                path: None,
                source: std::io::Error::other(reason),
            });
            let code = super::native_error(NativeReadError::Store(StoreError::Backend(
                orch_core::Error::other("ordinary storage error"),
            )))
            .code;
            let error = binding
                .report(
                    PROJECT,
                    &connection,
                    frame,
                    |_| async { Err(NativeReadError::Store(stored)) },
                    || 93,
                )
                .await
                .expect_err("a damaged snapshot cannot produce any report");
            assert_eq!(error.code, code);
            assert_eq!(error.execution, Execution::NotExecuted);
            assert_eq!(error.message.as_str(), expected);
        }
        let stopped = binding
            .report(
                PROJECT,
                &connection,
                frame,
                |_| std::future::ready(Err(NativeReadError::Stopping)),
                || 93,
            )
            .await
            .expect_err("Stop cannot produce a report");
        assert_eq!(stopped.execution, Execution::NotExecuted);
        assert_eq!(stopped.code, orch_proto::error::ErrorCode::ShuttingDown);
    }

    #[tokio::test]
    async fn an_ordinary_status_backend_failure_is_not_executed() {
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let binding = DbStatusBinding::local_owner(&connection, PROJECT);
        let frame = DbStatusFrame::decode(br#"{"id":7,"req":{"op":"db.status","args":{}}}"#)
            .expect("invented status request");
        let backend = || {
            NativeReadError::Store(StoreError::Backend(orch_core::Error::other(
                "synthetic SQLite statement failure",
            )))
        };
        let original = native_error(backend());
        let error = binding
            .report(
                PROJECT,
                &connection,
                frame,
                |_| std::future::ready(Err(backend())),
                || 93,
            )
            .await
            .expect_err("a backend failure cannot produce a report");
        assert_eq!(error.code, original.code);
        assert_eq!(error.message, original.message);
        assert_eq!(error.execution, Execution::NotExecuted);
    }

    #[test]
    fn status_encoder_keeps_populated_facts_and_distinguishes_absent_from_empty_wal() {
        let paths = ["agents/_index.json", "state.json", "tasks/_index.json"];
        for (wal_file_bytes, expected_wal) in [
            (
                Err(StatusFileUnavailable::Absent),
                Fact::Unavailable(WalSizeReason::Absent),
            ),
            (Ok(0), Fact::Value(0)),
        ] {
            let suppliers = StatusSuppliers {
                records: DatabaseRecords {
                    status: DatabaseStatus {
                        tasks: 3,
                        schema_version: 8,
                        journal_mode: "wal".into(),
                        writer_sync: Synchronous::Normal,
                    },
                    generation: Some("copy-17".into()),
                    project_rows: vec![("tasks", 3), ("runs", 2)],
                    daemon_rows: vec![("projects", 1)],
                    lease_expiry: None,
                    unrecorded_jobs: &[],
                    import: Some((
                        ImportComplete {
                            version: 1,
                            project_id: PROJECT.into(),
                            project_dir_dev: 1,
                            project_dir_ino: 2,
                            completed_at: 17,
                            legacy_files: paths.map(str::to_owned).into(),
                        },
                        paths
                            .into_iter()
                            .rev()
                            .map(|path| LegacyFile {
                                path: path.into(),
                                size: 10,
                                sha256: "a".repeat(64),
                            })
                            .collect(),
                    )),
                },
                database_path: "x".repeat(MAX_PATH_BYTES + 1).into(),
                sizes: StatusSizes {
                    database_bytes: Ok(4096),
                    blob_bytes: Ok(16),
                    wal_file_bytes,
                },
                completed_jobs: BTreeMap::from([(Job::CheckpointWal, 19)]),
                legacy: Ok(vec![
                    LegacyFileStatus {
                        name: paths[0],
                        state: LegacyState::Unchanged { bytes: 10 },
                    },
                    LegacyFileStatus {
                        name: paths[1],
                        state: LegacyState::Changed { bytes: 11 },
                    },
                    LegacyFileStatus {
                        name: paths[2],
                        state: LegacyState::Absent,
                    },
                ]),
            };
            let report = encode(
                WalBacklog {
                    bytes: Some(8192),
                    oldest_read: Some(Duration::from_millis(21)),
                },
                suppliers,
                Space {
                    data: Fact::Value(SpaceValue {
                        free_bytes: 60 << 30,
                        floor_bytes: 5 << 30,
                    }),
                    workspaces: Fact::Unavailable(SpaceReason::ReadFailed),
                },
            )
            .expect("valid populated status");
            let fields = report.fields();
            assert_eq!(
                fields.database_path,
                Fact::Unavailable(PathReason::Unrepresentable)
            );
            assert_eq!(
                fields.generation,
                Fact::Value(Id::new("copy-17").expect("copy id"))
            );
            assert_eq!(fields.sizes.wal_file_bytes, expected_wal);
            assert_eq!(fields.wal_backlog_bytes, Some(8192));
            assert_eq!(fields.oldest_read_ms, Some(21));
            let ImportRecord::Imported(import) = &fields.import_record else {
                panic!("the recorded import must be reported");
            };
            assert_eq!(import.completed_at_ms, 17);
            assert_eq!(
                &*import.files,
                &[LegacyName::Agents, LegacyName::State, LegacyName::Tasks]
            );
            let Fact::Value(legacy) = &fields.legacy_changes else {
                panic!("the recorded file comparison must be reported");
            };
            assert_eq!(
                &**legacy,
                &[
                    LegacyEntry::Unchanged {
                        name: LegacyName::Agents,
                        bytes: 10
                    },
                    LegacyEntry::Changed {
                        name: LegacyName::State,
                        bytes: 11
                    },
                    LegacyEntry::Absent {
                        name: LegacyName::Tasks
                    },
                ]
            );
            for run in &fields.job_runs.since_daemon_started {
                let expected = match run.job {
                    JobName::CheckpointWal => Fact::Value(19),
                    _ => Fact::Unavailable(JobReason::NoneSinceStart),
                };
                assert_eq!(run.completed_at_ms, expected);
            }
        }
    }

    #[tokio::test]
    async fn host_space_uses_dispatch_floors_and_discards_only_the_late_measurement() {
        let started = Instant::now();
        let deadline = started + STATUS_READ_LIMIT;
        let clock = Cell::new(started);
        let measurements = Cell::new(0);
        let space = sample_space(
            |subject| {
                let clock = &clock;
                let measurements = &measurements;
                async move {
                    measurements.set(measurements.get() + 1);
                    match subject {
                        DiskSubject::DataDirectory => Ok::<_, StoreError>(FilesystemSpace {
                            available_bytes: 60 << 30,
                            total_bytes: 1000 << 30,
                        }),
                        DiskSubject::ProjectWorkspaces { project } => {
                            assert_eq!(project, PROJECT);
                            clock.set(deadline);
                            Ok(FilesystemSpace {
                                available_bytes: 3 << 30,
                                total_bytes: 10 << 30,
                            })
                        }
                    }
                }
            },
            PROJECT.into(),
            deadline,
            || clock.get(),
        )
        .await;
        assert_eq!(measurements.get(), 2);
        assert_eq!(
            space.data,
            Fact::Value(SpaceValue {
                free_bytes: 60 << 30,
                floor_bytes: 50 << 30,
            })
        );
        assert_eq!(space.workspaces, Fact::Unavailable(SpaceReason::TimedOut));
    }
}
