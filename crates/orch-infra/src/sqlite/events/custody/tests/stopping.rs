//! The ordered stop and the start after it (R139) on the real custody, producer
//! and storage. Every fault is injected at the writer's commit seam, in the
//! database or in the record file; nothing here waits for a sleep to prove an
//! order.

mod timing;

use super::super::stop::{
    BeforeStep, RecoverError, Recovery, RecoveryProbe, StopReport, StopTiming, recover,
    recover_stop_record, recover_with, stop, stop_with,
};
use super::*;
use crate::data_dir::stop_record::{self, RetireError, RetireStep, Step, StopRange};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, mpsc};
use std::time::Instant;
use tokio::sync::oneshot;

/// Long enough for every step of a stop that nothing holds back.
pub(super) const AMPLE: Duration = Duration::from_secs(10);
/// A deadline that a held or refused writer is meant to pass.
pub(super) const SHORT: Duration = Duration::from_millis(200);

pub(super) fn open(fx: &Fixture, options: StorageOptions) -> (SqliteStorage, EventProducer) {
    let storage = SqliteStorage::open(fx.data.clone(), options).unwrap();
    let producer = EventProducer::new(storage.clone(), EventProducerOptions::default());
    (storage, producer)
}

pub(super) async fn halt(
    fx: &Fixture,
    storage: &SqliteStorage,
    producer: &EventProducer,
    claims: &mut [Custody],
    drain: Duration,
    bound: Duration,
) -> StopReport {
    let now = Instant::now();
    let stopping = stop(
        storage,
        producer,
        |_| {
            claims
                .iter_mut()
                .filter_map(Custody::stop_numbering)
                .collect()
        },
        fx.data.clone(),
        StopTiming {
            drain: now + drain,
            bound: now + bound,
            reads_done: None,
        },
    );
    tokio::time::timeout(WATCHDOG, stopping)
        .await
        .expect("the stop is bounded")
}

/// `halt` with `before` run ahead of each step of the publication.
async fn halt_with(
    fx: &Fixture,
    storage: &SqliteStorage,
    producer: &EventProducer,
    claims: &mut [Custody],
    bound: Duration,
    before: BeforeStep,
    reads_done: Option<(Instant, oneshot::Receiver<()>)>,
) -> StopReport {
    let now = Instant::now();
    let stopping = stop_with(
        storage,
        producer,
        |_| {
            claims
                .iter_mut()
                .filter_map(Custody::stop_numbering)
                .collect()
        },
        fx.data.clone(),
        StopTiming {
            drain: now + SHORT,
            bound: now + bound,
            reads_done,
        },
        before,
    );
    tokio::time::timeout(WATCHDOG, stopping)
        .await
        .expect("the stop is bounded")
}

/// A gap row that no read accepts, so nothing is proven about the run.
fn damage(fx: &Fixture, run: &'static str) {
    fx.write(move |tx| {
        tx.execute("INSERT INTO run_event_gaps VALUES ('p',?1,0,-1)", [run])?;
        Ok(())
    })
    .unwrap();
}

fn repair(fx: &Fixture, run: &'static str) {
    fx.write(move |tx| {
        tx.execute("DELETE FROM run_event_gaps WHERE run_id=?1", [run])?;
        Ok(())
    })
    .unwrap();
}

/// Occupies the only blocking slot of the runtime until the returned sender
/// is used or dropped.
async fn hold_blocking_slot() -> mpsc::Sender<()> {
    let (release, released) = mpsc::channel::<()>();
    let (entering, entered) = tokio::sync::oneshot::channel();
    tokio::task::spawn_blocking(move || {
        let _ = entering.send(());
        let _ = released.recv_timeout(WATCHDOG * 2);
    });
    entered.await.unwrap();
    // The control of this fixture: further blocking work only queues.
    let queued = tokio::task::spawn_blocking(|| ());
    assert!(
        tokio::time::timeout(Duration::from_millis(50), queued)
            .await
            .is_err()
    );
    release
}

/// A stop of claims whose numbers never left their collector.
async fn halted(fx: &Fixture, claims: &mut [Custody]) -> StopReport {
    let (storage, producer) = open(fx, StorageOptions::default());
    let report = halt(fx, &storage, &producer, claims, AMPLE, AMPLE).await;
    assert!(report.closed);
    report
}

pub(super) fn given(claim: &mut Custody, count: u64) {
    for _ in 0..count {
        assert!(claim.number().1.is_some());
    }
}

pub(super) fn ranges(found: &[StopRange]) -> Vec<(&str, &str, u64, u64)> {
    found
        .iter()
        .map(|r| (r.project.as_str(), r.run.as_str(), r.first, r.last))
        .collect()
}

fn named(runs: &[(&str, &str)]) -> BTreeSet<(String, String)> {
    runs.iter()
        .map(|(project, run)| ((*project).into(), (*run).into()))
        .collect()
}

pub(super) fn record_path(fx: &Fixture) -> std::path::PathBuf {
    fx.data
        .database_path()
        .parent()
        .unwrap()
        .join("spool/events-at-stop")
}

pub(super) fn record_bytes(fx: &Fixture) -> Option<Vec<u8>> {
    std::fs::read(record_path(fx)).ok()
}

fn plant(fx: &Fixture, bytes: &[u8]) {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(record_path(fx))
        .unwrap()
        .write_all(bytes)
        .unwrap();
}

fn start(fx: &Fixture) -> Recovery {
    recover_stop_record(&fx.data).unwrap()
}

/// Every COMMIT of the storage writer answers BUSY while the switch is on.
fn busy_commits() -> (StorageOptions, Arc<AtomicBool>) {
    let busy = Arc::new(AtomicBool::new(false));
    let armed = busy.clone();
    let options = StorageOptions {
        writer_commit_probe: Some(Box::new(move |_| {
            armed.load(Ordering::SeqCst).then(|| {
                Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                    None,
                ))
            })
        })),
        ..StorageOptions::default()
    };
    (options, busy)
}

/// The next COMMIT waits for the returned sender.
pub(super) struct HeldCommit {
    pub(super) arm: Arc<AtomicBool>,
    pub(super) entered: mpsc::Receiver<()>,
    pub(super) release: mpsc::SyncSender<()>,
}

pub(super) fn held_commit() -> (StorageOptions, HeldCommit) {
    let arm = Arc::new(AtomicBool::new(false));
    let armed = arm.clone();
    let (entering, entered) = mpsc::sync_channel(1);
    let (release, released) = mpsc::sync_channel::<()>(1);
    let options = StorageOptions {
        writer_commit_probe: Some(Box::new(move |_| {
            if armed.swap(false, Ordering::SeqCst) {
                entering.send(()).unwrap();
                released.recv_timeout(WATCHDOG).unwrap();
            }
            None
        })),
        ..StorageOptions::default()
    };
    (
        options,
        HeldCommit {
            arm,
            entered,
            release,
        },
    )
}

#[tokio::test]
async fn events_queued_at_stop_are_committed_or_left_as_a_gap() {
    for refused in [false, true] {
        let fx = Fixture::new();
        let (options, busy) = busy_commits();
        let (storage, producer) = open(&fx, options);
        let mut claims = [fx.custody()];
        busy.store(refused, Ordering::SeqCst);
        push(&mut claims[0], 3, &EventProducerOptions::default());
        claims[0].drive(&producer);
        let drain = if refused { SHORT } else { AMPLE };
        let report = halt(&fx, &storage, &producer, &mut claims, drain, AMPLE).await;
        assert!(report.closed);
        assert!(report.unrecorded.is_empty(), "{:?}", report.cause);
        assert_eq!(claims[0].number(), (Intake::Counted, None));
        if refused {
            assert_eq!(ranges(&report.recorded), [("p", "run", 1, 3)]);
            assert_eq!(fx.coverage(), (vec![], vec![]));
        } else {
            assert!(report.recorded.is_empty());
            assert_eq!(fx.coverage(), (vec![1, 2, 3], vec![]));
            assert_eq!(record_bytes(&fx), None);
        }
    }
}

#[tokio::test]
async fn a_gap_recorded_at_stop_is_written_at_the_next_start_before_new_numbers() {
    let fx = Fixture::new();
    let mut claims = [fx.custody()];
    given(&mut claims[0], 4);
    let report = halted(&fx, &mut claims).await;
    assert_eq!(ranges(&report.recorded), [("p", "run", 1, 4)]);
    assert_eq!(fx.coverage(), (vec![], vec![]));
    let recovery = start(&fx);
    assert_eq!((recovery.written, recovery.retired), (1, true));
    assert_eq!(recovery.record.unwrap().recorded_high("p", "run"), 4);
    assert_eq!(fx.coverage(), (vec![], vec![(0, 4)]));
    assert_eq!(record_bytes(&fx), None);
}

#[tokio::test]
async fn events_neither_committed_nor_recorded_are_named_by_the_stop() {
    let fx = Fixture::new();
    // A record of a later format: it is kept, so nothing can be published.
    let later = br#"{"version":2}"#;
    plant(&fx, later);
    let mut claims = [fx.custody()];
    given(&mut claims[0], 2);
    let report = halted(&fx, &mut claims).await;
    assert_eq!(report.unrecorded, named(&[("p", "run")]));
    assert!(report.recorded.is_empty());
    assert!(report.cause.unwrap().contains("version 2"));
    assert_eq!(record_bytes(&fx).as_deref(), Some(&later[..]));
    let refused = recover_stop_record(&fx.data).unwrap_err().to_string();
    assert!(
        refused.contains("spool/events-at-stop") && refused.contains("version 2"),
        "{refused}"
    );
    assert_eq!(record_bytes(&fx).as_deref(), Some(&later[..]));
    assert_eq!(fx.coverage(), (vec![], vec![]));
}

#[tokio::test]
async fn a_run_whose_rows_cannot_be_read_is_named_and_the_others_are_recorded() {
    let fx = Fixture::new();
    fx.write(|tx| {
        tx.execute("INSERT INTO run_event_gaps VALUES ('p','run',0,-1)", [])?;
        Ok(())
    })
    .unwrap();
    let mut other = fx.claim.clone();
    other.lease.run = "other-run".into();
    let mut claims = [fx.custody(), Custody::from_stored(other, 0)];
    given(&mut claims[0], 1);
    given(&mut claims[1], 2);
    let report = halted(&fx, &mut claims).await;
    assert_eq!(report.unrecorded, named(&[("p", "run")]));
    assert_eq!(ranges(&report.recorded), [("p", "other-run", 1, 2)]);
}

#[tokio::test]
async fn a_claim_of_another_lineage_is_named_and_not_recorded() {
    let fx = Fixture::new();
    let mut other = fx.claim.clone();
    other.lease.lineage = "0".repeat(32);
    let mut claims = [Custody::from_stored(other, 0)];
    given(&mut claims[0], 1);
    let report = halted(&fx, &mut claims).await;
    assert_eq!(report.unrecorded, named(&[("p", "run")]));
    assert_eq!(record_bytes(&fx), None);
}

#[tokio::test]
async fn stop_resolves_a_lost_commit_answer_against_the_database() {
    let fx = Fixture::new();
    let mut claims = [fx.custody()];
    let claim = &mut claims[0];
    given(claim, 3);
    claim.handed = 3;
    // The commit landed for part of the batch. Custody receives no proof of
    // those rows, so Stop still checks the entire span, with a hole in it.
    fx.write(|tx| seed_events(tx, &[1, 3]))
        .expect("commit synthetic events");
    claim.answer(
        Span::new(1, 3).expect("valid span"),
        Err(append_failure(0, 3, true)),
    );
    assert_eq!(claim.covered_through, 0);
    let report = halted(&fx, &mut claims).await;
    assert!(report.unrecorded.is_empty(), "{report:?}");
    assert_eq!(ranges(&report.recorded), [("p", "run", 2, 2)]);
    assert_eq!(start(&fx).written, 1);
    assert_eq!(start(&fx).written, 0);
    assert_eq!(fx.coverage(), (vec![1, 3], vec![(1, 1)]));
}

#[tokio::test]
async fn stop_starts_above_the_stored_high_of_a_resumed_run() {
    for high in [3, MAX_STORED - 1] {
        let fx = Fixture::new();
        fx.write(move |tx| seed_events(tx, &[high as i64]))
            .expect("store the resumed run's high");
        let mut claims = [Custody::from_stored(fx.claim.clone(), high)];
        assert_eq!(claims[0].number().1, Some(high + 1));
        let report = halted(&fx, &mut claims).await;
        assert!(report.unrecorded.is_empty(), "{report:?}");
        assert_eq!(ranges(&report.recorded), [("p", "run", high + 1, high + 1)]);
        assert_eq!(start(&fx).written, 1);
        assert_eq!(fx.coverage(), (vec![high as i64], vec![(high as i64, 1)]));
    }
}

#[tokio::test]
async fn stop_does_not_read_a_fully_confirmed_interval() {
    let fx = Fixture::new();
    let mut other = fx.claim.clone();
    other.lease.run = "other-run".into();
    let mut claims = [fx.custody(), Custody::from_stored(other, 0)];
    lose(&mut claims[0], 2);
    fx.settle_fragment(&mut claims[0]);
    assert_eq!(claims[0].covered_through, 2);
    repair(&fx, "run");
    damage(&fx, "run");
    given(&mut claims[1], 1);

    let report = halted(&fx, &mut claims).await;
    assert!(report.unrecorded.is_empty(), "{report:?}");
    assert_eq!(ranges(&report.recorded), [("p", "other-run", 1, 1)]);
}

#[tokio::test]
async fn a_committed_release_leaves_nothing_to_record() {
    let fx = Fixture::new();
    let mut claims = [fx.custody()];
    lose(&mut claims[0], 2);
    let holder = join(&mut claims[0]);
    fx.settle_fragment(&mut claims[0]);
    fx.settle(&mut claims[0]);
    let release = claims[0].release(holder, Route::Finish).unwrap();
    fx.write(move |tx| release.apply(tx, mark_released))
        .unwrap();
    claims[0].resolve(holder, Outcome::Committed).unwrap();
    // As pruning would: the run has no rows left, and none of it was lost.
    fx.write(|tx| {
        tx.execute("DELETE FROM run_event_gaps", [])?;
        Ok(())
    })
    .unwrap();
    let report = halted(&fx, &mut claims).await;
    assert!(report.recorded.is_empty() && report.unrecorded.is_empty());
    assert_eq!(record_bytes(&fx), None);
}

#[tokio::test]
async fn a_second_stop_keeps_the_ranges_of_the_first() {
    let fx = Fixture::new();
    let mut first = [fx.custody()];
    given(&mut first[0], 3);
    halted(&fx, &mut first).await;
    let mut second = [Custody::from_stored(fx.claim.clone(), 5)];
    given(&mut second[0], 2);
    let report = halted(&fx, &mut second).await;
    assert_eq!(ranges(&report.recorded), [("p", "run", 6, 7)]);
    assert_eq!(start(&fx).written, 2);
    assert_eq!(fx.coverage(), (vec![], vec![(0, 3), (5, 2)]));
}

#[tokio::test]
async fn the_stop_record_is_removed_only_after_its_gap_rows_are_durable() {
    let fx = Fixture::new();
    let mut claims = [fx.custody()];
    given(&mut claims[0], 4);
    halted(&fx, &mut claims).await;
    let stopped = record_bytes(&fx).unwrap();
    // An older snapshot: no checkpoint can copy what is committed after it.
    let older = open_connection(&fx.data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
    older.execute_batch("BEGIN").unwrap();
    older
        .query_row("SELECT count(*) FROM run_event_gaps", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap();
    let mut normal =
        open_connection(&fx.data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let recovery = recover(&fx.data, &mut normal).unwrap();
    drop(normal);
    assert_eq!((recovery.written, recovery.retired), (1, false));
    assert_eq!(record_bytes(&fx).as_ref(), Some(&stopped));

    // A FULL start writes no row, so its commit syncs nothing, and the rows of
    // the weaker commit are not yet in the database: the record stays.
    let recovery = start(&fx);
    assert_eq!((recovery.written, recovery.retired), (0, false));
    assert_eq!(record_bytes(&fx), Some(stopped));

    older.execute_batch("ROLLBACK").unwrap();
    let recovery = start(&fx);
    assert_eq!((recovery.written, recovery.retired), (0, true));
    assert_eq!(record_bytes(&fx), None);
    assert_eq!(fx.coverage(), (vec![], vec![(0, 4)]));
    // The rows are in the database file itself, without its log.
    let copy = tempfile::tempdir().unwrap();
    let database = copy.path().join("copy.db");
    std::fs::copy(fx.data.database_path(), &database).unwrap();
    let gaps: i64 = Connection::open(&database)
        .unwrap()
        .query_row("SELECT count(*) FROM run_event_gaps", [], |row| row.get(0))
        .unwrap();
    assert_eq!(gaps, 1);
}

#[tokio::test]
async fn a_start_repeated_after_a_kill_writes_each_gap_once() {
    use crate::process::gate::{SpawnSite, reserve_spawn};
    use crate::process::{EnvSnapshot, SnapshotEnvProcessManager};
    use orch_core::process::{ProcessManager, Signal, SpawnOptions, StdioMode};

    const RECOVERY_CHILD: &str = "STOP_RECOVERY_CHILD_ROOT";
    const CUT: &str = "STOP_RECOVERY_CUT";
    if let Some(root) = std::env::var_os(RECOVERY_CHILD) {
        let root = std::path::PathBuf::from(root);
        let cut = std::env::var(CUT).expect("name the child's recovery gate");
        assert!(matches!(cut.as_str(), "before commit" | "before unlink"));
        let interrupt = |at: &str| {
            if cut == at {
                assert!(root.join("data/spool/events-at-stop").is_file());
                std::fs::write(root.join("recovery-reached"), at).expect("record the gate reached");
                nix::sys::signal::raise(nix::sys::signal::Signal::SIGKILL)
                    .expect("kill the recovery child");
                unreachable!("SIGKILL cannot return");
            }
        };
        let data = acquire_stopped(&root);
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Full)
            .expect("open the child recovery connection");
        let _ = recover_with(
            &data,
            &mut conn,
            &RecoveryProbe {
                before_commit: Some(&|| interrupt("before commit")),
                before_retire: Some(&|step| {
                    if step == RetireStep::Unlink {
                        interrupt("before unlink");
                    }
                    Ok(())
                }),
                ..RecoveryProbe::default()
            },
        )
        .expect("the child must reach its gate");
        panic!("the gate did not interrupt recovery");
    }

    let mut fx = Fixture::new();
    let mut claims = [fx.custody()];
    given(&mut claims[0], 4);
    halted(&fx, &mut claims).await;
    let stopped = record_bytes(&fx).expect("Stop published the original record");
    let (_, module) = module_path!().split_once("::").expect("test module path");
    let test = format!("{module}::a_start_repeated_after_a_kill_writes_each_gap_once");
    for (cut, gaps) in [("before commit", vec![]), ("before unlink", vec![(0, 4)])] {
        let Fixture {
            _root: root,
            data,
            claim,
        } = fx;
        drop(data);
        let executable = std::env::current_exe().expect("find this test binary");
        let directory = root.path().to_str().expect("the fixture uses a UTF-8 path");
        let manager = SnapshotEnvProcessManager::new(EnvSnapshot::default());
        let reservation = tokio::time::timeout(WATCHDOG, reserve_spawn(SpawnSite::Launch))
            .await
            .expect("reserve the native process gate");
        let child = reservation
            .run(|| {
                manager.spawn(
                    executable.to_str().expect("the test binary path is UTF-8"),
                    &[test.clone(), "--exact".into()],
                    SpawnOptions {
                        cwd: root.path().into(),
                        stdin: StdioMode::Ignore,
                        env: [
                            (RECOVERY_CHILD.into(), directory.into()),
                            (CUT.into(), cut.into()),
                            ("HOME".into(), directory.into()),
                            ("TMPDIR".into(), directory.into()),
                        ]
                        .into(),
                        ..SpawnOptions::default()
                    },
                )
            })
            .expect("start the synthetic recovery child through the native gate");
        let status = match tokio::time::timeout(WATCHDOG, child.exit.wait()).await {
            Ok(status) if status.is_affirmed() => status,
            _ => {
                let _ =
                    tokio::time::timeout(WATCHDOG, child.exit.signal_group(Signal::Kill).outcome())
                        .await;
                let reaped = tokio::time::timeout(WATCHDOG, child.exit.wait()).await;
                if !reaped.is_ok_and(|status| status.is_affirmed()) {
                    panic!(
                        "child exit unconfirmed; fixture retained at {}",
                        root.keep().display()
                    );
                }
                panic!("the synthetic recovery child missed the {cut} gate");
            }
        };
        assert_eq!(
            status.signal,
            Some(nix::sys::signal::Signal::SIGKILL as i32)
        );
        assert_eq!(
            std::fs::read(root.path().join("recovery-reached")).expect("read the gate witness"),
            cut.as_bytes()
        );
        fx = Fixture {
            data: Arc::new(acquire_stopped(root.path())),
            _root: root,
            claim,
        };
        assert_eq!(record_bytes(&fx).as_ref(), Some(&stopped));
        assert_eq!(fx.coverage(), (vec![], gaps));
    }
    let repeated = start(&fx);
    assert_eq!((repeated.written, repeated.retired), (0, true));
    assert_eq!(record_bytes(&fx), None);
    assert_eq!(start(&fx).written, 0);
    assert_eq!(fx.coverage(), (vec![], vec![(0, 4)]));
}

fn acquire_stopped(root: &std::path::Path) -> DataDir {
    DataDir::acquire(
        &root.join("data"),
        &crate::data_dir::Holder {
            kind: crate::data_dir::LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .expect("reopen the stopped fixture")
}

#[test]
fn retirement_failures_preserve_exactly_once_gap_recovery() {
    for (failure, file_returns) in [
        (RetireStep::Unlink, false),
        (RetireStep::SyncDir, false),
        (RetireStep::SyncDir, true),
    ] {
        let mut fx = Fixture::new();
        let stopped = publish_recovery_range(&fx);
        let mut conn = open_connection(&fx.data, ConnectionRole::Writer, Synchronous::Full)
            .expect("open recovery writer");
        let recovery = recover_with(
            &fx.data,
            &mut conn,
            &RecoveryProbe {
                before_retire: Some(&|step| {
                    assert_eq!(fx.coverage(), (vec![], vec![(0, 4)]));
                    assert_eq!(
                        record_bytes(&fx).as_deref(),
                        (step != RetireStep::SyncDir).then_some(stopped.as_slice())
                    );
                    if step == failure {
                        return Err(std::io::Error::other("synthetic retirement failure"));
                    }
                    Ok(())
                }),
                ..RecoveryProbe::default()
            },
        )
        .expect("durable rows let startup continue");
        drop(conn);
        assert_eq!((recovery.written, recovery.retired), (1, false));
        let error = recovery.retire_error.expect("report the failed operation");
        match failure {
            RetireStep::Read => unreachable!("this test fails unlink or sync"),
            RetireStep::Unlink => {
                assert!(matches!(error, RetireError::Unlink(_)));
                assert!(error.to_string().contains("could not unlink"));
                assert_eq!(record_bytes(&fx).as_ref(), Some(&stopped));
            }
            RetireStep::SyncDir => {
                assert!(matches!(error, RetireError::SyncDir(_)));
                assert!(error.to_string().contains("spool/ sync failed"));
                assert_eq!(record_bytes(&fx), None);
                if file_returns {
                    // Model the directory entry surviving a power loss after the failed sync.
                    plant(&fx, &stopped);
                }
            }
        }
        let Fixture {
            _root: root,
            data,
            claim,
        } = fx;
        drop(data);
        fx = Fixture {
            data: Arc::new(acquire_stopped(root.path())),
            _root: root,
            claim,
        };
        let recovered = start(&fx);
        assert_eq!(recovered.written, 0);
        assert_eq!(
            recovered.retired,
            file_returns || failure == RetireStep::Unlink
        );
        assert_eq!(start(&fx).written, 0);
        assert_eq!(record_bytes(&fx), None);
        assert_eq!(fx.coverage(), (vec![], vec![(0, 4)]));
    }
}

#[test]
fn typed_retirement_reread_refusals_refuse_recovery() {
    use crate::data_dir::confined::ConfinedError;
    use crate::data_dir::stop_record::StopRecordError;

    let mut recovery = Recovery {
        record: None,
        removed: 0,
        written: 1,
        retired: false,
        retire_error: None,
    };
    let name = "events-at-stop";
    for refusal in [
        ConfinedError::InvalidName(name.into()),
        ConfinedError::Symlink(name.into()),
        ConfinedError::WrongType(name.into()),
        ConfinedError::HardLink(name.into()),
    ] {
        let expected = std::mem::discriminant(&refusal);
        let retirement = Err(RetireError::Check(StopRecordError::Read(refusal)));
        let result = recovery.record_retirement(retirement);
        assert!(matches!(
            result,
            Err(RecoverError::Record(StopRecordError::Read(error)))
                if std::mem::discriminant(&error) == expected
        ));
        assert!(!recovery.retired);
        assert!(recovery.retire_error.is_none());
    }
}

#[test]
fn a_retirement_reread_failure_after_full_commit_defers_retirement() {
    reread_failure_preserves_durable_coverage(false);
}

#[test]
fn a_retirement_reread_failure_after_complete_checkpoint_defers_retirement() {
    reread_failure_preserves_durable_coverage(true);
}

fn reread_failure_preserves_durable_coverage(checkpoint: bool) {
    use crate::data_dir::confined::ConfinedError;
    use crate::data_dir::stop_record::StopRecordError;
    use std::io::ErrorKind;
    use std::os::unix::fs::PermissionsExt;

    let fx = Fixture::new();
    let stopped = publish_recovery_range(&fx);
    let path = record_path(&fx);
    let database_copy = |name| {
        let copy = fx._root.path().join(name);
        std::fs::copy(fx.data.database_path(), &copy).expect("copy the database without its WAL");
        Connection::open(copy)
            .expect("open the database copy")
            .query_row("SELECT count(*) FROM run_event_gaps", [], |row| {
                row.get::<_, i64>(0)
            })
            .expect("count gaps in the database copy")
    };
    let mut normal = open_connection(&fx.data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("keep the WAL open during recovery");
    if checkpoint {
        let weaker = recover(&fx.data, &mut normal).expect("write a gap without retiring");
        assert_eq!((weaker.written, weaker.retired), (1, false));
        assert_eq!(database_copy("before-checkpoint.db"), 0);
    }

    let mut full = open_connection(&fx.data, ConnectionRole::Writer, Synchronous::Full)
        .expect("open the FULL recovery writer");
    let recovery = recover_with(
        &fx.data,
        &mut full,
        &RecoveryProbe {
            before_retire: Some(&|step| {
                assert_eq!(step, RetireStep::Read);
                assert_eq!(fx.coverage(), (vec![], vec![(0, 4)]));
                assert_eq!(record_bytes(&fx).as_ref(), Some(&stopped));
                if checkpoint {
                    assert_eq!(database_copy("after-checkpoint.db"), 1);
                }
                // Make the real confined reread fail without replacing the record.
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000))
            }),
            ..RecoveryProbe::default()
        },
    );
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
        .expect("restore read access to the original record");
    let recovery = recovery.expect("durable coverage lets startup continue");
    assert_eq!(
        (recovery.written, recovery.retired),
        (usize::from(!checkpoint), false)
    );
    let error = recovery.retire_error.expect("report deferred verification");
    assert!(
        error
            .to_string()
            .contains("could not verify spool/events-at-stop for retirement")
    );
    assert!(matches!(
        error,
        RetireError::Check(StopRecordError::Read(ConfinedError::Io(error)))
            if error.kind() == ErrorKind::PermissionDenied
    ));
    assert_eq!(record_bytes(&fx).as_ref(), Some(&stopped));
    drop(full);
    drop(normal);

    let Fixture {
        _root: root,
        data,
        claim,
    } = fx;
    drop(data);
    let fx = Fixture {
        data: Arc::new(acquire_stopped(root.path())),
        _root: root,
        claim,
    };
    assert_eq!(record_bytes(&fx).as_ref(), Some(&stopped));
    assert_eq!(fx.coverage(), (vec![], vec![(0, 4)]));
    let retried = start(&fx);
    assert_eq!((retried.written, retried.retired), (0, true));
    assert!(retried.retire_error.is_none());
    assert_eq!(record_bytes(&fx), None);
    assert_eq!(start(&fx).written, 0);
    assert_eq!(fx.coverage(), (vec![], vec![(0, 4)]));
}

fn publish_recovery_range(fx: &Fixture) -> Vec<u8> {
    stop_record::publish(
        fx.data.root(),
        &fx.claim.lease.lineage,
        vec![StopRange {
            project: "p".into(),
            run: "run".into(),
            first: 1,
            last: 4,
        }],
    )
    .expect("publish the original record");
    record_bytes(fx).expect("read the published bytes")
}

#[test]
fn uncertain_gap_commit_checks_disk_and_keeps_the_record() {
    for visible in [false, true] {
        let fx = Fixture::new();
        let stopped = publish_recovery_range(&fx);
        if !visible {
            fx.write(|tx| {
                tx.execute_batch(
                    "CREATE TABLE recovery_parent(id INTEGER PRIMARY KEY);
                     CREATE TABLE recovery_child(id INTEGER REFERENCES recovery_parent
                         DEFERRABLE INITIALLY DEFERRED);
                     CREATE TRIGGER fail_gap_commit AFTER INSERT ON run_event_gaps BEGIN
                         INSERT INTO recovery_child VALUES (1);
                     END;",
                )?;
                Ok(())
            })
            .expect("install a constraint that refuses COMMIT");
        }
        let mut conn = open_connection(&fx.data, ConnectionRole::Writer, Synchronous::Full)
            .expect("open recovery writer");
        let error = recover_with(
            &fx.data,
            &mut conn,
            &RecoveryProbe {
                lose_commit_answer: visible,
                ..RecoveryProbe::default()
            },
        )
        .expect_err("an uncertain commit refuses startup");
        drop(conn);
        let message = error.to_string();
        assert!(
            message.contains(if visible {
                "gap coverage visible"
            } else {
                "gap coverage incomplete"
            }),
            "{message}"
        );
        assert_eq!(record_bytes(&fx).as_ref(), Some(&stopped));
        assert_eq!(fx.coverage().1, if visible { vec![(0, 4)] } else { vec![] });
        if !visible {
            fx.write(|tx| {
                tx.execute_batch("DROP TRIGGER fail_gap_commit")?;
                Ok(())
            })
            .expect("remove the synthetic constraint");
        }
        assert_eq!(start(&fx).written, usize::from(!visible));
        assert_eq!(start(&fx).written, 0);
        assert_eq!(record_bytes(&fx), None);
        assert_eq!(fx.coverage(), (vec![], vec![(0, 4)]));
    }
}

#[tokio::test]
async fn a_start_that_fails_leaves_the_stop_record_unchanged() {
    let fx = Fixture::new();
    let mut other = fx.claim.clone();
    other.lease.run = "other-run".into();
    let mut claims = [fx.custody(), Custody::from_stored(other, 0)];
    given(&mut claims[0], 1);
    given(&mut claims[1], 1);
    halted(&fx, &mut claims).await;
    let stopped = record_bytes(&fx).unwrap();
    // The first gap row is written and the second is refused.
    fx.write(|tx| {
        tx.execute_batch(
            "CREATE TRIGGER refuse AFTER INSERT ON run_event_gaps
             WHEN NEW.run_id='run' BEGIN SELECT RAISE(ABORT,'synthetic'); END",
        )?;
        Ok(())
    })
    .unwrap();
    assert!(recover_stop_record(&fx.data).is_err());
    assert_eq!(record_bytes(&fx), Some(stopped));
    fx.reopen(|db| {
        let gaps: i64 = db
            .query_row("SELECT count(*) FROM run_event_gaps", [], |row| row.get(0))
            .unwrap();
        assert_eq!(gaps, 0, "one unit: no range of a failed start remains");
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn the_ranges_of_a_stop_are_taken_after_the_writers_last_transaction() {
    let fx = Fixture::new();
    let (options, held) = held_commit();
    let (storage, producer) = open(&fx, options);
    let writer = composed::writer_of(&storage, &fx).await;
    let mut claims = [fx.custody()];
    held.arm.store(true, Ordering::SeqCst);
    push(&mut claims[0], 3, &EventProducerOptions::default());
    claims[0].drive(&producer);
    held.entered.recv_timeout(WATCHDOG).unwrap();
    given(&mut claims[0], 1);
    // The held COMMIT ends only after the stop has closed the writer.
    let release = async {
        while !matches!(
            writer.submit(Lane::Maintenance, None, |_| Ok(())),
            Err(SqliteError::WriterClosed)
        ) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        held.release.send(()).unwrap();
    };
    let halting = halt(&fx, &storage, &producer, &mut claims, SHORT, AMPLE);
    let (report, ()) = tokio::join!(halting, release);
    assert!(report.unrecorded.is_empty(), "{:?}", report.cause);
    assert_eq!(ranges(&report.recorded), [("p", "run", 4, 4)]);
    assert_eq!(fx.coverage(), (vec![1, 2, 3], vec![]));
}

#[tokio::test]
async fn no_gap_row_covers_a_committed_event() {
    let fx = Fixture::new();
    fx.write(|tx| {
        seed_events(tx, &[2, 4])?;
        tx.execute("INSERT INTO run_event_gaps VALUES ('p','run',5,1)", [])?;
        Ok(())
    })
    .unwrap();
    // A record may name numbers that are covered: an earlier start was killed.
    let range = StopRange {
        project: "p".into(),
        run: "run".into(),
        first: 1,
        last: 7,
    };
    stop_record::publish(fx.data.root(), &fx.claim.lease.lineage, vec![range]).unwrap();
    assert_eq!(start(&fx).written, 4);
    assert_eq!(
        fx.coverage(),
        (vec![2, 4], vec![(0, 1), (2, 1), (4, 1), (5, 1), (6, 1)])
    );
}

#[test]
fn a_stop_does_not_wait_for_a_blocking_slot() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        // A writer that can end is proven ended, and the numbers are recorded.
        let fx = Fixture::new();
        let (storage, producer) = open(&fx, StorageOptions::default());
        let mut claims = [fx.custody()];
        given(&mut claims[0], 3);
        let slot = hold_blocking_slot().await;
        let report = halt(&fx, &storage, &producer, &mut claims, SHORT, SHORT * 25).await;
        assert!(report.unrecorded.is_empty(), "{:?}", report.cause);
        assert_eq!(ranges(&report.recorded), [("p", "run", 1, 3)]);
        // The workers are joined on a blocking slot, so closing is not confirmed.
        assert!(!report.closed);
        drop(slot);
        assert!(storage.close_by(Instant::now() + AMPLE).await);

        // A writer that is held: admission closes and the bound holds with no proof.
        let fx = Fixture::new();
        let (options, held) = held_commit();
        let (storage, producer) = open(&fx, options);
        let writer = composed::writer_of(&storage, &fx).await;
        let mut claims = [fx.custody()];
        // Taken first: the producer's own wait for its commit then queues too.
        let slot = hold_blocking_slot().await;
        held.arm.store(true, Ordering::SeqCst);
        push(&mut claims[0], 3, &EventProducerOptions::default());
        claims[0].drive(&producer);
        held.entered.recv_timeout(WATCHDOG).unwrap();
        given(&mut claims[0], 1);
        let report = halt(&fx, &storage, &producer, &mut claims, SHORT, SHORT * 2).await;
        assert!(report.recorded.is_empty());
        assert_eq!(report.unrecorded, named(&[("p", "run")]));
        assert_eq!(record_bytes(&fx), None);
        assert!(matches!(
            writer.submit(Lane::Maintenance, None, |_| Ok(())),
            Err(SqliteError::WriterClosed)
        ));
        held.release.send(()).unwrap();
        drop(slot);
        let report = halt(&fx, &storage, &producer, &mut claims, AMPLE, AMPLE).await;
        assert_eq!(ranges(&report.recorded), [("p", "run", 4, 4)]);
        assert_eq!(fx.coverage(), (vec![1, 2, 3], vec![]));
    });
}

/// R139's admission closes ahead of the producer's drain: while a held COMMIT
/// keeps the drain open, no export is admitted and a running one goes no further.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn an_export_is_sealed_before_the_producer_drains() {
    use crate::data_dir::confined::ConfinedDir;
    use crate::sqlite::backup::{PROBE, Phase};
    use crate::sqlite::{DeletionExclusion, ExportRefusal};

    const STEP: &str = "opening the destination";
    let export = |storage: &SqliteStorage, outside: &std::path::Path| {
        let caller = Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        };
        let workspaces = ConfinedDir::open(outside).unwrap();
        storage
            .export_to(
                caller,
                &DeletionExclusion::default(),
                "Ab_-0Ab_-0Ab_-0Ab_-0z",
                &workspaces,
                // Its parent is absent, so an admitted export fails otherwise.
                &outside.join("absent/export.tar"),
                |_| Ok(()),
            )
            .map(drop)
            .map_err(|refused| refused.why)
    };

    let fx = Fixture::new();
    let outside = tempfile::tempdir().unwrap();
    let (options, held) = held_commit();
    let (storage, producer) = open(&fx, options);
    let mut claims = [fx.custody()];

    let (running, reached) = mpsc::channel();
    let (resume, resumed) = mpsc::channel::<()>();
    let exporting = std::thread::spawn({
        let storage = storage.clone();
        let outside = outside.path().to_path_buf();
        move || {
            let mut hold = Some((running, resumed));
            PROBE.set(Some(Box::new(move |at| {
                if at == Phase::Step(STEP)
                    && let Some((running, resumed)) = hold.take()
                {
                    running.send(()).unwrap();
                    resumed
                        .recv_timeout(WATCHDOG)
                        .map_err(std::io::Error::other)?;
                }
                Ok(())
            })));
            let result = export(&storage, &outside);
            PROBE.take();
            result
        }
    });
    reached.recv_timeout(WATCHDOG).unwrap();

    held.arm.store(true, Ordering::SeqCst);
    push(&mut claims[0], 3, &EventProducerOptions::default());
    claims[0].drive(&producer);
    held.entered.recv_timeout(WATCHDOG).unwrap();
    let mut halting = std::pin::pin!(halt(&fx, &storage, &producer, &mut claims, AMPLE, AMPLE));
    // One poll takes the stop to its wait for the drain, which the COMMIT holds.
    assert!(futures::poll!(&mut halting).is_pending());

    resume.send(()).unwrap();
    assert_eq!(
        exporting.join().unwrap(),
        Err(ExportRefusal::Stopped),
        "the running export"
    );
    assert_eq!(
        export(&storage, outside.path()),
        Err(ExportRefusal::Sealed),
        "a new export"
    );
    // Both answers came while the drain was still held.
    assert!(futures::poll!(&mut halting).is_pending());

    held.release.send(()).unwrap();
    let report = halting.await;
    assert!(report.unrecorded.is_empty(), "{:?}", report.cause);
    assert!(report.closed);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_publication_that_outlives_its_stop_is_not_overwritten_by_a_repeated_stop() {
    let fx = Fixture::new();
    let (storage, producer) = open(&fx, StorageOptions::default());
    let mut other = fx.claim.clone();
    other.lease.run = "other-run".into();
    let mut claims = [fx.custody(), Custody::from_stored(other, 0)];
    given(&mut claims[0], 1);
    given(&mut claims[1], 2);
    // The first publication is held before the sync of its scratch file.
    let (entering, entered) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let hold = Mutex::new(Some((entering, released)));
    let before: BeforeStep = Arc::new(move |step| {
        if step != Step::SyncFile {
            return Ok(());
        }
        let first = hold.lock().unwrap().take();
        if let Some((entering, released)) = first {
            entering.send(()).unwrap();
            released
                .recv_timeout(WATCHDOG)
                .map_err(std::io::Error::other)?;
        }
        Ok(())
    });
    damage(&fx, "other-run");
    let (_reads_finished, reads_done) = oneshot::channel();
    let first = tokio::time::timeout(
        SHORT * 20,
        halt_with(
            &fx,
            &storage,
            &producer,
            &mut claims,
            SHORT * 10,
            before,
            Some((Instant::now() + AMPLE, reads_done)),
        ),
    )
    .await
    .expect("unanswered publication does not wait for reads");
    entered
        .recv_timeout(WATCHDOG)
        .expect("the first publication is held");
    assert!(first.recorded.is_empty());
    assert_eq!(first.unrecorded, named(&[("p", "run"), ("p", "other-run")]));

    // The retry proves another subset. It can neither write beside the first
    // publication nor claim success while that one is outstanding.
    repair(&fx, "other-run");
    damage(&fx, "run");
    let second = halt(&fx, &storage, &producer, &mut claims, SHORT, SHORT * 10).await;
    assert!(second.recorded.is_empty(), "{:?}", second.recorded);
    assert!(
        second
            .unrecorded
            .contains(&("p".into(), "other-run".into()))
    );
    assert_eq!(record_bytes(&fx), None);

    release.send(()).unwrap();
    let third = halt(&fx, &storage, &producer, &mut claims, AMPLE, AMPLE).await;
    assert_eq!(ranges(&third.recorded), [("p", "other-run", 1, 2)]);
    assert_eq!(third.unrecorded, named(&[("p", "run")]));

    // Reopened: the late publication and the retry are both there.
    repair(&fx, "run");
    let recovery = start(&fx);
    assert_eq!((recovery.written, recovery.retired), (2, true));
    let record = recovery.record.unwrap();
    assert_eq!(record.recorded_high("p", "run"), 1);
    assert_eq!(record.recorded_high("p", "other-run"), 2);
}

#[tokio::test]
async fn a_failed_publication_is_reported_and_a_second_stop_records_it() {
    // The first three fail before the rename, the last after it.
    for step in [Step::Write, Step::SyncFile, Step::Rename, Step::SyncDir] {
        let fx = Fixture::new();
        let mut earlier = [fx.custody()];
        given(&mut earlier[0], 2);
        halted(&fx, &mut earlier).await;
        let bytes = record_bytes(&fx).unwrap();
        let mut claims = [Custody::from_stored(fx.claim.clone(), 3)];
        given(&mut claims[0], 2);
        let (storage, producer) = open(&fx, StorageOptions::default());
        let before: BeforeStep = Arc::new(move |at| {
            if at == step {
                Err(std::io::Error::other("synthetic"))
            } else {
                Ok(())
            }
        });
        let report = halt_with(&fx, &storage, &producer, &mut claims, AMPLE, before, None).await;
        assert!(report.recorded.is_empty(), "{step:?}");
        assert_eq!(report.unrecorded, named(&[("p", "run")]), "{step:?}");
        let cause = report.cause.unwrap();
        if step == Step::SyncDir {
            // Visible, but nothing is claimed for it.
            assert!(cause.contains("could not be synced"), "{cause}");
            assert_ne!(record_bytes(&fx), Some(bytes), "{step:?}");
        } else {
            assert!(cause.contains("could not be written"), "{cause}");
            assert_eq!(record_bytes(&fx), Some(bytes), "{step:?}");
        }
        let second = halt(&fx, &storage, &producer, &mut claims, AMPLE, AMPLE).await;
        assert_eq!(ranges(&second.recorded), [("p", "run", 4, 5)], "{step:?}");
        assert_eq!(start(&fx).written, 2, "{step:?}");
        assert_eq!(fx.coverage(), (vec![], vec![(0, 2), (3, 2)]), "{step:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn passive_writer_ended_wakes_before_held_publication_and_stop_reply() {
    let fx = Fixture::new();
    let (storage, producer) = open(&fx, StorageOptions::default());
    let mut claims = [fx.custody()];
    given(&mut claims[0], 2);

    let (pub_entered_tx, pub_entered_rx) = mpsc::channel();
    let (pub_release_tx, pub_release_rx) = mpsc::channel::<()>();
    let hold = Mutex::new(Some((pub_entered_tx, pub_release_rx)));
    let before: BeforeStep = Arc::new(move |step| {
        if step == Step::SyncFile
            && let Some((entered, release)) = hold.lock().expect("lock publication gate").take()
        {
            entered.send(()).expect("report publication entered");
            release
                .recv_timeout(WATCHDOG)
                .map_err(std::io::Error::other)?;
        }
        Ok(())
    });

    let mut passive = std::pin::pin!(storage.writer_ended_by(Instant::now() + WATCHDOG));
    assert!(futures::poll!(passive.as_mut()).is_pending());

    let mut stopping = std::pin::pin!(halt_with(
        &fx,
        &storage,
        &producer,
        &mut claims,
        AMPLE,
        before,
        None,
    ));

    // Drive `stopping` concurrently with `passive`: `passive` must observe
    // WriterEnded while `stopping` is still held inside publication at SyncFile.
    let writer_ended = tokio::time::timeout(WATCHDOG, async {
        tokio::select! {
            ended = &mut passive => ended,
            _ = &mut stopping => panic!("stop returned before passive WriterEnded woke"),
        }
    })
    .await
    .expect("passive writer_ended_by wakes before publication ends");
    assert!(writer_ended, "writer ended before publication");
    // Advance `stopping` to the SyncFile publication gate and verify it stays pending.
    let mut reached_gate = false;
    for _ in 0..200 {
        assert!(
            futures::poll!(stopping.as_mut()).is_pending(),
            "stop must remain pending while publication is held at SyncFile"
        );
        if pub_entered_rx.try_recv().is_ok() {
            reached_gate = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(reached_gate, "publication reached SyncFile gate");
    assert!(
        futures::poll!(stopping.as_mut()).is_pending(),
        "stop is still held on publication while WriterEnded was already observed"
    );

    pub_release_tx
        .send(())
        .expect("release held publication step");
    let report = stopping.await;
    assert!(report.closed && report.unrecorded.is_empty(), "{report:?}");
    assert_eq!(ranges(&report.recorded), [("p", "run", 1, 2)]);
}

#[tokio::test]
async fn ordered_stop_reports_worker_panic_as_failed_and_repeated_stop_stays_failed() {
    use crate::sqlite::storage::CloseState;
    use crate::sqlite::test_support::hook_next_storage_close;

    let fx = Fixture::new();
    let path = fx._root.path().join("data");
    hook_next_storage_close(&path, true, |_| {}).expect("install close worker fault hook");
    let storage =
        SqliteStorage::open(fx.data.clone(), StorageOptions::default()).expect("open storage");
    let owner = storage.custody_owner().expect("open custody owner");

    let now = Instant::now();
    let mut first = owner
        .stop(fx.data.clone(), &[], now + AMPLE, now + AMPLE, None)
        .await;
    assert!(!first.closed);
    assert!(
        matches!(&first.close, CloseState::Failed(msg) if msg.contains("SQLite worker panicked")),
        "expected Failed(worker panicked), got {:?}",
        first.close
    );
    let wait_err = first
        .wait_for_close()
        .await
        .expect_err("waiting again on failed close keeps the error");
    assert!(wait_err.contains("SQLite worker panicked"), "{wait_err}");

    // A repeated stop, even with an already-elapsed bound, stays Failed and never turns into Done.
    let repeated = owner
        .stop(
            fx.data.clone(),
            &[],
            Instant::now(),
            Instant::now() - Duration::from_millis(5),
            None,
        )
        .await;
    assert!(!repeated.closed);
    assert_eq!(repeated.close, first.close);
}

#[tokio::test]
async fn ordered_stop_pending_at_bound_becomes_done_on_same_report_across_dropped_wait() {
    use crate::data_dir::{DataDir, DataDirError, Holder, LockKind};
    use crate::sqlite::DeletionExclusion;
    use crate::sqlite::storage::CloseState;
    use crate::sqlite::test_support::hook_next_export;

    let fx = Fixture::new();
    let path = fx._root.path().join("data");
    let storage =
        SqliteStorage::open(fx.data.clone(), StorageOptions::default()).expect("open storage");
    let owner = storage.custody_owner().expect("open custody owner");

    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let mut hold = Some((entered_tx, release_rx));
    hook_next_export(&path, move |point| {
        if point.at == "setting up the keeper"
            && let Some((entered, release)) = hold.take()
        {
            entered.send(()).expect("report backup reached keeper");
            release
                .recv_timeout(WATCHDOG)
                .map_err(std::io::Error::other)?;
            return Err(std::io::Error::other("synthetic end of held backup"));
        }
        Ok(())
    })
    .expect("install backup hold hook");

    let backup_storage = storage.clone();
    let backup_caller = fx.claim.caller.clone();
    let backup = std::thread::spawn(move || {
        backup_storage.backup(
            backup_caller,
            &DeletionExclusion::default(),
            "Ab_-0Ab_-0Ab_-0Ab_-0z",
        )
    });
    entered_rx
        .recv_timeout(WATCHDOG)
        .expect("backup reached keeper");

    let now = Instant::now();
    let mut report = owner
        .stop(fx.data.clone(), &[], now + SHORT, now + SHORT, None)
        .await;
    assert_eq!(report.close, CloseState::Pending);
    assert!(!report.closed);

    // Drop a bounded wait while still pending; the owned close keeps running.
    assert!(
        tokio::time::timeout(Duration::from_millis(20), report.wait_for_close())
            .await
            .is_err(),
        "close remains pending while backup is held"
    );
    assert_eq!(report.close, CloseState::Pending);

    // Directory stays held while backup is running.
    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    };
    let Fixture { _root, data, .. } = fx;
    drop(data);
    assert!(matches!(
        DataDir::acquire(&path, &holder),
        Err(DataDirError::Held(_))
    ));

    // Release backup: the same report settles to Done.
    release_tx.send(()).expect("release held backup");
    backup
        .join()
        .expect("join backup thread")
        .expect_err("hook terminates backup");
    tokio::time::timeout(WATCHDOG, report.wait_for_close())
        .await
        .expect("same close finishes before watchdog")
        .expect("same close settles to Done");
    assert_eq!(report.close, CloseState::Done);
    assert!(report.closed);
    drop(storage);
    drop(DataDir::acquire(&path, &holder).expect("directory free after close settles"));
    drop(_root);
}

async fn gated_tail_prune_scenario(missing_five: bool, confirm_late: bool) {
    use crate::sqlite::EventPruneAdmission;
    use orch_core::store::Entity;
    use orch_core::store::events::EventGap;
    use std::task::Poll;

    const CUTOFF: i64 = 1_767_225_600_000; // 2026-01-01 UTC
    let fx = Fixture::new();
    let storage =
        SqliteStorage::open(fx.data.clone(), StorageOptions::default()).expect("open storage");
    let caller = &fx.claim.caller;
    let run = serde_json::from_value(serde_json::json!({
        "id":"run", "task_id":"task", "agent_id":"task", "attempt":1,
        "status":"succeeded", "started_at":"2025-01-01T00:00:00Z",
        "finished_at":"2025-01-02T00:00:00Z",
        "workspace_path":"/synthetic", "prompt":"synthetic"
    }))
    .expect("construct terminal run");
    storage
        .transaction(
            caller.clone(),
            orch_core::store::Lane::Entities,
            move |unit| {
                unit.create(Entity::Run(Box::new(run)))?;
                Ok(())
            },
        )
        .await
        .expect("seed prune-eligible run");

    let writer = composed::writer_of(&storage, &fx).await;
    let owner = storage.custody_owner().expect("open custody owner");
    let mut claim = owner
        .claim(caller, &fx.claim.lease, 0)
        .expect("claim invented run");
    let tail = claim.tail();

    // 1-3 confirmed: 1 and 2 stored, 3 gapped.
    let mut first_two = Vec::new();
    for _ in 0..2 {
        let seq = claim.number().expect("number initial rows");
        first_two.push(numbered(seq, output()));
    }
    claim.rows(first_two).expect("submit rows 1 and 2");
    tokio::time::timeout(WATCHDOG, claim.settled())
        .await
        .expect("settle rows 1 and 2 before watchdog")
        .expect("confirm rows 1 and 2");
    assert_eq!(claim.number(), Some(3));
    claim
        .lost(EventGap {
            after_seq: 2,
            dropped: 1,
        })
        .expect("submit gap 3");
    tokio::time::timeout(WATCHDOG, claim.settled())
        .await
        .expect("settle gap 3 before watchdog")
        .expect("confirm gap 3");

    // 1 pruned, leaving 2 retained and 3 already gapped.
    writer
        .submit(Lane::Entities, None, |tx| {
            tx.execute(
                "DELETE FROM run_events WHERE project_id='p' AND run_id='run' AND seq=1",
                [],
            )?;
            Ok(())
        })
        .expect("queue delete of row 1")
        .wait()
        .expect("commit delete of row 1");
    assert_eq!(fx.coverage(), (vec![2], vec![(2, 1)]));

    // Enter abandoned-release tail at confirmed 3, admit 4 (and optionally 5).
    assert!(tail.enter_tail(3, 3));
    assert!(tail.admit_number(4));
    if missing_five {
        assert!(tail.admit_number(5));
    }
    // Commit row 4 in SQLite while its answer remains unanswered to the tail.
    writer
        .submit(Lane::Events, None, |tx| seed_events(tx, &[4]))
        .expect("queue commit of tail row 4")
        .wait()
        .expect("commit tail row 4 without answering tail");
    assert_eq!(fx.coverage(), (vec![2, 4], vec![(2, 1)]));

    // Preview skips the protected tail.
    let preview = storage
        .begin_event_prune(caller.clone())
        .expect("begin prune preview");
    let (runs, events, _) = preview
        .run_at(CUTOFF, Some(90), None, None, true)
        .await
        .expect("run prune preview");
    assert_eq!((runs, events), (0, 0));

    // Gate a real prune transaction on the writer before Stop capture.
    let (writer_entered_tx, writer_entered_rx) = mpsc::channel();
    let (writer_release_tx, writer_release_rx) = mpsc::channel::<()>();
    let held_writer = writer
        .submit(Lane::Maintenance, None, move |_| {
            writer_entered_tx.send(()).expect("report writer held");
            writer_release_rx
                .recv_timeout(WATCHDOG)
                .expect("release held writer");
            Ok(())
        })
        .expect("submit writer hold");
    writer_entered_rx
        .recv_timeout(WATCHDOG)
        .expect("writer reached hold");

    let pass = storage
        .begin_event_prune(caller.clone())
        .expect("begin real prune pass");
    let (submitted, release_receipt) = pass.hold_next_receipt();
    let prune = tokio::spawn(pass.run_at(CUTOFF, Some(90), None, None, false));
    tokio::time::timeout(WATCHDOG, submitted)
        .await
        .expect("prune admitted before watchdog")
        .expect("prune reached writer queue");

    storage.seal_event_prune(&caller.project);
    let now = Instant::now();
    let mut stopping =
        std::pin::pin!(owner.stop(fx.data.clone(), &[], now + AMPLE, now + AMPLE, None,));
    assert!(matches!(
        std::future::poll_fn(|cx| Poll::Ready(stopping.as_mut().poll(cx))).await,
        Poll::Pending
    ));

    // Both tail entry and advancement are fenced after cutoff.
    assert!(!tail.enter_tail(5, 3), "cutoff must refuse late tail entry");
    assert!(
        !tail.admit_number(6),
        "cutoff must refuse late tail number allocation"
    );

    if confirm_late {
        // Confirmation for 4 arrives AFTER capture and BEFORE the gated prune runs.
        tail.confirm_through(4);
    }

    // Release writer so the admitted prune transaction executes BEFORE Stop's final read.
    writer_release_tx.send(()).expect("release held writer");
    held_writer.wait().expect("writer hold finishes");
    release_receipt.send(()).expect("release prune receipt");
    let interrupted = tokio::time::timeout(WATCHDOG, prune)
        .await
        .expect("prune finishes before watchdog")
        .expect("join prune task")
        .expect_err("sealed prune admits no further batches");
    assert!(EventPruneAdmission::is_interruption(&interrupted));

    let report = stopping.await;
    assert!(report.closed && report.unrecorded.is_empty(), "{report:?}");
    if missing_five {
        assert_eq!(ranges(&report.recorded), [("p", "run", 5, 5)]);
    } else {
        assert!(
            report.recorded.is_empty(),
            "committed unanswered 4 must not produce a false gap: {:?}",
            report.recorded
        );
    }
    assert_eq!(fx.coverage(), (vec![2, 4], vec![(2, 1)]));

    // Reopen and verify exact gap recovery + idempotence.
    let recovered = recover_stop_record(&fx.data).expect("recover stop record");
    assert_eq!(
        (recovered.written, recovered.retired),
        (usize::from(missing_five), missing_five)
    );
    let expected_gaps = if missing_five {
        vec![(2, 1), (4, 1)]
    } else {
        vec![(2, 1)]
    };
    assert_eq!(fx.coverage(), (vec![2, 4], expected_gaps.clone()));
    let repeated = recover_stop_record(&fx.data).expect("idempotent second recovery");
    assert_eq!(repeated.written, 0);
    assert_eq!(fx.coverage(), (vec![2, 4], expected_gaps.clone()));

    // On a fresh reopen with a clean custody registry, prune deletes rows 2 and 4.
    let reopened =
        SqliteStorage::open(fx.data.clone(), StorageOptions::default()).expect("reopen storage");
    let pass = reopened
        .begin_event_prune(caller.clone())
        .expect("begin post-reopen prune");
    let (pruned_runs, pruned_events, _) = pass
        .run_at(CUTOFF, Some(90), None, None, false)
        .await
        .expect("prune rows 2 and 4 after reopen");
    assert_eq!((pruned_runs, pruned_events), (1, 2));
    assert_eq!(fx.coverage(), (vec![], expected_gaps));
    reopened.close().await.expect("close reopened storage");
}

#[tokio::test]
async fn tail_prune_excludes_deletion_for_committed_unanswered_4_still_unanswered() {
    gated_tail_prune_scenario(false, false).await;
}

#[tokio::test]
async fn tail_prune_excludes_deletion_for_committed_unanswered_4_with_late_confirmation() {
    gated_tail_prune_scenario(false, true).await;
}

#[tokio::test]
async fn tail_prune_records_only_genuinely_missing_5_still_unanswered() {
    gated_tail_prune_scenario(true, false).await;
}

#[tokio::test]
async fn tail_prune_records_only_genuinely_missing_5_with_late_confirmation() {
    gated_tail_prune_scenario(true, true).await;
}

#[tokio::test]
async fn tail_skips_database_read_when_fully_confirmed() {
    let fx = Fixture::new();
    let storage =
        SqliteStorage::open(fx.data.clone(), StorageOptions::default()).expect("open storage");
    let owner = storage.custody_owner().expect("open custody owner");
    let claim = owner
        .claim(&fx.claim.caller, &fx.claim.lease, 0)
        .expect("claim run");
    let tail = claim.tail();
    assert!(tail.enter_tail(0, 0));
    assert!(tail.admit_number(1));
    assert!(tail.admit_number(2));
    tail.confirm_through(2);
    // Damage the run's gap table: Stop must not read it because the tail is fully confirmed.
    damage(&fx, "run");

    let now = Instant::now();
    let report = owner
        .stop(fx.data.clone(), &[], now + AMPLE, now + AMPLE, None)
        .await;
    assert!(report.closed && report.unrecorded.is_empty(), "{report:?}");
    assert!(report.recorded.is_empty());
}
