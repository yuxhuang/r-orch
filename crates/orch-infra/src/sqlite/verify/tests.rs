use std::{
    path::Path,
    sync::{Mutex, mpsc},
    time::Duration,
};

use orch_core::store::retries::Retry;
use rusqlite::{
    OpenFlags,
    hooks::{AuthAction, AuthContext, Authorization},
    params,
};

use super::super::retry_message::Retries;
use super::*;

mod positions;
#[cfg(target_os = "linux")]
mod records;

fn database() -> (tempfile::TempDir, DataDir) {
    let (temp, data) = super::super::test_data();
    let mut writer = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    super::super::migrations::migrate(&data, &mut writer).unwrap();
    DiskBlobStore::open(data.root()).unwrap();
    (temp, data)
}

fn owner() -> Caller {
    Caller {
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
        project: "p".into(),
    }
}

fn request<'a>(
    caller: &'a Caller,
    failure: &'a FailureState,
    active: &'a ActiveReads,
    mode: IntegrityMode,
) -> Request<'a> {
    Request {
        caller,
        admitted_project: "p",
        mode,
        blobs: false,
        bounds: Bounds {
            deadline: Instant::now() + Duration::from_secs(30),
            expired: Arc::new(AtomicBool::new(false)),
            cancel: CancellationToken::new(),
            rows_per_walk: 1024,
        },
        failure,
        active,
        before_finish: None,
        finding_limit: None,
    }
}

fn writer(path: &Path) -> Connection {
    let conn = Connection::open(path).unwrap();
    conn.pragma_update(None, "foreign_keys", false).unwrap();
    conn
}

fn lease(conn: &Connection, task: &str, run: &str) {
    conn.execute(
        "INSERT INTO leases(project_id,task_id,run_id,agent_id,worker_id,epoch,lineage,state,granted_at,renewed_at,expires_at)
         VALUES ('p',?1,?2,?1,'synthetic',1,'generation','active',0,0,1)",
        params![task, run],
    ).unwrap();
    conn.execute(
        "INSERT INTO task_epochs(project_id,task_id,next_epoch) VALUES ('p',?1,2)",
        [task],
    )
    .unwrap();
}

/// Attempt 0 is the one fault of the row; any other attempt is healthy.
fn retry_row(conn: &Connection, task: &str, attempt: i64) {
    conn.execute(
        "INSERT INTO retry_queue(project_id,task_id,attempt,due_at,error)
         VALUES ('p',?1,?2,0,'{\"v\":1,\"inline\":\"ok\"}')",
        params![task, attempt],
    )
    .unwrap();
}

fn bad_attempt(task: &str) -> Finding {
    Finding::InvalidRetryRow {
        task: Name::Id(task.into()),
        check: findings::RetryCheck::Attempt,
        key_bytes: None,
    }
}

fn no_matching_run(task: &str) -> Finding {
    Finding::NoMatchingRun {
        lease: Name::Id(task.into()),
    }
}

/// The reader the verifier opens, with `seen` told what each statement it
/// prepares touches. Nothing is denied.
fn observed_reader(
    data: &DataDir,
    mut seen: impl FnMut(&AuthAction<'_>) + Send + 'static,
) -> super::super::Result<Connection> {
    let mut reader = open_reader(data)?;
    reader.authorizer(Some(move |context: AuthContext<'_>| {
        seen(&context.action);
        Authorization::Allow
    }))?;
    Ok(reader)
}

/// Only the retry walk selects this column.
fn retry_walk_entry(action: &AuthAction<'_>) -> bool {
    matches!(
        action,
        AuthAction::Read {
            table_name: "retry_queue",
            column_name: "error",
        }
    )
}

#[test]
fn owner_and_project_refusal_precede_open_and_stop_is_explicit() {
    let (_temp, data) = database();
    let failure = FailureState::new();
    let active = ActiveReads::default();
    let mut caller = owner();
    caller.principal = Principal::Worker {
        identity: "worker".into(),
    };
    let check = |caller: &Caller| {
        let report = verify_with(
            &data,
            &request(caller, &failure, &active, IntegrityMode::Quick),
            || panic!("refused reader factory"),
        );
        assert_eq!(report.stop, Some(Stop::Refused));
        assert!(report.findings.items.is_empty());
        assert!(report.pending.contains(&Check::Integrity));
    };
    check(&caller);
    caller = owner();
    caller.project = "foreign".into();
    check(&caller);
}

#[test]
fn a_fatal_native_open_error_is_observed_even_when_expiry_races_it() {
    let (_temp, data) = database();
    let caller = owner();
    let failure = FailureState::new();
    let active = ActiveReads::default();
    let options = request(&caller, &failure, &active, IntegrityMode::Quick);
    let report = verify_with(&data, &options, || {
        options.bounds.expired.store(true, Ordering::Release);
        Err(rusqlite::Error::SqliteFailure(
            ffi::Error::new(ffi::SQLITE_NOTADB),
            Some("synthetic diagnostic".into()),
        )
        .into())
    });
    assert_eq!(report.stop, Some(Stop::SnapshotUnavailable));
    assert!(report.findings.items.is_empty());
    let fatal = failure.failure().unwrap();
    assert_eq!(fatal.source, FailureSource::Tool);
    assert!(fatal.causes.iter().any(|(_, cause)| {
        *cause == super::super::writer::failure::FatalCause::SqliteNotADatabase
    }));
}

#[test]
fn quick_and_full_use_dedicated_reader_and_check_damage_before_any_walk() {
    for mode in [IntegrityMode::Quick, IntegrityMode::Full] {
        let (_temp, data) = database();
        let writer = writer(&data.database_path());
        writer
            .execute_batch(
                "CREATE TABLE synthetic_check(value INTEGER CHECK(value > 0)) STRICT;
            INSERT INTO synthetic_check VALUES (1);",
            )
            .unwrap();
        retry_row(&writer, "a-bad", 0);
        let failure = FailureState::new();
        let active = ActiveReads::default();
        let caller = owner();
        let options = request(&caller, &failure, &active, mode);
        let read_only = verify_with(&data, &options, || {
            Connection::open_with_flags(data.database_path(), OpenFlags::SQLITE_OPEN_READ_ONLY)
                .map_err(Into::into)
        });
        assert_eq!(read_only.stop, Some(Stop::SnapshotUnavailable));
        assert!(read_only.findings.items.is_empty());
        let healthy = verify(&data, &options);
        assert_eq!(healthy.stop, None);
        assert_eq!(healthy.findings.items, [bad_attempt("a-bad")]);
        assert!(!healthy.pending.contains(&Check::Integrity));
        assert!(!healthy.pending.contains(&Check::Retries));
        assert!(!healthy.pending.contains(&Check::BlobNames));
        assert!(!healthy.pending.contains(&Check::BlobBytes));

        writer
            .pragma_update(None, "ignore_check_constraints", true)
            .unwrap();
        writer
            .execute("INSERT INTO synthetic_check VALUES (-7)", [])
            .unwrap();
        lease(&writer, "lease-task", "missing-run");
        let report = verify(&data, &options);
        assert_eq!(report.stop, Some(Stop::IntegrityDamage));
        assert_eq!(report.findings.items, [Finding::IntegrityDamage {}]);
        assert!(report.pending.contains(&Check::Leases));
        assert!(report.pending.contains(&Check::ForeignKeys));
        assert!(report.pending.contains(&Check::Retries));
        assert!(failure.failure().is_some());
    }
}

#[test]
fn quick_and_full_walk_retries_after_one_integrity_check_of_their_mode() {
    for (mode, expected) in [
        (IntegrityMode::Quick, "quick_check"),
        (IntegrityMode::Full, "integrity_check"),
    ] {
        let (_temp, data) = database();
        retry_row(&writer(&data.database_path()), "a-bad", 0);
        let failure = FailureState::new();
        let active = ActiveReads::default();
        let caller = owner();
        let checks = Arc::new(Mutex::new(Vec::new()));
        let seen = checks.clone();
        let report = verify_with(&data, &request(&caller, &failure, &active, mode), || {
            observed_reader(&data, move |action| {
                if let AuthAction::Pragma {
                    pragma_name: name @ ("quick_check" | "integrity_check"),
                    ..
                } = action
                {
                    seen.lock().unwrap().push(name.to_string());
                }
            })
        });
        assert_eq!(report.findings.items, [bad_attempt("a-bad")]);
        assert!(!report.pending.contains(&Check::Retries));
        assert_eq!(*checks.lock().unwrap(), [expected]);
    }
}

#[test]
fn the_retry_walk_keeps_the_pin_across_a_commit_at_its_entry() {
    for mode in [IntegrityMode::Quick, IntegrityMode::Full] {
        let (_temp, data) = database();
        let first = writer(&data.database_path());
        retry_row(&first, "a-bad", 0);
        let failure = FailureState::new();
        let active = ActiveReads::default();
        let caller = owner();
        let options = request(&caller, &failure, &active, mode);
        let mut late = Some(writer(&data.database_path()));
        let committed = Arc::new(AtomicBool::new(false));
        let done = committed.clone();
        let report = verify_with(&data, &options, || {
            observed_reader(&data, move |action| {
                if retry_walk_entry(action)
                    && let Some(mut late) = late.take()
                {
                    let tx = late.transaction().unwrap();
                    tx.execute("DELETE FROM retry_queue", []).unwrap();
                    retry_row(&tx, "b-late", 0);
                    tx.commit().unwrap();
                    done.store(true, Ordering::SeqCst);
                }
            })
        });
        assert!(committed.load(Ordering::SeqCst));
        assert_eq!(report.findings.items, [bad_attempt("a-bad")]);
        assert_eq!(
            verify(&data, &options).findings.items,
            [bad_attempt("b-late")]
        );
    }
}

#[test]
fn the_retry_row_budget_counts_healthy_rows_and_keeps_the_prefix() {
    let (_temp, data) = database();
    let writer = writer(&data.database_path());
    retry_row(&writer, "a-bad", 0);
    for task in ["b", "c", "d"] {
        retry_row(&writer, task, 1);
    }
    let failure = FailureState::new();
    let active = ActiveReads::default();
    let caller = owner();
    for (rows, stop, pending) in [(3, Some(Stop::RowLimit), true), (4, None, false)] {
        let mut options = request(&caller, &failure, &active, IntegrityMode::Quick);
        options.bounds.rows_per_walk = rows;
        let report = verify(&data, &options);
        assert_eq!(report.stop, stop, "{rows}");
        assert_eq!(report.findings.items, [bad_attempt("a-bad")]);
        assert_eq!(report.pending.contains(&Check::Retries), pending, "{rows}");
    }
}

#[test]
fn every_chunk_row_spends_the_retry_row_budget_covered_or_not() {
    let (_temp, data) = database();
    let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let blobs = DiskBlobStore::open(data.root()).unwrap();
    let tx = conn.transaction().unwrap();
    Retries::new(&tx, &owner(), &blobs)
        .put_retry(
            &Retry {
                task: "big".into(),
                attempt: 1,
                due_at: 0,
                error: "e".repeat(70_000),
            },
            0,
        )
        .unwrap();
    // An inline row with one chunk row that no header covers.
    retry_row(&tx, "a", 1);
    tx.execute(
        "INSERT INTO retry_blob_refs
         SELECT project_id,'a',ordinal,sha256,size FROM retry_blob_refs WHERE task_id='big'",
        [],
    )
    .unwrap();
    tx.commit().unwrap();
    let failure = FailureState::new();
    let active = ActiveReads::default();
    let caller = owner();
    // Two queue rows, one headerless chunk row, the chunk row of the header
    // check, then both chunk rows in the last pass, the covered one included.
    // A budget that ends inside the header check finds no damage in that row.
    for (rows, stop, pending) in [
        (3, Some(Stop::RowLimit), true),
        (5, Some(Stop::RowLimit), true),
        (6, None, false),
    ] {
        let mut options = request(&caller, &failure, &active, IntegrityMode::Quick);
        options.bounds.rows_per_walk = rows;
        let report = verify(&data, &options);
        assert_eq!(report.stop, stop, "{rows}");
        assert_eq!(
            report.findings.items,
            [Finding::HeaderlessRetryChunk {
                task: Name::Id("a".into()),
                ordinal: 0,
            }]
        );
        assert_eq!(report.pending.contains(&Check::Retries), pending, "{rows}");
    }
}

/// Each fault is met by the header check of "big", which reads `read` chunk rows
/// behind two queue rows. The last pass reads the same rows again. A budget that
/// ends on the faulty row reports nothing of "big".
#[test]
fn a_malformed_or_surplus_chunk_row_spends_the_budget_before_it_is_read() {
    let cases = [
        ("UPDATE retry_blob_refs SET ordinal=1", "chunk order", 1),
        (
            "INSERT INTO retry_blob_refs
             SELECT project_id,task_id,1,sha256,size FROM retry_blob_refs",
            "chunk count",
            2,
        ),
        // A column that does not convert, not a value that fails a check.
        (
            "UPDATE blobs SET storage_location=CAST(X'ff' AS TEXT)",
            "column value",
            1,
        ),
    ];
    for (fault, label, read) in cases {
        for mode in [IntegrityMode::Quick, IntegrityMode::Full] {
            let (_temp, data) = database();
            let mut conn =
                open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
            let blobs = DiskBlobStore::open(data.root()).unwrap();
            let tx = conn.transaction().unwrap();
            Retries::new(&tx, &owner(), &blobs)
                .put_retry(
                    &Retry {
                        task: "big".into(),
                        attempt: 1,
                        due_at: 0,
                        error: "e".repeat(70_000),
                    },
                    0,
                )
                .unwrap();
            tx.commit().unwrap();
            let writer = writer(&data.database_path());
            writer.execute_batch(fault).unwrap();
            // The reader with no budget names the same fault.
            let unbounded = RetryReader::check_copy_complete(&writer, "p");
            assert!(
                matches!(
                    &unbounded,
                    Err(SqliteError::BackupRetryNaming { task: Some(task), check })
                        if task == "big" && *check == label
                ),
                "{label}: {unbounded:?}"
            );
            retry_row(&writer, "a-bad", 0);
            let damaged = || Finding::InvalidRetryRow {
                task: Name::Id("big".into()),
                check: findings::RetryCheck::from(label),
                key_bytes: None,
            };
            let failure = FailureState::new();
            let active = ActiveReads::default();
            let caller = owner();
            for (rows, found, stop, pending) in [
                (read + 1, false, Some(Stop::RowLimit), true),
                (read + 2, true, Some(Stop::RowLimit), true),
                (2 * read + 2, true, None, false),
            ] {
                let mut options = request(&caller, &failure, &active, mode);
                options.bounds.rows_per_walk = rows;
                let report = verify(&data, &options);
                let mut expected = vec![bad_attempt("a-bad")];
                if found {
                    expected.push(damaged());
                }
                assert_eq!(report.stop, stop, "{label} {rows}");
                assert_eq!(report.findings.items, expected, "{label} {rows}");
                assert_eq!(
                    report.pending.contains(&Check::Retries),
                    pending,
                    "{label} {rows}"
                );
                assert!(active.oldest().is_none(), "{label} {rows}");
            }
            // A repair committed at the walk's entry is not seen by the pinned read.
            let mut late = Some(writer);
            let report = verify_with(&data, &request(&caller, &failure, &active, mode), || {
                observed_reader(&data, move |action| {
                    if retry_walk_entry(action)
                        && let Some(late) = late.take()
                    {
                        late.execute_batch("DELETE FROM retry_blob_refs; DELETE FROM retry_queue")
                            .unwrap();
                    }
                })
            });
            assert_eq!(
                report.findings.items,
                [bad_attempt("a-bad"), damaged()],
                "{label}"
            );
            assert!(
                verify(&data, &request(&caller, &failure, &active, mode))
                    .findings
                    .items
                    .is_empty(),
                "{label}"
            );
            assert!(active.oldest().is_none(), "{label}");
            assert!(failure.failure().is_none(), "{label}");
        }
    }
}

/// The flag is what a checkpoint sets when it expires a pin. It is set here
/// after the last bounds check, where only the end of the registration sees it.
#[test]
fn an_expiry_after_the_last_bounds_check_is_seen_when_the_registration_ends() {
    for mode in [IntegrityMode::Quick, IntegrityMode::Full] {
        for (expire, stop) in [(false, None), (true, Some(Stop::SnapshotExpired))] {
            let (_temp, data) = database();
            retry_row(&writer(&data.database_path()), "a-bad", 0);
            let failure = FailureState::new();
            let active = ActiveReads::default();
            let caller = owner();
            let mut options = request(&caller, &failure, &active, mode);
            let expired = options.bounds.expired.clone();
            let reached = AtomicBool::new(false);
            let hook = || {
                assert!(active.oldest().is_some(), "the pin is still registered");
                reached.store(true, Ordering::SeqCst);
                if expire {
                    expired.store(true, Ordering::SeqCst);
                }
            };
            options.before_finish = Some(&hook);
            let report = verify(&data, &options);
            assert!(reached.load(Ordering::SeqCst));
            assert_eq!(report.stop, stop);
            assert_eq!(report.findings.items, [bad_attempt("a-bad")]);
            assert!(!report.pending.contains(&Check::Retries));
            assert!(active.oldest().is_none());
            assert!(failure.failure().is_none());
        }
    }
}

#[test]
fn the_retry_walk_keeps_the_first_100_findings_and_stays_incomplete() {
    let (_temp, data) = database();
    let mut writer = writer(&data.database_path());
    let tx = writer.transaction().unwrap();
    for n in 0..101 {
        retry_row(&tx, &format!("task-{n:03}"), 0);
    }
    tx.commit().unwrap();
    let failure = FailureState::new();
    let active = ActiveReads::default();
    let caller = owner();
    let report = verify(
        &data,
        &request(&caller, &failure, &active, IntegrityMode::Quick),
    );
    assert_eq!(report.stop, Some(Stop::FindingLimit));
    assert!(report.pending.contains(&Check::Retries));
    assert_eq!(
        report.findings.items,
        (0..100)
            .map(|n| bad_attempt(&format!("task-{n:03}")))
            .collect::<Vec<_>>()
    );
}

/// Frames that the verifier's pin keeps a checkpoint from copying.
fn grow(writer: &mut Connection, mebibytes: usize) {
    for first in (0..mebibytes).step_by(32) {
        let tx = writer.transaction().unwrap();
        for _ in first..mebibytes.min(first + 32) {
            tx.execute(
                "INSERT INTO synthetic_backlog VALUES(zeroblob(1048576))",
                [],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }
}

#[test]
fn a_checkpoint_expires_the_pin_only_over_both_limits() {
    const CEILING: u64 = 256 * 1024 * 1024;
    let (_temp, data) = database();
    let data = Arc::new(data);
    let setup = writer(&data.database_path());
    setup
        .execute_batch("CREATE TABLE synthetic_backlog(value BLOB) STRICT")
        .unwrap();
    lease(&setup, "lease-task", "missing-run");
    retry_row(&setup, "a-bad", 0);
    let failure = FailureState::new();
    let active = Arc::new(ActiveReads::default());
    let caller = owner();
    let mut options = request(&caller, &failure, &active, IntegrityMode::Quick);
    // Only the checkpoint may expire this read.
    options.bounds.deadline = Instant::now() + Duration::from_secs(600);
    let (send, observed) = mpsc::channel();
    let at_walk_entry = {
        let data = data.clone();
        let active = active.clone();
        let failure = failure.clone();
        let expired = options.bounds.expired.clone();
        let mut due = true;
        move |action: &AuthAction<'_>| {
            if !due || !retry_walk_entry(action) {
                return;
            }
            due = false;
            let memory = super::super::SqliteMemory::compatibility().unwrap();
            let mut late = writer(&data.database_path());
            late.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
            let mut checkpoint_after = |mebibytes, age| {
                grow(&mut late, mebibytes);
                active.age_for_test(age);
                let (seen, _) = active
                    .checkpoint_with_memory(&data, Synchronous::Normal, &failure, &memory, None)
                    .unwrap();
                let flag = expired.load(Ordering::SeqCst);
                send.send((seen.backlog_bytes, seen.interrupted, flag))
                    .unwrap();
            };
            checkpoint_after(1, Duration::from_secs(31));
            checkpoint_after(257, Duration::ZERO);
            checkpoint_after(0, Duration::from_secs(31));
        }
    };
    let report = verify_with(&data, &options, || observed_reader(&data, at_walk_entry));

    let observed: Vec<_> = observed.try_iter().collect();
    assert_eq!(observed.len(), 3);
    let (backlog, interrupted, expired) = observed[0];
    assert!(backlog > 0 && backlog < CEILING, "{backlog}");
    assert_eq!((interrupted, expired), (0, false), "age alone");
    let (backlog, interrupted, expired) = observed[1];
    assert!(backlog > CEILING, "{backlog}");
    assert_eq!((interrupted, expired), (0, false), "backlog alone");
    let (backlog, interrupted, expired) = observed[2];
    assert!(backlog > CEILING, "{backlog}");
    assert_eq!((interrupted, expired), (1, true), "both");

    assert_eq!(report.stop, Some(Stop::SnapshotExpired));
    assert_eq!(report.findings.items, [no_matching_run("lease-task")]);
    assert!(!report.pending.contains(&Check::Leases));
    assert!(report.pending.contains(&Check::Retries));
    assert!(active.oldest().is_none());
    assert!(failure.failure().is_none());
    // The expired flag never hides a native fatal code (R140).
    assert_eq!(options.code(ffi::SQLITE_INTERRUPT), Stop::SnapshotExpired);
    assert!(failure.failure().is_none());
    assert_eq!(options.code(ffi::SQLITE_CORRUPT), Stop::ReadFailed);
    assert!(failure.failure().is_some());
}

#[test]
fn every_exit_ends_the_registration_and_cancellation_keeps_the_prefix() {
    for (exit, stop) in [
        ("healthy", None),
        ("cancelled", Some(Stop::Cancelled)),
        ("unreadable status", Some(Stop::ReadFailed)),
        ("row budget", Some(Stop::RowLimit)),
        ("finding budget", Some(Stop::FindingLimit)),
        ("damage", Some(Stop::IntegrityDamage)),
        ("foreign schema", Some(Stop::SnapshotUnavailable)),
    ] {
        let (_temp, data) = database();
        let mut writer = writer(&data.database_path());
        let failure = FailureState::new();
        let active = Arc::new(ActiveReads::default());
        let caller = owner();
        let mut options = request(&caller, &failure, &active, IntegrityMode::Quick);
        let mut prefix = Vec::new();
        match exit {
            "cancelled" => {
                lease(&writer, "lease-task", "missing-run");
                retry_row(&writer, "a-bad", 0);
                prefix.push(no_matching_run("lease-task"));
            }
            "unreadable status" => {
                lease(&writer, "lease-task", "named-run");
                writer
                    .execute(
                        "INSERT INTO runs(project_id,id,task_id,agent_id,run_no,counted,epoch,status,revision)
                         VALUES ('p','named-run','lease-task','synthetic',1,0,1,'unrecognized',1)",
                        [],
                    )
                    .unwrap();
                prefix.push(Finding::UnreadableRunStatus {
                    lease: Name::Id("lease-task".into()),
                });
            }
            "row budget" => {
                retry_row(&writer, "a", 1);
                options.bounds.rows_per_walk = 0;
            }
            "finding budget" => {
                let tx = writer.transaction().unwrap();
                for n in 0..101 {
                    lease(&tx, &format!("task-{n:03}"), "missing-run");
                }
                tx.commit().unwrap();
                prefix.extend((0..100).map(|n| no_matching_run(&format!("task-{n:03}"))));
            }
            "damage" => {
                writer
                    .execute_batch(
                        "CREATE TABLE synthetic_check(value INTEGER CHECK(value > 0)) STRICT;
                         PRAGMA ignore_check_constraints=ON;
                         INSERT INTO synthetic_check VALUES (-7);",
                    )
                    .unwrap();
                prefix.push(Finding::IntegrityDamage {});
            }
            // An older schema opens and pins; a newer one is refused before that.
            "foreign schema" => writer.pragma_update(None, "user_version", 1).unwrap(),
            _ => (),
        }
        let live = Arc::new(AtomicBool::new(false));
        let watch = {
            let live = live.clone();
            let active = active.clone();
            let cancel = options.bounds.cancel.clone();
            move |action: &AuthAction<'_>| {
                if matches!(
                    action,
                    AuthAction::Pragma {
                        pragma_name: "user_version",
                        ..
                    }
                ) {
                    live.store(active.oldest().is_some(), Ordering::SeqCst);
                }
                if exit == "cancelled" && retry_walk_entry(action) {
                    cancel.cancel();
                }
            }
        };
        let report = verify_with(&data, &options, || observed_reader(&data, watch));
        assert_eq!(report.stop, stop, "{exit}");
        assert_eq!(report.findings.items, prefix, "{exit}");
        assert!(
            live.load(Ordering::SeqCst),
            "{exit}: the pin was registered"
        );
        assert!(active.oldest().is_none(), "{exit}: the registration ended");
    }
}

#[test]
fn lease_walk_sees_pinned_rows_after_concurrent_commit_and_uses_task_locators() {
    let (_temp, data) = database();
    let mut writer = writer(&data.database_path());
    lease(&writer, "lease-task", "named-run");
    writer
        .execute(
            "INSERT INTO runs(project_id,id,task_id,agent_id,run_no,counted,epoch,status,position,revision)
         VALUES ('p','named-run','other-task','synthetic',1,0,1,'succeeded',1,1)",
            [],
        )
        .unwrap();
    writer
        .execute(
            "INSERT INTO task_epochs(project_id,task_id,next_epoch) VALUES ('p','other-task',2)",
            [],
        )
        .unwrap();
    writer
        .execute("INSERT INTO counters VALUES ('p','position:run',1)", [])
        .unwrap();
    let mut reader = open_reader(&data).unwrap();
    let pin = reader.transaction().unwrap();
    check_integrity(&pin, IntegrityMode::Quick).unwrap();
    let repair = writer.transaction().unwrap();
    repair
        .execute(
            "UPDATE runs SET task_id='lease-task',status='running' WHERE id='named-run'",
            [],
        )
        .unwrap();
    repair.commit().unwrap();

    let caller = owner();
    let failure = FailureState::new();
    let active = ActiveReads::default();
    let options = request(&caller, &failure, &active, IntegrityMode::Quick);
    let mut pinned = Report::new(false);
    scan(&pin, &data, &options, &mut pinned).unwrap();
    assert_eq!(
        pinned.findings.items,
        [
            no_matching_run("lease-task"),
            Finding::FinishedRun {
                lease: Name::Id("lease-task".into())
            },
            nameless_run(),
        ]
    );
    drop(pin);
    assert_eq!(verify(&data, &options).findings.items, [nameless_run()]);

    writer
        .execute(
            "UPDATE runs SET status='unrecognized' WHERE id='named-run'",
            [],
        )
        .unwrap();
    let report = verify(&data, &options);
    assert_eq!(report.stop, Some(Stop::ReadFailed));
    assert_eq!(
        report.findings.items,
        [Finding::UnreadableRunStatus {
            lease: Name::Id("lease-task".into())
        },]
    );
}

/// The fixture's `named-run` row has no record, which the entity check names.
fn nameless_run() -> Finding {
    Finding::InvalidEntityRecord {
        row: Name::Id("named-run".into()),
    }
}

#[test]
fn bounded_lease_prefix_retains_first_100_and_marks_walk_incomplete() {
    let (_temp, data) = database();
    let mut writer = writer(&data.database_path());
    let tx = writer.transaction().unwrap();
    for n in 0..101 {
        lease(&tx, &format!("task-{n:03}"), "unmatched-run");
    }
    tx.commit().unwrap();
    let caller = owner();
    let failure = FailureState::new();
    let active = ActiveReads::default();
    let report = verify(
        &data,
        &request(&caller, &failure, &active, IntegrityMode::Quick),
    );
    assert_eq!(report.stop, Some(Stop::FindingLimit));
    assert!(report.pending.contains(&Check::Leases));
    assert_eq!(
        report.findings.items,
        (0..100)
            .map(|n| no_matching_run(&format!("task-{n:03}")))
            .collect::<Vec<_>>()
    );
}

#[test]
fn cancellation_and_expiry_before_open_and_after_a_prefix_are_terminal() {
    let (_temp, data) = database();
    let caller = owner();
    let failure = FailureState::new();
    let active = ActiveReads::default();
    for stop in [Stop::Cancelled, Stop::SnapshotExpired] {
        let options = request(&caller, &failure, &active, IntegrityMode::Quick);
        let mut prefix = Findings::default();
        let finding = || Finding::FinishedRun {
            lease: Name::Id("lease-task".into()),
        };
        assert!(prefix.emit(finding(), &options.bounds).is_continue());
        match stop {
            Stop::Cancelled => options.bounds.cancel.cancel(),
            Stop::SnapshotExpired => options.bounds.expired.store(true, Ordering::Release),
            _ => unreachable!(),
        }
        assert!(prefix.emit(finding(), &options.bounds).is_break());
        assert_eq!(prefix.stopped(&options.bounds), stop);
        assert_eq!(prefix.items, [finding()]);
        let report = verify_with(&data, &options, || panic!("stopped reader factory"));
        assert_eq!(report.stop, Some(stop));
    }
}

#[test]
fn stray_blob_leaf_is_redacted_and_a_symlink_is_left_in_place() {
    let (temp, data) = database();
    let dir = data
        .root()
        .open_dir("blobs")
        .unwrap()
        .open_dir("sha256")
        .unwrap();
    let first = dir.create_dir("aa").unwrap();
    let second = first.create_dir("bb").unwrap();
    let outside = temp.path().join("outside");
    std::fs::write(&outside, b"synthetic canary").unwrap();
    let stray = data
        .database_path()
        .parent()
        .unwrap()
        .join("blobs/sha256/aa/bb/stray-name");
    std::os::unix::fs::symlink(&outside, &stray).unwrap();
    let caller = owner();
    let failure = FailureState::new();
    let active = ActiveReads::default();
    let mut options = request(&caller, &failure, &active, IntegrityMode::Quick);
    options.blobs = true;
    let report = verify(&data, &options);
    assert_eq!(report.stop, None);
    assert_eq!(report.findings.items, [Finding::StrayBlobName {}]);
    assert_eq!(report.pending, []);
    assert_eq!(std::fs::read_link(stray).unwrap(), outside);
    assert_eq!(std::fs::read(outside).unwrap(), b"synthetic canary");
    drop(second);
}

#[test]
fn retry_budget_retains_the_typed_check_and_key_length() {
    let (_temp, data) = database();
    let writer = writer(&data.database_path());
    writer
        .execute(
            "INSERT INTO retry_queue(project_id,task_id,attempt,due_at,error)
         VALUES ('p','bad-attempt',0,0,'{}'), ('p',?1,1,0,'{}')",
            ["z".repeat(4_194_305)],
        )
        .unwrap();
    let caller = owner();
    let failure = FailureState::new();
    let active = ActiveReads::default();
    for mode in [IntegrityMode::Quick, IntegrityMode::Full] {
        let report = verify(&data, &request(&caller, &failure, &active, mode));
        assert_eq!(report.stop, Some(Stop::RetryKeyLimit));
        assert!(report.pending.contains(&Check::Retries));
        assert_eq!(
            report.findings.items,
            [
                bad_attempt("bad-attempt"),
                Finding::InvalidRetryRow {
                    task: Name::Unavailable,
                    check: findings::RetryCheck::TaskKeySize,
                    key_bytes: Some(4_194_305),
                },
            ]
        );
    }
}

/// The caller's read is given the pin only where the walk left it usable: a
/// handle that cannot run the CHECK constraints gets none.
#[test]
fn the_read_after_the_walk_runs_on_a_checking_handle_only() {
    let (_temp, data) = database();
    let failure = FailureState::new();
    let active = ActiveReads::default();
    let caller = owner();
    let options = request(&caller, &failure, &active, IntegrityMode::Quick);
    let (report, value) = run(
        &data,
        &options,
        || {
            Connection::open_with_flags(data.database_path(), OpenFlags::SQLITE_OPEN_READ_ONLY)
                .map_err(Into::into)
        },
        |_| panic!("read on a handle that cannot check"),
    );
    assert_eq!(report.stop, Some(Stop::SnapshotUnavailable));
    assert_eq!(value, None::<Result<(), Stop>>);
    let (report, value) = verify_then(&data, &options, |tx| !tx.is_autocommit());
    assert_eq!(report.stop, None);
    assert_eq!(value, Some(Ok(true)));
}
