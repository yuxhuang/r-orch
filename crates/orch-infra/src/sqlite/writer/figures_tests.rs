use super::figures::{Collector, CommitTime, Figures, file_length};
use super::*;
use crate::sqlite::{ConnectionRole, SqliteError, Synchronous, open_connection, test_data};

fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

fn one_sample(time: Duration) -> CommitTime {
    CommitTime {
        count: 1,
        total: time,
        last: time,
    }
}

/// One request on a writer connection under the injected accounting clock.
/// COMMIT takes `commit` on that clock at each attempt.
fn run_one(
    journal: &str,
    commit: Duration,
    answer: Option<c_int>,
    wait: impl Fn(Duration, &rusqlite::Connection),
    body: impl FnOnce(&Transaction<'_>) -> Result<()>,
) -> (Result<()>, Episode, Figures) {
    let (_root, data) = test_data();
    let mut connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open a test connection");
    connection
        .execute_batch(&format!(
            "PRAGMA journal_mode = {journal}; CREATE TABLE sample(id INTEGER PRIMARY KEY) STRICT"
        ))
        .expect("prepare the sample table");
    connection
        .busy_timeout(Duration::ZERO)
        .expect("turn the busy wait off");
    // In rollback-journal mode this reader lets the insert through and holds
    // COMMIT off until it ends its read.
    let reader = rusqlite::Connection::open(data.database_path()).expect("open the reader");
    reader.execute_batch("BEGIN").expect("begin the read");
    reader
        .query_row("SELECT count(*) FROM sample", [], |r| r.get::<_, i64>(0))
        .expect("read under the reader");
    if journal == "WAL" {
        reader.execute_batch("ROLLBACK").expect("end the read");
    }
    let gate = Gate::install(&mut connection).expect("install the gate");
    *gate.commit_probe.lock().expect("set the probe") =
        Some(Box::new(move |_: &Transaction<'_>| {
            accounting_clock::advance(commit);
            answer.map(|code| {
                Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(code),
                    None,
                ))
            })
        }));
    let state = FailureState::new();
    let episode = Episode::new(state.clone(), None);
    let start = Instant::now();
    let result = accounting_clock::with_time(start, || {
        execute_episode(
            &mut connection,
            &gate,
            &state,
            &episode,
            &|| start,
            &|piece| {
                accounting_clock::advance(piece);
                wait(piece, &reader);
            },
            body,
        )
    });
    (result, episode, gate.figures.figures())
}

fn insert_taking(work: Duration) -> impl FnOnce(&Transaction<'_>) -> Result<()> {
    move |tx| {
        tx.execute("INSERT INTO sample VALUES(1)", [])?;
        accounting_clock::advance(work);
        Ok(())
    }
}

#[test]
fn commit_time_is_apart_from_work_on_success() {
    let (result, episode, figures) = run_one(
        "WAL",
        ms(7),
        None,
        |_, _| panic!("no retry"),
        insert_taking(ms(2)),
    );
    result.expect("the request commits");
    assert_eq!(figures.commit, one_sample(ms(7)));
    assert_eq!(figures.committed, Some(ms(7)));
    assert_eq!(
        episode.snapshot().2.work,
        ms(9),
        "work still includes COMMIT"
    );
}

#[test]
fn busy_retries_are_one_commit_sample_without_their_waits() {
    let waits = std::cell::Cell::new(0);
    let (result, episode, figures) = run_one(
        "DELETE",
        ms(3),
        None,
        |_, reader| {
            waits.set(waits.get() + 1);
            reader.execute_batch("ROLLBACK").expect("end the read");
        },
        insert_taking(ms(2)),
    );
    result.expect("the retried request commits");
    assert_eq!(waits.get(), 1, "one BUSY COMMIT, then the one that commits");
    assert_eq!(figures.commit, one_sample(ms(6)));
    assert_eq!(figures.committed, Some(ms(6)));
    assert_eq!(episode.snapshot().2.work, ms(8));
}

#[test]
fn a_failed_commit_records_its_time() {
    let (result, episode, figures) = run_one(
        "WAL",
        ms(5),
        Some(rusqlite::ffi::SQLITE_ERROR),
        |_, _| panic!("no retry"),
        insert_taking(ms(2)),
    );
    assert!(matches!(result, Err(SqliteError::Sql(_))), "{result:?}");
    assert_eq!(episode.snapshot().0, WriteOutcome::RolledBack);
    assert_eq!(figures.commit, one_sample(ms(5)));
    assert_eq!(figures.committed, None);
    assert_eq!(episode.snapshot().2.work, ms(7));
}

#[test]
fn a_transaction_that_runs_no_commit_records_no_commit_time() {
    let failed = |_: &Transaction<'_>| -> Result<()> { Err(SqliteError::Overloaded) };
    let (result, _, figures) = run_one("WAL", ms(5), None, |_, _| panic!("no retry"), failed);
    assert!(result.is_err());
    assert_eq!(figures, Figures::default());

    // A commit fence refuses the attempt before SQLite is asked.
    let fenced = |_: &Transaction<'_>| -> Result<()> {
        arm_commit_fence(
            Arc::default(),
            Arc::new(AtomicBool::new(true)),
            Arc::default(),
        );
        Ok(())
    };
    let (result, _, figures) = run_one("WAL", ms(5), None, |_, _| panic!("no retry"), fenced);
    assert!(result.is_err());
    assert_eq!(figures, Figures::default());
}

#[test]
fn samples_add_up_and_an_unreadable_length_is_not_zero() {
    let collector = Collector::default();
    assert_eq!(collector.figures(), Figures::default());
    collector.sampled(ms(4));
    collector.committed(ms(4));
    collector.sampled(ms(1));
    assert_eq!(
        collector.figures(),
        Figures {
            commit: CommitTime {
                count: 2,
                total: ms(5),
                last: ms(1),
            },
            committed: Some(ms(4)),
        }
    );

    // No connection is opened, so the names under the root are the test's own.
    let (root, data) = test_data();
    let log = root.path().join("data/orch.db-wal");
    assert_eq!(file_length(data.root()), None, "an absent log is not 0");
    std::fs::write(&log, b"").expect("write an empty log");
    assert_eq!(file_length(data.root()), Some(0));
    std::fs::write(&log, b"seven b").expect("write a log");
    assert_eq!(file_length(data.root()), Some(7));

    std::fs::remove_file(&log).expect("remove the log");
    std::fs::write(root.path().join("target"), b"not the log").expect("write a target");
    std::os::unix::fs::symlink(root.path().join("target"), &log).expect("link the name");
    assert_eq!(file_length(data.root()), None, "a link is not followed");
    std::fs::remove_file(&log).expect("remove the link");
    std::fs::create_dir(&log).expect("make a directory");
    assert_eq!(
        file_length(data.root()),
        None,
        "a directory has no log length"
    );
    std::fs::remove_dir(&log).expect("remove the directory");
    nix::unistd::mkfifo(&log, nix::sys::stat::Mode::S_IRWXU).expect("make a fifo");
    assert_eq!(file_length(data.root()), None, "a fifo has no log length");
}

#[test]
fn a_failed_or_unknown_commit_keeps_the_committed_time() {
    use crate::sqlite::test_support::CommitFault;

    for fault in [
        CommitFault::CommittedUnknown,
        CommitFault::RolledBackUnknown,
    ] {
        let (_root, data) = test_data();
        let (writer, handle) =
            Writer::open(&data, Synchronous::Normal, 8).expect("open the writer");
        let control = writer.synthetic_control();
        std::thread::scope(|scope| {
            let handle = handle;
            scope.spawn(move || writer.run());
            let write = |sql: &'static str| {
                handle
                    .submit(Lane::Entities, None, move |tx| Ok(tx.execute_batch(sql)?))
                    .expect("submit the write")
                    .wait()
            };
            assert_eq!(handle.committed_time(), None);
            write("CREATE TABLE sample(id INTEGER PRIMARY KEY) STRICT").expect("commit");
            let before = handle.figures();
            assert_eq!(before.committed, Some(before.commit.total));

            control.arm(fault).expect("arm the fault");
            write("INSERT INTO sample VALUES(1)").expect_err("the armed fault");
            let after = handle.figures();
            assert_eq!(after.commit.count, 2, "the attempt was sampled");
            assert_eq!(after.committed, before.committed);
        });
    }
}

#[test]
fn the_backlog_is_zero_while_the_log_file_keeps_its_length() {
    let (root, data) = test_data();
    let wal = Arc::new(wal::WalLog::default());
    let (mut writer, handle) =
        Writer::open(&data, Synchronous::Normal, 8).expect("open the writer");
    writer.track_wal(&wal).expect("track the log");
    let file = || {
        std::fs::metadata(root.path().join("data/orch.db-wal"))
            .expect("stat the log file")
            .len()
    };
    let backlog = || wal.backlog_bytes().expect("a backlog was reported");
    std::thread::scope(|scope| {
        // Owned by the scope's body, so that an assertion that fails closes
        // the writer before the scope joins it.
        let handle = handle;
        scope.spawn(move || writer.run());
        let write = |sql: &'static str| {
            handle
                .submit(Lane::Entities, None, move |tx| Ok(tx.execute_batch(sql)?))
                .expect("submit the write")
                .wait()
                .expect("commit the write");
        };
        write("CREATE TABLE sample(id INTEGER PRIMARY KEY, body BLOB) STRICT");
        write("INSERT INTO sample VALUES(1, zeroblob(262144))");
        assert_eq!(handle.figures().commit.count, 2);
        let before = file_length(data.root());
        assert_eq!(before, Some(file()));
        assert!(backlog() > 262_144, "{}", backlog());

        let checkpoint = open_connection(&data, ConnectionRole::Checkpoint, Synchronous::Normal)
            .expect("open a test connection");
        let slot = wal.slot();
        let call = slot.begin();
        let (log, copied) = checkpoint
            .wal_checkpoint_v2(Some("main"), rusqlite::wal::CheckpointMode::PASSIVE)
            .expect("run a passive checkpoint");
        assert_eq!(log, copied, "no reader holds the checkpoint back");
        call.finish(
            log.try_into().expect("a frame count is not negative"),
            copied.try_into().expect("a frame count is not negative"),
        );
        assert_eq!(backlog(), 0);
        assert_eq!(file_length(data.root()), before);
        assert_eq!(file_length(data.root()), Some(file()));

        // The log starts again inside the same file.
        write("INSERT INTO sample VALUES(2, NULL)");
        assert_eq!(file_length(data.root()), before);
        assert!(backlog() < 262_144, "{}", backlog());
        assert!(backlog() > 0);
    });
}
