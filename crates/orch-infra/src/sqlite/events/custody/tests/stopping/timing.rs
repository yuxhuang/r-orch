//! The S3 caller's timing requirements on the ordered custody stop.
use super::*;
use crate::data_dir::{DataDirError, Holder, LockKind};
use crate::sqlite::events::custody::owner::CustodyClaim;
use crate::sqlite::test_support::{StorageCloseEvent, hook_next_storage_close};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::oneshot;
use tokio::time::{sleep_until, timeout, timeout_at};

const DRAIN: Duration = Duration::from_secs(10);
const OWNERS_GATE: Duration = Duration::from_secs(12);
const RESPONSE: Duration = Duration::from_secs(15);
const WRITER_BOUND: Duration = Duration::from_secs(18);
const ENGINE_BOUND: Duration = Duration::from_secs(19);

fn claim(storage: &SqliteStorage, fx: &Fixture) -> CustodyClaim {
    storage
        .custody_owner()
        .expect("open the custody owner")
        .claim(&fx.claim.caller, &fx.claim.lease, 0)
        .expect("claim the invented run")
}

async fn collect_late_line(stop_first: bool) {
    let fx = Fixture::new();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default())
        .expect("open the invented storage");
    let mut claim = claim(&storage, &fx);
    let owner = storage.custody_owner().expect("use the same owner");
    let (mut output_pipe, input_pipe) = tokio::io::duplex(64);
    let mut lines = BufReader::new(input_pipe).lines();
    let mut pending = Box::pin(lines.next_line());
    assert!(futures::poll!(&mut pending).is_pending());

    let t0 = Instant::now();
    let mut stopping =
        std::pin::pin!(owner.stop(fx.data.clone(), &[], t0 + DRAIN, t0 + ENGINE_BOUND, None));
    if stop_first {
        // One poll is enough to move the real cutoff ahead of the pending line.
        let _ = futures::poll!(&mut stopping);
    }

    output_pipe
        .write_all(b"late line\n")
        .await
        .expect("send late output");
    output_pipe
        .shutdown()
        .await
        .expect("finish the output pipe");
    let line = pending
        .await
        .expect("read the late output")
        .expect("read one line");
    let number = claim.number();
    assert_eq!(
        number,
        Some(1),
        "the pending collector lost its late line at cutoff"
    );
    let mut event = output();
    event.data = serde_json::json!({"text": line});
    claim
        .rows(vec![numbered(number.expect("number the late line"), event)])
        .expect("hand the late line over to custody");
    assert!(lines.next_line().await.expect("read to EOF").is_none());
    timeout_at((t0 + DRAIN).into(), claim.settled())
        .await
        .expect("hand over within the drain budget")
        .expect("receive the late line's commit");
    let report = timeout_at((t0 + ENGINE_BOUND).into(), stopping)
        .await
        .expect("receive the in-process custody answer");
    assert!(report.closed && report.unrecorded.is_empty(), "{report:?}");
    assert_eq!(fx.coverage(), (vec![1], vec![]));
    let text = fx.reopen(|db| {
        db.query_row(
            "SELECT json_extract(payload, '$.data.text') FROM run_events
             WHERE project_id='p' AND run_id='run' AND seq=1",
            [],
            |row| row.get::<_, String>(0),
        )
        .expect("read back the late payload")
    });
    assert_eq!(text, "late line");
    assert!(report.recorded.is_empty());
}

#[tokio::test]
async fn a_pending_collector_can_hand_over_its_late_line_before_custody_stop() {
    collect_late_line(false).await;
}

#[tokio::test]
#[ignore = "intentional failing control: run alone with --ignored"]
async fn custody_stop_first_loses_the_pending_collectors_late_line() {
    collect_late_line(true).await;
}

/// A real writer transaction remains in its callback until the test releases it.
async fn hold_writer(
    storage: &SqliteStorage,
    fx: &Fixture,
) -> (mpsc::Sender<()>, crate::sqlite::WriteReceipt<()>) {
    let writer = composed::writer_of(storage, fx).await;
    let (entered, entry) = oneshot::channel();
    let (release, released) = mpsc::channel();
    let receipt = writer
        .submit(Lane::Maintenance, None, move |_| {
            let _ = entered.send(());
            // A dropped test also releases the callback.
            let _ = released.recv_timeout(ENGINE_BOUND + WATCHDOG);
            Ok(())
        })
        .expect("submit the transaction to the real writer");
    timeout(WATCHDOG, entry)
        .await
        .expect("the writer reaches the gate")
        .expect("the transaction reports entry");
    (release, receipt)
}

fn lock_holder() -> Holder {
    Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    }
}

#[tokio::test]
async fn a_writer_stuck_through_eighteen_names_every_affected_run_without_proof() {
    let fx = Fixture::new();
    let path = fx._root.path().join("data");
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default())
        .expect("open the invented storage");
    let mut original = claim(&storage, &fx);
    let owner = storage.custody_owner().expect("use the same owner");
    let mut other = fx.claim.lease.clone();
    other.task = "other-task".into();
    other.agent = "other-task".into();
    other.run = "other-run".into();
    other.epoch = 3;
    let mut other = owner
        .claim(&fx.claim.caller, &other, 0)
        .expect("claim the second invented run");
    assert_eq!(original.number(), Some(1));
    assert_eq!(other.number(), Some(1));
    let (release_writer, write) = hold_writer(&storage, &fx).await;

    let t0 = Instant::now();
    let (_reads_finished, reads_done) = oneshot::channel();
    let report = timeout_at(
        (t0 + ENGINE_BOUND).into(),
        owner.stop(
            fx.data.clone(),
            &[],
            t0 + DRAIN,
            t0 + WRITER_BOUND,
            Some((t0 + ENGINE_BOUND, reads_done)),
        ),
    )
    .await
    .expect("custody answers within the engine's outer budget");
    assert!(t0.elapsed() >= WRITER_BOUND);
    assert!(!report.closed);
    assert_eq!(
        report.unrecorded,
        named(&[("p", "run"), ("p", "other-run")])
    );
    assert!(
        report
            .cause
            .as_deref()
            .is_some_and(|cause| cause.contains("writer did not end"))
    );
    assert!(report.recorded.is_empty());
    assert_eq!(record_bytes(&fx), None);

    let Fixture { _root, data, .. } = fx;
    drop(data);
    assert!(
        matches!(
            DataDir::acquire_existing(&path, &lock_holder()),
            Err(DataDirError::Held(_))
        ),
        "a bounded answer must leave the running writer's directory locked"
    );
    release_writer
        .send(())
        .expect("release the running transaction");
    write.wait().expect("the held transaction settles");
    assert!(storage.close_by(Instant::now() + WATCHDOG).await);
    let reopened = DataDir::acquire_existing(&path, &lock_holder())
        .expect("the directory is released after worker settlement");
    assert_eq!(
        recover_stop_record(&reopened)
            .expect("reopen after incomplete stop")
            .written,
        0
    );
}

/// Returns the real close-entry time, the survivor result and the custody answer.
async fn ended_writer_with_pending_survivor(late: bool) -> (Duration, bool, Duration) {
    let fx = Fixture::new();
    // Enough rows for the real lease scan to reach SQLite's progress handler.
    fx.write(|tx| {
        tx.execute(
            "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<128)
             INSERT INTO leases (project_id,task_id,run_id,agent_id,worker_id,epoch,lineage,
                                 state,granted_at,renewed_at,expires_at)
             SELECT 'p','task-'||x,'run-'||x,'agent-'||x,'local_worker',x+3,
                    (SELECT value FROM daemon_config WHERE key='lineage'),'active',0,0,1
             FROM n",
            [],
        )?;
        Ok(())
    })
    .expect("seed the invented survivor snapshot");
    let (close_tx, mut close_rx) = tokio::sync::mpsc::unbounded_channel();
    hook_next_storage_close(&fx._root.path().join("data"), false, move |event| {
        if matches!(event, StorageCloseEvent::Entered) {
            let _ = close_tx.send(Instant::now());
        }
    })
    .expect("observe the storage close entry");
    let armed = Arc::new(AtomicBool::new(false));
    let running = armed.clone();
    let (entered, entry) = oneshot::channel();
    let (resume, resumed) = mpsc::channel();
    let mut entered = Some(entered);
    let storage = SqliteStorage::open(
        fx.data.clone(),
        StorageOptions {
            read_connections: 1,
            reader_progress: Some(Box::new(move || {
                if running.load(Ordering::SeqCst)
                    && let Some(entered) = entered.take()
                {
                    let _ = entered.send(());
                    return resumed.recv_timeout(ENGINE_BOUND + WATCHDOG).is_err();
                }
                false
            })),
            ..StorageOptions::default()
        },
    )
    .expect("open the invented storage");
    let mut claim = claim(&storage, &fx);
    let owner = storage.custody_owner().expect("use the same owner");
    assert_eq!(claim.number(), Some(1));
    let (release_writer, write) = hold_writer(&storage, &fx).await;

    let mut survivor = std::pin::pin!(storage.read_with_activity_at_pin(
        fx.claim.caller.clone(),
        async {
            armed.store(true, Ordering::SeqCst);
            Ok(())
        }
    ));
    let t0 = Instant::now();
    tokio::select! {
        _ = &mut survivor => panic!("survivor ended before its gate"),
        running = entry => running.expect("the survivor reaches the gate in running SQL"),
        () = sleep_until((t0 + DRAIN).into()) => panic!("survivor SQL did not start"),
    }
    if late {
        // The deadline branch begins the same call at +10. The read stays pinned.
        sleep_until((t0 + DRAIN).into()).await;
    }

    let (reads_finished, reads_done) = oneshot::channel();
    let mut stopping = std::pin::pin!(owner.stop(
        fx.data.clone(),
        &[],
        t0 + DRAIN,
        t0 + ENGINE_BOUND,
        Some((t0 + RESPONSE, reads_done)),
    ));
    assert!(
        futures::poll!(&mut stopping).is_pending(),
        "the writer is still running"
    );
    assert!(claim.number().is_none(), "numbering ends before the writer");
    assert_eq!(record_bytes(&fx), None, "no ranges while the writer runs");
    release_writer
        .send(())
        .expect("end the writer while the survivor is pinned");
    write.wait().expect("the held transaction settles");

    let release_survivor = async {
        // Keep SQL pinned through the owners gate, then finish the read within
        // its response budget. If close comes first, let the failed read retire.
        let early_close = tokio::select! {
            at = close_rx.recv() => Some(at.expect("observe close entry")),
            () = sleep_until((t0 + OWNERS_GATE).into()) => None,
        };
        resume.send(()).expect("release the pinned survivor");
        let survived = survivor.await.is_ok_and(|(_, leases)| leases.len() == 130);
        let _ = reads_finished.send(());
        let at = match early_close {
            Some(at) => at,
            None => close_rx.recv().await.expect("observe close after the gate"),
        };
        (at.duration_since(t0), survived)
    };
    let finished = async {
        let report = stopping.await;
        (report, t0.elapsed())
    };
    let ((report, answered), (close_at, survived)) =
        timeout_at((t0 + ENGINE_BOUND).into(), async {
            tokio::join!(finished, release_survivor)
        })
        .await
        .expect("the in-process proof completes before the outer budget");
    assert_eq!(ranges(&report.recorded), [("p", "run", 1, 1)]);
    assert!(report.closed && report.unrecorded.is_empty(), "{report:?}");
    assert_eq!(start(&fx).written, 1);
    assert_eq!(start(&fx).written, 0);
    assert_eq!(fx.coverage(), (vec![], vec![(0, 1)]));
    (close_at, survived, answered)
}

#[tokio::test]
async fn custody_close_waits_for_survivors_and_the_owners_gate() {
    let early = ended_writer_with_pending_survivor(false).await;
    let late = ended_writer_with_pending_survivor(true).await;
    for (close, survived, answer) in [early, late] {
        assert!(
            close >= OWNERS_GATE && survived,
            "storage closed before the owners gate or interrupted the survivor: early={early:?}, late={late:?}"
        );
        assert!(answer <= ENGINE_BOUND);
    }
}

#[tokio::test]
async fn a_ready_read_signal_allows_close_before_the_deadline() {
    let fx = Fixture::new();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default())
        .expect("open the invented storage");
    let owner = storage.custody_owner().expect("open the custody owner");
    let (finished, done) = oneshot::channel();
    finished.send(()).expect("signal that the reads are done");
    let now = Instant::now();
    let report = timeout(
        SHORT * 10,
        owner.stop(
            fx.data.clone(),
            &[],
            now + AMPLE,
            now + AMPLE,
            Some((now + AMPLE, done)),
        ),
    )
    .await
    .expect("a ready signal permits close without waiting for the deadline");
    assert!(report.closed && report.unrecorded.is_empty(), "{report:?}");
}

#[tokio::test]
async fn an_absent_read_signal_waits_only_until_the_read_deadline() {
    let fx = Fixture::new();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default())
        .expect("open the invented storage");
    let owner = storage.custody_owner().expect("open the custody owner");
    let (_finished, done) = oneshot::channel();
    let now = Instant::now();
    let deadline = now + SHORT;
    let report = timeout(
        SHORT * 10,
        owner.stop(
            fx.data.clone(),
            &[],
            now + AMPLE,
            now + AMPLE,
            Some((deadline, done)),
        ),
    )
    .await
    .expect("close after the missing signal's deadline");
    assert!(Instant::now() >= deadline);
    assert!(report.closed && report.unrecorded.is_empty(), "{report:?}");
}

#[tokio::test]
async fn a_dropped_read_signal_waits_only_until_the_stop_bound() {
    let fx = Fixture::new();
    let (close_tx, mut close_rx) = tokio::sync::mpsc::unbounded_channel();
    hook_next_storage_close(&fx._root.path().join("data"), false, move |event| {
        if matches!(event, StorageCloseEvent::Entered) {
            let _ = close_tx.send(Instant::now());
        }
    })
    .expect("observe the storage close entry");
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default())
        .expect("open the invented storage");
    let owner = storage.custody_owner().expect("open the custody owner");
    let (finished, done) = oneshot::channel();
    drop(finished);
    let now = Instant::now();
    let bound = now + SHORT;
    let report = timeout(
        SHORT * 10,
        owner.stop(
            fx.data.clone(),
            &[],
            bound,
            bound,
            Some((now + AMPLE, done)),
        ),
    )
    .await
    .expect("a dropped signal cannot extend the stop bound");
    assert!(close_rx.try_recv().expect("observed close entry") >= bound);
    assert!(report.unrecorded.is_empty(), "{report:?}");
}

#[tokio::test]
async fn a_repeated_stop_does_not_wait_for_another_read_signal() {
    let fx = Fixture::new();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default())
        .expect("open the invented storage");
    let owner = storage.custody_owner().expect("open the custody owner");
    let now = Instant::now();
    let (finished, done) = oneshot::channel();
    finished.send(()).expect("signal that the reads are done");
    let first = owner
        .stop(
            fx.data.clone(),
            &[],
            now + AMPLE,
            now + AMPLE,
            Some((now + AMPLE, done)),
        )
        .await;
    assert!(first.closed && first.unrecorded.is_empty(), "{first:?}");

    let (_finished, done) = oneshot::channel();
    let now = Instant::now();
    let retry = timeout(
        SHORT * 10,
        owner.stop(
            fx.data.clone(),
            &[],
            now + AMPLE,
            now + AMPLE,
            Some((now + AMPLE, done)),
        ),
    )
    .await
    .expect("the second stop does not wait for reads again");
    assert!(retry.closed && retry.unrecorded.is_empty(), "{retry:?}");
}
