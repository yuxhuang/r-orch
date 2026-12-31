mod composed;
mod owner_tests;
mod stopping;

use super::*;
use crate::data_dir::DataDir;
use crate::sqlite::test_support::CommitFault;
use crate::sqlite::{
    ConnectionRole, Lane, SqliteStorage, StorageOptions, Synchronous, Writer, WriterHandle,
    migrations, open_connection,
};
use orch_core::store::{Principal, StorageExt};
use orch_domain::RunEventType;
use rusqlite::Connection;
use std::future::poll_fn;
use std::time::Duration;

const WATCHDOG: Duration = Duration::from_secs(15);

struct Fixture {
    _root: tempfile::TempDir,
    data: Arc<DataDir>,
    claim: Claim,
}

impl Fixture {
    fn new() -> Self {
        let (root, data) = crate::sqlite::test_data();
        let lineage = {
            let mut conn =
                open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
            migrations::migrate(&data, &mut conn).unwrap();
            let lineage: String = conn
                .query_row(
                    "SELECT value FROM daemon_config WHERE key='lineage'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            for (project, task, run, epoch) in [
                ("p", "task", "run", 2),
                ("q", "task", "run", 2),
                ("p", "other-task", "other-run", 3),
            ] {
                conn.execute(
                    "INSERT INTO leases (project_id,task_id,run_id,agent_id,worker_id,epoch,lineage,
                                         state,granted_at,renewed_at,expires_at)
                     VALUES (?1,?2,?3,?2,'local_worker',?4,?5,'active',0,0,1)",
                    params![project, task, run, epoch, lineage],
                ).unwrap();
            }
            lineage
        };
        Self {
            _root: root,
            data: Arc::new(data),
            claim: Claim {
                caller: Caller {
                    project: "p".into(),
                    principal: Principal::Owner {
                        identity: "synthetic".into(),
                    },
                },
                lease: Lease {
                    task: "task".into(),
                    run: "run".into(),
                    agent: "task".into(),
                    lineage,
                    epoch: 2,
                    expires_at: 1,
                },
            },
        }
    }

    fn custody(&self) -> Custody {
        Custody::from_stored(self.claim.clone(), 0)
    }

    fn with_writer<T>(
        &self,
        run: impl FnOnce(&WriterHandle, crate::sqlite::test_support::CommitControl) -> T,
    ) -> T {
        let (writer, handle) = Writer::open(&self.data, Synchronous::Normal, 8).unwrap();
        let faults = writer.synthetic_control();
        struct Close<'a>(&'a WriterHandle);
        impl Drop for Close<'_> {
            fn drop(&mut self) {
                self.0.close();
            }
        }
        std::thread::scope(|scope| {
            scope.spawn(|| writer.run());
            let _close = Close(&handle);
            run(&handle, faults)
        })
    }

    fn write<T: Send + 'static>(
        &self,
        job: impl FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.with_writer(|writer, _| writer.submit(Lane::Entities, None, job).unwrap().wait())
    }

    fn reopen<T>(&self, read: impl FnOnce(&Connection) -> T) -> T {
        let conn =
            open_connection(&self.data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        read(&conn)
    }

    fn coverage(&self) -> (Vec<i64>, Vec<(i64, i64)>) {
        self.reopen(|db| {
            let mut events = db.prepare("SELECT seq FROM run_events WHERE project_id='p' AND run_id='run' ORDER BY seq").unwrap();
            let rows = events.query_map([], |row| row.get(0)).unwrap().collect::<rusqlite::Result<_>>().unwrap();
            let mut gaps = db.prepare("SELECT after_seq,dropped FROM run_event_gaps WHERE project_id='p' AND run_id='run' ORDER BY after_seq").unwrap();
            let gaps = gaps.query_map([], |row| Ok((row.get(0)?, row.get(1)?))).unwrap().collect::<rusqlite::Result<_>>().unwrap();
            (rows, gaps)
        })
    }

    fn lease_and_intent(&self) -> (i64, i64) {
        self.reopen(|db| {
            db.query_row(
                "SELECT (SELECT count(*) FROM leases WHERE project_id='p' AND task_id='task'),
                    (SELECT count(*) FROM intents WHERE project_id='p' AND run_id='run')",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap()
        })
    }

    fn settle_fragment(&self, claim: &mut Custody) {
        let plan = claim.fragment_plan().unwrap();
        let proof = self.with_writer(|writer, _| plan.settle(writer)).unwrap();
        claim.fragment_settled(proof).unwrap();
    }

    fn settle(&self, claim: &mut Custody) {
        let plan = claim.settlement().unwrap();
        let proof = self.with_writer(|writer, _| plan.settle(writer)).unwrap();
        claim.settled(proof).unwrap();
    }
}

fn join(claim: &mut Custody) -> Holder {
    let bound = claim.claim.clone();
    claim
        .join(Some((&bound.caller.project, &bound.lease)))
        .unwrap()
}

fn output() -> RunEvent {
    RunEvent {
        timestamp: "2026-01-01T00:00:00Z".into(),
        event_type: RunEventType::AgentOutput,
        data: serde_json::json!({"text":"synthetic"}),
    }
}

fn push(claim: &mut Custody, count: usize, options: &EventProducerOptions) {
    let events = (0..count)
        .map(|_| {
            let (mode, seq) = claim.number();
            assert_eq!(mode, Intake::Open);
            numbered(seq.unwrap(), output())
        })
        .collect();
    claim
        .collect(&Envelope::for_producer(options), events)
        .unwrap();
}

fn lose(claim: &mut Custody, count: u64) {
    let first = claim.high + 1;
    for _ in 0..count {
        assert!(claim.number().1.is_some());
    }
    claim.loss(Span::new(first, claim.high).unwrap()).unwrap();
    claim.offer_next(|_| panic!("no offer for known loss"));
}

fn mark_released(tx: &Transaction<'_>, _route: Route) -> Result<()> {
    tx.execute(
        "INSERT INTO intents (project_id,id,run_id,kind,payload,created_at)
         VALUES ('p',1,'run','synthetic','{}',0)",
        [],
    )?;
    tx.execute(
        "DELETE FROM leases WHERE project_id='p' AND task_id='task'",
        [],
    )?;
    Ok(())
}

fn seed_events(tx: &Transaction<'_>, seq: &[i64]) -> Result<()> {
    for seq in seq {
        tx.execute(
            "INSERT INTO run_events (project_id,run_id,seq,at,type,payload)
             VALUES ('p','run',?1,0,'agent_output','damaged or unavailable payload')",
            [seq],
        )?;
    }
    Ok(())
}

#[test]
fn coverage_cannot_advance_over_an_unconfirmed_number() {
    let fx = Fixture::new();
    let mut claim = fx.custody();
    assert_eq!(claim.number().1, Some(1));
    assert_eq!(claim.number().1, Some(2));
    assert_eq!(claim.number().1, Some(3));
    claim.handed = 3;
    claim.answer(
        Span::new(1, 3).expect("valid span"),
        Err(append_failure(1, 2, false)),
    );
    assert_eq!(claim.covered_through, 1);
    claim.answer(
        Span::new(3, 3).expect("valid span after a hole"),
        Ok(AppendResult {
            stored: 1,
            skipped: 0,
        }),
    );
    assert_eq!(claim.covered_through, 1);
    let withheld = claim
        .stop_numbering()
        .expect("the hole remains unconfirmed");
    assert_eq!(withheld.span, Span { first: 2, last: 3 });
}

fn append_failure(stored: usize, not_stored: usize, outcome_unknown: bool) -> SubmitFailure {
    SubmitFailure {
        error: StoreError::StaleEpoch,
        committed: AppendResult { stored, skipped: 0 },
        not_stored,
        outcome_unknown,
    }
}

async fn receipt(claim: &mut Custody) {
    tokio::time::timeout(WATCHDOG, poll_fn(|cx| claim.poll_receipt(cx)))
        .await
        .expect("claim receipt did not resolve");
}

async fn run_refusal_case(before_seal: bool, too_large: bool) {
    let fx = Fixture::new();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default()).unwrap();
    let options = EventProducerOptions {
        queue_limit: if too_large { 2 } else { 4 },
        ..EventProducerOptions::default()
    };
    let producer = EventProducer::new(storage.clone(), options.clone());
    // Keep the queue full until this current-thread test yields. The other
    // receipt is admitted and unrelated to the claim being sealed.
    let other_receipt = if too_large {
        None
    } else {
        let mut other = fx.claim.clone();
        other.lease.task = "other-task".into();
        other.lease.agent = "other-task".into();
        other.lease.run = "other-run".into();
        other.lease.epoch = 3;
        Some(
            producer
                .submit(
                    other.batch(
                        (1..=4)
                            .map(|seq| MaskedEvent::mask(numbered(seq, output())))
                            .collect(),
                    ),
                )
                .unwrap(),
        )
    };

    let mut claim = fx.custody();
    // Use a wider envelope in the TooLarge control to exercise a refusal that
    // matching construction limits would normally eliminate before submission.
    push(&mut claim, 4, &EventProducerOptions::default());
    if !before_seal {
        join(&mut claim);
    }
    let mut offers = Vec::new();
    claim.offer_next(|batch| {
        offers.extend(batch.events.iter().map(|row| row.seq));
        let answer = producer.submit(batch);
        assert!(if too_large {
            matches!(answer, Err(Rejected::TooLarge(_)))
        } else {
            matches!(answer, Err(Rejected::Full(_)))
        });
        answer
    });
    if before_seal {
        join(&mut claim);
    }
    for _ in 0..4 {
        claim.offer_next(|batch| {
            offers.extend(batch.events.iter().map(|row| row.seq));
            producer.submit(batch)
        });
        if claim.coverage.is_some() {
            break;
        }
    }
    assert_eq!(offers, [1, 2, 3, 4]);
    if let Some(other) = other_receipt {
        tokio::time::timeout(WATCHDOG, other)
            .await
            .unwrap()
            .unwrap();
    }
    producer.close().await;
    storage.close().await.unwrap();
    while !claim.pending.is_empty() {
        fx.settle_fragment(&mut claim);
        claim.offer_next(|_| panic!("sealed retry must never be offered"));
    }
    fx.settle(&mut claim);
    let gaps = if before_seal && too_large {
        vec![(0, 2), (2, 2)]
    } else {
        vec![(0, 4)]
    };
    assert_eq!(fx.coverage(), (vec![], gaps));
}

#[tokio::test]
async fn each_sealed_number_has_one_row_or_gap() {
    for before in [false, true] {
        for size in [false, true] {
            run_refusal_case(before, size).await;
        }
    }
    for (stored, answer, expected_gaps) in [
        (
            vec![1, 2, 3, 4],
            Ok(AppendResult {
                stored: 4,
                skipped: 0,
            }),
            vec![],
        ),
        (vec![1, 2], Err(append_failure(2, 2, false)), vec![(2, 2)]),
        (vec![], Err(append_failure(0, 0, true)), vec![(0, 4)]),
        (vec![1, 2, 3, 4], Err(append_failure(0, 0, true)), vec![]),
        (
            vec![2, 4],
            Err(append_failure(0, 0, true)),
            vec![(0, 1), (2, 1)],
        ),
    ] {
        let fx = Fixture::new();
        let mut claim = fx.custody();
        for _ in 0..4 {
            claim.number();
        }
        claim.handed = 4;
        claim.answer(Span::new(1, 4).unwrap(), answer);
        join(&mut claim);
        let seeded = stored.clone();
        fx.write(move |tx| seed_events(tx, &seeded)).unwrap();
        let plan = claim.settlement().unwrap();
        fx.settle(&mut claim);
        fx.with_writer(|writer, _| plan.settle(writer)).unwrap();
        assert_eq!(fx.coverage(), (stored, expected_gaps));
    }
    let fx = Fixture::new();
    let mut claim = Custody::from_stored(fx.claim.clone(), 2);
    fx.write(|tx| {
        seed_events(tx, &[4])?;
        tx.execute("INSERT INTO run_event_gaps VALUES ('p','run',0,3)", [])?;
        Ok(())
    })
    .unwrap();
    for _ in 0..3 {
        claim.number();
    }
    claim.handed = 5;
    claim.answer(Span::new(3, 5).unwrap(), Err(append_failure(0, 0, true)));
    join(&mut claim);
    fx.settle(&mut claim);
    assert_eq!(fx.coverage(), (vec![4], vec![(0, 3), (4, 1)]));

    let mut duplicate = fx.custody();
    duplicate.number();
    duplicate.handed = 1;
    duplicate.answer(
        Span::new(1, 1).unwrap(),
        Ok(AppendResult {
            stored: 0,
            skipped: 1,
        }),
    );
    join(&mut duplicate);
    assert!(duplicate.settlement().is_err());

    // Force both actual SQLite outcomes while hiding the COMMIT reply for the
    // gap unit itself. The writer goes fail-closed. On reopen an identical
    // settlement either finds the committed gap or supplies the missing one.
    for (fault, committed) in [
        (CommitFault::CommittedUnknown, true),
        (CommitFault::RolledBackUnknown, false),
    ] {
        let fx = Fixture::new();
        let mut claim = fx.custody();
        lose(&mut claim, 3);
        join(&mut claim);
        fx.with_writer(|writer, arm| {
            arm.arm(fault).unwrap();
            assert!(claim.settlement().unwrap().settle(writer).is_err());
            assert!(writer.failure_state().failure().is_some());
        });
        assert_eq!(
            fx.coverage().1,
            if committed { vec![(0, 3)] } else { vec![] }
        );
        assert_eq!(fx.lease_and_intent(), (1, 0));
        fx.settle(&mut claim);
        assert_eq!(fx.coverage(), (vec![], vec![(0, 3)]));
    }
}

#[test]
fn writer_coverage_ignores_a_snapshot_pinned_before_commit() {
    let fx = Fixture::new();
    let mut claim = fx.custody();
    claim.number();
    claim.handed = 1;
    claim.answer(Span::new(1, 1).unwrap(), Err(append_failure(0, 0, true)));
    join(&mut claim);
    fx.reopen(|conn| {
        let snapshot = conn.unchecked_transaction().unwrap();
        let count = || {
            snapshot
                .query_row("SELECT count(*) FROM run_events", [], |row| {
                    row.get::<_, i64>(0)
                })
                .unwrap()
        };
        assert_eq!(count(), 0);
        fx.write(|tx| seed_events(tx, &[1])).unwrap();
        assert_eq!(count(), 0);

        // A stale snapshot would call number 1 missing. The writer must reject
        // that evidence rather than shadowing the row with a gap.
        let mut stale = claim.settlement().unwrap();
        stale.coverage = Some(settlement::Coverage::Missing(Span::new(1, 1).unwrap()));
        assert!(fx.with_writer(|writer, _| stale.settle(writer)).is_err());
        fx.settle(&mut claim);
    });
    assert_eq!(fx.coverage(), (vec![1], vec![]));
}

/// A row is masked when custody takes it and never again: not when the producer
/// is full, not when its batch is split and not when it is offered again.
#[test]
fn a_row_is_masked_once_through_full_split_and_retry() {
    use crate::sqlite::events::encoded::masked_events;

    /// The pending rows: number, masked text and where that text is.
    fn pending(claim: &Custody) -> Vec<(u64, String, *const u8)> {
        claim
            .pending
            .iter()
            .flat_map(|piece| match piece {
                Piece::Offer(batch, _) => batch.events.iter(),
                Piece::Missing(_) => panic!("a row was given up"),
            })
            .map(|row| {
                let text = row.event.data["password"].as_str().unwrap();
                (row.seq, text.to_owned(), text.as_ptr())
            })
            .collect()
    }

    let fx = Fixture::new();
    let mut claim = fx.custody();
    let secrets = |claim: &mut Custody| -> Vec<SequencedEvent> {
        (0..4)
            .map(|_| {
                let mut event = output();
                event.data = serde_json::json!({"password": "made-up-value-0001"});
                numbered(claim.number().1.unwrap(), event)
            })
            .collect()
    };
    let rows = secrets(&mut claim);
    let masked = masked_events();
    claim
        .collect(
            &Envelope::for_producer(&EventProducerOptions::default()),
            rows,
        )
        .unwrap();
    assert_eq!(masked_events() - masked, 4);
    let taken = pending(&claim);
    assert_eq!(
        taken
            .iter()
            .map(|(seq, text, _)| (*seq, text.as_str()))
            .collect::<Vec<_>>(),
        [1, 2, 3, 4].map(|seq| (seq, "[redacted]"))
    );

    claim.offer_next(|batch| Err(Rejected::Full(Box::new(batch))));
    claim.offer_next(|batch| Err(Rejected::TooLarge(Box::new(batch))));
    claim.offer_next(|batch| Err(Rejected::Full(Box::new(batch))));
    assert_eq!(claim.pending.len(), 2, "the batch was split");
    assert_eq!(pending(&claim), taken);
    assert_eq!(masked_events() - masked, 4);

    // Degraded custody keeps no rows, so it masks none.
    let mut degraded = fx.custody();
    degraded.degraded = true;
    let rows = (1..=4).map(|seq| numbered(seq, output())).collect();
    degraded.high = 4;
    degraded
        .collect(
            &Envelope::for_producer(&EventProducerOptions::default()),
            rows,
        )
        .unwrap();
    assert_eq!(masked_events() - masked, 4);
}

#[test]
fn prepartition_respects_the_byte_envelope_before_admission() {
    let fx = Fixture::new();
    let one = fx
        .claim
        .batch(vec![MaskedEvent::mask(numbered(1, output()))]);
    let byte_limit = super::super::producer::accounted_bytes(&one);
    let options = EventProducerOptions {
        byte_limit,
        ..EventProducerOptions::default()
    };
    let mut claim = fx.custody();
    push(&mut claim, 3, &options);
    join(&mut claim);
    let mut offers = Vec::new();
    for _ in 0..3 {
        claim.offer_next(|batch| {
            assert!(super::super::producer::accounted_bytes(&batch) <= byte_limit);
            offers.push(batch.events[0].seq);
            assert_eq!(batch.events.len(), 1);
            Err(Rejected::Full(Box::new(batch)))
        });
        fx.settle_fragment(&mut claim);
    }
    assert_eq!(offers, [1, 2, 3]);
    fx.settle(&mut claim);
    assert_eq!(fx.coverage(), (vec![], vec![(0, 1), (1, 1), (2, 1)]));
}

#[test]
fn a_single_closed_fragment_requires_proof_before_the_next_handover() {
    let fx = Fixture::new();
    let mut claim = fx.custody();
    lose(&mut claim, 1);
    claim.number();
    let next = Span::new(2, 2).unwrap();
    assert!(claim.loss(next).is_err());
    fx.settle_fragment(&mut claim);
    claim.loss(next).unwrap();
    claim.offer_next(|_| panic!("loss must never be offered"));
    fx.settle_fragment(&mut claim);
    assert_eq!(fx.coverage().1, [(0, 1), (1, 1)]);
}

#[tokio::test]
async fn lost_commit_reply_and_failed_producer_reread_settle_on_the_writer() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    for (fault, earlier, expected) in [
        (
            CommitFault::CommittedUnknown,
            vec![],
            (vec![1, 2, 3], vec![]),
        ),
        (
            CommitFault::RolledBackUnknown,
            vec![],
            (vec![], vec![(0, 3)]),
        ),
        (
            CommitFault::RolledBackUnknown,
            vec![2],
            (vec![2], vec![(0, 1), (2, 1)]),
        ),
    ] {
        let fx = Fixture::new();
        fx.write(move |tx| seed_events(tx, &earlier)).unwrap();
        let deny = Arc::new(AtomicBool::new(false));
        let denied = Arc::new(AtomicUsize::new(0));
        let armed = deny.clone();
        let counted = denied.clone();
        let first_read_failed = denied.clone();
        let (storage, arm) = crate::sqlite::test_support::open(
            fx.data.clone(),
            StorageOptions {
                reader_setup: Some(Box::new(move |connection| {
                    let armed = armed.clone();
                    let counted = counted.clone();
                    connection
                        .authorizer(Some(move |context: AuthContext<'_>| {
                            if armed.load(Ordering::SeqCst)
                                && matches!(
                                    context.action,
                                    AuthAction::Read {
                                        table_name: "run_events",
                                        ..
                                    }
                                )
                            {
                                counted.fetch_add(1, Ordering::SeqCst);
                                Authorization::Deny
                            } else {
                                Authorization::Allow
                            }
                        }))
                        .unwrap();
                })),
                // A failed read retires its connection and the replacement
                // has no test authorizer. Keep later rereads refused at pin.
                pin_now: Some(Arc::new(move || {
                    let now = std::time::Instant::now();
                    if first_read_failed.load(Ordering::SeqCst) == 0 {
                        now
                    } else {
                        now + Duration::from_secs(60)
                    }
                })),
                ..StorageOptions::default()
            },
        )
        .unwrap();
        let options = EventProducerOptions::default();
        let producer = EventProducer::new(storage.clone(), options.clone());
        let mut claim = fx.custody();
        push(&mut claim, 3, &options);
        claim.drive(&producer);
        // A current-thread runtime cannot run the drain until the next await.
        arm.arm(fault).unwrap();
        deny.store(true, Ordering::SeqCst);
        join(&mut claim);
        receipt(&mut claim).await;
        assert_eq!(
            claim.coverage,
            Some(settlement::Coverage::Unknown(Span::new(1, 3).unwrap())),
            "fault={fault:?}, denials={}, defect={}, coverage={:?}",
            denied.load(Ordering::SeqCst),
            claim.defect,
            fx.coverage()
        );
        assert!(denied.load(Ordering::SeqCst) > 0);
        assert!(claim.degraded);
        producer.close().await;
        storage.close().await.unwrap();
        fx.settle(&mut claim);
        assert_eq!(fx.coverage(), expected);
    }
}

#[tokio::test]
async fn admitted_producer_work_retries_writer_queue_pressure() {
    let fx = Fixture::new();
    let submitted = Arc::new(tokio::sync::Semaphore::new(0));
    let signal = submitted.clone();
    let storage = SqliteStorage::open(
        fx.data.clone(),
        StorageOptions {
            write_submitted_probe: Some(Arc::new(move || signal.add_permits(1))),
            ..StorageOptions::default()
        },
    )
    .unwrap();
    let (pause, parked) = tokio::sync::oneshot::channel();
    let (resume, blocked) = std::sync::mpsc::sync_channel(1);
    let caller = fx.claim.caller.clone();
    let blocked_storage = storage.clone();
    let blocker = tokio::spawn(async move {
        blocked_storage
            .transaction(caller, orch_core::store::Lane::Claims, move |_| {
                pause.send(()).unwrap();
                blocked
                    .recv_timeout(WATCHDOG)
                    .expect("release the test writer");
                Ok(())
            })
            .await
    });
    tokio::time::timeout(WATCHDOG, parked)
        .await
        .unwrap()
        .unwrap();
    let other = storage.clone();
    let caller = fx.claim.caller.clone();
    let queued = tokio::spawn(async move {
        other
            .transaction(caller, orch_core::store::Lane::Events, |_| Ok(()))
            .await
    });
    for _ in 0..2 {
        tokio::time::timeout(WATCHDOG, submitted.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
    let options = EventProducerOptions::default();
    let producer = EventProducer::new(storage.clone(), options.clone());
    let mut claim = fx.custody();
    push(&mut claim, 1, &options);
    claim.drive(&producer);
    assert!(claim.admitted.is_some());
    join(&mut claim);
    tokio::time::timeout(WATCHDOG, async {
        while !producer.waiting().1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // The drain runs on this current-thread runtime and yields after its
    // refused submission. The competing job holds the sole Events slot.
    assert_eq!(submitted.available_permits(), 0);
    assert!(futures::FutureExt::now_or_never(poll_fn(|cx| claim.poll_receipt(cx))).is_none());
    assert!(claim.settlement().is_err());
    resume.send(()).unwrap();
    blocker.await.unwrap().unwrap();
    queued.await.unwrap().unwrap();
    receipt(&mut claim).await;
    assert_eq!(submitted.available_permits(), 1);
    assert!(!claim.degraded);
    producer.close().await;
    storage.close().await.unwrap();
    fx.settle(&mut claim);
    assert_eq!(fx.coverage(), (vec![1], vec![]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn healthy_database_settlement_ends() {
    let fx = Fixture::new();
    let (send_plan, receive_plan) = std::sync::mpsc::sync_channel::<settlement::Plan>(1);
    let (send_checked, receive_checked) = std::sync::mpsc::sync_channel(1);
    let storage = SqliteStorage::open(
        fx.data.clone(),
        StorageOptions {
            writer_commit_probe: Some(Box::new(move |tx| {
                if let Ok(plan) = receive_plan.try_recv() {
                    send_checked.send(plan.apply(tx)).unwrap();
                }
                None
            })),
            ..StorageOptions::default()
        },
    )
    .unwrap();
    let (entered, paused) = tokio::sync::oneshot::channel();
    let entered = std::sync::Mutex::new(Some(entered));
    let (resume, stopped) = std::sync::mpsc::sync_channel(1);
    let stopped = std::sync::Mutex::new(stopped);
    let options = EventProducerOptions {
        queue_limit: 2,
        observer: Some(Arc::new(move |report| {
            if report.runs.iter().any(|(_, run)| run == "other-run")
                && let Some(entered) = entered.lock().unwrap().take()
            {
                let _ = entered.send(());
                stopped
                    .lock()
                    .unwrap()
                    .recv_timeout(WATCHDOG)
                    .expect("test releases unrelated work");
            }
        })),
        ..EventProducerOptions::default()
    };
    let producer = EventProducer::new(storage.clone(), options.clone());
    let mut claim = fx.custody();
    // Partition four rows into two physical offers before reaching submit.
    push(&mut claim, 4, &options);
    assert_eq!(claim.number(), (Intake::Open, Some(5)));
    join(&mut claim);
    let mut offers = Vec::new();
    for _ in 0..2 {
        claim.offer_next(|batch| {
            offers.push(batch.events.iter().map(|row| row.seq).collect::<Vec<_>>());
            producer.submit(batch)
        });
        assert!(claim.admitted.is_some());
        receipt(&mut claim).await;
        assert!(!claim.defect && !claim.degraded);
    }
    assert_eq!(offers, [vec![1, 2], vec![3, 4]]);
    claim.loss(Span::new(5, 5).unwrap()).unwrap();
    claim.offer_next(|_| panic!("no offer for missing number 5"));
    let mut other = fx.claim.clone();
    other.lease.task = "other-task".into();
    other.lease.agent = "other-task".into();
    other.lease.run = "other-run".into();
    other.lease.epoch = 3;
    let other = producer
        .submit(other.batch(vec![MaskedEvent::mask(numbered(1, output()))]))
        .unwrap();
    tokio::time::timeout(WATCHDOG, paused)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(producer.retained(), (0, 0, 0));
    assert!(futures::FutureExt::now_or_never(producer.flush()).is_none());
    // Enter the coverage callback on this same writer before the unrelated
    // producer receipt may finish. The probe is test-only access to the SQL
    // unit; the disabled module does not expose a raw transaction on the port.
    send_plan.send(claim.settlement().unwrap()).unwrap();
    tokio::time::timeout(
        WATCHDOG,
        storage.transaction(
            fx.claim.caller.clone(),
            orch_core::store::Lane::Events,
            |_| Ok(()),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    receive_checked.recv_timeout(WATCHDOG).unwrap().unwrap();
    assert_ne!(producer.retained(), (0, 0, 0));
    resume.send(()).unwrap();
    tokio::time::timeout(WATCHDOG, other)
        .await
        .unwrap()
        .unwrap();
    producer.close().await;
    storage.close().await.unwrap();
    assert_eq!(fx.coverage(), (vec![1, 2, 3, 4], vec![(4, 1)]));
}

#[test]
fn cancel_and_finish_share_one_cutoff() {
    for (first, second) in [
        (Route::Cancel, Route::Finish),
        (Route::Finish, Route::Cancel),
    ] {
        let fx = Fixture::new();
        let mut claim = fx.custody();
        fx.write(|tx| seed_events(tx, &[1])).unwrap();
        claim.number();
        claim.handed = 1;
        claim.answer(Span::new(1, 1).unwrap(), Err(append_failure(0, 0, true)));
        let a = join(&mut claim);
        assert_eq!(claim.number(), (Intake::Sealed, Some(2)));
        let b = join(&mut claim);
        let pause = join(&mut claim);
        assert_eq!(claim.seal.as_ref().unwrap().high, 1);
        assert!(claim.release(a, first).is_err());
        fx.settle(&mut claim);
        let release = claim.release(a, first).unwrap();
        assert_eq!(claim.number(), (Intake::Counted, None));
        claim.resolve(a, Outcome::Unknown).unwrap();
        assert!(claim.withdraw(a).is_err());
        assert!(claim.release(b, second).is_err());
        assert!(
            fx.write(move |tx| release.apply(tx, |tx, route| {
                mark_released(tx, route)?;
                Err(stale())
            }))
            .is_err()
        );
        assert_eq!(fx.lease_and_intent(), (1, 0));
        claim.resolve(a, Outcome::Noncommit).unwrap();
        assert_eq!(claim.seal.as_ref().unwrap().high, 1);
        claim.withdraw(pause).unwrap();
        let release = claim.release(b, second).unwrap();
        assert_eq!(
            fx.write(move |tx| release.apply(tx, mark_released))
                .unwrap(),
            b
        );
        claim.resolve(b, Outcome::Committed).unwrap();
        assert_eq!(claim.number(), (Intake::Counted, None));
        assert_eq!(fx.lease_and_intent(), (0, 1));
        assert_eq!(fx.coverage(), (vec![1], vec![(1, 2)]));
    }
}

#[test]
fn unknown_release_uses_exact_lease_or_scoped_commit_evidence() {
    for (fault, committed) in [
        (CommitFault::CommittedUnknown, true),
        (CommitFault::RolledBackUnknown, false),
    ] {
        let fx = Fixture::new();
        let mut claim = fx.custody();
        lose(&mut claim, 1);
        let holder = join(&mut claim);
        fx.settle(&mut claim);
        assert_eq!(claim.number(), (Intake::Sealed, Some(2)));
        let release = claim.release(holder, Route::Cancel).unwrap();
        fx.with_writer(|writer, arm| {
            arm.arm(fault).unwrap();
            assert!(
                writer
                    .submit(Lane::Entities, None, move |tx| release
                        .apply(tx, mark_released))
                    .unwrap()
                    .wait()
                    .is_err()
            );
        });
        claim.resolve(holder, Outcome::Unknown).unwrap();
        assert!(claim.seal.is_some());
        fx.reopen(|conn| {
            let tx = conn.unchecked_transaction().unwrap();
            let absence = claim.reconcile_release(holder, &tx, |_| Ok(false)).unwrap();
            assert_eq!(absence, if committed { Outcome::Unknown } else { Outcome::Noncommit });
            let outcome = claim.reconcile_release(holder, &tx, |tx| {
                Ok(tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM intents WHERE project_id='p' AND run_id='run' AND id=1)",
                    [],
                    |row| row.get(0),
                )?)
            }).unwrap();
            assert_eq!(outcome, if committed { Outcome::Committed } else { Outcome::Noncommit });
            claim.resolve(holder, outcome).unwrap();
        });
        assert_eq!(
            fx.lease_and_intent(),
            if committed { (0, 1) } else { (1, 0) }
        );
        assert_eq!(
            fx.coverage().1,
            if committed {
                vec![(0, 1), (1, 1)]
            } else {
                vec![(0, 1)]
            }
        );
    }
}

#[test]
fn last_known_noncommit_turns_counted_output_into_gap() {
    let fx = Fixture::new();
    let mut claim = fx.custody();
    lose(&mut claim, 1);
    let holder = join(&mut claim);
    assert_eq!(claim.number(), (Intake::Sealed, Some(2)));
    fx.settle(&mut claim);
    let _release = claim.release(holder, Route::Cancel).unwrap();
    assert_eq!(claim.number(), (Intake::Counted, None));
    claim.resolve(holder, Outcome::Unknown).unwrap();
    assert_eq!(claim.number(), (Intake::Counted, None));
    claim.resolve(holder, Outcome::Noncommit).unwrap();
    assert!(claim.seal.is_none());
    claim.offer_next(|_| panic!("reopen loss must never be offered"));
    let plan = claim.reopen_plan().unwrap();
    let proof = fx.with_writer(|writer, _| plan.settle(writer)).unwrap();
    claim.reopened(proof).unwrap();
    assert_eq!(fx.coverage(), (vec![], vec![(0, 1), (1, 3)]));
    assert_eq!(claim.number(), (Intake::Open, Some(5)));
    claim.loss(Span::new(5, 5).unwrap()).unwrap();
    claim.offer_next(|_| panic!("collector loss must never be offered"));
    join(&mut claim);
    fx.settle(&mut claim);
    assert_eq!(fx.coverage(), (vec![], vec![(0, 1), (1, 3), (4, 1)]));
}

#[test]
fn damaged_event_storage_fails_release() {
    for bad_gap in [false, true] {
        let fx = Fixture::new();
        fx.write(move |tx| {
            if bad_gap {
                tx.execute("INSERT INTO run_event_gaps VALUES ('p','run',0,-1)", [])?;
            } else {
                tx.execute_batch("ALTER TABLE run_events RENAME TO unavailable_events")?;
            }
            Ok(())
        })
        .unwrap();
        let mut claim = fx.custody();
        lose(&mut claim, 1);
        let holder = join(&mut claim);
        assert!(
            fx.with_writer(|writer, _| claim.settlement().unwrap().settle(writer))
                .is_err()
        );
        assert!(claim.release(holder, Route::Cancel).is_err());
        assert_eq!(fx.lease_and_intent(), (1, 0));
    }
    let fx = Fixture::new();
    fx.write(|tx| {
        let hash = "a".repeat(64);
        let reference = serde_json::to_string(&[super::super::BLOB_TAG, &hash]).unwrap();
        tx.execute(
            "INSERT INTO blobs VALUES ('p',?1,65537,'disk',0,NULL)",
            [&hash],
        )?;
        tx.execute(
            "INSERT INTO run_events VALUES ('p','run',1,0,'agent_output',?1)",
            [&reference],
        )?;
        Ok(())
    })
    .unwrap();
    let disk = crate::blob::DiskBlobStore::open(fx.data.root()).unwrap();
    fx.reopen(|conn| {
        assert!(matches!(
            super::super::read_with_blobs(conn, "p", "run", 0, 1, Some(&disk)),
            Err(super::super::EventsError::Blob(_))
        ));
    });
    let mut claim = fx.custody();
    claim.number();
    claim.handed = 1;
    claim.answer(Span::new(1, 1).unwrap(), Err(append_failure(0, 0, true)));
    let holder = join(&mut claim);
    fx.settle(&mut claim);
    let release = claim.release(holder, Route::Finish).unwrap();
    fx.write(move |tx| release.apply(tx, mark_released))
        .unwrap();
    assert_eq!(fx.coverage(), (vec![1], vec![]));
}

#[test]
fn every_release_route_settles_first() {
    for route in [
        Route::Finish,
        Route::ReleasedOnlyFinish,
        Route::PermanentFailure,
        Route::OwnedClosure,
        Route::UnownedClosure,
        Route::StartupClosure,
        Route::Cancel,
        Route::Pause,
        Route::Expiry,
        Route::Restore,
    ] {
        let fx = Fixture::new();
        let mut claim = fx.custody();
        lose(&mut claim, 1);
        let holder = join(&mut claim);
        assert!(claim.release(holder, route).is_err(), "{route:?}");
        assert_eq!(fx.lease_and_intent(), (1, 0));
        fx.settle(&mut claim);
        let release = claim.release(holder, route).unwrap();
        let applied = fx.write(move |tx| release.apply(tx, |tx, route| {
            let gap: i64 = tx.query_row(
                "SELECT dropped FROM run_event_gaps WHERE project_id='p' AND run_id='run' AND after_seq=0",
                [], |row| row.get(0),
            )?;
            assert_eq!(gap, 1);
            mark_released(tx, route)
        })).unwrap();
        assert_eq!(applied, holder);
        assert_eq!(fx.lease_and_intent(), (0, 1));
    }
}

#[test]
fn leased_run_is_never_pruned() {
    use crate::blob::DiskBlobStore;
    use crate::sqlite::agent_team_run::NativeSql;
    use crate::sqlite::events::retention::{EventRetention, eligible};
    use orch_core::store::Entity;
    use orch_domain::Run;

    let fx = Fixture::new();
    let disk = Arc::new(DiskBlobStore::open(fx.data.root()).unwrap());
    let create = disk.clone();
    const NOW: i64 = 1_800_000_000_000;
    fx.write(move |tx| {
        let run: Run = serde_json::from_value(serde_json::json!({
            "id":"run", "task_id":"task", "agent_id":"task", "attempt":1, "status":"succeeded",
            "started_at":"2025-01-01T00:00:00Z", "finished_at":"2026-01-01T00:00:00Z",
            "workspace_path":"/synthetic", "prompt":"synthetic"
        }))
        .unwrap();
        NativeSql::new(tx, &create, "p", NOW)
            .create(Entity::Run(Box::new(run)))
            .unwrap();
        seed_events(tx, &[1])
    })
    .unwrap();
    for policy in [
        EventRetention::default(),
        EventRetention::default().older_than(180),
    ] {
        let disk = disk.clone();
        fx.write(move |tx| {
            let due =
                eligible(tx, &disk, "p", "run", NOW, policy)?.expect("the terminal run is due");
            assert_eq!(
                prune(tx, "p", "run", || {
                    Ok(due.prune(tx, "p", "run", NOW, 1)?.0.deleted)
                })?,
                0
            );
            let counts: (Option<i64>, Option<i64>) = tx.query_row(
                "SELECT events_pruned_count,events_pruned_at FROM runs
                 WHERE project_id='p' AND id_form=0 AND id='run'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            assert_eq!(counts, (None, None));
            Ok(())
        })
        .unwrap();
    }
    fx.write(|tx| {
        let direct = || {
            Ok(super::super::prune_events(tx, "p", "run", 1)
                .map_err(super::super::execution)?
                .deleted)
        };
        assert_eq!(prune(tx, "p", "run", direct)?, 0);
        mark_released(tx, Route::Finish)?;
        assert_eq!(prune(tx, "p", "run", direct)?, 1);
        Ok(())
    })
    .unwrap();
    assert_eq!(fx.coverage(), (vec![], vec![]));
}

#[test]
fn pause_reselects_and_settles_a_new_claim_without_moving_the_first_cutoff() {
    let fx = Fixture::new();
    let mut first = fx.custody();
    let mut second = fx.claim.clone();
    second.lease.task = "other-task".into();
    second.lease.agent = "other-task".into();
    second.lease.run = "other-run".into();
    second.lease.epoch = 3;
    let mut second = Custody::from_stored(second, 0);
    lose(&mut first, 1);
    lose(&mut second, 1);
    let a = join(&mut first);
    fx.settle(&mut first);
    let ticket = first.release(a, Route::Pause).unwrap();
    assert_eq!(first.number(), (Intake::Counted, None));
    let scope = vec![(*first.claim).clone(), (*second.claim).clone()];
    let saved = scope.clone();
    let answer = fx
        .write(move |tx| {
            pause(
                tx,
                &[ticket],
                |_| Ok(saved),
                |_| {
                    panic!("the changing set permits no write");
                },
            )
        })
        .unwrap();
    let Pause::Collect(missing) = answer else {
        panic!("expected another claim to settle")
    };
    assert_eq!(missing.len(), 1);
    assert!(missing[0].matches("p", &second.claim.lease));
    assert_eq!(fx.lease_and_intent(), (1, 0));
    first.retry_pause_selection(a).unwrap();
    assert_eq!(first.seal.as_ref().unwrap().high, 1);
    let b = join(&mut second);
    fx.settle(&mut second);
    let a = first.release(a, Route::Pause).unwrap();
    let b = second.release(b, Route::Pause).unwrap();
    let answer = fx
        .write(move |tx| {
            pause(
                tx,
                &[a, b],
                |_| Ok(scope),
                |tx| {
                    mark_released(tx, Route::Pause)?;
                    tx.execute(
                        "DELETE FROM leases WHERE project_id='p' AND task_id='other-task'",
                        [],
                    )?;
                    Ok(())
                },
            )
        })
        .unwrap();
    assert!(matches!(answer, Pause::Applied));
    assert_eq!(fx.lease_and_intent(), (0, 1));
    assert_eq!(fx.coverage(), (vec![], vec![(0, 1), (1, 1)]));
}

#[test]
fn denied_release_leaves_no_seal() {
    let fx = Fixture::new();
    let mut claim = fx.custody();
    let mut other_task = fx.claim.lease.clone();
    other_task.task = "other-task".into();
    let mut other_epoch = fx.claim.lease.clone();
    other_epoch.epoch += 1;
    for checked in [
        None,
        Some(("q", &fx.claim.lease)),
        Some(("p", &other_task)),
        Some(("p", &other_epoch)),
    ] {
        assert!(claim.join(checked).is_err());
        assert!(claim.seal.is_none());
    }
    assert_eq!(claim.number(), (Intake::Open, Some(1)));
    assert_eq!(fx.lease_and_intent(), (1, 0));
}

#[tokio::test]
async fn closed_producer_degrades_and_settles() {
    let fx = Fixture::new();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default()).unwrap();
    let options = EventProducerOptions {
        now: Arc::new(|| panic!("synthetic producer fault")),
        ..EventProducerOptions::default()
    };
    let producer = EventProducer::new(storage.clone(), options.clone());
    let mut claim = fx.custody();
    push(&mut claim, 2, &options);
    claim.drive(&producer);
    receipt(&mut claim).await;
    assert!(claim.degraded);
    assert_eq!(
        claim.coverage,
        Some(settlement::Coverage::Unknown(Span::new(1, 2).unwrap()))
    );
    assert_eq!(claim.number(), (Intake::Degraded, Some(3)));
    assert!(claim.loss(Span::new(3, 3).unwrap()).is_err());
    join(&mut claim);
    // Another exact claim observes the same closed producer, before any
    // offer for that claim. A second producer would admit these numbers.
    let mut other = fx.claim.clone();
    other.caller.project = "q".into();
    let mut other = Custody::from_stored(other, 0);
    push(&mut other, 2, &options);
    join(&mut other);
    let mut offered = Vec::new();
    other.offer_next(|batch| {
        offered.extend(batch.events.iter().map(|row| row.seq));
        producer.submit(batch)
    });
    assert_eq!(offered, [1, 2]);
    assert!(other.degraded);
    assert!(other.admitted.is_none());
    producer.close().await;
    storage.close().await.unwrap();
    fx.settle_fragment(&mut claim);
    claim.loss(Span::new(3, 3).unwrap()).unwrap();
    claim.offer_next(|_| panic!("no offer after producer closed"));
    fx.settle(&mut claim);
    fx.settle(&mut other);
    fx.reopen(|db| {
        let gap: i64 = db.query_row(
            "SELECT dropped FROM run_event_gaps WHERE project_id='q' AND run_id='run' AND after_seq=0",
            [],
            |row| row.get(0),
        ).unwrap();
        assert_eq!(gap, 2);
    });
    assert_eq!(fx.coverage(), (vec![], vec![(0, 2), (2, 1)]));
}
