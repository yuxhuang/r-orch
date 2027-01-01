use super::*;
use crate::container::finish_spool::port::{
    FinishTraversal, SelectedFinish, Selection, SpoolError, StoredFinish, TraversalStep,
};
use crate::orchestrator::lifecycle_v2::finish::{
    disposal_record_for, disposal_test_spool, tests::seed,
};

struct Writer {
    inner: Arc<dyn Storage>,
    refuse: AtomicBool,
    submissions: AtomicUsize,
    retry_hold: Option<RetryHold>,
}

#[derive(Default)]
struct RetryHold {
    refused: AtomicUsize,
    retry: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl Storage for Writer {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }

    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        self.inner.write(caller, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        self.submissions.fetch_add(1, Ordering::SeqCst);
        if self.refuse.load(Ordering::SeqCst) {
            let failure = StoreError::Backend(orch_core::Error::other("synthetic noncommit"));
            if let Some(hold) = &self.retry_hold
                && lane == Lane::Entities
                && hold.refused.fetch_add(1, Ordering::SeqCst) == 1
            {
                // The real writer takes this retry. Keep the outcome from
                // its caller until the test lets the admitted attempt return.
                let answer = self
                    .inner
                    .write_daemon_owned(caller, lane, Box::new(move |_| Err(failure)), evidence)
                    .await;
                hold.retry.notify_one();
                hold.release.notified().await;
                return answer;
            }
            return Err(failure);
        }
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

struct Spool {
    inner: Arc<dyn FinishSpool>,
    parked: String,
    refuse_publication: AtomicBool,
    refuse_first: bool,
    publications: AtomicUsize,
    held: Arc<AckHold>,
}

struct AckHold {
    run: String,
    refuse: AtomicBool,
    attempts: AtomicUsize,
}

struct Checked {
    inner: Arc<dyn SelectedFinish>,
    held: Arc<AckHold>,
}

#[async_trait::async_trait]
impl SelectedFinish for Checked {
    fn record(&self) -> &StoredFinish {
        self.inner.record()
    }

    async fn acknowledge(&self) -> spool_port::Result<()> {
        if matches!(self.record(), StoredFinish::V2(record) if record.run == self.held.run) {
            self.held.attempts.fetch_add(1, Ordering::SeqCst);
            if self.held.refuse.load(Ordering::SeqCst) {
                return Err(SpoolError::Unavailable);
            }
        }
        self.inner.acknowledge().await
    }
}

impl Spool {
    fn checked(&self, inner: Arc<dyn SelectedFinish>) -> Arc<dyn SelectedFinish> {
        Arc::new(Checked {
            inner,
            held: self.held.clone(),
        })
    }
}

#[async_trait::async_trait]
impl FinishSpool for Spool {
    async fn persist(&self, record: FinishRecord) -> spool_port::Result<()> {
        if record.run == self.parked {
            let attempt = self.publications.fetch_add(1, Ordering::SeqCst);
            if (self.refuse_first && attempt == 0) || self.refuse_publication.load(Ordering::SeqCst)
            {
                return Err(SpoolError::Unavailable);
            }
        }
        self.inner.persist(record).await
    }

    async fn select(&self) -> spool_port::Result<Selection> {
        self.inner.select().await
    }

    async fn traverse(&self, cursor: &FinishTraversal) -> spool_port::Result<TraversalStep> {
        let mut step = self.inner.traverse(cursor).await?;
        step.entry = step
            .entry
            .map(|entry| entry.map(|selected| self.checked(selected)));
        Ok(step)
    }

    async fn select_exact(
        &self,
        record: FinishRecord,
    ) -> spool_port::Result<Option<Arc<dyn SelectedFinish>>> {
        Ok(self
            .inner
            .select_exact(record)
            .await?
            .map(|selected| self.checked(selected)))
    }
}

fn ack_unavailable<T>(answer: Result<T>) -> bool {
    matches!(
        answer,
        Err(Error::Finish {
            failure: FinishFailure::Spool(SpoolError::Unavailable),
            ..
        })
    )
}

#[tokio::test]
async fn file_ack_sorts_before_exhausted_publication() {
    for replayed in [true, false] {
        independent_publication("file", ("run_a", "run_z"), replayed).await;
    }
}

#[tokio::test]
async fn file_ack_sorts_after_exhausted_publication() {
    for replayed in [true, false] {
        independent_publication("file", ("run_z", "run_a"), replayed).await;
    }
}

#[tokio::test]
async fn sqlite_ack_sorts_before_exhausted_publication() {
    for replayed in [true, false] {
        independent_publication("sqlite", ("run_a", "run_z"), replayed).await;
    }
}

#[tokio::test]
async fn sqlite_ack_sorts_after_exhausted_publication() {
    for replayed in [true, false] {
        independent_publication("sqlite", ("run_z", "run_a"), replayed).await;
    }
}

async fn independent_publication(kind: &str, (held, parked): (&str, &str), replayed: bool) {
    let fixture = Fixture::new(kind).await;
    let project = tempfile::tempdir().unwrap();
    std::fs::create_dir(project.path().join(".orchestry")).unwrap();
    let storage = fixture.storage.as_ref();
    let held = disposal_record_for(storage, "p", held, "tsk_held", "agt_held").await;
    let parked = disposal_record_for(storage, "p", parked, "tsk_parked", "agt_parked").await;
    let spool = Arc::new(Spool {
        inner: disposal_test_spool(&fixture).await,
        parked: parked.run.clone(),
        refuse_publication: true.into(),
        refuse_first: false,
        publications: 0.into(),
        held: Arc::new(AckHold {
            run: held.run.clone(),
            refuse: true.into(),
            attempts: 0.into(),
        }),
    });
    let writer = Arc::new(Writer {
        inner: fixture.storage.clone(),
        refuse: false.into(),
        submissions: 0.into(),
        retry_hold: None,
    });
    let mut deps = cascade_dependencies(&fixture, project.path()).await;
    deps.storage = writer.clone();
    let runtime = Runtime::new(deps, spool.clone(), held.lineage.clone()).unwrap();
    if replayed {
        spool.inner.persist(held.clone()).await.unwrap();
        assert!(ack_unavailable(runtime.admit_claim().await));
    } else {
        assert_eq!(
            runtime.finish.submit(held.clone()).await,
            Err(FinishFailure::Spool(SpoolError::Unavailable))
        );
    }
    // Exhaust after one Backend answer. The first retry waits 50 ms, so
    // no second writer call can fit inside this budget.
    *runtime.finish.retry_budget.lock().unwrap() = Some(Duration::from_millis(40));
    writer.refuse.store(true, Ordering::SeqCst);
    assert_eq!(
        runtime.finish.submit(parked.clone()).await,
        Err(FinishFailure::RetrySpent)
    );
    assert_eq!(writer.submissions.load(Ordering::SeqCst), 2);
    assert_eq!(spool.publications.load(Ordering::SeqCst), 1);
    assert_eq!(runtime.finish.report().await.retry_spent, 1);
    assert!(
        spool
            .inner
            .select_exact(parked.clone())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        runtime.finish.unsafe_finishes().await,
        std::slice::from_ref(&parked.run)
    );

    assert!(ack_unavailable(runtime.admit_claim().await));
    let attempts_while_unavailable = spool.publications.load(Ordering::SeqCst);
    assert!(
        spool
            .inner
            .select_exact(parked.clone())
            .await
            .unwrap()
            .is_none()
    );
    spool.refuse_publication.store(false, Ordering::SeqCst);
    assert!(ack_unavailable(
        runtime.admit_task_claim("tsk_waiting").await
    ));
    assert_eq!(
        attempts_while_unavailable, 2,
        "{kind}, replayed={replayed}, held={}",
        held.run
    );
    assert_eq!(spool.publications.load(Ordering::SeqCst), 3);
    assert_eq!(spool.held.attempts.load(Ordering::SeqCst), 3);
    assert_eq!(
        runtime.finish.report().await.held_acknowledgements,
        usize::from(replayed)
    );
    assert!(
        spool
            .inner
            .select_exact(parked.clone())
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        spool
            .inner
            .select_exact(held.clone())
            .await
            .unwrap()
            .is_some()
    );
    assert!(runtime.finish.unsafe_finishes().await.is_empty());
    assert_eq!(writer.submissions.load(Ordering::SeqCst), 2);

    spool.held.refuse.store(false, Ordering::SeqCst);
    let report = runtime.finish.recover().await.unwrap();
    assert_eq!(report.held_acknowledgements, 0);
    assert_eq!(spool.held.attempts.load(Ordering::SeqCst), 4);
    assert!(
        spool
            .inner
            .select_exact(held.clone())
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        spool
            .inner
            .select_exact(parked.clone())
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(spool.publications.load(Ordering::SeqCst), 3);
    assert_eq!(writer.submissions.load(Ordering::SeqCst), 2);
    assert_eq!(runtime.shutdown().await.failed, 0);

    writer.refuse.store(false, Ordering::SeqCst);
    let recovered = Owner::new(writer.clone(), spool.clone(), caller(), held.lineage);
    recovered.recover().await.unwrap();
    assert!(recovered.recover().await.unwrap().claims_allowed());
    assert_eq!(writer.submissions.load(Ordering::SeqCst), 3);
    assert!(
        spool
            .inner
            .select_exact(parked.clone())
            .await
            .unwrap()
            .is_none()
    );
    let view = storage.read(caller()).await.unwrap();
    assert_eq!(view.read_totals().await.unwrap().runs, 2);
    assert_eq!(
        view.read_run_usage(&parked.run).await.unwrap(),
        Some(parked.usage)
    );
    assert_eq!(view.read_lease(&parked.task).await.unwrap(), None);
    drop(view);
    recovered.shutdown().await.unwrap();
    if let Some(sqlite) = &fixture.sqlite {
        sqlite.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordered_stop_publishes_a_late_reap_while_an_ordinary_retry_owns_the_gate() {
    stop_with_retained_retry(CompetingReap::AtCutoff).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordered_stop_publishes_a_reap_waiting_to_confirm_completion() {
    stop_with_retained_retry(CompetingReap::BeforeConfirmation).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordered_stop_publishes_a_confirmed_reap_waiting_for_the_gate() {
    stop_with_retained_retry(CompetingReap::AfterConfirmation).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordered_stop_publishes_a_reap_waiting_for_stale_renewal_proof() {
    stop_with_retained_retry(CompetingReap::StaleRenewal).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordered_stop_publishes_a_reap_after_arming_and_before_writer_close() {
    stop_with_retained_retry(CompetingReap::AfterArm).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CompetingReap {
    AtCutoff,
    AfterArm,
    BeforeConfirmation,
    AfterConfirmation,
    StaleRenewal,
}

async fn stop_with_retained_retry(reap: CompetingReap) {
    use crate::orchestrator::lifecycle_v2::finish::owner::FinishEvent;
    use orch_core::adapter::AdapterError;
    use tokio::time::{Instant, sleep_until, timeout, timeout_at};

    let fixture = BoundFixture::new();
    fixture.init_git();
    let root = fixture.root.path();
    let (writer_send, writer_receive) = oneshot::channel();
    *fixture
        .probe
        .install
        .lock()
        .expect("install fixture wrapper") = Some(Box::new(move |deps, spool| {
        let writer = Arc::new(Writer {
            inner: deps.storage.clone(),
            refuse: false.into(),
            submissions: 0.into(),
            retry_hold: Some(RetryHold::default()),
        });
        deps.storage = writer.clone();
        assert!(writer_send.send((writer, spool.clone())).is_ok());
        spool
    }));
    let (owner, _) = fixture.build(None).await;
    seed_bound_children(owner.storage.as_ref()).await;
    let (writer, spool) = writer_receive.await.expect("fixture writer and spool");
    let finish = at_bound_runtime(&owner.lifecycle, &fixture.probe, |runtime, send| {
        Box::pin(async move {
            assert!(send.send(runtime.finish.clone()).is_ok());
        })
    })
    .await;
    let (published, mut finishes) = tokio::sync::mpsc::unbounded_channel();
    *finish
        .finish_observer
        .lock()
        .expect("install spool observer") = Some(Box::new(move |event| {
        if let FinishEvent::Published(record) = event {
            let _ = published.send(record);
        }
    }));

    let a = owner
        .lifecycle
        .dispatch(child_request(ORIGINAL_TASK))
        .await
        .expect("start synthetic worker A");
    marker(root, "original.ready", b"ready").await;
    let before_arm = matches!(
        reap,
        CompetingReap::BeforeConfirmation
            | CompetingReap::AfterConfirmation
            | CompetingReap::StaleRenewal
    );
    let early_reap = if before_arm {
        let (stream, receive) = oneshot::channel();
        let (waiting, waited) = oneshot::channel();
        let (events, observed) = tokio::sync::mpsc::unbounded_channel();
        fixture
            .probe
            .controls
            .lock()
            .expect("install B's control")
            .insert(
                COMPETING_TASK.into(),
                Box::new(move |control| {
                    if reap == CompetingReap::StaleRenewal {
                        control
                            .seams
                            .reaped_stale_renewal
                            .store(true, Ordering::Relaxed);
                    }
                    *control
                        .seams
                        .ordinary_stream_failure
                        .lock()
                        .expect("hold B's stream") = Some(receive);
                    *control
                        .seams
                        .completion_waiting
                        .lock()
                        .expect("observe B's gate wait") = Some(waiting);
                    *control
                        .seams
                        .supervision_events
                        .lock()
                        .expect("observe B's renewal") = Some(events);
                }),
            );
        Some((stream, waited, observed))
    } else {
        None
    };
    let b = owner
        .lifecycle
        .dispatch(child_request(COMPETING_TASK))
        .await
        .expect("start synthetic worker B");
    marker(root, "competitor.ready", b"ready").await;
    let early_reap = if let Some((stream, waited, mut observed)) = early_reap {
        if reap == CompetingReap::AfterConfirmation {
            std::fs::write(root.join("competitor.exit"), [])
                .expect("B exits with its stream pending");
            timeout(HANG_GUARD, async {
                while !matches!(
                    observed.recv().await.expect("B's supervision event"),
                    SupervisionEvent::OriginalExitConfirmed
                ) {}
            })
            .await
            .expect("live renewal confirms B's original exit");
        }
        Some((stream, waited))
    } else {
        None
    };
    writer.refuse.store(true, Ordering::SeqCst);
    std::fs::write(root.join("original.exit"), []).expect("let A finish normally");
    let a_record = timeout(HANG_GUARD, finishes.recv())
        .await
        .expect("A publishes")
        .expect("observe the first record");
    assert_eq!(a_record.task, ORIGINAL_TASK);

    let hold = writer.retry_hold.as_ref().expect("retry barrier");
    timeout(HANG_GUARD, hold.retry.notified())
        .await
        .expect("A retries while holding the transition gate");
    if let Some((stream, waited)) = early_reap {
        // BeforeConfirmation leaves B's original child alive until the
        // collector enters reap, so live renewal cannot confirm that exit.
        stream
            .send(AdapterError::new("synthetic B stream failure", None))
            .expect("release B's stream error");
        let reached = timeout(HANG_GUARD, waited).await;
        if !matches!(reached, Ok(Ok(()))) {
            hold.release.notify_one();
            panic!("B did not reach its ordinary gate wait: {reached:?}");
        }
    }
    let at = Instant::now();
    let cutoff = at + Duration::from_secs(10);
    owner.storage.set_write_drain_deadline(cutoff.into_std());
    // The synthetic child exits on a marker at the same boundary at which the
    // real reaper escalates. The existing combined test exercises that signal.
    owner.lifecycle.arm_worker_shutdown(cutoff, || {});
    let (report, b_record) = {
        let stop = owner.lifecycle.shutdown();
        tokio::pin!(stop);
        let publication = async {
            if reap == CompetingReap::AtCutoff {
                sleep_until(cutoff).await;
            }
            if !before_arm {
                std::fs::write(root.join("competitor.exit"), []).expect("let B reap after arming");
            }
            let record = finishes.recv().await.expect("observe B's durable record");
            let exact = spool
                .select_exact(record.clone())
                .await
                .expect("read B's synced record while A is retained");
            assert!(exact.is_some());
            record
        };
        let publication_deadline = if reap == CompetingReap::AtCutoff {
            cutoff + Duration::from_secs(5)
        } else {
            cutoff
        };
        let b_record = tokio::select! {
            result = &mut stop => panic!("Stop returned before the pending attempt: {result:?}"),
            result = timeout_at(publication_deadline, publication) => result,
        };
        sleep_until(cutoff).await;
        // Always let the admitted attempt settle, even if the durable-first
        // assertion is red. A test must not leave the owner's attempt blocked.
        hold.release.notify_one();
        let report = timeout_at(at + Duration::from_secs(19), stop)
            .await
            .expect("Stop joins by its existing bound");
        let b_record = b_record.expect("B must sync while A still holds the transition gate");
        (report, b_record)
    };
    assert_eq!(b_record.task, COMPETING_TASK);
    if before_arm {
        assert_eq!(b_record.outcome.status, RunStatus::Failed);
        assert_eq!(
            b_record.outcome.error.as_deref(),
            Some("synthetic B stream failure")
        );
    }
    assert_eq!(hold.refused.load(Ordering::SeqCst), 2);
    if reap == CompetingReap::StaleRenewal {
        let outcome = b.wait().await.expect("B's terminal outcome");
        assert!(
            matches!(
                outcome.0.as_ref(),
                Err(Error::Completion {
                    primary,
                    finish: Disposition::RecoveryRequired,
                    cleanup: None,
                }) if matches!(primary.as_ref(), Error::Store(StoreError::StaleEpoch))
            ),
            "{outcome:?}"
        );
    } else {
        assert!(!report.finishes_unsettled(), "{report:?}");
        drop(b);
    }
    let finish_report = finish.report().await;
    assert_eq!((finish_report.pending, finish_report.unspooled), (2, 0));
    assert_eq!(finish_report.retry_spent, 0);
    let before_restart = owner.storage.read(caller()).await.expect("read at Stop");
    for record in [&a_record, &b_record] {
        assert!(
            before_restart
                .read_lease(&record.task)
                .await
                .expect("read lease at Stop")
                .is_some()
        );
        assert!(
            spool
                .select_exact(record.clone())
                .await
                .expect("check the synced finish")
                .is_some()
        );
    }
    drop(before_restart);
    drop(a);
    drop(finish);
    drop(writer);

    let sql = owner.storage.as_ref().clone();
    drop(owner);
    replay_spooled_finishes(sql, spool, &[a_record, b_record]).await;
}

async fn replay_spooled_finishes(
    sql: SqliteStorage,
    spool: Arc<dyn FinishSpool>,
    records: &[FinishRecord],
) {
    let offline = OfflineDatabase::close(sql)
        .await
        .expect("close the original writer");
    let (sql, _) = offline
        .reopen(StorageOptions::default())
        .expect("reopen the original synthetic database");
    let next = Owner::new(
        Arc::new(sql.clone()),
        spool.clone(),
        caller(),
        records[0].lineage.clone(),
    );
    next.recover().await.expect("apply the retained finishes");
    assert!(
        next.recover()
            .await
            .expect("verify the empty spool")
            .claims_allowed()
    );
    let view = sql
        .read(caller())
        .await
        .expect("read the recovered project");
    let totals = view.read_totals().await.expect("read recovered accounting");
    assert_eq!(totals.runs, records.len() as u64);
    for record in records {
        assert_eq!(
            view.read_lease(&record.task).await.expect("read lease"),
            None
        );
        assert_eq!(
            view.read_run_usage(&record.run)
                .await
                .expect("read finished usage"),
            Some(record.usage.clone())
        );
        let run = view
            .get(EntityKind::Run, &record.run)
            .await
            .expect("read recovered run")
            .expect("run exists");
        assert!(matches!(
            run.entity,
            Entity::Run(run)
                if run.status == record.outcome.status && run.error == record.outcome.error
        ));
        // R129 must also recognize the already committed record.
        spool
            .persist(record.clone())
            .await
            .expect("redeliver the same record");
    }
    drop(view);
    next.recover()
        .await
        .expect("recognize already applied finishes");
    assert!(
        next.recover()
            .await
            .expect("verify both files retired")
            .claims_allowed()
    );
    let view = sql
        .read(caller())
        .await
        .expect("read after duplicate replay");
    assert_eq!(
        view.read_totals().await.expect("read replay accounting"),
        totals
    );
    drop(view);
    next.shutdown().await.expect("stop the recovery owner");
    drop(next);
    sql.close().await.expect("close the reopened writer");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reaped_completion_crossing_the_writer_cutoff_in_criteria_replays_once() {
    completion_crossing_cutoff(CompletionStage::Criteria).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reaped_completion_crossing_the_writer_cutoff_in_workspace_replays_once() {
    completion_crossing_cutoff(CompletionStage::Workspace).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reaped_completion_with_confirmation_refused_at_cutoff_replays_once() {
    completion_crossing_cutoff(CompletionStage::Confirmation).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CompletionStage {
    Criteria,
    Workspace,
    Confirmation,
}

async fn completion_crossing_cutoff(stage: CompletionStage) {
    use crate::orchestrator::lifecycle_v2::finish::owner::FinishEvent;
    use tokio::time::{Instant, timeout};

    let fixture = BoundFixture::new();
    fixture.init_git();
    let root = fixture.root.path();
    let (spool_send, spool_receive) = oneshot::channel();
    *fixture.probe.install.lock().expect("observe spool") = Some(Box::new(move |_, spool| {
        assert!(spool_send.send(spool.clone()).is_ok());
        spool
    }));
    let (reached, waiting) = oneshot::channel();
    let (release, proceed) = oneshot::channel();
    let (stream, stream_error) = oneshot::channel();
    fixture
        .probe
        .controls
        .lock()
        .expect("install completion barrier")
        .insert(
            ORIGINAL_TASK.into(),
            Box::new(move |control| {
                let seam = match stage {
                    CompletionStage::Criteria => &control.seams.before_completion_criteria,
                    CompletionStage::Workspace => &control.seams.before_completion_workspace,
                    CompletionStage::Confirmation => {
                        *control
                            .seams
                            .ordinary_stream_failure
                            .lock()
                            .expect("hold stream") = Some(stream_error);
                        &control.seams.before_reaped_confirmation
                    }
                };
                *seam.lock().expect("hold completion stage") = Some((reached, proceed));
            }),
        );
    let (owner, _) = fixture.build(None).await;
    let spool = spool_receive.await.expect("fixture spool");
    seed_bound_children(owner.storage.as_ref()).await;
    let finish = at_bound_runtime(&owner.lifecycle, &fixture.probe, |runtime, send| {
        Box::pin(async move {
            assert!(send.send(runtime.finish.clone()).is_ok());
        })
    })
    .await;
    let (published, mut records) = tokio::sync::mpsc::unbounded_channel();
    *finish.finish_observer.lock().expect("observe publication") = Some(Box::new(move |event| {
        if let FinishEvent::Published(record) = event {
            let _ = published.send(record);
        }
    }));
    let job = owner
        .lifecycle
        .dispatch(child_request(ORIGINAL_TASK))
        .await
        .expect("start synthetic child");
    marker(root, "original.ready", b"ready").await;
    if stage == CompletionStage::Confirmation {
        stream
            .send(orch_core::adapter::AdapterError::new(
                "synthetic stream failure",
                None,
            ))
            .expect("end the stream and let the original child be reaped");
    } else {
        std::fs::write(root.join("original.exit"), []).expect("let the child finish");
    }
    timeout(HANG_GUARD, waiting)
        .await
        .expect("completion reaches its selected stage")
        .expect("completion stage is held");

    // Jump to the drain deadline while holding the selected stage. Arm the
    // finish owner without handing this already-gated caller a cutoff.
    let cutoff = Instant::now();
    owner.storage.set_write_drain_deadline(cutoff.into_std());
    finish.arm_shutdown(cutoff);
    release.send(()).expect("resume completion after cutoff");
    let report = timeout(HANG_GUARD, owner.lifecycle.drain())
        .await
        .expect("join completion");
    let completion = job.wait().await.expect("worker completion");
    if stage == CompletionStage::Confirmation {
        assert!(
            matches!(
                completion.0.as_ref(),
                Err(Error::Completion {
                    primary,
                    finish: Disposition::RecoveryRequired,
                    cleanup: None,
                }) if matches!(primary.as_ref(), Error::Store(StoreError::Backend(_)))
            ),
            "{completion:?}"
        );
    } else {
        assert!(!report.finishes_unsettled(), "{report:?}");
        assert!(!completion.failed(), "{completion:?}");
    }
    let record = timeout(HANG_GUARD, records.recv())
        .await
        .expect("spool publication")
        .expect("record");
    assert_eq!(record.task, ORIGINAL_TASK);
    if stage == CompletionStage::Confirmation {
        assert_eq!(record.outcome.status, RunStatus::Failed);
        assert_eq!(
            record.outcome.error.as_deref(),
            Some("synthetic stream failure")
        );
    } else {
        assert_eq!(record.outcome.status, RunStatus::Succeeded);
    }
    assert!(
        spool
            .select_exact(record.clone())
            .await
            .expect("read exact spool")
            .is_some()
    );
    let sql = owner.storage.as_ref().clone();
    let view = sql.read(caller()).await.expect("read before restart");
    assert!(
        view.read_lease(ORIGINAL_TASK)
            .await
            .expect("read held lease")
            .is_some()
    );
    assert_eq!(
        view.read_totals().await.expect("unsettled accounting").runs,
        0
    );
    drop(view);
    drop(finish);
    drop(owner);
    replay_spooled_finishes(sql, spool, &[record]).await;
}

struct ConfirmationWriter {
    inner: Arc<dyn Storage>,
    next: std::sync::Mutex<Option<ConfirmationHold>>,
    /// The mail acknowledgement is a daemon-owned write, the confirmation is not.
    daemon_owned: bool,
}

struct ConfirmationHold {
    entered: oneshot::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

#[async_trait::async_trait]
impl Storage for ConfirmationWriter {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }

    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        let work = if self.daemon_owned {
            work
        } else {
            self.faulted(lane, work)
        };
        self.inner.write(caller, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        let work = if self.daemon_owned {
            self.faulted(lane, work)
        } else {
            work
        };
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

impl ConfirmationWriter {
    fn faulted(&self, lane: Lane, work: WriteWork) -> WriteWork {
        let hold = if lane == Lane::Entities {
            self.next.lock().expect("confirmation fixture").take()
        } else {
            None
        };
        let Some(hold) = hold else {
            return work;
        };
        Box::new(move |unit| {
            work(unit)?;
            assert!(hold.entered.send(()).is_ok());
            // Hold an entered SQLite transaction, even if its waiter leaves.
            let _ = hold.release.recv();
            Err(StoreError::Backend(orch_core::Error::other(
                "synthetic admitted confirmation error",
            )))
        })
    }
}

#[tokio::test]
async fn admitted_confirmation_error_after_stop_arms_replays_once() {
    confirmation_failure_after_arming(false, "synthetic admitted confirmation error").await;
}

#[tokio::test]
async fn pending_confirmation_waiter_expiry_after_stop_arms_replays_once() {
    confirmation_failure_after_arming(true, "supervised lease renewal deadline elapsed").await;
}

async fn confirmation_failure_after_arming(expire_waiter: bool, expected_primary: &str) {
    use crate::orchestrator::lifecycle_v2::finish::owner::FinishEvent;
    use tokio::time::{Instant, advance, pause, resume, timeout};

    let fixture = BoundFixture::new();
    fixture.init_git();
    let root = fixture.root.path();
    let (installed, writer) = oneshot::channel();
    *fixture.probe.install.lock().expect("observe fixture ports") =
        Some(Box::new(move |deps, spool| {
            let writer = Arc::new(ConfirmationWriter {
                inner: deps.storage.clone(),
                next: std::sync::Mutex::new(None),
                daemon_owned: false,
            });
            deps.storage = writer.clone();
            assert!(installed.send((writer, spool.clone())).is_ok());
            spool
        }));
    let (at_confirmation, confirming) = oneshot::channel();
    let (begin_confirmation, begin) = oneshot::channel();
    let (stream, stream_error) = oneshot::channel();
    fixture
        .probe
        .controls
        .lock()
        .expect("observe confirmation")
        .insert(
            ORIGINAL_TASK.into(),
            Box::new(move |control| {
                *control
                    .seams
                    .ordinary_stream_failure
                    .lock()
                    .expect("hold stream") = Some(stream_error);
                *control
                    .seams
                    .before_reaped_confirmation
                    .lock()
                    .expect("hold confirmation") = Some((at_confirmation, begin));
            }),
        );
    let (owner, _) = fixture.build(None).await;
    let (writer, spool) = writer.await.expect("fixture ports");
    seed_bound_children(owner.storage.as_ref()).await;
    let (finish, serial) = at_bound_runtime(&owner.lifecycle, &fixture.probe, |runtime, send| {
        Box::pin(async move {
            assert!(
                send.send((runtime.finish.clone(), runtime.serial.clone()))
                    .is_ok()
            );
        })
    })
    .await;
    let (published, mut records) = tokio::sync::mpsc::unbounded_channel();
    *finish.finish_observer.lock().expect("observe publication") = Some(Box::new(move |event| {
        if let FinishEvent::Published(record) = event {
            let _ = published.send((record, Instant::now()));
        }
    }));
    let job = owner
        .lifecycle
        .dispatch(child_request(ORIGINAL_TASK))
        .await
        .expect("start synthetic child");
    marker(root, "original.ready", b"ready").await;
    stream
        .send(orch_core::adapter::AdapterError::new(
            "synthetic stream failure",
            None,
        ))
        .expect("reap the original worker");
    timeout(HANG_GUARD, confirming)
        .await
        .expect("reach confirmation")
        .expect("confirmation is held");

    let (entered, admitted) = oneshot::channel();
    let (release, held) = std::sync::mpsc::channel();
    *writer.next.lock().expect("install admitted fault") = Some(ConfirmationHold {
        entered,
        release: held,
    });
    begin_confirmation
        .send(())
        .expect("start the real transaction");
    timeout(HANG_GUARD, admitted)
        .await
        .expect("writer is entered")
        .expect("original lease proof read");

    // Queue a competing gate holder before the failed confirmation drops it.
    // Stop must publish before waiting for this gate or the writer.
    let gate = serial.lock_owned();
    tokio::pin!(gate);
    assert!(futures::poll!(&mut gate).is_pending());
    let cutoff = Instant::now() + 2 * SUPERVISION_GRACE;
    owner.storage.set_write_drain_deadline(cutoff.into_std());
    owner.lifecycle.arm_worker_shutdown(cutoff, || {});
    assert!(!finish.writer_closed());
    let release = if expire_waiter {
        pause();
        advance(SUPERVISION_GRACE).await;
        resume();
        Some(release)
    } else {
        release
            .send(())
            .expect("return admitted error after arming");
        None
    };
    let gate = timeout(HANG_GUARD, gate)
        .await
        .expect("the failed waiter releases its gate");
    let outcome = job.wait();
    tokio::pin!(outcome);
    let (record, published_at) = tokio::select! {
        result = &mut outcome => panic!("worker returned before durable handoff: {result:?}"),
        publication = timeout(HANG_GUARD, records.recv()) => publication
            .expect("reaped finish publishes during Stop grace").expect("exact published record"),
    };
    assert!(published_at < cutoff, "the writer was still in its grace");
    if let Some(release) = release {
        release
            .send(())
            .expect("the original transaction was still pending at publication");
    }
    let exact = spool
        .select_exact(record.clone())
        .await
        .expect("read synced finish file")
        .expect("exact finish record at its derived file name");
    assert_eq!(exact.record(), &StoredFinish::V2(Box::new(record.clone())));
    drop(exact);
    assert_eq!(record.task, ORIGINAL_TASK);
    assert_eq!(record.outcome.status, RunStatus::Failed);
    assert_eq!(
        record.outcome.error.as_deref(),
        Some("synthetic stream failure")
    );

    pause();
    advance(cutoff.saturating_duration_since(Instant::now())).await;
    resume();
    drop(gate);
    timeout(HANG_GUARD, owner.lifecycle.shutdown())
        .await
        .expect("join the stopped owner");
    let outcome = outcome.await.expect("worker reports both causes");
    assert!(
        matches!(
            outcome.0.as_ref(),
            Err(Error::Completion { primary, finish: Disposition::RecoveryRequired, cleanup: None })
                if matches!(primary.as_ref(), Error::Store(StoreError::Backend(cause))
                    if cause.to_string() == expected_primary)
        ),
        "{outcome:?}"
    );
    assert!(
        records.try_recv().is_err(),
        "one finish published for the reaped worker"
    );
    let sql = owner.storage.as_ref().clone();
    drop(finish);
    drop(writer);
    drop(owner);
    // SQLite reader admission measures against the real monotonic clock.
    // Restart with a new runtime to discard the stopping runtime's clock jump.
    tokio::task::spawn_blocking(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("create the restart runtime")
            .block_on(async {
                let view = sql.read(caller()).await.expect("read before restart");
                let lease = view
                    .read_lease(ORIGINAL_TASK)
                    .await
                    .expect("read lease")
                    .expect("finish has not applied");
                assert_eq!(
                    (
                        &record.task,
                        &record.run,
                        &record.agent,
                        &record.lineage,
                        record.epoch
                    ),
                    (
                        &lease.task,
                        &lease.run,
                        &lease.agent,
                        &lease.lineage,
                        lease.epoch
                    )
                );
                assert_eq!(
                    view.read_totals().await.expect("unsettled accounting").runs,
                    0
                );
                drop(view);
                replay_spooled_finishes(sql, spool, &[record]).await;
            });
    })
    .await
    .expect("restart verification completes");
}

#[derive(Clone, Copy, PartialEq)]
enum MailFault {
    Refused,
    Expired,
}

/// What happened to the original child before its mail acknowledgement failed.
#[derive(Clone, Copy, PartialEq)]
enum MailChild {
    Exited(i32),
    Cancelled(i32),
    Live,
}

#[tokio::test]
async fn refused_mail_acknowledgement_after_stop_arms_keeps_a_nonzero_exit() {
    mail_failure_after_arming(MailFault::Refused, MailChild::Exited(1)).await;
}

#[tokio::test]
async fn expired_mail_acknowledgement_after_stop_arms_keeps_a_nonzero_exit() {
    mail_failure_after_arming(MailFault::Expired, MailChild::Exited(1)).await;
}

#[tokio::test]
async fn refused_mail_acknowledgement_after_stop_arms_keeps_a_proven_success() {
    mail_failure_after_arming(MailFault::Refused, MailChild::Exited(0)).await;
}

#[tokio::test]
async fn expired_mail_acknowledgement_after_stop_arms_keeps_a_proven_success() {
    mail_failure_after_arming(MailFault::Expired, MailChild::Exited(0)).await;
}

#[tokio::test]
async fn refused_mail_acknowledgement_after_stop_arms_keeps_an_explicit_cancel() {
    mail_failure_after_arming(MailFault::Refused, MailChild::Cancelled(1)).await;
}

#[tokio::test]
async fn refused_mail_acknowledgement_after_stop_arms_never_passes_a_live_child() {
    mail_failure_after_arming(MailFault::Refused, MailChild::Live).await;
}

async fn mail_failure_after_arming(fault: MailFault, child: MailChild) {
    use crate::orchestrator::lifecycle_v2::finish::owner::FinishEvent;
    use tokio::time::{Instant, advance, pause, resume, timeout};

    let run = start_with_pending_mail(child).await;
    let MailRun {
        fixture,
        owner,
        writer,
        spool,
        control,
        finish,
        serial,
        job,
        release_acknowledgement,
    } = run;
    let (published, mut records) = tokio::sync::mpsc::unbounded_channel();
    *finish.finish_observer.lock().expect("observe publication") = Some(Box::new(move |event| {
        if let FinishEvent::Published(record) = event {
            let _ = published.send((record, Instant::now()));
        }
    }));
    if matches!(child, MailChild::Cancelled(_)) {
        assert!(control.cancel(), "cancel the run before its mail fails");
    }
    let (entered, admitted) = oneshot::channel();
    let (release, held) = std::sync::mpsc::channel();
    *writer.next.lock().expect("install admitted fault") = Some(ConfirmationHold {
        entered,
        release: held,
    });
    release_acknowledgement
        .send(())
        .expect("start the acknowledgement");
    timeout(HANG_GUARD, admitted)
        .await
        .expect("writer is entered")
        .expect("acknowledgement proof read");

    let gate = serial.lock_owned();
    tokio::pin!(gate);
    let gate = timeout(HANG_GUARD, gate)
        .await
        .expect("the worker left the gate before its acknowledgement");
    let cutoff = Instant::now() + 2 * SUPERVISION_GRACE;
    owner.storage.set_write_drain_deadline(cutoff.into_std());
    owner.lifecycle.arm_worker_shutdown(cutoff, || {});
    assert!(!finish.writer_closed());
    let release = if fault == MailFault::Expired {
        pause();
        advance(SUPERVISION_GRACE).await;
        resume();
        Some(release)
    } else {
        release
            .send(())
            .expect("return admitted error after arming");
        None
    };
    let outcome = job.wait();
    tokio::pin!(outcome);
    let (record, published_at) = tokio::select! {
        result = &mut outcome => panic!("worker returned before durable handoff: {result:?}"),
        publication = timeout(HANG_GUARD, records.recv()) => publication
            .expect("reaped finish publishes during Stop grace").expect("exact published record"),
    };
    assert!(published_at < cutoff, "the writer was still in its grace");
    if let Some(release) = release {
        release
            .send(())
            .expect("the original transaction was still pending at publication");
    }
    let exact = spool
        .select_exact(record.clone())
        .await
        .expect("read synced finish file")
        .expect("exact finish record at its derived file name");
    assert_eq!(exact.record(), &StoredFinish::V2(Box::new(record.clone())));
    drop(exact);
    assert_eq!(record.task, ORIGINAL_TASK);
    let error = record.outcome.error.as_deref();
    match child {
        MailChild::Exited(0) => {
            assert_eq!((record.outcome.status, error), (RunStatus::Succeeded, None));
        }
        MailChild::Exited(code) => {
            assert_eq!(
                (record.outcome.status, error),
                (
                    RunStatus::Failed,
                    Some(format!("Shell command exited with code {code}").as_str())
                )
            );
        }
        MailChild::Cancelled(_) => {
            assert_eq!((record.outcome.status, error), (RunStatus::Cancelled, None));
        }
        MailChild::Live => {
            assert_eq!(record.outcome.status, RunStatus::Failed);
            assert!(
                error.is_some_and(|e| e.starts_with("Shell command terminated by signal ")),
                "{error:?}"
            );
        }
    }

    pause();
    advance(cutoff.saturating_duration_since(Instant::now())).await;
    resume();
    drop(gate);
    timeout(HANG_GUARD, owner.lifecycle.shutdown())
        .await
        .expect("join the stopped owner");
    let outcome = outcome.await.expect("worker reports both causes");
    let Err(Error::Completion {
        primary,
        finish: Disposition::RecoveryRequired,
        cleanup: None,
    }) = outcome.0.as_ref()
    else {
        panic!("{outcome:?}");
    };
    match (fault, primary.as_ref()) {
        (
            MailFault::Refused,
            Error::Mail {
                primary,
                cleanup: None,
            },
        ) => assert!(
            matches!(primary.as_ref(), StoreError::Backend(cause)
                if cause.to_string() == "synthetic admitted confirmation error"),
            "{primary:?}"
        ),
        (MailFault::Expired, Error::Store(StoreError::Backend(cause))) => {
            assert_eq!(
                cause.to_string(),
                "supervised lease renewal deadline elapsed"
            );
        }
        _ => panic!("{outcome:?}"),
    }
    assert!(
        records.try_recv().is_err(),
        "one finish published for the reaped worker"
    );
    let sql = owner.storage.as_ref().clone();
    drop(finish);
    drop(writer);
    drop(control);
    drop(owner);
    // As in the confirmation case, discard the stopping runtime's clock jump.
    tokio::task::spawn_blocking(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("create the restart runtime")
            .block_on(async {
                let view = sql.read(caller()).await.expect("read before restart");
                let lease = view
                    .read_lease(ORIGINAL_TASK)
                    .await
                    .expect("read lease")
                    .expect("finish has not applied");
                assert_eq!(
                    (
                        &record.task,
                        &record.run,
                        &record.agent,
                        &record.lineage,
                        record.epoch
                    ),
                    (
                        &lease.task,
                        &lease.run,
                        &lease.agent,
                        &lease.lineage,
                        lease.epoch
                    )
                );
                assert_eq!(
                    view.read_totals().await.expect("unsettled accounting").runs,
                    0
                );
                drop(view);
                replay_spooled_finishes(sql, spool, &[record]).await;
            });
    })
    .await
    .expect("restart verification completes");
    drop(fixture);
}

/// Without a stop the writer is open: the mail error is the whole answer and
/// no finish is built for the reaped child.
#[tokio::test]
async fn refused_mail_acknowledgement_with_an_open_writer_publishes_no_finish() {
    use crate::orchestrator::lifecycle_v2::finish::owner::FinishEvent;
    use tokio::time::timeout;

    let MailRun {
        fixture,
        owner,
        writer,
        spool: _spool,
        control: _control,
        finish,
        serial: _serial,
        job,
        release_acknowledgement,
    } = start_with_pending_mail(MailChild::Exited(1)).await;
    let (published, mut records) = tokio::sync::mpsc::unbounded_channel();
    *finish.finish_observer.lock().expect("observe publication") = Some(Box::new(move |event| {
        if let FinishEvent::Published(record) = event {
            let _ = published.send(record);
        }
    }));
    let (entered, admitted) = oneshot::channel();
    let (release, held) = std::sync::mpsc::channel();
    *writer.next.lock().expect("install admitted fault") = Some(ConfirmationHold {
        entered,
        release: held,
    });
    release_acknowledgement
        .send(())
        .expect("start the acknowledgement");
    timeout(HANG_GUARD, admitted)
        .await
        .expect("writer is entered")
        .expect("acknowledgement proof read");
    release.send(()).expect("return the admitted error");
    let outcome = timeout(HANG_GUARD, job.wait())
        .await
        .expect("join the worker")
        .expect("worker reports the mail error");
    assert!(
        matches!(
            outcome.0.as_ref(),
            Err(Error::Mail { primary, cleanup: None })
                if matches!(primary.as_ref(), StoreError::Backend(_))
        ),
        "{outcome:?}"
    );
    assert!(records.try_recv().is_err(), "no finish was built");
    let view = owner
        .storage
        .read(caller())
        .await
        .expect("read the held claim");
    assert!(
        view.read_lease(ORIGINAL_TASK)
            .await
            .expect("read lease")
            .is_some()
    );
    assert_eq!(view.read_totals().await.expect("accounting").runs, 0);
    drop(view);
    drop(finish);
    drop(writer);
    timeout(HANG_GUARD, owner.lifecycle.shutdown())
        .await
        .expect("join the owner");
    drop(owner);
    drop(fixture);
}

struct MailRun {
    fixture: BoundFixture,
    owner: crate::container::assembly::Inactive,
    writer: Arc<ConfirmationWriter>,
    spool: Arc<dyn FinishSpool>,
    control: Arc<Control>,
    finish: Arc<crate::orchestrator::lifecycle_v2::finish::owner::Owner>,
    serial: Arc<Mutex<()>>,
    job: crate::orchestrator::lifecycle_v2::assembly::Job,
    release_acknowledgement: oneshot::Sender<()>,
}

/// Start the original child with one pending message and hold its worker before
/// the acknowledgement. A child that exits has been reaped on return.
async fn start_with_pending_mail(child: MailChild) -> MailRun {
    use tokio::time::timeout;

    let fixture = BoundFixture::new();
    fixture.init_git();
    let root = fixture.root.path();
    let (installed, writer) = oneshot::channel();
    *fixture.probe.install.lock().expect("observe fixture ports") =
        Some(Box::new(move |deps, spool| {
            let writer = Arc::new(ConfirmationWriter {
                inner: deps.storage.clone(),
                next: std::sync::Mutex::new(None),
                daemon_owned: true,
            });
            deps.storage = writer.clone();
            assert!(installed.send((writer, spool.clone())).is_ok());
            spool
        }));
    let (at_acknowledgement, acknowledging) = oneshot::channel();
    let (release_acknowledgement, release) = oneshot::channel();
    let (proof_ready, proof) = oneshot::channel();
    let (control_ready, control) = oneshot::channel();
    fixture
        .probe
        .controls
        .lock()
        .expect("observe the acknowledgement")
        .insert(
            ORIGINAL_TASK.into(),
            Box::new(move |control| {
                let _ = control_ready.send(control.clone());
                *control
                    .seams
                    .original_proof
                    .lock()
                    .expect("observe the original child") = Some(proof_ready);
                *control
                    .seams
                    .before_acknowledgement
                    .lock()
                    .expect("hold acknowledgement") = Some((at_acknowledgement, release));
            }),
        );
    let (owner, _) = fixture.build(None).await;
    let (writer, spool) = writer.await.expect("fixture ports");
    seed_bound_children(owner.storage.as_ref()).await;
    let code = match child {
        MailChild::Exited(code) | MailChild::Cancelled(code) => code,
        MailChild::Live => 0,
    };
    owner
        .storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let id = child_request(ORIGINAL_TASK).agent;
            let row = unit.get(EntityKind::Agent, &id)?.expect("seeded agent");
            let Entity::Agent(mut agent) = row.entity else {
                unreachable!("an agent row");
            };
            agent.config.command = Some(format!(
                r#"printf ready > "$HOME/original.ready"
while [ ! -f "$HOME/original.exit" ]; do /bin/sleep 0.04; done
exit {code}"#
            ));
            unit.update(Entity::Agent(agent), row.revision)?;
            unit.create(Entity::Message(Box::new(orch_domain::Message {
                id: "msg_mailexit".into(),
                channel: orch_domain::MessageChannel::Direct,
                from_agent_id: "lead".into(),
                to_agent_id: Some(id),
                subject: "synthetic".into(),
                body: "synthetic".into(),
                created_at: "2026-01-01T00:00:00.000Z".into(),
                expires_at: None,
                status: orch_domain::MessageStatus::Pending,
                delivered_at: None,
                team_id: None,
                reply_to: None,
            })))?;
            Ok(())
        })
        .await
        .expect("seed the exit and its mail");
    let (finish, serial) = at_bound_runtime(&owner.lifecycle, &fixture.probe, |runtime, send| {
        Box::pin(async move {
            assert!(
                send.send((runtime.finish.clone(), runtime.serial.clone()))
                    .is_ok()
            );
        })
    })
    .await;
    let job = owner
        .lifecycle
        .dispatch(child_request(ORIGINAL_TASK))
        .await
        .expect("start synthetic child");
    marker(root, "original.ready", b"ready").await;
    timeout(HANG_GUARD, acknowledging)
        .await
        .expect("reach the acknowledgement")
        .expect("acknowledgement is held");
    let control = control.await.expect("worker control");
    let (_, proof) = proof.await.expect("original child observed");
    let proof = proof.expect("original completion");
    if child != MailChild::Live {
        std::fs::write(root.join("original.exit"), []).expect("let the child exit");
        let state = proof.wait_within(HANG_GUARD).await;
        // The proof's type is outside this module's layer: compare its rendering.
        let exited = orch_core::process::ExitOutcome {
            code: Some(code),
            signal: None,
        };
        assert_eq!(format!("{state:?}"), format!("Reaped({exited:?})"));
        assert!(!proof.signalled_by_shutdown());
    }
    MailRun {
        fixture,
        owner,
        writer,
        spool,
        control,
        finish,
        serial,
        job,
        release_acknowledgement,
    }
}

#[tokio::test]
async fn ordered_stop_uses_the_successful_second_sync() {
    last_sync_before_cutoff(false).await;
}

#[tokio::test]
async fn ordered_stop_names_the_run_when_its_second_sync_also_fails() {
    last_sync_before_cutoff(true).await;
}

async fn last_sync_before_cutoff(second_sync_fails: bool) {
    use tokio::time::{Instant, sleep_until, timeout};

    let fixture = Fixture::new("sqlite").await;
    let record = seed(fixture.storage.as_ref()).await;
    let spool = Arc::new(Spool {
        inner: disposal_test_spool(&fixture).await,
        parked: record.run.clone(),
        refuse_publication: second_sync_fails.into(),
        refuse_first: true,
        publications: 0.into(),
        held: Arc::new(AckHold {
            run: "unrelated".into(),
            refuse: false.into(),
            attempts: 0.into(),
        }),
    });
    let writer = Arc::new(Writer {
        inner: fixture.storage.clone(),
        refuse: true.into(),
        submissions: 0.into(),
        retry_hold: Some(RetryHold::default()),
    });
    let owner = Owner::new(
        writer.clone(),
        spool.clone(),
        caller(),
        record.lineage.clone(),
    );
    let held = writer.retry_hold.as_ref().expect("retry barrier");
    let worker = owner.clone();
    let submitted = record.clone();
    let finish = tokio::spawn(async move { worker.submit(submitted).await });

    timeout(HANG_GUARD, held.retry.notified())
        .await
        .expect("second sync has settled before the next writer attempt");
    assert_eq!(spool.publications.load(Ordering::SeqCst), 2);
    let cutoff = Instant::now() + Duration::from_millis(50);
    owner.arm_shutdown(cutoff);
    sleep_until(cutoff).await;
    assert!(
        !finish.is_finished(),
        "cutoff must wait for the admitted attempt"
    );
    held.release.notify_one();
    let outcome = timeout(HANG_GUARD, finish)
        .await
        .expect("finish stops retrying at cutoff")
        .expect("finish waiter joins");
    let report = owner.shutdown().await.expect("the finish owner joins");
    if second_sync_fails {
        assert_eq!(outcome, Err(FinishFailure::Spool(SpoolError::Unavailable)));
        assert_eq!(report.unspooled, 1);
        assert_eq!(
            report.last_error,
            Some(FinishFailure::Spool(SpoolError::Unavailable))
        );
        assert_eq!(owner.unsafe_finishes().await, [record.run]);
    } else {
        assert_eq!(outcome, Ok(Disposition::RecoveryRequired));
        assert_eq!((report.pending, report.unspooled), (1, 0));
        assert!(!matches!(report.last_error, Some(FinishFailure::Spool(_))));
        assert!(owner.unsafe_finishes().await.is_empty());
    }
    assert_eq!(spool.publications.load(Ordering::SeqCst), 2);
    fixture
        .sqlite
        .expect("SQLite fixture")
        .close()
        .await
        .expect("close private writer");
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WorkerStop {
    Term143,
    Term1,
    TermAfterResult,
    KillAtCutoff,
    FailedBeforeTerm,
}

impl WorkerStop {
    fn script(self) -> &'static str {
        match self {
            Self::Term143 => "trap 'exit 143' TERM",
            Self::Term1 => "trap 'exit 1' TERM",
            Self::TermAfterResult => {
                r#"trap 'printf "%s\n" "{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"synthetic result\"}"; exit 143' TERM"#
            }
            Self::KillAtCutoff => "trap '' TERM",
            Self::FailedBeforeTerm => r#"trap 'exit 0' TERM"#,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CompletionFault {
    None,
    Capture,
    CaptureAndFinish,
}

const CAPTURE_REFUSAL: &str = "synthetic completion capture refusal";

#[tokio::test]
async fn ordered_stop_names_output_abandoned_after_the_leader_exits() {
    let fixture = BoundFixture::new();
    fixture.init_git();
    let root = fixture.root.path();
    let (owner, _) = fixture.build(None).await;
    owner.lifecycle.retain_in(owner.storage.as_ref().clone());
    seed_bound_children(owner.storage.as_ref()).await;
    let request = child_request(ORIGINAL_TASK);
    let agent_id = request.agent.clone();
    owner
        .storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let row = unit.get(EntityKind::Agent, &agent_id)?.expect("agent");
            let Entity::Agent(mut agent) = row.entity else {
                panic!("agent row");
            };
            agent.config.command = Some(
                r#"
(
    printf 'first-line\n'
    printf ready > "$HOME/holder.ready"
    while [ -d "$HOME" ] && [ ! -f "$HOME/write-late" ]; do /bin/sleep 0.02; done
    if [ -f "$HOME/write-late" ] && printf 'late-line\n'; then
        printf written > "$HOME/holder.done"
    fi
) &
exit 0
"#
                .into(),
            );
            unit.update(Entity::Agent(agent), row.revision)?;
            Ok(())
        })
        .await
        .expect("configure the invented stream holder");

    let observation = observe_child(&fixture.probe, ORIGINAL_TASK);
    let job = owner
        .lifecycle
        .dispatch(request)
        .await
        .expect("start shell");
    let control = observation.control.await.expect("observe worker control");
    let (lease, proof) = observation.proof.await.expect("observe original child");
    let proof = proof.expect("original completion proof");
    marker(root, "holder.ready", b"ready").await;
    assert_eq!(
        proof.wait_within(HANG_GUARD).await,
        Proof::Reaped(orch_core::process::ExitOutcome {
            code: Some(0),
            signal: None,
        })
    );
    tokio::time::timeout(HANG_GUARD, async {
        while !control
            .live
            .lock()
            .expect("live output")
            .rows
            .iter()
            .any(|(_, row)| row.event.data == "first-line")
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("read the first line before arming shutdown");
    assert!(!root.join("holder.done").exists());
    let admitted = tokio::time::Instant::now();
    let drain = crate::container::assembly::STOP_DRAIN;
    owner.lifecycle.arm_worker_shutdown(admitted + drain, || {});
    let report = tokio::time::timeout(HANG_GUARD, owner.lifecycle.shutdown())
        .await
        .expect("shutdown returns with the stream still open");
    let after = admitted.elapsed();
    eprintln!("T0-relative: lost collector: shutdown returned at +{after:?}");
    assert!(
        after < drain,
        "a stream left open by an ended leader is given up before the deadline: +{after:?}"
    );
    assert_eq!(report.completed(), 1);
    assert_eq!(report.failed(), 0);
    assert!(!job.wait().await.expect("worker settled").failed());
    let (_, collector) = control.retained().expect("collect the exact run");
    let output_may_be_lost = collector.output_may_be_lost_at_cutoff();
    drop(collector);
    let answer = crate::container::assembly::collector_stop_answer(&owner.lifecycle, report);
    std::fs::write(root.join("write-late"), []).expect("release the descendant after shutdown");
    marker(root, "holder.done", b"written").await;

    let view = owner.storage.read(caller()).await.expect("read run output");
    let output = view
        .read_events(&lease.run, 0, 100)
        .await
        .expect("read the stored lines");
    assert!(output.iter().any(|row| row.event.data == "first-line"));
    assert!(output.iter().all(|row| row.event.data != "late-line"));
    drop(view);
    drop(control);
    fixture.close(owner).await;
    eprintln!(
        "original reaped with code 0; late line written after shutdown and absent from storage; collector may have loss: {output_may_be_lost}; shutdown answer: {answer:?}"
    );
    let failure = answer.expect_err("a successful late write proves output could be lost");
    assert!(output_may_be_lost);
    assert!(
        failure
            .storage
            .as_deref()
            .is_some_and(|text| text.contains(&lease.run)),
        "{failure:?}"
    );
}

async fn check_ordered_worker_stop(case: WorkerStop, fault: CompletionFault) {
    use crate::orchestrator::lifecycle_v2::finish::owner::FinishEvent;
    use orch_core::process::ExitOutcome;
    use std::os::unix::fs::PermissionsExt;
    use tokio::time::{Instant, timeout};

    let fixture = BoundFixture::new();
    fixture.init_git();
    let root = fixture.root.path();
    let program = root.join("claude");
    std::fs::write(
        &program,
        format!(
            "#!/bin/sh\n/bin/cat >/dev/null\n{}\nprintf ready > \"$HOME/stop.ready\"\nwhile :; do\n    [ ! -f \"$HOME/fail.now\" ] || exit 7\n    /bin/sleep 0.04\ndone\n",
            case.script()
        ),
    )
    .expect("write fake agent");
    std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700))
        .expect("make fake agent executable");
    let (spool_send, spool_receive) = oneshot::channel();
    *fixture.probe.install.lock().expect("observe the spool") = Some(Box::new(move |_, spool| {
        assert!(spool_send.send(spool.clone()).is_ok());
        spool
    }));
    let (owner, _) = fixture.build(None).await;
    let spool = spool_receive.await.expect("fixture spool");
    seed_bound_children(owner.storage.as_ref()).await;
    if fault != CompletionFault::None {
        fixture
            .probe
            .controls
            .lock()
            .expect("install capture fault")
            .insert(
                ORIGINAL_TASK.into(),
                Box::new(|control| {
                    *control
                        .seams
                        .criterion_capture_error
                        .lock()
                        .expect("inject capture refusal") = Some(StoreError::Backend(
                        orch_core::Error::other(CAPTURE_REFUSAL),
                    ));
                }),
            );
    }
    let request = child_request(ORIGINAL_TASK);
    owner
        .storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let row = unit.get(EntityKind::Agent, &request.agent)?.expect("agent");
            let Entity::Agent(mut agent) = row.entity else {
                panic!("agent row");
            };
            agent.adapter = "claude".into();
            agent.config.command = None;
            unit.update(Entity::Agent(agent), row.revision)?;
            if case == WorkerStop::Term1 {
                let row = unit.get(EntityKind::Task, ORIGINAL_TASK)?.expect("task");
                let Entity::Task(mut task) = row.entity else {
                    panic!("task row");
                };
                task.max_attempts = 1;
                unit.update(Entity::Task(task), row.revision)?;
            }
            Ok(())
        })
        .await
        .expect("configure the invented worker");
    let finish = at_bound_runtime(&owner.lifecycle, &fixture.probe, |runtime, send| {
        Box::pin(async move {
            assert!(send.send(runtime.finish.clone()).is_ok());
        })
    })
    .await;
    let (published, mut records) = tokio::sync::mpsc::unbounded_channel();
    *finish.finish_observer.lock().expect("observe finish") = Some(Box::new(move |event| {
        if let FinishEvent::Published(record) = event {
            let _ = published.send(record);
        }
    }));

    let job = owner
        .lifecycle
        .dispatch(child_request(ORIGINAL_TASK))
        .await
        .expect("start fake agent");
    let outcome = job.wait();
    tokio::pin!(outcome);
    tokio::select! {
        () = marker(root, "stop.ready", b"ready") => {},
        result = &mut outcome => panic!("the fake agent did not reach its trap: {result:?}"),
    }
    let manager = owner.held_for_worker_stop_test();
    let faults = manager.reap_faults();
    let identity = faults
        .release_frames()
        .into_iter()
        .next()
        .expect("released fake agent");
    let guard = manager
        .retain_child(&identity)
        .expect("retain original child");
    let completion = guard.completion().expect("read original proof");
    guard.disarm();
    if fault == CompletionFault::CaptureAndFinish {
        finish
            .shutdown()
            .await
            .expect("close the finish owner before submission");
    }
    if case == WorkerStop::FailedBeforeTerm {
        faults.pause_settle(SettleStage::BeforeProof);
        std::fs::write(root.join("fail.now"), []).expect("fail before stop");
        timeout(HANG_GUARD, async {
            while faults.settle_paused_at() != Some(SettleStage::BeforeProof) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the independent failure was reaped before Stop");
    }
    let cutoff = Instant::now() + Duration::from_secs(10);
    owner.storage.set_write_drain_deadline(cutoff.into_std());
    owner.lifecycle.arm_worker_shutdown(cutoff, || {
        assert_eq!(
            manager.begin_shutdown_grace_at((cutoff - Duration::from_secs(10)).into_std()),
            cutoff.into_std()
        );
    });
    faults.resume_reap();
    let report = timeout(Duration::from_secs(19), owner.lifecycle.shutdown())
        .await
        .expect("Stop joins the original worker");
    let outcome = outcome.await.expect("worker terminal outcome");
    let capture_refused = |error: &Error| matches!(error, Error::Store(StoreError::Backend(error)) if error.to_string() == CAPTURE_REFUSAL);
    match fault {
        CompletionFault::None => assert!(!outcome.failed(), "{outcome:?}"),
        CompletionFault::Capture => assert!(
            matches!(outcome.0.as_ref(), Err(Error::Completion {
                primary, finish: Disposition::Committed, cleanup: None,
            }) if capture_refused(primary)),
            "{outcome:?}"
        ),
        CompletionFault::CaptureAndFinish => {
            assert!(
                matches!(outcome.0.as_ref(), Err(Error::Finish {
                    failure: FinishFailure::Stopped, primary: Some(primary),
                }) if capture_refused(primary)),
                "{outcome:?}"
            );
            assert!(report.finishes_unsettled(), "{report:?}");
            assert_eq!(report.failed(), 1, "{report:?}");
            let record = timeout(HANG_GUARD, records.recv())
                .await
                .expect("refused finish publishes")
                .expect("published finish");
            assert_eq!(record.outcome.status, RunStatus::Succeeded);
            assert_eq!(record.result.as_deref(), Some("synthetic result"));
            assert!(
                spool
                    .select_exact(record.clone())
                    .await
                    .expect("read refused finish from disk")
                    .is_some()
            );
            drop(finish);
            let sql = owner.storage.as_ref().clone();
            drop(owner);
            replay_spooled_finishes(sql, spool, &[record]).await;
            return;
        }
    }
    assert_eq!(
        report.failed(),
        usize::from(fault != CompletionFault::None),
        "{report:?}"
    );
    assert_eq!(
        report.finishes_unsettled(),
        fault != CompletionFault::None,
        "{report:?}"
    );
    if fault == CompletionFault::Capture {
        let finish_report = finish.report().await;
        assert_eq!((finish_report.pending, finish_report.unspooled), (0, 0));
    }
    let record = timeout(HANG_GUARD, records.recv())
        .await
        .expect("finish published before the test bound")
        .expect("published finish");
    let (run_status, task_status, code, signal) = match case {
        WorkerStop::Term143 => (RunStatus::Cancelled, TaskStatus::Retrying, Some(143), None),
        WorkerStop::Term1 => (RunStatus::Cancelled, TaskStatus::Failed, Some(1), None),
        WorkerStop::TermAfterResult => (RunStatus::Succeeded, TaskStatus::Review, Some(143), None),
        WorkerStop::KillAtCutoff => (RunStatus::Cancelled, TaskStatus::Retrying, None, Some(9)),
        WorkerStop::FailedBeforeTerm => (RunStatus::Failed, TaskStatus::Retrying, Some(7), None),
    };
    assert_eq!(
        completion.state(),
        Proof::Reaped(ExitOutcome { code, signal })
    );
    assert_eq!(
        record.outcome.status, run_status,
        "published terminal status"
    );
    match case {
        WorkerStop::TermAfterResult => {
            assert_eq!(record.result.as_deref(), Some("synthetic result"));
            assert_eq!(record.outcome.error, None);
        }
        WorkerStop::FailedBeforeTerm => {
            assert_eq!(faults.signals_sent(), 0);
            assert!(
                record
                    .outcome
                    .error
                    .as_deref()
                    .is_some_and(|error| error.contains("code 7")),
                "keep the independent failure's diagnostic: {:?}",
                record.outcome.error
            );
        }
        _ => assert_eq!(
            record.outcome.error.as_deref(),
            Some("Agent interrupted by daemon shutdown")
        ),
    }

    drop(finish);
    let sql = owner.storage.as_ref().clone();
    if case == WorkerStop::KillAtCutoff {
        let before_restart = sql.read(caller()).await.expect("read stopped project");
        assert!(
            before_restart
                .read_lease(ORIGINAL_TASK)
                .await
                .expect("read lease")
                .is_some()
        );
        assert!(
            spool
                .select_exact(record.clone())
                .await
                .expect("find synced finish")
                .is_some()
        );
        drop(before_restart);
        drop(owner);
        let offline = OfflineDatabase::close(sql)
            .await
            .expect("close original writer");
        let (sql, _) = offline
            .reopen(StorageOptions::default())
            .expect("reopen synthetic database");
        let next = Owner::new(
            Arc::new(sql.clone()),
            spool,
            caller(),
            record.lineage.clone(),
        );
        let applied = next.recover().await.expect("apply synced finish");
        assert!(!applied.recovery_required, "{applied:?}");
        assert_worker_stop_rows(&sql, &record, run_status, task_status).await;
        // The pass that consumes a file changes the inventory. A fresh
        // traversal establishes that the spool has reached a stable state.
        let stable = next.recover().await.expect("verify the empty spool");
        assert!(stable.claims_allowed(), "{stable:?}");
        sql.close().await.expect("close reopened writer");
    } else {
        assert_worker_stop_rows(&sql, &record, run_status, task_status).await;
        drop(sql);
        drop(spool);
        fixture.close(owner).await;
    }
}

async fn assert_worker_stop_rows(
    sql: &SqliteStorage,
    record: &FinishRecord,
    run_status: RunStatus,
    task_status: TaskStatus,
) {
    let view = sql.read(caller()).await.expect("read settled project");
    let run = view
        .get(EntityKind::Run, &record.run)
        .await
        .expect("read run")
        .expect("run");
    let Entity::Run(run) = run.entity else {
        panic!("expected a run row");
    };
    assert_eq!(run.status, run_status);
    assert_eq!(run.error, record.outcome.error);
    assert_eq!(
        view.read_run_result(&record.run)
            .await
            .expect("read saved result")
            .map(|result| result.summary),
        record.result
    );
    let task = view
        .get(EntityKind::Task, ORIGINAL_TASK)
        .await
        .expect("read task")
        .expect("task");
    assert!(matches!(task.entity, Entity::Task(task) if task.status == task_status));
    let retry = view.read_retry(ORIGINAL_TASK).await.expect("read retry");
    assert_eq!(
        retry.as_ref().map(|retry| retry.attempt),
        (task_status == TaskStatus::Retrying).then_some(2)
    );
    assert_eq!(
        retry.map(|retry| retry.due_at),
        record.policy.retry.as_ref().map(|retry| retry.due_at_ms)
    );
    assert_eq!(
        view.read_lease(ORIGINAL_TASK).await.expect("read lease"),
        None
    );
    assert_eq!(view.read_totals().await.expect("read accounting").runs, 1);
}

#[tokio::test]
async fn stop_term_exit_143_cancels_the_run_and_retries_the_task() {
    check_ordered_worker_stop(WorkerStop::Term143, CompletionFault::None).await;
}

#[tokio::test]
async fn stop_term_exit_1_cancels_the_run_and_fails_the_exhausted_task() {
    check_ordered_worker_stop(WorkerStop::Term1, CompletionFault::None).await;
}

#[tokio::test]
async fn stop_term_keeps_the_workers_own_finished_result() {
    check_ordered_worker_stop(WorkerStop::TermAfterResult, CompletionFault::None).await;
}

#[tokio::test]
async fn stop_term_reports_completion_failure_with_committed_finish() {
    check_ordered_worker_stop(WorkerStop::TermAfterResult, CompletionFault::Capture).await;
}

#[tokio::test]
async fn stop_term_keeps_completion_failure_when_finish_submission_fails() {
    check_ordered_worker_stop(
        WorkerStop::TermAfterResult,
        CompletionFault::CaptureAndFinish,
    )
    .await;
}

/// The kill lands at the writer's cutoff, as it did before E868 and as it still
/// does for a worker that is not reaped before the drain ends: its finish is
/// refused, spooled whole and replayed by the next start. The production
/// timeline, where the drain ends a second after the kill, is the case of
/// `stop_kills_a_worker_that_ignores_term_at_the_grace_and_stores_its_last_line`.
#[tokio::test]
async fn stop_kill_at_cutoff_spools_a_cancelled_run_and_replays_the_failure_policy() {
    check_ordered_worker_stop(WorkerStop::KillAtCutoff, CompletionFault::None).await;
}

#[tokio::test]
async fn stop_keeps_a_failure_reaped_before_term() {
    check_ordered_worker_stop(WorkerStop::FailedBeforeTerm, CompletionFault::None).await;
}

/// What the ordered stop of one shell worker answered, counted from the instant
/// the stop was admitted (R139, E868).
struct TimedStop {
    /// How long after admission the lifecycle's shutdown returned.
    after: std::time::Duration,
    /// No worker failed and no finish is left unsettled.
    clean: bool,
    /// What the native stop would answer from this report and the open collectors.
    answer: String,
    /// The collector's own view: output after the writer's cutoff may be missing.
    output_may_be_lost: bool,
    /// The runs the stop names when the drain deadline finds the lifecycle still
    /// joining, with how long after admission it did so.
    named_at_cutoff: Option<(std::time::Duration, String)>,
    run: String,
    /// Every stored output line of the run, in number order.
    stored: Vec<String>,
    /// The highest tick the worker wrote to its side file after printing it.
    last_tick: u32,
}

/// Stop a worker that runs `script`, admitted now, with the production timeline:
/// the held reaper's grace and kill count from admission (10 s), and the writer
/// and the workers' cutoff `drain` after it. Production passes `STOP_DRAIN`.
async fn stop_a_worker_with_drain(script: &str, drain: std::time::Duration) -> TimedStop {
    use tokio::time::{Instant, timeout, timeout_at};

    let fixture = BoundFixture::new();
    fixture.init_git();
    let root = fixture.root.path();
    let (owner, _) = fixture.build(None).await;
    owner.lifecycle.retain_in(owner.storage.as_ref().clone());
    seed_bound_children(owner.storage.as_ref()).await;
    let request = child_request(ORIGINAL_TASK);
    let agent_id = request.agent.clone();
    let command = script.to_owned();
    owner
        .storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let row = unit.get(EntityKind::Agent, &agent_id)?.expect("agent");
            let Entity::Agent(mut agent) = row.entity else {
                panic!("agent row");
            };
            agent.config.command = Some(command);
            unit.update(Entity::Agent(agent), row.revision)?;
            Ok(())
        })
        .await
        .expect("configure the invented worker");

    let observation = observe_child(&fixture.probe, ORIGINAL_TASK);
    let job = owner
        .lifecycle
        .dispatch(request)
        .await
        .expect("start shell");
    let control = observation.control.await.expect("observe worker control");
    let (lease, _) = observation.proof.await.expect("observe original child");
    marker(root, "worker.ready", b"ready").await;

    let manager = owner.held_for_worker_stop_test();
    let at = Instant::now();
    let cutoff = at + drain;
    owner.storage.set_write_drain_deadline(cutoff.into_std());
    owner.lifecycle.arm_worker_shutdown(cutoff, || {
        assert_eq!(
            manager.begin_shutdown_grace_at(at.into_std()),
            (at + orch_core::process::DEFAULT_KILL_GRACE).into_std(),
            "the kill is counted from admission"
        );
    });
    // The native stop's own order (`join_stop`): the owners get until the drain
    // deadline, and a lifecycle that is still joining then has its open
    // collectors named as runs whose output may be missing.
    let native = crate::container::assembly::TestStop::default();
    let (report, named_at_cutoff) = {
        let stop = owner.lifecycle.shutdown();
        tokio::pin!(stop);
        let mut named_at_cutoff = None;
        let report = match timeout_at(cutoff, &mut stop).await {
            Ok(report) => report,
            Err(_) => {
                named_at_cutoff = native
                    .drain_deadline(&owner.lifecycle)
                    .map(|text| (at.elapsed(), text));
                timeout_at(at + std::time::Duration::from_secs(19), &mut stop)
                    .await
                    .expect("Stop joins the worker inside its bound")
            }
        };
        (report, named_at_cutoff)
    };
    let after = at.elapsed();
    let clean = report.failed() == 0 && !report.finishes_unsettled();
    timeout(HANG_GUARD, job.wait())
        .await
        .expect("the worker settled")
        .expect("worker outcome");
    let (_, collector) = control.retained().expect("collect the exact run");
    let output_may_be_lost = collector.output_may_be_lost_at_cutoff();
    drop(collector);
    let answer = format!("{:?}", native.answer(&owner.lifecycle, report));
    let view = owner.storage.read(caller()).await.expect("read run output");
    let stored = view
        .read_events(&lease.run, 0, 1_000)
        .await
        .expect("read the stored lines")
        .into_iter()
        .map(|row| row.event.data.as_str().expect("a text line").to_owned())
        .collect();
    drop(view);
    // The last whole line: a kill between two writes leaves the earlier ones.
    let last_tick = std::fs::read_to_string(root.join("last"))
        .ok()
        .and_then(|text| {
            text.split_inclusive('\n')
                .filter_map(|line| line.strip_suffix('\n'))
                .next_back()?
                .parse()
                .ok()
        })
        .unwrap_or(0);
    drop(control);
    fixture.close(owner).await;
    eprintln!(
        "T0-relative: shutdown returned at +{after:?} with drain {drain:?}; named at the drain \
         deadline {named_at_cutoff:?}; clean {clean}; output may be lost {output_may_be_lost}; \
         last tick {last_tick}"
    );
    TimedStop {
        after,
        clean,
        answer,
        output_may_be_lost,
        named_at_cutoff,
        run: lease.run.clone(),
        stored,
        last_tick,
    }
}

/// A worker that prints a numbered tick every 50 ms, then appends the number,
/// so the side file never runs ahead of the output. It is ready once its first
/// tick is recorded.
const TICKS: &str = r#"
n=0
while :; do
    n=$((n+1))
    printf 'tick-%s\n' "$n"
    printf '%s\n' "$n" >> "$HOME/last"
    printf ready > "$HOME/worker.ready"
    /bin/sleep 0.05
done
"#;

fn assert_every_tick_up_to_the_last_is_stored(stop: &TimedStop) {
    assert!(stop.last_tick > 0, "the worker ticked before the stop");
    let stored: Vec<_> = stop
        .stored
        .iter()
        .filter_map(|line| line.strip_prefix("tick-")?.parse::<u32>().ok())
        .collect();
    assert!(
        stored.len() >= stop.last_tick as usize,
        "{} ticks stored, the worker wrote {}",
        stored.len(),
        stop.last_tick
    );
    assert_eq!(
        stored,
        (1..=stored.len() as u32).collect::<Vec<_>>(),
        "every number up to the last stored tick has one row"
    );
}

/// R139 at the prompt reap: a worker that ends on TERM is reaped within the
/// drain, long before the kill, and what it printed on TERM is stored.
#[tokio::test]
async fn stop_stores_the_line_a_worker_prints_on_term_when_it_is_reaped_promptly() {
    let script = format!("trap 'printf \"term-line\\n\"; exit 0' TERM\n{TICKS}");
    let stop = stop_a_worker_with_drain(&script, crate::container::assembly::STOP_DRAIN).await;
    assert!(
        stop.after < std::time::Duration::from_secs(8),
        "reaped promptly after TERM, +{:?}",
        stop.after
    );
    assert!(stop.clean && !stop.output_may_be_lost, "{}", stop.answer);
    assert!(stop.answer.starts_with("Ok("), "{}", stop.answer);
    assert_eq!(stop.stored.last().map(String::as_str), Some("term-line"));
    assert_every_tick_up_to_the_last_is_stored(&stop);
}

/// R139 at the late reap, E868: a worker that ignores TERM is killed 10 s after
/// admission, and the drain runs one second longer, so the output up to the kill
/// and its finish reach the writer and the stop is clean.
#[tokio::test]
async fn stop_kills_a_worker_that_ignores_term_at_the_grace_and_stores_its_last_line() {
    let drain = crate::container::assembly::STOP_DRAIN;
    let script = format!("trap '' TERM\n{TICKS}");
    let stop = stop_a_worker_with_drain(&script, drain).await;
    assert!(
        stop.after >= orch_core::process::DEFAULT_KILL_GRACE,
        "the kill comes 10 s after admission, +{:?}",
        stop.after
    );
    assert!(
        stop.after < std::time::Duration::from_secs(15),
        "the reaper's horizon is 15 s after admission, +{:?}",
        stop.after
    );
    assert!(stop.clean && !stop.output_may_be_lost, "{}", stop.answer);
    assert!(stop.named_at_cutoff.is_none(), "{:?}", stop.named_at_cutoff);
    assert!(stop.answer.starts_with("Ok("), "{}", stop.answer);
    assert_every_tick_up_to_the_last_is_stored(&stop);
}

/// The control of the case above: with a drain that ends before the kill, the
/// worker is still alive and its collector open when the drain deadline comes,
/// so the stop names its run as one whose output may be missing and ends in an
/// error. A drain that ends on the kill's own instant would not do: which of
/// the two the stop sees first is then left to chance.
#[tokio::test]
async fn a_drain_that_ends_before_the_kill_names_the_run_of_a_worker_that_ignores_term() {
    let drain = orch_core::process::DEFAULT_KILL_GRACE - std::time::Duration::from_millis(500);
    let script = format!("trap '' TERM\n{TICKS}");
    let stop = stop_a_worker_with_drain(&script, drain).await;
    let (at, named) = stop
        .named_at_cutoff
        .as_ref()
        .expect("the collector is open at the drain deadline");
    assert!(*at >= drain, "+{at:?}");
    assert!(named.contains(&stop.run), "{named}");
    assert!(stop.answer.starts_with("Err("), "{}", stop.answer);
}

/// E868, the buffered tail: a burst written half a second before the kill of a
/// worker that ignores TERM is stored whole, and the stop is clean.
#[tokio::test]
async fn stop_stores_a_burst_written_just_before_the_kill() {
    const BURST: u32 = 500;
    let script = format!(
        r#"trap '' TERM
printf ready > "$HOME/worker.ready"
/bin/sleep 9.5
n=0
while [ "$n" -lt {BURST} ]; do
    n=$((n+1))
    printf 'tick-%s\n' "$n"
done
printf '%s\n' "$n" > "$HOME/last"
while :; do /bin/sleep 0.05; done
"#
    );
    let stop = stop_a_worker_with_drain(&script, crate::container::assembly::STOP_DRAIN).await;
    assert!(
        stop.after >= orch_core::process::DEFAULT_KILL_GRACE,
        "+{:?}",
        stop.after
    );
    assert!(stop.clean && !stop.output_may_be_lost, "{}", stop.answer);
    assert!(stop.answer.starts_with("Ok("), "{}", stop.answer);
    assert_eq!(
        stop.last_tick, BURST,
        "the burst was written before the kill"
    );
    assert_eq!(stop.stored.len(), BURST as usize);
    assert_every_tick_up_to_the_last_is_stored(&stop);
}
