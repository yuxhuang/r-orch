use super::*;
use crate::container::finish_spool::port::{
    FinishTraversal, SelectedFinish, Selection, SpoolError, StoredFinish, TraversalStep,
};
use crate::orchestrator::lifecycle_v2::finish::{disposal_record_for, disposal_test_spool};

struct Writer {
    inner: Arc<dyn Storage>,
    refuse: AtomicBool,
    submissions: AtomicUsize,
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
            return Err(StoreError::Backend(orch_core::Error::other(
                "synthetic noncommit",
            )));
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
            self.publications.fetch_add(1, Ordering::SeqCst);
            if self.refuse_publication.load(Ordering::SeqCst) {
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
