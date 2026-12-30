//! #935: one storage refusal between a committed claim and the release of the
//! held child does not fail the run, and nothing else is tried again.
use super::*;
use crate::container::held_launch::HoldGate;
use crate::orchestrator::lifecycle_v2::assembly::typed::{Failure, Settled, Start, Store};
use futures::FutureExt;
use std::panic::AssertUnwindSafe;
use std::sync::{OnceLock, atomic::AtomicBool};

/// What one read after the claim answers instead of the store.
#[derive(Clone, Copy)]
enum Fault {
    /// The port's admission refusal. A read writes nothing.
    Refuse,
    /// The same, after the claim's lease has been removed.
    Takeover,
    /// Another backend error that only resembles the refusal.
    Other,
}

type Script = Box<dyn Fn(usize) -> Option<Fault> + Send + Sync>;

/// The bound runtime's storage with its reads after the claim scripted. Writes
/// pass through; the first Claims write that succeeds is the claim.
struct Refusing {
    inner: Arc<dyn Storage>,
    script: Script,
    claimed: AtomicBool,
    reads: AtomicUsize,
    faults: AtomicUsize,
}

#[async_trait::async_trait]
impl Storage for Refusing {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        if self.claimed.load(Ordering::SeqCst)
            && let Some(fault) = (self.script)(self.reads.fetch_add(1, Ordering::SeqCst))
        {
            self.faults.fetch_add(1, Ordering::SeqCst);
            if matches!(fault, Fault::Takeover) {
                self.inner
                    .transaction(caller, Lane::Entities, |unit| {
                        let lease = unit.get_lease(ORIGINAL_TASK)?.expect("the claim's lease");
                        unit.release_lease(&lease.task, &lease.lineage, lease.epoch)
                    })
                    .await?;
            }
            let message = match fault {
                Fault::Other => "overloaded elsewhere",
                Fault::Refuse | Fault::Takeover => "overloaded",
            };
            return Err(StoreError::Backend(orch_core::Error::other(message)));
        }
        self.inner.read(caller).await
    }
    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        let answer = self.inner.write(caller, lane, work).await;
        if lane == Lane::Claims && answer.is_ok() {
            self.claimed.store(true, Ordering::SeqCst);
        }
        answer
    }
    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

struct Ran {
    settled: Settled,
    faults: usize,
    reads: usize,
    children: usize,
    released: bool,
    runs: Vec<orch_domain::Run>,
    leases: usize,
    elapsed: Duration,
}

/// What a script may reach to act on the running dispatch.
#[derive(Clone, Default)]
struct Dispatched {
    control: Arc<OnceLock<Arc<Control>>>,
    stop: Arc<AtomicBool>,
}

/// An elapsed source that fails, and so latches the stop, once `stop` is set.
fn elapsed(stop: Arc<AtomicBool>) -> crate::container::assembly::ElapsedSeam {
    let millis = std::sync::atomic::AtomicU64::new(1_000);
    crate::container::assembly::ElapsedSeam::scripted(move |session| {
        if stop.load(Ordering::SeqCst) {
            return Err(std::io::Error::other("scripted stop"));
        }
        Ok(orch_core::clock::ElapsedSample {
            origin: orch_core::clock::ElapsedOrigin {
                boot_id: "00000000-0000-4000-8000-000000000001".into(),
                session: session.into(),
            },
            millis: millis.fetch_add(1, Ordering::SeqCst),
        })
    })
}

/// The task's runs, read on the writer: after a paused clock advances, the
/// store's system-clock snapshot deadlines read as already expired.
async fn task_runs(storage: &SqliteStorage) -> Vec<orch_domain::Run> {
    storage
        .transaction(caller(), Lane::Claims, |unit| {
            unit.list(
                &Filter::Runs {
                    task: Some(ORIGINAL_TASK.into()),
                    agent: None,
                    finished_since: None,
                },
                &PageRequest::default(),
            )
        })
        .await
        .unwrap()
        .items
        .into_iter()
        .map(|row| match row.entity {
            Entity::Run(run) => *run,
            other => panic!("{other:?}"),
        })
        .collect()
}

/// One dispatch over scripted reads, to its settlement. A launched child exits
/// cleanly as soon as it is released.
async fn start_with(script: impl FnOnce(Dispatched) -> Script) -> Ran {
    let fixture = BoundFixture::new();
    let root = fixture.root.path();
    let (gate, mut held) = HoldGate::new();
    let dispatched = Dispatched::default();
    let script = script(dispatched.clone());
    let installed = Arc::new(OnceLock::new());
    let slot = installed.clone();
    *fixture.probe.install.lock().unwrap() = Some(Box::new(move |deps, spool| {
        let storage = Arc::new(Refusing {
            inner: deps.storage.clone(),
            script,
            claimed: AtomicBool::new(false),
            reads: AtomicUsize::new(0),
            faults: AtomicUsize::new(0),
        });
        deps.storage = storage.clone();
        assert!(slot.set(storage).is_ok());
        spool
    }));
    let control = dispatched.control.clone();
    fixture.probe.controls.lock().unwrap().insert(
        ORIGINAL_TASK.into(),
        Box::new(move |dispatch| assert!(control.set(dispatch.clone()).is_ok())),
    );
    let (owner, _) = fixture
        .build_with_elapsed(Some(gate), elapsed(dispatched.stop.clone()))
        .await;
    seed_bound_children(owner.storage.as_ref()).await;
    std::fs::write(root.join("original.exit"), []).unwrap();
    let scenario = AssertUnwindSafe(async {
        let began = tokio::time::Instant::now();
        let job = owner
            .lifecycle
            .dispatch(child_request(ORIGINAL_TASK))
            .await
            .unwrap();
        let result = job.wait();
        tokio::pin!(result);
        let mut children = 0;
        let result = loop {
            tokio::select! {
                Some(launch) = held.recv() => {
                    children += 1;
                    launch.proceed();
                }
                result = &mut result => break result.unwrap(),
            }
        };
        let elapsed = began.elapsed();
        let runs = task_runs(&owner.storage).await;
        let view = owner.storage.read(caller()).await.unwrap();
        let storage = installed.get().expect("the bound storage");
        Ran {
            settled: result.typed(),
            faults: storage.faults.load(Ordering::SeqCst),
            reads: storage.reads.load(Ordering::SeqCst),
            children,
            released: root.join("original.ready").exists(),
            runs,
            leases: view.read_leases().await.unwrap().len(),
            elapsed,
        }
    })
    .catch_unwind();
    let outcome = tokio::time::timeout(HANG_GUARD, scenario).await;
    tokio::time::timeout(HANG_GUARD, owner.lifecycle.shutdown())
        .await
        .unwrap();
    fixture.close(owner).await;
    outcome
        .expect("preparing scenario timed out")
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

#[tokio::test]
async fn refused_preparing_reads_go_again_and_start_one_child() {
    // After the claim: the event numbers' snapshot is refused twice, then the
    // prompt's once.
    let ran =
        start_with(|_| Box::new(|read| [0, 1, 3].contains(&read).then_some(Fault::Refuse))).await;
    assert!(
        matches!(ran.settled, Settled::Finished(_)),
        "{:?}",
        ran.settled
    );
    assert_eq!(ran.faults, 3);
    assert_eq!((ran.children, ran.released), (1, true));
    assert_eq!(ran.runs.len(), 1);
    assert_eq!(ran.runs[0].status, RunStatus::Succeeded);
    assert_eq!(ran.leases, 0);
    // One tick of pause before each of the three resubmissions.
    assert!(ran.elapsed >= 3 * RENEWAL_TICK, "{:?}", ran.elapsed);
}

#[tokio::test]
async fn another_preparing_error_ends_the_start_at_once() {
    for refused_read in [0, 1] {
        let ran =
            start_with(|_| Box::new(move |read| (read == refused_read).then_some(Fault::Other)))
                .await;
        assert_eq!((ran.faults, ran.reads), (1, refused_read + 1));
        assert_eq!((ran.children, ran.released), (0, false));
        assert_eq!(ran.runs.len(), 1);
        assert_eq!(ran.runs[0].status, RunStatus::Failed);
        assert!(
            ran.runs[0]
                .error
                .as_deref()
                .is_some_and(|error| error.ends_with("overloaded elsewhere")),
            "{:?}",
            ran.runs[0].error
        );
    }
}

#[tokio::test]
async fn a_claim_taken_over_during_the_pause_launches_nothing() {
    let ran = start_with(|_| Box::new(|read| (read == 0).then_some(Fault::Takeover))).await;
    // The refused open and the one that shows the lease gone.
    assert_eq!((ran.faults, ran.reads), (1, 2));
    assert_eq!((ran.children, ran.released), (0, false));
    assert_eq!(ran.runs.len(), 1);
    // The finish can record the failed run after takeover. Its run-only
    // write cannot accept the original claim's ordinary finish.
    assert!(
        matches!(&ran.settled, Settled::Failed(Failure::Start(Start::AfterClaim { cause, .. }))
            if matches!(cause.as_ref(), Start::Store(Store::StaleEpoch))),
        "{:?}",
        ran.settled
    );
    assert_eq!(ran.leases, 0);
}

#[tokio::test]
async fn a_cancel_during_the_pause_launches_nothing() {
    let ran = start_with(|dispatched| {
        Box::new(move |_| {
            assert!(dispatched.control.get().expect("dispatch control").cancel());
            Some(Fault::Refuse)
        })
    })
    .await;
    assert_eq!((ran.faults, ran.reads), (1, 1));
    assert_eq!((ran.children, ran.released), (0, false));
    assert_eq!(ran.runs.len(), 1);
    assert_eq!(ran.runs[0].status, RunStatus::Cancelled);
    assert_eq!(ran.leases, 0);
}

#[tokio::test]
async fn a_stop_during_the_pause_launches_nothing() {
    let ran = start_with(|dispatched| {
        Box::new(move |_| {
            dispatched.stop.store(true, Ordering::SeqCst);
            Some(Fault::Refuse)
        })
    })
    .await;
    assert_eq!((ran.faults, ran.reads), (1, 1));
    assert_eq!((ran.children, ran.released), (0, false));
    // C-1: a start the stop outranks before `Running` is an ordinary failure.
    assert_eq!(ran.runs.len(), 1);
    assert_eq!(ran.runs[0].status, RunStatus::Failed);
    assert!(
        ran.runs[0]
            .error
            .as_deref()
            .is_some_and(|error| error.contains("elapsed observation stopped")),
        "{:?}",
        ran.runs[0].error
    );
}

/// A store whose every snapshot open answers `answer`.
struct Closed {
    answer: fn() -> StoreError,
    opens: AtomicUsize,
}

#[async_trait::async_trait]
impl Storage for Closed {
    async fn read(&self, _: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.opens.fetch_add(1, Ordering::SeqCst);
        Err((self.answer)())
    }
    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> orch_core::store::Result<()> {
        unreachable!("an open writes nothing")
    }
    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        unreachable!("an open writes nothing")
    }
}

/// The open alone on a paused clock: its error, the opens made and the time.
async fn open_closed(
    answer: fn() -> StoreError,
    cancellation: &CancellationToken,
) -> (StartError, usize, Duration) {
    let storage = Closed {
        answer,
        opens: AtomicUsize::new(0),
    };
    let lease = orch_core::store::leases::Lease {
        task: ORIGINAL_TASK.into(),
        agent: "agt_joinoriginal".into(),
        run: "run_refused".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: 0,
    };
    let claimed = preparing::Claimed {
        storage: &storage,
        caller: &caller(),
        lease: &lease,
        cancellation,
        authority: None,
        waiting: &tokio::sync::watch::Sender::new(0),
    };
    let began = tokio::time::Instant::now();
    let Err(error) = claimed.snapshot("events").await else {
        panic!("a closed store opened a snapshot");
    };
    (error, storage.opens.load(Ordering::SeqCst), began.elapsed())
}

fn refusal() -> StoreError {
    StoreError::Backend(orch_core::Error::other("overloaded"))
}

#[tokio::test(start_paused = true)]
async fn the_window_ends_with_the_refusal_after_sixty_opens() {
    let (error, opens, elapsed) = open_closed(refusal, &CancellationToken::new()).await;
    assert!(
        matches!(&error, StartError::Store(StoreError::Backend(cause)) if cause.to_string() == "overloaded"),
        "{error:?}"
    );
    assert_eq!(opens, 60);
    assert_eq!(elapsed, SUPERVISION_GRACE - RENEWAL_TICK);
}

#[tokio::test(start_paused = true)]
async fn nothing_but_the_port_refusal_is_opened_again() {
    let answers: [fn() -> StoreError; 3] = [
        || StoreError::StaleEpoch,
        || StoreError::Backend(orch_core::Error::other("overloaded elsewhere")),
        || StoreError::Unrepresentable,
    ];
    for answer in answers {
        let (error, opens, elapsed) = open_closed(answer, &CancellationToken::new()).await;
        assert_eq!(error.to_string(), StartError::from(answer()).to_string());
        assert_eq!((opens, elapsed), (1, Duration::ZERO));
    }
}

#[tokio::test(start_paused = true)]
async fn a_cancel_ends_the_wait_without_another_open() {
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    let (error, opens, elapsed) = open_closed(refusal, &cancellation).await;
    assert!(matches!(error, StartError::Cancelled), "{error:?}");
    assert_eq!((opens, elapsed), (1, Duration::ZERO));
}
