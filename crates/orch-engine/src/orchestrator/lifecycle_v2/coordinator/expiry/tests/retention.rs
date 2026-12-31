//! Lines that an ended worker left in memory, through expiry and R37. What is
//! asserted is read from storage opened anew: each witnessed line once, under
//! its own number, with no gap over it.
//!
//! The expiry writer exists only for SQLite, so a run over the native file
//! store goes to R37 and not through expiry.

use super::*;
use crate::container::assembly::{CommitControl, CommitFault};
use crate::container::held_launch::tests::{Seal, factory_for, real_returning};
use crate::orchestrator::lifecycle_v2::{
    assembly::{self, recovery_fixture},
    cancel,
    coordinator::{Dependencies, Error as WorkerError, retained::JOIN_DECIDED},
    finish::collector::Collector,
    start::same_lease,
};
use futures::FutureExt;
use orch_core::{
    store::{
        events::{EventGap, SequencedEvent},
        leases::{ClaimOutcome, NewLease},
    },
    test_support::{FakeSkillLoader, SeqIdGenerator},
};
use orch_domain::{RunEvent, RunEventType};
use std::{os::unix::fs::PermissionsExt, path::Path, sync::atomic::AtomicUsize, time::Duration};

const TASK: &str = "tsk_left01";
const AGENT: &str = "agent";

/// The native file store over `data`, with the restart session that directory
/// allows.
async fn file_store(data: &Arc<FixtureData>) -> Arc<dyn Storage> {
    recovery_fixture::file(data, caller())
        .await
        .storage(&caller())
        .expect("the file store")
}

/// Read `run` as a restarted daemon would: the data directory under `root` is
/// locked again, so a handle that outlived shutdown fails here.
async fn read_files(data: Arc<FixtureData>, root: &Path, run: &str) -> Stored {
    drop(data);
    let data = recovery_fixture::data(&root.join("data"));
    read_run(file_store(&data).await.as_ref(), run).await
}

/// The bytes of line `number`, which no other line contains.
fn mark(number: u64) -> String {
    format!("left-line-{number:03}.")
}

struct Stored {
    leases: usize,
    status: RunStatus,
    events: Vec<SequencedEvent>,
    gaps: Vec<EventGap>,
}

async fn read_run(storage: &dyn Storage, run: &str) -> Stored {
    let view = storage
        .read(caller())
        .await
        .expect("read the reopened store");
    let Some(Entity::Run(stored)) = view
        .get(EntityKind::Run, run)
        .await
        .expect("read the Run")
        .map(|record| record.entity)
    else {
        panic!("the Run was not stored");
    };
    Stored {
        leases: view.read_leases().await.expect("read the leases").len(),
        status: stored.status,
        events: view.read_events(run, 0, 512).await.expect("read events"),
        gaps: view.read_event_gaps(run).await.expect("read gaps"),
    }
}

async fn read_sqlite(data: Arc<FixtureData>, run: &str) -> Stored {
    let store = FixtureStore::open(data, Default::default()).expect("reopen the store");
    let stored = read_run(&store, run).await;
    store.close().await.expect("close the reopened store");
    stored
}

/// Lines `first..=last` are each stored once under their own numbers, and one
/// gap names exactly the lines before them.
fn assert_lines(stored: &Stored, first: u64, last: u64) {
    assert_rows(stored, first, last);
    let gaps = (first > 1).then(|| EventGap {
        after_seq: 0,
        dropped: first - 1,
    });
    assert_eq!(stored.gaps, gaps.into_iter().collect::<Vec<_>>());
}

fn assert_rows(stored: &Stored, first: u64, last: u64) {
    assert_eq!(
        stored.events.iter().map(|row| row.seq).collect::<Vec<_>>(),
        (first..=last).collect::<Vec<_>>()
    );
    for row in &stored.events {
        assert!(
            row.event.data.to_string().contains(&mark(row.seq)),
            "line {} holds other bytes",
            row.seq
        );
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Backend {
    /// SQLite with the retained writer refusing early handovers until the cut.
    Retained,
    /// SQLite with the retained writer accepting early handovers.
    RetainedWithHandover,
    /// SQLite over the storage port.
    Port,
    Files,
}

/// Which child's reap returns without proof.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Unresolved {
    Agent,
    Criterion,
}

enum Backing {
    Sqlite(Arc<FixtureData>, Arc<FixtureStore>),
    Files(Arc<FixtureData>),
}

/// A run of a real shell child whose worker is joined with its lease standing.
/// Fields drop in this order: the seal goes before the directory it guards.
struct Dropped {
    runtime: Arc<Runtime>,
    authority: Arc<Authority>,
    storage: Arc<dyn Storage>,
    clock: Arc<FixedClock>,
    lease: Lease,
    /// Set for a SQLite store opened to lose a reply.
    faults: Option<CommitControl>,
    backing: Backing,
    _seal: Seal,
    _scratch: diagnostic_fixture::Fixture,
    _root: tempfile::TempDir,
}

async fn left_by_worker(backend: Backend, unresolved: Unresolved, lines: u64) -> Dropped {
    left_after(backend, unresolved, lines, 0, false, Join::Alone).await
}

/// When the ended worker is joined.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Join {
    /// Its lease stands, and nothing else runs.
    Alone,
    /// While R37 releases it: [`join_during_release`].
    DuringRelease,
    /// After R37 rolled back and a retry ended the run, both while the child
    /// still ran: [`retried_after_rollback`].
    AfterRollback,
}

/// [`left_by_worker`]; with `late` lines, R37 cuts the run and the child prints
/// those afterwards: an R37 that first fails between its settlement and its
/// release, with [`Join::DuringRelease`] the one that releases, or with
/// [`Join::AfterRollback`] one whose release rolls back. With `faulting`, SQLite
/// takes commit faults and has no expiry writer.
async fn left_after(
    backend: Backend,
    unresolved: Unresolved,
    lines: u64,
    late: u64,
    faulting: bool,
    join: Join,
) -> Dropped {
    let root = tempfile::tempdir().expect("a fixture directory");
    orch_core::test_support::assert_hermetic(root.path());
    std::fs::create_dir(root.path().join(".orchestry")).expect("a project directory");
    let dir = root.path().display().to_string();
    // Prints, then stays until released, and never outlives its directory.
    let all = lines + late;
    let command = format!(
        "i=1; while [ $i -le {lines} ]; do printf 'left-line-%03d.\\n' $i; i=$((i+1)); done; \
         : > '{dir}/up'; \
         while [ -d '{dir}' ] && [ ! -f '{dir}/go' ] && [ ! -f '{dir}/release' ]; \
         do /bin/sleep 0.02; done; \
         while [ $i -le {all} ]; do printf 'left-line-%03d.\\n' $i; i=$((i+1)); done; \
         while [ -d '{dir}' ] && [ ! -f '{dir}/release' ]; do /bin/sleep 0.02; done"
    );
    // The lint criterion's command, found first on the child's PATH.
    let npm = root.path().join("npm");
    std::fs::write(&npm, "#!/bin/sh\nexec /bin/sleep 30\n").expect("write the synthetic npm");
    std::fs::set_permissions(&npm, std::fs::Permissions::from_mode(0o700))
        .expect("make the synthetic npm executable");

    let clock = Arc::new(FixedClock::at(100));
    let mut controls = None;
    let (backing, authority) = match backend {
        Backend::Files => {
            let data = recovery_fixture::data(&root.path().join("data"));
            let authority = recovery_fixture::file(&data, caller()).await;
            (Backing::Files(data), Arc::new(authority))
        }
        Backend::Retained | Backend::RetainedWithHandover | Backend::Port => {
            let (data, sqlite) = if faulting {
                let data = recovery_fixture::data(&root.path().join("data"));
                let (sqlite, control) = recovery_fixture::sqlite(&data);
                controls = Some(control);
                (data, sqlite)
            } else {
                open(root.path(), clock.clone())
            };
            let authority = Authority::begin(sqlite.clone(), caller())
                .await
                .expect("open restart authority");
            (Backing::Sqlite(data, sqlite), Arc::new(authority))
        }
    };
    let storage = authority.storage(&caller()).expect("fenced storage");
    let criteria =
        (unresolved == Unresolved::Criterion).then(|| vec![orch_domain::ReviewCriterion::Lint]);
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let mut task = orch_core::test_support::make_task();
            task.id = TASK.into();
            task.status = TaskStatus::Todo;
            task.assignee = None;
            task.attempts = 0;
            task.review_criteria = criteria;
            task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
            unit.create(Entity::Task(Box::new(task)))?;
            let mut agent = orch_core::test_support::make_agent();
            agent.id = AGENT.into();
            agent.adapter = "shell".into();
            agent.status = AgentStatus::Idle;
            agent.current_task = None;
            agent.config.command = Some(command);
            agent.config.stall_timeout_ms = Some(25_000);
            agent.config.timeout_ms = Some(28_000);
            unit.create(Entity::Agent(Box::new(agent)))?;
            Ok(())
        })
        .await
        .expect("seed the task and agent");

    let ports = diagnostic_fixture::native_runtime_ports(root.path()).await;
    let scratch = diagnostic_fixture::Fixture::new("memory").await;
    let (manager, _work, seal) = real_returning(root.path(), Some(Duration::from_secs(2)));
    let deps = Dependencies {
        storage: storage.clone(),
        caller: caller(),
        scratch: scratch.scratch.clone(),
        process: manager.clone(),
        factory: Arc::new(factory_for(ports.process, manager.clone(), 2)),
        admission: Arc::new(orch_core::process::NoopSpawnAdmission),
        workspace: ports.workspace,
        config: orch_domain::default_config(),
        normal: None,
        inbound: None,
        templates: ports.templates,
        skills: Arc::new(FakeSkillLoader::new()),
        clock: clock.clone(),
        ids: Arc::new(SeqIdGenerator::new()),
        events: Arc::new(crate::events::EventBus::new()),
        drop_completion_workspace: false,
    };
    let runtime = match &backing {
        Backing::Files(_) => Runtime::new_bound(deps, ports.spool, authority.clone()).await,
        Backing::Sqlite(..) => Runtime::new_bound_r41(deps, ports.spool, authority.clone()).await,
    }
    .expect("a bound runtime");
    if let Backing::Sqlite(_, sqlite) = &backing {
        match backend {
            Backend::Retained => {
                runtime.retain_through(recovery_fixture::retain_until_sealed((**sqlite).clone()));
            }
            Backend::RetainedWithHandover => {
                runtime.retain_through(assembly::retainer((**sqlite).clone()));
            }
            Backend::Port | Backend::Files => {}
        }
    }
    let runtime = Arc::new(runtime);
    let faults = manager.reap_faults();

    within(
        "dispatch",
        runtime.dispatch(Dispatch {
            task: TASK.into(),
            agent: AGENT.into(),
            key: "synthetic-left-dispatch".into(),
            explicit: false,
        }),
    )
    .await
    .expect("the run is admitted");
    let control = runtime
        .cancels
        .lock()
        .expect("control registry")
        .get(TASK)
        .expect("a registered run")
        .clone();
    let (armed, criterion_latch) = std::sync::mpsc::channel();
    if unresolved == Unresolved::Criterion {
        *control
            .seams
            .criterion_timeout
            .lock()
            .expect("criterion timeout seam") = Some(Duration::from_secs(2));
        let faults = faults.clone();
        *control
            .seams
            .criteria_before_run
            .lock()
            .expect("criterion launch seam") = Some(Box::new(move || {
            let _ = armed.send(faults.arm_publication_latch());
        }));
    }
    within("the child printed", async {
        while !root.path().join("up").exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    if late > 0 {
        within("the collector holds the first lines", async {
            while control
                .retained()
                .is_none_or(|(_, collector)| collector.last_sequence() < lines)
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        if join == Join::Alone {
            within(
                "the interrupted R37 cancellation returns before release",
                request_cancel(&runtime, &authority, storage.as_ref(), clock.clone(), true),
            )
            .await
            .expect_err("R37 stops before its release");
        }
    }
    if backend == Backend::RetainedWithHandover {
        let (lease, collector) = control.retained().expect("a retained run");
        within("the open collector confirms the lines before exit", async {
            while collector.last_sequence() < lines || collector.unsettled() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        let stored = read_run(storage.as_ref(), &lease.run).await;
        assert_eq!(stored.leases, 1);
        assert_lines(&stored, 1, lines);
    }
    if unresolved == Unresolved::Agent {
        // The agent's is the only child there is to reap.
        faults.inject_inconclusive_wait();
    }
    let release = root.path().join("release");
    let nominated = control.retained().expect("a retained run").0;
    match join {
        Join::Alone => {
            std::fs::write(release, []).expect("let the child exit");
            within("the worker is joined", runtime.drain()).await;
        }
        Join::DuringRelease => {
            let request = cancel_request(storage.as_ref()).await;
            let transaction = Arc::new(cancel::Transaction::new(
                authority.clone(),
                caller(),
                clock.clone(),
            ));
            join_during_release(&runtime, transaction, request, &release).await;
        }
        Join::AfterRollback => {
            retried_after_rollback(
                &runtime,
                &authority,
                storage.as_ref(),
                clock.clone(),
                root.path(),
                lines + late,
            )
            .await;
            std::fs::write(release, []).expect("let the child exit");
            within("the worker is joined", runtime.drain()).await;
        }
    }
    let latch = (unresolved == Unresolved::Criterion).then(|| {
        criterion_latch
            .try_recv()
            .expect("the criterion was launched")
    });
    let _release = latch.as_ref().map(|latch| latch.release_on_drop());

    let results = runtime.take_results().await;
    assert!(
        matches!(results.as_slice(), [result] if matches!(result.as_ref(), Err(WorkerError::Reap { .. }))),
        "{backend:?} {unresolved:?}: the worker did not end on an unresolved reap"
    );
    let view = storage.read(caller()).await.expect("read the claimed run");
    let standing = view.read_lease(TASK).await.expect("read the lease");
    let lease = match join {
        Join::Alone => standing.expect("the lease stands"),
        Join::DuringRelease | Join::AfterRollback => {
            assert!(standing.is_none(), "R37 released the lease");
            nominated
        }
    };
    let stored_lines = view
        .read_events(&lease.run, 0, 512)
        .await
        .expect("read events")
        .len() as u64;
    if backend == Backend::RetainedWithHandover {
        assert_eq!(stored_lines, lines, "the open handover is still stored");
    } else {
        // Only R37 has stored anything: what was there at the cut, or all
        // lines if the retry ran after the last one.
        assert_eq!(
            stored_lines,
            match join {
                Join::AfterRollback => lines + late,
                _ if late > 0 => lines,
                _ => 0,
            },
            "lines that no R37 took must be in memory only"
        );
    }
    let Some(Entity::Run(run)) = view
        .get(EntityKind::Run, &lease.run)
        .await
        .expect("read the Run")
        .map(|record| record.entity)
    else {
        panic!("a claimed Run");
    };
    drop(view);
    assert_eq!(
        runtime.left.lock().expect("left runs").len(),
        usize::from(join == Join::Alone && backend != Backend::RetainedWithHandover)
    );
    match &latch {
        Some(latch) => latch.release(),
        None => faults.resume_reap(),
    }
    let pid = run.pid.expect("a released child has a pid");
    within("the agent's process is gone", async {
        while !matches!(runtime.deps.process.observe(pid), Ok(None)) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;

    Dropped {
        runtime,
        authority,
        storage,
        clock,
        lease,
        faults: controls,
        backing,
        _seal: seal,
        _scratch: scratch,
        _root: root,
    }
}

/// R37 ends the run while its worker, which has ended, is joined. The join is
/// held where it has decided to keep the run, until the release is confirmed. A
/// successor's entry arrives meanwhile, and must outlast both.
async fn join_during_release(
    runtime: &Arc<Runtime>,
    transaction: Arc<cancel::Transaction>,
    request: cancel::Request,
    release: &Path,
) {
    let (lease, collector) = runtime
        .cancels
        .lock()
        .expect("control registry")
        .get(TASK)
        .and_then(|control| control.retained())
        .expect("a retained run");
    // R37 has nominated the run, settled it and waits inside its release.
    let proceed = abandon_cancel(runtime, transaction, request).await;
    // Printed behind the cut: the run is unsettled again when its worker ends.
    std::fs::write(release, []).expect("let the child exit");
    within("the later line is counted", async {
        while !collector.unsettled() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;

    let (deciding, decided) = oneshot::channel();
    let (resume, paused) = std::sync::mpsc::channel::<()>();
    let handle = tokio::runtime::Handle::current();
    let joining = runtime.clone();
    let joiner = std::thread::spawn(move || {
        JOIN_DECIDED.set(Some(Box::new(move || {
            deciding.send(()).expect("the test waits");
            let _ = paused.recv_timeout(Duration::from_secs(20));
        })));
        handle.block_on(joining.drain());
    });
    within("the join has decided", decided)
        .await
        .expect("the join runs");

    // Where the join has the inventory locked the successor waits behind it;
    // where it does not, the successor and then the whole release go first.
    let waiting = if runtime.left.try_lock().is_ok() {
        leave_entry(runtime, &lease, "successor", lease.epoch + 1);
        None
    } else {
        let (runtime, lease) = (runtime.clone(), lease.clone());
        Some(std::thread::spawn(move || {
            leave_entry(&runtime, &lease, "successor", lease.epoch + 1);
        }))
    };
    proceed.send(()).expect("the release waits");
    within("the release is confirmed", async {
        while !collector.released() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    if waiting.is_none() {
        release_ended(runtime).await;
    }
    resume.send(()).expect("the join waits");
    joiner.join().expect("the join ends");
    if let Some(successor) = waiting {
        successor.join().expect("the successor is left");
    }
    release_ended(runtime).await;
    let mut left = runtime.left.lock().expect("left runs");
    assert_eq!(
        left.keys().collect::<Vec<_>>(),
        ["successor"],
        "the ended lease left an entry, or the successor lost its own"
    );
    left.clear();
}

/// Creates the child's `release` file if the test unwinds, so that a child that
/// still waits for its next signal ends before the fixture's seal looks for it.
struct ReleaseOnUnwind(std::path::PathBuf);

impl Drop for ReleaseOnUnwind {
    fn drop(&mut self) {
        if std::thread::panicking() {
            // The test has already failed; a second panic here would abort it.
            let _ = std::fs::write(&self.0, []);
        }
    }
}

/// R37 on the live worker, whose release samples the cut, records its gap and is
/// then refused inside the same unit. The child, which holds line 1, prints on
/// only once that answer is back, and R37 is retried while it still runs.
/// `printed` is the number of its lines.
///
/// The two lines counted behind the cut are put into the live collector from
/// inside the unit, not printed by the child: the worker reads its output in the
/// loop that renews the lease, and a renewal waits for the writer the unit holds.
async fn retried_after_rollback(
    runtime: &Arc<Runtime>,
    authority: &Arc<Authority>,
    storage: &dyn Storage,
    clock: Arc<FixedClock>,
    root: &Path,
    printed: u64,
) {
    // A failure here, a cancel that does not answer in time included, lets the
    // child go at once.
    let _unwind = ReleaseOnUnwind(root.join("release"));
    let (lease, collector) = runtime
        .cancels
        .lock()
        .expect("control registry")
        .get(TASK)
        .and_then(|control| control.retained())
        .expect("a retained run");
    // The gap that the unit records names line 90. Line 91 arrives during the
    // sample that then fails.
    collector.on_sample(Box::new(|collector, sampled| {
        let number = if sampled { 91 } else { 90 };
        push(&mut collector.share(), number..=number);
        if sampled {
            return Err(StoreError::Backend(orch_core::Error::other(
                "synthetic refused release",
            )));
        }
        Ok(())
    }));

    let refused = within(
        "the refused release answers",
        request_cancel(runtime, authority, storage, clock.clone(), false),
    )
    .await;
    let error = refused.expect_err("the release is refused");
    assert!(
        matches!(&error, StoreError::Backend(cause) if cause.to_string() == "synthetic refused release"),
        "{error:?}"
    );
    // The answer is back and the child has not been told to print on.
    let rolled_back = read_run(storage, &lease.run).await;
    assert_eq!(numbers(&rolled_back), (vec![1], vec![]));
    assert_eq!(rolled_back.status, RunStatus::Running);
    let view = storage.read(caller()).await.expect("read the rollback");
    let standing = view.read_leases().await.expect("read the leases");
    assert!(
        matches!(standing.as_slice(), [held] if same_lease(held, &lease)),
        "{standing:?}"
    );
    assert!(standing[0].expires_at > clock.now_ms(), "a live lease");
    drop(view);
    assert_eq!(collector.last_sequence(), 3, "both counted lines");

    std::fs::write(root.join("go"), []).expect("let the child print on");
    // Numbers 2 and 3 are the counted lines', so the child's start at 4.
    within("the later lines are numbered", async {
        while collector.last_sequence() < printed + 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    let retried = within(
        "the retried cancel answers",
        request_cancel(runtime, authority, storage, clock, false),
    )
    .await;
    assert_eq!(
        retried.expect("retry on the standing lease"),
        cancel::Outcome::Cancelled
    );
}

/// R37 whose caller stops waiting once the release is running. It goes on when
/// told to.
async fn abandon_cancel(
    runtime: &Arc<Runtime>,
    transaction: Arc<cancel::Transaction>,
    request: cancel::Request,
) -> std::sync::mpsc::Sender<()> {
    let (reached, admitted) = oneshot::channel();
    let (proceed, waiting) = std::sync::mpsc::channel();
    *transaction.admitted.lock().expect("admitted seam") = Some((reached, waiting));
    tokio::select! {
        answer = send_cancel(runtime, transaction, request) => {
            panic!("answered before the release ran: {answer:?}")
        }
        reached = admitted => reached.expect("the release is running"),
    }
    proceed
}

/// Wait for the release that still runs, whoever waited for it.
async fn release_ended(runtime: &Runtime) {
    drop(within("the release ends", runtime.continuations.releases.write()).await);
}

fn leave_entry(runtime: &Runtime, lease: &Lease, run: &str, epoch: u64) {
    let other = Lease {
        run: run.into(),
        epoch,
        ..lease.clone()
    };
    runtime
        .left
        .lock()
        .expect("left runs")
        .insert(other.run.clone(), (other, Collector::default()));
}

/// R37 on the seeded task as it stands. A repeat of it is a replay.
async fn cancel_request(storage: &dyn Storage) -> cancel::Request {
    let row = storage
        .read(caller())
        .await
        .expect("read the task")
        .get(EntityKind::Task, TASK)
        .await
        .expect("read the task")
        .expect("seeded task");
    cancel::Request {
        task: TASK.into(),
        revision: row.revision,
        key: "synthetic-left-cancel".into(),
    }
}

async fn send_cancel(
    runtime: &Arc<Runtime>,
    transaction: Arc<cancel::Transaction>,
    request: cancel::Request,
) -> orch_core::store::Result<cancel::Outcome> {
    let gate = runtime
        .admit_transition()
        .await
        .expect("the runtime admits")
        .expect("nothing blocks R37");
    runtime.cancel_retained(gate, transaction, request).await
}

/// R37 on the seeded task. An interrupted one fails between its settlement and
/// its release.
async fn request_cancel(
    runtime: &Arc<Runtime>,
    authority: &Arc<Authority>,
    storage: &dyn Storage,
    clock: Arc<FixedClock>,
    interrupted: bool,
) -> orch_core::store::Result<cancel::Outcome> {
    let request = cancel_request(storage).await;
    let transaction = Arc::new(cancel::Transaction::new(authority.clone(), caller(), clock));
    transaction.interrupt.store(interrupted, Ordering::SeqCst);
    send_cancel(runtime, transaction, request).await
}

impl Dropped {
    async fn expire(&self) {
        let Backing::Sqlite(_, sqlite) = &self.backing else {
            panic!("the file store has no expiry writer");
        };
        self.clock.set_ms(self.lease.expires_at + 1);
        let writer = self
            .authority
            .open_expiry(sqlite.clone())
            .await
            .expect("open the expiry writer");
        assert!(
            self.runtime
                .expire(Arc::new(Mutex::new(writer)))
                .await
                .expect("run the expiry pass")
        );
    }

    async fn cancel(&self) {
        let outcome = within(
            "cancelling the left run returns",
            request_cancel(
                &self.runtime,
                &self.authority,
                self.storage.as_ref(),
                self.clock.clone(),
                false,
            ),
        )
        .await
        .expect("cancel the left run");
        assert_eq!(outcome, cancel::Outcome::Cancelled);
    }

    fn transaction(&self) -> Arc<cancel::Transaction> {
        Arc::new(cancel::Transaction::new(
            self.authority.clone(),
            caller(),
            self.clock.clone(),
        ))
    }

    async fn send(&self, request: cancel::Request) -> orch_core::store::Result<cancel::Outcome> {
        send_cancel(&self.runtime, self.transaction(), request).await
    }

    /// [`abandon_cancel`] on this run.
    async fn abandon(&self, request: cancel::Request) -> std::sync::mpsc::Sender<()> {
        abandon_cancel(&self.runtime, self.transaction(), request).await
    }

    /// R37 with `arm` run while its release is running.
    async fn send_faulted(
        &self,
        request: cancel::Request,
        arm: impl FnOnce(&CommitControl),
    ) -> orch_core::store::Result<cancel::Outcome> {
        let transaction = self.transaction();
        let (reached, admitted) = oneshot::channel();
        let (proceed, waiting) = std::sync::mpsc::channel();
        *transaction.admitted.lock().expect("admitted seam") = Some((reached, waiting));
        let control = async {
            admitted.await.expect("the release is running");
            arm(self.faults.as_ref().expect("a faulting store"));
            proceed.send(()).expect("the release waits");
        };
        tokio::join!(send_cancel(&self.runtime, transaction, request), control).0
    }

    async fn release_ended(&self) {
        release_ended(&self.runtime).await;
    }

    fn left_runs(&self) -> Vec<String> {
        self.runtime
            .left
            .lock()
            .expect("left runs")
            .keys()
            .cloned()
            .collect()
    }

    /// An entry that a later run of the same task would leave.
    fn leave_successor(&self) {
        self.leave_entry("successor", self.lease.epoch + 1);
    }

    fn leave_entry(&self, run: &str, epoch: u64) {
        leave_entry(&self.runtime, &self.lease, run, epoch);
    }

    fn forget_successor(&self) {
        let removed = self
            .runtime
            .left
            .lock()
            .expect("left runs")
            .remove("successor");
        assert!(removed.is_some(), "the successor's entry was lost");
    }

    async fn leases(&self) -> Vec<Lease> {
        self.storage
            .read(caller())
            .await
            .expect("read the store")
            .read_leases()
            .await
            .expect("read the leases")
    }

    /// Close everything that holds the store, then read the run from it anew.
    async fn reopened(self) -> Stored {
        assert!(
            self.runtime.left.lock().expect("left runs").is_empty(),
            "the ended lease left an entry behind"
        );
        // Bindings drop from last to first: the seal before its directory.
        let Dropped {
            _root,
            _scratch,
            _seal,
            runtime,
            authority,
            storage,
            lease,
            backing,
            ..
        } = self;
        runtime.shutdown().await;
        drop((runtime, authority, storage));
        match backing {
            Backing::Sqlite(data, sqlite) => {
                if let Ok(owner) = sqlite.custody_owner() {
                    assert!(
                        owner
                            .close(std::time::Instant::now() + Duration::from_secs(30))
                            .await
                    );
                }
                sqlite.close().await.expect("close fixture storage");
                drop(sqlite);
                read_sqlite(data, &lease.run).await
            }
            Backing::Files(data) => read_files(data, _root.path(), &lease.run).await,
        }
    }
}

async fn through_expiry(unresolved: Unresolved) {
    let backends: &[Backend] = match unresolved {
        Unresolved::Agent => &[
            Backend::Retained,
            Backend::Port,
            Backend::RetainedWithHandover,
        ],
        Unresolved::Criterion => &[Backend::Retained, Backend::Port],
    };
    for &backend in backends {
        let left = left_by_worker(backend, unresolved, 1).await;
        left.expire().await;
        let stored = left.reopened().await;
        assert_eq!(stored.status, RunStatus::Cancelled, "{backend:?}");
        assert_eq!(stored.leases, 0, "{backend:?}");
        assert_lines(&stored, 1, 1);
    }
}

#[tokio::test]
async fn e1_an_unresolved_agent_reap_keeps_its_line_through_expiry() {
    through_expiry(Unresolved::Agent).await;
}

#[tokio::test]
async fn e2_an_unresolved_criterion_reap_keeps_its_line_through_expiry() {
    through_expiry(Unresolved::Criterion).await;
}

#[tokio::test]
async fn e3_r37_after_the_join_stores_the_line() {
    for backend in [Backend::Retained, Backend::Port, Backend::Files] {
        for unresolved in [Unresolved::Agent, Unresolved::Criterion] {
            let left = left_by_worker(backend, unresolved, 1).await;
            left.cancel().await;
            let stored = left.reopened().await;
            assert_eq!(
                stored.status,
                RunStatus::Cancelled,
                "{backend:?} {unresolved:?}"
            );
            assert_eq!(stored.leases, 0, "{backend:?} {unresolved:?}");
            assert_lines(&stored, 1, 1);
        }
    }
}

/// Over the port, which keeps the newest 256 rows.
#[tokio::test]
async fn e4_the_newest_lines_are_stored_and_one_gap_names_the_rest() {
    for backend in [Backend::Port, Backend::Files] {
        let left = left_by_worker(backend, Unresolved::Agent, 300).await;
        if backend == Backend::Files {
            left.cancel().await;
        } else {
            left.expire().await;
        }
        let stored = left.reopened().await;
        assert_eq!(stored.leases, 0, "{backend:?}");
        assert_lines(&stored, 45, 300);
    }
}

/// Leave the seeded member's run as a joined worker does, with `lines` lines.
fn leave(f: &Fixture, lines: u64) {
    let mut collector = Collector::default();
    for number in 1..=lines {
        collector
            .push(RunEvent {
                timestamp: "2025-01-01T00:00:00.000Z".into(),
                event_type: RunEventType::AgentOutput,
                data: serde_json::json!(mark(number)),
            })
            .expect("number a synthetic line");
    }
    f.coordinator
        .left
        .lock()
        .expect("left runs")
        .insert("r1".into(), (f.binding.lease.clone(), collector));
}

/// [`leave`] for a run that a failed release left cut, with `counted` lines
/// behind the cut.
fn leave_counted(f: &Fixture, lines: u64, counted: u64) {
    leave(f, lines);
    let mut runs = f.coordinator.left.lock().expect("left runs");
    let collector = &mut runs.get_mut("r1").expect("the left run").1;
    let _cut = collector.cut();
    push(collector, lines + 1..=lines + counted);
}

fn left(f: &Fixture) -> usize {
    f.coordinator.left.lock().expect("left runs").len()
}

/// Put `wrap`'s storage between the seeded runtime and its store.
fn wrap_storage(f: &mut Fixture, wrap: impl FnOnce(Arc<dyn Storage>) -> Arc<dyn Storage>) {
    let runtime = Arc::get_mut(&mut f.coordinator).expect("an unshared runtime");
    let deps = Arc::get_mut(&mut runtime.deps).expect("unshared dependencies");
    deps.storage = wrap(deps.storage.clone());
}

async fn events(f: &Fixture, run: &str) -> Vec<SequencedEvent> {
    f.view()
        .await
        .read_events(run, 0, 512)
        .await
        .expect("read events")
}

async fn reopened(f: &Fixture) -> Stored {
    f.coordinator.shutdown().await;
    f.store.close().await.expect("close fixture storage");
    read_sqlite(f.data.clone(), "r1").await
}

#[tokio::test]
async fn e5_a_refused_settlement_keeps_the_lease_and_the_lines() {
    let mut f = Fixture::new(Identity::Matching).await;
    wrap_storage(&mut f, |inner| {
        Arc::new(RefusesOnce {
            inner,
            faults: Arc::new(StoreFaults {
                write: AtomicBool::new(true),
                read: AtomicBool::new(false),
            }),
        })
    });
    let before = f.run().await;
    leave(&f, 1);
    assert!(f.pass().await.expect("the member is skipped"));
    f.assert_retained(before).await;
    assert!(events(&f, "r1").await.is_empty());
    assert_eq!(left(&f), 1);

    // Past the due time that the first pass committed.
    f.clock.set_ms(f.at + 10_001);
    assert!(f.pass().await.expect("the next pass ends it"));
    assert_eq!(left(&f), 0);
    let stored = reopened(&f).await;
    assert_eq!(stored.leases, 0);
    assert_lines(&stored, 1, 1);
}

/// Changes the Run right after the next fenced read, which `decide` compares
/// with what it finds.
struct RevisesAfterRead {
    inner: Arc<dyn Storage>,
    armed: AtomicBool,
}

#[async_trait::async_trait]
impl Storage for RevisesAfterRead {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }
    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        self.inner.write(caller.clone(), lane, work).await?;
        if self.armed.swap(false, Ordering::AcqRel) {
            self.inner
                .transaction(caller, Lane::Entities, |unit| {
                    let row = unit.get(EntityKind::Run, "r1")?.expect("seeded Run");
                    let Entity::Run(mut run) = row.entity else {
                        return Err(StoreError::Unrepresentable);
                    };
                    run.error = Some("synthetic newer revision".into());
                    unit.update(Entity::Run(run), row.revision)?;
                    Ok(())
                })
                .await?;
        }
        Ok(())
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

#[tokio::test]
async fn e6_a_declined_judgment_after_the_settlement_writes_no_second_gap() {
    let mut f = Fixture::new(Identity::Matching).await;
    wrap_storage(&mut f, |inner| {
        Arc::new(RevisesAfterRead {
            inner,
            armed: AtomicBool::new(true),
        })
    });
    leave(&f, 300);
    f.member().await.expect("the judgment declines");
    assert_eq!(
        f.view().await.read_lease("t1").await.unwrap(),
        Some(f.binding.lease.clone())
    );
    assert_eq!(events(&f, "r1").await.len(), 256);
    assert_eq!(left(&f), 1);

    f.member().await.expect("the next pass ends it");
    assert_eq!(left(&f), 0);
    let stored = reopened(&f).await;
    assert_eq!(stored.leases, 0);
    assert_lines(&stored, 45, 300);
}

/// The old entry is retired here by a nomination captured before the
/// replacement. A roster read afterwards names only the successor.
#[tokio::test]
async fn e7_a_replaced_lease_gets_none_of_the_earlier_lines() {
    let f = Fixture::new(Identity::Matching).await;
    leave(&f, 1);
    let old = f.binding.lease.clone();
    let ended = old.clone();
    let new = f
        .store
        .transaction(caller(), Lane::Entities, move |unit| {
            unit.release_lease(&ended.task, &ended.lineage, ended.epoch)?;
            let ClaimOutcome::Granted(lease) = unit.claim_lease(
                &NewLease {
                    task: ended.task.clone(),
                    agent: ended.agent.clone(),
                    run: "r2".into(),
                },
                ended.expires_at,
            )?
            else {
                panic!("the replacement claim was refused");
            };
            let mut run = orch_core::test_support::make_run();
            run.id = "r2".into();
            run.task_id = ended.task;
            run.agent_id = ended.agent;
            unit.create(Entity::Run(Box::new(run)))?;
            Ok(lease)
        })
        .await
        .expect("replace the lease");

    assert!(f.pass().await.expect("a fresh roster"));
    assert!(events(&f, "r2").await.is_empty());
    assert_eq!(left(&f), 1, "a fresh roster cannot name the old lease");

    let mut writer = f.writer.lock().await;
    f.coordinator
        .expire_member(&mut writer, new)
        .await
        .expect("the newer member has no left run");
    assert!(events(&f, "r2").await.is_empty());
    assert_eq!(left(&f), 1);

    f.coordinator
        .expire_member(&mut writer, old)
        .await
        .expect("the gone lease is skipped");
    drop(writer);
    assert_eq!(left(&f), 0);
    assert!(events(&f, "r1").await.is_empty());
    assert!(events(&f, "r2").await.is_empty());
    for run in ["r1", "r2"] {
        assert!(
            f.view()
                .await
                .read_event_gaps(run)
                .await
                .unwrap()
                .is_empty()
        );
    }
}

#[tokio::test]
async fn e8_a_member_with_nothing_left_expires_without_a_gap() {
    let f = Fixture::new(Identity::Matching).await;
    f.member().await.expect("judge the ordinary member");
    f.assert_ended("r1", "t1").await;
    let stored = reopened(&f).await;
    assert!(stored.events.is_empty());
    assert!(stored.gaps.is_empty());
}

/// Raises the pass's stop once the settlement is committed.
struct StopsAfterSettlement {
    inner: Arc<dyn Storage>,
    fence: Arc<Fence>,
}

#[async_trait::async_trait]
impl Storage for StopsAfterSettlement {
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
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await?;
        self.fence.close();
        Ok(())
    }
}

#[tokio::test]
async fn e9_a_stop_between_settlement_and_release_leaves_an_owned_run_with_its_line() {
    let mut f = Fixture::new(Identity::Matching).await;
    let fence = Arc::new(Fence::default());
    let stop = fence.clone();
    wrap_storage(&mut f, |inner| {
        Arc::new(StopsAfterSettlement { inner, fence: stop })
    });
    leave_counted(&f, 1, 3);
    let stopped = f
        .coordinator
        .expire_member_fenced(&mut *f.writer.lock().await, f.binding.lease.clone(), &fence)
        .await;
    assert!(matches!(stopped, Err(Error::Unchecked)));
    let stored = reopened(&f).await;
    assert_eq!(stored.status, RunStatus::Running);
    assert_eq!(stored.leases, 1);
    // The stop arrived after the rows' write; the settlement still finished.
    assert_eq!(numbers(&stored), (vec![1], vec![(1, 3)]));
}

/// A finish that took the collector records what became of its lines, so
/// nothing else may write them.
#[tokio::test]
async fn only_an_unsubmitted_failed_run_is_left_behind() {
    let f = Fixture::new(Identity::Matching).await;
    // A released run keeps nothing: its line has no lease left to be under.
    for (failed, submitted, released, left_behind) in [
        (false, false, false, 0),
        (true, true, false, 0),
        (true, false, true, 0),
        (true, false, false, 1),
    ] {
        let control = Arc::new(Control::with_reap_counter(Arc::default()));
        let mut collector = Collector::default();
        collector
            .push(RunEvent {
                timestamp: "2025-01-01T00:00:00.000Z".into(),
                event_type: RunEventType::AgentOutput,
                data: serde_json::json!(mark(1)),
            })
            .expect("number a synthetic line");
        if released {
            collector.cut().release();
        }
        control.retain(f.binding.lease.clone(), collector);
        control.finish_submitted.store(submitted, Ordering::Release);
        f.coordinator
            .cancels
            .lock()
            .expect("control registry")
            .insert("t1".into(), control);
        f.coordinator.unregister("t1", failed);
        assert!(
            f.coordinator
                .cancels
                .lock()
                .expect("control registry")
                .is_empty()
        );
        assert_eq!(
            left(&f),
            left_behind,
            "failed {failed} submitted {submitted} released {released}"
        );
    }
}

#[tokio::test]
async fn e9_a_stopped_pass_submits_no_settlement() {
    let f = Fixture::new(Identity::Matching).await;
    leave_counted(&f, 1, 3);
    let fence = Fence::default();
    fence.close();
    let stopped = f
        .coordinator
        .expire_member_fenced(&mut *f.writer.lock().await, f.binding.lease.clone(), &fence)
        .await;
    assert!(matches!(stopped, Err(Error::Unchecked)));
    assert_eq!(left(&f), 1);
    let stored = reopened(&f).await;
    assert_eq!(stored.leases, 1);
    assert_eq!(numbers(&stored), (vec![], vec![]));
}

/// After R37 fails, the surviving lease resumes numbering on every backend. One
/// that stopped before its release leaves every later line a row, for expiry or
/// the next R37. One that rolled back inside its release leaves one gap over the
/// lines counted behind its cut, and the retry stores what was printed since.
#[tokio::test]
async fn e10_lines_after_a_failed_cancel_are_all_named() {
    for (backend, join) in [
        (Backend::Retained, Join::Alone),
        (Backend::Port, Join::Alone),
        (Backend::Files, Join::Alone),
        (Backend::Retained, Join::AfterRollback),
        (Backend::Port, Join::AfterRollback),
        (Backend::Files, Join::AfterRollback),
    ] {
        let left = left_after(backend, Unresolved::Agent, 1, 3, false, join).await;
        match (join, backend) {
            (Join::Alone, Backend::Files) => left.cancel().await,
            (Join::Alone, _) => left.expire().await,
            _ => {}
        }
        let stored = left.reopened().await;
        assert_eq!(stored.status, RunStatus::Cancelled, "{backend:?} {join:?}");
        assert_eq!(stored.leases, 0, "{backend:?} {join:?}");
        if join == Join::Alone {
            assert_lines(&stored, 1, 4);
            continue;
        }
        // Each number from 1 to 6 once: a row, or inside the one gap.
        assert_eq!(
            numbers(&stored),
            (vec![1, 4, 5, 6], vec![(1, 2)]),
            "{backend:?}"
        );
        for (row, line) in stored.events.iter().zip(1..) {
            assert!(
                row.event.data.to_string().contains(&mark(line)),
                "{backend:?}: row {} holds other bytes",
                row.seq
            );
        }
    }
}

/// One daemon-owned write that does not go as it should.
#[derive(Clone, Copy, Debug)]
enum Fault {
    /// Committed, and the caller does not hear so.
    LostReply,
    /// Answered as stale, with nothing written and the lease untouched.
    Stale,
}

struct Faulty {
    inner: Arc<dyn Storage>,
    /// The fault, and how many writes go through before it.
    armed: StdMutex<Option<(usize, Fault)>>,
    read_fault: AtomicBool,
    held_read: HoldSlot,
    reads: AtomicUsize,
    writes: AtomicUsize,
}

impl Faulty {
    fn new(inner: Arc<dyn Storage>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            armed: StdMutex::default(),
            read_fault: AtomicBool::new(false),
            held_read: StdMutex::default(),
            reads: AtomicUsize::new(0),
            writes: AtomicUsize::new(0),
        })
    }

    fn arm(&self, after: usize, fault: Fault) {
        *self.armed.lock().expect("armed fault") = Some((after, fault));
    }

    fn hold_read(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        arm(&self.held_read, "inventory")
    }
}

#[async_trait::async_trait]
impl Storage for Faulty {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if self.read_fault.swap(false, Ordering::SeqCst) {
            return Err(StoreError::Backend(orch_core::Error::other(
                "synthetic read refusal",
            )));
        }
        stop_at(&self.held_read, "inventory").await;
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
        self.writes.fetch_add(1, Ordering::SeqCst);
        let fault = {
            let mut armed = self.armed.lock().expect("armed fault");
            match armed.take() {
                Some((0, fault)) => Some(fault),
                Some((after, fault)) => {
                    *armed = Some((after - 1, fault));
                    None
                }
                None => None,
            }
        };
        if matches!(fault, Some(Fault::Stale)) {
            return Err(StoreError::StaleEpoch);
        }
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await?;
        match fault {
            Some(_) => Err(StoreError::Backend(orch_core::Error::other(
                "synthetic lost reply",
            ))),
            None => Ok(()),
        }
    }
}

/// The two stores, for what a settlement does without a worker or a pass.
const STORES: [Backend; 2] = [Backend::Port, Backend::Files];

/// A claimed run `r1`. The directory goes last.
struct Claimed {
    storage: Arc<Faulty>,
    record: FinishRecord,
    lease: Lease,
    backing: Backing,
    _root: tempfile::TempDir,
}

async fn claimed(backend: Backend) -> Claimed {
    let root = tempfile::tempdir().expect("a fixture directory");
    orch_core::test_support::assert_hermetic(root.path());
    let (backing, inner): (Backing, Arc<dyn Storage>) = match backend {
        Backend::Files => {
            let data = recovery_fixture::data(&root.path().join("data"));
            let files = file_store(&data).await;
            (Backing::Files(data), files)
        }
        Backend::Retained | Backend::RetainedWithHandover | Backend::Port => {
            let (data, sqlite) = open(root.path(), Arc::new(FixedClock::at(100)));
            (Backing::Sqlite(data, sqlite.clone()), sqlite)
        }
    };
    let record = disposal_record_for(inner.as_ref(), &caller().project, "r1", "t1", AGENT).await;
    let lease = inner
        .read(caller())
        .await
        .expect("read the claim")
        .read_lease("t1")
        .await
        .expect("read the lease")
        .expect("a claimed lease");
    Claimed {
        storage: Faulty::new(inner),
        record,
        lease,
        backing,
        _root: root,
    }
}

impl Claimed {
    async fn settle(&self, collector: &Collector) -> orch_core::store::Result<()> {
        collector
            .settle(self.storage.clone(), &caller(), &self.lease)
            .await
    }

    async fn reopened(self) -> Stored {
        let Claimed {
            storage,
            backing,
            _root,
            ..
        } = self;
        drop(storage);
        match backing {
            Backing::Sqlite(data, sqlite) => {
                sqlite.close().await.expect("close fixture storage");
                drop(sqlite);
                read_sqlite(data, "r1").await
            }
            Backing::Files(data) => read_files(data, _root.path(), "r1").await,
        }
    }
}

fn push(collector: &mut Collector, lines: std::ops::RangeInclusive<u64>) {
    for number in lines {
        collector
            .push(RunEvent {
                timestamp: "2025-01-01T00:00:00.000Z".into(),
                event_type: RunEventType::AgentOutput,
                data: serde_json::json!(mark(number)),
            })
            .expect("keep a synthetic line");
    }
}

/// The stored rows' numbers, and the gaps as `(after_seq, dropped)`.
fn numbers(stored: &Stored) -> (Vec<u64>, Vec<(u64, u64)>) {
    (
        stored.events.iter().map(|row| row.seq).collect(),
        stored
            .gaps
            .iter()
            .map(|gap| (gap.after_seq, gap.dropped))
            .collect(),
    )
}

mod claim_retry;
mod finish_gaps;

async fn retry_sampled_cancel(fault: CommitFault, expected: cancel::Outcome) {
    let root = tempfile::tempdir().expect("a fixture directory");
    let data = recovery_fixture::data(&root.path().join("data"));
    let (sqlite, controls) = recovery_fixture::sqlite(&data);
    let authority = Arc::new(
        Authority::begin(sqlite.clone(), caller())
            .await
            .expect("begin restart authority"),
    );
    let storage = authority.storage(&caller()).expect("fenced storage");
    disposal_record_for(storage.as_ref(), &caller().project, "r1", "t1", AGENT).await;
    // Give R37 the facts of a running process through storage. No child is
    // started and its eventual stop intent is never executed.
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            let row = unit.get(EntityKind::Run, "r1")?.expect("seeded run");
            let Entity::Run(mut run) = row.entity else {
                panic!("expected run");
            };
            run.pid = Some(1234);
            run.process_start = Some("synthetic-start".into());
            unit.update(Entity::Run(run), row.revision)?;
            Ok(())
        })
        .await
        .expect("record synthetic PID");
    let view = storage.read(caller()).await.expect("read the claim");
    let lease = view
        .read_lease("t1")
        .await
        .expect("read the lease")
        .expect("standing lease");
    let request = cancel::Request {
        task: lease.task.clone(),
        revision: view
            .get(EntityKind::Task, &lease.task)
            .await
            .expect("read the task")
            .expect("seeded task")
            .revision,
        key: "synthetic-sampled-cancel".into(),
    };
    drop(view);
    let transaction = cancel::Transaction::new(authority, caller(), Arc::new(FixedClock::at(100)));
    let (readback_started, mut readback) = tokio::sync::oneshot::channel();
    *transaction.readback_started.lock().expect("readback hook") = Some(readback_started);
    let mut collector = Collector::default();
    push(&mut collector, 1..=1);
    let release_fault = controls.clone();
    collector.on_sample(Box::new(move |collector, sampled| {
        if sampled {
            release_fault.arm(fault).expect("arm the release commit");
            release_fault.expire_next_after_begin();
        } else {
            push(&mut collector.share(), 2..=3);
        }
        Ok(())
    }));

    let first = within(
        "the unknown release and refused readback",
        transaction.apply_retained(request.clone(), Some((lease.clone(), collector.share()))),
    )
    .await;
    assert!(first.is_err(), "release must answer unknown: {first:?}");
    readback
        .try_recv()
        .expect("release tried the lease readback");
    assert!(!controls.expiry_pending(), "lease readback was not refused");
    assert!(collector.pending_cut().is_some(), "sample still in custody");

    let before_retry = read_run(storage.as_ref(), "r1").await;
    let expected_before_retry = match expected {
        cancel::Outcome::Replay => (RunStatus::Cancelled, 0, vec![(1, 2)]),
        cancel::Outcome::Cancelled => (RunStatus::Running, 1, vec![]),
        ref other => panic!("unexpected retry outcome: {other:?}"),
    };
    assert_eq!(
        (
            before_retry.status,
            before_retry.leases,
            numbers(&before_retry).1
        ),
        expected_before_retry
    );
    assert_rows(&before_retry, 1, 1);

    let retry = within(
        "retry the same cancellation",
        transaction.apply_retained(request, Some((lease, collector.share()))),
    )
    .await
    .expect("retry resolves the release");
    assert_eq!(retry, expected);
    assert!(
        collector.released(),
        "resolved release retires the collector"
    );

    drop(transaction);
    drop(storage);
    within(
        "close SQLite before reading durable coverage",
        sqlite.close(),
    )
    .await
    .expect("close the original store");
    drop(sqlite);
    let stored = within("reopen the cancelled run", read_sqlite(data, "r1")).await;
    assert_eq!((stored.status, stored.leases), (RunStatus::Cancelled, 0));
    assert_eq!(stored.events, before_retry.events);
    assert_eq!(numbers(&stored), (vec![1], vec![(1, 2)]));
}

#[tokio::test]
async fn t16_unknown_sampled_cancel_replays_a_committed_gap_once() {
    retry_sampled_cancel(CommitFault::CommittedUnknown, cancel::Outcome::Replay).await;
}

#[tokio::test]
async fn t16_unknown_sampled_cancel_restores_a_rolled_back_gap_once() {
    retry_sampled_cancel(CommitFault::RolledBackUnknown, cancel::Outcome::Cancelled).await;
}

#[tokio::test]
async fn e10_counted_lines_get_a_gap_whether_or_not_a_row_waits() {
    for backend in STORES {
        let claim = claimed(backend).await;
        let mut collector = Collector::default();
        push(&mut collector, 1..=1);
        let _cut = collector.cut();
        push(&mut collector, 2..=4);
        claim.settle(&collector).await.expect("settle");
        assert!(!collector.unsettled(), "{backend:?}");
        assert_eq!(collector.last_sequence(), 4, "{backend:?}");
        assert_eq!(numbers(&claim.reopened().await), (vec![1], vec![(1, 3)]));

        let claim = claimed(backend).await;
        let mut collector = Collector::default();
        push(&mut collector, 1..=1);
        let _cut = collector.cut();
        claim.settle(&collector).await.expect("settle the row");
        push(&mut collector, 2..=3);
        claim.settle(&collector).await.expect("settle the count");
        assert!(!collector.unsettled(), "{backend:?}");
        assert_eq!(numbers(&claim.reopened().await), (vec![1], vec![(1, 2)]));
    }
}

#[tokio::test]
async fn e8_a_cut_run_with_no_line_writes_nothing() {
    for backend in STORES {
        let claim = claimed(backend).await;
        let collector = Collector::default();
        let _cut = collector.cut();
        claim.settle(&collector).await.expect("nothing to settle");
        assert_eq!(numbers(&claim.reopened().await), (vec![], vec![]));
    }
}

#[tokio::test]
async fn e5_a_lost_reply_repeats_the_same_interval() {
    for backend in STORES {
        let claim = claimed(backend).await;
        let mut collector = Collector::default();
        push(&mut collector, 1..=1);
        let _cut = collector.cut();
        push(&mut collector, 2..=4);
        // The rows' write goes through; the gap's is committed and not heard.
        claim.storage.arm(1, Fault::LostReply);
        let error = claim.settle(&collector).await.expect_err("an unheard gap");
        assert!(!matches!(error, StoreError::StaleEpoch), "{backend:?}");
        assert!(collector.unsettled(), "{backend:?}");
        // Counted after the offer: the next interval, not a longer one.
        push(&mut collector, 5..=6);
        claim.settle(&collector).await.expect("the retry");
        assert!(!collector.unsettled(), "{backend:?}");
        assert_eq!(
            numbers(&claim.reopened().await),
            (vec![1], vec![(1, 3), (4, 2)]),
            "{backend:?}"
        );
    }
}

/// Over the port a given-up cut numbers on, past an interval that storage may
/// already hold.
#[tokio::test]
async fn e5_an_offered_interval_keeps_its_bounds_after_the_cut_is_given_up() {
    for backend in STORES {
        let claim = claimed(backend).await;
        let mut collector = Collector::default();
        push(&mut collector, 1..=1);
        let cut = collector.cut();
        push(&mut collector, 2..=4);
        claim.storage.arm(1, Fault::LostReply);
        claim.settle(&collector).await.expect_err("an unheard gap");
        push(&mut collector, 5..=6);
        cut.give_up();
        push(&mut collector, 7..=7);
        claim.settle(&collector).await.expect("the retry");
        assert!(!collector.unsettled(), "{backend:?}");
        assert_eq!(
            numbers(&claim.reopened().await),
            (vec![1, 7], vec![(1, 3), (4, 2)]),
            "{backend:?}"
        );
    }
}

#[tokio::test]
async fn e5_a_finish_after_an_unheard_gap_names_the_same_interval() {
    for backend in STORES {
        let claim = claimed(backend).await;
        let mut collector = Collector::default();
        push(&mut collector, 1..=1);
        let _cut = collector.cut();
        push(&mut collector, 2..=4);
        claim.storage.arm(1, Fault::LostReply);
        claim.settle(&collector).await.expect_err("an unheard gap");
        push(&mut collector, 5..=6);

        let mut captured = claim.record.clone();
        collector.capture_loss(&mut captured);
        assert_eq!(captured.event_gaps, [(1, 3), (4, 2)], "{backend:?}");

        let mut record = claim.record.clone();
        assert!(
            collector
                .drain(claim.storage.as_ref(), caller(), &mut record)
                .await
        );
        assert_eq!(record.last_event_number, Some(6), "{backend:?}");
        assert_eq!(record.event_gaps, [(1, 3), (4, 2)], "{backend:?}");
        // What the finish unit records next must agree with what is stored.
        let (run, gaps) = (record.run.clone(), record.event_gaps.clone());
        claim
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                for (after, dropped) in gaps {
                    unit.record_event_gap(&run, after, dropped)?;
                }
                Ok(())
            })
            .await
            .expect("no gap has a second count");
        assert_eq!(
            numbers(&claim.reopened().await),
            (vec![1], vec![(1, 3), (4, 2)])
        );
    }
}

#[tokio::test]
async fn e7_only_a_lease_read_as_gone_answers_stale() {
    for backend in STORES {
        // Renewed: the same lease still.
        let claim = claimed(backend).await;
        let held = claim.lease.clone();
        claim
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                unit.renew_lease(&held.task, &held.lineage, held.epoch, 5_000)
            })
            .await
            .expect("renew the lease");
        let mut collector = Collector::default();
        push(&mut collector, 1..=1);
        let _cut = collector.cut();
        push(&mut collector, 2..=4);
        claim.settle(&collector).await.expect("the same lease");
        claim.settle(&collector).await.expect("nothing is left");
        assert_eq!(numbers(&claim.reopened().await), (vec![1], vec![(1, 3)]));

        // Replaced: gone.
        let claim = claimed(backend).await;
        let held = claim.lease.clone();
        claim
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                unit.release_lease(&held.task, &held.lineage, held.epoch)?;
                unit.claim_lease(
                    &NewLease {
                        task: held.task,
                        agent: held.agent,
                        run: "r2".into(),
                    },
                    200,
                )
            })
            .await
            .expect("replace the lease");
        let mut collector = Collector::default();
        push(&mut collector, 1..=1);
        let _cut = collector.cut();
        assert!(matches!(
            claim.settle(&collector).await,
            Err(StoreError::StaleEpoch)
        ));
        assert_eq!(numbers(&claim.reopened().await), (vec![], vec![]));

        // A stale answer with the lease standing is not proof.
        let claim = claimed(backend).await;
        let mut collector = Collector::default();
        push(&mut collector, 1..=1);
        let _cut = collector.cut();
        claim.storage.arm(0, Fault::Stale);
        let error = claim.settle(&collector).await.expect_err("a stale answer");
        assert!(!matches!(error, StoreError::StaleEpoch), "{backend:?}");
        assert!(collector.unsettled(), "{backend:?}");
        let stored = claim.reopened().await;
        assert_eq!(stored.leases, 1, "{backend:?}");
        assert_eq!(numbers(&stored), (vec![], vec![]));
    }
}

/// Neither a stale answer under a standing lease nor an unheard gap ends the
/// entry or the lease: the next pass does.
#[tokio::test]
async fn e7_expiry_keeps_the_entry_until_the_settlement_is_confirmed() {
    for (after, fault) in [(0, Fault::Stale), (1, Fault::LostReply)] {
        let mut f = Fixture::new(Identity::Matching).await;
        wrap_storage(&mut f, |inner| {
            let storage = Faulty::new(inner);
            storage.arm(after, fault);
            storage
        });
        let before = f.run().await;
        leave_counted(&f, 1, 3);
        f.member().await.expect("the member is skipped");
        f.assert_retained(before).await;
        assert_eq!(left(&f), 1, "{fault:?}");

        f.member().await.expect("the next pass ends it");
        assert_eq!(left(&f), 0, "{fault:?}");
        let stored = reopened(&f).await;
        assert_eq!(stored.leases, 0, "{fault:?}");
        assert_eq!(numbers(&stored), (vec![1], vec![(1, 3)]), "{fault:?}");
    }
}

/// The release owns its cleanup: the entry of the lease it ended is gone before
/// its holds drop, with nobody waiting for the answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abandoned_cancel_retires_the_left_run_before_its_holds_drop() {
    for backend in [Backend::Retained, Backend::Port, Backend::Files] {
        let left = left_by_worker(backend, Unresolved::Agent, 1).await;
        let request = cancel_request(left.storage.as_ref()).await;
        let proceed = left.abandon(request.clone()).await;
        left.leave_successor();

        // Hold the inventory, so that the release waits in its retirement.
        let runtime = left.runtime.clone();
        let (holding, held) = std::sync::mpsc::channel();
        let (let_go, wait) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            let _inventory = runtime.left.lock().expect("left runs");
            holding.send(()).expect("the test waits");
            let _ = wait.recv_timeout(Duration::from_secs(20));
        });
        held.recv().expect("the inventory is held");
        proceed.send(()).expect("the release waits");
        within("the release is stored", async {
            while !left.leases().await.is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            left.runtime.continuations.releases.try_write().is_err(),
            "{backend:?}: the shutdown hold dropped before the retirement"
        );
        assert!(
            left.runtime.serial.try_lock().is_err(),
            "{backend:?}: the gate opened before the retirement"
        );
        drop(let_go);
        holder.join().expect("the holder ends");
        left.release_ended().await;
        assert_eq!(left.left_runs(), ["successor"], "{backend:?}");

        assert_eq!(
            left.send(request).await.expect("the repeat"),
            cancel::Outcome::Replay,
            "{backend:?}"
        );
        left.forget_successor();
        let stored = left.reopened().await;
        assert_eq!(stored.status, RunStatus::Cancelled, "{backend:?}");
        assert_eq!(stored.leases, 0, "{backend:?}");
        assert_lines(&stored, 1, 1);
    }
}

/// The worker is joined while R37 releases its run, and has decided to keep it
/// before the release is confirmed. No entry of the ended lease stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_join_held_across_the_release_leaves_no_entry_on_sqlite() {
    for backend in [Backend::Retained, Backend::Port] {
        let left = left_after(backend, Unresolved::Agent, 1, 1, false, Join::DuringRelease).await;
        let stored = left.reopened().await;
        assert_eq!(stored.status, RunStatus::Cancelled, "{backend:?}");
        assert_eq!(stored.leases, 0, "{backend:?}");
        assert_release_sample(&stored);
    }
}

/// The same over the native file store.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_join_held_across_the_release_leaves_no_entry_on_native_files() {
    let left = left_after(
        Backend::Files,
        Unresolved::Agent,
        1,
        1,
        false,
        Join::DuringRelease,
    )
    .await;
    let stored = left.reopened().await;
    assert_eq!(stored.status, RunStatus::Cancelled);
    assert_eq!(stored.leases, 0);
    assert_release_sample(&stored);
}

fn assert_release_sample(stored: &Stored) {
    assert_rows(stored, 1, 1);
    // Line 2 arrives after settlement and before the release samples the cut.
    assert_eq!(
        stored.gaps,
        [EventGap {
            after_seq: 1,
            dropped: 1,
        }]
    );
}

/// The release committed and its answer was lost: the readback that proves the
/// lease gone retires the entry. The native file store answers every commit it
/// publishes, so this is SQLite only.
#[tokio::test]
async fn a_cancel_whose_reply_is_lost_retires_the_left_run() {
    for backend in [Backend::Retained, Backend::Port] {
        let left = left_after(backend, Unresolved::Agent, 1, 0, true, Join::Alone).await;
        let request = cancel_request(left.storage.as_ref()).await;
        let answer = left
            .send_faulted(request.clone(), |faults| {
                faults.arm(CommitFault::CommittedUnknown).expect("arm");
            })
            .await;
        assert!(answer.is_err(), "{backend:?}: {answer:?}");
        assert!(left.leases().await.is_empty(), "{backend:?}");
        assert!(left.left_runs().is_empty(), "{backend:?}");

        assert_eq!(
            left.send(request).await.expect("the repeat"),
            cancel::Outcome::Replay,
            "{backend:?}"
        );
        let stored = left.reopened().await;
        assert_eq!(stored.status, RunStatus::Cancelled, "{backend:?}");
        assert_eq!(stored.leases, 0, "{backend:?}");
        assert_lines(&stored, 1, 1);
    }
}

/// An answer that proves nothing keeps the entry: the release rolled back, or
/// it committed and the readback did not answer.
#[tokio::test]
async fn a_cancel_keeps_the_left_run_while_its_lease_may_stand() {
    for backend in [Backend::Retained, Backend::Port] {
        let left = left_after(backend, Unresolved::Agent, 1, 0, true, Join::Alone).await;
        let request = cancel_request(left.storage.as_ref()).await;
        let answer = left
            .send_faulted(request.clone(), |faults| {
                faults.arm(CommitFault::RolledBackUnknown).expect("arm");
            })
            .await;
        assert!(answer.is_err(), "{backend:?}: {answer:?}");
        assert_eq!(
            left.leases().await,
            std::slice::from_ref(&left.lease),
            "{backend:?}"
        );
        assert_eq!(
            left.left_runs(),
            std::slice::from_ref(&left.lease.run),
            "{backend:?}"
        );
        assert_eq!(
            left.send(request).await.expect("the retry"),
            cancel::Outcome::Cancelled,
            "{backend:?}"
        );
        assert!(left.left_runs().is_empty(), "{backend:?}");
        let stored = left.reopened().await;
        assert_eq!(stored.leases, 0, "{backend:?}");
        assert_lines(&stored, 1, 1);

        let left = left_after(backend, Unresolved::Agent, 1, 0, true, Join::Alone).await;
        let request = cancel_request(left.storage.as_ref()).await;
        let answer = left
            .send_faulted(request.clone(), |faults| {
                faults.arm(CommitFault::CommittedUnknown).expect("arm");
                faults.expire_next_after_begin();
            })
            .await;
        assert!(answer.is_err(), "{backend:?}: {answer:?}");
        assert!(
            !left.faults.as_ref().expect("faults").expiry_pending(),
            "{backend:?}: the readback was not refused"
        );
        assert_eq!(
            left.left_runs(),
            std::slice::from_ref(&left.lease.run),
            "{backend:?}"
        );
        assert_eq!(
            left.send(request).await.expect("the repeat"),
            cancel::Outcome::Replay,
            "{backend:?}"
        );
        // Kept until a restart: nothing later proves this lease gone.
        left.runtime.left.lock().expect("left runs").clear();
        let stored = left.reopened().await;
        assert_eq!(stored.status, RunStatus::Cancelled, "{backend:?}");
        assert_lines(&stored, 1, 1);
    }

    // The native file store: a release that stops before its commit.
    let left = left_by_worker(Backend::Files, Unresolved::Agent, 1).await;
    request_cancel(
        &left.runtime,
        &left.authority,
        left.storage.as_ref(),
        left.clock.clone(),
        true,
    )
    .await
    .expect_err("R37 stops before its release");
    assert_eq!(left.leases().await, std::slice::from_ref(&left.lease));
    assert_eq!(left.left_runs(), std::slice::from_ref(&left.lease.run));
    left.cancel().await;
    let stored = left.reopened().await;
    assert_eq!(stored.leases, 0);
    assert_lines(&stored, 1, 1);
}

/// A successor claims the task between the release and its readback. The old
/// lease is proven replaced, and only its entry goes.
#[tokio::test]
async fn a_lost_reply_over_a_replaced_lease_retires_only_the_old_run() {
    for backend in [Backend::Retained, Backend::Port] {
        let left = left_after(backend, Unresolved::Agent, 1, 0, true, Join::Alone).await;
        let request = cancel_request(left.storage.as_ref()).await;
        let next = NewLease {
            task: TASK.into(),
            agent: AGENT.into(),
            run: "successor".into(),
        };
        let expires = left.lease.expires_at;
        let mut claim = left
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                unit.claim_lease(&next, expires)
            });
        let answer = left
            .send_faulted(request, |faults| {
                // Queued behind the running release, so ahead of its readback.
                assert!((&mut claim).now_or_never().is_none());
                faults.arm(CommitFault::CommittedUnknown).expect("arm");
                left.leave_successor();
            })
            .await;
        assert!(answer.is_err(), "{backend:?}: {answer:?}");
        let ClaimOutcome::Granted(successor) = claim.await.expect("the successor claims") else {
            panic!("{backend:?}: the successor was refused");
        };
        assert_eq!(left.leases().await, [successor], "{backend:?}");
        assert_eq!(left.left_runs(), ["successor"], "{backend:?}");

        left.forget_successor();
        let stored = left.reopened().await;
        assert_eq!(stored.status, RunStatus::Cancelled, "{backend:?}");
        assert_eq!(stored.leases, 1, "{backend:?}");
        assert_lines(&stored, 1, 1);
    }
}

/// The lease ended elsewhere, so R37 cuts nothing and its confirmed answer is
/// the only proof that the entry is stale.
#[tokio::test]
async fn an_abandoned_cancel_of_an_unleased_task_retires_its_stale_run() {
    for backend in [Backend::Retained, Backend::Port, Backend::Files] {
        let left = left_by_worker(backend, Unresolved::Agent, 1).await;
        let lease = left.lease.clone();
        left.storage
            .transaction(caller(), Lane::Entities, move |unit| {
                unit.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
                let row = unit.get(EntityKind::Task, TASK)?.expect("seeded task");
                let Entity::Task(mut task) = row.entity else {
                    panic!("a task");
                };
                task.status = TaskStatus::Todo;
                unit.update(Entity::Task(task), row.revision)?;
                Ok(())
            })
            .await
            .expect("end the lease elsewhere");
        let request = cancel_request(left.storage.as_ref()).await;
        let proceed = left.abandon(request).await;
        assert_eq!(
            left.left_runs(),
            std::slice::from_ref(&left.lease.run),
            "{backend:?}"
        );
        proceed.send(()).expect("the release waits");
        left.release_ended().await;
        assert!(left.left_runs().is_empty(), "{backend:?}");
        let stored = left.reopened().await;
        assert_eq!(stored.leases, 0, "{backend:?}");
        assert!(stored.events.is_empty(), "{backend:?}");
    }
}

/// A stale entry of an earlier run of the task sorts before the current one.
/// R37 still nominates the newest, so the lines behind the standing lease are
/// stored.
#[tokio::test]
async fn a_cancel_passes_over_the_stale_entry_of_an_earlier_run() {
    for backend in [Backend::Retained, Backend::Port, Backend::Files] {
        let left = left_by_worker(backend, Unresolved::Agent, 1).await;
        left.leave_entry("earlier", left.lease.epoch - 1);
        assert_eq!(left.left_runs()[0], "earlier", "{backend:?}");

        left.cancel().await;
        assert_eq!(left.left_runs(), ["earlier"], "{backend:?}");
        // Only the current run was nominated: the stale entry is as it was.
        left.runtime.left.lock().expect("left runs").clear();
        let stored = left.reopened().await;
        assert_eq!(stored.status, RunStatus::Cancelled, "{backend:?}");
        assert_eq!(stored.leases, 0, "{backend:?}");
        assert_lines(&stored, 1, 1);
    }
}
