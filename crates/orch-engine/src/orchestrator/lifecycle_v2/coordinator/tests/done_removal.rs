//! E511: the successful Done finish's `workspace.remove` across a real process
//! exit, on the File and SQLite stores.
//!
//! Each boundary test runs itself again as a child. The child drives one real
//! worktree task to Done and ends with `process::exit` at one boundary, with no
//! shutdown. The parent then reads what is left with no runtime over it, starts
//! a new runtime on it, and starts another after putting the same finish record
//! back in the spool.

use super::file_native::{self, Built, NativeFixture, Store};
use super::*;
use crate::container::finish_spool::port::FinishRecord;
use crate::orchestrator::lifecycle_v2::finish::owner::{FinishEvent, Report as Recovery};
use orch_core::store::{
    Filter, PageRequest,
    intents::{Intent, IntentPayload},
    request_keys::{KeyCheck, RequestScope},
};
use orch_core::workspace::{LocalWorkspace, MergeResult, TaskWorkspaceManager};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use tokio::io::AsyncReadExt;

const ROOT: &str = "ORCH_TEST_DONE_REMOVAL_ROOT";
const OUT: &str = "ORCH_TEST_DONE_REMOVAL_OUT";
/// Only the boundary ends a child with this code.
const CUT_EXIT: i32 = 86;
const BYSTANDER: &str = "tsk_removalbystander";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cut {
    /// The finish is committed and its record is still spooled. The Owner holds
    /// no ticket.
    Ticket,
    /// The record is acknowledged. The coordinator has not registered the
    /// disposal.
    Registration,
    /// The workspace is removed and the intent is not completed.
    Removal,
    /// The completion is confirmed.
    Commit,
}

impl Cut {
    fn pending(self) -> bool {
        self != Self::Commit
    }

    fn removed(self) -> bool {
        matches!(self, Self::Removal | Self::Commit)
    }

    /// What the Owner had observed when the child ended.
    fn events(self) -> &'static str {
        match self {
            Self::Ticket => "published",
            Self::Registration | Self::Removal => "published,consumed,acknowledged,returned",
            Self::Commit => "published,consumed,acknowledged,returned,forgot",
        }
    }
}

/// Every durable row the finish can touch, beside the bystanders.
#[derive(Debug, PartialEq)]
struct Rows {
    tasks: Vec<Record>,
    agents: Vec<Record>,
    runs: Vec<Record>,
    totals: orch_core::store::finish::ProjectTotals,
    pending: Vec<Intent>,
    intent: Option<Intent>,
    leases: Vec<Lease>,
    retries: Vec<Option<orch_core::store::retries::Retry>>,
}

async fn listed(view: &dyn ReadSnapshot, filter: Filter) -> Vec<Record> {
    let page = view.list(&filter, &PageRequest::default()).await.unwrap();
    assert!(page.next_cursor.is_none(), "the fixture fits one page");
    page.items
}

async fn rows(storage: &dyn Storage, intent: Option<u64>) -> Rows {
    let view = storage.read(caller()).await.unwrap();
    let view = view.as_ref();
    let pending = view.read_pending_intents(0, 16).await.unwrap();
    let removal = intent.or_else(|| {
        pending
            .iter()
            .find(|row| matches!(row.payload, IntentPayload::WorkspaceRemove { .. }))
            .map(|row| row.id)
    });
    let intent = match removal {
        Some(id) => view.read_intent(id).await.unwrap(),
        None => None,
    };
    Rows {
        tasks: listed(
            view,
            Filter::Tasks {
                status: None,
                goal: None,
            },
        )
        .await,
        agents: listed(view, Filter::Agents).await,
        runs: listed(
            view,
            Filter::Runs {
                task: None,
                agent: None,
                finished_since: None,
            },
        )
        .await,
        totals: view.read_totals().await.unwrap(),
        pending,
        intent,
        leases: view.read_leases().await.unwrap(),
        retries: vec![
            view.read_retry(ORIGINAL_TASK).await.unwrap(),
            view.read_retry(BYSTANDER).await.unwrap(),
        ],
    }
}

fn task<'a>(rows: &'a Rows, id: &str) -> &'a Task {
    rows.tasks
        .iter()
        .find_map(|row| match &row.entity {
            Entity::Task(task) if task.id == id => Some(task.as_ref()),
            _ => None,
        })
        .unwrap()
}

fn agent<'a>(rows: &'a Rows, id: &str) -> &'a Agent {
    rows.agents
        .iter()
        .find_map(|row| match &row.entity {
            Entity::Agent(agent) if agent.id == id => Some(agent.as_ref()),
            _ => None,
        })
        .unwrap()
}

/// Files below `root` by relative path. A missing root is empty.
fn files(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    let mut pending = vec![root.to_owned()];
    while let Some(path) = pending.pop() {
        let entries = match std::fs::read_dir(&path) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => panic!("read {}: {error}", path.display()),
        };
        for entry in entries {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                pending.push(entry.path());
            } else {
                found.insert(
                    entry.path().strip_prefix(root).unwrap().to_owned(),
                    std::fs::read(entry.path()).unwrap(),
                );
            }
        }
    }
    found
}

/// The repository, the task's directory and the launches, read from disk.
#[derive(Debug, PartialEq)]
struct Disk {
    head: Vec<u8>,
    branches: BTreeMap<PathBuf, Vec<u8>>,
    packed: Option<Vec<u8>>,
    registrations: BTreeMap<PathBuf, Vec<u8>>,
    directory: bool,
    contents: BTreeMap<PathBuf, Vec<u8>>,
    merged: Vec<u8>,
    launches: String,
}

fn disk(root: &Path, workspace: &Path) -> Disk {
    let git = root.join(".git");
    let mut registrations = files(&git.join("worktrees"));
    registrations.retain(|path, _| path.ends_with("gitdir"));
    Disk {
        head: std::fs::read(git.join("HEAD")).unwrap(),
        branches: files(&git.join("refs/heads")),
        packed: std::fs::read(git.join("packed-refs")).ok(),
        registrations,
        directory: workspace.is_dir(),
        contents: files(workspace),
        merged: std::fs::read(root.join("child-output")).unwrap(),
        launches: std::fs::read_to_string(root.join("child.starts")).unwrap(),
    }
}

fn spool_of(fixture: &NativeFixture) -> BTreeMap<PathBuf, Vec<u8>> {
    files(&fixture.data().join("spool/finish"))
}

/// The child's side: what it has seen, and how it ends.
struct Boundary {
    cut: Cut,
    root: PathBuf,
    out: PathBuf,
    runtime: tokio::runtime::Handle,
    storage: OnceLock<Arc<dyn Storage>>,
    events: std::sync::Mutex<Vec<&'static str>>,
    record: OnceLock<FinishRecord>,
    intent: OnceLock<u64>,
    removals: AtomicUsize,
}

impl Boundary {
    /// Keep the finishing thread exactly here, record what the store holds and
    /// end the process from a second thread.
    fn exit_here(&self) -> ! {
        std::thread::scope(|scope| {
            scope.spawn(|| {
                self.runtime.block_on(async {
                    let storage = self.storage.get().unwrap();
                    let rows = rows(storage.as_ref(), self.intent.get().copied()).await;
                    let record = self.record.get().unwrap();
                    let report = [
                        ("events", self.events.lock().unwrap().join(",")),
                        ("run", record.run.clone()),
                        ("lineage", record.lineage.clone()),
                        ("epoch", record.epoch.to_string()),
                        ("intent", rows.intent.as_ref().unwrap().id.to_string()),
                        ("removals", self.removals.load(Ordering::SeqCst).to_string()),
                        ("rows", format!("{rows:#?}")),
                    ];
                    for (name, value) in report {
                        std::fs::write(self.out.join(name), value).unwrap();
                    }
                    std::process::exit(CUT_EXIT);
                });
            });
        });
        unreachable!("the process ended at the boundary")
    }

    fn event(&self, event: FinishEvent) {
        let (name, reached) = match event {
            FinishEvent::Published(record) => {
                for (file, bytes) in files(&self.root.join("data/spool/finish")) {
                    assert_eq!(file.components().count(), 1);
                    std::fs::write(self.out.join("spooled-name"), file.to_str().unwrap()).unwrap();
                    std::fs::write(self.out.join("spooled-bytes"), bytes).unwrap();
                }
                assert!(self.record.set(record).is_ok(), "one finish is published");
                ("published", false)
            }
            FinishEvent::SettlementConsumed(_) => ("consumed", false),
            FinishEvent::Ack(_, Ok(())) => ("acknowledged", false),
            FinishEvent::CoordinatorReturn(_, Ok(Disposition::Committed)) => {
                ("returned", self.cut == Cut::Registration)
            }
            FinishEvent::Forgot(_, id) => {
                let _ = self.intent.set(id);
                ("forgot", self.cut == Cut::Commit)
            }
            _ => ("unexpected", false),
        };
        self.events.lock().unwrap().push(name);
        if reached {
            self.exit_here();
        }
    }
}

/// The finish transaction returns here before the Owner sees its answer.
struct ExitAfterFinish {
    inner: Arc<dyn Storage>,
    boundary: Arc<Boundary>,
}

impl ExitAfterFinish {
    async fn check(&self) {
        let view = self.inner.read(caller()).await.unwrap();
        let pending = view.read_pending_intents(0, 16).await.unwrap();
        if pending
            .iter()
            .any(|row| matches!(row.payload, IntentPayload::WorkspaceRemove { .. }))
        {
            self.boundary.exit_here();
        }
    }
}

#[async_trait::async_trait]
impl Storage for ExitAfterFinish {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }

    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        self.inner.write(caller, lane, work).await?;
        self.check().await;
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
            .await?;
        self.check().await;
        Ok(())
    }
}

/// Workspace calls of one runtime: prepare, merge, cleanup.
#[derive(Default)]
struct Calls([AtomicUsize; 3]);

impl Calls {
    fn counts(&self) -> [usize; 3] {
        std::array::from_fn(|at| self.0[at].load(Ordering::SeqCst))
    }
}

struct Watched {
    inner: Arc<dyn TaskWorkspaceManager>,
    calls: Arc<Calls>,
    boundary: Option<Arc<Boundary>>,
}

#[async_trait::async_trait]
impl TaskWorkspaceManager for Watched {
    async fn prepare_for_task(
        &self,
        task: &Task,
        agent: &Agent,
        config: &OrchestratorConfig,
    ) -> orch_core::Result<LocalWorkspace> {
        self.calls.0[0].fetch_add(1, Ordering::SeqCst);
        self.inner.prepare_for_task(task, agent, config).await
    }

    async fn changed_files_for_task(
        &self,
        task: &str,
        branch: &str,
    ) -> orch_core::Result<Vec<String>> {
        self.inner.changed_files_for_task(task, branch).await
    }

    async fn merge_back_for_task(
        &self,
        task: &str,
        branch: &str,
    ) -> orch_core::Result<MergeResult> {
        self.calls.0[1].fetch_add(1, Ordering::SeqCst);
        self.inner.merge_back_for_task(task, branch).await
    }

    async fn cleanup_for_task(&self, task: &str, branch: Option<&str>) -> orch_core::Result<()> {
        self.calls.0[2].fetch_add(1, Ordering::SeqCst);
        self.inner.cleanup_for_task(task, branch).await?;
        if let Some(boundary) = &self.boundary {
            boundary.removals.fetch_add(1, Ordering::SeqCst);
            if boundary.cut == Cut::Removal {
                boundary.exit_here();
            }
        }
        Ok(())
    }
}

async fn seed(storage: &dyn Storage) {
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            for (task_id, agent_id) in [
                (ORIGINAL_TASK, child_request(ORIGINAL_TASK).agent),
                (BYSTANDER, child_request(BYSTANDER).agent),
            ] {
                let mut task = orch_core::test_support::make_task();
                task.id = task_id.into();
                task.status = TaskStatus::Todo;
                task.assignee = None;
                task.attempts = 0;
                task.workspace_mode = Some(orch_domain::WorkspaceMode::Worktree);
                unit.create(Entity::Task(Box::new(task)))?;
                let mut agent = orch_core::test_support::make_agent();
                agent.id = agent_id;
                agent.status = orch_domain::AgentStatus::Idle;
                agent.current_task = None;
                agent.adapter = "shell".into();
                agent.config.approval_policy = Some(ApprovalPolicy::Auto);
                agent.config.command = Some(
                    r#"
printf body > child-output
/usr/bin/git add child-output
/usr/bin/git -c user.name=Synthetic -c user.email=synthetic@example.invalid commit -m child >/dev/null || exit 71
printf '%s\n' "$$" >> "$HOME/child.starts"
printf 'joined output\n'"#
                        .into(),
                );
                unit.create(Entity::Agent(Box::new(agent)))?;
            }
            unit.create(Entity::Config(orch_core::store::ConfigEntry {
                key: "preapproval".into(),
                value: "true".into(),
            }))?;
            Ok(())
        })
        .await
        .unwrap();
}

/// Run the real task and end at `cut`. Returning at all is a failure.
async fn child(store: Store, cut: Cut, root: PathBuf, out: PathBuf) {
    let boundary = Arc::new(Boundary {
        cut,
        root: root.clone(),
        out,
        runtime: tokio::runtime::Handle::current(),
        storage: OnceLock::new(),
        events: Default::default(),
        record: OnceLock::new(),
        intent: OnceLock::new(),
        removals: AtomicUsize::new(0),
    });
    let probe = BoundProbe::installing(
        {
            let boundary = boundary.clone();
            move |deps, spool| {
                assert!(boundary.storage.set(deps.storage.clone()).is_ok());
                deps.workspace = Arc::new(Watched {
                    inner: deps.workspace.clone(),
                    calls: Default::default(),
                    boundary: Some(boundary.clone()),
                });
                if boundary.cut == Cut::Ticket {
                    deps.storage = Arc::new(ExitAfterFinish {
                        inner: deps.storage.clone(),
                        boundary,
                    });
                }
                spool
            }
        },
        {
            let boundary = boundary.clone();
            move |runtime| {
                *runtime.finish.finish_observer.lock().unwrap() =
                    Some(Box::new(move |event| boundary.event(event)));
            }
        },
    );
    let data = NativeFixture::acquire_at(&root);
    let built = NativeFixture::build_at(&root, store, data, probe, None).await;
    seed(boundary.storage.get().unwrap().as_ref()).await;
    let job = built
        .lifecycle()
        .dispatch(child_request(ORIGINAL_TASK))
        .await
        .unwrap();
    let result = job.wait().await.unwrap();
    panic!(
        "the {cut:?} boundary was never reached: failed {} blocked {}",
        result.failed(),
        result.blocked()
    );
}

/// Start this test again with a cleared environment and wait for it to end.
async fn run_child(root: &Path, out: &Path, test: &str) {
    let name = format!(
        "{}::{test}",
        module_path!().split_once("::").expect("a crate prefix").1
    );
    let mut args = vec![
        "-i".to_owned(),
        "PATH=/usr/bin:/bin".to_owned(),
        "LANG=C.UTF-8".to_owned(),
    ];
    for variable in [
        "HOME",
        "TMPDIR",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_CACHE_HOME",
        "XDG_STATE_HOME",
        "XDG_RUNTIME_DIR",
    ] {
        args.push(format!("{variable}={}", out.display()));
    }
    args.push(format!("{ROOT}={}", root.display()));
    args.push(format!("{OUT}={}", out.display()));
    args.push(
        std::env::current_exe()
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned(),
    );
    args.extend(["--exact", &name, "--nocapture"].map(str::to_owned));
    let worker = gated_processes()
        .spawn(
            "/usr/bin/env",
            &args,
            orch_core::process::SpawnOptions {
                cwd: out.to_owned(),
                ..Default::default()
            },
        )
        .unwrap();
    let mut stdout = worker.stdout.unwrap();
    let mut stderr = worker.stderr.unwrap();
    let (mut said, mut complained) = (String::new(), String::new());
    let ended = tokio::time::timeout(HANG_GUARD, async {
        let (first, second, outcome) = tokio::join!(
            stdout.read_to_string(&mut said),
            stderr.read_to_string(&mut complained),
            worker.exit.wait()
        );
        first.unwrap();
        second.unwrap();
        outcome
    })
    .await;
    let Ok(outcome) = ended else {
        worker
            .exit
            .signal_group(orch_core::process::Signal::Kill)
            .outcome()
            .await;
        worker.exit.wait().await;
        panic!("child {name} timed out: {said}\n{complained}");
    };
    assert_eq!(
        (outcome.code, outcome.signal),
        (Some(CUT_EXIT), None),
        "child {name}: {said}\n{complained}"
    );
    eprintln!("child {name} ended at its boundary with exit code {CUT_EXIT}");
}

/// What one new runtime over the child's files did and answered.
struct Restarted {
    built: Built,
    probe: Arc<BoundProbe>,
    calls: Arc<Calls>,
    recovery: Recovery,
    ticket: bool,
    disposals: usize,
    task_admitted: bool,
    bystander_admitted: bool,
}

async fn restart(fixture: &NativeFixture, store: Store, run: &str) -> Restarted {
    let calls = Arc::new(Calls::default());
    let probe = BoundProbe::installing(
        {
            let calls = calls.clone();
            move |deps, spool| {
                deps.workspace = Arc::new(Watched {
                    inner: deps.workspace.clone(),
                    calls,
                    boundary: None,
                });
                spool
            }
        },
        |_| {},
    );
    let built = fixture
        .build(store, fixture.acquire(), probe.clone(), None)
        .await;
    let run = run.to_owned();
    let (recovery, ticket, disposals, task_admitted, bystander_admitted) =
        at_bound_runtime(built.lifecycle(), &probe, move |rt, send| {
            Box::pin(async move {
                let recovery = rt.finish.report().await;
                let ticket = rt.finish.workspace_intent(&run).await.is_some();
                let disposals = rt.continuations.disposals.len();
                let mut admitted = [false; 2];
                for (at, task) in [ORIGINAL_TASK, BYSTANDER].into_iter().enumerate() {
                    admitted[at] = match rt.admit_task_claim(task).await.unwrap() {
                        Ok(_) => true,
                        Err(Blocked::Recovery) => false,
                        Err(other) => panic!("{task}: {other:?}"),
                    };
                }
                assert!(
                    send.send((recovery, ticket, disposals, admitted[0], admitted[1]))
                        .is_ok()
                );
            })
        })
        .await;
    Restarted {
        built,
        probe,
        calls,
        recovery,
        ticket,
        disposals,
        task_admitted,
        bystander_admitted,
    }
}

fn assert_held_only(restarted: &Restarted, cut: Cut, label: &str) {
    let recovery = &restarted.recovery;
    assert_eq!(
        recovery.unowned_removals,
        usize::from(cut.pending()),
        "{label}: {recovery:?}"
    );
    assert_eq!(
        (
            recovery.refused_replays,
            recovery.held_acknowledgements,
            recovery.awaiting_handoff,
        ),
        (0, 0, 0),
        "{label}: {recovery:?}"
    );
    assert!(!recovery.inventory_incomplete, "{label}: {recovery:?}");
    assert!(!recovery.recovery_required && recovery.claims_allowed());
    assert!(!restarted.ticket, "{label}: a stored row is never a ticket");
    assert_eq!(restarted.disposals, 0, "{label}");
    assert_eq!(restarted.task_admitted, !cut.pending(), "{label}");
    assert!(restarted.bystander_admitted, "{label}");
}

async fn verify(store: Store, cut: Cut, fixture: &NativeFixture, out: &Path) {
    let said = |name: &str| std::fs::read_to_string(out.join(name)).unwrap();
    assert_eq!(said("events"), cut.events());
    assert_eq!(said("removals"), usize::from(cut.removed()).to_string());
    let run_id = said("run");
    let lineage = said("lineage");
    let intent_id: u64 = said("intent").parse().unwrap();
    assert_eq!(said("epoch"), "1");
    let root = fixture.root_path();
    let request = child_request(ORIGINAL_TASK);
    let spooled = (
        PathBuf::from(said("spooled-name")),
        std::fs::read(out.join("spooled-bytes")).unwrap(),
    );

    // What the child left, before anything recovers it.
    let data = fixture.acquire();
    let cold = file_native::cold_storage(store, &data, &fixture.file_root()).await;
    let before = rows(cold.storage(), Some(intent_id)).await;
    assert_eq!(format!("{before:#?}"), said("rows"), "the cut is durable");
    let session = cold.session().await;
    let scope = RequestScope::of(&caller(), &request.key).unwrap();
    let hash = request_hash(&Dispatch {
        task: request.task.clone(),
        agent: request.agent.clone(),
        key: request.key.clone(),
        explicit: request.explicit,
    })
    .unwrap();
    let now_ms = FixedClock::new().now_ms();
    let key = cold
        .storage()
        .transaction(caller(), Lane::Entities, move |unit| {
            unit.check_request_key(&scope, "run.start", &hash, now_ms)
        })
        .await
        .unwrap();
    assert_eq!(key, KeyCheck::Replay(run_id.clone()));
    cold.close().await;
    drop(data);
    assert_eq!(session.lineage, lineage);

    let done = task(&before, ORIGINAL_TASK);
    assert_eq!(done.status, TaskStatus::Done);
    assert_eq!(done.attempts, 1);
    let branch = done.proof.as_ref().unwrap().branch.clone().unwrap();
    assert_eq!(task(&before, BYSTANDER).status, TaskStatus::Todo);
    assert_eq!(task(&before, BYSTANDER).attempts, 0);
    for id in [&request.agent, &child_request(BYSTANDER).agent] {
        assert_eq!(agent(&before, id).status, orch_domain::AgentStatus::Idle);
        assert_eq!(agent(&before, id).current_task, None);
    }
    let [run] = before.runs.as_slice() else {
        panic!("exactly one attempt: {:?}", before.runs);
    };
    let Entity::Run(run) = &run.entity else {
        unreachable!()
    };
    assert_eq!(run.id, run_id);
    assert_eq!(run.task_id, ORIGINAL_TASK);
    assert_eq!(run.status, RunStatus::Succeeded);
    assert_eq!(before.totals.runs, 1);
    assert!(before.leases.is_empty());
    assert_eq!(before.retries, [None, None]);
    let intent = before.intent.clone().unwrap();
    assert_eq!(
        intent.payload,
        IntentPayload::WorkspaceRemove {
            task: ORIGINAL_TASK.into()
        }
    );
    assert_eq!(intent.done_at.is_none(), cut.pending());
    if cut.pending() {
        assert_eq!(before.pending, [intent]);
    } else {
        assert!(before.pending.is_empty());
    }

    let workspace = PathBuf::from(&run.workspace_path);
    let left = disk(root, &workspace);
    let registered = left.registrations.values().any(|gitdir| {
        Path::new(std::str::from_utf8(gitdir).unwrap().trim()) == workspace.join(".git")
    });
    assert_eq!(left.directory, !cut.removed(), "{workspace:?}");
    assert_eq!(registered, !cut.removed(), "{:?}", left.registrations);
    assert_eq!(
        left.branches.contains_key(Path::new(&branch)),
        !cut.removed(),
        "{branch} in {:?}",
        left.branches.keys()
    );
    assert!(left.packed.is_none());
    assert_eq!(left.merged, b"body");
    assert_eq!(left.launches.lines().count(), 1);
    if cut == Cut::Ticket {
        assert_eq!(spool_of(fixture), BTreeMap::from([spooled.clone()]));
    } else {
        assert!(spool_of(fixture).is_empty());
    }

    // First restart. Then a second one, with the same finish record spooled
    // again, so that the identical finish is submitted once more.
    let mut sequence = session.sequence;
    for round in ["first restart", "resubmitted finish"] {
        if round == "resubmitted finish" {
            use std::io::Write;
            use std::os::unix::fs::OpenOptionsExt;
            assert!(spool_of(fixture).is_empty());
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(fixture.data().join("spool/finish").join(&spooled.0))
                .unwrap()
                .write_all(&spooled.1)
                .unwrap();
        }
        let restarted = restart(fixture, store, &run_id).await;
        assert_held_only(&restarted, cut, round);
        let resubmitted = cut == Cut::Ticket || round == "resubmitted finish";
        assert_eq!(
            restarted.recovery.removed,
            usize::from(resubmitted),
            "{round}: {:?}",
            restarted.recovery
        );
        assert!(spool_of(fixture).is_empty(), "{round}");

        file_native::replay(
            restarted.built.lifecycle(),
            &restarted.probe,
            &request,
            &run_id,
        )
        .await;
        if cut.pending() {
            let rerun = Dispatch {
                task: ORIGINAL_TASK.into(),
                agent: request.agent.clone(),
                key: format!("synthetic-rerun-{sequence}"),
                explicit: true,
            };
            let answer = at_bound_runtime(
                restarted.built.lifecycle(),
                &restarted.probe,
                move |rt, send| {
                    Box::pin(async move {
                        let answer = rt.dispatch(rerun).await.unwrap().wait().await.unwrap();
                        assert!(send.send(answer).is_ok());
                    })
                },
            )
            .await;
            assert!(
                matches!(answer.as_ref(), Ok(Outcome::Blocked(Blocked::Recovery))),
                "{round}: {answer:?}"
            );
        }
        assert_eq!(restarted.calls.counts(), [0, 0, 0], "{round}");
        restarted.built.close().await;
        assert_eq!(restarted.calls.counts(), [0, 0, 0], "{round}");

        let data = fixture.acquire();
        let cold = file_native::cold_storage(store, &data, &fixture.file_root()).await;
        assert_eq!(
            rows(cold.storage(), Some(intent_id)).await,
            before,
            "{round}"
        );
        let next = cold.session().await;
        cold.close().await;
        drop(data);
        assert_eq!(
            (next.sequence, next.previous, next.lineage.as_str()),
            (sequence + 1, Some(sequence), lineage.as_str()),
            "{round}"
        );
        sequence = next.sequence;
        assert_eq!(disk(root, &workspace), left, "{round}");
        eprintln!(
            "{store:?} {cut:?} {round}: unowned {} spool acknowledged {} rows and disk unchanged",
            usize::from(cut.pending()),
            usize::from(resubmitted)
        );
    }
}

async fn boundary_case(store: Store, cut: Cut, test: &str) {
    if let (Some(root), Some(out)) = (std::env::var_os(ROOT), std::env::var_os(OUT)) {
        tokio::time::timeout(HANG_GUARD, child(store, cut, root.into(), out.into()))
            .await
            .expect("the child reaches its boundary");
        return;
    }
    let fixture = NativeFixture::new();
    let out = tempfile::tempdir().unwrap();
    run_child(fixture.root_path(), out.path(), test).await;
    tokio::time::timeout(HANG_GUARD, verify(store, cut, &fixture, out.path()))
        .await
        .expect("restart verification finishes");
}

macro_rules! boundary_test {
    ($name:ident, $store:ident, $cut:ident) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $name() {
            boundary_case(Store::$store, Cut::$cut, stringify!($name)).await;
        }
    };
}

boundary_test!(file_exit_before_the_ticket, File, Ticket);
boundary_test!(file_exit_before_registration, File, Registration);
boundary_test!(file_exit_after_removal, File, Removal);
boundary_test!(file_exit_after_completion, File, Commit);
boundary_test!(sqlite_exit_before_the_ticket, Sqlite, Ticket);
boundary_test!(sqlite_exit_before_registration, Sqlite, Registration);
boundary_test!(sqlite_exit_after_removal, Sqlite, Removal);
boundary_test!(sqlite_exit_after_completion, Sqlite, Commit);

/// Memory control, with no restart claim: a fresh runtime over the same
/// in-memory rows holds only the task whose removal is pending, and does nothing
/// for a completed one.
#[tokio::test]
async fn memory_control_holds_only_a_pending_removal() {
    for done in [false, true] {
        let fixture = Fixture::new("memory").await;
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let storage = fixture.storage.clone();
        seed(storage.as_ref()).await;
        let intent = Arc::new(OnceLock::new());
        let added = intent.clone();
        storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let row = unit.get(EntityKind::Task, ORIGINAL_TASK)?.unwrap();
                let Entity::Task(mut task) = row.entity else {
                    unreachable!()
                };
                task.status = TaskStatus::Done;
                unit.update(Entity::Task(task), row.revision)?;
                let payload = IntentPayload::WorkspaceRemove {
                    task: ORIGINAL_TASK.into(),
                };
                let intent = unit.add_intent(&payload, 1)?;
                if done {
                    unit.finish_intent(intent.id, 2)?;
                }
                let _ = added.set(intent.id);
                Ok(())
            })
            .await
            .unwrap();
        let id = *intent.get().unwrap();
        let before = rows(storage.as_ref(), Some(id)).await;
        let calls = Arc::new(Calls::default());
        let mut deps = cascade_dependencies(&fixture, root.path()).await;
        deps.workspace = Arc::new(Watched {
            inner: deps.workspace.clone(),
            calls: calls.clone(),
            boundary: None,
        });
        let spool = crate::orchestrator::lifecycle_v2::finish::disposal_test_spool(&fixture).await;
        let runtime = Runtime::new(deps, spool, "memory-lineage".into()).unwrap();
        let report = runtime.recover_startup().await.unwrap();
        assert_eq!(report.finish.unowned_removals, usize::from(!done));
        assert_eq!(report.pending_disposals, 0);
        let admitted = runtime.admit_task_claim(ORIGINAL_TASK).await.unwrap();
        assert_eq!(admitted.is_ok(), done);
        drop(admitted);
        drop(
            runtime
                .admit_task_claim(BYSTANDER)
                .await
                .unwrap()
                .expect("an unrelated task is admitted"),
        );
        runtime.shutdown().await;
        assert_eq!(calls.counts(), [0, 0, 0]);
        assert_eq!(rows(storage.as_ref(), Some(id)).await, before);
    }
}
