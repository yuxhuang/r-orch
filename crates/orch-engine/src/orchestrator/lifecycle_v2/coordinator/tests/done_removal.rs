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
use crate::container::assembly::test_storage::merge_markers_without_settlement;
use crate::container::finish_spool::port::FinishRecord;
use crate::orchestrator::lifecycle_v2::finish::owner::{FinishEvent, Report as Recovery};
use orch_core::process::{EnvInheritance, SpawnOptions, StdioMode};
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

/// Where the daemon dies around the merge warning (#1591).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MergeCut {
    /// The last workspace call before the warning.
    BeforeWarning,
    /// The warning is stored and Git has not run.
    BeforeGit,
    /// Git merged and no finish is saved.
    AfterGit,
    /// A finish that ends the task Done is spooled and not applied.
    SavedDone,
    /// A finish that sends the task to review is spooled and not applied.
    SavedReview,
    /// The finish is applied.
    Applied,
}

impl MergeCut {
    /// Where no finish exists, recovery closes the run.
    fn open(self) -> bool {
        matches!(self, Self::BeforeWarning | Self::BeforeGit | Self::AfterGit)
    }
}

struct CutMerge {
    inner: Arc<dyn TaskWorkspaceManager>,
    cut: MergeCut,
    stored: Arc<OnceLock<Arc<dyn Storage>>>,
    /// Holds the completion under its gate until a cancel waits on it.
    waiting: Option<Arc<Hold>>,
    /// Where the merge is noted for the process that reads after the exit.
    root: PathBuf,
}

/// The tips of `main` and of the run's branch before any merge, one per line.
const TIPS: &str = ".orchestry/merge-tips";
/// One line for every merge the runtime asks Git for.
const GIT_CALLS: &str = ".orchestry/git-calls";

/// Git through the gated process manager: a test may not build a process of its
/// own (the daemon's spawn gate). `env -i` closes the inherited environment.
async fn git_line(root: &Path, args: &[&str]) -> String {
    let closed = [
        "-i",
        "GIT_CONFIG_GLOBAL=/dev/null",
        "GIT_CONFIG_NOSYSTEM=1",
        "/usr/bin/git",
    ];
    let args: Vec<String> = closed.iter().chain(args).map(ToString::to_string).collect();
    let options = SpawnOptions {
        cwd: root.to_owned(),
        env: Default::default(),
        stdin: StdioMode::Ignore,
        inherit_env: EnvInheritance::Full,
    };
    let child = gated_processes()
        .spawn("/usr/bin/env", &args, options)
        .expect("run git");
    let mut stdout = child.stdout.expect("piped stdout");
    let mut stderr = child.stderr.expect("piped stderr");
    let (mut output, mut error) = (String::new(), String::new());
    let (read, logged, exit) = tokio::time::timeout(HANG_GUARD, async {
        tokio::join!(
            stdout.read_to_string(&mut output),
            stderr.read_to_string(&mut error),
            child.exit.wait(),
        )
    })
    .await
    .expect("git finishes");
    read.expect("read git output");
    logged.expect("read git errors");
    assert!(exit.success(), "{args:?}: {error}");
    output.trim().to_owned()
}

fn git_calls(root: &Path) -> usize {
    match std::fs::read_to_string(root.join(GIT_CALLS)) {
        Ok(calls) => calls.lines().count(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
        Err(error) => panic!("{error}"),
    }
}

impl CutMerge {
    fn exit_at(&self, cut: MergeCut) {
        if self.cut == cut {
            std::process::exit(CUT_EXIT);
        }
    }

    /// Before the warning is the one cut that never reaches the merge call.
    async fn hold_if(&self, before_warning: bool) {
        if let Some(hold) = &self.waiting
            && (self.cut == MergeCut::BeforeWarning) == before_warning
        {
            hold.here().await;
        }
    }
}

#[async_trait::async_trait]
impl TaskWorkspaceManager for CutMerge {
    async fn prepare_for_task(
        &self,
        task: &Task,
        agent: &Agent,
        config: &OrchestratorConfig,
    ) -> orch_core::Result<LocalWorkspace> {
        self.inner.prepare_for_task(task, agent, config).await
    }

    async fn changed_files_for_task(
        &self,
        task: &str,
        branch: &str,
    ) -> orch_core::Result<Vec<String>> {
        self.hold_if(true).await;
        let main = git_line(&self.root, &["rev-parse", "main"]).await;
        let tip = git_line(&self.root, &["rev-parse", branch]).await;
        std::fs::write(self.root.join(TIPS), format!("{main}\n{tip}\n")).expect("note the tips");
        self.exit_at(MergeCut::BeforeWarning);
        self.inner.changed_files_for_task(task, branch).await
    }

    async fn merge_back_for_task(
        &self,
        task: &str,
        branch: &str,
    ) -> orch_core::Result<MergeResult> {
        self.hold_if(false).await;
        self.exit_at(MergeCut::BeforeGit);
        std::io::Write::write_all(
            &mut std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(self.root.join(GIT_CALLS))
                .expect("open the call log"),
            b"merge\n",
        )
        .expect("note the call");
        let merged = self.inner.merge_back_for_task(task, branch).await?;
        assert!(merged.success(), "{:?}", merged.conflict_info());
        self.exit_at(MergeCut::AfterGit);
        if self.cut == MergeCut::SavedReview {
            require_lint(self.stored.get().unwrap().as_ref()).await;
        }
        Ok(merged)
    }

    async fn cleanup_for_task(&self, task: &str, branch: Option<&str>) -> orch_core::Result<()> {
        self.inner.cleanup_for_task(task, branch).await
    }
}

/// The one run of the fixture, as stored.
fn only_run(rows: &Rows) -> &orch_domain::Run {
    let [row] = rows.runs.as_slice() else {
        panic!("exactly one attempt: {:?}", rows.runs);
    };
    let Entity::Run(run) = &row.entity else {
        unreachable!()
    };
    run
}

/// The merge runs, and the finish still sends the task to review.
async fn require_lint(storage: &dyn Storage) {
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            let row = unit.get(EntityKind::Task, ORIGINAL_TASK)?.unwrap();
            let Entity::Task(mut task) = row.entity else {
                unreachable!()
            };
            task.review_criteria = Some(vec![orch_domain::ReviewCriterion::Lint]);
            unit.update(Entity::Task(task), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
}

/// What the store holds, read between two runtimes.
async fn cold_rows(store: Store, fixture: &NativeFixture) -> Rows {
    let data = fixture.acquire();
    let cold = file_native::cold_storage(store, &data, &fixture.file_root()).await;
    let found = rows(cold.storage(), None).await;
    cold.close().await;
    found
}

async fn reassign(store: Store, fixture: &NativeFixture, agent: String) {
    let data = fixture.acquire();
    let cold = file_native::cold_storage(store, &data, &fixture.file_root()).await;
    cold.storage()
        .transaction(caller(), Lane::Entities, move |unit| {
            let row = unit.get(EntityKind::Task, ORIGINAL_TASK)?.unwrap();
            let Entity::Task(mut task) = row.entity else {
                unreachable!()
            };
            task.assignee = Some(agent);
            unit.update(Entity::Task(task), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
    cold.close().await;
}

async fn verify_merge_cut(store: Store, cut: MergeCut, moved: bool, fixture: &NativeFixture) {
    let prefix = orch_domain::Run::MERGE_STARTED_PREFIX;
    let root = fixture.root_path();
    let ran = !matches!(cut, MergeCut::BeforeWarning | MergeCut::BeforeGit);
    assert_eq!(git_calls(root), usize::from(ran), "the original attempt");
    let tips = std::fs::read_to_string(root.join(TIPS)).expect("the noted tips");
    let [original, branch] = tips.lines().collect::<Vec<_>>()[..] else {
        panic!("two tips: {tips}");
    };
    assert_ne!(original, branch, "the run committed on its branch");
    let head = git_line(root, &["rev-parse", "main"]).await;
    if ran {
        // `--no-ff`: exactly one merge of that branch onto the original tip.
        assert_eq!(
            git_line(root, &["log", "-1", "--format=%P", "main"]).await,
            format!("{original} {branch}")
        );
    } else {
        assert_eq!(head, original);
    }
    assert_eq!(root.join("child-output").exists(), ran);

    let before = cold_rows(store, fixture).await;
    let left = only_run(&before);
    let warning = match cut {
        MergeCut::BeforeWarning => None,
        // Nothing replaced the warning yet.
        MergeCut::BeforeGit | MergeCut::AfterGit | MergeCut::SavedDone | MergeCut::SavedReview => {
            let warning = left.error.clone().expect("warned before Git");
            assert!(warning.starts_with(prefix), "{warning}");
            Some(warning)
        }
        MergeCut::Applied => left.error.clone(),
    };
    assert_eq!(left.status == RunStatus::Running, cut != MergeCut::Applied);
    let mut assignee = task(&before, ORIGINAL_TASK).assignee.clone();
    if moved {
        let other = child_request(BYSTANDER).agent;
        assignee = Some(other.clone());
        reassign(store, fixture, other).await;
    }

    let mut closed = None;
    for round in ["first restart", "second restart"] {
        let restarted = restart(fixture, store, &left.id).await;
        assert_eq!(restarted.calls.counts()[..2], [0, 0], "{round}");
        restarted.built.close().await;
        let after = cold_rows(store, fixture).await;
        let run = only_run(&after);
        let task = task(&after, ORIGINAL_TASK);
        assert_eq!(task.assignee, assignee, "{round}");
        if cut.open() {
            assert_eq!(run.status, RunStatus::Cancelled, "{round}");
            assert_eq!(
                run.error.as_deref(),
                Some(
                    warning
                        .as_deref()
                        .unwrap_or("supervised process ended; finish requires recovery")
                ),
                "{round}"
            );
            // Only an unwarned run frees a task for its new assignee.
            let expected = if moved && cut == MergeCut::BeforeWarning {
                TaskStatus::Todo
            } else {
                TaskStatus::Cancelled
            };
            assert_eq!(task.status, expected, "{round}");
        } else {
            assert_eq!(run.status, RunStatus::Succeeded, "{round}");
            // A finish never ends a reassigned task Done, so it keeps the warning.
            if cut == MergeCut::SavedReview || (cut == MergeCut::SavedDone && moved) {
                assert_eq!(task.status, TaskStatus::Review, "{round}");
                let kept = run.error.as_deref().expect("the warning stays");
                assert!(kept.starts_with(warning.as_deref().unwrap()), "{kept}");
            } else {
                assert_eq!(task.status, TaskStatus::Done, "{round}");
                assert_eq!(run.error, None, "{round}");
            }
        }
        assert_eq!(after.retries, [None, None], "{round}");
        assert!(after.leases.is_empty(), "{round}");
        assert_eq!(
            git_line(root, &["rev-parse", "main"]).await,
            head,
            "{round}"
        );
        assert_eq!(git_calls(root), usize::from(ran), "{round}");
        if let Some(closed) = &closed {
            assert_eq!(&after.runs, closed, "a second restart changes no run");
        }
        closed = Some(after.runs);
    }
}

/// A cancel of the original task that names no revision, as the CLI sends it.
fn unrevised_cancel(key: &str) -> crate::orchestrator::lifecycle_v2::cancel::Order {
    use crate::orchestrator::lifecycle_v2::cancel;

    let mut order = cancel::Order::from(cancel::Request {
        task: ORIGINAL_TASK.into(),
        revision: orch_core::store::Revision::ONE,
        key: key.into(),
    });
    order.revision = None;
    order
}

async fn merge_cut_case(store: Store, cut: MergeCut, moved: bool, waiting: bool, test: &str) {
    if let (Some(root), Some(_)) = (std::env::var_os(ROOT), std::env::var_os(OUT)) {
        let root = PathBuf::from(root);
        let stored: Arc<OnceLock<Arc<dyn Storage>>> = Default::default();
        let installed = stored.clone();
        let seen = stored.clone();
        let hold = waiting.then(|| Arc::new(Hold::default()));
        let held = hold.clone();
        let merge_root = root.clone();
        let probe = BoundProbe::installing(
            move |deps, spool| {
                assert!(installed.set(deps.storage.clone()).is_ok());
                deps.workspace = Arc::new(CutMerge {
                    inner: deps.workspace.clone(),
                    cut,
                    stored: seen,
                    waiting: held,
                    root: merge_root,
                });
                spool
            },
            move |runtime| {
                *runtime.finish.finish_observer.lock().unwrap() = Some(Box::new(move |event| {
                    let reached = match event {
                        FinishEvent::Published(_) => {
                            matches!(cut, MergeCut::SavedDone | MergeCut::SavedReview)
                        }
                        FinishEvent::CoordinatorReturn(_, Ok(Disposition::Committed)) => {
                            cut == MergeCut::Applied
                        }
                        _ => false,
                    };
                    if reached {
                        std::process::exit(CUT_EXIT);
                    }
                }));
            },
        );
        let data = NativeFixture::acquire_at(&root);
        let built = NativeFixture::build_at(&root, store, data, probe, None).await;
        seed(stored.get().unwrap().as_ref()).await;
        let job = built
            .lifecycle()
            .dispatch(child_request(ORIGINAL_TASK))
            .await
            .unwrap();
        if let Some(hold) = hold {
            hold.entered.notified().await;
            let mut cancel = Box::pin(
                built
                    .lifecycle()
                    .cancel_unleased(unrevised_cancel("synthetic-exit-cancel")),
            );
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(500), &mut cancel)
                    .await
                    .is_err(),
                "the cancel waits for the completion gate"
            );
            hold.release.notify_one();
            let _ = tokio::join!(cancel, job.wait());
        } else {
            let _ = job.wait().await;
        }
        panic!("the {cut:?} boundary was never reached");
    }
    let fixture = NativeFixture::new();
    let out = tempfile::tempdir().unwrap();
    run_child(fixture.root_path(), out.path(), test).await;
    tokio::time::timeout(HANG_GUARD, verify_merge_cut(store, cut, moved, &fixture))
        .await
        .expect("restart verification finishes");
}

macro_rules! merge_cut_test {
    ($name:ident, $store:ident, $cut:ident, $moved:literal) => {
        merge_cut_test!($name, $store, $cut, $moved, false);
    };
    ($name:ident, $store:ident, $cut:ident, $moved:literal, $waiting:literal) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $name() {
            let test = stringify!($name);
            merge_cut_case(Store::$store, MergeCut::$cut, $moved, $waiting, test).await;
        }
    };
}

merge_cut_test!(
    file_exit_before_the_merge_warning,
    File,
    BeforeWarning,
    false
);
merge_cut_test!(
    file_exit_before_the_merge_warning_and_reassignment,
    File,
    BeforeWarning,
    true
);
merge_cut_test!(
    file_exit_between_the_warning_and_git,
    File,
    BeforeGit,
    false
);
merge_cut_test!(
    file_exit_between_the_warning_and_git_and_reassignment,
    File,
    BeforeGit,
    true
);
merge_cut_test!(file_exit_after_git_before_the_finish, File, AfterGit, false);
merge_cut_test!(
    file_exit_after_git_before_the_finish_and_reassignment,
    File,
    AfterGit,
    true
);
merge_cut_test!(file_exit_with_a_done_finish_saved, File, SavedDone, false);
merge_cut_test!(
    file_exit_with_a_done_finish_saved_and_reassignment,
    File,
    SavedDone,
    true
);
merge_cut_test!(
    file_exit_with_a_review_finish_saved,
    File,
    SavedReview,
    false
);
merge_cut_test!(
    file_exit_with_a_review_finish_saved_and_reassignment,
    File,
    SavedReview,
    true
);
merge_cut_test!(file_exit_after_the_finish, File, Applied, false);
merge_cut_test!(
    file_exit_after_the_finish_and_reassignment,
    File,
    Applied,
    true
);
merge_cut_test!(
    sqlite_exit_before_the_merge_warning,
    Sqlite,
    BeforeWarning,
    false
);
merge_cut_test!(
    sqlite_exit_before_the_merge_warning_and_reassignment,
    Sqlite,
    BeforeWarning,
    true
);
merge_cut_test!(
    sqlite_exit_between_the_warning_and_git,
    Sqlite,
    BeforeGit,
    false
);
merge_cut_test!(
    sqlite_exit_between_the_warning_and_git_and_reassignment,
    Sqlite,
    BeforeGit,
    true
);
merge_cut_test!(
    sqlite_exit_after_git_before_the_finish,
    Sqlite,
    AfterGit,
    false
);
merge_cut_test!(
    sqlite_exit_after_git_before_the_finish_and_reassignment,
    Sqlite,
    AfterGit,
    true
);
merge_cut_test!(
    sqlite_exit_with_a_done_finish_saved,
    Sqlite,
    SavedDone,
    false
);
merge_cut_test!(
    sqlite_exit_with_a_done_finish_saved_and_reassignment,
    Sqlite,
    SavedDone,
    true
);
merge_cut_test!(
    sqlite_exit_with_a_review_finish_saved,
    Sqlite,
    SavedReview,
    false
);
merge_cut_test!(
    sqlite_exit_with_a_review_finish_saved_and_reassignment,
    Sqlite,
    SavedReview,
    true
);
merge_cut_test!(sqlite_exit_after_the_finish, Sqlite, Applied, false);
merge_cut_test!(
    sqlite_exit_after_the_finish_and_reassignment,
    Sqlite,
    Applied,
    true
);

merge_cut_test!(
    file_exit_before_the_merge_warning_with_a_waiting_cancel,
    File,
    BeforeWarning,
    false,
    true
);
merge_cut_test!(
    file_exit_before_the_merge_warning_with_a_waiting_cancel_and_reassignment,
    File,
    BeforeWarning,
    true,
    true
);
merge_cut_test!(
    file_exit_between_the_warning_and_git_with_a_waiting_cancel,
    File,
    BeforeGit,
    false,
    true
);
merge_cut_test!(
    file_exit_between_the_warning_and_git_with_a_waiting_cancel_and_reassignment,
    File,
    BeforeGit,
    true,
    true
);
merge_cut_test!(
    file_exit_after_git_before_the_finish_with_a_waiting_cancel,
    File,
    AfterGit,
    false,
    true
);
merge_cut_test!(
    file_exit_after_git_before_the_finish_with_a_waiting_cancel_and_reassignment,
    File,
    AfterGit,
    true,
    true
);
merge_cut_test!(
    file_exit_with_a_done_finish_saved_with_a_waiting_cancel,
    File,
    SavedDone,
    false,
    true
);
merge_cut_test!(
    file_exit_with_a_done_finish_saved_with_a_waiting_cancel_and_reassignment,
    File,
    SavedDone,
    true,
    true
);
merge_cut_test!(
    file_exit_with_a_review_finish_saved_with_a_waiting_cancel,
    File,
    SavedReview,
    false,
    true
);
merge_cut_test!(
    file_exit_with_a_review_finish_saved_with_a_waiting_cancel_and_reassignment,
    File,
    SavedReview,
    true,
    true
);
merge_cut_test!(
    file_exit_after_the_finish_with_a_waiting_cancel,
    File,
    Applied,
    false,
    true
);
merge_cut_test!(
    file_exit_after_the_finish_with_a_waiting_cancel_and_reassignment,
    File,
    Applied,
    true,
    true
);
merge_cut_test!(
    sqlite_exit_before_the_merge_warning_with_a_waiting_cancel,
    Sqlite,
    BeforeWarning,
    false,
    true
);
merge_cut_test!(
    sqlite_exit_before_the_merge_warning_with_a_waiting_cancel_and_reassignment,
    Sqlite,
    BeforeWarning,
    true,
    true
);
merge_cut_test!(
    sqlite_exit_between_the_warning_and_git_with_a_waiting_cancel,
    Sqlite,
    BeforeGit,
    false,
    true
);
merge_cut_test!(
    sqlite_exit_between_the_warning_and_git_with_a_waiting_cancel_and_reassignment,
    Sqlite,
    BeforeGit,
    true,
    true
);
merge_cut_test!(
    sqlite_exit_after_git_before_the_finish_with_a_waiting_cancel,
    Sqlite,
    AfterGit,
    false,
    true
);
merge_cut_test!(
    sqlite_exit_after_git_before_the_finish_with_a_waiting_cancel_and_reassignment,
    Sqlite,
    AfterGit,
    true,
    true
);
merge_cut_test!(
    sqlite_exit_with_a_done_finish_saved_with_a_waiting_cancel,
    Sqlite,
    SavedDone,
    false,
    true
);
merge_cut_test!(
    sqlite_exit_with_a_done_finish_saved_with_a_waiting_cancel_and_reassignment,
    Sqlite,
    SavedDone,
    true,
    true
);
merge_cut_test!(
    sqlite_exit_with_a_review_finish_saved_with_a_waiting_cancel,
    Sqlite,
    SavedReview,
    false,
    true
);
merge_cut_test!(
    sqlite_exit_with_a_review_finish_saved_with_a_waiting_cancel_and_reassignment,
    Sqlite,
    SavedReview,
    true,
    true
);
merge_cut_test!(
    sqlite_exit_after_the_finish_with_a_waiting_cancel,
    Sqlite,
    Applied,
    false,
    true
);
merge_cut_test!(
    sqlite_exit_after_the_finish_with_a_waiting_cancel_and_reassignment,
    Sqlite,
    Applied,
    true,
    true
);

/// Run the real task to its end with one seam of its completion set.
async fn merge_with(store: Store, seam: fn(&Control)) -> (usize, TaskStatus, Option<String>) {
    let fixture = NativeFixture::new();
    let stored: Arc<OnceLock<Arc<dyn Storage>>> = Default::default();
    let installed = stored.clone();
    let calls = Arc::new(Calls::default());
    let watched = calls.clone();
    let probe = BoundProbe::installing(
        move |deps, spool| {
            assert!(installed.set(deps.storage.clone()).is_ok());
            deps.workspace = Arc::new(Watched {
                inner: deps.workspace.clone(),
                calls: watched,
                boundary: None,
            });
            spool
        },
        |_| {},
    );
    probe.controls.lock().unwrap().insert(
        ORIGINAL_TASK.into(),
        Box::new(move |control: &Arc<Control>| seam(control)),
    );
    let data = fixture.acquire();
    let built = fixture.build(store, data, probe, None).await;
    let storage = stored.get().unwrap().clone();
    seed(storage.as_ref()).await;
    let job = built
        .lifecycle()
        .dispatch(child_request(ORIGINAL_TASK))
        .await
        .unwrap();
    let _ = job.wait().await;
    let after = rows(storage.as_ref(), None).await;
    let status = task(&after, ORIGINAL_TASK).status;
    let error = only_run(&after).error.clone();
    let merges = calls.counts()[1];
    built.close().await;
    (merges, status, error)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_runtime_without_the_warning_write_refuses_the_worktree_merge() {
    let (merges, status, error) = merge_with(Store::File, without_the_fallback).await;
    assert_eq!((merges, status), (0, TaskStatus::Review), "{error:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_sqlite_composition_installs_the_synced_warning_write() {
    let (merges, status, error) = merge_with(Store::Sqlite, without_the_fallback).await;
    assert_eq!((merges, status), (1, TaskStatus::Done), "{error:?}");
    assert_eq!(error, None, "the finish replaces the warning");
}

/// Takes the test fallback of the warning write away, so that only a
/// composition's own seam can admit the merge.
fn without_the_fallback(control: &Control) {
    control
        .seams
        .merge_markers_absent
        .store(true, Ordering::SeqCst);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_completion_without_the_gate_makes_no_merge() {
    let (merges, status, error) = merge_with(Store::Sqlite, |control| {
        control
            .seams
            .completion_ungated
            .store(true, Ordering::SeqCst);
    })
    .await;
    assert_eq!((merges, status), (0, TaskStatus::Review), "{error:?}");
    assert_eq!(error, None, "no warning without the gate");
}

/// Git that is held until the test lets it run.
struct ParkedMerge {
    inner: Arc<dyn TaskWorkspaceManager>,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    fails: Option<GitFailure>,
}

/// How a released merge fails, if it does.
#[derive(Clone, Copy, Debug)]
enum GitFailure {
    Error,
    Conflict,
    MissingIdentity,
}

#[async_trait::async_trait]
impl TaskWorkspaceManager for ParkedMerge {
    async fn prepare_for_task(
        &self,
        task: &Task,
        agent: &Agent,
        config: &OrchestratorConfig,
    ) -> orch_core::Result<LocalWorkspace> {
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
        self.entered.notify_one();
        self.release.notified().await;
        match self.fails {
            Some(GitFailure::Error) => Err(orch_core::Error::other("synthetic Git failure")),
            Some(GitFailure::Conflict) => Ok(MergeResult::Conflict {
                conflict_info: "synthetic Git conflict".into(),
            }),
            Some(GitFailure::MissingIdentity) => Err(orch_core::Error::WorkspaceMergeIdentity {
                branch: branch.to_owned(),
            }),
            None => self.inner.merge_back_for_task(task, branch).await,
        }
    }

    async fn cleanup_for_task(&self, task: &str, branch: Option<&str>) -> orch_core::Result<()> {
        self.inner.cleanup_for_task(task, branch).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn project_git_identity_refusal_settles_review_without_pausing_admission() {
    let fixture = NativeFixture::new();
    let stored: Arc<OnceLock<Arc<dyn Storage>>> = Default::default();
    let installed = stored.clone();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let (git_entered, git_release) = (entered.clone(), release.clone());
    let probe = BoundProbe::installing(
        move |deps, spool| {
            assert!(installed.set(deps.storage.clone()).is_ok());
            deps.workspace = Arc::new(ParkedMerge {
                inner: deps.workspace.clone(),
                entered: git_entered,
                release: git_release,
                fails: Some(GitFailure::MissingIdentity),
            });
            spool
        },
        |_| {},
    );
    let built = fixture
        .build(Store::Sqlite, fixture.acquire(), probe, None)
        .await;
    let storage = stored.get().expect("storage handle");
    seed(storage.as_ref()).await;
    let job = built
        .lifecycle()
        .dispatch(child_request(ORIGINAL_TASK))
        .await
        .expect("dispatch the invented task");
    tokio::time::timeout(HANG_GUARD, entered.notified())
        .await
        .expect("merge attempted");
    let parked = rows(storage.as_ref(), None).await;
    assert!(only_run(&parked).pending_workspace_merge().is_some());
    release.notify_one();
    assert!(
        !tokio::time::timeout(HANG_GUARD, job.wait())
            .await
            .expect("completion settles")
            .expect("worker returned")
            .failed()
    );
    drop(
        built
            .lifecycle()
            .admit_task_claim(BYSTANDER)
            .await
            .expect("claim check answered")
            .expect("unrelated task admission stays open"),
    );
    let after = rows(storage.as_ref(), None).await;
    let finished = task(&after, ORIGINAL_TASK);
    assert_eq!(finished.status, TaskStatus::Review);
    let proof = finished.proof.as_ref().expect("task proof retained");
    let branch = proof.branch.as_ref().expect("task branch retained");
    let summary = proof
        .agent_summary
        .as_deref()
        .expect("visible recovery instructions");
    assert!(summary.starts_with(orch_core::error::WORKSPACE_MERGE_IDENTITY_PREFIX));
    assert!(summary.contains(&format!("git merge --no-ff refs/heads/{branch}")));
    let run = only_run(&after);
    assert_eq!(run.status, RunStatus::Succeeded);
    assert!(
        run.error
            .as_deref()
            .expect("identity diagnostic")
            .starts_with(orch_core::error::WORKSPACE_MERGE_IDENTITY_PREFIX)
    );
    let refusal = orch_core::Error::WorkspaceMergeIdentity {
        branch: branch.to_owned(),
    }
    .to_string();
    assert_eq!(run.error.as_deref(), Some(refusal.as_str()));
    assert_eq!(
        crate::peer_facade::inbound::derive_outcome(finished, Some(run)),
        Some(orch_core::remote::RemoteOutcome::IntegrationFailed {
            info: summary.into(),
            summary: summary.into(),
        })
    );
    assert!(after.leases.is_empty());
    assert_eq!(after.retries, [None, None]);
    assert!(
        after
            .pending
            .iter()
            .all(|intent| !matches!(intent.payload, IntentPayload::WorkspaceRemove { .. }))
    );
    assert!(Path::new(finished.workspace.as_ref().expect("work folder retained")).is_dir());
    built.close().await;
}

/// #1591 condition b: a cancel that waits out a merge is told what happened and
/// does not cancel. A renewed one does, and the warning stays on the run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_waiting_on_a_merge_is_answered_with_the_warning() {
    use crate::orchestrator::lifecycle_v2::cancel;

    let fixture = NativeFixture::new();
    let stored: Arc<OnceLock<Arc<dyn Storage>>> = Default::default();
    let installed = stored.clone();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let (git_entered, git_release) = (entered.clone(), release.clone());
    let probe = BoundProbe::installing(
        move |deps, spool| {
            assert!(installed.set(deps.storage.clone()).is_ok());
            deps.workspace = Arc::new(ParkedMerge {
                inner: deps.workspace.clone(),
                entered: git_entered,
                release: git_release,
                fails: None,
            });
            spool
        },
        |_| {},
    );
    let data = fixture.acquire();
    let built = fixture.build(Store::Sqlite, data, probe, None).await;
    let storage = stored.get().unwrap().clone();
    seed(storage.as_ref()).await;
    let order = |key: &str| {
        let mut order = cancel::Order::from(cancel::Request {
            task: ORIGINAL_TASK.into(),
            revision: orch_core::store::Revision::ONE,
            key: key.into(),
        });
        order.revision = None;
        order
    };
    let job = built
        .lifecycle()
        .dispatch(child_request(ORIGINAL_TASK))
        .await
        .unwrap();
    tokio::time::timeout(HANG_GUARD, entered.notified())
        .await
        .expect("Git is entered");
    let warned = rows(storage.as_ref(), None).await;
    let warning = only_run(&warned).error.clone().expect("warned before Git");

    require_lint(storage.as_ref()).await;

    let mut waiting = Box::pin(
        built
            .lifecycle()
            .cancel_unleased(order("synthetic-waiting-cancel")),
    );
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(500), &mut waiting)
            .await
            .is_err(),
        "the cancel waits for the completion gate"
    );
    release.notify_one();
    let (answer, _) = tokio::time::timeout(HANG_GUARD, async { tokio::join!(waiting, job.wait()) })
        .await
        .expect("both settle");
    let expected = cancel::Outcome::MergeConflict(format!("Task is review; {warning}"));
    assert_eq!(answer.unwrap(), expected);
    let after = rows(storage.as_ref(), None).await;
    assert_eq!(task(&after, ORIGINAL_TASK).status, TaskStatus::Review);
    let kept = only_run(&after).error.clone().expect("the warning stays");
    assert!(kept.starts_with(&warning), "{kept}");

    let resent = built
        .lifecycle()
        .cancel_unleased(order("synthetic-waiting-cancel"))
        .await
        .unwrap();
    assert_eq!(resent, expected, "the same key is the same request");
    let renewed = built
        .lifecycle()
        .cancel_unleased(order("synthetic-renewed-cancel"))
        .await
        .unwrap();
    assert_eq!(renewed, cancel::Outcome::Cancelled);
    let cancelled = rows(storage.as_ref(), None).await;
    assert_eq!(
        task(&cancelled, ORIGINAL_TASK).status,
        TaskStatus::Cancelled
    );
    assert_eq!(only_run(&cancelled).error.as_deref(), Some(kept.as_str()));
    built.close().await;
}

/// A warning write that fails as any unproven COMMIT does, with or without
/// its row having reached the store.
struct UnprovenMarkers(Option<Arc<dyn Storage>>);

#[async_trait::async_trait]
impl crate::orchestrator::lifecycle_v2::completion::MergeMarkers for UnprovenMarkers {
    async fn write_synced(
        &self,
        caller: Caller,
        work: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        if let Some(storage) = &self.0 {
            storage
                .transaction(caller, Lane::Entities, move |unit| work(unit))
                .await?;
        }
        Err(StoreError::Unrepresentable)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unproven_merge_warning_makes_no_git_call() {
    for stored_row in [false, true] {
        let fixture = NativeFixture::new();
        let stored: Arc<OnceLock<Arc<dyn Storage>>> = Default::default();
        let installed = stored.clone();
        let calls = Arc::new(Calls::default());
        let watched = calls.clone();
        let probe = BoundProbe::installing(
            move |deps, spool| {
                assert!(installed.set(deps.storage.clone()).is_ok());
                deps.workspace = Arc::new(Watched {
                    inner: deps.workspace.clone(),
                    calls: watched,
                    boundary: None,
                });
                spool
            },
            |_| {},
        );
        let data = fixture.acquire();
        let built = fixture.build(Store::File, data, probe, None).await;
        let storage = stored.get().expect("the stored storage handle").clone();
        built.lifecycle().mark_merges(Arc::new(UnprovenMarkers(
            stored_row.then(|| storage.clone()),
        )));
        seed(storage.as_ref()).await;
        let job = built
            .lifecycle()
            .dispatch(child_request(ORIGINAL_TASK))
            .await
            .expect("the step succeeds");
        let _ = job.wait().await;
        let after = rows(storage.as_ref(), None).await;
        // No merge, and the workspace is not removed.
        assert_eq!(calls.counts()[1..], [0, 0], "stored: {stored_row}");
        assert_eq!(task(&after, ORIGINAL_TASK).status, TaskStatus::Review);
        let error = only_run(&after).error.as_deref();
        assert_eq!(
            error.is_some_and(|e| e.starts_with(orch_domain::Run::MERGE_STARTED_PREFIX)),
            stored_row,
            "a stored row keeps its warning: {error:?}"
        );
        built.close().await;
    }
}

/// #1591: a warning that SQLite commits without a receipt admits no merge. The
/// workspace is kept and the task goes to Review. With its receipt the same
/// write lets the merge run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sqlite_merge_warning_without_its_settlement_makes_no_git_call() {
    for lost in [true, false] {
        let fixture = NativeFixture::new();
        let stored: Arc<OnceLock<Arc<dyn Storage>>> = Default::default();
        let installed = stored.clone();
        let calls = Arc::new(Calls::default());
        let watched = calls.clone();
        let probe = BoundProbe::installing(
            move |deps, spool| {
                assert!(installed.set(deps.storage.clone()).is_ok());
                deps.workspace = Arc::new(Watched {
                    inner: deps.workspace.clone(),
                    calls: watched,
                    boundary: None,
                });
                spool
            },
            |_| {},
        );
        let built = fixture
            .build(Store::Sqlite, fixture.acquire(), probe.clone(), None)
            .await;
        let storage = stored.get().expect("the stored storage handle").clone();
        let Built::Sqlite(sqlite) = &built else {
            panic!("a SQLite composition");
        };
        let markers = if lost {
            merge_markers_without_settlement(sqlite.storage.clone())
        } else {
            sqlite.storage.clone()
        };
        probe.controls.lock().expect("the controls").insert(
            ORIGINAL_TASK.into(),
            Box::new(move |control: &Arc<Control>| {
                assert!(control.seams.merge_markers_held.set(markers).is_ok());
            }),
        );
        seed(storage.as_ref()).await;
        let job = built
            .lifecycle()
            .dispatch(child_request(ORIGINAL_TASK))
            .await
            .expect("the step succeeds");
        let _ = job.wait().await;
        let after = rows(storage.as_ref(), None).await;
        let run = only_run(&after);
        let status = task(&after, ORIGINAL_TASK).status;
        let kept = Path::new(&run.workspace_path).is_dir();
        // Merge and removal.
        let git = [calls.counts()[1], calls.counts()[2]];
        if lost {
            assert_eq!((git, status, kept), ([0, 0], TaskStatus::Review, true));
            assert!(
                run.error.as_deref().is_some_and(|error| {
                    error.starts_with(orch_domain::Run::MERGE_STARTED_PREFIX)
                }),
                "the committed warning stays: {:?}",
                run.error
            );
        } else {
            assert_eq!((git, status, kept), ([1, 1], TaskStatus::Done, false));
            assert_eq!(run.error, None, "the finish replaces the warning");
        }
        built.close().await;
    }
}

/// Where the completion is held while something else asks to end the run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HeldAt {
    /// The child still runs, so the completion holds no gate.
    Child,
    /// Before the completion admits the merge.
    Admission,
    /// The merge is admitted and the warning is not stored.
    Warning,
    /// The warning is stored and Git has not run.
    Git,
}

#[derive(Default)]
struct Hold {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl Hold {
    async fn here(&self) {
        self.entered.notify_one();
        self.release.notified().await;
    }
}

struct HeldChanges {
    inner: Arc<dyn TaskWorkspaceManager>,
    hold: Option<Arc<Hold>>,
    git: Option<Arc<Hold>>,
    merges: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl TaskWorkspaceManager for HeldChanges {
    async fn prepare_for_task(
        &self,
        task: &Task,
        agent: &Agent,
        config: &OrchestratorConfig,
    ) -> orch_core::Result<LocalWorkspace> {
        self.inner.prepare_for_task(task, agent, config).await
    }

    async fn changed_files_for_task(
        &self,
        task: &str,
        branch: &str,
    ) -> orch_core::Result<Vec<String>> {
        if let Some(hold) = &self.hold {
            hold.here().await;
        }
        self.inner.changed_files_for_task(task, branch).await
    }

    async fn merge_back_for_task(
        &self,
        task: &str,
        branch: &str,
    ) -> orch_core::Result<MergeResult> {
        self.merges.fetch_add(1, Ordering::SeqCst);
        if let Some(hold) = &self.git {
            hold.here().await;
        }
        self.inner.merge_back_for_task(task, branch).await
    }

    async fn cleanup_for_task(&self, task: &str, branch: Option<&str>) -> orch_core::Result<()> {
        self.inner.cleanup_for_task(task, branch).await
    }
}

struct HeldMarkers {
    inner: Arc<dyn crate::orchestrator::lifecycle_v2::completion::MergeMarkers>,
    hold: Arc<Hold>,
}

#[async_trait::async_trait]
impl crate::orchestrator::lifecycle_v2::completion::MergeMarkers for HeldMarkers {
    async fn write_synced(
        &self,
        caller: Caller,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        self.hold.here().await;
        self.inner.write_synced(caller, work, evidence).await
    }
}

/// The write of a composition that has no synced one, as the File store.
struct DaemonWrite(Arc<dyn Storage>);

#[async_trait::async_trait]
impl crate::orchestrator::lifecycle_v2::completion::MergeMarkers for DaemonWrite {
    async fn write_synced(
        &self,
        caller: Caller,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        self.0
            .write_daemon_owned(caller, Lane::Entities, work, evidence)
            .await
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ender {
    Cancel,
    /// A cancel whose merge ends the task Done.
    CancelDone,
    Shutdown,
    AgentStop,
    Pause,
    Expiry,
}

/// What the ending request answered.
#[derive(Debug)]
enum Ended {
    Cancel(crate::orchestrator::lifecycle_v2::cancel::Outcome),
    Shutdown(StopCounts),
    AgentStop(bool),
    Pause(crate::orchestrator::lifecycle_v2::pause::Outcome),
    Expiry(std::result::Result<(), String>),
}

/// What the lifecycle's shutdown report says.
#[derive(Debug, PartialEq)]
struct StopCounts {
    completed: usize,
    failed: usize,
    restart_remaining: usize,
    /// Runs, finishes and disposals not known to have ended clean.
    unsettled: [bool; 3],
}

/// What a shutdown reports at each cut and what it leaves of the task: its
/// status, attempts and run status. This is the lifecycle's own shutdown, with
/// no Stop armed, so a run it ends is cancelled. Once the merge is admitted the
/// task ends Done, and the removal of its workspace is still owed: the report
/// counts no completed run and a disposal not settled. No lease or retry stays.
fn after_shutdown(at: HeldAt) -> (StopCounts, TaskStatus, u32, RunStatus) {
    let counts = |completed, disposal_owed| StopCounts {
        completed,
        failed: 0,
        restart_remaining: 0,
        unsettled: [false, false, disposal_owed],
    };
    match at {
        HeldAt::Child => (
            counts(1, false),
            TaskStatus::Cancelled,
            1,
            RunStatus::Cancelled,
        ),
        HeldAt::Admission => (
            counts(1, false),
            TaskStatus::Cancelled,
            1,
            RunStatus::Succeeded,
        ),
        HeldAt::Warning | HeldAt::Git => {
            (counts(0, true), TaskStatus::Done, 1, RunStatus::Succeeded)
        }
    }
}

const ORDER_GOAL: &str = "gol_synthetic_order";

/// Put the task under a goal of its agent, so that the goal can be paused.
async fn own_by_goal(storage: &dyn Storage) {
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            unit.create(Entity::Goal(Box::new(orch_domain::Goal {
                id: ORDER_GOAL.into(),
                title: "synthetic".into(),
                description: String::new(),
                status: orch_domain::GoalStatus::Active,
                assignee: Some(child_request(ORIGINAL_TASK).agent),
                created_at: "2026-01-01T00:00:00.000Z".into(),
                updated_at: None,
            })))?;
            let row = unit.get(EntityKind::Task, ORIGINAL_TASK)?.unwrap();
            let Entity::Task(mut task) = row.entity else {
                unreachable!()
            };
            task.goal_id = Some(ORDER_GOAL.into());
            unit.update(Entity::Task(task), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
}

/// Keep the child running until the test makes `go` in its home.
async fn hold_the_child(storage: &dyn Storage) {
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            let id = child_request(ORIGINAL_TASK).agent;
            let row = unit.get(EntityKind::Agent, &id)?.unwrap();
            let Entity::Agent(mut agent) = row.entity else {
                unreachable!()
            };
            let command = agent.config.command.take().unwrap();
            agent.config.command = Some(format!(
                "while [ ! -f \"$HOME/go\" ]; do /bin/sleep 0.04; done\n{command}"
            ));
            unit.update(Entity::Agent(agent), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
}

/// The one run is Running with its process recorded.
async fn child_running(storage: &dyn Storage) {
    tokio::time::timeout(HANG_GUARD, async {
        loop {
            let found = rows(storage, None).await;
            if let [row] = found.runs.as_slice()
                && let Entity::Run(run) = &row.entity
                && run.status == RunStatus::Running
                && run.pid.is_some()
            {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the child runs");
}

/// A lease that has run out, so that expiry judges it.
async fn expire_the_lease(storage: &dyn Storage) {
    storage
        .transaction(caller(), Lane::Claims, |unit| {
            let lease = unit.get_lease(ORIGINAL_TASK)?.expect("the lease");
            unit.renew_lease(ORIGINAL_TASK, &lease.lineage, lease.epoch, 0)?;
            Ok(())
        })
        .await
        .unwrap();
}

/// A request that ends the run while the child still runs wins and no Git runs.
/// Once the completion holds the gate, a cancel, an agent stop and a pause wait
/// behind it and expiry leaves the run to its worker, so the merge runs and its
/// finish decides the task. A shutdown stops only a merge not yet admitted.
async fn end_while_completing(store: Store, at: HeldAt, ender: Ender) {
    use crate::maintenance::handlers::LeaseExpiry;
    use crate::orchestrator::lifecycle_v2::{cancel, pause};

    let fixture = NativeFixture::new();
    let stored: Arc<OnceLock<Arc<dyn Storage>>> = Default::default();
    let installed = stored.clone();
    let hold = Arc::new(Hold::default());
    let merges = Arc::new(AtomicUsize::new(0));
    let (changes, git, counted) = (
        (at == HeldAt::Admission).then(|| hold.clone()),
        (at == HeldAt::Git).then(|| hold.clone()),
        merges.clone(),
    );
    let probe = BoundProbe::installing(
        move |deps, spool| {
            assert!(installed.set(deps.storage.clone()).is_ok());
            deps.workspace = Arc::new(HeldChanges {
                inner: deps.workspace.clone(),
                hold: changes,
                git,
                merges: counted,
            });
            spool
        },
        |_| {},
    );
    let data = fixture.acquire();
    let built = fixture.build(store, data, probe.clone(), None).await;
    let storage = stored.get().unwrap().clone();
    let sqlite = match &built {
        Built::Sqlite(sqlite) => Some(sqlite.storage.clone()),
        Built::File(_) => None,
    };
    if at == HeldAt::Warning {
        let held = Arc::new(HeldMarkers {
            inner: match &sqlite {
                Some(sqlite) => sqlite.clone(),
                None => Arc::new(DaemonWrite(storage.clone())),
            },
            hold: hold.clone(),
        });
        probe.controls.lock().unwrap().insert(
            ORIGINAL_TASK.into(),
            Box::new(move |control: &Arc<Control>| {
                assert!(control.seams.merge_markers_held.set(held).is_ok());
            }),
        );
    }
    seed(storage.as_ref()).await;
    // A criterion added once they were evaluated sends the finish to review.
    // Added while the child runs it would itself be evaluated.
    // Added before the merge is admitted it would stop the merge instead.
    let reviewed = matches!(at, HeldAt::Warning | HeldAt::Git)
        && !matches!(ender, Ender::CancelDone | Ender::Shutdown);
    if ender == Ender::Pause {
        own_by_goal(storage.as_ref()).await;
    }
    if at == HeldAt::Child {
        hold_the_child(storage.as_ref()).await;
    }
    let job = built
        .lifecycle()
        .dispatch(child_request(ORIGINAL_TASK))
        .await
        .unwrap();
    if at == HeldAt::Child {
        child_running(storage.as_ref()).await;
    } else {
        tokio::time::timeout(HANG_GUARD, hold.entered.notified())
            .await
            .expect("the completion is held");
    }
    if reviewed {
        require_lint(storage.as_ref()).await;
    }
    let mut ending = Box::pin(async {
        match ender {
            Ender::Cancel | Ender::CancelDone => Ended::Cancel(
                built
                    .lifecycle()
                    .cancel_unleased(unrevised_cancel("synthetic-ordered-cancel"))
                    .await
                    .unwrap(),
            ),
            Ender::Shutdown => {
                let report = built.lifecycle().shutdown().await;
                Ended::Shutdown(StopCounts {
                    completed: report.completed(),
                    failed: report.failed(),
                    restart_remaining: report.restart_remaining(),
                    unsettled: [
                        report.runs_unsettled(),
                        report.finishes_unsettled(),
                        report.disposals_unsettled(),
                    ],
                })
            }
            Ender::AgentStop => {
                let attempt = built
                    .lifecycle()
                    .stop_agent(
                        sqlite.clone().expect("agent stop needs SQLite"),
                        caller(),
                        child_request(ORIGINAL_TASK).agent,
                        Box::new(|_| Ok(())),
                    )
                    .await;
                Ended::AgentStop(attempt.is_ok_and(|attempt| attempt.result.is_ok()))
            }
            Ender::Pause => Ended::Pause(
                built
                    .lifecycle()
                    .pause_goal(pause::Request {
                        goal: ORDER_GOAL.into(),
                        revision: orch_core::store::Revision::ONE,
                        key: "synthetic-ordered-pause".into(),
                    })
                    .await
                    .unwrap(),
            ),
            Ender::Expiry => {
                expire_the_lease(storage.as_ref()).await;
                let expiry = built
                    .lifecycle()
                    .timer_expiry(
                        sqlite.clone().expect("expiry needs SQLite"),
                        tokio_util::sync::CancellationToken::new(),
                    )
                    .await
                    .unwrap();
                Ended::Expiry(expiry.pass().await.map(drop).map_err(|e| format!("{e:?}")))
            }
        }
    });
    let early = tokio::time::timeout(std::time::Duration::from_millis(2_000), &mut ending)
        .await
        .ok();
    // Behind the completion gate every request waits. With a running child it
    // is answered at once.
    assert_eq!(
        early.is_none(),
        at != HeldAt::Child,
        "{at:?}/{ender:?}: {early:?}"
    );
    if at == HeldAt::Child {
        // A request that left the child alone lets it finish and merge.
        std::fs::write(fixture.root_path().join("go"), "go").unwrap();
    } else {
        hold.release.notify_one();
    }
    let answer = tokio::time::timeout(HANG_GUARD, async {
        let answer = match early {
            Some(answer) => answer,
            None => ending.await,
        };
        let _ = job.wait().await;
        answer
    })
    .await
    .expect("both settle");
    let after = rows(storage.as_ref(), None).await;
    let run = only_run(&after);
    let status = task(&after, ORIGINAL_TASK).status;
    let label = format!("{at:?}/{ender:?}: {status:?} {:?} {answer:?}", run.error);
    let warned = run
        .error
        .as_deref()
        .is_some_and(|error| error.starts_with(orch_domain::Run::MERGE_STARTED_PREFIX));
    // Before the gate, only a request that ends the run keeps Git from running.
    let stopped = at == HeldAt::Child
        && matches!(
            ender,
            Ender::Cancel | Ender::CancelDone | Ender::AgentStop | Ender::Shutdown
        )
        || at == HeldAt::Admission && ender == Ender::Shutdown;
    assert_eq!(
        merges.load(Ordering::SeqCst),
        usize::from(!stopped),
        "{label}"
    );
    assert_eq!(warned, !stopped && status != TaskStatus::Done, "{label}");
    if !stopped {
        assert_ne!(status, TaskStatus::Cancelled, "{label}");
        assert_ne!(run.status, RunStatus::Cancelled, "{label}");
    }
    let merged_into = if at == HeldAt::Child {
        TaskStatus::Done
    } else {
        TaskStatus::Review
    };
    match &answer {
        Ended::Cancel(outcome) if stopped => {
            assert_eq!(*outcome, cancel::Outcome::Cancelled, "{label}");
            assert_eq!(status, TaskStatus::Cancelled, "{label}");
        }
        // With no criterion added the merge ends the task Done.
        Ended::Cancel(outcome) if ender == Ender::CancelDone || at == HeldAt::Admission => {
            assert_eq!(status, TaskStatus::Done, "{label}");
            assert_eq!(*outcome, cancel::Outcome::NotCancellable, "{label}");
        }
        Ended::Cancel(outcome) => {
            let warning = run.error.as_deref().and_then(|error| error.lines().next());
            let warning = warning.expect("the warning stays");
            assert_eq!(
                *outcome,
                cancel::Outcome::MergeConflict(format!("Task is review; {warning}")),
                "{label}"
            );
        }
        Ended::AgentStop(done) => {
            assert!(*done, "{label}");
            let expected = if stopped {
                TaskStatus::Failed
            } else {
                merged_into
            };
            assert_eq!(status, expected, "{label}");
        }
        Ended::Pause(outcome) => {
            assert_eq!(*outcome, pause::Outcome::Paused, "{label}");
            assert_eq!(status, merged_into, "{label}");
        }
        // The pass renews a live worker's lease first, so it fails closed on
        // one that ran out under a child that still runs.
        Ended::Expiry(pass) => {
            assert_eq!(pass.is_err(), at == HeldAt::Child, "{label}");
            assert_eq!(status, merged_into, "{label}");
        }
        Ended::Shutdown(counts) => {
            let (expected, left, attempts, ended) = after_shutdown(at);
            assert_eq!(counts, &expected, "{label}");
            assert_eq!(
                (status, task(&after, ORIGINAL_TASK).attempts, run.status),
                (left, attempts, ended),
                "{label}"
            );
            assert!(after.leases.is_empty(), "{label}");
            assert_eq!(after.retries, [None, None], "{label}");
        }
    }
    built.close().await;
}

macro_rules! order_test {
    ($name:ident, $store:ident, $at:ident, $ender:ident) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $name() {
            end_while_completing(Store::$store, HeldAt::$at, Ender::$ender).await;
        }
    };
}

order_test!(a_cancel_before_the_gate_stops_git, Sqlite, Child, Cancel);
order_test!(
    a_shutdown_before_the_gate_stops_git,
    Sqlite,
    Child,
    Shutdown
);
order_test!(
    an_agent_stop_before_the_gate_stops_git,
    Sqlite,
    Child,
    AgentStop
);
order_test!(
    a_pause_before_the_gate_leaves_the_run_to_merge,
    Sqlite,
    Child,
    Pause
);
order_test!(
    expiry_before_the_gate_leaves_a_supervised_run,
    Sqlite,
    Child,
    Expiry
);
order_test!(
    an_agent_stop_before_the_warning_waits_for_the_merge,
    Sqlite,
    Warning,
    AgentStop
);
order_test!(
    a_pause_before_the_warning_waits_for_the_merge,
    Sqlite,
    Warning,
    Pause
);
order_test!(
    expiry_before_the_warning_leaves_a_supervised_run,
    Sqlite,
    Warning,
    Expiry
);
order_test!(
    a_cancel_after_the_warning_waits_for_the_merge,
    Sqlite,
    Git,
    Cancel
);
order_test!(
    a_shutdown_after_the_warning_waits_for_the_merge,
    Sqlite,
    Git,
    Shutdown
);
order_test!(
    an_agent_stop_after_the_warning_waits_for_the_merge,
    Sqlite,
    Git,
    AgentStop
);
order_test!(
    a_pause_after_the_warning_waits_for_the_merge,
    Sqlite,
    Git,
    Pause
);
order_test!(
    expiry_after_the_warning_leaves_a_supervised_run,
    Sqlite,
    Git,
    Expiry
);

order_test!(
    a_cancel_waiting_on_a_done_merge_is_not_cancellable,
    Sqlite,
    Git,
    CancelDone
);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_under_the_completion_gate_waits_for_the_merge() {
    end_while_completing(Store::File, HeldAt::Admission, Ender::Cancel).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_between_admission_and_the_warning_waits_for_the_merge() {
    end_while_completing(Store::File, HeldAt::Warning, Ender::Cancel).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_before_the_merge_is_admitted_stops_git() {
    end_while_completing(Store::File, HeldAt::Admission, Ender::Shutdown).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_between_admission_and_the_warning_waits_for_the_merge() {
    end_while_completing(Store::File, HeldAt::Warning, Ender::Shutdown).await;
}

/// E861: a resend while the first cancel still waits, with or without its
/// reply, and a resend after a daemon restart, all get the same refusal. Only a
/// new key cancels.
async fn resend_a_refused_cancel(store: Store, reply_lost: bool) {
    use crate::orchestrator::lifecycle_v2::cancel;

    let fixture = NativeFixture::new();
    let stored: Arc<OnceLock<Arc<dyn Storage>>> = Default::default();
    let installed = stored.clone();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let (git_entered, git_release) = (entered.clone(), release.clone());
    let probe = BoundProbe::installing(
        move |deps, spool| {
            assert!(installed.set(deps.storage.clone()).is_ok());
            deps.workspace = Arc::new(ParkedMerge {
                inner: deps.workspace.clone(),
                entered: git_entered,
                release: git_release,
                fails: None,
            });
            spool
        },
        |_| {},
    );
    let built = fixture.build(store, fixture.acquire(), probe, None).await;
    let storage = stored.get().unwrap().clone();
    seed(storage.as_ref()).await;
    let job = built
        .lifecycle()
        .dispatch(child_request(ORIGINAL_TASK))
        .await
        .unwrap();
    tokio::time::timeout(HANG_GUARD, entered.notified())
        .await
        .expect("Git is entered");
    let warning = only_run(&rows(storage.as_ref(), None).await)
        .error
        .clone()
        .expect("warned before Git");
    require_lint(storage.as_ref()).await;

    let send = || {
        Box::pin(
            built
                .lifecycle()
                .cancel_unleased(unrevised_cancel("synthetic-resent-cancel")),
        )
    };
    let brief = std::time::Duration::from_millis(500);
    let mut first = send();
    assert!(tokio::time::timeout(brief, &mut first).await.is_err());
    let first = (!reply_lost).then_some(first);
    let mut second = send();
    assert!(tokio::time::timeout(brief, &mut second).await.is_err());
    release.notify_one();
    let expected = cancel::Outcome::MergeConflict(format!("Task is review; {warning}"));
    tokio::time::timeout(HANG_GUARD, async {
        if let Some(first) = first {
            let (first, second, _) = tokio::join!(first, second, job.wait());
            assert_eq!(first.unwrap(), expected);
            assert_eq!(second.unwrap(), expected);
        } else {
            let (second, _) = tokio::join!(second, job.wait());
            assert_eq!(second.unwrap(), expected);
        }
    })
    .await
    .expect("every cancel settles");
    let refused = rows(storage.as_ref(), None).await;
    assert_eq!(task(&refused, ORIGINAL_TASK).status, TaskStatus::Review);
    built.close().await;
    drop((storage, stored));

    let restarted = restart(&fixture, store, &only_run(&refused).id).await;
    assert_eq!(restarted.calls.counts()[..2], [0, 0]);
    let answer = |key: &str| {
        restarted
            .built
            .lifecycle()
            .cancel_unleased(unrevised_cancel(key))
    };
    assert_eq!(
        answer("synthetic-resent-cancel").await.unwrap(),
        expected,
        "the stored refusal survives the restart"
    );
    assert_eq!(
        answer("synthetic-cancel-of-review").await.unwrap(),
        cancel::Outcome::Cancelled
    );
    restarted.built.close().await;
    let after = cold_rows(store, &fixture).await;
    assert_eq!(task(&after, ORIGINAL_TASK).status, TaskStatus::Cancelled);
    assert_eq!(only_run(&after).error, only_run(&refused).error);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_concurrent_resends_of_a_refused_cancel_agree_across_a_restart() {
    resend_a_refused_cancel(Store::File, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_concurrent_resends_of_a_refused_cancel_agree_across_a_restart() {
    resend_a_refused_cancel(Store::Sqlite, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_a_resend_after_a_dropped_waiting_cancel_gets_the_refusal() {
    resend_a_refused_cancel(Store::Sqlite, true).await;
}

/// A reaped worker takes a Cancelled row as its task's cancel only without an
/// error, so a run closed with the merge warning is never read as one.
#[test]
fn a_closed_run_with_the_merge_warning_is_not_a_task_cancel() {
    let lease = Lease {
        task: "task".into(),
        agent: "agent".into(),
        run: "run".into(),
        lineage: "synthetic".into(),
        epoch: 1,
        expires_at: 0,
    };
    let read = |error: Option<String>| {
        let mut run = orch_core::test_support::make_run();
        run.task_id = "task".into();
        run.agent_id = "agent".into();
        run.status = RunStatus::Cancelled;
        run.error = error;
        let row = Record {
            entity: Entity::Run(Box::new(run)),
            revision: orch_core::store::Revision::ONE,
            position: 0,
        };
        super::super::is_cancelled_run(Some(row), &lease)
    };
    assert!(read(None));
    assert!(!read(Some(format!(
        "{}branch synthetic",
        orch_domain::Run::MERGE_STARTED_PREFIX
    ))));
}

/// Long enough for an answer that waits for nothing.
const PROMPT: std::time::Duration = std::time::Duration::from_secs(5);

/// #1591: the exception for a waiting cancel is not one for every cancel that
/// sees a run. One that arrives after admission closed is refused though the
/// gate is held, also while its task's run is live.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fresh_cancel_of_a_live_run_is_refused_without_the_gate() {
    use crate::orchestrator::lifecycle_v2::cancel;

    let fixture = NativeFixture::new();
    let stored: Arc<OnceLock<Arc<dyn Storage>>> = Default::default();
    let installed = stored.clone();
    let probe = BoundProbe::installing(
        move |deps, spool| {
            assert!(installed.set(deps.storage.clone()).is_ok());
            spool
        },
        |_| {},
    );
    let built = fixture
        .build(Store::Sqlite, fixture.acquire(), probe, None)
        .await;
    let storage = stored.get().expect("the stored storage handle").clone();
    seed(storage.as_ref()).await;
    hold_the_child(storage.as_ref()).await;
    let job = built
        .lifecycle()
        .dispatch(child_request(ORIGINAL_TASK))
        .await
        .expect("the step succeeds");
    child_running(storage.as_ref()).await;

    let gate = built.lifecycle().switch_gate().await;
    built.lifecycle().fail_admission();
    let order = unrevised_cancel("synthetic-fresh-cancel");
    let seen = order.seen.clone();
    let fresh = tokio::time::timeout(PROMPT, built.lifecycle().cancel_unleased(order))
        .await
        .expect("a fresh cancel does not wait for the gate");
    assert!(
        matches!(fresh, Err(cancel::Error::Admission(_))),
        "{fresh:?}"
    );
    assert!(seen.waiting_run.get().is_some(), "the cancel saw the run");

    drop(gate);
    std::fs::write(fixture.root_path().join("go"), "go").expect("release the child");
    tokio::time::timeout(HANG_GUARD, job.wait())
        .await
        .expect("the worker returns")
        .expect("the completion");
    built.close().await;
}

/// What happens to the waiting cancel once Git has failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FailedMerge {
    Answered,
    /// Its refusal commits and the answer never arrives.
    ReplyLost,
    /// Stop arrives while it still waits.
    StopWhileWaiting,
    /// Stop arrives after its refusal is stored.
    StopAfterRefusal,
}

/// A writer that commits the cancel's unit and then loses its answer.
fn losing_writer(storage: Arc<dyn Storage>) -> crate::orchestrator::lifecycle_v2::cancel::Writer {
    Arc::new(move |caller, work| {
        let storage = storage.clone();
        Box::pin(async move {
            storage
                .transaction(caller, Lane::Entities, move |unit| work(unit))
                .await?;
            Err(StoreError::Backend(orch_core::Error::other(
                "synthetic lost reply",
            )))
        })
    })
}

/// A test holder queued ahead of the waiting cancel keeps it off the gate until
/// the worker has returned. It then sees either a settled conflict with admission
/// open or the warning with the fatal admission fence already in effect.
async fn refuse_after_failed_git(store: Store, git: GitFailure, keyed: bool, then: FailedMerge) {
    use crate::orchestrator::lifecycle_v2::cancel;

    const KEY: &str = "synthetic-failed-merge-cancel";
    let fixture = NativeFixture::new();
    let stored: Arc<OnceLock<Arc<dyn Storage>>> = Default::default();
    let installed = stored.clone();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let (git_entered, git_release) = (entered.clone(), release.clone());
    let probe = BoundProbe::installing(
        move |deps, spool| {
            assert!(installed.set(deps.storage.clone()).is_ok());
            deps.workspace = Arc::new(ParkedMerge {
                inner: deps.workspace.clone(),
                entered: git_entered,
                release: git_release,
                fails: Some(git),
            });
            spool
        },
        |_| {},
    );
    let built = fixture.build(store, fixture.acquire(), probe, None).await;
    let storage = stored.get().expect("the stored storage handle").clone();
    seed(storage.as_ref()).await;
    let job = built
        .lifecycle()
        .dispatch(child_request(ORIGINAL_TASK))
        .await
        .expect("the step succeeds");
    tokio::time::timeout(HANG_GUARD, entered.notified())
        .await
        .expect("Git is entered");
    let warning = only_run(&rows(storage.as_ref(), None).await)
        .error
        .clone()
        .expect("warned before Git");
    let order = |key: Option<&str>| {
        let mut order = unrevised_cancel(key.unwrap_or("unused"));
        if key.is_none() {
            order.key = None;
        }
        order
    };

    let brief = std::time::Duration::from_millis(500);
    let mut holder = Box::pin(built.lifecycle().switch_gate());
    assert!(tokio::time::timeout(brief, &mut holder).await.is_err());
    let mut first = order(keyed.then_some(KEY));
    if then == FailedMerge::ReplyLost {
        first.writer = Some(losing_writer(storage.clone()));
    }
    let mut waiting = Box::pin(built.lifecycle().cancel_unleased(first));
    assert!(tokio::time::timeout(brief, &mut waiting).await.is_err());

    release.notify_one();
    let gate = tokio::time::timeout(HANG_GUARD, holder)
        .await
        .expect("the finish gives the gate back");
    let ended = tokio::time::timeout(HANG_GUARD, job.wait())
        .await
        .expect("the worker returns");
    if matches!(git, GitFailure::Conflict) {
        let disposition = ended.expect("the completion");
        assert!(
            !disposition.failed() && !disposition.blocked(),
            "{disposition:?}"
        );
    } else {
        assert!(
            ended.expect("the completion").failed(),
            "{git:?} is the worker's failure"
        );

        // The gate is still held. A cancel that arrives now did not wait through
        // the failure, so it is refused without waiting for the gate.
        let fresh = tokio::time::timeout(
            PROMPT,
            built
                .lifecycle()
                .cancel_unleased(order(Some("synthetic-fresh-cancel"))),
        )
        .await
        .expect("a fresh cancel does not wait for the gate");
        assert!(
            matches!(fresh, Err(cancel::Error::Admission(_))),
            "{fresh:?}"
        );
    }

    let mut stopping =
        (then == FailedMerge::StopWhileWaiting).then(|| Box::pin(built.lifecycle().shutdown()));
    // Poll Stop once so that it has closed before the cancel gets the gate.
    if let Some(stop) = &mut stopping
        && tokio::time::timeout(brief, stop).await.is_ok()
    {
        stopping = None;
    }
    drop(gate);
    let answer = tokio::time::timeout(HANG_GUARD, waiting)
        .await
        .expect("the waiting cancel is answered");
    let expected = match git {
        GitFailure::Error => cancel::Outcome::MergeConflict(format!("Task is review; {warning}")),
        GitFailure::Conflict => cancel::Outcome::MergeConflict(
            "Task is review; MERGE CONFLICT: synthetic Git conflict".into(),
        ),
        GitFailure::MissingIdentity => {
            unreachable!("the identity refusal has its own admission test")
        }
    };
    match then {
        FailedMerge::Answered | FailedMerge::StopAfterRefusal => {
            assert_eq!(answer.expect("an answer"), expected);
        }
        FailedMerge::ReplyLost => {
            assert!(matches!(answer, Err(cancel::Error::Store(_))), "{answer:?}");
        }
        FailedMerge::StopWhileWaiting => assert!(
            matches!(answer, Err(cancel::Error::Admission(_))),
            "Stop keeps its own answer: {answer:?}"
        ),
    }
    if let Some(stopping) = stopping.as_mut() {
        tokio::time::timeout(HANG_GUARD, stopping)
            .await
            .expect("Stop settles");
    }
    drop(stopping);
    if then == FailedMerge::StopAfterRefusal {
        tokio::time::timeout(HANG_GUARD, built.lifecycle().shutdown())
            .await
            .expect("Stop settles");
    } else if then != FailedMerge::StopWhileWaiting && matches!(git, GitFailure::Error) {
        // The fence is closed to everything else.
        let later = built
            .lifecycle()
            .cancel_unleased(order(Some("synthetic-later-cancel")))
            .await;
        assert!(
            matches!(later, Err(cancel::Error::Admission(_))),
            "{later:?}"
        );
    }
    let refused = rows(storage.as_ref(), None).await;
    assert_eq!(task(&refused, ORIGINAL_TASK).status, TaskStatus::Review);
    assert!(refused.leases.is_empty());
    assert_eq!(refused.retries, [None, None]);
    match git {
        GitFailure::Error => {
            let kept = only_run(&refused).error.clone().expect("the warning stays");
            assert!(kept.starts_with(&warning), "{kept}");
            assert_eq!(
                task(&refused, ORIGINAL_TASK)
                    .proof
                    .as_ref()
                    .and_then(|p| p.agent_summary.as_deref()),
                Some("MERGE ERROR: synthetic Git failure")
            );
        }
        GitFailure::Conflict => {
            assert_eq!(
                only_run(&refused).error.as_deref(),
                Some("MERGE CONFLICT: synthetic Git conflict")
            );
        }
        GitFailure::MissingIdentity => {
            unreachable!("the identity refusal has its own admission test")
        }
    }
    built.close().await;
    drop((storage, stored));

    let restarted = restart(&fixture, store, &only_run(&refused).id).await;
    assert_eq!(restarted.calls.counts()[..2], [0, 0]);
    let cancel = |key: Option<&str>| restarted.built.lifecycle().cancel_unleased(order(key));
    if keyed && then != FailedMerge::StopWhileWaiting {
        assert_eq!(
            cancel(Some(KEY)).await.expect("the cancel is answered"),
            expected,
            "the same key is the same request"
        );
        assert_eq!(
            cancel(Some("synthetic-renewed-cancel"))
                .await
                .expect("the cancel is answered"),
            cancel::Outcome::Cancelled
        );
    } else {
        // Nothing was stored, so this request is the renewed intent.
        assert_eq!(
            cancel(keyed.then_some(KEY))
                .await
                .expect("the cancel is answered"),
            cancel::Outcome::Cancelled
        );
    }
    restarted.built.close().await;
    let after = cold_rows(store, &fixture).await;
    assert_eq!(task(&after, ORIGINAL_TASK).status, TaskStatus::Cancelled);
    assert_eq!(only_run(&after).error, only_run(&refused).error);
}

macro_rules! failed_merge_test {
    ($name:ident, $store:ident, $git:ident, $keyed:literal, $then:ident) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $name() {
            refuse_after_failed_git(Store::$store, GitFailure::$git, $keyed, FailedMerge::$then)
                .await;
        }
    };
}

failed_merge_test!(
    keyed_waiting_cancel_gets_the_warning_after_git_error,
    Sqlite,
    Error,
    true,
    Answered
);
failed_merge_test!(
    unkeyed_waiting_cancel_gets_the_warning_after_git_error,
    Sqlite,
    Error,
    false,
    Answered
);
failed_merge_test!(
    keyed_waiting_cancel_gets_the_warning_after_git_conflict,
    Sqlite,
    Conflict,
    true,
    Answered
);
failed_merge_test!(
    unkeyed_waiting_cancel_gets_the_warning_after_git_conflict,
    File,
    Conflict,
    false,
    Answered
);
failed_merge_test!(
    a_lost_waiting_cancel_reply_replays_after_restart,
    Sqlite,
    Error,
    true,
    ReplyLost
);
failed_merge_test!(
    stop_preserves_a_committed_waiting_cancel_refusal,
    File,
    Error,
    true,
    StopAfterRefusal
);
failed_merge_test!(
    stop_during_the_wait_keeps_its_own_answer,
    Sqlite,
    Conflict,
    true,
    StopWhileWaiting
);

failed_merge_test!(
    a_lost_waiting_conflict_reply_replays_after_restart,
    Sqlite,
    Conflict,
    true,
    ReplyLost
);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn confirmed_merge_conflict_blocks_dependent_but_allows_unrelated_start() {
    let fixture = NativeFixture::new();
    let stored: Arc<OnceLock<Arc<dyn Storage>>> = Default::default();
    let installed = stored.clone();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let (git_entered, git_release) = (entered.clone(), release.clone());
    let probe = BoundProbe::installing(
        move |deps, spool| {
            assert!(installed.set(deps.storage.clone()).is_ok());
            deps.workspace = Arc::new(ParkedMerge {
                inner: deps.workspace.clone(),
                entered: git_entered,
                release: git_release,
                fails: Some(GitFailure::Conflict),
            });
            spool
        },
        |_| {},
    );
    let built = fixture
        .build(Store::Sqlite, fixture.acquire(), probe, None)
        .await;
    let storage = stored.get().expect("the stored storage handle");
    seed(storage.as_ref()).await;
    const DEPENDENT: &str = "tsk_conflictdependent";
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            let mut dependent = orch_core::test_support::make_task();
            dependent.id = DEPENDENT.into();
            dependent.status = TaskStatus::Todo;
            dependent.depends_on = vec![ORIGINAL_TASK.into()];
            unit.create(Entity::Task(Box::new(dependent)))?;

            let row = unit
                .get(EntityKind::Task, BYSTANDER)?
                .expect("the unrelated task");
            let Entity::Task(mut task) = row.entity else {
                unreachable!()
            };
            task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
            unit.update(Entity::Task(task), row.revision)?;

            let row = unit
                .get(EntityKind::Agent, &child_request(BYSTANDER).agent)?
                .expect("the unrelated agent");
            let Entity::Agent(mut agent) = row.entity else {
                unreachable!()
            };
            agent.config.command = Some("printf 'unrelated output\n'".into());
            unit.update(Entity::Agent(agent), row.revision)?;
            Ok(())
        })
        .await
        .expect("write the dependent and unrelated fixtures");

    let job = built
        .lifecycle()
        .dispatch(child_request(ORIGINAL_TASK))
        .await
        .expect("dispatch the conflicted task");
    tokio::time::timeout(HANG_GUARD, entered.notified())
        .await
        .expect("Git is entered");
    release.notify_one();
    let outcome = tokio::time::timeout(HANG_GUARD, job.wait())
        .await
        .expect("the conflict settles")
        .expect("the completion");
    assert!(!outcome.failed() && !outcome.blocked(), "{outcome:?}");

    let settled = rows(storage.as_ref(), None).await;
    let mirror = task(&settled, ORIGINAL_TASK);
    let run = only_run(&settled);
    let summary = "MERGE CONFLICT: synthetic Git conflict";
    assert_eq!(mirror.status, TaskStatus::Review);
    assert_eq!(
        mirror
            .proof
            .as_ref()
            .and_then(|p| p.agent_summary.as_deref()),
        Some(summary)
    );
    assert_eq!(run.status, RunStatus::Succeeded);
    assert_eq!(run.error.as_deref(), Some(summary));
    assert_eq!(
        crate::peer_facade::inbound::derive_outcome(mirror, Some(run)),
        Some(orch_core::remote::RemoteOutcome::IntegrationFailed {
            info: summary.into(),
            summary: summary.into(),
        })
    );
    assert!(Path::new(&run.workspace_path).is_dir());
    assert!(settled.intent.is_none());

    let mut dependent = child_request(ORIGINAL_TASK);
    dependent.task = DEPENDENT.into();
    dependent.key = "synthetic-dependent-start".into();
    let result = built
        .lifecycle()
        .dispatch(dependent)
        .await
        .expect("check the dependent")
        .wait()
        .await
        .expect("the dependent result");
    assert!(result.blocked(), "{result:?}");
    assert_eq!(rows(storage.as_ref(), None).await, settled);

    let result = built
        .lifecycle()
        .dispatch(child_request(BYSTANDER))
        .await
        .expect("dispatch the unrelated task")
        .wait()
        .await
        .expect("the unrelated result");
    assert!(!result.failed() && !result.blocked(), "{result:?}");
    let after = rows(storage.as_ref(), None).await;
    assert_eq!(task(&after, BYSTANDER).status, TaskStatus::Done);
    assert_eq!(task(&after, DEPENDENT).status, TaskStatus::Todo);
    assert!(Path::new(&run.workspace_path).is_dir());
    built.close().await;
}
