//! The seven A4 ids through a start's recovery callback (R101, R129, #834).
//! `Owner::recover` alone hands off nothing, so only a start shows that the
//! callback refuses each replayed removal and leaves its intent pending.
use super::*;
use crate::container::finish_spool::port::DecisionContext;
use orch_core::store::intents::{Intent, IntentPayload, MAX_ROWS};
use std::{
    collections::{BTreeMap, BTreeSet},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::PathBuf,
};
use tracing::instrument::WithSubscriber;

const RETAINED_WARNING: &str = "pending workspace removal retained (path relative to project root)";

#[derive(Default)]
struct WorkspaceWarning {
    message: String,
    task: String,
    workspace: String,
}

impl tracing::field::Visit for WorkspaceWarning {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let slot = match field.name() {
            "message" => &mut self.message,
            "task" => &mut self.task,
            "workspace" => &mut self.workspace,
            _ => return,
        };
        *slot = format!("{value:?}");
    }
}

#[derive(Clone, Default)]
struct WorkspaceWarnings(Arc<Mutex<Vec<(String, PathBuf)>>>);

impl tracing::Subscriber for WorkspaceWarnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        if !self.enabled(event.metadata()) {
            return;
        }
        let mut fields = WorkspaceWarning::default();
        event.record(&mut fields);
        if fields.message == RETAINED_WARNING {
            self.0
                .lock()
                .expect("capture startup warning")
                .push((fields.task, PathBuf::from(fields.workspace)));
        }
    }
}

const MAIN: &str = "prj_test1";
const ALTERNATE: &str = "prj_test";

struct Vector {
    project: &'static str,
    run: &'static str,
    task: &'static str,
    agent: &'static str,
    /// Whether an intent payload can name this run.
    nameable: bool,
}

const fn vector(
    project: &'static str,
    run: &'static str,
    task: &'static str,
    agent: &'static str,
    nameable: bool,
) -> Vector {
    Vector {
        project,
        run,
        task,
        agent,
        nameable,
    }
}

/// The pairs of `orch-infra/tests/fs_names.rs`, each under its own task and agent.
const VECTORS: [Vector; 7] = [
    vector(MAIN, "run_test1", "task-plain", "agent-plain", true),
    vector(
        MAIN,
        "../../../../outside-canary",
        "task-traversal",
        "agent-traversal",
        false,
    ),
    // An opaque id that looks like a path. The host path it spells is not the
    // fixture's, so the test never observes it.
    vector(
        MAIN,
        "/outside-canary",
        "task-absolute",
        "agent-absolute",
        false,
    ),
    vector(MAIN, "a\0b", "task-nul", "agent-nul", false),
    vector(MAIN, "a/b", "task-slash", "agent-slash", false),
    vector(MAIN, "..", "task-dotdot", "agent-dotdot", false),
    vector(
        ALTERNATE,
        "1run_test1",
        "task-alternate",
        "agent-alternate",
        true,
    ),
];

fn vectors(project: &str) -> impl Iterator<Item = &'static Vector> {
    VECTORS.iter().filter(move |v| v.project == project)
}

fn reported_workspaces(project: &str) -> Vec<(String, PathBuf)> {
    let mut expected: Vec<_> = vectors(project)
        .map(|v| {
            (
                v.task.into(),
                PathBuf::from(".orchestry/workspaces").join(v.task),
            )
        })
        .collect();
    expected.sort();
    expected
}

fn owner_of(project: &str) -> Caller {
    Caller {
        project: project.into(),
        ..caller()
    }
}

/// One daemon lifetime of `project` over the shared storage and spool. A store
/// instance grants one restart authority, as a daemon serves one project.
struct Lifetime {
    project: &'static str,
    authority: Authority,
    storage: Arc<dyn Storage>,
    store: Option<Arc<SqliteStorage>>,
    spool: Arc<dyn FinishSpool>,
}

impl Lifetime {
    async fn open(base: &Path, sqlite: bool, project: &'static str) -> Self {
        let holder = real::data(&base.join("recovery-data"));
        let (authority, store) = if sqlite {
            let (store, _) = real::sqlite(&holder);
            let authority = Authority::begin(store.clone(), owner_of(project))
                .await
                .unwrap();
            (authority, Some(store))
        } else {
            (real::file(&holder, owner_of(project)).await, None)
        };
        let storage = authority.storage(&owner_of(project)).unwrap();
        let spool = crate::container::finish_spool::open(real::data(&base.join("finish-data")))
            .await
            .unwrap();
        Self {
            project,
            authority,
            storage,
            store,
            spool,
        }
    }

    /// A start of this daemon, through the callback `startup` recovery uses.
    async fn start(&self, phase: &str) -> (Arc<Owner>, FinishReport) {
        let caller = owner_of(self.project);
        let owner = Owner::new_runtime(
            self.storage.clone(),
            self.spool.clone(),
            caller.clone(),
            self.authority.session.lineage.clone(),
        );
        // Keep another dispatcher registered so a concurrent test cannot cache
        // this callsite as disabled before this fixture reaches it.
        let _other = tracing::Dispatch::new(WorkspaceWarnings::default());
        let captured = WorkspaceWarnings::default();
        let report = startup(
            &self.authority,
            &Processes::new(None),
            &caller,
            &FixedClock::at(100),
        )
        .recover(&owner)
        .with_subscriber(captured.clone())
        .await
        .unwrap();
        let mut actual = captured.0.lock().expect("read startup warnings");
        actual.sort();
        assert_eq!(
            *actual,
            reported_workspaces(self.project),
            "{} {phase}",
            self.project
        );
        (owner, report)
    }

    async fn close(self) {
        if let Some(store) = self.store {
            store.close().await.unwrap();
        }
    }
}

/// A leased running run with a spooled successful finish that asks for its
/// removal, and its pending start where an intent can name the run.
async fn seed(lifetime: &Lifetime, v: &'static Vector) -> FinishRecord {
    let storage = lifetime.storage.clone();
    let mut record = disposal_record_for(storage.as_ref(), v.project, v.run, v.task, v.agent).await;
    record.outcome.status = RunStatus::Succeeded;
    record.outcome.error = None;
    record.outcome.error_kind = None;
    record.policy.retry = None;
    record.policy.completion_override = Some(TaskStatus::Done);
    record.policy.remove_workspace = true;
    record.policy.decision = Some(DecisionContext::ExplicitOverride);
    let start = storage
        .transaction(owner_of(v.project), Lane::Entities, move |unit| {
            unit.add_intent(&IntentPayload::ProcessStart { run: v.run.into() }, 0)
        })
        .await;
    assert_eq!(start.is_ok(), v.nameable, "{:?}: {start:?}", v.run);
    lifetime.spool.persist(record.clone()).await.unwrap();
    record
}

/// Every lease, run and pending intent of one project.
#[derive(Debug, PartialEq)]
struct Rows {
    /// task, agent, run
    leases: BTreeSet<(String, String, String)>,
    /// run, task, agent, status, finished at
    runs: BTreeSet<(String, String, String, String, Option<String>)>,
    /// kind and target, sorted
    intents: Vec<(&'static str, String)>,
}

async fn pending(storage: &dyn Storage, project: &str) -> Vec<Intent> {
    let view = storage.read(owner_of(project)).await.unwrap();
    view.read_pending_intents(0, MAX_ROWS).await.unwrap()
}

fn target(intent: &Intent) -> (&'static str, String) {
    let target = match &intent.payload {
        IntentPayload::ProcessStart { run } => run,
        IntentPayload::WorkspaceRemove { task } => task,
        other => panic!("unexpected intent {other:?}"),
    };
    (intent.payload.kind().as_str(), target.clone())
}

async fn rows(storage: &dyn Storage, project: &str) -> Rows {
    let view = storage.read(owner_of(project)).await.unwrap();
    let leases = view.read_leases().await.unwrap();
    let filter = Filter::Runs {
        task: None,
        agent: None,
        finished_since: None,
    };
    let runs = view.list(&filter, &PageRequest::default()).await.unwrap();
    assert!(runs.next_cursor.is_none());
    let mut intents: Vec<_> = pending(storage, project).await.iter().map(target).collect();
    intents.sort();
    Rows {
        leases: leases
            .into_iter()
            .map(|l| (l.task, l.agent, l.run))
            .collect(),
        runs: runs
            .items
            .into_iter()
            .map(|row| {
                let Entity::Run(run) = row.entity else {
                    unreachable!()
                };
                let status = format!("{:?}", run.status);
                (run.id, run.task_id, run.agent_id, status, run.finished_at)
            })
            .collect(),
        intents,
    }
}

/// The rows of one project: `leased` or settled, with these intents pending.
fn expected(project: &str, leased: bool, intents: &[&'static str]) -> Rows {
    let status = if leased {
        RunStatus::Running
    } else {
        RunStatus::Succeeded
    };
    let mut targets = Vec::new();
    for v in vectors(project) {
        if intents.contains(&"process.start") && v.nameable {
            targets.push(("process.start", v.run.to_owned()));
        }
        if intents.contains(&"workspace.remove") {
            targets.push(("workspace.remove", v.task.to_owned()));
        }
    }
    targets.sort();
    Rows {
        leases: vectors(project)
            .filter(|_| leased)
            .map(|v| (v.task.into(), v.agent.into(), v.run.into()))
            .collect(),
        runs: vectors(project)
            .map(|v| {
                let finished = (!leased).then(|| "2026-01-01T00:00:01.000Z".to_owned());
                (
                    v.run.into(),
                    v.task.into(),
                    v.agent.into(),
                    format!("{status:?}"),
                    finished,
                )
            })
            .collect(),
        intents: targets,
    }
}

/// Every entry under `root` with its mode, and the bytes of each file outside
/// the storage directory, whose database legitimately changes.
fn inventory(root: &Path) -> BTreeMap<PathBuf, (u32, Option<Vec<u8>>)> {
    let mut found = BTreeMap::new();
    let mut directories = vec![root.to_path_buf()];
    while let Some(directory) = directories.pop() {
        for entry in std::fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            let meta = std::fs::symlink_metadata(&path).unwrap();
            let name = path.strip_prefix(root).unwrap().to_path_buf();
            let stored = name.components().any(|c| c.as_os_str() == "recovery-data");
            let bytes = (meta.is_file() && !stored).then(|| std::fs::read(&path).unwrap());
            if meta.is_dir() {
                directories.push(path);
            }
            found.insert(name, (meta.mode(), bytes));
        }
    }
    found
}

/// The identity, times and bytes of the fixture's file no recovery may touch.
fn canary(path: &Path) -> ([i64; 7], Vec<u8>) {
    let meta = std::fs::symlink_metadata(path).unwrap();
    assert!(meta.is_file(), "{path:?}");
    let identity = [
        meta.ino() as i64,
        i64::from(meta.mode()),
        meta.len() as i64,
        meta.mtime(),
        meta.mtime_nsec(),
        meta.ctime(),
        meta.ctime_nsec(),
    ];
    (identity, std::fs::read(path).unwrap())
}

async fn a_start_recovers_the_seven_ids(sqlite: bool) {
    let root = tempfile::tempdir().unwrap();
    let outer = root.path().join("outer");
    let base = outer.join("inner");
    std::fs::create_dir_all(&base).unwrap();
    for directory in [&outer, &base] {
        std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let finish = base.join("finish-data/spool/finish");
    // Where the traversal id lands if it is joined to the spool directory.
    let outside = outer.join("outside-canary");
    std::fs::write(&outside, b"unchanged").unwrap();
    let untouched = canary(&outside);

    // H5 shapes left by an earlier daemon: an unexplained empty directory,
    // a partial removal with contents and an admin entry, and a ref alone.
    std::fs::create_dir_all(base.join(".orchestry/workspaces/task-plain"))
        .expect("create empty workspace canary");
    let protected = [
        ".orchestry/workspaces/task-traversal/remaining",
        ".git/worktrees/task-traversal/gitdir",
        ".git/refs/heads/orchestry/task-traversal",
        ".git/refs/heads/orchestry/task-absolute",
    ]
    .map(|name| {
        let path = base.join(name);
        std::fs::create_dir_all(path.parent().expect("canary has a parent"))
            .expect("create canary parent");
        std::fs::write(&path, name.as_bytes()).expect("seed canary bytes");
        let original = canary(&path);
        (path, original)
    });

    let mut records = BTreeMap::new();
    for project in [MAIN, ALTERNATE] {
        let lifetime = Lifetime::open(&base, sqlite, project).await;
        for v in vectors(project) {
            records.insert(v.run, seed(&lifetime, v).await);
        }
        lifetime.close().await;
    }

    let before = inventory(root.path());
    let spooled: BTreeSet<_> = VECTORS
        .iter()
        .map(|v| finish.join(finish_file_name(v.project, v.run)))
        .map(|path| path.strip_prefix(root.path()).unwrap().to_path_buf())
        .collect();
    assert_eq!(spooled.len(), 7);
    let in_finish_directory: BTreeSet<_> = before
        .keys()
        .filter(|name| root.path().join(name).parent() == Some(finish.as_path()))
        .cloned()
        .collect();
    assert_eq!(in_finish_directory, spooled);
    assert_eq!(canary(&outside), untouched);

    // The first start: each project refuses the removals of its own replays.
    let alternate_file = finish.join(finish_file_name(ALTERNATE, "1run_test1"));
    let alternate_bytes = std::fs::read(&alternate_file).unwrap();
    let mut removals = BTreeMap::new();
    for (project, removed, retained) in [(MAIN, 6, 1), (ALTERNATE, 1, 0)] {
        let lifetime = Lifetime::open(&base, sqlite, project).await;
        let storage = lifetime.storage.clone();
        let leased = expected(project, true, &["process.start"]);
        assert_eq!(rows(storage.as_ref(), project).await, leased, "{project}");
        let view = storage.read(owner_of(project)).await.unwrap();
        for lease in view.read_leases().await.unwrap() {
            let record = &records[lease.run.as_str()];
            assert_eq!(
                (lease.lineage, lease.epoch),
                (record.lineage.clone(), record.epoch),
                "{:?}",
                record.run
            );
        }
        drop(view);

        let (owner, report) = lifetime.start("startup").await;
        assert_eq!(
            (report.removed, report.pending, report.unexamined),
            (removed, retained, 0),
            "{project}"
        );
        assert_eq!(
            (report.refused_replays, report.unowned_removals),
            (removed, 0),
            "{project}"
        );
        assert_eq!(report.kept_runs, 0, "{project}");
        assert!(report.recovery_required && !report.claims_allowed());
        // Each refused ticket names the lease, run and task of one vector.
        let tickets: BTreeSet<_> = owner
            .replay_disposals()
            .await
            .into_iter()
            .map(|t| {
                (
                    t.lease.task.clone(),
                    t.lease.run.clone(),
                    target(&t.intent).1,
                )
            })
            .collect();
        let named: BTreeSet<_> = vectors(project)
            .map(|v| (v.task.into(), v.run.into(), v.task.into()))
            .collect();
        assert_eq!(tickets, named, "{project}");
        assert_eq!(
            owner.retained_workspace_paths().await,
            reported_workspaces(project),
            "{project}"
        );
        // This start refuses the removals and settles no pending start; the
        // next one does.
        let settled = expected(project, false, &["process.start", "workspace.remove"]);
        assert_eq!(rows(storage.as_ref(), project).await, settled, "{project}");
        if project == MAIN {
            // Another project's finish and rows are retained exactly.
            assert_eq!(std::fs::read(&alternate_file).unwrap(), alternate_bytes);
            assert_eq!(
                rows(storage.as_ref(), ALTERNATE).await,
                expected(ALTERNATE, true, &["process.start"])
            );
        }
        let mut intents = pending(storage.as_ref(), project).await;
        intents.retain(|i| matches!(i.payload, IntentPayload::WorkspaceRemove { .. }));
        removals.insert(project, intents);
        owner.shutdown().await.unwrap();
        drop((owner, storage));
        lifetime.close().await;
    }

    let after = inventory(root.path());
    let mut retired = before.clone();
    retired.retain(|name, _| !spooled.contains(name));
    assert_eq!(after, retired);
    assert_eq!(canary(&outside), untouched);
    for (path, original) in &protected {
        assert_eq!(canary(path), *original, "{path:?}");
    }

    // The second start: no ticket is left, so the removals count as unowned.
    for project in [MAIN, ALTERNATE] {
        let lifetime = Lifetime::open(&base, sqlite, project).await;
        let storage = lifetime.storage.clone();
        let (owner, report) = lifetime.start("reopen").await;
        assert_eq!(
            (report.removed, report.pending, report.unexamined),
            (0, 0, 0),
            "{project}"
        );
        assert_eq!(
            (report.refused_replays, report.unowned_removals),
            (0, vectors(project).count()),
            "{project}"
        );
        assert_eq!(report.kept_runs, 0, "{project}");
        assert!(report.claims_allowed(), "{project}");
        assert_eq!(
            owner.retained_workspace_paths().await,
            reported_workspaces(project),
            "{project}"
        );
        for v in &VECTORS {
            let held = owner.removal_pending(v.task).await;
            assert_eq!(held, v.project == project, "{project} {}", v.task);
        }
        assert_eq!(
            rows(storage.as_ref(), project).await,
            expected(project, false, &["workspace.remove"]),
            "{project}"
        );
        assert_eq!(pending(storage.as_ref(), project).await, removals[project]);
        owner.shutdown().await.unwrap();
        drop((owner, storage));
        lifetime.close().await;
    }

    assert_eq!(inventory(root.path()), after);
    assert_eq!(canary(&outside), untouched);
    for (path, original) in &protected {
        assert_eq!(canary(path), *original, "{path:?}");
    }
}

#[tokio::test]
async fn file_start_maps_the_seven_a4_ids_and_keeps_each_replayed_removal_pending() {
    a_start_recovers_the_seven_ids(false).await;
}

#[tokio::test]
async fn sqlite_start_maps_the_seven_a4_ids_and_keeps_each_replayed_removal_pending() {
    a_start_recovers_the_seven_ids(true).await;
}
