//! An imported task reaches the ordinary finish writer before recovery starts.

use super::*;
use crate::orchestrator::lifecycle_v2::assembly::{
    Request,
    typed::{Finish, Settled},
};
use futures::FutureExt;
use orch_core::{
    process::{ExitState, Signal, SpawnOptions, SpawnedChild, StdioMode},
    store::{Filter, PageRequest, Revision},
};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    panic::AssertUnwindSafe,
    path::{Path, PathBuf},
    sync::OnceLock,
};
use tokio::io::AsyncReadExt;
use tokio::sync::Notify;

pub(super) const ROOT: &str = "root";
pub(super) const DEPENDENTS: [&str; 3] = ["middle", "zulu", "alpha"];
const AGENT: &str = "agt_r39_shell";
const TASKS: [&str; 4] = [ROOT, DEPENDENTS[0], DEPENDENTS[1], DEPENDENTS[2]];
const FIXTURE: [(&str, &[u8], &str); 7] = [
    (
        "agents/_index.json",
        include_bytes!("fixture/agents/_index.json"),
        "c7769cad918f4f856fdcfd0c85366ced46826430fc763a321a68dc941970fbb1",
    ),
    (
        "agents/agt_r39_shell.yml",
        include_bytes!("fixture/agents/agt_r39_shell.yml"),
        "4431c46996dc2f2810a91d35deeebafd8882b1db035b7fc22a77e39ccc2be303",
    ),
    (
        "tasks/_index.json",
        include_bytes!("fixture/tasks/_index.json"),
        "30b2ed7646399834994837244e655211f85e9feeb9e070242acb3b7267faf56f",
    ),
    (
        "tasks/alpha.yml",
        include_bytes!("fixture/tasks/alpha.yml"),
        "7e60d2f6725cb2c54df5da0435d7423ef0fae27460d988d515f25e03ea3750b8",
    ),
    (
        "tasks/middle.yml",
        include_bytes!("fixture/tasks/middle.yml"),
        "bd3a98069bce2373db7047968d51d43054e0ee85a91ce78598d32b197dbde086",
    ),
    (
        "tasks/root.yml",
        include_bytes!("fixture/tasks/root.yml"),
        "ba655893ee810b660c7a5c5503a799feff7b9cd67034968fb112b8b1e071c5f0",
    ),
    (
        "tasks/zulu.yml",
        include_bytes!("fixture/tasks/zulu.yml"),
        "aa3b77d57bd9ff62db251aa587a8c37a21b030c9d42ece35c0d0abd890560273",
    ),
];

type NativeOwner = crate::container::assembly::Inactive;

#[derive(Default)]
struct Custody {
    tool: Option<SpawnedChild>,
    owner: Option<NativeOwner>,
    shell_pid: Option<u32>,
}

impl Custody {
    async fn stop_owner(&mut self, root: &Path) -> std::result::Result<(), String> {
        if let Some(owner) = &self.owner {
            let released = fs::write(root.join("control/release"), b"");
            let report = owner.lifecycle.shutdown().await;
            owner.storage.close().await.map_err(|err| err.to_string())?;
            self.owner.take();
            released.map_err(|err| err.to_string())?;
            if report.failed() != 0 {
                return Err(format!("native shutdown failed: {report:?}"));
            }
        }
        Ok(())
    }

    async fn cleanup(&mut self, root: &Path) -> std::result::Result<(), String> {
        // Keep the piped stdin, exit subscription and native owner alive until
        // cleanup has its own verdict. Attempt native shutdown even if reap fails.
        let tool = async {
            if let Some(child) = &self.tool {
                let _request = child.exit.signal_group(Signal::Kill);
                let exit = child.exit.wait().await;
                if !exit.is_affirmed() || gated_processes().is_alive(child.pid) {
                    return Err(format!("child {} exit unconfirmed: {exit:?}", child.pid));
                }
            }
            self.tool.take();
            Ok(())
        };
        let reaped = tokio::time::timeout(Duration::from_secs(5), tool).await;
        let shutdown = tokio::time::timeout(Duration::from_secs(10), self.stop_owner(root)).await;
        reaped.map_err(|_| "tool reap deadline")??;
        shutdown.map_err(|_| "native shutdown deadline")??;
        if let Some(pid) = self.shell_pid
            && gated_processes().is_alive(pid)
        {
            return Err(format!("native shell {pid} still alive"));
        }
        Ok(())
    }
}

async fn command(
    tool: &mut Option<SpawnedChild>,
    root: &Path,
    cwd: &Path,
    args: &[&str],
    import: bool,
    deadline_probe: Option<&Notify>,
) -> String {
    let mut closed = vec![
        "-i".to_owned(),
        format!("HOME={}", root.join("home").display()),
        "PATH=/usr/bin:/bin".into(),
        "GIT_CONFIG_GLOBAL=/dev/null".into(),
        "GIT_CONFIG_NOSYSTEM=1".into(),
    ];
    if import {
        closed.extend([
            format!("TMPDIR={}", root.join("tmp").display()),
            format!("ORCH_DATA_HOME={}", root.join("catalogue").display()),
            format!("ORCH_DATA_DIR={}", root.join("database").display()),
            format!("ORCH_SOCKET={}", root.join("offline.sock").display()),
            crate::container::held_image::shared()
                .to_str()
                .unwrap()
                .into(),
        ]);
    } else {
        closed.push("/usr/bin/git".into());
    }
    closed.extend(args.iter().map(ToString::to_string));
    assert!(tool.is_none());
    let child = gated_processes()
        .spawn(
            "/usr/bin/env",
            &closed,
            SpawnOptions {
                cwd: cwd.into(),
                stdin: if deadline_probe.is_some() {
                    StdioMode::Pipe
                } else {
                    StdioMode::Ignore
                },
                ..Default::default()
            },
        )
        .unwrap();
    let child = tool.insert(child);
    let (mut stdout, mut stderr) = (child.stdout.take().unwrap(), child.stderr.take().unwrap());
    let (mut output, mut error) = (String::new(), String::new());
    let result = tokio::time::timeout(Duration::from_secs(15), async {
        if let Some(deadline) = deadline_probe {
            // Git is blocked on this retained stdin pipe when the scenario's
            // deadline becomes ready. There is no scheduling delay to tune.
            assert!(child.stdin.is_some());
            assert_eq!(child.exit.state(), ExitState::Pending);
            deadline.notify_one();
        }
        tokio::join!(
            stdout.read_to_string(&mut output),
            stderr.read_to_string(&mut error),
            child.exit.wait()
        )
    })
    .await;
    let (read, logged, exit) = result.unwrap_or_else(|_| panic!("timed out: {args:?}; {error}"));
    assert!(exit.is_affirmed(), "{args:?}: exit unconfirmed");
    tool.take();
    read.unwrap();
    logged.unwrap();
    assert!(exit.success(), "{args:?}: {exit:?}\n{output}\n{error}");
    output
}

async fn import(tool: &mut Option<SpawnedChild>, root: &Path, reverse: bool) -> ImportedR39 {
    for dir in ["home", "tmp", "control"] {
        fs::create_dir(root.join(dir)).unwrap();
    }
    // The shell adapter uses bash -lc. This private launcher excludes login
    // scripts and keeps the fixture's wait bounded even if its controller dies.
    let bash = root.join("bash");
    fs::write(&bash, "#!/bin/sh\nif [ \"$1\" = --version ]; then exec /bin/bash --version; fi\nexec /usr/bin/timeout --foreground 40 /bin/sh -c \"$2\"\n").unwrap();
    fs::set_permissions(&bash, fs::Permissions::from_mode(0o700)).unwrap();
    let source = root.join("source");
    for (name, bytes, sha) in FIXTURE {
        assert_eq!(BlobHash::of(bytes).to_string(), sha, "{name}");
        let path = source.join(".orchestry").join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, bytes).unwrap();
    }
    let index = source.join(".orchestry/tasks/_index.json");
    if reverse {
        fs::write(
            &index,
            br#"[{"id":"root"},{"id":"alpha"},{"id":"zulu"},{"id":"middle"}]"#,
        )
        .unwrap();
    }
    let bytes = fs::read(&index).unwrap();
    command(tool, root, &source, &["init", "-b", "main"], false, None).await;
    command(
        tool,
        root,
        &source,
        &[
            "-c",
            "user.name=Synthetic",
            "-c",
            "user.email=synthetic@example.invalid",
            "commit",
            "--allow-empty",
            "-m",
            "base",
        ],
        false,
        None,
    )
    .await;
    let output = command(
        tool,
        root,
        &source,
        &["--json", "import", "--from", source.to_str().unwrap()],
        true,
        None,
    )
    .await;
    let answer: serde_json::Value = serde_json::from_str(&output).unwrap();
    assert_eq!(answer["exit_code"], 0);
    assert!(answer["imported"].as_u64().is_some_and(|count| count >= 5));
    assert_eq!(answer["unfinished"], false);
    assert_eq!(fs::read(index).unwrap(), bytes);

    let (fixture, storage) = ImportedR39::verified(root);
    let view = storage.read(fixture.caller.clone()).await.unwrap();
    let filter = Filter::Tasks {
        status: None,
        goal: None,
    };
    let mut request = PageRequest {
        limit: 3,
        with_count: true,
        ..Default::default()
    };
    let first = view.list(&filter, &request).await.unwrap();
    assert_eq!((first.items.len(), first.total), (3, Some(4)));
    request.cursor = Some(first.next_cursor.unwrap());
    let last = view.list(&filter, &request).await.unwrap();
    assert_eq!(
        (last.items.len(), last.total, last.next_cursor),
        (1, Some(4), None)
    );
    let (first_tie, last_tie) = if reverse {
        ("alpha", "zulu")
    } else {
        ("zulu", "alpha")
    };
    for (row, (id, position, millis)) in first.items.into_iter().chain(last.items).zip([
        ("middle", 4, "001"),
        ("root", 1, "000"),
        (first_tie, 2, "000"),
        (last_tie, 3, "000"),
    ]) {
        assert_eq!(
            (row.entity.id(), row.position, row.revision),
            (id, position, Revision::ONE)
        );
        let Entity::Task(task) = row.entity else {
            panic!("expected an imported task")
        };
        assert_eq!(task.status, TaskStatus::Todo);
        assert_eq!(task.attempts, 0);
        assert_eq!(task.created_at, "2025-01-01T00:00:00.000Z");
        assert_eq!(task.updated_at, format!("2025-01-01T00:00:00.{millis}Z"));
        assert_eq!(task.max_attempts, if id == ROOT { 1 } else { 3 });
        assert_eq!(
            task.depends_on,
            if id == ROOT { vec![] } else { vec![ROOT] }
        );
    }
    let agent = view.get(EntityKind::Agent, AGENT).await.unwrap().unwrap();
    assert_eq!((agent.position, agent.revision), (1, Revision::ONE));
    assert!(
        matches!(agent.entity, Entity::Agent(agent) if agent.adapter == "shell" && agent.current_task.is_none())
    );
    drop(view);
    storage.close().await.unwrap();
    fixture
}

fn workspace(source: &Path, id: &str) -> PathBuf {
    source.join(".orchestry/workspaces").join(id)
}

async fn inventory(
    tool: &mut Option<SpawnedChild>,
    root: &Path,
    source: &Path,
) -> (String, String) {
    let worktrees = command(
        tool,
        root,
        source,
        &["worktree", "list", "--porcelain"],
        false,
        None,
    )
    .await;
    let branches = command(
        tool,
        root,
        source,
        &[
            "for-each-ref",
            "--format=%(refname) %(objectname)",
            "refs/heads/orchestry/",
        ],
        false,
        None,
    )
    .await;
    assert_eq!(branches.lines().count(), TASKS.len());
    for id in TASKS {
        let path = workspace(source, id);
        assert!(path.is_dir(), "{id}: directory");
        assert_eq!(fs::read(path.join("uncommitted")).unwrap(), id.as_bytes());
        assert!(
            worktrees.split("\n\n").any(|entry| {
                entry.lines().next() == Some(&format!("worktree {}", path.display()))
                    && entry
                        .lines()
                        .any(|line| line.starts_with(&format!("branch refs/heads/orchestry/{id}/")))
            }),
            "{id}: registered worktree and branch"
        );
        assert!(
            branches
                .lines()
                .any(|line| line.starts_with(&format!("refs/heads/orchestry/{id}/"))),
            "{id}: branch tip"
        );
    }
    (worktrees, branches)
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct ImportedFootprint {
    tasks: Vec<Record>,
    agent: Record,
    run: Record,
    leases: Vec<Lease>,
    retries: Vec<Retry>,
    pending_intents: Vec<Intent>,
    sampled_intents: Vec<Intent>,
    result: Option<RunResult>,
    usage: Option<RunUsage>,
    gaps: Vec<EventGap>,
    totals: ProjectTotals,
}

impl ImportedFootprint {
    async fn read(storage: &dyn Storage, caller: &Caller, run: &str) -> Self {
        let view = storage.read(caller.clone()).await.unwrap();
        let mut tasks = Vec::new();
        for id in TASKS {
            tasks.push(view.get(EntityKind::Task, id).await.unwrap().unwrap());
        }
        let retries = view.read_retries(None, 20).await.unwrap();
        assert!(retries.next.is_none());
        // Compare all pending intents (pin the page bound) and sample IDs
        // 1–16 independently, including completed process-start intents.
        let pending_intents = view.read_pending_intents(0, 20).await.unwrap();
        assert!(
            pending_intents.len() < 20,
            "fixture pending-intent page overflow"
        );
        let mut sampled_intents = Vec::new();
        for id in 1..=16 {
            if let Some(intent) = view.read_intent(id).await.unwrap() {
                sampled_intents.push(intent);
            }
        }
        Self {
            tasks,
            agent: view.get(EntityKind::Agent, AGENT).await.unwrap().unwrap(),
            run: view.get(EntityKind::Run, run).await.unwrap().unwrap(),
            leases: view.read_leases().await.unwrap(),
            retries: retries.rows,
            pending_intents,
            sampled_intents,
            result: view.read_run_result(run).await.unwrap(),
            usage: view.read_run_usage(run).await.unwrap(),
            gaps: view.read_event_gaps(run).await.unwrap(),
            totals: view.read_totals().await.unwrap(),
        }
    }
}

#[derive(Default)]
pub(super) struct FinishBaseline {
    run: OnceLock<String>,
    pre_submission: OnceLock<ImportedFootprint>,
}

impl FinishBaseline {
    pub(super) fn armed(&self) -> bool {
        self.run.get().is_some()
    }

    pub(super) fn run(&self) -> &str {
        self.run.get().unwrap()
    }

    pub(super) async fn read_committed(
        &self,
        storage: &dyn Storage,
        caller: &Caller,
    ) -> Option<ImportedFootprint> {
        Some(ImportedFootprint::read(storage, caller, self.run.get()?).await)
    }

    pub(super) fn record(&self, footprint: ImportedFootprint) {
        self.pre_submission
            .set(footprint)
            .expect("one pre-submission snapshot validated at writer entry");
    }
}

struct ImportedAck {
    storage: Arc<dyn Storage>,
    caller: Caller,
    destination: PathBuf,
    evidence: Arc<Evidence>,
}

#[derive(Default)]
struct Evidence {
    trace: SettlementTrace,
    baseline: Arc<FinishBaseline>,
    persisted: OnceLock<(FinishRecord, Vec<u8>)>,
    ack: StdMutex<Vec<ImportedFootprint>>,
    writer: OnceLock<Arc<RefusingWriter>>,
    spool: OnceLock<Arc<dyn FinishSpool>>,
}

fn spool_path(destination: &Path, record: &FinishRecord) -> PathBuf {
    destination
        .join("spool/finish")
        .join(finish_file_name(&record.project, &record.run))
}

#[async_trait::async_trait]
impl SpoolObserver for ImportedAck {
    fn persisted(&self, record: FinishRecord) {
        let bytes = fs::read(spool_path(&self.destination, &record)).unwrap();
        self.evidence.persisted.set((record, bytes)).unwrap();
    }

    async fn before_ack(&self, stored: &StoredFinish) -> spool_port::Result<()> {
        let StoredFinish::V2(record) = stored else {
            panic!("checked ordinary finish expected")
        };
        assert_eq!(record.project, self.caller.project);
        self.evidence
            .trace
            .lock()
            .unwrap()
            .push(Observation::AckEntered);
        let snapshot =
            ImportedFootprint::read(self.storage.as_ref(), &self.caller, &record.run).await;
        self.evidence.ack.lock().unwrap().push(snapshot);
        Ok(())
    }
}

fn observe(fixture: &ImportedR39, run: Option<&str>) -> (Arc<Evidence>, Arc<BoundProbe>) {
    let (caller, destination) = (fixture.caller.clone(), fixture.destination.clone());
    let evidence = Arc::new(Evidence::default());
    if let Some(run) = run {
        evidence.baseline.run.set(run.to_owned()).unwrap();
    }
    let refuse = run.is_none();
    let observed = evidence.clone();
    let probe = BoundProbe::installing(
        move |deps, spool| {
            let storage = deps.storage.clone();
            let writer = RefusingWriter::imported(
                storage.clone(),
                observed.trace.clone(),
                refuse,
                observed.baseline.clone(),
            );
            assert!(observed.writer.set(writer.clone()).is_ok());
            deps.storage = writer;
            assert!(observed.spool.set(spool.clone()).is_ok());
            let trace = observed.trace.clone();
            let _ = deps.events.on_any(move |event| {
            if matches!(event, OrchestratorEvent::TaskCascadeFailed { .. })
                || matches!(event, OrchestratorEvent::TaskStatusChanged { task_id, .. } if task_id != ROOT)
            {
                trace.lock().unwrap().push(Observation::Notice(event.clone()));
            }
        });
            Arc::new(ObservedSpool {
                inner: spool,
                ack: Arc::new(ImportedAck {
                    storage,
                    caller,
                    destination,
                    evidence: observed,
                }),
            })
        },
        |_| {},
    );
    (evidence, probe)
}

fn finish_actions(evidence: &Evidence) -> Vec<Vec<Action>> {
    evidence
        .writer
        .get()
        .unwrap()
        .take_trace()
        .into_iter()
        .filter(|trace| !trace.is_empty())
        .collect()
}

async fn gate(owner: &crate::container::assembly::Inactive, probe: &BoundProbe, protected: bool) {
    at_bound_runtime(&owner.lifecycle, probe, move |runtime, send| Box::pin(async move {
        let admitted = runtime.admit_claim().await.unwrap();
        if protected {
            assert!(matches!(admitted, Err(Blocked::Recovery)));
        } else {
            assert!(admitted.is_ok());
        }
        // The admitted permit owns the serial gate until dropped.
        drop(admitted);
        let completion = runtime.dispatch(Dispatch {
            task: ROOT.into(), agent: "agt_absent".into(),
            key: "synthetic-imported-r39-gate".into(), explicit: false,
        }).await.unwrap().wait().await.unwrap();
        let expected = if protected { Blocked::Recovery } else { Blocked::Unavailable };
        assert!(matches!(completion.as_ref(), Ok(Outcome::Blocked(blocked)) if blocked.as_str() == expected.as_str()));
        send.send(()).unwrap();
    })).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    Ordinary,
    ReverseTie,
    Deadline,
}

#[tokio::test]
async fn imported_r39_rolls_back_repairs_and_cold_replays_the_same_finish() {
    run(Case::Ordinary).await;
}

#[tokio::test]
async fn imported_r39_deadline_reaps_live_tool_and_shuts_down_native_owner() {
    run(Case::Deadline).await;
}

async fn run(case: Case) {
    let root = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let path = root.path();
    assert_eq!(
        fs::metadata(path).unwrap().permissions().mode() & 0o777,
        0o700
    );
    let mut custody = Custody::default();
    let probe = Notify::new();
    let (outcome, injected_deadline) = {
        let work = AssertUnwindSafe(scenario(&mut custody, path, case, &probe)).catch_unwind();
        tokio::select! {
            result = work => (Some(result), false),
            () = tokio::time::sleep(Duration::from_secs(60)) => (None, false),
            () = probe.notified(), if case == Case::Deadline => (None, true),
        }
    };
    let live_wait = custody.owner.is_some()
        && custody
            .shell_pid
            .is_some_and(|pid| gated_processes().is_alive(pid))
        && custody.tool.as_ref().is_some_and(|child| {
            child.exit.state() == ExitState::Pending && gated_processes().is_alive(child.pid)
        })
        && !path.join("control/release").exists();
    let teardown = custody
        .cleanup(path)
        .await
        .and_then(|()| fixture_idle(path));
    if let Err(error) = teardown {
        // Unconfirmed teardown must fail while preserving the fixture, so a
        // surviving process never loses the files it still owns.
        panic!("{error}; fixture retained at {}", root.keep().display());
    }
    match (case, outcome) {
        (_, Some(Err(panic))) => std::panic::resume_unwind(panic),
        (Case::Deadline, None) if injected_deadline => {
            assert!(
                live_wait,
                "deadline must interrupt a live tool and held native shell"
            );
            assert!(
                path.join("control/release").is_file(),
                "released before fixture removal"
            );
        }
        (Case::Deadline, Some(Ok(()))) => panic!("deadline control finished without cancellation"),
        (_, None) => panic!("R39 import/finish/replay deadline"),
        (_, Some(Ok(()))) => {}
    }
}

fn fixture_idle(root: &Path) -> std::result::Result<(), String> {
    let root = root.canonicalize().map_err(|err| err.to_string())?;
    let remaining: Vec<_> = fs::read_dir("/proc")
        .map_err(|err| err.to_string())?
        .filter_map(|entry| {
            let entry = entry.ok()?;
            let pid = entry.file_name().to_str()?.parse::<u32>().ok()?;
            let cwd = fs::read_link(entry.path().join("cwd")).ok()?;
            cwd.starts_with(&root).then_some(pid)
        })
        .collect();
    if remaining.is_empty() {
        Ok(())
    } else {
        Err(format!("processes still in the fixture: {remaining:?}"))
    }
}

async fn scenario(custody: &mut Custody, path: &Path, case: Case, probe_deadline: &Notify) {
    let fixture = import(&mut custody.tool, path, case == Case::ReverseTie).await;
    if case == Case::ReverseTie {
        return;
    }
    for id in DEPENDENTS {
        let worktree = workspace(&fixture.source, id);
        command(
            &mut custody.tool,
            path,
            &fixture.source,
            &[
                "worktree",
                "add",
                "-b",
                &format!("orchestry/{id}/{id}"),
                worktree.to_str().unwrap(),
            ],
            false,
            None,
        )
        .await;
        command(
            &mut custody.tool,
            path,
            &worktree,
            &[
                "-c",
                "user.name=Synthetic",
                "-c",
                "user.email=synthetic@example.invalid",
                "commit",
                "--allow-empty",
                "-m",
                id,
            ],
            false,
            None,
        )
        .await;
        fs::write(worktree.join("uncommitted"), id).unwrap();
    }

    let (first, probe) = observe(&fixture, None);
    custody.owner = Some(fixture.start(probe.clone()).await);
    let owner = custody.owner.as_ref().unwrap();
    let job = owner
        .lifecycle
        .dispatch(Request {
            task: ROOT.into(),
            agent: AGENT.into(),
            key: "synthetic-imported-r39-root".into(),
            explicit: false,
        })
        .await
        .unwrap();
    let completion = job.wait();
    tokio::pin!(completion);
    let running_lease = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let view = owner.storage.read(fixture.caller.clone()).await.unwrap();
            if path.join("control/ready").is_file()
                && let Some(lease) = view.read_lease(ROOT).await.unwrap()
                && let Some(Record {
                    entity: Entity::Run(run),
                    ..
                }) = view.get(EntityKind::Run, &lease.run).await.unwrap()
                && run.status == RunStatus::Running
            {
                assert_eq!(
                    (&*run.task_id, &*run.agent_id, run.attempt),
                    (ROOT, AGENT, 1)
                );
                assert!(run.pid.is_some() && run.process_start.is_some());
                break lease;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
    let lease = tokio::select! {
        outcome = &mut completion => panic!("imported run settled before Running: {outcome:?}"),
        lease = running_lease => lease.expect("imported shell reached Running"),
    };
    first.baseline.run.set(lease.run.clone()).unwrap();
    let running =
        ImportedFootprint::read(owner.storage.as_ref(), &fixture.caller, &lease.run).await;
    let Entity::Run(run) = &running.run.entity else {
        panic!("expected the Running run");
    };
    custody.shell_pid = run.pid;
    assert!(matches!(&running.tasks[0].entity, Entity::Task(task)
        if task.status == TaskStatus::InProgress && task.attempts == 1 && task.max_attempts == 1 && task.assignee.as_deref() == Some(AGENT)));
    assert!(
        matches!(&running.agent.entity, Entity::Agent(agent) if agent.current_task.as_deref() == Some(ROOT))
    );
    assert_eq!(running.leases, std::slice::from_ref(&lease));
    fs::write(workspace(&fixture.source, ROOT).join("uncommitted"), ROOT).unwrap();
    if case == Case::Deadline {
        command(
            &mut custody.tool,
            path,
            &fixture.source,
            &["hash-object", "--stdin"],
            false,
            Some(probe_deadline),
        )
        .await;
        return;
    }
    let retained = inventory(&mut custody.tool, path, &fixture.source).await;
    fs::write(path.join("control/release"), b"").unwrap();
    assert_eq!(
        completion.await.unwrap().typed(),
        Settled::Finished(Finish::RecoveryRequired)
    );

    let (record, exact_bytes) = first.persisted.get().unwrap().clone();
    assert!(
        record.event_gaps.is_empty(),
        "this fixture stages no event gaps"
    );
    assert_eq!(
        (&record.project, &record.run, &record.lineage, record.epoch),
        (
            &fixture.caller.project,
            &lease.run,
            &lease.lineage,
            lease.epoch
        )
    );
    assert_eq!((&*record.task, &*record.agent), (ROOT, AGENT));
    assert_eq!(record.outcome.status, RunStatus::Failed);
    assert_eq!(
        record.outcome.error.as_deref(),
        Some("Shell command exited with code 7")
    );
    let refusal_record = record.clone();
    at_bound_runtime(&owner.lifecycle, &probe, move |runtime, send| {
        Box::pin(async move {
            assert_eq!(
                runtime.finish.refusal(&refusal_record).await,
                Some(StoreError::InvalidFinish("synthetic dependent refusal".into()).to_string())
            );
            assert_eq!(runtime.finish.report().await.unspooled, 0);
            send.send(()).unwrap();
        })
    })
    .await;
    gate(owner, &probe, true).await;
    let before = first
        .baseline
        .pre_submission
        .get()
        .expect("validated pre-submission snapshot");
    assert_eq!(
        &ImportedFootprint::read(owner.storage.as_ref(), &fixture.caller, &lease.run).await,
        before
    );
    assert!(
        before.gaps.is_empty(),
        "the fixture has no committed event gaps"
    );
    assert_eq!(before.tasks, running.tasks);
    assert_eq!(
        (before.leases[0].epoch, &before.leases[0].lineage),
        (lease.epoch, &lease.lineage)
    );
    assert!(first.trace.lock().unwrap().is_empty());
    assert!(first.ack.lock().unwrap().is_empty());
    let spool_file = spool_path(&fixture.destination, &record);
    assert_eq!(fs::read(&spool_file).unwrap(), exact_bytes);
    let selected = first
        .spool
        .get()
        .unwrap()
        .select_exact(record.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        selected.record(),
        &StoredFinish::V2(Box::new(record.clone()))
    );
    drop(selected);
    let mut attempt = vec![Action::Finish];
    attempt.extend(record.event_gaps.iter().map(|_| Action::Gap));
    attempt.extend([Action::Dependent("middle"), Action::Dependent("zulu")]);
    assert_eq!(finish_actions(&first), [attempt]);
    assert_eq!(
        inventory(&mut custody.tool, path, &fixture.source).await,
        retained
    );

    let prior = before.clone();
    let (repaired, repair_probe) = observe(&fixture, Some(&lease.run));
    drop(first);
    custody.stop_owner(path).await.unwrap();
    custody.owner = Some(fixture.start(repair_probe.clone()).await);
    let owner = custody.owner.as_ref().unwrap();
    let settled =
        ImportedFootprint::read(owner.storage.as_ref(), &fixture.caller, &lease.run).await;
    assert_settled(&prior, &settled, &record);
    let expected: Vec<_> = std::iter::once(Observation::CommitReturned)
        .chain(DEPENDENTS.into_iter().flat_map(|id| {
            [
                Observation::Notice(OrchestratorEvent::TaskStatusChanged {
                    task_id: id.into(),
                    from: TaskStatus::Todo,
                    to: TaskStatus::Failed,
                }),
                Observation::Notice(OrchestratorEvent::TaskCascadeFailed {
                    task_id: id.into(),
                    failed_dependency_id: ROOT.into(),
                    reason: REASON.into(),
                }),
            ]
        }))
        .chain(std::iter::once(Observation::AckEntered))
        .collect();
    let mut applied = vec![Action::Finish];
    applied.extend(record.event_gaps.iter().map(|_| Action::Gap));
    applied.extend(DEPENDENTS.map(Action::Dependent));
    applied.push(Action::RunEvidence);
    assert_eq!(finish_actions(&repaired), [applied]);
    assert_eq!(*repaired.trace.lock().unwrap(), expected);
    assert_eq!(
        *repaired.ack.lock().unwrap(),
        std::slice::from_ref(&settled)
    );
    assert!(!spool_file.exists());
    gate(owner, &repair_probe, false).await;
    assert_eq!(
        inventory(&mut custody.tool, path, &fixture.source).await,
        retained
    );

    repaired
        .spool
        .get()
        .unwrap()
        .persist(record.clone())
        .await
        .unwrap();
    assert_eq!(fs::read(&spool_file).unwrap(), exact_bytes);
    drop(repaired);
    custody.stop_owner(path).await.unwrap();
    let (cold, cold_probe) = observe(&fixture, Some(&lease.run));
    custody.owner = Some(fixture.start(cold_probe.clone()).await);
    let owner = custody.owner.as_ref().unwrap();
    assert_eq!(finish_actions(&cold), [vec![Action::Finish]]);
    assert_eq!(*cold.trace.lock().unwrap(), [Observation::AckEntered]);
    assert_eq!(*cold.ack.lock().unwrap(), std::slice::from_ref(&settled));
    assert!(!spool_file.exists());
    gate(owner, &cold_probe, false).await;
    assert_eq!(
        ImportedFootprint::read(owner.storage.as_ref(), &fixture.caller, &lease.run).await,
        settled
    );
    assert_eq!(
        inventory(&mut custody.tool, path, &fixture.source).await,
        retained
    );
}

fn assert_settled(before: &ImportedFootprint, after: &ImportedFootprint, record: &FinishRecord) {
    for (prior, settled) in before.tasks.iter().zip(&after.tasks) {
        assert_eq!(settled.revision, prior.revision.next().unwrap());
        assert!(matches!(&settled.entity, Entity::Task(task) if task.status == TaskStatus::Failed));
    }
    assert_eq!(after.run.revision, before.run.revision.next().unwrap());
    assert!(matches!(&after.run.entity, Entity::Run(run)
        if run.status == RunStatus::Failed && run.error == record.outcome.error));
    assert!(after.retries.is_empty() && after.leases.is_empty());
    assert_eq!(after.pending_intents, before.pending_intents);
    assert_eq!(after.sampled_intents, before.sampled_intents);
    assert_eq!(
        after.result.as_ref().map(|r| &r.summary),
        record.result.as_ref()
    );
    assert_eq!(after.usage.as_ref(), Some(&record.usage));
    assert_eq!(after.gaps, before.gaps);
    assert_eq!(
        after.totals,
        ProjectTotals {
            runs: before.totals.runs + 1,
            tasks_failed: before.totals.tasks_failed + 1,
            runtime_ms: before.totals.runtime_ms + record.policy.runtime_ms,
            ..before.totals.clone()
        }
    );
    assert!(
        matches!((&before.agent.entity, &after.agent.entity), (Entity::Agent(prior), Entity::Agent(settled))
        if settled.stats.tasks_failed == prior.stats.tasks_failed + 1 && settled.current_task.is_none())
    );
}

#[tokio::test]
async fn reversing_imported_r39_source_tie_reverses_only_the_tied_page_order() {
    run(Case::ReverseTie).await;
}
