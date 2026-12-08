//! R69 / R56 (G1): the order of a 1.0 project and the rotation of tied agents survive the
//! one-way import. A synthetic 1.0 project whose agent `_index.json` order differs from its
//! file-name order is imported by the real offline command. The imported agents are read back
//! through the storage port in persisted position order and drive the scheduler decision
//! (`LegacyScheduler`) on the imported SQLite database. Each pick is followed by the real
//! atomic finish (`finish_run`, which moves the agent to the end, atomic-finish R1), and the
//! result is compared turn by turn with the 1.0 file backend run on an untouched copy of the
//! same source (`AgentService::find_best_agent`, whose `save` moved an agent to the end).
//!
//! What this proves and what it does not: both selections end in the same `choose_agent`, so
//! the witness is the order and rotation that feed it (the importer's persisted position, the
//! port's position sort and the finish rotation), not the scoring rules, which scheduler.rs
//! and the conformance suite pin. No daemon runs; the tick loop (T14) and the claim-and-run
//! path through the engine (T24) are not exercised here.
use super::legacy_runs::run;
use orch_core::RunUsage;
use orch_core::scheduler::{Request, SchedAgent, SchedTask, Scheduler, SchedulerView};
use orch_core::storage::{AgentStore, StateStore};
use orch_core::store::finish::{
    AgentFinish, FinishOutcome, RunFinish, RunOutcome, TaskFinish, TotalsDelta,
};
use orch_core::store::leases::ClaimedRunOutcome;
use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, Record, Sort, Storage,
    StorageExt,
};
use orch_core::test_support::{SeqIdGenerator, make_agent, make_run, make_task};
use orch_domain::{Agent, AgentStatus, RunStatus, Task, TaskStatus, default_config, default_state};
use orch_engine::{AgentService, scheduler::LegacyScheduler};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_infra::storage::{FileAgentStore, FileStateStore, Paths};
use serde_json::Value;
use std::{fs, path::Path, process::Command, sync::Arc};

const STAMP: &str = "2025-01-01T00:00:00.000Z";
/// The 1.0 index order. The file names sort `a, b, c`: the two orders differ.
const INDEX_ORDER: [&str; 3] = ["agt_b", "agt_a", "agt_c"];
const TURNS: usize = 6;
/// The conformance vector of `tied_agents_rotate`: three tied agents listed b, a, c.
const ROTATION: [&str; TURNS] = ["agt_b", "agt_a", "agt_c", "agt_b", "agt_a", "agt_c"];

fn agent(id: &str) -> Agent {
    Agent {
        id: id.into(),
        name: id.into(),
        ..make_agent()
    }
}

fn task(id: &str) -> Task {
    Task {
        id: id.into(),
        created_at: STAMP.into(),
        updated_at: STAMP.into(),
        ..make_task()
    }
}

/// A 1.0 directory: an index of complete entities, one file per entity.
fn write_store<T: serde::Serialize>(
    orchestry: &Path,
    directory: &str,
    extension: &str,
    order: &[(&str, T)],
) {
    let dir = orchestry.join(directory);
    fs::create_dir_all(&dir).unwrap();
    let mut entries = Vec::new();
    for (id, value) in order {
        let value = serde_json::to_value(value).unwrap();
        fs::write(
            dir.join(format!("{id}.{extension}")),
            serde_json::to_vec(&value).unwrap(),
        )
        .unwrap();
        entries.push(value);
    }
    fs::write(
        dir.join("_index.json"),
        serde_json::to_vec(&entries).unwrap(),
    )
    .unwrap();
}

/// Three idle agents of equal score listed b, a, c, and two todo tasks listed work, next.
fn source(root: &Path) {
    let orchestry = root.join("source/.orchestry");
    fs::create_dir_all(&orchestry).unwrap();
    fs::write(
        orchestry.join("config.yml"),
        "project:\n  name: synthetic\n",
    )
    .unwrap();
    fs::write(
        orchestry.join("state.json"),
        serde_json::to_vec(&default_state()).unwrap(),
    )
    .unwrap();
    let agents: Vec<_> = INDEX_ORDER.iter().map(|id| (*id, agent(id))).collect();
    write_store(&orchestry, "agents", "yml", &agents);
    write_store(
        &orchestry,
        "tasks",
        "yml",
        &[
            ("tsk_work", task("tsk_work")),
            ("tsk_next", task("tsk_next")),
        ],
    );
}

fn file_names(orchestry: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(orchestry.join("agents"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "yml"))
        .map(|p| p.file_stem().unwrap().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

fn database(root: &Path) -> std::path::PathBuf {
    fs::read_dir(root.join("data"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.join("orch.db").is_file())
        .unwrap()
}

fn project_id(data_dir: &Path, root: &Path) -> String {
    let output = Command::new("/usr/bin/python3")
        .env_clear()
        .env("HOME", root.join("home"))
        .env("TMPDIR", root)
        .args([
            "-I",
            "-c",
            "import sqlite3,sys,json;c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True);print(json.dumps([r[0] for r in c.execute('SELECT DISTINCT project_id FROM project_config')]))",
        ])
        .arg(data_dir.join("orch.db"))
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let ids: Vec<String> = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(ids.len(), 1, "one project per imported database");
    ids.into_iter().next().unwrap()
}

/// The 1.0 source, imported by the real offline command; the typed port on the result.
struct Imported {
    root: tempfile::TempDir,
    storage: SqliteStorage,
    caller: Caller,
}

impl Imported {
    async fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        source(root.path());
        // The file-backend reference reads this copy; reads may rebuild an index.
        copy(&root.path().join("source"), &root.path().join("reference"));
        let report: Value = run(root.path(), &["--yes"], 0);
        assert_eq!(report["unfinished"], false, "{report}");
        let data_dir = database(root.path());
        let project = project_id(&data_dir, root.path());
        let data = Arc::new(
            DataDir::acquire(
                &data_dir,
                &Holder {
                    kind: LockKind::Import,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "synthetic typed observer".into(),
                },
            )
            .unwrap(),
        );
        let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
        let caller = Caller {
            project,
            principal: Principal::Owner {
                identity: "local_owner".into(),
            },
        };
        Self {
            root,
            storage,
            caller,
        }
    }

    async fn list(&self, filter: Filter, sort: Sort) -> Vec<Record> {
        let view = self.storage.read(self.caller.clone()).await.unwrap();
        let page = view
            .list(
                &filter,
                &PageRequest {
                    limit: 1000,
                    sort,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(page.next_cursor.is_none());
        page.items
    }

    async fn agents(&self, sort: Sort) -> Vec<Record> {
        self.list(Filter::Agents, sort).await
    }

    /// The scheduler's view of the imported database; the ordinal is the persisted position.
    async fn view(&self) -> SchedulerView {
        let tasks = self
            .list(
                Filter::Tasks {
                    status: None,
                    goal: None,
                },
                Sort::Position,
            )
            .await
            .into_iter()
            .map(|r| match r.entity {
                Entity::Task(task) => SchedTask {
                    ordinal: r.position,
                    task: *task,
                },
                other => panic!("{other:?}"),
            })
            .collect();
        let agents = self
            .agents(Sort::Default)
            .await
            .into_iter()
            .map(|r| match r.entity {
                Entity::Agent(agent) => SchedAgent {
                    ordinal: r.position,
                    agent: *agent,
                },
                other => panic!("{other:?}"),
            })
            .collect();
        SchedulerView {
            request: Request::Tick,
            now_ms: 1_000_000,
            tasks,
            agents,
            leases: Vec::new(),
            retries: Vec::new(),
            paused_goals: Default::default(),
            controller: None,
            max_local_runs: 5,
        }
    }

    async fn agent_ids(&self, sort: Sort) -> Vec<String> {
        self.agents(sort)
            .await
            .iter()
            .map(|r| r.entity.id().to_owned())
            .collect()
    }

    /// Dispatch and finish one run of `agent` on `task`, as the supervisor does: the claim
    /// allocates the run, then one atomic finish ends it with the task back to todo and the
    /// agent idle again with one more run and no success or failure, so scores stay equal.
    async fn dispatch_and_finish(&self, turn: usize, task: &str, agent: &str) {
        let (task, agent) = (task.to_owned(), agent.to_owned());
        let outcome = self
            .storage
            .transaction(self.caller.clone(), Lane::Entities, move |u| {
                let task_record = u.get(EntityKind::Task, &task)?.unwrap();
                let agent_record = u.get(EntityKind::Agent, &agent)?.unwrap();
                let (Entity::Task(mut next_task), Entity::Agent(mut next_agent)) =
                    (task_record.entity, agent_record.entity)
                else {
                    panic!("kinds")
                };
                // Dispatch: the task and the agent are marked; an ordinary update never moves.
                let mut busy_task = next_task.clone();
                busy_task.status = TaskStatus::InProgress;
                let task_record = u.update(Entity::Task(busy_task), task_record.revision)?;
                let mut busy_agent = next_agent.clone();
                busy_agent.status = AgentStatus::Running;
                busy_agent.current_task = Some(task.clone());
                let agent_record = u.update(Entity::Agent(busy_agent), agent_record.revision)?;
                let ClaimedRunOutcome::Granted { lease, .. } = u.allocate_claimed_run(
                    orch_domain::Run {
                        id: format!("run_{turn}"),
                        task_id: task.clone(),
                        agent_id: agent.clone(),
                        status: RunStatus::Running,
                        started_at: STAMP.into(),
                        ..make_run()
                    },
                    10,
                )?
                else {
                    panic!("a fresh claim is granted")
                };
                next_task.status = TaskStatus::Todo;
                next_agent.status = AgentStatus::Idle;
                next_agent.current_task = None;
                next_agent.stats.total_runs += 1;
                u.finish_run(
                    &RunFinish {
                        run: format!("run_{turn}"),
                        lineage: lease.lineage,
                        epoch: lease.epoch,
                        outcome: RunOutcome {
                            status: RunStatus::Cancelled,
                            finished_at: STAMP.into(),
                            error: None,
                            error_kind: None,
                            tokens: None,
                        },
                        usage: RunUsage::default(),
                        result: None,
                        task: Some(TaskFinish {
                            next: *next_task,
                            expected: task_record.revision,
                        }),
                        agent: Some(AgentFinish {
                            next: *next_agent,
                            expected: agent_record.revision,
                        }),
                        retry: None,
                        totals: TotalsDelta {
                            runs: 1,
                            ..Default::default()
                        },
                        remove_workspace: false,
                    },
                    100,
                )
            })
            .await
            .unwrap();
        assert!(matches!(outcome, FinishOutcome::Finished(_)), "{outcome:?}");
    }
}

fn copy(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_dir() {
            copy(&entry.path(), &to.join(entry.file_name()));
        } else {
            fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
        }
    }
}

#[tokio::test]
async fn imported_agents_keep_the_index_order_and_not_the_file_name_order() {
    let imported = Imported::new().await;
    assert_eq!(
        file_names(&imported.root.path().join("source/.orchestry")),
        ["agt_a", "agt_b", "agt_c"],
        "the fixture must differ in the two orders"
    );
    assert_eq!(imported.agent_ids(Sort::Default).await, INDEX_ORDER);
    assert_eq!(
        imported.agent_ids(Sort::Id).await,
        ["agt_a", "agt_b", "agt_c"]
    );
    let positions: Vec<u64> = imported
        .agents(Sort::Default)
        .await
        .iter()
        .map(|r| r.position)
        .collect();
    assert!(positions.windows(2).all(|w| w[0] < w[1]), "{positions:?}");
}

#[tokio::test]
async fn a_tick_on_the_imported_database_pairs_tasks_with_tied_agents_in_index_order() {
    let imported = Imported::new().await;
    let decision = LegacyScheduler.decide(&imported.view().await);
    let pairs: Vec<_> = decision
        .assignments
        .iter()
        .map(|a| (a.task_id.as_str(), a.agent_id.as_str()))
        .collect();
    assert_eq!(pairs, [("tsk_work", "agt_b"), ("tsk_next", "agt_a")]);
}

#[tokio::test]
async fn order_and_rotation_survive_import() {
    let imported = Imported::new().await;

    // The 1.0 reference: the file backend on an untouched copy of the source.
    let paths = Paths::new(imported.root.path().join("reference"));
    let agents: Arc<dyn AgentStore> = Arc::new(FileAgentStore::new(paths.clone()));
    let state: Arc<dyn StateStore> = Arc::new(FileStateStore::new(paths));
    let service = AgentService::new(
        agents.clone(),
        state,
        Arc::new(orch_engine::events::EventBus::new()),
        default_config(),
        Arc::new(SeqIdGenerator::new()),
    );
    let file_order = |list: Vec<Agent>| list.into_iter().map(|a| a.id).collect::<Vec<_>>();
    assert_eq!(file_order(agents.list().await.unwrap()), INDEX_ORDER);
    assert_eq!(
        imported.agent_ids(Sort::Default).await,
        file_order(agents.list().await.unwrap()),
        "before any dispatch the two backends list the agents alike"
    );

    let mut sqlite_picks = Vec::new();
    let mut file_picks = Vec::new();
    for turn in 0..TURNS {
        let decision = LegacyScheduler.decide(&imported.view().await);
        let first = decision
            .assignments
            .first()
            .expect("an idle agent and a todo task");
        let (task_id, picked) = (first.task_id.clone(), first.agent_id.clone());
        imported.dispatch_and_finish(turn, &task_id, &picked).await;
        sqlite_picks.push(picked);

        let mut chosen = service
            .find_best_agent(&task("tsk_work"))
            .await
            .unwrap()
            .unwrap();
        file_picks.push(chosen.id.clone());
        chosen.status = AgentStatus::Running;
        agents.save(&chosen).await.unwrap();
        chosen.status = AgentStatus::Idle;
        chosen.stats.total_runs += 1;
        agents.save(&chosen).await.unwrap();

        // A finished agent moves to the end, and the others keep their order, on both backends.
        assert_eq!(
            imported.agent_ids(Sort::Default).await,
            file_order(agents.list().await.unwrap()),
            "turn {turn}: the order after the finish"
        );
    }
    assert_eq!(file_picks, ROTATION, "the 1.0 reference rotates");
    assert_eq!(
        sqlite_picks, file_picks,
        "the imported database rotates alike"
    );
    assert_eq!(imported.agent_ids(Sort::Default).await, INDEX_ORDER);
}
