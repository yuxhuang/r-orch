//! Startup judgment of runs that no pending start names (R41, E445).
mod spent;
mod spool;

use super::*;
use crate::container::finish_spool::port::{
    FinishRecord, FinishSpool, FinishTraversal, Result as SpoolResult, SelectedFinish, Selection,
    SpoolError, TraversalStep,
};

/// One synthetic project that can be restarted over the same data directory.
struct Project {
    sqlite: bool,
    // Declaration order is drop order: every handle goes before the lock holder.
    storage: Arc<dyn Storage>,
    store: Option<Arc<SqliteStorage>>,
    authority: Authority,
    spool: Arc<dyn FinishSpool>,
    holder: Arc<DataDir>,
    fixture: diagnostic_fixture::Fixture,
}

impl Project {
    async fn new(sqlite: bool) -> Self {
        let fixture = diagnostic_fixture::Fixture::new("memory").await;
        let holder = real::data(&fixture.root.path().join("recovery-data"));
        let (authority, store) = open_recovery_store(&holder, sqlite).await;
        let storage = authority.storage(&caller()).unwrap();
        let spool = diagnostic_fixture::native_runtime_ports(fixture.root.path())
            .await
            .spool;
        Self {
            sqlite,
            storage,
            store,
            authority,
            spool,
            holder,
            fixture,
        }
    }

    async fn restart(self) -> Self {
        let Self {
            sqlite,
            storage,
            store,
            authority,
            spool,
            holder,
            fixture,
        } = self;
        let prior = authority.session.sequence;
        if let Some(store) = store {
            store.close().await.unwrap();
        }
        drop((storage, authority, holder));
        let holder = real::data(&fixture.root.path().join("recovery-data"));
        let (authority, store) = open_recovery_store(&holder, sqlite).await;
        assert_eq!(authority.session.previous, Some(prior));
        let storage = authority.storage(&caller()).unwrap();
        Self {
            sqlite,
            storage,
            store,
            authority,
            spool,
            holder,
            fixture,
        }
    }

    fn owner(&self, spool: Arc<dyn FinishSpool>) -> Arc<Owner> {
        Owner::new_runtime(
            self.storage.clone(),
            spool,
            caller(),
            self.authority.session.lineage.clone(),
        )
    }

    async fn recover(&self, owner: &Arc<Owner>, process: &Processes) -> FinishReport {
        startup(&self.authority, process, &caller(), &FixedClock::at(100))
            .recover(owner)
            .await
            .unwrap()
    }

    /// A leased run `rN` of task `tN` and agent `aN`, with no start intent.
    async fn leased(
        &self,
        n: usize,
        status: RunStatus,
        pid: Option<u32>,
        start: Option<&'static str>,
    ) -> FinishRecord {
        let id = format!("r{n}");
        let record = disposal_record_for(
            self.storage.as_ref(),
            "proj",
            &id,
            &format!("t{n}"),
            &format!("a{n}"),
        )
        .await;
        self.storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let row = unit.get(EntityKind::Run, &id)?.unwrap();
                let Entity::Run(mut run) = row.entity else {
                    unreachable!()
                };
                run.status = status;
                run.pid = pid;
                run.process_start = start.map(str::to_owned);
                unit.update(Entity::Run(run), row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
        record
    }

    async fn row(&self, kind: EntityKind, id: &str) -> Record {
        let view = self.storage.read(caller()).await.unwrap();
        view.get(kind, id).await.unwrap().unwrap()
    }

    async fn status(&self, id: &str) -> RunStatus {
        let Entity::Run(run) = self.row(EntityKind::Run, id).await.entity else {
            unreachable!()
        };
        run.status
    }

    /// Every row of run `rN` that judgment could write.
    async fn footprint(&self, n: usize) -> ([Record; 3], Option<Lease>) {
        let rows = [
            self.row(EntityKind::Run, &format!("r{n}")).await,
            self.row(EntityKind::Task, &format!("t{n}")).await,
            self.row(EntityKind::Agent, &format!("a{n}")).await,
        ];
        let view = self.storage.read(caller()).await.unwrap();
        (rows, view.read_lease(&format!("t{n}")).await.unwrap())
    }

    async fn assert_ended(&self, n: usize) {
        let ([run, task, agent], lease) = self.footprint(n).await;
        let (Entity::Run(run), Entity::Task(task), Entity::Agent(agent)) =
            (run.entity, task.entity, agent.entity)
        else {
            unreachable!()
        };
        assert_eq!(run.status, RunStatus::Cancelled, "r{n}");
        assert_eq!(run.finished_at, Some(iso_from_epoch_ms(100)), "r{n}");
        assert_eq!(task.status, TaskStatus::Cancelled, "r{n}");
        assert_eq!(agent.status, AgentStatus::Idle, "r{n}");
        assert_eq!(lease, None, "r{n}");
    }

    async fn close(self) {
        if let Some(store) = self.store {
            store.close().await.unwrap();
        }
    }
}

enum Script {
    /// Replay never surfaces the file, so only the per-run lookup can see it.
    Unsurfaced,
    /// The lookup misses the file, so only the replay ticket can keep the run.
    Unlisted,
    LookupFails(&'static str),
    /// A traversal that never reaches its end.
    Endless,
    /// The file goes as soon as replay has read it.
    Vanishes(std::path::PathBuf),
}

struct Scripted {
    inner: Arc<dyn FinishSpool>,
    script: Script,
}

#[async_trait::async_trait]
impl FinishSpool for Scripted {
    async fn persist(&self, finish: FinishRecord) -> SpoolResult<()> {
        self.inner.persist(finish).await
    }
    async fn select(&self) -> SpoolResult<Selection> {
        self.inner.select().await
    }
    async fn traverse(&self, cursor: &FinishTraversal) -> SpoolResult<TraversalStep> {
        let (entry, left) = match &self.script {
            Script::Unsurfaced => (None, 0),
            Script::Endless => (Some(Err(SpoolError::Invalid)), 1),
            Script::Vanishes(path) => {
                let step = self.inner.traverse(cursor).await?;
                if step.entry.is_some() {
                    std::fs::remove_file(path).unwrap();
                }
                return Ok(step);
            }
            Script::Unlisted | Script::LookupFails(_) => return self.inner.traverse(cursor).await,
        };
        Ok(TraversalStep {
            cursor: cursor.clone(),
            entry,
            pending: left,
            unexamined: left,
            unrecognized: vec![],
            changed: false,
        })
    }
    async fn select_exact(
        &self,
        finish: FinishRecord,
    ) -> SpoolResult<Option<Arc<dyn SelectedFinish>>> {
        match &self.script {
            Script::Unlisted => Ok(None),
            Script::LookupFails(run) if finish.run == *run => Err(SpoolError::Unavailable),
            _ => self.inner.select_exact(finish).await,
        }
    }
}

#[tokio::test]
async fn judgment_keeps_only_the_live_recorded_process() {
    for sqlite in [false, true] {
        let project = Project::new(sqlite).await;
        let running = RunStatus::Running;
        project.leased(1, running, Some(PID), Some(IDENTITY)).await;
        project
            .leased(2, running, Some(PID), Some("synthetic-start-0"))
            .await;
        project.leased(3, running, Some(PID), None).await;
        project.leased(4, running, None, None).await;
        project
            .leased(5, RunStatus::Preparing, Some(PID), Some(IDENTITY))
            .await;
        project.leased(6, running, Some(PID), Some(IDENTITY)).await;
        project
            .storage
            .transaction(caller(), Lane::Entities, |unit| {
                let lease = unit.get_lease("t6")?.unwrap();
                unit.release_lease("t6", &lease.lineage, lease.epoch)?;
                Ok(())
            })
            .await
            .unwrap();

        let project = project.restart().await;
        let live = project.footprint(1).await;
        let process = Processes::new(Some(IDENTITY));
        let owner = project.owner(project.spool.clone());
        let report = project.recover(&owner, &process).await;

        assert_eq!(project.footprint(1).await, live, "sqlite={sqlite}");
        for n in 2..=6 {
            project.assert_ended(n).await;
        }
        // Only r1 and r2 are leased, running and recorded with an identity.
        assert_eq!(process.probes.load(Ordering::SeqCst), 2);
        assert_eq!(report.kept_runs, 0);

        // A later start judges the same rows again and writes nothing twice.
        let ended = project.footprint(2).await;
        owner.shutdown().await.unwrap();
        drop(owner);
        let project = project.restart().await;
        let owner = project.owner(project.spool.clone());
        project.recover(&owner, &process).await;
        assert_eq!(project.footprint(2).await, ended);
        assert_eq!(project.footprint(1).await, live);
        project.close().await;
    }
}

#[tokio::test]
async fn a_run_in_finish_custody_is_kept_beside_an_ended_one() {
    for sqlite in [false, true] {
        for case in ["parked", "ticket only", "unsurfaced", "lookup error"] {
            eprintln!("sqlite={sqlite} {case}");
            let project = Project::new(sqlite).await;
            let mut record = project.leased(1, RunStatus::Preparing, None, None).await;
            project.leased(2, RunStatus::Preparing, None, None).await;
            let project = project.restart().await;
            let parked = matches!(case, "parked" | "ticket only");
            if parked {
                record.lineage = "earlier-synthetic-lineage".into();
            }
            if case != "lookup error" {
                project.spool.persist(record).await.unwrap();
            }
            let spool = match case {
                "parked" => project.spool.clone(),
                _ => Arc::new(Scripted {
                    inner: project.spool.clone(),
                    script: match case {
                        "ticket only" => Script::Unlisted,
                        "unsurfaced" => Script::Unsurfaced,
                        _ => Script::LookupFails("r1"),
                    },
                }),
            };
            let kept = project.footprint(1).await;
            let process = Processes::new(None);
            let owner = project.owner(spool);
            let report = project.recover(&owner, &process).await;

            assert_eq!(project.footprint(1).await, kept, "{case}");
            project.assert_ended(2).await;
            assert_eq!(report.kept_runs, 1, "{case}");
            assert_eq!(owner.report().await.kept_runs, 1, "{case}");
            if parked {
                assert!(report.recovery_required && !report.claims_allowed());
            }
            owner.shutdown().await.unwrap();
            project.close().await;
        }
    }
}

#[tokio::test]
async fn a_damaged_or_contradictory_binding_keeps_its_run() {
    for sqlite in [false, true] {
        for case in ["earlier", "stale lease", "same session", "unreadable"] {
            // The file reference refuses its whole document on unreadable
            // evidence, so only SQLite can confine the damage to one run.
            if case == "unreadable" && !sqlite {
                continue;
            }
            eprintln!("sqlite={sqlite} {case}");
            let project = Project::new(sqlite).await;
            project.leased(1, RunStatus::Preparing, None, None).await;
            project.leased(2, RunStatus::Preparing, None, None).await;
            let prior = project.authority.session.sequence;
            let project = project.restart().await;
            let mut binding = RestartBinding {
                lease: project.footprint(1).await.1.unwrap(),
                session: prior,
                evidence: ExecutionIdentity::Local {
                    boot_id: "synthetic-boot".into(),
                    pid: PID,
                    start_ticks: 1,
                },
            };
            match case {
                "stale lease" => binding.lease.expires_at += 1,
                "same session" => binding.session = project.authority.session.sequence,
                _ => {}
            }
            let holder = project.holder.clone();
            let sqlite_store = project.sqlite;
            tokio::task::spawn_blocking(move || {
                seed_offline_binding(&holder, sqlite_store, &binding);
                if case == "unreadable" {
                    let conn =
                        open_connection(&holder, ConnectionRole::Writer, Synchronous::Normal)
                            .unwrap();
                    let damaged = conn
                        .execute("UPDATE restart_bindings SET evidence = '{}'", [])
                        .unwrap();
                    assert_eq!(damaged, 1);
                }
            })
            .await
            .unwrap();

            let kept = project.footprint(1).await;
            let process = Processes::new(None);
            let owner = project.owner(project.spool.clone());
            let report = project.recover(&owner, &process).await;

            if case == "earlier" {
                // The control: a sound earlier binding does not keep a run.
                project.assert_ended(1).await;
                assert_eq!(report.kept_runs, 0);
            } else {
                assert_eq!(project.footprint(1).await, kept, "{case}");
                assert_eq!(report.kept_runs, 1, "{case}");
            }
            project.assert_ended(2).await;
            assert_eq!(process.probes.load(Ordering::SeqCst), 0);
            project.close().await;
        }
    }
}

/// Start identity of the local evidence with one start tick.
const BOUND_START: &str = "linux:synthetic-boot:1";

fn local(pid: u32, start_ticks: u64) -> ExecutionIdentity {
    ExecutionIdentity::Local {
        boot_id: "synthetic-boot".into(),
        pid,
        start_ticks,
    }
}

async fn bind(project: &Project, n: usize, session: i64, evidence: ExecutionIdentity) {
    let binding = RestartBinding {
        lease: project.footprint(n).await.1.unwrap(),
        session,
        evidence,
    };
    let holder = project.holder.clone();
    let sqlite = project.sqlite;
    tokio::task::spawn_blocking(move || seed_offline_binding(&holder, sqlite, &binding))
        .await
        .unwrap();
}

/// Replaces the evidence of `t1` between its classification and its write.
struct RebindBeforeWrite {
    holder: Arc<DataDir>,
    sqlite: bool,
    evidence: ExecutionIdentity,
}

impl Clock for RebindBeforeWrite {
    fn now_ms(&self) -> i64 {
        if self.sqlite {
            let conn =
                open_connection(&self.holder, ConnectionRole::Writer, Synchronous::Normal).unwrap();
            let evidence = serde_json::to_string(&self.evidence).unwrap();
            let changed = conn
                .execute(
                    "UPDATE restart_bindings SET evidence = ?1 WHERE task_id = 't1'",
                    [evidence],
                )
                .unwrap();
            assert_eq!(changed, 1);
        } else {
            let path = file_restart_document(&self.holder);
            let mut document: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            let stored = &mut document["restart"]["bindings"]["t1"]["evidence"];
            assert!(stored.is_object());
            *stored = serde_json::to_value(&self.evidence).unwrap();
            std::fs::write(path, serde_json::to_vec(&document).unwrap()).unwrap();
        }
        100
    }
    fn now_iso(&self) -> String {
        unreachable!("startup uses one timestamp for every row")
    }
}

#[tokio::test]
async fn a_binding_that_contradicts_the_recorded_identity_keeps_its_run() {
    for sqlite in [false, true] {
        let running = RunStatus::Running;
        let project = Project::new(sqlite).await;
        for n in 1..=3 {
            project
                .leased(n, running, Some(PID), Some(BOUND_START))
                .await;
        }
        project
            .leased(4, RunStatus::Preparing, Some(PID), Some(BOUND_START))
            .await;
        project.leased(5, running, Some(PID), None).await;
        let prior = project.authority.session.sequence;
        let project = project.restart().await;
        bind(&project, 1, prior, local(PID + 1, 1)).await;
        bind(&project, 2, prior, local(PID, 2)).await;
        bind(&project, 3, prior, local(PID, 1)).await;
        bind(&project, 4, prior, local(PID + 1, 2)).await;
        bind(&project, 5, prior, local(PID, 2)).await;
        let kept = [project.footprint(1).await, project.footprint(2).await];
        let process = Processes::new(None);
        let owner = project.owner(project.spool.clone());
        let report = project.recover(&owner, &process).await;

        assert_eq!(project.footprint(1).await, kept[0], "pid, sqlite={sqlite}");
        assert_eq!(
            project.footprint(2).await,
            kept[1],
            "start, sqlite={sqlite}"
        );
        assert_eq!(report.kept_runs, 2, "sqlite={sqlite}");
        // Agreement, a preparing run and a field never recorded keep nothing.
        for n in 3..=5 {
            project.assert_ended(n).await;
        }
        assert_eq!(process.probes.load(Ordering::SeqCst), 1);
        owner.shutdown().await.unwrap();
        project.close().await;

        for (field, changed) in [("pid", local(PID + 1, 1)), ("start", local(PID, 2))] {
            eprintln!("sqlite={sqlite} {field} changed before the write");
            let project = Project::new(sqlite).await;
            project
                .leased(1, running, Some(PID), Some(BOUND_START))
                .await;
            let prior = project.authority.session.sequence;
            let project = project.restart().await;
            bind(&project, 1, prior, local(PID, 1)).await;
            let before = project.footprint(1).await;
            let clock = RebindBeforeWrite {
                holder: project.holder.clone(),
                sqlite,
                evidence: changed,
            };
            let owner = project.owner(project.spool.clone());
            let report = startup(&project.authority, &Processes::new(None), &caller(), &clock)
                .recover(&owner)
                .await
                .unwrap();
            assert_eq!(project.footprint(1).await, before, "{field}");
            assert_eq!(report.kept_runs, 1, "{field}");
            owner.shutdown().await.unwrap();
            project.close().await;
        }
    }
}

#[tokio::test]
async fn an_incomplete_replay_traversal_judges_no_run() {
    for sqlite in [false, true] {
        let project = Project::new(sqlite).await;
        project.leased(1, RunStatus::Preparing, None, None).await;
        let project = project.restart().await;
        let before = project.footprint(1).await;
        let process = Processes::new(None);
        let owner = project.owner(Arc::new(Scripted {
            inner: project.spool.clone(),
            script: Script::Endless,
        }));
        let report = project.recover(&owner, &process).await;
        assert!(report.recovery_required && !report.claims_allowed());
        assert_eq!(project.footprint(1).await, before);
        assert_eq!(report.kept_runs, 0);

        // The same store with a traversal that ends does judge the run.
        let owner = project.owner(project.spool.clone());
        project.recover(&owner, &process).await;
        project.assert_ended(1).await;
        project.close().await;
    }
}

#[tokio::test]
async fn only_the_first_use_of_a_finish_owner_judges_runs() {
    for sqlite in [false, true] {
        for earlier_use in ["recovery pass", "finish", "startup"] {
            eprintln!("sqlite={sqlite} {earlier_use}");
            let project = Project::new(sqlite).await;
            let record = project.leased(2, RunStatus::Running, None, None).await;
            let project = project.restart().await;
            let process = Processes::new(None);
            let owner = project.owner(project.spool.clone());
            match earlier_use {
                // Every claim admission runs a recovery pass before it claims.
                "recovery pass" => {
                    owner.recover().await.unwrap();
                }
                "finish" => {
                    let mut record = record;
                    record.lineage = project.authority.session.lineage.clone();
                    owner.submit(record).await.unwrap();
                }
                _ => {
                    project.recover(&owner, &process).await;
                }
            }
            // A run that appears after that use may be this process's own.
            project.leased(1, RunStatus::Preparing, None, None).await;
            let before = project.footprint(1).await;
            project.recover(&owner, &process).await;
            assert_eq!(project.footprint(1).await, before, "{earlier_use}");
            owner.shutdown().await.unwrap();
            project.close().await;
        }
    }
}

#[tokio::test]
async fn judgment_reads_every_page_and_leaves_finished_runs() {
    for sqlite in [false, true] {
        let project = Project::new(sqlite).await;
        project
            .storage
            .transaction(caller(), Lane::Entities, |unit| {
                for n in 0..205 {
                    let mut run = orch_core::test_support::make_run();
                    run.id = format!("run-{n:03}");
                    run.task_id = format!("task-{n:03}");
                    run.status = match n % 2 {
                        0 => RunStatus::Preparing,
                        _ => RunStatus::Succeeded,
                    };
                    unit.create(Entity::Run(Box::new(run)))?;
                }
                Ok(())
            })
            .await
            .unwrap();
        let project = project.restart().await;
        let finished = project.row(EntityKind::Run, "run-203").await;
        let owner = project.owner(project.spool.clone());
        project.recover(&owner, &Processes::new(None)).await;
        for n in (0..205).step_by(2) {
            assert_eq!(
                project.status(&format!("run-{n:03}")).await,
                RunStatus::Cancelled
            );
        }
        assert_eq!(project.row(EntityKind::Run, "run-203").await, finished);
        project.close().await;
    }
}

#[tokio::test]
async fn an_unreadable_process_keeps_its_run_beside_an_ended_one() {
    for sqlite in [false, true] {
        let project = Project::new(sqlite).await;
        let running = RunStatus::Running;
        project.leased(1, running, Some(PID), Some(IDENTITY)).await;
        project.leased(2, RunStatus::Preparing, None, None).await;
        let project = project.restart().await;
        let before = project.footprint(1).await;
        let process = Processes::new(None);
        process.fail_next_observation.store(true, Ordering::SeqCst);
        let owner = project.owner(project.spool.clone());
        let report = project.recover(&owner, &process).await;
        assert_eq!(project.footprint(1).await, before);
        assert_eq!(report.kept_runs, 1);
        project.assert_ended(2).await;
        project.close().await;
    }
}

/// Changes the stored facts between the observation and the fenced write.
struct ChangeBeforeWrite {
    holder: Arc<DataDir>,
    change: &'static str,
}

impl Clock for ChangeBeforeWrite {
    fn now_ms(&self) -> i64 {
        let conn =
            open_connection(&self.holder, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        assert_eq!(conn.execute(self.change, []).unwrap(), 1);
        100
    }
    fn now_iso(&self) -> String {
        unreachable!("startup uses one timestamp for every row")
    }
}

#[tokio::test]
async fn facts_that_change_after_judgment_are_not_written_over() {
    for change in [
        "UPDATE runs SET revision = revision + 1 WHERE id = 'r1'",
        "UPDATE leases SET expires_at = expires_at + 1 WHERE task_id = 't1'",
        "INSERT INTO restart_bindings
            (project_id, task_id, agent_id, run_id, lineage, epoch, expires_at, session, evidence)
         SELECT project_id, task_id, agent_id, run_id, lineage, epoch, expires_at, 1, '{}'
         FROM leases WHERE task_id = 't1'",
    ] {
        eprintln!("{change}");
        let project = Project::new(true).await;
        project.leased(1, RunStatus::Preparing, None, None).await;
        let project = project.restart().await;
        let owner = project.owner(project.spool.clone());
        let clock = ChangeBeforeWrite {
            holder: project.holder.clone(),
            change,
        };
        let result = startup(&project.authority, &Processes::new(None), &caller(), &clock)
            .recover(&owner)
            .await;
        assert!(matches!(result, Err(Error::Store(_))), "{result:?}");
        assert_eq!(project.status("r1").await, RunStatus::Preparing);
    }
}
