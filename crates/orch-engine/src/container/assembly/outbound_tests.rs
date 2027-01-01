//! The native outbound entry through the normal assembly: real SQLite, the real
//! directory files, a scripted link in place of a socket. Zero controller Agent
//! rows exist for the worker's agents in any of these.
use super::*;
use crate::orchestrator::lifecycle_v2::outbound::{
    Dispatched, Request,
    tests::{ALIAS, Link, REMOTE, Stops, full, is_elapsed_stopped},
};
use crate::peer_facade::PeerFacade as _;
use orch_core::store::{Entity, EntityKind, Filter, Lane, StorageExt};
use orch_domain::{AgentStatus, RemoteConfig, RemoteStatus, TaskStatus};
use orch_infra::storage::remote::FileRemoteStore;

fn caller() -> Caller {
    Caller {
        project: "outbound-entry".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

struct Entry {
    root: tempfile::TempDir,
    engine: Inactive,
    link: Arc<Link>,
    /// Writes the directory files that the transport would.
    publisher: FileRemoteStore,
}

fn advertised(id: &str, name: &str) -> orch_domain::Agent {
    let mut agent = orch_core::test_support::make_agent();
    agent.id = id.into();
    agent.name = name.into();
    agent.capabilities = vec!["linux".into()];
    agent
}

fn status(online: bool, agents: Vec<orch_domain::Agent>) -> RemoteStatus {
    RemoteStatus {
        alias: ALIAS.into(),
        addr: "127.0.0.1:7690".into(),
        online,
        last_seen: None,
        last_error: None,
        peer_name: Some("worker".into()),
        instance_id: Some("worker-instance-1".into()),
        os: Some("linux".into()),
        agents,
        peer_version: None,
        link_state: orch_domain::LinkState::Online,
        next_retry_at: None,
        attempts: 0,
    }
}

async fn entry() -> Entry {
    entry_with(ElapsedSeam::default()).await
}

async fn entry_with(elapsed: ElapsedSeam) -> Entry {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let data =
        Arc::new(DataDir::acquire(&root.path().join("data"), &super::tests::holder()).unwrap());
    start_with(root, data, elapsed).await
}

async fn start(root: tempfile::TempDir, data: Arc<DataDir>) -> Entry {
    start_with(root, data, ElapsedSeam::default()).await
}

async fn start_with(root: tempfile::TempDir, data: Arc<DataDir>, elapsed: ElapsedSeam) -> Entry {
    let paths = Paths::new(root.path());
    let engine = build_with(
        root.path().into(),
        data,
        caller(),
        super::tests::image(root.path()),
        super::tests::environment(root.path()),
        super::tests::seams(root.path()),
        elapsed,
    )
    .await
    .unwrap();
    let link = Link::new(engine.storage.clone(), engine.peer.take_issuer().unwrap());
    // The transport hands back one retained stream per discovered original,
    // never a new Submit; here each is silent.
    let recovered = engine
        .peer
        .prepare()
        .await
        .unwrap()
        .iter()
        .map(|_| orch_core::remote::RemoteExecuteHandle {
            pid: 0,
            events: Box::pin(futures::stream::pending()),
        })
        .collect();
    engine
        .peer
        .install(link.clone(), link.clone(), recovered)
        .unwrap();
    let publisher = FileRemoteStore::new(paths.clone());
    Entry {
        root,
        engine,
        link,
        publisher,
    }
}

impl Entry {
    async fn advertise(&self, online: bool, agents: Vec<orch_domain::Agent>) {
        if self.publisher.list().await.unwrap().is_empty() {
            self.publisher
                .add(RemoteConfig {
                    alias: ALIAS.into(),
                    addr: "127.0.0.1:7690".into(),
                    added_at: "2026-12-09T00:00:00Z".into(),
                })
                .await
                .unwrap();
        }
        self.publisher
            .write_status(&status(online, agents.clone()))
            .await
            .unwrap();
        // The scripted link tells the alias view what a transport would.
        let facade = &self.engine.facade;
        let registry = facade.remotes().await.expect("remotes");
        let ticket = facade
            .link_begin(&registry[0], facade.link_numbers()[ALIAS])
            .expect("link attempt");
        if online {
            facade.link_ready(&ticket, &status(online, agents));
        }
    }
    async fn seed(&self, id: &str, edit: impl FnOnce(&mut orch_domain::Task) + Send + 'static) {
        let id = id.to_owned();
        self.engine
            .storage
            .transaction(caller(), Lane::Entities, move |u| {
                let mut task = orch_core::test_support::make_task();
                task.id = id;
                task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
                edit(&mut task);
                u.create(Entity::Task(Box::new(task)))
            })
            .await
            .unwrap();
    }
    fn request(&self, task: &str, agent: &str, key: &str) -> Request {
        Request {
            task: task.into(),
            agent: agent.into(),
            key: full(key),
            explicit: false,
        }
    }
    async fn rows(&self, filter: Filter) -> Vec<orch_core::store::Record> {
        let view = self.engine.storage.read(caller()).await.unwrap();
        let mut request = orch_core::store::PageRequest::default();
        let mut rows = Vec::new();
        loop {
            let page = view.list(&filter, &request).await.unwrap();
            rows.extend(page.items);
            match page.next_cursor {
                Some(cursor) => request.cursor = Some(cursor),
                None => return rows,
            }
        }
    }
    async fn untouched(&self, task: &str) {
        let rows = self
            .rows(Filter::Tasks {
                status: None,
                goal: None,
            })
            .await;
        let row = rows.iter().find(|r| r.entity.id() == task).unwrap();
        assert!(
            matches!(&row.entity, Entity::Task(t) if t.status == TaskStatus::Todo && t.attempts == 0 && t.assignee.is_none()),
            "{row:?}"
        );
        assert!(
            self.engine
                .storage
                .read(caller())
                .await
                .unwrap()
                .read_lease(task)
                .await
                .unwrap()
                .is_none()
        );
    }
    async fn agents(&self) -> usize {
        self.rows(Filter::Agents).await.len()
    }
}

#[tokio::test]
async fn a_display_name_resolves_once_and_the_claim_submits_to_the_worker_agent() {
    let e = entry().await;
    e.advertise(true, vec![advertised("w-agent", "WAgent")])
        .await;
    e.seed("tsk_a", |t| t.title = "remote work".into()).await;
    let done = e
        .engine
        .outbound
        .dispatch(e.request("tsk_a", "WAgent@worker", "first"))
        .await
        .unwrap();
    let Dispatched::Submitted {
        task,
        run,
        agent,
        alias,
        epoch,
    } = done
    else {
        panic!("{done:?}")
    };
    assert_eq!(
        (task.as_str(), agent.as_str(), alias.as_str(), epoch),
        ("tsk_a", REMOTE, ALIAS, 1)
    );
    assert_eq!(
        e.link.calls(),
        [format!("pin:{run}"), format!("submit:{run}")]
    );
    {
        let sent = e.link.sent.lock().unwrap();
        assert_eq!(sent[0].agent_id, "w-agent");
        assert_eq!(sent[0].exec_key, run);
        assert_eq!(sent[0].title, "remote work");
        assert!(sent[0].prompt.contains("remote work"));
    }
    assert_eq!(e.agents().await, 0);
    let reservation = e
        .engine
        .storage
        .read(caller())
        .await
        .unwrap()
        .read_peer_reservation(ALIAS, &run)
        .await
        .unwrap();
    assert!(reservation.is_some(), "the original reservation is durable");
    let report = e.engine.shutdown().await;
    assert_eq!(report.failed(), 0);
}

#[tokio::test]
async fn composed_launch_installation_puts_the_disk_check_on_outbound_starts() {
    struct Probe(bool);
    #[async_trait::async_trait]
    impl DiskProbe for Probe {
        async fn space(&self, _: &Path) -> io::Result<FilesystemSpace> {
            if self.0 {
                Ok(FilesystemSpace {
                    available_bytes: 0,
                    total_bytes: 16 * 1024 * 1024 * 1024,
                })
            } else {
                Err(io::Error::other("invented disk unavailable"))
            }
        }
    }

    for (low, reason) in [(true, "disk_floor"), (false, "disk_unavailable")] {
        let e = entry().await;
        e.advertise(true, vec![advertised("w-agent", "WAgent")])
            .await;
        e.seed("tsk_disk", |_| {}).await;
        let request = e.request("tsk_disk", "WAgent@worker", "disk");
        let Entry {
            root,
            engine,
            link,
            publisher,
        } = e;
        let storage = engine.storage.clone();
        let runtime = super::tests::runtime_over(engine);
        let controls = Arc::new(crate::joined_controls::Controls::new(
            std::time::Instant::now,
        ));
        runtime
            .serve_dispatch(controls.clone(), false, Some(true), None)
            .await
            .expect("serve the switch");
        runtime
            .install_launches(Arc::new(Probe(low)))
            .expect("install both disk routes");
        controls.step(|book, seen| book.activate(seen));
        let before = storage
            .read(caller())
            .await
            .expect("seeded snapshot")
            .get(EntityKind::Task, "tsk_disk")
            .await
            .expect("seeded task");
        let refused = runtime
            .dispatch_remote(request)
            .await
            .expect("outbound disk refusal");
        assert_eq!(refused, Dispatched::Blocked(reason));
        let view = storage
            .read(caller())
            .await
            .expect("snapshot after refusal");
        assert_eq!(
            view.get(EntityKind::Task, "tsk_disk")
                .await
                .expect("task after refusal"),
            before
        );
        assert!(view.read_leases().await.expect("lease rows").is_empty());
        assert!(
            view.read_pending_intents(0, 16)
                .await
                .expect("intent rows")
                .is_empty()
        );
        let runs = Filter::Runs {
            task: None,
            agent: None,
            finished_since: None,
        };
        assert!(
            view.list(&runs, &PageRequest::default())
                .await
                .expect("run rows")
                .items
                .is_empty()
        );
        assert!(link.calls().is_empty(), "no pin or Submit");
        drop((view, storage, link, publisher));
        assert_eq!(runtime.shutdown().await.failed, 0);
        drop((runtime, root));
    }
}

#[tokio::test]
async fn a_served_switch_refuses_fresh_outbound_starts_until_launch_installation_completes() {
    struct Ample;
    #[async_trait::async_trait]
    impl DiskProbe for Ample {
        async fn space(&self, _: &Path) -> io::Result<FilesystemSpace> {
            Ok(FilesystemSpace {
                available_bytes: 8 * 1024 * 1024 * 1024,
                total_bytes: 16 * 1024 * 1024 * 1024,
            })
        }
    }

    let e = entry().await;
    e.advertise(
        true,
        vec![
            advertised("w-agent", "WAgent"),
            advertised("w-other", "Other"),
        ],
    )
    .await;
    e.seed("tsk_stored", |_| {}).await;
    e.seed("tsk_fresh", |_| {}).await;
    let stored = e.request("tsk_stored", "WAgent@worker", "stored");
    let fresh = e.request("tsk_fresh", "w-other@worker", "fresh");
    let Entry {
        root,
        engine,
        link,
        publisher,
    } = e;
    let storage = engine.storage.clone();
    let runtime = super::tests::runtime_over(engine);
    // A runtime that serves no switch keeps its standalone contract: this
    // start stores the receipt that the refused runtime must still replay.
    let Dispatched::Submitted { run, .. } = runtime
        .dispatch_remote(stored.clone())
        .await
        .expect("a start before any switch is served")
    else {
        panic!("the standalone start was not submitted")
    };
    let controls = Arc::new(crate::joined_controls::Controls::new(
        std::time::Instant::now,
    ));
    runtime
        .serve_dispatch(controls.clone(), false, Some(true), None)
        .await
        .expect("serve the switch");
    controls.step(|book, seen| book.activate(seen));

    // Installation is absent: the entry gives out nothing.
    let calls = link.calls();
    let read = |storage: Arc<SqliteStorage>| async move {
        let view = storage.read(caller()).await.expect("a snapshot");
        let task = view
            .get(EntityKind::Task, "tsk_fresh")
            .await
            .expect("the fresh task");
        let lease = view.read_lease("tsk_fresh").await.expect("lease rows");
        let leases = view.read_leases().await.expect("lease rows").len();
        let intents = view
            .read_pending_intents(0, 16)
            .await
            .expect("intent rows")
            .len();
        let runs = view
            .list(
                &Filter::Runs {
                    task: Some("tsk_fresh".into()),
                    agent: None,
                    finished_since: None,
                },
                &PageRequest::default(),
            )
            .await
            .expect("fresh task run rows")
            .items;
        (task, lease, leases, intents, runs)
    };
    let before = read(storage.clone()).await;
    assert_eq!(
        runtime
            .dispatch_remote(fresh.clone())
            .await
            .expect("a refused fresh start"),
        Dispatched::Blocked("not_installed")
    );
    assert_eq!(link.calls(), calls, "no pin or Submit");
    assert_eq!(read(storage.clone()).await, before);
    assert!(before.1.is_none());
    assert!(before.4.is_empty());

    // Falsify the witness with a storage-only change of the same row.
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            let record = unit
                .get(EntityKind::Task, "tsk_fresh")?
                .expect("the fresh task");
            let Entity::Task(mut task) = record.entity else {
                panic!("a task row")
            };
            task.title.push_str(" revised");
            unit.update(Entity::Task(task), record.revision)?;
            Ok(())
        })
        .await
        .expect("the storage-only control");
    assert_ne!(read(storage.clone()).await, before);

    // The stored receipt keeps its precedence over the refusal.
    assert!(matches!(
        runtime
            .dispatch_remote(stored)
            .await
            .expect("a replayed request"),
        Dispatched::Replay(Some(replayed)) if replayed == run
    ));

    // Every route resource is installed, but publication has not happened.
    // The old inference from the outbound cells alone leaked this interval.
    runtime
        .inner
        .stage_launches(Arc::new(Ample))
        .expect("stage both routes");
    assert!(matches!(
        runtime
            .inner
            .open_launch(caller(), super::launches::LaunchKind::Owner),
        Err(super::launches::LaunchError::NotInstalled)
    ));
    let staged = read(storage.clone()).await;
    assert_eq!(
        runtime
            .dispatch_remote(fresh.clone())
            .await
            .expect("refuse a fresh start during installation"),
        Dispatched::Blocked("not_installed")
    );
    assert_eq!(read(storage.clone()).await, staged);
    assert_eq!(link.calls(), calls, "no pin or Submit before publication");

    runtime.inner.publish_launches();
    let opened = runtime
        .inner
        .open_launch(caller(), super::launches::LaunchKind::Owner)
        .expect("admit the local ticket after publication");
    drop(super::launches::answer(opened).await.expect("local ticket"));
    assert!(matches!(
        runtime
            .dispatch_remote(fresh)
            .await
            .expect("a fresh start after installation"),
        Dispatched::Submitted { task, agent, .. } if task == "tsk_fresh" && agent == "w-other@worker"
    ));
    drop((storage, link, publisher));
    assert_eq!(runtime.shutdown().await.failed, 0);
    drop((runtime, root));
}

#[tokio::test]
async fn unresolvable_offline_ineligible_and_ambiguous_agents_claim_nothing() {
    let e = entry().await;
    e.advertise(
        true,
        vec![
            advertised("w-agent", "WAgent"),
            advertised("twin-1", "Twin"),
            advertised("twin-2", "Twin"),
        ],
    )
    .await;
    e.seed("tsk_a", |_| {}).await;
    e.seed("tsk_cap", |t| t.labels = vec!["cap:gpu".into()])
        .await;
    for (n, (task, agent)) in [
        ("tsk_a", "nobody@worker"),
        ("tsk_a", "w-agent"),
        ("tsk_a", "WAgent"),
        ("tsk_a", "Twin@worker"),
        ("tsk_a", "w-agent@gone"),
        ("tsk_cap", "w-agent@worker"),
    ]
    .into_iter()
    .enumerate()
    {
        let done = e
            .engine
            .outbound
            .dispatch(e.request(task, agent, &format!("k{n}")))
            .await
            .unwrap();
        assert_eq!(done, Dispatched::Blocked("unavailable"), "{agent}");
    }
    // The exact ID of one twin resolves; the display name never did.
    assert!(matches!(
        e.engine
            .outbound
            .dispatch(e.request("tsk_a", "twin-2@worker", "twin"))
            .await
            .unwrap(),
        Dispatched::Submitted { agent, .. } if agent == "twin-2@worker"
    ));
    e.untouched("tsk_cap").await;
    // An offline worker is not selectable, and nothing was pinned for it.
    e.advertise(false, vec![advertised("w-agent", "WAgent")])
        .await;
    e.seed("tsk_b", |_| {}).await;
    let before = e.link.calls().len();
    assert_eq!(
        e.engine
            .outbound
            .dispatch(e.request("tsk_b", "w-agent@worker", "offline"))
            .await
            .unwrap(),
        Dispatched::Blocked("unavailable")
    );
    assert_eq!(e.link.calls().len(), before);
    e.untouched("tsk_b").await;
    assert_eq!(e.agents().await, 0);
    e.engine.shutdown().await;
}

#[tokio::test]
async fn a_stored_local_agent_with_the_projected_id_is_never_the_target() {
    let e = entry().await;
    e.advertise(true, vec![advertised("w-agent", "WAgent")])
        .await;
    e.seed("tsk_a", |_| {}).await;
    e.engine
        .storage
        .transaction(caller(), Lane::Entities, |u| {
            u.create(Entity::Agent(Box::new(advertised(REMOTE, "Squatter"))))
        })
        .await
        .unwrap();
    assert_eq!(
        e.engine
            .outbound
            .dispatch(e.request("tsk_a", REMOTE, "collide"))
            .await
            .unwrap(),
        Dispatched::Blocked("unavailable")
    );
    assert!(e.link.calls().is_empty(), "no pin, no claim");
    e.untouched("tsk_a").await;
    let stored = e.rows(Filter::Agents).await;
    assert_eq!(stored.len(), 1);
    assert!(
        matches!(&stored[0].entity, Entity::Agent(a) if a.name == "Squatter" && a.status == AgentStatus::Idle && a.current_task.is_none()),
        "the local agent is neither mutated nor replaced"
    );
    e.engine.shutdown().await;
}

#[tokio::test]
async fn a_repeated_key_replays_and_a_different_body_is_refused() {
    let e = entry().await;
    e.advertise(true, vec![advertised("w-agent", "WAgent")])
        .await;
    e.seed("tsk_a", |_| {}).await;
    e.seed("tsk_b", |_| {}).await;
    let first = e
        .engine
        .outbound
        .dispatch(e.request("tsk_a", REMOTE, "once"))
        .await
        .unwrap();
    let Dispatched::Submitted { run, .. } = first else {
        panic!("{first:?}")
    };
    let again = e
        .engine
        .outbound
        .dispatch(e.request("tsk_a", REMOTE, "once"))
        .await
        .unwrap();
    assert_eq!(again, Dispatched::Replay(Some(run.clone())));
    // Same key, another task: refused as a conflict, not run.
    let conflict = e
        .engine
        .outbound
        .dispatch(e.request("tsk_b", REMOTE, "once"))
        .await;
    assert!(conflict.is_err());
    assert_eq!(e.link.count("submit"), 1);
    assert_eq!(e.link.count("pin"), 1);
    let rows = e
        .rows(Filter::Tasks {
            status: None,
            goal: None,
        })
        .await;
    let row = rows.iter().find(|r| r.entity.id() == "tsk_b").unwrap();
    assert!(
        matches!(&row.entity, Entity::Task(t) if t.status == TaskStatus::Todo && t.attempts == 0 && t.assignee.is_none())
    );
    e.engine.shutdown().await;
}

#[tokio::test]
async fn approval_dependency_scope_goal_mirror_and_retry_refusals_are_typed_and_leave_no_claim() {
    let e = entry().await;
    e.advertise(true, vec![advertised("w-agent", "WAgent")])
        .await;
    e.seed("tsk_hold", |t| {
        t.labels = vec![orch_domain::AWAITING_APPROVAL_LABEL.into()]
    })
    .await;
    e.seed("tsk_pre", |t| t.status = TaskStatus::Failed).await;
    e.seed("tsk_dep", |t| t.depends_on = vec!["tsk_pre".into()])
        .await;
    e.seed("tsk_busy", |t| {
        t.status = TaskStatus::InProgress;
        t.scope = Some(vec!["src/**".into()]);
    })
    .await;
    e.seed("tsk_scope", |t| t.scope = Some(vec!["src/x/**".into()]))
        .await;
    e.seed("tsk_goal", |t| t.goal_id = Some("goal_paused".into()))
        .await;
    e.seed("tsk_mirror", |t| t.labels = vec!["remote-ctl:other".into()])
        .await;
    e.engine
        .storage
        .transaction(caller(), Lane::Entities, |u| {
            u.create(Entity::Goal(Box::new(orch_domain::Goal {
                id: "goal_paused".into(),
                title: "paused".into(),
                description: String::new(),
                status: orch_domain::GoalStatus::Paused,
                assignee: None,
                created_at: "2026-12-09T00:00:00Z".into(),
                updated_at: None,
            })))
        })
        .await
        .unwrap();
    for (n, (task, kind)) in [
        ("tsk_hold", "approval"),
        ("tsk_dep", "dependency"),
        ("tsk_scope", "scope"),
        ("tsk_goal", "goal"),
        ("tsk_mirror", "remote"),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            e.engine
                .outbound
                .dispatch(e.request(task, REMOTE, &format!("b{n}")))
                .await
                .unwrap(),
            Dispatched::Blocked(kind),
            "{task}"
        );
        assert!(
            e.engine
                .storage
                .read(caller())
                .await
                .unwrap()
                .read_leases()
                .await
                .unwrap()
                .is_empty()
        );
    }
    assert!(e.link.calls().is_empty(), "refused before any link pin");

    // R39: an exhausted retry budget is recorded as a final failure, never
    // dispatched, and the worker never hears of it.
    e.seed("tsk_spent", |t| {
        t.status = TaskStatus::Retrying;
        t.attempts = 3;
        t.max_attempts = 3;
    })
    .await;
    e.engine
        .storage
        .transaction(caller(), Lane::Entities, |u| {
            u.put_retry(&orch_core::store::retries::Retry {
                task: "tsk_spent".into(),
                attempt: 3,
                due_at: 0,
                error: "earlier failure".into(),
            })
        })
        .await
        .unwrap();
    let done = e
        .engine
        .outbound
        .dispatch(e.request("tsk_spent", REMOTE, "spent"))
        .await
        .unwrap();
    assert_eq!(done, Dispatched::Exhausted(1));
    let rows = e
        .rows(Filter::Tasks {
            status: None,
            goal: None,
        })
        .await;
    let spent = rows.iter().find(|r| r.entity.id() == "tsk_spent").unwrap();
    assert!(matches!(&spent.entity, Entity::Task(t) if t.status == TaskStatus::Failed));
    assert_eq!(e.link.count("submit"), 0);
    assert_eq!(e.agents().await, 0);
    e.engine.shutdown().await;
}

#[tokio::test]
async fn a_refused_link_blocks_remote_and_commits_nothing() {
    let e = entry().await;
    e.advertise(true, vec![advertised("w-agent", "WAgent")])
        .await;
    e.seed("tsk_a", |_| {}).await;
    e.link
        .refuse_pin
        .store(true, std::sync::atomic::Ordering::Release);
    assert_eq!(
        e.engine
            .outbound
            .dispatch(e.request("tsk_a", REMOTE, "nolink"))
            .await
            .unwrap(),
        Dispatched::Blocked("remote")
    );
    assert_eq!(e.link.count("submit"), 0);
    e.untouched("tsk_a").await;
    // Once the link is back the same key may run: nothing was recorded for it.
    e.link
        .refuse_pin
        .store(false, std::sync::atomic::Ordering::Release);
    assert!(matches!(
        e.engine
            .outbound
            .dispatch(e.request("tsk_a", REMOTE, "nolink"))
            .await
            .unwrap(),
        Dispatched::Submitted { .. }
    ));
    e.engine.shutdown().await;
}

#[tokio::test]
async fn an_unsaved_peer_status_claims_nothing_until_the_same_link_saves() {
    let e = entry().await;
    e.advertise(true, vec![advertised("w-agent", "WAgent")])
        .await;
    e.seed("tsk_a", |_| {}).await;
    let facade = &e.engine.facade;
    let registry = facade.remotes().await.expect("remotes");
    let ticket = facade
        .link_begin(&registry[0], facade.link_numbers()[ALIAS])
        .expect("link attempt");
    let ready = status(true, vec![advertised("w-agent", "WAgent")]);
    facade.link_ready(&ticket, &ready);
    facade.link_unsaved(&ticket);
    assert_eq!(
        e.engine
            .outbound
            .dispatch(e.request("tsk_a", REMOTE, "unsaved"))
            .await
            .expect("dispatch beside an unsaved status"),
        Dispatched::Blocked("unavailable")
    );
    assert_eq!(e.link.calls(), Vec::<String>::new(), "no pin or Submit");
    e.untouched("tsk_a").await;
    // The same link saves again and nobody has to do anything else.
    facade.link_ready(&ticket, &ready);
    assert!(matches!(
        e.engine
            .outbound
            .dispatch(e.request("tsk_a", REMOTE, "unsaved"))
            .await
            .expect("dispatch once the link saved again"),
        Dispatched::Submitted { .. }
    ));
    e.engine.shutdown().await;
}

#[tokio::test]
async fn a_large_prompt_is_stored_with_the_run_and_sent_unchanged() {
    let e = entry().await;
    e.advertise(true, vec![advertised("w-agent", "WAgent")])
        .await;
    e.seed("tsk_big", |t| t.description = "x".repeat(70_000))
        .await;
    let done = e
        .engine
        .outbound
        .dispatch(e.request("tsk_big", REMOTE, "big"))
        .await
        .unwrap();
    let Dispatched::Submitted { run, .. } = done else {
        panic!("{done:?}")
    };
    let sent = e.link.sent.lock().unwrap()[0].prompt.clone();
    assert!(sent.len() > 70_000);
    let stored = e
        .engine
        .storage
        .read(caller())
        .await
        .unwrap()
        .get(EntityKind::Run, &run)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(&stored.entity, Entity::Run(r) if r.prompt == sent));
    e.engine.shutdown().await;
}

#[tokio::test]
async fn a_restart_keeps_the_claim_held_blocks_new_remote_work_and_sends_nothing() {
    let e = entry().await;
    e.advertise(true, vec![advertised("w-agent", "WAgent")])
        .await;
    e.seed("tsk_a", |_| {}).await;
    e.seed("tsk_b", |_| {}).await;
    let done = e
        .engine
        .outbound
        .dispatch(e.request("tsk_a", REMOTE, "before"))
        .await
        .unwrap();
    let Dispatched::Submitted { run, .. } = done else {
        panic!("{done:?}")
    };
    // The daemon stops without the worker ever finishing the run.
    let path = e.root.path().join("data");
    let Entry {
        root,
        engine,
        link,
        publisher,
    } = e;
    engine.shutdown().await;
    drop((engine, link, publisher));
    let data = super::tests::reacquire(&path).await;
    let e = start(root, data).await;
    e.advertise(true, vec![advertised("w-agent", "WAgent")])
        .await;
    // Durable state after reopen: the lease, the run and the original
    // reservation are exactly as the first daemon left them.
    let view = e.engine.storage.read(caller()).await.unwrap();
    let leases = view.read_leases().await.unwrap();
    assert_eq!(leases.len(), 1);
    assert_eq!(
        (leases[0].agent.as_str(), leases[0].run.as_str()),
        (REMOTE, run.as_str())
    );
    assert_eq!(view.read_peer_discovery().await.unwrap().len(), 1);
    drop(view);
    assert_eq!(e.agents().await, 0);
    // A prior unresolved lease blocks every new claim until recovery settles
    // it, and a new generation never resends the old Submit.
    assert_eq!(
        e.engine
            .outbound
            .dispatch(e.request("tsk_b", REMOTE, "after"))
            .await
            .unwrap(),
        Dispatched::Blocked("recovery")
    );
    assert!(e.link.calls().is_empty());
    e.engine.shutdown().await;
}

#[tokio::test]
async fn a_stop_at_either_sample_is_typed_and_leaves_no_pin_claim_or_send() {
    // One dispatch takes two elapsed samples: the coordinator's admission and
    // the claim phase's, just before its preflight and pin. A stop latched
    // before the dispatch loses the first; one latched between them, the
    // second. Each is placed by a count of reads, not by time.
    for admitted in [0, 1] {
        let stops = Stops::default();
        let e = entry_with(ElapsedSeam {
            source: Some(Box::new(stops.clone())),
        })
        .await;
        e.advertise(true, vec![advertised("w-agent", "WAgent")])
            .await;
        e.seed("tsk_a", |_| {}).await;
        let seen = stops.reads();
        stops.allow_reads(seen + admitted);
        let lost = e
            .engine
            .outbound
            .dispatch(e.request("tsk_a", REMOTE, "stopped"))
            .await
            .expect_err("a stopped dispatch is an error");
        assert!(is_elapsed_stopped(&lost), "admitted={admitted}: {lost:?}");
        assert_eq!(stops.reads(), seen + admitted + 1, "samples taken");
        assert!(e.link.calls().is_empty(), "no pin and no Submit");
        assert_eq!(
            e.link.preflights.load(std::sync::atomic::Ordering::Acquire),
            0
        );
        e.untouched("tsk_a").await;
        // The serial gate was released: the next dispatch meets the same typed
        // stop at once instead of waiting behind a leaked guard.
        let again = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            e.engine
                .outbound
                .dispatch(e.request("tsk_a", REMOTE, "stopped")),
        )
        .await
        .expect("the claim gate is free")
        .expect_err("the stop is permanent");
        assert!(is_elapsed_stopped(&again), "{again:?}");
        assert!(e.link.calls().is_empty());
        e.untouched("tsk_a").await;
        assert_eq!(e.agents().await, 0);
        e.engine.shutdown().await;
    }
}

#[tokio::test]
async fn a_refusal_after_the_commit_is_held_replays_and_sends_nothing_across_a_reopen() {
    let e = entry().await;
    e.advertise(true, vec![advertised("w-agent", "WAgent")])
        .await;
    e.seed("tsk_a", |_| {}).await;
    e.seed("tsk_b", |_| {}).await;
    e.link
        .fail_submit
        .store(true, std::sync::atomic::Ordering::Release);
    let held = e
        .engine
        .outbound
        .dispatch(e.request("tsk_a", REMOTE, "refused"))
        .await
        .unwrap();
    let Dispatched::Held {
        task, run, reason, ..
    } = held
    else {
        panic!("not Submitted, and not an error: {held:?}")
    };
    assert_eq!(task, "tsk_a");
    assert!(reason.contains("enqueue failed"), "{reason}");
    // Committed: the lease, the Run and the original reservation are held for
    // recovery, and the transport queued nothing.
    assert!(e.link.sent.lock().unwrap().is_empty());
    assert_eq!(
        e.link.calls(),
        [format!("pin:{run}"), format!("submit:{run}")]
    );
    let view = e.engine.storage.read(caller()).await.unwrap();
    assert_eq!(view.read_leases().await.unwrap().len(), 1);
    assert_eq!(view.read_peer_discovery().await.unwrap().len(), 1);
    drop(view);
    // The same key is its receipt now: no second claim, pin or Submit.
    assert_eq!(
        e.engine
            .outbound
            .dispatch(e.request("tsk_a", REMOTE, "refused"))
            .await
            .unwrap(),
        Dispatched::Replay(Some(run.clone()))
    );
    assert_eq!(e.link.calls().len(), 2);
    // After a reopen of the same directory: still the receipt, still nothing
    // sent, and fresh work waits for the held lease's recovery.
    let path = e.root.path().join("data");
    let Entry {
        root,
        engine,
        link,
        publisher,
    } = e;
    engine.shutdown().await;
    drop((engine, link, publisher));
    let data = super::tests::reacquire(&path).await;
    let e = start(root, data).await;
    e.advertise(true, vec![advertised("w-agent", "WAgent")])
        .await;
    assert_eq!(
        e.engine
            .outbound
            .dispatch(e.request("tsk_a", REMOTE, "refused"))
            .await
            .unwrap(),
        Dispatched::Replay(Some(run))
    );
    assert_eq!(
        e.engine
            .outbound
            .dispatch(e.request("tsk_b", REMOTE, "after"))
            .await
            .unwrap(),
        Dispatched::Blocked("recovery")
    );
    assert!(e.link.calls().is_empty(), "a new generation never resends");
    e.engine.shutdown().await;
}

#[tokio::test]
async fn an_unsendable_request_claims_nothing_and_the_same_key_runs_once_it_fits() {
    use std::sync::atomic::Ordering::{Acquire, Release};
    let e = entry().await;
    e.advertise(true, vec![advertised("w-agent", "WAgent")])
        .await;
    e.seed("tsk_a", |_| {}).await;
    e.link.refuse_preflight.store(true, Release);
    let refused = e
        .engine
        .outbound
        .dispatch(e.request("tsk_a", REMOTE, "wide"))
        .await
        .unwrap();
    assert!(matches!(refused, Dispatched::Unsendable(_)), "{refused:?}");
    assert_eq!(e.link.preflights.load(Acquire), 1);
    assert!(e.link.calls().is_empty(), "before any pin");
    e.untouched("tsk_a").await;
    e.link.refuse_preflight.store(false, Release);
    let sent = e
        .engine
        .outbound
        .dispatch(e.request("tsk_a", REMOTE, "wide"))
        .await
        .unwrap();
    let Dispatched::Submitted { run, .. } = sent else {
        panic!("{sent:?}")
    };
    assert_eq!(
        e.link.calls(),
        [format!("pin:{run}"), format!("submit:{run}")]
    );
    e.engine.shutdown().await;
}

#[tokio::test]
async fn the_remote_roster_in_a_prompt_is_bounded_and_refuses_rather_than_truncates() {
    let e = entry().await;
    let roster = |n: usize| {
        let mut agents = vec![advertised("w-agent", "WAgent")];
        agents.extend((1..n).map(|i| advertised(&format!("peer-{i}"), &format!("Peer{i}"))));
        agents
    };
    e.seed("tsk_a", |_| {}).await;
    // One over the bound: refused, nothing pinned or claimed, selection untouched.
    e.advertise(true, roster(65)).await;
    let refused = e
        .engine
        .outbound
        .dispatch(e.request("tsk_a", REMOTE, "roster"))
        .await
        .unwrap();
    assert!(
        matches!(&refused, Dispatched::Unsendable(why) if why.contains("64")),
        "{refused:?}"
    );
    assert!(e.link.calls().is_empty());
    e.untouched("tsk_a").await;
    // At the bound: the same key dispatches, and the worker agent is in it.
    e.advertise(true, roster(64)).await;
    let sent = e
        .engine
        .outbound
        .dispatch(e.request("tsk_a", REMOTE, "roster"))
        .await
        .unwrap();
    assert!(matches!(sent, Dispatched::Submitted { .. }), "{sent:?}");
    assert_eq!(e.link.sent.lock().unwrap()[0].agent_id, "w-agent");
    e.engine.shutdown().await;
}

/// The bound is on the whole roster, not on any one alias: neither alias is
/// large, and the collection refuses when the aliases together pass it.
#[tokio::test]
async fn the_remote_roster_bound_counts_every_alias_together() {
    let e = entry().await;
    let peers = |prefix: &str, n: usize| -> Vec<orch_domain::Agent> {
        (0..n)
            .map(|i| advertised(&format!("{prefix}-{i}"), &format!("{prefix}{i}")))
            .collect()
    };
    let mut worker = vec![advertised("w-agent", "WAgent")];
    worker.extend(peers("peer", 31));
    e.seed("tsk_a", |_| {}).await;
    e.advertise(true, worker).await;
    e.publisher
        .add(RemoteConfig {
            alias: "other".into(),
            addr: "127.0.0.1:7691".into(),
            added_at: "2026-12-09T00:00:00Z".into(),
        })
        .await
        .unwrap();
    let other = |n: usize| {
        let mut other = status(true, peers("far", n));
        other.alias = "other".into();
        other
    };
    // 32 + 33 = 65 agents: refused although each alias is under the bound.
    e.publisher.write_status(&other(33)).await.unwrap();
    let refused = e
        .engine
        .outbound
        .dispatch(e.request("tsk_a", REMOTE, "aliases"))
        .await
        .unwrap();
    assert!(
        matches!(&refused, Dispatched::Unsendable(why) if why.contains("64")),
        "{refused:?}"
    );
    assert!(e.link.calls().is_empty());
    e.untouched("tsk_a").await;
    // 32 + 32 = 64: the same key dispatches.
    e.publisher.write_status(&other(32)).await.unwrap();
    let sent = e
        .engine
        .outbound
        .dispatch(e.request("tsk_a", REMOTE, "aliases"))
        .await
        .unwrap();
    assert!(matches!(sent, Dispatched::Submitted { .. }), "{sent:?}");
    e.engine.shutdown().await;
}
