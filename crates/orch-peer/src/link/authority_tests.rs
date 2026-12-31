/// One controller `State` frame after its handling in the session loop.
type HandledState = (u64, String, String, String);

/// Per-hub witness of the `State` frames the controller has finished handling.
/// Handling one revokes any observation for its key, so a fixture that must
/// not race that revocation waits for the frame itself.
#[derive(Default)]
pub(super) struct StateWitness {
    handled: std::sync::Mutex<Vec<HandledState>>,
    changed: tokio::sync::Notify,
}

impl StateWitness {
    pub(super) fn record(&self, session: u64, alias: &str, key: &str, state: &str) {
        self.handled
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((session, alias.into(), key.into(), state.into()));
        self.changed.notify_waiters();
    }

    fn snapshot(&self) -> Vec<HandledState> {
        self.handled
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// The first session newer than `after` in which the controller has
    /// handled `reports` frames of this state for this key, waiting if needed.
    async fn handled(
        &self,
        alias: &str,
        key: &str,
        state: &str,
        after: u64,
        reports: usize,
    ) -> u64 {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let handled = self.snapshot();
            let found = handled
                .iter()
                .map(|(session, ..)| *session)
                .filter(|session| *session > after)
                .find(|session| {
                    handled
                        .iter()
                        .filter(|(s, a, k, st)| {
                            s == session && a == alias && k == key && st == state
                        })
                        .count()
                        >= reports
                });
            if let Some(session) = found {
                return session;
            }
            changed.await;
        }
    }
}

/// Wait until the controller has handled the worker's last report that the
/// original execution is running, in a session newer than `after`, and return
/// that session. The worker reports a mirror's state when it changes and again
/// on each new session: a new session sends it in the `Sync` reply, before the
/// link is ready, and once more on its first tick, because the session's own
/// record of what it sent starts empty. That second report is handled after an
/// observation can be requested, and revokes it. A later tick sends nothing new.
async fn original_running_state_handled(hub: &LinkHub, after: u64, reports: usize) -> u64 {
    let witness = &hub.state_witness;
    let session = tokio::time::timeout(
        Duration::from_secs(20),
        witness.handled("w1", "run1", "running", after, reports),
    )
    .await
    .unwrap_or_else(|_| {
        panic!(
            "the controller never handled {reports} running report(s) for the original \
             execution after session {after}: {:?}",
            witness.snapshot()
        )
    });
    assert!(session > after, "stale session identity");
    assert_eq!(
        hub.authority.lock().unwrap().generation("w1"),
        Some(session),
        "the running state came from a superseded session"
    );
    session
}

fn authority_caller() -> orch_core::store::Caller {
    orch_core::store::Caller {
        project: "p".into(),
        principal: orch_core::store::Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

#[tokio::test]
async fn fresh_observation_of_original_execution_allows_one_transition() {
    use orch_core::{
        remote::RemoteExecutionAuthority,
        store::{
            Entity, Lane, StorageExt,
            leases::{ClaimOutcome, NewLease, restart::*},
        },
    };
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{SqliteStorage, StorageOptions},
    };
    let (temp, ctx) = controller().await;
    let (worker_temp, mut worker_ctx) = controller().await;
    worker_ctx.instance_id = "worker-original".into();
    worker_ctx.name = "worker".into();
    let gate = worker_temp.path().join("complete");
    let launches = worker_temp.path().join("launches");
    let agent = worker_ctx.engine.agent_service.create(orch_domain::CreateAgentInput {
        name: "synthetic-worker".into(), adapter: "shell".into(), workspace_mode: Some(orch_domain::WorkspaceMode::Shared),
        command: Some(format!("printf 'launched\\n' >> '{}'; while [ ! -f '{}' ]; do [ -d '{}' ] || exit 125; sleep 0.02; done; printf 'done\\n'", launches.display(), gate.display(), worker_temp.path().display())),
        approval_policy: Some(orch_domain::ApprovalPolicy::Auto), ..Default::default()
    }).await.unwrap();
    let worker = crate::worker::Worker::new(worker_ctx.clone());
    worker_ctx.engine.orchestrator.enable_daemon_mode();
    worker_ctx
        .engine
        .orchestrator
        .set_run_event_tap(worker.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = RemoteConfig {
        alias: "w1".into(),
        addr: listener.local_addr().unwrap().to_string(),
        added_at: "now".into(),
    };
    let server = tokio::spawn(worker.listen(listener));
    let data = Arc::new(
        DataDir::acquire(
            &temp.path().join("native"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "synthetic".into(),
            },
        )
        .unwrap(),
    );
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
    // Establish and commit the native unbound reservation before the original Submit.
    let (session, lease) = storage
        .transaction(authority_caller(), Lane::Entities, |u| {
            let session = u.begin_restart_session()?;
            let mut task = orch_core::test_support::make_task();
            task.id = "t".into();
            task.status = orch_domain::TaskStatus::InProgress;
            let mut run = orch_core::test_support::make_run();
            run.id = "r".into();
            run.task_id = "t".into();
            run.agent_id = "a".into();
            run.status = orch_domain::RunStatus::Running;
            u.create(Entity::Task(Box::new(task)))?;
            u.create(Entity::Run(Box::new(run)))?;
            let ClaimOutcome::Granted(lease) = u.claim_lease(
                &NewLease {
                    task: "t".into(),
                    agent: "a".into(),
                    run: "r".into(),
                },
                0,
            )?
            else {
                panic!("held")
            };
            Ok((session, lease))
        })
        .await
        .unwrap();
    let hub = Arc::new(LinkHub::new(ctx.engine.messages.clone()));
    hub.install_peer_authority(storage.install_peer_authority(&data).unwrap())
        .unwrap();
    let mut connection = spawn_session(ctx.clone(), hub.clone(), config.clone());
    let mut submit = request();
    submit.agent_id = agent.id.clone();
    assert!(
        storage
            .transaction(authority_caller(), Lane::Entities, |u| u.get_lease("t"))
            .await
            .unwrap()
            .is_some(),
        "the fenced unbound reservation must commit before Submit"
    );
    let handle = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            match hub
                .pin_original("w1", &submit.exec_key)
                .and_then(|()| hub.submit_original(submit.clone()))
            {
                Ok(h) => break h,
                Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        }
    })
    .await
    .unwrap();
    let binding = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Ok(b) = hub.original_binding("w1", "run1") {
                break b;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let mut transition = PeerTransition {
        project: "p".into(),
        current: session,
        prior: None,
        lease,
        evidence: binding.clone(),
        action: PeerAction::Reserve,
    };
    // The pinned `Submitted` alone allows one `Reserve`, unconsumed here.
    hub.observe(transition.clone())
        .await
        .expect("Submitted allows one Reserve");
    assert!(
        hub.observe(transition.clone()).await.is_err(),
        "queued mirror has no owned stream"
    );
    worker_ctx
        .engine
        .orchestrator
        .daemon_tick(true)
        .await
        .unwrap();
    // The mirror started running after this session's Sync, so the worker
    // reports it once, on a tick; handled after an observation is requested,
    // that report would revoke the observation.
    let launch_session = original_running_state_handled(&hub, 0, 1).await;
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if hub.observe(transition.clone()).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    authority_apply(&storage, transition.clone()).await.unwrap();
    assert!(
        authority_apply(&storage, transition.clone()).await.is_err(),
        "one observation cannot mutate twice"
    );
    transition.action = PeerAction::Renew;
    let unchanged = authority_snapshot(&storage).await;
    for case in [
        "absent",
        "nonce",
        "session",
        "mirror",
        "queued",
        "terminal",
        "control_bytes",
        "wrong_key",
        "replay",
    ] {
        let nonce = crate::protocol::nonce(&orch_infra::ids::NanoIdGenerator::new());
        let (frame, mut response) = hub
            .authority
            .lock()
            .unwrap()
            .request(transition.clone(), nonce, 0)
            .unwrap();
        let Frame::Attach {
            authority_challenge: Some(observation),
            ..
        } = frame
        else {
            panic!("Attach only")
        };
        let ExecutionIdentity::PeerV2 { worker_task_id, .. } = &binding else {
            unreachable!()
        };
        let mut item = SyncItem {
            worker_task_id: Some(worker_task_id.clone()),
            execution_observation: Some(observation),
            ..SyncItem::new("run1", "running")
        };
        match case {
            "absent" => item.execution_observation = None,
            "nonce" => item.execution_observation.as_mut().unwrap().nonce = "z".repeat(32),
            "session" => item
                .execution_observation
                .as_mut()
                .unwrap()
                .session
                .push('x'),
            "mirror" => item.worker_task_id = Some("tsk_other".into()),
            "queued" => item.state = "queued".into(),
            "terminal" => {
                item.state = "finished".into();
                item.outcome = Some(RemoteOutcome::Cancelled { reason: "terminal".into() });
            }
            "control_bytes" => item.worker_task_id.as_mut().unwrap().push('\n'),
            "wrong_key" => item.exec_key = "different".into(),
            "replay" => {
                item.execution_observation.as_mut().unwrap().nonce =
                    "previous_nonce_that_was_never_issued".into()
            }
            _ => unreachable!(),
        }
        hub.authority.lock().unwrap().response("w1", &item);
        // A stale nonce or unrelated item cannot satisfy or consume the current challenge.
        if matches!(case, "wrong_key" | "nonce" | "replay") {
            assert!(matches!(response.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Empty)));
            hub.authority.lock().unwrap().revoke("w1", "run1");
        }
        assert!(
            response.await.map_or(true, |r| r.is_err()),
            "accepted {case}"
        );
        assert!(
            authority_apply(&storage, transition.clone()).await.is_err(),
            "native accepted {case}"
        );
        assert_eq!(
            authority_snapshot(&storage).await,
            unchanged,
            "changed native state {case}"
        );
    }
    // Caller cancellation after delivery must also revoke a confirmed, unconsumed proof.
    let nonce = crate::protocol::nonce(&orch_infra::ids::NanoIdGenerator::new());
    let (frame, response) = hub
        .authority
        .lock()
        .unwrap()
        .request(transition.clone(), nonce.clone(), 0)
        .unwrap();
    let Frame::Attach {
        authority_challenge,
        ..
    } = frame
    else {
        unreachable!()
    };
    let ExecutionIdentity::PeerV2 { worker_task_id, .. } = &binding else {
        unreachable!()
    };
    let item = SyncItem {
        worker_task_id: Some(worker_task_id.clone()),
        execution_observation: authority_challenge,
        ..SyncItem::new("run1", "running")
    };
    hub.authority.lock().unwrap().response("w1", &item);
    drop(response);
    hub.authority.lock().unwrap().abandon("w1", "run1", &nonce);
    assert!(
        authority_apply(&storage, transition.clone()).await.is_err(),
        "dropped caller left native authority usable"
    );
    assert_eq!(authority_snapshot(&storage).await, unchanged);
    let mut sibling = submit.clone();
    sibling.exec_key = "run2".into();
    // A selection-bound pin for a different declared instance refuses and
    // stores nothing; the instance actually on the link pins once, is never
    // overwritten by a legacy pin, and delivers exactly one Submit.
    assert!(hub.pin_selected("w1", "run2", "worker-other").is_err());
    assert!(
        hub.submit_original(sibling.clone()).is_err(),
        "a refused pin left a pin behind"
    );
    hub.pin_selected("w1", "run2", "worker-original").unwrap();
    assert!(hub.pin_selected("w1", "run2", "worker-original").is_err());
    assert!(hub.pin_original("w1", "run2").is_err());
    let sibling_handle = hub.submit_original(sibling).unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        while hub.original_binding("w1", "run2").is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(hub.active("w1"), vec!["run1", "run2"]);
    // Actual socket loss revokes confirmed native authority, keeps original stream and never resubmits.
    hub.observe(transition.clone()).await.unwrap();
    connection.0.abort();
    let _ = (&mut connection.0).await;
    assert!(authority_apply(&storage, transition.clone()).await.is_err());
    assert!(hub.submits("w1").is_empty());
    connection = spawn_session(ctx.clone(), hub.clone(), config.clone());
    let reconnect_session = original_running_state_handled(&hub, launch_session, 2).await;
    assert_ne!(reconnect_session, launch_session);
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if hub.observe(transition.clone()).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    transition.lease = authority_apply(&storage, transition.clone()).await.unwrap();
    assert_eq!(
        std::fs::read_to_string(&launches).unwrap().lines().count(),
        1
    );
    assert_eq!(hub.original_binding("w1", "run1").unwrap(), binding);
    let worker_tasks = worker_ctx
        .engine
        .tasks
        .list(&Default::default())
        .await
        .unwrap();
    assert_eq!(worker_tasks.len(), 2);
    assert!(
        worker_tasks
            .iter()
            .all(|t| t.status != orch_domain::TaskStatus::Cancelled)
    );
    assert!(
        hub.submit_original(submit.clone()).is_err(),
        "attempted key cannot be submitted again"
    );
    // Reconstruct a new controller/provider from the actual durable binding. No Submit is available.
    connection.0.abort();
    let _ = (&mut connection.0).await;
    storage.close().await.unwrap();
    drop(hub);
    drop(storage);
    drop(data);
    drop(handle);
    drop(sibling_handle);
    let data = Arc::new(
        DataDir::acquire(
            &temp.path().join("native"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic-restart".into(),
                binary_version: "test".into(),
                executable: "synthetic".into(),
            },
        )
        .unwrap(),
    );
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
    let saved = storage
        .transaction(authority_caller(), Lane::Entities, |u| {
            u.get_restart_binding("t")
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.evidence, binding);
    let hub = Arc::new(LinkHub::new(ctx.engine.messages.clone()));
    hub.install_peer_authority(storage.install_peer_authority(&data).unwrap())
        .unwrap();
    let handle = hub.rehydrate_original(saved.evidence).unwrap();
    let sibling_handle = hub.rehydrate("w1", "run2").unwrap();
    let previous = transition.current.clone();
    transition.current = storage
        .transaction(authority_caller(), Lane::Entities, |u| {
            u.begin_restart_session()
        })
        .await
        .unwrap();
    transition.prior = Some(previous);
    transition.action = PeerAction::Reattach;
    assert!(hub.submits("w1").is_empty());
    connection = spawn_session(ctx.clone(), hub.clone(), config.clone());
    // This hub is new, so its witness holds no report from an earlier session.
    original_running_state_handled(&hub, 0, 2).await;
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if hub.observe(transition.clone()).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    transition.lease = authority_apply(&storage, transition.clone()).await.unwrap();
    assert!(authority_apply(&storage, transition.clone()).await.is_err());
    assert_eq!(
        std::fs::read_to_string(&launches).unwrap().lines().count(),
        1
    );
    transition.action = PeerAction::Renew;
    transition.prior = None;
    // Replace the worker supervisor endpoint while the actual original child still runs.
    // Reloaded labels, saved RunningEntry and a matching worker instance cannot recover custody.
    hub.observe(transition.clone()).await.unwrap();
    worker_ctx.stop.stop();
    server.await.unwrap().unwrap();
    connection.0.abort();
    let _ = (&mut connection.0).await;
    assert!(authority_apply(&storage, transition.clone()).await.is_err());
    assert!(
        !worker_ctx
            .engine
            .state
            .read()
            .await
            .unwrap()
            .running
            .is_empty()
    );
    assert_eq!(
        std::fs::read_to_string(&launches).unwrap().lines().count(),
        1
    );
    worker_ctx.stop = crate::Shutdown::default();
    let replacement = crate::worker::Worker::new(worker_ctx.clone());
    worker_ctx
        .engine
        .orchestrator
        .set_run_event_tap(replacement.clone());
    let listener = tokio::net::TcpListener::bind(&config.addr).await.unwrap();
    let server = tokio::spawn(replacement.listen(listener));
    connection = spawn_session(ctx.clone(), hub.clone(), config);
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let nonce = crate::protocol::nonce(&orch_infra::ids::NanoIdGenerator::new());
            let ready = hub
                .authority
                .lock()
                .unwrap()
                .request(transition.clone(), nonce.clone(), 0)
                .is_ok();
            if ready {
                hub.authority.lock().unwrap().abandon("w1", "run1", &nonce);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        hub.observe(transition.clone()).await.is_err(),
        "replacement worker invented original custody"
    );
    assert!(authority_apply(&storage, transition.clone()).await.is_err());
    assert_eq!(
        std::fs::read_to_string(&launches).unwrap().lines().count(),
        1
    );
    // A settled native mirror cannot supply running authority. This fixture
    // has no Owner snapshot exposed to the link, so settlement stays held.
    std::fs::write(&gate, "finish").unwrap();
    worker_ctx.engine.orchestrator.wait_for_collectors().await;
    assert!(hub.observe(transition.clone()).await.is_err());
    assert!(authority_apply(&storage, transition.clone()).await.is_err());
    assert_eq!(
        storage
            .transaction(authority_caller(), Lane::Entities, |u| u.get_lease("t"))
            .await
            .unwrap(),
        Some(transition.lease)
    );
    assert!(hub.ack_finished("w1", "run1").await.is_err());
    hub.cancel("w1", "run2").await.unwrap();
    assert!(
        hub.drain_cancellations(Duration::from_secs(5))
            .await
            .unwrap()
            .is_empty()
    );
    drop(sibling_handle);
    drop(handle);
    connection.0.abort();
    let _ = (&mut connection.0).await;
    worker_ctx.stop.stop();
    server.await.unwrap().unwrap();
    storage.close().await.unwrap();
}

async fn authority_apply(
    storage: &orch_infra::sqlite::SqliteStorage,
    request: orch_core::store::leases::restart::PeerTransition,
) -> orch_core::store::Result<orch_core::store::leases::Lease> {
    use orch_core::store::{Lane, StorageExt, leases::restart::PeerAction};
    storage
        .transaction(authority_caller(), Lane::Entities, move |u| {
            match request.action {
                PeerAction::Reserve => {
                    u.reserve_restart_binding(&request.current, &request.lease, &request.evidence)?;
                    Ok(request.lease)
                }
                PeerAction::Renew => u.renew_restart_binding(
                    &request.current,
                    &request.lease,
                    &request.evidence,
                    2000,
                ),
                PeerAction::Terminal => Err(orch_core::store::StoreError::StaleEpoch),
                PeerAction::Reattach => u.reattach_restart_binding(
                    request.prior.as_ref().unwrap(),
                    &request.current,
                    &request.lease,
                    &request.evidence,
                    1000,
                ),
            }
        })
        .await
}
async fn authority_snapshot(
    storage: &orch_infra::sqlite::SqliteStorage,
) -> (
    Option<orch_core::store::leases::Lease>,
    Option<orch_core::store::leases::restart::RestartBinding>,
    Vec<orch_core::store::intents::Intent>,
) {
    use orch_core::store::{Lane, StorageExt};
    storage
        .transaction(authority_caller(), Lane::Entities, |u| {
            Ok((
                u.get_lease("t")?,
                u.get_restart_binding("t")?,
                u.list_pending_intents(0, 1000)?,
            ))
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn native_sync_response_preserves_terminal_identity_and_uncertainty_across_orders() {
    use orch_core::{
        remote::RemoteExecutionAuthority,
        store::{
            Entity, Lane, StorageExt,
            leases::{ClaimOutcome, NewLease, restart::*},
        },
    };
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{SqliteStorage, StorageOptions},
    };

    let (temp, ctx) = controller().await;
    let data = Arc::new(
        DataDir::acquire(
            &temp.path().join("native"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "synthetic".into(),
            },
        )
        .expect("acquire synthetic data dir"),
    );
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
        .expect("open synthetic sqlite storage");
    let (session_row, lease) = storage
        .transaction(authority_caller(), Lane::Entities, |u| {
            let session = u.begin_restart_session()?;
            let mut task = orch_core::test_support::make_task();
            task.id = "t".into();
            task.status = orch_domain::TaskStatus::InProgress;
            let mut run = orch_core::test_support::make_run();
            run.id = "r".into();
            run.task_id = "t".into();
            run.agent_id = "a".into();
            run.status = orch_domain::RunStatus::Running;
            u.create(Entity::Task(Box::new(task)))?;
            u.create(Entity::Run(Box::new(run)))?;
            let ClaimOutcome::Granted(lease) = u.claim_lease(
                &NewLease {
                    task: "t".into(),
                    agent: "a".into(),
                    run: "r".into(),
                },
                0,
            )?
            else {
                panic!("expected lease grant");
            };
            Ok((session, lease))
        })
        .await
        .expect("seed synthetic lease");

    let worker_id = "worker-native";
    let session_token = format!("{worker_id}:{}", "a".repeat(32));
    let binding = ExecutionIdentity::PeerV2 {
        controller_id: ctx.instance_id.clone(),
        alias: "w1".into(),
        execution_key: "run_bound".into(),
        worker_task_id: "tsk_mirror".into(),
        session: session_token.clone(),
    };

    let hub = Arc::new(LinkHub::new(ctx.engine.messages.clone()));
    hub.install_peer_authority(
        storage
            .install_peer_authority(&data)
            .expect("install peer authority"),
    )
    .expect("install hub authority");
    let mut h_bound = hub
        .rehydrate_original(binding.clone())
        .expect("rehydrate bound key");
    let mut h_cancel = hub
        .rehydrate_uncertain("w1", "run_cancel")
        .expect("rehydrate uncertain cancelled key");
    let mut h_unknown = hub
        .rehydrate_uncertain("w1", "run_unknown")
        .expect("rehydrate uncertain unknown key");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let config = RemoteConfig {
        alias: "w1".into(),
        addr: listener
            .local_addr()
            .expect("listener local addr")
            .to_string(),
        added_at: "now".into(),
    };
    let mut session_task = spawn_session(ctx.clone(), hub.clone(), config);
    let (socket, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
        .await
        .expect("accept deadline")
        .expect("accept connection");
    let mut read = BufReader::new(socket);
    assert!(matches!(
        read_frame(&mut read).await.expect("read hello"),
        Some(Frame::Hello {
            execution_authority: Some(1),
            ..
        })
    ));
    write_frame(
        read.get_mut(),
        &Frame::Welcome {
            proto: PROTOCOL,
            instance_id: worker_id.into(),
            name: "worker".into(),
            os: "linux".into(),
            agents: vec![],
            version: None,
            execution_authority: Some(1),
        },
    )
    .await
    .expect("write welcome");
    let Some(Frame::Sync { mut active }) = read_frame(&mut read).await.expect("read sync") else {
        panic!("expected Sync");
    };
    active.sort();
    assert_eq!(active, ["run_bound", "run_cancel", "run_unknown"]);
    assert!(matches!(
        read_frame(&mut read).await.expect("read ping"),
        Some(Frame::Ping)
    ));
    for _ in 0..3 {
        assert!(matches!(
            read_frame(&mut read).await.expect("read attach"),
            Some(Frame::Attach { .. })
        ));
    }

    // Pre-fence Sync response: run_cancel gets unknown then Finished(Cancelled),
    // run_unknown gets unknown alone. Native custody never auto-acks either.
    let cancelled = RemoteOutcome::Cancelled {
        reason: "worker cancelled".into(),
    };
    write_frame(
        read.get_mut(),
        &Frame::SyncState {
            items: vec![
                SyncItem::new("run_cancel", "unknown")
                    .with_reason("worker storage error: unreadable file"),
                SyncItem::new("run_unknown", "unknown")
                    .with_reason("worker storage error: unreadable file"),
            ],
        },
    )
    .await
    .expect("write sync state");
    write_frame(
        read.get_mut(),
        &Frame::Finished {
            exec_key: "run_cancel".into(),
            outcome: cancelled.clone(),
        },
    )
    .await
    .expect("write finished");
    write_frame(read.get_mut(), &Frame::Pong)
        .await
        .expect("write fence pong");

    // Genuine uncertainty on run_unknown fails closed and remains held.
    let unknown_phase = phase(
        tokio::time::timeout(Duration::from_secs(3), h_unknown.events.next())
            .await
            .expect("unknown phase deadline"),
    );
    assert_eq!(unknown_phase.phase, RemotePhase::Unknown);
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(3), h_unknown.events.next())
            .await
            .expect("unknown event deadline"),
        Some(RemoteRunEvent::Unknown)
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), h_cancel.events.next())
            .await
            .is_err(),
        "run_cancel must not receive Unknown when Finished arrived in the same Sync response"
    );

    // Post-fence terminal authority challenge: both [unknown, finished] and
    // [finished, unknown] confirm when identity matches, and fail closed when
    // worker_task_id mismatches.
    let transition = PeerTransition {
        project: "p".into(),
        current: session_row,
        prior: None,
        lease,
        evidence: binding,
        action: PeerAction::Terminal,
    };

    for (reverse, wrong_task_id, unknown_only, expect_ok) in [
        (false, false, false, true),
        (true, false, false, true),
        (false, true, false, false),
        (false, false, true, false),
        (true, true, false, false),
    ] {
        let observe_hub = hub.clone();
        let observe_transition = transition.clone();
        let waiter = tokio::spawn(async move {
            observe_hub.observe_terminal(observe_transition).await
        });
        let challenge = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                match read_frame(&mut read).await.expect("read challenge frame") {
                    Some(Frame::Attach {
                        exec_key,
                        authority_challenge: Some(challenge),
                        ..
                    }) if exec_key == "run_bound" => break challenge,
                    Some(Frame::Ping) => {
                        write_frame(read.get_mut(), &Frame::Pong)
                            .await
                            .expect("reply ping");
                    }
                    other => panic!("unexpected frame awaiting terminal challenge: {other:?}"),
                }
            }
        })
        .await
        .expect("terminal challenge deadline");

        let unknown_item =
            SyncItem::new("run_bound", "unknown").with_reason("worker storage error: read failed");
        let items = if unknown_only {
            vec![unknown_item]
        } else {
            let finished_item = SyncItem {
                worker_task_id: Some(if wrong_task_id {
                    "tsk_wrong".into()
                } else {
                    "tsk_mirror".into()
                }),
                outcome: Some(cancelled.clone()),
                execution_observation: Some(challenge),
                ..SyncItem::new("run_bound", "finished")
            };
            if reverse {
                vec![finished_item, unknown_item]
            } else {
                vec![unknown_item, finished_item]
            }
        };
        write_frame(read.get_mut(), &Frame::SyncState { items })
            .await
            .expect("write terminal observation sync state");

        let outcome = tokio::time::timeout(Duration::from_secs(3), waiter)
            .await
            .expect("observe_terminal deadline")
            .expect("observe_terminal join");
        // Barrier: the whole Sync frame is handled once this Ping is answered.
        write_frame(read.get_mut(), &Frame::Ping)
            .await
            .expect("write barrier ping");
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                match read_frame(&mut read).await.expect("read barrier reply") {
                    Some(Frame::Pong) => break,
                    Some(Frame::Ping) => {
                        write_frame(read.get_mut(), &Frame::Pong)
                            .await
                            .expect("reply ping");
                    }
                    other => panic!("unexpected frame: {other:?}"),
                }
            }
        })
        .await
        .expect("barrier deadline");
        let mut seen = Vec::new();
        while let Some(Some(event)) = h_bound.events.next().now_or_never() {
            seen.push(event);
        }
        if expect_ok {
            assert!(seen.is_empty(), "confirmed outcome drops unknown: {seen:?}");
        } else {
            assert!(
                matches!(seen.last(), Some(RemoteRunEvent::Unknown)),
                "a rejected identity keeps unknown: {seen:?}"
            );
        }
        // The first rejection also carries the worker's diagnostic. Later
        // ones repeat it, and a repeated phase is not reported twice.
        if wrong_task_id && !reverse {
            let phase = seen.iter().find_map(|event| match event {
                RemoteRunEvent::Phase(update) => Some(update),
                _ => None,
            });
            assert_eq!(
                phase.map(|update| (update.phase, update.reason.as_deref())),
                Some((
                    orch_domain::RemotePhase::Unknown,
                    Some("worker storage error: read failed")
                ))
            );
        }
        if expect_ok {
            assert_eq!(
                outcome
                    .expect("matching terminal observation must confirm")
                    .as_ref(),
                &cancelled
            );
        } else {
            assert!(
                outcome.is_err(),
                "mismatched identity or unknown alone must fail closed"
            );
        }
    }

    // No premature FinishedAck was sent on the wire for any native execution.
    write_frame(read.get_mut(), &Frame::Ping)
        .await
        .expect("write final probe ping");
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match read_frame(&mut read).await.expect("read final probe") {
                Some(Frame::Pong) => break,
                Some(Frame::Ping) => {
                    write_frame(read.get_mut(), &Frame::Pong)
                        .await
                        .expect("reply ping");
                }
                other => panic!("unexpected native frame (premature ack?): {other:?}"),
            }
        }
    })
    .await
    .expect("final probe deadline");

    let mut held = hub.active("w1");
    held.sort();
    assert_eq!(held, ["run_bound", "run_cancel", "run_unknown"]);

    session_task.0.abort();
    let _ = (&mut session_task.0).await;
    storage.close().await.expect("close storage");
}

/// The claim path releases through the trait object, so the hub must forward,
/// and a release must stay apart from the retirement of a closed reservation.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn the_hub_releases_only_the_matching_selected_pin() {
    use orch_core::remote::RemoteExecutionAuthority;
    let hub = pinned_hub();
    let relink = |alias: &str, worker: &str| {
        let mut authority = hub.authority.lock().expect("authority lock");
        authority
            .connect(alias, "controller", worker, true)
            .expect("a link connects");
        authority.ready(alias);
    };
    let tracked = |alias: &str, key: &str| {
        hub.authority
            .lock()
            .expect("authority lock")
            .tracks_reservation(alias, key)
    };
    let release = |alias: &str, key: &str, worker: &str| {
        let authority: &dyn RemoteExecutionAuthority = &hub;
        authority
            .release_selected_pin(alias, key, worker)
            .expect("the hub forwards the release")
    };
    relink("w2", "worker-a");
    hub.pin_selected("w2", "run1", "worker-a").expect("pin");
    hub.pin_selected("w1", "sibling", "worker-a").expect("pin");
    hub.pin_original("w1", "legacy").expect("legacy pin");
    let _held = hub
        .rehydrate_uncertain("w1", "held")
        .expect("held native run");

    assert!(!release("w1", "run1", "worker-b"), "another worker");
    assert!(!release("w1", "legacy", "worker-a"), "not a selected pin");
    assert!(!release("w1", "held", "worker-a"), "a held execution");
    assert!(release("w1", "run1", "worker-a"));
    assert!(!release("w1", "run1", "worker-a"), "already released");
    assert!(!tracked("w1", "run1"));
    for (alias, key) in [("w1", "sibling"), ("w1", "legacy"), ("w2", "run1")] {
        assert!(tracked(alias, key), "{alias} {key}");
    }
    assert_eq!(hub.active("w1"), ["held"], "a release retires nothing");

    // The same instance on a new connection: still this claim's pin.
    relink("w1", "worker-a");
    assert!(release("w1", "sibling", "worker-a"));

    // A replacement takes the link. The earlier worker's pin goes, the
    // replacement's own stays.
    hub.pin_selected("w1", "replaced", "worker-a").expect("pin");
    relink("w1", "worker-b");
    hub.pin_selected("w1", "new", "worker-b").expect("pin");
    assert!(release("w1", "replaced", "worker-a"));
    assert!(!release("w1", "new", "worker-a"));
    hub.pin_selected("w1", "replaced", "worker-b")
        .expect("the released key pins again");
    assert!(!release("w1", "replaced", "worker-a"));
    assert!(tracked("w1", "new") && tracked("w1", "replaced"));

    // A submitted original is not a pin any more.
    hub.authority
        .lock()
        .expect("authority lock")
        .original_submit("w2", "run1")
        .expect("submit");
    assert!(!release("w2", "run1", "worker-a"));
    assert!(tracked("w2", "run1"));
}
