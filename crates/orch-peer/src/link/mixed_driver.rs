/// Same test-only driver is compiled against each pinned production source.
/// No protocol/worker/link production bytes are changed in the old builds.
#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "private actual-binary matrix; requires ORCH_MIXED_ROLE and ORCH_MIXED_ROOT"]
async fn mixed_version_peer_process() {
    let root = std::path::PathBuf::from(std::env::var_os("ORCH_MIXED_ROOT").unwrap());
    let role = std::env::var("ORCH_MIXED_ROLE").unwrap();
    let (_temp, mut ctx) = controller().await;
    if role == "worker" {
        ctx.instance_id = "matrix-worker".into();
        ctx.name = "worker".into();
        let gate = root.join("complete");
        let launches = root.join("launches");
        let agent = ctx.engine.agent_service.create(orch_domain::CreateAgentInput {
            name: "matrix-synthetic".into(), adapter: "shell".into(), workspace_mode: Some(orch_domain::WorkspaceMode::Shared),
            approval_policy: Some(orch_domain::ApprovalPolicy::Auto),
            command: Some(format!("printf 'launch\\n' >> '{}'; printf 'first\\n'; while [ ! -f '{}' ]; do sleep 0.02; done; printf 'last\\n'", launches.display(), gate.display())),
            ..Default::default()
        }).await.unwrap();
        let held_agent = ctx
            .engine
            .agent_service
            .create(orch_domain::CreateAgentInput {
                name: "matrix-held".into(),
                adapter: "shell".into(),
                workspace_mode: Some(orch_domain::WorkspaceMode::Shared),
                approval_policy: Some(orch_domain::ApprovalPolicy::Suggest),
                command: Some("exit 99".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        ctx.engine.orchestrator.enable_daemon_mode();
        let worker = crate::worker::Worker::new(ctx.clone());
        ctx.engine.orchestrator.set_run_event_tap(worker.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ready = serde_json::json!({"addr":listener.local_addr().unwrap().to_string(),"agent":agent.id,"held_agent":held_agent.id});
        let server = tokio::spawn(worker.listen(listener));
        std::fs::write(root.join("ready.json"), ready.to_string()).unwrap();
        let mut diagnostics = ctx.engine.events.subscribe();
        tokio::time::timeout(Duration::from_secs(90), async {
            while !root.join("stop").exists() {
                ctx.engine.orchestrator.daemon_tick(true).await.unwrap();
                while let Ok(Some(e)) =
                    tokio::time::timeout(Duration::from_millis(1), diagnostics.recv()).await
                {
                    eprintln!("matrix worker {e:?}");
                }
                let tasks = ctx.engine.tasks.list(&Default::default()).await.unwrap();
                let mirrors: Vec<_> = tasks
                    .iter()
                    .filter(|t| t.labels.iter().any(|l| l.starts_with("exec:")))
                    .collect();
                if mirrors.len() == 3
                    && mirrors
                        .iter()
                        .filter(|t| t.status == orch_domain::TaskStatus::Done)
                        .count()
                        == 2
                    && mirrors
                        .iter()
                        .filter(|t| t.status == orch_domain::TaskStatus::Done)
                        .all(|t| t.labels.iter().any(|l| l == "remote-finished-ack"))
                {
                    std::fs::write(root.join("acked"), "two").unwrap();
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap();
        let tasks = ctx.engine.tasks.list(&Default::default()).await.unwrap();
        let mirrors: Vec<_> = tasks
            .iter()
            .filter(|t| t.labels.iter().any(|l| l.starts_with("exec:")))
            .collect();
        assert_eq!(mirrors.len(), 3);
        assert_eq!(
            mirrors
                .iter()
                .filter(|t| t.status == orch_domain::TaskStatus::Done)
                .count(),
            2
        );
        assert_eq!(
            mirrors
                .iter()
                .filter(|t| t.status == orch_domain::TaskStatus::Cancelled && t.attempts == 0)
                .count(),
            1
        );
        assert_eq!(
            std::fs::read_to_string(&launches).unwrap().lines().count(),
            2
        );
        assert!(
            mirrors
                .iter()
                .filter(|t| t.status == orch_domain::TaskStatus::Done)
                .all(|t| t.labels.iter().any(|l| l == "remote-finished-ack"))
        );
        std::fs::write(root.join("worker-result.json"), serde_json::json!({"mirrors":3,"launches":2,"finished_ack":2,"approval_held_cancelled_without_launch":1}).to_string()).unwrap();
        ctx.stop.stop();
        server.await.unwrap().unwrap();
    } else {
        let ready: serde_json::Value =
            serde_json::from_slice(&std::fs::read(root.join("ready.json")).unwrap()).unwrap();
        let config = RemoteConfig {
            alias: "w1".into(),
            addr: ready["addr"].as_str().unwrap().into(),
            added_at: "now".into(),
        };
        let hub = Arc::new(LinkHub::new(ctx.engine.messages.clone()));
        // NEW_NATIVE_BEGIN: old harness omits only this API-absent setup.
        use orch_core::remote::RemoteExecutionAuthority;
        use orch_infra::{
            data_dir::{DataDir, Holder, LockKind},
            sqlite::{SqliteStorage, StorageOptions},
        };
        let native_data = Arc::new(
            DataDir::acquire(
                &root.join("native"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "matrix".into(),
                    executable: "synthetic".into(),
                },
            )
            .unwrap(),
        );
        let native_storage =
            SqliteStorage::open(native_data.clone(), StorageOptions::default()).unwrap();
        hub.install_peer_authority(native_storage.install_peer_authority(&native_data).unwrap())
            .unwrap();
        // NEW_NATIVE_END
        let mut first = request();
        first.agent_id = ready["agent"].as_str().unwrap().into();
        let mut second = first.clone();
        second.exec_key = "run2".into();
        let mut held = first.clone();
        held.exec_key = "run-held".into();
        held.agent_id = ready["held_agent"].as_str().unwrap().into();
        let mut one = hub.submit(first).unwrap();
        let mut two = hub.submit(second).unwrap();
        let mut held = hub.submit(held).unwrap();
        let mut connection = spawn_session(ctx.clone(), hub.clone(), config.clone());
        let running = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                tokio::select! {
                    event = one.events.next() => if matches!(event, Some(RemoteRunEvent::Event(_))) { break "run1"; },
                    event = two.events.next() => if matches!(event, Some(RemoteRunEvent::Event(_))) { break "run2"; },
                }
            }
        }).await.unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop { if matches!(held.events.next().await, Some(RemoteRunEvent::Phase(ref phase)) if phase.reason.as_deref().is_some_and(|r| r.contains("approval"))) { break; } }
        }).await.unwrap();
        let before = hub.queues().get("w1").unwrap().executions[running].seq;
        assert!(before > 0);
        connection.0.abort();
        let _ = (&mut connection.0).await;
        assert!(hub.submits("w1").is_empty());
        assert_eq!(hub.active("w1"), vec!["run-held", "run1", "run2"]);
        connection = spawn_session(ctx.clone(), hub.clone(), config);
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if hub.queues().get("w1").is_some_and(|q| q.online) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        hub.cancel("w1", "run-held").await.unwrap();
        assert!(
            hub.drain_cancellations(Duration::from_secs(10))
                .await
                .unwrap()
                .is_empty()
        );
        std::fs::write(root.join("complete"), "finish").unwrap();
        for handle in [&mut one, &mut two] {
            let outcome = tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    match handle.events.next().await.unwrap() {
                        RemoteRunEvent::Finished(o) => break o,
                        RemoteRunEvent::Unknown => panic!("lost original execution"),
                        _ => {}
                    }
                }
            })
            .await
            .unwrap();
            assert!(
                matches!(outcome, RemoteOutcome::Succeeded { .. }),
                "{outcome:?}"
            );
        }
        // NEW_NATIVE_BEGIN
        assert!(
            hub.original_binding("w1", "run1").is_err(),
            "legacy mirror cannot bootstrap native authority"
        );
        // NEW_NATIVE_END
        let after = hub.queues().get("w1").unwrap().executions[running].seq;
        assert!(after > before);
        // Synthetic durable settlement marker precedes the production acknowledgement enqueue.
        std::fs::write(root.join("settled"), "two durable synthetic settlements").unwrap();
        hub.ack_finished("w1", "run1").await.unwrap();
        hub.ack_finished("w1", "run2").await.unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            while !root.join("acked").exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        std::fs::write(root.join("controller-result.json"), serde_json::json!({"submit":3,"held_approval":1,"cancel_ack":1,"numbered_events_before":before,"numbered_events_after":after,"reconnect":1,"settlements":2,"acks":2,"resubmit":0}).to_string()).unwrap();
        std::fs::write(root.join("stop"), "stop").unwrap();
        connection.0.abort();
        let _ = (&mut connection.0).await;
        // NEW_NATIVE_BEGIN
        native_storage.close().await.unwrap();
        // NEW_NATIVE_END
    }
}
