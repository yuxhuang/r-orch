// Included inside worker::tests so the socket tests share the hermetic fixture.
struct TestListener {
    _temp: tempfile::TempDir,
    worker: Arc<Worker>,
    agent: String,
    addr: std::net::SocketAddr,
    _server: AbortOnDrop,
}

impl TestListener {
    async fn start() -> Self {
        let (temp, worker, agent) = fixture().await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let serving = worker.clone();
        let server = AbortOnDrop(tokio::spawn(async move {
            serving.listen(listener).await.unwrap();
        }));
        Self {
            _temp: temp,
            worker,
            agent,
            addr,
            _server: server,
        }
    }

    async fn hello(&self, id: &str) -> BufReader<TcpStream> {
        let mut socket = TcpStream::connect(self.addr).await.unwrap();
        write_frame(
            &mut socket,
            &Frame::Hello {
                proto: PROTOCOL,
                instance_id: id.into(),
                name: "controller".into(),
                os: "test".into(),
                agents: vec![],
                version: None,
                execution_authority: None,
            },
        )
        .await
        .unwrap();
        let mut read = BufReader::new(socket);
        assert!(matches!(
            socket_next(&mut read).await,
            Some(Frame::Welcome { .. })
        ));
        assert!(matches!(
            socket_next(&mut read).await,
            Some(Frame::Agents { .. })
        ));
        read
    }

    async fn sync(&self, read: &mut BufReader<TcpStream>) {
        write_frame(read.get_mut(), &Frame::Sync { active: vec![] })
            .await
            .unwrap();
        assert!(matches!(
            socket_next(read).await,
            Some(Frame::SyncState { .. })
        ));
    }

    async fn healthy(&self) {
        // Different identity: a leaked admission slot must fail this handshake.
        let mut read = self.hello("next-legitimate-controller").await;
        self.sync(&mut read).await;
        write_frame(read.get_mut(), &Frame::Ping).await.unwrap();
        assert!(matches!(socket_next(&mut read).await, Some(Frame::Pong)));
    }
}

async fn socket_next(read: &mut BufReader<TcpStream>) -> Option<Frame> {
    socket_next_within(read, HANG_LIMIT).await
}

async fn socket_next_within(read: &mut BufReader<TcpStream>, limit: Duration) -> Option<Frame> {
    timeout(limit, read_frame(read))
        .await
        .expect("peer response deadline")
        .expect("valid peer response")
}

async fn socket_closed(read: &mut BufReader<TcpStream>) {
    timeout(CLOSE_LIMIT, async {
        loop {
            match read_frame(read).await {
                Ok(None) => return,
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::BrokenPipe
                    ) =>
                {
                    return;
                }
                Ok(Some(Frame::Error { .. })) => {}
                other => panic!("expected rejection and close, got {other:?}"),
            }
        }
    })
    .await
    .expect("hostile socket was not closed");
}

async fn hostile_then_healthy(bytes: &[u8], half_close: bool) {
    use tokio::io::AsyncWriteExt;
    // Exercise both handshake parsing and the admitted session's reader queue.
    for admitted in [false, true] {
        let listener = TestListener::start().await;
        let mut read = if admitted {
            let mut read = listener.hello("hostile-controller").await;
            listener.sync(&mut read).await;
            read
        } else {
            BufReader::new(TcpStream::connect(listener.addr).await.unwrap())
        };
        let sent = timeout(Duration::from_secs(2), read.get_mut().write_all(bytes))
            .await
            .expect("hostile write deadline");
        if let Err(e) = sent {
            assert!(
                matches!(
                    e.kind(),
                    std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::BrokenPipe
                ),
                "{e}"
            );
        }
        if half_close {
            let _ = read.get_mut().shutdown().await;
        }
        socket_closed(&mut read).await;
        listener.healthy().await;
    }
}

#[tokio::test]
async fn malformed_json_closes_socket_and_listener_accepts_next_controller() {
    hostile_then_healthy(b"{broken json\n", false).await;
}

#[tokio::test]
async fn unknown_frame_type_closes_socket_and_listener_accepts_next_controller() {
    hostile_then_healthy(b"{\"t\":\"not_a_protocol_frame\"}\n", false).await;
}

#[tokio::test]
async fn oversize_frame_closes_socket_and_listener_accepts_next_controller() {
    let mut bytes = b"{\"t\":\"msg\",\"id\":\"msg_oversize\",\"from\":\"cli\",\"to\":\"cli\",\"subject\":\"\",\"body\":\"".to_vec();
    bytes.extend(vec![b'x'; crate::codec::MAX_FRAME_BYTES + 1]);
    bytes.extend_from_slice(b"\"}\n");
    hostile_then_healthy(&bytes, false).await;
}

#[tokio::test]
async fn unterminated_frame_at_eof_closes_socket_and_listener_accepts_next_controller() {
    hostile_then_healthy(b"{\"t\":\"ping\"}", true).await;
}

#[tokio::test]
async fn application_frames_before_hello_are_rejected_without_side_effects() {
    use tokio::io::AsyncWriteExt;
    for frame in [
        Frame::Ping,
        Frame::Sync { active: vec![] },
        submit("premature", "missing"),
        Frame::Msg {
            id: "msg_premature".into(),
            from: "cli".into(),
            to: "cli".into(),
            subject: String::new(),
            body: "must not arrive".into(),
            reply_to: None,
        },
    ] {
        let listener = TestListener::start().await;
        let mut socket = TcpStream::connect(listener.addr).await.unwrap();
        socket
            .write_all(&[serde_json::to_vec(&frame).unwrap(), b"\n".to_vec()].concat())
            .await
            .unwrap();
        socket_closed(&mut BufReader::new(socket)).await;
        assert!(
            listener
                .worker
                .ctx
                .engine
                .tasks
                .list(&TaskFilter::default())
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            listener
                .worker
                .ctx
                .engine
                .messages
                .list()
                .await
                .unwrap()
                .is_empty()
        );
        listener.healthy().await;
    }
}

#[tokio::test]
async fn message_before_sync_is_rejected_without_delivery_and_releases_admission() {
    let listener = TestListener::start().await;
    let mut read = listener.hello("premature-controller").await;
    write_frame(
        read.get_mut(),
        &Frame::Msg {
            id: "msg_before_sync".into(),
            from: "cli".into(),
            to: listener.agent.clone(),
            subject: String::new(),
            body: "must not arrive".into(),
            reply_to: None,
        },
    )
    .await
    .unwrap();
    socket_closed(&mut read).await;
    assert!(
        listener
            .worker
            .ctx
            .engine
            .messages
            .list()
            .await
            .unwrap()
            .is_empty()
    );
    listener.healthy().await;
}

#[tokio::test]
async fn wrong_protocol_closes_socket_and_listener_accepts_next_controller() {
    hostile_then_healthy(b"{\"t\":\"hello\",\"proto\":99,\"instance_id\":\"old\",\"name\":\"old\",\"os\":\"test\",\"agents\":[]}\n", false).await;
}

#[tokio::test]
async fn incomplete_handshake_times_out_without_blocking_other_controllers() {
    use tokio::io::AsyncWriteExt;
    let listener = TestListener::start().await;
    let mut hostile = TcpStream::connect(listener.addr).await.unwrap();
    hostile.write_all(b"{\"t\":").await.unwrap();
    // Establish a real controller while the hostile socket remains open.
    listener.healthy().await;
    // Still open, so the controller did not wait for the hostile handshake to expire.
    assert!(
        matches!(hostile.try_read(&mut [0]), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock),
        "the healthy controller was served only after the incomplete hello was dropped"
    );
    let mut read = BufReader::new(hostile);
    timeout(Duration::from_secs(17), async {
        assert!(read_frame(&mut read).await.unwrap().is_none());
    })
    .await
    .expect("incomplete hello exceeded handshake deadline");
    listener.healthy().await;
}

#[tokio::test]
async fn duplicate_message_after_reconnect_is_acked_without_reopening_delivered_inbox() {
    let listener = TestListener::start().await;
    let mut read = listener.hello("sender").await;
    listener.sync(&mut read).await;
    let mut frame = Frame::Msg {
        id: "msg_wire_duplicate".into(),
        from: "lead".into(),
        to: listener.agent.clone(),
        subject: "original subject".into(),
        body: "original body".into(),
        reply_to: None,
    };
    write_frame(read.get_mut(), &frame).await.unwrap();
    assert!(
        matches!(socket_next(&mut read).await, Some(Frame::MsgAck { id, .. }) if id == "msg_wire_duplicate")
    );
    listener
        .worker
        .ctx
        .engine
        .messages
        .mark_delivered("msg_wire_duplicate")
        .await
        .unwrap();
    let original = listener
        .worker
        .ctx
        .engine
        .messages
        .get("msg_wire_duplicate")
        .await
        .unwrap()
        .unwrap();
    drop(read);
    let mut read = listener.hello("sender").await;
    listener.sync(&mut read).await;
    if let Frame::Msg { body, .. } = &mut frame {
        *body = "duplicate must not overwrite".into();
    }
    write_frame(read.get_mut(), &frame).await.unwrap();
    assert!(
        matches!(socket_next(&mut read).await, Some(Frame::MsgAck { id, .. }) if id == "msg_wire_duplicate")
    );
    let saved = listener
        .worker
        .ctx
        .engine
        .messages
        .get("msg_wire_duplicate")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::to_value(saved).unwrap(),
        serde_json::to_value(original).unwrap()
    );
}

async fn socket_data(read: &mut BufReader<TcpStream>) -> Option<Frame> {
    socket_data_within(read, HANG_LIMIT).await
}

async fn socket_data_within(read: &mut BufReader<TcpStream>, limit: Duration) -> Option<Frame> {
    loop {
        match socket_next_within(read, limit).await {
            Some(Frame::State { .. } | Frame::Agents { .. }) => {}
            Some(Frame::Ping) => write_frame(read.get_mut(), &Frame::Pong).await.unwrap(),
            frame => return frame,
        }
    }
}

#[tokio::test]
async fn oversized_event_live_and_replay_keep_session_open_for_next_frame() {
    let listener = TestListener::start().await;
    let mut read = listener.hello("sender").await;
    listener.sync(&mut read).await;
    write_frame(read.get_mut(), &submit("key", &listener.agent))
        .await
        .unwrap();
    assert!(matches!(
        socket_data(&mut read).await,
        Some(Frame::Submitted { .. })
    ));
    let task = mirror(&listener.worker, "key").await;
    listener.worker.record(
        &task.id,
        "run",
        &AgentEvent::new(
            AgentEventKind::Output,
            "now",
            serde_json::json!("x".repeat(crate::codec::MAX_FRAME_BYTES)),
        ),
    );
    assert!(
        matches!(socket_data(&mut read).await, Some(Frame::Event { event, .. }) if event.data["truncated"] == true)
    );
    write_frame(
        read.get_mut(),
        &Frame::Attach {
            exec_key: "key".into(),
            after_seq: 0,
            authority_challenge: None,
        },
    )
    .await
    .unwrap();
    assert!(
        matches!(socket_data(&mut read).await, Some(Frame::Event { event, .. }) if event.data["truncated"] == true)
    );
    assert!(matches!(
        socket_data(&mut read).await,
        Some(Frame::Gap { .. })
    ));
    write_frame(read.get_mut(), &Frame::Ping).await.unwrap();
    assert!(matches!(socket_data(&mut read).await, Some(Frame::Pong)));
    let tap = listener.worker.tap.lock().unwrap();
    assert_eq!(tap.rings["key"].events[0].event.data["truncated"], true);
}

#[tokio::test]
async fn oversized_sync_and_finished_keep_session_open_for_next_frame() {
    let listener = TestListener::start().await;
    let mut keys = Vec::new();
    for n in 0..2 {
        let key = format!("large-{n}");
        listener
            .worker
            .handle("sender", "controller", submit(&key, &listener.agent))
            .await
            .unwrap();
        let (_, mut run) = terminal(&listener.worker, &key, TaskStatus::Failed).await;
        run.status = RunStatus::Failed;
        run.error = Some("error".repeat(crate::codec::MAX_FRAME_BYTES / 4));
        listener.worker.ctx.engine.runs.save(&run).await.unwrap();
        keys.push(key);
    }
    let mut read = listener.hello("sender").await;
    write_frame(
        read.get_mut(),
        &Frame::Sync {
            active: keys.clone(),
        },
    )
    .await
    .unwrap();
    write_frame(read.get_mut(), &Frame::Ping).await.unwrap();
    let mut synced = Vec::new();
    let mut finished = Vec::new();
    loop {
        match socket_data(&mut read).await {
            Some(Frame::SyncState { items }) => {
                for item in items {
                    assert!(matches!(item.outcome, Some(RemoteOutcome::Failed { .. })));
                    synced.push(item.exec_key);
                }
            }
            Some(Frame::Finished { exec_key, outcome }) => {
                assert!(matches!(outcome, RemoteOutcome::Failed { .. }));
                finished.push(exec_key);
            }
            Some(Frame::Pong) => break,
            other => panic!("unexpected sync response: {other:?}"),
        }
    }
    synced.sort();
    // `Finished` is sent by the sync reply and again by the periodic update
    // tick if one fires before the pong; the controller's ack is idempotent,
    // so the protocol promises every key, not every key exactly once.
    finished.sort();
    finished.dedup();
    assert_eq!(synced, keys);
    assert_eq!(finished, keys);
}

/// The live failure this branch fixes: one mirror whose task file could not be
/// read errored the whole tick, so the worker closed the connection right after
/// every handshake and the controller saw the peer as permanently offline. The
/// mirror's index entry survives a corrupt file, so `mirrors()` still lists a
/// task that `tasks.get` cannot read — exactly the production shape.
#[tokio::test]
async fn an_unreadable_mirror_is_reported_unknown_and_keeps_the_session() {
    let listener = TestListener::start().await;
    let mut read = listener.hello("sender").await;
    listener.sync(&mut read).await;
    write_frame(read.get_mut(), &submit("poison", &listener.agent))
        .await
        .unwrap();
    assert!(matches!(
        socket_data(&mut read).await,
        Some(Frame::Submitted { .. })
    ));
    let task = mirror(&listener.worker, "poison").await;
    let path = listener
        .worker
        .ctx
        .engine
        .paths
        .task_path(&task.id)
        .unwrap();
    tokio::fs::write(&path, b"{not: [valid").await.unwrap();

    write_frame(
        read.get_mut(),
        &Frame::Sync {
            active: vec!["poison".into()],
        },
    )
    .await
    .unwrap();
    let Some(Frame::SyncState { items }) = socket_data(&mut read).await else {
        panic!("sync must be answered even when a mirror is unreadable")
    };
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].state, "unknown");
    // Which class it is depends on which read path meets the corrupt file
    // first, so pin the shape rather than the word.
    let reason = items[0].reason.as_deref().unwrap_or_default();
    assert!(
        matches!(
            reason,
            "worker storage error: read failed" | "worker storage error: corrupt record"
        ),
        "the reason names a class, never the error text: that can carry a local path; got {reason:?}"
    );
    assert_eq!(items[0].worker_task_id.as_deref(), Some(task.id.as_str()));

    // The session is still usable: the next frame is answered, and a tick's
    // worth of updates reports the same key as unknown rather than ending it.
    write_frame(read.get_mut(), &Frame::Ping).await.unwrap();
    loop {
        match socket_data(&mut read).await {
            // The sync reply's trailing updates repeat the degraded key.
            Some(Frame::SyncState { items }) => assert_eq!(items[0].state, "unknown"),
            Some(Frame::Pong) => break,
            other => panic!("session closed instead of answering: {other:?}"),
        }
    }
    let updates = listener
        .worker
        .updates("sender", &mut HashMap::new())
        .await;
    assert!(
        matches!(&updates[0], Frame::SyncState { items } if items[0].state == "unknown"
            && items[0].reason.is_some()),
        "{updates:?}"
    );

    // And it recovers by itself once the record is readable again.
    listener
        .worker
        .ctx
        .engine
        .tasks
        .save(&task)
        .await
        .unwrap();
    let item = listener.worker.item("poison", Some(&task)).await;
    assert_eq!((item.state.as_str(), item.reason.as_deref()), ("queued", None));
}

/// A controller's instance id becomes a task label, a key in
/// `_controllers.json` and operator output. It is an allowlist at admission,
/// and the map it keys is bounded, because both are peer-chosen.
#[tokio::test]
async fn a_hostile_controller_identity_is_refused_and_the_map_is_bounded() {
    let listener = TestListener::start().await;
    for hostile in [
        String::new(),
        "x".repeat(129),
        "../../etc/passwd".into(),
        "id with spaces".into(),
        "\u{1b}]0;pwned\u{7}".into(),
    ] {
        let mut socket = TcpStream::connect(listener.addr).await.unwrap();
        write_frame(
            &mut socket,
            &Frame::Hello {
                proto: PROTOCOL,
                instance_id: hostile.clone(),
                name: "controller".into(),
                os: "test".into(),
                agents: vec![],
                version: None,
                execution_authority: None,
            },
        )
        .await
        .unwrap();
        let mut read = BufReader::new(socket);
        assert!(
            matches!(socket_next(&mut read).await, Some(Frame::Error { .. })),
            "admitted {hostile:?}"
        );
        socket_closed(&mut read).await;
    }
    // The display name reaches operator output too: control characters and
    // Unicode line separators are refused, not silently stripped.
    for hostile in ["\u{1b}]0;pwned\u{7}\u{1b}[2J", "two\nlines", "sep\u{2028}arator"] {
        let mut socket = TcpStream::connect(listener.addr).await.unwrap();
        write_frame(
            &mut socket,
            &Frame::Hello {
                proto: PROTOCOL,
                instance_id: "ctl-name".into(),
                name: hostile.into(),
                os: "test".into(),
                agents: vec![],
                version: None,
                execution_authority: None,
            },
        )
        .await
        .unwrap();
        let mut read = BufReader::new(socket);
        assert!(
            matches!(socket_next(&mut read).await, Some(Frame::Error { .. })),
            "admitted name {hostile:?}"
        );
        socket_closed(&mut read).await;
    }
    // A long-lived listener must not accumulate one record per identity.
    let mut seen = std::collections::BTreeMap::new();
    for index in 0..300 {
        seen.insert(
            format!("ctl-{index:04}"),
            format!("2026-10-16T00:{:02}:{:02}Z", index / 60, index % 60),
        );
    }
    orch_infra::storage::fs_utils::write_json(&listener.worker.controllers_path(), &seen)
        .await
        .unwrap();
    listener.worker.record_controller("newcomer").await.unwrap();
    let stored: std::collections::BTreeMap<String, String> =
        orch_infra::storage::fs_utils::read_json(&listener.worker.controllers_path())
            .await
            .unwrap()
            .unwrap();
    assert_eq!(stored.len(), 256);
    assert!(stored.contains_key("newcomer"), "the current controller stays");
    assert!(
        !stored.contains_key("ctl-0000"),
        "the least recently seen made way"
    );
    assert!(stored.contains_key("ctl-0299"));
    // And a valid id is still admitted.
    listener.healthy().await;
}

/// A mirror only runs for the controller currently connected, so one left by
/// a controller that never comes back would sit `todo` in a local agent's
/// queue for ever. After a day it is cancelled, and the task says why.
#[tokio::test]
async fn an_orphaned_mirror_is_cancelled_after_a_day_without_its_controller() {
    let (_temp, worker, agent) = fixture().await;
    // Two mirrors from a controller that is not the connected one.
    for key in ["gone-todo", "gone-running"] {
        worker
            .handle("ghost", "ghost", submit(key, &agent))
            .await
            .unwrap();
    }
    let mut running = mirror(&worker, "gone-running").await;
    running.status = TaskStatus::InProgress;
    worker.ctx.engine.tasks.save(&running).await.unwrap();
    // And one from the controller that is connected right now.
    worker
        .handle("controller", "controller", submit("live", &agent))
        .await
        .unwrap();
    worker
        .session
        .lock()
        .await
        .claim("controller", "controller")
        .unwrap();

    // First sweep: the absence of a controller is dated from the first time
    // this instance noticed it, so nothing is cancelled on sight.
    assert_eq!(worker.collect_orphan_mirrors().await.unwrap(), 0);
    assert_eq!(
        mirror(&worker, "gone-todo").await.status,
        TaskStatus::Todo,
        "a controller seen for the first time gets its full day"
    );
    let seen: std::collections::BTreeMap<String, String> =
        orch_infra::storage::fs_utils::read_json(&worker.controllers_path())
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        seen.keys().cloned().collect::<Vec<_>>(),
        vec!["controller".to_owned(), "ghost".to_owned()]
    );

    // A day and an hour later.
    let absent = orch_core::clock::iso_from_epoch_ms(
        worker.ctx.engine.clock.now_ms() - 25 * 3_600_000,
    );
    orch_infra::storage::fs_utils::write_json(
        &worker.controllers_path(),
        &std::collections::BTreeMap::from([
            ("ghost".to_owned(), absent.clone()),
            ("controller".to_owned(), absent.clone()),
        ]),
    )
    .await
    .unwrap();
    assert_eq!(worker.collect_orphan_mirrors().await.unwrap(), 1);

    let orphan = mirror(&worker, "gone-todo").await;
    assert_eq!(orphan.status, TaskStatus::Cancelled);
    assert_eq!(
        orphan.feedback.as_deref(),
        Some(
            format!("orphaned remote mirror: controller ghost absent since {absent}").as_str()
        )
    );
    assert_eq!(
        mirror(&worker, "gone-running").await.status,
        TaskStatus::InProgress,
        "a running mirror owns a local process and belongs to quarantine"
    );
    assert_eq!(
        mirror(&worker, "live").await.status,
        TaskStatus::Todo,
        "the connected controller is never absent"
    );
}

/// The live failure: the controller gave up on an unreadable mirror and sent
/// a cancel, which the worker could not apply either — and nothing retried
/// it, so the mirror sat `todo` on the worker until the next reconnect. The
/// key is kept and retried every tick instead.
#[tokio::test]
async fn a_cancel_for_an_unreadable_mirror_is_retried_until_it_applies() {
    let listener = TestListener::start().await;
    let mut read = listener.hello("sender").await;
    listener.sync(&mut read).await;
    write_frame(read.get_mut(), &submit("poison", &listener.agent))
        .await
        .unwrap();
    assert!(matches!(
        socket_data(&mut read).await,
        Some(Frame::Submitted { .. })
    ));
    let task = mirror(&listener.worker, "poison").await;
    let path = listener
        .worker
        .ctx
        .engine
        .paths
        .task_path(&task.id)
        .unwrap();
    tokio::fs::write(&path, b"{not: [valid").await.unwrap();

    write_frame(
        read.get_mut(),
        &Frame::Cancel {
            exec_key: "poison".into(),
        },
    )
    .await
    .unwrap();
    // No acknowledgement: one the controller cannot trust would retire a
    // cancellation key that never took. The key is held instead.
    write_frame(read.get_mut(), &Frame::Ping).await.unwrap();
    loop {
        match socket_data(&mut read).await {
            Some(Frame::Pong) => break,
            Some(Frame::SyncState { .. }) => {}
            other => panic!("an unapplied cancel must not be acknowledged: {other:?}"),
        }
    }
    assert_eq!(
        listener
            .worker
            .faults()
            .unapplied_cancels
            .keys()
            .cloned()
            .collect::<Vec<_>>(),
        vec!["poison".to_owned()]
    );
    assert_eq!(mirror(&listener.worker, "poison").await.status, TaskStatus::Todo);

    // The record is readable again: the next retry applies the cancel and
    // acknowledges it, with no reconnect and no second cancel frame. Retries
    // back off 1 s, 2 s, 4 s, ... and on a loaded machine more than one may
    // have failed before the save above, so the ack can be several seconds
    // away.
    listener
        .worker
        .ctx
        .engine
        .tasks
        .save(&task)
        .await
        .unwrap();
    loop {
        match socket_data(&mut read).await {
            Some(Frame::CancelAck { exec_key }) => {
                assert_eq!(exec_key, "poison");
                break;
            }
            Some(Frame::SyncState { .. } | Frame::Pong) => {}
            other => panic!("the deferred cancel was never applied: {other:?}"),
        }
    }
    assert_eq!(
        mirror(&listener.worker, "poison").await.status,
        TaskStatus::Cancelled
    );
    assert!(listener.worker.faults().unapplied_cancels.is_empty());
}

/// 2com's `serve.log` had no peer lines at all while every session died, so
/// there was nothing to debug from. A session that ends with an error is now
/// logged, reported, and left behind in `_listener.json` for `remote status`.
#[tokio::test]
async fn a_failed_session_records_why_in_the_listener_record() {
    let listener = TestListener::start().await;
    let mut events = listener.worker.ctx.engine.events.subscribe();
    let mut read = listener.hello("sender").await;
    listener.sync(&mut read).await;
    // A worker-to-controller frame arriving from the controller: a contract
    // violation, and one of the few things that still ends a session.
    write_frame(
        read.get_mut(),
        &Frame::CancelAck {
            exec_key: "key".into(),
        },
    )
    .await
    .unwrap();
    socket_closed(&mut read).await;

    let record = timeout(Duration::from_secs(5), async {
        loop {
            let status: serde_json::Value = serde_json::from_slice(
                &tokio::fs::read(
                    listener
                        .worker
                        .ctx
                        .engine
                        .paths
                        .remotes_dir()
                        .join("_listener.json"),
                )
                .await
                .unwrap(),
            )
            .unwrap();
            if !status["last_session_error"].is_null() {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the ended session was never recorded");
    assert_eq!(record["last_session_error"], "unexpected controller frame");
    assert!(record["last_session_error_at"].is_string());
    assert!(record["controller_name"].is_null(), "{record}");
    assert!(
        matches!(
            timeout(Duration::from_secs(5), events.recv()).await.unwrap().unwrap().as_ref(),
            orch_domain::OrchestratorEvent::OrchestratorError { error, fatal: false, .. }
                if error.contains("unexpected controller frame")
        ),
        "the session end must reach the event feed"
    );
    listener.healthy().await;
}

fn incoming_message(id: &str, to: &str) -> Frame {
    Frame::Msg {
        id: id.into(),
        from: "cli".into(),
        to: to.into(),
        subject: "subject".into(),
        body: "body".into(),
        reply_to: None,
    }
}

#[tokio::test]
async fn invalid_incoming_message_is_rejected_and_next_message_is_delivered() {
    let listener = TestListener::start().await;
    let mut read = listener.hello("sender").await;
    listener.sync(&mut read).await;
    write_frame(read.get_mut(), &incoming_message("msg_bad", "agt_missing"))
        .await
        .unwrap();
    assert!(
        matches!(socket_data(&mut read).await, Some(Frame::MsgAck { id, reason: Some(reason) }) if id == "msg_bad" && reason.contains("local agent"))
    );
    write_frame(
        read.get_mut(),
        &incoming_message("msg_good", &listener.agent),
    )
    .await
    .unwrap();
    assert!(
        matches!(socket_data(&mut read).await, Some(Frame::MsgAck { id, reason: None }) if id == "msg_good")
    );
    assert!(
        listener
            .worker
            .ctx
            .engine
            .messages
            .get("msg_good")
            .await
            .unwrap()
            .is_some()
    );
    write_frame(read.get_mut(), &Frame::Ping).await.unwrap();
    assert!(matches!(socket_data(&mut read).await, Some(Frame::Pong)));
}

#[tokio::test]
async fn transient_ingest_failure_is_not_acked_and_session_accepts_retry() {
    let listener = TestListener::start().await;
    let mut read = listener.hello("sender").await;
    listener.sync(&mut read).await;
    // An unreadable stored record represents a recoverable storage fault.
    // No test-specific service/mock is needed, and no real HOME is touched.
    let path = listener
        .worker
        .ctx
        .engine
        .paths
        .message_path("msg_retry")
        .unwrap();
    tokio::fs::create_dir_all(path.parent().unwrap())
        .await
        .unwrap();
    tokio::fs::write(&path, b"{broken").await.unwrap();
    write_frame(
        read.get_mut(),
        &incoming_message("msg_retry", &listener.agent),
    )
    .await
    .unwrap();
    write_frame(read.get_mut(), &Frame::Ping).await.unwrap();
    assert!(
        matches!(socket_data(&mut read).await, Some(Frame::Pong)),
        "transient ingest must not ack or close"
    );
    tokio::fs::remove_file(path).await.unwrap();
    write_frame(
        read.get_mut(),
        &incoming_message("msg_retry", &listener.agent),
    )
    .await
    .unwrap();
    assert!(
        matches!(socket_data(&mut read).await, Some(Frame::MsgAck { id, reason: None }) if id == "msg_retry")
    );
}

async fn queued_message(worker: &Worker, id: &str) -> orch_domain::Message {
    let message = orch_domain::Message {
        id: id.into(),
        channel: orch_domain::MessageChannel::Direct,
        from_agent_id: "cli".into(),
        to_agent_id: Some("agt_remote@controller".into()),
        subject: "original subject".into(),
        body: "original body".into(),
        reply_to: None,
        created_at: worker.ctx.engine.clock.now_iso(),
        expires_at: None,
        status: orch_domain::MessageStatus::Pending,
        delivered_at: None,
        team_id: None,
    };
    worker.ctx.engine.messages.save(&message).await.unwrap();
    message
}

#[tokio::test]
async fn rejecting_ack_is_alias_checked_bounded_and_idempotent() {
    let (_temp, worker, _agent) = fixture().await;
    queued_message(&worker, "msg_rejected").await;
    worker
        .ctx
        .msg_ack("other-peer", "msg_rejected", Some("wrong peer"))
        .await
        .unwrap();
    assert_eq!(
        worker
            .ctx
            .engine
            .messages
            .get("msg_rejected")
            .await
            .unwrap()
            .unwrap()
            .status,
        orch_domain::MessageStatus::Pending
    );
    let reason = "é".repeat(300);
    worker
        .ctx
        .msg_ack("controller", "msg_rejected", Some(&reason))
        .await
        .unwrap();
    let first = worker
        .ctx
        .engine
        .messages
        .get("msg_rejected")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.status, orch_domain::MessageStatus::Delivered);
    assert_eq!(first.subject, "[rejected] original subject");
    assert_eq!(
        first.body,
        format!(
            "[rejected by controller: {}]\n\noriginal body",
            "é".repeat(128)
        )
    );
    worker
        .ctx
        .msg_ack("controller", "msg_rejected", Some("second reason"))
        .await
        .unwrap();
    worker
        .ctx
        .msg_ack("controller", "msg_rejected", None)
        .await
        .unwrap();
    let second = worker
        .ctx
        .engine
        .messages
        .get("msg_rejected")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.subject, first.subject);
    assert_eq!(second.body, first.body);
    assert_eq!(second.status, first.status);
}

#[tokio::test]
async fn oversized_outbox_message_is_rejected_locally_and_next_message_is_framed() {
    let (_temp, worker, _agent) = fixture().await;
    let mut huge = queued_message(&worker, "msg_huge").await;
    // Service caps bodies, but reply_to and old stored records still need an
    // encoded frame check (JSON escaping counts toward the wire limit).
    huge.reply_to = Some("x".repeat(crate::codec::MAX_FRAME_BYTES));
    worker.ctx.engine.messages.save(&huge).await.unwrap();
    queued_message(&worker, "msg_small").await;
    let frames = worker.ctx.outbox("controller").await.unwrap();
    assert_eq!(frames.len(), 1);
    assert!(matches!(&frames[0], Frame::Msg { id, .. } if id == "msg_small"));
    let huge = worker
        .ctx
        .engine
        .messages
        .get("msg_huge")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(huge.status, orch_domain::MessageStatus::Delivered);
    assert!(huge.body.contains("message too large for remote frame"));
}

fn frame_commits(worker: &Worker) -> Arc<Mutex<Vec<orch_engine::container::commit::CommitRecord>>> {
    use orch_engine::container::commit::Publication;
    let commits = Arc::new(Mutex::new(Vec::new()));
    let captured = commits.clone();
    worker
        .ctx
        .engine
        .operation_boundary()
        .set_publisher(Some(Arc::new(move |p| {
            if let Publication::Commit(record) = p {
                captured.lock().unwrap().push(record.clone());
            }
        })));
    commits
}

async fn silent_frame(worker: &Worker, frame: Frame) {
    let commits = frame_commits(worker);
    let boundary = worker.ctx.engine.operation_boundary();
    let seq = boundary.current_commit_seq();
    let description = format!("{frame:?}");
    let _ = worker.handle_ordered("controller", "C1", frame).await;
    assert_eq!(
        boundary.current_commit_seq(),
        seq,
        "write-free {description}"
    );
    assert!(
        commits.lock().unwrap().is_empty(),
        "write-free {description}"
    );
}

#[tokio::test]
async fn write_free_frame_categories_do_not_commit() {
    let (_temp, worker, agent) = fixture().await;
    worker
        .handle_ordered("controller", "C1", submit("existing", &agent))
        .await
        .unwrap();
    let frames = vec![
        Frame::MsgAck {
            id: "absent".into(),
            reason: None,
        },
        Frame::MsgAck {
            id: "absent".into(),
            reason: Some("rejected".into()),
        },
        Frame::Attach {
            exec_key: "absent".into(),
            after_seq: 0,
            authority_challenge: None,
        },
        Frame::Attach {
            exec_key: "existing".into(),
            after_seq: 0,
            authority_challenge: None,
        },
        Frame::FinishedAck {
            exec_key: "absent".into(),
        },
        Frame::FinishedAck {
            exec_key: "existing".into(),
        },
        submit("invalid", "absent"),
        submit("existing", &agent),
        Frame::Agents { agents: vec![] }, // No inbound record in this fixture.
        Frame::Msg {
            id: "bad_recipient".into(),
            from: "sender".into(),
            to: "absent".into(),
            subject: String::new(),
            body: String::new(),
            reply_to: None,
        },
        Frame::Sync {
            active: vec!["existing".into()],
        },
        Frame::Cancel {
            exec_key: "absent".into(),
        },
        Frame::Cancel {
            exec_key: String::new(),
        },
        Frame::Ping,
        Frame::Pong,
        Frame::Gap {
            exec_key: "unexpected".into(),
        },
    ];
    for frame in frames {
        silent_frame(&worker, frame).await;
    }
    terminal(&worker, "existing", TaskStatus::Done).await;
    let commits = frame_commits(&worker);
    worker
        .handle_ordered(
            "controller",
            "C1",
            Frame::FinishedAck {
                exec_key: "existing".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(commits.lock().unwrap().len(), 1);
    assert!(
        commits.lock().unwrap()[0]
            .changes
            .iter()
            .all(|c| c.store == orch_engine::container::commit::CommitStore::Tasks)
    );
    silent_frame(
        &worker,
        Frame::FinishedAck {
            exec_key: "existing".into(),
        },
    )
    .await;
    silent_frame(
        &worker,
        Frame::Cancel {
            exec_key: "existing".into(),
        },
    )
    .await;
}

#[tokio::test]
async fn frame_writes_declare_only_the_written_stores() {
    use orch_engine::container::commit::{CommitSource, CommitStore};
    let (_temp, worker, agent) = fixture().await;
    let commits = frame_commits(&worker);
    worker
        .handle_ordered("controller", "C1", submit("new", &agent))
        .await
        .unwrap();
    let inbound = InboundStatus {
        controller_name: "C1".into(),
        instance_id: "controller".into(),
        connected_since: worker.ctx.engine.clock.now_iso(),
        agents: vec![],
        controller_version: None,
    };
    worker.ctx.store.write_inbound(&inbound).await.unwrap();
    worker
        .handle_ordered("controller", "C1", Frame::Agents { agents: vec![] })
        .await
        .unwrap();
    let msg = Frame::Msg {
        id: "incoming".into(),
        from: "sender".into(),
        to: "cli".into(),
        subject: String::new(),
        body: String::new(),
        reply_to: None,
    };
    worker
        .handle_ordered("controller", "C1", msg.clone())
        .await
        .unwrap();
    {
        let commits = commits.lock().unwrap();
        assert_eq!(commits.len(), 3);
        for (record, store) in commits.iter().zip([
            CommitStore::Tasks,
            CommitStore::Remote,
            CommitStore::Messages,
        ]) {
            assert_eq!(record.source, CommitSource::Peer);
            assert!(!record.store_set_uncertain);
            assert!(
                record.changes.iter().all(|c| c.store == store),
                "{record:?}"
            );
        }
    }
    silent_frame(&worker, msg).await;
    // Both cancellation entrances must still persist feedback/status through
    // their separate phases, without adding an unrelated Remote declaration.
    for (key, frame) in [
        (
            "new",
            Frame::Cancel {
                exec_key: "new".into(),
            },
        ),
        ("orphan", Frame::Sync { active: vec![] }),
    ] {
        if key == "orphan" {
            worker
                .handle_ordered("controller", "C1", submit(key, &agent))
                .await
                .unwrap();
        }
        let commits = frame_commits(&worker);
        worker
            .handle_ordered("controller", "C1", frame)
            .await
            .unwrap();
        assert!(!commits.lock().unwrap().is_empty());
        assert!(
            commits
                .lock()
                .unwrap()
                .iter()
                .flat_map(|c| &c.changes)
                .all(|c| c.store != CommitStore::Remote)
        );
    }
}

#[tokio::test]
async fn attach_replays_events_without_a_commit() {
    let (_temp, worker, agent) = fixture().await;
    worker
        .handle_ordered("controller", "C1", submit("replay", &agent))
        .await
        .unwrap();
    let task = mirror(&worker, "replay").await;
    worker.record(
        &task.id,
        "run",
        &AgentEvent::new(AgentEventKind::Output, "now", serde_json::json!("event")),
    );
    let commits = frame_commits(&worker);
    let boundary = worker.ctx.engine.operation_boundary();
    let seq = boundary.current_commit_seq();
    let replay = worker
        .handle_ordered(
            "controller",
            "C1",
            Frame::Attach {
                exec_key: "replay".into(),
                after_seq: 0,
                authority_challenge: None,
            },
        )
        .await
        .unwrap();
    assert!(matches!(replay.as_slice(), [Frame::Event { .. }, Frame::Gap { .. }]));
    assert_eq!(boundary.current_commit_seq(), seq);
    assert!(commits.lock().unwrap().is_empty());
}

#[tokio::test]
async fn failed_agents_write_still_declares_remote() {
    use orch_engine::container::commit::{CommitChange, CommitSource, CommitStore};
    use std::os::unix::fs::PermissionsExt;

    let (_temp, worker, _agent) = fixture().await;
    let inbound = InboundStatus {
        controller_name: "C1".into(),
        instance_id: "controller".into(),
        connected_since: worker.ctx.engine.clock.now_iso(),
        agents: vec![],
        controller_version: None,
    };
    worker.ctx.store.write_inbound(&inbound).await.unwrap();
    let dir = worker.ctx.engine.paths.remotes_dir();
    let permissions = std::fs::metadata(&dir).unwrap().permissions();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o500)).unwrap();
    let commits = frame_commits(&worker);
    let boundary = worker.ctx.engine.operation_boundary();
    let seq = boundary.current_commit_seq();
    let result = worker
        .handle_ordered("controller", "C1", Frame::Agents { agents: vec![] })
        .await;
    // Restore before assertions so fixture cleanup also works on failure.
    std::fs::set_permissions(&dir, permissions).unwrap();
    result.unwrap(); // Storage faults are reported, not fatal to the session.
    assert_eq!(
        worker.ctx.store.read_inbound().await.unwrap(),
        Some(inbound)
    );
    assert!(
        worker
            .faults()
            .reported
            .contains_key("record inbound agents")
    );
    assert_eq!(boundary.current_commit_seq(), seq + 1);
    let commits = commits.lock().unwrap();
    assert_eq!(commits.len(), 1);
    assert_eq!(commits[0].source, CommitSource::Peer);
    assert!(!commits[0].store_set_uncertain);
    assert_eq!(
        commits[0].changes,
        vec![CommitChange::store_wide(CommitStore::Remote)]
    );
}

#[tokio::test]
async fn failed_task_index_repair_is_declared() {
    use orch_engine::container::commit::{CommitChange, CommitSource, CommitStore};
    let (_temp, worker, agent) = fixture().await;
    worker
        .handle_ordered("controller", "C1", submit("existing", &agent))
        .await
        .unwrap();
    let index = worker.ctx.engine.paths.tasks_dir().join("_index.json");
    std::fs::remove_file(&index).unwrap();
    std::fs::create_dir(&index).unwrap();
    let commits = frame_commits(&worker);
    let boundary = worker.ctx.engine.operation_boundary();
    let seq = boundary.current_commit_seq();
    worker
        .handle_ordered(
            "controller",
            "C1",
            Frame::Attach {
                exec_key: "existing".into(),
                after_seq: 0,
                authority_challenge: None,
            },
        )
        .await
        .unwrap();
    assert!(index.is_dir(), "repair really failed");
    assert!(
        worker
            .faults()
            .reported
            .contains_key("read mirrors for attach")
    );
    assert_eq!(boundary.current_commit_seq(), seq + 1);
    let commits = commits.lock().unwrap();
    assert_eq!(commits.len(), 1);
    assert_eq!(commits[0].source, CommitSource::Peer);
    assert!(!commits[0].store_set_uncertain);
    assert_eq!(
        commits[0].changes,
        vec![CommitChange::store_wide(CommitStore::Tasks)]
    );
}

#[test]
fn prefer_final_outcomes_beats_unknown_in_both_orders_and_preserves_uncertainty() {
    let cancelled = RemoteOutcome::Cancelled {
        reason: "Worker execution collector lost; outcome unknown".into(),
    };
    let failed = RemoteOutcome::Failed {
        error: "worker command failed".into(),
        error_kind: None,
    };
    let unknown_a = SyncItem {
        worker_task_id: Some("tsk_a".into()),
        ..SyncItem::new("run_a", "unknown").with_reason("worker storage error: unreadable file")
    };
    let unknown_b = SyncItem {
        worker_task_id: Some("tsk_b".into()),
        ..SyncItem::new("run_b", "unknown").with_reason("worker storage error: unreadable file")
    };

    // Order 1: SyncState reports unknown, then updates appends Finished for the same key.
    // Unrelated key run_b stays unknown.
    let order1 = prefer_final_outcomes(vec![
        Frame::SyncState {
            items: vec![unknown_a.clone(), unknown_b.clone()],
        },
        Frame::Finished {
            exec_key: "run_a".into(),
            outcome: cancelled.clone(),
        },
    ]);
    assert_eq!(order1.len(), 2);
    let Frame::SyncState { items } = &order1[0] else {
        panic!("expected primary SyncState");
    };
    assert_eq!(items.len(), 2);
    assert_eq!(items[0].exec_key, "run_a");
    assert_eq!(items[0].state, "finished");
    assert_eq!(items[0].outcome, Some(cancelled.clone()));
    assert!(items[0].reason.is_none());
    assert_eq!(items[0].worker_task_id.as_deref(), Some("tsk_a"));
    assert!(items[0].execution_observation.is_none());
    assert_eq!(items[1].exec_key, "run_b");
    assert_eq!(items[1].state, "unknown");
    assert!(items[1].outcome.is_none());
    assert_eq!(
        items[1].reason.as_deref(),
        Some("worker storage error: unreadable file")
    );
    assert!(matches!(
        &order1[1],
        Frame::Finished { exec_key, outcome } if exec_key == "run_a" && outcome == &cancelled
    ));
    // Protocol v1 wire round-trip stays unchanged (no new variants or fields).
    for frame in &order1 {
        let wire = serde_json::to_string(frame).expect("encode v1 frame");
        let decoded: Frame = serde_json::from_str(&wire).expect("decode v1 frame");
        assert_eq!(
            serde_json::to_value(decoded).expect("decoded value"),
            serde_json::to_value(frame).expect("original value")
        );
    }

    // Order 2: SyncState reports finished, then trailing updates SyncState reports unknown.
    let finished_a = SyncItem {
        worker_task_id: Some("tsk_a".into()),
        outcome: Some(cancelled.clone()),
        ..SyncItem::new("run_a", "finished")
    };
    let order2 = prefer_final_outcomes(vec![
        Frame::SyncState {
            items: vec![finished_a.clone()],
        },
        Frame::SyncState {
            items: vec![unknown_a.clone()],
        },
    ]);
    assert_eq!(order2.len(), 1);
    let Frame::SyncState { items } = &order2[0] else {
        panic!("expected primary SyncState");
    };
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].exec_key, "run_a");
    assert_eq!(items[0].state, "finished");
    assert_eq!(items[0].outcome, Some(cancelled.clone()));

    // Single SyncState with both orders preserves execution_observation and worker_task_id.
    let obs = crate::protocol::ExecutionObservation {
        session: format!("worker-1:{}", "a".repeat(32)),
        nonce: "n".repeat(32),
    };
    let observed_finished = SyncItem {
        worker_task_id: Some("tsk_a".into()),
        outcome: Some(cancelled.clone()),
        execution_observation: Some(obs.clone()),
        ..SyncItem::new("run_a", "finished")
    };
    for items_in in [
        vec![unknown_a.clone(), observed_finished.clone()],
        vec![observed_finished, unknown_a.clone()],
    ] {
        let single = prefer_final_outcomes(vec![Frame::SyncState { items: items_in }]);
        assert_eq!(single.len(), 1);
        let Frame::SyncState { items } = &single[0] else {
            panic!("expected SyncState");
        };
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].state, "finished");
        assert_eq!(items[0].outcome, Some(cancelled.clone()));
        assert_eq!(items[0].worker_task_id.as_deref(), Some("tsk_a"));
        assert_eq!(items[0].execution_observation, Some(obs.clone()));
    }

    // Unknown alone remains unknown (genuine uncertainty fails closed).
    let alone = prefer_final_outcomes(vec![Frame::SyncState {
        items: vec![unknown_a.clone()],
    }]);
    assert_eq!(alone.len(), 1);
    let Frame::SyncState { items } = &alone[0] else {
        panic!("expected SyncState");
    };
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].state, "unknown");
    assert!(items[0].outcome.is_none());
    assert_eq!(
        items[0].reason.as_deref(),
        Some("worker storage error: unreadable file")
    );

    // Cancellation versus failure stay distinct per execution key.
    let distinct = prefer_final_outcomes(vec![
        Frame::SyncState {
            items: vec![unknown_a, unknown_b],
        },
        Frame::Finished {
            exec_key: "run_a".into(),
            outcome: cancelled.clone(),
        },
        Frame::Finished {
            exec_key: "run_b".into(),
            outcome: failed.clone(),
        },
    ]);
    let Frame::SyncState { items } = &distinct[0] else {
        panic!("expected SyncState");
    };
    assert_eq!(items[0].outcome, Some(cancelled));
    assert_eq!(items[1].outcome, Some(failed));
}

#[tokio::test]
async fn sync_for_cancelled_failed_and_unreadable_mirrors_preserves_each_outcome() {
    let listener = TestListener::start().await;
    for key in ["k_cancel", "k_fail", "k_unreadable"] {
        listener
            .worker
            .handle("sender", "controller", submit(key, &listener.agent))
            .await
            .expect("submit mirror");
    }
    let mut cancelled_task = mirror(&listener.worker, "k_cancel").await;
    cancelled_task.status = TaskStatus::Cancelled;
    cancelled_task.feedback =
        Some("Worker execution collector lost; outcome unknown".into());
    listener
        .worker
        .ctx
        .engine
        .tasks
        .save(&cancelled_task)
        .await
        .expect("save cancelled mirror");

    let (_, mut failed_run) = terminal(&listener.worker, "k_fail", TaskStatus::Failed).await;
    failed_run.status = RunStatus::Failed;
    failed_run.error = Some("synthetic failure".into());
    listener
        .worker
        .ctx
        .engine
        .runs
        .save(&failed_run)
        .await
        .expect("save failed run");

    let unreadable_task = mirror(&listener.worker, "k_unreadable").await;
    let unreadable_path = listener
        .worker
        .ctx
        .engine
        .paths
        .task_path(&unreadable_task.id)
        .expect("task path");
    tokio::fs::write(&unreadable_path, b"{corrupt: [yaml")
        .await
        .expect("corrupt unreadable mirror");

    let mut read = listener.hello("sender").await;
    write_frame(
        read.get_mut(),
        &Frame::Sync {
            active: vec![
                "k_cancel".into(),
                "k_fail".into(),
                "k_unreadable".into(),
            ],
        },
    )
    .await
    .expect("write sync");
    write_frame(read.get_mut(), &Frame::Ping)
        .await
        .expect("write sync fence ping");

    let mut sync_items = BTreeMap::new();
    let mut finished_frames = BTreeMap::new();
    loop {
        match socket_data(&mut read).await {
            Some(Frame::SyncState { items }) => {
                for item in items {
                    sync_items.insert(item.exec_key.clone(), (item.state, item.outcome, item.reason));
                }
            }
            Some(Frame::Finished { exec_key, outcome }) => {
                finished_frames.insert(exec_key, outcome);
            }
            Some(Frame::Pong) => break,
            other => panic!("unexpected frame: {other:?}"),
        }
    }

    assert!(matches!(
        sync_items.get("k_cancel"),
        Some((state, Some(RemoteOutcome::Cancelled { reason }), None))
            if state == "finished" && reason == "Worker execution collector lost; outcome unknown"
    ));
    assert!(matches!(
        finished_frames.get("k_cancel"),
        Some(RemoteOutcome::Cancelled { reason })
            if reason == "Worker execution collector lost; outcome unknown"
    ));
    assert!(matches!(
        sync_items.get("k_fail"),
        Some((state, Some(RemoteOutcome::Failed { error, .. }), None))
            if state == "finished" && error == "synthetic failure"
    ));
    assert!(matches!(
        finished_frames.get("k_fail"),
        Some(RemoteOutcome::Failed { error, .. }) if error == "synthetic failure"
    ));
    assert!(matches!(
        sync_items.get("k_unreadable"),
        Some((state, None, Some(_))) if state == "unknown"
    ));
    assert!(!finished_frames.contains_key("k_unreadable"));
}

#[test]
fn prefer_final_outcomes_never_promotes_an_outcome_past_the_frame_limit() {
    let outcome = |len: usize| RemoteOutcome::Failed {
        error: "x".repeat(len),
        error_kind: None,
    };
    let unknown = SyncItem {
        worker_task_id: Some("tsk_a".into()),
        ..SyncItem::new("run_a", "unknown").with_reason("worker storage error: unreadable file")
    };
    let promoted = Frame::SyncState {
        items: vec![SyncItem {
            worker_task_id: Some("tsk_a".into()),
            outcome: Some(outcome(0)),
            ..SyncItem::new("run_a", "finished")
        }],
    };
    let room = crate::codec::MAX_FRAME_BYTES
        - serde_json::to_vec(&promoted)
            .expect("encode promoted frame")
            .len();

    for (len, promotes) in [(room, true), (room + 1, false)] {
        let finished = Frame::Finished {
            exec_key: "run_a".into(),
            outcome: outcome(len),
        };
        assert!(crate::codec::fits(&finished), "standalone frame fits");
        let replies = prefer_final_outcomes(vec![
            Frame::SyncState {
                items: vec![unknown.clone()],
            },
            finished,
        ]);
        assert_eq!(replies.len(), 2);
        // The sync marker stays even when it has nothing left to say.
        let Frame::SyncState { items } = &replies[0] else {
            panic!("expected SyncState");
        };
        assert_eq!(items.len(), usize::from(promotes));
        assert!(items.iter().all(|item| item.state == "finished"));
        assert!(replies.iter().all(crate::codec::fits));
        assert!(matches!(
            &replies[1],
            Frame::Finished { outcome: kept, .. } if kept == &outcome(len)
        ));
    }
}
