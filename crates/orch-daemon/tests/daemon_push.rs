#![cfg(feature = "testing")]
//! Subscriptions and push, observed on the wire (T3; spec R16, ruling 14.1,
//! 14.2, brief D2/D3/D5).
//!
//! These vectors speak raw NDJSON to the in-process daemon over its real Unix
//! socket, the way a hostile or future client would, and know nothing of the
//! hub's internals. Every wait is a hang guard ([`GUARD`]) that only fires
//! when the daemon never answers; nothing paces itself with a sleep. "No event
//! arrives" is proved without waiting: a *marker* write that matches the
//! subscription is made last, and the first event read must be the marker.
//!
//! Contract used (frozen API SHA 9214424f, rulings 14.1/14.2):
//!
//! * `subscribe` replies `{subscription, instance, seq: 0}` with the baseline
//!   in the terminal frame's `commit_seq`; the first event has `seq` 1.
//! * An event carries the store, the entity id (absent = store-wide change),
//!   the kind and the commit ordinal of the write that caused it. A matching
//!   event is delivered after its write is published, never before the ack.
//! * Filters are typed ids: `ids` (the entity itself), `goal_id` and
//!   `agent_id` (tasks that belong to the goal / are assigned to the agent,
//!   on **either side** of a change: a task reassigned away from agent A or
//!   deleted still invalidates the subscriber that held it).
//! * Caps: 8 subscriptions per session (the 9th is `overloaded`,
//!   `not_executed`), 256 queued events per subscription, 4 MiB queued output
//!   per session. Overflow becomes an explicit `resync` (or the session is
//!   closed); events are never silently dropped and the daemon never waits on
//!   a slow reader.

use orch_core::process::{
    ExitNotifier, ExitOutcome, ExitSignal, ProcessManager, Signal, SpawnOptions, SpawnedChild,
};
use orch_daemon::testing::DaemonHarness;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::future::Future;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, ReadHalf, WriteHalf};
use tokio::net::UnixStream;
use tokio::sync::oneshot;

#[macro_use]
mod support;
use support::TestClock;

/// Upper bound for any single wait. A hang guard, never a pacing delay.
const GUARD: Duration = Duration::from_secs(10);
/// Upper bound for an event that must already be on its way. Shorter than
/// [`GUARD`] so a daemon that never pushes fails fast with a clear message.
const EVENT_GUARD: Duration = Duration::from_secs(4);

// ---------------------------------------------------------------------------
// A raw session that keeps the `ev` frames it sees while waiting for replies
// ---------------------------------------------------------------------------

struct Wire {
    reader: BufReader<ReadHalf<UnixStream>>,
    writer: WriteHalf<UnixStream>,
    /// `ev` frames that arrived while a reply was awaited, oldest first.
    events: VecDeque<Value>,
    /// The daemon instance from this session's welcome.
    instance: String,
    next_id: u64,
}

/// What a `subscribe` returned.
#[derive(Debug, Clone)]
struct Sub {
    id: u64,
    ack_instance: String,
    ack_seq: u64,
    /// The terminal frame's `commit_seq`: the baseline.
    baseline: u64,
}

impl Wire {
    async fn open(daemon: &DaemonHarness, kind: &str) -> Wire {
        let socket = daemon.socket().expect("harness bound to a socket");
        let stream = UnixStream::connect(socket).await.expect("connect");
        let (read, writer) = tokio::io::split(stream);
        let mut wire = Wire {
            reader: BufReader::new(read),
            writer,
            events: VecDeque::new(),
            instance: String::new(),
            next_id: 0,
        };
        wire.send(&support::session_hello(
            daemon.project_root(),
            kind,
            "normal",
        ))
        .await;
        let welcome = wire.read_frame().await.expect("a welcome");
        assert_eq!(welcome["welcome"]["compatible"], true, "{welcome}");
        wire.instance = welcome["welcome"]["instance"]
            .as_str()
            .expect("welcome.instance")
            .to_owned();
        wire
    }

    async fn send(&mut self, value: &Value) {
        self.writer.write_all(&support::line(value)).await.unwrap();
        self.writer.flush().await.unwrap();
    }

    /// The next frame; `None` once the daemon closed the connection.
    async fn read_frame(&mut self) -> Option<Value> {
        let mut text = String::new();
        let read = tokio::time::timeout(GUARD, self.reader.read_line(&mut text))
            .await
            .expect("timed out waiting for the daemon");
        match read {
            Ok(0) | Err(_) => None,
            Ok(_) => Some(serde_json::from_str(text.trim_end()).expect("a JSON frame")),
        }
    }

    /// Send a request and return its terminal frame. `ev` frames that arrive
    /// first are kept for [`Wire::event`].
    async fn call(&mut self, op: &str, args: Value) -> Value {
        self.next_id += 1;
        let id = self.next_id;
        self.send(&json!({"id": id, "req": {"op": op, "args": args}}))
            .await;
        loop {
            let frame = self
                .read_frame()
                .await
                .expect("connection closed before the reply");
            if frame.get("ev").is_some() {
                self.events.push_back(frame["ev"].clone());
            } else if frame["id"] == id && (frame.get("ok").is_some() || frame.get("err").is_some())
            {
                return frame;
            }
        }
    }

    async fn subscribe(&mut self, args: Value) -> Sub {
        let reply = self.call("subscribe", args).await;
        let ack = support::ok(&reply);
        Sub {
            id: ack["subscription"].as_u64().expect("subscription id"),
            ack_instance: ack["instance"].as_str().expect("ack.instance").to_owned(),
            ack_seq: ack["seq"].as_u64().expect("ack.seq"),
            baseline: reply["commit_seq"].as_u64().expect("ok.commit_seq"),
        }
    }

    /// The next pushed event of any subscription (kept or freshly read).
    async fn event(&mut self) -> Value {
        tokio::time::timeout(EVENT_GUARD, self.event_without_deadline())
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "no event was pushed within {EVENT_GUARD:?}: the subscription never delivered"
                )
            })
    }

    /// The caller owns the deadline and must abandon the wire if it expires:
    /// cancelling `read_line` and retrying can discard a partial NDJSON frame.
    async fn event_without_deadline(&mut self) -> Value {
        if let Some(event) = self.events.pop_front() {
            return event;
        }
        let mut text = String::new();
        let read = self.reader.read_line(&mut text).await;
        assert!(
            matches!(read, Ok(n) if n > 0),
            "the daemon closed the connection while an event was expected"
        );
        let frame: Value = serde_json::from_str(text.trim_end()).expect("a JSON frame");
        frame
            .get("ev")
            .cloned()
            .unwrap_or_else(|| panic!("expected an ev frame, got {frame}"))
    }

    async fn ok(&mut self, op: &str, args: Value) -> Value {
        let reply = self.call(op, args).await;
        support::ok(&reply).clone()
    }

    /// `commit_seq` of the reply to a mutation.
    async fn commit(&mut self, op: &str, args: Value) -> (Value, u64) {
        let reply = self.call(op, args).await;
        let commit_seq = reply["commit_seq"].as_u64().expect("commit_seq");
        (support::ok(&reply).clone(), commit_seq)
    }
}

fn change(event: &Value) -> (&str, Option<&str>, &str) {
    (
        event["store"].as_str().expect("event.store"),
        event["id"].as_str(),
        event["kind"].as_str().expect("event.kind"),
    )
}

async fn harness() -> DaemonHarness {
    DaemonHarness::builder()
        .on_socket()
        .maintenance_timer(false)
        .start()
        .await
        .unwrap()
}

async fn create_task(wire: &mut Wire, title: &str, extra: Value) -> String {
    let mut args = json!({ "title": title });
    for (key, value) in extra.as_object().cloned().unwrap_or_default() {
        args[key] = value;
    }
    wire.ok("task.create", args).await["id"]
        .as_str()
        .unwrap()
        .to_owned()
}

async fn create_agent(wire: &mut Wire, name: &str) -> String {
    wire.ok(
        "agent.create",
        json!({"name": name, "adapter": "shell", "command": "exit 0",
               "workspace_mode": "shared"}),
    )
    .await["agent"]["id"]
        .as_str()
        .unwrap()
        .to_owned()
}

async fn ordinary_through_marker(observer: &mut Wire, writer: &mut Wire, key: &str) {
    let (_, ordinal) = writer
        .commit("context.set", json!({"key": key, "value": "later"}))
        .await;
    loop {
        let event = observer.event().await;
        assert!(
            event.get("resync").is_none(),
            "healthy no-write phase resynchronized: {event}"
        );
        if event["store"] == "context" && event["id"] == key {
            assert_eq!(event["commit_seq"], ordinal);
            break;
        }
    }
}

fn completed_ticks(
    daemon: &DaemonHarness,
) -> (
    orch_engine::events::Unsubscribe,
    tokio::sync::mpsc::UnboundedReceiver<()>,
) {
    let (send, recv) = tokio::sync::mpsc::unbounded_channel();
    let listener = daemon.engine().events.on_any(move |event| {
        if matches!(
            event,
            orch_domain::OrchestratorEvent::OrchestratorTick { .. }
        ) {
            let _ = send.send(());
        }
    });
    (listener, recv)
}

async fn await_tick(ticks: &mut tokio::sync::mpsc::UnboundedReceiver<()>) {
    tokio::time::timeout(GUARD, ticks.recv())
        .await
        .expect("commit must wake a full tick")
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn occupied_agent_with_two_queued_tasks_keeps_the_subscription_observed() {
    let chatty = Arc::new(Chatty::default());
    let daemon = DaemonHarness::builder()
        .on_socket()
        .maintenance_timer(false)
        .processes(chatty.clone())
        .start()
        .await
        .unwrap();
    let mut control = Wire::open(&daemon, "cli").await;
    let agent = create_agent(&mut control, "held").await;
    for title in ["held open", "queued one", "queued two"] {
        create_task(&mut control, title, json!({"assignee": agent})).await;
    }
    let mut observer = Wire::open(&daemon, "mcp").await;
    observer
        .subscribe(json!({"stores": ["tasks", "state", "context"]}))
        .await;
    let (_listener, mut ticks) = completed_ticks(&daemon);
    control.ok("dispatch.set", json!({"dispatch": "on"})).await;
    await_tick(&mut ticks).await;
    control.ok("dispatch.set", json!({"dispatch": "off"})).await;
    assert_eq!(
        chatty.spawned.lock().unwrap().len(),
        1,
        "one held child, two blocked candidates"
    );
    ordinary_through_marker(&mut observer, &mut control, "after-occupied-tick").await;
    daemon.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removed_assignee_keeps_observing_after_client_and_peer_wake_ticks() {
    use orch_engine::container::commit::{CommitSource, CommitStore};
    let daemon = harness().await;
    let mut control = Wire::open(&daemon, "cli").await;
    let agent = create_agent(&mut control, "removed").await;
    create_task(
        &mut control,
        "dangling assignee",
        json!({"assignee": agent}),
    )
    .await;
    control.ok("agent.remove", json!({"id": agent})).await;
    control
        .ok(
            "config.set",
            json!({"key": "scheduling.poll_interval_ms", "value": "60000"}),
        )
        .await;
    let mut observer = Wire::open(&daemon, "mcp").await;
    observer
        .subscribe(json!({"stores": ["tasks", "state", "context", "remote"]}))
        .await;
    let (_listener, mut ticks) = completed_ticks(&daemon);
    control.ok("dispatch.set", json!({"dispatch": "on"})).await;
    await_tick(&mut ticks).await;
    ordinary_through_marker(&mut observer, &mut control, "after-client-wake").await;
    // Consume the marker's follow-up wake before isolating the Peer source.
    await_tick(&mut ticks).await;
    let boundary = daemon.engine().operation_boundary();
    boundary
        .run_from(CommitSource::Peer, false, async {
            boundary.note_store(CommitStore::Remote);
        })
        .await;
    await_tick(&mut ticks).await;
    control.ok("dispatch.set", json!({"dispatch": "off"})).await;
    ordinary_through_marker(&mut observer, &mut control, "after-peer-wake").await;
    daemon.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clean_stop_sends_no_uncertain_resync() {
    let daemon = harness().await;
    let mut observer = Wire::open(&daemon, "mcp").await;
    observer.subscribe(json!({"stores": ["state"]})).await;
    let stop = tokio::spawn(daemon.shutdown());
    while let Some(frame) = observer.read_frame().await {
        if let Some(event) = frame.get("ev") {
            assert!(
                event.get("resync").is_none(),
                "clean stop must not announce uncertainty: {event}"
            );
        }
    }
    stop.await.unwrap().unwrap();
}

// ---------------------------------------------------------------------------
// The headline: snapshot ordering, cursor, gap and resync
// ---------------------------------------------------------------------------

/// The spec target (R16). One subscriber walks the whole contract:
/// ack-before-event with cursor origin 0; a baseline taken under the
/// coordinator (so a write committed before the subscribe is *not* pushed and
/// the first push is the first write after it); per-subscription sequence
/// numbers 1, 2, 3 for create/update/delete; the commit ordinal of each push
/// equal to the writer's reply; and, for a reader that stops reading while
/// writers keep going, an explicit end of the stream (resync or close) rather
/// than a silent hole.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscribe_snapshot_gap_resync() {
    let daemon = harness().await;
    let mut writer = Wire::open(&daemon, "cli").await;
    let mut observer = Wire::open(&daemon, "tui").await;

    let before = create_task(&mut writer, "before the subscription", json!({})).await;
    let sub = observer.subscribe(json!({"stores": ["tasks"]})).await;

    // Ack: cursor origin zero, this daemon's instance, a real baseline.
    assert_eq!(sub.ack_seq, 0, "ack.seq is the cursor origin (ruling 14.1)");
    assert_eq!(sub.ack_instance, observer.instance, "ack.instance");
    assert!(sub.baseline >= 1, "baseline {sub:?}");

    // create -> update -> delete: seq 1, 2, 3 and the writer's commit ordinals.
    let (task, created_at) = writer
        .commit("task.create", json!({"title": "after the subscription"}))
        .await;
    let id = task["id"].as_str().unwrap().to_owned();
    let (_, updated_at) = writer
        .commit("task.update_fields", json!({"id": id, "title": "renamed"}))
        .await;
    let (_, deleted_at) = writer.commit("task.delete", json!({"id": id})).await;

    for (seq, kind, commit_seq) in [
        (1, "created", created_at),
        (2, "updated", updated_at),
        (3, "deleted", deleted_at),
    ] {
        let event = observer.event().await;
        assert_eq!(event["subscription"], sub.id, "{event}");
        assert_eq!(event["instance"], observer.instance, "{event}");
        assert_eq!(event["seq"], seq, "{event}");
        assert_eq!(
            change(&event),
            ("tasks", Some(id.as_str()), kind),
            "{event}"
        );
        assert_eq!(event["commit_seq"], commit_seq, "{event}");
        assert!(commit_seq > sub.baseline, "event not after the baseline");
        assert!(
            event.get("id").is_some() && event.get("bus").is_none(),
            "a change event carries identity only: {event}"
        );
    }
    // The write committed before the subscribe was never pushed: it is in the
    // view the client reads after the ack, not in the stream.
    let listed = observer.ok("task.list", json!({})).await;
    assert!(
        listed
            .as_array()
            .unwrap()
            .iter()
            .any(|task| task["id"] == before.as_str()),
        "{listed}"
    );

    // Gap/resync: stop reading, keep writing. The daemon must neither block
    // the writers nor drop events silently: whatever the stalled reader
    // finally drains is contiguous from seq 4 and ends in a resync marker or
    // a close, never in a hole.
    let mut stalled = Wire::open(&daemon, "tui").await;
    let stalled_sub = stalled.subscribe(json!({"stores": ["context"]})).await;
    let produced = fill_until_stall_overflows(&mut writer).await;
    let frames = stalled.drain_until_end(produced).await;
    assert_stream_is_contiguous_then_ends(&frames, stalled_sub.id, produced);
    daemon.shutdown().await.unwrap();
}

/// Write small `context.set` commits until the stalled subscriber must have
/// overflowed its queue plus every transport buffer in between (bounded:
/// 20 000 events is far beyond 256 queued events + a few hundred KiB of
/// socket buffer, and each event is ~150 bytes). Returns the number written.
async fn fill_until_stall_overflows(writer: &mut Wire) -> usize {
    const WRITES: usize = 6_000;
    for n in 0..WRITES {
        writer
            .ok(
                "context.set",
                json!({"key": format!("k{}", n % 50), "value": format!("v{n}")}),
            )
            .await;
    }
    WRITES
}

impl Wire {
    /// Read everything the daemon sends a reader that did not read for a
    /// while: stop at a resync marker (further frames, if any, are drained
    /// too) or at the close.
    async fn drain_until_end(&mut self, produced: usize) -> Vec<Value> {
        let mut out: Vec<Value> = self.events.drain(..).collect();
        while let Some(frame) = self.read_frame().await {
            let event = frame.get("ev").cloned().unwrap_or(frame);
            let is_resync = event.get("resync").is_some();
            out.push(event);
            if is_resync || out.len() >= produced {
                break;
            }
        }
        out
    }
}

/// Seq numbers are 1, 2, 3, … without a hole; the stream ends with exactly
/// one `lagged` resync marker (whose own seq continues the numbering) or with
/// the close of the connection; and the daemon did not buffer everything.
fn assert_stream_is_contiguous_then_ends(frames: &[Value], subscription: u64, produced: usize) {
    let mut expected = 1;
    let mut ended_by_resync = false;
    for frame in frames {
        if frame.get("resync").is_some() {
            assert_eq!(frame["subscription"], subscription, "{frame}");
            assert_eq!(frame["resync"]["reason"], "lagged", "{frame}");
            assert!(frame["seq"].as_u64().unwrap() >= expected, "{frame}");
            ended_by_resync = true;
            continue;
        }
        assert!(!ended_by_resync, "an event follows the resync: {frame}");
        assert_eq!(frame["seq"], expected, "silent hole before {frame}");
        expected += 1;
    }
    let delivered = expected - 1;
    // D5 permits replacing obsolete pending events with resync, or closing.
    // 256 bounds pending events; it is not a minimum delivered after lag.
    assert!(
        ended_by_resync || (delivered as usize) < produced,
        "{produced} events produced, {delivered} delivered, no resync marker: \
         the daemon either buffered without bound or lost events silently"
    );
}

/// The ack is the first frame of a subscription even when a writer is
/// committing concurrently, and no pushed event is at or below the baseline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ack_precedes_every_event_and_nothing_at_or_below_the_baseline_is_pushed() {
    let daemon = harness().await;
    let mut writer = Wire::open(&daemon, "cli").await;
    let mut observer = Wire::open(&daemon, "tui").await;
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flood = {
        let stop = Arc::clone(&stop);
        let mut flooder = Wire::open(&daemon, "cli").await;
        tokio::spawn(async move {
            let mut n = 0u64;
            while !stop.load(Ordering::SeqCst) {
                flooder
                    .ok(
                        "context.set",
                        json!({"key": "race", "value": format!("{n}")}),
                    )
                    .await;
                n += 1;
            }
            n
        })
    };
    // Subscribe in the middle of the flood; read the ack by hand so the very
    // next frame decides the ordering.
    observer.next_id += 1;
    let ack_id = observer.next_id;
    observer
        .send(&json!({"id": ack_id, "req": {"op": "subscribe",
                      "args": {"stores": ["context"]}}}))
        .await;
    let first = observer.read_frame().await.expect("first frame");
    assert_eq!(
        first["id"], ack_id,
        "the ack must precede every event: {first}"
    );
    let baseline = first["commit_seq"].as_u64().expect("baseline");
    assert_eq!(first["ok"]["seq"], 0, "{first}");

    let marker = writer
        .commit("context.set", json!({"key": "marker", "value": "m"}))
        .await
        .1;
    let mut last_seq = 0;
    let mut last_commit = baseline;
    loop {
        let event = observer.event().await;
        let seq = event["seq"].as_u64().unwrap();
        let commit = event["commit_seq"].as_u64().unwrap();
        assert_eq!(seq, last_seq + 1, "{event}");
        assert!(commit > baseline, "event at or below baseline: {event}");
        assert!(commit >= last_commit, "commit ordinals went backwards");
        (last_seq, last_commit) = (seq, commit);
        if commit >= marker {
            break;
        }
    }
    stop.store(true, Ordering::SeqCst);
    flood.await.unwrap();
    daemon.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------
// Caps
// ---------------------------------------------------------------------------

/// 8 subscriptions per session, the 9th is refused as `overloaded` and
/// `not_executed`; an unsubscribe frees exactly one slot; unsubscribing twice
/// (or an id never issued) is idempotent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn eight_subscriptions_per_session_the_ninth_is_overloaded_and_unsubscribe_frees_a_slot() {
    let daemon = harness().await;
    let mut wire = Wire::open(&daemon, "tui").await;
    let mut subs = Vec::new();
    for _ in 0..8 {
        subs.push(wire.subscribe(json!({"stores": ["tasks"]})).await);
    }
    let ids: std::collections::BTreeSet<u64> = subs.iter().map(|sub| sub.id).collect();
    assert_eq!(ids.len(), 8, "subscription ids are distinct");

    let ninth = wire.call("subscribe", json!({"stores": ["tasks"]})).await;
    assert_eq!(support::err_code(&ninth), "overloaded", "{ninth}");
    assert_eq!(ninth["err"]["execution"], "not_executed", "{ninth}");

    // Another session has its own budget.
    let mut other = Wire::open(&daemon, "tui").await;
    other.subscribe(json!({"stores": ["tasks"]})).await;

    let freed = wire
        .call("unsubscribe", json!({"subscription": subs[3].id}))
        .await;
    assert_eq!(support::ok(&freed), &Value::Null, "{freed}");
    let again = wire
        .call("unsubscribe", json!({"subscription": subs[3].id}))
        .await;
    assert_eq!(support::ok(&again), &Value::Null, "idempotent: {again}");
    let never = wire
        .call("unsubscribe", json!({"subscription": 999_999}))
        .await;
    assert_eq!(support::ok(&never), &Value::Null, "{never}");

    let replacement = wire.subscribe(json!({"stores": ["tasks"]})).await;
    assert!(!ids.contains(&replacement.id), "ids are never reused");
    let tenth = wire.call("subscribe", json!({"stores": ["tasks"]})).await;
    assert_eq!(support::err_code(&tenth), "overloaded", "{tenth}");
    daemon.shutdown().await.unwrap();
}

/// Publish exactly 256 context changes together, then drain immediately.
/// Durable preparation happens before publication, so a socket write deadline
/// cannot turn this count-cap boundary check into a slow-reader timeout test.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reader_that_falls_exactly_256_events_behind_loses_nothing() {
    let daemon = harness().await;
    let mut writer = Wire::open(&daemon, "cli").await;
    let mut observer = Wire::open(&daemon, "tui").await;
    let sub = observer.subscribe(json!({"stores": ["context"]})).await;
    let engine = daemon.engine();
    let last = engine
        .operation_boundary()
        .run(false, async {
            for n in 0..256 {
                engine
                    .context
                    .set(&format!("k{n}"), "v", None)
                    .await
                    .unwrap();
            }
        })
        .await
        .commit_seq;
    for expected in 1..=256 {
        let event = observer.event().await;
        assert!(
            event.get("resync").is_none(),
            "resync at {expected}: {event}"
        );
        assert_eq!(event["subscription"], sub.id);
        assert_eq!(event["seq"], expected, "{event}");
        assert_eq!(event["commit_seq"], last, "{event}");
        assert_eq!(
            change(&event),
            (
                "context",
                Some(format!("k{}", expected - 1).as_str()),
                "created"
            ),
            "{event}"
        );
    }
    let marker = writer
        .commit("context.set", json!({"key": "marker", "value": "m"}))
        .await
        .1;
    assert!(marker > last);
    let event = observer.event().await;
    assert_eq!(event["seq"], 257, "{event}");
    assert_eq!(event["commit_seq"], marker, "{event}");
    daemon.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------
// Overflow by bytes (before the count cap) and the responsive control lane
// ---------------------------------------------------------------------------

/// A fake agent process manager: every launch prints `lines` lines of `width`
/// bytes and then waits for the test to let it exit.
#[derive(Default)]
struct Chatty {
    lines: usize,
    width: usize,
    notifiers: Mutex<Vec<ExitNotifier>>,
    pids: AtomicU32,
    spawned: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl ProcessManager for Chatty {
    fn is_alive(&self, _: u32) -> bool {
        false
    }
    fn kill(&self, _: u32, _: Signal) {
        // Each vector owns one fake child. A stop must also wake its reaper;
        // an unresolved ExitSignal would deliberately retain the collector.
        for notifier in self.notifiers.lock().unwrap().iter() {
            notifier.notify(ExitOutcome {
                code: None,
                signal: Some(15),
            });
        }
    }
    async fn kill_with_grace(&self, pid: u32, _: Duration) {
        self.kill(pid, Signal::Term);
    }
    fn spawn(
        &self,
        _command: &str,
        _args: &[String],
        opts: SpawnOptions,
    ) -> orch_core::Result<SpawnedChild> {
        let mut out = Vec::new();
        for _ in 0..self.lines {
            out.extend(std::iter::repeat_n(b'x', self.width));
            out.push(b'\n');
        }
        self.spawned
            .lock()
            .unwrap()
            .push(opts.env.get("ORCH_TASK_ID").cloned().unwrap_or_default());
        let (notifier, exit) = ExitSignal::channel();
        self.notifiers.lock().unwrap().push(notifier);
        Ok(SpawnedChild {
            pid: 40_000 + self.pids.fetch_add(1, Ordering::SeqCst),
            stdout: Some(Box::new(std::io::Cursor::new(out))),
            stderr: None,
            stdin: None,
            exit,
        })
    }
}

/// Large pushed events fill the 4 MiB output budget long before 256 of them
/// are queued. The stalled subscriber's budget must be enforced in bytes, the
/// stream must still end explicitly, and a *separate* responsive session on
/// the same daemon (status, a write, a tick) must never wait for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn big_events_overflow_the_byte_budget_before_the_count_cap_and_control_stays_responsive() {
    // Collector output is truncated to 4096 payload units (ruling 28).
    // Exercise D5's encoded bus byte budget with actual large bus events.
    let chatty = Arc::new(Chatty::default());
    let daemon = DaemonHarness::builder()
        .on_socket()
        .maintenance_timer(false)
        .processes(chatty.clone() as Arc<dyn ProcessManager>)
        .start()
        .await
        .unwrap();
    let mut control = Wire::open(&daemon, "cli").await;
    let agent = create_agent(&mut control, "chatty").await;
    let task = create_task(&mut control, "talkative", json!({"assignee": agent})).await;

    let mut stalled = Wire::open(&daemon, "tui").await;
    let sub = stalled
        .subscribe(json!({"stores": ["tasks"], "bus": true}))
        .await;
    // A healthy reader of the same stream must be unaffected by the stall.
    let mut healthy = Wire::open(&daemon, "tui").await;
    let healthy_sub = healthy.subscribe(json!({"stores": ["tasks"]})).await;

    let tick = control.ok("dispatch.tick", json!({})).await;
    assert_eq!(tick["launched"], json!([task]), "{tick}");

    let engine = daemon.engine();
    engine
        .operation_boundary()
        .run(false, async {
            for _ in 0..24 {
                engine
                    .events
                    .emit(orch_domain::OrchestratorEvent::AgentOutput {
                        run_id: "run_byte_budget".into(),
                        agent_id: agent.clone(),
                        data: "x".repeat(512 * 1024),
                    });
            }
        })
        .await;

    // The control lane answers while a subscriber is stalled on megabytes.
    let status = control.ok("daemon.status", json!({})).await;
    assert!(status["dispatch"].is_object(), "{status}");
    let other = create_task(&mut control, "written during the stall", json!({})).await;
    let event = healthy.event().await;
    assert_eq!(event["subscription"], healthy_sub.id, "{event}");
    // The launch itself changed the task first (queued -> running), then the
    // write made during the stall; the healthy reader sees both, in order.
    assert_eq!(change(&event).0, "tasks", "{event}");
    assert_eq!(event["id"], task.as_str(), "{event}");
    let mut seen_other = false;
    while !seen_other {
        let next = healthy.event().await;
        seen_other = next["id"] == other.as_str();
    }

    let mut bytes = 0usize;
    let mut events = 0usize;
    let mut resync = false;
    let mut big_events = 0;
    let mut closed = false;
    loop {
        let Some(frame) = stalled.read_frame().await else {
            closed = true;
            break;
        };
        let ev = frame.get("ev").cloned().unwrap_or(frame);
        bytes += ev.to_string().len();
        assert_eq!(ev["subscription"], sub.id, "{ev}");
        if ev.get("resync").is_some() {
            assert_eq!(ev["resync"]["reason"], "lagged", "{ev}");
            resync = true;
            break;
        }
        events += 1;
        big_events += usize::from(ev.get("bus").is_some());
        if big_events >= 24 || events >= 256 {
            break;
        }
    }
    let produced = 24 * 512 * 1024;
    assert!(
        resync || closed,
        "all large events delivered without byte-budget recovery"
    );
    assert!(
        resync || bytes < produced,
        "{bytes} of {produced} bytes delivered with no resync marker: bytes are not bounded"
    );
    assert!(
        events < 256,
        "the byte budget must trip before the 256-event count cap, saw {events} events"
    );
    daemon.shutdown().await.unwrap();
}

// Local #474 timeouts saw delivery and write acknowledgments at the same
// counts (987/1,200 and 415/1,200). The paused-clock control below shows how
// slow production alone can outlast a reader deadline armed at startup.
// The daemon's queue cap is separate from bytes already buffered on the wire.
const HEALTHY_DELIVERY_GUARD: Duration = Duration::from_secs(180);
const PRODUCTION_AND_DRAIN_GUARD: Duration = Duration::from_secs(300);

async fn produce_and_drain(
    healthy: &mut Wire,
    sub: &Sub,
    total: u64,
    acknowledged: &AtomicU32,
    produce: impl Future<Output = u64>,
) -> Result<(u64, u64), tokio::time::error::Elapsed> {
    let (done, produced) = oneshot::channel();
    let producer = async move {
        let last = produce.await;
        // Delivery can finish before the last write is acknowledged.
        let _ = done.send(());
        last
    };
    let reader = healthy_delivery(healthy, sub, total, acknowledged, produced);
    // Both futures are owned by this timeout. Expiry drops them together,
    // including a pending send, reply loop, or partial frame read.
    tokio::time::timeout(PRODUCTION_AND_DRAIN_GUARD, async {
        tokio::join!(producer, reader)
    })
    .await
}

async fn healthy_delivery(
    healthy: &mut Wire,
    sub: &Sub,
    total: u64,
    acknowledged: &AtomicU32,
    produced: oneshot::Receiver<()>,
) -> u64 {
    let mut received = 0;
    let mut last = 0;
    // Keep each read alive until a whole line arrives. On timeout the caller
    // fails and drops this wire; it never retries a cancelled partial frame.
    let delivered = async {
        for expected in 1..=total {
            let event = healthy.event_without_deadline().await;
            assert!(
                event.get("resync").is_none(),
                "healthy reader resynced: {event}"
            );
            assert_eq!(event["subscription"], sub.id);
            assert_eq!(event["seq"], expected, "{event}");
            last = event["commit_seq"].as_u64().unwrap();
            received = expected;
        }
    };
    // Start the drain budget once, after the final acknowledgment.
    let budget = async {
        produced
            .await
            .expect("writer dropped the completion signal");
        tokio::time::sleep(HEALTHY_DELIVERY_GUARD).await;
    };
    tokio::select! {
        () = delivered => last,
        () = budget => panic!(
            "healthy delivery timed out {HEALTHY_DELIVERY_GUARD:?} after the last write: \
             received {received}/{total}, next seq {}, last commit {last}, \
             writes acknowledged {} (subscription {})",
            received + 1,
            acknowledged.load(Ordering::SeqCst),
            sub.id,
        ),
    }
}

/// A production signal that has already fired: the budget starts at once.
fn produced_already() -> oneshot::Receiver<()> {
    let (done, produced) = oneshot::channel();
    done.send(()).unwrap();
    produced
}

/// A socket-only fixture: no daemon, filesystem or real-time delays.
fn healthy_wire_pair() -> (Wire, UnixStream, Sub) {
    let (stream, peer) = UnixStream::pair().unwrap();
    let (read, writer) = tokio::io::split(stream);
    let wire = Wire {
        reader: BufReader::new(read),
        writer,
        events: VecDeque::new(),
        instance: String::new(),
        next_id: 0,
    };
    let sub = Sub {
        id: 1,
        ack_instance: String::new(),
        ack_seq: 0,
        baseline: 0,
    };
    (wire, peer, sub)
}

#[tokio::test(start_paused = true)]
async fn healthy_delivery_keeps_a_partial_frame_across_the_old_event_and_stream_deadlines() {
    let (mut wire, mut peer, sub) = healthy_wire_pair();
    let acknowledged = AtomicU32::new(1);
    let delivery = healthy_delivery(&mut wire, &sub, 1, &acknowledged, produced_already());
    let producer = async {
        peer.write_all(b"{\"ev\":{\"subscription\":1,")
            .await
            .unwrap();
        // Cross both the old 4 s event guard and the old 60 s stream cap.
        tokio::time::advance(Duration::from_secs(75)).await;
        peer.write_all(b"\"seq\":1,\"commit_seq\":42}}\n")
            .await
            .unwrap();
    };
    let (last, ()) = tokio::join!(delivery, producer);
    assert_eq!(last, 42);
}

#[tokio::test(start_paused = true)]
async fn healthy_delivery_reports_missing_progress_within_one_total_budget() {
    let (mut wire, _peer, sub) = healthy_wire_pair();
    wire.events
        .push_back(json!({"subscription": 1, "seq": 1, "commit_seq": 42}));
    let start = tokio::time::Instant::now();
    let reader = tokio::spawn(async move {
        healthy_delivery(&mut wire, &sub, 2, &AtomicU32::new(2), produced_already()).await
    });
    let error = reader.await.expect_err("missing delivery must fail");
    assert_eq!(start.elapsed(), HEALTHY_DELIVERY_GUARD);
    let panic = error.into_panic();
    let message = panic.downcast_ref::<String>().expect("timeout diagnostic");
    assert!(
        message.contains("received 1/2, next seq 2, last commit 42, writes acknowledged 2"),
        "{message}"
    );
}

fn healthy_frame(seq: u64) -> Vec<u8> {
    format!(
        "{{\"ev\":{{\"subscription\":1,\"seq\":{seq},\"commit_seq\":{}}}}}\n",
        seq + 10
    )
    .into_bytes()
}

#[tokio::test(start_paused = true)]
async fn healthy_delivery_outlasts_a_slow_producer_that_keeps_making_progress() {
    let (mut wire, mut peer, sub) = healthy_wire_pair();
    let acknowledged = AtomicU32::new(0);
    let producer = async {
        peer.write_all(&healthy_frame(1)).await.unwrap();
        acknowledged.store(1, Ordering::SeqCst);
        tokio::time::advance(HEALTHY_DELIVERY_GUARD + Duration::from_secs(20)).await;
        tokio::task::yield_now().await;
        peer.write_all(&healthy_frame(2)).await.unwrap();
        acknowledged.store(2, Ordering::SeqCst);
        12
    };
    let (written, delivered) = produce_and_drain(&mut wire, &sub, 2, &acknowledged, producer)
        .await
        .unwrap();
    assert_eq!((written, delivered), (12, 12));
}

#[tokio::test(start_paused = true)]
async fn healthy_delivery_fails_one_budget_after_the_last_write_when_the_stream_stops() {
    let (mut wire, _peer, sub) = healthy_wire_pair();
    for seq in 1..=3 {
        wire.events
            .push_back(json!({"subscription": 1, "seq": seq, "commit_seq": seq + 10}));
    }
    let production_time = Duration::from_secs(80);
    let start = tokio::time::Instant::now();
    let reader = tokio::spawn(async move {
        let producer = async {
            tokio::time::advance(production_time).await;
            15
        };
        produce_and_drain(&mut wire, &sub, 5, &AtomicU32::new(5), producer).await
    });
    let error = reader.await.expect_err("a stopped stream must fail");
    assert_eq!(start.elapsed(), production_time + HEALTHY_DELIVERY_GUARD);
    let panic = error.into_panic();
    let message = panic.downcast_ref::<String>().expect("timeout diagnostic");
    assert!(
        message.contains("received 3/5, next seq 4, last commit 13, writes acknowledged 5"),
        "{message}"
    );
}

#[tokio::test(start_paused = true)]
async fn healthy_delivery_cancels_a_stuck_writer_at_the_total_deadline() {
    let (mut wire, _peer, sub) = healthy_wire_pair();
    let (writer_alive, mut writer_dropped) = oneshot::channel::<()>();
    let producer = async move {
        let _writer_alive = writer_alive;
        std::future::pending::<u64>().await
    };
    let start = tokio::time::Instant::now();
    // A separate control watchdog makes a missing fixture deadline fail
    // deterministically instead of hanging the negative control.
    let result = tokio::time::timeout(
        Duration::from_secs(301),
        produce_and_drain(&mut wire, &sub, 1, &AtomicU32::new(0), producer),
    )
    .await
    .expect("fixture did not time out before the 301 s control watchdog");
    let error = result.expect_err("stuck writer must reach the total deadline");
    let elapsed = start.elapsed();
    assert_eq!(elapsed, Duration::from_secs(300));
    assert_eq!(
        writer_dropped.try_recv(),
        Err(oneshot::error::TryRecvError::Closed),
        "the timed-out writer must already have been dropped"
    );
    eprintln!("stuck writer: {error} after {elapsed:?}; writer dropped");
}

/// A subscriber that never reads must not slow a responsive session down, and
/// stopping the daemon with that subscriber still attached completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stalled_subscriber_never_blocks_writers_or_other_subscribers_or_shutdown() {
    let daemon = harness().await;
    let mut writer = Wire::open(&daemon, "cli").await;
    let mut stalled = Wire::open(&daemon, "tui").await;
    stalled.subscribe(json!({"stores": ["context"]})).await;
    let mut healthy = Wire::open(&daemon, "tui").await;
    let sub = healthy.subscribe(json!({"stores": ["context"]})).await;

    // The healthy reader consumes concurrently; only the stalled one is
    // allowed to lag. D5's write deadline also applies below the count cap.
    let acknowledged = AtomicU32::new(0);
    let producer = async {
        let mut last = 0;
        for n in 0..1_200 {
            last = writer
                .commit(
                    "context.set",
                    json!({"key": "busy", "value": format!("{n}")}),
                )
                .await
                .1;
            acknowledged.store(n + 1, Ordering::SeqCst);
        }
        last
    };
    let (written, delivered) = produce_and_drain(
        &mut healthy,
        &sub,
        1_200,
        &acknowledged,
        producer,
    )
    .await
    .unwrap_or_else(|_| {
        panic!(
            "production and healthy delivery timed out after {PRODUCTION_AND_DRAIN_GUARD:?}: \
                 writes acknowledged {} (subscription {})",
            acknowledged.load(Ordering::SeqCst),
            sub.id,
        )
    });
    assert_eq!(
        delivered, written,
        "healthy reader reaches the final commit"
    );
    let status = writer.call("daemon.status", json!({})).await;
    assert!(status.get("ok").is_some(), "{status}");
    // The stalled subscriber is still attached and unread.
    daemon.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------
// Store-wide changes
// ---------------------------------------------------------------------------

/// A singleton store has no entity id: the change is an ordinary ordered
/// event with the store and kind `updated` and **no** id (ruling 14.2), and it
/// is not a resync.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_config_commit_is_a_store_wide_change_with_no_id_and_is_not_a_resync() {
    let daemon = harness().await;
    let mut writer = Wire::open(&daemon, "cli").await;
    let mut observer = Wire::open(&daemon, "tui").await;
    let sub = observer
        .subscribe(json!({"stores": ["config", "tasks"]}))
        .await;
    let (_, commit) = writer
        .commit(
            "config.set",
            json!({"key": "project.name", "value": "renamed"}),
        )
        .await;
    let event = observer.event().await;
    assert_eq!(event["subscription"], sub.id, "{event}");
    assert_eq!(event["seq"], 1, "{event}");
    assert_eq!(event["store"], "config", "{event}");
    assert_eq!(event["kind"], "updated", "{event}");
    assert!(
        event.get("id").is_none(),
        "store-wide change has no id: {event}"
    );
    assert!(event.get("resync").is_none(), "{event}");
    assert_eq!(event["commit_seq"], commit, "{event}");

    // And a following entity change continues the same sequence.
    let task = create_task(&mut writer, "after config", json!({})).await;
    let next = observer.event().await;
    assert_eq!(next["seq"], 2, "{next}");
    assert_eq!(
        change(&next),
        ("tasks", Some(task.as_str()), "created"),
        "{next}"
    );
    daemon.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------
// Filters: matching on either side of a change
// ---------------------------------------------------------------------------

/// `ids` matches only the listed entities, and a change that does not match
/// does not consume a sequence number (a filter must not fake a gap).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ids_filter_matches_only_listed_entities_and_does_not_fake_a_gap() {
    let daemon = harness().await;
    let mut writer = Wire::open(&daemon, "cli").await;
    let wanted = create_task(&mut writer, "wanted", json!({})).await;
    let other = create_task(&mut writer, "other", json!({})).await;
    let mut observer = Wire::open(&daemon, "tui").await;
    observer
        .subscribe(json!({"stores": ["tasks"], "filter": {"ids": [wanted]}}))
        .await;
    for n in 0..3 {
        writer
            .ok(
                "task.update_fields",
                json!({"id": other, "title": format!("o{n}")}),
            )
            .await;
    }
    writer
        .ok("task.update_fields", json!({"id": wanted, "title": "w"}))
        .await;
    let event = observer.event().await;
    assert_eq!(
        change(&event),
        ("tasks", Some(wanted.as_str()), "updated"),
        "{event}"
    );
    assert_eq!(
        event["seq"], 1,
        "non-matching changes consumed seq: {event}"
    );
    daemon.shutdown().await.unwrap();
}

/// The agent filter holds on **both** sides of a reassignment: the agent that
/// loses the task and the agent that gains it are both told; a third agent is
/// not (proved by its first event being the marker).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reassigning_a_task_invalidates_the_old_and_the_new_assignee_but_not_a_bystander() {
    let daemon = harness().await;
    let mut writer = Wire::open(&daemon, "cli").await;
    let (a, b, c) = (
        create_agent(&mut writer, "alpha").await,
        create_agent(&mut writer, "bravo").await,
        create_agent(&mut writer, "charlie").await,
    );
    let task = create_task(&mut writer, "movable", json!({"assignee": a})).await;
    let mut observer = Wire::open(&daemon, "tui").await;
    let old = observer
        .subscribe(json!({"stores": ["tasks"], "filter": {"agent_id": a}}))
        .await;
    let new = observer
        .subscribe(json!({"stores": ["tasks"], "filter": {"agent_id": b}}))
        .await;
    let bystander = observer
        .subscribe(json!({"stores": ["tasks"], "filter": {"agent_id": c}}))
        .await;

    writer
        .ok("task.assign", json!({"id": task, "agent_id": b}))
        .await;
    let marker = create_task(&mut writer, "for the bystander", json!({"assignee": c})).await;

    let mut seen: Vec<(u64, u64, Value)> = Vec::new();
    // Old + new assignee: one event each for the reassignment; the bystander's
    // first event is the marker, so the reassignment never reached it.
    while seen.len() < 3 {
        let event = observer.event().await;
        seen.push((
            event["subscription"].as_u64().unwrap(),
            event["seq"].as_u64().unwrap(),
            event,
        ));
    }
    let find = |sub: u64| seen.iter().find(|(s, _, _)| *s == sub).unwrap();
    let (_, seq, event) = find(old.id);
    assert_eq!(
        (*seq, change(event)),
        (1, ("tasks", Some(task.as_str()), "updated")),
        "{event}"
    );
    let (_, seq, event) = find(new.id);
    assert_eq!(
        (*seq, change(event)),
        (1, ("tasks", Some(task.as_str()), "updated")),
        "{event}"
    );
    let (_, seq, event) = find(bystander.id);
    assert_eq!(
        (*seq, change(event)),
        (1, ("tasks", Some(marker.as_str()), "created")),
        "the bystander was told about the reassignment: {event}"
    );
    daemon.shutdown().await.unwrap();
}

/// A deleted task leaves no entity to read: the goal subscriber that held it
/// must still be told, with the id and kind `deleted`; an unrelated goal's
/// subscriber is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deleting_a_task_invalidates_the_goal_that_held_it() {
    let daemon = harness().await;
    let mut writer = Wire::open(&daemon, "cli").await;
    let goal = writer.ok("goal.create", json!({"title": "g"})).await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let elsewhere = writer.ok("goal.create", json!({"title": "h"})).await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let task = create_task(&mut writer, "member", json!({"goal_id": goal})).await;
    let mut holder = Wire::open(&daemon, "tui").await;
    holder
        .subscribe(json!({"stores": ["tasks"], "filter": {"goal_id": goal}}))
        .await;
    let mut unrelated = Wire::open(&daemon, "tui").await;
    unrelated
        .subscribe(json!({"stores": ["tasks"], "filter": {"goal_id": elsewhere}}))
        .await;

    writer.ok("task.delete", json!({"id": task})).await;
    let marker = create_task(&mut writer, "other goal", json!({"goal_id": elsewhere})).await;

    let event = holder.event().await;
    assert_eq!(
        change(&event),
        ("tasks", Some(task.as_str()), "deleted"),
        "{event}"
    );
    assert_eq!(event["seq"], 1, "{event}");
    let event = unrelated.event().await;
    assert_eq!(
        change(&event),
        ("tasks", Some(marker.as_str()), "created"),
        "the unrelated goal was told about the deletion: {event}"
    );
    assert_eq!(event["seq"], 1, "{event}");
    daemon.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------
// Every writer, not only RPC
// ---------------------------------------------------------------------------

/// Context expiry is a daemon-internal writer: a subscriber is told that the
/// key was deleted although no client wrote anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn context_expiry_is_pushed_to_context_subscribers() {
    let clock = TestClock::new();
    let daemon = DaemonHarness::builder()
        .on_socket()
        .clock(clock.clone())
        .maintenance_timer(false)
        .start()
        .await
        .unwrap();
    let mut writer = Wire::open(&daemon, "cli").await;
    writer
        .ok(
            "context.set",
            json!({"key": "lapsing", "value": "v", "ttl_ms": 1000}),
        )
        .await;
    let mut observer = Wire::open(&daemon, "tui").await;
    observer.subscribe(json!({"stores": ["context"]})).await;
    clock.advance_ms(2_000);
    assert_eq!(daemon.step_expiry().await.unwrap(), 1);
    let event = observer.event().await;
    assert_eq!(event["store"], "context", "{event}");
    assert_eq!(event["seq"], 1, "{event}");
    assert!(
        event["kind"] == "deleted" && event["id"] == "lapsing"
            || event.get("id").is_none() && event["kind"] == "updated",
        "expiry must invalidate the context store (the key as deleted, or the \
         whole store): {event}"
    );
    daemon.shutdown().await.unwrap();
}

/// A collector completes a run on its own, long after the request that
/// launched it returned. The completion's commits reach subscribers, with no
/// client write in between.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_agent_completing_on_its_own_is_pushed_without_any_client_write() {
    let chatty = Arc::new(Chatty::default());
    let daemon = DaemonHarness::builder()
        .on_socket()
        .maintenance_timer(false)
        .processes(chatty.clone() as Arc<dyn ProcessManager>)
        .start()
        .await
        .unwrap();
    let mut control = Wire::open(&daemon, "cli").await;
    let agent = create_agent(&mut control, "quiet").await;
    let task = control
        .ok(
            "task.create",
            json!({"title": "runs and ends", "assignee": agent}),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut observer = Wire::open(&daemon, "tui").await;
    observer
        .subscribe(json!({"stores": ["tasks", "runs", "context"]}))
        .await;

    let tick = control.ok("dispatch.tick", json!({})).await;
    assert_eq!(tick["launched"], json!([task]), "{tick}");
    // D2 orders commits, not store names. A matching marker written after
    // dispatch returns drains every launch phase before releasing completion.
    control
        .ok(
            "context.set",
            json!({"key": "launch-marker", "value": "ready"}),
        )
        .await;
    let launch_events = {
        let mut seen = Vec::new();
        loop {
            let event = observer.event().await;
            let marker = event["store"] == "context" && event["id"] == "launch-marker";
            seen.push(event);
            if marker {
                break;
            }
        }
        seen
    };
    assert!(
        launch_events
            .iter()
            .any(|e| e["store"] == "tasks" && e["id"] == task.as_str()),
        "{launch_events:?}"
    );
    let last_seq = launch_events.last().unwrap()["seq"].as_u64().unwrap();

    for notifier in chatty.notifiers.lock().unwrap().iter() {
        notifier.notify(ExitOutcome {
            code: Some(0),
            signal: None,
        });
    }
    // The completion arrives as pushed changes of the task (and its run).
    let mut task_event = None;
    for _ in 0..16 {
        let event = observer.event().await;
        assert!(event["seq"].as_u64().unwrap() > last_seq, "{event}");
        if event["store"] == "tasks" && event["id"] == task.as_str() {
            task_event = Some(event);
            break;
        }
    }
    assert!(
        task_event.is_some(),
        "the completion of {task} was never pushed"
    );
    daemon.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------
// Lifecycle
// ---------------------------------------------------------------------------

/// After `unsubscribe` is acknowledged, nothing more is pushed for that
/// subscription; the other subscription of the same session keeps its numbers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_event_is_pushed_for_a_subscription_after_its_unsubscribe_is_acknowledged() {
    let daemon = harness().await;
    let mut writer = Wire::open(&daemon, "cli").await;
    let mut observer = Wire::open(&daemon, "tui").await;
    let gone = observer.subscribe(json!({"stores": ["context"]})).await;
    let kept = observer.subscribe(json!({"stores": ["context"]})).await;
    writer
        .ok("context.set", json!({"key": "a", "value": "1"}))
        .await;
    let first = observer.event().await;
    let second = observer.event().await;
    let mut ids = [
        first["subscription"].as_u64(),
        second["subscription"].as_u64(),
    ];
    ids.sort();
    let mut want = [Some(gone.id), Some(kept.id)];
    want.sort();
    assert_eq!(
        ids, want,
        "both subscriptions are told once: {first} {second}"
    );

    observer
        .ok("unsubscribe", json!({"subscription": gone.id}))
        .await;
    writer
        .ok("context.set", json!({"key": "a", "value": "2"}))
        .await;
    for _ in 0..1 {
        let event = observer.event().await;
        assert_eq!(event["subscription"], kept.id, "{event}");
        assert_eq!(event["seq"], 2, "{event}");
    }
    // Nothing else is queued for the removed subscription.
    writer
        .ok("context.set", json!({"key": "a", "value": "3"}))
        .await;
    let event = observer.event().await;
    assert_eq!(event["subscription"], kept.id, "{event}");
    assert_eq!(event["seq"], 3, "{event}");
    daemon.shutdown().await.unwrap();
}

/// A subscriber that disconnects with events still queued releases
/// everything: writers keep committing at full speed and the daemon stops
/// cleanly (a leaked queue or task would hold the stop open).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscriber_that_disconnects_with_queued_events_leaves_nothing_behind() {
    let daemon = harness().await;
    let mut writer = Wire::open(&daemon, "cli").await;
    {
        let mut observer = Wire::open(&daemon, "tui").await;
        observer.subscribe(json!({"stores": ["context"]})).await;
        for n in 0..300 {
            writer
                .ok("context.set", json!({"key": "q", "value": format!("{n}")}))
                .await;
        }
        // Dropped with 300 unread events queued.
    }
    eventually!("the observer session to be reaped", {
        let status = writer.ok("daemon.status", json!({})).await;
        status["sessions"] == 1
    });
    writer
        .ok("context.set", json!({"key": "q", "value": "after"}))
        .await;
    daemon.shutdown().await.unwrap();
}

/// A subscription belongs to the daemon lifetime it was made in: its ack and
/// every event carry the instance from the welcome, and a different daemon
/// (here: a second harness) reports a different instance.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn events_carry_the_instance_of_the_daemon_that_pushed_them() {
    let first = harness().await;
    let second = harness().await;
    let mut a = Wire::open(&first, "tui").await;
    let b = Wire::open(&second, "tui").await;
    assert_ne!(a.instance, b.instance, "two daemons, one instance id");
    a.subscribe(json!({"stores": ["context"]})).await;
    let mut writer = Wire::open(&first, "cli").await;
    writer
        .ok("context.set", json!({"key": "i", "value": "1"}))
        .await;
    let event = a.event().await;
    assert_eq!(event["instance"], a.instance, "{event}");
    assert_ne!(event["instance"], b.instance, "{event}");
    first.shutdown().await.unwrap();
    second.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unchanged_ticks_push_only_the_tick_bus_event() {
    let daemon = harness().await;
    let mut control = Wire::open(&daemon, "cli").await;
    let mut observer = Wire::open(&daemon, "mcp").await;
    observer
        .subscribe(json!({"stores": ["state", "context"], "bus": true}))
        .await;
    let before = daemon.engine().operation_boundary().current_commit_seq();
    for _ in 0..2 {
        control.ok("dispatch.tick", json!({})).await;
    }
    assert_eq!(
        daemon.engine().operation_boundary().current_commit_seq(),
        before
    );
    let (_, marker) = control
        .commit(
            "context.set",
            json!({"key": "after-ticks", "value": "done"}),
        )
        .await;
    let mut ticks = 0;
    loop {
        let event = observer.event().await;
        assert!(event.get("resync").is_none(), "{event}");
        assert_ne!(
            event["store"], "state",
            "clean tick announced State: {event}"
        );
        if event["store"] == "context" {
            assert_eq!(event["commit_seq"], marker);
            break;
        }
        assert!(event.get("bus").is_some(), "{event}");
        ticks += 1;
    }
    assert_eq!(ticks, 2);
    daemon.shutdown().await.unwrap();
}
