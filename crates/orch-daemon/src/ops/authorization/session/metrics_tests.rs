//! The `metrics.get` reply through the session entry. Nothing here opens a
//! store: the sample is the recorder's, the commit ordinal and the figures are the
//! test's.

use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use orch_core::scheduler::{Request as ScheduleRequest, SchedTask, SchedulerView};
use orch_core::store::Caller;
use orch_core::store::leases::Lease;
use orch_engine::scheduler::LegacyScheduler;
use orch_engine::scheduler::metrics::{MonotonicClock, TickRecorder};
use orch_infra::sqlite::WalFigures;
use orch_proto::error::ErrorBody;
use orch_proto::frame::RequestId;
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::ops::OpClass;
use orch_proto::v3::metrics_get::MetricsGetFrame;
use serde_json::json;

use super::{Authenticated, MetricsBinding, Served};
use crate::ops::OpContext;
use crate::ops::authorization::tests::{PROJECT, assert_refused, owner, session, task, worker};
use crate::ops::read_reply::ReadReply;

const NOW: i64 = 1_000;

/// What one reply took from the daemon, in order.
const ADMITTED: [&str; 3] = ["commit_seq", "recorder", "figures"];

const FIGURES: WalFigures = WalFigures {
    writer_commit: Some(Duration::from_millis(7)),
    wal_bytes: Some(8192),
    wal_file_bytes: Some(12360),
};

/// Each reading is 25 ms after the one before it, so a tick, which reads twice,
/// lasts exactly 25 ms.
#[derive(Default)]
struct Stepping(AtomicU64);

impl MonotonicClock for Stepping {
    fn now(&self) -> Duration {
        Duration::from_millis(self.0.fetch_add(25, Ordering::SeqCst))
    }
}

/// A tick over a different number of tasks in each open status, so that no
/// count can stand in for another, and one task that is not open.
fn record_a_tick(recorder: &mut TickRecorder<Stepping>) {
    let tasks = [
        ("todo", 4),
        ("in_progress", 1),
        ("retrying", 2),
        ("review", 3),
        ("done", 1),
    ]
    .into_iter()
    .flat_map(|(status, count)| (0..count).map(move |n| (status, n)))
    .zip(0..)
    .map(|((status, n), ordinal)| SchedTask {
        ordinal,
        task: serde_json::from_value(json!({
            "id": format!("tsk_{status}_{n}"),
            "title": "Synthetic metrics task",
            "description": "",
            "status": status,
            "priority": 3,
            "created_at": "2026-01-01T00:00:00.000Z",
            "updated_at": "2026-01-01T00:00:00.000Z",
            "attempts": 0,
            "max_attempts": 3
        }))
        .expect("the literal fixture row is a valid task"),
    })
    .collect();
    recorder.decide(
        &LegacyScheduler,
        &SchedulerView {
            request: ScheduleRequest::Tick,
            now_ms: NOW,
            tasks,
            agents: Vec::new(),
            leases: Vec::new(),
            retries: Vec::new(),
            paused_goals: Default::default(),
            controller: None,
            max_local_runs: 1,
        },
    );
}

fn record(connection: &OpContext, caller: Caller, lease: Option<Lease>) -> Authenticated {
    Authenticated {
        session_id: connection.session_id,
        caller,
        lease,
    }
}

fn cli() -> OpContext {
    session(CallerKind::Cli, SessionMode::Normal)
}

fn served(lease: Option<&Lease>) -> Served<'_> {
    Served {
        project: PROJECT,
        lease,
        now_ms: NOW,
    }
}

/// The reply to request `id` through the entry. `taken` gets an entry for each
/// thing the handler takes from the daemon.
fn reply(
    binding: &MetricsBinding,
    served: &Served<'_>,
    connection: &OpContext,
    id: u64,
    commit_seq: u64,
    recorder: &TickRecorder<Stepping>,
    taken: &RefCell<Vec<&'static str>>,
) -> Result<ReadReply, ErrorBody> {
    let line = format!(r#"{{"id":{id},"req":{{"op":"metrics.get","args":{{}}}}}}"#);
    let request = MetricsGetFrame::decode(line.as_bytes()).expect("a metrics.get request");
    binding.reply_last_tick(
        served,
        connection,
        &request,
        || {
            taken.borrow_mut().push(ADMITTED[0]);
            commit_seq
        },
        || {
            taken.borrow_mut().push(ADMITTED[1]);
            recorder.last()
        },
        || {
            taken.borrow_mut().push(ADMITTED[2]);
            Ok(FIGURES)
        },
    )
}

/// The reply's only line: this result never needs parts.
fn only_line(reply: ReadReply) -> String {
    let mut lines: Vec<_> = reply.lines().collect();
    assert_eq!(lines.len(), 1, "one frame");
    String::from_utf8(lines.remove(0)).expect("a frame is UTF-8")
}

#[test]
fn an_owner_gets_null_before_a_tick_then_the_sample_in_one_frame() {
    let connection = cli();
    let mut binding = MetricsBinding::new(&connection);
    binding
        .bind(record(&connection, owner(PROJECT), None))
        .unwrap();
    let request = connection.for_request(RequestId(1.try_into().unwrap()), OpClass::Read, None);
    let mut recorder = TickRecorder::new(Stepping::default());
    let taken = RefCell::new(Vec::new());

    let absent = reply(&binding, &served(None), &request, 7, 41, &recorder, &taken).unwrap();
    assert_eq!(
        only_line(absent),
        concat!(
            r#"{"id":7,"ok":{"last_tick":null,"writer_commit_seconds":0.007,"#,
            r#""wal_bytes":8192,"wal_file_bytes":12360},"commit_seq":41}"#,
            "\n"
        )
    );
    assert_eq!(taken.take(), ADMITTED);

    record_a_tick(&mut recorder);
    let sample = reply(&binding, &served(None), &request, 8, 42, &recorder, &taken).unwrap();
    assert_eq!(
        only_line(sample),
        concat!(
            r#"{"id":8,"ok":{"last_tick":{"scheduler_tick_seconds":0.025,"#,
            r#""scheduler_open_tasks":{"todo":4,"in_progress":1,"retrying":2,"review":3}},"#,
            r#""writer_commit_seconds":0.007,"wal_bytes":8192,"wal_file_bytes":12360},"#,
            r#""commit_seq":42}"#,
            "\n"
        )
    );
    assert_eq!(taken.take(), ADMITTED);
}

#[test]
fn a_refused_caller_gets_no_reply_and_nothing_is_taken() {
    let current = Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: NOW + 100,
    };
    let newer = Lease {
        epoch: 2,
        ..current.clone()
    };
    let lapsed = Lease {
        expires_at: NOW - 1,
        ..current.clone()
    };
    let mut recorder = TickRecorder::new(Stepping::default());
    record_a_tick(&mut recorder);

    let here = served(Some(&current));
    let elsewhere = Served {
        project: "other",
        ..here
    };
    let replaced = served(Some(&newer));
    let expired = served(Some(&lapsed));
    let cli = cli();
    let mcp = session(CallerKind::Mcp, SessionMode::Normal);
    let agent = session(CallerKind::Agent, SessionMode::Normal);

    for (what, served, connection, caller) in [
        ("a worker", &here, &cli, worker()),
        ("a task", &here, &cli, task()),
        ("a caller of another project", &here, &cli, owner("other")),
        ("another served project", &elsewhere, &cli, owner(PROJECT)),
        ("a replaced lease", &replaced, &cli, owner(PROJECT)),
        ("an expired lease", &expired, &cli, owner(PROJECT)),
        ("an MCP session", &here, &mcp, owner(PROJECT)),
        ("agent context", &here, &agent, owner(PROJECT)),
    ] {
        // Printed for the case that fails.
        println!("{what}");
        let mut binding = MetricsBinding::new(connection);
        binding
            .bind(record(connection, caller, Some(current.clone())))
            .unwrap();
        let taken = RefCell::new(Vec::new());
        assert_refused(reply(
            &binding, served, connection, 7, 41, &recorder, &taken,
        ));
        assert!(taken.borrow().is_empty(), "{what}: {taken:?}");
    }

    // The same lease and witness count an admitted reply.
    let mut binding = MetricsBinding::new(&cli);
    binding
        .bind(record(&cli, owner(PROJECT), Some(current.clone())))
        .unwrap();
    let taken = RefCell::new(Vec::new());
    reply(&binding, &here, &cli, 7, 41, &recorder, &taken).unwrap();
    assert_eq!(taken.take(), ADMITTED);
}

#[test]
fn an_unbound_mismatched_or_retired_binding_takes_nothing() {
    let connection = cli();
    let other_connection = cli();
    let served = served(None);
    let mut recorder = TickRecorder::new(Stepping::default());
    record_a_tick(&mut recorder);
    let taken = RefCell::new(Vec::new());
    let ask = |binding: &MetricsBinding, connection: &OpContext| {
        reply(binding, &served, connection, 7, 41, &recorder, &taken)
    };
    let mut binding = MetricsBinding::new(&connection);

    assert_refused(ask(&binding, &connection));
    assert_refused(binding.bind(record(&other_connection, owner(PROJECT), None)));
    assert_refused(ask(&binding, &connection));
    assert_refused(ask(&binding, &other_connection));
    assert!(taken.borrow().is_empty(), "unbound: {taken:?}");

    binding
        .bind(record(&connection, owner(PROJECT), None))
        .unwrap();
    assert_refused(ask(&binding, &other_connection));
    assert!(taken.borrow().is_empty(), "another connection: {taken:?}");
    ask(&binding, &connection).unwrap();
    assert_eq!(taken.take(), ADMITTED);

    binding.retire();
    assert_refused(ask(&binding, &connection));
    assert_refused(binding.bind(record(&connection, owner(PROJECT), None)));
    assert_refused(ask(&binding, &connection));
    assert!(taken.borrow().is_empty(), "retired: {taken:?}");
}
