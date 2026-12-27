use std::num::NonZeroU64;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use orch_engine::container::OperationBoundary;
use orch_engine::container::commit::CommitStore;
use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
use orch_proto::frame::{
    ChangeKind, EventBody, EventFrame, RequestId, ResyncReason, Store, limits,
};
use orch_proto::ops::OpClass;
use orch_proto::ops::results::SubscribeAck;
use tokio::sync::{Semaphore, oneshot};

use super::*;
use crate::hub::{EventOutput, Hub};
use crate::ops::Observations;
use crate::ops::authorization::joined_changes::context::change_context;
use crate::ops::authorization::joined_changes::controls::{SessionControls, with_write_hints};
use crate::ops::protocol3::Executed;

const INSTANCE: &str = "daemon_joined";
const OTHER: &str = "synthetic-other";

struct Transport {
    hub: Arc<Hub>,
    boundary: Arc<OperationBoundary>,
    observations: Mutex<Observations>,
    next_subscription: AtomicU64,
}

impl Transport {
    fn new() -> Self {
        let hub = Arc::new(Hub::default());
        let publisher = Arc::clone(&hub);
        let boundary = Arc::new(OperationBoundary::new());
        boundary.set_publisher(Some(Arc::new(move |publication| {
            publisher.publish(publication)
        })));
        Self {
            hub,
            boundary,
            observations: Mutex::default(),
            next_subscription: AtomicU64::new(1),
        }
    }

    fn bind<'a>(&'a self, ctx: &'a OpContext, record: Authenticated) -> SessionControls<'a> {
        SessionControls::new(
            ctx,
            record,
            &self.hub,
            &self.observations,
            &self.next_subscription,
        )
        .expect("bind the connection with its output")
    }

    fn call(
        &self,
        control: &SessionControls<'_>,
        facts: &Served<'_>,
        op: &str,
        args: Value,
    ) -> Result<Value, ErrorBody> {
        let request = frame(op, args);
        let result = control.call(
            facts,
            request.req,
            INSTANCE,
            self.boundary.current_commit_seq(),
        )?;
        Ok(serde_json::from_str(result.get()).expect("the control result is JSON"))
    }

    fn subscribe(&self, control: &SessionControls<'_>, facts: &Served<'_>) -> u64 {
        let result = self
            .call(control, facts, "subscribe", json!({"stores": ["context"]}))
            .expect("subscribe succeeds");
        let ack: SubscribeAck =
            serde_json::from_value(result).expect("the subscribe reply decodes");
        assert_eq!(ack.instance, INSTANCE);
        assert_eq!(ack.seq, 0);
        ack.subscription
    }

    async fn hint(&self) {
        self.boundary
            .run(false, async {
                self.boundary.note_store(CommitStore::Context)
            })
            .await;
    }

    fn observation(&self, connection: &OpContext, class: OpClass, id: u64) -> OpContext {
        let id = RequestId(NonZeroU64::new(id).expect("nonzero fixture request ID"));
        let context = connection.for_request(id, class, None);
        self.observations
            .lock()
            .expect("the observation registry is available")
            .insert((connection.session_id, id), Arc::clone(&context.cancelled));
        context
    }
}

fn connection(
    kind: CallerKind,
    mode: SessionMode,
) -> (OpContext, Arc<EventOutput>, Arc<Semaphore>) {
    let mut ctx = session(kind, mode);
    let budget = Arc::new(Semaphore::new(limits::MAX_QUEUED_OUTPUT_BYTES_PER_SESSION));
    let output = EventOutput::new(Arc::clone(&budget));
    ctx.event_output = Some(Arc::clone(&output));
    (ctx, output, budget)
}

fn expect_error(result: Result<Value, ErrorBody>, code: ErrorCode) {
    let error = result.expect_err("the control is refused");
    assert_eq!(error.code, code);
    assert_eq!(error.execution, Execution::NotExecuted);
}

fn change_request(value: &str, key: &str) -> RequestFrame3 {
    RequestFrame3::parse(
        &json!({"id": 1, "key": key, "req": {"op": "context.set", "args": {"key": "k1", "value": value}}})
            .to_string(),
    )
    .expect("the keyed context write decodes")
}

fn next_event(output: &EventOutput) -> EventFrame {
    serde_json::from_slice(&output.pop().expect("a frame is queued").bytes)
        .expect("the event frame decodes")
}

fn assert_hint(output: &EventOutput, subscription: u64, seq: u64, commit_seq: u64) {
    let event = next_event(output).ev;
    assert_eq!(event.subscription, subscription);
    assert_eq!(event.instance.as_str(), INSTANCE);
    assert_eq!(event.seq, seq);
    assert_eq!(
        event.body,
        EventBody::Change {
            store: Store::Context,
            id: None,
            kind: ChangeKind::Updated,
            commit_seq,
        }
    );
    assert!(output.pop().is_none(), "only one hint was emitted");
}

async fn assert_reopened(fixture: &Fixture, expected: &str, revision: u64) {
    assert_eq!(
        std::fs::read(&fixture.decoy).expect("the 1.0 decoy is present"),
        fixture.decoy_bytes,
    );
    let storage = open_storage(&fixture.data);
    for (project, expected, revision) in [
        (fixture.served.key.as_str(), expected, revision),
        (OTHER, "other project", 1),
    ] {
        let view = storage
            .read(owner(project))
            .await
            .expect("open the reopened project's snapshot");
        let row = view
            .get(EntityKind::Context, "k1")
            .await
            .expect("read context")
            .expect("the common key exists");
        let Entity::Context(entry) = row.entity else {
            panic!("expected a context row")
        };
        assert_eq!(entry.value, expected);
        assert_eq!(row.revision.get(), revision);
    }
    storage
        .close()
        .await
        .expect("close storage before the independent inspection");

    let dir =
        DataDir::acquire(&fixture.data, &holder()).expect("take the reopened fixture directory");
    let reader = open_connection(&dir, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open the invented database read-only");
    for project in [fixture.served.key.as_str(), OTHER] {
        // The physical count sees every row, including completed intents.
        let counts: (i64, i64, i64) = reader
            .query_row(
                "SELECT (SELECT COUNT(*) FROM runs WHERE project_id = ?1),
                    (SELECT COUNT(*) FROM leases WHERE project_id = ?1),
                    (SELECT COUNT(*) FROM intents WHERE project_id = ?1)",
                [project],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .expect("count all stored work rows");
        assert_eq!(counts, (0, 0, 0), "unexpected work rows in {project}");
    }
}

#[test]
fn joined_controls_admit_only_the_current_connection_and_retire_its_output() {
    within(|| async {
        let fixture = fixture().await;
        let project = &fixture.served.key;
        let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
        let facts = served_facts(project, None, NOW);
        let transport = Transport::new();
        let (a, a_output, a_budget) = connection(CallerKind::Cli, SessionMode::ReadOnly);
        let (b, b_output, _) = connection(CallerKind::Mcp, SessionMode::Normal);
        let mut left = transport.bind(&a, record(&a, owner(project), None));
        let mut right = transport.bind(&b, record(&b, owner(project), None));

        let subscriptions: Vec<_> = (0..limits::MAX_SUBSCRIPTIONS_PER_SESSION)
            .map(|_| transport.subscribe(&left, &facts))
            .collect();
        expect_error(
            transport.call(&left, &facts, "subscribe", json!({"stores": ["context"]})),
            ErrorCode::Overloaded,
        );
        let own = subscriptions[0];
        for &id in &subscriptions {
            a_output.activate(id);
        }
        let other = transport.subscribe(&right, &facts);
        b_output.activate(other);
        for subscription in [other, u64::MAX, own] {
            assert!(
                transport
                    .call(
                        &left,
                        &facts,
                        "unsubscribe",
                        json!({"subscription": subscription})
                    )
                    .expect("unsubscribe is idempotent and connection scoped")
                    .is_null()
            );
        }
        let inactive = transport.subscribe(&left, &facts);

        let queued = transport.observation(&a, OpClass::Read, 42);
        let follow = transport.observation(&b, OpClass::Read, 42);
        for id in [42, 999] {
            assert!(
                transport
                    .call(&left, &facts, "request.cancel", json!({"id": id}))
                    .expect("cancel returns null for either observed or unknown IDs")
                    .is_null()
            );
        }
        assert!(queued.is_cancelled());
        assert!(
            !follow.is_cancelled(),
            "same ID on the other session is untouched"
        );

        let (worker_ctx, worker_output, _) = connection(CallerKind::Cli, SessionMode::Normal);
        let worker = transport.bind(
            &worker_ctx,
            record(
                &worker_ctx,
                Caller {
                    project: project.clone(),
                    ..worker()
                },
                None,
            ),
        );
        let (foreign_ctx, foreign_output, _) = connection(CallerKind::Cli, SessionMode::Normal);
        let foreign = transport.bind(&foreign_ctx, record(&foreign_ctx, owner(OTHER), None));
        let subscribe = json!({"stores": ["context"]});
        let next_id = transport.next_subscription.load(Ordering::Relaxed);
        for control in [&worker, &foreign] {
            for (op, args) in [
                ("subscribe", subscribe.clone()),
                ("unsubscribe", json!({"subscription": other})),
                ("request.cancel", json!({"id": 42})),
            ] {
                expect_error(
                    transport.call(control, &facts, op, args),
                    ErrorCode::NotPermitted,
                );
            }
        }
        assert_eq!(transport.next_subscription.load(Ordering::Relaxed), next_id);
        assert!(!follow.is_cancelled());

        let (task_ctx, task_output, _) =
            connection(CallerKind::Agent, SessionMode::AllowDestructive);
        let lease = Lease {
            task: "tsk_1".into(),
            agent: "agt_1".into(),
            run: "run_1".into(),
            lineage: "lineage".into(),
            epoch: 1,
            expires_at: NOW,
        };
        let mut task_control = transport.bind(
            &task_ctx,
            record(
                &task_ctx,
                Caller {
                    project: project.clone(),
                    ..task()
                },
                Some(lease.clone()),
            ),
        );
        let task_subscription =
            transport.subscribe(&task_control, &served_facts(project, Some(&lease), NOW));
        task_output.activate(task_subscription);
        let superseded = Lease {
            epoch: 2,
            ..lease.clone()
        };
        for (current, now) in [
            (None, NOW),
            (Some(&lease), NOW + 1),
            (Some(&superseded), NOW),
        ] {
            expect_error(
                transport.call(
                    &task_control,
                    &served_facts(project, current, now),
                    "subscribe",
                    subscribe.clone(),
                ),
                ErrorCode::NotPermitted,
            );
        }
        task_control.retire();

        transport.hint().await;
        let left_events: Vec<_> = std::iter::from_fn(|| a_output.pop())
            .map(|frame| {
                serde_json::from_slice::<EventFrame>(&frame.bytes)
                    .expect("read the queued event")
                    .ev
                    .subscription
            })
            .collect();
        assert_eq!(left_events, subscriptions[1..]);
        assert_hint(&b_output, other, 1, 1);
        assert!(task_output.pop().is_none());
        assert!(worker_output.pop().is_none());
        assert!(foreign_output.pop().is_none());

        transport.hint().await;
        assert!(a_budget.available_permits() < limits::MAX_QUEUED_OUTPUT_BYTES_PER_SESSION);
        left.retire();
        left.retire();
        right.retire();
        assert!(follow.is_cancelled());
        assert_eq!(
            a_budget.available_permits(),
            limits::MAX_QUEUED_OUTPUT_BYTES_PER_SESSION
        );
        a_output.activate(inactive);
        expect_error(
            transport.call(&left, &facts, "subscribe", subscribe),
            ErrorCode::NotPermitted,
        );
        transport.hint().await;
        assert!(a_output.pop().is_none());
        assert!(b_output.pop().is_none());

        // Retirement precedes storage close even while the owner remains readable.
        runtime
            .read(owner(project), |view| {
                Box::pin(view.get(EntityKind::Context, "k1"))
            })
            .await
            .expect("owner is still running")
            .expect("the snapshot is readable")
            .expect("context is still stored");
        stop_and_reopen(runtime, &fixture.data).await;
        assert_reopened(&fixture, "one", 2).await;
    });
}

#[test]
fn joined_controls_keep_queue_and_byte_caps_with_lag_resync() {
    within(|| async {
        let fixture = fixture().await;
        let project = &fixture.served.key;
        let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
        let transport = Transport::new();
        let facts = served_facts(project, None, NOW);
        let (ctx, output, budget) = connection(CallerKind::Cli, SessionMode::Normal);
        let mut control = transport.bind(&ctx, record(&ctx, owner(project), None));
        let id = transport.subscribe(&control, &facts);
        for _ in 0..=limits::MAX_QUEUED_EVENTS_PER_SUBSCRIPTION {
            transport.hint().await;
        }
        assert!(
            output.pop().is_none(),
            "events wait until the subscribe ack flushes"
        );
        output.activate(id);
        let lagged = next_event(&output).ev;
        assert_eq!(lagged.subscription, id);
        assert_eq!(
            lagged.seq,
            (limits::MAX_QUEUED_EVENTS_PER_SUBSCRIPTION + 1) as u64
        );
        assert_eq!(
            lagged.body,
            EventBody::Resync {
                reason: ResyncReason::Lagged
            }
        );
        assert!(
            output.pop().is_none(),
            "lag replaces the whole obsolete queue"
        );

        // Replies reserve from the same byte pool. Leave enough for a marker,
        // but not a second retained change, to exercise the byte limit below
        // the per-subscription count limit.
        let full = limits::MAX_QUEUED_OUTPUT_BYTES_PER_SESSION;
        transport.hint().await;
        let sample = output.pop().expect("measure a single change frame");
        let event_bytes = sample.bytes.len();
        drop(sample);
        let held = budget
            .try_acquire_many((full - 4096 - event_bytes) as u32)
            .expect("simulate a heavily occupied reply outbox");
        transport.hint().await;
        assert_eq!(
            budget.available_permits(),
            4096,
            "one change fits the remaining budget exactly"
        );
        transport.hint().await;
        assert_eq!(
            next_event(&output).ev.body,
            EventBody::Resync {
                reason: ResyncReason::Lagged
            }
        );
        assert!(output.pop().is_none());
        drop(held);
        control.retire();
        assert_eq!(budget.available_permits(), full);
        stop_and_reopen(runtime, &fixture.data).await;
        assert_reopened(&fixture, "one", 2).await;
    });
}

#[test]
fn joined_context_cancel_leaves_the_admitted_write_owned() {
    within(|| async {
        let fixture = fixture().await;
        let project = &fixture.served.key;
        let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
        let transport = Transport::new();
        let facts = served_facts(project, None, NOW);
        let (ctx, output, _) = connection(CallerKind::Cli, SessionMode::Normal);
        let auth = record(&ctx, owner(project), None);
        let mut control = transport.bind(&ctx, auth.clone());
        let subscription = transport.subscribe(&control, &facts);
        output.activate(subscription);

        let req = change_request("joined context", "control-commit-fixture");
        let observer = transport.observation(&ctx, OpClass::Mutate, req.id.0.get());
        let (entered, at_writer) = oneshot::channel();
        let (release, resume) = std::sync::mpsc::channel();
        let change = with_write_hints(
            &transport.boundary,
            Box::pin(change_context(
                &facts,
                &observer,
                Some(&auth),
                &req,
                |caller, work| {
                    runtime.write(
                        caller,
                        Box::new(move |unit| {
                            entered.send(()).expect("the connection observes admission");
                            resume
                                .recv_timeout(Duration::from_secs(3))
                                .expect("the transport releases the writer");
                            work(unit)
                        }),
                    )
                },
            )),
        );
        let cancel = async {
            at_writer.await.expect("the writer has admitted the change");
            assert!(output.pop().is_none(), "no hint before a receipt");
            assert!(
                transport
                    .call(&control, &facts, "request.cancel", json!({"id": req.id}))
                    .expect("cancel the observer")
                    .is_null()
            );
            assert!(observer.is_cancelled());
            release
                .send(())
                .expect("allow the admitted change to settle");
        };
        let (first, ()) = tokio::join!(change, cancel);
        let Executed::Applied(_) = first.value.expect("the admitted change settles") else {
            panic!("the initial change must apply");
        };
        assert_eq!(first.commit_seq, 1);
        assert_hint(&output, subscription, 1, 1);
        control.retire();
        stop_and_reopen(runtime, &fixture.data).await;
        assert_reopened(&fixture, "joined context", 3).await;
    });
}

#[test]
fn joined_context_replay_emits_no_hint() {
    within(|| async {
        let fixture = fixture().await;
        let project = &fixture.served.key;
        let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
        let transport = Transport::new();
        let facts = served_facts(project, None, NOW);
        let (ctx, output, _) = connection(CallerKind::Cli, SessionMode::Normal);
        let auth = record(&ctx, owner(project), None);
        let mut control = transport.bind(&ctx, auth.clone());
        let subscription = transport.subscribe(&control, &facts);
        output.activate(subscription);

        let req = change_request("joined context", "control-commit-fixture");
        let first = with_write_hints(
            &transport.boundary,
            Box::pin(change_context(
                &facts,
                &ctx,
                Some(&auth),
                &req,
                |caller, work| runtime.write(caller, work),
            )),
        )
        .await;
        let Executed::Applied(body) = first.value.expect("the initial change settles") else {
            panic!("the initial change must apply");
        };
        assert_eq!(first.commit_seq, 1);
        assert_hint(&output, subscription, 1, 1);

        let replay = with_write_hints(
            &transport.boundary,
            Box::pin(change_context(
                &facts,
                &ctx,
                Some(&auth),
                &req,
                |caller, work| runtime.write(caller, work),
            )),
        )
        .await;
        assert_eq!(
            replay.value.expect("same key replays"),
            Executed::Replayed(Some(body))
        );
        assert_eq!(replay.commit_seq, 1);
        assert!(output.pop().is_none());
        control.retire();
        stop_and_reopen(runtime, &fixture.data).await;
        assert_reopened(&fixture, "joined context", 3).await;
    });
}

#[test]
fn joined_context_cancelled_stale_and_foreign_writes_emit_no_hint() {
    within(|| async {
        let fixture = fixture().await;
        let project = &fixture.served.key;
        let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
        let transport = Transport::new();
        let facts = served_facts(project, None, NOW);
        let (ctx, output, _) = connection(CallerKind::Cli, SessionMode::Normal);
        let auth = record(&ctx, owner(project), None);
        let mut control = transport.bind(&ctx, auth.clone());
        let subscription = transport.subscribe(&control, &facts);
        output.activate(subscription);

        let req = change_request("joined context", "control-commit-fixture");
        let queued = transport.observation(&ctx, OpClass::Mutate, 43);
        transport
            .call(&control, &facts, "request.cancel", json!({"id": 43}))
            .expect("cancel the queued change");
        let cancelled = with_write_hints(
            &transport.boundary,
            Box::pin(change_context(
                &facts,
                &queued,
                Some(&auth),
                &req,
                |_, _| async { panic!("the cancelled request must not reach the writer") },
            )),
        )
        .await;
        let error = cancelled
            .value
            .expect_err("the queued change never executes");
        assert_eq!(error.code, ErrorCode::Conflict);
        assert_eq!(error.execution, Execution::NotExecuted);
        assert!(output.pop().is_none());

        let bad = frame(
            "context.set",
            json!({"key": "k1", "value": "refused", "expected_revision": 1}),
        );
        let refused = with_write_hints(
            &transport.boundary,
            Box::pin(change_context(
                &facts,
                &ctx,
                Some(&auth),
                &bad,
                |caller, work| runtime.write(caller, work),
            )),
        )
        .await;
        let refused = refused.value.expect_err("stale change rolls back");
        assert_eq!(refused.code, ErrorCode::StaleRevision);
        assert_eq!(refused.execution, Execution::NotExecuted);
        assert!(output.pop().is_none());

        let foreign = record(&ctx, owner(OTHER), None);
        let foreign = with_write_hints(
            &transport.boundary,
            Box::pin(change_context(
                &facts,
                &ctx,
                Some(&foreign),
                &req,
                |_, _| async { panic!("authorization must precede the writer") },
            )),
        )
        .await;
        assert_eq!(
            foreign.value.expect_err("foreign caller refused").execution,
            Execution::NotExecuted
        );
        assert!(output.pop().is_none());
        control.retire();
        stop_and_reopen(runtime, &fixture.data).await;
        assert_reopened(&fixture, "one", 2).await;
    });
}

#[test]
fn joined_context_lost_receipt_is_unknown_and_emits_one_hint() {
    within(|| async {
        let fixture = fixture().await;
        let project = &fixture.served.key;
        let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
        let transport = Transport::new();
        let facts = served_facts(project, None, NOW);
        let (ctx, output, _) = connection(CallerKind::Cli, SessionMode::Normal);
        let auth = record(&ctx, owner(project), None);
        let mut control = transport.bind(&ctx, auth.clone());
        let subscription = transport.subscribe(&control, &facts);
        output.activate(subscription);

        let uncertain = change_request("settled with lost receipt", "control-unknown-fixture");
        let result = with_write_hints(
            &transport.boundary,
            Box::pin(change_context(
                &facts,
                &ctx,
                Some(&auth),
                &uncertain,
                |caller, work| async {
                    runtime
                        .write(caller, work)
                        .await
                        .expect("the storage returns a receipt")
                        .result
                        .expect("the invented change committed");
                    Err(NativeReadError::Store(
                        orch_core::store::StoreError::Backend(orch_core::Error::other(
                            "invented receipt loss",
                        )),
                    ))
                },
            )),
        )
        .await;
        assert_eq!(
            result
                .value
                .expect_err("the producer has lost the receipt")
                .execution,
            Execution::Unknown
        );
        assert_hint(&output, subscription, 1, 1);
        control.retire();
        stop_and_reopen(runtime, &fixture.data).await;
        assert_reopened(&fixture, "settled with lost receipt", 3).await;
    });
}
