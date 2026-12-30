//! Inactive live observation, with a new authority decision before every part.

use std::{future::Future, sync::Arc, time::Duration};

use orch_core::store::{Caller, Entity, EntityKind, ReadSnapshot, StoreError, leases::Lease};
use orch_domain::OrchestratorEvent;
use orch_engine::{NativeReadError, SnapshotWork, events::follow_output};
use orch_proto::{
    error::ErrorBody,
    frame::{Part, PartKind, WRITE_TIMEOUT},
    ops::Request,
};

use super::{Authenticated, OpContext, Served, Subject, enter, native_error, refusal};
use crate::ops::{
    control::{LogEventIds, incomplete_output},
    invalid,
    protocol3::refuse,
};

type RunIds = Option<(String, String)>;
pub(in crate::ops::authorization) type LookupRun = Box<
    dyn for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, Result<RunIds, StoreError>>
        + Send
        + 'static,
>;

/// A live event source whose receives are `Send` for routed connections.
pub(in crate::ops::authorization) trait LogSource:
    Send + 'static
{
    fn next(&mut self) -> impl Future<Output = Option<Arc<OrchestratorEvent>>> + Send;

    /// Called when a part send cannot reserve capacity immediately and enters a
    /// pending reservation wait. No-op in production.
    fn on_backpressure_pending(&mut self, #[cfg(test)] _parts: &tokio::sync::mpsc::Sender<Part>) {}
}

pub(in crate::ops::authorization) struct AdmittedLogs<'a, S> {
    caller: Caller,
    connection: &'a OpContext,
    request: &'a Request,
    events: S,
}

/// A refusal leaves the supplier untouched.
pub(in crate::ops::authorization) fn admit<'a, S>(
    served: &Served<'_>,
    connection: &'a OpContext,
    authenticated: Option<&Authenticated>,
    request: &'a Request,
    subscribe: impl FnOnce(&Caller) -> Result<S, NativeReadError>,
) -> Result<AdmittedLogs<'a, S>, ErrorBody> {
    if !matches!(request, Request::LogsFollow(_)) {
        return Err(refuse("this operation does not follow logs"));
    }
    let caller = enter(
        served,
        connection,
        authenticated,
        Subject::Request(request),
        |authority| authority.caller.clone(),
    )?;
    let events = subscribe(&caller).map_err(native_error)?;
    Ok(AdmittedLogs {
        caller,
        connection,
        request,
        events,
    })
}

/// The transport supplies its Stop notification and the existing part
/// channel. Its frame writer consumes the number even for an oversized
/// part. A closed receiver and request cancellation both end observation.
/// Recheck samples a fresh lease and the connection record each time. The
/// owned lease lets its supplier release any guard before authorization.
/// A follower of a run whose output will not all arrive ends with an error.
/// `next` has to receive in this task for that report to reach it.
pub(in crate::ops::authorization) async fn run<'facts, S>(
    admitted: AdmittedLogs<'_, S>,
    mut next: impl AsyncFnMut(&mut S) -> Option<Arc<OrchestratorEvent>>,
    mut lookup: impl AsyncFnMut(
        Caller,
        LookupRun,
    ) -> Result<Result<RunIds, StoreError>, NativeReadError>,
    mut recheck: impl FnMut() -> (Option<Lease>, Option<&'facts Authenticated>, i64),
    stopping: impl Future<Output = ()>,
) -> Result<(), ErrorBody> {
    let AdmittedLogs {
        caller,
        connection,
        request,
        mut events,
    } = admitted;
    let Request::LogsFollow(args) = request else {
        return Err(refuse("this operation does not follow logs"));
    };
    let Some(parts) = &connection.parts else {
        return Ok(());
    };
    let mut check_authority = || check_part_authority(&caller, connection, request, &mut recheck);
    let cancelled = wait_cancelled(connection);
    tokio::pin!(cancelled, stopping);

    let mut state = StreamState {
        caller: &caller,
        connection,
        args,
        parts,
        n: 0,
    };
    loop {
        tokio::select! {
            biased;
            () = &mut stopping => return Ok(()),
            () = &mut cancelled => return Ok(()),
            () = parts.closed() => return Ok(()),
            step = async {
                let (event, incomplete) = follow_output(next(&mut events)).await;
                state
                    .step(
                        event,
                        incomplete,
                        |caller, work| lookup(caller, work),
                        &mut check_authority,
                        || {},
                    )
                    .await
            } => {
                if !step? {
                    return Ok(());
                }
            }
        }
    }
}

/// [`run`] for routed connections whose futures must be `Send`.
pub(in crate::ops::authorization) async fn run_stream<'facts, S, L>(
    admitted: AdmittedLogs<'_, S>,
    mut lookup: impl FnMut(Caller, LookupRun) -> L + Send,
    mut recheck: impl FnMut() -> (Option<Lease>, Option<&'facts Authenticated>, i64) + Send,
    stopping: impl Future<Output = ()> + Send,
) -> Result<(), ErrorBody>
where
    S: LogSource,
    L: Future<Output = Result<Result<RunIds, StoreError>, NativeReadError>> + Send,
{
    let AdmittedLogs {
        caller,
        connection,
        request,
        mut events,
    } = admitted;
    let Request::LogsFollow(args) = request else {
        return Err(refuse("this operation does not follow logs"));
    };
    let Some(parts) = &connection.parts else {
        return Ok(());
    };
    let mut check_authority = || check_part_authority(&caller, connection, request, &mut recheck);
    let cancelled = wait_cancelled(connection);
    tokio::pin!(cancelled, stopping);

    let mut state = StreamState {
        caller: &caller,
        connection,
        args,
        parts,
        n: 0,
    };
    loop {
        tokio::select! {
            biased;
            () = &mut stopping => return Ok(()),
            () = &mut cancelled => return Ok(()),
            () = parts.closed() => return Ok(()),
            step = async {
                let (event, incomplete) = follow_output(events.next()).await;
                state
                    .step(
                        event,
                        incomplete,
                        &mut lookup,
                        &mut check_authority,
                        || {
                            events.on_backpressure_pending(
                                #[cfg(test)]
                                parts,
                            );
                        },
                    )
                    .await
            } => {
                if !step? {
                    return Ok(());
                }
            }
        }
    }
}

/// Shared per-event filtering, authority, lookup and publication state for both
/// the closure loop ([`run`]) and the `Send` stream loop ([`run_stream`]).
struct StreamState<'a> {
    caller: &'a Caller,
    connection: &'a OpContext,
    args: &'a orch_proto::ops::args::LogsFollowArgs,
    parts: &'a tokio::sync::mpsc::Sender<Part>,
    n: u64,
}

impl StreamState<'_> {
    async fn step<L>(
        &mut self,
        event: Option<Arc<OrchestratorEvent>>,
        incomplete: Option<orch_engine::events::IncompleteOutput>,
        lookup: impl FnOnce(Caller, LookupRun) -> L,
        check_authority: &mut impl FnMut() -> Result<(), ErrorBody>,
        on_pending: impl FnMut(),
    ) -> Result<bool, ErrorBody>
    where
        L: Future<Output = Result<Result<RunIds, StoreError>, NativeReadError>>,
    {
        if let Some(run) = incomplete {
            return handle_incomplete(&run, self.args, check_authority);
        }
        let Some(event) = event else {
            return Ok(false);
        };
        let ids = LogEventIds::from_event(&event);
        if !ids.matches_run(self.args) {
            return Ok(true);
        }
        let matched = if let Some(run) = ids.run_for_lookup(self.args) {
            check_authority()?;
            let result = lookup(self.caller.clone(), lookup_run(run.to_owned())).await;
            match resolve_lookup(result, &ids, self.args)? {
                Some(matched) => matched,
                None => return Ok(false),
            }
        } else {
            ids.matches_task_and_agent(self.args)
        };
        if !matched {
            return Ok(true);
        }
        publish_event(
            self.connection,
            self.parts,
            &event,
            &mut self.n,
            check_authority,
            on_pending,
        )
        .await
    }
}

fn check_part_authority<'facts>(
    caller: &Caller,
    connection: &OpContext,
    request: &Request,
    recheck: &mut impl FnMut() -> (Option<Lease>, Option<&'facts Authenticated>, i64),
) -> Result<(), ErrorBody> {
    let (lease, authenticated, now_ms) = recheck();
    let served = Served {
        project: &caller.project,
        lease: lease.as_ref(),
        now_ms,
    };
    if enter(
        &served,
        connection,
        authenticated,
        Subject::Request(request),
        |authority| *authority.caller == *caller,
    )? {
        Ok(())
    } else {
        Err(refusal())
    }
}

async fn wait_cancelled(connection: &OpContext) {
    while !connection.is_cancelled() {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn handle_incomplete(
    run: &orch_engine::events::IncompleteOutput,
    args: &orch_proto::ops::args::LogsFollowArgs,
    check_authority: &mut impl FnMut() -> Result<(), ErrorBody>,
) -> Result<bool, ErrorBody> {
    if !LogEventIds::from_incomplete(run).matches(args) {
        return Ok(true);
    }
    check_authority()?;
    Err(incomplete_output(run))
}

fn resolve_lookup(
    result: Result<Result<RunIds, StoreError>, NativeReadError>,
    ids: &LogEventIds<'_>,
    args: &orch_proto::ops::args::LogsFollowArgs,
) -> Result<Option<bool>, ErrorBody> {
    match result {
        Err(NativeReadError::Stopping) => Ok(None),
        Err(error) => Err(native_error(error)),
        Ok(found) => Ok(Some(
            found
                .map_err(|error| native_error(error.into()))?
                .is_some_and(|(task, agent)| {
                    ids.with_run(&task, &agent).matches_task_and_agent(args)
                }),
        )),
    }
}

async fn reserve_part<'a>(
    parts: &'a tokio::sync::mpsc::Sender<Part>,
    mut on_pending: impl FnMut(),
) -> Result<tokio::sync::mpsc::Permit<'a, Part>, tokio::sync::mpsc::error::SendError<()>> {
    let mut notified = false;
    let reserve = parts.reserve();
    tokio::pin!(reserve);
    std::future::poll_fn(|cx| match reserve.as_mut().poll(cx) {
        std::task::Poll::Ready(ready) => std::task::Poll::Ready(ready),
        std::task::Poll::Pending => {
            if !notified {
                notified = true;
                on_pending();
            }
            std::task::Poll::Pending
        }
    })
    .await
}

async fn publish_event(
    connection: &OpContext,
    parts: &tokio::sync::mpsc::Sender<Part>,
    event: &OrchestratorEvent,
    n: &mut u64,
    check_authority: &mut impl FnMut() -> Result<(), ErrorBody>,
    on_pending: impl FnMut(),
) -> Result<bool, ErrorBody> {
    let data =
        serde_json::value::to_raw_value(event).map_err(|_| invalid("event cannot be encoded"))?;
    let Ok(Ok(permit)) = tokio::time::timeout(WRITE_TIMEOUT, reserve_part(parts, on_pending)).await
    else {
        connection.cancel_observation();
        return Ok(false);
    };
    if connection.is_cancelled() {
        return Ok(false);
    }
    // Capacity can take time to arrive. There is no await
    // between the fresh decision and publishing this part.
    check_authority()?;
    permit.send(Part {
        n: *n,
        kind: PartKind::Event,
        data,
    });
    *n += 1;
    Ok(true)
}

/// The borrowed snapshot stays with its owner; the follower gets only the ids.
fn lookup_run(run: String) -> LookupRun {
    Box::new(move |snapshot| {
        Box::pin(async move {
            let Some(row) = snapshot.get(EntityKind::Run, &run).await? else {
                return Ok(None);
            };
            let Entity::Run(run) = row.entity else {
                return Err(StoreError::Unrepresentable);
            };
            Ok(Some((run.task_id, run.agent_id)))
        })
    })
}

/// Invented facts on an in-memory bus: no runtime, storage or project.
#[cfg(test)]
mod tests {
    use std::{future::pending, num::NonZeroU64};

    use orch_core::store::Principal;
    use orch_engine::events::{EventBus, EventSubscription, IncompleteOutput};
    use orch_proto::{
        error::{ErrorCode, Execution},
        frame::RequestId,
        handshake::{Caller as Peer, CallerKind, Session, SessionMode},
        ops::OpClass,
    };
    use serde_json::{Value, json};
    use tokio::sync::mpsc;

    use super::*;

    const PROJECT: &str = "synthetic-logs";

    fn started(run: &str, task: &str, agent: &str) -> OrchestratorEvent {
        OrchestratorEvent::AgentStarted {
            run_id: run.into(),
            task_id: task.into(),
            agent_id: agent.into(),
        }
    }

    fn unsent(run: &str, task: &str, agent: &str) -> IncompleteOutput {
        IncompleteOutput {
            run_id: run.into(),
            task_id: task.into(),
            agent_id: agent.into(),
        }
    }

    async fn unexpected_lookup(
        _: Caller,
        _: LookupRun,
    ) -> Result<Result<RunIds, StoreError>, NativeReadError> {
        panic!("every fact here carries its own task and agent")
    }

    /// Follow `args` over what `emit` puts on a bus that then closes. A
    /// `revoked` follower has lost its connection record by then. The source
    /// is wrapped as the native follower wraps it.
    async fn follow(
        args: Value,
        revoked: bool,
        emit: impl FnOnce(&EventBus),
    ) -> (Result<(), ErrorBody>, Vec<Part>) {
        let (tx, mut rx) = mpsc::channel(16);
        let connection = OpContext::new(Session {
            caller: Peer {
                kind: CallerKind::Cli,
                agent_id: None,
                pid: None,
            },
            mode: SessionMode::Normal,
        })
        .for_request(
            RequestId(NonZeroU64::new(7).expect("a request id")),
            OpClass::Read,
            Some(tx),
        );
        let authenticated = Authenticated {
            session_id: connection.session_id,
            caller: Caller {
                project: PROJECT.into(),
                principal: Principal::Owner {
                    identity: "owner".into(),
                },
            },
            lease: None,
        };
        let served = Served {
            project: PROJECT,
            lease: None,
            now_ms: 0,
        };
        let request = Request::LogsFollow(serde_json::from_value(args).expect("follow arguments"));
        let bus = EventBus::new();
        let admitted = admit(&served, &connection, Some(&authenticated), &request, |_| {
            Ok(bus.subscribe())
        })
        .expect("the owner is admitted");
        emit(&bus);
        drop(bus);
        let result = run(
            admitted,
            async |events: &mut EventSubscription| {
                tokio::select! {
                    biased;
                    () = pending::<()>() => None,
                    event = events.recv() => event.filter(|_| true),
                }
            },
            unexpected_lookup,
            || (None, (!revoked).then_some(&authenticated), 0),
            pending(),
        )
        .await;
        let mut parts = Vec::new();
        while let Ok(part) = rx.try_recv() {
            parts.push(part);
        }
        (result, parts)
    }

    fn filters() -> [Value; 4] {
        [
            json!({}),
            json!({"run_id": "run_1"}),
            json!({"task_id": "tsk_1"}),
            json!({"agent_id": "agt_1"}),
        ]
    }

    #[tokio::test]
    async fn an_incomplete_run_ends_the_follower_with_a_typed_error_after_its_lines() {
        for args in filters() {
            let (result, parts) = follow(args.clone(), false, |bus| {
                bus.emit(started("run_1", "tsk_1", "agt_1"));
                bus.report_incomplete_output(unsent("run_1", "tsk_1", "agt_1"));
                bus.emit(started("run_1", "tsk_1", "agt_1"));
            })
            .await;
            let error = result.expect_err("an incomplete stream does not end as a success");
            assert_eq!(
                (error.code, error.execution),
                (ErrorCode::Conflict, Execution::NotExecuted),
                "{args}"
            );
            assert!(error.message.contains("orch logs run_1"), "{error:?}");
            assert_eq!(parts.len(), 1, "no line after the end and no invented one");
        }
    }

    #[tokio::test]
    async fn an_incomplete_run_outside_the_filters_is_not_disclosed() {
        for args in filters().into_iter().skip(1) {
            let (result, parts) = follow(args.clone(), false, |bus| {
                bus.report_incomplete_output(unsent("run_2", "tsk_2", "agt_2"));
                bus.emit(started("run_1", "tsk_1", "agt_1"));
            })
            .await;
            result.expect("another run's loss does not end this follower");
            assert_eq!(parts.len(), 1, "{args}");
        }
    }

    #[tokio::test]
    async fn a_revoked_follower_is_refused_and_told_nothing_of_the_run() {
        let (result, parts) = follow(json!({}), true, |bus| {
            bus.report_incomplete_output(unsent("run_1", "tsk_1", "agt_1"));
        })
        .await;
        let error = result.expect_err("authority is decided before the report");
        assert_eq!(error.code, ErrorCode::NotPermitted);
        assert!(!error.message.contains("run_1"), "{error:?}");
        assert!(parts.is_empty());
    }

    #[derive(Clone, Copy, Debug)]
    enum LoopKind {
        Closure,
        SendStream,
    }

    struct TestSource {
        events: EventSubscription,
        on_pending: Option<tokio::sync::oneshot::Sender<()>>,
    }

    impl LogSource for TestSource {
        async fn next(&mut self) -> Option<Arc<OrchestratorEvent>> {
            self.events.recv().await
        }

        fn on_backpressure_pending(&mut self, _parts: &tokio::sync::mpsc::Sender<Part>) {
            if let Some(notify) = self.on_pending.take() {
                let _ = notify.send(());
            }
        }
    }

    fn owner_connection() -> (OpContext, mpsc::Receiver<Part>, Authenticated) {
        let (tx, rx) = mpsc::channel(16);
        let connection = OpContext::new(Session {
            caller: Peer {
                kind: CallerKind::Cli,
                agent_id: None,
                pid: None,
            },
            mode: SessionMode::Normal,
        })
        .for_request(
            RequestId(NonZeroU64::new(7).expect("a request id")),
            OpClass::Read,
            Some(tx),
        );
        let authenticated = Authenticated {
            session_id: connection.session_id,
            caller: Caller {
                project: PROJECT.into(),
                principal: Principal::Owner {
                    identity: "owner".into(),
                },
            },
            lease: None,
        };
        (connection, rx, authenticated)
    }

    fn retry(run: &str, attempt: u32) -> OrchestratorEvent {
        OrchestratorEvent::RunRetry {
            run_id: run.into(),
            attempt,
            delay_ms: 0,
        }
    }

    #[tokio::test]
    async fn run_and_run_stream_match_on_filtering_lookup_errors_and_incomplete_output() {
        for mode in [LoopKind::Closure, LoopKind::SendStream] {
            // 1. Filtering with and without run lookup + terminal part ordering.
            for (args, expected_attempts) in [
                (json!({}), vec![1, 2]),
                (json!({"run_id": "run_1"}), vec![1]),
                (json!({"task_id": "tsk_1"}), vec![1]),
                (json!({"agent_id": "agt_1"}), vec![1]),
                (json!({"task_id": "tsk_other"}), vec![]),
            ] {
                let (connection, mut rx, auth) = owner_connection();
                let served = Served {
                    project: PROJECT,
                    lease: None,
                    now_ms: 0,
                };
                let request =
                    Request::LogsFollow(serde_json::from_value(args.clone()).expect("follow args"));
                let bus = EventBus::new();
                let admitted = admit(&served, &connection, Some(&auth), &request, |_| {
                    Ok(TestSource {
                        events: bus.subscribe(),
                        on_pending: None,
                    })
                })
                .expect("owner admitted");
                bus.emit(retry("run_1", 1));
                bus.emit(retry("run_2", 2));
                drop(bus);
                let lookup_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let calls = Arc::clone(&lookup_count);
                let result = match mode {
                    LoopKind::Closure => {
                        run(
                            admitted,
                            async |src| src.events.recv().await,
                            async |_, _| {
                                let idx = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                if idx == 0 {
                                    Ok(Ok(Some(("tsk_1".into(), "agt_1".into()))))
                                } else {
                                    Ok(Ok(None))
                                }
                            },
                            || (None, Some(&auth), 0),
                            pending(),
                        )
                        .await
                    }
                    LoopKind::SendStream => {
                        run_stream(
                            admitted,
                            |_, _| {
                                let idx = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                async move {
                                    if idx == 0 {
                                        Ok(Ok(Some(("tsk_1".into(), "agt_1".into()))))
                                    } else {
                                        Ok(Ok(None))
                                    }
                                }
                            },
                            || (None, Some(&auth), 0),
                            pending(),
                        )
                        .await
                    }
                };
                result.expect("filtered stream ends cleanly");
                let mut seen = Vec::new();
                let mut numbers = Vec::new();
                while let Ok(part) = rx.try_recv() {
                    numbers.push(part.n);
                    let value: Value = serde_json::from_str(part.data.get()).expect("JSON part");
                    seen.push(value["attempt"].as_u64().expect("attempt") as u32);
                }
                assert_eq!(seen, expected_attempts, "{mode:?} {args}");
                let expected_numbers: Vec<u64> = (0..expected_attempts.len() as u64).collect();
                assert_eq!(numbers, expected_numbers, "{mode:?} {args}");
            }

            // 2. Lookup failure vs Stopping during lookup.
            for (stopping_err, expect_err) in [(false, true), (true, false)] {
                let (connection, mut rx, auth) = owner_connection();
                let served = Served {
                    project: PROJECT,
                    lease: None,
                    now_ms: 0,
                };
                let request = Request::LogsFollow(
                    serde_json::from_value(json!({"task_id": "tsk_1"})).expect("follow args"),
                );
                let bus = EventBus::new();
                let admitted = admit(&served, &connection, Some(&auth), &request, |_| {
                    Ok(TestSource {
                        events: bus.subscribe(),
                        on_pending: None,
                    })
                })
                .expect("owner admitted");
                bus.emit(retry("run_1", 1));
                drop(bus);
                let result = match mode {
                    LoopKind::Closure => {
                        run(
                            admitted,
                            async |src| src.events.recv().await,
                            async |_, _| {
                                if stopping_err {
                                    Err(NativeReadError::Stopping)
                                } else {
                                    Ok(Err(StoreError::Unrepresentable))
                                }
                            },
                            || (None, Some(&auth), 0),
                            pending(),
                        )
                        .await
                    }
                    LoopKind::SendStream => {
                        run_stream(
                            admitted,
                            |_, _| async move {
                                if stopping_err {
                                    Err(NativeReadError::Stopping)
                                } else {
                                    Ok(Err(StoreError::Unrepresentable))
                                }
                            },
                            || (None, Some(&auth), 0),
                            pending(),
                        )
                        .await
                    }
                };
                if expect_err {
                    let error = result.expect_err("lookup failure errors");
                    assert_eq!(error.execution, Execution::NotExecuted, "{mode:?}");
                } else {
                    result.expect("stopping lookup ends cleanly");
                }
                assert!(rx.try_recv().is_err(), "{mode:?}");
            }

            // 3. Incomplete output (matching, non-matching, revoked).
            for revoked in [false, true] {
                let (connection, mut rx, auth) = owner_connection();
                let served = Served {
                    project: PROJECT,
                    lease: None,
                    now_ms: 0,
                };
                let request = Request::LogsFollow(
                    serde_json::from_value(json!({"run_id": "run_1"})).expect("follow args"),
                );
                let bus = EventBus::new();
                let admitted = admit(&served, &connection, Some(&auth), &request, |_| {
                    Ok(TestSource {
                        events: bus.subscribe(),
                        on_pending: None,
                    })
                })
                .expect("owner admitted");
                bus.report_incomplete_output(unsent("run_other", "tsk_2", "agt_2"));
                if !revoked {
                    bus.emit(started("run_1", "tsk_1", "agt_1"));
                }
                bus.report_incomplete_output(unsent("run_1", "tsk_1", "agt_1"));
                bus.emit(started("run_1", "tsk_1", "agt_1"));
                drop(bus);
                let result = match mode {
                    LoopKind::Closure => {
                        run(
                            admitted,
                            async |src| src.events.recv().await,
                            unexpected_lookup,
                            || (None, (!revoked).then_some(&auth), 0),
                            pending(),
                        )
                        .await
                    }
                    LoopKind::SendStream => {
                        run_stream(
                            admitted,
                            unexpected_lookup,
                            || (None, (!revoked).then_some(&auth), 0),
                            pending(),
                        )
                        .await
                    }
                };
                let error = result.expect_err("incomplete or revoked ends with error");
                assert_eq!(error.execution, Execution::NotExecuted, "{mode:?}");
                if revoked {
                    assert_eq!(error.code, ErrorCode::NotPermitted, "{mode:?}");
                    assert!(!error.message.contains("run_1"), "{mode:?} {error:?}");
                    assert!(rx.try_recv().is_err(), "{mode:?}");
                } else {
                    assert_eq!(error.code, ErrorCode::Conflict, "{mode:?}");
                    assert!(error.message.contains("orch logs run_1"), "{mode:?}");
                    let first = rx.try_recv().expect("part 0 precedes incomplete error");
                    assert_eq!(first.n, 0, "{mode:?}");
                    assert!(rx.try_recv().is_err(), "{mode:?}");
                }
            }
        }
    }

    #[tokio::test]
    async fn run_and_run_stream_match_on_authority_timing_cancellation_and_drain() {
        for mode in [LoopKind::Closure, LoopKind::SendStream] {
            // 1. Authority recheck after waiting on a full 16-slot channel (synthetic policy).
            {
                let (connection, mut rx, auth) = owner_connection();
                let served = Served {
                    project: PROJECT,
                    lease: None,
                    now_ms: 0,
                };
                let request =
                    Request::LogsFollow(serde_json::from_value(json!({})).expect("follow args"));
                let bus = EventBus::new();
                let (pending_tx, pending_rx) = tokio::sync::oneshot::channel();
                let valid = Arc::new(std::sync::atomic::AtomicBool::new(true));
                let admitted = admit(&served, &connection, Some(&auth), &request, |_| {
                    Ok(TestSource {
                        events: bus.subscribe(),
                        on_pending: Some(pending_tx),
                    })
                })
                .expect("owner admitted");
                let filler = connection.parts.as_ref().expect("parts channel").clone();
                let seed_part = Part {
                    n: 99,
                    kind: PartKind::Event,
                    data: serde_json::value::to_raw_value(&retry("run_fill", 0))
                        .expect("encode filler"),
                };
                for _ in 0..16 {
                    filler.try_send(seed_part.clone()).expect("fill 16 slots");
                }
                bus.emit(retry("run_1", 1));
                let check_valid = Arc::clone(&valid);
                let running = async {
                    match mode {
                        LoopKind::Closure => {
                            let mut admitted = admitted;
                            let mut notify = admitted.events.on_pending.take();
                            run(
                                admitted,
                                async |src| {
                                    let event = src.events.recv().await;
                                    if event.is_some()
                                        && let Some(tx) = notify.take()
                                    {
                                        let _ = tx.send(());
                                    }
                                    event
                                },
                                unexpected_lookup,
                                || {
                                    (
                                        None,
                                        check_valid
                                            .load(std::sync::atomic::Ordering::SeqCst)
                                            .then_some(&auth),
                                        0,
                                    )
                                },
                                pending(),
                            )
                            .await
                        }
                        LoopKind::SendStream => {
                            run_stream(
                                admitted,
                                unexpected_lookup,
                                || {
                                    (
                                        None,
                                        check_valid
                                            .load(std::sync::atomic::Ordering::SeqCst)
                                            .then_some(&auth),
                                        0,
                                    )
                                },
                                pending(),
                            )
                            .await
                        }
                    }
                };
                let driving = async {
                    pending_rx
                        .await
                        .expect("follower reached full channel before revocation");
                    valid.store(false, std::sync::atomic::Ordering::SeqCst);
                    assert_eq!(rx.try_recv().expect("free one slot").n, 99);
                    drop(filler);
                };
                let (result, ()) = tokio::join!(running, driving);
                let error = result.expect_err("revoked after capacity wait refuses");
                assert_eq!(error.code, ErrorCode::NotPermitted, "{mode:?}");
                assert_eq!(error.execution, Execution::NotExecuted, "{mode:?}");
                for _ in 0..15 {
                    assert_eq!(rx.try_recv().expect("only filler parts remain").n, 99);
                }
                assert!(rx.try_recv().is_err(), "{mode:?}");
            }

            // 2. Cancellation, disconnect (receiver dropped), and drain while idle/stalled.
            for action in ["cancel", "disconnect", "drain"] {
                let (connection, rx, auth) = owner_connection();
                let served = Served {
                    project: PROJECT,
                    lease: None,
                    now_ms: 0,
                };
                let request =
                    Request::LogsFollow(serde_json::from_value(json!({})).expect("follow args"));
                let bus = EventBus::new();
                let admitted = admit(&served, &connection, Some(&auth), &request, |_| {
                    Ok(TestSource {
                        events: bus.subscribe(),
                        on_pending: None,
                    })
                })
                .expect("owner admitted");
                let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
                let running = async {
                    let stopping = async {
                        let _ = stop_rx.await;
                    };
                    match mode {
                        LoopKind::Closure => {
                            run(
                                admitted,
                                async |src| src.events.recv().await,
                                unexpected_lookup,
                                || (None, Some(&auth), 0),
                                stopping,
                            )
                            .await
                        }
                        LoopKind::SendStream => {
                            run_stream(
                                admitted,
                                unexpected_lookup,
                                || (None, Some(&auth), 0),
                                stopping,
                            )
                            .await
                        }
                    }
                };
                let driving = async {
                    match action {
                        "cancel" => {
                            connection.cancel_observation();
                            (Some(rx), Some(stop_tx))
                        }
                        "disconnect" => {
                            drop(rx);
                            (None, Some(stop_tx))
                        }
                        _ => {
                            let _ = stop_tx.send(());
                            (Some(rx), None)
                        }
                    }
                };
                let (result, _kept) = tokio::join!(running, driving);
                result.expect("cancellation, disconnect and drain end cleanly");
                assert_eq!(bus.subscriber_count(), 0, "{mode:?} {action}");
            }
        }
    }
}
