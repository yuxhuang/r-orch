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
    dyn for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, Result<RunIds, StoreError>> + Send,
>;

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
    let mut check_authority = || {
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
            |authority| *authority.caller == caller,
        )? {
            Ok(())
        } else {
            Err(refusal())
        }
    };
    let cancelled = async {
        while !connection.is_cancelled() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    };
    tokio::pin!(cancelled, stopping);

    let mut n = 0;
    loop {
        tokio::select! {
            biased;
            () = &mut stopping => return Ok(()),
            () = &mut cancelled => return Ok(()),
            () = parts.closed() => return Ok(()),
            step = async {
                let (event, incomplete) = follow_output(next(&mut events)).await;
                if let Some(run) = incomplete {
                    if !LogEventIds::from_incomplete(&run).matches(args) {
                        return Ok(true);
                    }
                    check_authority()?;
                    return Err(incomplete_output(&run));
                }
                let Some(event) = event else {
                    return Ok(false);
                };
                let ids = LogEventIds::from_event(&event);
                if !ids.matches_run(args) {
                    return Ok(true);
                }
                let matched = if let Some(run) = ids.run_for_lookup(args) {
                    check_authority()?;
                    let result = lookup(caller.clone(), lookup_run(run.to_owned())).await;
                    match result {
                        Err(NativeReadError::Stopping) => return Ok(false),
                        Err(error) => return Err(native_error(error)),
                        Ok(found) => found.map_err(|error| native_error(error.into()))?
                            .is_some_and(|(task, agent)| {
                                ids.with_run(&task, &agent).matches_task_and_agent(args)
                            }),
                    }
                } else {
                    ids.matches_task_and_agent(args)
                };
                if !matched {
                    return Ok(true);
                }
                let data = serde_json::value::to_raw_value(event.as_ref())
                    .map_err(|_| invalid("event cannot be encoded"))?;
                let Ok(Ok(permit)) = tokio::time::timeout(WRITE_TIMEOUT, parts.reserve()).await else {
                    connection.cancel_observation();
                    return Ok(false);
                };
                if connection.is_cancelled() {
                    return Ok(false);
                }
                // Capacity can take time to arrive. There is no await
                // between the fresh decision and publishing this part.
                check_authority()?;
                permit.send(Part { n, kind: PartKind::Event, data });
                n += 1;
                Ok(true)
            } => {
                if !step? {
                    return Ok(());
                }
            }
        }
    }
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
}
