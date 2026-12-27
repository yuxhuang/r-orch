//! Inactive live observation, with a new authority decision before every part.

use std::{future::Future, sync::Arc, time::Duration};

use orch_core::store::{Caller, Entity, EntityKind, ReadSnapshot, StoreError, leases::Lease};
use orch_domain::OrchestratorEvent;
use orch_engine::{NativeReadError, SnapshotWork};
use orch_proto::{
    error::ErrorBody,
    frame::{Part, PartKind, WRITE_TIMEOUT},
    ops::Request,
};

use super::{Authenticated, OpContext, Served, Subject, enter, native_error, refusal};
use crate::ops::{control::LogEventIds, invalid, protocol3::refuse};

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
                let Some(event) = next(&mut events).await else {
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
