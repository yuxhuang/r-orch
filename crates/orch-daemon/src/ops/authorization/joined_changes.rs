//! Inactive admission for a change executed by the joined owner. The caller,
//! request and admission time are fixed before asking the owner for a write.

#[path = "../agent_changes.rs"]
pub(super) mod agent_changes;

use std::future::Future;
use std::sync::{Arc, atomic::AtomicBool};

use orch_core::ids::IdGenerator;
use orch_core::store::attention::DiskSubject;
use orch_core::store::{self, Caller, StoreError, UnitOfWork, WriteWork};
use orch_domain::Task;
use orch_engine::NativeReadError;
use orch_engine::disk_floor::FilesystemSpace;
use orch_infra::sqlite::WriteAttempt;
use orch_infra::storage::Paths;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::handshake::CallerKind;
use orch_proto::ops::{OpClass, Request};
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::revision::Versioned;

use super::session::{Authenticated, Served, enter};
use super::{OpContext, Subject, refusal, work_admission};
use crate::ops::protocol3::{
    Executed, execute_change_with, refuse, settle_change_attempt, store_error_with_execution,
};
use crate::ops::task_changes::{EditError, LocalTaskChange, LocalTaskCreate};
use crate::ops::write_evidence;

mod attachments;
pub(super) use attachments::attaches;
#[cfg(target_os = "linux")]
pub(super) use attachments::ordinary::publish_paths;
mod cancel;
mod registry;
pub(super) mod staging;

pub(super) mod attention;
pub(super) mod context;
pub(super) mod controls;
pub(super) mod database;
pub(super) mod documents;
pub(super) mod host_settings;
pub(super) mod settings;

#[path = "../goal_changes.rs"]
mod goal_changes;

pub(super) mod maintenance;

#[path = "../message_changes.rs"]
mod message_changes;

#[path = "../team_changes.rs"]
mod team_changes;

mod templates;

pub(super) struct AdmittedChange {
    caller: Caller,
    request: RequestFrame3,
    now_ms: i64,
    cancelled: Arc<AtomicBool>,
    session: u64,
    /// What the session declared itself to be. It narrows and never admits.
    client: CallerKind,
    peer_paths: Option<Paths>,
}

impl AdmittedChange {
    pub(super) fn admit(
        served: &Served<'_>,
        connection: &OpContext,
        authenticated: Option<&Authenticated>,
        request: &RequestFrame3,
    ) -> Result<Self, ErrorBody> {
        if !matches!(request.req.class(), OpClass::Mutate | OpClass::Destructive) {
            return Err(refuse("this operation is not a change"));
        }
        enter(
            served,
            connection,
            authenticated,
            Subject::Request(&request.req),
            |authority| Self {
                caller: authority.caller.clone(),
                request: request.clone(),
                now_ms: served.now_ms,
                cancelled: Arc::clone(&connection.cancelled),
                session: connection.session_id,
                client: connection.session.caller.kind,
                peer_paths: None,
            },
        )
    }

    /// Supply the served project's registry only for the qualified routes.
    pub(super) fn with_peer_paths(mut self, paths: Paths) -> Self {
        self.peer_paths = Some(paths);
        self
    }

    /// A result of `None` marks a request outside the private local cut. It
    /// opens no writer and gives the unfinished peer/attachment routes no authority.
    pub(super) async fn run_local_task_edit<F>(
        self,
        write: impl FnOnce(Caller, WriteWork) -> F,
    ) -> Result<Option<Executed>, ErrorBody>
    where
        F: Future<Output = Result<WriteAttempt, NativeReadError>>,
    {
        let Some(change) = LocalTaskChange::prepare(&self.request.req).await else {
            return Ok(None);
        };
        let expected = self.request.expected_revision;
        let (refused, mut detail) = tokio::sync::oneshot::channel();
        let outcome = self
            .run(write, move |unit| {
                reported(change.apply(unit, expected), refused)
            })
            .await;
        diagnosed(outcome, detail.try_recv().ok()).map(Some)
    }

    /// Inactive assignment for both local and offline peer addresses. Paths
    /// come from the served runtime, and peer observation precedes the writer.
    pub(super) async fn run_complete_task_assignment<F>(
        self,
        paths: &Paths,
        write: impl FnOnce(Caller, WriteWork) -> F,
    ) -> Result<Option<Executed>, ErrorBody>
    where
        F: Future<Output = Result<WriteAttempt, NativeReadError>>,
    {
        self.run_prepared_task_assignment(
            async |request| LocalTaskChange::prepare_complete_assignment(request, paths).await,
            write,
        )
        .await
    }

    pub(super) async fn run_prepared_task_assignment<F>(
        self,
        prepare: impl AsyncFnOnce(&orch_proto::ops::Request) -> Option<LocalTaskChange>,
        write: impl FnOnce(Caller, WriteWork) -> F,
    ) -> Result<Option<Executed>, ErrorBody>
    where
        F: Future<Output = Result<WriteAttempt, NativeReadError>>,
    {
        let Some(change) = prepare(&self.request.req).await else {
            return Ok(None);
        };
        let expected = self.request.expected_revision;
        let (refused, mut detail) = tokio::sync::oneshot::channel();
        let outcome = self
            .run(write, move |unit| {
                reported(change.apply(unit, expected), refused)
            })
            .await;
        diagnosed(outcome, detail.try_recv().ok()).map(Some)
    }

    /// Consume a transferred task definition only after session admission and
    /// the transfer-key exclusion. The authored edit still runs in its own unit.
    pub(super) async fn run_task_definition_transfer<F>(
        self,
        staging: &staging::StagingChanges,
        write: impl FnOnce(Caller, WriteWork) -> F,
    ) -> Result<Option<Executed>, ErrorBody>
    where
        F: Future<Output = Result<WriteAttempt, NativeReadError>>,
    {
        use crate::ops::protocol3::change_key;

        let orch_proto::ops::Request::TaskDefinitionApply(args) = &self.request.req else {
            return Ok(None);
        };
        let input = &args.definition.input;
        if input.input_transfer.is_none() {
            return Ok(None);
        }
        change_key(&self.caller, &self.request)?;
        let document = documents::read(staging, self.session, &self.cancelled, input).await?;
        let change = LocalTaskChange::transferred_definition(
            args.id.clone(),
            args.definition.clone(),
            Ok(document),
        );
        let expected = self.request.expected_revision;
        let (refused, mut detail) = tokio::sync::oneshot::channel();
        let result = self
            .run(write, move |unit| {
                reported(change.apply(unit, expected), refused)
            })
            .await;
        diagnosed(result, detail.try_recv().ok()).map(Some)
    }

    /// `task.create`, with the same `None` for a request outside the cut.
    /// `ids` supplies the task id and `sample` the daemon's disk measurement
    /// (R85): new work is refused under the floor, a stored key still answers.
    pub(super) async fn run_local_task_create<F>(
        self,
        ids: Arc<dyn IdGenerator>,
        sample: impl AsyncFnMut(DiskSubject) -> Result<FilesystemSpace, StoreError>,
        write: impl FnOnce(Caller, WriteWork) -> F,
    ) -> Result<Option<Executed>, ErrorBody>
    where
        F: Future<Output = Result<WriteAttempt, NativeReadError>>,
    {
        let Some(mut create) =
            LocalTaskCreate::prepare(&self.request.req, self.peer_paths.is_some())
        else {
            return Ok(None);
        };
        create.observe_peer(self.peer_paths.as_ref()).await;
        let shortage = if work_admission::adds_work(&self.request.req) {
            work_admission::measure(&self.caller.project, sample)
                .await
                .err()
        } else {
            None
        };
        let (refused, mut detail) = tokio::sync::oneshot::channel();
        let outcome = self
            .run(write, move |unit| {
                if let Some(shortage) = shortage {
                    return Err(shortage.into_store_error());
                }
                reported(create.apply(unit, ids.as_ref()), refused)
            })
            .await;
        diagnosed(outcome, detail.try_recv().ok()).map(Some)
    }

    /// Inactive owner stop. Peer addresses are held for their own route.
    pub(super) async fn run_agent_stop<F>(
        self,
        stop: impl FnOnce(Caller, String, WriteWork) -> F,
    ) -> Result<Executed, ErrorBody>
    where
        F: Future<Output = Result<WriteAttempt, NativeReadError>>,
    {
        let orch_proto::ops::Request::AgentStop(args) = &self.request.req else {
            return Err(refuse("this operation is not agent.stop"));
        };
        if args.id.contains('@') {
            return Err(refuse("peer agent stop is unavailable"));
        }

        let agent = args.id.to_string();
        let (unverified, mut detail) = tokio::sync::oneshot::channel();
        let result = self
            .run(
                |caller, work| async move {
                    let result = stop(caller, agent, work).await;
                    let error = match &result {
                        Err(NativeReadError::Store(error)) => Some(error),
                        Ok(attempt) => attempt.result.as_ref().err(),
                        _ => None,
                    };
                    if matches!(error, Some(store::StoreError::Backend(
                        orch_core::Error::Domain(orch_domain::DomainError::Other(message))
                    )) if message == NativeReadError::AGENT_STOP_UNVERIFIED)
                    {
                        let _ = unverified.send(());
                    }
                    result
                },
                |_| Ok("null".to_owned()),
            )
            .await;
        match result {
            Err(_) if detail.try_recv().is_ok() => Err(ErrorBody::new(
                ErrorCode::General,
                NativeReadError::AGENT_STOP_UNVERIFIED,
                Execution::Unknown,
            )),
            result => result,
        }
    }

    /// The trusted handler supplies its one unit of work. The joined owner
    /// returns settlement evidence through the same executor as other writes.
    pub(super) async fn run<F>(
        self,
        write: impl FnOnce(Caller, WriteWork) -> F,
        change: impl FnOnce(&mut dyn UnitOfWork) -> store::Result<String> + Send + 'static,
    ) -> Result<Executed, ErrorBody>
    where
        F: Future<Output = Result<WriteAttempt, NativeReadError>>,
    {
        let is_task_create = matches!(self.request.req, Request::TaskCreate(_));
        let write = execute_change_with(
            |caller, work| settled_write(write, caller, work),
            self.caller,
            |_| Ok(()), // The session matrix already admitted this owned request.
            &self.request,
            self.now_ms,
            change,
        );
        let write = Box::pin(async move {
            let executed = write.await?;
            if is_task_create {
                publish_created_task_reply(&executed);
            }
            Ok(executed)
        });
        controls::settle_with_hint(self.request.req.name(), &self.cancelled, write).await
    }
}

#[inline(never)]
fn publish_created_task_reply(executed: &Executed) {
    if let Executed::Applied(reply) = executed
        && let Ok(versioned) = serde_json::from_str::<Versioned<Task>>(reply)
    {
        super::joined_router::publish_task_created(versioned.entity);
    }
}

/// One attempt of the joined owner, classified by its receipt.
async fn settled_write<F>(
    write: impl FnOnce(Caller, WriteWork) -> F,
    caller: Caller,
    work: WriteWork,
) -> Result<(), ErrorBody>
where
    F: Future<Output = Result<WriteAttempt, NativeReadError>>,
{
    let (work, witness) = write_evidence::witnessed(work);
    match write(caller, work).await {
        Ok(attempt) => settle_change_attempt(attempt),
        Err(NativeReadError::NotPermitted) => Err(refusal()),
        Err(NativeReadError::Stopping) => Err(ErrorBody::new(
            ErrorCode::ShuttingDown,
            "daemon is stopping",
            Execution::NotExecuted,
        )),
        Err(NativeReadError::Store(error)) => Err(store_error_with_execution(
            &error,
            witness.without_receipt(),
        )),
    }
}

/// An admitted change that no protocol-2 request names, so no request frame
/// carries it and it takes no key. The receipt and the hint are those of
/// [`AdmittedChange::run`].
pub(super) async fn run_unnamed<F>(
    operation: &str,
    cancelled: &AtomicBool,
    caller: Caller,
    write: impl FnOnce(Caller, WriteWork) -> F,
    change: impl FnOnce(&mut dyn UnitOfWork) -> store::Result<String> + Send + 'static,
) -> Result<Executed, ErrorBody>
where
    F: Future<Output = Result<WriteAttempt, NativeReadError>>,
{
    let admitted = caller.clone();
    let (reply, result) = tokio::sync::oneshot::channel();
    let work: WriteWork = Box::new(move |unit| {
        let outcome = match unit.caller() == &admitted {
            true => Some(change(unit)?),
            false => None,
        };
        let _ = reply.send(outcome);
        Ok(())
    });
    controls::settle_with_hint(operation, cancelled, async {
        settled_write(write, caller, work).await?;
        match result.await {
            Ok(Some(result)) => Ok(Executed::Applied(result)),
            Ok(None) => Err(refusal()),
            Err(_) => Err(ErrorBody::new(
                ErrorCode::General,
                "write completed without its result",
                Execution::Unknown,
            )),
        }
    })
    .await
}

/// Carry a handler's refusal beside the port error that rolls its unit back.
fn reported(
    result: Result<String, EditError>,
    refused: tokio::sync::oneshot::Sender<ErrorBody>,
) -> store::Result<String> {
    match result {
        Ok(result) => Ok(result),
        Err(EditError::Store(error)) => Err(error),
        Err(EditError::Refused(error)) => {
            let _ = refused.send(error);
            Err(StoreError::Unrepresentable)
        }
    }
}

/// Report the handler's diagnostic only after W0 proves rollback.
fn diagnosed(
    outcome: Result<Executed, ErrorBody>,
    detail: Option<ErrorBody>,
) -> Result<Executed, ErrorBody> {
    match outcome {
        Err(error)
            if error.execution == Execution::NotExecuted
                && error.code == ErrorCode::InvalidArguments =>
        {
            Err(detail.map_or(error, |mut detail| {
                detail.execution = Execution::NotExecuted;
                detail
            }))
        }
        other => other,
    }
}
