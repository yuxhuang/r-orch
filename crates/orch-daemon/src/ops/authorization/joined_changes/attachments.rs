//! Inactive consumer of staged images. The preflight writes no rows. The
//! retained attempt repeats the checks governing the atomic task and key change.
use std::collections::HashSet;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use orch_core::ids::IdGenerator;
use orch_core::store::request_keys::KeyCheck;
use orch_core::store::{self, Caller, Entity, StoreError, UnitOfWork};
use orch_engine::container::AttachmentCustody;
use orch_engine::{NativeReadError, disk_floor::FilesystemSpace};
use orch_infra::data_dir::staging::Staging;
use orch_infra::sqlite::{AttachedWork, PublishedAttachments, WriteAttempt};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::handshake::CallerKind;
use orch_proto::ops::{Request, args::TaskUpdateFieldsArgs};
use orch_proto::v3::revision::Revision;

use super::staging::{StagingChanges, Tickets};
use super::{AdmittedChange, diagnosed, reported, work_admission};
use crate::ops::authorization::joined_reads::native_error;
use crate::ops::authorization::refusal;
use crate::ops::protocol3::{
    Executed, change_key, refuse, settle_change_attempt, store_error_with_execution,
};
use crate::ops::task_changes::{EditError, LocalTaskCreate, attached_edit, reply};
use crate::ops::write_evidence;

pub(super) mod ordinary;
use ordinary::SourceKind;

#[cfg(test)]
mod tests;

/// Whether `request` is a task change that names attachment sources.
pub(in crate::ops::authorization) fn attaches(request: &Request) -> bool {
    let sources = match request {
        Request::TaskCreate(args) => &args.attachments,
        Request::TaskUpdateFields(args) => &args.attachments,
        _ => return false,
    };
    sources.as_ref().is_some_and(|sources| !sources.is_empty())
}

/// What one attached write holds for its request, lent to the job that owns
/// the write. It outlives the request, and an unknown outcome parks it.
struct Custody {
    tickets: Option<Tickets>,
    _key: Option<Box<dyn Send>>,
}

impl AttachmentCustody for Custody {
    fn settled(self: Box<Self>, committed: bool) {
        if let Some(tickets) = self.tickets {
            tickets.settle(committed);
        }
    }
}

#[derive(Clone)]
enum AttachedTask {
    Create(Box<LocalTaskCreate>),
    Update(TaskUpdateFieldsArgs, Option<Revision>),
}

impl AttachedTask {
    fn validate(&self, unit: &dyn UnitOfWork, names: Vec<String>) -> Result<(), EditError> {
        match self {
            Self::Create(create) => create.clone().prepare_task(unit, names).map(|_| ()),
            Self::Update(args, expected) => attached_edit(unit, args, *expected, names).map(|_| ()),
        }
    }

    fn apply(
        self,
        unit: &mut dyn UnitOfWork,
        ids: &dyn IdGenerator,
        names: Vec<String>,
    ) -> Result<(String, String), EditError> {
        match self {
            Self::Create(create) => create.apply_with_names(unit, ids, names),
            Self::Update(args, expected) => {
                let (task, revision) = attached_edit(unit, &args, expected, names)?;
                let written = unit.update(Entity::Task(task), revision)?;
                let Entity::Task(task) = written.entity else {
                    return Err(StoreError::Unrepresentable.into());
                };
                Ok((task.id.clone(), reply(&task, written.revision)?))
            }
        }
    }
}

impl AdmittedChange {
    ///
    /// `scratch` names the ticket namespaces. `publish` takes the bytes of
    /// staged tickets; `open_sources` opens ordinary sources itself and is not
    /// called for a list of tickets.
    #[expect(
        clippy::too_many_arguments,
        reason = "each runtime seam of one attached change is passed by itself"
    )]
    pub(in crate::ops::authorization) async fn run_attached_task<P, O, W, A>(
        self,
        staging: &Arc<StagingChanges>,
        scratch: &Staging,
        ids: Arc<dyn IdGenerator>,
        sample: impl AsyncFnMut(store::attention::DiskSubject) -> Result<FilesystemSpace, StoreError>,
        preflight_write: impl Fn(Caller, Vec<String>, AttachedWork) -> W,
        publish: impl FnOnce(Caller, Vec<(String, Vec<u8>)>) -> P,
        open_sources: impl FnOnce(Caller, Vec<(String, PathBuf)>, Arc<AtomicBool>) -> O,
        attached: impl FnOnce(
            Caller,
            PublishedAttachments,
            AttachedWork,
            Box<dyn AttachmentCustody>,
        ) -> A,
    ) -> Result<Option<Executed>, ErrorBody>
    where
        P: Future<Output = Result<PublishedAttachments, NativeReadError>>,
        O: Future<Output = Result<Result<PublishedAttachments, ErrorBody>, NativeReadError>>,
        W: Future<Output = Result<WriteAttempt, NativeReadError>>,
        A: Future<Output = Result<WriteAttempt, NativeReadError>>,
    {
        let (mut task, paths) = match &self.request.req {
            Request::TaskCreate(args) => {
                let Some(paths) = args.attachments.as_ref().filter(|paths| !paths.is_empty())
                else {
                    return Ok(None);
                };
                let Some(create) = LocalTaskCreate::with_assignee(args, self.peer_paths.is_some())
                else {
                    return Ok(None);
                };
                (AttachedTask::Create(Box::new(create)), paths)
            }
            Request::TaskUpdateFields(args) => {
                let Some(paths) = args.attachments.as_ref().filter(|paths| !paths.is_empty())
                else {
                    return Ok(None);
                };
                (
                    AttachedTask::Update(args.clone(), self.request.expected_revision),
                    paths,
                )
            }
            _ => return Ok(None),
        };
        let session = self.session;
        let key = change_key(&self.caller, &self.request)?;
        let paths: Vec<_> = paths
            .iter()
            .map(|path| path.clone().into_path_buf())
            .collect();
        // Lexical only: neither step opens, looks up or consumes a source.
        let (ticket_root, transfer_root) = scratch
            .namespaces()
            .map_err(|_| refuse("attachment staging is unavailable"))?;
        // A source refusal is for new work only: a recorded key answers first.
        let kind = ordinary::classify(&paths, &ticket_root, &transfer_root);
        let names = match &kind {
            Ok(SourceKind::Ordinary) => {
                // A declared client kind only narrows: the matrix has already
                // admitted the owner.
                // The CLI declares Agent when it runs with attribution.
                if !matches!(
                    self.client,
                    CallerKind::Cli | CallerKind::Mcp | CallerKind::Agent
                ) {
                    return Err(refusal());
                }
                ordinary::ordinary_names(&paths)
            }
            Ok(SourceKind::Ticket) => names(&paths),
            Err(error) => Err(error.clone()),
        };
        let classified = kind.is_ok();
        if names.is_ok()
            && let AttachedTask::Create(create) = &mut task
        {
            create.observe_peer(self.peer_paths.as_ref()).await;
        }

        let shortage = work_admission::measure(&self.caller.project, sample)
            .await
            .err();
        let (preflight, checked) = tokio::sync::oneshot::channel();
        let (refused, mut detail) = tokio::sync::oneshot::channel();
        let now = self.now_ms;
        let candidate = task.clone();
        let proposed = names.clone();
        let preflight_key = key.clone();
        let attempt = preflight_write(
            self.caller.clone(),
            names.clone().unwrap_or_default(),
            Box::new(move |unit| {
                let outcome = match preflight_key {
                    Some((scope, op, hash)) => unit.check_request_key(&scope, &op, &hash, now)?,
                    None => KeyCheck::New,
                };
                let target = if outcome == KeyCheck::New {
                    // Sources that cannot be classified are refused before the floor.
                    if let Some(shortage) = shortage.filter(|_| classified) {
                        return Err(shortage.into_store_error());
                    }
                    reported(
                        proposed
                            .map_err(EditError::from)
                            .and_then(|names| candidate.validate(unit, names))
                            .map(|()| String::new()),
                        refused,
                    )?;
                    match candidate {
                        AttachedTask::Update(args, _) => Some(args.id.into_inner()),
                        AttachedTask::Create(_) => None,
                    }
                } else {
                    None
                };
                let _ = preflight.send(outcome);
                Ok(target)
            }),
        )
        .await
        .map_err(before_write_error)?;
        if let Err(error) = settle_change_attempt(attempt) {
            return diagnosed(Err(error), detail.try_recv().ok()).map(Some);
        }
        let mut initial = Some(
            checked
                .await
                .map_err(|_| refuse("attachment preflight lost its result"))?,
        );
        // Recheck a durable New under the reservation before consuming a
        // staged ticket. The first lookup already ran in preflight.
        let (lookup_key, lookup_write) = (&key, &preflight_write);
        let caller = &self.caller;
        let reservation = staging
            .attachment_keys
            .admit(key.as_ref().map(|(scope, _, _)| scope), |scope| {
                let first = initial.take();
                async move {
                    if let Some(check) = first {
                        return Ok(check);
                    }
                    let (_, op, hash) = lookup_key.as_ref().expect("lookup requires a key");
                    let (send, checked) = tokio::sync::oneshot::channel();
                    let (op, hash) = (op.clone(), hash.clone());
                    let attempt = lookup_write(
                        caller.clone(),
                        Vec::new(),
                        Box::new(move |unit| {
                            let outcome = unit.check_request_key(&scope, &op, &hash, now)?;
                            let _ = send.send(outcome);
                            Ok(None)
                        }),
                    )
                    .await
                    .map_err(before_write_error)?;
                    settle_change_attempt(attempt)?;
                    checked
                        .await
                        .map_err(|_| refuse("attachment preflight lost its result"))
                }
            })
            .await?;
        let reservation = match reservation {
            ordinary::KeyAdmission::New(key) => key,
            ordinary::KeyAdmission::Replay(result) => return Ok(Some(result)),
        };
        if self.cancelled.load(Ordering::SeqCst) {
            return Err(ErrorBody::new(
                ErrorCode::Conflict,
                "request cancelled before execution",
                Execution::NotExecuted,
            ));
        }
        let (kind, names) = (kind?, names?);
        // Until the write is submitted, leaving here gives the tickets back.
        let (tickets, files) = match kind {
            SourceKind::Ticket => {
                let (tickets, images) = staging.reserve_images(session, &paths, names.clone())?;
                let files = publish(self.caller.clone(), images)
                    .await
                    .map_err(before_write_error)?;
                (Some(tickets), files)
            }
            SourceKind::Ordinary => {
                let sources = names.iter().cloned().zip(paths).collect();
                let cancelled = Arc::clone(&self.cancelled);
                let files = open_sources(self.caller.clone(), sources, cancelled)
                    .await
                    .map_err(before_write_error)??;
                (None, files)
            }
        };
        let applied = tickets.as_ref().map(Tickets::applied).unwrap_or_default();
        let mut custody = Custody {
            tickets,
            _key: reservation,
        };
        let (target, mut task_id) = tokio::sync::oneshot::channel();
        let (refused, mut detail) = tokio::sync::oneshot::channel();
        let result = self
            .run(
                move |caller, work| {
                    let (work, witness) = write_evidence::witnessed(work);
                    if let Some(tickets) = &mut custody.tickets {
                        tickets.submit(witness);
                    }
                    attached(
                        caller,
                        files,
                        Box::new(move |unit| {
                            work(unit)?;
                            Ok(task_id.try_recv().ok())
                        }),
                        Box::new(custody),
                    )
                },
                move |unit| {
                    let result = task.apply(unit, ids.as_ref(), names).map(|(id, reply)| {
                        applied.store(true, Ordering::SeqCst);
                        let _ = target.send(id);
                        reply
                    });
                    reported(result, refused)
                },
            )
            .await;
        diagnosed(result, detail.try_recv().ok()).map(Some)
    }
}

fn names(paths: &[PathBuf]) -> Result<Vec<String>, ErrorBody> {
    let mut seen = HashSet::new();
    paths
        .iter()
        .map(|path| {
            if !path.is_absolute() {
                return Err(refuse("attachment source paths must be absolute"));
            }
            let name = Path::file_name(path)
                .and_then(|name| name.to_str())
                .ok_or_else(|| refuse("invalid staged attachment name"))?;
            if !seen.insert(name.to_lowercase()) {
                return Err(refuse(&format!("Duplicate attachment name: {name}")));
            }
            Ok(name.to_owned())
        })
        .collect()
}

fn before_write_error(error: NativeReadError) -> ErrorBody {
    match error {
        NativeReadError::Store(error) => store_error_with_execution(&error, Execution::NotExecuted),
        other => native_error(other),
    }
}
