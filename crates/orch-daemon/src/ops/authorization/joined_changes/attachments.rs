//! Inactive consumer of staged images. The preflight writes no rows. The
//! retained attempt repeats the checks governing the atomic task and key change.
use std::collections::HashSet;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, atomic::Ordering};

use orch_core::ids::IdGenerator;
use orch_core::store::request_keys::KeyCheck;
use orch_core::store::{self, Caller, Entity, StoreError, UnitOfWork};
use orch_engine::{NativeReadError, NativeRuntime, disk_floor::FilesystemSpace};
use orch_infra::sqlite::{AttachedWork, PublishedAttachments, WriteAttempt};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::{Request, args::TaskUpdateFieldsArgs};
use orch_proto::v3::revision::Revision;

use super::{AdmittedChange, diagnosed, reported, staging::StagingChanges, work_admission};
use crate::ops::authorization::joined_reads::native_error;
use crate::ops::protocol3::{
    Executed, change_key, refuse, settle_change_attempt, store_error_with_execution,
};
use crate::ops::task_changes::{EditError, LocalTaskCreate, attached_edit, reply};

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "ordinary source admission is not wired yet")
)]
pub(super) mod ordinary;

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
    pub(in crate::ops::authorization) async fn run_attached_task<P, W, A>(
        self,
        staging: &StagingChanges,
        ids: Arc<dyn IdGenerator>,
        sample: impl AsyncFnMut(store::attention::DiskSubject) -> Result<FilesystemSpace, StoreError>,
        preflight_write: impl Fn(Caller, Vec<String>, AttachedWork) -> W,
        publish: impl FnOnce(Caller, Vec<(String, Vec<u8>)>) -> P,
        attached: impl FnOnce(Caller, PublishedAttachments, AttachedWork) -> A,
    ) -> Result<Option<Executed>, ErrorBody>
    where
        P: Future<Output = Result<PublishedAttachments, NativeReadError>>,
        W: Future<Output = Result<WriteAttempt, NativeReadError>>,
        A: Future<Output = Result<WriteAttempt, NativeReadError>>,
    {
        let (task, paths) = match &self.request.req {
            Request::TaskCreate(args) => {
                let Some(paths) = args.attachments.as_ref().filter(|paths| !paths.is_empty())
                else {
                    return Ok(None);
                };
                let Some(create) = LocalTaskCreate::local(args) else {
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
        let names = names(&paths);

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
                    if let Some(shortage) = shortage {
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
        let reservation = staging
            .attachment_keys
            .admit(key.as_ref().map(|(scope, _, _)| scope), async |scope| {
                if let Some(check) = initial.take() {
                    return Ok(check);
                }
                let (_, op, hash) = key.as_ref().expect("lookup requires a key");
                let (send, checked) = tokio::sync::oneshot::channel();
                let (scope, op, hash) = (scope.clone(), op.clone(), hash.clone());
                let attempt = preflight_write(
                    self.caller.clone(),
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
        let names = names?;
        // A ticket with an abandoned or uncertain receipt stays in custody
        // until session retirement. Only a confirmed noncommit makes it reusable.
        let images = staging.reserve_images(session, &paths, names.clone())?;
        let files = match publish(self.caller.clone(), images).await {
            Ok(files) => files,
            Err(error) => {
                staging.release_images(session, &paths);
                return Err(before_write_error(error));
            }
        };
        let (target, mut task_id) = tokio::sync::oneshot::channel();
        let (refused, mut detail) = tokio::sync::oneshot::channel();
        let result = self
            .run(
                move |caller, work| {
                    NativeRuntime::with_attachment_key(reservation, async move {
                        attached(
                            caller,
                            files,
                            Box::new(move |unit| {
                                work(unit)?;
                                Ok(task_id.try_recv().ok())
                            }),
                        )
                        .await
                    })
                },
                move |unit| {
                    let result = task.apply(unit, ids.as_ref(), names).map(|(id, reply)| {
                        let _ = target.send(id);
                        reply
                    });
                    reported(result, refused)
                },
            )
            .await;
        match &result {
            Ok(Executed::Applied(_)) => staging.retire_images(session, &paths),
            Ok(Executed::Replayed(_))
            | Err(ErrorBody {
                execution: Execution::NotExecuted,
                ..
            }) => {
                staging.release_images(session, &paths);
            }
            Err(_) => {}
        }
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
