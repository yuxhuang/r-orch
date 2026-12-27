//! The inactive protocol 3 reply of `task.attachment.read` (issue 1091; spec R49,
//! R58). It keeps the result of 1.0: file name, size and the bytes in base64.
//! The store reads the task and the attachment from one snapshot, and has given
//! that snapshot back before the bytes are encoded.

use crate::ops::authorization::Authority;
use crate::ops::protocol3::{display_entity_id, permit, read_error};
use crate::ops::read_reply::ReadReply;
use crate::session::MAX_STREAMED_RESULT_BYTES;
use base64::Engine as _;
use orch_infra::blob::MAX_BLOB_BYTES;
use orch_infra::sqlite::{AttachmentDamage, AttachmentRead, SqliteStorage};
use orch_proto::bounded::MAX_ID_BYTES;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::RequestId;
use orch_proto::ops::Request;
use orch_proto::ops::args::TaskAttachmentReadArgs;
use orch_proto::ops::results::AttachmentBytes;
use orch_proto::v3::{request::RequestFrame3, response::OkFrame3};
use serde_json::value::RawValue;
use std::path::{Component, Path};
use tokio::sync::OwnedSemaphorePermit;

/// The longest result there is: the base64 of the largest attachment, a file
/// name of which every byte takes a JSON escape, and the members around them
/// with the widest size.
const LARGEST_RESULT: usize = (MAX_BLOB_BYTES as usize).div_ceil(3) * 4
    + 6 * MAX_ID_BYTES
    + r#"{"filename":"","size":,"data_base64":""}"#.len()
    + 20;
// So every admitted attachment can be sent, and none is refused after encoding.
const _: () = assert!(LARGEST_RESULT <= MAX_STREAMED_RESULT_BYTES);

/// Answer an attachment read using the caller and commit ordinal observed by the
/// dispatcher. The caller and the name are judged before storage is asked.
pub async fn attachment_reply(
    storage: &SqliteStorage,
    authority: &Authority<'_>,
    request: &RequestFrame3,
    observed_commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    permit(authority, request)?;
    let args = attachment_asked(request)?;
    let found = storage
        .read_attachment(authority.caller.clone(), &args.task_id, &args.filename)
        .await
        .map_err(|e| read_error(&e))?;
    attachment_answer(request.id, args, found, observed_commit_seq)
}

/// What an admitted request asks for, judged before storage is asked.
pub(in crate::ops) fn attachment_asked(
    request: &RequestFrame3,
) -> Result<&TaskAttachmentReadArgs, ErrorBody> {
    let Request::TaskAttachmentRead(args) = &request.req else {
        return Err(refused(
            ErrorCode::InvalidArguments,
            "this operation does not read an attachment",
        ));
    };
    single_file_name(&args.filename)?;
    Ok(args)
}

/// The reply to what the store read for `args`, which [`attachment_asked`]
/// returned. The reply keeps the store's charge until it is dropped.
pub(in crate::ops) fn attachment_answer(
    id: RequestId,
    args: &TaskAttachmentReadArgs,
    (read, charge): (AttachmentRead, Option<OwnedSemaphorePermit>),
    observed_commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    let ok = OkFrame3::applied(id, result(&args.filename, read)?, observed_commit_seq);
    ReadReply::new(ok, || {
        format!("attachment of task {}", display_entity_id(&args.task_id))
    })
    .map(|reply| reply.with_charge(charge))
}

/// 1.0's rule, and no separator after the name either: it is one component and
/// that component is all of it.
fn single_file_name(name: &str) -> Result<(), ErrorBody> {
    let mut parts = Path::new(name).components();
    match (parts.next(), parts.next()) {
        (Some(Component::Normal(part)), None) if part == name => Ok(()),
        _ => Err(refused(
            ErrorCode::InvalidArguments,
            "attachment filename must be a single file name",
        )),
    }
}

/// The encoded result, or the refusal. No refusal holds a name, path or hash.
fn result(name: &str, read: AttachmentRead) -> Result<Box<RawValue>, ErrorBody> {
    let bytes = match read {
        AttachmentRead::Found(bytes) => bytes,
        AttachmentRead::NoTask => {
            return Err(refused(ErrorCode::NotFound, "entity not found"));
        }
        AttachmentRead::Missing => {
            return Err(refused(ErrorCode::NotFound, "attachment not found"));
        }
        AttachmentRead::TooLarge => {
            return Err(refused(
                ErrorCode::InvalidArguments,
                "attachment exceeds 64 MiB",
            ));
        }
        AttachmentRead::Damaged(damage) => {
            let message = match damage {
                AttachmentDamage::Registration => {
                    "the stored attachment has no readable registration"
                }
                AttachmentDamage::Object => "the stored attachment has no readable object",
                AttachmentDamage::Size => "the stored attachment does not have its registered size",
                AttachmentDamage::Hash => "the stored attachment does not match its hash",
            };
            return Err(refused(ErrorCode::General, message));
        }
    };
    let result = AttachmentBytes {
        filename: name.to_owned(),
        size: bytes.len() as u64,
        data_base64: base64::engine::general_purpose::STANDARD.encode(&bytes),
    };
    // Do not hold the bytes beside their base64 and its JSON.
    drop(bytes);
    serde_json::value::to_raw_value(&result)
        .map_err(|_| refused(ErrorCode::General, "result could not be encoded"))
}

fn refused(code: ErrorCode, message: &str) -> ErrorBody {
    ErrorBody::new(code, message, Execution::NotExecuted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ops::OpContext;
    use orch_core::store::{Caller, Entity, Lane, Principal, StorageExt};
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::StorageOptions;
    use orch_proto::bounded::Id;
    use orch_proto::handshake::{self, CallerKind, Session, SessionMode};
    use orch_proto::ops::args::TaskGetArgs;
    use serde_json::{Value, json};
    use std::sync::Arc;
    use std::time::Duration;

    const PROJECT: &str = "test-project";
    const TASK: &str = "test-task";
    const AT: &str = "2026-01-10T00:00:00.000Z";

    fn owner(project: &str) -> Caller {
        Caller {
            principal: Principal::Owner {
                identity: "test-owner".into(),
            },
            project: project.into(),
        }
    }

    fn session() -> OpContext {
        OpContext::new(Session {
            caller: handshake::Caller {
                kind: CallerKind::Cli,
                agent_id: None,
                pid: None,
            },
            mode: SessionMode::Normal,
        })
    }

    fn frame(req: Request) -> RequestFrame3 {
        RequestFrame3 {
            id: RequestId(17_u64.try_into().unwrap()),
            key: None,
            req,
            expected_revision: None,
            page: None,
            agent_limit: Default::default(),
        }
    }

    fn read_of(task: &str, name: &str) -> RequestFrame3 {
        frame(Request::TaskAttachmentRead(TaskAttachmentReadArgs {
            task_id: Id::try_from(task).unwrap(),
            filename: Id::try_from(name).unwrap(),
        }))
    }

    fn sqlite() -> (tempfile::TempDir, SqliteStorage) {
        let root = tempfile::tempdir().unwrap();
        let data = DataDir::acquire(
            &root.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: AT.into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .unwrap();
        // No test here is about the idle bound, so a loaded host must not reach it.
        let options = StorageOptions {
            snapshot_idle: Duration::from_secs(60),
            ..StorageOptions::default()
        };
        let storage = SqliteStorage::open(Arc::new(data), options).unwrap();
        (root, storage)
    }

    async fn answer(
        storage: &SqliteStorage,
        project: &str,
        caller: &Caller,
        request: &RequestFrame3,
    ) -> Result<ReadReply, ErrorBody> {
        let session = session();
        let authority = Authority {
            project,
            caller,
            session: Some(&session),
            lease: None,
        };
        attachment_reply(storage, &authority, request, 73).await
    }

    fn refusal(reply: Result<ReadReply, ErrorBody>) -> (ErrorCode, String) {
        let error = reply.expect_err("a refusal");
        assert_eq!(error.execution, Execution::NotExecuted);
        (error.code, error.message.to_string())
    }

    #[tokio::test]
    async fn a_refused_caller_or_a_name_that_is_not_one_file_reaches_no_storage() {
        let (_root, storage) = sqlite();
        // Whatever asks a closed store for a snapshot is told of a storage failure.
        storage.close().await.unwrap();
        let worker = Caller {
            principal: Principal::Worker {
                identity: "test-worker".into(),
            },
            project: PROJECT.into(),
        };
        let task_without_lease = Caller {
            principal: Principal::Task {
                identity: "test-task-identity".into(),
                task: TASK.into(),
                run: "test-run".into(),
                lineage: "test-lineage".into(),
                epoch: 1,
            },
            project: PROJECT.into(),
        };
        for caller in [worker, task_without_lease, owner("other-project")] {
            let reply = answer(&storage, PROJECT, &caller, &read_of(TASK, "a")).await;
            assert_eq!(refusal(reply).0, ErrorCode::NotPermitted);
        }
        for name in ["", ".", "..", "/", "/a", "a/", "a/.", "./a", "a/b", "../a"] {
            let reply = answer(&storage, PROJECT, &owner(PROJECT), &read_of(TASK, name)).await;
            assert_eq!(
                refusal(reply),
                (
                    ErrorCode::InvalidArguments,
                    "attachment filename must be a single file name".to_owned()
                ),
                "{name:?}"
            );
        }
        let other = frame(Request::TaskGet(TaskGetArgs {
            id: Id::try_from(TASK).unwrap(),
        }));
        let reply = answer(&storage, PROJECT, &owner(PROJECT), &other).await;
        assert_eq!(refusal(reply).0, ErrorCode::InvalidArguments);
        // The control: an admitted read does ask the closed store. An
        // uncategorised storage failure does not claim that nothing ran.
        let error = answer(&storage, PROJECT, &owner(PROJECT), &read_of(TASK, "a"))
            .await
            .expect_err("a storage failure");
        assert_eq!(
            (error.code, error.execution, error.message.as_str()),
            (
                ErrorCode::General,
                Execution::Unknown,
                "storage operation failed"
            )
        );
    }

    #[tokio::test]
    async fn an_absent_task_and_an_absent_name_are_not_found_without_a_path() {
        let (_root, storage) = sqlite();
        let task: Entity = serde_json::from_value(json!({"kind": "task", "value": {
            "id": TASK, "title": "test task", "description": "", "status": "todo",
            "priority": 2, "created_at": AT, "updated_at": AT, "attempts": 0, "max_attempts": 3
        }}))
        .unwrap();
        storage
            .transaction(owner(PROJECT), Lane::Entities, move |unit| {
                unit.create(task)
            })
            .await
            .unwrap();
        for (project, task, message) in [
            (PROJECT, TASK, "attachment not found"),
            (PROJECT, "test-Task", "entity not found"),
            ("other-project", TASK, "entity not found"),
        ] {
            let reply = answer(&storage, project, &owner(project), &read_of(task, "a")).await;
            assert_eq!(
                refusal(reply),
                (ErrorCode::NotFound, message.to_owned()),
                "{project} {task}"
            );
        }
        storage.close().await.unwrap();
    }

    fn refusal_of(read: AttachmentRead) -> (ErrorCode, String) {
        let error = result("a", read).expect_err("a refusal");
        (error.code, error.message.to_string())
    }

    #[test]
    fn every_stored_outcome_keeps_its_own_refusal() {
        let damaged = [
            AttachmentDamage::Registration,
            AttachmentDamage::Object,
            AttachmentDamage::Size,
            AttachmentDamage::Hash,
        ]
        .map(|damage| refusal_of(AttachmentRead::Damaged(damage)));
        for (index, (code, message)) in damaged.iter().enumerate() {
            assert_eq!(*code, ErrorCode::General);
            assert!(!damaged[..index].iter().any(|(_, other)| other == message));
        }
        for (read, code, message) in [
            (
                AttachmentRead::NoTask,
                ErrorCode::NotFound,
                "entity not found",
            ),
            (
                AttachmentRead::Missing,
                ErrorCode::NotFound,
                "attachment not found",
            ),
            (
                AttachmentRead::TooLarge,
                ErrorCode::InvalidArguments,
                "attachment exceeds 64 MiB",
            ),
        ] {
            assert_eq!(refusal_of(read), (code, message.to_owned()));
        }
    }

    #[test]
    fn a_result_keeps_the_shape_of_1_0() {
        for (bytes, base64) in [(&b""[..], ""), (&b"\x00\xff"[..], "AP8=")] {
            let body = result("a.bin", AttachmentRead::Found(bytes.to_vec())).unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(body.get()).unwrap(),
                json!({"filename": "a.bin", "size": bytes.len(), "data_base64": base64})
            );
        }
    }

    #[test]
    fn the_largest_attachment_under_the_longest_name_is_sent_in_parts() {
        let name = "\u{1}".repeat(MAX_ID_BYTES);
        let bytes = vec![0xff; MAX_BLOB_BYTES as usize];
        let body = result(&name, AttachmentRead::Found(bytes)).unwrap();
        assert!(body.get().len() <= LARGEST_RESULT);
        let ok = OkFrame3::applied(RequestId(17_u64.try_into().unwrap()), body, 73);
        let reply = ReadReply::new(ok, || "test".into()).unwrap();
        assert!(reply.lines().count() > 1);
    }
}
