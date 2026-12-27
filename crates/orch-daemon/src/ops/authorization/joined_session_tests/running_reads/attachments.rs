//! `task.attachment.read` through the running owner, from attachments invented
//! and stored before it starts.
//!
//! The 64 MiB bound is shown by registration alone: no object here is large.

use super::{
    AdmittedRead, COMMIT, Fixture, NOW, SEEDED_TASK, answer, assert_refused, cli, fixture, frame,
    holder, open_storage, owner, record, served_facts, session, start, stop_and_reopen, task,
    task_row, within, work_state, worker,
};
use crate::ops::OpContext;
use crate::ops::authorization::session::{Authenticated, Served};
use crate::ops::read_reply::ReadReply;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use orch_core::store::{Caller, Entity, EntityKind, Lane, Storage, StorageExt, leases::Lease};
use orch_engine::container::NativeRuntime;
use orch_infra::blob::{BlobHash, BlobReferences, DiskBlobStore, MAX_BLOB_BYTES};
use orch_infra::data_dir::DataDir;
use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
use orch_infra::storage::Paths;
use orch_proto::error::{ErrorBody, ErrorCode};
use orch_proto::frame::MAX_FRAME_BYTES;
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::v3::request::RequestFrame3;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::cell::Cell;
use std::path::PathBuf;

const OTHER: &str = "synthetic-other";
/// The task both projects have under one id.
const FILES: &str = "tsk_files";
const STORED: &[u8] = b"\x00\xffinvented attachment";
/// Over one frame once encoded, so its reply travels in parts.
const LARGE: usize = 2 * 1024 * 1024;

fn attachment(task: &str, name: &str) -> RequestFrame3 {
    frame(
        "task.attachment.read",
        json!({"task_id": task, "filename": name}),
    )
}

fn large() -> Vec<u8> {
    (0..=250u8).cycle().take(LARGE).collect()
}

/// The same task id in both projects, each with its own attachments.
async fn seed(fixture: &Fixture, served: &[(&str, &[u8])], other: &[(&str, &[u8])]) {
    let project = fixture.served.key.as_str();
    let storage = open_storage(&fixture.data);
    for project in [project, OTHER] {
        storage
            .transaction(owner(project), Lane::Entities, |unit| {
                unit.create(Entity::Task(Box::new(task_row(
                    FILES,
                    "Task with files",
                    "todo",
                ))))?;
                Ok(())
            })
            .await
            .expect("the invented task is stored");
    }
    storage.close().await.expect("the seeding storage closes");
    drop(storage);

    let directory =
        DataDir::acquire(&fixture.data, &holder()).expect("seeding released the data directory");
    let disk = DiskBlobStore::open(directory.root()).expect("the blob store opens");
    let mut writer = open_connection(&directory, ConnectionRole::Writer, Synchronous::Normal)
        .expect("the offline fixture writer opens");
    let mut unit = writer.transaction().expect("attachment seeding begins");
    for (project, files) in [(project, served), (OTHER, other)] {
        let references = BlobReferences::new(&disk, project);
        for (name, bytes) in files {
            references
                .store_attachment(&mut unit, FILES, name, bytes, 0)
                .expect("the invented attachment is stored");
        }
    }
    unit.commit().expect("the attachments are committed");
}

/// The object stored for `bytes`.
fn object(fixture: &Fixture, bytes: &[u8]) -> PathBuf {
    let hash = BlobHash::of(bytes).to_string();
    fixture
        .data
        .join("blobs/sha256")
        .join(&hash[..2])
        .join(&hash[2..4])
        .join(&hash)
}

/// [`answer`] for an attachment: the owner of the storage reads it itself.
async fn answer_attachment(
    runtime: &NativeRuntime,
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    request: &RequestFrame3,
    asked: &Cell<usize>,
) -> Result<ReadReply, ErrorBody> {
    AdmittedRead::admit(served, connection, authenticated, request, COMMIT)?
        .run_attachment(|caller, task, name| {
            asked.set(asked.get() + 1);
            runtime.read_attachment(caller, task, name)
        })
        .await
}

/// The result a reply delivers, rebuilt from its lines.
fn delivered(reply: &ReadReply) -> Value {
    let mut parts = Vec::new();
    for line in reply.lines() {
        assert!(line.len() <= MAX_FRAME_BYTES + 1, "every line is one frame");
        let mut frame: Value = serde_json::from_slice(&line).expect("the line is JSON");
        if let Some(data) = frame["part"]["data"].as_str() {
            parts.extend(STANDARD.decode(data).expect("a part holds base64"));
            continue;
        }
        assert_eq!(frame["commit_seq"], COMMIT);
        if parts.is_empty() {
            return frame["ok"].take();
        }
        assert_eq!(frame["ok"]["streamed"], true);
        assert_eq!(frame["ok"]["bytes"], parts.len());
        assert_eq!(
            frame["ok"]["sha256"],
            format!("{:x}", Sha256::digest(&parts))
        );
        return serde_json::from_slice(&parts).expect("the parts are the result");
    }
    panic!("a reply ends with a terminal frame");
}

fn found(name: &str, bytes: &[u8]) -> Value {
    json!({"filename": name, "size": bytes.len(), "data_base64": STANDARD.encode(bytes)})
}

/// What the store charges for a found attachment of `size` bytes: one reply
/// workspace and four times the length of its base64.
fn charged(size: usize) -> usize {
    8 * 1024 * 1024 + 4 * (size.div_ceil(3) * 4)
}

/// Neither project has a run, lease or intent, and its seeded rows are at their
/// first revision. The control then shows that this observation sees a change.
async fn assert_nothing_given_out(fixture: &Fixture) {
    let project = fixture.served.key.as_str();
    let untouched = (
        vec![(FILES.to_owned(), 1), (SEEDED_TASK.to_owned(), 1)],
        0,
        0,
        Some(false),
    );
    let observe = async || {
        let mut state = work_state(&fixture.data, &owner(project)).await;
        state.0.sort();
        state
    };
    assert_eq!(observe().await, untouched);
    let (tasks, runs, leases, _) = work_state(&fixture.data, &owner(OTHER)).await;
    assert_eq!(
        (tasks, runs, leases),
        (vec![(FILES.to_owned(), 1)], 0, 0),
        "the other project"
    );
    {
        let directory =
            DataDir::acquire(&fixture.data, &holder()).expect("reopen after the owner stops");
        let reader = open_connection(&directory, ConnectionRole::Reader, Synchronous::Normal)
            .expect("an offline reader opens");
        for project in [project, OTHER] {
            let intents: i64 = reader
                .query_row(
                    "SELECT count(*) FROM intents WHERE project_id = ?1",
                    [project],
                    |row| row.get(0),
                )
                .expect("the complete intent count is readable");
            assert_eq!(intents, 0, "{project} has a pending or completed intent");
        }
    }

    let caller = owner(project);
    let storage = open_storage(&fixture.data);
    let view = storage
        .read(caller.clone())
        .await
        .expect("the released database is read");
    let row = view
        .get(EntityKind::Task, SEEDED_TASK)
        .await
        .expect("the seeded task is read")
        .expect("the seeded task is stored");
    drop(view);
    storage
        .transaction(caller, Lane::Entities, move |unit| {
            unit.update(row.entity, row.revision)
        })
        .await
        .expect("the control row is rewritten");
    storage.close().await.expect("the control storage closes");
    drop(storage);
    assert_ne!(observe().await, untouched);
}

fn held_lease() -> Lease {
    Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: NOW + 100,
    }
}

async fn exercise_attachment_rows() {
    let fixture = fixture().await;
    seed(
        &fixture,
        &[("a.bin", STORED), ("empty.bin", b"")],
        &[
            ("a.bin", b"other project's bytes"),
            ("theirs.bin", b"only there"),
        ],
    )
    .await;
    // 1.0 files under the same names, and one that only they have.
    let files = Paths::new(fixture.root.path())
        .task_attachments_dir(FILES)
        .expect("a valid task attachment directory");
    std::fs::create_dir_all(&files).expect("the 1.0 attachment directory is created");
    let decoys = [files.join("a.bin"), files.join("file-only.bin")];
    for decoy in &decoys {
        std::fs::write(decoy, b"decoy").expect("the decoy is written");
    }

    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.as_str();
    let connection = cli();
    let owner_record = record(&connection, owner(project), None);
    let held = held_lease();
    let task_record = record(
        &connection,
        Caller {
            project: project.into(),
            ..task()
        },
        Some(held.clone()),
    );
    let asked = Cell::new(0);

    // The task reads another task's attachment, as in 1.0, up to the very end
    // of its lease.
    for (authenticated, lease, now_ms) in [
        (&owner_record, None, NOW),
        (&task_record, Some(&held), NOW),
        (&task_record, Some(&held), held.expires_at),
    ] {
        let read = async |request: RequestFrame3| {
            answer_attachment(
                &runtime,
                &served_facts(project, lease, now_ms),
                &connection,
                Some(authenticated),
                &request,
                &asked,
            )
            .await
        };
        for (name, bytes) in [("a.bin", STORED), ("empty.bin", &b""[..])] {
            let reply = read(attachment(FILES, name))
                .await
                .expect("the stored attachment is read");
            assert_eq!(delivered(&reply), found(name, bytes), "{name}");
            let charge = reply.charge().expect("a found attachment is charged");
            assert_eq!(charge.num_permits(), charged(bytes.len()), "{name}");
        }
        for (task, name, message) in [
            (FILES, "theirs.bin", "attachment not found"),
            (FILES, "file-only.bin", "attachment not found"),
            (FILES, "absent.bin", "attachment not found"),
            (SEEDED_TASK, "a.bin", "attachment not found"),
            ("tsk_absent", "a.bin", "entity not found"),
        ] {
            let error = read(attachment(task, name))
                .await
                .expect_err("nothing is stored under the name");
            assert_eq!(
                (error.code, error.message.as_str()),
                (ErrorCode::NotFound, message),
                "{task} {name}"
            );
        }
    }
    assert_eq!(asked.get(), 3 * 7, "each read asked the owner once");
    for decoy in &decoys {
        assert_eq!(
            std::fs::read(decoy).expect("the decoy is still there"),
            b"decoy"
        );
    }
    stop_and_reopen(runtime, &fixture.data).await;
    assert_nothing_given_out(&fixture).await;
}

#[test]
fn a_running_joined_owner_answers_attachment_reads_from_its_own_rows() {
    within(exercise_attachment_rows);
}

async fn exercise_damaged_attachments() {
    const SHORT: &[u8] = b"to be truncated";
    const FLIPPED: &[u8] = b"to be rewritten";
    const GONE: &[u8] = b"to be removed";
    const AT_LIMIT: &[u8] = b"registered at the limit";
    const OVER: &[u8] = b"registered over the limit";
    let fixture = fixture().await;
    seed(
        &fixture,
        &[
            ("short.bin", SHORT),
            ("flipped.bin", FLIPPED),
            ("gone.bin", GONE),
            ("at-limit.bin", AT_LIMIT),
            ("over.bin", OVER),
        ],
        &[],
    )
    .await;
    std::fs::write(object(&fixture, SHORT), &SHORT[1..]).expect("the object is truncated");
    let other_bytes: Vec<u8> = FLIPPED.iter().map(|byte| byte ^ 1).collect();
    std::fs::write(object(&fixture, FLIPPED), other_bytes).expect("the object is rewritten");
    std::fs::remove_file(object(&fixture, GONE)).expect("the object is removed");
    assert_eq!(MAX_BLOB_BYTES, 67_108_864, "the literals below");
    {
        let directory = DataDir::acquire(&fixture.data, &holder())
            .expect("seeding released the data directory");
        let writer = open_connection(&directory, ConnectionRole::Writer, Synchronous::Normal)
            .expect("the offline fixture writer opens");
        let project = fixture.served.key.as_str();
        let at_limit = BlobHash::of(AT_LIMIT).to_string();
        let over = BlobHash::of(OVER).to_string();
        assert_eq!(
            writer
                .execute(
                    "UPDATE blobs SET size = 67108864 WHERE project_id = ?1 AND sha256 = ?2",
                    [project, at_limit.as_str()],
                )
                .expect("the registration is set to the limit"),
            1
        );
        assert_eq!(
            writer
                .execute(
                    "UPDATE blobs SET size = 67108865 WHERE project_id = ?1 AND sha256 = ?2",
                    [project, over.as_str()],
                )
                .expect("the registration is set over the limit"),
            1
        );
    }

    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.as_str();
    let connection = cli();
    let owner_record = record(&connection, owner(project), None);
    let asked = Cell::new(0);
    for (name, code, message) in [
        (
            "short.bin",
            ErrorCode::General,
            "the stored attachment does not have its registered size",
        ),
        (
            "flipped.bin",
            ErrorCode::General,
            "the stored attachment does not match its hash",
        ),
        (
            "gone.bin",
            ErrorCode::General,
            "the stored attachment has no readable object",
        ),
        // The limit itself is admitted: its object is then found too short.
        (
            "at-limit.bin",
            ErrorCode::General,
            "the stored attachment does not have its registered size",
        ),
        (
            "over.bin",
            ErrorCode::InvalidArguments,
            "attachment exceeds 64 MiB",
        ),
    ] {
        let reply = answer_attachment(
            &runtime,
            &served_facts(project, None, NOW),
            &connection,
            Some(&owner_record),
            &attachment(FILES, name),
            &asked,
        )
        .await;
        let error = reply.expect_err("the stored attachment gives no bytes");
        assert_eq!(
            (error.code, error.message.as_str()),
            (code, message),
            "{name}"
        );
    }
    assert_eq!(asked.get(), 5);
    stop_and_reopen(runtime, &fixture.data).await;
    assert_nothing_given_out(&fixture).await;
}

#[test]
fn a_running_joined_owner_sends_no_byte_of_a_damaged_or_oversized_attachment() {
    within(exercise_damaged_attachments);
}

async fn exercise_attachment_refusals() {
    let fixture = fixture().await;
    seed(&fixture, &[("a.bin", STORED)], &[("a.bin", STORED)]).await;
    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.as_str();
    let connection = cli();
    let other_connection = cli();
    let mcp = session(CallerKind::Mcp, SessionMode::Normal);
    let held = held_lease();
    let newer = Lease {
        epoch: 2,
        ..held.clone()
    };
    let expired = Lease {
        expires_at: NOW - 1,
        ..held.clone()
    };
    let another_run = Lease {
        run: "run_2".into(),
        ..held.clone()
    };
    let in_project = |caller: Caller| Caller {
        project: project.into(),
        ..caller
    };
    let owner_record = record(&connection, owner(project), None);
    let worker_record = record(&connection, in_project(worker()), None);
    let foreign_record = record(&connection, owner(OTHER), None);
    let unbound_task = record(&connection, in_project(task()), None);
    let bound_task = record(&connection, in_project(task()), Some(held.clone()));
    let others_record = record(&other_connection, owner(project), None);
    let mcp_record = record(&mcp, owner(project), None);
    let asked = Cell::new(0);
    let request = attachment(FILES, "a.bin");

    for (what, served_project, lease, on, authenticated) in [
        ("a worker", project, None, &connection, Some(&worker_record)),
        (
            "another project's owner",
            project,
            None,
            &connection,
            Some(&foreign_record),
        ),
        (
            "another served project",
            OTHER,
            None,
            &connection,
            Some(&owner_record),
        ),
        (
            "a task with no lease",
            project,
            None,
            &connection,
            Some(&unbound_task),
        ),
        (
            "an older epoch",
            project,
            Some(&newer),
            &connection,
            Some(&bound_task),
        ),
        (
            "an expired lease",
            project,
            Some(&expired),
            &connection,
            Some(&bound_task),
        ),
        (
            "another run's lease",
            project,
            Some(&another_run),
            &connection,
            Some(&bound_task),
        ),
        (
            "another connection's record",
            project,
            None,
            &connection,
            Some(&others_record),
        ),
        ("an MCP session", project, None, &mcp, Some(&mcp_record)),
        ("no record", project, None, &connection, None),
    ] {
        let reply = answer_attachment(
            &runtime,
            &served_facts(served_project, lease, NOW),
            on,
            authenticated,
            &request,
            &asked,
        )
        .await;
        assert_refused(reply, ErrorCode::NotPermitted, what);
    }

    let served = served_facts(project, None, NOW);
    for name in ["", ".", "..", "/a", "../x", "a/", "a/b"] {
        let error = answer_attachment(
            &runtime,
            &served,
            &connection,
            Some(&owner_record),
            &attachment(FILES, name),
            &asked,
        )
        .await
        .expect_err("the name is not one file");
        assert_eq!(
            (error.code, error.message.as_str()),
            (
                ErrorCode::InvalidArguments,
                "attachment filename must be a single file name"
            ),
            "{name:?}"
        );
    }
    let reply = answer_attachment(
        &runtime,
        &served,
        &connection,
        Some(&owner_record),
        &frame("task.get", json!({"id": FILES})),
        &asked,
    )
    .await;
    assert_refused(reply, ErrorCode::InvalidArguments, "another operation");
    assert_eq!(asked.get(), 0, "a refused call reads no attachment");

    let reply = answer(
        &served,
        &connection,
        Some(&owner_record),
        &request,
        &asked,
        |caller, work| runtime.read(caller, work),
    )
    .await;
    assert_refused(reply, ErrorCode::InvalidArguments, "a lent snapshot");
    assert_eq!(asked.get(), 0, "no snapshot is asked for an attachment");

    // The owner refuses a read for a project it does not serve.
    let reply = AdmittedRead::admit(&served, &connection, Some(&owner_record), &request, COMMIT)
        .expect("the served project's owner may read attachments")
        .run_attachment(|_, task, name| runtime.read_attachment(owner(OTHER), task, name))
        .await;
    assert_refused(reply, ErrorCode::NotPermitted, "another project's read");
    stop_and_reopen(runtime, &fixture.data).await;
    assert_nothing_given_out(&fixture).await;
}

#[test]
fn a_running_joined_owner_is_not_asked_for_a_refused_attachment_read() {
    within(exercise_attachment_refusals);
}

async fn exercise_delivery_after_stop() {
    let fixture = fixture().await;
    let bytes = large();
    seed(&fixture, &[("large.bin", &bytes)], &[]).await;
    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.as_str();
    let connection = cli();
    let owner_record = record(&connection, owner(project), None);
    let asked = Cell::new(0);
    let reply = answer_attachment(
        &runtime,
        &served_facts(project, None, NOW),
        &connection,
        Some(&owner_record),
        &attachment(FILES, "large.bin"),
        &asked,
    )
    .await
    .expect("the large attachment is read");
    let charge = reply.charge().expect("a found attachment is charged");
    assert_eq!(charge.num_permits(), charged(LARGE));

    // An undelivered reply keeps its charge and nothing of the owner.
    stop_and_reopen(runtime, &fixture.data).await;
    assert!(reply.lines().count() > 1, "the result travels in parts");
    // Not `assert_eq!`: a failure must not print the bytes.
    assert!(delivered(&reply) == found("large.bin", &bytes));
    assert_eq!(
        std::sync::Arc::strong_count(&charge),
        2,
        "the reply holds it"
    );
    drop(reply);
    assert_eq!(std::sync::Arc::strong_count(&charge), 1);
    assert_nothing_given_out(&fixture).await;
}

#[test]
fn an_attachment_reply_keeps_its_charge_until_it_is_dropped_even_after_the_stop() {
    within(exercise_delivery_after_stop);
}

async fn exercise_stop_during_a_read() {
    let fixture = fixture().await;
    let bytes = large();
    seed(&fixture, &[("large.bin", &bytes)], &[]).await;
    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.clone();
    let connection = cli();
    let owner_record = record(&connection, owner(&project), None);
    let admitted = AdmittedRead::admit(
        &served_facts(&project, None, NOW),
        &connection,
        Some(&owner_record),
        &attachment(FILES, "large.bin"),
        COMMIT,
    )
    .expect("the owner may read the attachment");
    // The runtime starts each read's job here; nothing has awaited either.
    let kept = runtime.read_attachment(owner(&project), FILES.into(), "large.bin".into());
    let lost = runtime.read_attachment(owner(&project), FILES.into(), "large.bin".into());
    drop(lost);
    // The stop ends with the directory free, so it waited for both jobs.
    stop_and_reopen(runtime, &fixture.data).await;

    // The read had finished, or the stop interrupted it. Never part of it.
    if let Ok(reply) = admitted.run_attachment(|_, _, _| kept).await {
        assert!(delivered(&reply) == found("large.bin", &bytes));
    }
    assert_nothing_given_out(&fixture).await;
}

#[test]
fn a_joined_stop_settles_attachment_reads_in_flight_and_sends_no_part_of_one() {
    within(exercise_stop_during_a_read);
}

async fn exercise_sealed_attachment_read() {
    let fixture = fixture().await;
    seed(&fixture, &[("a.bin", STORED)], &[]).await;
    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.as_str();
    let connection = cli();
    let owner_record = record(&connection, owner(project), None);
    let asked = Cell::new(0);

    assert!(runtime.shutdown().await.workspace_outstanding.is_empty());
    let reply = answer_attachment(
        &runtime,
        &served_facts(project, None, NOW),
        &connection,
        Some(&owner_record),
        &attachment(FILES, "a.bin"),
        &asked,
    )
    .await;
    assert_refused(reply, ErrorCode::ShuttingDown, "a read after the seal");
    assert_eq!(asked.get(), 1);
    stop_and_reopen(runtime, &fixture.data).await;
    assert_nothing_given_out(&fixture).await;
}

#[test]
fn a_sealed_joined_owner_answers_an_attachment_read_as_shutting_down() {
    within(exercise_sealed_attachment_read);
}
