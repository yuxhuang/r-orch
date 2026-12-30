use std::future::Future;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use orch_core::store::{Caller, Entity, EntityKind, Principal, Storage};
use orch_engine::container::OperationBoundary;
use orch_engine::container::commit::{CommitRecord, CommitStore, Publication};
use orch_infra::process::gate::SpawnWork;
use orch_infra::storage::fs_utils;
use orch_proto::error::{ErrorCode, Execution};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::path::WirePath;
use serde_json::{Value, json};
use tokio::sync::watch;

use super::super::super::joined_changes::controls;
use super::super::super::session::{Authenticated, Served};
use super::super::super::tests::session;
use super::super::requests;
use super::super::tests::{
    Refusing, change_error, daemon_over, decoded, frame, joined_session, owner, owner_of,
    run_frame, run_frame_observed, run_frame_with_cancellation, with_database, with_scratch,
};
use super::super::{Connection, Reply, TestBarrier, TestSignal};
use super::{init_parent, prepare_init_files, run_owned_task, stage_template_init_blocking};
use crate::hub::Hub;
use crate::ops::peripheral::prepare_template_init;
use crate::ops::protocol3::Executed;
use crate::ops::{Observations, OpContext};
use crate::session::joined::{self, Answer};

fn reply_json(reply: Reply) -> Value {
    let Reply::Change(line) = reply else {
        panic!("expected change reply envelope");
    };
    serde_json::from_slice(&line).expect("change reply is JSON")
}

fn terminal(answer: Answer) -> Value {
    match answer {
        Answer::Change(line) => serde_json::from_slice(&line).expect("change reply is JSON"),
        Answer::Read(Ok(read)) => {
            let line = read
                .lines()
                .last()
                .expect("read reply has at least one line");
            serde_json::from_slice(&line).expect("read reply is JSON")
        }
        Answer::Read(Err(err)) => json!({"err": err}),
    }
}

fn wire_path(path: &Path) -> Value {
    serde_json::to_value(WirePath::new(path).expect("UTF-8 fixture path")).expect("wire path")
}

fn assert_config_commit(records: &[CommitRecord]) {
    assert_eq!(
        records.len(),
        1,
        "expected one commit publication: {records:?}"
    );
    let stores: Vec<_> = records[0].changes.iter().map(|c| c.store).collect();
    assert_eq!(stores, vec![CommitStore::Config]);
}

fn seed_two_member_template(root: &Path) {
    std::fs::create_dir_all(root.join("agents")).expect("create agents dir");
    std::fs::write(
        root.join("org.yml"),
        r#"{"schema_version":1,"name":"sample","description":"two members","lead":"lead"}"#,
    )
    .expect("write org.yml");
    std::fs::write(
        root.join("agents/lead.yml"),
        r#"{"name":"lead","role":"leads"}"#,
    )
    .expect("write lead.yml");
    std::fs::write(
        root.join("agents/worker.yml"),
        r#"{"name":"worker","role":"builds"}"#,
    )
    .expect("write worker.yml");
}

#[tokio::test]
async fn template_init_handles_minimal_and_builtin_copies_permissions_and_refusals() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let host = with_scratch(root.path());

    // 1. Minimal init without --from creates a valid single-lead team with 0600 files.
    let minimal_dir = root.path().join("templates/minimal");
    let (minimal_reply, minimal_commits) = run_frame_observed(
        project,
        &host,
        frame(
            "org.template.init",
            &json!({"name": "minimal", "template_dir": wire_path(&minimal_dir)}).to_string(),
        ),
    )
    .await;
    let minimal_body = reply_json(minimal_reply.expect("minimal init succeeds"));
    assert_eq!(minimal_body["ok"]["name"], "minimal", "{minimal_body}");
    assert_eq!(
        minimal_body["ok"]["path"],
        wire_path(&minimal_dir),
        "{minimal_body}"
    );
    assert_config_commit(&minimal_commits);
    assert!(minimal_dir.join("org.yml").is_file());
    assert!(minimal_dir.join("agents/lead.yml").is_file());
    assert_eq!(
        std::fs::metadata(minimal_dir.join("org.yml"))
            .expect("org.yml metadata")
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert_eq!(
        std::fs::metadata(minimal_dir.join("agents/lead.yml"))
            .expect("lead.yml metadata")
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert_eq!(
        std::fs::metadata(root.path().join("templates/.template-init.lock"))
            .expect("init lock metadata")
            .permissions()
            .mode()
            & 0o777,
        0o600
    );

    // 2. Copy from builtin:a-team renames org.yml and copies every member and rule.
    let copy_dir = root.path().join("templates/my-team");
    let copy_reply = reply_json(
        run_frame(
            project,
            &host,
            frame(
                "org.template.init",
                &json!({
                    "name": "my-team",
                    "from": "builtin:a-team",
                    "template_dir": wire_path(&copy_dir)
                })
                .to_string(),
            ),
        )
        .await
        .expect("builtin copy init succeeds"),
    );
    assert_eq!(copy_reply["ok"]["name"], "my-team", "{copy_reply}");
    let copied_org: Value = serde_json::from_str(
        &std::fs::read_to_string(copy_dir.join("org.yml")).expect("read copied org.yml"),
    )
    .expect("parse copied org.yml");
    assert_eq!(copied_org["name"], "my-team");
    assert!(
        copy_dir
            .join("agents")
            .read_dir()
            .expect("agents dir")
            .count()
            > 1
    );
    assert!(
        copy_dir
            .join("rules")
            .read_dir()
            .expect("rules dir")
            .count()
            > 0
    );

    // 3. Re-initializing an existing destination refuses without altering it.
    let before = std::fs::read_to_string(minimal_dir.join("org.yml")).expect("read before");
    let (dup_reply, dup_commits) = run_frame_observed(
        project,
        &host,
        frame(
            "org.template.init",
            &json!({
                "name": "minimal",
                "from": "builtin:a-team",
                "template_dir": wire_path(&minimal_dir)
            })
            .to_string(),
        ),
    )
    .await;
    let dup_err = change_error(dup_reply.expect("reply envelope"));
    assert_eq!(dup_err.code, ErrorCode::InvalidArguments);
    assert_eq!(dup_err.execution, Execution::NotExecuted);
    assert!(dup_commits.is_empty());
    assert_eq!(
        std::fs::read_to_string(minimal_dir.join("org.yml")).expect("read after"),
        before
    );

    // 4. Failed init (missing source, hostile name, relative path) leaves no partial destination.
    let ghost_dir = root.path().join("templates/ghost");
    for (args, expected_code) in [
        (
            json!({
                "name": "ghost",
                "from": "user:does-not-exist",
                "template_dir": wire_path(&ghost_dir)
            }),
            ErrorCode::General,
        ),
        (
            json!({
                "name": "Bad_Name",
                "template_dir": wire_path(&ghost_dir)
            }),
            ErrorCode::InvalidArguments,
        ),
        (
            json!({
                "name": "../evil",
                "template_dir": wire_path(&ghost_dir)
            }),
            ErrorCode::InvalidArguments,
        ),
        (
            json!({
                "name": "rel-test",
                "template_dir": {"utf8": "relative/path"}
            }),
            ErrorCode::InvalidArguments,
        ),
    ] {
        let err = change_error(
            run_frame(
                project,
                &host,
                frame("org.template.init", &args.to_string()),
            )
            .await
            .expect("reply envelope"),
        );
        assert_eq!(err.execution, Execution::NotExecuted, "{args}");
        assert_eq!(err.code, expected_code, "{args}: {err:?}");
    }
    assert!(!ghost_dir.exists());

    // 5. Copy from a legacy preset also renames org.yml and keeps members.
    let legacy_dir = root.path().join("templates/legacy-copy");
    let legacy_reply = reply_json(
        run_frame(
            project,
            &host,
            frame(
                "org.template.init",
                &json!({
                    "name": "legacy-copy",
                    "from": "builtin:startup-mvp",
                    "template_dir": wire_path(&legacy_dir)
                })
                .to_string(),
            ),
        )
        .await
        .expect("legacy copy init succeeds"),
    );
    assert_eq!(legacy_reply["ok"]["name"], "legacy-copy", "{legacy_reply}");
    assert!(legacy_dir.join("org.yml").is_file());
    assert!(!host.calls().contains(&"write"));
}

#[tokio::test]
async fn template_agent_delete_handles_valid_malformed_missing_builtin_lead_and_final_member() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let host = with_scratch(root.path());

    // 1. Delete non-lead member removes only that file.
    let dir = root.path().join("two-member");
    seed_two_member_template(&dir);
    let selector = json!({"template_dir": wire_path(&dir)});
    let (del_reply, del_commits) = run_frame_observed(
        project,
        &host,
        frame(
            "org.template.agent.delete",
            &json!({"selector": selector, "agent": "worker"}).to_string(),
        ),
    )
    .await;
    let del_body = reply_json(del_reply.expect("delete succeeds"));
    assert_eq!(del_body["ok"], json!({"deleted": "worker"}), "{del_body}");
    assert_config_commit(&del_commits);
    assert!(!dir.join("agents/worker.yml").exists());
    assert!(dir.join("agents/lead.yml").is_file());
    assert_eq!(
        std::fs::metadata(dir.join(".template.lock"))
            .expect("template lock metadata")
            .permissions()
            .mode()
            & 0o777,
        0o600
    );

    // 2. Deleting a missing member fails with NotExecuted and names the missing agent.
    let missing = change_error(
        run_frame(
            project,
            &host,
            frame(
                "org.template.agent.delete",
                &json!({"selector": selector, "agent": "phantom"}).to_string(),
            ),
        )
        .await
        .expect("reply envelope"),
    );
    assert_eq!(missing.code, ErrorCode::InvalidArguments);
    assert_eq!(missing.execution, Execution::NotExecuted);
    assert!(
        missing.message.as_str().contains("phantom"),
        "expected missing member name: {}",
        missing.message.as_str()
    );

    // 3. Deleting the lead or final member fails with NotExecuted and keeps the file.
    let lead_err = change_error(
        run_frame(
            project,
            &host,
            frame(
                "org.template.agent.delete",
                &json!({"selector": selector, "agent": "lead"}).to_string(),
            ),
        )
        .await
        .expect("reply envelope"),
    );
    assert_eq!(lead_err.code, ErrorCode::InvalidArguments);
    assert_eq!(lead_err.execution, Execution::NotExecuted);
    assert!(dir.join("agents/lead.yml").is_file());

    // A solo template refuses deleting its final member and keeps it intact.
    let solo = root.path().join("solo");
    let solo_init = reply_json(
        run_frame(
            project,
            &host,
            frame(
                "org.template.init",
                &json!({"name": "solo", "template_dir": wire_path(&solo)}).to_string(),
            ),
        )
        .await
        .expect("init solo template"),
    );
    assert_eq!(solo_init["ok"]["name"], "solo");
    let solo_err = change_error(
        run_frame(
            project,
            &host,
            frame(
                "org.template.agent.delete",
                &json!({
                    "selector": {"template_dir": wire_path(&solo)},
                    "agent": "lead"
                })
                .to_string(),
            ),
        )
        .await
        .expect("reply envelope"),
    );
    assert_eq!(solo_err.code, ErrorCode::InvalidArguments);
    assert_eq!(solo_err.execution, Execution::NotExecuted);
    assert!(solo.join("agents/lead.yml").is_file());

    // 4. Builtins are read-only and the refusal points at `init`.
    let builtin_err = change_error(
        run_frame(
            project,
            &host,
            frame(
                "org.template.agent.delete",
                &json!({"selector": {"name": "builtin:a-team"}, "agent": "worker"}).to_string(),
            ),
        )
        .await
        .expect("reply envelope"),
    );
    assert_eq!(builtin_err.code, ErrorCode::InvalidArguments);
    assert_eq!(builtin_err.execution, Execution::NotExecuted);
    assert!(
        builtin_err.message.as_str().contains("init"),
        "builtin refusal should point at init: {}",
        builtin_err.message.as_str()
    );

    // 5. A malformed non-lead member can still be deleted so the remaining bundle validates.
    let broken = root.path().join("malformed-member");
    seed_two_member_template(&broken);
    std::fs::write(broken.join("agents/worker.yml"), "not: [valid: yaml\n")
        .expect("corrupt non-lead member");
    let broken_reply = reply_json(
        run_frame(
            project,
            &host,
            frame(
                "org.template.agent.delete",
                &json!({
                    "selector": {"template_dir": wire_path(&broken)},
                    "agent": "worker"
                })
                .to_string(),
            ),
        )
        .await
        .expect("deleting malformed non-lead succeeds"),
    );
    assert_eq!(broken_reply["ok"], json!({"deleted": "worker"}));
    assert!(!broken.join("agents/worker.yml").exists());
    assert!(broken.join("agents/lead.yml").is_file());
    assert!(!host.calls().contains(&"write"));
}

#[tokio::test]
async fn template_writes_refuse_unauthorized_callers_without_touching_files() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let host = with_scratch(root.path());
    let init_dir = root.path().join("unauthorized-init");
    let del_dir = root.path().join("unauthorized-del");
    seed_two_member_template(&del_dir);
    let facts = Served {
        project,
        lease: None,
        now_ms: 0,
    };

    let callers: [(&str, OpContext, Authenticated); 5] = [
        {
            let ctx = session(CallerKind::Cli, SessionMode::ReadOnly);
            let auth = owner(&ctx, project);
            ("readonly", ctx, auth)
        },
        {
            let ctx = session(CallerKind::Mcp, SessionMode::Normal);
            let auth = owner(&ctx, project);
            ("mcp", ctx, auth)
        },
        {
            let ctx = session(CallerKind::Cli, SessionMode::Normal);
            let auth = Authenticated {
                session_id: ctx.session_id,
                caller: Caller {
                    project: project.into(),
                    principal: Principal::Worker {
                        identity: "worker".into(),
                    },
                },
                lease: None,
            };
            ("worker", ctx, auth)
        },
        {
            let ctx = session(CallerKind::Cli, SessionMode::Normal);
            let auth = Authenticated {
                session_id: ctx.session_id,
                caller: Caller {
                    project: project.into(),
                    principal: Principal::Task {
                        identity: "task".into(),
                        task: "tsk_1".into(),
                        run: "run_1".into(),
                        lineage: "lin_1".into(),
                        epoch: 1,
                    },
                },
                lease: None,
            };
            ("task", ctx, auth)
        },
        {
            let ctx = session(CallerKind::Cli, SessionMode::Normal);
            let auth = owner(&ctx, "other-project");
            ("foreign_project", ctx, auth)
        },
    ];

    let hub = Hub::default();
    let observations = Mutex::new(Observations::new());
    let next = std::sync::atomic::AtomicU64::new(1);
    let boundary = Arc::new(OperationBoundary::new());

    for (label, mut base, auth) in callers {
        base.event_output = Some(crate::hub::EventOutput::new(Arc::new(
            tokio::sync::Semaphore::new(1),
        )));
        let connection = Connection::bind(&base, auth, &hub, &observations, &next, "invented")
            .expect("bind test connection");
        for (op, args) in [
            (
                "org.template.init",
                json!({"name": "denied", "template_dir": wire_path(&init_dir)}).to_string(),
            ),
            (
                "org.template.agent.delete",
                json!({"selector": {"template_dir": wire_path(&del_dir)}, "agent": "worker"})
                    .to_string(),
            ),
        ] {
            let call = connection.call(facts, &boundary, frame(op, &args), None);
            let error = call
                .run(&host, &host)
                .await
                .expect_err("unauthorized caller must be refused");
            assert_eq!(error.code, ErrorCode::NotPermitted, "{label}:{op}");
            assert_eq!(error.execution, Execution::NotExecuted, "{label}:{op}");
        }
    }
    assert!(host.calls().is_empty());
    assert!(!init_dir.exists());
    assert!(del_dir.join("agents/worker.yml").is_file());
    assert!(!del_dir.join(".template.lock").exists());
    assert_eq!(boundary.current_commit_seq(), 0);
}

#[tokio::test]
async fn template_writes_ignore_request_keys_and_never_replay_or_write_rows() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let host = with_scratch(root.path());

    let init_dir = root.path().join("keyed-init");
    let init_keyed = decoded(
        &json!({
            "id": 1,
            "key": "template_init_key_01234567",
            "req": {
                "op": "org.template.init",
                "args": {"name": "keyed-init", "template_dir": wire_path(&init_dir)}
            }
        })
        .to_string(),
    );
    assert!(init_keyed.effective_key().is_none());
    let first = reply_json(
        run_frame(project, &host, init_keyed.clone())
            .await
            .expect("first init succeeds"),
    );
    assert_eq!(first["ok"]["name"], "keyed-init");
    assert_ne!(first["replayed"], true);
    let repeat_err = change_error(
        run_frame(project, &host, init_keyed)
            .await
            .expect("repeat init runs again and finds existing destination"),
    );
    assert_eq!(repeat_err.code, ErrorCode::InvalidArguments);
    assert_eq!(repeat_err.execution, Execution::NotExecuted);

    let del_dir = root.path().join("keyed-del");
    seed_two_member_template(&del_dir);
    let del_keyed = decoded(
        &json!({
            "id": 2,
            "key": "template_delete_key_012345",
            "req": {
                "op": "org.template.agent.delete",
                "args": {
                    "selector": {"template_dir": wire_path(&del_dir)},
                    "agent": "worker"
                }
            }
        })
        .to_string(),
    );
    assert!(del_keyed.effective_key().is_none());
    let first_del = reply_json(
        run_frame(project, &host, del_keyed.clone())
            .await
            .expect("first delete succeeds"),
    );
    assert_eq!(first_del["ok"]["deleted"], "worker");
    assert_ne!(first_del["replayed"], true);
    let repeat_del_err = change_error(
        run_frame(project, &host, del_keyed)
            .await
            .expect("repeat delete runs again and finds missing member"),
    );
    assert_eq!(repeat_del_err.code, ErrorCode::InvalidArguments);
    assert_eq!(repeat_del_err.execution, Execution::NotExecuted);
    assert!(!host.calls().contains(&"write"));
}

fn has_staging_leftover(parent: &Path) -> bool {
    std::fs::read_dir(parent)
        .expect("read template parent directory")
        .any(|entry| {
            entry
                .expect("directory entry")
                .file_name()
                .to_string_lossy()
                .starts_with(".template-init-")
        })
}

fn assert_lock_held(path: &Path) {
    let probe = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("open lock file for contention check");
    assert!(
        matches!(probe.try_lock(), Err(std::fs::TryLockError::WouldBlock)),
        "expected lock {} to be held",
        path.display()
    );
}

fn assert_lock_free(path: &Path) {
    let probe = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("open lock file for release check");
    probe
        .try_lock()
        .expect("expected lock to be free after cancellation or stop");
}

#[tokio::test]
async fn template_lock_contention_does_not_stall_project_and_cancel_during_delete_lock_writes_nothing()
 {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let host = with_database(root.path());
    let storage = Arc::clone(host.storage.as_ref().expect("invented database"));
    let host = Arc::new(host);
    let daemon = daemon_over(project, owner_of(project), &host);
    let (base, _channel) = joined_session();
    let mut requests = requests::bind(&base, &daemon).expect("bind invented owner");

    // 1. Held `.template-init.lock` does not stall unrelated project writes;
    // the context write succeeds and reads back while the init request is
    // actively driven and contended after real `WouldBlock`.
    let templates_parent = root.path().join("init-contend");
    std::fs::create_dir_all(&templates_parent).expect("create init parent");
    let init_lock_path = templates_parent.join(".template-init.lock");
    let held_init = std::fs::File::create(&init_lock_path).expect("create init lock");
    held_init.lock().expect("hold init lock");

    let init_signal = TestSignal::new();
    *host.lock_would_block.lock().expect("lock_would_block") = Some(Arc::clone(&init_signal));

    let dest = templates_parent.join("queued");
    let waiting_init = tokio::spawn(joined::Requests::accept(
        &mut requests,
        frame(
            "org.template.init",
            &json!({"name": "queued", "template_dir": wire_path(&dest)}).to_string(),
        ),
    ));
    let contended = tokio::time::timeout(Duration::from_secs(2), init_signal.wait())
        .await
        .expect("init reached contended .template-init.lock WouldBlock");
    assert_eq!(contended, init_lock_path);
    assert!(
        !waiting_init.is_finished(),
        "init stays contended on .template-init.lock"
    );

    let seq_before_init_ctx = daemon.boundary.current_commit_seq();
    let unrelated = terminal(
        tokio::time::timeout(
            Duration::from_secs(2),
            joined::Requests::accept(
                &mut requests,
                decoded(
                    &json!({
                        "id": 2,
                        "req": {
                            "op": "context.set",
                            "args": {"key": "during_init", "value": "persisted_init"}
                        }
                    })
                    .to_string(),
                ),
            ),
        )
        .await
        .expect("project write passes gate during init lock wait"),
    );
    assert_eq!(unrelated["id"], 2, "{unrelated}");
    assert!(unrelated.get("err").is_none(), "{unrelated}");
    assert!(unrelated.get("ok").is_some(), "{unrelated}");
    assert!(
        daemon.boundary.current_commit_seq() > seq_before_init_ctx,
        "{unrelated}"
    );
    let init_read_back = terminal(
        tokio::time::timeout(
            Duration::from_secs(2),
            joined::Requests::accept(
                &mut requests,
                decoded(r#"{"id":3,"req":{"op":"context.get","args":{"key":"during_init"}}}"#),
            ),
        )
        .await
        .expect("context.get passes gate during init lock wait"),
    );
    assert!(init_read_back.get("err").is_none(), "{init_read_back}");
    assert_eq!(
        init_read_back["ok"]["value"], "persisted_init",
        "{init_read_back}"
    );
    let snapshot = storage
        .read(owner_of(project))
        .await
        .expect("read SQLite snapshot while init lock is held");
    let row = snapshot
        .get(EntityKind::Context, "during_init")
        .await
        .expect("query context row")
        .expect("context row persisted during init lock");
    let Entity::Context(entry) = row.entity else {
        panic!("expected context entity");
    };
    assert_eq!(entry.value, "persisted_init");
    drop(snapshot);
    assert!(
        !waiting_init.is_finished(),
        "init still waits while .template-init.lock is held"
    );
    assert!(!dest.exists());

    let seq_before = daemon.boundary.current_commit_seq();
    drop(held_init);
    let init_reply = terminal(
        tokio::time::timeout(Duration::from_secs(10), waiting_init)
            .await
            .expect("init completes after lock release")
            .expect("init task did not panic"),
    );
    assert_eq!(init_reply["ok"]["name"], "queued", "{init_reply}");
    assert!(dest.join("org.yml").is_file());
    assert!(daemon.boundary.current_commit_seq() > seq_before);

    // 2. Held `.template.lock` during delete does not stall unrelated project
    // writes; the context write succeeds and reads back while the delete
    // request is actively driven and contended after real `WouldBlock`, and
    // cancelling aborts cleanly with NotExecuted and no hint.
    let del_dir = root.path().join("del-contend");
    seed_two_member_template(&del_dir);
    let del_lock_path = del_dir.join(".template.lock");
    let held_del = std::fs::File::create(&del_lock_path).expect("create template lock");
    held_del.lock().expect("hold template lock");

    let del_signal = TestSignal::new();
    *host.lock_would_block.lock().expect("lock_would_block") = Some(Arc::clone(&del_signal));

    let waiting_del = tokio::spawn(joined::Requests::accept(
        &mut requests,
        decoded(
            &json!({
                "id": 4,
                "req": {
                    "op": "org.template.agent.delete",
                    "args": {
                        "selector": {"template_dir": wire_path(&del_dir)},
                        "agent": "worker"
                    }
                }
            })
            .to_string(),
        ),
    ));
    let contended = tokio::time::timeout(Duration::from_secs(2), del_signal.wait())
        .await
        .expect("delete reached contended .template.lock WouldBlock");
    assert_eq!(contended, Path::new(".template.lock"));
    assert!(
        !waiting_del.is_finished(),
        "delete stays contended on .template.lock"
    );

    let seq_before_del_ctx = daemon.boundary.current_commit_seq();
    let del_unrelated = terminal(
        tokio::time::timeout(
            Duration::from_secs(2),
            joined::Requests::accept(
                &mut requests,
                decoded(
                    &json!({
                        "id": 5,
                        "req": {
                            "op": "context.set",
                            "args": {"key": "during_delete", "value": "persisted_delete"}
                        }
                    })
                    .to_string(),
                ),
            ),
        )
        .await
        .expect("project write passes gate during delete lock wait"),
    );
    assert_eq!(del_unrelated["id"], 5, "{del_unrelated}");
    assert!(del_unrelated.get("err").is_none(), "{del_unrelated}");
    assert!(del_unrelated.get("ok").is_some(), "{del_unrelated}");
    assert!(
        daemon.boundary.current_commit_seq() > seq_before_del_ctx,
        "{del_unrelated}"
    );
    let del_read_back = terminal(
        tokio::time::timeout(
            Duration::from_secs(2),
            joined::Requests::accept(
                &mut requests,
                decoded(r#"{"id":6,"req":{"op":"context.get","args":{"key":"during_delete"}}}"#),
            ),
        )
        .await
        .expect("context.get passes gate during delete lock wait"),
    );
    assert!(del_read_back.get("err").is_none(), "{del_read_back}");
    assert_eq!(
        del_read_back["ok"]["value"], "persisted_delete",
        "{del_read_back}"
    );
    let snapshot = storage
        .read(owner_of(project))
        .await
        .expect("read SQLite snapshot while delete lock is held");
    let row = snapshot
        .get(EntityKind::Context, "during_delete")
        .await
        .expect("query context row")
        .expect("context row persisted during delete lock");
    let Entity::Context(entry) = row.entity else {
        panic!("expected context entity");
    };
    assert_eq!(entry.value, "persisted_delete");
    drop(snapshot);
    assert!(
        !waiting_del.is_finished(),
        "delete still waits while .template.lock is held"
    );
    assert!(del_dir.join("agents/worker.yml").is_file());

    let seq_before_cancel = daemon.boundary.current_commit_seq();
    let cancel_ack = terminal(
        joined::Requests::accept(
            &mut requests,
            decoded(r#"{"id":7,"req":{"op":"request.cancel","args":{"id":4}}}"#),
        )
        .await,
    );
    assert!(cancel_ack.get("err").is_none(), "{cancel_ack}");
    let cancelled = terminal(
        tokio::time::timeout(Duration::from_secs(2), waiting_del)
            .await
            .expect("cancelled delete exits lock wait promptly")
            .expect("delete task did not panic"),
    );
    assert_eq!(cancelled["err"]["code"], "conflict", "{cancelled}");
    assert_eq!(cancelled["err"]["execution"], "not_executed", "{cancelled}");
    drop(held_del);
    assert_lock_free(&del_lock_path);
    assert!(del_dir.join("agents/worker.yml").is_file());
    assert_eq!(daemon.boundary.current_commit_seq(), seq_before_cancel);

    drop(requests);
    drop(daemon);
    drop(host);
    storage.close().await.expect("close invented database");
}

#[tokio::test]
async fn template_init_cancel_and_stop_under_competing_lock_leave_destination_absent_without_hint()
{
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let parent = root.path().join("init-boundaries");
    std::fs::create_dir_all(&parent).expect("create init parent");
    let lock_file = parent.join(".template-init.lock");

    // 1. Connection retirement while waiting on competing `.template-init.lock`.
    let dest_retire = parent.join("retired-init");
    let host = Arc::new(with_scratch(root.path()));
    let daemon = daemon_over(project, owner_of(project), &host);
    let commits = Arc::new(Mutex::new(Vec::<CommitRecord>::new()));
    let captured = Arc::clone(&commits);
    daemon.boundary.set_publisher(Some(Arc::new(move |pubn| {
        if let Publication::Commit(record) = pubn {
            captured.lock().expect("commits lock").push(record.clone());
        }
    })));
    let retire_signal = TestSignal::new();
    *host.lock_would_block.lock().expect("lock_would_block") = Some(Arc::clone(&retire_signal));
    let (base, _channel) = joined_session();
    let mut requests = requests::bind(&base, &daemon).expect("bind invented owner");
    let held = fs_utils::mutation_lock(&lock_file)
        .await
        .expect("hold competing init lock");

    let waiting = tokio::spawn(joined::Requests::accept(
        &mut requests,
        frame(
            "org.template.init",
            &json!({"name": "retired-init", "template_dir": wire_path(&dest_retire)}).to_string(),
        ),
    ));
    let contended = tokio::time::timeout(Duration::from_secs(2), retire_signal.wait())
        .await
        .expect("retired init reached WouldBlock");
    assert_eq!(contended, lock_file);
    assert!(!waiting.is_finished(), "init waits on competing lock");
    joined::Requests::retire(&mut requests);

    let reply = terminal(
        tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .expect("retired init cancels lock wait promptly")
            .expect("retired init task did not panic"),
    );
    assert_eq!(reply["err"]["code"], "conflict", "{reply}");
    assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
    drop(held);
    assert_lock_free(&lock_file);
    assert!(!dest_retire.exists());
    assert!(!has_staging_leftover(&parent));
    assert_eq!(daemon.boundary.current_commit_seq(), 0);
    assert!(commits.lock().expect("commits lock").is_empty());

    // 2. Explicit request.cancel while waiting on competing `.template-init.lock`.
    let dest_cancel = parent.join("cancelled-init");
    let cancel_signal = TestSignal::new();
    *host.lock_would_block.lock().expect("lock_would_block") = Some(Arc::clone(&cancel_signal));
    let (base, _channel) = joined_session();
    let mut requests = requests::bind(&base, &daemon).expect("bind invented owner");
    let held = fs_utils::mutation_lock(&lock_file)
        .await
        .expect("hold competing init lock");
    let waiting = tokio::spawn(joined::Requests::accept(
        &mut requests,
        frame(
            "org.template.init",
            &json!({"name": "cancelled-init", "template_dir": wire_path(&dest_cancel)}).to_string(),
        ),
    ));
    let contended = tokio::time::timeout(Duration::from_secs(2), cancel_signal.wait())
        .await
        .expect("cancelled init reached WouldBlock");
    assert_eq!(contended, lock_file);
    assert!(!waiting.is_finished(), "init waits on competing lock");
    let cancel_ack = terminal(
        joined::Requests::accept(
            &mut requests,
            decoded(r#"{"id":2,"req":{"op":"request.cancel","args":{"id":1}}}"#),
        )
        .await,
    );
    assert!(cancel_ack.get("err").is_none(), "{cancel_ack}");
    let reply = terminal(
        tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .expect("cancelled init exits lock wait promptly")
            .expect("cancelled init task did not panic"),
    );
    assert_eq!(reply["err"]["code"], "conflict", "{reply}");
    assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
    drop(held);
    assert_lock_free(&lock_file);
    assert!(!dest_cancel.exists());
    assert!(!has_staging_leftover(&parent));
    assert_eq!(daemon.boundary.current_commit_seq(), 0);
    assert!(commits.lock().expect("commits lock").is_empty());

    // 3. Stop (sealed SpawnWork + drain) while waiting on competing `.template-init.lock`.
    let dest_stop = parent.join("stopped-init");
    let work = Arc::new(SpawnWork::default());
    let stop_dir = root.path().join("stop-case");
    std::fs::create_dir_all(&stop_dir).expect("create stop data root");
    let mut stop_host = with_scratch(&stop_dir);
    stop_host.discovery_work = Some(Arc::clone(&work));
    let stop_signal = TestSignal::new();
    *stop_host.lock_would_block.lock().expect("lock_would_block") = Some(Arc::clone(&stop_signal));
    let stop_host = Arc::new(stop_host);
    let stop_daemon = daemon_over(project, owner_of(project), &stop_host);
    let stop_commits = Arc::new(Mutex::new(Vec::<CommitRecord>::new()));
    let captured = Arc::clone(&stop_commits);
    stop_daemon
        .boundary
        .set_publisher(Some(Arc::new(move |pubn| {
            if let Publication::Commit(record) = pubn {
                captured.lock().expect("commits lock").push(record.clone());
            }
        })));
    let (stop_tx, drain) = watch::channel(false);
    let (base, _channel) = joined_session();
    let mut requests =
        requests::bind_for_drain_test(&base, &stop_daemon, drain).expect("bind drain test");
    let held = fs_utils::mutation_lock(&lock_file)
        .await
        .expect("hold competing init lock");

    let waiting = tokio::spawn(joined::Requests::accept(
        &mut requests,
        frame(
            "org.template.init",
            &json!({"name": "stopped-init", "template_dir": wire_path(&dest_stop)}).to_string(),
        ),
    ));
    let contended = tokio::time::timeout(Duration::from_secs(2), stop_signal.wait())
        .await
        .expect("stopped init reached WouldBlock");
    assert_eq!(contended, lock_file);
    assert!(!waiting.is_finished(), "init waits on competing lock");
    work.seal();
    stop_tx.send_replace(true);

    let reply = terminal(
        tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .expect("stopped init exits lock wait promptly")
            .expect("stopped init task did not panic"),
    );
    assert_eq!(reply["err"]["code"], "shutting_down", "{reply}");
    assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
    drop(held);
    assert_lock_free(&lock_file);
    assert!(!dest_stop.exists());
    assert!(!has_staging_leftover(&parent));
    assert_eq!(stop_daemon.boundary.current_commit_seq(), 0);
    assert!(stop_commits.lock().expect("commits lock").is_empty());

    // 4. Distinct post-staging under-lock Stop recheck: after contention and
    // lock acquisition, staging finishes and pauses at the pre-handoff barrier
    // while holding `.template-init.lock`; Stop arrives there and the final
    // under-lock check refuses before rename, cleaning staging before release.
    let dest_late = parent.join("late-stop-init");
    let late_dir = root.path().join("late-case");
    std::fs::create_dir_all(&late_dir).expect("create late data root");
    let late_host = with_scratch(&late_dir);
    let late_signal = TestSignal::new();
    let pre_handoff = TestBarrier::new();
    *late_host.lock_would_block.lock().expect("lock_would_block") = Some(Arc::clone(&late_signal));
    *late_host
        .pre_handoff_barrier
        .lock()
        .expect("pre_handoff_barrier") = Some(Arc::clone(&pre_handoff));
    let late_host = Arc::new(late_host);
    let late_daemon = daemon_over(project, owner_of(project), &late_host);
    let late_commits = Arc::new(Mutex::new(Vec::<CommitRecord>::new()));
    let captured = Arc::clone(&late_commits);
    late_daemon
        .boundary
        .set_publisher(Some(Arc::new(move |pubn| {
            if let Publication::Commit(record) = pubn {
                captured.lock().expect("commits lock").push(record.clone());
            }
        })));
    let (base, _channel) = joined_session();
    let mut requests = requests::bind(&base, &late_daemon).expect("bind invented owner");
    let held = fs_utils::mutation_lock(&lock_file)
        .await
        .expect("hold competing init lock");

    let waiting = tokio::spawn(joined::Requests::accept(
        &mut requests,
        frame(
            "org.template.init",
            &json!({"name": "late-stop-init", "template_dir": wire_path(&dest_late)}).to_string(),
        ),
    ));
    let contended = tokio::time::timeout(Duration::from_secs(2), late_signal.wait())
        .await
        .expect("late-stop init reached WouldBlock");
    assert_eq!(contended, lock_file);
    drop(held);

    tokio::time::timeout(Duration::from_secs(2), pre_handoff.wait_arrived())
        .await
        .expect("init reached post-staging pre-handoff barrier under lock");
    assert!(
        !waiting.is_finished(),
        "init paused under lock before rename"
    );
    assert_lock_held(&lock_file);
    assert!(
        has_staging_leftover(&parent),
        "staging directory exists under lock before final check"
    );
    assert!(!dest_late.exists());
    late_host.sealed_staging.store(true, Ordering::SeqCst);
    pre_handoff.release();

    let reply = terminal(
        tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .expect("under-lock stop recheck refuses before rename")
            .expect("late-stop init task did not panic"),
    );
    assert_eq!(reply["err"]["code"], "shutting_down", "{reply}");
    assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
    assert_lock_free(&lock_file);
    assert!(!dest_late.exists());
    assert!(!has_staging_leftover(&parent));
    assert_eq!(late_daemon.boundary.current_commit_seq(), 0);
    assert!(late_commits.lock().expect("commits lock").is_empty());

    // 5. Dropping caller future after real lock contention leaves destination
    // absent after lock release.
    let dest_drop = parent.join("dropped-wait-init");
    let drop_signal = TestSignal::new();
    *host.lock_would_block.lock().expect("lock_would_block") = Some(Arc::clone(&drop_signal));
    let held = fs_utils::mutation_lock(&lock_file)
        .await
        .expect("hold competing init lock");
    let mut dropped = Box::pin(run_frame(
        project,
        &host,
        frame(
            "org.template.init",
            &json!({"name": "dropped-wait-init", "template_dir": wire_path(&dest_drop)})
                .to_string(),
        ),
    ));
    tokio::select! {
        _ = &mut dropped => panic!("init completed while competing lock was held"),
        contended = tokio::time::timeout(Duration::from_secs(2), drop_signal.wait()) => {
            assert_eq!(
                contended.expect("dropped init reached WouldBlock"),
                lock_file
            );
        }
    }
    drop(dropped);
    drop(held);
    assert_lock_free(&lock_file);
    assert!(!dest_drop.exists());
    assert!(!has_staging_leftover(&parent));

    // 6. Held blocking staging interrupted by cancellation without releasing
    // the preparation barrier: cooperative stop flag aborts staging, removes
    // `.template-init-*` before releasing `.template-init.lock`, leaves
    // destination absent and emits zero hints.
    let dest_prep_cancel = parent.join("prep-cancel-init");
    let prep_dir = root.path().join("prep-cancel-case");
    std::fs::create_dir_all(&prep_dir).expect("create prep-cancel data root");
    let prep_host = with_scratch(&prep_dir);
    let prep_barrier = TestBarrier::new();
    *prep_host.prepare_barrier.lock().expect("prepare_barrier") = Some(Arc::clone(&prep_barrier));
    let prep_host = Arc::new(prep_host);
    let prep_daemon = daemon_over(project, owner_of(project), &prep_host);
    let prep_commits = Arc::new(Mutex::new(Vec::<CommitRecord>::new()));
    let captured = Arc::clone(&prep_commits);
    prep_daemon
        .boundary
        .set_publisher(Some(Arc::new(move |pubn| {
            if let Publication::Commit(record) = pubn {
                captured.lock().expect("commits lock").push(record.clone());
            }
        })));
    let (base, _channel) = joined_session();
    let mut requests = requests::bind(&base, &prep_daemon).expect("bind invented owner");
    let waiting = tokio::spawn(joined::Requests::accept(
        &mut requests,
        frame(
            "org.template.init",
            &json!({"name": "prep-cancel-init", "template_dir": wire_path(&dest_prep_cancel)})
                .to_string(),
        ),
    ));
    tokio::time::timeout(Duration::from_secs(2), prep_barrier.wait_arrived())
        .await
        .expect("init reached blocking staging preparation barrier");
    assert!(!waiting.is_finished(), "init held during blocking staging");
    assert_lock_held(&lock_file);
    assert!(
        has_staging_leftover(&parent),
        "staging directory exists while held in blocking staging"
    );

    let cancel_ack = terminal(
        joined::Requests::accept(
            &mut requests,
            decoded(r#"{"id":2,"req":{"op":"request.cancel","args":{"id":1}}}"#),
        )
        .await,
    );
    assert!(cancel_ack.get("err").is_none(), "{cancel_ack}");
    let reply = terminal(
        tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .expect("held blocking staging cancels promptly without barrier release")
            .expect("held blocking staging task did not panic"),
    );
    assert_eq!(reply["err"]["code"], "conflict", "{reply}");
    assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
    assert_lock_free(&lock_file);
    assert!(!dest_prep_cancel.exists());
    assert!(!has_staging_leftover(&parent));
    assert_eq!(prep_daemon.boundary.current_commit_seq(), 0);
    assert!(prep_commits.lock().expect("commits lock").is_empty());

    // 7. Held blocking staging interrupted by Stop without releasing the
    // preparation barrier: cooperative stop flag aborts staging, removes
    // `.template-init-*` before releasing `.template-init.lock`, leaves
    // destination absent and emits zero hints.
    let dest_prep_stop = parent.join("prep-stop-init");
    let prep_stop_dir = root.path().join("prep-stop-case");
    std::fs::create_dir_all(&prep_stop_dir).expect("create prep-stop data root");
    let prep_work = Arc::new(SpawnWork::default());
    let mut prep_stop_host = with_scratch(&prep_stop_dir);
    prep_stop_host.discovery_work = Some(Arc::clone(&prep_work));
    let prep_stop_barrier = TestBarrier::new();
    *prep_stop_host
        .prepare_barrier
        .lock()
        .expect("prepare_barrier") = Some(Arc::clone(&prep_stop_barrier));
    let prep_stop_host = Arc::new(prep_stop_host);
    let prep_stop_daemon = daemon_over(project, owner_of(project), &prep_stop_host);
    let prep_stop_commits = Arc::new(Mutex::new(Vec::<CommitRecord>::new()));
    let captured = Arc::clone(&prep_stop_commits);
    prep_stop_daemon
        .boundary
        .set_publisher(Some(Arc::new(move |pubn| {
            if let Publication::Commit(record) = pubn {
                captured.lock().expect("commits lock").push(record.clone());
            }
        })));
    let (prep_stop_tx, prep_drain) = watch::channel(false);
    let (base, _channel) = joined_session();
    let mut requests = requests::bind_for_drain_test(&base, &prep_stop_daemon, prep_drain)
        .expect("bind prep stop drain test");
    let waiting = tokio::spawn(joined::Requests::accept(
        &mut requests,
        frame(
            "org.template.init",
            &json!({"name": "prep-stop-init", "template_dir": wire_path(&dest_prep_stop)})
                .to_string(),
        ),
    ));
    tokio::time::timeout(Duration::from_secs(2), prep_stop_barrier.wait_arrived())
        .await
        .expect("init reached blocking staging barrier for Stop");
    assert!(!waiting.is_finished(), "init held during blocking staging");
    assert_lock_held(&lock_file);
    assert!(has_staging_leftover(&parent));

    prep_work.seal();
    prep_stop_tx.send_replace(true);
    let reply = terminal(
        tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .expect("held blocking staging stops promptly without barrier release")
            .expect("held blocking staging stop task did not panic"),
    );
    assert_eq!(reply["err"]["code"], "shutting_down", "{reply}");
    assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
    assert_lock_free(&lock_file);
    assert!(!dest_prep_stop.exists());
    assert!(!has_staging_leftover(&parent));
    assert_eq!(prep_stop_daemon.boundary.current_commit_seq(), 0);
    assert!(prep_stop_commits.lock().expect("commits lock").is_empty());
}

#[tokio::test]
async fn template_init_lock_timeout_returns_invalid_arguments_not_executed() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let parent = root.path().join("init-timeout");
    std::fs::create_dir_all(&parent).expect("create init parent");
    let lock_file = parent.join(".template-init.lock");
    let held = fs_utils::mutation_lock(&lock_file)
        .await
        .expect("hold competing init lock");

    let host = with_scratch(root.path());
    let signal = TestSignal::new();
    *host.lock_would_block.lock().expect("lock_would_block") = Some(Arc::clone(&signal));

    let dest = parent.join("timed-out");
    let (reply, commits) = run_frame_observed(
        project,
        &host,
        frame(
            "org.template.init",
            &json!({"name": "timed-out", "template_dir": wire_path(&dest)}).to_string(),
        ),
    )
    .await;
    let contended = tokio::time::timeout(Duration::from_secs(1), signal.wait())
        .await
        .expect("timeout path hit WouldBlock before expiring");
    assert_eq!(contended, lock_file);

    let err = change_error(reply.expect("change returns reply envelope"));
    assert_eq!(err.code, ErrorCode::InvalidArguments);
    assert_eq!(err.execution, Execution::NotExecuted);
    assert!(
        err.message.as_str().contains("Timed out after 5 s locking"),
        "unexpected timeout diagnostic: {}",
        err.message.as_str()
    );
    assert!(commits.is_empty());
    assert!(!dest.exists());
    assert!(!has_staging_leftover(&parent));
    drop(held);
    assert_lock_free(&lock_file);
}

#[tokio::test]
async fn template_writes_refuse_on_cancel_or_stop_and_owned_task_handles_drop_and_loss() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let live = with_scratch(root.path());
    let stopping = Refusing::default();

    let init_dir = root.path().join("stopped-init");
    let del_dir = root.path().join("stopped-del");
    seed_two_member_template(&del_dir);

    for (op, args) in [
        (
            "org.template.init",
            json!({"name": "stopped-init", "template_dir": wire_path(&init_dir)}).to_string(),
        ),
        (
            "org.template.agent.delete",
            json!({"selector": {"template_dir": wire_path(&del_dir)}, "agent": "worker"})
                .to_string(),
        ),
    ] {
        let cancelled = change_error(
            run_frame_with_cancellation(project, &live, frame(op, &args), true)
                .await
                .expect("reply envelope"),
        );
        assert_eq!(cancelled.code, ErrorCode::Conflict, "{op}");
        assert_eq!(cancelled.execution, Execution::NotExecuted, "{op}");

        let stopped = change_error(
            run_frame(project, &stopping, frame(op, &args))
                .await
                .expect("reply envelope"),
        );
        assert_eq!(stopped.code, ErrorCode::ShuttingDown, "{op}");
        assert_eq!(stopped.execution, Execution::NotExecuted, "{op}");
    }
    assert!(!init_dir.exists());
    assert!(del_dir.join("agents/worker.yml").is_file());

    // Dropping caller after init enters owned publication still settles the template cleanly.
    let drop_parent = root.path().join("drop-init");
    std::fs::create_dir_all(&drop_parent).expect("create drop parent");
    let drop_dest = drop_parent.join("settled");
    let init_args =
        serde_json::from_value(json!({"name": "settled", "template_dir": wire_path(&drop_dest)}))
            .expect("valid init args");
    let (destination, bundle) = prepare_template_init(&init_args)
        .await
        .expect("prepare template init");
    let files = prepare_init_files(&bundle)
        .await
        .expect("prepare init files");
    let parent = init_parent(&destination);
    let lock = fs_utils::mutation_lock(&parent.join(".template-init.lock"))
        .await
        .expect("acquire init lock");
    let stop = AtomicBool::new(false);
    let staged = stage_template_init_blocking(parent, destination, files, lock, &stop, None)
        .ok()
        .expect("stage template init");
    let mut publishing = Box::pin(staged.publish());
    let pending =
        std::future::poll_fn(|cx| Poll::Ready(publishing.as_mut().poll(cx).is_pending())).await;
    assert!(pending, "owned publication task has been spawned");
    assert!(!drop_dest.exists());
    drop(publishing);
    tokio::time::timeout(Duration::from_secs(10), async {
        while !drop_dest.join("org.yml").is_file() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("owned init publication task finishes after caller drop");

    // Lost (panicking) owned init task reports Execution::Unknown and advances boundary.
    let records = Arc::new(Mutex::new(Vec::<CommitRecord>::new()));
    let captured = Arc::clone(&records);
    let boundary = Arc::new(OperationBoundary::new());
    boundary.set_publisher(Some(Arc::new(move |publication| {
        if let Publication::Commit(record) = publication {
            captured.lock().expect("records lock").push(record.clone());
        }
    })));
    let cancelled = AtomicBool::new(false);
    let settled = controls::with_write_hints(&boundary, async {
        controls::settle_external_with_hint("org.template.init", &cancelled, async {
            let lose = true;
            run_owned_task(async move {
                if lose {
                    panic!("simulated lost template init task");
                }
                Ok(())
            })
            .await?;
            Ok(Executed::Applied("null".into()))
        })
        .await
    })
    .await;
    let error = settled.value.expect_err("lost task fails");
    assert_eq!(error.code, ErrorCode::General);
    assert_eq!(error.execution, Execution::Unknown);
    assert_eq!(error.message.as_str(), "template init task failed");
    assert_config_commit(&records.lock().expect("records lock"));
}
