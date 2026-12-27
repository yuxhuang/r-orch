//! Request keys at the dispatcher (spec R45 to R47, R134), inactive: the keyed
//! executor of `orch_daemon::ops::protocol3` against the port's reference storage.

mod protocol3_support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use orch_core::store::request_keys::{KEY_TTL_MS, MAX_RESULT_BYTES};
use orch_core::store::{Entity, StoreError, UnitOfWork};
use orch_daemon::ops::protocol3::{
    Executed, canonical_json, execute_reference_change as execute_change, execute_reference_change,
    request_hash,
};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::v3::request::RequestFrame3;
use protocol3_support::*;
use sha2::{Digest, Sha256};

/// A change that creates the task a `task.assign` names, counting its runs.
fn creating(
    runs: &Arc<AtomicUsize>,
    id: &str,
) -> impl FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<String> + Send + 'static {
    let runs = Arc::clone(runs);
    let id = id.to_owned();
    move |unit| {
        runs.fetch_add(1, Ordering::SeqCst);
        unit.create(Entity::Task(Box::new(task(&id))))?;
        Ok(format!(r#"{{"created":"{id}"}}"#))
    }
}

fn applied(executed: Executed) -> String {
    match executed {
        Executed::Applied(text) => text,
        other => panic!("expected the change to run, got {other:?}"),
    }
}

fn code(error: &ErrorBody) -> (ErrorCode, Execution) {
    (error.code, error.execution)
}

#[tokio::test]
async fn a_repeated_change_runs_once() {
    let storage = Counting::new();
    let me = owner("me", "p");
    let request = keyed(KEY, &assign("tsk_1", "agt_1"));
    let runs = Arc::new(AtomicUsize::new(0));

    let first = execute_change(
        &*storage,
        me.clone(),
        allow,
        &request,
        T0,
        creating(&runs, "tsk_1"),
    )
    .await
    .unwrap();
    let text = applied(first);
    let again = execute_change(
        &*storage,
        me.clone(),
        allow,
        &request,
        T0 + 1,
        creating(&runs, "tsk_1"),
    )
    .await
    .unwrap();

    assert_eq!(
        again,
        Executed::Replayed(Some(text.clone())),
        "the first result, as a replay"
    );
    assert_eq!(runs.load(Ordering::SeqCst), 1, "the change ran once");
    assert_eq!(task_ids(&*storage, &me).await, ["tsk_1"]);
    assert_eq!(revision_of(&*storage, &me, "tsk_1").await, Some(1));
    let ok = again.into_ok(&request, 9).unwrap();
    assert!(ok.replayed && !ok.result_truncated);
    assert_eq!(ok.ok.get(), text);
}

#[tokio::test]
async fn a_reply_lost_before_delivery_is_replayed() {
    let storage = Counting::new();
    let me = owner("me", "p");
    let runs = Arc::new(AtomicUsize::new(0));
    // The reply never reaches the client: the first answer is dropped unseen.
    drop(
        execute_change(
            &*storage,
            me.clone(),
            allow,
            &keyed(KEY, &assign("tsk_1", "agt_1")),
            T0,
            creating(&runs, "tsk_1"),
        )
        .await
        .unwrap(),
    );
    // The client resends the same body with the same key: a new request id on a new connection.
    let resent = RequestFrame3::parse(&format!(
        r#"{{"id":99,"key":"{KEY}","req":{}}}"#,
        assign("tsk_1", "agt_1")
    ))
    .unwrap();
    let again = execute_change(
        &*storage,
        me.clone(),
        allow,
        &resent,
        T0 + 5_000,
        creating(&runs, "tsk_1"),
    )
    .await
    .unwrap();
    assert!(matches!(again, Executed::Replayed(Some(_))));
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    let ok = again.into_ok(&resent, 3).unwrap();
    assert_eq!(ok.id, resent.id, "the answer carries the id of the resend");
}

#[tokio::test]
async fn same_key_with_a_different_body_is_refused() {
    let storage = Counting::new();
    let me = owner("me", "p");
    let runs = Arc::new(AtomicUsize::new(0));
    let first = keyed(KEY, &assign("tsk_1", "agt_1"));
    let text = applied(
        execute_change(
            &*storage,
            me.clone(),
            allow,
            &first,
            T0,
            creating(&runs, "tsk_1"),
        )
        .await
        .unwrap(),
    );
    for other in [
        keyed(KEY, &assign("tsk_1", "agt_2")),
        keyed(KEY, r#"{"op":"task.retry","args":{"id":"tsk_1"}}"#),
    ] {
        let error = execute_change(
            &*storage,
            me.clone(),
            allow,
            &other,
            T0 + 1,
            creating(&runs, "tsk_2"),
        )
        .await
        .unwrap_err();
        assert_eq!(code(&error), (ErrorCode::Conflict, Execution::NotExecuted));
        assert!(
            !error.message.contains(&text),
            "a refusal shows no stored result"
        );
    }
    assert_eq!(runs.load(Ordering::SeqCst), 1, "no refused request ran");
    assert_eq!(task_ids(&*storage, &me).await, ["tsk_1"]);
    // The refusal changed nothing: the original is still replayable.
    let again = execute_change(
        &*storage,
        me,
        allow,
        &first,
        T0 + 2,
        creating(&runs, "tsk_1"),
    )
    .await
    .unwrap();
    assert_eq!(again, Executed::Replayed(Some(text)));
}

#[tokio::test]
async fn key_and_change_commit_together() {
    let storage = Counting::new();
    let me = owner("me", "p");
    let request = keyed(KEY, &assign("tsk_1", "agt_1"));
    let runs = Arc::new(AtomicUsize::new(0));

    // A change that fails after it has written leaves neither the row nor the key.
    let failing = {
        let runs = Arc::clone(&runs);
        move |unit: &mut dyn UnitOfWork| {
            runs.fetch_add(1, Ordering::SeqCst);
            unit.create(Entity::Task(Box::new(task("tsk_1"))))?;
            Err::<String, _>(StoreError::CounterExhausted)
        }
    };
    let error = execute_change(&*storage, me.clone(), allow, &request, T0, failing)
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::General);
    assert!(
        task_ids(&*storage, &me).await.is_empty(),
        "the failed change left no row"
    );

    // So the same key is new: the change runs, and now the row and the key are both there.
    applied(
        execute_change(
            &*storage,
            me.clone(),
            allow,
            &request,
            T0 + 1,
            creating(&runs, "tsk_1"),
        )
        .await
        .unwrap(),
    );
    assert_eq!(runs.load(Ordering::SeqCst), 2);
    assert_eq!(task_ids(&*storage, &me).await, ["tsk_1"]);
    let replay = execute_change(
        &*storage,
        me.clone(),
        allow,
        &request,
        T0 + 2,
        creating(&runs, "tsk_1"),
    )
    .await
    .unwrap();
    assert!(matches!(replay, Executed::Replayed(Some(_))));
    assert_eq!(runs.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_key_expires_after_an_hour() {
    let storage = Counting::new();
    let me = owner("me", "p");
    let request = keyed(KEY, &assign("tsk_1", "agt_1"));
    let runs = Arc::new(AtomicUsize::new(0));
    applied(
        execute_change(
            &*storage,
            me.clone(),
            allow,
            &request,
            T0,
            creating(&runs, "tsk_1"),
        )
        .await
        .unwrap(),
    );

    // One millisecond before the hour is up it is still a replay.
    let before = execute_change(
        &*storage,
        me.clone(),
        allow,
        &request,
        T0 + KEY_TTL_MS - 1,
        creating(&runs, "tsk_2"),
    )
    .await
    .unwrap();
    assert!(matches!(before, Executed::Replayed(_)));
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    // At the hour the key is as good as absent, even though no job has removed it.
    applied(
        execute_change(
            &*storage,
            me.clone(),
            allow,
            &request,
            T0 + KEY_TTL_MS,
            creating(&runs, "tsk_2"),
        )
        .await
        .unwrap(),
    );
    assert_eq!(runs.load(Ordering::SeqCst), 2);
    assert_eq!(task_ids(&*storage, &me).await, ["tsk_1", "tsk_2"]);
}

#[tokio::test]
async fn a_result_over_64_kib_is_not_kept() {
    let storage = Counting::new();
    let me = owner("me", "p");
    let request = keyed(KEY, &assign("tsk_1", "agt_1"));
    let runs = Arc::new(AtomicUsize::new(0));
    let big = format!("\"{}\"", "x".repeat(MAX_RESULT_BYTES));
    assert!(big.len() > MAX_RESULT_BYTES);
    let change = {
        let runs = Arc::clone(&runs);
        let big = big.clone();
        move |_: &mut dyn UnitOfWork| {
            runs.fetch_add(1, Ordering::SeqCst);
            Ok(big)
        }
    };
    // The first caller gets the whole result.
    let first = execute_change(&*storage, me.clone(), allow, &request, T0, change)
        .await
        .unwrap();
    assert_eq!(first, Executed::Applied(big));
    // The replay says that the result was not kept, and runs nothing.
    let again = execute_change(
        &*storage,
        me,
        allow,
        &request,
        T0 + 1,
        creating(&runs, "tsk_9"),
    )
    .await
    .unwrap();
    assert_eq!(again, Executed::Replayed(None));
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    let ok = again.into_ok(&request, 1).unwrap();
    assert_eq!(
        serde_json::to_string(&ok).unwrap(),
        r#"{"id":7,"ok":null,"commit_seq":1,"replayed":true,"result_truncated":true}"#
    );
    // Exactly at the bound it is kept.
    let storage = Counting::new();
    let edge = format!("\"{}\"", "y".repeat(MAX_RESULT_BYTES - 2));
    assert_eq!(edge.len(), MAX_RESULT_BYTES);
    let keep = {
        let edge = edge.clone();
        move |_: &mut dyn UnitOfWork| Ok(edge)
    };
    execute_change(&*storage, owner("me", "p"), allow, &request, T0, keep)
        .await
        .unwrap();
    let again = execute_change(
        &*storage,
        owner("me", "p"),
        allow,
        &request,
        T0 + 1,
        creating(&runs, "tsk_9"),
    )
    .await
    .unwrap();
    assert_eq!(again, Executed::Replayed(Some(edge)));
}

#[tokio::test]
async fn a_key_is_not_shared_across_identity_project_run_or_epoch() {
    let storage = Counting::new();
    let request = keyed(KEY, &assign("tsk_1", "agt_1"));
    let runs = Arc::new(AtomicUsize::new(0));
    let callers = [
        owner("me", "p"),
        owner("you", "p"),                     // another identity
        owner("me", "q"),                      // another project
        task_principal("me", "p", "run_1", 1), // a task, which an owner's scope is not
        task_principal("me", "p", "run_2", 1), // another run
        task_principal("me", "p", "run_1", 2), // another epoch
    ];
    for (n, caller) in callers.iter().enumerate() {
        let first = execute_change(&*storage, caller.clone(), allow, &request, T0, {
            let runs = Arc::clone(&runs);
            move |_: &mut dyn UnitOfWork| {
                runs.fetch_add(1, Ordering::SeqCst);
                Ok(format!("{n}"))
            }
        })
        .await
        .unwrap();
        assert_eq!(
            first,
            Executed::Applied(format!("{n}")),
            "caller {n} did not find another's result"
        );
    }
    assert_eq!(runs.load(Ordering::SeqCst), callers.len());
    // Each finds its own, and only its own.
    for (n, caller) in callers.iter().enumerate() {
        let again = execute_change(
            &*storage,
            caller.clone(),
            allow,
            &request,
            T0 + 1,
            |_: &mut dyn UnitOfWork| Ok("never".into()),
        )
        .await
        .unwrap();
        assert_eq!(
            again,
            Executed::Replayed(Some(format!("{n}"))),
            "caller {n}"
        );
    }
}

#[tokio::test]
async fn lease_fields_in_a_request_are_ignored() {
    // A request has no field for a run or an epoch, in the frame or in the
    // arguments, so a client cannot write itself into another scope (R134).
    for line in [
        format!(
            r#"{{"id":7,"key":"{KEY}","run":"run_1","req":{}}}"#,
            assign("tsk_1", "a")
        ),
        format!(
            r#"{{"id":7,"key":"{KEY}","epoch":3,"req":{}}}"#,
            assign("tsk_1", "a")
        ),
        format!(
            r#"{{"id":7,"key":"{KEY}","req":{{"op":"task.assign","args":{{"id":"t","agent_id":"a","run":"run_1"}}}}}}"#
        ),
        format!(
            r#"{{"id":7,"key":"{KEY}","req":{{"op":"task.assign","args":{{"id":"t","agent_id":"a","epoch":3}}}}}}"#
        ),
        format!(
            r#"{{"id":7,"key":"{KEY}","req":{{"op":"task.assign","args":{{"id":"t","agent_id":"a","identity":"you"}}}}}}"#
        ),
    ] {
        assert!(RequestFrame3::parse(&line).is_err(), "{line}");
    }
    // The scope is the connection's: an owner's key finds a task principal's
    // result for the same identity and project only if the lease says so, and it
    // does not (the previous test), so the one body is two scopes.
    let storage = Counting::new();
    let request = keyed(KEY, &assign("tsk_1", "agt_1"));
    let as_owner = execute_change(
        &*storage,
        owner("me", "p"),
        allow,
        &request,
        T0,
        |_: &mut dyn UnitOfWork| Ok("owner".into()),
    )
    .await
    .unwrap();
    let as_task = execute_change(
        &*storage,
        task_principal("me", "p", "run_1", 1),
        allow,
        &request,
        T0,
        |_: &mut dyn UnitOfWork| Ok("task".into()),
    )
    .await
    .unwrap();
    assert_eq!(
        (as_owner, as_task),
        (
            Executed::Applied("owner".into()),
            Executed::Applied("task".into())
        )
    );
}

#[tokio::test]
async fn a_refused_principal_gets_no_replay() {
    let storage = Counting::new();
    let me = owner("me", "p");
    let request = keyed(KEY, &assign("tsk_1", "agt_1"));
    let runs = Arc::new(AtomicUsize::new(0));
    applied(
        execute_change(
            &*storage,
            me.clone(),
            allow,
            &request,
            T0,
            creating(&runs, "tsk_1"),
        )
        .await
        .unwrap(),
    );
    let touched = storage.touches();

    for (why, refusal) in [
        (
            "not allowed the operation",
            ErrorBody::new(
                ErrorCode::NotPermitted,
                "not permitted",
                Execution::NotExecuted,
            ),
        ),
        (
            "expired or revoked",
            ErrorBody::new(
                ErrorCode::NotPermitted,
                "the lease has expired",
                Execution::NotExecuted,
            ),
        ),
    ] {
        let error = execute_change(
            &*storage,
            me.clone(),
            |_: &orch_core::store::Caller| Err(refusal.clone()),
            &request,
            T0 + 1,
            creating(&runs, "tsk_1"),
        )
        .await
        .unwrap_err();
        assert_eq!(error, refusal, "{why}");
        assert!(
            !error.message.contains("created"),
            "{why}: the refusal does not carry the stored result"
        );
    }
    assert_eq!(
        storage.touches(),
        touched,
        "a refused principal never reaches the lookup"
    );
    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_key_that_does_not_apply_is_ignored() {
    // A read, a control and an excluded operation carry a key and run every time.
    let storage = Counting::new();
    let me = owner("me", "p");
    let runs = Arc::new(AtomicUsize::new(0));
    for req in [
        r#"{"op":"task.get","args":{"id":"t"}}"#,
        r#"{"op":"dispatch.tick","args":{}}"#,
    ] {
        let request = keyed(KEY, req);
        assert!(request.key.is_some() && request.effective_key().is_none());
        for _ in 0..2 {
            let runs = Arc::clone(&runs);
            let ran = execute_change(
                &*storage,
                me.clone(),
                allow,
                &request,
                T0,
                move |_: &mut dyn UnitOfWork| {
                    runs.fetch_add(1, Ordering::SeqCst);
                    Ok("null".into())
                },
            )
            .await
            .unwrap();
            assert!(matches!(ran, Executed::Applied(_)));
        }
    }
    assert_eq!(runs.load(Ordering::SeqCst), 4);
    // And nothing was stored: a unit of work finds no key.
    assert!(task_ids(&*storage, &me).await.is_empty());
}

#[tokio::test]
async fn definition_transfer_keys_are_refused_after_authorization_without_touching_storage() {
    let storage = Counting::new();
    let me = owner("me", "p");
    let runs = Arc::new(AtomicUsize::new(0));
    let denied = ErrorBody::new(
        ErrorCode::NotPermitted,
        "not permitted",
        Execution::NotExecuted,
    );
    for op in ["task.definition.apply", "agent.definition.apply"] {
        let mut request = keyed(
            KEY,
            &format!(
                r#"{{"op":"{op}","args":{{"id":"fixture","definition":{{"kind":"patch","input":{{"format":"json","input_transfer":"fixture-transfer"}}}}}}}}"#
            ),
        );
        let error = execute_change(
            &*storage,
            me.clone(),
            |_| Err(denied.clone()),
            &request,
            T0,
            creating(&runs, "tsk_fixture"),
        )
        .await
        .unwrap_err();
        assert_eq!(error, denied);
        let error = execute_change(
            &*storage,
            me.clone(),
            allow,
            &request,
            T0,
            creating(&runs, "tsk_fixture"),
        )
        .await
        .unwrap_err();
        assert_eq!(
            code(&error),
            (ErrorCode::InvalidArguments, Execution::NotExecuted)
        );
        assert_eq!(storage.touches(), 0);
        assert_eq!(runs.load(Ordering::SeqCst), 0);

        request.key = None;
        // With no key, the same transfer form reaches the executor's change.
        let result = execute_change(&*storage, me.clone(), allow, &request, T0, |_| {
            Ok("null".into())
        })
        .await
        .unwrap();
        assert_eq!(result, Executed::Applied("null".into()));
        assert_eq!(storage.writes.swap(0, Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn a_malformed_scope_is_refused_before_anything_runs() {
    // A task principal without a run or epoch cannot hold a scope (the port's rule).
    let storage = Counting::new();
    let request = keyed(KEY, &assign("tsk_1", "agt_1"));
    for caller in [
        task_principal("me", "p", "", 1),
        task_principal("me", "p", "run_1", 0),
    ] {
        let error = execute_change(
            &*storage,
            caller,
            allow,
            &request,
            T0,
            |_: &mut dyn UnitOfWork| Ok("x".into()),
        )
        .await
        .unwrap_err();
        assert_eq!(
            code(&error),
            (ErrorCode::InvalidArguments, Execution::NotExecuted)
        );
    }
    assert_eq!(storage.writes.load(Ordering::SeqCst), 0);
}

// -- the hash the key is bound to ------------------------------------------

fn hash_of(request: &RequestFrame3) -> String {
    request_hash(request).unwrap()
}

#[test]
fn the_hash_is_sha256_of_the_operation_and_its_canonical_arguments() {
    let request = frame(&assign("tsk_1", "agt_1"));
    let canonical = r#"{"args":{"agent_id":"agt_1","id":"tsk_1"},"op":"task.assign"}"#;
    let expected: String = Sha256::digest(canonical.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_eq!(hash_of(&request), expected);
    assert_eq!(expected.len(), 64);
}

#[test]
fn task_assign_hash_with_revision_keeps_its_existing_bytes() {
    let request = RequestFrame3::parse(
        r#"{"id":1,"req":{"op":"task.assign","args":{"id":"tsk_1","agent_id":"agt_1","expected_revision":3}}}"#,
    )
    .expect("a keyed operation with an expected revision");
    assert_eq!(
        hash_of(&request),
        "ef52332871cf4218d57cf29fe78cd1bb157ac33f89b2f24acf79e0d2377126c5"
    );
}

#[test]
fn field_order_spacing_and_an_explicit_null_do_not_change_the_hash() {
    let a = frame(r#"{"op":"task.list","args":{"status":"todo","goal_id":"g"}}"#);
    let b = frame(
        "{ \"op\" : \"task.list\" , \"args\" : { \"goal_id\" : \"g\" , \"status\" : \"todo\" } }",
    );
    let c = frame(
        r#"{"op":"task.list","args":{"goal_id":"g","status":"todo","limit":5,"cursor":"c"}}"#,
    );
    assert_eq!(hash_of(&a), hash_of(&b));
    // Paging fields are not part of a change's body.
    assert_eq!(hash_of(&a), hash_of(&c));
    let d = frame(r#"{"op":"task.assign","args":{"id":"t","agent_id":"a"}}"#);
    let e =
        frame(r#"{"op":"task.assign","args":{"agent_id":"a","id":"t","expected_revision":null}}"#);
    assert_eq!(hash_of(&d), hash_of(&e));
}

#[test]
fn another_value_operation_or_expected_revision_changes_the_hash_and_the_key_does_not() {
    let base = frame(&assign("tsk_1", "agt_1"));
    let hashes = [
        hash_of(&base),
        hash_of(&frame(&assign("tsk_2", "agt_1"))),
        hash_of(&frame(&assign("tsk_1", "agt_2"))),
        hash_of(&frame(r#"{"op":"task.retry","args":{"id":"tsk_1"}}"#)),
        hash_of(&frame(
            r#"{"op":"task.assign","args":{"id":"tsk_1","agent_id":"agt_1","expected_revision":1}}"#,
        )),
        hash_of(&frame(
            r#"{"op":"task.assign","args":{"id":"tsk_1","agent_id":"agt_1","expected_revision":2}}"#,
        )),
    ];
    for (i, a) in hashes.iter().enumerate() {
        for b in &hashes[i + 1..] {
            assert_ne!(a, b);
        }
    }
    assert_eq!(
        hash_of(&base),
        hash_of(&keyed(KEY, &assign("tsk_1", "agt_1"))),
        "the key is not in the hash"
    );
    assert_eq!(
        hash_of(&base),
        hash_of(&keyed(OTHER_KEY, &assign("tsk_1", "agt_1")))
    );
}

#[test]
fn canonical_json_sorts_every_object_and_keeps_array_order() {
    let value: serde_json::Value =
        serde_json::from_str(r#"{"b":[{"z":1,"a":2},3],"a":{"y":null,"x":"é"}}"#).unwrap();
    assert_eq!(
        canonical_json(&value),
        r#"{"a":{"x":"é","y":null},"b":[{"a":2,"z":1},3]}"#
    );
}

mod sqlite {
    use super::*;
    use orch_core::store::{
        Caller, CommitEvidence, EntityKind, Lane, ReadSnapshot, Record, Storage, WriteWork,
    };
    use orch_daemon::ops::protocol3::{execute_change, update_entity};
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{FailureSource, FatalCause, SqliteStorage, StorageOptions},
    };

    fn data(root: &tempfile::TempDir) -> Arc<DataDir> {
        Arc::new(
            DataDir::acquire(
                &root.path().join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .unwrap(),
        )
    }

    async fn stored(storage: &SqliteStorage, caller: &Caller) -> Option<Record> {
        let snapshot = storage.read(caller.clone()).await.unwrap();
        snapshot.get(EntityKind::Task, "tsk_1").await.unwrap()
    }

    #[tokio::test]
    async fn a_key_replays_only_its_own_scope_after_sqlite_reopen() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let request = keyed(KEY, &assign("tsk_1", "agt_1"));
        let runs = Arc::new(AtomicUsize::new(0));
        // Exercise the storage scopes with synthetic callers on the inactive executor.
        let callers = [
            owner("me", "p"),
            owner("you", "p"),
            owner("me", "q"),
            task_principal("me", "p", "run_1", 1),
            task_principal("me", "p", "run_2", 1),
            task_principal("me", "p", "run_1", 2),
        ];

        for (n, caller) in callers.iter().enumerate() {
            let runs = Arc::clone(&runs);
            let first = execute_change(&storage, caller.clone(), allow, &request, T0, move |_| {
                runs.fetch_add(1, Ordering::SeqCst);
                Ok(n.to_string())
            })
            .await
            .unwrap();
            assert_eq!(first, Executed::Applied(n.to_string()), "scope {caller:?}");
        }
        assert_eq!(runs.load(Ordering::SeqCst), callers.len());
        storage.close().await.unwrap();
        drop(storage);

        let reopened = SqliteStorage::open(data, StorageOptions::default()).unwrap();
        for (n, caller) in callers.iter().enumerate().rev() {
            let runs = Arc::clone(&runs);
            let replay = execute_change(
                &reopened,
                caller.clone(),
                allow,
                &request,
                T0 + 1,
                move |_| {
                    runs.fetch_add(1, Ordering::SeqCst);
                    Ok("null".into())
                },
            )
            .await
            .unwrap();
            assert_eq!(
                replay,
                Executed::Replayed(Some(n.to_string())),
                "scope {caller:?}"
            );
        }
        assert_eq!(runs.load(Ordering::SeqCst), callers.len());
        reopened.close().await.unwrap();
    }

    /// The task each of two contenders' callbacks would create.
    const CONTENDERS: [&str; 2] = ["tsk_a", "tsk_b"];

    /// The durable state at one look: every task id, and the whole stored record
    /// (entity and revision) of each contender's task.
    #[derive(Debug, Clone, PartialEq)]
    struct Durable {
        tasks: Vec<String>,
        rows: [Option<Record>; 2],
    }

    async fn durable(storage: &SqliteStorage, me: &Caller) -> Durable {
        let snapshot = storage.read(me.clone()).await.unwrap();
        Durable {
            tasks: task_ids(storage, me).await,
            rows: [
                snapshot.get(EntityKind::Task, CONTENDERS[0]).await.unwrap(),
                snapshot.get(EntityKind::Task, CONTENDERS[1]).await.unwrap(),
            ],
        }
    }

    /// One observation of one race of two identical keyed requests (one key,
    /// scope and body) sent into one SQLite executor from two tasks released
    /// together, then each sent again to a freshly opened storage over the same data
    /// directory. Every field comes from the same single race, so one test can tie
    /// them together. Nothing here decides or assumes which contender wins, or that
    /// their writes overlap inside the writer.
    #[derive(Debug)]
    struct Raced {
        /// What each contender's send returned during the race.
        sent: [Executed; 2],
        /// How often each contender's own callback ran in all its sends.
        ran: [usize; 2],
        /// The durable state after the race, before the storage was closed.
        raced: Durable,
        /// The durable state right after the reopen, before anything was resent.
        reopened: Durable,
        /// What each contender's resend returned, and how often fresh callbacks
        /// ran for them.
        resent: [Executed; 2],
        ran_again: [usize; 2],
        /// The durable state after both resends.
        replayed: Durable,
    }

    impl Raced {
        /// The contender whose change was applied.
        fn winner(&self) -> usize {
            let applied: Vec<usize> = (0..2)
                .filter(|&n| matches!(self.sent[n], Executed::Applied(_)))
                .collect();
            assert_eq!(applied.len(), 1, "exactly one contender applies: {self:?}");
            applied[0]
        }
    }

    /// How many sends of one request this fixture makes in all, the first included,
    /// while the executor answers each with the explicit refusal that nothing ran.
    const ATTEMPTS: usize = 8;

    /// How sending one request ended, and after how many sends.
    #[derive(Debug)]
    struct Answered {
        result: Result<Executed, ErrorBody>,
        attempts: usize,
    }

    /// Fixture-local tolerance for one explicit refusal; not the client's policy
    /// (the inactive protocol-3 client resends once after a lost reply and returns
    /// a refusal from the daemon as it is). An earlier version of this fixture, which
    /// sent once, was seen to fail with `Overloaded` and `NotExecuted` at the first
    /// send of one contender on a loaded host; its source (the queue, or the writer's
    /// admission deadline) was not established.
    ///
    /// `attempt` makes one send, given the same frame, injected time and callback
    /// counter every time, so the counter adds up over all sends. Only
    /// `Overloaded` with `NotExecuted` is sent again, at once and without waiting,
    /// and only until `ATTEMPTS` sends have been made in all. Each send gets the
    /// executor's own admission window and there is no overall deadline. Whatever
    /// else comes back, including `Overloaded` with `Unknown` or `Completed`, and
    /// the last refusal after the last send, is returned as it is.
    async fn answered<F, Fut>(
        request: &RequestFrame3,
        now: i64,
        runs: &Arc<AtomicUsize>,
        mut attempt: F,
    ) -> Answered
    where
        F: FnMut(RequestFrame3, i64, Arc<AtomicUsize>) -> Fut,
        Fut: std::future::Future<Output = Result<Executed, ErrorBody>>,
    {
        let mut attempts = 0;
        loop {
            attempts += 1;
            let result = attempt(request.clone(), now, Arc::clone(runs)).await;
            match &result {
                Err(error)
                    if attempts < ATTEMPTS
                        && code(error) == (ErrorCode::Overloaded, Execution::NotExecuted) => {}
                _ => return Answered { result, attempts },
            }
        }
    }

    /// One send through the executor; its callback creates `id` and counts in `runs`.
    async fn executed(
        storage: Arc<SqliteStorage>,
        me: Caller,
        id: &'static str,
        request: RequestFrame3,
        now: i64,
        runs: Arc<AtomicUsize>,
    ) -> Result<Executed, ErrorBody> {
        execute_change(&storage, me, allow, &request, now, creating(&runs, id)).await
    }

    fn answer_of(contender: usize, answered: Answered) -> Executed {
        match answered.result {
            Ok(executed) => executed,
            Err(error) => panic!(
                "{}: {error:?} after {} sends",
                CONTENDERS[contender], answered.attempts
            ),
        }
    }

    async fn two_identical_requests_raced_then_reopened() -> Raced {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let storage =
            Arc::new(SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap());
        let me = owner("me", "p");
        let gate = Arc::new(tokio::sync::Barrier::new(2));
        let ran = [Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))];
        let contenders: Vec<_> = (0..2)
            .map(|n| {
                let (storage, gate, counter, me) =
                    (storage.clone(), gate.clone(), ran[n].clone(), me.clone());
                tokio::spawn(async move {
                    let request = keyed(KEY, &assign("tsk_1", "agt_1"));
                    gate.wait().await;
                    answered(&request, T0, &counter, |request, now, runs| {
                        executed(
                            storage.clone(),
                            me.clone(),
                            CONTENDERS[n],
                            request,
                            now,
                            runs,
                        )
                    })
                    .await
                })
            })
            .collect();
        let mut sent = Vec::new();
        for (n, contender) in contenders.into_iter().enumerate() {
            sent.push(answer_of(n, contender.await.unwrap()));
        }
        let raced = durable(&storage, &me).await;
        storage.close().await.unwrap();
        drop(storage);

        let reopened = Arc::new(SqliteStorage::open(data, StorageOptions::default()).unwrap());
        let reopened_state = durable(&reopened, &me).await;
        let ran_again = [Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))];
        let request = keyed(KEY, &assign("tsk_1", "agt_1"));
        let mut resent = Vec::new();
        for n in 0..2 {
            let again = answered(&request, T0 + 1, &ran_again[n], |request, now, runs| {
                executed(
                    reopened.clone(),
                    me.clone(),
                    CONTENDERS[n],
                    request,
                    now,
                    runs,
                )
            })
            .await;
            resent.push(answer_of(n, again));
        }
        let replayed = durable(&reopened, &me).await;
        reopened.close().await.unwrap();
        Raced {
            sent: sent.try_into().unwrap(),
            ran: ran.map(|runs| runs.load(Ordering::SeqCst)),
            raced,
            reopened: reopened_state,
            resent: resent.try_into().unwrap(),
            ran_again: ran_again.map(|runs| runs.load(Ordering::SeqCst)),
            replayed,
        }
    }

    /// R45 to R47 under contention, across a reopen, judged as one: a single race
    /// is observed once and every claim below is about that same race. Exactly one
    /// contender applies and the other replays the winner's exact result; only the
    /// winner's callback ran, once, over all its sends; only the winner's task exists,
    /// at revision 1, as the stored record; the reopened storage shows that same
    /// state before anything is resent; both resends replay the winner's exact result
    /// with no fresh callback; and the state after them is still that same state.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_identical_requests_racing_on_sqlite_apply_once_and_replay_the_winners_result_across_reopen()
     {
        let race = two_identical_requests_raced_then_reopened().await;
        let winner = race.winner();
        let (won, lost) = (CONTENDERS[winner], CONTENDERS[1 - winner]);
        let result = created(won);
        let replay = Executed::Replayed(Some(result.clone()));

        // The race: who applied, and what each was told.
        let mut told = [replay.clone(), replay.clone()];
        told[winner] = Executed::Applied(result);
        assert_eq!(race.sent, told, "{race:?}");
        let mut only_the_winner = [0, 0];
        only_the_winner[winner] = 1;
        assert_eq!(race.ran, only_the_winner, "{race:?}");

        // What the race left: the winner's whole record and nothing of the other.
        let record = race.raced.rows[winner].as_ref().expect("the winner's row");
        assert_eq!(record.entity, Entity::Task(Box::new(task(won))), "{race:?}");
        assert_eq!(record.revision.get(), 1, "{race:?}");
        assert_eq!(race.raced.rows[1 - winner], None, "{lost}: {race:?}");
        assert_eq!(race.raced.tasks, [won], "{race:?}");

        // The reopen, before any resend, and the resends.
        assert_eq!(race.reopened, race.raced, "on reopen: {race:?}");
        assert_eq!(race.resent, [replay.clone(), replay], "{race:?}");
        assert_eq!(race.ran_again, [0, 0], "{race:?}");
        assert_eq!(race.replayed, race.raced, "after both replays: {race:?}");
    }

    /// What a scripted fixture send was given and answered.
    struct Scripted {
        request: RequestFrame3,
        runs: Arc<AtomicUsize>,
        given: Vec<(RequestFrame3, i64, Arc<AtomicUsize>)>,
        answered: Answered,
    }

    /// `answered` against a script: the n-th send gets the n-th reply, and a send
    /// beyond the script fails the test.
    async fn scripted(replies: Vec<Result<Executed, ErrorBody>>) -> Scripted {
        let request = keyed(KEY, &assign("tsk_1", "agt_1"));
        let runs = Arc::new(AtomicUsize::new(0));
        let mut replies = replies.into_iter();
        let mut given = Vec::new();
        let answered = answered(&request, T0, &runs, |frame, now, counter| {
            given.push((frame, now, counter));
            std::future::ready(replies.next().expect("a send beyond the script"))
        })
        .await;
        Scripted {
            request,
            runs,
            given,
            answered,
        }
    }

    fn refused(code: ErrorCode, execution: Execution) -> ErrorBody {
        ErrorBody::new(code, "synthetic refusal", execution)
    }

    fn overloaded() -> ErrorBody {
        refused(ErrorCode::Overloaded, Execution::NotExecuted)
    }

    #[tokio::test]
    async fn the_fixture_returns_a_first_answer_after_one_send() {
        let sends = scripted(vec![Ok(Executed::Applied("x".into()))]).await;

        assert_eq!(
            (sends.answered.result, sends.answered.attempts),
            (Ok(Executed::Applied("x".into())), 1)
        );
    }

    #[tokio::test]
    async fn the_fixture_sends_again_after_a_refusal_that_nothing_ran_and_returns_the_next_answer()
    {
        let sends = scripted(vec![Err(overloaded()), Ok(Executed::Applied("x".into()))]).await;

        assert_eq!(
            (sends.answered.result, sends.answered.attempts),
            (Ok(Executed::Applied("x".into())), 2)
        );
    }

    #[tokio::test]
    async fn every_send_after_a_refusal_carries_the_same_frame_time_and_counter() {
        let sends = scripted(vec![
            Err(overloaded()),
            Err(overloaded()),
            Err(overloaded()),
            Ok(Executed::Replayed(None)),
        ])
        .await;

        assert_eq!(sends.given.len(), 4);
        for (frame, now, counter) in &sends.given {
            assert_eq!(frame, &sends.request, "the exact frame");
            assert_eq!(*now, T0, "the injected time");
            assert!(Arc::ptr_eq(counter, &sends.runs), "the one counter");
        }
    }

    #[tokio::test]
    async fn the_fixture_makes_eight_sends_in_all_when_every_one_is_refused_and_returns_the_last_refusal()
     {
        let sends = scripted((0..ATTEMPTS + 4).map(|_| Err(overloaded())).collect()).await;

        assert_eq!(ATTEMPTS, 8);
        assert_eq!(
            (sends.given.len(), sends.answered.attempts),
            (8, 8),
            "the eighth refusal is the last send"
        );
        assert_eq!(sends.answered.result, Err(overloaded()));
    }

    #[tokio::test]
    async fn the_fixture_returns_every_other_error_at_the_first_send() {
        for error in [
            refused(ErrorCode::Overloaded, Execution::Unknown),
            refused(ErrorCode::Overloaded, Execution::Completed),
            refused(ErrorCode::Conflict, Execution::NotExecuted),
            refused(ErrorCode::StorageUnavailable, Execution::NotExecuted),
            refused(ErrorCode::ShuttingDown, Execution::NotExecuted),
        ] {
            let sends = scripted(vec![Err(error.clone()), Ok(Executed::Replayed(None))]).await;

            assert_eq!(
                (sends.given.len(), sends.answered.result),
                (1, Err(error.clone())),
                "{error:?}"
            );
        }
    }

    fn latch(storage: &SqliteStorage) {
        storage
            .failure_state()
            .latch(FailureSource::Writer, FatalCause::SettlementFailed);
    }

    /// What one keyed resend found: its outcome, and the task rows afterwards.
    #[derive(Debug)]
    struct Seen {
        executed: Executed,
        tasks: Vec<String>,
        first_revision: Option<u64>,
    }

    /// The same keyed `task.assign` sent at `now`, each time to a freshly opened
    /// storage over the same data directory and closed again, so that nothing but
    /// the database carries the key from one send to the next. The callback creates
    /// `id` and counts in `runs`. No cleanup job is started.
    async fn resend(data: &Arc<DataDir>, now: i64, id: &str, runs: &Arc<AtomicUsize>) -> Seen {
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let me = owner("me", "p");
        let request = keyed(KEY, &assign("tsk_1", "agt_1"));
        let executed = execute_change(
            &storage,
            me.clone(),
            allow,
            &request,
            now,
            creating(runs, id),
        )
        .await
        .unwrap();
        let seen = Seen {
            executed,
            tasks: task_ids(&storage, &me).await,
            first_revision: revision_of(&storage, &me, "tsk_1").await,
        };
        storage.close().await.unwrap();
        seen
    }

    fn created(id: &str) -> String {
        format!(r#"{{"created":"{id}"}}"#)
    }

    #[tokio::test]
    async fn a_key_one_millisecond_before_the_hour_is_replayed_after_sqlite_reopen() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let runs = Arc::new(AtomicUsize::new(0));
        let first = resend(&data, T0, "tsk_1", &runs).await;
        assert_eq!(first.executed, Executed::Applied(created("tsk_1")));

        let before = resend(&data, T0 + KEY_TTL_MS - 1, "tsk_2", &runs).await;

        assert_eq!(before.executed, Executed::Replayed(Some(created("tsk_1"))));
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        assert_eq!(
            (before.tasks, before.first_revision),
            (["tsk_1"].map(String::from).to_vec(), Some(1))
        );
    }

    #[tokio::test]
    async fn a_key_at_exactly_the_hour_runs_afresh_once_after_sqlite_reopen_without_cleanup() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let runs = Arc::new(AtomicUsize::new(0));
        resend(&data, T0, "tsk_1", &runs).await;

        let at = resend(&data, T0 + KEY_TTL_MS, "tsk_2", &runs).await;

        assert_eq!(at.executed, Executed::Applied(created("tsk_2")));
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        assert_eq!(at.tasks, ["tsk_1", "tsk_2"]);
        assert_eq!(at.first_revision, Some(1));
    }

    #[tokio::test]
    async fn the_replacement_of_an_expired_key_replays_its_own_result_after_sqlite_reopen() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let runs = Arc::new(AtomicUsize::new(0));
        resend(&data, T0, "tsk_1", &runs).await;
        resend(&data, T0 + KEY_TTL_MS, "tsk_2", &runs).await;

        // After the first key's own hour, only the replacement can be answering.
        let again = resend(&data, T0 + KEY_TTL_MS + 5_000, "tsk_3", &runs).await;

        assert_eq!(again.executed, Executed::Replayed(Some(created("tsk_2"))));
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        assert_eq!(again.tasks, ["tsk_1", "tsk_2"]);
    }

    #[tokio::test]
    async fn the_replacement_key_lasts_an_hour_from_its_own_start_across_sqlite_reopens() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let runs = Arc::new(AtomicUsize::new(0));
        resend(&data, T0, "tsk_1", &runs).await;
        resend(&data, T0 + KEY_TTL_MS, "tsk_2", &runs).await;

        let last_live = resend(&data, T0 + 2 * KEY_TTL_MS - 1, "tsk_3", &runs).await;
        assert_eq!(
            last_live.executed,
            Executed::Replayed(Some(created("tsk_2")))
        );
        assert_eq!(runs.load(Ordering::SeqCst), 2);

        let expired = resend(&data, T0 + 2 * KEY_TTL_MS, "tsk_3", &runs).await;
        assert_eq!(expired.executed, Executed::Applied(created("tsk_3")));
        assert_eq!(runs.load(Ordering::SeqCst), 3);
        assert_eq!(expired.tasks, ["tsk_1", "tsk_2", "tsk_3"]);
    }

    /// The owner's `task.assign` of `tsk_1` to `agent`, sent under `KEY` at `now` to a freshly
    /// opened storage over the same data directory and closed again, so that nothing but the
    /// database carries the key from one send to the next. The callback creates `id` and counts
    /// in `runs`. No cleanup job is started. Gives the outcome and the task rows afterwards.
    /// Two agents make two valid bodies that differ in the agent alone, hence in the request hash.
    async fn send_to_agent(
        data: &Arc<DataDir>,
        now: i64,
        agent: &str,
        id: &str,
        runs: &Arc<AtomicUsize>,
    ) -> (Result<Executed, ErrorBody>, Vec<String>) {
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let me = owner("me", "p");
        let outcome = execute_change(
            &storage,
            me.clone(),
            allow,
            &keyed(KEY, &assign("tsk_1", agent)),
            now,
            creating(runs, id),
        )
        .await;
        let tasks = task_ids(&storage, &me).await;
        storage.close().await.unwrap();
        (outcome, tasks)
    }

    /// What the key store itself answers at `now` for the `task.assign` to `agent` under `KEY`,
    /// asked through the port on a freshly opened storage, apart from the executor. The check
    /// only reads, so asking changes nothing. This shows which result the stored record holds,
    /// which request hash it answers to and when it stops answering.
    async fn key_holds(
        data: &Arc<DataDir>,
        now: i64,
        agent: &str,
    ) -> orch_core::store::request_keys::KeyCheck {
        use orch_core::store::request_keys::RequestScope;
        use orch_core::store::{Lane, StorageExt};

        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let me = owner("me", "p");
        let request = keyed(KEY, &assign("tsk_1", agent));
        let op = request.req.name().to_owned();
        let hash = request_hash(&request).unwrap();
        let caller = me.clone();
        let held = storage
            .transaction(me, Lane::Entities, move |unit| {
                let scope = RequestScope::of(&caller, KEY)?;
                unit.check_request_key(&scope, &op, &hash, now)
            })
            .await
            .unwrap();
        storage.close().await.unwrap();
        held
    }

    #[tokio::test]
    async fn a_changed_body_one_millisecond_before_the_hour_conflicts_without_running_after_sqlite_reopen()
     {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let runs = Arc::new(AtomicUsize::new(0));
        let (first, _) = send_to_agent(&data, T0, "agt_1", "tsk_1", &runs).await;
        assert_eq!(first.unwrap(), Executed::Applied(created("tsk_1")));

        let (outcome, tasks) =
            send_to_agent(&data, T0 + KEY_TTL_MS - 1, "agt_2", "tsk_2", &runs).await;

        let refused = outcome.unwrap_err();
        assert_eq!(
            code(&refused),
            (ErrorCode::Conflict, Execution::NotExecuted)
        );
        assert!(
            !refused.message.contains(&created("tsk_1")),
            "a refusal shows no stored result"
        );
        assert_eq!(runs.load(Ordering::SeqCst), 1, "the refused body never ran");
        assert_eq!(tasks, ["tsk_1"]);
    }

    #[tokio::test]
    async fn a_refused_changed_body_leaves_the_stored_key_as_it_was_after_sqlite_reopen() {
        use orch_core::store::request_keys::KeyCheck;

        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let runs = Arc::new(AtomicUsize::new(0));
        send_to_agent(&data, T0, "agt_1", "tsk_1", &runs)
            .await
            .0
            .unwrap();
        let last_ms = T0 + KEY_TTL_MS - 1;
        send_to_agent(&data, last_ms, "agt_2", "tsk_2", &runs)
            .await
            .0
            .unwrap_err();

        assert_eq!(
            key_holds(&data, last_ms, "agt_1").await,
            KeyCheck::Replay(created("tsk_1")),
            "the first body still owns the key and its result"
        );
        assert_eq!(
            key_holds(&data, last_ms, "agt_2").await,
            KeyCheck::Mismatch,
            "the changed body was not stored in its place"
        );
    }

    #[tokio::test]
    async fn a_changed_body_at_exactly_the_hour_runs_once_without_cleanup_after_sqlite_reopen() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let runs = Arc::new(AtomicUsize::new(0));
        send_to_agent(&data, T0, "agt_1", "tsk_1", &runs)
            .await
            .0
            .unwrap();

        let (at, tasks) = send_to_agent(&data, T0 + KEY_TTL_MS, "agt_2", "tsk_2", &runs).await;

        assert_eq!(at.unwrap(), Executed::Applied(created("tsk_2")));
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        assert_eq!(tasks, ["tsk_1", "tsk_2"]);
        let (again, tasks) = send_to_agent(&data, T0 + KEY_TTL_MS, "agt_2", "tsk_3", &runs).await;
        assert_eq!(
            again.unwrap(),
            Executed::Replayed(Some(created("tsk_2"))),
            "the same body in the same millisecond is already a replay"
        );
        assert_eq!(runs.load(Ordering::SeqCst), 2, "applied exactly once");
        assert_eq!(tasks, ["tsk_1", "tsk_2"]);
    }

    #[tokio::test]
    async fn the_replacement_key_holds_the_changed_body_result_and_hash_for_its_own_hour_after_sqlite_reopen()
     {
        use orch_core::store::request_keys::KeyCheck;

        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let runs = Arc::new(AtomicUsize::new(0));
        send_to_agent(&data, T0, "agt_1", "tsk_1", &runs)
            .await
            .0
            .unwrap();
        let start = T0 + KEY_TTL_MS;
        send_to_agent(&data, start, "agt_2", "tsk_2", &runs)
            .await
            .0
            .unwrap();

        assert_eq!(
            key_holds(&data, start, "agt_2").await,
            KeyCheck::Replay(created("tsk_2")),
            "the record holds the replacement's result"
        );
        assert_eq!(
            key_holds(&data, start, "agt_1").await,
            KeyCheck::Mismatch,
            "the record no longer answers to the first body's hash"
        );
        assert_eq!(
            key_holds(&data, start + KEY_TTL_MS - 1, "agt_2").await,
            KeyCheck::Replay(created("tsk_2")),
            "it lasts until the millisecond before its own hour is over"
        );
        assert_eq!(
            key_holds(&data, start + KEY_TTL_MS, "agt_2").await,
            KeyCheck::New,
            "its own hour, counted from the replacement, has ended"
        );
        assert_eq!(
            key_holds(&data, start + KEY_TTL_MS, "agt_1").await,
            KeyCheck::New,
            "an expired record is as good as absent for any body"
        );
    }

    #[tokio::test]
    async fn after_the_replacement_the_changed_body_replays_and_the_first_body_conflicts_across_sqlite_reopens()
     {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let runs = Arc::new(AtomicUsize::new(0));
        send_to_agent(&data, T0, "agt_1", "tsk_1", &runs)
            .await
            .0
            .unwrap();
        let start = T0 + KEY_TTL_MS;
        send_to_agent(&data, start, "agt_2", "tsk_2", &runs)
            .await
            .0
            .unwrap();
        let last_live = start + KEY_TTL_MS - 1;

        for now in [start + 1, last_live] {
            let (replay, tasks) = send_to_agent(&data, now, "agt_2", "tsk_3", &runs).await;
            assert_eq!(
                replay.unwrap(),
                Executed::Replayed(Some(created("tsk_2"))),
                "the changed body replays its own result at {now}"
            );
            assert_eq!(tasks, ["tsk_1", "tsk_2"]);

            let (outcome, tasks) = send_to_agent(&data, now, "agt_1", "tsk_4", &runs).await;
            let refused = outcome.unwrap_err();
            assert_eq!(
                code(&refused),
                (ErrorCode::Conflict, Execution::NotExecuted),
                "the first body conflicts with the replacement at {now}"
            );
            assert!(
                !refused.message.contains(&created("tsk_2")),
                "a refusal shows no stored result"
            );
            assert_eq!(tasks, ["tsk_1", "tsk_2"]);
        }
        assert_eq!(runs.load(Ordering::SeqCst), 2, "no callback ran again");
    }

    #[tokio::test]
    async fn a_latched_sqlite_writer_refuses_before_the_callback() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let me = owner("me", "p");
        let request = keyed(KEY, &assign("tsk_1", "agt_1"));
        let runs = Arc::new(AtomicUsize::new(0));

        latch(&storage);
        let refused = execute_change(
            &storage,
            me.clone(),
            allow,
            &request,
            T0,
            creating(&runs, "tsk_1"),
        )
        .await
        .unwrap_err();
        assert_eq!(
            code(&refused),
            (ErrorCode::StorageUnavailable, Execution::NotExecuted)
        );
        assert_eq!(
            refused.hint.as_ref().map(|hint| hint.as_str()),
            Some("restart the daemon")
        );
        assert_eq!(runs.load(Ordering::SeqCst), 0);

        storage.close().await.unwrap();
        let reopened = SqliteStorage::open(data, StorageOptions::default()).unwrap();
        assert_eq!(revision_of(&reopened, &me, "tsk_1").await, None);
        let result = execute_change(&reopened, me, allow, &request, T0, creating(&runs, "tsk_1"))
            .await
            .unwrap();
        assert!(matches!(result, Executed::Applied(_)));
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        reopened.close().await.unwrap();
    }

    /// The bytes of `orch.db` and of its write-ahead log. Only a log that does not exist counts
    /// as empty: any other failure to read it fails the test, because a log that cannot be
    /// read would otherwise make two unequal states compare equal. Read only after `close`, so
    /// that no writer is running; the shared-memory index beside them is a transient of the
    /// open connection and is left out.
    fn database_bytes(data: &DataDir) -> [Vec<u8>; 2] {
        let db = data.database_path();
        let mut wal = db.clone().into_os_string();
        wal.push("-wal");
        let wal = match std::fs::read(&wal) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => panic!("the write-ahead log {wal:?} cannot be read: {error}"),
        };
        [std::fs::read(&db).unwrap(), wal]
    }

    /// R134 and R46 across a store reopen, for one injected refusal. A keyed change is applied
    /// and the store is closed and opened again. The reopened store then meets the same
    /// principal, key and scope while the `authorize` closure handed to `execute_change`
    /// refuses it, once with the identical body and once with another valid body. What is
    /// observed: each answer is the injected refusal and not the stored result or a conflict,
    /// no callback runs, and the records and the bytes of `orch.db` and its write-ahead log
    /// are unchanged. After one more reopen, with the permission restored, the original
    /// replays and the changed body conflicts.
    ///
    /// The claim is that observable precedence, within the injected closure, on a durable
    /// store. It does not show where inside the executor the refusal is raised or that no
    /// stored result was looked up. It says nothing about the dispatcher, the authorization
    /// matrix, how an identity or a lease comes to be expired or revoked, a revocation while
    /// a request runs, a daemon process restart or the clock.
    async fn refused_across_reopen_then_restored(refusal: ErrorBody) {
        use orch_core::store::{Caller, EntityKind, Record, Storage};

        async fn held(storage: &SqliteStorage, caller: &Caller) -> Option<Record> {
            let snapshot = storage.read(caller.clone()).await.unwrap();
            snapshot.get(EntityKind::Task, "tsk_1").await.unwrap()
        }

        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let me = owner("me", "p");
        let runs = Arc::new(AtomicUsize::new(0));
        let original_body = assign("tsk_1", "agt_1");

        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let original = applied(
            execute_change(
                &storage,
                me.clone(),
                allow,
                &keyed(KEY, &original_body),
                T0,
                creating(&runs, "tsk_1"),
            )
            .await
            .unwrap(),
        );
        assert_eq!(original, r#"{"created":"tsk_1"}"#);
        storage.close().await.unwrap();
        drop(storage);

        // The first reopen only closes again, so that the next bytes are the baseline for it.
        let idle = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let record = held(&idle, &me)
            .await
            .expect("the task of the first change");
        idle.close().await.unwrap();
        drop(idle);
        let bytes = database_bytes(&data);
        assert!(
            !bytes[0].is_empty(),
            "the baseline holds the database itself"
        );

        // Same principal, key and scope; the refusal arrives while the key is stored.
        let refused_store = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let asked = Arc::new(AtomicUsize::new(0));
        let bodies = [
            ("identical body", 99, original_body.clone()),
            ("different valid body", 100, assign("tsk_1", "agt_2")),
        ];
        for (n, (why, id, body)) in (1_i64..).zip(&bodies) {
            let resent =
                RequestFrame3::parse(&format!(r#"{{"id":{id},"key":"{KEY}","req":{body}}}"#))
                    .unwrap();
            let asked = Arc::clone(&asked);
            let refused = execute_change(
                &refused_store,
                me.clone(),
                |_: &Caller| {
                    asked.fetch_add(1, Ordering::SeqCst);
                    Err(refusal.clone())
                },
                &resent,
                T0 + n,
                creating(&runs, "tsk_2"),
            )
            .await
            .unwrap_err();
            assert_eq!(
                code(&refused),
                (ErrorCode::NotPermitted, Execution::NotExecuted),
                "{why}"
            );
            assert_eq!(refused, refusal, "{why}: the refusal is the one injected");
            assert!(
                !refused.message.contains("created") && !refused.message.contains(KEY),
                "{why}: the refusal does not carry the stored result or the key"
            );
        }
        assert_eq!(asked.load(Ordering::SeqCst), bodies.len());
        assert_eq!(
            runs.load(Ordering::SeqCst),
            1,
            "no callback of a refused request"
        );
        assert_eq!(held(&refused_store, &me).await.as_ref(), Some(&record));
        assert_eq!(task_ids(&refused_store, &me).await, ["tsk_1"]);
        refused_store.close().await.unwrap();
        drop(refused_store);
        assert!(
            database_bytes(&data) == bytes,
            "the refused requests left the database and its log as they were"
        );

        // The permission is back: the key was never disturbed.
        let restored = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let replay = RequestFrame3::parse(&format!(
            r#"{{"id":101,"key":"{KEY}","req":{original_body}}}"#
        ))
        .unwrap();
        let replayed = execute_change(
            &restored,
            me.clone(),
            allow,
            &replay,
            T0 + 3,
            creating(&runs, "tsk_2"),
        )
        .await
        .unwrap();
        assert_eq!(replayed, Executed::Replayed(Some(original.clone())));
        let changed = RequestFrame3::parse(&format!(
            r#"{{"id":102,"key":"{KEY}","req":{}}}"#,
            assign("tsk_1", "agt_2")
        ))
        .unwrap();
        let conflict = execute_change(
            &restored,
            me.clone(),
            allow,
            &changed,
            T0 + 4,
            creating(&runs, "tsk_2"),
        )
        .await
        .unwrap_err();
        assert_eq!(
            code(&conflict),
            (ErrorCode::Conflict, Execution::NotExecuted)
        );
        assert!(
            !conflict.message.contains(&original),
            "a conflict shows no stored result"
        );
        assert_eq!(
            runs.load(Ordering::SeqCst),
            1,
            "neither resend ran the change"
        );
        assert_eq!(held(&restored, &me).await.as_ref(), Some(&record));
        assert_eq!(task_ids(&restored, &me).await, ["tsk_1"]);
        restored.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_principal_not_allowed_the_operation_gets_neither_replay_nor_conflict_after_sqlite_reopen()
     {
        refused_across_reopen_then_restored(ErrorBody::new(
            ErrorCode::NotPermitted,
            "not permitted",
            Execution::NotExecuted,
        ))
        .await;
    }

    #[tokio::test]
    async fn an_expired_or_revoked_principal_gets_neither_replay_nor_conflict_after_sqlite_reopen()
    {
        refused_across_reopen_then_restored(ErrorBody::new(
            ErrorCode::NotPermitted,
            "the lease has expired",
            Execution::NotExecuted,
        ))
        .await;
    }

    /// Spec R45 across a restart: the key and its result were committed with the change, so
    /// a client that never saw the reply and resends after the daemon's store was closed and
    /// reopened gets the stored result under the id of the resend, and nothing runs again.
    /// (The tests around it cover a key that never committed and a replay in one session.)
    #[tokio::test]
    async fn a_keyed_change_is_replayed_after_sqlite_reopen_and_a_changed_body_conflicts() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let me = owner("me", "p");
        let runs = Arc::new(AtomicUsize::new(0));

        let first = keyed(KEY, &assign("tsk_1", "agt_1"));
        let executed = execute_change(
            &storage,
            me.clone(),
            allow,
            &first,
            T0,
            creating(&runs, "tsk_1"),
        )
        .await
        .unwrap();
        // The reply is lost: only the stored result, kept here to compare, survives it.
        let original = applied(executed);
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        let revision = revision_of(&storage, &me, "tsk_1").await;
        assert_eq!(revision, Some(1));
        storage.close().await.unwrap();

        let reopened = SqliteStorage::open(data, StorageOptions::default()).unwrap();
        assert_eq!(
            revision_of(&reopened, &me, "tsk_1").await,
            revision,
            "the row came back at the revision it was committed at"
        );

        // First replay ever, on a fresh frame id.
        let resent = RequestFrame3::parse(&format!(
            r#"{{"id":99,"key":"{KEY}","req":{}}}"#,
            assign("tsk_1", "agt_1")
        ))
        .unwrap();
        assert_ne!(resent.id, first.id);
        let again = execute_change(
            &reopened,
            me.clone(),
            allow,
            &resent,
            T0 + 5_000,
            creating(&runs, "tsk_1"),
        )
        .await
        .unwrap();
        assert_eq!(again, Executed::Replayed(Some(original.clone())));
        let ok = again.into_ok(&resent, 3).unwrap();
        assert_eq!(ok.id, resent.id, "the answer carries the id of the resend");
        assert!(ok.replayed && !ok.result_truncated);
        assert_eq!(ok.ok.get(), original);
        assert_eq!(runs.load(Ordering::SeqCst), 1, "no second callback");
        assert_eq!(revision_of(&reopened, &me, "tsk_1").await, revision);
        assert_eq!(task_ids(&reopened, &me).await, ["tsk_1"]);

        // The same key with other arguments is a conflict (R46): refused, unrun, result unshown.
        let changed = RequestFrame3::parse(&format!(
            r#"{{"id":100,"key":"{KEY}","req":{}}}"#,
            assign("tsk_1", "agt_2")
        ))
        .unwrap();
        let refused = execute_change(
            &reopened,
            me.clone(),
            allow,
            &changed,
            T0 + 5_001,
            creating(&runs, "tsk_2"),
        )
        .await
        .unwrap_err();
        assert_eq!(
            code(&refused),
            (ErrorCode::Conflict, Execution::NotExecuted)
        );
        assert!(
            !refused.message.contains(&original),
            "a refusal shows no stored result"
        );
        assert_eq!(
            runs.load(Ordering::SeqCst),
            1,
            "the refused request did not run"
        );
        assert_eq!(revision_of(&reopened, &me, "tsk_1").await, revision);
        assert_eq!(task_ids(&reopened, &me).await, ["tsk_1"]);
        reopened.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_revision_only_resend_conflicts_and_the_original_replays_after_sqlite_reopen() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let me = owner("me", "p");
        let runs = Arc::new(AtomicUsize::new(0));
        let request = |id, key, revision| {
            let frame = serde_json::json!({
                "id": id,
                "key": key,
                "req": {
                    "op": "task.assign",
                    "args": {"id": "tsk_1", "agent_id": "agt_1", "expected_revision": revision}
                }
            });
            RequestFrame3::parse(&frame.to_string()).unwrap()
        };
        let assigning = |request: &RequestFrame3| {
            let expected_revision = request.expected_revision;
            let runs = Arc::clone(&runs);
            move |unit: &mut dyn UnitOfWork| {
                runs.fetch_add(1, Ordering::SeqCst);
                let mut assigned = task("tsk_1");
                assigned.assignee = Some("agt_1".into());
                let record =
                    update_entity(unit, Entity::Task(Box::new(assigned)), expected_revision)?;
                Ok(format!(r#"{{"revision":{}}}"#, record.revision.get()))
            }
        };

        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        create_task(&storage, &me, "tsk_1").await;
        let first = request(7, KEY, 1);
        let result = applied(
            execute_change(&storage, me.clone(), allow, &first, T0, assigning(&first))
                .await
                .unwrap(),
        );
        let committed = stored(&storage, &me).await.unwrap();
        assert_eq!(committed.revision.get(), 2);
        let Entity::Task(committed_task) = &committed.entity else {
            panic!("expected a persisted task");
        };
        assert_eq!(
            committed_task.assignee.as_deref(),
            Some("agt_1"),
            "the initial assignment must persist"
        );
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        storage.close().await.unwrap();

        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        // Use the current revision so the resend would be a valid update with a fresh key.
        let changed = request(8, KEY, 2);
        let refused = execute_change(
            &storage,
            me.clone(),
            allow,
            &changed,
            T0 + 1,
            assigning(&changed),
        )
        .await
        .expect_err("changing only the expected revision must conflict");
        assert_eq!(
            code(&refused),
            (ErrorCode::Conflict, Execution::NotExecuted)
        );
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        storage.close().await.unwrap();

        let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
        assert_eq!(stored(&storage, &me).await.as_ref(), Some(&committed));
        let resent = request(9, KEY, 1);
        let replay = execute_change(
            &storage,
            me.clone(),
            allow,
            &resent,
            T0 + 2,
            assigning(&resent),
        )
        .await
        .unwrap();
        assert_eq!(replay, Executed::Replayed(Some(result)));
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        assert_eq!(stored(&storage, &me).await.as_ref(), Some(&committed));
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_canonically_equal_frame_replays_the_original_result_after_each_sqlite_reopen() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let me = owner("me", "p");
        let runs = Arc::new(AtomicUsize::new(0));

        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let first = execute_change(
            &storage,
            me.clone(),
            allow,
            &keyed(KEY, &assign("tsk_1", "agt_1")),
            T0,
            creating(&runs, "tsk_1"),
        )
        .await
        .unwrap();
        let text = applied(first);
        let original = stored(&storage, &me).await.expect("the created task");
        storage.close().await.unwrap();
        drop(storage);

        // Same operation, same arguments: only the spelling differs (field order,
        // spacing, an explicit null for the absent `expected_revision`). Each
        // resend is a new request id, as a client's retry is.
        let spellings = [
            r#"{"args":{"agent_id":"agt_1","id":"tsk_1"},"op":"task.assign"}"#,
            r#"{ "op" : "task.assign" , "args" : { "id" : "tsk_1" , "agent_id" : "agt_1" } }"#,
            r#"{"op":"task.assign","args":{"id":"tsk_1","agent_id":"agt_1","expected_revision":null}}"#,
            r#"{"args":{"expected_revision":null,"agent_id":"agt_1","id":"tsk_1"},"op":"task.assign"}"#,
        ];
        for (n, spelling) in (1..).zip(spellings) {
            let resent = RequestFrame3::parse(&format!(
                r#"{{"id":{},"key":"{KEY}","req":{spelling}}}"#,
                7 + n
            ))
            .unwrap();
            let reopened = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
            let replay = execute_change(
                &reopened,
                me.clone(),
                allow,
                &resent,
                T0 + n,
                creating(&runs, "tsk_1"),
            )
            .await
            .unwrap();
            assert_eq!(
                replay,
                Executed::Replayed(Some(text.clone())),
                "the original result, replayed for {spelling}"
            );
            assert_eq!(
                stored(&reopened, &me).await.as_ref(),
                Some(&original),
                "the persisted task is untouched by {spelling}"
            );
            reopened.close().await.unwrap();
        }

        assert_eq!(runs.load(Ordering::SeqCst), 1, "the change ran once");
        let last = SqliteStorage::open(data, StorageOptions::default()).unwrap();
        assert_eq!(task_ids(&last, &me).await, ["tsk_1"]);
        assert_eq!(revision_of(&last, &me, "tsk_1").await, Some(1));
        last.close().await.unwrap();
    }

    #[tokio::test]
    async fn sqlite_key_store_failure_rolls_back_the_change() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let me = owner("me", "p");
        let request = keyed(KEY, &assign("tsk_1", "agt_1"));
        let runs = Arc::new(AtomicUsize::new(0));

        // Lookup accepts this clock value. Only storing the key computes the
        // overflowing expiry, after the real domain row has been written.
        let refused = execute_change(
            &storage,
            me.clone(),
            allow,
            &request,
            i64::MAX,
            creating(&runs, "tsk_1"),
        )
        .await
        .unwrap_err();
        assert_eq!(
            code(&refused),
            (ErrorCode::InvalidArguments, Execution::NotExecuted)
        );
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        storage.close().await.unwrap();

        let reopened = SqliteStorage::open(data, StorageOptions::default()).unwrap();
        assert_eq!(revision_of(&reopened, &me, "tsk_1").await, None);
        let first = execute_change(
            &reopened,
            me.clone(),
            allow,
            &request,
            T0,
            creating(&runs, "tsk_1"),
        )
        .await
        .unwrap();
        let replay = execute_change(&reopened, me, allow, &request, T0, |_| {
            panic!("replayed callback")
        })
        .await
        .unwrap();
        assert_eq!(replay, Executed::Replayed(Some(applied(first))));
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        reopened.close().await.unwrap();
    }

    /// A change that creates `id` and then fails with a deterministic store
    /// error, counting its runs: what a failed replacement leaves behind is
    /// then up to the transaction alone.
    fn creating_then_failing(
        runs: &Arc<AtomicUsize>,
        id: &str,
    ) -> impl FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<String> + Send + 'static {
        let runs = Arc::clone(runs);
        let id = id.to_owned();
        move |unit| {
            runs.fetch_add(1, Ordering::SeqCst);
            unit.create(Entity::Task(Box::new(task(&id))))?;
            Err(StoreError::CounterExhausted)
        }
    }

    /// What one keyed send found: its answer, and the task rows afterwards.
    #[derive(Debug)]
    struct Sent {
        answer: Result<Executed, ErrorBody>,
        tasks: Vec<String>,
        first_revision: Option<u64>,
    }

    /// One keyed `task.assign` of `agent` for `tsk_1`, sent at `now` to a freshly
    /// opened storage over the same data directory and closed again, so that
    /// nothing but the database carries a key from one send to the next. The
    /// callback is `change`. No cleanup job is started.
    async fn sent_after_reopen(
        data: &Arc<DataDir>,
        now: i64,
        agent: &str,
        change: impl FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<String> + Send + 'static,
    ) -> Sent {
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let me = owner("me", "p");
        let request = keyed(KEY, &assign("tsk_1", agent));
        let answer = execute_change(&storage, me.clone(), allow, &request, now, change).await;
        let sent = Sent {
            answer,
            tasks: task_ids(&storage, &me).await,
            first_revision: revision_of(&storage, &me, "tsk_1").await,
        };
        storage.close().await.unwrap();
        sent
    }

    /// The task rows of a storage opened afresh over `data`, read and closed.
    async fn rows_after_reopen(data: &Arc<DataDir>) -> (Vec<String>, Option<u64>) {
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let me = owner("me", "p");
        let rows = (
            task_ids(&storage, &me).await,
            revision_of(&storage, &me, "tsk_1").await,
        );
        storage.close().await.unwrap();
        rows
    }

    /// Body A (`agt_1`) is applied at `T0`. Then the changed valid body B
    /// (`agt_2`, same scope and key) is sent at exactly A's expiry; its callback
    /// creates `tsk_2` and then fails. Nothing has been cleaned up. Returns the
    /// data directory (kept alive with its root), the callback count and that
    /// failed send.
    async fn failed_replacement_at_expiry()
    -> (tempfile::TempDir, Arc<DataDir>, Arc<AtomicUsize>, Sent) {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let runs = Arc::new(AtomicUsize::new(0));
        let first = sent_after_reopen(&data, T0, "agt_1", creating(&runs, "tsk_1")).await;
        assert_eq!(first.answer.unwrap(), Executed::Applied(created("tsk_1")));
        let failed = sent_after_reopen(
            &data,
            T0 + KEY_TTL_MS,
            "agt_2",
            creating_then_failing(&runs, "tsk_2"),
        )
        .await;
        (root, data, runs, failed)
    }

    #[tokio::test]
    async fn a_failed_changed_body_at_exactly_the_hour_is_refused_as_not_executed_after_sqlite_reopen()
     {
        let (_root, _data, runs, failed) = failed_replacement_at_expiry().await;

        assert_eq!(
            failed.answer.unwrap_err(),
            ErrorBody::new(
                ErrorCode::General,
                "storage counter exhausted",
                Execution::NotExecuted
            )
        );
        assert_eq!(
            runs.load(Ordering::SeqCst),
            2,
            "the changed body's callback ran once"
        );
    }

    #[tokio::test]
    async fn a_failed_changed_body_at_exactly_the_hour_leaves_only_the_first_bodys_row_after_sqlite_reopen()
     {
        let (_root, data, _runs, failed) = failed_replacement_at_expiry().await;

        // The failed send itself saw its own write rolled back, and so does a
        // store opened afresh afterwards: only the first body's row remains.
        assert_eq!(failed.tasks, ["tsk_1"]);
        let (tasks, first_revision) = rows_after_reopen(&data).await;
        assert_eq!(tasks, ["tsk_1"]);
        assert_eq!(first_revision, Some(1));
    }

    #[tokio::test]
    async fn a_failed_changed_body_at_exactly_the_hour_can_be_retried_then_applies_once_after_sqlite_reopen()
     {
        let (_root, data, runs, _failed) = failed_replacement_at_expiry().await;

        let retry =
            sent_after_reopen(&data, T0 + KEY_TTL_MS, "agt_2", creating(&runs, "tsk_2")).await;

        assert_eq!(retry.answer.unwrap(), Executed::Applied(created("tsk_2")));
        assert_eq!(runs.load(Ordering::SeqCst), 3);
        assert_eq!(retry.tasks, ["tsk_1", "tsk_2"]);
        assert_eq!(retry.first_revision, Some(1));
    }

    #[tokio::test]
    async fn after_the_retry_the_changed_body_replays_and_the_first_body_conflicts_across_sqlite_reopens()
     {
        let (_root, data, runs, _failed) = failed_replacement_at_expiry().await;
        sent_after_reopen(&data, T0 + KEY_TTL_MS, "agt_2", creating(&runs, "tsk_2")).await;

        let replay = sent_after_reopen(
            &data,
            T0 + KEY_TTL_MS + 1,
            "agt_2",
            creating(&runs, "tsk_3"),
        )
        .await;
        assert_eq!(
            replay.answer.unwrap(),
            Executed::Replayed(Some(created("tsk_2")))
        );
        assert_eq!(
            (replay.tasks, runs.load(Ordering::SeqCst)),
            (["tsk_1", "tsk_2"].map(String::from).to_vec(), 3)
        );

        let refused = sent_after_reopen(
            &data,
            T0 + KEY_TTL_MS + 1,
            "agt_1",
            creating(&runs, "tsk_3"),
        )
        .await;
        assert_eq!(
            code(&refused.answer.unwrap_err()),
            (ErrorCode::Conflict, Execution::NotExecuted)
        );
        assert_eq!(
            (refused.tasks, runs.load(Ordering::SeqCst)),
            (["tsk_1", "tsk_2"].map(String::from).to_vec(), 3)
        );
    }

    /// What one keyed change that answers `text` leaves behind after the store
    /// is closed and reopened, and what its first resend then gets.
    struct Retention {
        first: Executed,
        replay: Executed,
        /// The resend's answer as it goes on the wire.
        wire: String,
        runs: usize,
    }

    /// Runs the change once, drops the reply, closes the store and reopens it
    /// over the same data directory, then resends the key as a new frame. The
    /// resend is the first look at the key since the commit.
    async fn answer_then_resend_after_reopen(text: &str) -> Retention {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let me = owner("me", "p");
        let request = keyed(KEY, &assign("tsk_1", "agt_1"));
        let runs = Arc::new(AtomicUsize::new(0));
        let change = {
            let runs = Arc::clone(&runs);
            let text = text.to_owned();
            move |unit: &mut dyn UnitOfWork| {
                runs.fetch_add(1, Ordering::SeqCst);
                unit.create(Entity::Task(Box::new(task("tsk_1"))))?;
                Ok(text)
            }
        };
        let first = execute_change(&storage, me.clone(), allow, &request, T0, change)
            .await
            .unwrap();
        storage.close().await.unwrap();

        let reopened = SqliteStorage::open(data, StorageOptions::default()).unwrap();
        let resent = RequestFrame3::parse(&format!(
            r#"{{"id":99,"key":"{KEY}","req":{}}}"#,
            assign("tsk_1", "agt_1")
        ))
        .unwrap();
        let replay = execute_change(
            &reopened,
            me.clone(),
            allow,
            &resent,
            T0 + 5_000,
            creating(&runs, "tsk_2"),
        )
        .await
        .unwrap();
        let wire = serde_json::to_string(&replay.clone().into_ok(&resent, 3).unwrap()).unwrap();
        assert_eq!(
            task_ids(&reopened, &me).await,
            ["tsk_1"],
            "the resend wrote nothing"
        );
        assert_eq!(revision_of(&reopened, &me, "tsk_1").await, Some(1));
        reopened.close().await.unwrap();
        Retention {
            first,
            replay,
            wire,
            runs: runs.load(Ordering::SeqCst),
        }
    }

    /// A JSON string literal of exactly `len` bytes, `filler` repeated and then
    /// padded with ASCII `x`.
    fn json_string_of_len(len: usize, filler: &str) -> String {
        let room = len - 2;
        let mut body = filler.repeat(room / filler.len());
        body.push_str(&"x".repeat(room % filler.len()));
        let text = format!("\"{body}\"");
        assert_eq!(text.len(), len);
        serde_json::from_str::<serde_json::Value>(&text).expect("valid serialized JSON");
        text
    }

    #[tokio::test]
    async fn a_result_of_exactly_the_bound_is_replayed_whole_after_sqlite_reopen() {
        let text = json_string_of_len(MAX_RESULT_BYTES, "x");

        let kept = answer_then_resend_after_reopen(&text).await;

        assert_eq!(
            kept.first,
            Executed::Applied(text.clone()),
            "the whole result"
        );
        assert_eq!(kept.replay, Executed::Replayed(Some(text.clone())));
        assert_eq!(
            kept.wire,
            format!(r#"{{"id":99,"ok":{text},"commit_seq":3,"replayed":true}}"#),
            "a kept result carries no truncation flag"
        );
        assert_eq!(kept.runs, 1, "the resend did not run the change");
    }

    #[tokio::test]
    async fn a_result_one_byte_over_the_bound_is_replayed_as_not_kept_after_sqlite_reopen() {
        let text = json_string_of_len(MAX_RESULT_BYTES + 1, "x");

        let dropped = answer_then_resend_after_reopen(&text).await;

        assert_eq!(
            dropped.first,
            Executed::Applied(text.clone()),
            "the first caller still gets the whole result"
        );
        assert_eq!(dropped.replay, Executed::Replayed(None));
        assert_eq!(
            dropped.wire,
            r#"{"id":99,"ok":null,"commit_seq":3,"replayed":true,"result_truncated":true}"#
        );
        assert_eq!(dropped.runs, 1, "the resend did not run the change");
    }

    /// What the durable state showed at one look: the task ids, and the winner's row.
    #[derive(Debug, PartialEq)]
    struct Observed {
        tasks: Vec<String>,
        winner_row: Option<orch_core::store::Record>,
    }

    /// An oversized winner (its result is not kept), then a changed body, then the
    /// original body, each sent after a close and reopen over the same data directory.
    #[derive(Debug)]
    struct Contested {
        /// The winner's whole result, one byte over the bound.
        text: String,
        winner: Executed,
        committed: Observed,
        /// The changed body, same owner scope and key, still inside the key's hour.
        changed: Result<Executed, ErrorBody>,
        changed_runs: usize,
        after_changed: Observed,
        /// The original body, sent after yet another reopen.
        original: Executed,
        original_wire: String,
        original_runs: usize,
        after_original: Observed,
    }

    /// A frame with its own id that carries `KEY`.
    fn framed(id: u64, req: &str) -> RequestFrame3 {
        RequestFrame3::parse(&format!(r#"{{"id":{id},"key":"{KEY}","req":{req}}}"#)).unwrap()
    }

    async fn observed(storage: &SqliteStorage, me: &orch_core::store::Caller) -> Observed {
        use orch_core::store::{EntityKind, Storage};
        let snapshot = storage.read(me.clone()).await.unwrap();
        Observed {
            tasks: task_ids(storage, me).await,
            winner_row: snapshot.get(EntityKind::Task, "tsk_1").await.unwrap(),
        }
    }

    async fn an_unkept_winner_then_a_changed_body_then_the_original_body() -> Contested {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let me = owner("me", "p");
        // The marker is a word of no refusal, so a result shown in one can be found.
        let text = json_string_of_len(MAX_RESULT_BYTES + 1, "omitted-result;");

        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let winner_runs = Arc::new(AtomicUsize::new(0));
        let change = {
            let runs = Arc::clone(&winner_runs);
            let text = text.clone();
            move |unit: &mut dyn UnitOfWork| {
                runs.fetch_add(1, Ordering::SeqCst);
                unit.create(Entity::Task(Box::new(task("tsk_1"))))?;
                Ok(text)
            }
        };
        let winner = execute_change(
            &storage,
            me.clone(),
            allow,
            &framed(7, &assign("tsk_1", "agt_1")),
            T0,
            change,
        )
        .await
        .unwrap();
        assert_eq!(winner_runs.load(Ordering::SeqCst), 1, "the winner ran once");
        let committed = observed(&storage, &me).await;
        storage.close().await.unwrap();

        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let changed_runs = Arc::new(AtomicUsize::new(0));
        let changed = execute_change(
            &storage,
            me.clone(),
            allow,
            &framed(100, &assign("tsk_1", "agt_2")),
            T0 + 1,
            creating(&changed_runs, "tsk_2"),
        )
        .await;
        let after_changed = observed(&storage, &me).await;
        storage.close().await.unwrap();

        let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
        let original_runs = Arc::new(AtomicUsize::new(0));
        let resent = framed(101, &assign("tsk_1", "agt_1"));
        let original = execute_change(
            &storage,
            me.clone(),
            allow,
            &resent,
            T0 + 2,
            creating(&original_runs, "tsk_3"),
        )
        .await
        .unwrap();
        let original_wire =
            serde_json::to_string(&original.clone().into_ok(&resent, 3).unwrap()).unwrap();
        let after_original = observed(&storage, &me).await;
        storage.close().await.unwrap();

        Contested {
            text,
            winner,
            committed,
            changed,
            changed_runs: changed_runs.load(Ordering::SeqCst),
            after_changed,
            original,
            original_wire,
            original_runs: original_runs.load(Ordering::SeqCst),
            after_original,
        }
    }

    #[tokio::test]
    async fn the_oversized_winner_gets_its_whole_result_and_leaves_its_row() {
        let c = an_unkept_winner_then_a_changed_body_then_the_original_body().await;

        assert_eq!(c.winner, Executed::Applied(c.text.clone()));
        assert_eq!(c.committed.tasks, ["tsk_1"]);
        assert_eq!(
            c.committed.winner_row.map(|row| row.revision.get()),
            Some(1)
        );
    }

    #[tokio::test]
    async fn a_changed_body_after_an_unkept_result_conflicts_as_not_executed_after_sqlite_reopen() {
        let c = an_unkept_winner_then_a_changed_body_then_the_original_body().await;

        let refused = c.changed.as_ref().expect_err("the changed body is refused");
        assert_eq!(code(refused), (ErrorCode::Conflict, Execution::NotExecuted));
    }

    #[tokio::test]
    async fn the_conflict_after_an_unkept_result_shows_no_part_of_that_result() {
        let c = an_unkept_winner_then_a_changed_body_then_the_original_body().await;

        let refused = c.changed.as_ref().expect_err("the changed body is refused");
        assert!(!refused.message.contains("omitted-result"));
    }

    #[tokio::test]
    async fn a_changed_body_after_an_unkept_result_runs_no_callback() {
        let c = an_unkept_winner_then_a_changed_body_then_the_original_body().await;

        assert_eq!(c.changed_runs, 0);
    }

    #[tokio::test]
    async fn a_changed_body_after_an_unkept_result_adds_no_row_and_leaves_the_winner_row_intact() {
        let c = an_unkept_winner_then_a_changed_body_then_the_original_body().await;

        assert_eq!(c.after_changed, c.committed);
    }

    #[tokio::test]
    async fn the_original_body_still_replays_as_not_kept_after_the_conflict_and_a_further_reopen() {
        let c = an_unkept_winner_then_a_changed_body_then_the_original_body().await;

        assert_eq!(c.original, Executed::Replayed(None));
    }

    #[tokio::test]
    async fn the_original_body_replay_after_the_conflict_flags_the_result_as_not_kept_on_the_wire()
    {
        let c = an_unkept_winner_then_a_changed_body_then_the_original_body().await;

        assert_eq!(
            c.original_wire,
            r#"{"id":101,"ok":null,"commit_seq":3,"replayed":true,"result_truncated":true}"#
        );
    }

    #[tokio::test]
    async fn the_original_body_replay_after_the_conflict_runs_no_callback() {
        let c = an_unkept_winner_then_a_changed_body_then_the_original_body().await;

        assert_eq!(c.original_runs, 0);
    }

    #[tokio::test]
    async fn the_original_body_replay_after_the_conflict_adds_no_row_and_leaves_the_winner_row_intact()
     {
        let c = an_unkept_winner_then_a_changed_body_then_the_original_body().await;

        assert_eq!(c.after_original, c.committed);
    }

    #[tokio::test]
    async fn a_multibyte_result_over_the_bound_in_bytes_is_not_kept_after_sqlite_reopen() {
        // Under the bound in characters (about 32,800), over it in bytes.
        let text = json_string_of_len(MAX_RESULT_BYTES + 1, "é");
        assert!(text.chars().count() < MAX_RESULT_BYTES);

        let dropped = answer_then_resend_after_reopen(&text).await;

        assert_eq!(dropped.first, Executed::Applied(text));
        assert_eq!(dropped.replay, Executed::Replayed(None));
        assert_eq!(dropped.runs, 1, "the resend did not run the change");
    }

    /// R46 under contention, across a reopen. Two requests that share one live key and scope
    /// but carry different bodies, each valid alone, are submitted at the same moment on two
    /// threads, started in `order`. Which of them the single writer admits first is not
    /// assumed: exactly one applies, the other is refused as a conflict that ran nothing, and
    /// only the winner's callback ran, once. A reopened store holds the winner's exact record
    /// and no trace of the loser, replays the winner's result for the winner's body and still
    /// refuses the loser's, without a further callback or change. The barrier releases the
    /// last racer to arrive a little ahead of the other, so the two orders are what put each
    /// body in front in practice.
    async fn contest_for_one_key(order: [usize; 2]) {
        use orch_core::store::{Caller, EntityKind, Record, Storage};

        async fn stored(storage: &SqliteStorage, caller: &Caller, id: &str) -> Option<Record> {
            let snapshot = storage.read(caller.clone()).await.unwrap();
            snapshot.get(EntityKind::Task, id).await.unwrap()
        }

        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let me = owner("me", "p");
        // Racer n sends bodies[n] under keys[n] (one key for both) and its callback creates
        // ids[n] and counts in runs[n]: each request is valid alone and its own result says so.
        let ids = ["tsk_1", "tsk_2"];
        let keys = [KEY, KEY];
        let bodies = [assign(ids[0], "agt_1"), assign(ids[1], "agt_1")];
        let runs = [Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))];
        let frame = |id: u64, key: &str, body: &str| {
            RequestFrame3::parse(&format!(r#"{{"id":{id},"key":"{key}","req":{body}}}"#)).unwrap()
        };
        let sent = [
            frame(11, keys[0], &bodies[0]),
            frame(12, keys[1], &bodies[1]),
        ];
        assert_ne!(
            request_hash(&sent[0]).unwrap(),
            request_hash(&sent[1]).unwrap(),
            "the two bodies are different requests"
        );

        // Both racers wait at the barrier, then call the executor from their own threads.
        let start = Arc::new(tokio::sync::Barrier::new(2));
        let racers: Vec<_> = order
            .into_iter()
            .map(|n| {
                let (storage, me, start) =
                    (Arc::new(storage.clone()), me.clone(), Arc::clone(&start));
                let (request, runs) = (frame(11 + n as u64, keys[n], &bodies[n]), runs[n].clone());
                tokio::spawn(async move {
                    start.wait().await;
                    // Either or both initial sends can lapse (#892). Retry only
                    // Overloaded/NotExecuted, up to eight sends with the same frame,
                    // time and cumulative callback counter. Either resend can win.
                    // The response alone tells us neither why it happened nor how
                    // often the callback ran, so check the counters below.
                    answered(&request, T0, &runs, |request, now, runs| {
                        executed(storage.clone(), me.clone(), ids[n], request, now, runs)
                    })
                    .await
                })
            })
            .collect();
        let mut results = [None, None];
        let mut sends = [0, 0];
        for (n, racer) in order.into_iter().zip(racers) {
            let racer = racer.await.unwrap();
            sends[n] = racer.attempts;
            results[n] = Some(racer.result);
        }

        let applied_at: Vec<usize> = (0..2)
            .filter(|&n| matches!(results[n], Some(Ok(Executed::Applied(_)))))
            .collect();
        let refused_at: Vec<usize> = (0..2)
            .filter(|&n| {
                matches!(&results[n], Some(Err(e)) if code(e) == (ErrorCode::Conflict, Execution::NotExecuted))
            })
            .collect();
        assert!(
            applied_at.len() == 1 && refused_at.len() == 1,
            "exactly one applied and one conflicted unexecuted, got {results:?} after {sends:?} sends"
        );
        let (won, lost) = (applied_at[0], refused_at[0]);
        assert_ne!(won, lost);
        let original = applied(results[won].take().unwrap().unwrap());
        let refusal = results[lost].take().unwrap().unwrap_err();
        assert_eq!(original, created(ids[won]), "the winner's own result");
        assert!(
            !refusal.message.contains(&original),
            "a refusal shows no stored result"
        );
        assert_eq!(runs[won].load(Ordering::SeqCst), 1, "the winner ran once");
        assert_eq!(runs[lost].load(Ordering::SeqCst), 0, "the loser never ran");

        let record = stored(&storage, &me, ids[won])
            .await
            .expect("the winner's task");
        assert_eq!(record.entity, Entity::Task(Box::new(task(ids[won]))));
        assert_eq!(record.revision.get(), 1);
        assert_eq!(stored(&storage, &me, ids[lost]).await, None);
        assert_eq!(task_ids(&storage, &me).await, [ids[won]]);
        storage.close().await.unwrap();
        drop(storage);

        let reopened = SqliteStorage::open(data, StorageOptions::default()).unwrap();
        assert_eq!(
            stored(&reopened, &me, ids[won]).await,
            Some(record.clone()),
            "the winner's exact record came back"
        );
        assert_eq!(stored(&reopened, &me, ids[lost]).await, None);
        assert_eq!(task_ids(&reopened, &me).await, [ids[won]]);

        // The winner's body again, as a new request: the original result, replayed.
        let replay = execute_change(
            &reopened,
            me.clone(),
            allow,
            &frame(99, keys[won], &bodies[won]),
            T0 + 1,
            creating(&runs[won], ids[won]),
        )
        .await
        .unwrap();
        assert_eq!(replay, Executed::Replayed(Some(original.clone())));
        // The loser's body again: still a conflict, still unrun, still showing nothing.
        let again = execute_change(
            &reopened,
            me.clone(),
            allow,
            &frame(100, keys[lost], &bodies[lost]),
            T0 + 2,
            creating(&runs[lost], ids[lost]),
        )
        .await
        .unwrap_err();
        assert_eq!(code(&again), (ErrorCode::Conflict, Execution::NotExecuted));
        assert!(!again.message.contains(&original));

        assert_eq!(runs[won].load(Ordering::SeqCst), 1, "no second winner run");
        assert_eq!(runs[lost].load(Ordering::SeqCst), 0, "no loser run, ever");
        assert_eq!(stored(&reopened, &me, ids[won]).await, Some(record.clone()));
        assert_eq!(stored(&reopened, &me, ids[lost]).await, None);
        assert_eq!(task_ids(&reopened, &me).await, [ids[won]]);

        // The loser's body was valid all along: under a key of its own it applies.
        let alone = execute_change(
            &reopened,
            me.clone(),
            allow,
            &keyed(OTHER_KEY, &bodies[lost]),
            T0 + 3,
            creating(&runs[lost], ids[lost]),
        )
        .await
        .unwrap();
        assert_eq!(alone, Executed::Applied(created(ids[lost])));
        assert_eq!(runs[lost].load(Ordering::SeqCst), 1);
        assert_eq!(task_ids(&reopened, &me).await, ["tsk_1", "tsk_2"]);
        assert_eq!(stored(&reopened, &me, ids[won]).await, Some(record));
        reopened.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_different_bodies_under_one_key_apply_one_and_refuse_the_other_across_sqlite_reopen()
     {
        contest_for_one_key([0, 1]).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_different_bodies_started_in_the_other_order_apply_one_and_refuse_the_other_across_sqlite_reopen()
     {
        contest_for_one_key([1, 0]).await;
    }

    // -- write evidence (spec R51, plan T17 AP4) ------------------------------

    type Failure = fn() -> StoreError;

    /// A backend error that carries only a category token.
    fn category(token: &str) -> StoreError {
        StoreError::Backend(orch_core::Error::Domain(orch_domain::DomainError::Other(
            token.into(),
        )))
    }
    fn overload_category() -> StoreError {
        category("overloaded")
    }
    fn writer_failure_category() -> StoreError {
        category("storage_unavailable")
    }
    /// A typed error: outside a write it describes a refusal, but on its own it
    /// does not say what the write did.
    fn typed_error() -> StoreError {
        StoreError::CounterExhausted
    }

    /// A port that really commits to SQLite and then loses the receipt, telling
    /// its caller only `failure`. What the write itself answered is discarded.
    struct LostReceipt<'a> {
        inner: &'a SqliteStorage,
        failure: Failure,
    }

    #[async_trait::async_trait]
    impl Storage for LostReceipt<'_> {
        async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
            self.inner.read(caller).await
        }
        async fn write(
            &self,
            caller: Caller,
            lane: Lane,
            work: WriteWork,
        ) -> orch_core::store::Result<()> {
            let _lost = self.inner.write(caller, lane, work).await;
            Err((self.failure)())
        }
        async fn write_daemon_owned(
            &self,
            _: Caller,
            _: Lane,
            _: WriteWork,
            _: Arc<dyn CommitEvidence>,
        ) -> orch_core::store::Result<()> {
            unreachable!("a request is not daemon-owned work")
        }
    }

    /// A port that answers `failure` while it still holds the change, which it
    /// can run later.
    struct HeldWork {
        failure: Failure,
        held: std::sync::Mutex<Option<WriteWork>>,
    }

    #[async_trait::async_trait]
    impl Storage for HeldWork {
        async fn read(&self, _: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
            unreachable!("a change does not read")
        }
        async fn write(&self, _: Caller, _: Lane, work: WriteWork) -> orch_core::store::Result<()> {
            *self.held.lock().unwrap() = Some(work);
            Err((self.failure)())
        }
        async fn write_daemon_owned(
            &self,
            _: Caller,
            _: Lane,
            _: WriteWork,
            _: Arc<dyn CommitEvidence>,
        ) -> orch_core::store::Result<()> {
            unreachable!("a request is not daemon-owned work")
        }
    }

    /// No diagnostic may carry the effective request key.
    fn without_the_key(error: &ErrorBody) {
        let wire = serde_json::to_string(error).unwrap();
        assert!(!wire.contains(KEY), "{wire}");
    }

    fn open(data: &Arc<DataDir>) -> SqliteStorage {
        SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap()
    }

    #[tokio::test]
    async fn dropping_the_caller_mid_write_commits_once_and_replays_after_sqlite_reopen() {
        use std::time::Duration;
        use tokio::time::timeout;

        let limit = Duration::from_secs(30);
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let storage = open(&data);
        let me = owner("me", "p");
        let request = keyed(KEY, &assign("tsk_1", "agt_1"));
        let runs = Arc::new(AtomicUsize::new(0));
        let (entered, has_entered) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let create = creating(&runs, "tsk_1");

        let mut caller = Box::pin(execute_change(
            &storage,
            me.clone(),
            allow,
            &request,
            T0,
            move |unit| {
                let result = create(unit)?;
                entered
                    .send(())
                    .map_err(|()| category("caller left before callback entry"))?;
                // On test failure, dropping the release sender unblocks the writer.
                released
                    .recv_timeout(limit)
                    .map_err(|_| category("callback release was not received"))?;
                Ok(result)
            },
        ));
        tokio::select! {
            result = &mut caller => panic!("write finished before caller drop: {result:?}"),
            entry = timeout(limit, has_entered) => {
                entry.expect("writer callback did not reach the latch in time")
                    .expect("writer callback exited before reaching the latch");
            }
        }
        drop(caller);
        release.send(()).expect("writer callback was still held");
        drop(release);
        timeout(limit, storage.close())
            .await
            .expect("original SQLite writer did not drain")
            .unwrap();
        drop(storage);

        let reopened = open(&data);
        timeout(limit, async {
            assert_eq!(task_ids(&reopened, &me).await, ["tsk_1"]);
            let replay = execute_change(
                &reopened,
                me.clone(),
                allow,
                &request,
                T0 + 1,
                creating(&runs, "tsk_unexpected"),
            )
            .await
            .unwrap();
            assert_eq!(replay, Executed::Replayed(Some(created("tsk_1"))));
            assert_eq!(runs.load(Ordering::SeqCst), 1);
            reopened.close().await.unwrap();
        })
        .await
        .expect("reopened SQLite replay did not finish");
    }

    /// An admitted write whose callback holds the sole writer until released,
    /// and one more waiting behind it, so that a queue of one is full.
    struct FullQueue {
        release: std::sync::mpsc::Sender<()>,
        writes: Vec<PendingWrite>,
    }
    type PendingWrite = std::pin::Pin<Box<dyn Future<Output = ()> + Send>>;

    fn submitted(storage: &SqliteStorage, caller: &Caller, work: WriteWork) -> PendingWrite {
        let mut write = storage.retained_write(caller.clone(), Lane::Entities, None);
        let mut pending: PendingWrite = Box::pin(async move {
            let _ = write.attempt(work).await;
        });
        // One poll submits the callback to the writer; the receipt is awaited later.
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(pending.as_mut().poll(&mut context).is_pending());
        pending
    }

    fn fill_the_queue(storage: &SqliteStorage, caller: &Caller) -> FullQueue {
        let (entered, has_entered) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let holder = submitted(
            storage,
            caller,
            Box::new(move |_| {
                entered.send(()).unwrap();
                released.recv().unwrap();
                Ok(())
            }),
        );
        has_entered
            .recv_timeout(std::time::Duration::from_secs(30))
            .expect("the holding write reached the writer");
        let waiting = submitted(storage, caller, Box::new(|_| Ok(())));
        FullQueue {
            release,
            writes: vec![holder, waiting],
        }
    }

    impl FullQueue {
        async fn drain(self) {
            self.release.send(()).unwrap();
            for write in self.writes {
                write.await;
            }
        }
    }

    #[tokio::test]
    async fn write_evidence_proven_refusal_is_not_executed() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let me = owner("me", "p");
        let request = keyed(KEY, &assign("tsk_1", "agt_1"));
        let runs = Arc::new(AtomicUsize::new(0));

        // Refused at admission: the sole writer is held and its queue is full.
        let options = StorageOptions {
            writer_capacity: 1,
            ..StorageOptions::default()
        };
        let storage = SqliteStorage::open(data.clone(), options).unwrap();
        let full = fill_the_queue(&storage, &me);
        let overloaded = execute_change(
            &storage,
            me.clone(),
            allow,
            &request,
            T0,
            creating(&runs, "tsk_1"),
        )
        .await
        .unwrap_err();
        full.drain().await;
        assert_eq!(
            code(&overloaded),
            (ErrorCode::Overloaded, Execution::NotExecuted)
        );
        without_the_key(&overloaded);
        storage.close().await.unwrap();
        drop(storage);

        // Refused before submission: the writer is latched.
        let storage = open(&data);
        latch(&storage);
        let failed = execute_change(
            &storage,
            me.clone(),
            allow,
            &request,
            T0,
            creating(&runs, "tsk_1"),
        )
        .await
        .unwrap_err();
        assert_eq!(
            code(&failed),
            (ErrorCode::StorageUnavailable, Execution::NotExecuted)
        );
        without_the_key(&failed);
        storage.close().await.unwrap();
        drop(storage);

        assert_eq!(runs.load(Ordering::SeqCst), 0, "no callback was entered");
        let storage = open(&data);
        assert_eq!(task_ids(&storage, &me).await, Vec::<String>::new());

        // The control bears the same category as the refusal above and is not
        // proof: this write committed before the category came back.
        let lost = LostReceipt {
            inner: &storage,
            failure: overload_category,
        };
        let control = execute_reference_change(
            &lost,
            me.clone(),
            allow,
            &keyed(OTHER_KEY, &assign("tsk_2", "agt_1")),
            T0,
            creating(&runs, "tsk_2"),
        )
        .await
        .unwrap_err();
        assert_eq!(code(&control), (ErrorCode::Overloaded, Execution::Unknown));
        assert_eq!(task_ids(&storage, &me).await, ["tsk_2"]);

        // No key was stored for either refusal, so the same request applies.
        let applied = execute_change(&storage, me, allow, &request, T0, creating(&runs, "tsk_1"))
            .await
            .unwrap();
        assert_eq!(applied, Executed::Applied(created("tsk_1")));
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn write_evidence_proven_rollback_is_not_executed() {
        use orch_core::store::request_keys::{KeyCheck, RequestScope};

        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let me = owner("me", "p");
        let request = keyed(KEY, &assign("tsk_1", "agt_1"));
        let runs = Arc::new(AtomicUsize::new(0));
        let change = creating(&runs, "tsk_1");
        let scope = RequestScope::of(&me, request.effective_key().unwrap().as_str()).unwrap();
        let op = request.req.name().to_owned();
        let hash = request_hash(&request).unwrap();

        let storage = open(&data);
        let rolled_back = execute_change(&storage, me.clone(), allow, &request, T0, move |unit| {
            let result = change(unit)?;
            // The executor stores its key only after a successful callback.
            // Stage the exact key here so this deliberate error rolls back both rows.
            unit.store_request_key(&scope, &op, &hash, &result, T0)?;
            assert!(unit.get(EntityKind::Task, "tsk_1")?.is_some());
            assert_eq!(
                unit.check_request_key(&scope, &op, &hash, T0)?,
                KeyCheck::Replay(result),
                "the key must be visible in the unit before rollback"
            );
            Err(StoreError::CounterExhausted)
        })
        .await
        .unwrap_err();
        assert_eq!(
            rolled_back,
            ErrorBody::new(
                ErrorCode::General,
                "storage counter exhausted",
                Execution::NotExecuted
            )
        );
        without_the_key(&rolled_back);
        assert_eq!(runs.load(Ordering::SeqCst), 1, "the change was entered");
        storage.close().await.unwrap();
        drop(storage);

        // Check the key directly before resubmitting the same request.
        assert_eq!(key_holds(&data, T0, "agt_1").await, KeyCheck::New);
        let storage = open(&data);
        assert_eq!(task_ids(&storage, &me).await, Vec::<String>::new());
        let applied = execute_change(
            &storage,
            me.clone(),
            allow,
            &request,
            T0,
            creating(&runs, "tsk_1"),
        )
        .await
        .unwrap();
        assert_eq!(applied, Executed::Applied(created("tsk_1")));
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        assert_eq!(task_ids(&storage, &me).await, ["tsk_1"]);
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn write_evidence_missing_or_ambiguous_receipt_is_unknown() {
        let failures: [(Failure, ErrorCode); 3] = [
            (overload_category, ErrorCode::Overloaded),
            (writer_failure_category, ErrorCode::StorageUnavailable),
            (typed_error, ErrorCode::General),
        ];
        let me = owner("me", "p");
        for (failure, expected) in failures {
            let root = tempfile::tempdir().unwrap();
            let data = data(&root);
            let runs = Arc::new(AtomicUsize::new(0));
            let request = keyed(KEY, &assign("tsk_1", "agt_1"));

            // A durable commit followed by a lost receipt, keyed and unkeyed.
            let storage = open(&data);
            let lost = LostReceipt {
                inner: &storage,
                failure,
            };
            let unknown = execute_reference_change(
                &lost,
                me.clone(),
                allow,
                &request,
                T0,
                creating(&runs, "tsk_1"),
            )
            .await
            .unwrap_err();
            assert_eq!(code(&unknown), (expected, Execution::Unknown));
            without_the_key(&unknown);
            let unkeyed = execute_reference_change(
                &lost,
                me.clone(),
                allow,
                &frame(&assign("tsk_2", "agt_1")),
                T0,
                creating(&runs, "tsk_2"),
            )
            .await
            .unwrap_err();
            assert_eq!(code(&unkeyed), (expected, Execution::Unknown));
            assert_eq!(runs.load(Ordering::SeqCst), 2, "neither was resubmitted");
            storage.close().await.unwrap();
            drop(storage);

            // Both changes are durable, so `not_executed` would have been false.
            let storage = open(&data);
            assert_eq!(task_ids(&storage, &me).await, ["tsk_1", "tsk_2"]);

            // A later refusal speaks for the later attempt only.
            let refusal = ErrorBody::new(
                ErrorCode::NotPermitted,
                "not permitted",
                Execution::NotExecuted,
            );
            let later = execute_change(
                &storage,
                me.clone(),
                |_| Err(refusal.clone()),
                &request,
                T0 + 1,
                creating(&runs, "tsk_3"),
            )
            .await
            .unwrap_err();
            assert_eq!(later, refusal);
            assert_eq!(task_ids(&storage, &me).await, ["tsk_1", "tsk_2"]);

            // The same key and body within the lifetime reconcile the lost attempt.
            let replay = execute_change(
                &storage,
                me.clone(),
                allow,
                &request,
                T0 + 2,
                creating(&runs, "tsk_3"),
            )
            .await
            .unwrap();
            assert_eq!(replay, Executed::Replayed(Some(created("tsk_1"))));
            assert_eq!(runs.load(Ordering::SeqCst), 2);
            storage.close().await.unwrap();
        }

        // An indeterminate rollback: the change failed, and the port answers with
        // a backend failure, so the rollback is not established.
        {
            let root = tempfile::tempdir().unwrap();
            let storage = open(&data(&root));
            let runs = Arc::new(AtomicUsize::new(0));
            let lost = LostReceipt {
                inner: &storage,
                failure: writer_failure_category,
            };
            let indeterminate = execute_reference_change(
                &lost,
                me.clone(),
                allow,
                &keyed(KEY, &assign("tsk_1", "agt_1")),
                T0,
                creating_then_failing(&runs, "tsk_1"),
            )
            .await
            .unwrap_err();
            assert_eq!(
                code(&indeterminate),
                (ErrorCode::StorageUnavailable, Execution::Unknown)
            );
            assert_eq!(runs.load(Ordering::SeqCst), 1);
            storage.close().await.unwrap();
        }

        // A receipt is missing while the change can still run.
        let storage = HeldWork {
            failure: overload_category,
            held: Default::default(),
        };
        let runs = Arc::new(AtomicUsize::new(0));
        let pending = execute_reference_change(
            &storage,
            me,
            allow,
            &keyed(KEY, &assign("tsk_1", "agt_1")),
            T0,
            creating(&runs, "tsk_1"),
        )
        .await
        .unwrap_err();
        assert_eq!(code(&pending), (ErrorCode::Overloaded, Execution::Unknown));
        assert_eq!(runs.load(Ordering::SeqCst), 0, "not entered yet");
        assert!(
            storage.held.lock().unwrap().is_some(),
            "and still able to run"
        );
    }

    #[tokio::test]
    async fn write_evidence_proven_commit_is_completed() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let me = owner("me", "p");
        let request = keyed(KEY, &assign("tsk_1", "agt_1"));
        let runs = Arc::new(AtomicUsize::new(0));
        let storage = open(&data);

        // The change commits, then its result cannot be returned: it is not JSON.
        let committed = execute_change(&storage, me.clone(), allow, &request, T0, {
            let change = creating(&runs, "tsk_1");
            move |unit| change(unit).map(|_| "not json".into())
        })
        .await
        .unwrap();
        let failed = committed.into_ok(&request, 1).unwrap_err();
        assert_eq!(code(&failed), (ErrorCode::General, Execution::Completed));
        without_the_key(&failed);
        storage.close().await.unwrap();
        drop(storage);

        // The change and the key were committed together.
        let storage = open(&data);
        assert_eq!(task_ids(&storage, &me).await, ["tsk_1"]);
        let replay = execute_change(&storage, me, allow, &request, T0, creating(&runs, "tsk_2"))
            .await
            .unwrap();
        assert_eq!(replay, Executed::Replayed(Some("not json".into())));
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        storage.close().await.unwrap();
    }

    mod gate8 {
        use super::*;
        use orch_core::store::StorageExt;
        use orch_core::store::request_keys::{KeyCheck, RequestScope};
        use orch_daemon::ops::protocol3::dispatch_change;
        use orch_daemon::ops::{OpContext, authorization::Authority};
        use orch_proto::frame::MAX_FRAME_BYTES;
        use orch_proto::handshake::{Caller as SessionCaller, CallerKind, Session, SessionMode};
        use orch_proto::ndjson::{self, FrameReader};
        use orch_proto::v3::response::OkFrame3;
        use serde_json::json;
        use tokio::io::{AsyncWriteExt, BufReader};
        use tokio::net::UnixStream;

        fn session(mode: SessionMode) -> OpContext {
            OpContext::new(Session {
                caller: SessionCaller {
                    kind: CallerKind::Cli,
                    agent_id: None,
                    pid: None,
                },
                mode,
            })
        }

        fn authority<'a>(caller: &'a Caller, session: &'a OpContext) -> Authority<'a> {
            Authority {
                project: "p",
                caller,
                session: Some(session),
                lease: None,
            }
        }

        fn inline(op: &str, id: &str, document: &str, revision: u64) -> RequestFrame3 {
            RequestFrame3::parse(
                &json!({
                    "id": 7,
                    "key": KEY,
                    "req": {
                        "op": op,
                        "args": {
                            "id": id,
                            "definition": {
                                "kind": "patch",
                                "input": { "format": "json", "document": document },
                            },
                            "expected_revision": revision,
                        },
                    },
                })
                .to_string(),
            )
            .unwrap()
        }

        async fn lookup(
            storage: &SqliteStorage,
            caller: &Caller,
            frame: &RequestFrame3,
            now: i64,
        ) -> KeyCheck {
            let scope = RequestScope::of(caller, KEY).unwrap();
            let op = frame.req.name().to_owned();
            let hash = request_hash(frame).unwrap();
            storage
                .transaction(caller.clone(), Lane::Entities, move |unit| {
                    unit.check_request_key(&scope, &op, &hash, now)
                })
                .await
                .unwrap()
        }

        /// One explicit send over a fresh private stream. The fixture supplies
        /// the session and the delivery decision after the dispatcher settles.
        async fn exchange(
            storage: &SqliteStorage,
            authority: &Authority<'_>,
            wire: &[u8],
            now: i64,
            change: impl FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<String>
            + Send
            + 'static,
            deliver: bool,
        ) -> Option<OkFrame3> {
            let (mut client, server) = UnixStream::pair().unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(5), client.write_all(wire))
                .await
                .unwrap()
                .unwrap();
            client.shutdown().await.unwrap();
            let mut reader = FrameReader::new(BufReader::new(server));
            let received = reader.read_line(MAX_FRAME_BYTES).await.unwrap().unwrap();
            assert!(received == wire[..wire.len() - 1]);
            let frame = RequestFrame3::decode(&received).unwrap();
            let outcome = dispatch_change(storage, authority, &frame, now, change)
                .await
                .unwrap();
            let terminal = outcome.into_ok(&frame, 1).unwrap();
            let mut server = reader.into_inner().into_inner();
            if deliver {
                ndjson::write_frame(&mut server, &terminal, MAX_FRAME_BYTES)
                    .await
                    .unwrap();
            }
            drop(server);
            FrameReader::new(BufReader::new(client))
                .read(MAX_FRAME_BYTES)
                .await
                .unwrap()
        }

        async fn lost_inline_reply(
            op: &str,
            original: Entity,
            changed: Entity,
            document: &str,
            different_document: &str,
        ) {
            let root = tempfile::tempdir().unwrap();
            let data = data(&root);
            let first = open(&data);
            let caller = owner("me", "p");
            let kind = original.kind();
            let id = original.id().to_owned();
            let before = first
                .transaction(caller.clone(), Lane::Entities, move |unit| {
                    unit.create(original)
                })
                .await
                .unwrap();
            let winning = inline(op, &id, document, before.revision.get());
            let wire = ndjson::encode(&winning, MAX_FRAME_BYTES).unwrap();
            let runs = Arc::new(AtomicUsize::new(0));
            let result = r#"{"outcome":"saved"}"#;
            let discarded = exchange(
                &first,
                &authority(&caller, &session(SessionMode::Normal)),
                &wire,
                T0,
                {
                    let runs = Arc::clone(&runs);
                    let changed = changed.clone();
                    let revision = winning.expected_revision;
                    move |unit| {
                        runs.fetch_add(1, Ordering::SeqCst);
                        update_entity(unit, changed, revision)?;
                        Ok(result.into())
                    }
                },
                false,
            )
            .await;
            assert!(
                discarded.is_none(),
                "the first client saw EOF without a result"
            );
            first.close().await.unwrap();
            drop(first);

            let reopened = open(&data);
            let reconnect = session(SessionMode::Normal);
            let same_scope = authority(&caller, &reconnect);
            let winner = reopened
                .read(caller.clone())
                .await
                .unwrap()
                .get(kind, &id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(winner.entity, changed);
            assert_eq!(winner.revision.get(), before.revision.get() + 1);
            assert_eq!(
                lookup(&reopened, &caller, &winning, T0 + 1).await,
                KeyCheck::Replay(result.into())
            );

            for other in [
                inline(op, &id, different_document, before.revision.get()),
                inline(op, &id, document, winner.revision.get()),
            ] {
                let error = dispatch_change(
                    &reopened,
                    &same_scope,
                    &other,
                    T0 + 1,
                    creating(&runs, "tsk_unexpected"),
                )
                .await
                .unwrap_err();
                assert_eq!(code(&error), (ErrorCode::Conflict, Execution::NotExecuted));
                assert!(!error.message.contains(KEY));
                assert!(!error.message.contains("saved"));
            }

            let replay = exchange(
                &reopened,
                &same_scope,
                &wire,
                T0 + 2,
                creating(&runs, "tsk_unexpected"),
                true,
            )
            .await
            .expect("a replay terminal");
            assert_eq!(replay.id, winning.id);
            assert!(replay.replayed && !replay.result_truncated);
            assert_eq!(replay.ok.get(), result);
            assert_eq!(runs.load(Ordering::SeqCst), 1);
            reopened.close().await.unwrap();
            drop(reopened);

            let last = open(&data);
            let snapshot = last.read(caller.clone()).await.unwrap();
            assert_eq!(snapshot.get(kind, &id).await.unwrap(), Some(winner));
            assert!(
                snapshot
                    .get(EntityKind::Task, "tsk_unexpected")
                    .await
                    .unwrap()
                    .is_none()
            );
            drop(snapshot);
            assert_eq!(
                lookup(&last, &caller, &winning, T0 + 3).await,
                KeyCheck::Replay(result.into())
            );
            last.close().await.unwrap();
        }

        #[tokio::test]
        async fn lost_task_inline_reply_replays_once_and_refuses_document_or_revision_changes() {
            let original = task("tsk_1");
            let mut changed = original.clone();
            changed.title = "Saved title".into();
            lost_inline_reply(
                "task.definition.apply",
                Entity::Task(Box::new(original)),
                Entity::Task(Box::new(changed)),
                r#"{"title":"Saved title"}"#,
                r#"{"title":"Different title"}"#,
            )
            .await;
        }

        #[tokio::test]
        async fn lost_agent_inline_reply_replays_once_and_refuses_document_or_revision_changes() {
            let original = make_agent();
            let mut changed = original.clone();
            changed.name = "Saved name".into();
            lost_inline_reply(
                "agent.definition.apply",
                Entity::Agent(Box::new(original)),
                Entity::Agent(Box::new(changed)),
                r#"{"name":"Saved name"}"#,
                r#"{"name":"Different name"}"#,
            )
            .await;
        }

        #[tokio::test]
        async fn a_refused_session_cannot_replay_a_committed_key() {
            let root = tempfile::tempdir().unwrap();
            let data = data(&root);
            let caller = owner("me", "p");
            let frame = keyed(KEY, &assign("tsk_1", "agt_1"));
            let runs = Arc::new(AtomicUsize::new(0));
            let first = open(&data);
            let cli = session(SessionMode::Normal);
            let mine = authority(&caller, &cli);
            drop(
                dispatch_change(&first, &mine, &frame, T0, creating(&runs, "tsk_1"))
                    .await
                    .unwrap(),
            );
            first.close().await.unwrap();
            drop(first);

            let reopened = open(&data);
            let wrong_project = owner("me", "q");
            let read_only = session(SessionMode::ReadOnly);
            for refused in [
                authority(&wrong_project, &cli),
                authority(&caller, &read_only),
            ] {
                let error = dispatch_change(
                    &reopened,
                    &refused,
                    &frame,
                    T0 + 1,
                    creating(&runs, "tsk_unexpected"),
                )
                .await
                .unwrap_err();
                assert_eq!(
                    code(&error),
                    (ErrorCode::NotPermitted, Execution::NotExecuted)
                );
                assert!(!error.message.contains(KEY));
                assert!(!error.message.contains("created"));
            }
            assert_eq!(
                dispatch_change(
                    &reopened,
                    &mine,
                    &frame,
                    T0 + 2,
                    creating(&runs, "tsk_unexpected")
                )
                .await
                .unwrap(),
                Executed::Replayed(Some(created("tsk_1")))
            );
            assert_eq!(runs.load(Ordering::SeqCst), 1);
            assert_eq!(task_ids(&reopened, &caller).await, ["tsk_1"]);
            reopened.close().await.unwrap();
        }

        #[tokio::test]
        async fn replayed_null_and_truncated_result_have_distinct_terminals_after_reopen() {
            let root = tempfile::tempdir().unwrap();
            let data = data(&root);
            let caller = owner("me", "p");
            let cli = session(SessionMode::Normal);
            let mine = authority(&caller, &cli);
            let runs = Arc::new(AtomicUsize::new(0));
            let first = open(&data);
            let request = assign("tsk_1", "agt_1");
            let cases = [
                (KEY, "null".into(), false),
                (
                    OTHER_KEY,
                    json_string_of_len(MAX_RESULT_BYTES + 1, "x"),
                    true,
                ),
            ];
            for (key, text, _) in &cases {
                let frame = keyed(key, &request);
                let body = text.clone();
                let terminal = dispatch_change(&first, &mine, &frame, T0, move |_| Ok(body))
                    .await
                    .unwrap()
                    .into_ok(&frame, 1)
                    .unwrap();
                assert_eq!(terminal.ok.get(), text);
                assert!(!terminal.replayed && !terminal.result_truncated);
                ndjson::encode(&terminal, MAX_FRAME_BYTES).expect("whole initial result fits");
            }
            first.close().await.unwrap();
            drop(first);

            let reopened = open(&data);
            for (key, _, truncated) in cases {
                let frame = keyed(key, &request);
                let replay = dispatch_change(
                    &reopened,
                    &mine,
                    &frame,
                    T0 + 1,
                    creating(&runs, "tsk_unexpected"),
                )
                .await
                .unwrap()
                .into_ok(&frame, 1)
                .unwrap();
                let line = ndjson::encode(&replay, MAX_FRAME_BYTES).unwrap();
                let value: serde_json::Value = ndjson::decode(&line[..line.len() - 1]).unwrap();
                assert_eq!(value.get("ok"), Some(&serde_json::Value::Null));
                assert_eq!(value["replayed"], true);
                assert_eq!(
                    value.get("result_truncated"),
                    truncated.then_some(&serde_json::Value::Bool(true))
                );
            }
            assert_eq!(runs.load(Ordering::SeqCst), 0);
            reopened.close().await.unwrap();
        }

        #[tokio::test]
        async fn sweeping_at_expiry_removes_replay_evidence_and_a_new_send_can_apply() {
            let root = tempfile::tempdir().unwrap();
            let data = data(&root);
            let caller = owner("me", "p");
            let cli = session(SessionMode::Normal);
            let mine = authority(&caller, &cli);
            let frame = keyed(KEY, &assign("tsk_1", "agt_1"));
            let runs = Arc::new(AtomicUsize::new(0));
            let first = open(&data);
            assert_eq!(
                dispatch_change(&first, &mine, &frame, T0, creating(&runs, "tsk_1"))
                    .await
                    .unwrap(),
                Executed::Applied(created("tsk_1"))
            );
            first.close().await.unwrap();
            drop(first);

            let reopened = open(&data);
            let expiry = T0 + KEY_TTL_MS;
            let last_live = expiry - 1;
            let sweep = |now| {
                reopened.transaction(caller.clone(), Lane::Entities, move |unit| {
                    unit.delete_expired_request_keys(now, 1)
                })
            };
            assert_eq!(sweep(last_live).await.unwrap(), 0);
            assert_eq!(
                dispatch_change(
                    &reopened,
                    &mine,
                    &frame,
                    last_live,
                    creating(&runs, "tsk_unexpected")
                )
                .await
                .unwrap(),
                Executed::Replayed(Some(created("tsk_1")))
            );
            assert_eq!(
                lookup(&reopened, &caller, &frame, expiry).await,
                KeyCheck::New
            );
            assert_eq!(
                sweep(expiry).await.unwrap(),
                1,
                "the expired row was still present"
            );
            assert_eq!(sweep(expiry).await.unwrap(), 0);
            reopened.close().await.unwrap();
            drop(reopened);

            // A deliberately new invocation at the expired instant can run. This
            // witnesses why an expired key supplies no recovery authority.
            let last = open(&data);
            assert_eq!(
                dispatch_change(&last, &mine, &frame, expiry, creating(&runs, "tsk_2"))
                    .await
                    .unwrap(),
                Executed::Applied(created("tsk_2"))
            );
            assert_eq!(
                lookup(&last, &caller, &frame, expiry).await,
                KeyCheck::Replay(created("tsk_2"))
            );
            assert_eq!(task_ids(&last, &caller).await, ["tsk_1", "tsk_2"]);
            assert_eq!(runs.load(Ordering::SeqCst), 2);
            last.close().await.unwrap();
        }
    }
}
