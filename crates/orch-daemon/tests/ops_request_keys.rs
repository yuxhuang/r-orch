//! Request keys at the dispatcher (spec R45 to R47, R134), inactive: the keyed
//! executor of `orch_daemon::ops::protocol3` against the port's reference storage.

mod protocol3_support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use orch_core::store::request_keys::{KEY_TTL_MS, MAX_RESULT_BYTES};
use orch_core::store::{Entity, StoreError, UnitOfWork};
use orch_daemon::ops::protocol3::{
    Executed, canonical_json, execute_reference_change as execute_change, request_hash,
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
    use orch_daemon::ops::protocol3::execute_change;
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
    async fn a_canonically_equal_frame_replays_the_original_result_after_each_sqlite_reopen() {
        use orch_core::store::{Caller, EntityKind, Record, Storage};

        async fn stored(storage: &SqliteStorage, caller: &Caller) -> Option<Record> {
            let snapshot = storage.read(caller.clone()).await.unwrap();
            snapshot.get(EntityKind::Task, "tsk_1").await.unwrap()
        }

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
}
