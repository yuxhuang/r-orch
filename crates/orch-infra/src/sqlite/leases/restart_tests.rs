use super::restart::*;
use super::tests::{grant, new, owner};
use super::*;
use rusqlite::{Connection, TransactionBehavior};

fn db(path: &std::path::Path) -> Connection {
    let db = Connection::open(path).unwrap();
    db.pragma_update(None, "foreign_keys", true).unwrap();
    db.pragma_update(None, "journal_mode", "WAL").unwrap();
    db.pragma_update(None, "synchronous", "NORMAL").unwrap();
    db
}
fn setup(db: &Connection) {
    db.execute_batch(include_str!("../schema.sql")).unwrap();
    db.execute_batch(include_str!("../migrations/008_restart_sessions.sql"))
        .unwrap();
}
fn local() -> ExecutionIdentity {
    ExecutionIdentity::Local {
        boot_id: "synthetic-boot".into(),
        pid: 42,
        start_ticks: 100,
    }
}
fn peer() -> ExecutionIdentity {
    ExecutionIdentity::Peer {
        alias: "original-peer".into(),
        execution_key: "execution-1".into(),
        session: "original-session".into(),
    }
}
fn stale<T: std::fmt::Debug>(result: Result<T>) {
    assert!(
        matches!(result, Err(LeaseError::Store(StoreError::StaleEpoch))),
        "{result:?}"
    );
}

#[test]
fn restart_reopen_rebind_once_and_second_restart_fences_both_identities() {
    for evidence in [local(), peer()] {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("db");
        let mut conn = db(&path);
        setup(&conn);
        let who = owner("p");
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        let first = begin_session(&tx, None).unwrap();
        let lease = grant(&tx, &who, new("t", "a", "r"), 0);
        reserve_binding(&tx, &who, &first, &lease, &evidence).unwrap();
        reserve_binding(&tx, &who, &first, &lease, &evidence).unwrap();
        tx.commit().unwrap();
        drop(conn);
        let mut conn = db(&path);
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        assert_eq!(current_session(&tx).unwrap(), Some(first.clone()));
        let second = begin_session(&tx, Some(&first)).unwrap();
        assert_ne!(first.identity, second.identity);
        assert!(second.sequence > first.sequence);
        stale(begin_session(&tx, Some(&first)));
        for field in 0..3 {
            let mut changed = evidence.clone();
            match &mut changed {
                ExecutionIdentity::Local {
                    boot_id,
                    pid,
                    start_ticks,
                } => match field {
                    0 => boot_id.push('x'),
                    1 => *pid += 1,
                    _ => *start_ticks += 1,
                },
                ExecutionIdentity::Peer {
                    alias,
                    execution_key,
                    session,
                } => match field {
                    0 => alias.push('x'),
                    1 => execution_key.push('x'),
                    _ => session.push('x'),
                },
                ExecutionIdentity::PeerV2 { .. } => unreachable!("legacy controls only"),
            }
            stale(reattach(&tx, &who, &first, &second, &lease, &changed, 10));
        }
        let renewed = reattach(&tx, &who, &first, &second, &lease, &evidence, 10).unwrap();
        assert_eq!(renewed.expires_at, LEASE_MS + 10);
        stale(reattach(&tx, &who, &first, &second, &lease, &evidence, 20));
        stale(reattach(
            &tx, &who, &first, &second, &renewed, &evidence, 20,
        ));
        assert_eq!(get_lease(&tx, &who, "t").unwrap(), Some(renewed.clone()));
        tx.commit().unwrap();
        drop(conn);
        let mut conn = db(&path);
        let tx = conn.transaction().unwrap();
        let third = begin_session(&tx, Some(&second)).unwrap();
        stale(reattach(&tx, &who, &first, &third, &renewed, &evidence, 30));
        let rebound = reattach(&tx, &who, &second, &third, &renewed, &evidence, 30).unwrap();
        assert_eq!(
            read_binding(&tx, &who, "t").unwrap().unwrap().lease,
            rebound
        );
        tx.commit().unwrap();
    }
}

#[test]
fn restart_binding_missing_changed_tuple_project_lineage_and_evidence_refuse_without_changes() {
    let mut conn = Connection::open_in_memory().unwrap();
    setup(&conn);
    let tx = conn.transaction().unwrap();
    let who = owner("p");
    let first = begin_session(&tx, None).unwrap();
    let lease = grant(&tx, &who, new("t", "a", "r"), 0);
    let second = begin_session(&tx, Some(&first)).unwrap();
    stale(reattach(&tx, &who, &first, &second, &lease, &local(), 1));
    stale(reserve_binding(&tx, &who, &first, &lease, &local()));
    reserve_binding(&tx, &who, &second, &lease, &local()).unwrap();
    let third = begin_session(&tx, Some(&second)).unwrap();
    let before = tx.total_changes();
    for field in 0..6 {
        let mut changed = lease.clone();
        match field {
            0 => changed.task.push('x'),
            1 => changed.agent.push('x'),
            2 => changed.run.push('x'),
            3 => changed.lineage.push('x'),
            4 => changed.epoch += 1,
            _ => changed.expires_at += 1,
        }
        stale(reattach(&tx, &who, &second, &third, &changed, &local(), 10));
    }
    stale(reattach(
        &tx,
        &owner("other"),
        &second,
        &third,
        &lease,
        &local(),
        10,
    ));
    stale(reattach(&tx, &who, &second, &third, &lease, &peer(), 10));
    assert_eq!(tx.total_changes(), before);
    tx.execute(
        "UPDATE daemon_config SET value='restored' WHERE key='lineage'",
        [],
    )
    .unwrap();
    stale(reattach(&tx, &who, &second, &third, &lease, &local(), 10));
    assert_eq!(get_lease(&tx, &who, "t").unwrap(), Some(lease));
}

#[test]
fn restart_caught_late_sql_failure_and_outer_rollback_preserve_session_binding_and_lease() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("db");
    let mut conn = db(&path);
    setup(&conn);
    let who = owner("p");
    let tx = conn.transaction().unwrap();
    let first = begin_session(&tx, None).unwrap();
    let lease = grant(&tx, &who, new("t", "a", "r"), 0);
    reserve_binding(&tx, &who, &first, &lease, &local()).unwrap();
    tx.commit().unwrap();
    let tx = conn.transaction().unwrap();
    let second = begin_session(&tx, Some(&first)).unwrap();
    tx.execute_batch("CREATE TRIGGER refuse_rebind BEFORE UPDATE ON restart_bindings BEGIN SELECT RAISE(ABORT,'synthetic_rebind_failure'); END;").unwrap();
    let error = reattach(&tx, &who, &first, &second, &lease, &local(), 10).unwrap_err();
    assert!(matches!(error, LeaseError::Sql(_)), "{error:?}");
    assert_eq!(get_lease(&tx, &who, "t").unwrap(), Some(lease.clone()));
    assert_eq!(
        read_binding(&tx, &who, "t").unwrap().unwrap().session,
        first.sequence
    );
    tx.execute_batch("DROP TRIGGER refuse_rebind").unwrap();
    reattach(&tx, &who, &first, &second, &lease, &local(), 10).unwrap();
    tx.rollback().unwrap();
    drop(conn);
    let mut conn = db(&path);
    let tx = conn.transaction().unwrap();
    assert_eq!(current_session(&tx).unwrap(), Some(first.clone()));
    assert_eq!(get_lease(&tx, &who, "t").unwrap(), Some(lease));
    assert_eq!(
        read_binding(&tx, &who, "t").unwrap().unwrap().session,
        first.sequence
    );
    // Failed startup must roll back its inserted history even if caught.
    tx.execute_batch("CREATE TRIGGER refuse_head BEFORE UPDATE ON restart_head BEGIN SELECT RAISE(ABORT,'synthetic_head_failure'); END;").unwrap();
    assert!(matches!(
        begin_session(&tx, Some(&first)),
        Err(LeaseError::Sql(_))
    ));
    let count: i64 = tx
        .query_row("SELECT count(*) FROM restart_sessions", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 1);
    tx.commit().unwrap();
}

#[test]
fn restart_supervised_renewal_keeps_original_evidence_for_reopen() {
    let mut conn = Connection::open_in_memory().unwrap();
    setup(&conn);
    let tx = conn.transaction().unwrap();
    let who = owner("p");
    let first = begin_session(&tx, None).unwrap();
    let lease = grant(&tx, &who, new("t", "a", "r"), 0);
    reserve_binding(&tx, &who, &first, &lease, &local()).unwrap();
    let renewed = renew_binding(&tx, &who, &first, &lease, &local(), 100).unwrap();
    assert_eq!(renewed.expires_at, LEASE_MS + 100);
    stale(renew_binding(&tx, &who, &first, &renewed, &peer(), 200));
    let second = begin_session(&tx, Some(&first)).unwrap();
    let rebound = reattach(&tx, &who, &first, &second, &renewed, &local(), 300).unwrap();
    assert_eq!(rebound.expires_at, LEASE_MS + 300);
}

#[test]
fn restart_child_process_exit_commits_then_parent_reopens() {
    const CHILD: &str = "ORCH_SYNTHETIC_RESTART_DB";
    if let Some(path) = std::env::var_os(CHILD) {
        let mut conn = db(std::path::Path::new(&path));
        setup(&conn);
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        let first = begin_session(&tx, None).unwrap();
        let who = owner("p");
        let lease = grant(&tx, &who, new("t", "a", "r"), 0);
        reserve_binding(&tx, &who, &first, &lease, &local()).unwrap();
        tx.commit().unwrap();
        // Deliberately leave the connection to process exit, not an explicit
        // close in the parent. The parent independently opens the same file.
        std::mem::forget(conn);
        #[cfg(target_os = "linux")]
        crate::sqlite::storage::restart_tests::authority_child(
            &std::path::Path::new(&path).with_extension("owned"),
            false,
        );
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("process.db");
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .env_clear()
        .env(CHILD, &path)
        .env("ORCH_RESTART_PARENT_PID", std::process::id().to_string())
        .env("HOME", tmp.path())
        .env("TMPDIR", tmp.path())
        .env(
            "ORCHESTRY_GLOBAL_CONFIG_PATH",
            tmp.path().join("global.yml"),
        )
        .arg("--exact")
        .arg(
            "sqlite::leases::restart_tests::restart_child_process_exit_commits_then_parent_reopens",
        )
        .status()
        .unwrap();
    assert!(status.success(), "child exit: {status}");
    #[cfg(target_os = "linux")]
    crate::sqlite::storage::restart_tests::authority_parent(&path.with_extension("owned"), false);
    let mut conn = db(&path);
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    let who = owner("p");
    let first = current_session(&tx).unwrap().unwrap();
    let binding = read_binding(&tx, &who, "t").unwrap().unwrap();
    let second = begin_session(&tx, Some(&first)).unwrap();
    let renewed = reattach(&tx, &who, &first, &second, &binding.lease, &local(), 1000).unwrap();
    assert_eq!(renewed.expires_at, LEASE_MS + 1000);
    tx.commit().unwrap();
}

#[test]
fn restart_missing_head_with_history_refuses_instead_of_bootstrapping() {
    let mut conn = Connection::open_in_memory().unwrap();
    setup(&conn);
    let tx = conn.transaction().unwrap();
    begin_session(&tx, None).unwrap();
    tx.execute("DELETE FROM restart_head", []).unwrap();
    assert!(matches!(
        begin_session(&tx, None),
        Err(LeaseError::Corrupt(_))
    ));
}

#[test]
fn restart_invalid_evidence_and_reservation_rollback_never_create_authority() {
    let mut conn = Connection::open_in_memory().unwrap();
    setup(&conn);
    let who = owner("p");
    let tx = conn.transaction().unwrap();
    let first = begin_session(&tx, None).unwrap();
    let lease = grant(&tx, &who, new("t", "a", "r"), 0);
    for evidence in [
        ExecutionIdentity::Local {
            boot_id: "".into(),
            pid: 42,
            start_ticks: 1,
        },
        ExecutionIdentity::Local {
            boot_id: "boot".into(),
            pid: 0,
            start_ticks: 1,
        },
        ExecutionIdentity::Local {
            boot_id: "boot".into(),
            pid: 42,
            start_ticks: 0,
        },
        ExecutionIdentity::Peer {
            alias: "peer".into(),
            execution_key: "".into(),
            session: "s".into(),
        },
        ExecutionIdentity::Peer {
            alias: "peer".into(),
            execution_key: "key".into(),
            session: "".into(),
        },
    ] {
        stale(reserve_binding(&tx, &who, &first, &lease, &evidence));
    }
    assert!(read_binding(&tx, &who, "t").unwrap().is_none());
    reserve_binding(&tx, &who, &first, &lease, &local()).unwrap();
    stale(reserve_binding(&tx, &who, &first, &lease, &peer()));
    tx.rollback().unwrap();
    let tx = conn.transaction().unwrap();
    assert!(current_session(&tx).unwrap().is_none());
    assert!(read_binding(&tx, &who, "t").unwrap().is_none());
    assert!(get_lease(&tx, &who, "t").unwrap().is_none());
    let count: i64 = tx
        .query_row("SELECT count(*) FROM task_epochs", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn restart_unconsumed_binding_cannot_skip_an_incarnation() {
    let mut conn = Connection::open_in_memory().unwrap();
    setup(&conn);
    let tx = conn.transaction().unwrap();
    let who = owner("p");
    let first = begin_session(&tx, None).unwrap();
    let lease = grant(&tx, &who, new("t", "a", "r"), 0);
    reserve_binding(&tx, &who, &first, &lease, &local()).unwrap();
    let second = begin_session(&tx, Some(&first)).unwrap();
    let third = begin_session(&tx, Some(&second)).unwrap();
    stale(reattach(&tx, &who, &first, &third, &lease, &local(), 10));
    assert_eq!(get_lease(&tx, &who, "t").unwrap(), Some(lease));
    assert_eq!(
        read_binding(&tx, &who, "t").unwrap().unwrap().session,
        first.sequence
    );
}

#[test]
fn restart_child_exit_without_commit_rolls_back_authority_and_lease() {
    const CHILD: &str = "ORCH_SYNTHETIC_RESTART_ROLLBACK_DB";
    if let Some(path) = std::env::var_os(CHILD) {
        let mut conn = db(std::path::Path::new(&path));
        setup(&conn);
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        let first = begin_session(&tx, None).unwrap();
        let who = owner("p");
        let lease = grant(&tx, &who, new("t", "a", "r"), 0);
        reserve_binding(&tx, &who, &first, &lease, &local()).unwrap();
        // Bypass Rust destructors to exercise SQLite recovery after the actual
        // writing process disappears with uncommitted authority and lease rows.
        #[cfg(target_os = "linux")]
        crate::sqlite::storage::restart_tests::authority_child(
            &std::path::Path::new(&path).with_extension("owned"),
            true,
        );
        std::process::exit(0);
    }
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("uncommitted.db");
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .env_clear().env(CHILD, &path).env("ORCH_RESTART_PARENT_PID", std::process::id().to_string()).env("HOME", tmp.path()).env("TMPDIR", tmp.path())
        .env("ORCHESTRY_GLOBAL_CONFIG_PATH", tmp.path().join("global.yml"))
        .arg("--exact")
        .arg("sqlite::leases::restart_tests::restart_child_exit_without_commit_rolls_back_authority_and_lease")
        .status().unwrap();
    assert!(status.success(), "child exit: {status}");
    #[cfg(target_os = "linux")]
    crate::sqlite::storage::restart_tests::authority_parent(&path.with_extension("owned"), true);
    let mut conn = db(&path);
    let tx = conn.transaction().unwrap();
    assert!(current_session(&tx).unwrap().is_none());
    assert!(get_lease(&tx, &owner("p"), "t").unwrap().is_none());
    assert!(read_binding(&tx, &owner("p"), "t").unwrap().is_none());
    let count: i64 = tx
        .query_row("SELECT count(*) FROM task_epochs", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 0);
    tx.commit().unwrap();
}

fn peer_v2() -> ExecutionIdentity {
    ExecutionIdentity::PeerV2 {
        controller_id: "original-controller".into(),
        alias: "original-alias".into(),
        execution_key: "original/key".into(),
        worker_task_id: "tsk_mirror".into(),
        session: format!("worker-original:{}", "n".repeat(32)),
    }
}

#[test]
fn peer_v2_strict_codec_keeps_legacy_bytes_and_rejects_invalid_rows() {
    assert_eq!(
        serde_json::to_string(&peer()).unwrap(),
        r#"{"kind":"peer","alias":"original-peer","execution_key":"execution-1","session":"original-session"}"#
    );
    assert_eq!(
        serde_json::to_string(&local()).unwrap(),
        r#"{"kind":"local","boot_id":"synthetic-boot","pid":42,"start_ticks":100}"#
    );
    let valid = serde_json::to_string(&peer_v2()).unwrap();
    let value: serde_json::Value = serde_json::from_str(&valid).unwrap();
    assert_eq!(value.as_object().unwrap().len(), 6);
    assert_eq!(
        serde_json::from_str::<ExecutionIdentity>(&valid).unwrap(),
        peer_v2()
    );
    let mut invalid = Vec::new();
    for field in [
        "controller_id",
        "alias",
        "execution_key",
        "worker_task_id",
        "session",
    ] {
        let mut missing = value.clone();
        missing.as_object_mut().unwrap().remove(field);
        invalid.push(missing.to_string());
        for bad in ["".to_owned(), "bad\u{0}id".into(), "x".repeat(4097)] {
            let mut changed = value.clone();
            changed[field] = bad.into();
            invalid.push(changed.to_string());
        }
        let mut wrong_type = value.clone();
        wrong_type[field] = serde_json::json!(42);
        invalid.push(wrong_type.to_string());
        invalid.push(valid.replacen(
            &format!("\"{field}\":"),
            &format!("\"{field}\":\"duplicate\",\"{field}\":"),
            1,
        ));
    }
    for bad_session in [
        "legacy",
        "worker:n",
        "worker::aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "worker:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa!",
        ":aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    ] {
        let mut changed = value.clone();
        changed["session"] = bad_session.into();
        invalid.push(changed.to_string());
    }
    let mut unknown = value.clone();
    unknown["extra"] = true.into();
    invalid.push(unknown.to_string());
    let mut conn = Connection::open_in_memory().unwrap();
    setup(&conn);
    let tx = conn.transaction().unwrap();
    let who = owner("p");
    let session = begin_session(&tx, None).unwrap();
    let lease = grant(&tx, &who, new("t", "a", "r"), 0);
    reserve_binding(&tx, &who, &session, &lease, &peer_v2()).unwrap();
    for json in invalid {
        // Oversize is separately enforced by SQL as well as the decoder.
        if json.len() > 4096 {
            assert!(
                tx.execute("UPDATE restart_bindings SET evidence=?1", [&json])
                    .is_err()
            );
            continue;
        }
        tx.execute("UPDATE restart_bindings SET evidence=?1", [&json])
            .unwrap();
        assert!(read_binding(&tx, &who, "t").is_err(), "accepted {json}");
    }
    for id in [local(), peer()] {
        tx.execute(
            "UPDATE restart_bindings SET evidence=?1",
            [serde_json::to_string(&id).unwrap()],
        )
        .unwrap();
        assert_eq!(read_binding(&tx, &who, "t").unwrap().unwrap().evidence, id);
    }
}

#[test]
fn peer_v2_sql_duplicate_conflict_each_field_and_rollback_are_atomic() {
    let mut conn = Connection::open_in_memory().unwrap();
    setup(&conn);
    let tx = conn.transaction().unwrap();
    let who = owner("p");
    let session = begin_session(&tx, None).unwrap();
    let lease = grant(&tx, &who, new("t", "a", "r"), 0);
    let evidence = peer_v2();
    reserve_binding(&tx, &who, &session, &lease, &evidence).unwrap();
    let before = read_binding(&tx, &who, "t").unwrap();
    reserve_binding(&tx, &who, &session, &lease, &evidence).unwrap();
    for field in [
        "controller_id",
        "alias",
        "execution_key",
        "worker_task_id",
        "session",
    ] {
        let mut changed = serde_json::to_value(&evidence).unwrap();
        changed[field] = format!("{}x", changed[field].as_str().unwrap()).into();
        let changed: ExecutionIdentity = serde_json::from_value(changed).unwrap();
        stale(reserve_binding(&tx, &who, &session, &lease, &changed));
        assert_eq!(read_binding(&tx, &who, "t").unwrap(), before);
        assert_eq!(get_lease(&tx, &who, "t").unwrap(), Some(lease.clone()));
    }
    tx.rollback().unwrap();
    let tx = conn.transaction().unwrap();
    assert!(read_binding(&tx, &who, "t").unwrap().is_none());
    assert!(get_lease(&tx, &who, "t").unwrap().is_none());
}
