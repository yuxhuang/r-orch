use super::*;
use crate::sqlite::{open_connection, test_data};
use rusqlite::types::Value;
fn steps() -> [&'static str; 9] {
    [
        INITIAL_SCHEMA,
        ATTENTION_FACTS,
        TASK_FORMAT,
        AGENT_TEAM_RUN,
        CONTEXT_CONFIG_TEMPLATE_GOAL,
        MESSAGE_FORMAT,
        RETRY_OCCURRENCES,
        RESTART_SESSIONS,
        PEER_RESERVATIONS,
    ]
}
fn plenty() -> DiskSpace {
    DiskSpace {
        available: 100 << 30,
        total: 200 << 30,
    }
}
fn bindings(conn: &Connection) -> Vec<Vec<Value>> {
    conn.prepare("SELECT * FROM restart_bindings ORDER BY project_id,task_id")
        .unwrap()
        .query_map([], |r| (0..9).map(|i| r.get(i)).collect())
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}
#[test]
fn reservation_upgrade_preserves_prior_bindings_and_rolls_back_late_ledger_failure() {
    let (_temp, data) = test_data();
    let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    apply_migrations(&data, &mut conn, &steps()[..8], plenty()).unwrap();
    conn.execute(
        "INSERT INTO projects VALUES('p','p','synthetic','active',0,1)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO restart_sessions(identity,lineage,previous) VALUES(?1,'original',NULL)",
        ["i".repeat(32)],
    )
    .unwrap();
    conn.execute("INSERT INTO restart_head VALUES(1,1)", [])
        .unwrap();
    let evidence = [
        r#"{"kind":"local","boot_id":"boot","pid":42,"start_ticks":1}"#.to_owned(),
        r#"{"kind":"peer","alias":"legacy","execution_key":"old-key","session":"legacy-session"}"#
            .to_owned(),
        format!(
            r#"{{"kind":"peer_v2","controller_id":"controller","alias":"worker","execution_key":"key","worker_task_id":"mirror","session":"worker:{}"}}"#,
            "n".repeat(32)
        ),
    ];
    for (i, e) in evidence.iter().enumerate() {
        conn.execute(
            "INSERT INTO restart_bindings VALUES('p',?1,?2,?3,'original',1,120000,1,?4)",
            rusqlite::params![format!("t{i}"), format!("a{i}"), format!("r{i}"), e],
        )
        .unwrap();
    }
    let before = bindings(&conn);
    conn.execute_batch("CREATE TRIGGER refuse_reservation_ledger BEFORE INSERT ON schema_migrations WHEN NEW.version=9 BEGIN SELECT RAISE(ABORT,'synthetic reservation ledger'); END;").unwrap();
    assert!(apply_migrations(&data, &mut conn, &steps(), plenty()).is_err());
    drop(conn);
    let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    assert_eq!(bindings(&conn), before);
    let state:(i64,i64,i64)=conn.query_row("SELECT (SELECT user_version FROM pragma_user_version),(SELECT count(*) FROM schema_migrations),(SELECT count(*) FROM sqlite_schema WHERE name='peer_reservations')",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
    assert_eq!(state, (8, 8, 0));
    conn.execute_batch("DROP TRIGGER refuse_reservation_ledger")
        .unwrap();
    apply_migrations(&data, &mut conn, &steps(), plenty()).unwrap();
    assert_eq!(bindings(&conn), before);
    assert_eq!(
        conn.query_row("SELECT count(*) FROM peer_reservations", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    drop(conn);
    let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    assert_eq!(bindings(&conn), before);
    assert!(matches!(
        apply_migrations(&data, &mut conn, &steps()[..8], plenty()),
        Err(SqliteError::NewerSchema {
            database: 9,
            binary: 8
        })
    ));
    assert_eq!(bindings(&conn), before);
    conn.execute(
        "INSERT INTO projects VALUES('unrelated','unrelated','ordinary','active',0,1)",
        [],
    )
    .unwrap();
}
