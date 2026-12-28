use super::{Connection, ConnectionRole, Path, Synchronous, migrate, open_connection, stamp};
use crate::sqlite::test_data;

const NOW: i64 = 1_767_225_600_000;

fn staged_database() -> (tempfile::TempDir, crate::data_dir::DataDir) {
    let (temp, data) = test_data();
    let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    migrate(&data, &mut conn).unwrap();
    conn.execute_batch(
        "INSERT INTO leases (
             project_id,task_id,run_id,agent_id,worker_id,epoch,lineage,state,
             granted_at,renewed_at,expires_at
         ) SELECT 'p','task','leased','agent','local_worker',1,value,'active',0,0,1
           FROM daemon_config WHERE key='lineage';
         INSERT INTO intents (project_id,id,run_id,kind,payload,created_at,done_at) VALUES
             ('p',1,'leased','process.stop','{}',1,NULL),
             ('q',1,'unleased','process.stop','{}',2,NULL),
             ('q',2,'previous','process.stop','{}',3,4),
             ('q',3,NULL,'workspace.remove','{}',5,NULL);
         INSERT INTO runs (
             project_id,id,task_id,agent_id,run_no,counted,epoch,status,revision
         ) VALUES ('p','leased','task','agent',1,0,1,'succeeded',1);",
    )
    .unwrap();
    // A lease is closed only when it fits a stored run. This one is finished, so
    // the closing reads its record and leaves it.
    let detail = r#"{"id":"leased","status":"succeeded"}"#;
    conn.execute(
        "INSERT INTO entity_details (
             project_id,family,key_form,entity_key,format,detail,detail_bytes,detail_sha256
         ) VALUES ('p','run',0,'leased',1,?1,?2,?3)",
        (
            detail,
            i64::try_from(detail.len()).expect("a short record"),
            crate::blob::BlobHash::of(detail.as_bytes()).to_string(),
        ),
    )
    .expect("the run record");
    drop(conn);
    (temp, data)
}

type IntentRow = (
    String,
    i64,
    Option<String>,
    Option<String>,
    String,
    String,
    i64,
    Option<i64>,
);

fn intents(database: &Path) -> Vec<IntentRow> {
    let conn = Connection::open(database).unwrap();
    conn.prepare(
        "SELECT project_id,id,worker_id,run_id,kind,payload,created_at,done_at
         FROM intents ORDER BY project_id,id",
    )
    .unwrap()
    .query_map([], |r| {
        Ok((
            r.get(0)?,
            r.get(1)?,
            r.get(2)?,
            r.get(3)?,
            r.get(4)?,
            r.get(5)?,
            r.get(6)?,
            r.get(7)?,
        ))
    })
    .unwrap()
    .collect::<rusqlite::Result<_>>()
    .unwrap()
}

#[test]
fn stamp_completes_pending_stop_intents_across_projects() {
    let (_temp, data) = staged_database();
    let database = data.database_path();
    let mut expected = intents(&database);
    expected[0].7 = Some(NOW);
    expected[1].7 = Some(NOW);

    let (_, _, ended) = stamp(&database, NOW, None, None).unwrap();

    assert_eq!(ended.len(), 1);
    assert_eq!(ended[0].1.run, "leased");
    assert_eq!(intents(&database), expected);
}

#[test]
fn stamp_refuses_when_a_stop_intent_stays_pending() {
    let (_temp, data) = staged_database();
    let database = data.database_path();
    let before = intents(&database);
    let conn = Connection::open(&database).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER ignore_one_stop BEFORE UPDATE OF done_at ON intents
         WHEN old.project_id='q'
         BEGIN SELECT RAISE(IGNORE); END;",
    )
    .unwrap();
    drop(conn);

    let error = stamp(&database, NOW, None, None).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("still holds pending stop intents")
    );
    assert_eq!(intents(&database), before);
}

#[test]
fn stamp_rolls_back_completed_stops_and_ended_leases_on_error() {
    let (_temp, data) = staged_database();
    let database = data.database_path();
    let before = intents(&database);
    let conn = Connection::open(&database).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER fail_generation BEFORE INSERT ON daemon_config
         WHEN new.key='generation'
         BEGIN SELECT RAISE(ABORT,'synthetic generation write failure'); END;",
    )
    .unwrap();
    drop(conn);

    let error = stamp(&database, NOW, None, None).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("synthetic generation write failure")
    );
    assert_eq!(intents(&database), before);
    let conn = Connection::open(&database).unwrap();
    let leases: i64 = conn
        .query_row("SELECT count(*) FROM leases", [], |r| r.get(0))
        .unwrap();
    assert_eq!(leases, 1);
}
