use super::super::positions::{Finding, Table, walk};
use super::{database, open_reader, owner, request, writer};
use crate::sqlite::{
    FailureState, connection::verify::IntegrityMode, read_pool::ActiveReads, verify::Name,
    verify::Stop,
};
use rusqlite::{Connection, params};

fn task(db: &Connection, project: &str, id: &str, position: i64) {
    db.execute(
        "INSERT INTO tasks(project_id,id,title,description,status,priority,attempts,max_attempts,
                           position,created_by_kind,created_at,updated_at,revision)
         VALUES (?1,?2,'','','todo',1,0,1,?3,'owner',0,0,1)",
        params![project, id, position],
    )
    .unwrap();
}

fn message(db: &Connection, project: &str, id: &str, position: i64) {
    db.execute(
        "INSERT INTO messages(project_id,id,from_agent_id,subject,body,created_at_text,
                              channel,status,position,revision)
         VALUES (?1,?2,'sender','','','','direct','pending',?3,1)",
        params![project, id, position],
    )
    .unwrap();
}

fn counter(db: &Connection, project: &str, counter: &str, value: i64) {
    db.execute(
        "INSERT INTO counters VALUES (?1,?2,?3)",
        params![project, counter, value],
    )
    .unwrap();
}

fn collect(db: &mut Connection, options: &super::Request<'_>) -> (Result<(), Stop>, Vec<Finding>) {
    let tx = db.transaction().unwrap();
    let mut findings = Vec::new();
    let result = walk(&tx, options, |finding| {
        findings.push(finding);
        Ok(())
    });
    (result, findings)
}

#[test]
fn valid_gaps_and_watermarks_in_all_nine_families_are_project_local() {
    let (_temp, data) = database();
    let db = writer(&data.database_path());
    db.execute_batch(
        "INSERT INTO agents(project_id,id,name,adapter,config,position,revision)
            VALUES ('p','a','a','synthetic','{}',2,1);
         INSERT INTO context_entries(project_id,key,value,set_by_kind,position,revision)
            VALUES ('p','a','','owner',2,1);
         INSERT INTO goals(project_id,id,title,description,status,position,revision)
            VALUES ('p','a','','','active',2,1);
         INSERT INTO project_config(project_id,key,value,position,revision) VALUES ('p','a','',2,1);
         INSERT INTO runs(project_id,id,task_id,agent_id,status,position,revision)
            VALUES ('p','a','a','a','succeeded',2,1);
         INSERT INTO teams(project_id,id,name,lead_agent_id,created_at_text,status,config,position,revision)
            VALUES ('p','a','a','a','','active','{}',2,1);
         INSERT INTO templates(project_id,name,body,position,revision) VALUES ('p','a','',2,1);",
    )
    .unwrap();
    task(&db, "p", "a", 2);
    task(&db, "p", "b", 4);
    message(&db, "p", "a", 2);
    for suffix in [
        "agent", "context", "goal", "message", "config", "run", "task", "team", "template",
    ] {
        counter(&db, "p", &format!("position:{suffix}"), i64::MAX);
    }
    task(&db, "other", "a", 2);
    task(&db, "other", "b", 2);
    message(&db, "other", "a", 0);
    counter(&db, "other", "position:task", -1);

    let caller = owner();
    let failure = FailureState::new();
    let active = ActiveReads::default();
    let mut options = request(&caller, &failure, &active, IntegrityMode::Quick);
    options.bounds.rows_per_walk = 10;
    let mut reader = open_reader(&data).unwrap();
    assert_eq!(collect(&mut reader, &options), (Ok(()), vec![]));
    // A healthy row in the last family still consumes a slot.
    options.bounds.rows_per_walk -= 1;
    assert_eq!(
        collect(&mut reader, &options),
        (Err(Stop::RowLimit), vec![])
    );
}

#[test]
fn named_damage_keeps_its_prefix_at_the_row_or_finding_limit() {
    let (_temp, data) = database();
    let db = writer(&data.database_path());
    counter(&db, "p", "position:context", -1);
    counter(&db, "p", "position:task", 2);
    counter(&db, "other", "position:message", 3);
    message(&db, "p", "a", 3);
    message(&db, "p", "b", 3);
    message(&db, "p", "c", 3);
    task(&db, "p", "a", -1);
    task(&db, "p", "b", 3);
    let expected = [
        Finding::NegativeCounter {
            table: Table::ContextEntries,
            counter: -1,
        },
        Finding::MissingCounter {
            table: Table::Messages,
        },
        Finding::Duplicate {
            table: Table::Messages,
            position: 3,
        },
        Finding::Nonpositive {
            table: Table::Tasks,
            row: Name::Id("a".into()),
            position: -1,
        },
        Finding::BeyondCounter {
            table: Table::Tasks,
            row: Name::Id("b".into()),
            position: 3,
            counter: 2,
        },
    ];
    let caller = owner();
    let failure = FailureState::new();
    let active = ActiveReads::default();
    let mut options = request(&caller, &failure, &active, IntegrityMode::Quick);
    let mut reader = open_reader(&data).unwrap();
    let (result, findings) = collect(&mut reader, &options);
    assert_eq!(result, Ok(()));
    assert_eq!(findings, expected);
    options.bounds.rows_per_walk = 4;
    let (result, findings) = collect(&mut reader, &options);
    assert_eq!(result, Err(Stop::RowLimit));
    assert_eq!(findings, expected[..4]);
    let tx = reader.transaction().unwrap();
    let mut findings = Vec::new();
    assert_eq!(
        walk(&tx, &options, |item| {
            if findings.len() == 2 {
                return Err(Stop::FindingLimit);
            }
            findings.push(item);
            Ok(())
        }),
        Err(Stop::FindingLimit)
    );
    assert_eq!(findings, expected[..2]);
}

#[test]
fn the_walk_sees_the_old_row_and_counter_in_one_read_only_pin() {
    let (_temp, data) = database();
    let mut db = writer(&data.database_path());
    task(&db, "p", "a", 2);
    counter(&db, "p", "position:task", 1);
    let caller = owner();
    let failure = FailureState::new();
    let active = ActiveReads::default();
    let options = request(&caller, &failure, &active, IntegrityMode::Quick);
    let mut reader = open_reader(&data).unwrap();
    let pin = reader.transaction().unwrap();
    pin.query_row("SELECT position FROM tasks WHERE id='a'", [], |r| {
        r.get::<_, i64>(0)
    })
    .unwrap();
    let later = db.transaction().unwrap();
    later
        .execute_batch("UPDATE tasks SET position=5; UPDATE counters SET value=4;")
        .unwrap();
    later.commit().unwrap();
    let changes: i64 = db
        .query_row("PRAGMA data_version", [], |r| r.get(0))
        .unwrap();
    let before = std::fs::read(data.database_path()).unwrap();
    let mut findings = Vec::new();
    walk(&pin, &options, |f| {
        findings.push(f);
        Ok(())
    })
    .unwrap();
    assert_eq!(
        findings,
        [Finding::BeyondCounter {
            table: Table::Tasks,
            row: Name::Id("a".into()),
            position: 2,
            counter: 1,
        }]
    );
    pin.rollback().unwrap();
    assert_eq!(
        collect(&mut reader, &options),
        (
            Ok(()),
            vec![Finding::BeyondCounter {
                table: Table::Tasks,
                row: Name::Id("a".into()),
                position: 5,
                counter: 4,
            }]
        )
    );
    assert_eq!(
        db.query_row("PRAGMA data_version", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        changes
    );
    assert_eq!(std::fs::read(data.database_path()).unwrap(), before);
}

#[test]
fn cancellation_keeps_the_findings_already_given_to_the_sink() {
    let (_temp, data) = database();
    let db = writer(&data.database_path());
    task(&db, "p", "a", 1);
    task(&db, "p", "b", 1);
    let caller = owner();
    let failure = FailureState::new();
    let active = ActiveReads::default();
    let options = request(&caller, &failure, &active, IntegrityMode::Quick);
    let mut reader = open_reader(&data).unwrap();
    let tx = reader.transaction().unwrap();
    let mut findings = Vec::new();
    assert_eq!(
        walk(&tx, &options, |finding| {
            findings.push(finding);
            options.bounds.cancel.cancel();
            Ok(())
        }),
        Err(Stop::Cancelled)
    );
    assert_eq!(
        findings,
        [Finding::MissingCounter {
            table: Table::Tasks
        }]
    );
}

#[test]
fn key_forms_remain_distinct_and_an_oversized_key_is_unavailable() {
    let (_temp, data) = database();
    let db = writer(&data.database_path());
    let digest = "a".repeat(64);
    db.execute(
        "INSERT INTO project_config(project_id,key,key_form,key_sha256,key_bytes,value,position,revision)
         VALUES ('p',?1,0,NULL,NULL,'',0,1), ('p',?1,1,?1,65537,'',0,1)",
        [&digest],
    )
    .unwrap();
    counter(&db, "p", "position:config", 0);
    task(&db, "p", &"x".repeat(65537), 0);
    counter(&db, "p", "position:task", 0);
    let caller = owner();
    let failure = FailureState::new();
    let active = ActiveReads::default();
    let options = request(&caller, &failure, &active, IntegrityMode::Quick);
    let mut reader = open_reader(&data).unwrap();
    let (result, findings) = collect(&mut reader, &options);
    assert_eq!(result, Ok(()));
    assert_eq!(
        findings,
        [
            Finding::Nonpositive {
                table: Table::ProjectConfig,
                row: Name::Id(digest.clone()),
                position: 0
            },
            Finding::Duplicate {
                table: Table::ProjectConfig,
                position: 0
            },
            Finding::Nonpositive {
                table: Table::ProjectConfig,
                row: Name::Sha256(digest),
                position: 0
            },
            Finding::Nonpositive {
                table: Table::Tasks,
                row: Name::Unavailable,
                position: 0
            },
        ]
    );
}
