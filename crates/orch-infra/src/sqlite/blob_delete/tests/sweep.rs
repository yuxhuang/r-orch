use super::super::sweep::select_and_age;
use super::*;

fn insert_registration(tx: &Transaction<'_>, hash: &str, since: Option<i64>) {
    tx.execute(
        "INSERT INTO blobs VALUES(?1,?2,4,'disk',0,?3)",
        params![OLD, hash, since],
    )
    .unwrap();
}

#[test]
fn all_naming_families_in_another_project_clear_stale_marks() {
    let f = Fixture::new();
    let mut conn = open_connection(&f.data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let tx = conn.transaction().unwrap();
    let hashes: Vec<_> = (0..7).map(|n| format!("{n:064x}")).collect();
    for hash in &hashes {
        insert_registration(&tx, hash, Some(1));
    }
    tx.execute(
        "INSERT INTO task_blob_refs VALUES (?1,'task','/description',0,?2,4)",
        params![NEW, hashes[0]],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO entity_blob_refs VALUES (?1,'message',0,'message','/body',0,?2,4)",
        params![NEW, hashes[1]],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO retry_blob_refs VALUES (?1,'dangling',0,?2,4)",
        params![NEW, hashes[2]],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO task_attachments VALUES (?1,'task','attachment',?2)",
        params![NEW, hashes[3]],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO runs(project_id,id,task_id,agent_id,status,revision,prompt_sha256)
         VALUES (?1,'run','task','agent','failed',1,?2)",
        params![NEW, hashes[4]],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO run_events VALUES
         (?1,'run',0,0,'output',json_array('orch.event.blob.v1',?2)),
         (?1,'run',1,0,'output',json_object('nested',json_array('orch.event.blob.v1',?3)))",
        params![NEW, hashes[5], hashes[6]],
    )
    .unwrap();

    let page = select_and_age(&tx, &f.disk, OLD, None, NOW).unwrap();
    assert_eq!(page.eligible, [hashes[6].parse::<BlobHash>().unwrap()]);
    assert_eq!(page.next, None);
    let cleared: i64 = tx
        .query_row(
            "SELECT count(*) FROM blobs WHERE unreferenced_since IS NULL",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(cleared, 6);
}

#[test]
fn shared_file_survives_rollback_and_grace_restarts_after_a_new_name() {
    let f = Fixture::new();
    f.with_writer(|writer| {
        f.register(&writer, OLD, true).wait().unwrap();
        writer
            .submit(Lane::Maintenance, None, move |tx| {
                tx.execute("DELETE FROM task_attachments WHERE project_id=?1", [OLD])?;
                Ok(())
            })
            .unwrap()
            .wait()
            .unwrap();
        let scan = |project: &'static str, now, abort| {
            let disk = f.disk.clone();
            writer
                .submit(Lane::Maintenance, None, move |tx| {
                    let eligible = select_and_age(tx, &disk, project, None, now)?.eligible;
                    if abort {
                        return Err(SqliteError::TransactionAborted);
                    }
                    Ok(eligible)
                })
                .unwrap()
                .wait()
        };
        assert!(matches!(
            scan(OLD, NOW, true),
            Err(SqliteError::TransactionAborted)
        ));
        assert_eq!(f.registrations(), [(OLD.into(), None)]);
        assert!(scan(OLD, NOW, false).unwrap().is_empty());
        assert_eq!(f.registrations(), [(OLD.into(), Some(NOW))]);
        assert!(scan(OLD, NOW + GRACE_MS - 1, false).unwrap().is_empty());
        assert_eq!(scan(OLD, NOW + GRACE_MS, false).unwrap(), [f.hash]);
        assert_eq!(scan(OLD, NOW + GRACE_MS + 1, false).unwrap(), [f.hash]);

        f.register(&writer, NEW, true).wait().unwrap();
        assert!(scan(OLD, NOW + GRACE_MS + 1, false).unwrap().is_empty());
        assert_eq!(f.registrations(), [(NEW.into(), None), (OLD.into(), None)]);
        f.assert_readable(NEW);
        let remove_new_name = || {
            writer
                .submit(Lane::Maintenance, None, |tx| {
                    tx.execute("DELETE FROM task_attachments WHERE project_id=?1", [NEW])?;
                    Ok(())
                })
                .unwrap()
                .wait()
                .unwrap();
        };
        remove_new_name();

        let restarted = NOW + 2 * GRACE_MS;
        assert!(scan(OLD, restarted, false).unwrap().is_empty());
        assert_eq!(
            f.registrations(),
            [(NEW.into(), None), (OLD.into(), Some(restarted))]
        );
        assert!(scan(NEW, restarted, false).unwrap().is_empty());
        assert_eq!(scan(OLD, restarted + GRACE_MS, false).unwrap(), [f.hash]);

        // A new name can come and go between visits. The registration reset in the other
        // project still prevents nomination based on this project's stale age.
        f.register(&writer, NEW, true).wait().unwrap();
        remove_new_name();
        let reobserved = restarted + GRACE_MS + 1;
        assert!(scan(OLD, reobserved, false).unwrap().is_empty());
        assert!(scan(NEW, reobserved, false).unwrap().is_empty());
        assert!(
            scan(OLD, reobserved + GRACE_MS - 1, false)
                .unwrap()
                .is_empty()
        );
        assert_eq!(scan(OLD, reobserved + GRACE_MS, false).unwrap(), [f.hash]);
        f.assert_file_whole();
    });
}

#[test]
fn damaged_naming_refuses_marks_even_if_the_caller_commits() {
    let f = Fixture::new();
    let mut conn = open_connection(&f.data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let tx = conn.transaction().unwrap();
    let hash = f.hash.to_string();
    insert_registration(&tx, &hash, None);
    let mut duplicate: serde_json::Value = serde_json::from_str(include_str!(
        "../../migrations/retry_occurrences/fixtures/g0.json"
    ))
    .unwrap();
    let chunks = duplicate["blob"]["chunks"].as_array_mut().unwrap();
    chunks.push(chunks[0].clone());
    tx.execute(
        "INSERT INTO retry_queue VALUES (?1,'task',1,0,?2)",
        params![OLD, duplicate.to_string()],
    )
    .unwrap();
    assert!(matches!(
        select_and_age(&tx, &f.disk, OLD, None, NOW),
        Err(SqliteError::RetryMessageCorrupt("document members"))
    ));

    // Another project's retry check is independent, but visible foreign occurrences still count.
    tx.execute("UPDATE retry_queue SET project_id=?1", [NEW])
        .unwrap();
    tx.execute(
        "INSERT INTO retry_blob_refs VALUES (?1,'task',0,?2,4)",
        params![NEW, hash],
    )
    .unwrap();
    let page = select_and_age(&tx, &f.disk, OLD, None, NOW).unwrap();
    assert!(page.eligible.is_empty());
    let since: Option<i64> = tx
        .query_row("SELECT unreferenced_since FROM blobs", [], |r| r.get(0))
        .unwrap();
    assert_eq!(since, None);
    tx.execute("DELETE FROM retry_blob_refs", []).unwrap();
    tx.execute(
        "INSERT INTO run_events VALUES (?1,'run',0,0,'output',json_array('orch.event.blob.v1'))",
        [NEW],
    )
    .unwrap();
    assert!(matches!(
        select_and_age(&tx, &f.disk, OLD, None, NOW),
        Err(SqliteError::EventCorrupt(_))
    ));
    tx.commit().unwrap();
    assert_eq!(f.registrations(), [(OLD.into(), None)]);
}

#[test]
fn resumes_after_the_last_selected_hash_even_when_the_page_has_no_candidates() {
    let f = Fixture::new();
    let mut conn = open_connection(&f.data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let tx = conn.transaction().unwrap();
    for n in 0..129 {
        insert_registration(&tx, &format!("{n:064x}"), None);
    }
    let first = select_and_age(&tx, &f.disk, OLD, None, NOW).unwrap();
    assert!(first.eligible.is_empty());
    assert_eq!(first.next.unwrap().to_string(), format!("{:064x}", 127));
    let second = select_and_age(&tx, &f.disk, OLD, first.next.as_ref(), NOW + 1).unwrap();
    assert!(second.eligible.is_empty());
    assert_eq!(second.next, None);
    let times: (i64, Option<i64>, Option<i64>) = tx
        .query_row(
            "SELECT count(unreferenced_since), min(unreferenced_since), max(unreferenced_since) FROM blobs",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(times, (129, Some(NOW), Some(NOW + 1)));
}
