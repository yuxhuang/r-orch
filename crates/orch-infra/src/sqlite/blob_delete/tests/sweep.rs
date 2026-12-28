use super::super::sweep::{Retirement, select_and_age, submit_retirement};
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

fn retire(
    f: &Fixture,
    writer: &WriterHandle,
    exclusion: &DeletionExclusion,
    project: &str,
    now: i64,
) -> Result<Retirement> {
    submit_retirement(
        writer,
        f.disk.clone(),
        exclusion.clone(),
        caller(project),
        None,
        now,
    )?
    .wait()
}

fn page(intents: &[u64]) -> Retirement {
    Retirement::Page {
        intents: intents.to_vec(),
        next: None,
    }
}

fn run_sql(writer: &WriterHandle, sql: &'static str) {
    writer
        .submit(Lane::Maintenance, None, move |tx| {
            tx.execute_batch(sql)?;
            Ok(())
        })
        .unwrap()
        .wait()
        .unwrap();
}

#[test]
fn retirement_issues_one_delete_and_leaves_the_file_and_rowless_objects() {
    let f = Fixture::new();
    f.with_writer(|writer| {
        let free = DeletionExclusion::default();
        // Published without a row, as a stop between the put and the commit leaves it.
        let rowless = f.disk.put(b"rowless").unwrap();
        f.register(&writer, OLD, true).wait().unwrap();
        run_sql(&writer, "DELETE FROM task_attachments");

        assert_eq!(retire(&f, &writer, &free, OLD, NOW).unwrap(), page(&[]));
        let early = NOW + GRACE_MS - 1;
        assert_eq!(retire(&f, &writer, &free, OLD, early).unwrap(), page(&[]));
        assert_eq!(f.registrations(), [(OLD.into(), Some(NOW))]);

        let due = NOW + GRACE_MS;
        assert_eq!(retire(&f, &writer, &free, OLD, due).unwrap(), page(&[1]));
        assert!(f.registrations().is_empty());
        assert_eq!(f.done_at(1), None);
        f.assert_file_whole();

        assert_eq!(retire(&f, &writer, &free, OLD, due + 1).unwrap(), page(&[]));
        assert_eq!(f.intent_count(), 1);

        assert_eq!(f.delete(&writer, 1), BlobDeleteOutcome::Deleted);
        f.assert_file_gone();
        assert_eq!(f.disk.get(&rowless).unwrap(), b"rowless");
    });
}

#[test]
fn a_hold_or_a_new_name_at_the_cutoff_retires_nothing() {
    let f = Fixture::new();
    f.with_writer(|writer| {
        let exclusion = DeletionExclusion::default();
        f.register(&writer, OLD, true).wait().unwrap();
        run_sql(&writer, "DELETE FROM task_attachments");
        assert_eq!(retire(&f, &writer, &exclusion, OLD, NOW).unwrap(), page(&[]));
        let due = NOW + GRACE_MS;

        let hold = exclusion.hold();
        assert_eq!(
            retire(&f, &writer, &exclusion, OLD, due).unwrap(),
            Retirement::Deferred
        );
        assert_eq!(f.registrations(), [(OLD.into(), Some(NOW))]);
        assert_eq!(f.intent_count(), 0);
        drop(hold);

        // A name alone, written after the object was marked and without a new registration.
        let hash = f.hash.to_string();
        writer
            .submit(Lane::Maintenance, None, move |tx| {
                tx.execute(
                    "INSERT INTO task_attachments(project_id,task_id,name,sha256) VALUES(?1,'task','again',?2)",
                    params![NEW, hash],
                )?;
                Ok(())
            })
            .unwrap()
            .wait()
            .unwrap();
        assert_eq!(retire(&f, &writer, &exclusion, OLD, due).unwrap(), page(&[]));
        assert_eq!(f.registrations(), [(OLD.into(), None)]);
        assert_eq!(f.intent_count(), 0);
    });
}

#[test]
fn a_refused_intent_restores_every_registration_of_the_page() {
    let f = Fixture::new();
    f.with_writer(|writer| {
        let free = DeletionExclusion::default();
        writer
            .submit(Lane::Maintenance, None, |tx| {
                for n in 0..2 {
                    insert_registration(tx, &format!("{n:064x}"), Some(NOW - GRACE_MS));
                }
                Ok(())
            })
            .unwrap()
            .wait()
            .unwrap();
        // The first registration and its intent are written before the second is refused.
        run_sql(
            &writer,
            "CREATE TRIGGER refuse_second BEFORE INSERT ON intents WHEN NEW.id=2
             BEGIN SELECT RAISE(ABORT,'refused'); END",
        );
        assert!(retire(&f, &writer, &free, OLD, NOW).is_err());
        let registrations = || {
            open_connection(&f.data, ConnectionRole::Reader, Synchronous::Normal)
                .unwrap()
                .query_row("SELECT count(*) FROM blobs", [], |r| r.get::<_, i64>(0))
                .unwrap()
        };
        assert_eq!((registrations(), f.intent_count()), (2, 0));

        run_sql(&writer, "DROP TRIGGER refuse_second");
        assert_eq!(retire(&f, &writer, &free, OLD, NOW).unwrap(), page(&[1, 2]));
        assert_eq!((registrations(), f.intent_count()), (0, 2));
    });
}

#[test]
fn a_committed_retirement_cannot_unlink_a_new_registration_in_either_project() {
    for project in [OLD, NEW] {
        let f = Fixture::new();
        f.with_writer(|writer| {
            let exclusion = DeletionExclusion::default();
            f.register(&writer, OLD, true)
                .wait()
                .expect("commit the original attachment");
            run_sql(&writer, "DELETE FROM task_attachments");
            assert_eq!(
                retire(&f, &writer, &exclusion, OLD, NOW - GRACE_MS).expect("mark the object"),
                page(&[])
            );
            assert_eq!(
                retire(&f, &writer, &exclusion, OLD, NOW)
                    .expect("commit retirement and its intent"),
                page(&[1])
            );
            assert!(f.registrations().is_empty());
            assert_eq!(f.done_at(1), None);
            f.assert_file_whole();

            f.register(&writer, project, true)
                .wait()
                .expect("commit the new attachment before consuming the stale intent");
            let perform = || {
                f.submit_delete(&writer, f.disk.clone(), &exclusion, OLD, 1)
                    .wait()
                    .expect("settle the delete attempt")
            };
            assert_eq!(perform(), BlobDeleteOutcome::Retained, "{project}");
            assert_eq!(perform(), BlobDeleteOutcome::AlreadyDone, "{project}");
            assert_eq!(f.done_at(1), Some(NOW + 1));
            assert_eq!(f.registrations(), [(project.into(), None)]);
            f.assert_readable(project);
        });
    }
}

#[test]
fn each_project_retires_its_own_row_and_the_last_delete_unlinks() {
    let f = Fixture::new();
    f.with_writer(|writer| {
        let free = DeletionExclusion::default();
        f.register(&writer, OLD, true).wait().unwrap();
        f.register(&writer, NEW, true).wait().unwrap();
        run_sql(&writer, "DELETE FROM task_attachments");
        assert_eq!(retire(&f, &writer, &free, OLD, NOW).unwrap(), page(&[]));
        assert_eq!(retire(&f, &writer, &free, NEW, NOW).unwrap(), page(&[]));
        let due = NOW + GRACE_MS;

        assert_eq!(retire(&f, &writer, &free, OLD, due).unwrap(), page(&[1]));
        assert_eq!(f.registrations(), [(NEW.into(), Some(NOW))]);
        assert_eq!(f.delete(&writer, 1), BlobDeleteOutcome::Retained);
        f.assert_file_whole();

        // Re-published between its retirement and the delete: the pending delete keeps the file.
        assert_eq!(retire(&f, &writer, &free, NEW, due).unwrap(), page(&[1]));
        f.register(&writer, OLD, true).wait().unwrap();
        let perform = || {
            f.submit_delete(&writer, f.disk.clone(), &free, NEW, 1)
                .wait()
                .unwrap()
        };
        assert_eq!(perform(), BlobDeleteOutcome::Retained);
        f.assert_readable(OLD);
    });
}
