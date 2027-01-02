//! Synthetic migrated SQLite: deliberately no daemon or external process.
use crate::blob::{BlobHash, DiskBlobStore};
use crate::sqlite::Result;
use crate::sqlite::agent_team_run::{Family, NativeSql};
use crate::sqlite::events::retention::*;
use crate::sqlite::events::tests::{acquire, with_writer};
use crate::sqlite::{
    ConnectionRole, Lane, SqliteError, Synchronous, migrations::migrate, open_connection,
};
use orch_core::store::Entity;
use orch_core::store::events::PruneResult;
use orch_domain::Run;
use rusqlite::{Connection, Transaction, params};
use std::sync::Arc;

const DAY: i64 = 86_400_000;
// 2026-01-01 UTC; threshold values below are independent arithmetic in whole days.
const FINISH: i64 = 1_767_225_600_000;

#[tokio::test]
async fn an_event_alone_keeps_its_blob_after_attachment_deletion_and_reopen() {
    use crate::sqlite::blob_delete::sweep::GRACE_MS;
    use crate::sqlite::{BlobRetirement, DeletionExclusion, SqliteStorage, StorageOptions};
    use orch_core::store::{Caller, Principal, events::SequencedEvent};
    use rusqlite::OptionalExtension;

    let mut f = Fixture::new();
    f.seed("p", "r", "succeeded", Some("2026-01-01T00:00:00Z"), 1);
    let make_event = |text: &str| orch_domain::RunEvent {
        timestamp: "2026-01-01T00:00:00Z".into(),
        event_type: orch_domain::RunEventType::AgentOutput,
        data: serde_json::json!({ "text": text.repeat(65_536) }),
    };
    let event = make_event("x");
    let bytes = serde_json::to_string(&event).expect("serialize the synthetic event");
    let neighbor =
        serde_json::to_string(&make_event("y")).expect("serialize the attachment-only bytes");
    let event_hash = BlobHash::of(bytes.as_bytes());
    let neighbor_hash = BlobHash::of(neighbor.as_bytes());
    let reference = serde_json::json!(["orch.event.blob.v1", event_hash.to_string()]);
    {
        let tx = f.conn.transaction().expect("begin fixture publication");
        let stored = crate::sqlite::events::stored_payload(&tx, "p", &bytes, FINISH, Some(&f.disk))
            .expect("publish the event object");
        assert_eq!(
            tx.execute(
                "UPDATE run_events SET payload=?1 WHERE project_id='p' AND run_id='r' AND seq=1",
                [stored],
            )
            .expect("store the event reference"),
            1
        );
        assert_eq!(
            f.disk
                .put(neighbor.as_bytes())
                .expect("publish the neighbor"),
            neighbor_hash
        );
        crate::blob::BlobReferences::register_published(
            &tx,
            "p",
            &neighbor_hash,
            neighbor.len() as i64,
            FINISH,
        )
        .expect("register the neighbor");
        tx.execute(
            "INSERT INTO task_attachments VALUES ('p','t','event',?1),('p','t','neighbor',?2)",
            params![event_hash.to_string(), neighbor_hash.to_string()],
        )
        .expect("give each object an attachment name");
        tx.commit()
            .expect("commit both attachment names and the event");
    }
    assert_eq!(
        f.conn
            .execute(
                "DELETE FROM task_attachments WHERE project_id='p' AND task_id='t'",
                []
            )
            .expect("delete both attachment names"),
        2
    );
    f.conn
        .close()
        .expect("close the original SQLite connection");
    f.conn = Connection::open(f.data.database_path()).expect("reopen the same database");

    let check_event = |conn: &Connection| {
        let stored: String = conn
            .query_row(
                "SELECT payload FROM run_events WHERE project_id='p' AND run_id='r' AND seq=1",
                [],
                |row| row.get(0),
            )
            .expect("read back the event reference");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&stored).expect("decode the reference"),
            reference
        );
        assert_eq!(
            f.disk.get(&event_hash).expect("read the exact event bytes"),
            bytes.as_bytes()
        );
        assert_eq!(
            crate::sqlite::events::read_with_blobs(conn, "p", "r", 0, 2, Some(&f.disk))
                .expect("hydrate the single event"),
            [SequencedEvent {
                seq: 1,
                event: event.clone()
            }]
        );
    };
    let mark = |conn: &Connection, hash: &BlobHash| -> Option<Option<i64>> {
        conn.query_row(
            "SELECT unreferenced_since FROM blobs WHERE project_id='p' AND sha256=?1",
            [hash.to_string()],
            |row| row.get(0),
        )
        .optional()
        .expect("read the registration and its grace mark")
    };
    check_event(&f.conn);
    assert_eq!(mark(&f.conn, &event_hash), Some(None));
    assert_eq!(mark(&f.conn, &neighbor_hash), Some(None));

    let storage = SqliteStorage::open(Arc::clone(&f.data), StorageOptions::default())
        .expect("open retirement against the reopened database");
    let caller = Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    let exclusion = DeletionExclusion::default();
    let sweep = |now, retired| {
        let (storage, caller, exclusion) = (&storage, caller.clone(), exclusion.clone());
        async move {
            let page = loop {
                let page = storage
                    .retire_blob_page(caller.clone(), exclusion.clone(), None, now)
                    .await
                    .expect("sweep the synthetic registrations");
                if page != BlobRetirement::Checking {
                    break page;
                }
                tokio::task::yield_now().await;
            };
            assert_eq!(
                page,
                BlobRetirement::Page {
                    retired,
                    next: None
                },
                "sweep at {now}"
            );
        }
    };
    let first = FINISH + DAY;
    sweep(first, 0).await;
    assert_eq!(
        mark(&f.conn, &event_hash),
        Some(None),
        "the event is the remaining name"
    );
    assert_eq!(mark(&f.conn, &neighbor_hash), Some(Some(first)));
    sweep(first + GRACE_MS, 1).await;
    assert_eq!(
        mark(&f.conn, &neighbor_hash),
        None,
        "only the unnamed neighbor retired"
    );
    assert_eq!(mark(&f.conn, &event_hash), Some(None));
    check_event(&f.conn);

    let prune_at = FINISH + 91 * DAY;
    let answer = f
        .prune("p", "r", prune_at, EventRetention::default(), 1)
        .expect("prune the old event")
        .expect("the finished run is eligible");
    assert_eq!((answer.deleted, answer.complete), (1, true));
    assert_eq!(f.state("p", "r"), (0, Some(1), Some(prune_at)));
    assert_eq!(mark(&f.conn, &event_hash), Some(None));
    sweep(prune_at, 0).await;
    assert_eq!(mark(&f.conn, &event_hash), Some(Some(prune_at)));
    sweep(prune_at + GRACE_MS - 1, 0).await;
    sweep(prune_at + GRACE_MS, 1).await;
    assert_eq!(mark(&f.conn, &event_hash), None);
    storage.close().await.expect("close synthetic storage");
}

/// One run in one borrowed Maintenance transaction, at one time for both
/// eligibility and stamp. `None` means not eligible.
fn prune_retained_events(
    tx: &Transaction<'_>,
    disk: &DiskBlobStore,
    project: &str,
    run: &str,
    now: i64,
    retention: EventRetention,
    max_rows: usize,
) -> Result<Option<PruneResult>> {
    crate::sqlite::events::bound(max_rows).map_err(crate::sqlite::events::execution)?;
    let Some(found) = eligible(tx, disk, project, run, now, retention)? else {
        return Ok(None);
    };
    Ok(Some(found.prune(tx, project, run, now, max_rows)?.0))
}

struct Fixture {
    _temp: tempfile::TempDir,
    data: Arc<crate::data_dir::DataDir>,
    disk: DiskBlobStore,
    conn: Connection,
    /// Actual SQLite row changes of the last `prune` call, as the writer counts them.
    changes: u64,
}
impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let data = acquire(&temp.path().join("data"));
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        migrate(&data, &mut conn).unwrap();
        drop(conn);
        let conn = Connection::open(data.database_path()).unwrap();
        Self {
            _temp: temp,
            data: Arc::new(data),
            disk,
            conn,
            changes: 0,
        }
    }
    fn seed(&mut self, project: &str, id: &str, status: &str, finish: Option<&str>, events: usize) {
        let run: Run = serde_json::from_value(serde_json::json!({
            "id":id,"task_id":"t","agent_id":"a","attempt":1,"status":status,
            "started_at":"2025-01-01T00:00:00Z", "finished_at":finish,
            "workspace_path":"/synthetic", "prompt":"retained prompt"
        }))
        .unwrap();
        let tx = self.conn.transaction().unwrap();
        NativeSql::new(&tx, &self.disk, project, FINISH)
            .create(Entity::Run(Box::new(run)))
            .unwrap();
        for seq in 1..=events {
            tx.execute(r#"INSERT INTO run_events(project_id,run_id,seq,at,type,payload) VALUES(?1,?2,?3,0,'agent_output','{"timestamp":"2026-01-01T00:00:00Z","type":"agent_output","data":{}}')"#, params![project,id,seq as i64]).unwrap();
        }
        tx.commit().unwrap();
    }
    fn prune(
        &mut self,
        project: &str,
        run: &str,
        now: i64,
        policy: EventRetention,
        rows: usize,
    ) -> Result<Option<PruneResult>> {
        let tx = self.conn.transaction().unwrap();
        let before = tx.total_changes();
        let answer = prune_retained_events(&tx, &self.disk, project, run, now, policy, rows)?;
        self.changes = tx.total_changes() - before;
        tx.commit().unwrap();
        Ok(answer)
    }
    fn state(&self, project: &str, run: &str) -> (i64, Option<i64>, Option<i64>) {
        self.conn.query_row("SELECT (SELECT count(*) FROM run_events WHERE project_id=?1 AND run_id=?2),events_pruned_count,events_pruned_at FROM runs WHERE project_id=?1 AND id_form=0 AND id=?2",params![project,run], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap()
    }
}

// Catches inclusive age, treating every terminal run as successful, and active-run deletion.
#[test]
fn strict_age_outcomes_never_and_unknown_age() {
    for (status, days) in [
        ("succeeded", 90),
        ("failed", 365),
        ("timed_out", 365),
        ("cancelled", 365),
    ] {
        let mut f = Fixture::new();
        f.seed("p", "r", status, Some("2026-01-01T00:00:00Z"), 2);
        for now in [FINISH - 1, FINISH + days * DAY - 1, FINISH + days * DAY] {
            assert!(
                f.prune("p", "r", now, EventRetention::default(), 1000)
                    .unwrap()
                    .is_none()
            );
            assert_eq!(f.state("p", "r"), (2, None, None));
        }
        assert!(
            f.prune(
                "p",
                "r",
                FINISH + 366 * DAY,
                EventRetention {
                    success_days: None,
                    failed_days: None
                },
                1000
            )
            .unwrap()
            .is_none()
        );
        let now = FINISH + days * DAY + 1;
        let got = f
            .prune("p", "r", now, EventRetention::default(), 1000)
            .unwrap()
            .unwrap();
        assert_eq!((got.deleted, got.complete), (2, true));
        assert_eq!(f.state("p", "r"), (0, Some(2), Some(now)));
    }
    for (status, finish) in [
        ("running", Some("2026-01-01T00:00:00Z")),
        ("preparing", None),
        ("failed", None),
        ("succeeded", Some("opaque")),
        ("failed", Some("2026-01-01T00:00:00.0001Z")),
    ] {
        let mut f = Fixture::new();
        f.seed("p", "r", status, finish, 1);
        assert!(
            f.prune("p", "r", FINISH + 999 * DAY, EventRetention::default(), 1)
                .unwrap()
                .is_none()
        );
        assert_eq!(f.state("p", "r"), (1, None, None));
    }
}

// Catches prematurely setting completion, counting requested rows, replay double counting
// and a batch whose event deletes plus the run update exceed the 1,000-row transaction bound.
#[test]
fn interrupted_batches_reopen_resume_and_retry_keep_actual_counts() {
    let mut f = Fixture::new();
    f.seed("p", "r", "succeeded", Some("2026-01-01T00:00:00Z"), 2003);
    // Imported claim tuple: the prune must not confuse native defaults with imported allocation.
    f.conn
        .execute_batch("UPDATE runs SET run_no=1,epoch=1,counted=1,attempt_no=1")
        .unwrap();
    let now = FINISH + 91 * DAY;
    let batch = f
        .prune("p", "r", now, EventRetention::default(), 1000)
        .unwrap()
        .unwrap();
    // The maximum request reserves one physical row for the run bookkeeping update.
    assert_eq!((batch.deleted, batch.complete), (999, false));
    assert_eq!(f.changes, 1000);
    assert_eq!(f.state("p", "r"), (1004, Some(999), None));
    // Simulated process exit: writer connection is actually closed, reopened and migrated.
    f.conn.close().unwrap();
    {
        let mut conn =
            open_connection(&f.data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        migrate(&f.data, &mut conn).unwrap();
    }
    f.conn = Connection::open(f.data.database_path()).unwrap();
    assert_eq!(
        f.prune("p", "r", now + 1, EventRetention::default(), 1000)
            .unwrap()
            .unwrap()
            .deleted,
        999
    );
    assert_eq!(f.changes, 1000);
    assert_eq!(f.state("p", "r"), (5, Some(1998), None));
    assert_eq!(
        f.prune("p", "r", now + 2, EventRetention::default(), 1000)
            .unwrap()
            .unwrap()
            .deleted,
        5
    );
    assert_eq!(f.changes, 6);
    assert_eq!(f.state("p", "r"), (0, Some(2003), Some(now + 2)));
    let retry = f
        .prune("p", "r", now + 3, EventRetention::default(), 1000)
        .unwrap()
        .unwrap();
    assert_eq!((retry.deleted, retry.complete), (0, true));
    assert_eq!(f.changes, 0);
    assert_eq!(f.state("p", "r"), (0, Some(2003), Some(now + 2)));
}

// Catches an off-by-one clamp: smaller limits are honoured exactly, 999 is the largest batch,
// and exactly 1,000 events need a second one-row batch that sets the completion time.
#[test]
fn row_budget_reserves_one_row_and_preserves_smaller_limits() {
    let now = FINISH + 91 * DAY;
    for (limit, deleted) in [(1, 1), (2, 2), (998, 998), (999, 999), (1000, 999)] {
        let mut f = Fixture::new();
        f.seed("p", "r", "succeeded", Some("2026-01-01T00:00:00Z"), 1000);
        let got = f
            .prune("p", "r", now, EventRetention::default(), limit)
            .unwrap()
            .unwrap();
        assert_eq!((got.deleted, got.complete), (deleted, false), "{limit}");
        assert_eq!(f.changes, deleted as u64 + 1, "{limit}");
        assert!(f.changes <= 1000, "{limit}");
        assert_eq!(
            f.state("p", "r"),
            (1000 - deleted as i64, Some(deleted as i64), None),
            "{limit}"
        );
    }
    let mut f = Fixture::new();
    f.seed("p", "r", "succeeded", Some("2026-01-01T00:00:00Z"), 1000);
    f.prune("p", "r", now, EventRetention::default(), 1000)
        .unwrap();
    let last = f
        .prune("p", "r", now + 1, EventRetention::default(), 1000)
        .unwrap()
        .unwrap();
    assert_eq!((last.deleted, last.complete, f.changes), (1, true, 2));
    assert_eq!(f.state("p", "r"), (0, Some(1000), Some(now + 1)));
}

// The same physical bound as the real writer counts it: one Maintenance transaction at the
// maximum request, several committed batches, and a rollback that leaves the next batch whole.
#[test]
fn writer_transaction_stays_within_physical_row_bound_across_batches() {
    let mut f = Fixture::new();
    f.seed("p", "r", "succeeded", Some("2026-01-01T00:00:00Z"), 2003);
    let now = FINISH + 91 * DAY;
    let mut observed = Vec::new();
    with_writer(&f.data, |w| {
        for (step, at) in [now, now + 1, now + 2].into_iter().enumerate() {
            let disk = DiskBlobStore::open(f.data.root()).unwrap();
            let rollback = step == 1;
            let answer = w
                .submit(Lane::Maintenance, None, move |tx| -> Result<_> {
                    let before = tx.total_changes();
                    let got = prune_retained_events(
                        tx,
                        &disk,
                        "p",
                        "r",
                        at,
                        EventRetention::default(),
                        1000,
                    )?
                    .unwrap();
                    let changed = tx.total_changes() - before;
                    if rollback {
                        return Err(SqliteError::EventCorrupt("synthetic rollback".into()));
                    }
                    Ok((got.deleted, got.complete, changed))
                })
                .unwrap()
                .wait();
            observed.push(answer.ok());
        }
    });
    // Batch 1 commits 999+1; the failed batch leaves nothing; its retry again deletes 999+1.
    assert_eq!(
        observed,
        vec![Some((999, false, 1000)), None, Some((999, false, 1000))]
    );
    assert_eq!(f.state("p", "r"), (5, Some(1998), None));
    let last = f
        .prune("p", "r", now + 3, EventRetention::default(), 1000)
        .unwrap()
        .unwrap();
    assert_eq!((last.deleted, last.complete, f.changes), (5, true, 6));
    assert_eq!(f.state("p", "r"), (0, Some(2003), Some(now + 3)));
}

// Catches reading the wrong policy option when exactly one class is disabled: each paired
// policy must keep its disabled class forever and still prune the enabled class at its own
// (non-default, unequal) threshold.
#[test]
fn one_never_class_keeps_it_and_prunes_the_other_class() {
    const SUCCESS_DAYS: i64 = 20;
    const FAILED_DAYS: i64 = 10;
    let success = ["succeeded"];
    let failed = ["failed", "timed_out", "cancelled"];
    let never_success = EventRetention {
        success_days: None,
        failed_days: Some(FAILED_DAYS as u32),
    };
    let never_failed = EventRetention {
        success_days: Some(SUCCESS_DAYS as u32),
        failed_days: None,
    };
    for (policy, never, pruned, days) in [
        (never_success, &success[..], &failed[..], FAILED_DAYS),
        (never_failed, &failed[..], &success[..], SUCCESS_DAYS),
    ] {
        for status in never.iter().chain(pruned) {
            let mut f = Fixture::new();
            f.seed("p", "r", status, Some("2026-01-01T00:00:00Z"), 2);
            // Exactly at the enabled class's threshold nothing is old enough yet.
            assert!(
                f.prune("p", "r", FINISH + days * DAY, policy, 1000)
                    .unwrap()
                    .is_none()
            );
            assert_eq!(f.state("p", "r"), (2, None, None), "{status}");
            if never.contains(status) {
                // Far past both thresholds, so only the disabled class explains retention.
                for now in [FINISH + 400 * DAY, i64::MAX] {
                    assert!(f.prune("p", "r", now, policy, 1000).unwrap().is_none());
                    assert_eq!(f.state("p", "r"), (2, None, None), "{status} kept");
                }
            } else {
                let now = FINISH + days * DAY + 1;
                let got = f.prune("p", "r", now, policy, 1000).unwrap().unwrap();
                assert_eq!((got.deleted, got.complete), (2, true), "{status}");
                assert_eq!(f.state("p", "r"), (0, Some(2), Some(now)), "{status}");
            }
        }
    }
}

// Catches deletes outside the run/project and loss of result/detail references or gap records.
#[test]
fn retained_results_blobs_gaps_and_other_projects_survive() {
    let mut f = Fixture::new();
    for (p, r) in [("p", "r"), ("p", "other"), ("q", "r")] {
        f.seed(p, r, "failed", Some("2026-01-01T00:00:00Z"), 3);
    }
    f.conn
        .execute_batch("INSERT INTO run_event_gaps VALUES('p','r',3,2)")
        .unwrap();
    // The event-only object is removed from the event table, never from disk
    // or blob metadata here; reference-aware sweep is a separate transaction.
    let payload = serde_json::to_string(&orch_domain::RunEvent {
        timestamp: "2026-01-01T00:00:00Z".into(),
        event_type: orch_domain::RunEventType::AgentOutput,
        data: serde_json::json!({"text": "x".repeat(65_536)}),
    })
    .unwrap();
    let event_hash = BlobHash::of(payload.as_bytes());
    {
        let tx = f.conn.transaction().unwrap();
        let stored =
            crate::sqlite::events::stored_payload(&tx, "p", &payload, 0, Some(&f.disk)).unwrap();
        tx.execute(
            "UPDATE run_events SET payload=?1 WHERE project_id='p' AND run_id='r' AND seq=1",
            [stored],
        )
        .unwrap();
        assert_eq!(
            crate::sqlite::events::read_with_blobs(&tx, "p", "r", 0, 3, Some(&f.disk))
                .unwrap()
                .len(),
            3
        );
        tx.commit().unwrap();
    }
    // Result bytes and named blobs belong to the existing independent result/reference owner.
    f.conn.execute("INSERT INTO results(project_id,run_id,task_id,summary,created_at) VALUES('p','r','t','kept',0)",[]).unwrap();
    let before: Vec<String> = f.conn.prepare("SELECT quote(detail)||':'||detail_sha256 FROM entity_details ORDER BY project_id,entity_key").unwrap().query_map([],|r|r.get(0)).unwrap().collect::<rusqlite::Result<_>>().unwrap();
    let prompt = BlobHash::of(b"retained prompt");
    let refs_before: Vec<String> = f.conn.prepare("SELECT project_id||':'||entity_key||':'||locator||':'||ordinal||':'||sha256||':'||size FROM entity_blob_refs ORDER BY project_id,entity_key,locator,ordinal").unwrap().query_map([],|r|r.get(0)).unwrap().collect::<rusqlite::Result<_>>().unwrap();
    let blobs_before: i64 = f
        .conn
        .query_row("SELECT count(*) FROM blobs", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        f.prune(
            "p",
            "r",
            FINISH + 366 * DAY,
            EventRetention::default(),
            1000
        )
        .unwrap()
        .unwrap()
        .deleted,
        3
    );
    assert_eq!(f.state("p", "r"), (0, Some(3), Some(FINISH + 366 * DAY)));
    assert_eq!(f.state("p", "other"), (3, None, None));
    assert_eq!(f.state("q", "r"), (3, None, None));
    assert_eq!(
        f.conn
            .query_row(
                "SELECT summary FROM results WHERE project_id='p' AND run_id='r'",
                [],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
        "kept"
    );
    assert_eq!(
        f.conn
            .query_row(
                "SELECT dropped FROM run_event_gaps WHERE project_id='p' AND run_id='r'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        2
    );
    let after: Vec<String> = f.conn.prepare("SELECT quote(detail)||':'||detail_sha256 FROM entity_details ORDER BY project_id,entity_key").unwrap().query_map([],|r|r.get(0)).unwrap().collect::<rusqlite::Result<_>>().unwrap();
    assert_eq!(before, after);
    let refs_after: Vec<String> = f.conn.prepare("SELECT project_id||':'||entity_key||':'||locator||':'||ordinal||':'||sha256||':'||size FROM entity_blob_refs ORDER BY project_id,entity_key,locator,ordinal").unwrap().query_map([],|r|r.get(0)).unwrap().collect::<rusqlite::Result<_>>().unwrap();
    assert_eq!(refs_before, refs_after);
    assert_eq!(f.disk.get(&prompt).unwrap(), b"retained prompt");
    assert_eq!(f.disk.get(&event_hash).unwrap(), payload.as_bytes());
    assert_eq!(
        blobs_before,
        f.conn
            .query_row("SELECT count(*) FROM blobs", [], |r| r.get::<_, i64>(0))
            .unwrap()
    );
    let tx = f.conn.transaction().unwrap();
    assert!(
        NativeSql::new(&tx, &f.disk, "p", 0)
            .get(Family::Run, "r")
            .unwrap()
            .is_some()
    );
}

// Catches committing deletion after a metadata error that the caller catches.
#[test]
fn malformed_metadata_and_write_failure_leave_no_partial_delete_even_when_caught() {
    for damage in [
        "events_pruned_count=-1",
        "events_pruned_count=9223372036854775807",
        "events_pruned_at=0,events_pruned_count=NULL",
        "events_pruned_at=0,events_pruned_count=1",
        "status='unknown'",
        "finished_at=0",
    ] {
        let mut f = Fixture::new();
        f.seed("p", "r", "succeeded", Some("2026-01-01T00:00:00Z"), 2);
        f.conn
            .execute_batch(&format!("UPDATE runs SET {damage}"))
            .unwrap();
        let before = f.state("p", "r");
        let tx = f.conn.transaction().unwrap();
        assert!(
            prune_retained_events(
                &tx,
                &f.disk,
                "p",
                "r",
                FINISH + 91 * DAY,
                EventRetention::default(),
                1000
            )
            .is_err(),
            "{damage}"
        );
        tx.commit().unwrap();
        assert_eq!(f.state("p", "r"), before, "{damage}");
    }
    let mut f = Fixture::new();
    f.seed("p", "r", "failed", Some("2026-01-01T00:00:00Z"), 2);
    f.conn.execute_batch("CREATE TRIGGER refuse_prune BEFORE UPDATE OF events_pruned_count ON runs BEGIN SELECT RAISE(ABORT,'synthetic'); END").unwrap();
    let tx = f.conn.transaction().unwrap();
    assert!(
        prune_retained_events(
            &tx,
            &f.disk,
            "p",
            "r",
            FINISH + 366 * DAY,
            EventRetention::default(),
            1
        )
        .is_err()
    );
    tx.commit().unwrap();
    assert_eq!(f.state("p", "r"), (2, None, None));
    f.conn.execute_batch("DROP TRIGGER refuse_prune").unwrap();
    assert_eq!(
        f.prune("p", "r", FINISH + 366 * DAY, EventRetention::default(), 1)
            .unwrap()
            .unwrap()
            .deleted,
        1
    );
}

#[test]
fn writer_outer_rollback_keeps_counters_and_rows_then_retry_succeeds() {
    let mut f = Fixture::new();
    f.seed("p", "r", "succeeded", Some("2026-01-01T00:00:00Z"), 2);
    with_writer(&f.data, |w| {
        let disk = DiskBlobStore::open(f.data.root()).unwrap();
        let answer = w
            .submit(Lane::Maintenance, None, move |tx| -> Result<()> {
                assert_eq!(
                    prune_retained_events(
                        tx,
                        &disk,
                        "p",
                        "r",
                        FINISH + 91 * DAY,
                        EventRetention::default(),
                        1
                    )?
                    .unwrap()
                    .deleted,
                    1
                );
                Err(SqliteError::EventCorrupt("synthetic outer rollback".into()))
            })
            .unwrap()
            .wait();
        assert!(answer.is_err());
    });
    assert_eq!(f.state("p", "r"), (2, None, None));
    assert_eq!(
        f.prune("p", "r", FINISH + 91 * DAY, EventRetention::default(), 1)
            .unwrap()
            .unwrap()
            .deleted,
        1
    );
    assert_eq!(f.state("p", "r"), (1, Some(1), None));
}

#[test]
fn physical_digest_collision_uses_original_event_id_and_exact_run_form() {
    let mut f = Fixture::new();
    let long = "x".repeat(65_537);
    let hash = BlobHash::of(long.as_bytes()).to_string();
    f.seed("p", &long, "succeeded", Some("2026-01-01T00:00:00Z"), 2);
    f.seed("p", &hash, "succeeded", Some("2026-01-01T00:00:00Z"), 3);
    f.prune(
        "p",
        &long,
        FINISH + 91 * DAY,
        EventRetention::default(),
        1000,
    )
    .unwrap();
    assert_eq!(f.state("p", &hash), (3, None, None));
    let got:(i64,Option<i64>,Option<i64>)=f.conn.query_row("SELECT (SELECT count(*) FROM run_events WHERE run_id=?1),events_pruned_count,events_pruned_at FROM runs WHERE project_id='p' AND id_form=1 AND id=?2",params![long,hash],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
    assert_eq!(got, (0, Some(2), Some(FINISH + 91 * DAY)));
}

#[test]
fn invalid_batch_bound_missing_run_empty_run_and_extreme_age() {
    let mut f = Fixture::new();
    f.seed("p", "r", "succeeded", Some("2026-01-01T00:00:00Z"), 0);
    for bound in [0, 1001, usize::MAX] {
        assert!(
            f.prune("p", "r", i64::MAX, EventRetention::default(), bound)
                .is_err()
        );
    }
    assert!(
        f.prune("p", "absent", i64::MAX, EventRetention::default(), 1000)
            .unwrap()
            .is_none()
    );
    assert!(
        f.prune("p", "r", i64::MIN, EventRetention::default(), 1000)
            .unwrap()
            .is_none()
    );
    let got = f
        .prune(
            "p",
            "r",
            i64::MAX,
            EventRetention {
                success_days: Some(u32::MAX),
                failed_days: None,
            },
            1000,
        )
        .unwrap()
        .unwrap();
    // R62 stamps a run only when pruning removes events.
    assert_eq!((got.deleted, got.complete, f.changes), (0, true, 0));
    assert_eq!(f.state("p", "r"), (0, None, None));
}
