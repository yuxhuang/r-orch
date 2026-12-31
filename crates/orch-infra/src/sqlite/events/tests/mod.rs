//! The event operations on the real 1.1 schema, through the real writer and read
//! pool. The first eight tests are the cases of `orch-engine`'s
//! `storage_contract/events_v2.rs` under the same names, with the same vectors,
//! so that the memory and file references and this adapter are held to one
//! contract. The rest are what only SQLite can get wrong: the stored form, a
//! damaged row, hostile ids, snapshots, a returned error and a reopen.
//!
//! Leases are seeded with plain SQL: lease CRUD belongs to another slice, and
//! these operations only read the row it will write.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use orch_domain::{RunEvent, RunEventType};
use rusqlite::{Transaction, params};

use super::*;
use crate::data_dir::{DataDir, Holder, LockKind};
use crate::sqlite::migrations::migrate;
use crate::sqlite::{
    ConnectionRole, Lane, ReadPool, SqliteError, Synchronous, Writer, WriterHandle, open_connection,
};

type SqlResult<T> = crate::sqlite::Result<T>;

fn event(seq: u64) -> SequencedEvent {
    SequencedEvent {
        seq,
        event: RunEvent {
            timestamp: "2026-01-01T00:00:00Z".into(),
            event_type: RunEventType::AgentOutput,
            data: serde_json::json!({"seq": seq}),
        },
    }
}

fn owner(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

fn task_caller(project: &str, task: &str, run: &str, lineage: &str, epoch: u64) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Task {
            identity: "synthetic".into(),
            task: task.into(),
            run: run.into(),
            lineage: lineage.into(),
            epoch,
        },
    }
}

/// The contract's refusals, which are all a test inspects; anything else fails it.
fn store<T>(result: Result<T>) -> std::result::Result<T, StoreError> {
    match result {
        Ok(value) => Ok(value),
        Err(EventsError::Store(refusal)) => Err(refusal),
        Err(other) => panic!("not a refusal of the contract: {other}"),
    }
}

fn acquire(path: &Path) -> DataDir {
    DataDir::acquire(
        path,
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap()
}

/// A migrated database with the leases of the shared fixture, in the lineage
/// the database made for itself: ("p", run -> task, epoch 2), ("other", run ->
/// task, epoch 2) and ("p", another -> task2, epoch 3).
struct Fixture {
    _temp: tempfile::TempDir,
    path: PathBuf,
    lineage: String,
}

fn fixture() -> (Fixture, DataDir) {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("data");
    let data = acquire(&path);
    {
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        migrate(&data, &mut conn).unwrap();
    }
    let lineage = with_writer(&data, |w| {
        submit(w, Lane::Claims, |tx| {
            let lineage = current_lineage(tx);
            for (project, run, task, epoch) in [
                ("p", "run", "task", 2),
                ("other", "run", "task", 2),
                ("p", "another", "task2", 3),
            ] {
                lease(tx, project, task, run, &lineage, epoch, "active");
            }
            Ok(lineage)
        })
        .unwrap()
    });
    (
        Fixture {
            _temp: temp,
            path,
            lineage,
        },
        data,
    )
}

fn current_lineage(tx: &Transaction<'_>) -> String {
    tx.query_row(
        "SELECT value FROM daemon_config WHERE key = 'lineage'",
        [],
        |r| r.get(0),
    )
    .unwrap()
}

fn lease(
    tx: &Transaction<'_>,
    project: &str,
    task: &str,
    run: &str,
    lineage: &str,
    epoch: u64,
    state: &str,
) {
    tx.execute(
        "INSERT INTO leases (project_id, task_id, run_id, agent_id, worker_id, epoch, lineage,
                             state, granted_at, renewed_at, expires_at)
         VALUES (?1, ?2, ?3, ?2, 'local_worker', ?4, ?5, ?6, 0, 0, 1)",
        params![project, task, run, epoch as i64, lineage, state],
    )
    .unwrap();
}

/// Closes admission when dropped, so a test that panics ends the writer thread
/// instead of hanging the scope's join.
struct Close<'a>(&'a WriterHandle);

impl Drop for Close<'_> {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// Runs `body` while a writer serves the handle it is given, then drains it.
fn with_writer<R>(data: &DataDir, body: impl FnOnce(&WriterHandle) -> R) -> R {
    let (writer, handle) = Writer::open(data, Synchronous::Normal, 8).unwrap();
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| writer.run());
        let close = Close(&handle);
        let out = body(&handle);
        drop(close);
        worker.join().unwrap();
        out
    })
}

fn submit<T: Send + 'static>(
    handle: &WriterHandle,
    lane: Lane,
    work: impl FnOnce(&Transaction<'_>) -> SqlResult<T> + Send + 'static,
) -> SqlResult<T> {
    handle.submit(lane, None, work).unwrap().wait()
}

fn snapshot<T>(pool: &ReadPool<'_>, read: impl FnOnce(&Transaction<'_>) -> T) -> T {
    pool.read(Instant::now() + Duration::from_secs(5), |tx| Ok(read(tx)))
        .unwrap()
}

/// One committed append of `batch` to run `run` of project `project`.
fn append(
    handle: &WriterHandle,
    fx: &Fixture,
    project: &str,
    batch: Vec<SequencedEvent>,
) -> std::result::Result<AppendResult, StoreError> {
    let (project, lineage) = (project.to_owned(), fx.lineage.clone());
    submit(handle, Lane::Events, move |tx| {
        Ok(store(append_events(
            tx,
            &owner(&project),
            "run",
            &lineage,
            2,
            &batch,
        )))
    })
    .unwrap()
}

fn all(pool: &ReadPool<'_>, project: &str, run: &str) -> Vec<SequencedEvent> {
    snapshot(pool, |tx| {
        read_events(tx, project, run, 0, MAX_ROWS).unwrap()
    })
}

fn gaps(pool: &ReadPool<'_>, project: &str, run: &str) -> Vec<EventGap> {
    snapshot(pool, |tx| read_event_gaps(tx, project, run).unwrap())
}

fn pool(data: &DataDir) -> ReadPool<'_> {
    ReadPool::open(data, Synchronous::Normal, 2).unwrap()
}

// ---- the shared cases of events_v2.rs ----

#[test]
fn duplicate_counts_first_bytes_and_range_tail_order() {
    let (fx, data) = fixture();
    with_writer(&data, |w| {
        assert_eq!(
            append(w, &fx, "p", vec![event(3), event(1), event(2), event(2)]).unwrap(),
            AppendResult {
                stored: 3,
                skipped: 1
            }
        );
        let mut replacement = event(2);
        replacement.event.data = serde_json::json!("replacement");
        assert_eq!(
            append(w, &fx, "p", vec![replacement, event(4)]).unwrap(),
            AppendResult {
                stored: 1,
                skipped: 1
            }
        );
        let pool = pool(&data);
        snapshot(&pool, |tx| {
            assert_eq!(
                read_events(tx, "p", "run", 1, 2).unwrap(),
                vec![event(2), event(3)]
            );
            assert_eq!(
                read_events_tail(tx, "p", "run", 2).unwrap(),
                vec![event(3), event(4)]
            );
            assert_eq!(
                read_events_tail(tx, "p", "run", 100).unwrap(),
                (1..=4).map(event).collect::<Vec<_>>()
            );
            assert!(read_events(tx, "p", "run", u64::MAX, 1).unwrap().is_empty());
        });
    });
}

#[test]
fn projects_and_runs_are_separate_and_reads_are_snapshots() {
    let (fx, data) = fixture();
    with_writer(&data, |w| {
        let pool = pool(&data);
        // The snapshot is pinned by its first read; a commit that lands while
        // it is open stays invisible to it and shows to the next one.
        snapshot(&pool, |tx| {
            assert!(read_events(tx, "p", "run", 0, 10).unwrap().is_empty());
            append(w, &fx, "p", vec![event(1)]).unwrap();
            assert!(read_events(tx, "p", "run", 0, 10).unwrap().is_empty());
        });
        assert!(all(&pool, "other", "run").is_empty());
        assert!(matches!(
            append(w, &fx, "unseeded", vec![event(1)]),
            Err(StoreError::StaleEpoch)
        ));
        append(w, &fx, "other", vec![event(8)]).unwrap();
        assert_eq!(all(&pool, "p", "run"), vec![event(1)]);
        assert_eq!(all(&pool, "other", "run"), vec![event(8)]);
        snapshot(&pool, |tx| {
            assert!(read_events_tail(tx, "p", "missing", 10).unwrap().is_empty());
        });
    });
}

#[test]
fn stale_lineage_epoch_missing_lease_and_task_mismatch_change_nothing() {
    let (fx, data) = fixture();
    with_writer(&data, |w| {
        append(w, &fx, "p", vec![event(1)]).unwrap();
        let lineage = fx.lineage.clone();
        let refused = submit(w, Lane::Events, move |tx| {
            let before = tx.total_changes();
            for (run, given, epoch) in [
                ("run", "old", 2),
                ("run", lineage.as_str(), 1),
                ("missing", lineage.as_str(), 2),
            ] {
                for batch in [vec![], vec![event(1)], vec![event(2)]] {
                    assert!(matches!(
                        store(append_events(tx, &owner("p"), run, given, epoch, &batch)),
                        Err(StoreError::StaleEpoch)
                    ));
                }
            }
            for (task, run, held, epoch) in [
                ("wrong", "run", lineage.as_str(), 2),
                ("task", "wrong", lineage.as_str(), 2),
                ("task", "run", "old", 2),
                ("task", "run", lineage.as_str(), 1),
            ] {
                let caller = task_caller("p", task, run, held, epoch);
                assert!(matches!(
                    store(append_events(tx, &caller, "run", &lineage, 2, &[event(2)])),
                    Err(StoreError::StaleEpoch)
                ));
            }
            // Not a statement of any refusal reached a table.
            Ok(tx.total_changes() - before)
        })
        .unwrap();
        assert_eq!(refused, 0);
        assert_eq!(all(&pool(&data), "p", "run"), vec![event(1)]);
    });
}

#[test]
fn transaction_error_rolls_back_append_gap_prune_and_entities() {
    let (fx, data) = fixture();
    with_writer(&data, |w| {
        append(w, &fx, "p", vec![event(1), event(2)]).unwrap();
        let lineage = fx.lineage.clone();
        let outcome = submit(w, Lane::Events, move |tx| {
            // The waiting batches of two runs share this one transaction (R26).
            append_events(tx, &owner("p"), "run", &lineage, 2, &[event(3)]).unwrap();
            append_events(tx, &owner("p"), "another", &lineage, 3, &[event(9)]).unwrap();
            record_event_gap(tx, "p", "run", 3, 2).unwrap();
            prune_events(tx, "p", "run", 1).unwrap();
            tx.execute(
                "INSERT INTO context_entries (project_id, key, value, set_by_kind, position, revision)
                 VALUES ('p', 'rollback', 'v', 'owner', 1, 1)",
                [],
            )?;
            Err::<(), _>(SqliteError::Migration("injected rollback".into()))
        });
        assert!(matches!(outcome, Err(SqliteError::Migration(_))));
        let pool = pool(&data);
        assert_eq!(all(&pool, "p", "run"), vec![event(1), event(2)]);
        assert!(all(&pool, "p", "another").is_empty());
        assert!(gaps(&pool, "p", "run").is_empty());
        let entities: i64 = snapshot(&pool, |tx| {
            tx.query_row("SELECT count(*) FROM context_entries", [], |r| r.get(0))
                .unwrap()
        });
        assert_eq!(entities, 0);
        // The writer carries on, and the same work committed keeps all of it.
        let lineage = fx.lineage.clone();
        submit(w, Lane::Events, move |tx| {
            append_events(tx, &owner("p"), "run", &lineage, 2, &[event(3)]).unwrap();
            append_events(tx, &owner("p"), "another", &lineage, 3, &[event(9)]).unwrap();
            Ok(())
        })
        .unwrap();
        assert_eq!(all(&pool, "p", "another"), vec![event(9)]);
    });
}

#[test]
fn gaps_and_bounded_prune_preserve_other_runs_and_projects() {
    let (fx, data) = fixture();
    with_writer(&data, |w| {
        append(w, &fx, "other", vec![event(8)]).unwrap();
        append(w, &fx, "p", vec![event(1), event(4), event(5)]).unwrap();
        let lineage = fx.lineage.clone();
        submit(w, Lane::Events, move |tx| {
            record_event_gap(tx, "p", "run", 1, 2).unwrap();
            append_events(tx, &owner("p"), "another", &lineage, 3, &[event(9)]).unwrap();
            Ok(())
        })
        .unwrap();
        let pool = pool(&data);
        let before = snapshot(&pool, |tx| read_events(tx, "p", "run", 0, 10).unwrap());
        assert_eq!(before.len(), 3);
        for (deleted, complete) in [(2, false), (1, true), (0, true)] {
            let result = submit(w, Lane::Maintenance, |tx| {
                Ok(prune_events(tx, "p", "run", 2).unwrap())
            })
            .unwrap();
            assert_eq!(result, PruneResult { deleted, complete });
            if !complete {
                assert_eq!(all(&pool, "p", "run"), vec![event(5)]);
            }
        }
        assert_eq!(all(&pool, "p", "another"), vec![event(9)]);
        assert_eq!(
            gaps(&pool, "p", "run"),
            vec![EventGap {
                after_seq: 1,
                dropped: 2
            }]
        );
        assert_eq!(all(&pool, "other", "run"), vec![event(8)]);
        assert!(gaps(&pool, "other", "run").is_empty());
    });
}

#[test]
fn empty_tails_batches_and_invalid_bounds_are_explicit() {
    let (fx, data) = fixture();
    with_writer(&data, |w| {
        assert_eq!(
            append(w, &fx, "p", vec![]).unwrap(),
            AppendResult {
                stored: 0,
                skipped: 0
            }
        );
        let pool = pool(&data);
        snapshot(&pool, |tx| {
            assert!(read_events_tail(tx, "p", "run", 0).unwrap().is_empty());
            assert!(read_events_tail(tx, "p", "run", 10).unwrap().is_empty());
            assert!(read_events(tx, "p", "run", 0, 0).is_err());
            assert!(read_events(tx, "p", "run", 0, 1_001).is_err());
            assert!(read_events_tail(tx, "p", "run", 1_001).is_err());
        });
        for bound in [0, 1_001] {
            let refused = submit(w, Lane::Maintenance, move |tx| {
                Ok(store(prune_events(tx, "p", "run", bound)))
            })
            .unwrap();
            assert!(matches!(refused, Err(StoreError::InvalidEvents(_))));
        }
        let lineage = fx.lineage.clone();
        submit(w, Lane::Events, move |tx| {
            // A refusal caught by the caller, which then commits, stores nothing
            // of the batch: a valid row before the bad one is not kept.
            for bad in [0, i64::MAX as u64 + 1, u64::MAX] {
                assert!(matches!(
                    store(append_events(
                        tx,
                        &owner("p"),
                        "run",
                        &lineage,
                        2,
                        &[event(1), event(bad)]
                    )),
                    Err(StoreError::InvalidEvents(_))
                ));
            }
            for (after, dropped) in [(1, 0), (u64::MAX, 1), (i64::MAX as u64, 1), (1, u64::MAX)] {
                assert!(matches!(
                    store(record_event_gap(tx, "p", "run", after, dropped)),
                    Err(StoreError::InvalidEvents(_))
                ));
            }
            Ok(())
        })
        .unwrap();
        assert!(all(&pool, "p", "run").is_empty());
        assert!(gaps(&pool, "p", "run").is_empty());
    });
}

#[test]
fn matching_task_fence_is_accepted() {
    let (fx, data) = fixture();
    with_writer(&data, |w| {
        let lineage = fx.lineage.clone();
        submit(w, Lane::Events, move |tx| {
            let caller = task_caller("p", "task", "run", &lineage, 2);
            assert_eq!(
                append_events(tx, &caller, "run", &lineage, 2, &[event(1), event(2)]).unwrap(),
                AppendResult {
                    stored: 2,
                    skipped: 0
                }
            );
            record_event_gap(tx, "p", "run", 2, 1).unwrap();
            Ok(())
        })
        .unwrap();
        let pool = pool(&data);
        snapshot(&pool, |tx| {
            assert!(read_events_tail(tx, "p", "run", 0).unwrap().is_empty());
            assert_eq!(
                read_events(tx, "p", "run", 1, 1_000).unwrap(),
                vec![event(2)]
            );
        });
        assert_eq!(
            gaps(&pool, "p", "run"),
            vec![EventGap {
                after_seq: 2,
                dropped: 1
            }]
        );
    });
}

#[test]
fn repeated_gap_is_idempotent_and_conflict_changes_nothing() {
    let (_fx, data) = fixture();
    with_writer(&data, |w| {
        for attempt in 0..3 {
            submit(w, Lane::Events, move |tx| {
                if attempt < 2 {
                    record_event_gap(tx, "p", "run", 5, 3).unwrap();
                } else {
                    // Catch the refusal and commit: the operation is still atomic.
                    assert!(matches!(
                        store(record_event_gap(tx, "p", "run", 5, 4)),
                        Err(StoreError::InvalidEvents(_))
                    ));
                }
                Ok(())
            })
            .unwrap();
            assert_eq!(
                gaps(&pool(&data), "p", "run"),
                vec![EventGap {
                    after_seq: 5,
                    dropped: 3
                }]
            );
        }
        submit(w, Lane::Events, |tx| {
            record_event_gap(tx, "other", "run", 5, 9).unwrap();
            Ok(())
        })
        .unwrap();
        submit(w, Lane::Events, |tx| {
            record_event_gap(tx, "p", "another", 5, 8).unwrap();
            Ok(())
        })
        .unwrap();
        assert_eq!(
            gaps(&pool(&data), "p", "run"),
            vec![EventGap {
                after_seq: 5,
                dropped: 3
            }]
        );
    });
}

// ---- what only this adapter can get wrong ----

#[test]
fn a_repeated_gap_writes_no_row_and_gaps_read_in_order_of_their_start() {
    let (_fx, data) = fixture();
    with_writer(&data, |w| {
        let writes = submit(w, Lane::Events, |tx| {
            record_event_gap(tx, "p", "run", 20, 2).unwrap();
            record_event_gap(tx, "p", "run", 5, 3).unwrap();
            let before = tx.total_changes();
            record_event_gap(tx, "p", "run", 5, 3).unwrap();
            assert!(record_event_gap(tx, "p", "run", 5, 4).is_err());
            Ok(tx.total_changes() - before)
        })
        .unwrap();
        assert_eq!(writes, 0);
        let order: Vec<u64> = gaps(&pool(&data), "p", "run")
            .iter()
            .map(|g| g.after_seq)
            .collect();
        assert_eq!(order, [5, 20]);
    });
}

#[test]
fn gap_pages_are_bounded_ordered_and_isolated() {
    let (_fx, data) = fixture();
    with_writer(&data, |w| {
        submit(w, Lane::Events, |tx| {
            for index in (0..=MAX_ROWS as u64).rev() {
                record_event_gap(tx, "p", "run", index * 3, 2).unwrap();
            }
            record_event_gap(tx, "other", "run", 2, 1).unwrap();
            record_event_gap(tx, "p", "another", 2, 3).unwrap();
            Ok(())
        })
        .unwrap();
    });

    snapshot(&pool(&data), |tx| {
        let page = |after, limit| read_event_gap_page(tx, "p", "run", after, limit);
        assert!(page(None, 0).unwrap().is_empty());
        assert!(store(page(None, MAX_ROWS + 1)).is_err());
        assert_eq!(
            page(Some(0), 1).unwrap(),
            [EventGap {
                after_seq: 3,
                dropped: 2,
            }]
        );
        let mut first = page(None, MAX_ROWS).unwrap();
        assert_eq!(first.len(), MAX_ROWS);
        let second = page(Some(first.last().unwrap().after_seq), MAX_ROWS).unwrap();
        assert_eq!(second.len(), 1);
        assert!(
            page(Some(second[0].after_seq), MAX_ROWS)
                .unwrap()
                .is_empty()
        );
        assert!(page(Some(u64::MAX), MAX_ROWS).unwrap().is_empty());
        first.extend(second);
        let expected: Vec<_> = (0..=MAX_ROWS as u64)
            .map(|index| EventGap {
                after_seq: index * 3,
                dropped: 2,
            })
            .collect();
        assert_eq!(first, expected);
        for (project, run, dropped) in [("other", "run", 1), ("p", "another", 3)] {
            assert_eq!(
                read_event_gap_page(tx, project, run, None, MAX_ROWS).unwrap(),
                [EventGap {
                    after_seq: 2,
                    dropped
                }]
            );
        }
        assert!(
            read_event_gap_page(tx, "p", "missing", None, MAX_ROWS)
                .unwrap()
                .is_empty()
        );
    });
}

#[test]
fn gap_pages_keep_one_snapshot_across_prune_and_gap_commit() {
    let (fx, data) = fixture();
    let pool = pool(&data);
    with_writer(&data, |w| {
        append(w, &fx, "p", vec![event(2), event(4)]).unwrap();
        submit(w, Lane::Events, |tx| {
            record_event_gap(tx, "p", "run", 0, 1).unwrap();
            record_event_gap(tx, "p", "run", 4, 1).unwrap();
            Ok(())
        })
        .unwrap();

        let later_page =
            |tx: &Connection| read_event_gap_page(tx, "p", "run", Some(0), MAX_ROWS).unwrap();
        let old_gap = EventGap {
            after_seq: 4,
            dropped: 1,
        };
        snapshot(&pool, |tx| {
            assert_eq!(
                read_event_gap_page(tx, "p", "run", None, 1).unwrap(),
                [EventGap {
                    after_seq: 0,
                    dropped: 1
                }]
            );
            submit(w, Lane::Events, |write| {
                let pruned = prune_events(write, "p", "run", MAX_ROWS).unwrap();
                assert_eq!(pruned.deleted, 2);
                assert!(pruned.complete);
                record_event_gap(write, "p", "run", 2, 1).unwrap();
                Ok(())
            })
            .unwrap();

            assert_eq!(later_page(tx), [old_gap]);
        });
        assert!(all(&pool, "p", "run").is_empty());
        snapshot(&pool, |tx| {
            assert_eq!(
                later_page(tx),
                [
                    EventGap {
                        after_seq: 2,
                        dropped: 1
                    },
                    old_gap
                ]
            );
        });
    });
}

#[test]
fn events_gaps_and_exact_bytes_survive_a_reopen() {
    let (fx, data) = fixture();
    let odd = SequencedEvent {
        seq: 2,
        event: RunEvent {
            timestamp: "not a time, as an imported line may carry".into(),
            event_type: RunEventType::ToolCall,
            data: serde_json::json!({
                "text": "quote \" backslash \\ nul \u{0} emoji \u{1F600} \u{202E}rtl",
                "nested": [1, 2.5, null, {"k": [true]}],
                "big": 18446744073709551615u64,
            }),
        },
    };
    let rfc3339 = SequencedEvent {
        seq: 3,
        event: RunEvent {
            timestamp: "2026-01-02T03:04:05.678+02:00".into(),
            event_type: RunEventType::Done,
            data: serde_json::Value::String("x".repeat(8_192)),
        },
    };
    let batch = vec![odd.clone(), event(1), rfc3339.clone()];
    with_writer(&data, |w| {
        append(w, &fx, "p", batch.clone()).unwrap();
        let writes = |tx: &Transaction<'_>| {
            record_event_gap(tx, "p", "run", 3, 7).unwrap();
            Ok(())
        };
        submit(w, Lane::Events, writes).unwrap();
    });
    let path = fx.path.clone();
    drop(data);

    let data = acquire(&path);
    let pool = pool(&data);
    assert_eq!(all(&pool, "p", "run"), vec![event(1), odd, rfc3339]);
    assert_eq!(
        gaps(&pool, "p", "run"),
        vec![EventGap {
            after_seq: 3,
            dropped: 7
        }]
    );
    let (at, kind): (Vec<i64>, Vec<String>) = snapshot(&pool, |tx| {
        let mut select = tx
            .prepare("SELECT at, type FROM run_events ORDER BY seq")
            .unwrap();
        select
            .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))
            .unwrap()
            .map(|row| row.unwrap())
            .unzip()
    });
    // 2026-01-02T01:04:05.678Z in milliseconds; 0 for text that is no instant.
    assert_eq!(at, [1_767_225_600_000, 0, 1_767_315_845_678]);
    assert_eq!(kind, ["agent_output", "tool_call", "done"]);
}

#[test]
fn a_damaged_row_is_reported_and_never_skipped() {
    let (fx, data) = fixture();
    with_writer(&data, |w| {
        append(w, &fx, "p", vec![event(1), event(2), event(3)]).unwrap();
        let pool = pool(&data);
        for (damage, case) in [
            (
                "UPDATE run_events SET payload = 'not json' WHERE seq = 2",
                "payload",
            ),
            (
                "UPDATE run_events SET payload = '{\"timestamp\":\"t\",\"type\":\"done\",\"data\":1}' WHERE seq = 2",
                "type column",
            ),
            (
                "UPDATE run_events SET type = 'no_such_type' WHERE seq = 2",
                "unknown type",
            ),
        ] {
            submit(w, Lane::Maintenance, move |tx| {
                tx.execute_batch(damage)?;
                Ok(())
            })
            .unwrap();
            snapshot(&pool, |tx| {
                for read in [
                    read_events(tx, "p", "run", 0, 10),
                    read_events_tail(tx, "p", "run", 10),
                ] {
                    assert!(matches!(read, Err(EventsError::Corrupt(_))), "{case}");
                }
                // A range that does not reach the row is still readable.
                assert_eq!(read_events(tx, "p", "run", 2, 10).unwrap(), vec![event(3)]);
            });
            submit(w, Lane::Maintenance, |tx| {
                let good = event(2).event;
                tx.execute(
                    "UPDATE run_events SET type = 'agent_output', payload = ?1 WHERE seq = 2",
                    [serde_json::to_string(&good).unwrap()],
                )?;
                Ok(())
            })
            .unwrap();
            assert_eq!(all(&pool, "p", "run").len(), 3, "{case}");
        }
    });
}

#[test]
fn hostile_run_ids_are_data_and_never_match_each_other() {
    let (fx, data) = fixture();
    let runs = [
        "'; DROP TABLE run_events; --",
        "r%",
        "r_",
        "run",
        "",
        "caf\u{e9}",
        "CAF\u{c9}",
        "run\u{0}tail",
    ];
    with_writer(&data, |w| {
        let lineage = fx.lineage.clone();
        submit(w, Lane::Claims, move |tx| {
            for (i, run) in runs.iter().enumerate().filter(|(_, r)| **r != "run") {
                lease(tx, "p", &format!("hostile{i}"), run, &lineage, 1, "active");
            }
            Ok(())
        })
        .unwrap();
        let lineage = fx.lineage.clone();
        submit(w, Lane::Events, move |tx| {
            for (i, run) in runs.iter().enumerate() {
                let epoch = if *run == "run" { 2 } else { 1 };
                let at = i as u64 + 1;
                let stored =
                    append_events(tx, &owner("p"), run, &lineage, epoch, &[event(at)]).unwrap();
                assert_eq!(stored.stored, 1, "{run:?}");
            }
            Ok(())
        })
        .unwrap();
        let pool = pool(&data);
        for (i, run) in runs.iter().enumerate() {
            assert_eq!(all(&pool, "p", run), vec![event(i as u64 + 1)], "{run:?}");
        }
        let pruned = submit(w, Lane::Maintenance, |tx| {
            Ok(prune_events(tx, "p", "r%", 10).unwrap())
        })
        .unwrap();
        assert_eq!(
            pruned,
            PruneResult {
                deleted: 1,
                complete: true
            }
        );
        assert_eq!(all(&pool, "p", "r_").len(), 1);
    });
}

#[test]
fn a_lease_that_is_not_active_cannot_append() {
    let (fx, data) = fixture();
    with_writer(&data, |w| {
        let lineage = fx.lineage.clone();
        submit(w, Lane::Claims, move |tx| {
            lease(
                tx,
                "p",
                "offered-task",
                "offered-run",
                &lineage,
                1,
                "offered",
            );
            Ok(())
        })
        .unwrap();
        let lineage = fx.lineage.clone();
        let refused = submit(w, Lane::Events, move |tx| {
            Ok(store(append_events(
                tx,
                &owner("p"),
                "offered-run",
                &lineage,
                1,
                &[event(1)],
            )))
        })
        .unwrap();
        assert!(matches!(refused, Err(StoreError::StaleEpoch)));
    });
}

#[test]
fn a_lineage_replaced_after_the_lease_was_granted_refuses_both_lineages() {
    let (fx, data) = fixture();
    with_writer(&data, |w| {
        append(w, &fx, "p", vec![event(1)]).unwrap();
        // What a restore does to the lineage; the lease it left is of the old one.
        submit(w, Lane::Maintenance, |tx| {
            tx.execute(
                "UPDATE daemon_config SET value = 'after-restore' WHERE key = 'lineage'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
        for given in [fx.lineage.clone(), "after-restore".to_owned()] {
            let refused = submit(w, Lane::Events, move |tx| {
                let before = tx.total_changes();
                let refused = [vec![], vec![event(1)], vec![event(2)]]
                    .map(|batch| store(append_events(tx, &owner("p"), "run", &given, 2, &batch)));
                assert_eq!(tx.total_changes(), before);
                Ok(refused)
            })
            .unwrap();
            assert!(
                refused
                    .iter()
                    .all(|r| matches!(r, Err(StoreError::StaleEpoch)))
            );
        }
        assert_eq!(all(&pool(&data), "p", "run"), vec![event(1)]);
    });
}

#[test]
fn a_missing_lineage_is_reported_as_damage_not_as_a_stale_lease() {
    let (fx, data) = fixture();
    with_writer(&data, |w| {
        submit(w, Lane::Maintenance, |tx| {
            tx.execute("DELETE FROM daemon_config WHERE key = 'lineage'", [])?;
            Ok(())
        })
        .unwrap();
        let lineage = fx.lineage.clone();
        let outcome = submit(w, Lane::Events, move |tx| {
            Ok(append_events(
                tx,
                &owner("p"),
                "run",
                &lineage,
                2,
                &[event(1)],
            ))
        })
        .unwrap();
        assert!(matches!(outcome, Err(EventsError::Corrupt(_))));
    });
}

#[test]
fn a_large_batch_is_stored_whole_and_read_back_in_bounded_pages() {
    let (fx, data) = fixture();
    with_writer(&data, |w| {
        let batch: Vec<_> = (1..=2_500).rev().map(event).collect();
        assert_eq!(
            append(w, &fx, "p", batch).unwrap(),
            AppendResult {
                stored: 2_500,
                skipped: 0
            }
        );
        let pool = pool(&data);
        let mut after = 0;
        let mut seen = 0;
        snapshot(&pool, |tx| {
            loop {
                let page = read_events(tx, "p", "run", after, MAX_ROWS).unwrap();
                let Some(last) = page.last() else { break };
                assert!(page.windows(2).all(|pair| pair[0].seq < pair[1].seq));
                after = last.seq;
                seen += page.len();
            }
        });
        assert_eq!(seen, 2_500);
        let tail = snapshot(&pool, |tx| read_events_tail(tx, "p", "run", 3).unwrap());
        assert_eq!(tail, vec![event(2_498), event(2_499), event(2_500)]);
        let mut left = 2_500;
        while left > 0 {
            let result = submit(w, Lane::Maintenance, |tx| {
                Ok(prune_events(tx, "p", "run", MAX_ROWS).unwrap())
            })
            .unwrap();
            assert_eq!(result.deleted, left.min(MAX_ROWS));
            left -= result.deleted;
            assert_eq!(result.complete, left == 0);
        }
    });
}

mod adapter;
mod async_waits;
mod producer;

mod retention;

// ---- R61.b bounded indexed search and adjacent isolation ----

const TARGET_PROJECT: &str = "proj-b";
const TARGET_RUN: &str = "run-b";
const TARGET_EVENTS: u64 = 2_500;
const NEIGHBOR_EVENTS: u64 = 600;
const NEIGHBOR_DECOY_START: u64 = 5_001;
const NEIGHBOR_DECOY_END: u64 = 5_005;
const SMALL_RUN: &str = "run-small";
const SMALL_EVENTS: u64 = 3;
const TARGET_BLOB_SEQ: u64 = 2_499;
const NEIGHBOR_BLOB_SEQ: u64 = 5_005;
const BLOB_EVENT_BYTES: usize = 65_537;

/// Upper bound on SQLite VM steps for a bounded 5-row indexed range or tail
/// read over the 5,528-row shared fixture (2,500 rows in the target run).
/// Scanning the target run alone takes tens of thousands of steps.
const SMALL_WINDOW_MAX_VM_STEPS: i32 = 250;
/// Upper bound on SQLite VM steps for a single primary-key `blobs` metadata
/// lookup.
const BLOB_LOOKUP_MAX_VM_STEPS: i32 = 100;

fn tagged_event(project: &str, run: &str, seq: u64) -> SequencedEvent {
    SequencedEvent {
        seq,
        event: RunEvent {
            timestamp: "2026-01-01T00:00:00Z".into(),
            event_type: RunEventType::AgentOutput,
            data: serde_json::json!({
                "project": project,
                "run": run,
                "seq": seq,
            }),
        },
    }
}

fn sized_tagged_event(project: &str, run: &str, seq: u64, bytes: usize) -> SequencedEvent {
    let mut row = tagged_event(project, run, seq);
    row.event.data = serde_json::json!({
        "project": project,
        "run": run,
        "seq": seq,
        "text": "",
    });
    let overhead = serde_json::to_vec(&row.event)
        .expect("serialize tagged event overhead")
        .len();
    let count = bytes
        .checked_sub(overhead)
        .expect("target size exceeds tagged event overhead");
    row.event.data["text"] = serde_json::Value::String(format!(
        "{}{}",
        "é".repeat(count / 2),
        "a".repeat(count % 2)
    ));
    assert_eq!(
        serde_json::to_vec(&row.event)
            .expect("serialize sized tagged event")
            .len(),
        bytes
    );
    row
}

fn expected_event(project: &str, run: &str, seq: u64, include_blobs: bool) -> SequencedEvent {
    let is_blob = include_blobs
        && ((project == TARGET_PROJECT && run == TARGET_RUN && seq == TARGET_BLOB_SEQ)
            || ((project != TARGET_PROJECT || run != TARGET_RUN) && seq == NEIGHBOR_BLOB_SEQ));
    if is_blob {
        sized_tagged_event(project, run, seq, BLOB_EVENT_BYTES)
    } else {
        tagged_event(project, run, seq)
    }
}

fn expected_slice(
    project: &str,
    run: &str,
    seqs: impl IntoIterator<Item = u64>,
    include_blobs: bool,
) -> Vec<SequencedEvent> {
    seqs.into_iter()
        .map(|seq| expected_event(project, run, seq, include_blobs))
        .collect()
}

/// Shared multi-project, multi-run fixture for R61.b query-plan and isolation
/// proofs.
///
/// Key order in `run_events` (`PRIMARY KEY (project_id, run_id, seq)`):
/// - `("proj-a", "run-b")` immediately precedes `proj-b`
/// - `("proj-b", "run-a")` immediately precedes `("proj-b", "run-b")`
/// - `("proj-b", "run-b")` holds 2,500 events (over 2x `MAX_ROWS`)
/// - `("proj-b", "run-c")` immediately follows `("proj-b", "run-b")`
/// - `("proj-b", "run-small")` holds 3 events between `run-c` and `run-z`
/// - `("proj-b", "run-z")` follows `run-small`
/// - `("proj-c", "run-b")` immediately follows `proj-b`
///
/// Every neighbor carries both `1..=600` and high-sequence decoys
/// `5001..=5005` so cross-project or cross-run leakage fails both sequence and
/// payload assertions in either direction.
struct IndexedFixture {
    _temp: tempfile::TempDir,
    path: PathBuf,
    include_blobs: bool,
}

fn indexed_fixture(include_blobs: bool) -> (IndexedFixture, DataDir) {
    let temp = tempfile::tempdir().expect("create temporary fixture directory");
    let path = temp.path().join("data");
    let data = acquire(&path);
    {
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open writer connection for migration");
        migrate(&data, &mut conn).expect("migrate fresh fixture database");
    }
    let disk =
        include_blobs.then(|| DiskBlobStore::open(data.root()).expect("open fixture blob store"));

    let groups: [(&str, &str, &str, u64, Vec<u64>); 7] = [
        (
            "proj-a",
            TARGET_RUN,
            "task-pa-rb",
            1,
            (1..=NEIGHBOR_EVENTS)
                .chain(NEIGHBOR_DECOY_START..=NEIGHBOR_DECOY_END)
                .collect(),
        ),
        (
            TARGET_PROJECT,
            "run-a",
            "task-pb-ra",
            2,
            (1..=NEIGHBOR_EVENTS)
                .chain(NEIGHBOR_DECOY_START..=NEIGHBOR_DECOY_END)
                .collect(),
        ),
        (
            TARGET_PROJECT,
            TARGET_RUN,
            "task-pb-rb",
            3,
            (1..=TARGET_EVENTS).collect(),
        ),
        (
            TARGET_PROJECT,
            "run-c",
            "task-pb-rc",
            4,
            (1..=NEIGHBOR_EVENTS)
                .chain(NEIGHBOR_DECOY_START..=NEIGHBOR_DECOY_END)
                .collect(),
        ),
        (
            TARGET_PROJECT,
            SMALL_RUN,
            "task-pb-rs",
            5,
            (1..=SMALL_EVENTS).collect(),
        ),
        (
            TARGET_PROJECT,
            "run-z",
            "task-pb-rz",
            6,
            (1..=NEIGHBOR_EVENTS)
                .chain(NEIGHBOR_DECOY_START..=NEIGHBOR_DECOY_END)
                .collect(),
        ),
        (
            "proj-c",
            TARGET_RUN,
            "task-pc-rb",
            7,
            (1..=NEIGHBOR_EVENTS)
                .chain(NEIGHBOR_DECOY_START..=NEIGHBOR_DECOY_END)
                .collect(),
        ),
    ];

    with_writer(&data, |writer| {
        submit(writer, Lane::Events, move |tx| {
            let lineage = current_lineage(tx);
            for (project, run, task, epoch, seqs) in groups {
                lease(tx, project, task, run, &lineage, epoch, "active");
                let batch = expected_slice(project, run, seqs, include_blobs);
                let appended = append_with_blobs(
                    tx,
                    &owner(project),
                    run,
                    &lineage,
                    epoch,
                    &batch,
                    disk.as_ref(),
                )
                .expect("seed grouped fixture events");
                assert_eq!(appended.stored, batch.len());
                assert_eq!(appended.skipped, 0);
            }
            Ok(())
        })
        .expect("commit grouped fixture seed")
    });

    (
        IndexedFixture {
            _temp: temp,
            path,
            include_blobs,
        },
        data,
    )
}

#[derive(Clone, Debug)]
struct TracedStatement {
    sql: String,
    expanded_sql: String,
    fullscan_steps: i32,
    sorts: i32,
    autoindexes: i32,
    vm_steps: i32,
}

#[derive(Default)]
struct TraceState {
    recorded: Vec<TracedStatement>,
    previous: std::collections::BTreeMap<String, (i32, i32, i32, i32, i32)>,
}

/// Captures exact SQL statements and per-execution `StatementStatus` deltas
/// from a real traced SQLite reader connection via `trace_v2`.
#[derive(Clone, Default)]
struct StatementTrace {
    inner: std::sync::Arc<std::sync::Mutex<TraceState>>,
}

impl StatementTrace {
    fn attach(&self, conn: &mut Connection) {
        use rusqlite::StatementStatus;
        use rusqlite::trace::{TraceEvent, TraceEventCodes};

        let inner = std::sync::Arc::clone(&self.inner);
        conn.trace_v2(
            TraceEventCodes::SQLITE_TRACE_PROFILE,
            Some(move |event: TraceEvent<'_>| {
                let TraceEvent::Profile(stmt, _) = event else {
                    return;
                };
                let sql = stmt.sql().into_owned();
                let expanded_sql = stmt
                    .expanded_sql()
                    .expect("SQLite expands bound parameters for traced statement");
                let runs = stmt.get_status(StatementStatus::Run);
                let fullscan = stmt.get_status(StatementStatus::FullscanStep);
                let sort = stmt.get_status(StatementStatus::Sort);
                let autoindex = stmt.get_status(StatementStatus::AutoIndex);
                let vm = stmt.get_status(StatementStatus::VmStep);
                let mut guard = inner.lock().expect("lock statement trace");
                let prev = guard
                    .previous
                    .insert(sql.clone(), (runs, fullscan, sort, autoindex, vm));
                // Cached statements (`prepare_cached`) increment `Run` across calls
                // and accumulate counters; fresh statements (`prepare`/`query_row`)
                // start at `Run == 1` with fresh counters.
                let (pf, ps, pa, pv) = match prev {
                    Some((pr, pf, ps, pa, pv))
                        if runs > pr
                            && fullscan >= pf
                            && sort >= ps
                            && autoindex >= pa
                            && vm >= pv =>
                    {
                        (pf, ps, pa, pv)
                    }
                    _ => (0, 0, 0, 0),
                };
                guard.recorded.push(TracedStatement {
                    sql,
                    expanded_sql,
                    fullscan_steps: fullscan - pf,
                    sorts: sort - ps,
                    autoindexes: autoindex - pa,
                    vm_steps: vm - pv,
                });
            }),
        )
        .expect("install SQLite profile trace");
    }

    /// Takes every recorded non-control query statement (`SELECT ...`), leaving
    /// transaction/pragma bookkeeping out so callers inspect only data queries.
    fn take_selects(&self) -> Vec<TracedStatement> {
        let mut guard = self.inner.lock().expect("lock statement trace");
        std::mem::take(&mut guard.recorded)
            .into_iter()
            .filter(|stmt| {
                let head = stmt.sql.trim_start();
                head.len() >= 6 && head[..6].eq_ignore_ascii_case("SELECT")
            })
            .collect()
    }

    fn clear(&self) {
        let mut guard = self.inner.lock().expect("lock statement trace");
        guard.recorded.clear();
    }
}

fn explain_query_plan(conn: &Connection, expanded_sql: &str) -> Vec<String> {
    let mut stmt = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {expanded_sql}"))
        .expect("prepare EXPLAIN QUERY PLAN for traced statement");
    stmt.query_map([], |row| row.get::<_, String>(3))
        .expect("query EXPLAIN QUERY PLAN detail column")
        .map(|row| row.expect("read EXPLAIN QUERY PLAN detail"))
        .collect()
}

/// Non-brittle structural verifier for SQLite `EXPLAIN QUERY PLAN` + live
/// `StatementStatus` counters captured from an actual execution.
///
/// Checks semantic plan properties rather than verbatim full plan strings:
/// - no table/index `SCAN` step and `FullscanStep == 0`
/// - no `TEMP B-TREE` sort step and `Sort == 0`
/// - no `AUTOMATIC` transient index and `AutoIndex == 0`
/// - at least one `SEARCH` step on `table` using a primary key or index that
///   constrains every term in `required_key_terms` (whitespace-normalized)
/// - `0 < vm_steps <= max_vm_steps`
fn verify_bounded_indexed_plan(
    traced: &TracedStatement,
    plan: &[String],
    table: &str,
    required_key_terms: &[&str],
    max_vm_steps: i32,
) -> std::result::Result<(), String> {
    if plan.is_empty() {
        return Err(format!("empty query plan for `{}`", traced.sql));
    }
    for detail in plan {
        let upper = detail.to_ascii_uppercase();
        let trimmed = upper.trim_start();
        if trimmed.starts_with("SCAN ") || upper.contains(" SCAN ") {
            return Err(format!("unexpected table/index scan in plan: {plan:?}"));
        }
        if upper.contains("TEMP B-TREE") {
            return Err(format!("unexpected temporary B-tree in plan: {plan:?}"));
        }
        if upper.contains("AUTOMATIC") {
            return Err(format!("unexpected automatic index in plan: {plan:?}"));
        }
    }
    if traced.fullscan_steps != 0 {
        return Err(format!(
            "expected 0 FullscanStep, observed {} (plan: {plan:?})",
            traced.fullscan_steps
        ));
    }
    if traced.sorts != 0 {
        return Err(format!(
            "expected 0 Sort, observed {} (plan: {plan:?})",
            traced.sorts
        ));
    }
    if traced.autoindexes != 0 {
        return Err(format!(
            "expected 0 AutoIndex, observed {} (plan: {plan:?})",
            traced.autoindexes
        ));
    }
    let has_indexed_search = plan.iter().any(|detail| {
        let upper = detail.to_ascii_uppercase();
        let compact = detail.replace(' ', "");
        let uses_index = upper.contains("USING PRIMARY KEY")
            || upper.contains("USING COVERING INDEX")
            || upper.contains("USING INDEX");
        upper.contains("SEARCH ")
            && detail.contains(table)
            && uses_index
            && required_key_terms
                .iter()
                .all(|term| compact.contains(&term.replace(' ', "")))
    });
    if !has_indexed_search {
        return Err(format!(
            "expected indexed SEARCH on `{table}` constraining {required_key_terms:?}, got {plan:?}"
        ));
    }
    if traced.vm_steps <= 0 || traced.vm_steps > max_vm_steps {
        return Err(format!(
            "expected 0 < VmStep <= {max_vm_steps}, observed {} (plan: {plan:?})",
            traced.vm_steps
        ));
    }
    Ok(())
}

#[test]
fn range_and_tail_queries_use_bounded_indexed_search_with_project_and_run_isolation() {
    let (_fx, data) = indexed_fixture(false);
    let read_pool = ReadPool::open(&data, Synchronous::Normal, 1)
        .expect("open single-connection read pool for tracing");
    let trace = StatementTrace::default();
    read_pool.configure_test_readers(|conn| trace.attach(conn));
    let explainer = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open independent reader connection for EXPLAIN QUERY PLAN");

    let assert_single_range = |label: &str, max_vm_steps: i32| -> TracedStatement {
        let selects = trace.take_selects();
        assert_eq!(
            selects.len(),
            1,
            "{label}: expected 1 SELECT, saw {selects:?}"
        );
        let traced = selects[0].clone();
        let plan = explain_query_plan(&explainer, &traced.expanded_sql);
        verify_bounded_indexed_plan(
            &traced,
            &plan,
            "run_events",
            &["project_id=?", "run_id=?", "seq>?"],
            max_vm_steps,
        )
        .unwrap_or_else(|err| panic!("{label}: {err}"));
        traced
    };

    let assert_single_tail = |label: &str, max_vm_steps: i32| -> TracedStatement {
        let selects = trace.take_selects();
        assert_eq!(
            selects.len(),
            1,
            "{label}: expected 1 SELECT, saw {selects:?}"
        );
        let traced = selects[0].clone();
        let plan = explain_query_plan(&explainer, &traced.expanded_sql);
        verify_bounded_indexed_plan(
            &traced,
            &plan,
            "run_events",
            &["project_id=?", "run_id=?"],
            max_vm_steps,
        )
        .unwrap_or_else(|err| panic!("{label}: {err}"));
        traced
    };

    // 1. Range queries across start, deep seek, boundary end, max bound, and neighbors.
    let start_rows = snapshot(&read_pool, |tx| {
        read_events(tx, TARGET_PROJECT, TARGET_RUN, 0, 5).expect("range read from start")
    });
    assert_eq!(
        start_rows,
        expected_slice(TARGET_PROJECT, TARGET_RUN, 1..=5, false)
    );
    let start_trace = assert_single_range("range start", SMALL_WINDOW_MAX_VM_STEPS);

    let deep_rows = snapshot(&read_pool, |tx| {
        read_events(tx, TARGET_PROJECT, TARGET_RUN, 2_400, 5).expect("deep range read")
    });
    assert_eq!(
        deep_rows,
        expected_slice(TARGET_PROJECT, TARGET_RUN, 2_401..=2_405, false)
    );
    let deep_trace = assert_single_range("range deep seek", SMALL_WINDOW_MAX_VM_STEPS);
    // Seeking past 2,400 rows stays O(log N + limit), not O(after_seq).
    assert!(
        deep_trace.vm_steps <= start_trace.vm_steps * 2 + 50,
        "deep seek steps {} scaled unexpectedly vs start steps {}",
        deep_trace.vm_steps,
        start_trace.vm_steps
    );

    let end_short_rows = snapshot(&read_pool, |tx| {
        read_events(tx, TARGET_PROJECT, TARGET_RUN, 2_497, 10)
            .expect("short boundary range read at end of run")
    });
    assert_eq!(
        end_short_rows,
        expected_slice(TARGET_PROJECT, TARGET_RUN, 2_498..=2_500, false)
    );
    assert_single_range("range end boundary", SMALL_WINDOW_MAX_VM_STEPS);

    let past_end_rows = snapshot(&read_pool, |tx| {
        read_events(tx, TARGET_PROJECT, TARGET_RUN, TARGET_EVENTS, 10)
            .expect("range read past end of target run")
    });
    assert!(
        past_end_rows.is_empty(),
        "adjacent project/run decoys 5001..=5005 must never appear past target end"
    );
    assert_single_range("range past end", SMALL_WINDOW_MAX_VM_STEPS);

    // Larger bounded page (500 rows) takes proportionally more VM steps than a
    // 5-row page, confirming VM steps track rows fetched while staying indexed.
    let mid_page = snapshot(&read_pool, |tx| {
        read_events(tx, TARGET_PROJECT, TARGET_RUN, 1_000, 500).expect("500-row range page")
    });
    assert_eq!(
        mid_page,
        expected_slice(TARGET_PROJECT, TARGET_RUN, 1_001..=1_500, false)
    );
    let mid_trace = assert_single_range("range 500 rows", 10_000);
    assert!(
        mid_trace.vm_steps > deep_trace.vm_steps * 5,
        "500-row page ({}) should perform measurably more VM steps than 5-row page ({})",
        mid_trace.vm_steps,
        deep_trace.vm_steps
    );

    let max_page = snapshot(&read_pool, |tx| {
        read_events(tx, TARGET_PROJECT, TARGET_RUN, 1_000, MAX_ROWS)
            .expect("MAX_ROWS bounded range page")
    });
    assert_eq!(
        max_page,
        expected_slice(TARGET_PROJECT, TARGET_RUN, 1_001..=2_000, false)
    );
    assert_single_range("range MAX_ROWS", 20_000);

    // Adjacent projects with the exact same run_id and adjacent runs in the same project.
    for (project, run, label) in [
        ("proj-a", TARGET_RUN, "adjacent preceding project range"),
        ("proj-c", TARGET_RUN, "adjacent following project range"),
        (TARGET_PROJECT, "run-a", "adjacent preceding run range"),
        (TARGET_PROJECT, "run-c", "adjacent following run range"),
    ] {
        let rows = snapshot(&read_pool, |tx| {
            read_events(tx, project, run, NEIGHBOR_EVENTS - 2, 10).expect("neighbor range read")
        });
        assert_eq!(
            rows,
            expected_slice(
                project,
                run,
                [NEIGHBOR_EVENTS - 1, NEIGHBOR_EVENTS]
                    .into_iter()
                    .chain(NEIGHBOR_DECOY_START..=NEIGHBOR_DECOY_END),
                false,
            ),
            "{label}"
        );
        assert_single_range(label, SMALL_WINDOW_MAX_VM_STEPS);
    }

    // Sandwiched missing run and missing project stay empty via indexed search.
    for (project, run, label) in [
        (TARGET_PROJECT, "run-missing", "missing run range"),
        ("proj-bb", TARGET_RUN, "missing project range"),
    ] {
        let rows = snapshot(&read_pool, |tx| {
            read_events(tx, project, run, 0, 10).expect("empty sandwiched range read")
        });
        assert!(rows.is_empty(), "{label}");
        assert_single_range(label, SMALL_WINDOW_MAX_VM_STEPS);
    }

    // 2. Tail queries across target run, MAX_ROWS bound, short sandwiched run, and neighbors.
    let small_tail = snapshot(&read_pool, |tx| {
        read_events_tail(tx, TARGET_PROJECT, TARGET_RUN, 5).expect("5-row tail read")
    });
    assert_eq!(
        small_tail,
        expected_slice(TARGET_PROJECT, TARGET_RUN, 2_496..=2_500, false)
    );
    let tail_trace = assert_single_tail("tail 5 rows", SMALL_WINDOW_MAX_VM_STEPS);
    assert!(
        tail_trace.vm_steps <= start_trace.vm_steps * 2 + 50,
        "5-row tail steps {} scaled unexpectedly vs 5-row start steps {}",
        tail_trace.vm_steps,
        start_trace.vm_steps
    );

    let max_tail = snapshot(&read_pool, |tx| {
        read_events_tail(tx, TARGET_PROJECT, TARGET_RUN, MAX_ROWS)
            .expect("MAX_ROWS bounded tail read")
    });
    assert_eq!(
        max_tail,
        expected_slice(TARGET_PROJECT, TARGET_RUN, 1_501..=2_500, false)
    );
    assert_single_tail("tail MAX_ROWS", 20_000);

    // Small run sandwiched between run-c (605 rows) and run-z (605 rows): requesting
    // MAX_ROWS stops at its own 3 rows without bleeding backward or forward.
    let short_tail = snapshot(&read_pool, |tx| {
        read_events_tail(tx, TARGET_PROJECT, SMALL_RUN, MAX_ROWS)
            .expect("tail on short sandwiched run")
    });
    assert_eq!(
        short_tail,
        expected_slice(TARGET_PROJECT, SMALL_RUN, 1..=SMALL_EVENTS, false)
    );
    assert_single_tail("tail short sandwiched run", SMALL_WINDOW_MAX_VM_STEPS);

    for (project, run, label) in [
        ("proj-a", TARGET_RUN, "adjacent preceding project tail"),
        ("proj-c", TARGET_RUN, "adjacent following project tail"),
        (TARGET_PROJECT, "run-a", "adjacent preceding run tail"),
        (TARGET_PROJECT, "run-c", "adjacent following run tail"),
    ] {
        let rows = snapshot(&read_pool, |tx| {
            read_events_tail(tx, project, run, 5).expect("neighbor tail read")
        });
        assert_eq!(
            rows,
            expected_slice(
                project,
                run,
                NEIGHBOR_DECOY_START..=NEIGHBOR_DECOY_END,
                false
            ),
            "{label}"
        );
        assert_single_tail(label, SMALL_WINDOW_MAX_VM_STEPS);
    }

    for (project, run, label) in [
        (TARGET_PROJECT, "run-missing", "missing run tail"),
        ("proj-bb", TARGET_RUN, "missing project tail"),
    ] {
        let rows = snapshot(&read_pool, |tx| {
            read_events_tail(tx, project, run, 10).expect("empty sandwiched tail read")
        });
        assert!(rows.is_empty(), "{label}");
        assert_single_tail(label, SMALL_WINDOW_MAX_VM_STEPS);
    }

    // 3. Row bounds and zero-SQL short-circuits issue no run_events query.
    trace.clear();
    snapshot(&read_pool, |tx| {
        assert!(matches!(
            store(read_events(tx, TARGET_PROJECT, TARGET_RUN, 0, 0)),
            Err(StoreError::InvalidEvents(_))
        ));
        assert!(matches!(
            store(read_events(tx, TARGET_PROJECT, TARGET_RUN, 0, MAX_ROWS + 1)),
            Err(StoreError::InvalidEvents(_))
        ));
        assert!(
            read_events(tx, TARGET_PROJECT, TARGET_RUN, i64::MAX as u64 + 1, 5)
                .expect("after_seq past i64::MAX returns empty")
                .is_empty()
        );
        assert!(
            read_events(tx, TARGET_PROJECT, TARGET_RUN, u64::MAX, 5)
                .expect("after_seq at u64::MAX returns empty")
                .is_empty()
        );
        assert!(
            read_events_tail(tx, TARGET_PROJECT, TARGET_RUN, 0)
                .expect("zero tail returns empty")
                .is_empty()
        );
        assert!(matches!(
            store(read_events_tail(
                tx,
                TARGET_PROJECT,
                TARGET_RUN,
                MAX_ROWS + 1
            )),
            Err(StoreError::InvalidEvents(_))
        ));
    });
    assert!(
        trace.take_selects().is_empty(),
        "invalid bounds, zero tail, and after_seq > i64::MAX must execute zero SQL queries"
    );
}

#[test]
fn query_plan_verifier_rejects_scans_missing_key_prefix_and_temp_sorts() {
    let (_fx, data) = indexed_fixture(false);
    let mut reader = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open reader for negative controls");
    let trace = StatementTrace::default();
    trace.attach(reader.for_migration());
    let explainer = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open explainer for negative controls");

    let run_control = |sql: &str| -> (TracedStatement, Vec<String>) {
        trace.clear();
        let mut stmt = reader.prepare(sql).expect("prepare negative control query");
        let count = stmt
            .query_map([], |row| row.get::<_, i64>(0))
            .expect("execute negative control query")
            .count();
        assert_eq!(count, 5, "negative control query must return 5 rows: {sql}");
        drop(stmt);
        let selects = trace.take_selects();
        assert_eq!(selects.len(), 1, "negative control traced 1 statement");
        let traced = selects[0].clone();
        let plan = explain_query_plan(&explainer, &traced.expanded_sql);
        (traced, plan)
    };

    // Control A: full table scan on non-indexed column.
    let (scan_traced, scan_plan) = run_control(
        "SELECT seq, type, payload FROM run_events WHERE type = 'agent_output' ORDER BY seq LIMIT 5",
    );
    assert!(
        verify_bounded_indexed_plan(
            &scan_traced,
            &scan_plan,
            "run_events",
            &["project_id=?", "run_id=?", "seq>?"],
            SMALL_WINDOW_MAX_VM_STEPS,
        )
        .is_err(),
        "table scan must be rejected: {scan_plan:?}"
    );
    assert!(
        scan_traced.fullscan_steps > 0,
        "table scan should record FullscanStep > 0"
    );

    // Control B: missing leading project_id predicate forces a scan across projects.
    let (missing_project_traced, missing_project_plan) = run_control(
        "SELECT seq, type, payload FROM run_events WHERE run_id = 'run-b' ORDER BY seq DESC LIMIT 5",
    );
    assert!(
        verify_bounded_indexed_plan(
            &missing_project_traced,
            &missing_project_plan,
            "run_events",
            &["project_id=?", "run_id=?"],
            SMALL_WINDOW_MAX_VM_STEPS,
        )
        .is_err(),
        "missing project_id prefix must be rejected: {missing_project_plan:?}"
    );

    // Control C: indexed prefix but non-indexed sort order triggers TEMP B-TREE.
    let (temp_sort_traced, temp_sort_plan) = run_control(
        "SELECT seq, type, payload FROM run_events WHERE project_id = 'proj-b' AND run_id = 'run-b' ORDER BY at DESC LIMIT 5",
    );
    assert!(
        verify_bounded_indexed_plan(
            &temp_sort_traced,
            &temp_sort_plan,
            "run_events",
            &["project_id=?", "run_id=?"],
            SMALL_WINDOW_MAX_VM_STEPS,
        )
        .is_err(),
        "temporary B-tree sort must be rejected: {temp_sort_plan:?}"
    );
    assert!(
        temp_sort_traced.sorts > 0,
        "non-indexed ORDER BY should record Sort > 0"
    );

    // Control D: expression on seq disables the seq>? range bound and walks earlier rows.
    let (unindexed_seq_traced, unindexed_seq_plan) = run_control(
        "SELECT seq, type, payload FROM run_events WHERE project_id = 'proj-b' AND run_id = 'run-b' AND seq + 0 > 2400 ORDER BY seq LIMIT 5",
    );
    assert!(
        verify_bounded_indexed_plan(
            &unindexed_seq_traced,
            &unindexed_seq_plan,
            "run_events",
            &["project_id=?", "run_id=?", "seq>?"],
            SMALL_WINDOW_MAX_VM_STEPS,
        )
        .is_err(),
        "unindexed seq expression must be rejected: {unindexed_seq_plan:?}"
    );
    assert!(
        unindexed_seq_traced.vm_steps > 2_000,
        "unindexed seq filter should scan past 2,400 rows (observed {} steps)",
        unindexed_seq_traced.vm_steps
    );
}

#[test]
fn byte_budgeted_tail_uses_bounded_indexed_search_and_isolates_neighbors() {
    let (_fx, data) = indexed_fixture(true);
    let blobs = DiskBlobStore::open_read_only(data.root()).expect("open read-only blob store");
    let read_pool = ReadPool::open(&data, Synchronous::Normal, 1)
        .expect("open single-connection read pool for tail_bytes tracing");
    let trace = StatementTrace::default();
    read_pool.configure_test_readers(|conn| trace.attach(conn));
    let explainer = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open independent explainer for tail_bytes");

    let tail = snapshot(&read_pool, |tx| {
        super::tail_bytes::read(tx, TARGET_PROJECT, TARGET_RUN, 5, u64::MAX, Some(&blobs))
            .expect("byte-budgeted tail read with blob row")
    });
    assert_eq!(
        tail,
        expected_slice(TARGET_PROJECT, TARGET_RUN, 2_496..=2_500, true)
    );
    let selects = trace.take_selects();
    // 1 sizing pass on run_events + 1 blob metadata lookup for seq 2499 + 1 hydration pass on run_events.
    assert_eq!(
        selects.len(),
        3,
        "expected sizing, blob metadata, and hydration queries, saw {selects:?}"
    );
    let mut run_event_queries = 0usize;
    let mut blob_queries = 0usize;
    for traced in &selects {
        let plan = explain_query_plan(&explainer, &traced.expanded_sql);
        if traced.sql.contains("run_events") {
            verify_bounded_indexed_plan(
                traced,
                &plan,
                "run_events",
                &["project_id=?", "run_id=?"],
                SMALL_WINDOW_MAX_VM_STEPS,
            )
            .expect("tail_bytes run_events query must use bounded indexed search");
            run_event_queries += 1;
        } else {
            verify_bounded_indexed_plan(
                traced,
                &plan,
                "blobs",
                &["project_id=?", "sha256=?"],
                BLOB_LOOKUP_MAX_VM_STEPS,
            )
            .expect("tail_bytes blob lookup must use primary key search");
            blob_queries += 1;
        }
    }
    assert_eq!((run_event_queries, blob_queries), (2, 1));

    // Short sandwiched run stays isolated from run-c and run-z.
    let short = snapshot(&read_pool, |tx| {
        super::tail_bytes::read(
            tx,
            TARGET_PROJECT,
            SMALL_RUN,
            MAX_ROWS,
            u64::MAX,
            Some(&blobs),
        )
        .expect("byte-budgeted tail on short sandwiched run")
    });
    assert_eq!(
        short,
        expected_slice(TARGET_PROJECT, SMALL_RUN, 1..=SMALL_EVENTS, true)
    );
    let selects = trace.take_selects();
    assert_eq!(
        selects.len(),
        2,
        "inline short run runs 2 run_events passes"
    );
    for traced in &selects {
        let plan = explain_query_plan(&explainer, &traced.expanded_sql);
        verify_bounded_indexed_plan(
            traced,
            &plan,
            "run_events",
            &["project_id=?", "run_id=?"],
            SMALL_WINDOW_MAX_VM_STEPS,
        )
        .expect("short run tail_bytes query must use bounded indexed search");
    }
}
