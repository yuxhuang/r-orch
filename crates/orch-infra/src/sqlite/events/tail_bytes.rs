//! Inactive persisted tail with admission by serialized event bytes.

use super::{
    BLOB_TAG, EventsError, Result, blob_reference, blob_size, bound, decode_payload, invalid,
    unsigned,
};
use crate::blob::{BlobHash, DiskBlobStore, MAX_BLOB_BYTES};
use orch_core::store::blob::BlobStore;
use orch_core::store::events::SequencedEvent;
use orch_core::store::retries::stream::RetryStreamError;
use rusqlite::{Transaction, params};
use tokio_util::sync::CancellationToken;

// Two quoted strings, a comma and two brackets around the tag and hex hash.
pub(super) const REFERENCE_BYTES: usize = BLOB_TAG.len() + 64 + 7;

/// Read the last 0..=1,000 retained rows oldest first. Charge each row's
/// serialized event JSON, including its full registered blob extent when
/// externalized. Zero bytes admits an empty selection. An over-budget selection
/// is refused in full. The transaction fixes both the selection and its sizes.
pub(in crate::sqlite) fn read(
    tx: &Transaction<'_>,
    project: &str,
    run: &str,
    count: usize,
    byte_budget: u64,
    disk: Option<&DiskBlobStore>,
) -> Result<Vec<SequencedEvent>> {
    if count == 0 {
        return Ok(Vec::new());
    }
    let limit = bound(count)?;

    // octet_length on a direct column can read its size from SQLite's record
    // header. Inspect text only at the canonical tag width, and project only
    // tags. Legacy objects can be larger than today's inline threshold.
    let mut sizes = tx.prepare_cached(
        "SELECT octet_length(payload),
                CASE WHEN octet_length(payload) = ?4 THEN
                  CASE WHEN substr(ltrim(payload, char(9,10,13,32)),1,1) = '[' THEN payload END
                END
         FROM run_events
         WHERE project_id = ?1 AND run_id = ?2 ORDER BY seq DESC LIMIT ?3",
    )?;
    let mut rows = sizes.query(params![project, run, limit, REFERENCE_BYTES as i64])?;
    let mut remaining = byte_budget;
    let mut blobs = Vec::new();
    while let Some(row) = rows.next()? {
        let marker: Option<&str> = row
            .get_ref(1)?
            .as_str_or_null()
            .map_err(rusqlite::Error::from)?;
        let blob = marker
            .map(|marker| {
                let value = serde_json::from_str(marker)
                    .map_err(|_| EventsError::Corrupt("invalid event blob reference".into()))?;
                let hash = blob_reference(&value)?;
                let size = blob_size(tx, project, &hash)?;
                if size > MAX_BLOB_BYTES {
                    return Err(EventsError::Corrupt(
                        "event blob metadata is invalid".into(),
                    ));
                }
                Ok((hash, size))
            })
            .transpose()?;
        let size = match &blob {
            Some((_, size)) => *size,
            None => unsigned(row.get(0)?, "event payload size")?,
        };
        remaining = remaining
            .checked_sub(size)
            .ok_or_else(|| invalid("event tail exceeds its payload byte budget"))?;
        blobs.push(blob);
    }

    let mut select = tx.prepare_cached(
        "SELECT seq, type, payload FROM run_events
         WHERE project_id = ?1 AND run_id = ?2 ORDER BY seq DESC LIMIT ?3",
    )?;
    let mut rows = select.query(params![project, run, limit])?;
    let mut tail = Vec::with_capacity(blobs.len());
    for blob in blobs {
        let row = rows
            .next()?
            .ok_or_else(|| EventsError::Corrupt("event tail changed within its snapshot".into()))?;
        let seq = unsigned(row.get(0)?, "event sequence")?;
        let kind = row.get_ref(1)?.as_str().map_err(rusqlite::Error::from)?;
        let event = match blob {
            Some((hash, size)) => {
                let disk = disk.ok_or_else(|| {
                    EventsError::Corrupt("event reference requires the blob store".into())
                })?;
                let bytes = load_blob(disk, &hash, size)?;
                let payload = std::str::from_utf8(&bytes)
                    .map_err(|_| EventsError::Corrupt("event blob is not UTF-8".into()))?;
                decode_payload(seq, kind, payload)?
            }
            None => {
                let payload = row.get_ref(2)?.as_str().map_err(rusqlite::Error::from)?;
                // Only the writer's fixed-width tag was admitted as a reference.
                // An unrecognized array must never open a blob on this path.
                if !payload
                    .trim_start_matches([' ', '\t', '\r', '\n'])
                    .starts_with('{')
                {
                    return Err(EventsError::Corrupt("invalid inline event payload".into()));
                }
                decode_payload(seq, kind, payload)?
            }
        };
        tail.push(event);
    }
    tail.reverse();
    Ok(tail)
}

fn load_blob(disk: &DiskBlobStore, hash: &BlobHash, size: u64) -> Result<Vec<u8>> {
    fn stream_error(error: RetryStreamError) -> EventsError {
        match error {
            RetryStreamError::Store(error) => error.into(),
            _ => {
                EventsError::Corrupt("event blob could not be read at its registered extent".into())
            }
        }
    }

    if disk.stream_len(hash).map_err(stream_error)? != size {
        return Err(EventsError::Corrupt(
            "event blob size disagrees with metadata".into(),
        ));
    }
    let mut window = [0; 8192];
    let mut bytes = Vec::with_capacity(size as usize);
    disk.read_windowed(hash, &mut window, &CancellationToken::new(), &mut |part| {
        if bytes.len() as u64 + part.len() as u64 > size {
            return Err(RetryStreamError::Corrupt);
        }
        bytes.extend_from_slice(part);
        Ok(())
    })
    .map_err(stream_error)?;
    if bytes.len() as u64 != size {
        return Err(EventsError::Corrupt(
            "event blob size disagrees with metadata".into(),
        ));
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blob::INLINE_TEXT_MAX_BYTES;
    use crate::data_dir::{DataDir, Holder, LockKind};
    use crate::sqlite::{ConnectionRole, Synchronous, migrations::migrate, open_connection};
    use orch_core::store::StoreError;
    use orch_domain::{RunEvent, RunEventType};

    fn data(temp: &tempfile::TempDir) -> DataDir {
        let data = DataDir::acquire(
            &temp.path().join("store"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .unwrap();
        let mut writer =
            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        migrate(&data, &mut writer).unwrap();
        drop(writer);
        data
    }

    fn payload(text: &str) -> String {
        serde_json::to_string(&RunEvent {
            timestamp: "2026-01-01T00:00:00Z".into(),
            event_type: RunEventType::AgentOutput,
            data: serde_json::json!({"text": text}),
        })
        .unwrap()
    }

    fn insert(tx: &Transaction<'_>, project: &str, run: &str, seq: i64, stored: &str) {
        tx.execute(
            "INSERT INTO run_events(project_id,run_id,seq,at,type,payload)
             VALUES (?1,?2,?3,0,?4,?5)",
            params![
                project,
                run,
                seq,
                RunEventType::AgentOutput.as_str(),
                stored
            ],
        )
        .unwrap();
    }

    fn budget_refused(result: Result<Vec<SequencedEvent>>) {
        assert!(matches!(
            result,
            Err(EventsError::Store(StoreError::InvalidEvents(reason)))
                if reason == "event tail exceeds its payload byte budget"
        ));
    }

    #[test]
    fn mixed_tail_is_atomic_and_charges_utf8_and_repeated_blobs() {
        let temp = tempfile::tempdir().unwrap();
        let data = data(&temp);
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut writer =
            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        let inline = payload("é");
        let large_text = "x".repeat(INLINE_TEXT_MAX_BYTES);
        let large = payload(&large_text);
        let tx = writer.transaction().unwrap();
        let marker = super::super::stored_payload(&tx, "p", &large, 0, Some(&disk)).unwrap();
        assert_eq!(marker.len(), REFERENCE_BYTES);
        insert(&tx, "p", "run", 1, &marker);
        insert(&tx, "p", "run", 2, &inline);
        insert(&tx, "p", "run", 4, &marker);
        // Another project has the same run ID and another run the same project.
        insert(&tx, "other", "run", 5, &large);
        insert(&tx, "p", "other", 5, &large);
        tx.commit().unwrap();

        let tx = writer.transaction().unwrap();
        let exact = (inline.len() + large.len()) as u64;
        disk.fail_next_stream_read();
        // The newest row fits on its own. The older inline row tips the sum.
        budget_refused(read(&tx, "p", "run", 2, exact - 1, Some(&disk)));
        // The refusal above left the injected read failure untouched.
        assert!(matches!(
            read(&tx, "p", "run", 2, exact, Some(&disk)),
            Err(EventsError::Store(StoreError::Backend(_)))
        ));
        let tail = read(&tx, "p", "run", 2, exact, Some(&disk)).unwrap();
        assert_eq!(tail.iter().map(|row| row.seq).collect::<Vec<_>>(), [2, 4]);
        assert_eq!(tail[0].event.data["text"], "é");
        assert_eq!(tail[1].event.data["text"], large_text);
        budget_refused(read(&tx, "p", "run", 3, exact, Some(&disk)));
        assert_eq!(
            read(&tx, "p", "run", 3, exact + large.len() as u64, Some(&disk))
                .unwrap()
                .len(),
            3
        );
    }

    #[test]
    fn zero_and_count_bounds_and_oversized_legacy_inline() {
        let temp = tempfile::tempdir().unwrap();
        let data = data(&temp);
        let mut writer =
            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        let tx = writer.transaction().unwrap();
        let legacy = payload(&"é".repeat(INLINE_TEXT_MAX_BYTES));
        insert(&tx, "p", "run", 1, &legacy);
        insert(&tx, "p", "broken", 1, &"x".repeat(INLINE_TEXT_MAX_BYTES));
        assert!(read(&tx, "p", "run", 0, 0, None).unwrap().is_empty());
        assert!(read(&tx, "p", "missing", 1, 0, None).unwrap().is_empty());
        budget_refused(read(&tx, "p", "run", 1, 0, None));
        budget_refused(read(&tx, "p", "run", 1, legacy.len() as u64 - 1, None));
        budget_refused(read(&tx, "p", "broken", 1, 1, None));
        assert!(matches!(
            read(&tx, "p", "broken", 1, INLINE_TEXT_MAX_BYTES as u64, None),
            Err(EventsError::Corrupt(_))
        ));
        assert_eq!(
            read(&tx, "p", "run", 1_000, legacy.len() as u64, None).unwrap()[0].seq,
            1
        );
        assert!(matches!(
            read(&tx, "p", "missing", 1_001, 0, None),
            Err(EventsError::Store(StoreError::InvalidEvents(_)))
        ));
    }

    #[test]
    fn blob_size_disagreement_is_refused_before_streaming() {
        let temp = tempfile::tempdir().unwrap();
        let data = data(&temp);
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut writer =
            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        let tx = writer.transaction().unwrap();
        let large = payload(&"x".repeat(INLINE_TEXT_MAX_BYTES));
        let marker = super::super::stored_payload(&tx, "p", &large, 0, Some(&disk)).unwrap();
        insert(&tx, "p", "run", 1, &marker);
        insert(&tx, "other", "run", 1, &marker);
        assert!(matches!(
            read(&tx, "other", "run", 1, large.len() as u64, Some(&disk)),
            Err(EventsError::Corrupt(reason)) if reason == "event blob metadata is missing"
        ));

        tx.execute("UPDATE blobs SET size=size-1 WHERE project_id='p'", [])
            .unwrap();
        disk.fail_next_stream_read();
        assert!(matches!(
            read(&tx, "p", "run", 1, large.len() as u64 - 1, Some(&disk)),
            Err(EventsError::Corrupt(reason)) if reason == "event blob size disagrees with metadata"
        ));
        tx.execute("UPDATE blobs SET size=size+1 WHERE project_id='p'", [])
            .unwrap();
        assert!(matches!(
            read(&tx, "p", "run", 1, large.len() as u64, Some(&disk)),
            Err(EventsError::Store(StoreError::Backend(_)))
        ));
        assert_eq!(
            read(&tx, "p", "run", 1, large.len() as u64, Some(&disk))
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn pinned_snapshot_keeps_selection_and_blob_metadata() {
        let temp = tempfile::tempdir().unwrap();
        let data = data(&temp);
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut writer =
            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        let large = payload(&"x".repeat(INLINE_TEXT_MAX_BYTES));
        let tx = writer.transaction().unwrap();
        let marker = super::super::stored_payload(&tx, "p", &large, 0, Some(&disk)).unwrap();
        insert(&tx, "p", "run", 1, &marker);
        tx.commit().unwrap();

        let mut reader =
            open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        let snapshot = reader.transaction().unwrap();
        let _: i64 = snapshot
            .query_row("SELECT count(*) FROM run_events", [], |row| row.get(0))
            .unwrap();

        let tx = writer.transaction().unwrap();
        let small = payload("new");
        insert(&tx, "p", "run", 2, &small);
        tx.execute("UPDATE blobs SET size=size-1 WHERE project_id='p'", [])
            .unwrap();
        tx.commit().unwrap();

        let old = read(&snapshot, "p", "run", 1, large.len() as u64, Some(&disk)).unwrap();
        assert_eq!(old[0].seq, 1);
        let fresh = writer.transaction().unwrap();
        assert_eq!(
            read(&fresh, "p", "run", 1, small.len() as u64, None).unwrap()[0].seq,
            2
        );
        assert!(matches!(
            read(&fresh, "p", "run", 2, (small.len() + large.len()) as u64, Some(&disk)),
            Err(EventsError::Corrupt(reason)) if reason == "event blob size disagrees with metadata"
        ));
    }

    #[tokio::test]
    async fn writer_utf8_spill_boundary_survives_reopen_with_exact_tail_budget() {
        use crate::sqlite::{
            EventBatch, EventProducer, EventProducerOptions, MaskedEvent, SqliteStorage,
            StorageOptions,
        };
        use orch_core::store::events::AppendResult;
        use orch_core::store::leases::{ClaimOutcome, NewLease};
        use orch_core::store::{Caller, Lane, Principal, StorageExt};
        use std::sync::Arc;
        use std::time::Duration;

        let (temp, data) = crate::sqlite::test_data();
        let path = temp.path().join("data");
        let text_bytes = 65_536 - payload("").len();
        let text = "é".repeat(text_bytes / 2) + &"x".repeat(text_bytes % 2);
        let inline = payload(&text);
        let spill = payload(&(text + "x"));
        assert_eq!((inline.len(), spill.len()), (65_536, 65_537));
        assert!(spill.chars().count() < 65_536);
        let expected = [
            SequencedEvent {
                seq: 1,
                event: serde_json::from_str(&inline).unwrap(),
            },
            SequencedEvent {
                seq: 2,
                event: serde_json::from_str(&spill).unwrap(),
            },
        ];

        tokio::time::timeout(Duration::from_secs(20), async {
            let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
            let caller = Caller {
                project: "p".into(),
                principal: Principal::Owner {
                    identity: "synthetic".into(),
                },
            };
            let (lineage, epoch) = storage
                .transaction(caller.clone(), Lane::Claims, |unit| {
                    let ClaimOutcome::Granted(lease) = unit.claim_lease(
                        &NewLease {
                            task: "task".into(),
                            agent: "agent".into(),
                            run: "run".into(),
                        },
                        0,
                    )?
                    else {
                        panic!("fresh synthetic run did not receive a lease");
                    };
                    Ok((lease.lineage, lease.epoch))
                })
                .await
                .unwrap();

            let producer = EventProducer::new(storage.clone(), EventProducerOptions::default());
            let submitted = producer
                .submit(EventBatch {
                    caller,
                    run: "run".into(),
                    lineage,
                    epoch,
                    // Submission order differs from the persisted tail's sequence order.
                    events: expected
                        .iter()
                        .rev()
                        .cloned()
                        .map(MaskedEvent::mask)
                        .collect(),
                })
                .unwrap();
            assert_eq!(
                submitted.await.unwrap(),
                AppendResult {
                    stored: 2,
                    skipped: 0
                },
            );
            producer.close().await;
            storage.close().await.unwrap();
            drop(storage);
        })
        .await
        .expect("event writer did not finish");

        let reopened = DataDir::acquire(
            &path,
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .unwrap();
        let disk = DiskBlobStore::open_read_only(reopened.root()).unwrap();
        let mut reader =
            open_connection(&reopened, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        let tx = reader.transaction().unwrap();
        let stored_payload = |seq: i64| -> String {
            tx.query_row(
                "SELECT payload FROM run_events WHERE project_id='p' AND run_id='run' AND seq=?1",
                [seq],
                |row| row.get(0),
            )
            .unwrap()
        };

        assert_eq!(stored_payload(1), inline);
        blob_reference(&serde_json::from_str(&stored_payload(2)).unwrap())
            .expect("the 65,537-byte event must be stored as a blob reference");

        let ordinary = super::super::tail_with_blobs(&tx, "p", "run", 2, Some(&disk)).unwrap();
        assert_eq!(ordinary, expected);
        let exact = (inline.len() + spill.len()) as u64;
        assert_eq!(
            read(&tx, "p", "run", 2, exact, Some(&disk)).unwrap(),
            ordinary
        );
        budget_refused(read(&tx, "p", "run", 2, exact - 1, Some(&disk)));
    }
}
