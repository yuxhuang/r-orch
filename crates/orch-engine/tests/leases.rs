//! Inactive T12 consuming-call proofs. No daemon registration or activation.
#[path = "../src/orchestrator/retry_diagnostics.rs"]
mod retry_diagnostics;
#[path = "../src/orchestrator/retry_page_recovery.rs"]
mod retry_page_recovery;

use orch_core::store::{
    Caller, Lane, Principal, Storage, StorageExt,
    retries::{Retry, RetryCursor},
};
use orch_infra::{
    data_dir::{DataDir, Holder, LockKind, confined::ConfinedDir},
    sqlite::{SqliteStorage, StorageOptions},
    storage::v2::FileStorage,
};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

fn caller() -> Caller {
    Caller {
        project: "synthetic".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

#[tokio::test]
async fn bounded_file_consumer_walks_limit_1000_on_four_adapters_with_retained_limit() {
    for kind in ["memory", "backed", "file", "sqlite"] {
        let tmp = tempfile::tempdir().unwrap();
        let mut sql = None;
        let storage: Arc<dyn Storage> = match kind {
            "memory" => Arc::new(orch_core::store::fake::FakeStorage::default()),
            "backed" => {
                let root = ConfinedDir::create(&tmp.path().join("objects")).unwrap();
                let disk = orch_infra::blob::DiskBlobStore::open(&root).unwrap();
                Arc::new(orch_core::store::fake::FakeStorage::with_retry_blob_store(
                    disk,
                    orch_infra::blob::BlobHash::of,
                    orch_infra::blob::MAX_BLOB_BYTES as usize,
                ))
            }
            "file" => Arc::new(FileStorage::new(tmp.path().join("file"))),
            "sqlite" => {
                let data = Arc::new(
                    DataDir::acquire(
                        &tmp.path().join("data"),
                        &Holder {
                            kind: LockKind::Daemon,
                            pid: std::process::id(),
                            started_at: "synthetic".into(),
                            binary_version: "test".into(),
                            executable: "/synthetic/orch".into(),
                        },
                    )
                    .unwrap(),
                );
                let adapter = SqliteStorage::open(data, StorageOptions::default()).unwrap();
                sql = Some(adapter.clone());
                Arc::new(adapter)
            }
            _ => unreachable!(),
        };
        storage
            .transaction(caller(), Lane::Entities, |u| {
                for index in 0..1001 {
                    u.put_retry(&Retry {
                        task: format!("inline-{index:04}"),
                        attempt: 1,
                        due_at: (index / 3) as i64,
                        error: "x".repeat(65_536),
                    })?;
                }
                Ok(())
            })
            .await
            .unwrap();
        let directory = Arc::new(ConfinedDir::create(&tmp.path().join("scratch")).unwrap());
        let view = storage.read(caller()).await.unwrap();
        let mut cursor = None;
        let mut limit = 1000;
        let mut total = 0;
        let mut pages = 0;
        loop {
            let (page, output, effective) = retry_diagnostics::read_retry_diagnostics(
                view.as_ref(),
                directory.clone(),
                cursor.as_ref(),
                limit,
                CancellationToken::new(),
            )
            .await
            .unwrap();
            assert!(effective > 0 && effective <= limit);
            limit = effective;
            let first = total;
            let rows = page.rows;
            tokio::task::spawn_blocking(move || {
                use std::io::Read;
                let mut file = output;
                let mut text = [0; 65_536];
                for index in first..first + rows {
                    let mut header = [0; 28];
                    file.read_exact(&mut header).unwrap();
                    assert_eq!(u64::from_le_bytes(header[0..8].try_into().unwrap()), 11);
                    assert_eq!(u32::from_le_bytes(header[8..12].try_into().unwrap()), 1);
                    assert_eq!(
                        i64::from_le_bytes(header[12..20].try_into().unwrap()),
                        (index / 3) as i64
                    );
                    assert_eq!(
                        u64::from_le_bytes(header[20..28].try_into().unwrap()),
                        65_536
                    );
                    let mut name = [0; 11];
                    file.read_exact(&mut name).unwrap();
                    assert_eq!(name.as_slice(), format!("inline-{index:04}").as_bytes());
                    file.read_exact(&mut text).unwrap();
                    assert!(text.iter().all(|byte| *byte == b'x'));
                }
                assert_eq!(file.read(&mut text).unwrap(), 0);
            })
            .await
            .unwrap();
            total += page.rows;
            pages += 1;
            assert_eq!(page.bytes, page.rows as u64 * 65_536);
            assert_eq!(
                page.next,
                (total < 1001).then(|| RetryCursor {
                    due_at: ((total - 1) / 3) as i64,
                    task: format!("inline-{:04}", total - 1),
                })
            );
            cursor = page.next;
            assert!(pages <= 1001);
            if cursor.is_none() {
                break;
            }
        }
        assert_eq!(total, 1001);
        assert!(directory.list().unwrap().is_empty());
        eprintln!("{kind}: verified {total} rows, {pages} pages, retained limit {limit}");
        drop(view);
        if let Some(sql) = sql {
            sql.close().await.unwrap();
        }
    }
}
