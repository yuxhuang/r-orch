//! Bounded scan cost on fresh SQLite databases with sparse expiry.

use std::time::Instant;

use orch_core::store::expiry::{RowExpiryFamily, RowExpiryStore};
use orch_infra::sqlite::test_support::ExpiryScan;

use super::*;

#[tokio::test]
#[ignore = "bounded timing sample; run explicitly on Linux"]
async fn measure_sparse_sqlite_expiry_pages() {
    const PAGE: usize = 100;
    for count in [300_usize, 3_000, 12_000] {
        for (family, physical, body_bytes) in [
            (FAMILIES[0], RowExpiryFamily::Context, 1_024),
            (FAMILIES[1], RowExpiryFamily::Message, 2_048),
        ] {
            let root = tempfile::tempdir().expect("a fresh scan project");
            let (_data, storage) = open(root.path());
            let sparse = [count / 2 + 1, count - 1];
            for start in (0..count).step_by(200) {
                let entities = (start..(start + 200).min(count))
                    .map(|n| {
                        let expiry = if sparse.contains(&n) { EXPIRED } else { LIVE };
                        let mut entity = family.row(&format!("r{n:05}"), expiry);
                        let bytes = if n.is_multiple_of(100) {
                            16_384
                        } else {
                            body_bytes
                        };
                        let payload = "x".repeat(bytes);
                        match &mut entity {
                            Entity::Context(context) => context.value = payload,
                            Entity::Message(message) => message.body = payload,
                            other => panic!("unexpected row family {:?}", other.kind()),
                        }
                        entity
                    })
                    .collect();
                seed(&storage, PROJECT, entities).await;
            }
            seed(&storage, OTHER, vec![family.row("r00000", EXPIRED)]).await;

            let scans = Arc::new(Mutex::new(Vec::<ExpiryScan>::new()));
            let observed = scans.clone();
            storage.observe_expiry_pages(move |scan| {
                observed.lock().expect("scan observations").push(scan);
            });

            let mut cursor = None;
            let mut timings = Vec::new();
            let mut expired = Vec::new();
            let pass_count = count / PAGE + 1;
            for page_index in 0..pass_count {
                let start = Instant::now();
                let page = storage
                    .read_expiry_page(owner(PROJECT), physical, cursor.as_ref(), PAGE)
                    .await
                    .expect("a bounded SQLite read");
                timings.push(start.elapsed());
                let full = page_index + 1 < pass_count;
                assert_eq!(page.rows.len(), if full { PAGE } else { 0 });
                assert_eq!(page.next.is_some(), full);
                for record in page.rows {
                    let expiry = match &record.entity {
                        Entity::Context(context) => context.expires_at.as_deref(),
                        Entity::Message(message) => message.expires_at.as_deref(),
                        other => panic!("unexpected row family {:?}", other.kind()),
                    };
                    if expiry == Some(EXPIRED) {
                        expired.push(record.entity.id().to_owned());
                    }
                }
                cursor = page.next;
            }
            assert_eq!(expired, sparse.map(|n| format!("r{n:05}")));
            let observed = scans.lock().expect("scan observations").clone();
            assert_eq!(observed.len(), pass_count);
            for (index, scan) in observed.iter().enumerate() {
                assert_eq!(scan.project, PROJECT);
                assert_eq!(scan.family, physical);
                assert_eq!(scan.resumed, index != 0);
                assert!(!scan.failed);
                let expected = if index + 1 < pass_count { PAGE } else { 0 };
                assert_eq!(scan.locators, expected);
                assert_eq!(scan.hydrations, expected);
            }
            let total = timings.iter().sum::<Duration>();
            timings.sort();
            let p95 = timings[(95 * pass_count).div_ceil(100) - 1];
            let max = timings.last().expect("at least one page");
            println!(
                "{physical:?} rows={count} pages={pass_count} locators={count} hydrations={count} \
                 total={total:?} p95={p95:?} max={max:?}"
            );
            storage.close().await.expect("close the scan database");
        }
    }
}
