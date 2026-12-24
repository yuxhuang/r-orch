//! R47 and O8 at the inactive maintenance boundary.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use orch_core::store::request_keys::{KeyCheck, RequestScope};
use orch_core::store::{
    Caller, CommitEvidence, Lane, Principal, ReadSnapshot, Result, Storage, StorageExt, StoreError,
    WriteWork,
};
use orch_core::test_support::assert_hermetic;
use orch_engine::maintenance::request_keys::{PERIOD_MS, expire};
use orch_engine::maintenance::timer::{Job, TimerDecision, decide, next_due_at};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_infra::storage::v2::FileStorage;

const CREATED: i64 = 1_000;
const DUE: i64 = CREATED + 3_600_000;
const OP: &str = "task.update";
const DIGEST: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

fn owner(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "test-owner".into(),
        },
    }
}

fn key(number: usize) -> String {
    format!("test-{number:011}")
}

async fn seed(storage: &dyn Storage, caller: Caller, count: usize) -> Result<()> {
    storage
        .transaction(caller, Lane::Entities, move |unit| {
            for number in 0..count {
                let scope = RequestScope::of(unit.caller(), &key(number))?;
                unit.store_request_key(&scope, OP, DIGEST, "stored", CREATED)?;
            }
            let later = RequestScope::of(unit.caller(), &key(count))?;
            unit.store_request_key(&later, OP, DIGEST, "stored", CREATED + 1)
        })
        .await
}

async fn check_key(
    storage: &dyn Storage,
    caller: Caller,
    number: usize,
    now: i64,
) -> Result<KeyCheck> {
    storage
        .transaction(caller, Lane::Entities, move |unit| {
            let scope = RequestScope::of(unit.caller(), &key(number))?;
            unit.check_request_key(&scope, OP, DIGEST, now)
        })
        .await
}

/// Numbers in `0..=last` still stored, each replaying its result. The lookup
/// predates every expiry, so a missing key was deleted rather than aged out.
async fn present_keys(storage: &dyn Storage, caller: Caller, last: usize) -> Result<Vec<usize>> {
    let mut present = Vec::new();
    for number in 0..=last {
        match check_key(storage, caller.clone(), number, DUE - 1).await? {
            KeyCheck::New => {}
            found => {
                assert_eq!(found, KeyCheck::Replay("stored".into()), "key {number}");
                present.push(number);
            }
        }
    }
    Ok(present)
}

fn open_sqlite(root: &Path) -> SqliteStorage {
    assert_hermetic(root);
    let data = DataDir::acquire(
        &root.join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap()
}

/// Refuse after the real deletion callback ran, before the backend commits it.
struct RefuseAfterWork<'a> {
    storage: &'a dyn Storage,
    caller: Caller,
}

#[async_trait]
impl Storage for RefuseAfterWork<'_> {
    async fn read(&self, _: Caller) -> Result<Box<dyn ReadSnapshot>> {
        panic!("expiry needs no read snapshot");
    }

    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> Result<()> {
        assert_eq!(caller, self.caller);
        assert_eq!(lane, Lane::Maintenance);
        self.storage
            .write(
                caller,
                lane,
                Box::new(move |unit| {
                    work(unit)?;
                    Err(StoreError::Unrepresentable)
                }),
            )
            .await
    }

    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        panic!("expiry uses a maintenance write");
    }
}

async fn prove_expiry(storage: &dyn Storage) -> Result<()> {
    let project = owner("test-project");
    let foreign = owner("test-foreign");
    seed(storage, project.clone(), 1_001).await?;
    seed(storage, foreign.clone(), 1).await?;

    assert_eq!(expire(storage, project.clone(), DUE - 1).await?, 0);
    let refusing = RefuseAfterWork {
        storage,
        caller: project.clone(),
    };
    assert!(matches!(
        expire(&refusing, project.clone(), DUE).await,
        Err(StoreError::Unrepresentable)
    ));
    assert_eq!(expire(storage, project.clone(), DUE).await?, 1_000);
    // A pre-expiry lookup distinguishes physical deletion from age-based
    // invisibility. At the boundary both rows would already look expired.
    assert_eq!(
        check_key(storage, project.clone(), 0, DUE - 1).await?,
        KeyCheck::New
    );
    assert_eq!(
        check_key(storage, project.clone(), 1_000, DUE - 1).await?,
        KeyCheck::Replay("stored".into())
    );
    assert_eq!(expire(storage, project.clone(), DUE).await?, 1);
    assert_eq!(expire(storage, project.clone(), DUE).await?, 0);
    assert_eq!(
        check_key(storage, project.clone(), 1_001, DUE).await?,
        KeyCheck::Replay("stored".into())
    );
    assert_eq!(
        check_key(storage, foreign.clone(), 0, DUE - 1).await?,
        KeyCheck::Replay("stored".into())
    );
    assert_eq!(expire(storage, project, DUE + 1).await?, 1);
    assert_eq!(expire(storage, foreign, DUE).await?, 1);
    Ok(())
}

#[tokio::test]
async fn file_expiry_is_bounded_atomic_and_project_local() {
    let root = tempfile::tempdir().unwrap();
    assert_hermetic(root.path());
    prove_expiry(&FileStorage::new(root.path())).await.unwrap();
}

#[tokio::test]
async fn sqlite_expiry_is_bounded_atomic_and_project_local() {
    let root = tempfile::tempdir().unwrap();
    prove_expiry(&open_sqlite(root.path())).await.unwrap();
}

/// The first batch and the rest run on separate opens of one data directory.
#[tokio::test]
async fn sqlite_expiry_resumes_after_a_restart_between_batches() {
    let root = tempfile::tempdir().unwrap();
    let project = owner("test-project");
    let foreign = owner("test-foreign");

    let storage = open_sqlite(root.path());
    seed(&storage, project.clone(), 1_001).await.unwrap();
    seed(&storage, foreign.clone(), 1).await.unwrap();
    assert_eq!(expire(&storage, project.clone(), DUE).await.unwrap(), 1_000);
    storage.close().await.unwrap();
    drop(storage);

    let storage = open_sqlite(root.path());
    // Key 1,000 is due but outside the first batch. Key 1,001 is not yet due.
    assert_eq!(
        present_keys(&storage, project.clone(), 1_001)
            .await
            .unwrap(),
        [1_000, 1_001]
    );
    assert_eq!(expire(&storage, project.clone(), DUE).await.unwrap(), 1);
    assert_eq!(expire(&storage, project.clone(), DUE).await.unwrap(), 0);
    assert_eq!(
        present_keys(&storage, project.clone(), 1_001)
            .await
            .unwrap(),
        [1_001]
    );
    assert_eq!(
        present_keys(&storage, foreign.clone(), 1).await.unwrap(),
        [0, 1]
    );
    // Exact counts: the later key and the foreign project's due key are stored.
    assert_eq!(expire(&storage, project, DUE + 1).await.unwrap(), 1);
    assert_eq!(expire(&storage, foreign, DUE).await.unwrap(), 1);
}

#[test]
fn request_key_expiry_uses_the_five_minute_timer_period() {
    let job = Job::ExpireRequestKeys;
    let next = next_due_at(DUE, PERIOD_MS).unwrap();
    assert_eq!(next, DUE + 300_000);
    let deadlines = BTreeMap::from([(job, next)]);
    assert_eq!(decide(&deadlines, next - 1), TimerDecision::WaitUntil(next));
    assert_eq!(
        decide(&deadlines, next),
        TimerDecision::Due { job, due_at: next }
    );
}
