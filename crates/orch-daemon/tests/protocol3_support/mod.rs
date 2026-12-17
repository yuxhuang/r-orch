//! Shared by the inactive protocol-3 tests (plan T17): the port's reference storage,
//! principals, a storage that counts how often it is touched, and frames.
#![allow(dead_code, reason = "each test binary uses some of these")]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use orch_core::store::fake::FakeStorage;
use orch_core::store::{
    Caller, CommitEvidence, Entity, EntityKind, Lane, Principal, ReadSnapshot,
    Result as StoreResult, Storage, StorageExt, WriteWork,
};
use orch_core::test_support::make_task;
use orch_domain::Task;
use orch_proto::error::ErrorBody;
use orch_proto::v3::request::RequestFrame3;

pub const KEY: &str = "0123456789abcdefABCDEF_-";
pub const OTHER_KEY: &str = "ZZZZ-other-key-0123456789";
pub const T0: i64 = 1_800_000_000_000;

pub fn owner(identity: &str, project: &str) -> Caller {
    Caller {
        principal: Principal::Owner {
            identity: identity.into(),
        },
        project: project.into(),
    }
}

pub fn task_principal(identity: &str, project: &str, run: &str, epoch: u64) -> Caller {
    Caller {
        principal: Principal::Task {
            identity: identity.into(),
            task: "tsk_1".into(),
            run: run.into(),
            lineage: "lin".into(),
            epoch,
        },
        project: project.into(),
    }
}

pub fn frame(req: &str) -> RequestFrame3 {
    RequestFrame3::parse(&format!(r#"{{"id":7,"req":{req}}}"#)).expect("a valid frame")
}

pub fn keyed(key: &str, req: &str) -> RequestFrame3 {
    RequestFrame3::parse(&format!(r#"{{"id":7,"key":"{key}","req":{req}}}"#))
        .expect("a valid frame")
}

pub fn assign(id: &str, agent: &str) -> String {
    format!(r#"{{"op":"task.assign","args":{{"id":"{id}","agent_id":"{agent}"}}}}"#)
}

pub fn task(id: &str) -> Task {
    Task {
        id: id.into(),
        ..make_task()
    }
}

pub async fn create_task(storage: &(impl Storage + ?Sized), caller: &Caller, id: &str) {
    let entity = Entity::Task(Box::new(task(id)));
    storage
        .transaction(caller.clone(), Lane::Entities, move |unit| {
            unit.create(entity).map(|_| ())
        })
        .await
        .expect("create");
}

pub async fn task_ids(storage: &(impl Storage + ?Sized), caller: &Caller) -> Vec<String> {
    let snapshot = storage.read(caller.clone()).await.expect("read");
    let page = snapshot
        .list(
            &orch_core::store::Filter::Tasks {
                status: None,
                goal: None,
            },
            &orch_core::store::PageRequest {
                limit: 1000,
                sort: orch_core::store::Sort::Id,
                ..Default::default()
            },
        )
        .await
        .expect("list");
    page.items
        .iter()
        .map(|r| r.entity.id().to_owned())
        .collect()
}

pub async fn revision_of(
    storage: &(impl Storage + ?Sized),
    caller: &Caller,
    id: &str,
) -> Option<u64> {
    let snapshot = storage.read(caller.clone()).await.expect("read");
    snapshot
        .get(EntityKind::Task, id)
        .await
        .expect("get")
        .map(|r| r.revision.get())
}

pub fn allow(_: &Caller) -> Result<(), ErrorBody> {
    Ok(())
}

/// A storage that says how often it was entered.
pub struct Counting {
    pub inner: FakeStorage,
    pub reads: AtomicUsize,
    pub writes: AtomicUsize,
}

impl Counting {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: FakeStorage::default(),
            reads: AtomicUsize::new(0),
            writes: AtomicUsize::new(0),
        })
    }

    pub fn touches(&self) -> usize {
        self.reads.load(Ordering::SeqCst) + self.writes.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Storage for Counting {
    async fn read(&self, caller: Caller) -> StoreResult<Box<dyn ReadSnapshot>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.inner.read(caller).await
    }
    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> StoreResult<()> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.inner.write(caller, lane, work).await
    }
    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> StoreResult<()> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}
