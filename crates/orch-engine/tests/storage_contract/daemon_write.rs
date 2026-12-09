//! The daemon entry's known outcomes, through the same public port on each adapter.
use crate::v2::Backend;
use async_trait::async_trait;
use orch_core::store::*;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

fn caller() -> Caller {
    Caller {
        project: "daemon-project".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}
fn entity(id: &str) -> Entity {
    Entity::Config(ConfigEntry {
        key: id.into(),
        value: "value".into(),
    })
}
#[derive(Default)]
struct Evidence(AtomicUsize);
#[async_trait]
impl CommitEvidence for Evidence {
    async fn committed(&self, _: &dyn ReadSnapshot) -> Result<bool> {
        self.0.fetch_add(1, Ordering::SeqCst);
        panic!("known outcome must not ask evidence")
    }
}
async fn row(b: &Backend, caller: Caller) -> Option<Record> {
    b.storage
        .read(caller)
        .await
        .unwrap()
        .get(EntityKind::Config, "one")
        .await
        .unwrap()
}

pub async fn daemon_write_commits_one_unit_and_runs_its_callback_once(b: Backend) {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    b.storage
        .write_daemon_owned(
            caller(),
            Lane::Entities,
            Box::new(move |unit| {
                count.fetch_add(1, Ordering::SeqCst);
                unit.create(entity("one"))?;
                unit.create(entity("two"))?;
                Ok(())
            }),
            Arc::new(Evidence::default()),
        )
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(row(&b, caller()).await.unwrap().revision, Revision::ONE);
    assert!(
        b.storage
            .read(caller())
            .await
            .unwrap()
            .get(EntityKind::Config, "two")
            .await
            .unwrap()
            .is_some()
    );
}
pub async fn daemon_write_error_rolls_back_and_is_returned(b: Backend) {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let error = b
        .storage
        .write_daemon_owned(
            caller(),
            Lane::Entities,
            Box::new(move |unit| {
                count.fetch_add(1, Ordering::SeqCst);
                unit.create(entity("one"))?;
                Err(StoreError::InvalidFinish("synthetic refusal".into()))
            }),
            Arc::new(Evidence::default()),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::InvalidFinish(s) if s == "synthetic refusal"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(row(&b, caller()).await.is_none());
}
pub async fn daemon_write_matches_write_for_the_same_work(b: Backend, fresh: Backend) {
    fn work() -> WriteWork {
        Box::new(|unit| {
            unit.create(entity("one"))?;
            unit.create(entity("two"))?;
            Ok(())
        })
    }
    b.storage
        .write(caller(), Lane::Entities, work())
        .await
        .unwrap();
    fresh
        .storage
        .write_daemon_owned(
            caller(),
            Lane::Entities,
            work(),
            Arc::new(Evidence::default()),
        )
        .await
        .unwrap();
    for id in ["one", "two"] {
        assert_eq!(
            b.storage
                .read(caller())
                .await
                .unwrap()
                .get(EntityKind::Config, id)
                .await
                .unwrap(),
            fresh
                .storage
                .read(caller())
                .await
                .unwrap()
                .get(EntityKind::Config, id)
                .await
                .unwrap()
        );
    }
}
pub async fn daemon_write_keeps_its_caller_and_writes_its_project_only(b: Backend) {
    let scoped = Caller {
        principal: Principal::Task {
            identity: "worker".into(),
            task: "t".into(),
            run: "r".into(),
            lineage: "lineage".into(),
            epoch: 7,
        },
        ..caller()
    };
    let expected = scoped.clone();
    b.storage
        .write_daemon_owned(
            scoped.clone(),
            Lane::Entities,
            Box::new(move |unit| {
                assert_eq!(unit.caller(), &expected);
                unit.create(entity("one")).map(|_| ())
            }),
            Arc::new(Evidence::default()),
        )
        .await
        .unwrap();
    assert!(row(&b, scoped.clone()).await.is_some());
    assert!(
        row(
            &b,
            Caller {
                project: "other".into(),
                ..scoped
            }
        )
        .await
        .is_none()
    );
}
pub async fn daemon_write_never_asks_evidence_for_a_known_outcome(b: Backend) {
    let evidence = Arc::new(Evidence::default());
    let calls = Arc::new(AtomicUsize::new(0));
    for fail in [false, true] {
        let count = calls.clone();
        let result = b
            .storage
            .write_daemon_owned(
                caller(),
                Lane::Entities,
                Box::new(move |unit| {
                    count.fetch_add(1, Ordering::SeqCst);
                    unit.create(entity(if fail { "failed" } else { "one" }))?;
                    if fail {
                        Err(StoreError::InvalidFinish("refusal".into()))
                    } else {
                        Ok(())
                    }
                }),
                evidence.clone(),
            )
            .await;
        assert_eq!(result.is_err(), fail);
    }
    assert_eq!(evidence.0.load(Ordering::SeqCst), 0);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(row(&b, caller()).await.is_some());
    assert!(
        b.storage
            .read(caller())
            .await
            .unwrap()
            .get(EntityKind::Config, "failed")
            .await
            .unwrap()
            .is_none()
    );
}
struct Forward {
    inner: Arc<dyn Storage>,
    expected: Arc<dyn CommitEvidence>,
    calls: Arc<AtomicUsize>,
}
#[async_trait]
impl Storage for Forward {
    async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }
    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> Result<()> {
        self.inner.write(caller, lane, work).await
    }
    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        assert!(Arc::ptr_eq(&self.expected, &evidence));
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}
pub async fn daemon_write_wrapper_forwards_the_evidence(b: Backend) {
    let evidence: Arc<dyn CommitEvidence> = Arc::new(Evidence::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let inner = Arc::new(Forward {
        inner: b.storage.clone(),
        expected: evidence.clone(),
        calls: calls.clone(),
    });
    let wrapper = Forward {
        inner,
        expected: evidence.clone(),
        calls: calls.clone(),
    };
    wrapper
        .write_daemon_owned(
            caller(),
            Lane::Entities,
            Box::new(|unit| unit.create(entity("one")).map(|_| ())),
            evidence,
        )
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(row(&b, caller()).await.is_some());
}
macro_rules! daemon_write_suite {
    ($module:ident, $factory:path) => {
        mod $module {
            macro_rules! case {
                ($name:ident) => {
                    #[tokio::test]
                    async fn $name() {
                        crate::daemon_write::$name($factory()).await;
                    }
                };
            }
            case!(daemon_write_commits_one_unit_and_runs_its_callback_once);
            case!(daemon_write_error_rolls_back_and_is_returned);
            case!(daemon_write_keeps_its_caller_and_writes_its_project_only);
            case!(daemon_write_never_asks_evidence_for_a_known_outcome);
            case!(daemon_write_wrapper_forwards_the_evidence);
            #[tokio::test]
            async fn daemon_write_matches_write_for_the_same_work() {
                crate::daemon_write::daemon_write_matches_write_for_the_same_work(
                    $factory(),
                    $factory(),
                )
                .await;
            }
        }
    };
}
pub(crate) use daemon_write_suite;
