use super::owner::*;
use super::tests::seed;
use super::*;
use crate::container::finish_spool::port::{SelectedFinish, Selection, SpoolError, TraversalStep};
use crate::container::{
    diagnostic_fixture::Fixture,
    finish_spool::{
        self,
        port::{FinishSpool, FinishTraversal},
    },
};
use orch_core::store::{CommitEvidence, ReadSnapshot, WriteWork};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
fn caller() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "daemon".into(),
        },
    }
}
pub(super) async fn spool(f: &Fixture) -> Arc<dyn FinishSpool> {
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    let data = DataDir::acquire(
        &f.root.path().join("finish-data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "synthetic".into(),
            executable: "/synthetic".into(),
        },
    )
    .unwrap();
    finish_spool::open(Arc::new(data)).await.unwrap()
}

#[tokio::test]
async fn owned_finish_bounds_summary_before_publication_and_replays_losslessly_on_three_adapters() {
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let mut r = seed(f.storage.as_ref()).await;
        let sp = spool(&f).await;
        let owner = Owner::new(f.storage.clone(), sp.clone(), caller(), r.lineage.clone());
        assert!(!owner.report().await.claims_allowed());
        assert!(owner.recover().await.unwrap().claims_allowed());
        r.result = Some("é".repeat(33000));
        assert_eq!(
            owner.submit(r.clone()).await,
            Ok(owner::Disposition::Committed)
        );
        let view = f.storage.read(caller()).await.unwrap();
        assert_eq!(
            view.read_run_result("run")
                .await
                .unwrap()
                .unwrap()
                .summary
                .len(),
            65536
        );
        assert_eq!(
            view.read_run_usage("run").await.unwrap(),
            Some(r.usage.clone())
        );
        assert!(
            matches!(view.get(EntityKind::Run,"run").await.unwrap().unwrap().entity,
            Entity::Run(run) if run.error == r.outcome.error && run.tokens == r.outcome.tokens)
        );
        assert_eq!(
            sp.traverse(&FinishTraversal::default())
                .await
                .unwrap()
                .pending,
            0
        );
        assert!(owner.report().await.claims_allowed());
        owner.shutdown().await.unwrap();
        drop(view);
        if let Some(s) = &f.sqlite {
            s.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn recovery_applies_spooled_finish_before_the_shared_r41_judgement() {
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let r = seed(f.storage.as_ref()).await;
        let sp = spool(&f).await;
        sp.persist(r.clone()).await.unwrap();
        let owner = Owner::new(f.storage.clone(), sp.clone(), caller(), r.lineage.clone());
        owner.recover().await.unwrap();
        // The first pass retires a file; the second proves stable exhaustion.
        assert!(owner.recover().await.unwrap().claims_allowed());
        close_ended(f.storage.as_ref(), caller(), r).await.unwrap();
        let view = f.storage.read(caller()).await.unwrap();
        assert!(
            matches!(view.get(EntityKind::Run,"run").await.unwrap().unwrap().entity,
            Entity::Run(run) if run.status == RunStatus::Failed)
        );
        assert_eq!(view.read_retry("task").await.unwrap().unwrap().attempt, 2);
        assert_eq!(view.read_totals().await.unwrap().runs, 1);
        owner.shutdown().await.unwrap();
        drop(view);
        if let Some(s) = &f.sqlite {
            s.close().await.unwrap();
        }
    }
}

struct Scripted {
    inner: Arc<dyn Storage>,
    calls: AtomicUsize,
    mode: usize,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}
impl Scripted {
    fn new(inner: Arc<dyn Storage>, mode: usize) -> Arc<Self> {
        Arc::new(Self {
            inner,
            mode,
            calls: AtomicUsize::new(0),
            entered: Default::default(),
            release: Default::default(),
        })
    }
}
#[async_trait::async_trait]
impl Storage for Scripted {
    async fn read(&self, c: Caller) -> Result<Box<dyn ReadSnapshot>> {
        self.inner.read(c).await
    }
    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> Result<()> {
        panic!("C9 ordinary write")
    }
    async fn write_daemon_owned(
        &self,
        c: Caller,
        l: Lane,
        w: WriteWork,
        e: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        assert_eq!(c, caller());
        assert!(matches!(l, Lane::Entities | Lane::Events));
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        if self.mode == 9 && l == Lane::Events {
            return Err(StoreError::Backend(orch_core::Error::other(
                "failed collector",
            )));
        }
        if self.mode == 9 && n == 1 {
            return Err(StoreError::InvalidFinish("synthetic permanent".into()));
        }
        if n == 0 {
            match self.mode {
                1 => {
                    return Err(StoreError::Backend(orch_core::Error::other(
                        "opaque noncommit",
                    )));
                }
                2 => return Err(StoreError::InvalidFinish("synthetic permanent".into())),
                5 => return Err(StoreError::InvalidIntent("synthetic permanent".into())),
                6 => return Err(StoreError::Unrepresentable),
                7 => return Err(StoreError::CounterExhausted),
                4 => {
                    return Err(StoreError::Backend(orch_core::Error::other(
                        "synthetic failed collector",
                    )));
                }
                3 => {
                    self.entered.notify_one();
                    self.release.notified().await;
                }
                _ => {}
            }
        }
        self.inner
            .write_daemon_owned(c.clone(), l, w, e.clone())
            .await?;
        // The wrapper asks the actual consumer's final same-caller evidence.
        assert!(e.committed(self.inner.read(c).await?.as_ref()).await?);
        Ok(())
    }
}
#[tokio::test]
async fn c3_paced_noncommit_retains_file_and_claim_hold_then_commits_once() {
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let r = seed(f.storage.as_ref()).await;
        let sp = spool(&f).await;
        let storage = Scripted::new(f.storage.clone(), 1);
        let owner = Owner::new(storage.clone(), sp.clone(), caller(), r.lineage.clone());
        owner.recover().await.unwrap();
        let start = tokio::time::Instant::now();
        let o = owner.clone();
        let task = tokio::spawn(async move { o.submit(r).await });
        loop {
            if storage.calls.load(Ordering::SeqCst) > 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(!owner.report().await.claims_allowed());
        assert_eq!(
            sp.traverse(&FinishTraversal::default())
                .await
                .unwrap()
                .pending,
            1
        );
        assert_eq!(task.await.unwrap(), Ok(owner::Disposition::Committed));
        assert!(start.elapsed() >= std::time::Duration::from_millis(50));
        assert_eq!(storage.calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            f.storage
                .read(caller())
                .await
                .unwrap()
                .read_totals()
                .await
                .unwrap()
                .runs,
            1
        );
        owner.shutdown().await.unwrap();
        if let Some(s) = &f.sqlite {
            s.close().await.unwrap();
        }
    }
}
#[tokio::test]
async fn c4_permanent_error_uses_shared_closure_on_three_adapters() {
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let r = seed(f.storage.as_ref()).await;
        let sp = spool(&f).await;
        let storage = Scripted::new(f.storage.clone(), 2);
        let owner = Owner::new(storage.clone(), sp.clone(), caller(), r.lineage.clone());
        assert_eq!(owner.submit(r).await, Ok(owner::Disposition::Closed));
        let view = f.storage.read(caller()).await.unwrap();
        assert!(
            matches!(view.get(EntityKind::Run,"run").await.unwrap().unwrap().entity,Entity::Run(run) if run.status==RunStatus::Cancelled)
        );
        assert_eq!(view.read_lease("task").await.unwrap(), None);
        assert_eq!(view.read_retry("task").await.unwrap(), None);
        assert_eq!(view.read_totals().await.unwrap(), ProjectTotals::default());
        assert_eq!(storage.calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            sp.traverse(&FinishTraversal::default())
                .await
                .unwrap()
                .pending,
            0
        );
        drop(view);
        owner.shutdown().await.unwrap();
        if let Some(s) = &f.sqlite {
            s.close().await.unwrap();
        }
    }
}
#[tokio::test]
async fn c2_dropped_waiter_does_not_resubmit_or_abandon_admitted_writer() {
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let r = seed(f.storage.as_ref()).await;
        let sp = spool(&f).await;
        let storage = Scripted::new(f.storage.clone(), 3);
        let owner = Owner::new(storage.clone(), sp.clone(), caller(), r.lineage.clone());
        owner.recover().await.unwrap();
        let o = owner.clone();
        let task = tokio::spawn(async move { o.submit(r).await });
        storage.entered.notified().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(
            sp.traverse(&FinishTraversal::default())
                .await
                .unwrap()
                .pending,
            1
        );
        assert!(!owner.report().await.claims_allowed());
        storage.release.notify_one();
        owner.shutdown().await.unwrap();
        assert_eq!(storage.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            sp.traverse(&FinishTraversal::default())
                .await
                .unwrap()
                .pending,
            0
        );
        if let Some(s) = &f.sqlite {
            s.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn absent_empty_and_literal_error_retries_preserve_provenance_and_first_wins() {
    for kind in ["memory", "file", "sqlite"] {
        for recovery in [false, true] {
            for error in [
                None,
                Some(String::new()),
                Some("Retry scheduled without an observed error.".into()),
                Some("é".repeat(70000)),
            ] {
                let f = Fixture::new(kind).await;
                let mut r = seed(f.storage.as_ref()).await;
                let sp = spool(&f).await;
                r.outcome.error = error.clone();
                if recovery {
                    sp.persist(r.clone()).await.unwrap();
                }
                let owner = Owner::new(f.storage.clone(), sp.clone(), caller(), r.lineage.clone());
                if recovery {
                    owner.recover().await.unwrap();
                    owner.recover().await.unwrap();
                } else {
                    assert_eq!(
                        owner.submit(r.clone()).await,
                        Ok(owner::Disposition::Committed)
                    );
                }
                let view = f.storage.read(caller()).await.unwrap();
                let retry = view.read_retry("task").await.unwrap().unwrap();
                assert_eq!(
                    retry.error,
                    error
                        .clone()
                        .unwrap_or_else(|| "Retry scheduled without an observed error.".into())
                );
                assert_eq!((retry.attempt, retry.due_at), (2, 1020));
                let row = view.get(EntityKind::Run, "run").await.unwrap().unwrap();
                assert!(matches!(row.entity,Entity::Run(run) if run.error==error));
                drop(view);
                assert_eq!(
                    owner.submit(r.clone()).await,
                    Ok(owner::Disposition::Committed)
                );
                let retry_again = f
                    .storage
                    .read(caller())
                    .await
                    .unwrap()
                    .read_retry("task")
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(retry_again, retry);
                owner.shutdown().await.unwrap();
                if let Some(s) = &f.sqlite {
                    s.close().await.unwrap();
                }
            }
        }
    }
}

#[tokio::test]
async fn collector_flush_or_loss_gap_is_durable_before_lease_release_on_three_adapters() {
    for kind in ["memory", "file", "sqlite"] {
        for fail in [false, true] {
            let f = Fixture::new(kind).await;
            let r = seed(f.storage.as_ref()).await;
            let sp = spool(&f).await;
            let mut collector = super::collector::Collector::default();
            for n in 1..=300 {
                collector
                    .push(orch_domain::RunEvent {
                        timestamp: "2026-01-01T00:00:00.000Z".into(),
                        event_type: orch_domain::RunEventType::AgentOutput,
                        data: serde_json::json!(n),
                    })
                    .unwrap();
            }
            let wrapped = Scripted::new(f.storage.clone(), if fail { 4 } else { 0 });
            let owner = Owner::new(wrapped, sp.clone(), caller(), r.lineage.clone());
            assert_eq!(
                owner.submit_collected(r, collector).await,
                Ok(owner::Disposition::Committed)
            );
            let v = f.storage.read(caller()).await.unwrap();
            let rows = v.read_events("run", 0, 1000).await.unwrap();
            let gaps = v.read_event_gaps("run").await.unwrap();
            assert_eq!(rows.len(), if fail { 0 } else { 256 });
            assert_eq!(
                gaps,
                vec![orch_core::store::events::EventGap {
                    after_seq: 0,
                    dropped: if fail { 300 } else { 44 }
                }]
            );
            if !fail {
                assert_eq!(rows[0].seq, 45);
                assert_eq!(rows.last().unwrap().seq, 300);
            }
            assert_eq!(v.read_lease("task").await.unwrap(), None);
            drop(v);
            owner.shutdown().await.unwrap();
            if let Some(s) = &f.sqlite {
                s.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn all_seven_r129_ids_publish_and_recover_under_only_the_derived_names() {
    use std::os::unix::fs::MetadataExt;
    let pairs = [
        ("prj_test1", "run_test1"),
        ("prj_test1", "../../../../outside-canary"),
        ("prj_test1", "/outside-canary"),
        ("prj_test1", "a\0b"),
        ("prj_test1", "a/b"),
        ("prj_test1", ".."),
        ("prj_test", "1run_test1"),
    ];
    for kind in ["memory", "file", "sqlite"] {
        for (project, run) in pairs {
            for recovery in [false, true] {
                let f = Fixture::new(kind).await;
                let r = super::tests::seed_named(f.storage.as_ref(), project, run).await;
                let c = Caller {
                    project: project.into(),
                    ..caller()
                };
                let sp = spool(&f).await;
                let canary = f.root.path().join("outside-canary");
                std::fs::write(&canary, b"untouched").unwrap();
                let meta = std::fs::metadata(&canary).unwrap();
                let before = (
                    meta.ino(),
                    meta.mode(),
                    meta.len(),
                    meta.mtime(),
                    meta.mtime_nsec(),
                    meta.ctime(),
                    meta.ctime_nsec(),
                );
                // Pause the actual writer to inspect actual publication before retirement.
                if recovery {
                    sp.persist(r.clone()).await.unwrap();
                }
                let inspected: Arc<dyn Storage> = Arc::new(NamedStorage {
                    inner: f.storage.clone(),
                    directory: f.root.path().join("finish-data/spool/finish"),
                    expected: orch_infra::data_dir::spool::finish_file_name(project, run),
                });
                let owner = Owner::new(inspected, sp.clone(), c.clone(), r.lineage.clone());
                if recovery {
                    let expected = orch_infra::data_dir::spool::finish_file_name(project, run);
                    let names: Vec<_> =
                        std::fs::read_dir(f.root.path().join("finish-data/spool/finish"))
                            .unwrap()
                            .map(|e| e.unwrap().file_name())
                            .collect();
                    assert_eq!(names, vec![std::ffi::OsString::from(expected)]);
                    owner.recover().await.unwrap();
                    owner.recover().await.unwrap();
                } else {
                    assert_eq!(owner.submit(r).await, Ok(owner::Disposition::Committed));
                }
                assert_eq!(
                    sp.traverse(&FinishTraversal::default())
                        .await
                        .unwrap()
                        .pending,
                    0
                );
                let row = f
                    .storage
                    .read(c)
                    .await
                    .unwrap()
                    .get(EntityKind::Run, run)
                    .await
                    .unwrap()
                    .unwrap();
                assert!(matches!(row.entity,Entity::Run(run) if run.status==RunStatus::Failed));
                let meta = std::fs::metadata(&canary).unwrap();
                assert_eq!(
                    (
                        meta.ino(),
                        meta.mode(),
                        meta.len(),
                        meta.mtime(),
                        meta.mtime_nsec(),
                        meta.ctime(),
                        meta.ctime_nsec()
                    ),
                    before
                );
                assert_eq!(std::fs::read(&canary).unwrap(), b"untouched");
                owner.shutdown().await.unwrap();
                if let Some(s) = &f.sqlite {
                    s.close().await.unwrap();
                }
            }
        }
    }
}

struct FaultSpool {
    inner: Arc<dyn FinishSpool>,
    publication: usize,
    persist_calls: AtomicUsize,
    exact_fail: AtomicUsize,
}
#[async_trait::async_trait]
impl FinishSpool for FaultSpool {
    async fn persist(&self, r: FinishRecord) -> port_result::Result<()> {
        self.persist_calls.fetch_add(1, Ordering::SeqCst);
        if self.publication == 1 {
            return Err(SpoolError::Unavailable);
        }
        self.inner.persist(r).await?;
        if self.publication == 2 {
            Err(SpoolError::Unavailable)
        } else {
            Ok(())
        }
    }
    async fn select(&self) -> port_result::Result<Selection> {
        self.inner.select().await
    }
    async fn traverse(&self, c: &FinishTraversal) -> port_result::Result<TraversalStep> {
        self.inner.traverse(c).await
    }
    async fn select_exact(
        &self,
        r: FinishRecord,
    ) -> port_result::Result<Option<Arc<dyn SelectedFinish>>> {
        if self
            .exact_fail
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return Err(SpoolError::Unavailable);
        }
        self.inner.select_exact(r).await
    }
}
use crate::container::finish_spool::port as port_result;
#[tokio::test]
async fn failed_publication_and_lost_response_still_commit_and_retire_exactly_once() {
    for kind in ["memory", "file", "sqlite"] {
        for publication in [1, 2] {
            let f = Fixture::new(kind).await;
            let r = seed(f.storage.as_ref()).await;
            let real = spool(&f).await;
            let sp = Arc::new(FaultSpool {
                inner: real.clone(),
                publication,
                persist_calls: AtomicUsize::new(0),
                exact_fail: AtomicUsize::new(0),
            });
            let storage = Scripted::new(f.storage.clone(), 3);
            let owner = Owner::new(storage.clone(), sp, caller(), r.lineage.clone());
            owner.recover().await.unwrap();
            let o = owner.clone();
            let job = tokio::spawn(async move { o.submit(r).await });
            storage.entered.notified().await;
            assert_eq!(owner.report().await.unspooled, 1);
            assert!(!owner.report().await.claims_allowed());
            storage.release.notify_one();
            assert_eq!(job.await.unwrap(), Ok(owner::Disposition::Committed));
            assert_eq!(storage.calls.load(Ordering::SeqCst), 1);
            assert_eq!(owner.report().await.unspooled, 0);
            assert_eq!(
                real.traverse(&FinishTraversal::default())
                    .await
                    .unwrap()
                    .pending,
                0
            );
            owner.shutdown().await.unwrap();
            if let Some(s) = &f.sqlite {
                s.close().await.unwrap();
            }
        }
    }
}
#[tokio::test]
async fn c2_failed_exact_lookup_retries_retirement_without_a_second_writer_submission() {
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let r = seed(f.storage.as_ref()).await;
        let real = spool(&f).await;
        let sp = Arc::new(FaultSpool {
            inner: real.clone(),
            publication: 0,
            persist_calls: AtomicUsize::new(0),
            exact_fail: AtomicUsize::new(1),
        });
        let storage = Scripted::new(f.storage.clone(), 0);
        let owner = Owner::new(storage.clone(), sp, caller(), r.lineage.clone());
        assert_eq!(
            owner.submit(r).await,
            Err(Failure::Spool(SpoolError::Unavailable))
        );
        assert_eq!(
            real.traverse(&FinishTraversal::default())
                .await
                .unwrap()
                .pending,
            1
        );
        owner.recover().await.unwrap();
        owner.recover().await.unwrap();
        assert_eq!(storage.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            real.traverse(&FinishTraversal::default())
                .await
                .unwrap()
                .pending,
            0
        );
        assert!(owner.report().await.claims_allowed());
        owner.shutdown().await.unwrap();
        if let Some(s) = &f.sqlite {
            s.close().await.unwrap();
        }
    }
}
#[tokio::test]
async fn damaged_publication_conflicts_without_overwrite_and_startup_removes_only_the_checked_file()
{
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let r = seed(f.storage.as_ref()).await;
        let sp = spool(&f).await;
        let path = f
            .root
            .path()
            .join("finish-data/spool/finish")
            .join(orch_infra::data_dir::spool::finish_file_name("p", "run"));
        std::fs::write(&path, b"damaged").unwrap();
        let owner = Owner::new(f.storage.clone(), sp.clone(), caller(), r.lineage.clone());
        assert_eq!(
            owner.submit(r.clone()).await,
            Err(Failure::Spool(SpoolError::Conflict))
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"damaged");
        assert!(!owner.report().await.claims_allowed());
        owner.shutdown().await.unwrap();
        drop(owner);
        let startup = Owner::new(f.storage.clone(), sp, caller(), r.lineage);
        startup.recover().await.unwrap();
        assert!(startup.recover().await.unwrap().claims_allowed());
        assert!(!path.exists());
        assert_eq!(
            f.storage
                .read(caller())
                .await
                .unwrap()
                .read_totals()
                .await
                .unwrap()
                .runs,
            1
        );
        startup.shutdown().await.unwrap();
        if let Some(s) = &f.sqlite {
            s.close().await.unwrap();
        }
    }
}
#[tokio::test]
async fn earlier_token_is_parked_without_closure_or_resubmission_then_restore_footprint_retires() {
    for kind in ["memory", "file", "sqlite"] {
        for ended in [false, true] {
            let f = Fixture::new(kind).await;
            let mut r = seed(f.storage.as_ref()).await;
            let sp = spool(&f).await;
            if ended {
                finish_once(f.storage.as_ref(), caller(), r.clone())
                    .await
                    .unwrap();
            }
            let current = r.lineage.clone();
            r.lineage = "earlier-synthetic-lineage".into();
            r.policy.attempt = 2;
            r.policy.retry.as_mut().unwrap().next_attempt = 3;
            r.task = "mismatching-capture".into();
            sp.persist(r).await.unwrap();
            let storage = Scripted::new(f.storage.clone(), 0);
            let before = f.storage.read(caller()).await.unwrap();
            let run = before.get(EntityKind::Run, "run").await.unwrap();
            let task = before.get(EntityKind::Task, "task").await.unwrap();
            let agent = before.get(EntityKind::Agent, "agent").await.unwrap();
            let leases = before.read_leases().await.unwrap();
            let totals = before.read_totals().await.unwrap();
            drop(before);
            let owner = Owner::new(storage.clone(), sp.clone(), caller(), current);
            owner.recover().await.unwrap();
            let report = owner.recover().await.unwrap();
            assert_eq!(storage.calls.load(Ordering::SeqCst), 1);
            assert_eq!(report.claims_allowed(), ended);
            assert_eq!(
                sp.traverse(&FinishTraversal::default())
                    .await
                    .unwrap()
                    .pending,
                usize::from(!ended)
            );
            let after = f.storage.read(caller()).await.unwrap();
            assert_eq!(after.get(EntityKind::Run, "run").await.unwrap(), run);
            assert_eq!(after.get(EntityKind::Task, "task").await.unwrap(), task);
            assert_eq!(after.get(EntityKind::Agent, "agent").await.unwrap(), agent);
            assert_eq!(after.read_leases().await.unwrap(), leases);
            assert_eq!(after.read_totals().await.unwrap(), totals);
            drop(after);
            owner.shutdown().await.unwrap();
            if let Some(s) = &f.sqlite {
                s.close().await.unwrap();
            }
        }
    }
}

struct Reentrant {
    inner: Arc<dyn Storage>,
    spool: Arc<dyn FinishSpool>,
}
#[async_trait::async_trait]
impl Storage for Reentrant {
    async fn read(&self, c: Caller) -> Result<Box<dyn ReadSnapshot>> {
        self.inner.read(c).await
    }
    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> Result<()> {
        panic!("ordinary write")
    }
    async fn write_daemon_owned(
        &self,
        c: Caller,
        l: Lane,
        w: WriteWork,
        e: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        // Actual checked I/O reenters the selected spool while application waits.
        self.spool
            .traverse(&FinishTraversal::default())
            .await
            .unwrap();
        self.inner.write_daemon_owned(c, l, w, e).await
    }
}
#[tokio::test]
async fn replay_never_awaits_the_writer_under_the_checked_spool_mutex() {
    let f = Fixture::new("sqlite").await;
    let r = seed(f.storage.as_ref()).await;
    let sp = spool(&f).await;
    sp.persist(r.clone()).await.unwrap();
    let storage = Arc::new(Reentrant {
        inner: f.storage.clone(),
        spool: sp.clone(),
    });
    let owner = Owner::new(storage, sp, caller(), r.lineage);
    tokio::time::timeout(std::time::Duration::from_secs(30), owner.recover())
        .await
        .unwrap()
        .unwrap();
    owner.shutdown().await.unwrap();
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn v1_uncertainty_and_unsupported_versions_retain_files_and_block_claims() {
    use orch_infra::data_dir::spool as disk;
    let f = Fixture::new("sqlite").await;
    let r = seed(f.storage.as_ref()).await;
    let sp = spool(&f).await;
    let root = f.root.path().join("finish-data");
    disk::FinishSpool::open(&orch_infra::data_dir::confined::ConfinedDir::open(&root).unwrap())
        .unwrap()
        .write(&disk::FinishRecord {
            project: "p".into(),
            run: "run".into(),
            lineage: r.lineage.clone(),
            epoch: r.epoch,
            status: RunStatus::Failed,
            finished_at: r.outcome.finished_at.clone(),
            result: None,
            usage: None,
            last_event_number: None,
        })
        .unwrap();
    let path = root
        .join("spool/finish")
        .join(disk::finish_file_name("p", "run"));
    let before = std::fs::read(&path).unwrap();
    let owner = Owner::new(f.storage.clone(), sp.clone(), caller(), r.lineage.clone());
    let report = owner.recover().await.unwrap();
    assert!(!report.claims_allowed());
    assert!(report.recovery_required);
    assert_eq!(std::fs::read(&path).unwrap(), before);
    let view = f.storage.read(caller()).await.unwrap();
    assert!(view.read_lease("task").await.unwrap().is_some());
    drop(view);
    std::fs::write(&path, br#"{"version":99}"#).unwrap();
    let report = owner.recover().await.unwrap();
    assert!(!report.claims_allowed());
    assert_eq!(std::fs::read(path).unwrap(), br#"{"version":99}"#);
    owner.shutdown().await.unwrap();
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn persistent_file_and_sqlite_reopen_replay_whole_error_and_preserve_first_enqueue() {
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{SqliteStorage, StorageOptions};
    use orch_infra::storage::v2::FileStorage;
    for kind in ["file", "sqlite"] {
        let root = tempfile::tempdir().unwrap();
        let holder = Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic".into(),
        };
        let data = Arc::new(DataDir::acquire(&root.path().join("data"), &holder).unwrap());
        let sql = if kind == "sqlite" {
            Some(SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap())
        } else {
            None
        };
        let storage: Arc<dyn Storage> = if let Some(sql) = &sql {
            Arc::new(sql.clone())
        } else {
            Arc::new(FileStorage::new(root.path().join("file")))
        };
        let r = seed(storage.as_ref()).await;
        let sp = finish_spool::open(data.clone()).await.unwrap();
        sp.persist(r.clone()).await.unwrap();
        // A stop before finish submission leaves the actual record + error blob.
        if let Some(sql) = &sql {
            sql.close().await.unwrap();
        }
        drop(sql);
        drop(storage);
        drop(sp);
        drop(data);
        let data = Arc::new(DataDir::acquire(&root.path().join("data"), &holder).unwrap());
        let sql = if kind == "sqlite" {
            Some(SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap())
        } else {
            None
        };
        let storage: Arc<dyn Storage> = if let Some(sql) = &sql {
            Arc::new(sql.clone())
        } else {
            Arc::new(FileStorage::new(root.path().join("file")))
        };
        let sp = finish_spool::open(data.clone()).await.unwrap();
        let owner = Owner::new(storage.clone(), sp.clone(), caller(), r.lineage.clone());
        owner.recover().await.unwrap();
        assert!(owner.recover().await.unwrap().claims_allowed());
        let snapshot = storage.read(caller()).await.unwrap();
        assert_eq!(
            snapshot.read_retry("task").await.unwrap().unwrap().error,
            r.outcome.error.clone().unwrap()
        );
        let totals = snapshot.read_totals().await.unwrap();
        assert_eq!(totals.runs, 1);
        drop(snapshot);
        owner.shutdown().await.unwrap();
        drop(owner);
        drop(sp);
        if let Some(sql) = &sql {
            sql.close().await.unwrap();
        }
        drop(sql);
        drop(storage);
        drop(data);
        // Reopen again after commit, then deliver the identical retained record.
        let data = Arc::new(DataDir::acquire(&root.path().join("data"), &holder).unwrap());
        let sql = if kind == "sqlite" {
            Some(SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap())
        } else {
            None
        };
        let storage: Arc<dyn Storage> = if let Some(sql) = &sql {
            Arc::new(sql.clone())
        } else {
            Arc::new(FileStorage::new(root.path().join("file")))
        };
        let sp = finish_spool::open(data).await.unwrap();
        sp.persist(r.clone()).await.unwrap();
        let owner = Owner::new(storage.clone(), sp.clone(), caller(), r.lineage);
        owner.recover().await.unwrap();
        owner.recover().await.unwrap();
        assert_eq!(
            storage
                .read(caller())
                .await
                .unwrap()
                .read_totals()
                .await
                .unwrap(),
            totals
        );
        assert_eq!(
            sp.traverse(&FinishTraversal::default())
                .await
                .unwrap()
                .pending,
            0
        );
        owner.shutdown().await.unwrap();
        if let Some(sql) = sql {
            sql.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn counter_parked_head_does_not_hide_a_later_committed_record_or_hold_claims() {
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let r = seed(f.storage.as_ref()).await;
        let sp = spool(&f).await;
        let actual = orch_infra::data_dir::spool::finish_file_name("p", "run");
        let id = (0..10000)
            .map(|n| format!("parked-{n}"))
            .find(|id| orch_infra::data_dir::spool::finish_file_name("p", id) < actual)
            .unwrap();
        let mut parked = r.clone();
        parked.run = id;
        sp.persist(parked).await.unwrap();
        sp.persist(r.clone()).await.unwrap();
        let storage = Scripted::new(f.storage.clone(), 7);
        let owner = Owner::new(storage.clone(), sp.clone(), caller(), r.lineage);
        owner.recover().await.unwrap();
        let report = owner.recover().await.unwrap();
        assert!(report.counter_exhausted);
        assert!(report.claims_allowed());
        assert_eq!(report.pending, 1);
        assert_eq!(
            sp.traverse(&FinishTraversal::default())
                .await
                .unwrap()
                .pending,
            1
        );
        assert_eq!(
            f.storage
                .read(caller())
                .await
                .unwrap()
                .read_totals()
                .await
                .unwrap()
                .runs,
            1
        );
        owner.shutdown().await.unwrap();
        if let Some(s) = &f.sqlite {
            s.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn bounded_recovery_keeps_its_cursor_across_more_than_256_retained_records() {
    use orch_infra::data_dir::{confined::ConfinedDir, spool as disk};
    let f = Fixture::new("memory").await;
    let sp = spool(&f).await;
    let mut ids: Vec<_> = (0..258).map(|n| format!("retained-{n}")).collect();
    ids.sort_by_key(|id| disk::finish_file_name("p", id));
    let last = ids.pop().unwrap();
    let r = super::tests::seed_named(f.storage.as_ref(), "p", &last).await;
    let root = ConfinedDir::open(&f.root.path().join("finish-data")).unwrap();
    let disk = disk::FinishSpool::open(&root).unwrap();
    for id in ids {
        disk.write(&disk::FinishRecord {
            project: "p".into(),
            run: id,
            lineage: r.lineage.clone(),
            epoch: r.epoch,
            status: RunStatus::Failed,
            finished_at: r.outcome.finished_at.clone(),
            result: None,
            usage: None,
            last_event_number: None,
        })
        .unwrap();
    }
    sp.persist(r.clone()).await.unwrap();
    let storage = Scripted::new(f.storage.clone(), 0);
    let owner = Owner::new(storage.clone(), sp.clone(), caller(), r.lineage);
    let first = owner.recover().await.unwrap();
    assert!(!first.recovered);
    assert!(first.unexamined > 0);
    owner.recover().await.unwrap();
    let report = owner.recover().await.unwrap();
    assert!(!report.claims_allowed());
    assert!(report.recovery_required);
    assert_eq!(storage.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        sp.traverse(&FinishTraversal::default())
            .await
            .unwrap()
            .pending,
        257
    );
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn invalid_intent_and_unrepresentable_use_closure_and_unknown_run_releases_only_identified_lease()
 {
    use orch_core::store::StorageExt;
    for kind in ["memory", "file", "sqlite"] {
        for mode in [5, 6, 0] {
            let f = Fixture::new(kind).await;
            let r = seed(f.storage.as_ref()).await;
            let sp = spool(&f).await;
            if mode == 0 {
                f.storage
                    .transaction(caller(), Lane::Entities, |u| {
                        let row = u.get(EntityKind::Run, "run")?.unwrap();
                        u.delete(EntityKind::Run, "run", row.revision)
                    })
                    .await
                    .unwrap();
            }
            let storage = Scripted::new(f.storage.clone(), mode);
            let owner = Owner::new(storage, sp, caller(), r.lineage.clone());
            assert_eq!(owner.submit(r).await, Ok(owner::Disposition::Closed));
            let snap = f.storage.read(caller()).await.unwrap();
            assert!(snap.read_lease("task").await.unwrap().is_none());
            assert_eq!(snap.read_totals().await.unwrap(), ProjectTotals::default());
            if mode == 0 {
                assert!(snap.get(EntityKind::Run, "run").await.unwrap().is_none());
                assert!(
                    matches!(snap.get(EntityKind::Task,"task").await.unwrap().unwrap().entity,Entity::Task(t) if t.status==TaskStatus::InProgress)
                );
                assert!(
                    matches!(snap.get(EntityKind::Agent,"agent").await.unwrap().unwrap().entity,Entity::Agent(a) if a.current_task.as_deref()==Some("task"))
                );
            } else {
                assert!(
                    matches!(snap.get(EntityKind::Task,"task").await.unwrap().unwrap().entity,Entity::Task(t) if t.status==TaskStatus::Cancelled)
                );
            }
            drop(snap);
            owner.shutdown().await.unwrap();
            if let Some(s) = &f.sqlite {
                s.close().await.unwrap();
            }
        }
    }
}

struct NamedStorage {
    inner: Arc<dyn Storage>,
    directory: std::path::PathBuf,
    expected: String,
}
#[async_trait::async_trait]
impl Storage for NamedStorage {
    async fn read(&self, c: Caller) -> Result<Box<dyn ReadSnapshot>> {
        self.inner.read(c).await
    }
    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> Result<()> {
        panic!("ordinary write")
    }
    async fn write_daemon_owned(
        &self,
        c: Caller,
        l: Lane,
        w: WriteWork,
        e: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        let names: Vec<_> = std::fs::read_dir(&self.directory)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, vec![std::ffi::OsString::from(&self.expected)]);
        self.inner.write_daemon_owned(c, l, w, e).await
    }
}

#[tokio::test]
async fn a_permanent_finish_closure_commits_the_failed_collector_gap_before_releasing_its_lease() {
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let r = seed(f.storage.as_ref()).await;
        let sp = spool(&f).await;
        let mut collector = super::collector::Collector::default();
        for n in 0..3 {
            collector
                .push(orch_domain::RunEvent {
                    timestamp: "2026-01-01T00:00:00.000Z".into(),
                    event_type: orch_domain::RunEventType::AgentOutput,
                    data: serde_json::json!(n),
                })
                .unwrap();
        }
        let storage = Scripted::new(f.storage.clone(), 9);
        let owner = Owner::new(storage, sp.clone(), caller(), r.lineage.clone());
        assert_eq!(
            owner.submit_collected(r, collector).await,
            Ok(owner::Disposition::Closed)
        );
        let snap = f.storage.read(caller()).await.unwrap();
        assert!(snap.read_lease("task").await.unwrap().is_none());
        assert!(
            matches!(snap.get(EntityKind::Run,"run").await.unwrap().unwrap().entity,Entity::Run(r) if r.status==RunStatus::Cancelled)
        );
        assert_eq!(
            snap.read_event_gaps("run").await.unwrap(),
            vec![orch_core::store::events::EventGap {
                after_seq: 0,
                dropped: 3
            }]
        );
        assert_eq!(snap.read_totals().await.unwrap(), ProjectTotals::default());
        drop(snap);
        owner.shutdown().await.unwrap();
        if let Some(s) = &f.sqlite {
            s.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn release_only_preserves_outcome_but_commits_the_final_collector_gap_with_lease_release() {
    use orch_core::store::StorageExt;
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let mut r = seed(f.storage.as_ref()).await;
        let sp = spool(&f).await;
        f.storage
            .transaction(caller(), Lane::Entities, |u| {
                let row = u.get(EntityKind::Run, "run")?.unwrap();
                let Entity::Run(mut run) = row.entity else {
                    panic!()
                };
                run.status = RunStatus::Succeeded;
                run.finished_at = Some("2026-01-01T00:00:00.000Z".into());
                u.update(Entity::Run(run), row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
        r.usage = Default::default();
        let mut collector = super::collector::Collector::default();
        for n in 0..3 {
            collector
                .push(orch_domain::RunEvent {
                    timestamp: "2026-01-01T00:00:00.000Z".into(),
                    event_type: orch_domain::RunEventType::AgentOutput,
                    data: serde_json::json!(n),
                })
                .unwrap();
        }
        let storage = Scripted::new(f.storage.clone(), 4);
        let owner = Owner::new(storage, sp.clone(), caller(), r.lineage.clone());
        assert_eq!(
            owner.submit_collected(r, collector).await,
            Ok(owner::Disposition::Committed)
        );
        let snap = f.storage.read(caller()).await.unwrap();
        assert!(snap.read_lease("task").await.unwrap().is_none());
        assert!(
            matches!(snap.get(EntityKind::Run,"run").await.unwrap().unwrap().entity,Entity::Run(r) if r.status==RunStatus::Succeeded)
        );
        assert_eq!(
            snap.read_event_gaps("run").await.unwrap(),
            vec![orch_core::store::events::EventGap {
                after_seq: 0,
                dropped: 3
            }]
        );
        assert_eq!(snap.read_totals().await.unwrap(), ProjectTotals::default());
        drop(snap);
        owner.shutdown().await.unwrap();
        if let Some(s) = &f.sqlite {
            s.close().await.unwrap();
        }
    }
}
