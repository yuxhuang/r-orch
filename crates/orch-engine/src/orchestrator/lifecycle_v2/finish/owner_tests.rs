use super::owner::*;
use super::tests::seed;
use super::*;
use crate::container::finish_spool::port::{
    DecisionContext, SelectedFinish, Selection, SpoolError, TraversalStep,
};
use crate::container::{
    diagnostic_fixture::Fixture,
    finish_spool::{
        self,
        port::{FinishSpool, FinishTraversal},
    },
};
use orch_core::store::{CommitEvidence, ReadSnapshot, WriteWork};
use orch_infra::sqlite::SqliteStorage;
pub(in crate::orchestrator::lifecycle_v2) use orch_infra::sqlite::test_support::{
    CommitControl, CommitFault,
};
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
pub(in crate::orchestrator::lifecycle_v2) async fn spool(f: &Fixture) -> Arc<dyn FinishSpool> {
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
        // Mode 8 keeps a counter-exhausted head exhausted whenever it is
        // offered, so that a stalled host cannot change the outcome by letting
        // its two-second park expire; only call 1, the later record, commits.
        if self.mode == 8 && n != 1 {
            return Err(StoreError::CounterExhausted);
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
                let initial_files = relative_files(&f.root.path().join("finish-data"));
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
                    assert_eq!(
                        owner.submit(r.clone()).await,
                        Ok(owner::Disposition::Committed)
                    );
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
                    .read(c.clone())
                    .await
                    .unwrap()
                    .get(EntityKind::Run, run)
                    .await
                    .unwrap()
                    .unwrap();
                assert!(matches!(&row.entity,Entity::Run(run) if run.status==RunStatus::Failed));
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
                let mut expected_files = initial_files;
                let hash =
                    orch_infra::blob::BlobHash::of(r.outcome.error.as_ref().unwrap().as_bytes());
                expected_files.insert(std::path::PathBuf::from(format!(
                    "spool/error-blobs/objects/{hash}"
                )));
                assert_eq!(
                    relative_files(&f.root.path().join("finish-data")),
                    expected_files
                );
                drop(owner);
                drop(sp);
                let sp = spool(&f).await; // Release and reacquire the actual directory lock.
                let (storage, reopened_sql, before_rows): (Arc<dyn Storage>, _, _) = match kind {
                    "sqlite" => {
                        let offline = orch_infra::sqlite::test_support::OfflineDatabase::close(
                            f.sqlite.as_ref().unwrap().clone(),
                        )
                        .await
                        .unwrap();
                        let before = offline.rows().unwrap();
                        let (sql, _) = offline
                            .reopen(orch_infra::sqlite::StorageOptions::default())
                            .unwrap();
                        (Arc::new(sql.clone()), Some(sql), Some(before))
                    }
                    "file" => (
                        Arc::new(orch_infra::storage::v2::FileStorage::new(
                            f.root.path().join("file"),
                        )),
                        None,
                        None,
                    ),
                    _ => (f.storage.clone(), None, None),
                };
                let owner = Owner::new(storage.clone(), sp.clone(), c.clone(), r.lineage.clone());
                assert!(owner.recover().await.unwrap().claims_allowed());
                let view = storage.read(c).await.unwrap();
                assert_eq!(view.get(EntityKind::Run, run).await.unwrap(), Some(row));
                assert_eq!(view.read_run_usage(run).await.unwrap(), Some(r.usage));
                assert_eq!(
                    view.read_retry("task").await.unwrap().unwrap().error,
                    r.outcome.error.unwrap()
                );
                assert_eq!(view.read_totals().await.unwrap().runs, 1);
                drop(view);
                assert_eq!(
                    sp.traverse(&FinishTraversal::default())
                        .await
                        .unwrap()
                        .pending,
                    0
                );
                assert_eq!(
                    relative_files(&f.root.path().join("finish-data")),
                    expected_files
                );
                owner.shutdown().await.unwrap();
                if let Some(sql) = reopened_sql {
                    let after = orch_infra::sqlite::test_support::OfflineDatabase::close(sql)
                        .await
                        .unwrap()
                        .rows()
                        .unwrap();
                    assert_eq!(Some(after), before_rows);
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
async fn shutdown_after_the_writer_cutoff_spools_retry_and_exhaustion_for_reopen() {
    use crate::orchestrator::lifecycle_v2::finish::collector::Collector;
    use orch_core::store::StorageExt;
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::StorageOptions;

    let root = tempfile::tempdir().expect("invented project");
    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic".into(),
    };
    let path = root.path().join("data");
    let data = Arc::new(DataDir::acquire(&path, &holder).expect("data dir"));
    let sqlite = Arc::new(
        SqliteStorage::open(data.clone(), StorageOptions::default()).expect("SQLite fixture"),
    );
    let retry = seed(sqlite.as_ref()).await;
    let mut exhausted = super::tests::seed_for(
        sqlite.as_ref(),
        "p",
        "run_spent",
        "task_spent",
        "agent_spent",
    )
    .await;
    sqlite
        .transaction(caller(), Lane::Entities, |unit| {
            let row = unit
                .get(EntityKind::Task, "task_spent")?
                .expect("exhausted task");
            let Entity::Task(mut task) = row.entity else {
                panic!("task row")
            };
            task.max_attempts = task.attempts;
            unit.update(Entity::Task(task), row.revision)?;
            Ok(())
        })
        .await
        .expect("set attempt cap");
    exhausted.policy.max_attempts = exhausted.policy.attempt;
    exhausted.policy.retry = None;

    let spool = crate::container::finish_spool::open(data.clone())
        .await
        .expect("finish spool");
    let owner = Owner::new(
        sqlite.clone(),
        spool.clone(),
        caller(),
        retry.lineage.clone(),
    );
    let cutoff = tokio::time::Instant::now();
    sqlite.set_write_drain_deadline(cutoff.into_std());
    owner.arm_shutdown(cutoff);
    let serial = Arc::new(tokio::sync::Mutex::new(()));
    for record in [&retry, &exhausted] {
        assert_eq!(
            owner
                .submit_reaped(record.clone(), Collector::default(), None, serial.clone())
                .await,
            Ok(Disposition::RecoveryRequired)
        );
        let snapshot = sqlite
            .read(caller())
            .await
            .expect("read after writer cutoff");
        assert!(
            snapshot
                .read_lease(&record.task)
                .await
                .expect("lease")
                .is_some()
        );
    }
    assert_eq!(
        spool
            .traverse(&FinishTraversal::default())
            .await
            .expect("spool inventory")
            .pending,
        2
    );
    let report = owner.shutdown().await.expect("spool handoff");
    assert_eq!(report.unspooled, 0);
    drop(owner);
    drop(spool);
    sqlite.close().await.expect("close original owner");
    drop(sqlite);
    drop(data);

    let data = Arc::new(DataDir::acquire(&path, &holder).expect("reacquire data dir"));
    let sqlite = Arc::new(
        SqliteStorage::open(data.clone(), StorageOptions::default())
            .expect("reopen SQLite fixture"),
    );
    let spool = crate::container::finish_spool::open(data)
        .await
        .expect("reopen spool");
    let owner = Owner::new(sqlite.clone(), spool.clone(), caller(), retry.lineage);
    owner
        .recover()
        .await
        .expect("replay both retained finishes");
    let snapshot = sqlite.read(caller()).await.expect("read reap settlements");
    for (task, status) in [
        ("task", TaskStatus::Retrying),
        ("task_spent", TaskStatus::Failed),
    ] {
        let row = snapshot
            .get(EntityKind::Task, task)
            .await
            .expect("task lookup")
            .expect("task");
        let Entity::Task(row) = row.entity else {
            panic!("task row")
        };
        assert_eq!(row.status, status);
        assert!(snapshot.read_lease(task).await.expect("lease").is_none());
    }
    assert_eq!(
        snapshot
            .read_retry("task")
            .await
            .expect("retry")
            .expect("retry row")
            .attempt,
        2
    );
    assert!(
        snapshot
            .read_retry("task_spent")
            .await
            .expect("retry")
            .is_none()
    );
    assert_eq!(snapshot.read_totals().await.expect("totals").runs, 2);
    drop(snapshot);
    assert_eq!(
        spool
            .traverse(&FinishTraversal::default())
            .await
            .expect("spool inventory")
            .pending,
        0
    );
    owner.shutdown().await.expect("recovered owner ends");
    sqlite.close().await.expect("close recovered SQLite");
}

#[tokio::test]
async fn shutdown_refuses_to_report_an_unsynced_finish_as_retained() {
    use crate::orchestrator::lifecycle_v2::finish::collector::Collector;

    let f = Fixture::new("memory").await;
    let record = seed(f.storage.as_ref()).await;
    let spool = Arc::new(FaultSpool {
        inner: spool(&f).await,
        publication: 1,
        persist_calls: AtomicUsize::new(0),
        exact_fail: AtomicUsize::new(0),
    });
    let owner = Owner::new(
        f.storage.clone(),
        spool.clone(),
        caller(),
        record.lineage.clone(),
    );
    let serial = Arc::new(tokio::sync::Mutex::new(()));
    let run = record.run.clone();
    let cutoff = tokio::time::Instant::now();
    owner.arm_shutdown(cutoff);
    assert_eq!(
        owner
            .submit_reaped(record, Collector::default(), None, serial)
            .await,
        Err(Failure::Spool(SpoolError::Unavailable))
    );
    assert_eq!(spool.persist_calls.load(Ordering::SeqCst), 1);
    assert_eq!(owner.unsafe_finishes().await, vec![run]);
    assert_eq!(owner.shutdown().await.expect("workers joined").unspooled, 1);
}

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
        let storage = Scripted::new(f.storage.clone(), 8);
        let owner = Owner::new(storage.clone(), sp.clone(), caller(), r.lineage);
        let before = tokio::time::Instant::now();
        owner.recover().await.unwrap();
        let report = owner.recover().await.unwrap();
        let elapsed = before.elapsed();
        assert!(report.counter_exhausted);
        assert!(report.claims_allowed());
        assert_eq!(report.pending, 1);
        // The two-second park is set after `before`, so while both passes fit
        // inside it the parked head is not offered to storage again: only the
        // head's first call and the later record's call happened. On a host
        // stalled past the window the head is legitimately retried (and stays
        // exhausted under mode 8), so the call count is checked only when the
        // window provably cannot have expired.
        if elapsed < std::time::Duration::from_secs(2) {
            assert_eq!(storage.calls.load(Ordering::SeqCst), 2);
        }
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

// Take a receipt from the retained writer for the exact callback handed off by
// finish_attempt. The ordinary daemon-owned path is exercised separately above.
pub(super) struct MeasuringWriter {
    pub(super) sqlite: SqliteStorage,
    pub(super) accounting: std::sync::Mutex<Option<orch_infra::sqlite::WriteAccounting>>,
}

#[async_trait::async_trait]
impl Storage for MeasuringWriter {
    async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>> {
        self.sqlite.read(caller).await
    }

    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> Result<()> {
        panic!("a finish is a daemon-owned write")
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        let receipt = self
            .sqlite
            .retained_write(caller, lane, None)
            .attempt(work)
            .await?;
        receipt.result?;
        assert_eq!(receipt.outcome, orch_infra::sqlite::WriteOutcome::Committed);
        assert!(
            self.accounting
                .lock()
                .unwrap()
                .replace(receipt.accounting)
                .is_none()
        );
        Ok(())
    }
}

// These observers forward the consumer's actual callback and evidence unchanged.
// The fault belongs to the real SQLite writer, never to a scripted receipt.
struct SettlementStorage {
    inner: orch_infra::sqlite::SqliteStorage,
    control: orch_infra::sqlite::test_support::CommitControl,
    fault: orch_infra::sqlite::test_support::CommitFault,
    closure: bool,
    submissions: AtomicUsize,
    callbacks: Arc<AtomicUsize>,
    evidence: Arc<std::sync::Mutex<Vec<bool>>>,
    gate: Option<Arc<EvidenceGate>>,
}
struct EvidenceGate {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}
struct ObservedEvidence {
    inner: Arc<dyn CommitEvidence>,
    answers: Arc<std::sync::Mutex<Vec<bool>>>,
    gate: Option<Arc<EvidenceGate>>,
}
#[async_trait::async_trait]
impl CommitEvidence for ObservedEvidence {
    async fn committed(&self, snapshot: &dyn ReadSnapshot) -> Result<bool> {
        assert_eq!(snapshot.caller(), &caller());
        if let Some(gate) = &self.gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        let answer = self.inner.committed(snapshot).await?;
        self.answers.lock().unwrap().push(answer);
        Ok(answer)
    }
}
#[async_trait::async_trait]
impl Storage for SettlementStorage {
    async fn read(&self, c: Caller) -> Result<Box<dyn ReadSnapshot>> {
        self.inner.read(c).await
    }
    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> Result<()> {
        panic!("ordinary write cannot establish consumer settlement")
    }
    async fn write_daemon_owned(
        &self,
        c: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        assert_eq!(c, caller());
        assert_eq!(lane, Lane::Entities);
        let n = self.submissions.fetch_add(1, Ordering::SeqCst);
        if self.closure && n == 0 {
            return Err(StoreError::InvalidFinish("closure control".into()));
        }
        if n == usize::from(self.closure) {
            self.control.arm(self.fault).unwrap();
        }
        let callbacks = self.callbacks.clone();
        self.inner
            .write_daemon_owned(
                c,
                lane,
                Box::new(move |u| {
                    callbacks.fetch_add(1, Ordering::SeqCst);
                    work(u)
                }),
                Arc::new(ObservedEvidence {
                    inner: evidence,
                    answers: self.evidence.clone(),
                    gate: self.gate.clone(),
                }),
            )
            .await
    }
}
pub(in crate::orchestrator::lifecycle_v2) async fn assert_skipped_landing(
    sql: SqliteStorage,
    count: usize,
) {
    let database = orch_infra::sqlite::test_support::OfflineDatabase::close(sql)
        .await
        .unwrap();
    let rows = database.rows().unwrap();
    let tasks = &rows.tables()["tasks"];
    assert_eq!(tasks.len(), count);
    assert!(
        tasks.iter().all(|row| row.contains(r#"Text("skipped")"#)),
        "SQLite landing state"
    );
}

pub(in crate::orchestrator::lifecycle_v2) fn synthetic_sqlite() -> (
    tempfile::TempDir,
    Arc<orch_infra::data_dir::DataDir>,
    orch_infra::sqlite::SqliteStorage,
    orch_infra::sqlite::test_support::CommitControl,
) {
    synthetic_sqlite_with_options(orch_infra::sqlite::StorageOptions::default())
}

fn synthetic_sqlite_with_snapshot_idle(
    snapshot_idle: std::time::Duration,
) -> (
    tempfile::TempDir,
    Arc<orch_infra::data_dir::DataDir>,
    orch_infra::sqlite::SqliteStorage,
    orch_infra::sqlite::test_support::CommitControl,
) {
    synthetic_sqlite_with_options(orch_infra::sqlite::StorageOptions {
        snapshot_idle,
        ..Default::default()
    })
}

fn synthetic_sqlite_with_options(
    options: orch_infra::sqlite::StorageOptions,
) -> (
    tempfile::TempDir,
    Arc<orch_infra::data_dir::DataDir>,
    orch_infra::sqlite::SqliteStorage,
    orch_infra::sqlite::test_support::CommitControl,
) {
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    let root = tempfile::tempdir().unwrap();
    let data = Arc::new(
        DataDir::acquire(
            &root.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic".into(),
            },
        )
        .unwrap(),
    );
    let (sql, control) = orch_infra::sqlite::test_support::open(data.clone(), options).unwrap();
    (root, data, sql, control)
}

#[tokio::test]
async fn real_sqlite_unknown_finish_and_closure_use_consumer_same_caller_evidence() {
    use orch_infra::sqlite::{StorageOptions, test_support::*};
    for closure in [false, true] {
        for rollback in [false, true] {
            let (_root, data, sql, _) = synthetic_sqlite();
            let mut record = seed(&sql).await;
            if closure {
                // Closure invents no usage. Keep this replay an idempotency
                // control; independent tests cover later unknown-usage filling.
                record.usage = Default::default();
                record.outcome.tokens = None;
            }
            let offline = OfflineDatabase::close(sql).await.unwrap();
            let before = offline.rows().unwrap();
            let (sql, control) = offline.reopen(StorageOptions::default()).unwrap();
            let storage = Arc::new(SettlementStorage {
                inner: sql.clone(),
                control,
                fault: if rollback {
                    CommitFault::RolledBackUnknown
                } else {
                    CommitFault::CommittedUnknown
                },
                closure,
                submissions: AtomicUsize::new(0),
                callbacks: Arc::new(AtomicUsize::new(0)),
                evidence: Default::default(),
                gate: None,
            });
            let spool = finish_spool::open(data).await.unwrap();
            let owner = Owner::new(
                storage.clone(),
                spool.clone(),
                caller(),
                record.lineage.clone(),
            );
            assert_eq!(
                owner.submit(record.clone()).await,
                Ok(if closure {
                    Disposition::Closed
                } else {
                    Disposition::Committed
                })
            );
            let expected_callbacks = 1 + usize::from(rollback);
            assert_eq!(storage.callbacks.load(Ordering::SeqCst), expected_callbacks);
            assert_eq!(
                storage.submissions.load(Ordering::SeqCst),
                expected_callbacks + usize::from(closure)
            );
            assert_eq!(*storage.evidence.lock().unwrap(), vec![!rollback]);
            assert_eq!(owner.report().await.removed, 1);
            assert_eq!(
                spool
                    .traverse(&FinishTraversal::default())
                    .await
                    .unwrap()
                    .pending,
                0
            );
            let view = sql.read(caller()).await.unwrap();
            assert_eq!(view.read_lease("task").await.unwrap(), None);
            assert_eq!(view.read_totals().await.unwrap().runs, u64::from(!closure));
            assert_eq!(view.read_retry("task").await.unwrap().is_some(), !closure);
            let row = view.get(EntityKind::Run, "run").await.unwrap().unwrap();
            assert!(
                matches!(row.entity,Entity::Run(r) if r.status==if closure {RunStatus::Cancelled} else {RunStatus::Failed})
            );
            drop(view);
            owner.shutdown().await.unwrap();
            let offline = OfflineDatabase::close(sql).await.unwrap();
            let after = offline.rows().unwrap();
            assert_ne!(before, after);
            let changed: Vec<_> = before
                .tables()
                .iter()
                .filter_map(|(table, rows)| {
                    (after.tables().get(table) != Some(rows)).then_some(table.as_str())
                })
                .collect();
            eprintln!(
                "SETTLEMENT closure={closure} rollback={rollback} changed={changed:?} before={before:#?} after={after:#?}"
            );
            // Replay across actual restart must change no row in any table.
            let (sql, _) = offline.reopen(StorageOptions::default()).unwrap();
            spool.persist(record.clone()).await.unwrap();
            let owner = Owner::new(
                Arc::new(sql.clone()),
                spool.clone(),
                caller(),
                record.lineage,
            );
            owner.recover().await.unwrap();
            assert!(owner.recover().await.unwrap().claims_allowed());
            assert_eq!(
                spool
                    .traverse(&FinishTraversal::default())
                    .await
                    .unwrap()
                    .pending,
                0
            );
            owner.shutdown().await.unwrap();
            let offline = OfflineDatabase::close(sql).await.unwrap();
            assert_eq!(offline.rows().unwrap(), after);
        }
    }
}

#[tokio::test]
async fn real_row4_and_row6_both_readable_versions_retain_then_restore_close_across_restart() {
    use orch_infra::data_dir::{confined::ConfinedDir, spool as disk};
    use orch_infra::sqlite::{StorageOptions, test_support::OfflineDatabase};
    for row6 in [false, true] {
        for v2 in [false, true] {
            let (root, data, sql, _) = synthetic_sqlite();
            let mut record = seed(&sql).await;
            let lease = sql
                .read(caller())
                .await
                .unwrap()
                .read_lease("task")
                .await
                .unwrap()
                .unwrap();
            let mut offline = OfflineDatabase::close(sql).await.unwrap();
            let current = offline.lineage().unwrap();
            if row6 {
                assert_eq!(record.lineage, current);
                offline.foreign_lease(&caller(), &lease).unwrap();
            } else {
                record.lineage = "synthetic-earlier-token".into();
            }
            let before = offline.rows().unwrap();
            let spool = finish_spool::open(data.clone()).await.unwrap();
            if v2 {
                spool.persist(record.clone()).await.unwrap();
            } else {
                disk::FinishSpool::open(&ConfinedDir::open(&root.path().join("data")).unwrap())
                    .unwrap()
                    .write(&disk::FinishRecord {
                        project: record.project.clone(),
                        run: record.run.clone(),
                        lineage: record.lineage.clone(),
                        epoch: record.epoch,
                        status: record.outcome.status,
                        finished_at: record.outcome.finished_at.clone(),
                        result: None,
                        usage: None,
                        last_event_number: None,
                    })
                    .unwrap();
            }
            let path = root
                .path()
                .join("data/spool/finish")
                .join(disk::finish_file_name("p", "run"));
            let retained = std::fs::read(&path).unwrap();
            // Two independent owners after actual storage reopen. No ordinary
            // finish retry or startup closure may bypass the lineage disposition.
            for _ in 0..2 {
                let (sql, _) = offline.reopen(StorageOptions::default()).unwrap();
                let owner = Owner::new(
                    Arc::new(sql.clone()),
                    spool.clone(),
                    caller(),
                    current.clone(),
                );
                owner.recover().await.unwrap();
                let report = owner.recover().await.unwrap();
                assert!(report.recovery_required);
                assert!(!report.claims_allowed());
                assert_eq!(std::fs::read(&path).unwrap(), retained);
                assert_eq!(report.removed, 0);
                owner.shutdown().await.unwrap();
                offline = OfflineDatabase::close(sql).await.unwrap();
                assert_eq!(offline.rows().unwrap(), before);
            }
            // Restore real pages, change lineage, clear leases; the unfinished
            // row is still not the permitted finished/no-lease disposition.
            let image = offline.backup().unwrap();
            offline.restore(image).unwrap();
            let restored_lineage = offline.lineage().unwrap();
            assert_ne!(restored_lineage, current);
            let restored = offline.rows().unwrap();
            assert!(restored.tables()["leases"].is_empty());
            let prior_config: Vec<_> = before.tables()["daemon_config"]
                .iter()
                .filter(|row| !row.starts_with("[Text(\"lineage\")"))
                .collect();
            let restored_config: Vec<_> = restored.tables()["daemon_config"]
                .iter()
                .filter(|row| !row.starts_with("[Text(\"lineage\")"))
                .collect();
            assert_eq!(restored_config, prior_config);
            for (table, rows) in before.tables() {
                if table != "leases" && table != "daemon_config" {
                    assert_eq!(&restored.tables()[table], rows, "restore {table}");
                }
            }
            let (sql, _) = offline.reopen(StorageOptions::default()).unwrap();
            let owner = Owner::new(
                Arc::new(sql.clone()),
                spool.clone(),
                caller(),
                restored_lineage.clone(),
            );
            assert!(!owner.recover().await.unwrap().claims_allowed());
            owner.shutdown().await.unwrap();
            offline = OfflineDatabase::close(sql).await.unwrap();
            assert_eq!(offline.rows().unwrap(), restored);
            assert_eq!(std::fs::read(&path).unwrap(), retained);
            let (sql, _) = offline.reopen(StorageOptions::default()).unwrap();
            let mut recovery = record.clone();
            recovery.lineage = restored_lineage.clone();
            close_ended(&sql, caller(), recovery).await.unwrap();
            offline = OfflineDatabase::close(sql).await.unwrap();
            let closed = offline.rows().unwrap();
            eprintln!(
                "LINEAGE row6={row6} v2={v2} before={before:#?} restored={restored:#?} closed={closed:#?}"
            );
            // The earlier file, with its original bytes and token, is retired by
            // the real engine's independent authoritative footprint judgement.
            let (sql, _) = offline.reopen(StorageOptions::default()).unwrap();
            let owner = Owner::new(
                Arc::new(sql.clone()),
                spool.clone(),
                caller(),
                restored_lineage.clone(),
            );
            owner.recover().await.unwrap();
            assert!(owner.recover().await.unwrap().claims_allowed());
            assert_eq!(owner.report().await.removed, 1);
            assert!(!path.exists());
            owner.shutdown().await.unwrap();
            offline = OfflineDatabase::close(sql).await.unwrap();
            assert_eq!(offline.rows().unwrap(), closed);
            let (sql, _) = offline.reopen(StorageOptions::default()).unwrap();
            let owner = Owner::new(
                Arc::new(sql.clone()),
                spool.clone(),
                caller(),
                restored_lineage,
            );
            assert!(owner.recover().await.unwrap().claims_allowed());
            assert_eq!(owner.report().await.removed, 0);
            owner.shutdown().await.unwrap();
            let offline = OfflineDatabase::close(sql).await.unwrap();
            assert_eq!(offline.rows().unwrap(), closed);
        }
    }
}

#[tokio::test]
async fn consumer_evidence_table_distinguishes_applied_and_unapplied_real_sqlite_units() {
    use orch_core::store::StorageExt;
    use orch_infra::sqlite::{StorageOptions, test_support::*};
    for case in [
        "whole",
        "run-outcome",
        "run-usage",
        "run-nothing",
        "release-usage",
        "release-nothing",
        "unknown",
        "wrong-epoch",
        "earlier",
        "unallocated",
    ] {
        for rollback in [false, true] {
            let (_root, _data, sql, _) = synthetic_sqlite();
            let mut record = seed(&sql).await;
            match case {
                "run-outcome" => {
                    let r = record.clone();
                    sql.transaction(caller(), Lane::Claims, move |u| {
                        u.release_lease(&r.task, &r.lineage, r.epoch)
                    })
                    .await
                    .unwrap();
                }
                "run-usage" | "run-nothing" => {
                    let mut first = record.clone();
                    if case == "run-usage" {
                        first.usage = Default::default();
                    }
                    finish_once(&sql, caller(), first).await.unwrap();
                }
                "release-usage" | "release-nothing" => {
                    sql.transaction(caller(), Lane::Entities, |u| {
                        let row = u.get(EntityKind::Run, "run")?.unwrap();
                        let Entity::Run(mut run) = row.entity else {
                            panic!()
                        };
                        run.status = RunStatus::Succeeded;
                        u.update(Entity::Run(run), row.revision)?;
                        Ok(())
                    })
                    .await
                    .unwrap();
                    if case == "release-nothing" {
                        record.usage = Default::default();
                    }
                }
                "unknown" => record.run = "missing-run".into(),
                "wrong-epoch" => record.epoch += 1,
                "earlier" => record.lineage = "earlier-synthetic".into(),
                "unallocated" => {
                    record.run = "unallocated".into();
                    sql.transaction(caller(), Lane::Entities, |u| {
                        let mut run = orch_core::test_support::make_run();
                        run.id = "unallocated".into();
                        run.task_id = "task".into();
                        run.agent_id = "agent".into();
                        run.attempt = 1;
                        u.create(Entity::Run(Box::new(run)))?;
                        Ok(())
                    })
                    .await
                    .unwrap();
                }
                _ => {}
            }
            let offline = OfflineDatabase::close(sql).await.unwrap();
            let before = offline.rows().unwrap();
            let (sql, control) = offline.reopen(StorageOptions::default()).unwrap();
            let storage = SettlementStorage {
                inner: sql.clone(),
                control,
                fault: if rollback {
                    CommitFault::RolledBackUnknown
                } else {
                    CommitFault::CommittedUnknown
                },
                closure: false,
                submissions: AtomicUsize::new(0),
                callbacks: Arc::new(AtomicUsize::new(0)),
                evidence: Default::default(),
                gate: None,
            };
            let result = finish_attempt(&storage, caller(), record).await;
            let no_effect = matches!(
                case,
                "run-nothing" | "unknown" | "wrong-epoch" | "earlier" | "unallocated"
            );
            let committed = !rollback || no_effect;
            assert_eq!(result.is_ok(), committed, "{case} rollback={rollback}");
            assert_eq!(*storage.evidence.lock().unwrap(), vec![committed], "{case}");
            assert_eq!(storage.callbacks.load(Ordering::SeqCst), 1);
            assert_eq!(storage.submissions.load(Ordering::SeqCst), 1);
            if let Ok(attempt) = result {
                assert!(
                    matches!(
                        (case, attempt.outcome),
                        ("whole", FinishOutcome::Finished(_))
                            | (
                                "run-outcome",
                                FinishOutcome::RunOnly {
                                    wrote: RunOnlyWrite::Outcome,
                                    ..
                                }
                            )
                            | (
                                "run-usage",
                                FinishOutcome::RunOnly {
                                    wrote: RunOnlyWrite::Usage,
                                    ..
                                }
                            )
                            | (
                                "run-nothing",
                                FinishOutcome::RunOnly {
                                    wrote: RunOnlyWrite::Nothing,
                                    ..
                                }
                            )
                            | (
                                "release-usage",
                                FinishOutcome::ReleasedOnly {
                                    wrote: RunOnlyWrite::Usage,
                                    ..
                                }
                            )
                            | (
                                "release-nothing",
                                FinishOutcome::ReleasedOnly {
                                    wrote: RunOnlyWrite::Nothing,
                                    ..
                                }
                            )
                            | ("unknown", FinishOutcome::Refused(FinishRefusal::UnknownRun))
                            | (
                                "wrong-epoch" | "unallocated",
                                FinishOutcome::Refused(FinishRefusal::NotTheClaim)
                            )
                            | (
                                "earlier",
                                FinishOutcome::Refused(FinishRefusal::EarlierLineage)
                            )
                    ),
                    "classification {case}"
                );
            }
            let offline = OfflineDatabase::close(sql).await.unwrap();
            let after = offline.rows().unwrap();
            assert_eq!(
                before == after,
                rollback || no_effect,
                "{case} rollback={rollback}"
            );
            eprintln!(
                "EVIDENCE case={case} rollback={rollback} answer={committed} before={before:#?} after={after:#?}"
            );
            let (sql, _) = offline.reopen(StorageOptions::default()).unwrap();
            assert_eq!(
                OfflineDatabase::close(sql).await.unwrap().rows().unwrap(),
                after
            );
        }
    }
}

#[tokio::test]
async fn permanent_closure_protects_missing_reassigned_and_newer_rows_on_three_adapters() {
    use orch_core::store::{
        StorageExt,
        leases::{ClaimOutcome, NewLease},
    };
    for kind in ["memory", "file", "sqlite"] {
        for case in [
            "owned",
            "task-deleted",
            "agent-deleted",
            "task-reassigned",
            "agent-reassigned",
            "newer-claim",
            "preparing",
            "ended",
            "missing-lease",
            "wrong-epoch",
            "unbound",
        ] {
            let f = Fixture::new(kind).await;
            let mut record = seed(f.storage.as_ref()).await;
            let old = record.clone();
            f.storage
                .transaction(caller(), Lane::Entities, move |u| {
                    match case {
                        "task-deleted" | "agent-deleted" => {
                            let (kind, id) = if case == "task-deleted" {
                                (EntityKind::Task, "task")
                            } else {
                                (EntityKind::Agent, "agent")
                            };
                            let row = u.get(kind, id)?.unwrap();
                            u.delete(kind, id, row.revision)?;
                        }
                        "task-reassigned" => {
                            let row = u.get(EntityKind::Task, "task")?.unwrap();
                            let Entity::Task(mut task) = row.entity else {
                                panic!()
                            };
                            task.assignee = Some("other".into());
                            u.update(Entity::Task(task), row.revision)?;
                        }
                        "agent-reassigned" => {
                            let row = u.get(EntityKind::Agent, "agent")?.unwrap();
                            let Entity::Agent(mut agent) = row.entity else {
                                panic!()
                            };
                            agent.current_task = Some("other".into());
                            u.update(Entity::Agent(agent), row.revision)?;
                        }
                        "newer-claim" | "missing-lease" => {
                            u.release_lease("task", &old.lineage, old.epoch)?;
                            if case == "newer-claim" {
                                assert!(matches!(
                                    u.claim_lease(
                                        &NewLease {
                                            task: "task".into(),
                                            agent: "agent".into(),
                                            run: "new-run".into()
                                        },
                                        0
                                    )?,
                                    ClaimOutcome::Granted(_)
                                ));
                            }
                        }
                        "preparing" | "ended" => {
                            let row = u.get(EntityKind::Run, "run")?.unwrap();
                            let Entity::Run(mut run) = row.entity else {
                                panic!()
                            };
                            run.status = if case == "ended" {
                                RunStatus::Succeeded
                            } else {
                                RunStatus::Preparing
                            };
                            u.update(Entity::Run(run), row.revision)?;
                        }
                        "unbound" => {
                            let mut run = orch_core::test_support::make_run();
                            run.id = "unbound".into();
                            run.task_id = "task".into();
                            run.agent_id = "agent".into();
                            run.attempt = 1;
                            u.create(Entity::Run(Box::new(run)))?;
                        }
                        _ => {}
                    }
                    Ok(())
                })
                .await
                .unwrap();
            if case == "wrong-epoch" {
                record.epoch += 1;
            }
            if case == "unbound" {
                record.run = "unbound".into();
            }
            let before = f.storage.read(caller()).await.unwrap();
            let task = before.get(EntityKind::Task, "task").await.unwrap();
            let agent = before.get(EntityKind::Agent, "agent").await.unwrap();
            let lease = before.read_lease("task").await.unwrap();
            let run = before.get(EntityKind::Run, &record.run).await.unwrap();
            drop(before);
            let sp = spool(&f).await;
            let storage: Arc<dyn Storage> = if matches!(case, "wrong-epoch" | "unbound") {
                f.storage.clone()
            } else {
                Scripted::new(f.storage.clone(), 2)
            };
            let owner = Owner::new(storage, sp.clone(), caller(), record.lineage.clone());
            assert_eq!(
                owner.submit(record.clone()).await,
                Ok(Disposition::Closed),
                "{kind} {case}"
            );
            assert_eq!(
                sp.traverse(&FinishTraversal::default())
                    .await
                    .unwrap()
                    .pending,
                0
            );
            let after = f.storage.read(caller()).await.unwrap();
            // The exact lease still closes its own pair after a reassignment.
            let related = matches!(
                case,
                "owned" | "preparing" | "missing-lease" | "task-reassigned"
            );
            if related {
                assert!(
                    matches!(after.get(EntityKind::Task,"task").await.expect("read task").expect("task row").entity,Entity::Task(t) if t.status==TaskStatus::Cancelled && (case != "task-reassigned" || t.assignee.as_deref() == Some("other")))
                );
                assert!(
                    matches!(after.get(EntityKind::Agent,"agent").await.unwrap().unwrap().entity,Entity::Agent(a) if a.status==orch_domain::AgentStatus::Idle && a.current_task.is_none())
                );
            } else {
                assert_eq!(
                    after.get(EntityKind::Task, "task").await.unwrap(),
                    task,
                    "{kind} {case}"
                );
                assert_eq!(
                    after.get(EntityKind::Agent, "agent").await.unwrap(),
                    agent,
                    "{kind} {case}"
                );
            }
            if matches!(case, "newer-claim" | "wrong-epoch" | "unbound") {
                assert_eq!(
                    after.read_lease("task").await.unwrap(),
                    lease,
                    "{kind} {case}"
                );
            } else {
                assert_eq!(after.read_lease("task").await.unwrap(), None);
            }
            if case == "ended" {
                assert_eq!(after.get(EntityKind::Run, &record.run).await.unwrap(), run);
            } else {
                assert!(
                    matches!(after.get(EntityKind::Run,&record.run).await.unwrap().unwrap().entity,Entity::Run(r) if r.status==RunStatus::Cancelled)
                );
            }
            assert_eq!(after.read_totals().await.unwrap(), ProjectTotals::default());
            assert_eq!(after.read_retry("task").await.unwrap(), None);
            assert_eq!(after.read_run_result(&record.run).await.unwrap(), None);
            drop(after);
            owner.shutdown().await.unwrap();
            if let Some(sql) = &f.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn unrepresentable_finish_uses_permanent_closure_but_a_no_result_finish_commits() {
    for kind in ["memory", "file", "sqlite"] {
        for result in [false, true] {
            let f = Fixture::new(kind).await;
            let mut r = seed(f.storage.as_ref()).await;
            r.outcome.error = None;
            if !result {
                r.result = None;
            }
            let sp = spool(&f).await;
            // A pre-limit oversized claim can still trigger this error.
            // SQLite finish tests exercise the persisted legacy representation.
            let storage: Arc<dyn Storage> = if result {
                Scripted::new(f.storage.clone(), 6)
            } else {
                f.storage.clone()
            };
            let owner = Owner::new(storage, sp.clone(), caller(), r.lineage.clone());
            assert_eq!(
                owner.submit(r.clone()).await,
                Ok(if result {
                    Disposition::Closed
                } else {
                    Disposition::Committed
                }),
                "{kind} result={result}"
            );
            let view = f.storage.read(caller()).await.unwrap();
            assert_eq!(view.read_totals().await.unwrap().runs, u64::from(!result));
            assert_eq!(view.read_lease("task").await.unwrap(), None);
            assert_eq!(view.read_run_result(&r.run).await.unwrap(), None);
            assert!(
                matches!(view.get(EntityKind::Run,&r.run).await.unwrap().unwrap().entity,Entity::Run(run) if run.status==if result {RunStatus::Cancelled} else {RunStatus::Failed})
            );
            assert_eq!(
                sp.traverse(&FinishTraversal::default())
                    .await
                    .unwrap()
                    .pending,
                0
            );
            drop(view);
            owner.shutdown().await.unwrap();
            if let Some(sql) = &f.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn concurrent_duplicate_finish_cannot_spawn_a_second_worker_for_the_owned_record() {
    let f = Fixture::new("memory").await;
    let r = seed(f.storage.as_ref()).await;
    let storage = Scripted::new(f.storage.clone(), 3);
    let owner = Owner::new(
        storage.clone(),
        spool(&f).await,
        caller(),
        r.lineage.clone(),
    );
    let worker = owner.clone();
    let first_record = r.clone();
    let first = tokio::spawn(async move { worker.submit(first_record).await });
    storage.entered.notified().await;
    let worker = owner.clone();
    let second = tokio::spawn(async move { worker.submit(r).await });
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    assert!(
        second.is_finished(),
        "duplicate must be refused without waiting behind its own writer"
    );
    assert_eq!(second.await.unwrap(), Err(owner::Failure::Full));
    storage.release.notify_one();
    assert_eq!(first.await.unwrap(), Ok(Disposition::Committed));
    assert_eq!(storage.calls.load(Ordering::SeqCst), 1);
    assert_eq!(owner.report().await.active, 0);
    owner.recover().await.unwrap();
    assert!(owner.recover().await.unwrap().claims_allowed());
    owner.shutdown().await.unwrap();
}

struct FailedClosure {
    inner: Arc<dyn Storage>,
    calls: AtomicUsize,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}
#[async_trait::async_trait]
impl Storage for FailedClosure {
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
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            self.inner.write_daemon_owned(c, l, w, e).await
        } else {
            self.entered.notify_one();
            // Hold the first failing closure call until the test has raised the
            // stop, so no retry interval can elapse between the failure and it.
            if n == 1 {
                self.release.notified().await;
            }
            Err(StoreError::Backend(orch_core::Error::other(
                "opaque closure failure",
            )))
        }
    }
}
#[tokio::test]
async fn failed_closure_keeps_record_through_stop_then_reopens_to_shared_closure() {
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let mut r = seed(f.storage.as_ref()).await;
        r.policy.retry = None; // InvalidFinish in the real callback; closure required.
        let sp = spool(&f).await;
        let wrapped = Arc::new(FailedClosure {
            inner: f.storage.clone(),
            calls: Default::default(),
            entered: Default::default(),
            release: Default::default(),
        });
        let owner = Owner::new(wrapped.clone(), sp.clone(), caller(), r.lineage.clone());
        let worker = owner.clone();
        let original = r.clone();
        let finish = tokio::spawn(async move { worker.submit(original).await });
        wrapped.entered.notified().await;
        assert_eq!(
            sp.traverse(&FinishTraversal::default())
                .await
                .unwrap()
                .pending,
            1
        );
        assert!(!owner.report().await.claims_allowed());
        // `shutdown` raises the stop before its first await, so the stop is
        // standing while the failing closure call is still held. The owner then
        // meets it before any retry wait, whatever the wall clock does.
        let (stopped, ()) = tokio::join!(owner.shutdown(), async {
            tokio::task::yield_now().await;
            wrapped.release.notify_one();
        });
        stopped.unwrap();
        assert_eq!(finish.await.unwrap(), Err(owner::Failure::Stopped));
        assert_eq!(wrapped.calls.load(Ordering::SeqCst), 2);
        let (storage, sql): (Arc<dyn Storage>, _) = match kind {
            "sqlite" => {
                let offline = orch_infra::sqlite::test_support::OfflineDatabase::close(
                    f.sqlite.as_ref().unwrap().clone(),
                )
                .await
                .unwrap();
                let (sql, _) = offline
                    .reopen(orch_infra::sqlite::StorageOptions::default())
                    .unwrap();
                (Arc::new(sql.clone()), Some(sql))
            }
            "file" => (
                Arc::new(orch_infra::storage::v2::FileStorage::new(
                    f.root.path().join("file"),
                )),
                None,
            ),
            _ => (f.storage.clone(), None),
        };
        let owner = Owner::new(storage.clone(), sp.clone(), caller(), r.lineage);
        owner.recover().await.unwrap();
        assert!(owner.recover().await.unwrap().claims_allowed());
        assert_eq!(
            sp.traverse(&FinishTraversal::default())
                .await
                .unwrap()
                .pending,
            0
        );
        let view = storage.read(caller()).await.unwrap();
        assert!(
            matches!(view.get(EntityKind::Run,"run").await.unwrap().unwrap().entity,Entity::Run(r) if r.status==RunStatus::Cancelled)
        );
        assert_eq!(view.read_lease("task").await.unwrap(), None);
        assert_eq!(view.read_totals().await.unwrap(), ProjectTotals::default());
        assert_eq!(
            view.read_run_usage("run").await.unwrap(),
            Some(Default::default())
        );
        assert_eq!(view.read_retry("task").await.unwrap(), None);
        drop(view);
        owner.shutdown().await.unwrap();
        if let Some(sql) = sql {
            sql.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn accepted_queue_cancellation_drains_publication_and_reports_only_unspooled_stop_loss() {
    use orch_core::store::{StorageExt, leases::ClaimedRunOutcome};
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let template = seed(f.storage.as_ref()).await;
        let mut records = vec![template.clone()];
        for n in 1..=32 {
            let mut r = template.clone();
            r.run = format!("run-{n}");
            r.task = format!("task-{n}");
            r.agent = format!("agent-{n}");
            let next = r.clone();
            let lease = f
                .storage
                .transaction(caller(), Lane::Entities, move |u| {
                    let mut t = orch_core::test_support::make_task();
                    t.id = next.task.clone();
                    t.status = TaskStatus::InProgress;
                    t.assignee = Some(next.agent.clone());
                    t.attempts = 1;
                    t.max_attempts = 3;
                    u.create(Entity::Task(Box::new(t)))?;
                    let mut a = orch_core::test_support::make_agent();
                    a.id = next.agent.clone();
                    a.status = orch_domain::AgentStatus::Running;
                    a.current_task = Some(next.task.clone());
                    u.create(Entity::Agent(Box::new(a)))?;
                    let mut run = orch_core::test_support::make_run();
                    run.id = next.run;
                    run.task_id = next.task;
                    run.agent_id = next.agent;
                    run.attempt = 1;
                    run.status = RunStatus::Running;
                    let ClaimedRunOutcome::Granted { lease, .. } =
                        u.allocate_claimed_run(run, 0)?
                    else {
                        panic!()
                    };
                    Ok(lease)
                })
                .await
                .unwrap();
            r.lineage = lease.lineage;
            r.epoch = lease.epoch;
            records.push(r);
        }
        let sp = spool(&f).await;
        let storage = Scripted::new(f.storage.clone(), 3);
        let owner = Owner::new(storage.clone(), sp.clone(), caller(), template.lineage);
        let worker = owner.clone();
        let r = records[0].clone();
        let mut waiters = vec![tokio::spawn(async move { worker.submit(r).await })];
        storage.entered.notified().await;
        for r in records.iter().take(32).skip(1).cloned() {
            let worker = owner.clone();
            waiters.push(tokio::spawn(async move { worker.submit(r).await }));
        }
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while owner.report().await.active != 32 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            owner.submit(records[32].clone()).await,
            Err(owner::Failure::Full)
        );
        // The first file is synced. The serialized workers still own the
        // other queued observations in memory, plus the refused observation.
        assert_eq!(owner.unsafe_finishes().await.len(), 32);
        assert!(owner.unsafe_finishes().await.contains(&records[32].run));
        for w in waiters {
            w.abort();
            assert!(w.await.unwrap_err().is_cancelled());
        }
        let worker = owner.clone();
        let stop = tokio::spawn(async move { worker.shutdown().await });
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(
            !stop.is_finished(),
            "stop cannot cancel the admitted writer"
        );
        storage.release.notify_one();
        let report = stop.await.unwrap().unwrap();
        assert_eq!(report.active, 0);
        assert_eq!(storage.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            sp.traverse(&FinishTraversal::default())
                .await
                .unwrap()
                .pending,
            31
        );
        assert_eq!(owner.unsafe_finishes().await, vec![records[32].run.clone()]);
        let next = Owner::new(
            f.storage.clone(),
            sp.clone(),
            caller(),
            records[0].lineage.clone(),
        );
        next.recover().await.unwrap();
        assert!(next.recover().await.unwrap().claims_allowed());
        assert_eq!(
            sp.traverse(&FinishTraversal::default())
                .await
                .unwrap()
                .pending,
            0
        );
        let view = f.storage.read(caller()).await.unwrap();
        assert_eq!(view.read_totals().await.unwrap().runs, 32);
        assert!(view.read_lease(&records[32].task).await.unwrap().is_some());
        drop(view);
        // The one refused, unspooled observation is explicitly listed as stop
        // loss; R41 closes that unfinished run instead of inventing its result.
        close_ended(f.storage.as_ref(), caller(), records[32].clone())
            .await
            .unwrap();
        next.shutdown().await.unwrap();
        if let Some(sql) = &f.sqlite {
            sql.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn corrupted_full_error_is_checked_before_any_consumer_callback_or_partial_outcome() {
    for kind in ["memory", "file", "sqlite"] {
        for damage in ["missing", "size", "hash", "utf8"] {
            let f = Fixture::new(kind).await;
            let r = seed(f.storage.as_ref()).await;
            let sp = spool(&f).await;
            sp.persist(r.clone()).await.unwrap();
            let objects = f.root.path().join("finish-data/spool/error-blobs/objects");
            let files: Vec<_> = std::fs::read_dir(objects)
                .unwrap()
                .map(|e| e.unwrap().path())
                .collect();
            assert_eq!(files.len(), 1);
            let path = &files[0];
            match damage {
                "missing" => std::fs::remove_file(path).unwrap(),
                "size" => std::fs::write(path, b"short").unwrap(),
                _ => {
                    let mut bytes = std::fs::read(path).unwrap();
                    bytes[0] = if damage == "utf8" { 0xff } else { b'a' };
                    std::fs::write(path, bytes).unwrap();
                }
            }
            let before = f.storage.read(caller()).await.unwrap();
            let run = before.get(EntityKind::Run, "run").await.unwrap();
            let task = before.get(EntityKind::Task, "task").await.unwrap();
            let agent = before.get(EntityKind::Agent, "agent").await.unwrap();
            let leases = before.read_leases().await.unwrap();
            drop(before);
            // Do not republish: the live observation could repair a missing
            // object. Startup has only the retained record and damaged bytes.
            let storage = Scripted::new(f.storage.clone(), 0);
            let owner = Owner::new(storage.clone(), sp.clone(), caller(), r.lineage);
            owner.recover().await.unwrap();
            let report = owner.recover().await.unwrap();
            assert!(!report.claims_allowed());
            assert!(report.recovery_required);
            assert_eq!(report.terminal_removed, 0);
            assert_eq!(
                sp.traverse(&FinishTraversal::default())
                    .await
                    .unwrap()
                    .pending,
                1
            );
            assert_eq!(storage.calls.load(Ordering::SeqCst), 0);
            let view = f.storage.read(caller()).await.unwrap();
            assert_eq!(view.get(EntityKind::Run, "run").await.unwrap(), run);
            assert_eq!(view.get(EntityKind::Task, "task").await.unwrap(), task);
            assert_eq!(view.get(EntityKind::Agent, "agent").await.unwrap(), agent);
            assert_eq!(view.read_leases().await.unwrap(), leases);
            assert_eq!(view.read_totals().await.unwrap(), ProjectTotals::default());
            assert_eq!(view.read_run_result("run").await.unwrap(), None);
            drop(view);
            owner.shutdown().await.unwrap();
            if let Some(sql) = &f.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

fn relative_files(root: &std::path::Path) -> std::collections::BTreeSet<std::path::PathBuf> {
    fn visit(
        root: &std::path::Path,
        here: &std::path::Path,
        files: &mut std::collections::BTreeSet<std::path::PathBuf>,
    ) {
        for entry in std::fs::read_dir(here).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                visit(root, &entry.path(), files);
            } else {
                files.insert(entry.path().strip_prefix(root).unwrap().to_owned());
            }
        }
    }
    let mut files = Default::default();
    visit(root, root, &mut files);
    files
}

struct PublicationGate {
    inner: Arc<dyn FinishSpool>,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}
#[async_trait::async_trait]
impl FinishSpool for PublicationGate {
    async fn persist(&self, r: FinishRecord) -> port_result::Result<()> {
        self.inner.persist(r).await?;
        self.entered.notify_one();
        self.release.notified().await;
        Ok(())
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
        self.inner.select_exact(r).await
    }
}
#[tokio::test]
async fn cancelled_publication_keeps_drain_watermark_and_gaps_for_restart_before_lease_release() {
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let r = seed(f.storage.as_ref()).await;
        let sp = spool(&f).await;
        let gated = Arc::new(PublicationGate {
            inner: sp.clone(),
            entered: Default::default(),
            release: Default::default(),
        });
        let owner = Owner::new(
            f.storage.clone(),
            gated.clone(),
            caller(),
            r.lineage.clone(),
        );
        let mut collector = super::collector::Collector::default();
        for n in 0..300 {
            collector
                .push(orch_domain::RunEvent {
                    timestamp: "2026-01-01T00:00:00.000Z".into(),
                    event_type: orch_domain::RunEventType::AgentOutput,
                    data: serde_json::json!(n),
                })
                .unwrap();
        }
        let worker = owner.clone();
        let record = r.clone();
        let waiter = tokio::spawn(async move { worker.submit_collected(record, collector).await });
        gated.entered.notified().await;
        waiter.abort();
        assert!(waiter.await.unwrap_err().is_cancelled());
        let selected = sp
            .traverse(&FinishTraversal::default())
            .await
            .unwrap()
            .entry
            .unwrap()
            .unwrap();
        assert!(
            matches!(selected.record(),crate::container::finish_spool::port::StoredFinish::V2(r) if r.last_event_number==Some(300) && r.event_gaps==vec![(0,44)])
        );
        drop(selected);
        let view = f.storage.read(caller()).await.unwrap();
        assert!(view.read_lease("task").await.unwrap().is_some());
        let events = view.read_events("run", 0, 1000).await.unwrap();
        assert_eq!(events.len(), 256);
        assert_eq!(
            (events.first().unwrap().seq, events.last().unwrap().seq),
            (45, 300)
        );
        let gaps = view.read_event_gaps("run").await.unwrap();
        assert_eq!(
            gaps,
            vec![orch_core::store::events::EventGap {
                after_seq: 0,
                dropped: 44
            }]
        );
        drop(view);
        let worker = owner.clone();
        let stop = tokio::spawn(async move { worker.shutdown().await });
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(!stop.is_finished());
        gated.release.notify_one();
        stop.await.unwrap().unwrap();
        assert_eq!(
            sp.traverse(&FinishTraversal::default())
                .await
                .unwrap()
                .pending,
            1
        );
        let (storage, sql): (Arc<dyn Storage>, _) = match kind {
            "sqlite" => {
                let offline = orch_infra::sqlite::test_support::OfflineDatabase::close(
                    f.sqlite.as_ref().unwrap().clone(),
                )
                .await
                .unwrap();
                let (sql, _) = offline
                    .reopen(orch_infra::sqlite::StorageOptions::default())
                    .unwrap();
                (Arc::new(sql.clone()), Some(sql))
            }
            "file" => (
                Arc::new(orch_infra::storage::v2::FileStorage::new(
                    f.root.path().join("file"),
                )),
                None,
            ),
            _ => (f.storage.clone(), None),
        };
        let next = Owner::new(storage.clone(), sp.clone(), caller(), r.lineage);
        next.recover().await.unwrap();
        assert!(next.recover().await.unwrap().claims_allowed());
        let view = storage.read(caller()).await.unwrap();
        assert_eq!(view.read_events("run", 0, 1000).await.unwrap(), events);
        assert_eq!(view.read_event_gaps("run").await.unwrap(), gaps);
        assert_eq!(view.read_lease("task").await.unwrap(), None);
        assert_eq!(view.read_totals().await.unwrap().runs, 1);
        drop(view);
        next.shutdown().await.unwrap();
        if let Some(sql) = sql {
            sql.close().await.unwrap();
        }
    }
}

struct RetirementSpool {
    inner: Arc<dyn FinishSpool>,
    path: std::path::PathBuf,
    replacement: bool,
    fail: Arc<std::sync::atomic::AtomicBool>,
    publications: AtomicUsize,
}
struct RetirementSelection {
    inner: Arc<dyn SelectedFinish>,
    path: std::path::PathBuf,
    replacement: bool,
    fail: Arc<std::sync::atomic::AtomicBool>,
}
#[async_trait::async_trait]
impl SelectedFinish for RetirementSelection {
    fn record(&self) -> &crate::container::finish_spool::port::StoredFinish {
        self.inner.record()
    }
    async fn acknowledge(&self) -> port_result::Result<()> {
        if self.fail.swap(false, Ordering::SeqCst) {
            if self.replacement {
                std::fs::write(&self.path, b"damaged replacement").unwrap();
            } else {
                return Err(SpoolError::Unavailable);
            }
        }
        self.inner.acknowledge().await
    }
}
#[async_trait::async_trait]
impl FinishSpool for RetirementSpool {
    async fn persist(&self, r: FinishRecord) -> port_result::Result<()> {
        self.publications.fetch_add(1, Ordering::SeqCst);
        self.inner.persist(r).await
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
        Ok(self.inner.select_exact(r).await?.map(|inner| {
            Arc::new(RetirementSelection {
                inner,
                path: self.path.clone(),
                replacement: self.replacement,
                fail: self.fail.clone(),
            }) as Arc<dyn SelectedFinish>
        }))
    }
}
#[tokio::test]
async fn failed_or_replaced_conditional_retirement_never_resubmits_known_committed_finish() {
    for kind in ["memory", "file", "sqlite"] {
        for replacement in [false, true] {
            let f = Fixture::new(kind).await;
            let r = seed(f.storage.as_ref()).await;
            let sp = spool(&f).await;
            sp.persist(r.clone()).await.unwrap();
            let path = f
                .root
                .path()
                .join("finish-data/spool/finish")
                .join(orch_infra::data_dir::spool::finish_file_name("p", "run"));
            let bytes = std::fs::read(&path).unwrap();
            let faults = Arc::new(RetirementSpool {
                inner: sp.clone(),
                path: path.clone(),
                replacement,
                fail: Arc::new(true.into()),
                publications: AtomicUsize::new(0),
            });
            let storage = Scripted::new(f.storage.clone(), 0);
            let owner = Owner::new(storage.clone(), faults.clone(), caller(), r.lineage.clone());
            assert_eq!(
                owner.submit(r).await,
                Err(owner::Failure::Spool(if replacement {
                    SpoolError::Conflict
                } else {
                    SpoolError::Unavailable
                }))
            );
            assert!(path.exists());
            assert!(!owner.report().await.claims_allowed());
            assert_eq!(storage.calls.load(Ordering::SeqCst), 1);
            if replacement {
                assert_eq!(std::fs::read(&path).unwrap(), b"damaged replacement");
                assert_eq!(
                    owner.recover().await.unwrap_err(),
                    owner::Failure::Spool(SpoolError::Conflict)
                );
                assert_eq!(storage.calls.load(Ordering::SeqCst), 1);
                // Explicit operator restoration of the original recovery facts.
                std::fs::write(&path, &bytes).unwrap();
            }
            owner.recover().await.unwrap();
            assert!(owner.recover().await.unwrap().claims_allowed());
            assert!(!path.exists());
            assert_eq!(storage.calls.load(Ordering::SeqCst), 1);
            assert_eq!(owner.report().await.removed, 1);
            assert_eq!(
                faults.publications.load(Ordering::SeqCst),
                1,
                "settled replay must only acknowledge the exact record"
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
            if let Some(sql) = &f.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn terminal_outcomes_explicit_overrides_accounting_and_cleanup_replay_once_on_memory() {
    check_terminal_outcomes("memory").await;
}

#[tokio::test]
async fn terminal_outcomes_explicit_overrides_accounting_and_cleanup_replay_once_on_file() {
    check_terminal_outcomes("file").await;
}

#[tokio::test]
async fn terminal_outcomes_explicit_overrides_accounting_and_cleanup_replay_once_on_sqlite() {
    check_terminal_outcomes("sqlite").await;
}

async fn check_terminal_outcomes(kind: &str) {
    for outcome in [
        RunStatus::Succeeded,
        RunStatus::Failed,
        RunStatus::TimedOut,
        RunStatus::Cancelled,
    ] {
        for exhausted in [false, true] {
            for local in [false, true] {
                for override_status in [
                    None,
                    Some(TaskStatus::Review),
                    Some(TaskStatus::Done),
                    Some(TaskStatus::Failed),
                    Some(TaskStatus::Cancelled),
                ] {
                    let f = Fixture::new(kind).await;
                    let mut r = seed(f.storage.as_ref()).await;
                    r.outcome.status = outcome;
                    r.outcome.error = None;
                    r.policy.max_attempts = if exhausted { 1 } else { 3 };
                    if exhausted {
                        r.policy.retry = None;
                    }
                    r.policy.local_accounting = local;
                    r.policy.remove_workspace = true;
                    r.policy.completion_override = override_status;
                    // Retained records of the earlier spool format carry no
                    // decision; only that recovery route may read them.
                    r.policy.decision = None;
                    let expected = override_status.unwrap_or(if outcome == RunStatus::Succeeded {
                        TaskStatus::Review
                    } else if outcome == RunStatus::Cancelled {
                        TaskStatus::Cancelled
                    } else if exhausted {
                        TaskStatus::Failed
                    } else {
                        TaskStatus::Retrying
                    });
                    let sp = spool(&f).await;
                    let owner =
                        Owner::new(f.storage.clone(), sp.clone(), caller(), r.lineage.clone());
                    // Retained recovery and ordinary delivery share evaluation.
                    sp.persist(r.clone()).await.unwrap();
                    owner.recover().await.unwrap();
                    assert!(owner.recover().await.unwrap().claims_allowed());
                    let view = f.storage.read(caller()).await.unwrap();
                    let Entity::Task(task) = view
                        .get(EntityKind::Task, "task")
                        .await
                        .unwrap()
                        .unwrap()
                        .entity
                    else {
                        panic!()
                    };
                    assert_eq!(
                        task.status, expected,
                        "{kind} {outcome:?} {override_status:?}"
                    );
                    let Entity::Agent(agent) = view
                        .get(EntityKind::Agent, "agent")
                        .await
                        .unwrap()
                        .unwrap()
                        .entity
                    else {
                        panic!()
                    };
                    assert_eq!(agent.status, orch_domain::AgentStatus::Idle);
                    assert_eq!(agent.current_task, None);
                    assert_eq!(agent.stats.total_runs, u64::from(local));
                    assert_eq!(agent.stats.total_runtime_ms, if local { 13 } else { 0 });
                    assert_eq!(
                        agent.stats.tasks_completed,
                        u64::from(local && outcome == RunStatus::Succeeded)
                    );
                    assert_eq!(
                        agent.stats.tasks_failed,
                        u64::from(local && outcome != RunStatus::Succeeded)
                    );
                    assert_eq!(
                        view.read_retry("task").await.unwrap().is_some(),
                        expected == TaskStatus::Retrying
                    );
                    let intents = view.read_pending_intents(0, 100).await.unwrap();
                    assert_eq!(intents.len(), 1);
                    assert!(
                        matches!(&intents[0].payload,orch_core::store::intents::IntentPayload::WorkspaceRemove {task} if task=="task")
                    );
                    let totals = view.read_totals().await.unwrap();
                    assert_eq!(totals.runs, 1);
                    assert_eq!(
                        totals.tasks_completed,
                        u64::from(outcome == RunStatus::Succeeded)
                    );
                    assert_eq!(
                        totals.tasks_failed,
                        u64::from(expected == TaskStatus::Failed)
                    );
                    assert_eq!(totals.tokens_input, Some(0));
                    assert_eq!(totals.tokens_output, None);
                    drop(view);
                    // The same retained record, redelivered, settles once.
                    sp.persist(r).await.unwrap();
                    owner.recover().await.unwrap();
                    assert!(owner.recover().await.unwrap().claims_allowed());
                    let view = f.storage.read(caller()).await.unwrap();
                    assert_eq!(view.read_totals().await.unwrap(), totals);
                    assert_eq!(view.read_pending_intents(0, 100).await.unwrap(), intents);
                    drop(view);
                    owner.shutdown().await.unwrap();
                    if let Some(sql) = &f.sqlite {
                        sql.close().await.unwrap();
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn closed_real_writer_keeps_finish_reports_error_and_reopens_before_recovery_admission() {
    use orch_infra::sqlite::{StorageOptions, test_support::OfflineDatabase};
    let (_root, data, sql, _) = synthetic_sqlite();
    let r = seed(&sql).await;
    let offline = OfflineDatabase::close(sql).await.unwrap();
    let before = offline.rows().unwrap();
    let (closed, _) = offline.reopen(StorageOptions::default()).unwrap();
    let offline = OfflineDatabase::close(closed.clone()).await.unwrap();
    let sp = finish_spool::open(data).await.unwrap();
    let storage = Scripted::new(Arc::new(closed.clone()), 0);
    let owner = Owner::new(storage.clone(), sp.clone(), caller(), r.lineage.clone());
    let worker = owner.clone();
    let record = r.clone();
    let waiter = tokio::spawn(async move { worker.submit(record).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while storage.calls.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let report = owner.shutdown().await.unwrap();
    assert_eq!(report.last_error, Some(owner::Failure::Stopped));
    assert!(!report.claims_allowed());
    assert_eq!(waiter.await.unwrap(), Err(owner::Failure::Stopped));
    assert_eq!(
        sp.traverse(&FinishTraversal::default())
            .await
            .unwrap()
            .pending,
        1
    );
    assert!(owner.unsafe_finishes().await.is_empty());
    assert_eq!(offline.rows().unwrap(), before);
    let (sql, _) = offline.reopen(StorageOptions::default()).unwrap();
    let next = Owner::new(Arc::new(sql.clone()), sp.clone(), caller(), r.lineage);
    assert!(!next.report().await.claims_allowed());
    next.recover().await.unwrap();
    assert!(next.recover().await.unwrap().claims_allowed());
    assert_eq!(
        sql.read(caller())
            .await
            .unwrap()
            .read_totals()
            .await
            .unwrap()
            .runs,
        1
    );
    next.shutdown().await.unwrap();
    sql.close().await.unwrap();
}

#[tokio::test]
async fn success_policy_flags_survive_capture_and_replay_but_never_authorize_done() {
    for kind in ["memory", "file", "sqlite"] {
        for autonomous in [false, true] {
            for remote in [false, true] {
                for approval in [
                    None,
                    Some(orch_domain::ApprovalPolicy::Auto),
                    Some(orch_domain::ApprovalPolicy::Suggest),
                    Some(orch_domain::ApprovalPolicy::Manual),
                ] {
                    for replay in [false, true] {
                        let f = Fixture::new(kind).await;
                        let mut r = seed(f.storage.as_ref()).await;
                        r.outcome.status = RunStatus::Succeeded;
                        r.outcome.error = None;
                        r.outcome.error_kind = None;
                        r.policy.task_autonomous = autonomous;
                        r.policy.remote_controlled = remote;
                        r.policy.approval_policy = approval;
                        r.policy.local_accounting = !remote;
                        assert_eq!(r.policy.completion_override, None);
                        let sp = spool(&f).await;
                        sp.persist(r.clone()).await.unwrap();
                        let selected = sp.select_exact(r.clone()).await.unwrap().unwrap();
                        assert!(
                            matches!(selected.record(),crate::container::finish_spool::port::StoredFinish::V2(saved) if saved.as_ref()==&r)
                        );
                        if !replay {
                            selected.acknowledge().await.unwrap();
                        }
                        drop(selected);
                        let owner =
                            Owner::new(f.storage.clone(), sp.clone(), caller(), r.lineage.clone());
                        if replay {
                            owner.recover().await.unwrap();
                            owner.recover().await.unwrap();
                        } else {
                            assert_eq!(owner.submit(r.clone()).await, Ok(Disposition::Committed));
                        }
                        let view = f.storage.read(caller()).await.unwrap();
                        assert!(
                            matches!(view.get(EntityKind::Task,"task").await.unwrap().unwrap().entity,Entity::Task(t) if t.status==TaskStatus::Review)
                        );
                        assert!(
                            matches!(view.get(EntityKind::Run,"run").await.unwrap().unwrap().entity,Entity::Run(run) if run.status==RunStatus::Succeeded)
                        );
                        assert_eq!(
                            view.read_run_usage("run").await.unwrap(),
                            Some(r.usage.clone())
                        );
                        let totals = view.read_totals().await.unwrap();
                        assert_eq!(totals.runs, 1);
                        assert_eq!(view.read_lease("task").await.unwrap(), None);
                        drop(view);
                        assert_eq!(owner.submit(r).await, Ok(Disposition::Committed));
                        assert_eq!(
                            f.storage
                                .read(caller())
                                .await
                                .unwrap()
                                .read_totals()
                                .await
                                .unwrap(),
                            totals
                        );
                        owner.shutdown().await.unwrap();
                        if let Some(sql) = &f.sqlite {
                            sql.close().await.unwrap();
                        }
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn invalid_completion_override_is_refused_before_accepting_or_mutating_the_observation() {
    for kind in ["memory", "file", "sqlite"] {
        for invalid in [
            TaskStatus::Todo,
            TaskStatus::InProgress,
            TaskStatus::Retrying,
        ] {
            let f = Fixture::new(kind).await;
            let mut r = seed(f.storage.as_ref()).await;
            r.outcome.status = RunStatus::Succeeded;
            r.policy.completion_override = Some(invalid);
            let before = f.storage.read(caller()).await.unwrap();
            let run = before.get(EntityKind::Run, "run").await.unwrap();
            let task = before.get(EntityKind::Task, "task").await.unwrap();
            let agent = before.get(EntityKind::Agent, "agent").await.unwrap();
            let leases = before.read_leases().await.unwrap();
            drop(before);
            let sp = spool(&f).await;
            let owner = Owner::new(f.storage.clone(), sp.clone(), caller(), r.lineage.clone());
            assert_eq!(owner.submit(r).await, Err(owner::Failure::Invalid));
            assert_eq!(owner.report().await.active, 0);
            assert!(owner.unsafe_finishes().await.is_empty());
            assert_eq!(
                sp.traverse(&FinishTraversal::default())
                    .await
                    .unwrap()
                    .pending,
                0
            );
            let after = f.storage.read(caller()).await.unwrap();
            assert_eq!(after.get(EntityKind::Run, "run").await.unwrap(), run);
            assert_eq!(after.get(EntityKind::Task, "task").await.unwrap(), task);
            assert_eq!(after.get(EntityKind::Agent, "agent").await.unwrap(), agent);
            assert_eq!(after.read_leases().await.unwrap(), leases);
            assert_eq!(after.read_totals().await.unwrap(), ProjectTotals::default());
            drop(after);
            owner.shutdown().await.unwrap();
            if let Some(sql) = &f.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn cancellation_during_real_unknown_evidence_keeps_record_until_finish_or_closure_settles() {
    use orch_infra::sqlite::{StorageOptions, test_support::*};
    for closure in [false, true] {
        for rollback in [false, true] {
            let (_root, data, sql, _) = synthetic_sqlite();
            let mut r = seed(&sql).await;
            if closure {
                r.policy.retry = None;
                r.usage = Default::default();
                r.outcome.tokens = None;
            }
            let offline = OfflineDatabase::close(sql).await.unwrap();
            let before = offline.rows().unwrap();
            let (sql, control) = offline.reopen(StorageOptions::default()).unwrap();
            let gate = Arc::new(EvidenceGate {
                entered: Default::default(),
                release: Default::default(),
            });
            let storage = Arc::new(SettlementStorage {
                inner: sql.clone(),
                control,
                fault: if rollback {
                    CommitFault::RolledBackUnknown
                } else {
                    CommitFault::CommittedUnknown
                },
                closure,
                submissions: Default::default(),
                callbacks: Arc::new(Default::default()),
                evidence: Default::default(),
                gate: Some(gate.clone()),
            });
            let sp = finish_spool::open(data).await.unwrap();
            let owner = Owner::new(storage.clone(), sp.clone(), caller(), r.lineage.clone());
            let worker = owner.clone();
            let record = r.clone();
            let waiter = tokio::spawn(async move { worker.submit(record).await });
            gate.entered.notified().await;
            assert_eq!(storage.callbacks.load(Ordering::SeqCst), 1);
            assert_eq!(owner.report().await.removed, 0);
            assert!(!owner.report().await.claims_allowed());
            assert_eq!(
                sp.traverse(&FinishTraversal::default())
                    .await
                    .unwrap()
                    .pending,
                1
            );
            waiter.abort();
            assert!(waiter.await.unwrap_err().is_cancelled());
            assert_eq!(
                storage.submissions.load(Ordering::SeqCst),
                1 + usize::from(closure)
            );
            assert!(storage.evidence.lock().unwrap().is_empty());
            gate.release.notify_one();
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while owner.report().await.active != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(
                storage.callbacks.load(Ordering::SeqCst),
                1 + usize::from(rollback)
            );
            assert_eq!(*storage.evidence.lock().unwrap(), vec![!rollback]);
            assert_eq!(owner.report().await.removed, 1);
            assert_eq!(
                sp.traverse(&FinishTraversal::default())
                    .await
                    .unwrap()
                    .pending,
                0
            );
            owner.shutdown().await.unwrap();
            let offline = OfflineDatabase::close(sql).await.unwrap();
            let after = offline.rows().unwrap();
            assert_ne!(after, before);
            eprintln!(
                "CANCEL_UNKNOWN closure={closure} rollback={rollback} before={before:#?} after={after:#?}"
            );
            let (sql, _) = offline.reopen(StorageOptions::default()).unwrap();
            let next = Owner::new(Arc::new(sql.clone()), sp.clone(), caller(), r.lineage);
            assert!(next.recover().await.unwrap().claims_allowed());
            next.shutdown().await.unwrap();
            assert_eq!(
                OfflineDatabase::close(sql).await.unwrap().rows().unwrap(),
                after
            );
        }
    }
}

#[tokio::test]
async fn authorized_override_cannot_escape_stale_or_reassigned_claim_guards() {
    use orch_core::store::{StorageExt, leases::ClaimedRunOutcome};
    for kind in ["memory", "file", "sqlite"] {
        for case in [
            "current",
            "released",
            "newer",
            "reassigned",
            "earlier",
            "wrong-epoch",
        ] {
            for replay in [false, true] {
                let f = Fixture::new(kind).await;
                let mut r = seed(f.storage.as_ref()).await;
                r.outcome.status = RunStatus::Succeeded;
                r.outcome.error = None;
                // A synthetic prior decision authorizes Done only for this exact
                // project/task/run/attempt. It grants no claim ownership.
                r.policy.completion_override = Some(TaskStatus::Done);
                r.policy.decision = Some(DecisionContext::ExplicitOverride);
                let original_lineage = r.lineage.clone();
                let old = r.clone();
                f.storage
                    .transaction(caller(), Lane::Entities, move |u| {
                        if matches!(case, "released" | "newer") {
                            u.release_lease("task", &old.lineage, old.epoch)?;
                            if case == "newer" {
                                let mut next = orch_core::test_support::make_run();
                                next.id = "newer".into();
                                next.task_id = "task".into();
                                next.agent_id = "agent".into();
                                next.attempt = 2;
                                next.status = RunStatus::Running;
                                assert!(matches!(
                                    u.allocate_claimed_run(next, 0)?,
                                    ClaimedRunOutcome::Granted { .. }
                                ));
                            }
                        }
                        if case == "reassigned" {
                            let row = u.get(EntityKind::Task, "task")?.unwrap();
                            let Entity::Task(mut task) = row.entity else {
                                panic!()
                            };
                            task.assignee = Some("other".into());
                            u.update(Entity::Task(task), row.revision)?;
                        }
                        Ok(())
                    })
                    .await
                    .unwrap();
                if case == "earlier" {
                    r.lineage = "earlier-synthetic".into();
                }
                if case == "wrong-epoch" {
                    r.epoch += 1;
                }
                let current = if case == "earlier" {
                    original_lineage
                } else {
                    r.lineage.clone()
                };
                let before = f.storage.read(caller()).await.unwrap();
                let task = before.get(EntityKind::Task, "task").await.unwrap();
                let agent = before.get(EntityKind::Agent, "agent").await.unwrap();
                let lease = before.read_lease("task").await.unwrap();
                let run = before.get(EntityKind::Run, "run").await.unwrap();
                let newer = before.get(EntityKind::Run, "newer").await.unwrap();
                drop(before);
                let sp = spool(&f).await;
                let owner = Owner::new(f.storage.clone(), sp.clone(), caller(), current);
                if replay {
                    sp.persist(r.clone()).await.unwrap();
                    owner.recover().await.unwrap();
                    owner.recover().await.unwrap();
                } else {
                    owner.submit(r.clone()).await.unwrap();
                }
                let view = f.storage.read(caller()).await.unwrap();
                assert_eq!(view.get(EntityKind::Run, "newer").await.unwrap(), newer);
                if case == "current" {
                    assert!(
                        matches!(view.get(EntityKind::Task,"task").await.unwrap().unwrap().entity,Entity::Task(t) if t.status==TaskStatus::Done)
                    );
                    assert_eq!(view.read_totals().await.unwrap().runs, 1);
                } else if case == "reassigned" {
                    assert!(
                        matches!(view.get(EntityKind::Task,"task").await.expect("read task").expect("task row").entity,Entity::Task(t) if t.status==TaskStatus::Review && t.assignee.as_deref()==Some("other"))
                    );
                    assert!(
                        matches!(view.get(EntityKind::Agent,"agent").await.expect("read agent").expect("agent row").entity,Entity::Agent(a) if a.status==orch_domain::AgentStatus::Idle && a.current_task.is_none())
                    );
                    assert_eq!(view.read_lease("task").await.expect("read lease"), None);
                    assert_eq!(view.read_totals().await.expect("read totals").runs, 1);
                } else {
                    assert_eq!(view.get(EntityKind::Task, "task").await.unwrap(), task);
                    assert_eq!(view.get(EntityKind::Agent, "agent").await.unwrap(), agent);
                    assert_eq!(view.read_totals().await.unwrap(), ProjectTotals::default());
                }
                if matches!(case, "newer" | "earlier" | "wrong-epoch") {
                    assert_eq!(view.read_lease("task").await.unwrap(), lease);
                }
                if case == "earlier" {
                    assert_eq!(view.get(EntityKind::Run, "run").await.unwrap(), run);
                    assert!(!owner.report().await.claims_allowed());
                } else if case == "wrong-epoch" {
                    assert!(
                        matches!(view.get(EntityKind::Run,"run").await.unwrap().unwrap().entity,Entity::Run(run) if run.status==RunStatus::Cancelled)
                    );
                } else {
                    assert!(
                        matches!(view.get(EntityKind::Run,"run").await.unwrap().unwrap().entity,Entity::Run(run) if run.status==RunStatus::Succeeded)
                    );
                }
                drop(view);
                owner.shutdown().await.unwrap();
                if let Some(sql) = &f.sqlite {
                    sql.close().await.unwrap();
                }
            }
        }
    }
}

async fn unified_storage(
    kind: &str,
) -> (
    tempfile::TempDir,
    Arc<orch_infra::data_dir::DataDir>,
    Arc<dyn Storage>,
    Option<orch_infra::sqlite::SqliteStorage>,
) {
    let (root, data, sql, _) = synthetic_sqlite();
    if kind == "sqlite" {
        return (root, data, Arc::new(sql.clone()), Some(sql));
    }
    sql.close().await.unwrap();
    let storage: Arc<dyn Storage> = if kind == "file" {
        Arc::new(orch_infra::storage::v2::FileStorage::new(
            root.path().join("data/file"),
        ))
    } else {
        Arc::new(orch_core::store::fake::FakeStorage::default())
    };
    (root, data, storage, None)
}
#[tokio::test]
async fn seven_id_unified_data_inventory_matches_finish_control_and_preserves_every_outside_entry()
{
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
            for replay in [false, true] {
                let (root, data, storage, sql) = unified_storage(kind).await;
                let r = super::tests::seed_named(storage.as_ref(), project, run).await;
                let c = Caller {
                    project: project.into(),
                    ..caller()
                };
                let sp = finish_spool::open(data).await.unwrap();
                let outside = root.path().join("outside-canary");
                std::fs::write(&outside, b"outside stays exact").unwrap();
                let meta = std::fs::metadata(&outside).unwrap();
                let before = (
                    meta.ino(),
                    meta.mode(),
                    meta.len(),
                    meta.mtime(),
                    meta.mtime_nsec(),
                    meta.ctime(),
                    meta.ctime_nsec(),
                );
                let root_entries: std::collections::BTreeSet<_> = std::fs::read_dir(root.path())
                    .unwrap()
                    .map(|e| e.unwrap().file_name())
                    .collect();
                if replay {
                    sp.persist(r.clone()).await.unwrap();
                }
                let owner = Owner::new(storage.clone(), sp.clone(), c.clone(), r.lineage.clone());
                if replay {
                    owner.recover().await.unwrap();
                    owner.recover().await.unwrap();
                } else {
                    assert_eq!(owner.submit(r.clone()).await, Ok(Disposition::Committed));
                }
                owner.shutdown().await.unwrap();
                // A real no-spool finish supplies only the adapter's permitted
                // durable files; the production lifecycle may add exactly the
                // content-addressed error object, never an identifier path.
                let (control_root, control_data, control, control_sql) =
                    unified_storage(kind).await;
                let control_record = super::tests::seed_named(control.as_ref(), project, run).await;
                let _control_spool = finish_spool::open(control_data).await.unwrap();
                finish_once(control.as_ref(), c.clone(), control_record)
                    .await
                    .unwrap();
                if let Some(sql) = &control_sql {
                    sql.close().await.unwrap();
                }
                if let Some(sql) = &sql {
                    sql.close().await.unwrap();
                }
                let mut expected = relative_files(&control_root.path().join("data"));
                let hash =
                    orch_infra::blob::BlobHash::of(r.outcome.error.as_ref().unwrap().as_bytes());
                expected.insert(std::path::PathBuf::from(format!(
                    "spool/error-blobs/objects/{hash}"
                )));
                assert_eq!(
                    relative_files(&root.path().join("data")),
                    expected,
                    "{kind} replay={replay} project={project:?} run={run:?}"
                );
                assert_eq!(std::fs::read(&outside).unwrap(), b"outside stays exact");
                let meta = std::fs::metadata(&outside).unwrap();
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
                let after: std::collections::BTreeSet<_> = std::fs::read_dir(root.path())
                    .unwrap()
                    .map(|e| e.unwrap().file_name())
                    .collect();
                assert_eq!(after, root_entries);
            }
        }
    }
}

#[tokio::test]
async fn legacy_success_without_policy_facts_never_manufactures_approval_or_ordinary_finish() {
    use orch_infra::data_dir::{confined::ConfinedDir, spool as disk};
    for kind in ["memory", "file", "sqlite"] {
        let (root, data, storage, sql) = unified_storage(kind).await;
        let r = seed(storage.as_ref()).await;
        let sp = finish_spool::open(data).await.unwrap();
        let disk = disk::FinishSpool::open(&ConfinedDir::open(&root.path().join("data")).unwrap())
            .unwrap();
        disk.write(&disk::FinishRecord {
            project: r.project.clone(),
            run: r.run.clone(),
            lineage: r.lineage.clone(),
            epoch: r.epoch,
            status: RunStatus::Succeeded,
            finished_at: r.outcome.finished_at.clone(),
            result: r.result.clone().map(disk::FinishResult::Inline),
            usage: None,
            last_event_number: None,
        })
        .unwrap();
        let path = root
            .path()
            .join("data/spool/finish")
            .join(disk::finish_file_name("p", "run"));
        let bytes = std::fs::read(&path).unwrap();
        let before = storage.read(caller()).await.unwrap();
        let task = before.get(EntityKind::Task, "task").await.unwrap();
        let run = before.get(EntityKind::Run, "run").await.unwrap();
        let agent = before.get(EntityKind::Agent, "agent").await.unwrap();
        let leases = before.read_leases().await.unwrap();
        drop(before);
        for _ in 0..2 {
            let owner = Owner::new(storage.clone(), sp.clone(), caller(), r.lineage.clone());
            owner.recover().await.unwrap();
            let report = owner.recover().await.unwrap();
            assert!(report.recovery_required);
            assert!(!report.claims_allowed());
            assert_eq!(report.removed, 0);
            assert_eq!(std::fs::read(&path).unwrap(), bytes);
            let selected = sp
                .traverse(&FinishTraversal::default())
                .await
                .unwrap()
                .entry
                .unwrap()
                .unwrap();
            assert!(matches!(
                selected.record(),
                crate::container::finish_spool::port::StoredFinish::Legacy { .. }
            ));
            drop(selected);
            owner.shutdown().await.unwrap();
        }
        let after = storage.read(caller()).await.unwrap();
        assert_eq!(after.get(EntityKind::Task, "task").await.unwrap(), task);
        assert_eq!(after.get(EntityKind::Run, "run").await.unwrap(), run);
        assert_eq!(after.get(EntityKind::Agent, "agent").await.unwrap(), agent);
        assert_eq!(after.read_leases().await.unwrap(), leases);
        assert_eq!(after.read_totals().await.unwrap(), ProjectTotals::default());
        assert_eq!(after.read_run_result("run").await.unwrap(), None);
        drop(after);
        if let Some(sql) = sql {
            sql.close().await.unwrap();
        }
    }
}

struct PanickedWriter {
    inner: Arc<dyn Storage>,
}
#[async_trait::async_trait]
impl Storage for PanickedWriter {
    async fn read(&self, c: Caller) -> Result<Box<dyn ReadSnapshot>> {
        self.inner.read(c).await
    }
    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> Result<()> {
        panic!("ordinary write")
    }
    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        panic!("synthetic writer join failure before callback")
    }
}
#[tokio::test]
async fn panicked_owned_writer_reports_a_drained_failure_and_retains_finish_for_recovery() {
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let r = seed(f.storage.as_ref()).await;
        let sp = spool(&f).await;
        let storage = Arc::new(PanickedWriter {
            inner: f.storage.clone(),
        });
        let owner = Owner::new(storage, sp.clone(), caller(), r.lineage.clone());
        assert_eq!(owner.submit(r.clone()).await, Err(owner::Failure::Stopped));
        assert_eq!(owner.shutdown().await.unwrap_err(), owner::Failure::Stopped);
        let report = owner.report().await;
        assert!(report.failed);
        assert_eq!(report.active, 0);
        assert!(!report.claims_allowed());
        assert_eq!(
            sp.traverse(&FinishTraversal::default())
                .await
                .unwrap()
                .pending,
            1
        );
        let view = f.storage.read(caller()).await.unwrap();
        assert_eq!(view.read_totals().await.unwrap(), ProjectTotals::default());
        assert!(view.read_lease("task").await.unwrap().is_some());
        assert!(
            matches!(view.get(EntityKind::Run,"run").await.unwrap().unwrap().entity,Entity::Run(run) if run.status==RunStatus::Running)
        );
        drop(view);
        let next = Owner::new(f.storage.clone(), sp.clone(), caller(), r.lineage);
        assert!(!next.report().await.claims_allowed());
        next.recover().await.unwrap();
        assert!(next.recover().await.unwrap().claims_allowed());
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
        next.shutdown().await.unwrap();
        if let Some(sql) = &f.sqlite {
            sql.close().await.unwrap();
        }
    }
}

async fn consumer_rows(storage: &dyn Storage) -> String {
    let v = storage.read(caller()).await.unwrap();
    format!(
        "{:?}",
        (
            v.get(EntityKind::Run, "run").await.unwrap(),
            v.get(EntityKind::Task, "task").await.unwrap(),
            v.get(EntityKind::Agent, "agent").await.unwrap(),
            v.read_leases().await.unwrap(),
            v.read_run_usage("run").await.unwrap(),
            v.read_run_result("run").await.unwrap(),
            v.read_totals().await.unwrap(),
            v.read_retry("task").await.unwrap(),
            v.read_pending_intents(0, 100).await.unwrap(),
            v.read_events("run", 0, 1000).await.unwrap(),
            v.read_event_gaps("run").await.unwrap()
        )
    )
}
fn reference_bytes(
    root: &std::path::Path,
) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
    relative_files(root)
        .into_iter()
        .map(|p| {
            let bytes = std::fs::read(root.join(&p)).unwrap();
            (p, bytes)
        })
        .collect()
}
#[tokio::test]
async fn native_reference_restore_and_reopen_preserve_both_readable_earlier_dispositions() {
    use orch_infra::data_dir::{confined::ConfinedDir, spool as disk};
    for kind in ["memory", "file"] {
        for v2 in [false, true] {
            let (root, data, unused, _) = synthetic_sqlite();
            unused.close().await.unwrap();
            let memory = Arc::new(orch_core::store::fake::FakeStorage::default());
            let file = Arc::new(orch_infra::storage::v2::FileStorage::new(
                root.path().join("reference"),
            ));
            let mut storage: Arc<dyn Storage> = if kind == "file" {
                file.clone()
            } else {
                memory.clone()
            };
            let r = seed(storage.as_ref()).await;
            let sp = finish_spool::open(data).await.unwrap();
            if v2 {
                sp.persist(r.clone()).await.unwrap();
            } else {
                disk::FinishSpool::open(&ConfinedDir::open(&root.path().join("data")).unwrap())
                    .unwrap()
                    .write(&disk::FinishRecord {
                        project: r.project.clone(),
                        run: r.run.clone(),
                        lineage: r.lineage.clone(),
                        epoch: r.epoch,
                        status: r.outcome.status,
                        finished_at: r.outcome.finished_at.clone(),
                        result: None,
                        usage: None,
                        last_event_number: None,
                    })
                    .unwrap();
            }
            if kind == "file" {
                file.restore_to_lineage("restored-reference").await.unwrap();
            } else {
                memory.restore_to_lineage("restored-reference").await;
            }
            let before = consumer_rows(storage.as_ref()).await;
            let file_before = if kind == "file" {
                Some(reference_bytes(&root.path().join("reference")))
            } else {
                None
            };
            for _ in 0..2 {
                if kind == "file" {
                    storage = Arc::new(orch_infra::storage::v2::FileStorage::new(
                        root.path().join("reference"),
                    ));
                }
                let owner = Owner::new(
                    storage.clone(),
                    sp.clone(),
                    caller(),
                    "restored-reference".into(),
                );
                owner.recover().await.unwrap();
                let report = owner.recover().await.unwrap();
                assert!(!report.claims_allowed());
                assert_eq!(report.removed, 0);
                assert_eq!(
                    sp.traverse(&FinishTraversal::default())
                        .await
                        .unwrap()
                        .pending,
                    1
                );
                owner.shutdown().await.unwrap();
                assert_eq!(consumer_rows(storage.as_ref()).await, before);
                if let Some(bytes) = &file_before {
                    assert_eq!(&reference_bytes(&root.path().join("reference")), bytes);
                }
            }
            let mut recovery = r.clone();
            recovery.lineage = "restored-reference".into();
            close_ended(storage.as_ref(), caller(), recovery)
                .await
                .unwrap();
            let closed = consumer_rows(storage.as_ref()).await;
            let closed_bytes = if kind == "file" {
                Some(reference_bytes(&root.path().join("reference")))
            } else {
                None
            };
            if kind == "file" {
                storage = Arc::new(orch_infra::storage::v2::FileStorage::new(
                    root.path().join("reference"),
                ));
            }
            let owner = Owner::new(
                storage.clone(),
                sp.clone(),
                caller(),
                "restored-reference".into(),
            );
            owner.recover().await.unwrap();
            assert!(owner.recover().await.unwrap().claims_allowed());
            assert_eq!(owner.report().await.removed, 1);
            assert_eq!(
                sp.traverse(&FinishTraversal::default())
                    .await
                    .unwrap()
                    .pending,
                0
            );
            owner.shutdown().await.unwrap();
            assert_eq!(consumer_rows(storage.as_ref()).await, closed);
            if let Some(bytes) = closed_bytes {
                assert_eq!(reference_bytes(&root.path().join("reference")), bytes);
            }
        }
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn native_adapter_start_records_the_real_child_before_release_and_finishes_or_replays_once_on_memory()
 {
    check_native_lifecycle("memory").await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn native_adapter_start_records_the_real_child_before_release_and_finishes_or_replays_once_on_file()
 {
    check_native_lifecycle("file").await;
}

// SQLite runs the same scenario groups as separate tests, so that each has its
// own time limit. A group added to `check_native_lifecycle` needs a test here.

#[cfg(target_os = "linux")]
#[tokio::test]
async fn native_owned_runtime_settles_every_dispatch_shape_once_on_sqlite() {
    super::super::coordinator::tests::native_owned_runtime("sqlite").await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn native_mailbox_faults_keep_the_original_prompt_and_replay_unchanged_on_sqlite() {
    super::super::coordinator::tests::regressions::mailbox_cases("sqlite").await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn native_completion_regressions_settle_failure_cancel_criteria_and_merge_on_sqlite() {
    super::super::coordinator::tests::regressions::completion_cases("sqlite").await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn native_restart_regressions_renew_or_fence_the_original_child_on_sqlite() {
    super::super::coordinator::tests::regressions::restart_cases().await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn native_adapter_start_records_the_real_child_before_release_and_finishes_or_replays_once_on_sqlite()
 {
    check_native_adapter_start("sqlite").await;
}

#[cfg(target_os = "linux")]
async fn check_native_lifecycle(kind: &str) {
    use super::super::coordinator::tests::{native_owned_runtime, regressions};

    native_owned_runtime(kind).await;
    regressions::mailbox_cases(kind).await;
    regressions::completion_cases(kind).await;
    check_native_adapter_start(kind).await;
}

#[cfg(target_os = "linux")]
async fn check_native_adapter_start(kind: &str) {
    use super::super::start::{self, AdapterLifecycleOutcome, PreparedAdapterLaunch};
    use crate::container::finish_spool::port::FinishPolicy;
    use crate::container::held_launch::tests::{factory_for, params, real};
    use futures::StreamExt;
    use orch_core::process::{HeldEntry, HeldProcessManager, NoopSpawnAdmission, SpawnAdmission};
    use orch_core::store::{Revision, StorageExt};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use tokio_util::sync::CancellationToken;

    for replay in [false, true] {
        let f = Fixture::new(kind).await;
        f.storage
            .transaction(caller(), Lane::Entities, |u| {
                let mut task = orch_core::test_support::make_task();
                task.id = "task".into();
                task.status = TaskStatus::Todo;
                task.assignee = None;
                task.attempts = 0;
                task.max_attempts = 3;
                u.create(Entity::Task(Box::new(task)))?;
                let mut agent = orch_core::test_support::make_agent();
                agent.id = "agent".into();
                agent.adapter = "shell".into();
                agent.status = orch_domain::AgentStatus::Idle;
                agent.current_task = None;
                u.create(Entity::Agent(Box::new(agent)))?;
                for n in 0..3 {
                    u.put_retry(&orch_core::store::retries::Retry {
                        task: format!("t{n}"),
                        attempt: 1,
                        due_at: n,
                        error: "abc".into(),
                    })?;
                }
                Ok(())
            })
            .await
            .unwrap();
        let root = tempfile::tempdir().unwrap();
        let (manager, work, _seal) = real(root.path());
        let factory = factory_for(
            Arc::new(orch_infra::process::SystemProcessManager),
            manager.clone(),
            1,
        );
        let token = CancellationToken::new();
        let observed = Arc::new(Mutex::new(None));
        let held_observation = observed.clone();
        let mut input = params(root.path());
        input.prompt = "native prompt é".repeat(6000);
        let prompt = input.prompt.clone();
        input.cancel = token.clone();
        input.config.command = Some("printf x >> marker; printf real-output".into());
        let storage = f.storage.as_ref();
        let path = root.path();
        let consumed = Arc::new(AtomicUsize::new(0));
        let count = consumed.clone();
        let scratch = f.scratch.clone();
        let prepared_scratch = f.scratch.clone();
        let result = start::start_adapter_lifecycle(
            start::StartContext {
            owned: false,
                storage,
                caller: caller(),
                scratch: f.scratch.clone(),
                diagnostic_limit: 2,
                cancellation: token,
            },
            start::StartRequest {
                selection: crate::orchestrator::claim_v2::ClaimRequest {
                    task_id: "task".into(), task_revision: Revision::ONE,
                    agent_id: "agent".into(), agent_revision: Revision::ONE,
                    run_id: "run".into(), now_ms: 1000,
                },
                explicit: false, key: "synthetic-native-start-1".into(),
                request_sha256: "a".repeat(64),
            },
            NoopSpawnAdmission.reserve().await,
            move |reader| {
                assert_eq!(crate::container::diagnostic_fixture::available(&scratch), 61);
                let mut bytes = Vec::new();
                reader.read_to_end(&mut bytes).unwrap();
                assert_eq!(bytes.len() % 33, 0);
                count.fetch_add(bytes.len() / 33, Ordering::SeqCst);
                Ok(())
            },
            |mut prepared| async move {
                assert_eq!(consumed.load(Ordering::SeqCst), 3);
                assert_eq!(crate::container::diagnostic_fixture::available(&prepared_scratch), 64);
                let launch = factory.start("shell", input, prepared.admission.take().unwrap())?
                    .hold(HeldEntry::SharedRoot(path)).await?;
                *held_observation.lock().unwrap() = Some(launch.child().identity().clone());
                assert!(!path.join("marker").exists());
                let view = storage.read(caller()).await?;
                let row = view.get(EntityKind::Run, "run").await?.unwrap();
                assert!(matches!(row.entity, Entity::Run(r) if r.status == RunStatus::Preparing && r.pid.is_none() && r.process_start.is_none()));
                Ok(PreparedAdapterLaunch {
                    prepared, launch,
                    publication: start::HeldPublication {
            branch: None,
                        prompt: "native prompt é".repeat(6000),
                        workspace_display: path.display().to_string(), events: vec![],
                    },
                })
            },
            manager.clone(),
        ).await.unwrap();
        let AdapterLifecycleOutcome::Released(started) = result else {
            panic!("not started")
        };
        let start::AdapterStart {
            run,
            lease,
            mut supervised,
            ..
        } = *started;
        let identity = observed.lock().unwrap().clone().unwrap();
        let Entity::Run(running) = &run.entity else {
            panic!("run")
        };
        assert_eq!(running.pid, Some(identity.pid));
        assert_eq!(
            running.process_start.as_deref(),
            Some(identity.start.as_str())
        );
        assert_eq!(running.prompt, prompt);
        let view = storage.read(caller()).await.unwrap();
        assert_eq!(
            view.get(EntityKind::Run, "run").await.unwrap().unwrap(),
            run
        );
        drop(view);
        eprintln!(
            "NATIVE_PROMPT_DURABLE kind={kind} replay={replay} exact_identity=true prompt_bytes={} revision={:?}",
            prompt.len(),
            run.revision
        );
        let mut collector = collector::Collector::default();
        let mut output = String::new();
        while let Some(event) = supervised.handle.events.next().await {
            let event = event.unwrap();
            output.push_str(&event.data.to_string());
            collector
                .push(orch_domain::RunEvent {
                    timestamp: event.timestamp,
                    event_type: event.kind.to_run_event_type(),
                    data: event.data,
                })
                .unwrap();
        }
        supervised.reap().await.unwrap();
        assert!(output.contains("real-output"));
        assert_eq!(std::fs::read(path.join("marker")).unwrap(), b"x");
        assert!(manager.observe(identity.pid).unwrap().is_none());
        assert!(work.is_idle());
        let record = FinishRecord {
            project: "p".into(),
            run: "run".into(),
            task: "task".into(),
            agent: "agent".into(),
            lineage: lease.lineage.clone(),
            epoch: lease.epoch,
            outcome: RunOutcome {
                status: RunStatus::Succeeded,
                finished_at: "1970-01-01T00:00:02.000Z".into(),
                error: None,
                error_kind: None,
                tokens: None,
            },
            result: Some("native summary".into()),
            usage: orch_core::RunUsage::default(),
            last_event_number: None,
            event_gaps: vec![],
            policy: FinishPolicy {
                decision: Some(DecisionContext::Ordinary),
                attempt: 1,
                max_attempts: 3,
                task_autonomous: false,
                remote_controlled: false,
                approval_policy: None,
                completion_override: None,
                local_accounting: true,
                runtime_ms: 1000,
                remove_workspace: false,
                now_ms: 2000,
                retry: None,
            },
        };
        let sp = spool(&f).await;
        let owner = Owner::new(
            f.storage.clone(),
            sp.clone(),
            caller(),
            lease.lineage.clone(),
        );
        if replay {
            let mut record = record;
            collector.drain(storage, caller(), &mut record).await;
            sp.persist(record).await.unwrap();
            let report = owner.recover().await.unwrap();
            // Retirement changes the inventory. The next pass must prove
            // stable exhaustion before the normal caller admits work.
            assert!(!report.claims_allowed(), "native replay {kind}: {report:?}");
            assert_eq!(report.removed, 1);
            assert!(owner.recover().await.unwrap().claims_allowed());
        } else {
            assert!(owner.recover().await.unwrap().claims_allowed());
            assert_eq!(
                owner.submit_collected(record, collector).await,
                Ok(Disposition::Committed)
            );
        }
        let view = storage.read(caller()).await.unwrap();
        let finished = view.get(EntityKind::Run, "run").await.unwrap().unwrap();
        assert!(matches!(finished.entity, Entity::Run(r) if r.status == RunStatus::Succeeded));
        assert!(view.read_lease("task").await.unwrap().is_none());
        let totals = view.read_totals().await.unwrap();
        drop(view);
        owner.shutdown().await.unwrap();
        let restarted = Owner::new(f.storage.clone(), sp, caller(), lease.lineage);
        assert!(restarted.recover().await.unwrap().claims_allowed());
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
        assert_eq!(std::fs::read(path.join("marker")).unwrap(), b"x");
        restarted.shutdown().await.unwrap();
        eprintln!(
            "NATIVE_START_FINISH kind={kind} replay={replay} marker=1 identity=true prompt=true reaped=true"
        );
    }
}

#[path = "g2_tests.rs"]
mod g2_tests;
pub(in crate::orchestrator::lifecycle_v2) use g2_tests::{
    assert_b2_writer_exclusions, check_joined_h2,
};

#[tokio::test]
async fn uncertain_intent_only_finish_requires_the_exact_completed_row() {
    use orch_core::store::StorageExt;

    for rollback in [true, false] {
        let (_root, _data, sql, control) = synthetic_sqlite();
        let record = seed(&sql).await;
        let first = record.clone();
        let intent = sql
            .transaction(caller(), Lane::Entities, move |unit| {
                let intent = unit.add_intent(
                    &IntentPayload::ProcessStart {
                        run: first.run.clone(),
                    },
                    2,
                )?;
                let finish = evaluate(unit, &first)?;
                assert!(matches!(
                    unit.finish_run(&finish, first.policy.now_ms)?,
                    FinishOutcome::Finished(_)
                ));
                Ok(intent)
            })
            .await
            .expect("seed terminal run with pending start intent");
        let storage = SettlementStorage {
            inner: sql.clone(),
            control,
            fault: if rollback {
                CommitFault::RolledBackUnknown
            } else {
                CommitFault::CommittedUnknown
            },
            closure: false,
            submissions: AtomicUsize::new(0),
            callbacks: Arc::new(AtomicUsize::new(0)),
            evidence: Default::default(),
            gate: None,
        };
        let result = finish_unit(
            &storage,
            caller(),
            record.clone(),
            false,
            Some(intent.clone()),
        )
        .await;
        assert_eq!(
            *storage.evidence.lock().expect("evidence log"),
            vec![!rollback]
        );
        assert_eq!(result.is_ok(), !rollback);
        let view = sql.read(caller()).await.expect("read durable state");
        let mut expected = intent.clone();
        if !rollback {
            expected.done_at = Some(record.policy.now_ms);
        }
        assert_eq!(
            view.read_intent(intent.id).await.expect("read intent"),
            Some(expected)
        );
        drop(view);
        if rollback {
            let result = finish_unit(
                &storage,
                caller(),
                record.clone(),
                false,
                Some(intent.clone()),
            )
            .await
            .expect("retry without the fault");
            assert!(matches!(result, Submission::Settled(attempt)
                if matches!(attempt.outcome, FinishOutcome::RunOnly { wrote: RunOnlyWrite::Nothing, .. })));
            let view = sql.read(caller()).await.expect("read retried state");
            let mut expected = intent;
            expected.done_at = Some(record.policy.now_ms);
            assert_eq!(
                view.read_intent(expected.id).await.expect("read intent"),
                Some(expected)
            );
        }
        sql.close().await.expect("close SQLite");
    }
}

/// One claim's custody whose flush answers when the test says so.
struct GatedCustody {
    high: u64,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    confirms: bool,
}

#[async_trait::async_trait]
impl crate::orchestrator::collect::custody::ClaimCustody for GatedCustody {
    fn number(&mut self) -> Option<u64> {
        self.high += 1;
        Some(self.high)
    }

    fn submit(
        &mut self,
        _: crate::orchestrator::collect::custody::Handover,
    ) -> std::result::Result<(), Box<crate::orchestrator::collect::custody::Refused>> {
        Ok(())
    }

    fn seal(&mut self) -> Result<()> {
        Ok(())
    }

    async fn settled(&mut self) -> Result<()> {
        self.entered.notify_one();
        self.release.notified().await;
        if self.confirms {
            Ok(())
        } else {
            Err(StoreError::Backend(orch_core::Error::other(
                "synthetic writer refusal",
            )))
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Cutoff {
    Passed,
    DuringFlush,
    Open,
}

/// An ordinary finish that already holds its gate, over one retained line that
/// no flush has confirmed yet.
async fn gated_finish_over_unsettled_custody(cutoff: Cutoff, confirms: bool, publication: usize) {
    use crate::orchestrator::collect::custody::{CustodyBudget, CustodyInventory};
    use crate::orchestrator::lifecycle_v2::coordinator::FinishGate;
    use crate::orchestrator::lifecycle_v2::finish::collector::Collector;
    use orch_core::store::{events::EventGap, leases::Lease};
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::StorageOptions;

    let root = tempfile::tempdir().expect("invented project");
    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic".into(),
    };
    let path = root.path().join("data");
    let data = Arc::new(DataDir::acquire(&path, &holder).expect("data dir"));
    let sqlite = Arc::new(
        SqliteStorage::open(data.clone(), StorageOptions::default()).expect("SQLite fixture"),
    );
    let record = seed(sqlite.as_ref()).await;
    let spool = Arc::new(FaultSpool {
        inner: crate::container::finish_spool::open(data.clone())
            .await
            .expect("finish spool"),
        publication,
        persist_calls: AtomicUsize::new(0),
        exact_fail: AtomicUsize::new(0),
    });
    let owner = Owner::new(
        sqlite.clone(),
        spool.clone(),
        caller(),
        record.lineage.clone(),
    );
    let published = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = published.clone();
    *owner.finish_observer.lock().expect("observe finish") = Some(Box::new(move |event| {
        if let FinishEvent::Published(record) = event {
            observed.lock().expect("published records").push(record);
        }
    }));

    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let lease = Lease {
        task: record.task.clone(),
        agent: record.agent.clone(),
        run: record.run.clone(),
        lineage: record.lineage.clone(),
        epoch: record.epoch,
        expires_at: 0,
    };
    let mut collector = Collector::retaining(
        CustodyInventory::new(
            &caller(),
            &lease,
            &CustodyBudget::default(),
            0,
            Box::new(GatedCustody {
                high: 0,
                entered: entered.clone(),
                release: release.clone(),
                confirms,
            }),
        ),
        0,
    );
    collector
        .push(orch_domain::RunEvent {
            timestamp: "2026-01-01T00:00:00.000Z".into(),
            event_type: orch_domain::RunEventType::AgentOutput,
            data: serde_json::json!({ "text": "synthetic line" }),
        })
        .expect("retain one line");

    let arm = || {
        let now = tokio::time::Instant::now();
        sqlite.set_write_drain_deadline(now.into_std());
        owner.arm_shutdown(now);
    };
    if cutoff == Cutoff::Passed {
        arm();
        // A flush offered past the cutoff would be refused at once.
        release.notify_one();
    }
    let gate = Arc::new(FinishGate::for_test().await);
    let worker = owner.clone();
    let submitted = record.clone();
    let finish = tokio::spawn(async move {
        worker
            .submit_collected_gated(submitted, collector, &gate)
            .await
    });
    // Past the cutoff no new flush is admitted, so there is none to wait for.
    if cutoff != Cutoff::Passed {
        tokio::time::timeout(std::time::Duration::from_secs(30), entered.notified())
            .await
            .expect("the retained flush is admitted");
        if cutoff == Cutoff::DuringFlush {
            arm();
            assert!(!finish.is_finished(), "the admitted flush keeps its answer");
        }
        release.notify_one();
    }
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(30), finish)
        .await
        .expect("the finish ends")
        .expect("the finish waiter joins");

    if cutoff == Cutoff::Open {
        assert_eq!(outcome, Err(Failure::Storage));
        assert_eq!(spool.persist_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            owner.unsafe_finishes().await,
            std::slice::from_ref(&record.run)
        );
        owner.shutdown().await.expect("the finish owner joins");
        sqlite.close().await.expect("close private writer");
        return;
    }
    if publication == 1 {
        assert_eq!(outcome, Err(Failure::Spool(SpoolError::Unavailable)));
        assert_eq!(spool.persist_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            owner.unsafe_finishes().await,
            std::slice::from_ref(&record.run)
        );
        let report = owner.shutdown().await.expect("the finish owner joins");
        assert_eq!(report.unspooled, 1);
        sqlite.close().await.expect("close private writer");
        return;
    }

    assert_eq!(outcome, Ok(Disposition::RecoveryRequired));
    let lost = if confirms { vec![] } else { vec![(0, 1)] };
    let exact = {
        let published = published.lock().expect("published records");
        assert_eq!(published.len(), 1);
        assert_eq!(published[0].last_event_number, Some(1));
        assert_eq!(published[0].event_gaps, lost);
        published[0].clone()
    };
    assert!(
        spool
            .select_exact(exact)
            .await
            .expect("read the exact record with confirmed losses")
            .is_some()
    );
    assert!(owner.unsafe_finishes().await.is_empty());
    let report = owner.shutdown().await.expect("the finish owner joins");
    assert_eq!((report.pending, report.unspooled), (1, 0));
    drop(owner);
    drop(spool);
    sqlite.close().await.expect("close original writer");
    drop(sqlite);
    drop(data);

    let data = Arc::new(DataDir::acquire(&path, &holder).expect("reacquire data dir"));
    let sqlite = Arc::new(
        SqliteStorage::open(data.clone(), StorageOptions::default())
            .expect("reopen SQLite fixture"),
    );
    let spool = crate::container::finish_spool::open(data)
        .await
        .expect("reopen spool");
    let owner = Owner::new(sqlite.clone(), spool, caller(), record.lineage.clone());
    owner.recover().await.expect("apply the retained finish");
    let view = sqlite.read(caller()).await.expect("read recovered rows");
    assert_eq!(
        view.read_event_gaps(&record.run).await.expect("gap rows"),
        lost.iter()
            .map(|&(after_seq, dropped)| EventGap { after_seq, dropped })
            .collect::<Vec<_>>()
    );
    assert_eq!(view.read_lease(&record.task).await.expect("lease"), None);
    assert_eq!(view.read_totals().await.expect("totals").runs, 1);
    drop(view);
    owner.shutdown().await.expect("recovered owner ends");
    sqlite.close().await.expect("close recovered SQLite");
}

#[tokio::test]
async fn gated_finish_after_the_writer_cutoff_spools_unconfirmed_custody_as_loss() {
    gated_finish_over_unsettled_custody(Cutoff::Passed, false, 0).await;
}

#[tokio::test]
async fn gated_finish_spools_the_loss_of_a_flush_refused_across_the_cutoff() {
    gated_finish_over_unsettled_custody(Cutoff::DuringFlush, false, 0).await;
}

#[tokio::test]
async fn gated_finish_counts_no_loss_for_a_flush_confirmed_across_the_cutoff() {
    gated_finish_over_unsettled_custody(Cutoff::DuringFlush, true, 0).await;
}

#[tokio::test]
async fn gated_finish_names_the_run_when_its_cutoff_sync_fails() {
    gated_finish_over_unsettled_custody(Cutoff::DuringFlush, false, 1).await;
}

#[tokio::test]
async fn gated_finish_keeps_unconfirmed_custody_unpublished_while_the_writer_is_open() {
    gated_finish_over_unsettled_custody(Cutoff::Open, false, 0).await;
}

#[tokio::test]
async fn armed_gated_finish_spools_before_the_finish_serial_releases() {
    use super::collector::Collector;
    use crate::orchestrator::lifecycle_v2::coordinator::FinishGate;
    use orch_infra::sqlite::{StorageOptions, test_support::OfflineDatabase};
    use std::time::Duration;
    use tokio::time::Instant;

    let fixture = Fixture::new("sqlite").await;
    let record = seed(fixture.storage.as_ref()).await;
    let spool = spool(&fixture).await;
    let owner = Owner::new(
        fixture.storage.clone(),
        spool.clone(),
        caller(),
        record.lineage.clone(),
    );
    let (published, observed) = tokio::sync::oneshot::channel();
    let published = std::sync::Mutex::new(Some(published));
    *owner.finish_observer.lock().expect("observe publication") = Some(Box::new(move |event| {
        if let FinishEvent::Published(record) = event
            && let Some(published) = published.lock().expect("one publication witness").take()
        {
            let _ = published.send(record);
        }
    }));
    let serial = owner.hold_serial().await;
    let sqlite = fixture.sqlite.as_ref().expect("SQLite fixture").clone();
    let gate = Arc::new(FinishGate::for_test().await);
    let submit = owner.submit_collected_gated(record.clone(), Collector::default(), &gate);
    tokio::pin!(submit);
    assert!(
        futures::poll!(&mut submit).is_pending(),
        "admit a reaped finish before arming"
    );
    let cutoff = Instant::now();
    sqlite.set_write_drain_deadline(cutoff.into_std());
    owner.arm_shutdown(cutoff);
    let publication = tokio::select! {
        result = &mut submit => panic!("finish returned with serial held: {result:?}"),
        publication = tokio::time::timeout(Duration::from_secs(5), observed) => publication,
    };
    let exact = spool
        .select_exact(record.clone())
        .await
        .expect("read exact spool");
    drop(serial);
    assert_eq!(submit.await, Ok(Disposition::RecoveryRequired));
    assert_eq!(
        publication
            .expect("sync before serial releases")
            .expect("published"),
        record
    );
    assert!(exact.is_some());
    owner.shutdown().await.expect("finish owner joins");
    let offline = OfflineDatabase::close(sqlite)
        .await
        .expect("close original writer");
    let (sqlite, _) = offline
        .reopen(StorageOptions::default())
        .expect("reopen fixture");
    let next = Owner::new(
        Arc::new(sqlite.clone()),
        spool.clone(),
        caller(),
        record.lineage.clone(),
    );
    next.recover().await.expect("apply the synced finish");
    spool
        .persist(record.clone())
        .await
        .expect("redeliver the same finish");
    next.recover()
        .await
        .expect("recognize the committed finish");
    assert!(
        next.recover()
            .await
            .expect("verify the empty spool")
            .claims_allowed()
    );
    let view = sqlite.read(caller()).await.expect("read replayed finish");
    assert_eq!(view.read_totals().await.expect("exact accounting").runs, 1);
    assert_eq!(
        view.read_lease(&record.task).await.expect("released lease"),
        None
    );
    assert_eq!(
        view.read_run_usage(&record.run).await.expect("saved usage"),
        Some(record.usage),
    );
    drop(view);
    next.shutdown().await.expect("restart owner joins");
    sqlite.close().await.expect("close reopened writer");
}
