//! What a start does with the finish spool before R41 judges a run (R101, R129).
mod named;

use super::*;
use orch_core::store::{CommitEvidence, ReadSnapshot, WriteWork};

const EARLIER: &str = "earlier-synthetic-lineage";

pub(super) fn finish_dir(project: &Project) -> std::path::PathBuf {
    project.fixture.root.path().join("finish-data/spool/finish")
}

pub(super) fn finish_path(project: &Project, run: &str) -> std::path::PathBuf {
    finish_dir(project).join(finish_file_name("proj", run))
}

#[tokio::test]
async fn a_start_examines_the_whole_spool_past_a_retained_finish() {
    // One replay call examines 256 entries. A spool of exactly that many ends
    // the call before the traversal ends; a longer one leaves entries behind.
    for (sqlite, retained) in [(false, 255), (true, 257)] {
        eprintln!("sqlite={sqlite} retained={retained}");
        let project = Project::new(sqlite).await;
        // A name near the end of the traversal, with the retained files first.
        let n = (2..)
            .find(|n| finish_file_name("proj", &format!("r{n}")).starts_with('f'))
            .unwrap();
        let id = format!("r{n}");
        project.leased(1, RunStatus::Preparing, None, None).await;
        let record = project.leased(n, RunStatus::Running, None, None).await;
        let name = finish_file_name("proj", &id);
        // Another project's finish is retained without a storage call.
        for foreign in (0..)
            .map(|i| format!("foreign-{i}"))
            .filter(|run| finish_file_name("other", run) < name)
            .take(retained)
        {
            let mut other = record.clone();
            other.project = "other".into();
            other.run = foreign;
            project.spool.persist(other).await.unwrap();
        }
        project.spool.persist(record.clone()).await.unwrap();
        let project = project.restart().await;
        let owner = project.owner(project.spool.clone());

        let report = project.recover(&owner, &Processes::new(None)).await;

        assert_eq!(project.status(&id).await, record.outcome.status);
        assert!(!finish_path(&project, &id).exists());
        project.assert_ended(1).await;
        assert_eq!((report.pending, report.unexamined), (retained, 0));
        assert_eq!((report.removed, report.kept_runs), (1, 0));
        assert!(report.recovery_required && !report.claims_allowed());
        owner.shutdown().await.unwrap();
        project.close().await;
    }
}

/// Records whether a run's finish file was still there when its finish
/// had just committed.
struct SeenAtCommit {
    inner: Arc<dyn Storage>,
    run: String,
    path: std::path::PathBuf,
    present: Mutex<Vec<bool>>,
}

impl SeenAtCommit {
    async fn finished(&self) -> bool {
        let view = self.inner.read(caller()).await.unwrap();
        let row = view.get(EntityKind::Run, &self.run).await.unwrap().unwrap();
        matches!(row.entity, Entity::Run(run) if run.finished_at.is_some())
    }
}

#[async_trait::async_trait]
impl Storage for SeenAtCommit {
    async fn read(&self, c: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(c).await
    }
    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> orch_core::store::Result<()> {
        panic!("replay used an ordinary write")
    }
    async fn write_daemon_owned(
        &self,
        c: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        let before = self.finished().await;
        self.inner
            .write_daemon_owned(c, lane, work, evidence)
            .await?;
        if !before && self.finished().await {
            self.present.lock().unwrap().push(self.path.exists());
        }
        Ok(())
    }
}

#[tokio::test]
async fn a_start_removes_invalid_and_settled_files_and_then_judges_their_runs() {
    // A record with no decision is written in the earlier (v2) form, whose own
    // name and checksum checks refuse it.
    for (sqlite, v2) in [(false, false), (false, true), (true, false), (true, true)] {
        let project = Project::new(sqlite).await;
        let mut damaged = project.leased(1, RunStatus::Preparing, None, None).await;
        let mut misnamed = project.leased(2, RunStatus::Preparing, None, None).await;
        let applied = project.leased(3, RunStatus::Running, None, None).await;
        if v2 {
            damaged.policy.decision = None;
            misnamed.policy.decision = None;
        }

        // Both invalid files carry an earlier lineage. Classified first they
        // would be retained; the failed check must come before that.
        damaged.lineage = EARLIER.into();
        project.spool.persist(damaged).await.unwrap();
        let path = finish_path(&project, "r1");
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains(EARLIER));
        assert_eq!(text.starts_with(r#"{"version":2,"#), v2, "{text}");
        std::fs::write(&path, text.replace(EARLIER, "earlier-synthetic-lineagf")).unwrap();

        misnamed.lineage = EARLIER.into();
        misnamed.run = "r9".into();
        project.spool.persist(misnamed).await.unwrap();
        std::fs::rename(finish_path(&project, "r9"), finish_path(&project, "r2")).unwrap();

        let mut absent = applied.clone();
        absent.run = "absent".into();
        project.spool.persist(absent).await.unwrap();
        project.spool.persist(applied.clone()).await.unwrap();
        // Not a finish file name, so never opened or removed.
        let stray = finish_dir(&project).join("notes");
        std::fs::write(&stray, b"keep").unwrap();

        let project = project.restart().await;
        let storage = Arc::new(SeenAtCommit {
            inner: project.storage.clone(),
            run: "r3".into(),
            path: finish_path(&project, "r3"),
            present: Mutex::default(),
        });
        let owner = Owner::new_runtime(
            storage.clone(),
            project.spool.clone(),
            caller(),
            project.authority.session.lineage.clone(),
        );
        let report = project.recover(&owner, &Processes::new(None)).await;

        project.assert_ended(1).await;
        project.assert_ended(2).await;
        assert_eq!(project.status("r3").await, applied.outcome.status);
        assert_eq!(*storage.present.lock().unwrap(), [true], "sqlite={sqlite}");
        for run in ["r1", "r2", "r3", "absent"] {
            assert!(!finish_path(&project, run).exists(), "{run}");
        }
        assert_eq!(std::fs::read(&stray).unwrap(), b"keep");
        assert_eq!((report.removed, report.terminal_removed), (4, 2));
        assert_eq!((report.pending, report.unknown_names), (0, 1));
        assert_eq!(report.kept_runs, 0);
        assert!(report.claims_allowed());
        owner.shutdown().await.unwrap();
        drop((owner, storage));

        // A stop between a commit and its removal leaves the file to redeliver.
        project.spool.persist(applied).await.unwrap();
        let project = project.restart().await;
        let settled = [
            project.footprint(1).await,
            project.footprint(2).await,
            project.footprint(3).await,
        ];
        for expected_removed in [1, 0] {
            let owner = project.owner(project.spool.clone());
            let report = project.recover(&owner, &Processes::new(None)).await;
            assert_eq!(report.removed, expected_removed, "sqlite={sqlite}");
            assert!(report.claims_allowed());
            for (n, before) in (1..).zip(&settled) {
                assert_eq!(&project.footprint(n).await, before, "r{n}");
            }
            owner.shutdown().await.unwrap();
        }
        assert_eq!(std::fs::read(&stray).unwrap(), b"keep");
        project.close().await;
    }
}

/// Leaves the lease of `t1` under a lineage that no restore of this store set.
async fn foreign_lineage(project: &Project) {
    let holder = project.holder.clone();
    let sqlite = project.sqlite;
    tokio::task::spawn_blocking(move || {
        if sqlite {
            let conn =
                open_connection(&holder, ConnectionRole::Writer, Synchronous::Normal).unwrap();
            let changed = conn
                .execute(
                    "UPDATE leases SET lineage = 'foreign-synthetic-lineage' WHERE task_id = 't1'",
                    [],
                )
                .unwrap();
            assert_eq!(changed, 1);
        } else {
            let path = file_restart_document(&holder);
            let mut document: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            let stored = &mut document["leases"]["leases"]["t1"]["lineage"];
            assert!(stored.is_string());
            *stored = "foreign-synthetic-lineage".into();
            std::fs::write(path, serde_json::to_vec(&document).unwrap()).unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn an_earlier_lineage_finish_stays_while_a_lease_names_its_finished_run() {
    for sqlite in [false, true] {
        for stale_token in [true, false] {
            eprintln!("sqlite={sqlite} stale_token={stale_token}");
            let project = Project::new(sqlite).await;
            let mut record = project.leased(1, RunStatus::Succeeded, None, None).await;
            if stale_token {
                record.lineage = EARLIER.into();
            } else {
                foreign_lineage(&project).await;
            }
            project.spool.persist(record).await.unwrap();
            let path = finish_path(&project, "r1");
            let bytes = std::fs::read(&path).unwrap();
            let mut project = project.restart().await;
            let before = project.footprint(1).await;
            assert!(before.1.is_some());

            for _ in 0..2 {
                let owner = project.owner(project.spool.clone());
                // The second pass judges the parked file, not a new submission.
                project.recover(&owner, &Processes::new(None)).await;
                let report = project.recover(&owner, &Processes::new(None)).await;
                assert_eq!(std::fs::read(&path).unwrap(), bytes);
                assert_eq!(project.footprint(1).await, before);
                assert_eq!((report.removed, report.pending), (0, 1));
                assert!(report.recovery_required && !report.claims_allowed());
                owner.shutdown().await.unwrap();
                drop(owner);
                project = project.restart().await;
            }

            // The control: only the lease kept the stale token's file.
            if stale_token {
                project
                    .storage
                    .transaction(caller(), Lane::Entities, |unit| {
                        let lease = unit.get_lease("t1")?.unwrap();
                        unit.release_lease("t1", &lease.lineage, lease.epoch)?;
                        Ok(())
                    })
                    .await
                    .unwrap();
                let released = project.footprint(1).await;
                let owner = project.owner(project.spool.clone());
                let report = project.recover(&owner, &Processes::new(None)).await;
                assert_eq!(report.removed, 1);
                assert!(!path.exists());
                assert_eq!(project.footprint(1).await, released);
                owner.shutdown().await.unwrap();
            }
            project.close().await;
        }
    }
}
