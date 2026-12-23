//! A finish that spends its retry budget stays parked and holds only its own
//! task (E456).
use super::spool::finish_path;
use super::*;
use crate::orchestrator::lifecycle_v2::coordinator::tests::disposal::custody::Warnings;

async fn pending_start(project: &Project, run: String) {
    project
        .storage
        .transaction(caller(), Lane::Entities, move |unit| {
            unit.add_intent(&IntentPayload::ProcessStart { run }, 1)?;
            Ok(())
        })
        .await
        .unwrap();
}

/// An Owner over the project's store whose next submitted finish spends its
/// budget.
fn refused_owner(project: &Project, gate: &Arc<Gate>) -> Arc<Owner> {
    refused_owner_over(project, gate, project.spool.clone())
}

fn refused_owner_over(
    project: &Project,
    gate: &Arc<Gate>,
    spool: Arc<dyn FinishSpool>,
) -> Arc<Owner> {
    gate.arm();
    let owner = Owner::new_runtime(
        Arc::new(Refusing {
            inner: project.storage.clone(),
            gate: gate.clone(),
        }),
        spool,
        caller(),
        project.authority.session.lineage.clone(),
    );
    shorten(&owner);
    owner
}

/// Leaves the finish of `record` in the earlier, uncertain spool format.
fn write_v1(project: &Project, record: &FinishRecord) {
    let root = project.fixture.root.path().join("finish-data");
    disk::FinishSpool::open(&ConfinedDir::open(&root).unwrap())
        .unwrap()
        .write(&disk::FinishRecord {
            project: "proj".into(),
            run: record.run.clone(),
            lineage: project.authority.session.lineage.clone(),
            epoch: record.epoch,
            status: RunStatus::Failed,
            finished_at: record.outcome.finished_at.clone(),
            result: None,
            usage: None,
            last_event_number: None,
        })
        .unwrap();
}

/// The runs that pending starts still name.
async fn pending_starts(project: &Project) -> Vec<String> {
    let view = project.storage.read(caller()).await.unwrap();
    let pending = view.read_pending_intents(0, MAX_ROWS).await.unwrap();
    pending
        .into_iter()
        .filter_map(|intent| match intent.payload {
            IntentPayload::ProcessStart { run } => Some(run),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn a_start_parks_a_spent_finish_and_applies_the_one_behind_it() {
    for sqlite in [false, true] {
        eprintln!("sqlite={sqlite}");
        let project = Project::new(sqlite).await;
        let (spent, other) = traversal_order(1, 2);
        let held = project.leased(spent, RunStatus::Running, None, None).await;
        let applied = project.leased(other, RunStatus::Running, None, None).await;
        // An unrelated pending start is judged beside the parked file. The one
        // that names the parked file's run is not.
        project.leased(3, RunStatus::Preparing, None, None).await;
        pending_start(&project, "r3".into()).await;
        pending_start(&project, held.run.clone()).await;
        project.spool.persist(held.clone()).await.unwrap();
        project.spool.persist(applied.clone()).await.unwrap();
        let path = finish_path(&project, &held.run);
        let bytes = std::fs::read(&path).unwrap();
        let project = project.restart().await;
        let before = project.footprint(spent).await;
        assert!(before.1.is_some());

        let gate = Arc::new(Gate::default());
        let owner = refused_owner(&project, &gate);
        let report = project.recover(&owner, &Processes::new(None)).await;

        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        assert_eq!(project.footprint(spent).await, before);
        assert_eq!(project.status(&applied.run).await, applied.outcome.status);
        assert!(!finish_path(&project, &applied.run).exists());
        project.assert_ended(3).await;
        assert_eq!(
            pending_starts(&project).await,
            std::slice::from_ref(&held.run)
        );
        assert_eq!(
            (
                report.removed,
                report.pending,
                report.retry_spent,
                report.kept_runs
            ),
            (1, 1, 1, 0)
        );
        assert!(report.claims_allowed() && !report.recovery_required);

        // Further passes submit nothing and change nothing, and the file keeps
        // the run out of startup judgment.
        let submissions = gate.submissions.load(Ordering::SeqCst);
        for _ in 0..2 {
            let report = owner.recover().await.unwrap();
            assert_eq!(
                (report.removed, report.pending, report.retry_spent),
                (1, 1, 1)
            );
            assert!(report.claims_allowed() && !report.recovery_required);
        }
        assert_eq!(gate.submissions.load(Ordering::SeqCst), submissions);
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        assert_eq!(project.footprint(spent).await, before);
        assert!(owner.custody_free(&held.run).await.is_none());
        owner.shutdown().await.unwrap();
        drop(owner);

        // A new start applies the file with a fresh budget and removes it once.
        let project = project.restart().await;
        let owner = project.owner(project.spool.clone());
        let report = project.recover(&owner, &Processes::new(None)).await;
        assert_eq!(project.status(&held.run).await, held.outcome.status);
        assert!(!path.exists());
        assert!(pending_starts(&project).await.is_empty());
        assert_eq!(
            (
                report.removed,
                report.pending,
                report.retry_spent,
                report.kept_runs
            ),
            (1, 0, 0, 0)
        );
        let settled = project.footprint(spent).await;
        assert_eq!(settled.1, None);
        let report = owner.recover().await.unwrap();
        assert_eq!(report.removed, 1);
        assert_eq!(project.footprint(spent).await, settled);
        owner.shutdown().await.unwrap();
        project.close().await;
    }
}

#[tokio::test]
async fn an_uncertain_v1_finish_keeps_its_own_hold_beside_a_spent_one() {
    for sqlite in [false, true] {
        eprintln!("sqlite={sqlite}");
        let project = Project::new(sqlite).await;
        let (spent, other) = traversal_order(1, 2);
        let held = project.leased(spent, RunStatus::Running, None, None).await;
        let legacy = project.leased(other, RunStatus::Running, None, None).await;
        project.spool.persist(held).await.unwrap();
        write_v1(&project, &legacy);
        let path = finish_path(&project, &legacy.run);
        let bytes = std::fs::read(&path).unwrap();
        let project = project.restart().await;
        let before = project.footprint(other).await;

        let gate = Arc::new(Gate::default());
        let owner = refused_owner(&project, &gate);
        let report = project.recover(&owner, &Processes::new(None)).await;

        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        assert_eq!(project.footprint(other).await, before);
        assert_eq!(
            (report.removed, report.pending, report.retry_spent),
            (0, 2, 1)
        );
        assert!(report.recovery_required && !report.claims_allowed());
        owner.shutdown().await.unwrap();
        drop(owner);
        project.close().await;
    }
}

#[tokio::test]
async fn a_start_does_not_judge_a_parked_run_whose_finish_file_vanished() {
    for sqlite in [false, true] {
        for v1 in [false, true] {
            eprintln!("sqlite={sqlite} v1={v1}");
            let project = Project::new(sqlite).await;
            let held = project.leased(1, RunStatus::Preparing, None, None).await;
            project.leased(2, RunStatus::Preparing, None, None).await;
            if v1 {
                write_v1(&project, &held);
            } else {
                project.spool.persist(held.clone()).await.unwrap();
            }
            let path = finish_path(&project, &held.run);
            let project = project.restart().await;
            let before = project.footprint(1).await;

            let gate = Arc::new(Gate::default());
            let spool = Arc::new(Scripted {
                inner: project.spool.clone(),
                script: Script::Vanishes(path.clone()),
            });
            let owner = refused_owner_over(&project, &gate, spool);
            let warnings = Arc::new(std::sync::Mutex::new(Vec::new()));
            // With a second dispatcher registered, a callsite first reached on
            // another test's thread is not cached as disabled for this one.
            let _other = tracing::Dispatch::new(Warnings(Arc::default()));
            let report = {
                let _logs = tracing::subscriber::set_default(Warnings(warnings.clone()));
                project.recover(&owner, &Processes::new(None)).await
            };

            assert!(!path.exists());
            assert_eq!(project.footprint(1).await, before);
            project.assert_ended(2).await;
            assert_eq!(report.kept_runs, 1);
            assert_eq!(report.retry_spent, usize::from(!v1));
            assert!(report.recovery_required && !report.claims_allowed());
            let parked: Vec<_> = warnings
                .lock()
                .unwrap()
                .iter()
                .filter(|line| line.contains("parked_finishes="))
                .cloned()
                .collect();
            assert_eq!(
                parked,
                ["message=startup left finishes parked parked_finishes=1 "]
            );
            owner.shutdown().await.unwrap();
            project.close().await;
        }
    }
}

#[tokio::test]
async fn a_changed_retained_set_does_not_authorize_pending_start_judgment() {
    for sqlite in [false, true] {
        let project = Project::new(sqlite).await;
        let spent = project.leased(1, RunStatus::Running, None, None).await;
        let protected = project
            .leased(2, RunStatus::Running, Some(PID), Some(IDENTITY))
            .await;
        pending_start(&project, spent.run.clone()).await;
        pending_start(&project, protected.run.clone()).await;
        project.spool.persist(spent.clone()).await.unwrap();
        let project = project.restart().await;
        let gate = Arc::new(Gate::default());
        let owner = refused_owner(&project, &gate);
        let first = project
            .recover(&owner, &Processes::new(Some(IDENTITY)))
            .await;
        assert!(first.claims_allowed());

        // The number of retained entries stays at one, but the remaining
        // record names a different pending start and has its own disposition.
        let before = project.footprint(2).await;
        gate.exhaust_counter.store(true, Ordering::SeqCst);
        std::fs::remove_file(finish_path(&project, &spent.run)).unwrap();
        project.spool.persist(protected.clone()).await.unwrap();
        let report = project.recover(&owner, &Processes::new(None)).await;
        assert_eq!((report.pending, report.retry_spent), (1, 1));
        assert!(report.counter_exhausted);
        assert!(report.recovery_required && !report.claims_allowed());
        assert_eq!(project.footprint(2).await, before);
        assert!(pending_starts(&project).await.contains(&protected.run));
        assert!(finish_path(&project, &protected.run).exists());
        owner.shutdown().await.unwrap();
        project.close().await;
    }
}
