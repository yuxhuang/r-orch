//! R61 in the real coordinator: a run's events are numbered from what the
//! store already holds for the run, through the adapter stream, the completion
//! criteria and the final drain. The child is a shell script and `npm` is a
//! synthetic script, both in the test's own directory.
use super::*;
use orch_core::store::{
    UnitOfWork,
    events::{EventGap, SequencedEvent},
};
use std::os::unix::fs::PermissionsExt;

const TASK: &str = "tsk_number01";
const AGENT: &str = "agent";
/// The first id of `SeqIdGenerator`: the run the one dispatch claims.
const RUN: &str = "run_0000001";

struct Ran {
    f: Fixture,
    root: tempfile::TempDir,
}

/// One dispatched run over a store that `seed` filled beforehand, drained.
async fn dispatched(
    kind: &str,
    seed: impl FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<()> + Send + 'static,
    after_seed: impl FnOnce(&Fixture),
) -> Ran {
    let root = tempfile::tempdir().unwrap();
    orch_core::test_support::assert_hermetic(root.path());
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let npm = root.path().join("npm");
    std::fs::write(&npm, "#!/bin/sh\nprintf 'criterion ran\\n'\n").unwrap();
    std::fs::set_permissions(npm, std::fs::Permissions::from_mode(0o700)).unwrap();
    let f = Fixture::new(kind).await;
    let lineage = f
        .storage
        .transaction(caller(), Lane::Entities, move |u| {
            let mut task = orch_core::test_support::make_task();
            task.id = TASK.into();
            task.status = TaskStatus::Todo;
            task.assignee = None;
            task.attempts = 0;
            task.max_attempts = 1;
            task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
            task.review_criteria = Some(vec![orch_domain::ReviewCriterion::Lint]);
            u.create(Entity::Task(Box::new(task)))?;
            let mut agent = orch_core::test_support::make_agent();
            agent.id = AGENT.into();
            agent.adapter = "shell".into();
            agent.status = orch_domain::AgentStatus::Idle;
            agent.current_task = None;
            agent.config.command = Some("printf x >> marker; printf 'one\\ntwo\\n'".into());
            u.create(Entity::Agent(Box::new(agent)))?;
            seed(u)?;
            let ClaimOutcome::Granted(lease) = u.claim_lease(
                &NewLease {
                    task: "probe".into(),
                    agent: "probe".into(),
                    run: "probe".into(),
                },
                0,
            )?
            else {
                panic!("the lineage probe was refused");
            };
            u.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
            Ok(lease.lineage)
        })
        .await
        .unwrap();
    after_seed(&f);
    let (manager, work, _seal) = real(root.path());
    let ports = crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
    let runtime = Runtime::new(
        Dependencies {
            normal: None,
            inbound: None,
            storage: f.storage.clone(),
            caller: caller(),
            scratch: f.scratch.clone(),
            process: manager.clone(),
            factory: Arc::new(factory_for(ports.process, manager, 2)),
            workspace: ports.workspace,
            admission: Arc::new(orch_core::process::NoopSpawnAdmission),
            config: orch_domain::default_config(),
            templates: ports.templates,
            skills: Arc::new(FakeSkillLoader::new()),
            clock: Arc::new(FixedClock::new()),
            ids: Arc::new(SeqIdGenerator::new()),
            events: Arc::new(crate::events::EventBus::new()),
            drop_completion_workspace: false,
        },
        ports.spool,
        lineage,
    )
    .unwrap();
    let job = runtime
        .dispatch(Dispatch {
            task: TASK.into(),
            agent: AGENT.into(),
            key: "synthetic-event-numbering".into(),
            explicit: false,
        })
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(30), job.wait())
        .await
        .expect("the dispatched run settles")
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(30), runtime.drain())
        .await
        .expect("the coordinator drains");
    assert!(work.is_idle(), "{kind}: a child was left unreaped");
    Ran { f, root }
}

async fn run_status(f: &Fixture) -> RunStatus {
    let view = f.storage.read(caller()).await.unwrap();
    let Some(Record {
        entity: Entity::Run(run),
        ..
    }) = view.get(EntityKind::Run, RUN).await.unwrap()
    else {
        panic!("the run was not stored");
    };
    run.status
}

async fn events(f: &Fixture) -> (Vec<SequencedEvent>, Vec<EventGap>) {
    let view = f.storage.read(caller()).await.unwrap();
    (
        view.read_events(RUN, 0, 100).await.unwrap(),
        view.read_event_gaps(RUN).await.unwrap(),
    )
}

#[tokio::test]
async fn a_run_is_numbered_above_what_the_store_holds_through_its_criteria() {
    for kind in ["memory", "file", "sqlite"] {
        // A loss already recorded for the run: numbers 1 to 5 are taken.
        let ran = dispatched(kind, |u| u.record_event_gap(RUN, 0, 5), |_| {}).await;
        assert_eq!(run_status(&ran.f).await, RunStatus::Succeeded, "{kind}");
        let (rows, gaps) = events(&ran.f).await;
        assert_eq!(
            gaps,
            [EventGap {
                after_seq: 0,
                dropped: 5
            }],
            "{kind}"
        );
        assert!(rows.len() >= 3, "{kind}: {rows:?}");
        assert_eq!(
            rows.iter().map(|row| row.seq).collect::<Vec<_>>(),
            (6..6 + rows.len() as u64).collect::<Vec<_>>(),
            "{kind}: {rows:?}"
        );
        // The criterion's event continues the adapter stream's numbering.
        assert_eq!(
            rows.iter()
                .position(|row| row.event.event_type == orch_domain::RunEventType::CommandRun),
            Some(rows.len() - 1),
            "{kind}: {rows:?}"
        );
        if let Some(sqlite) = &ran.f.sqlite {
            sqlite.close().await.unwrap();
        }
    }
}

/// The stored tail cannot be read, so no counter exists: no child is released
/// and no event is numbered.
#[tokio::test]
async fn a_run_whose_stored_high_cannot_be_read_releases_no_child() {
    const HELD: &str = "held";
    let ran = dispatched(
        "sqlite",
        |u| {
            let ClaimOutcome::Granted(lease) = u.claim_lease(
                &NewLease {
                    task: HELD.into(),
                    agent: HELD.into(),
                    run: RUN.into(),
                },
                0,
            )?
            else {
                panic!("the seeding claim was refused");
            };
            u.append_events(
                RUN,
                &lease.lineage,
                lease.epoch,
                &[SequencedEvent {
                    seq: 1,
                    // Over 64 KiB, so the payload is a blob of its own.
                    event: orch_domain::RunEvent {
                        timestamp: "2026-01-01T00:00:00.000Z".into(),
                        event_type: orch_domain::RunEventType::AgentOutput,
                        data: serde_json::json!({ "text": "x".repeat(70_000) }),
                    },
                }],
            )?;
            u.release_lease(HELD, &lease.lineage, lease.epoch)?;
            Ok(())
        },
        |f| {
            fn remove_files(dir: &std::path::Path) -> usize {
                std::fs::read_dir(dir)
                    .unwrap()
                    .map(|entry| {
                        let path = entry.unwrap().path();
                        if path.is_dir() {
                            remove_files(&path)
                        } else {
                            std::fs::remove_file(path).unwrap();
                            1
                        }
                    })
                    .sum()
            }
            assert_eq!(remove_files(&f.objects.join("blobs/sha256")), 1);
        },
    )
    .await;
    assert!(!ran.root.path().join("marker").exists(), "a child ran");
    assert_eq!(run_status(&ran.f).await, RunStatus::Failed);
    let view = ran.f.storage.read(caller()).await.unwrap();
    assert!(view.read_leases().await.unwrap().is_empty());
    assert!(view.read_events(RUN, 1, 100).await.unwrap().is_empty());
    assert!(view.read_event_gaps(RUN).await.unwrap().is_empty());
    drop(view);
    ran.f.sqlite.as_ref().unwrap().close().await.unwrap();
}
