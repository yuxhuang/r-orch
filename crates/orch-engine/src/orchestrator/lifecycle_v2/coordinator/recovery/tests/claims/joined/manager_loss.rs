//! A real manager is lost while the children it released run on. Its
//! replacement holds none of them and has only what the store records.
use super::*;
use crate::container::held_launch::tests::real;
use crate::orchestrator::lifecycle_v2::process_stop::replay_page;
use orch_core::process::{
    EnvInheritance, HeldEntry, HeldSpawn, NoopSpawnAdmission, Signal, SpawnAdmission, StdioMode,
};
use std::path::PathBuf;

/// Names the scratch root of the parent that is to be lost.
const LOSS_ROOT: &str = "ORCH_MANAGER_LOSS_ROOT";
const PARENT: &str = "orchestrator::lifecycle_v2::coordinator::recovery::tests::claims::joined::\
                      manager_loss::manager_loss_parent";
/// Bounds each wait here. No assertion measures a time.
const BOUND: Duration = Duration::from_secs(30);

/// Runs while the scratch root stands, and two minutes at most.
fn holding(root: &Path) -> String {
    format!(
        "i=0; while [ -d '{}' ] && [ $i -lt 6000 ]; do /bin/sleep 0.02; i=$((i+1)); done",
        root.display()
    )
}

async fn wait(what: &str, mut done: impl FnMut() -> bool) {
    tokio::time::timeout(BOUND, async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("bounded wait for {what} elapsed"));
}

fn alive(manager: &dyn HeldProcessManager, identity: &ProcessIdentity) -> bool {
    manager.observe(identity.pid).unwrap().as_ref() == Some(&identity.start)
}

/// Delegates to the real held-process manager while recording every
/// identity-checked stop and its confirmed outcome.
struct RecordingManager {
    inner: Arc<dyn HeldProcessManager>,
    stops: Mutex<Vec<(ProcessIdentity, IdentifiedStop)>>,
}

impl RecordingManager {
    fn new(inner: Arc<dyn HeldProcessManager>) -> Self {
        Self {
            inner,
            stops: Mutex::new(Vec::new()),
        }
    }

    fn take_stops(&self) -> Vec<(ProcessIdentity, IdentifiedStop)> {
        std::mem::take(&mut *self.stops.lock().expect("recording manager stop log lock"))
    }
}

#[async_trait::async_trait]
impl HeldProcessManager for RecordingManager {
    async fn spawn_held(
        &self,
        admission: Box<dyn SpawnReservation>,
        request: HeldSpawn<'_>,
    ) -> orch_core::Result<HeldChild> {
        self.inner.spawn_held(admission, request).await
    }

    fn observe(&self, pid: u32) -> orch_core::Result<Option<ProcessStart>> {
        self.inner.observe(pid)
    }

    async fn stop_identified(
        &self,
        identity: &ProcessIdentity,
        grace: Duration,
    ) -> orch_core::Result<IdentifiedStop> {
        let outcome = self.inner.stop_identified(identity, grace).await?;
        self.stops
            .lock()
            .expect("recording manager stop log lock")
            .push((identity.clone(), outcome));
        Ok(outcome)
    }
}

/// The parent that is lost. It does nothing unless a root is named for it.
#[tokio::test]
async fn manager_loss_parent() {
    let Some(root) = std::env::var_os(LOSS_ROOT).map(PathBuf::from) else {
        return;
    };
    let (manager, _work, _seal) = real(&root);
    let ordinary = holding(&root);
    // It and its own child ignore SIGTERM, so only a kill of the whole group
    // ends them.
    let stubborn = format!(
        "trap '' TERM; ({ordinary}) & echo $! > member.tmp; /bin/mv member.tmp member; {ordinary}"
    );
    // Says it runs, so the parent is not lost before its shell has started.
    let ordinary = format!(": > ordinary; {ordinary}");
    let mut children = Vec::new();
    for script in [stubborn, ordinary] {
        let args = ["-c".into(), script];
        let held = manager
            .spawn_held(
                NoopSpawnAdmission.reserve().await,
                HeldSpawn {
                    command: "/bin/sh",
                    args: &args,
                    entry: HeldEntry::SharedRoot(&root),
                    env: Default::default(),
                    stdin: StdioMode::Ignore,
                    inherit_env: EnvInheritance::Full,
                },
            )
            .await
            .unwrap();
        let identity = held.identity().clone();
        // Kept, so that nothing here ends a child before this process dies.
        children.push((identity, held.release().unwrap()));
    }
    let launched: Vec<_> = children
        .iter()
        .map(|(identity, _)| (identity.pid, identity.start.as_str()))
        .collect();
    std::fs::write(
        root.join("launched.tmp"),
        serde_json::to_vec(&launched).unwrap(),
    )
    .unwrap();
    std::fs::rename(root.join("launched.tmp"), root.join("launched")).unwrap();
    // The test kills this process here. The bound is a hang guard.
    tokio::time::sleep(BOUND).await;
}

/// Launch and release under a parent of its own, then kill that parent. Answers
/// the stubborn child, the ordinary one and the stubborn one's own child.
async fn lose_manager(root: &Path) -> (ProcessIdentity, ProcessIdentity, u32) {
    let parent = expiry_child(
        root,
        Some(format!("{LOSS_ROOT}={}", root.display())),
        std::env::current_exe().unwrap().to_str().unwrap(),
        &["--exact", PARENT, "--nocapture"],
        StdioMode::Ignore,
    );
    wait("the parent's launches", || {
        assert!(parent.exit.try_get().is_none(), "the parent ended early");
        ["launched", "member", "ordinary"]
            .iter()
            .all(|name| root.join(name).exists())
    })
    .await;
    tokio::time::timeout(BOUND, async {
        parent.exit.signal_group(Signal::Kill).outcome().await;
        parent.exit.wait().await
    })
    .await
    .expect("bounded wait for the lost parent elapsed");

    let launched: Vec<(u32, String)> =
        serde_json::from_slice(&std::fs::read(root.join("launched")).unwrap()).unwrap();
    let [stubborn, ordinary] = [0, 1].map(|n| ProcessIdentity {
        pid: launched[n].0,
        start: ProcessStart::from_recorded(&launched[n].1).unwrap(),
    });
    let member = std::fs::read_to_string(root.join("member"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    (stubborn, ordinary, member)
}

async fn record(storage: &dyn Storage, id: &'static str, identity: &ProcessIdentity) {
    let identity = identity.clone();
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let row = unit.get(EntityKind::Run, id)?.unwrap();
            let Entity::Run(mut run) = row.entity else {
                unreachable!()
            };
            run.pid = Some(identity.pid);
            run.process_start = Some(identity.start.as_str().into());
            unit.update(Entity::Run(run), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn a_child_that_outlived_its_manager_is_stopped_by_its_committed_stop() {
    for sqlite in [false, true] {
        let scratch = tempfile::tempdir().unwrap();
        let (stubborn, ordinary, member) = lose_manager(scratch.path()).await;
        // In a group of its own, and no record's process.
        let bystander = expiry_child(
            scratch.path(),
            None,
            "/bin/sh",
            &["-c", &holding(scratch.path())],
            StdioMode::Ignore,
        );
        let (replacement, _work, seal) = real(scratch.path());
        let other = ProcessIdentity {
            pid: bystander.pid,
            start: replacement.observe(bystander.pid).unwrap().unwrap(),
        };
        assert!(alive(replacement.as_ref(), &stubborn));
        assert!(alive(replacement.as_ref(), &ordinary));
        assert!(replacement.observe(member).unwrap().is_some());

        let fixture = diagnostic_fixture::Fixture::new("memory").await;
        let path = fixture.root.path().join("recovery-data");
        let holder = real::data(&path);
        let (authority, store) = open_recovery_store(&holder, sqlite).await;
        let storage = authority.storage(&caller()).unwrap();
        // Two cancelled runs whose leases are gone, and one that keeps its
        // lease. The second records the bystander's pid, as after a reuse.
        let stop = seed_committed_stop(storage.as_ref(), 1, Some(IDENTITY), false).await;
        record(storage.as_ref(), "r1", &stubborn).await;
        let reused = seed_committed_stop(storage.as_ref(), 2, Some(IDENTITY), false).await;
        let earlier = ProcessIdentity {
            pid: bystander.pid,
            start: ProcessStart::from_recorded("linux:an-earlier-boot:1").unwrap(),
        };
        record(storage.as_ref(), "r2", &earlier).await;
        let leased = seed_leased_stop(storage.as_ref(), 3, Some(IDENTITY)).await;
        record(storage.as_ref(), "r3", &ordinary).await;
        let kept = linked_rows(storage.as_ref(), 3).await;

        // The replacement is lost too, while the stop waits out its grace.
        let interrupted = tokio::time::timeout(
            Duration::from_secs(1),
            replay_page(
                storage.as_ref(),
                &caller(),
                replacement.as_ref(),
                &FixedClock::at(50),
                0,
                MAX_ROWS,
            ),
        )
        .await;
        assert!(interrupted.is_err(), "the child ignores SIGTERM");
        assert_eq!(intent_row(storage.as_ref(), stop.id).await, stop);
        assert!(alive(replacement.as_ref(), &stubborn));
        close_store(store).await;
        drop((storage, authority, holder));

        // The next start, the restart after shutdown settles r3, and a later start.
        let recorded = Arc::new(RecordingManager::new(replacement.clone()));
        let mut after_stop = None;
        for time in [100, 200, 300] {
            let holder = real::data(&path);
            let (authority, store) = open_recovery_store(&holder, sqlite).await;
            let storage = authority.storage(&caller()).expect("open recovery storage");
            let started = runtime(
                &fixture,
                diagnostic_fixture::native_runtime_ports(fixture.root.path()).await,
                Arc::new(authority),
                recorded.clone(),
                Arc::new(FixedClock::at(time)),
            )
            .await;
            let startup_stops = recorded.take_stops();
            let first = intent_row(storage.as_ref(), stop.id).await;
            let second = intent_row(storage.as_ref(), reused.id).await;
            let third = intent_row(storage.as_ref(), leased.id).await;
            let survivor = linked_rows(storage.as_ref(), 3).await;

            assert_eq!(
                first,
                Intent {
                    done_at: Some(100),
                    ..stop.clone()
                }
            );
            assert_eq!(
                second,
                Intent {
                    done_at: Some(100),
                    ..reused.clone()
                }
            );
            assert!(!alive(replacement.as_ref(), &stubborn));
            assert!(
                alive(replacement.as_ref(), &other),
                "mismatched bystander stays untouched at startup time={time}"
            );
            wait("the member's exit", || {
                replacement
                    .observe(member)
                    .expect("observe stubborn member")
                    .is_none()
            })
            .await;

            if time == 100 {
                assert_eq!(
                    startup_stops,
                    vec![
                        (stubborn.clone(), IdentifiedStop::Stopped),
                        (earlier.clone(), IdentifiedStop::Replaced),
                    ],
                    "startup stops only unleased r1 and skips mismatched r2 without signalling leased r3"
                );
                assert_eq!(
                    third, leased,
                    "a leased run's stop stays pending before shutdown"
                );
                assert_eq!(
                    survivor, kept,
                    "ordinary's linked rows and lease stay intact before first shutdown"
                );
                assert!(
                    alive(replacement.as_ref(), &ordinary),
                    "ordinary stays alive before first shutdown"
                );
            } else if time == 200 {
                assert_eq!(
                    startup_stops.len(),
                    1,
                    "only r3's pending stop intent replays after shutdown releases its lease"
                );
                assert_eq!(startup_stops[0].0, ordinary);
                assert!(
                    matches!(
                        startup_stops[0].1,
                        IdentifiedStop::NotRunning | IdentifiedStop::Replaced
                    ),
                    "restart must settle r3's stop intent with no second signal: {:?}",
                    startup_stops[0].1
                );
                assert_eq!(
                    third,
                    Intent {
                        done_at: Some(200),
                        ..leased.clone()
                    },
                    "r3's stop intent settles on restart after shutdown"
                );
                assert_eq!(
                    &survivor,
                    after_stop
                        .as_ref()
                        .expect("first shutdown settled r3 before restart")
                );
                assert!(
                    !alive(replacement.as_ref(), &ordinary),
                    "ordinary stays gone on restart"
                );
            } else {
                assert!(
                    startup_stops.is_empty(),
                    "later start replays no completed stop intent: {startup_stops:?}"
                );
                assert_eq!(
                    third,
                    Intent {
                        done_at: Some(200),
                        ..leased.clone()
                    }
                );
                assert_eq!(
                    &survivor,
                    after_stop
                        .as_ref()
                        .expect("first shutdown settled r3 before later start")
                );
                assert!(!alive(replacement.as_ref(), &ordinary));
            }

            let report = started.shutdown().await;
            let shutdown_stops = recorded.take_stops();
            let post_third = intent_row(storage.as_ref(), leased.id).await;
            let post_r3 = linked_rows(storage.as_ref(), 3).await;
            let retry_t3 = storage
                .read(caller())
                .await
                .expect("read storage after shutdown")
                .read_retry("t3")
                .await
                .expect("read t3 retry after shutdown");
            close_store(store).await;

            assert_eq!(report.failed, 0);
            assert_eq!(report.restart_remaining, 0);
            assert!(report.survivors.open.is_empty());
            assert!(!report.survivors.inventory_failed);
            assert!(
                !alive(replacement.as_ref(), &ordinary),
                "ordinary is ended by first shutdown and stays gone at time={time}"
            );
            assert!(
                alive(replacement.as_ref(), &other),
                "mismatched bystander stays untouched after shutdown time={time}"
            );
            if time == 100 {
                assert_eq!(
                    shutdown_stops,
                    vec![(ordinary.clone(), IdentifiedStop::Stopped)],
                    "first shutdown stops matching survivor ordinary once"
                );
                assert_eq!(report.survivors.settled.len(), 1);
                assert_eq!(report.survivors.settled[0].run, "r3");
                assert_eq!(report.survivors.settled[0].task, "t3");
                assert_eq!(
                    post_third, leased,
                    "shutdown settlement leaves process.stop pending for restart replay"
                );
                let Entity::Run(r3) = &post_r3.0[0].entity else {
                    unreachable!();
                };
                assert_eq!(r3.status, RunStatus::Cancelled);
                assert_eq!(r3.finished_at, Some(iso_from_epoch_ms(100)));
                let Entity::Task(t3) = &post_r3.0[1].entity else {
                    unreachable!();
                };
                assert_eq!(t3.status, TaskStatus::Retrying);
                let Entity::Agent(a3) = &post_r3.0[2].entity else {
                    unreachable!();
                };
                assert_eq!(a3.status, AgentStatus::Idle);
                assert_eq!(a3.current_task, None);
                assert_eq!(post_r3.1, None);
                assert_eq!(
                    retry_t3
                        .expect("first shutdown schedules retry for t3")
                        .attempt,
                    2
                );
                after_stop = Some(post_r3);
            } else {
                assert!(
                    shutdown_stops.is_empty(),
                    "no duplicate shutdown signal at time={time}: {shutdown_stops:?}"
                );
                assert!(report.survivors.settled.is_empty());
                assert_eq!(
                    post_third,
                    Intent {
                        done_at: Some(200),
                        ..leased.clone()
                    }
                );
                assert_eq!(
                    &post_r3,
                    after_stop
                        .as_ref()
                        .expect("first shutdown settled r3 before later shutdown")
                );
                assert_eq!(
                    retry_t3
                        .expect("t3 retry stays intact after later shutdown")
                        .attempt,
                    2
                );
            }
        }

        // The bystander that no stop may touch ends with its scratch root.
        assert!(
            alive(replacement.as_ref(), &other),
            "mismatched bystander stays untouched until scratch cleanup"
        );
        drop(seal);
        scratch.close().expect("remove scratch root");
        wait("the bystander's exit", || {
            !alive(replacement.as_ref(), &ordinary) && !alive(replacement.as_ref(), &other)
        })
        .await;
        tokio::time::timeout(BOUND, bystander.exit.wait())
            .await
            .expect("bounded wait for bystander exit");
    }
}
