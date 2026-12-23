use super::*;
use crate::orchestrator::lifecycle_v2::process_stop;
use orch_core::store::{ReadSnapshot, Record};
use std::path::Path;

const DEAD_PID: u32 = PID + 1;
const FIRST_STARTUP_MS: i64 = 100;
const SECOND_STARTUP_MS: i64 = 200;

#[derive(Clone, Copy)]
enum Backend {
    File,
    Sqlite,
}

impl Backend {
    async fn open(self, path: &Path) -> (Authority, impl Future<Output = ()>) {
        let data = real::data(path);
        let (authority, sqlite) = match self {
            Self::File => (real::file(&data, caller()).await, None),
            Self::Sqlite => {
                let (storage, _) = real::sqlite(&data);
                let authority = Authority::begin(storage.clone(), caller()).await.unwrap();
                (authority, Some(storage))
            }
        };
        let close = async move {
            if let Some(storage) = sqlite {
                storage.close().await.unwrap();
            }
        };
        (authority, close)
    }
}

async fn seed_pages(storage: &dyn Storage) -> (Intent, Intent, Intent, Vec<Intent>) {
    let cleanup = IntentPayload::BlobDelete {
        hash: "a".repeat(64),
    };
    let first = storage
        .transaction(caller(), Lane::Entities, move |unit| {
            unit.add_intent(&cleanup, 1)
        })
        .await
        .unwrap();
    let (_, live) = seed(storage, Vector::Alive).await;
    disposal_record_for(storage, "proj", "r2", "t2", "a2").await;
    disposal_record_for(storage, "proj", "r3", "t3", "a3").await;
    let (early, dead, remainder) = storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let dead_run = unit.get(EntityKind::Run, "r2")?.unwrap();
            let Entity::Run(mut run) = dead_run.entity else {
                unreachable!()
            };
            run.pid = Some(DEAD_PID);
            run.process_start = Some(IDENTITY.into());
            unit.update(Entity::Run(run), dead_run.revision)?;

            let stop = unit.add_intent(&IntentPayload::ProcessStop { run: "r1".into() }, 1)?;
            let mut unrelated = vec![stop];
            // Removing this start from the pending set shifts the dead start
            // left by one, so an offset scan would skip it. The live start
            // remains pending on the first page.
            let early = unit.add_intent(&IntentPayload::ProcessStart { run: "r3".into() }, 1)?;
            for n in 0..MAX_ROWS - 4 {
                let hash = format!("{n:064x}");
                unrelated.push(unit.add_intent(&IntentPayload::BlobDelete { hash }, 1)?);
            }
            let dead = unit.add_intent(&IntentPayload::ProcessStart { run: "r2".into() }, 1)?;
            unrelated.push(unit.add_intent(&IntentPayload::ProcessStop { run: "r2".into() }, 1)?);
            unrelated.push(unit.add_intent(
                &IntentPayload::BlobDelete {
                    hash: "b".repeat(64),
                },
                1,
            )?);
            Ok((early, dead, unrelated))
        })
        .await
        .unwrap();
    let pending = [first, live.clone()].into_iter().chain(remainder).collect();
    (live, early, dead, pending)
}

#[derive(Debug, PartialEq, Eq)]
struct RunRows {
    run: Record,
    task: Record,
    agent: Record,
    lease: Option<Lease>,
}

async fn rows(view: &dyn ReadSnapshot, run: &str, task: &str, agent: &str) -> RunRows {
    RunRows {
        run: view.get(EntityKind::Run, run).await.unwrap().unwrap(),
        task: view.get(EntityKind::Task, task).await.unwrap().unwrap(),
        agent: view.get(EntityKind::Agent, agent).await.unwrap().unwrap(),
        lease: view.read_lease(task).await.unwrap(),
    }
}

async fn assert_pending_unchanged(view: &dyn ReadSnapshot, pending: &[Intent]) {
    let first = view.read_pending_intents(0, MAX_ROWS).await.unwrap();
    assert_eq!(first, pending[..MAX_ROWS]);
    let tail = view
        .read_pending_intents(first.last().unwrap().id, MAX_ROWS)
        .await
        .unwrap();
    assert_eq!(tail, pending[MAX_ROWS..]);
}

/// Observes through `inner` and answers one stop, for dead run `r2` with its
/// stored identity. Any other signal, and a second one, is refused.
#[derive(Default)]
struct OneStop<P> {
    inner: P,
    stops: Mutex<Vec<ProcessIdentity>>,
}

impl<P> OneStop<P> {
    fn stopped(&self) -> usize {
        self.stops.lock().unwrap().len()
    }
}

#[async_trait::async_trait]
impl<P: HeldProcessManager> HeldProcessManager for OneStop<P> {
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
        _: Duration,
    ) -> orch_core::Result<IdentifiedStop> {
        let mut stops = self.stops.lock().unwrap();
        assert!(stops.is_empty(), "recovery repeated a stop");
        assert_eq!(
            *identity,
            ProcessIdentity {
                pid: DEAD_PID,
                start: ProcessStart::from_recorded(IDENTITY).unwrap()
            }
        );
        stops.push(identity.clone());
        Ok(IdentifiedStop::NotRunning)
    }
}

/// While `r1` and `r2` hold their leases a pass signals nothing, and counts the
/// stop on each of its two pages.
async fn assert_held_stops_are_counted(storage: &dyn Storage, process: &dyn HeldProcessManager) {
    let mut after = 0;
    let mut retained = Vec::new();
    loop {
        let page = process_stop::replay_page(
            storage,
            &caller(),
            process,
            &FixedClock::at(FIRST_STARTUP_MS),
            after,
            MAX_ROWS,
        )
        .await
        .unwrap();
        assert_eq!(page.finished, 0);
        retained.push(page.retained);
        let Some(next) = page.next else {
            break;
        };
        after = next;
    }
    assert_eq!(retained, [1, 1]);
}

/// Take dead run `r2`'s stop out of the expected pending intents.
fn without_dead_stop(pending: &[Intent]) -> (Intent, Vec<Intent>) {
    let mut rest = pending.to_vec();
    let at = rest
        .iter()
        .position(|intent| intent.payload == IntentPayload::ProcessStop { run: "r2".into() })
        .unwrap();
    (rest.remove(at), rest)
}

fn assert_cancelled(actual: &RunRows, now: i64) {
    let (Entity::Run(run), Entity::Task(task), Entity::Agent(agent)) = (
        &actual.run.entity,
        &actual.task.entity,
        &actual.agent.entity,
    ) else {
        unreachable!()
    };
    assert_eq!(run.status, RunStatus::Cancelled);
    assert_eq!(run.finished_at, Some(iso_from_epoch_ms(now)));
    assert_eq!(task.status, TaskStatus::Cancelled);
    assert_eq!(agent.status, AgentStatus::Idle);
    assert_eq!(actual.lease, None);
}

async fn verify_repeated_startup(backend: Backend) {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("store");
    let (initial, close) = backend.open(&path).await;
    let storage = initial.storage(&caller()).unwrap();
    let (live, mut early, mut dead, pending) = seed_pages(storage.as_ref()).await;

    let view = storage.read(caller()).await.unwrap();
    let first_page = view.read_pending_intents(0, MAX_ROWS).await.unwrap();
    assert_eq!(first_page.len(), MAX_ROWS);
    assert!(first_page.contains(&live));
    assert!(first_page.contains(&early));
    let tail = view
        .read_pending_intents(first_page.last().unwrap().id, MAX_ROWS)
        .await
        .unwrap();
    assert_eq!(tail.first(), Some(&dead));
    let live_before = rows(view.as_ref(), "r1", "t1", "a1").await;
    assert!(live_before.lease.is_some());
    assert!(view.read_lease("t2").await.unwrap().is_some());
    drop(view);
    let mut alive = Vector::Alive.process();
    alive.absent_pid = Some(DEAD_PID);
    let process = OneStop {
        inner: alive,
        stops: Mutex::default(),
    };
    assert_held_stops_are_counted(storage.as_ref(), &process).await;
    assert_eq!(process.stopped(), 0);
    let mut previous = initial.session.sequence;
    close.await;
    drop((storage, initial));

    let caller = caller();
    let spool = crate::container::finish_spool::open(real::data(&root.path().join("spool")))
        .await
        .unwrap();
    early.done_at = Some(FIRST_STARTUP_MS);
    dead.done_at = Some(FIRST_STARTUP_MS);
    let mut dead_after_first_startup = None;
    let (mut dead_stop, stopped_pending) = without_dead_stop(&pending);

    // The first startup ends `r2`; only the next one may stop it, and once.
    for (now, probes, stops) in [
        (FIRST_STARTUP_MS, 2, 0),
        (SECOND_STARTUP_MS, 3, 1),
        (REPEATED_STARTUP_MS, 4, 1),
    ] {
        let (authority, close) = backend.open(&path).await;
        assert_eq!(authority.session.previous, Some(previous));
        previous = authority.session.sequence;
        let storage = authority.storage(&caller).unwrap();
        let finish = Owner::new_runtime(
            storage.clone(),
            spool.clone(),
            caller.clone(),
            authority.session.lineage.clone(),
        );
        let report = PendingStarts::new(&authority, &caller, &process, &FixedClock::at(now))
            .unwrap()
            .recover(&finish)
            .await
            .unwrap();
        assert!(report.claims_allowed());
        assert_eq!(report.pending, 0);

        let view = storage.read(caller.clone()).await.unwrap();
        assert_eq!(
            view.read_intent(live.id).await.unwrap(),
            Some(live.clone()),
            "startup must retain the live start intent on the first page"
        );
        assert_eq!(
            view.read_intent(early.id).await.unwrap(),
            Some(early.clone())
        );
        assert_eq!(
            view.read_intent(dead.id).await.unwrap(),
            Some(dead.clone()),
            "startup must settle the dead run's intent beyond the first page"
        );
        if stops == 0 {
            assert_pending_unchanged(view.as_ref(), &pending).await;
        } else {
            dead_stop.done_at = Some(SECOND_STARTUP_MS);
            assert_pending_unchanged(view.as_ref(), &stopped_pending).await;
        }
        assert_eq!(
            view.read_intent(dead_stop.id).await.unwrap(),
            Some(dead_stop.clone())
        );
        assert_eq!(process.stopped(), stops);
        assert_eq!(rows(view.as_ref(), "r1", "t1", "a1").await, live_before);
        let actual = rows(view.as_ref(), "r2", "t2", "a2").await;
        assert_cancelled(&actual, FIRST_STARTUP_MS);
        if let Some(expected) = &dead_after_first_startup {
            assert_eq!(&actual, expected);
        } else {
            dead_after_first_startup = Some(actual);
        }
        assert_eq!(process.inner.probes.load(Ordering::SeqCst), probes);
        drop(view);
        finish.shutdown().await.unwrap();
        close.await;
    }
}

#[tokio::test]
async fn file_startup_retains_live_start_and_settles_later_page_once() {
    verify_repeated_startup(Backend::File).await;
}

#[tokio::test]
async fn sqlite_startup_retains_live_start_and_settles_later_page_once() {
    verify_repeated_startup(Backend::Sqlite).await;
}

const LIVE_START: &str = "linux:synthetic-boot:1";
const REPEATED_STARTUP_MS: i64 = 300;
const FINAL_STARTUP_MS: i64 = 400;

#[derive(Default)]
struct LaterPageObservation {
    probes: Mutex<Vec<u32>>,
}

#[async_trait::async_trait]
impl HeldProcessManager for LaterPageObservation {
    async fn spawn_held(
        &self,
        _: Box<dyn SpawnReservation>,
        _: HeldSpawn<'_>,
    ) -> orch_core::Result<HeldChild> {
        panic!("recovery attempted to launch a process");
    }

    fn observe(&self, pid: u32) -> orch_core::Result<Option<ProcessStart>> {
        let mut probes = self.probes.lock().unwrap();
        let first_later_page_probe = pid == DEAD_PID && !probes.contains(&DEAD_PID);
        probes.push(pid);
        match pid {
            PID => Ok(Some(ProcessStart::from_recorded(LIVE_START).unwrap())),
            DEAD_PID if first_later_page_probe => Err(orch_core::Error::other(OBSERVATION_FAULT)),
            DEAD_PID => Ok(None),
            _ => panic!("unexpected recovery observation of pid {pid}"),
        }
    }

    async fn stop_identified(
        &self,
        _: &ProcessIdentity,
        _: Duration,
    ) -> orch_core::Result<IdentifiedStop> {
        panic!("recovery attempted to signal a process");
    }
}

async fn verify_retry_after_later_page_error(backend: Backend) {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("store");
    let (initial, close) = backend.open(&path).await;
    let caller = caller();
    let storage = initial.storage(&caller).unwrap();
    let (live, mut early, dead, pending) = seed_pages(storage.as_ref()).await;
    storage
        .transaction(caller.clone(), Lane::Entities, |unit| {
            let row = unit.get(EntityKind::Run, "r1")?.unwrap();
            let Entity::Run(mut run) = row.entity else {
                unreachable!()
            };
            run.process_start = Some(LIVE_START.into());
            unit.update(Entity::Run(run), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();

    let view = storage.read(caller.clone()).await.unwrap();
    let first_page = view.read_pending_intents(0, MAX_ROWS).await.unwrap();
    assert_eq!(first_page.len(), MAX_ROWS);
    assert!(first_page.contains(&early));
    assert!(first_page.contains(&live));
    let tail = view
        .read_pending_intents(first_page.last().unwrap().id, MAX_ROWS)
        .await
        .unwrap();
    assert_eq!(tail.first(), Some(&dead));
    let live_before = rows(view.as_ref(), "r1", "t1", "a1").await;
    let dead_before = rows(view.as_ref(), "r2", "t2", "a2").await;
    assert!(dead_before.lease.is_some());
    drop(view);
    let process = OneStop::<LaterPageObservation>::default();
    assert_held_stops_are_counted(storage.as_ref(), &process).await;
    assert_eq!(process.stopped(), 0);

    let mut previous = initial.session.sequence;
    let lineage = initial.session.lineage.clone();
    let binding = RestartBinding {
        lease: live_before.lease.clone().unwrap(),
        session: previous,
        evidence: ExecutionIdentity::Local {
            boot_id: "synthetic-boot".into(),
            pid: PID,
            start_ticks: 1,
        },
    };
    close.await;
    drop((storage, initial));
    let holder = real::data(&path);
    let binding = tokio::task::spawn_blocking(move || {
        seed_offline_binding(&holder, matches!(backend, Backend::Sqlite), &binding);
        binding
    })
    .await
    .unwrap();

    let spool = crate::container::finish_spool::open(real::data(&root.path().join("spool")))
        .await
        .unwrap();
    let mut pending_after_failure = pending.clone();
    let dead_position = pending.partition_point(|intent| intent.id < dead.id);
    pending_after_failure.insert(dead_position, dead.clone());
    early.done_at = Some(FIRST_STARTUP_MS);
    let mut dead_done = dead.clone();
    dead_done.done_at = Some(SECOND_STARTUP_MS);
    let mut prefix_settled = None;
    let mut later_settled = None;
    let (mut dead_stop, stopped_pending) = without_dead_stop(&pending);

    // The second startup ends `r2`; only the next one may stop it, and once.
    for (now, expected_probes, stops) in [
        (FIRST_STARTUP_MS, &[PID, DEAD_PID][..], 0),
        (SECOND_STARTUP_MS, &[PID, DEAD_PID, PID, DEAD_PID][..], 0),
        (
            REPEATED_STARTUP_MS,
            &[PID, DEAD_PID, PID, DEAD_PID, PID][..],
            1,
        ),
        (
            FINAL_STARTUP_MS,
            &[PID, DEAD_PID, PID, DEAD_PID, PID, PID][..],
            1,
        ),
    ] {
        let (authority, close) = backend.open(&path).await;
        assert_eq!(authority.session.previous, Some(previous));
        assert_eq!(authority.session.lineage, lineage);
        assert!(binding.session < authority.session.sequence);
        previous = authority.session.sequence;
        let storage = authority.storage(&caller).unwrap();
        assert_eq!(
            read_binding(storage.as_ref()).await.as_ref(),
            Some(&binding)
        );
        let finish = Owner::new_runtime(
            storage.clone(),
            spool.clone(),
            caller.clone(),
            authority.session.lineage.clone(),
        );
        let result = PendingStarts::new(&authority, &caller, &process, &FixedClock::at(now))
            .unwrap()
            .recover(&finish)
            .await;
        let view = storage.read(caller.clone()).await.unwrap();
        assert_eq!(rows(view.as_ref(), "r1", "t1", "a1").await, live_before);
        assert_eq!(
            view.read_intent(early.id).await.unwrap().as_ref(),
            Some(&early)
        );
        let prefix = rows(view.as_ref(), "r3", "t3", "a3").await;
        assert_cancelled(&prefix, FIRST_STARTUP_MS);
        if let Some(expected) = &prefix_settled {
            assert_eq!(&prefix, expected, "retry rewrote the settled prefix");
        } else {
            prefix_settled = Some(prefix);
        }

        let later = rows(view.as_ref(), "r2", "t2", "a2").await;
        if now == FIRST_STARTUP_MS {
            assert_eq!(
                later, dead_before,
                "observation failure settled the later run"
            );
            assert!(
                matches!(
                    result,
                    Err(Error::Process(ref source)) if source.to_string() == OBSERVATION_FAULT
                ),
                "expected the later-page observation error, got {result:?}"
            );
            assert_eq!(
                view.read_intent(dead.id).await.unwrap().as_ref(),
                Some(&dead)
            );
            assert_pending_unchanged(view.as_ref(), &pending_after_failure).await;
        } else {
            let report = result.unwrap();
            assert!(report.claims_allowed());
            assert_eq!(report.pending, 0);
            assert_eq!(
                view.read_intent(dead.id).await.unwrap().as_ref(),
                Some(&dead_done)
            );
            if stops == 0 {
                assert_pending_unchanged(view.as_ref(), &pending).await;
            } else {
                dead_stop.done_at = Some(REPEATED_STARTUP_MS);
                assert_pending_unchanged(view.as_ref(), &stopped_pending).await;
            }
            assert_cancelled(&later, SECOND_STARTUP_MS);
            if let Some(expected) = &later_settled {
                assert_eq!(&later, expected, "repeated startup rewrote the later run");
            } else {
                later_settled = Some(later);
            }
        }

        assert_eq!(
            view.read_intent(dead_stop.id).await.unwrap(),
            Some(dead_stop.clone())
        );
        assert_eq!(process.stopped(), stops);
        assert_eq!(
            process.inner.probes.lock().unwrap().as_slice(),
            expected_probes
        );
        drop(view);
        assert_eq!(
            read_binding(storage.as_ref()).await.as_ref(),
            Some(&binding)
        );
        finish.shutdown().await.unwrap();
        close.await;
    }
}

#[tokio::test]
async fn file_startup_retries_later_page_after_observation_error() {
    verify_retry_after_later_page_error(Backend::File).await;
}

#[tokio::test]
async fn sqlite_startup_retries_later_page_after_observation_error() {
    verify_retry_after_later_page_error(Backend::Sqlite).await;
}
