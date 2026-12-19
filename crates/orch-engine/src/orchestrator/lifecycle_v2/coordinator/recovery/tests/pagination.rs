use super::*;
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
    let mut previous = initial.session.sequence;
    close.await;
    drop((storage, initial));

    let caller = caller();
    let mut process = Vector::Alive.process();
    process.absent_pid = Some(DEAD_PID);
    let spool = crate::container::finish_spool::open(real::data(&root.path().join("spool")))
        .await
        .unwrap();
    early.done_at = Some(FIRST_STARTUP_MS);
    dead.done_at = Some(FIRST_STARTUP_MS);
    let mut dead_after_first_startup = None;

    for (now, probes) in [(FIRST_STARTUP_MS, 2), (SECOND_STARTUP_MS, 3)] {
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
        let report = startup(&authority, &process, &caller, &FixedClock::at(now))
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
        assert_pending_unchanged(view.as_ref(), &pending).await;
        assert_eq!(rows(view.as_ref(), "r1", "t1", "a1").await, live_before);
        let actual = rows(view.as_ref(), "r2", "t2", "a2").await;
        let (Entity::Run(run), Entity::Task(task), Entity::Agent(agent)) = (
            &actual.run.entity,
            &actual.task.entity,
            &actual.agent.entity,
        ) else {
            unreachable!()
        };
        assert_eq!(run.status, RunStatus::Cancelled);
        assert_eq!(run.finished_at, Some(iso_from_epoch_ms(FIRST_STARTUP_MS)));
        assert_eq!(task.status, TaskStatus::Cancelled);
        assert_eq!(agent.status, AgentStatus::Idle);
        assert_eq!(actual.lease, None);
        if let Some(expected) = &dead_after_first_startup {
            assert_eq!(&actual, expected);
        } else {
            dead_after_first_startup = Some(actual);
        }
        assert_eq!(process.probes.load(Ordering::SeqCst), probes);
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
