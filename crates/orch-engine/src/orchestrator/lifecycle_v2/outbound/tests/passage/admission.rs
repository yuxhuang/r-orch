//! R85 on the inactive outbound route: one paired observation under the claim
//! gate, after replay and before the final seat. The link is scripted. These
//! proofs dispatch and are not run locally.

use super::*;
use crate::attention::inputs::{DiskProbe, SAMPLE_LIMIT};
use crate::disk_floor::FilesystemSpace;
use crate::joined_controls;
use crate::orchestrator::lifecycle_v2::{assembly::admission::DiskAdmission, coordinator};
use async_trait::async_trait;
use orch_core::store::{Entity, EntityKind, Filter, Lane, Record, StorageExt};
use orch_domain::TaskStatus;
use std::{path::PathBuf, sync::atomic::AtomicBool};

const DATA: &str = "/invented/data";
const WORKSPACES: &str = "/invented/workspaces";
const GIB: u64 = 1024 * 1024 * 1024;
const AT_FLOOR: u64 = 5 * GIB;
const SHORT: u64 = 5 * GIB - 1;
const TASK: &str = "tsk_r85";
const HANG_GUARD: Duration = Duration::from_secs(10);

#[derive(Clone, Copy)]
enum Reading {
    Free(u64),
    Denied,
    Hung,
}

struct Probe {
    readings: std::sync::Mutex<[Reading; 2]>,
    samples: AtomicUsize,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    dropped: AtomicUsize,
    /// When the hung call was last dropped, on the clock the sample limit uses.
    dropped_at: std::sync::Mutex<Option<tokio::time::Instant>>,
}

struct Dropped<'a>(&'a Probe);

impl Drop for Dropped<'_> {
    fn drop(&mut self) {
        *self.0.dropped_at.lock().expect("drop time") = Some(tokio::time::Instant::now());
        self.0.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

impl Probe {
    fn read(&self, data: Reading, workspaces: Reading) {
        *self.readings.lock().expect("readings") = [data, workspaces];
    }
}

#[async_trait]
impl DiskProbe for Probe {
    async fn space(&self, path: &Path) -> std::io::Result<FilesystemSpace> {
        self.samples.fetch_add(1, Ordering::SeqCst);
        let index = usize::from(path == Path::new(WORKSPACES));
        let reading = self.readings.lock().expect("readings")[index];
        match reading {
            Reading::Free(available_bytes) => Ok(FilesystemSpace {
                available_bytes,
                total_bytes: 10 * GIB,
            }),
            Reading::Denied => Err(std::io::ErrorKind::PermissionDenied.into()),
            Reading::Hung => {
                let _dropped = Dropped(self);
                self.entered.notify_one();
                self.release.notified().await;
                match self.readings.lock().expect("readings")[index] {
                    Reading::Free(available_bytes) => Ok(FilesystemSpace {
                        available_bytes,
                        total_bytes: 10 * GIB,
                    }),
                    Reading::Denied | Reading::Hung => {
                        Err(std::io::ErrorKind::PermissionDenied.into())
                    }
                }
            }
        }
    }
}

/// The passage directory, with the worker going offline on demand.
struct Offline {
    directory: Directory,
    online: Arc<AtomicBool>,
}

impl Offline {
    fn shown(&self, mut agent: Agent) -> Agent {
        if let Some(remote) = agent.remote.as_mut() {
            remote.online = self.online.load(Ordering::SeqCst);
        }
        agent
    }
}

#[async_trait]
impl RemoteReads for Offline {
    async fn observe(&self) -> orch_core::Result<Vec<(Agent, Option<String>)>> {
        let seen = self.directory.observe().await?;
        Ok(seen
            .into_iter()
            .map(|(agent, instance)| (self.shown(agent), instance))
            .collect())
    }

    async fn roster(&self, limit: usize) -> orch_core::Result<Option<Vec<Agent>>> {
        let roster = self.directory.roster(limit).await?;
        Ok(roster.map(|agents| agents.into_iter().map(|agent| self.shown(agent)).collect()))
    }

    async fn controller_id(&self) -> orch_core::Result<String> {
        self.directory.controller_id().await
    }
}

struct Held {
    _temp: tempfile::TempDir,
    owner: Inactive,
    outbound: Outbound,
    link: Arc<Link>,
    probe: Arc<Probe>,
    online: Arc<AtomicBool>,
}

async fn held() -> Held {
    held_with(Stops::default()).await
}

async fn held_with(stops: Stops) -> Held {
    let temp = tempfile::tempdir().expect("invented project");
    let root = temp.path();
    let (owner, _faults) = open_with_stops(root, acquire(root), stops.clone()).await;
    owner
        .storage
        .transaction(caller(), Lane::Entities, |unit| {
            let mut task = orch_core::test_support::make_task();
            task.id = TASK.into();
            task.status = TaskStatus::Todo;
            task.assignee = None;
            task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
            unit.create(Entity::Task(Box::new(task)))
        })
        .await
        .expect("seed remote task");
    let link = install(&owner).await;
    let online = Arc::new(AtomicBool::new(true));
    let outbound = outbound(
        &owner,
        owner.storage.clone(),
        Offline {
            directory: Directory::new(vec![projection()]),
            online: online.clone(),
        },
    );
    let probe = Arc::new(Probe {
        readings: std::sync::Mutex::new([Reading::Free(AT_FLOOR); 2]),
        samples: AtomicUsize::new(0),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
        dropped: AtomicUsize::new(0),
        dropped_at: std::sync::Mutex::new(None),
    });
    outbound.ask_disk(Arc::new(DiskAdmission::new(
        probe.clone(),
        PathBuf::from(DATA),
        PathBuf::from(WORKSPACES),
    )));
    Held {
        _temp: temp,
        owner,
        outbound,
        link,
        probe,
        online,
    }
}

fn request(key: &str) -> Request {
    Request {
        task: TASK.into(),
        agent: REMOTE.into(),
        key: full(key),
        explicit: false,
    }
}

impl Held {
    async fn start(&self, request: Request) -> Result<Dispatched> {
        tokio::time::timeout(HANG_GUARD, self.outbound.dispatch(request))
            .await
            .expect("the remote start settles")
    }

    async fn state(&self) -> (Option<Record>, usize, usize, usize, usize) {
        let view = self.owner.storage.read(caller()).await.expect("state");
        (
            view.get(EntityKind::Task, TASK).await.expect("task row"),
            view.read_leases().await.expect("leases").len(),
            coordinator::rows(
                view.as_ref(),
                Filter::Runs {
                    task: Some(TASK.into()),
                    agent: None,
                    finished_since: None,
                },
            )
            .await
            .expect("runs")
            .len(),
            self.link.count("pin:"),
            self.link.count("submit:"),
        )
    }

    async fn close(self) {
        self.owner.lifecycle.shutdown().await;
    }
}

/// Installs a Book whose latch is open, as a saved and refreshed `on` leaves it,
/// so that an automatic start passes the switch before the sample and only the
/// cut during the sample can refuse it.
fn dispatch_on(held: &Held) -> Arc<joined_controls::Controls> {
    use joined_controls::{Book, Controls, SaveEnd, Setting};

    let controls = Arc::new(Controls::new(std::time::Instant::now));
    controls.step(Book::activate);
    let on = controls
        .step(|book, seen| book.admit_set(Setting::On, seen))
        .expect("admit on");
    let ticket = controls.step(Book::pick).expect("pick on");
    assert!(controls.step(|book, seen| book.enter(ticket.serial, seen)));
    controls.step(|book, seen| {
        book.end(ticket.serial, SaveEnd::Durable { revision: 1 }, seen);
    });
    controls.step(|book, seen| book.refreshed(on, Some(1), seen));
    assert!(
        controls.step(Book::sample).dispatch_on,
        "dispatch is on before the sample"
    );
    held.owner.lifecycle.ask_controls(controls.clone());
    held.outbound.ask_controls(controls.clone());
    controls
}

#[tokio::test]
async fn r85_a_remote_start_under_the_floor_or_unavailable_writes_nothing() {
    let held = held().await;
    let before = held.state().await;
    assert_eq!((before.1, before.2, before.3, before.4), (0, 0, 0, 0));
    for (data, workspaces, low) in [
        (Reading::Free(SHORT), Reading::Free(AT_FLOOR), true),
        (Reading::Free(AT_FLOOR), Reading::Free(SHORT), true),
        (Reading::Denied, Reading::Free(AT_FLOOR), false),
        (Reading::Free(SHORT), Reading::Denied, false),
    ] {
        held.probe.read(data, workspaces);
        let result = held.start(request("low")).await;
        let refused = match result.as_ref() {
            Ok(Dispatched::Blocked("disk_floor")) => Some(true),
            Ok(Dispatched::Blocked("disk_unavailable")) => Some(false),
            _ => None,
        };
        assert_eq!(refused, Some(low), "{result:?}");
        assert_eq!(held.state().await, before, "a refused start wrote");
    }
    held.close().await;
}

#[tokio::test]
async fn r85_a_clear_pair_lets_the_remote_start_reserve_and_submit() {
    let held = held().await;
    let before = held.state().await;
    held.probe
        .read(Reading::Free(AT_FLOOR), Reading::Free(AT_FLOOR));
    let result = held.start(request("pass")).await;
    assert!(
        matches!(result.as_ref(), Ok(Dispatched::Submitted { .. })),
        "{result:?}"
    );
    let after = held.state().await;
    assert_eq!((after.1, after.2, after.3, after.4), (1, 1, 1, 1));
    assert_ne!(after.0, before.0);
    held.close().await;
}

#[tokio::test]
async fn r85_a_stored_receipt_and_a_changed_body_precede_the_floor() {
    let held = held().await;
    let started = held.start(request("kept")).await;
    assert!(
        matches!(started.as_ref(), Ok(Dispatched::Submitted { .. })),
        "{started:?}"
    );
    let after = held.state().await;
    let samples = held.probe.samples.load(Ordering::SeqCst);
    held.probe.read(Reading::Free(SHORT), Reading::Denied);

    let replayed = held.start(request("kept")).await;
    assert!(
        matches!(replayed.as_ref(), Ok(Dispatched::Replay(Some(_)))),
        "{replayed:?}"
    );
    let changed = Request {
        explicit: true,
        ..request("kept")
    };
    let conflict = held.start(changed).await;
    assert!(
        matches!(
            &conflict,
            Err(Error(coordinator::Error::Start(error)))
                if matches!(**error, StartError::RequestKeyConflict)
        ),
        "{conflict:?}"
    );
    assert_eq!(held.probe.samples.load(Ordering::SeqCst), samples);
    assert_eq!(held.state().await, after);
    held.close().await;
}

#[tokio::test]
async fn r85_a_seal_or_loss_during_a_sample_refuses_without_a_write() {
    for seal in [true, false] {
        let held = held().await;
        let controls = dispatch_on(&held);
        let before = held.state().await;
        held.probe.read(Reading::Hung, Reading::Free(AT_FLOOR));
        // The sample's deadline is taken after this instant, so a probe dropped
        // by that expiry is dropped at or after `started + SAMPLE_LIMIT`.
        let started = tokio::time::Instant::now();
        let result = {
            let outbound = held.outbound.dispatch(request("stopped"));
            tokio::pin!(outbound);
            tokio::select! {
                () = held.probe.entered.notified() => {}
                result = &mut outbound => panic!("sample ended before the stop: {result:?}"),
            }
            if seal {
                held.outbound.seal();
            } else {
                controls.fences().publish_loss();
                controls.fences().publish_stop(std::time::Instant::now());
            }
            tokio::time::timeout(HANG_GUARD, outbound)
                .await
                .expect("the stopped start settles")
        };
        let expected = if seal {
            "shutting_down"
        } else {
            "ownership_lost"
        };
        assert!(
            matches!(result.as_ref(), Ok(Dispatched::Blocked(reason)) if *reason == expected),
            "{seal} {result:?}"
        );
        assert_eq!(held.probe.dropped.load(Ordering::SeqCst), 1);
        let dropped_at = held
            .probe
            .dropped_at
            .lock()
            .expect("drop time")
            .expect("the hung probe was dropped");
        assert!(
            dropped_at < started + SAMPLE_LIMIT,
            "{seal}: the stop did not wake the sample; only its expiry dropped the probe"
        );
        assert_eq!(held.state().await, before, "a stopped sample wrote");
        held.close().await;
    }
}

#[tokio::test]
async fn r85_authority_or_link_loss_during_a_sample_refuses_without_a_write() {
    let held = held().await;
    let before = held.state().await;
    held.probe.read(Reading::Hung, Reading::Free(AT_FLOOR));
    let result = {
        let outbound = held.outbound.dispatch(request("link"));
        tokio::pin!(outbound);
        tokio::select! {
            () = held.probe.entered.notified() => {}
            result = &mut outbound => panic!("sample ended before the link loss: {result:?}"),
        }
        held.online.store(false, Ordering::SeqCst);
        held.probe
            .read(Reading::Free(AT_FLOOR), Reading::Free(AT_FLOOR));
        held.probe.release.notify_one();
        tokio::time::timeout(HANG_GUARD, outbound)
            .await
            .expect("the link-loss start settles")
    };
    assert!(
        matches!(result.as_ref(), Ok(Dispatched::Blocked("unavailable"))),
        "{result:?}"
    );
    assert_eq!(held.state().await, before, "a lost link wrote");
    held.close().await;

    let stops = Stops::default();
    let held = held_with(stops.clone()).await;
    let before = held.state().await;
    let baseline = stops.reads();
    held.probe.read(Reading::Hung, Reading::Free(AT_FLOOR));
    let result = {
        let outbound = held.outbound.dispatch(request("authority"));
        tokio::pin!(outbound);
        tokio::select! {
            () = held.probe.entered.notified() => {}
            result = &mut outbound => panic!("sample ended before the authority loss: {result:?}"),
        }
        stops.allow_reads(baseline);
        held.probe
            .read(Reading::Free(AT_FLOOR), Reading::Free(AT_FLOOR));
        held.probe.release.notify_one();
        tokio::time::timeout(HANG_GUARD, outbound)
            .await
            .expect("the authority-loss start settles")
    };
    assert!(
        result.as_ref().err().is_some_and(is_elapsed_stopped),
        "{result:?}"
    );
    assert_eq!(held.state().await, before, "a lost authority wrote");
    held.close().await;
}
