//! R85 on the inactive outbound route: one paired observation under the claim
//! gate, after replay and before the final seat. The link is scripted. These
//! proofs dispatch and are not run locally.

use super::*;
use crate::attention::inputs::DiskProbe;
use crate::container::{
    EngineSeams,
    assembly::{ElapsedSeam, Inactive, TestSeam, build_with_seam},
};
use crate::disk_floor::FilesystemSpace;
use crate::joined_controls;
use crate::orchestrator::lifecycle_v2::{assembly::admission::DiskAdmission, coordinator};
use async_trait::async_trait;
use orch_core::{
    store::{Entity, EntityKind, Filter, Lane, Record, StorageExt},
    test_support::{FixedClock, SeqIdGenerator},
};
use orch_domain::TaskStatus;
use orch_infra::{
    data_dir::{DataDir, Holder, LockKind},
    process::EnvSnapshot,
    skills::FileSkillLoader,
    storage::Paths,
    template::LiquidTemplateEngine,
};
use std::{
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    time::Duration,
};

const DATA: &str = "/invented/data";
const WORKSPACES: &str = "/invented/workspaces";
const GIB: u64 = 1024 * 1024 * 1024;
const AT_FLOOR: u64 = 5 * GIB;
const SHORT: u64 = 5 * GIB - 1;
const NOW: i64 = 1_796_000_000_000;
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
}

struct Dropped<'a>(&'a AtomicUsize);

impl Drop for Dropped<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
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
                let _dropped = Dropped(&self.dropped);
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

#[derive(Clone)]
struct Directory {
    online: Arc<AtomicBool>,
}

impl Directory {
    fn new() -> Self {
        Self {
            online: Arc::new(AtomicBool::new(true)),
        }
    }

    fn projected(&self) -> Agent {
        let mut agent = projection();
        if let Some(remote) = agent.remote.as_mut() {
            remote.online = self.online.load(Ordering::SeqCst);
        }
        agent
    }
}

#[async_trait]
impl RemoteReads for Directory {
    async fn observe(&self) -> orch_core::Result<Vec<(Agent, Option<String>)>> {
        Ok(vec![(self.projected(), Some(INSTANCE.into()))])
    }

    async fn roster(&self, limit: usize) -> orch_core::Result<Option<Vec<Agent>>> {
        Ok((limit >= 1).then(|| vec![self.projected()]))
    }

    async fn controller_id(&self) -> orch_core::Result<String> {
        Ok(CONTROLLER.into())
    }
}

struct Held {
    _temp: tempfile::TempDir,
    owner: Inactive,
    outbound: Outbound,
    link: Arc<Link>,
    probe: Arc<Probe>,
    directory: Directory,
    stops: Stops,
}

async fn held() -> Held {
    held_with(Stops::default()).await
}

async fn held_with(stops: Stops) -> Held {
    let temp = tempfile::tempdir().expect("invented project");
    let root = temp.path();
    let paths = Paths::new(root);
    std::fs::create_dir_all(paths.root()).expect("project root");
    let image = root.join("unused-held-image");
    std::fs::write(&image, "#!/bin/sh\nexit 127\n").expect("held image");
    std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700)).expect("image mode");
    let data = Arc::new(
        DataDir::acquire(
            &root.join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "synthetic".into(),
            },
        )
        .expect("data dir"),
    );
    let (send, _faults) = std::sync::mpsc::channel();
    let owner = build_with_seam(
        root.into(),
        data,
        caller(),
        image,
        EnvSnapshot {
            base: vec![("HOME".into(), root.as_os_str().into())],
            forced: vec![],
        },
        EngineSeams {
            clock: Arc::new(FixedClock::at(NOW)),
            ids: Arc::new(SeqIdGenerator::new()),
            global_config_path: Some(root.join("global.yml")),
            claude_prompt_directory: Some(root.join("prompts")),
        },
        ElapsedSeam {
            source: Some(Box::new(stops.clone())),
        },
        TestSeam {
            faults: Some(send),
            gate: None,
        },
    )
    .await
    .expect("inactive owner");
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
    let recovery = owner.peer.prepare().await.expect("prepare");
    let link = Link::new(
        owner.storage.clone(),
        owner.peer.take_issuer().expect("issuer"),
    );
    let handles = recovery
        .iter()
        .map(|_| orch_core::remote::RemoteExecuteHandle {
            pid: 0,
            events: Box::pin(futures::stream::pending()),
        })
        .collect();
    owner
        .peer
        .install(link.clone(), link.clone(), handles)
        .expect("install scripted link");
    let directory = Directory::new();
    let outbound = Outbound::new(
        owner.storage.clone(),
        caller(),
        owner.lifecycle.clone(),
        owner.peer.clone(),
        Arc::new(directory.clone()),
        Arc::new(LiquidTemplateEngine::new()),
        Arc::new(FileSkillLoader::new()),
        orch_domain::default_config(),
        Arc::new(FixedClock::at(NOW)),
        Arc::new(SeqIdGenerator::new()),
        Arc::new(crate::events::EventBus::new()),
    );
    let probe = Arc::new(Probe {
        readings: std::sync::Mutex::new([Reading::Free(AT_FLOOR); 2]),
        samples: AtomicUsize::new(0),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
        dropped: AtomicUsize::new(0),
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
        directory,
        stops,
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
        let controls = Arc::new(joined_controls::Controls::new(std::time::Instant::now));
        controls.step(joined_controls::Book::activate);
        held.owner.lifecycle.ask_controls(controls.clone());
        held.outbound.ask_controls(controls.clone());
        let before = held.state().await;
        held.probe.read(Reading::Hung, Reading::Free(AT_FLOOR));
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
        held.directory.online.store(false, Ordering::SeqCst);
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
