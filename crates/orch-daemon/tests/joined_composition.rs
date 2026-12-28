//! E137 integration coverage for the inactive transport and owner APIs.
#![cfg(target_os = "linux")]

use std::cell::RefCell;
use std::future::{Future, poll_fn};
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use orch_core::store::{
    Caller, Entity, EntityKind, Lane, Principal, Revision, Storage, StorageExt,
};
use orch_engine::container::{EngineSeams, NativeRuntime, NativeShutdown};
use orch_infra::data_dir::{DataDir, DataDirError, Holder, LegacyGuard, LockKind};
use orch_infra::process::EnvSnapshot;
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_infra::storage::paths::Paths;
use orch_infra::storage::remote::FileRemoteStore;
use orch_peer::NativePeerRuntime;
use tokio::sync::oneshot;

const BOUND: Duration = Duration::from_secs(15);
const TASK: &str = "tsk_composition";
const AGENT: &str = "agt_composition";

fn caller() -> Caller {
    Caller {
        project: "synthetic-composition".into(),
        principal: Principal::Owner {
            identity: "fixture-owner".into(),
        },
    }
}

fn holder() -> Holder {
    Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic-composition-holder".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    }
}

fn contender() -> Holder {
    Holder {
        started_at: "synthetic-composition-contender".into(),
        executable: "/synthetic/contender".into(),
        ..holder()
    }
}

/// Bounds a wait on a future that yields. Synchronous calls, including
/// destructors, are outside this bound.
async fn within<T>(step: &str, work: impl Future<Output = T>) -> T {
    tokio::time::timeout(BOUND, work)
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {step}"))
}

/// Field order is the synchronous fallback. The idle fixture exercises both
/// halves through their public APIs and has no registered peers.
struct Parts<T, O, G> {
    transport: T,
    owner: O,
    legacy_guard: G,
}

type Joined = Parts<NativePeerRuntime, NativeRuntime, LegacyGuard>;

struct Fixture {
    _root: tempfile::TempDir,
    paths: Paths,
    project: PathBuf,
    data: PathBuf,
    initial_revisions: (Revision, Revision),
}

impl Fixture {
    async fn new() -> Self {
        let root = tempfile::tempdir().expect("private fixture root");
        let project = root.path().join("project");
        let paths = Paths::new(&project);
        std::fs::create_dir_all(paths.root()).expect("invented project marker");
        std::fs::write(paths.root().join(".daemon-owner.lock"), b"").expect("invented legacy lock");
        let image = project.join("unused-image");
        std::fs::write(&image, b"#!/bin/sh\nexit 97\n").expect("inert fixture image");
        std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700))
            .expect("mark the fixture image executable");

        let data = root.path().join("data");
        let storage = SqliteStorage::open(
            Arc::new(DataDir::acquire(&data, &holder()).expect("acquire fresh data directory")),
            StorageOptions::default(),
        )
        .expect("open fixture storage");
        let initial_revisions = within(
            "seed transaction",
            storage.transaction(caller(), Lane::Entities, |unit| {
                let task = serde_json::from_value(serde_json::json!({
                    "id": TASK,
                    "title": "Invented composition task",
                    "description": "",
                    "status": "todo",
                    "priority": 2,
                    "created_at": "2026-01-01T00:00:00.000Z",
                    "updated_at": "2026-01-01T00:00:00.000Z",
                    "attempts": 0,
                    "max_attempts": 3,
                    "workspace_mode": "shared"
                }))
                .expect("valid fixture task");
                let agent = serde_json::from_value(serde_json::json!({
                    "id": AGENT,
                    "name": "Composition fixture agent",
                    "adapter": "shell",
                    "status": "idle",
                    "config": {"command": "exit 97"},
                    "stats": {
                        "tasks_completed": 0,
                        "tasks_failed": 0,
                        "total_runs": 0,
                        "total_runtime_ms": 0
                    }
                }))
                .expect("valid fixture agent");
                let task = unit.create(Entity::Task(Box::new(task)))?;
                let agent = unit.create(Entity::Agent(Box::new(agent)))?;
                Ok((task.revision, agent.revision))
            }),
        )
        .await
        .expect("store the invented task and agent");
        within("seed storage close", storage.close())
            .await
            .expect("close seed storage");
        drop(storage);

        Self {
            _root: root,
            paths,
            project,
            data,
            initial_revisions,
        }
    }

    fn legacy_guard(&self) -> LegacyGuard {
        LegacyGuard::acquire(&self.paths.root())
            .expect("acquire fixture's legacy guard")
            .expect("fixture lock file exists")
    }

    fn data_lock(&self) -> Arc<DataDir> {
        Arc::new(DataDir::acquire(&self.data, &holder()).expect("reacquire fixture data"))
    }

    async fn build(&self, data: Arc<DataDir>) -> NativeRuntime {
        within(
            "owner build",
            NativeRuntime::build(
                self.project.clone(),
                data,
                caller(),
                self.project.join("unused-image"),
                EnvSnapshot {
                    base: vec![("HOME".into(), self.project.as_os_str().into())],
                    forced: vec![],
                },
                EngineSeams {
                    global_config_path: Some(self.project.join("global.yml")),
                    claude_prompt_directory: Some(self.project.join("claude-prompts")),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("build fixture owner")
    }

    fn listener_status(&self) -> PathBuf {
        self.paths.remotes_dir().join("_listener.json")
    }

    async fn prepare(&self, owner: &NativeRuntime) -> NativePeerRuntime {
        let transport = within(
            "loopback transport preparation",
            NativePeerRuntime::prepare_with_worker(
                owner.owner(),
                owner.take_issuer().expect("take the fixture issuer"),
                FileRemoteStore::new(self.paths.clone()),
                self.listener_status(),
                "127.0.0.1:0",
            ),
        )
        .await
        .expect("prepare the fixture transport");
        let addr = transport.listen_addr().expect("fixture listener bound");
        assert!(addr.ip().is_loopback());
        transport
    }

    async fn start(&self, legacy_guard: LegacyGuard, data: Arc<DataDir>) -> Joined {
        let owner = self.build(data).await;
        let mut transport = self.prepare(&owner).await;
        let recovered = transport.take_recovered();
        assert!(recovered.is_empty(), "fixture has no prior peer execution");
        owner
            .install_transport(
                transport.bridge(),
                transport.execution_authority(),
                recovered,
            )
            .expect("install the fixture transport");
        transport.start();
        within("listener status publication", async {
            let status = self.listener_status();
            loop {
                match tokio::fs::metadata(&status).await {
                    Ok(_) => break,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => panic!("read fixture listener status: {error}"),
                }
            }
        })
        .await;
        Joined {
            transport,
            owner,
            legacy_guard,
        }
    }

    fn assert_legacy_held(&self) {
        assert!(matches!(
            LegacyGuard::acquire(&self.paths.root()),
            Err(DataDirError::LegacyHeld)
        ));
    }

    async fn eventual_data_lock(&self) -> DataDir {
        within("release of the fixture data lock after Drop", async {
            loop {
                match DataDir::acquire(&self.data, &holder()) {
                    Ok(data) => break data,
                    Err(DataDirError::Held(_)) => tokio::task::yield_now().await,
                    Err(error) => panic!("reacquire fixture data: {error}"),
                }
            }
        })
        .await
    }

    async fn assert_nothing_given_out(&self, directory: DataDir) {
        let storage = SqliteStorage::open(Arc::new(directory), StorageOptions::default())
            .expect("reopen fixture data after stop");
        let records = within("row count read", storage.database_records(caller()))
            .await
            .expect("read row counts");
        for table in ["runs", "leases", "intents"] {
            let count = records
                .project_rows
                .iter()
                .find(|(name, _)| *name == table)
                .unwrap_or_else(|| panic!("status omitted fixture table {table}"));
            // The fixture seeds no intents of any kind, including process.start.
            assert_eq!(count.1, 0, "unexpected fixture rows in {table}");
        }
        assert_eq!(
            records
                .daemon_rows
                .iter()
                .find(|(table, _)| *table == "intents"),
            Some(&("intents", 0)),
            "unexpected daemon-wide intent rows"
        );
        let snapshot = within("entity snapshot open", storage.read(caller()))
            .await
            .expect("read fixture entities");
        for (kind, id, expected) in [
            (EntityKind::Task, TASK, self.initial_revisions.0),
            (EntityKind::Agent, AGENT, self.initial_revisions.1),
        ] {
            let row = within("seeded row read", snapshot.get(kind, id))
                .await
                .expect("read row")
                .expect("seeded row");
            assert_eq!(row.revision, expected, "{id} revision changed");
        }
        drop(snapshot);
        assert!(
            !self
                .paths
                .workspaces_dir()
                .try_exists()
                .expect("check workspace path")
        );
        within("verification storage close", storage.close())
            .await
            .expect("close verification storage");
    }

    async fn assert_immediate_reopen(&self) {
        let _legacy = self.legacy_guard();
        let data = DataDir::acquire(&self.data, &holder()).expect("stop released the data lock");
        self.assert_nothing_given_out(data).await;
    }
}

async fn stop_idle(owner: NativeRuntime) -> NativeShutdown {
    within("owner stop after transport exit", async move {
        owner
            .stop()
            .wait()
            .await
            .as_ref()
            .expect("clean owner stop")
            .clone()
    })
    .await
}

#[tokio::test]
async fn idle_listener_ends_before_owner_stop_and_legacy_guard_release() {
    let fixture = Fixture::new().await;
    let Joined {
        transport,
        owner,
        legacy_guard,
    } = fixture
        .start(fixture.legacy_guard(), fixture.data_lock())
        .await;
    let weak_owner = Arc::downgrade(&owner.owner());

    within("transport shutdown", transport.shutdown()).await;
    assert!(
        !fixture
            .listener_status()
            .try_exists()
            .expect("check listener cleanup")
    );
    fixture.assert_legacy_held();
    let report = stop_idle(owner).await;
    assert_eq!(report.failed, 0);
    assert!(report.workspace_outstanding.is_empty());
    assert!(
        weak_owner.upgrade().is_none(),
        "transport or owner retained the facade"
    );
    fixture.assert_legacy_held();
    drop(legacy_guard);
    fixture.assert_immediate_reopen().await;
}

#[tokio::test]
async fn dropping_idle_transport_and_owner_releases_both_locks() {
    let fixture = Fixture::new().await;
    let joined = fixture
        .start(fixture.legacy_guard(), fixture.data_lock())
        .await;
    let weak_owner = Arc::downgrade(&joined.owner.owner());
    drop(joined);

    let _legacy = fixture.legacy_guard();
    let data = fixture.eventual_data_lock().await;
    assert!(weak_owner.upgrade().is_none());
    assert!(
        !fixture
            .listener_status()
            .try_exists()
            .expect("check listener cleanup")
    );
    fixture.assert_nothing_given_out(data).await;
}

#[tokio::test]
async fn metadata_identity_refusal_after_build_still_allows_clean_stop() {
    let fixture = Fixture::new().await;
    let legacy_guard = fixture.legacy_guard();
    let owner = fixture.build(fixture.data_lock()).await;
    let other = Paths::new(fixture.project.join("other-identity"));
    let result = within(
        "transport refusal after worker preparation",
        NativePeerRuntime::prepare_with_worker(
            owner.owner(),
            owner.take_issuer().expect("take the fixture issuer"),
            FileRemoteStore::new(other),
            fixture.listener_status(),
            "127.0.0.1:0",
        ),
    )
    .await;
    assert!(
        matches!(result, Err(error) if error.to_string().contains("metadata identity mismatch"))
    );
    assert!(
        !fixture
            .listener_status()
            .try_exists()
            .expect("check refused listener")
    );
    assert_eq!(stop_idle(owner).await.failed, 0);
    fixture.assert_legacy_held();
    drop(legacy_guard);
    fixture.assert_immediate_reopen().await;
}

#[tokio::test]
async fn stopping_after_build_without_transport_releases_data() {
    let fixture = Fixture::new().await;
    let legacy_guard = fixture.legacy_guard();
    let owner = fixture.build(fixture.data_lock()).await;

    assert_eq!(stop_idle(owner).await.failed, 0);
    assert!(
        !fixture
            .listener_status()
            .try_exists()
            .expect("check absent listener")
    );
    fixture.assert_legacy_held();
    drop(legacy_guard);
    fixture.assert_immediate_reopen().await;
}

#[tokio::test]
async fn duplicate_transport_install_refuses_and_prepared_transport_can_exit() {
    let fixture = Fixture::new().await;
    let legacy_guard = fixture.legacy_guard();
    let owner = fixture.build(fixture.data_lock()).await;
    let mut transport = fixture.prepare(&owner).await;
    let recovered = transport.take_recovered();
    assert!(recovered.is_empty());
    owner
        .install_transport(
            transport.bridge(),
            transport.execution_authority(),
            recovered,
        )
        .expect("install the fixture transport once");
    let refusal = owner
        .install_transport(transport.bridge(), transport.execution_authority(), vec![])
        .expect_err("a second install must be refused before start");
    assert_eq!(
        refusal.to_string(),
        "native peer stream or original association differs"
    );

    within("unstarted transport shutdown", transport.shutdown()).await;
    assert_eq!(stop_idle(owner).await.failed, 0);
    assert!(
        !fixture
            .listener_status()
            .try_exists()
            .expect("check unstarted listener")
    );
    fixture.assert_legacy_held();
    drop(legacy_guard);
    fixture.assert_immediate_reopen().await;
}

#[tokio::test]
async fn retained_data_guard_reports_incomplete_stop_until_released() {
    let fixture = Fixture::new().await;
    let legacy_guard = fixture.legacy_guard();
    let spare = fixture.data_lock();
    let Joined {
        transport,
        owner,
        legacy_guard,
    } = fixture.start(legacy_guard, spare.clone()).await;
    within("transport shutdown", transport.shutdown()).await;
    let mut stop = owner.stop();
    let error = within("retained directory diagnosis", stop.wait())
        .await
        .as_ref()
        .expect_err("retained data guard must prevent clean stop");
    assert!(!error.directory_free);
    assert!(error.settled.is_some());
    assert!(error.storage.is_none());
    assert_eq!(Arc::strong_count(&spare), 1, "only the spare lock remains");
    assert!(matches!(
        DataDir::acquire(&fixture.data, &contender()),
        Err(DataDirError::Held(recorded))
            if recorded.contains(&holder().started_at)
                && !recorded.contains(&contender().started_at)
    ));
    fixture.assert_legacy_held();
    drop(spare);
    drop(legacy_guard);
    drop(DataDir::acquire(&fixture.data, &contender()).expect("release admits the contender"));
    fixture.assert_immediate_reopen().await;
}

/// A caller that keeps both locks past the stop gives its own share up and
/// gets the directory back. A guard somebody else retains is still reported.
#[tokio::test]
async fn a_caller_given_the_directory_back_is_told_of_a_retained_guard() {
    for retained in [false, true] {
        let fixture = Fixture::new().await;
        let spare = fixture.data_lock();
        let Joined {
            transport,
            owner,
            legacy_guard,
        } = fixture.start(fixture.legacy_guard(), spare.clone()).await;
        let spare = retained.then_some(spare);
        within("transport shutdown", transport.shutdown()).await;
        let (give_back, returned) = oneshot::channel();
        let mut stop = owner.stop_admitted_giving_back(tokio::time::Instant::now(), give_back);
        match within("stop", stop.wait()).await {
            Ok(report) => assert!(!retained && report.failed == 0, "{report:?}"),
            Err(error) => assert!(
                retained
                    && !error.directory_free
                    && error.settled.is_some()
                    && error.storage.is_none(),
                "{error}"
            ),
        }
        let returned = within("the directory back", returned)
            .await
            .expect("the stop sends the directory back");
        assert!(matches!(
            DataDir::acquire(&fixture.data, &contender()),
            Err(DataDirError::Held(_))
        ));
        fixture.assert_legacy_held();
        drop(returned);
        if let Some(spare) = spare {
            assert!(matches!(
                DataDir::acquire(&fixture.data, &contender()),
                Err(DataDirError::Held(_))
            ));
            drop(spare);
        }
        drop(legacy_guard);
        fixture.assert_immediate_reopen().await;
    }
}

/// Covers a lost read reply, cancellation and retry of the stop wait, callback
/// settlement and eventual reacquisition.
///
/// The pending and lock checks run before the spawned stop driver has had a
/// turn on this current-thread runtime. They do not show that stop joins the
/// parked callback. That stays open until a synchronized witness of the
/// driver's progress exists; a sleep or a yield would prove no progress.
#[tokio::test]
async fn lost_read_reply_and_cancelled_stop_wait_retry_settles_callback_and_reacquires() {
    let fixture = Fixture::new().await;
    let Joined {
        transport,
        owner,
        legacy_guard,
    } = fixture
        .start(fixture.legacy_guard(), fixture.data_lock())
        .await;
    let (entered, entry) = oneshot::channel();
    let (resume, release) = oneshot::channel();
    let (finished, settlement) = oneshot::channel();
    let reply = owner.read(caller(), move |snapshot| {
        Box::pin(async move {
            entered.send(()).expect("signal snapshot admission");
            release.await.expect("release fixture callback");
            finished
                .send(snapshot.caller().project.clone())
                .expect("signal callback settlement");
        })
    });
    within("entry into the read callback", entry)
        .await
        .expect("callback entered");
    drop(reply);
    within(
        "transport shutdown with admitted read",
        transport.shutdown(),
    )
    .await;

    let mut stop = owner.stop();
    {
        let mut first_wait = pin!(stop.wait());
        let result = poll_fn(|cx| Poll::Ready(first_wait.as_mut().poll(cx))).await;
        assert!(
            result.is_pending(),
            "first poll of the stop wait is pending"
        );
    }
    assert!(matches!(
        DataDir::acquire(&fixture.data, &holder()),
        Err(DataDirError::Held(_))
    ));
    fixture.assert_legacy_held();
    resume
        .send(())
        .expect("callback still owned after reply loss");
    assert_eq!(
        within("settlement after reply loss", settlement)
            .await
            .expect("callback settled"),
        caller().project
    );
    let report = within("second wait for the same stop", stop.wait())
        .await
        .as_ref()
        .expect("stop completed after callback release");
    assert_eq!(report.failed, 0);
    drop(legacy_guard);
    fixture.assert_immediate_reopen().await;
}

#[test]
fn synchronous_drop_releases_transport_then_owner_then_guard() {
    struct Marker<'a>(&'static str, &'a RefCell<Vec<&'static str>>);

    impl Drop for Marker<'_> {
        fn drop(&mut self) {
            self.1.borrow_mut().push(self.0);
        }
    }

    let order = RefCell::new(Vec::new());
    drop(Parts {
        transport: Marker("transport", &order),
        owner: Marker("owner", &order),
        legacy_guard: Marker("legacy guard", &order),
    });
    assert_eq!(order.into_inner(), ["transport", "owner", "legacy guard"]);
}
