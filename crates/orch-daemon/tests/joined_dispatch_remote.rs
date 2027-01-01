//! Reusable R44 remote storage fixture and sensitivity controls for
//! `tsk_DH-Nqh1`, and hosted-only proofs of the remote entry.
//!
//! The storage controls spawn no process. No fixture opens a network socket,
//! an existing project, or an ambient home directory.
//! Every test seeds an invented project in its own temporary root: saved off,
//! except the `r157_remote_*` cases, which save on. Of those, only
//! `r157_remote_storage_*` is a storage control; the rest are joined.
//!
//! The storage controls never enter local or remote dispatch. They check that
//! saved-off persists across reopen, snapshot durable dispatch state and remote
//! entry work (tasks/claims, local agents, runs, run events/gaps, leases,
//! retries, intents, and SQLite peer reservations), prove that direct storage
//! mutations are detected by the refusal comparator while unrelated rows stay
//! untouched, and pin the distinct #1568 shutdown-seal and #1569 drain-alone
//! refusal expectations for future hosted-only joined proofs.
//!
//! The joined tests at the end are the scoped exception: they call the remote
//! entry of the inactive runtime over invented work, a synthetic peer record and
//! an in-process link that only records its calls. A hosted sensitivity control
//! attempts one synthetic bootstrap that exits before any handshake. These
//! joined proofs are for hosted CI and are **not run locally**.
//!
//! # Binding amendment (verbatim from `tsk_1eH7rBy` and E561)
//!
//! For every joined piece, including 1b, 3b, 2 and 3, never call dispatch,
//! local or remote, even after stop, in private checks, or in negative
//! controls. Prove the nothing-given-out assertion can fail by writing the
//! changed row through storage or by inspection. Exclude both throwaway
//! controls and the similar-command module run entirely. E504 forbids further
//! local execution of the affected module, including via suites or variants.
//! Hosted CI is first counted execution. PR testing text for it must say
//! "not run locally". Carry this amendment verbatim into every successor brief
//! and review.
#![cfg(target_os = "linux")]

use std::fs;
use std::future::Future;
use std::io::{self, ErrorKind};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use orch_core::clock::{Clock, iso_from_epoch_ms};
use orch_core::process::{
    EnvInheritance, HeldEntry, HeldSpawn, NoopSpawnAdmission, SpawnAdmission, StdioMode,
};
use orch_core::remote::{
    RemoteBridge, RemoteExecuteHandle, RemoteExecutionAuthority, RemoteSubmit,
};
use orch_core::store::events::{EventGap, SequencedEvent};
use orch_core::store::intents::{Intent, IntentPayload};
use orch_core::store::leases::restart::{
    PeerDiscovery, PeerReservation, PeerReservationRecord, PeerReservationState,
};
use orch_core::store::leases::{ClaimOutcome, ClaimedRunOutcome, Lease, NewLease};
use orch_core::store::request_keys::{KeyCheck, RequestScope};
use orch_core::store::retries::Retry;
use orch_core::store::{
    Caller, ConfigEntry, Entity, EntityKind, Filter, Lane, PageRequest, Principal, Record,
    Revision, Storage, StorageExt, StoreError,
};
use orch_domain::{LinkState, Message, RemoteConfig, RemoteStatus, Run, RunStatus, TaskStatus};
use orch_engine::attention::inputs::DiskProbe;
use orch_engine::container::{
    EngineSeams, NativeRemoteDispatch, NativeRemoteError, NativeRemoteOutcome, NativeRuntime,
    NativeShutdown, NativeStopError,
};
use orch_engine::disk_floor::FilesystemSpace;
use orch_engine::joined_controls::{Controls, Refusal as ControlsRefusal};
use orch_engine::maintenance::dispatch::{self, DataOrigin, DispatchReason, StartupDispatch};
use orch_engine::orchestrator::claim_v2::Refusal as ClaimRefusal;
use orch_engine::peer_facade::PeerFacade;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::process::EnvSnapshot;
use orch_infra::process::gate::SpawnWork;
use orch_infra::process::held::{LaunchRecord, LaunchSettlement, LinuxHeldProcessManager};
use orch_infra::sqlite::{
    ConnectionRole, SqliteStorage, StorageOptions, Synchronous, open_connection,
};
use orch_infra::storage::paths::Paths;
use orch_infra::storage::remote::{FileRemoteStore, RemoteAgentDirectory};
use orch_infra::storage::v2::FileStorage;
use serde_json::json;

pub const PROJECT: &str = "r44-remote-fixture";
pub const TASK: &str = "tsk_r44remote";
pub const CANARY_TASK: &str = "tsk_r44canary";
pub const CANARY_AGENT: &str = "agt_r44local";
pub const REMOTE_ALIAS: &str = "worker-alpha";
pub const REMOTE_AGENT: &str = "w-agent@worker-alpha";
pub const CONTROLLER_ID: &str = "controller-r44-fixture";
pub const PRIOR_RUN: &str = "run_r44prior";
pub const MUTATED_RUN: &str = "run_r44probe";
pub const DUE: i64 = 1_767_225_600_010;
pub const NOW: i64 = DUE + 1_000;

const DISPATCH_CONFIG_KEY: &str = "dispatch";
const DISPATCH_REASON_CONFIG_KEY: &str = "dispatch-reason";
const STARTED: &[u8] = b"started\n";
const STAMP: &str = "2026-01-01T00:00:00.000Z";
const MIN_INTENT_PROBE_ID: u64 = 8;

/// Owner caller for the invented R44 remote fixture project.
pub fn owner_caller() -> Caller {
    Caller {
        project: PROJECT.into(),
        principal: Principal::Owner {
            identity: "r44-fixture-owner".into(),
        },
    }
}

/// Non-owner worker caller for authorization refusal checks.
pub fn worker_caller() -> Caller {
    Caller {
        project: PROJECT.into(),
        principal: Principal::Worker {
            identity: "r44-fixture-worker".into(),
        },
    }
}

/// Durable saved dispatch state captured from either storage backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavedSwitchState {
    pub enabled: Option<bool>,
    pub origin: Option<String>,
    pub revision: Option<u64>,
}

/// Backend handle that exposes the shared `Storage` port and the backend's
/// durable saved-dispatch representation without opening any daemon or runtime.
pub enum DispatchStore<'a> {
    /// File-reference store persists the fixture's durable switch under
    /// `Entity::Config` (`dispatch` / `dispatch-reason`) because `FileStorage`
    /// has no SQLite `daemon_config` table.
    File(&'a FileStorage),
    /// SQLite store uses the landed `SqliteStorage::saved_dispatch` adapter
    /// backed by `daemon_config`.
    Sqlite(&'a SqliteStorage),
}

impl<'a> DispatchStore<'a> {
    pub fn storage(&self) -> &'a dyn Storage {
        match self {
            Self::File(store) => *store,
            Self::Sqlite(store) => *store,
        }
    }

    pub fn supports_peer_reservations(&self) -> bool {
        matches!(self, Self::Sqlite(_))
    }

    /// Persist durable dispatch state on this backend.
    pub async fn save_dispatch(&self, enabled: bool) {
        match self {
            Self::Sqlite(store) => {
                let saved = store
                    .saved_dispatch(owner_caller())
                    .expect("owner opens SQLite saved dispatch store");
                saved
                    .save(enabled)
                    .await
                    .expect("commit SQLite saved dispatch state");
            }
            Self::File(store) => {
                let value = if enabled { "on" } else { "off" };
                store
                    .transaction(owner_caller(), Lane::Maintenance, move |unit| {
                        let entry = Entity::Config(ConfigEntry {
                            key: DISPATCH_CONFIG_KEY.into(),
                            value: value.into(),
                        });
                        match unit.get(EntityKind::Config, DISPATCH_CONFIG_KEY)? {
                            Some(existing) => {
                                let same = matches!(
                                    &existing.entity,
                                    Entity::Config(cfg) if cfg.value == value
                                );
                                if !same {
                                    unit.update(entry, existing.revision)?;
                                }
                            }
                            None => {
                                unit.create(entry)?;
                            }
                        }
                        if let Some(reason) =
                            unit.get(EntityKind::Config, DISPATCH_REASON_CONFIG_KEY)?
                        {
                            unit.delete(
                                EntityKind::Config,
                                DISPATCH_REASON_CONFIG_KEY,
                                reason.revision,
                            )?;
                        }
                        Ok(())
                    })
                    .await
                    .expect("commit file-reference saved dispatch state");
            }
        }
    }

    /// Read durable dispatch state from this backend.
    pub async fn read_dispatch(&self) -> SavedSwitchState {
        match self {
            Self::Sqlite(store) => {
                let saved = store
                    .saved_dispatch(owner_caller())
                    .expect("owner opens SQLite saved dispatch store");
                let pair = saved
                    .load_with_origin()
                    .await
                    .expect("read SQLite saved dispatch and origin");
                let current = saved
                    .current()
                    .await
                    .expect("read SQLite saved dispatch revision");
                match (pair, current) {
                    (Some((enabled, origin)), Some(row)) => {
                        assert_eq!(
                            row.enabled, enabled,
                            "SQLite load_with_origin and current disagreed"
                        );
                        SavedSwitchState {
                            enabled: Some(enabled),
                            origin: origin.map(str::to_owned),
                            revision: Some(row.revision),
                        }
                    }
                    (None, None) => SavedSwitchState {
                        enabled: None,
                        origin: None,
                        revision: None,
                    },
                    (pair, current) => {
                        panic!("inconsistent SQLite saved dispatch reads: {pair:?} vs {current:?}")
                    }
                }
            }
            Self::File(store) => {
                let view = store
                    .read(owner_caller())
                    .await
                    .expect("open file-reference read snapshot");
                let switch = view
                    .get(EntityKind::Config, DISPATCH_CONFIG_KEY)
                    .await
                    .expect("read file-reference dispatch config");
                let reason = view
                    .get(EntityKind::Config, DISPATCH_REASON_CONFIG_KEY)
                    .await
                    .expect("read file-reference dispatch-reason config");
                let origin = reason.map(|row| match row.entity {
                    Entity::Config(cfg) => cfg.value,
                    other => panic!("unexpected entity for dispatch-reason: {other:?}"),
                });
                match switch {
                    None => {
                        assert!(
                            origin.is_none(),
                            "file-reference dispatch-reason present without dispatch switch"
                        );
                        SavedSwitchState {
                            enabled: None,
                            origin: None,
                            revision: None,
                        }
                    }
                    Some(row) => {
                        let Entity::Config(cfg) = row.entity else {
                            panic!("unexpected entity for dispatch: {:?}", row.entity);
                        };
                        let enabled = match cfg.value.as_str() {
                            "on" => true,
                            "off" => false,
                            other => panic!("unexpected file-reference dispatch value: {other:?}"),
                        };
                        SavedSwitchState {
                            enabled: Some(enabled),
                            origin,
                            revision: Some(row.revision.get()),
                        }
                    }
                }
            }
        }
    }
}

/// Owns a fresh invented project and data root. Drop store handles and `DataDir`
/// before dropping this value.
pub struct Project {
    pub project_root: PathBuf,
    pub data_root: PathBuf,
    pub home: PathBuf,
    pub agent_program: PathBuf,
    marker: PathBuf,
    _root: tempfile::TempDir,
}

impl Project {
    /// Fresh invented project with an inert synthetic worker-witness program.
    /// This storage-only fixture never executes `agent_program`.
    pub fn fresh() -> Self {
        let root = tempfile::tempdir().expect("create a private R44 remote fixture root");
        let project_root = root.path().join("project");
        let data_root = root.path().join("data");
        let home = root.path().join("home");
        fs::create_dir_all(project_root.join(".orchestry"))
            .expect("create invented project marker directory");
        fs::create_dir(&home).expect("create invented fixture home");
        let agent_program = project_root.join("fake-remote-agent");
        let marker = project_root.join("fake-remote-agent.starts");

        // Shell builtins only, never invoked by local storage-only controls.
        let program = b"#!/bin/sh\nset -eu\nprintf 'started\\n' >> \"$0.starts\"\n";
        fs::write(&agent_program, program).expect("write synthetic remote agent witness");
        fs::set_permissions(&agent_program, fs::Permissions::from_mode(0o700))
            .expect("make synthetic remote agent witness executable");

        Self {
            project_root,
            data_root,
            home,
            agent_program,
            marker,
            _root: root,
        }
    }

    pub fn lock_data(&self) -> Arc<DataDir> {
        Arc::new(
            DataDir::acquire(
                &self.data_root,
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: STAMP.into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .expect("lock the fresh R44 fixture data directory"),
        )
    }

    fn canary_command(&self) -> String {
        let path = self
            .agent_program
            .to_str()
            .expect("UTF-8 fixture program path");
        format!("exec '{}'", path.replace('\'', "'\\''"))
    }

    /// Count synthetic agent releases recorded in the marker file.
    pub fn starts(&self) -> usize {
        match fs::read(&self.marker) {
            Ok(bytes) => {
                let (lines, remainder) = bytes.as_chunks::<{ STARTED.len() }>();
                assert!(
                    lines.iter().all(|line| line.as_slice() == STARTED),
                    "invalid synthetic agent witness"
                );
                assert!(remainder.is_empty(), "partial synthetic agent witness");
                lines.len()
            }
            Err(err) if err.kind() == ErrorKind::NotFound => 0,
            Err(err) => panic!("read synthetic agent witness: {err}"),
        }
    }
}

/// Seed parameters for the selected remote task.
#[derive(Debug, Clone, Copy)]
pub struct RemoteSeed {
    pub status: TaskStatus,
    pub attempts: u32,
    pub deadline: Option<i64>,
    pub awaiting_approval: bool,
    pub saved_dispatch_enabled: Option<bool>,
}

impl RemoteSeed {
    /// Invented saved-off project with a due retrying task assigned to the
    /// projected remote agent, plus an unrelated canary task, canary retry,
    /// unrelated local agent, and historical failed run.
    pub const SAVED_OFF_DUE_RETRY: Self = Self {
        status: TaskStatus::Retrying,
        attempts: 1,
        deadline: Some(DUE),
        awaiting_approval: false,
        saved_dispatch_enabled: Some(false),
    };
}

/// Seed the invented R44 remote project on either backend.
///
/// Crucially, no controller `Agent` row is created for [`REMOTE_AGENT`]: in the
/// native remote protocol, projected remote agents live only in the peer
/// directory and never in the controller's `agents` table.
pub async fn seed_remote_project(store: &DispatchStore<'_>, project: &Project, input: RemoteSeed) {
    let canary_command = project.canary_command();
    store
        .storage()
        .transaction(owner_caller(), Lane::Entities, move |unit| {
            let labels = if input.awaiting_approval {
                vec!["awaiting-approval"]
            } else {
                vec![]
            };
            let task = serde_json::from_value(json!({
                "id": TASK,
                "title": "Invented remote R44 task",
                "description": "",
                "status": input.status,
                "priority": 2,
                "assignee": REMOTE_AGENT,
                "labels": labels,
                "attempts": input.attempts,
                "max_attempts": 3,
                "workspace_mode": "shared",
                "created_at": STAMP,
                "updated_at": STAMP
            }))
            .expect("valid remote R44 task");
            let canary_task = serde_json::from_value(json!({
                "id": CANARY_TASK,
                "title": "Invented unrelated canary task",
                "description": "",
                "status": "retrying",
                "priority": 2,
                "labels": ["awaiting-approval"],
                "attempts": 1,
                "max_attempts": 3,
                "workspace_mode": "shared",
                "created_at": STAMP,
                "updated_at": STAMP
            }))
            .expect("valid canary task");
            let canary_agent = serde_json::from_value(json!({
                "id": CANARY_AGENT,
                "name": "Invented unrelated local agent",
                "adapter": "shell",
                "status": "idle",
                "autonomous": true,
                "config": {"command": canary_command},
                "stats": {
                    "tasks_completed": 0,
                    "tasks_failed": 0,
                    "total_runs": 0,
                    "total_runtime_ms": 0
                }
            }))
            .expect("valid unrelated local agent");
            let prior_run = serde_json::from_value(json!({
                "id": PRIOR_RUN,
                "task_id": TASK,
                "agent_id": REMOTE_AGENT,
                "attempt": input.attempts,
                "status": "failed",
                "started_at": STAMP,
                "finished_at": STAMP,
                "workspace_path": format!("remote:{REMOTE_ALIAS}"),
                "prompt": "",
                "error": "invented prior remote failure"
            }))
            .expect("valid historical remote run");

            unit.create(Entity::Task(Box::new(task)))?;
            unit.create(Entity::Task(Box::new(canary_task)))?;
            unit.create(Entity::Agent(Box::new(canary_agent)))?;
            unit.create(Entity::Run(Box::new(prior_run)))?;

            if let Some(due_at) = input.deadline {
                unit.put_retry(&Retry {
                    task: TASK.into(),
                    attempt: input.attempts,
                    due_at,
                    error: "invented prior remote failure".into(),
                })?;
            }
            unit.put_retry(&Retry {
                task: CANARY_TASK.into(),
                attempt: 1,
                due_at: DUE + 5_000,
                error: "invented unrelated canary failure".into(),
            })?;
            Ok(())
        })
        .await
        .expect("commit invented R44 remote rows");

    if let Some(enabled) = input.saved_dispatch_enabled {
        store.save_dispatch(enabled).await;
    }
}

/// Result of observing `LeaseRead::read_peer_discovery` on this snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerDiscoverySnapshot {
    /// Complete validated SQLite peer discovery set.
    Complete(Vec<PeerDiscovery>),
    /// SQLite refused discovery with `StoreError::StaleEpoch` because an active
    /// lease has neither a restart binding nor a peer reservation.
    UncoveredLease,
    /// File-reference backend does not implement peer discovery.
    Unsupported,
}

/// Complete durable snapshot of dispatch state and remote entry work.
#[derive(Debug, PartialEq)]
pub struct RemoteSnapshot {
    pub dispatch: SavedSwitchState,
    pub tasks: Vec<Record>,
    pub agents: Vec<Record>,
    pub runs: Vec<Record>,
    pub run_events: Vec<(String, Vec<SequencedEvent>, Vec<EventGap>)>,
    pub leases: Vec<Lease>,
    pub retries: Vec<Retry>,
    pub intents: Vec<Intent>,
    pub pending_intents: Vec<Intent>,
    pub peer_discovery: PeerDiscoverySnapshot,
    /// Explicit point-reads of `read_peer_reservation(REMOTE_ALIAS, run_id)`
    /// on SQLite (including `Closed` tombstones not returned by discovery).
    pub probed_reservations: Vec<(String, Option<PeerReservationRecord>)>,
}

/// Capture a consistent snapshot of durable dispatch state and remote entry
/// work including runs, claims (tasks), leases, retries, intents, run events,
/// and SQLite peer reservations.
pub async fn snapshot(store: &DispatchStore<'_>, probe_runs: &[&str]) -> RemoteSnapshot {
    let dispatch = store.read_dispatch().await;
    let view = store
        .storage()
        .read(owner_caller())
        .await
        .expect("open committed R44 fixture snapshot");

    let mut pages = Vec::new();
    for filter in [
        Filter::Tasks {
            status: None,
            goal: None,
        },
        Filter::Agents,
        Filter::Runs {
            task: None,
            agent: None,
            finished_since: None,
        },
    ] {
        let page = view
            .list(&filter, &PageRequest::default())
            .await
            .expect("list fixture entity rows");
        assert!(
            page.next_cursor.is_none(),
            "fixture exceeded one entity page"
        );
        pages.push(page.items);
    }
    let [tasks, agents, runs] = pages.try_into().expect("three entity pages");

    let mut run_ids: Vec<String> = runs.iter().map(|row| row.entity.id().to_owned()).collect();
    run_ids.sort();
    let mut run_events = Vec::with_capacity(run_ids.len());
    for run_id in &run_ids {
        let events = view
            .read_events(run_id, 0, 1_000)
            .await
            .expect("read fixture run events");
        assert!(
            events.len() < 1_000,
            "fixture run {run_id} reached event read bound"
        );
        let gaps = view
            .read_event_gaps(run_id)
            .await
            .expect("read fixture run event gaps");
        run_events.push((run_id.clone(), events, gaps));
    }

    let leases = view.read_leases().await.expect("read fixture leases");
    let retry_page = view
        .read_retries(None, 100)
        .await
        .expect("read fixture retries");
    assert!(retry_page.next.is_none(), "fixture exceeded one retry page");

    let pending_intents = view
        .read_pending_intents(0, 100)
        .await
        .expect("read fixture pending intents");
    assert!(
        pending_intents.len() < 100,
        "fixture reached pending intent bound"
    );
    let max_intent_id = pending_intents
        .iter()
        .map(|intent| intent.id)
        .max()
        .unwrap_or(0)
        .saturating_add(2)
        .max(MIN_INTENT_PROBE_ID);
    let mut intents = Vec::new();
    for id in 1..=max_intent_id {
        if let Some(intent) = view.read_intent(id).await.expect("read durable intent") {
            intents.push(intent);
        }
    }

    let (peer_discovery, probed_reservations) = if store.supports_peer_reservations() {
        let discovery = match view.read_peer_discovery().await {
            Ok(entries) => PeerDiscoverySnapshot::Complete(entries),
            Err(StoreError::StaleEpoch) if !leases.is_empty() => {
                PeerDiscoverySnapshot::UncoveredLease
            }
            Err(err) => panic!("read SQLite peer discovery: {err}"),
        };
        let mut keys: Vec<String> = probe_runs.iter().map(|id| (*id).to_owned()).collect();
        for run_id in &run_ids {
            if !keys.contains(run_id) {
                keys.push(run_id.clone());
            }
        }
        keys.sort();
        let mut reservations = Vec::with_capacity(keys.len());
        for key in keys {
            let row = view
                .read_peer_reservation(REMOTE_ALIAS, &key)
                .await
                .expect("read SQLite peer reservation");
            reservations.push((key, row));
        }
        (discovery, reservations)
    } else {
        let unsupported = view.read_peer_discovery().await;
        assert!(
            matches!(unsupported, Err(StoreError::StaleEpoch)),
            "file reference unexpectedly supported peer discovery: {unsupported:?}"
        );
        (PeerDiscoverySnapshot::Unsupported, Vec::new())
    };

    RemoteSnapshot {
        dispatch,
        tasks,
        agents,
        runs,
        run_events,
        leases,
        retries: retry_page.rows,
        intents,
        pending_intents,
        peer_discovery,
        probed_reservations,
    }
}

/// Inspect a stored `run.start` request-key receipt without mutating rows.
pub async fn receipt(
    store: &dyn Storage,
    request_caller: Caller,
    key: &str,
    hash: String,
    at: i64,
) -> KeyCheck {
    let scope = RequestScope::of(&request_caller, key).expect("valid fixture request scope");
    store
        .transaction(request_caller, Lane::Entities, move |unit| {
            unit.check_request_key(&scope, "run.start", &hash, at)
        })
        .await
        .expect("read committed R44 fixture request receipt")
}

impl RemoteSnapshot {
    pub fn task_record(&self, id: &str) -> &Record {
        self.tasks
            .iter()
            .find(|row| row.entity.id() == id)
            .unwrap_or_else(|| panic!("expected task {id} in snapshot"))
    }

    pub fn task(&self, id: &str) -> &orch_domain::Task {
        match &self.task_record(id).entity {
            Entity::Task(task) => task.as_ref(),
            other => panic!("expected task entity for {id}, got {other:?}"),
        }
    }

    pub fn retry(&self, task_id: &str) -> Option<&Retry> {
        self.retries.iter().find(|row| row.task == task_id)
    }

    /// Refusal oracle: durable dispatch state, remote entry rows, and the
    /// synthetic agent witness must be byte-for-byte unchanged.
    pub fn assert_refused(&self, before: &Self, project: &Project) {
        assert_eq!(self, before, "refusal mutated durable remote state");
        assert_eq!(project.starts(), 0, "refusal started a synthetic agent");
    }

    /// Unrelated rows (canary task, canary retry, unrelated local agent, and
    /// historical prior run) must remain untouched, and no controller `Agent`
    /// row may exist for the projected remote agent.
    pub fn assert_unrelated_untouched(&self, before: &Self) {
        assert_eq!(
            self.task_record(CANARY_TASK),
            before.task_record(CANARY_TASK),
            "unrelated canary task changed"
        );
        assert_eq!(
            self.retry(CANARY_TASK),
            before.retry(CANARY_TASK),
            "unrelated canary retry changed"
        );
        let canary_agent_before = before
            .agents
            .iter()
            .find(|row| row.entity.id() == CANARY_AGENT)
            .expect("seeded unrelated local agent");
        let canary_agent_after = self
            .agents
            .iter()
            .find(|row| row.entity.id() == CANARY_AGENT)
            .expect("unrelated local agent missing");
        assert_eq!(
            canary_agent_after, canary_agent_before,
            "unrelated local agent changed"
        );
        assert!(
            self.agents
                .iter()
                .all(|row| row.entity.id() != REMOTE_AGENT),
            "remote projection created a controller Agent row"
        );
        let prior_before = before
            .runs
            .iter()
            .find(|row| row.entity.id() == PRIOR_RUN)
            .expect("seeded historical run");
        let prior_after = self
            .runs
            .iter()
            .find(|row| row.entity.id() == PRIOR_RUN)
            .expect("historical run missing");
        assert_eq!(prior_after, prior_before, "historical prior run changed");
    }
}

/// Distinguishes remote refusal contracts across R44, #1568 (shutdown seal),
/// and #1569 (drain alone) for `tsk_DH-Nqh1` hosted proofs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteRefusalExpectation {
    /// R44 automatic request refused while saved dispatch is off or absent.
    /// Outbound returns `Ok(Dispatched::Blocked("switched_off"))`.
    SavedOff,
    /// R44 request of any origin refused when saved dispatch is unreadable.
    /// Outbound returns `Ok(Dispatched::Blocked("switch_unreadable"))`.
    SwitchUnreadable,
    /// #1568: runtime sealed via `Outbound::seal()` before drain.
    /// Outbound returns `Ok(Dispatched::Blocked("shutting_down"))` and writes
    /// or sends nothing; existing receipts still replay.
    ShutdownSealed,
    /// #1569: outbound drain closed via `Outbound::drain()` without setting the
    /// shutdown seal. Outbound returns `Err(outbound::Error(coordinator::Error::Stopped))`
    /// (`"lifecycle stopped or full"`) — NOT `Blocked("shutting_down")`.
    DrainAlone,
}

impl RemoteRefusalExpectation {
    /// Expected `Dispatched::Blocked(&'static str)` reason, if the refusal is a
    /// blocked outcome rather than a `Stopped` error.
    pub const fn blocked_reason(self) -> Option<&'static str> {
        match self {
            Self::SavedOff => Some("switched_off"),
            Self::SwitchUnreadable => Some("switch_unreadable"),
            Self::ShutdownSealed => Some("shutting_down"),
            Self::DrainAlone => None,
        }
    }

    /// Matching `joined_controls::Refusal` variant when the refusal comes from
    /// the start controls or shutdown seal.
    pub const fn controls_refusal(self) -> Option<ControlsRefusal> {
        match self {
            Self::SavedOff => Some(ControlsRefusal::SwitchedOff),
            Self::SwitchUnreadable => Some(ControlsRefusal::Unreadable),
            Self::ShutdownSealed => Some(ControlsRefusal::ShuttingDown),
            Self::DrainAlone => None,
        }
    }

    /// Whether the remote entry returns `Err(coordinator::Error::Stopped)`
    /// rather than `Ok(Dispatched::Blocked(_))`.
    pub const fn expects_stopped_error(self) -> bool {
        matches!(self, Self::DrainAlone)
    }

    /// Exact error text of `coordinator::Error::Stopped` for drain-alone
    /// refusal checks (#1569).
    pub const fn stopped_error_text(self) -> Option<&'static str> {
        match self {
            Self::DrainAlone => Some("lifecycle stopped or full"),
            Self::SavedOff | Self::SwitchUnreadable | Self::ShutdownSealed => None,
        }
    }

    /// Assert that an observed remote refusal matches this expectation and left
    /// durable storage and the synthetic witness unchanged.
    pub fn assert_outcome(
        self,
        blocked: Option<&str>,
        stopped_error: bool,
        before: &RemoteSnapshot,
        after: &RemoteSnapshot,
        project: &Project,
    ) {
        assert_eq!(
            blocked,
            self.blocked_reason(),
            "unexpected remote blocked reason for {self:?}"
        );
        assert_eq!(
            stopped_error,
            self.expects_stopped_error(),
            "unexpected remote Stopped-error classification for {self:?}"
        );
        after.assert_refused(before, project);
    }
}

/// Direct storage mutation helpers used strictly to prove the refusal
/// comparator detects forbidden remote entry changes without invoking dispatch.
async fn mutate_delete_retry(store: &dyn Storage) {
    let deleted = store
        .transaction(owner_caller(), Lane::Entities, |unit| {
            unit.delete_retry(TASK)
        })
        .await
        .expect("commit direct retry-deletion negative control");
    assert!(deleted, "expected seeded retry row for {TASK}");
}

async fn mutate_remote_claim_run_and_lease(
    store: &dyn Storage,
    expected_task_rev: Revision,
    next_attempt: u32,
) -> Lease {
    let now_iso = iso_from_epoch_ms(NOW);
    store
        .transaction(owner_caller(), Lane::Claims, move |unit| {
            let run = Run {
                id: MUTATED_RUN.into(),
                task_id: TASK.into(),
                agent_id: REMOTE_AGENT.into(),
                attempt: next_attempt,
                status: RunStatus::Preparing,
                started_at: now_iso.clone(),
                finished_at: None,
                workspace_path: format!("remote:{REMOTE_ALIAS}"),
                prompt: "invented direct storage control prompt".into(),
                pid: None,
                process_start: None,
                error: None,
                error_kind: None,
                tokens: None,
            };
            let lease = match unit.allocate_claimed_run(run, NOW)? {
                ClaimedRunOutcome::Granted { lease, .. } => lease,
                ClaimedRunOutcome::Held(other) => {
                    panic!("unexpected existing lease during storage control: {other:?}")
                }
            };
            let row = unit
                .get(EntityKind::Task, TASK)?
                .expect("seeded remote task exists");
            let Entity::Task(mut task) = row.entity else {
                panic!("expected Task entity for {TASK}");
            };
            task.status = TaskStatus::InProgress;
            task.assignee = Some(REMOTE_AGENT.into());
            task.attempts = next_attempt;
            task.updated_at = now_iso;
            unit.update(Entity::Task(task), expected_task_rev)?;
            Ok(lease)
        })
        .await
        .expect("commit direct remote claim/run/lease negative control")
}

async fn mutate_add_start_intent(store: &dyn Storage) {
    store
        .transaction(owner_caller(), Lane::Entities, |unit| {
            unit.add_intent(
                &IntentPayload::ProcessStart {
                    run: MUTATED_RUN.into(),
                },
                NOW,
            )?;
            Ok(())
        })
        .await
        .expect("commit direct process.start intent negative control");
}

async fn mutate_reserve_peer(store: &dyn Storage, lease: Lease) {
    store
        .transaction(owner_caller(), Lane::Claims, move |unit| {
            let session = unit.begin_restart_session()?;
            let reservation = PeerReservation {
                lease,
                session: session.sequence,
                controller_id: CONTROLLER_ID.into(),
                alias: REMOTE_ALIAS.into(),
                execution_key: MUTATED_RUN.into(),
            };
            let outcome = unit.reserve_peer(&session, &reservation)?;
            assert_eq!(
                outcome,
                orch_core::store::leases::restart::ReservationOutcome::Created
            );
            Ok(())
        })
        .await
        .expect("commit direct peer-reservation negative control");
}

async fn exercise_storage_controls_after_reopen(store: &DispatchStore<'_>, project: &Project) {
    let probe_runs = [PRIOR_RUN, MUTATED_RUN];
    let before = snapshot(store, &probe_runs).await;

    // Saved-off must persist across reopen, with seeded task/canary/prior run
    // intact and no active lease, intent, peer reservation, or agent starts.
    assert_eq!(before.dispatch.enabled, Some(false));
    assert_eq!(before.dispatch.origin, None);
    assert_eq!(before.dispatch.revision, Some(1));
    assert_eq!(before.task(TASK).status, TaskStatus::Retrying);
    assert_eq!(before.task(TASK).attempts, 1);
    assert_eq!(before.task(TASK).assignee.as_deref(), Some(REMOTE_AGENT));
    assert_eq!(before.runs.len(), 1);
    assert!(before.leases.is_empty());
    assert!(before.intents.is_empty());
    assert!(before.pending_intents.is_empty());
    assert!(before.retry(TASK).is_some());
    assert!(before.retry(CANARY_TASK).is_some());
    if store.supports_peer_reservations() {
        assert_eq!(
            before.peer_discovery,
            PeerDiscoverySnapshot::Complete(Vec::new())
        );
    } else {
        assert_eq!(before.peer_discovery, PeerDiscoverySnapshot::Unsupported);
    }
    assert!(
        before
            .probed_reservations
            .iter()
            .all(|(_, row)| row.is_none())
    );

    // Unchanged state passes refusal checks for every refusal class.
    let unchanged = snapshot(store, &probe_runs).await;
    RemoteRefusalExpectation::SavedOff.assert_outcome(
        Some("switched_off"),
        false,
        &before,
        &unchanged,
        project,
    );
    RemoteRefusalExpectation::ShutdownSealed.assert_outcome(
        Some("shutting_down"),
        false,
        &before,
        &unchanged,
        project,
    );
    RemoteRefusalExpectation::DrainAlone.assert_outcome(None, true, &before, &unchanged, project);

    // 1. Direct retry deletion is detected; unrelated rows stay untouched.
    mutate_delete_retry(store.storage()).await;
    let after_retry = snapshot(store, &probe_runs).await;
    assert_ne!(after_retry, before, "oracle missed direct retry deletion");
    assert!(after_retry.retry(TASK).is_none());
    after_retry.assert_unrelated_untouched(&before);
    assert_eq!(project.starts(), 0);

    // 2. Direct remote claim + run + lease is detected; unrelated rows stay untouched.
    let task_rev = after_retry.task_record(TASK).revision;
    let lease = mutate_remote_claim_run_and_lease(store.storage(), task_rev, 2).await;
    let after_claim = snapshot(store, &probe_runs).await;
    assert_ne!(
        after_claim, after_retry,
        "oracle missed direct remote claim, run, and lease"
    );
    assert_eq!(after_claim.task(TASK).status, TaskStatus::InProgress);
    assert_eq!(after_claim.task(TASK).attempts, 2);
    assert_eq!(after_claim.runs.len(), 2);
    assert_eq!(after_claim.leases.len(), 1);
    assert_eq!(after_claim.leases[0].agent, REMOTE_AGENT);
    assert_eq!(after_claim.leases[0].run, MUTATED_RUN);
    if store.supports_peer_reservations() {
        assert_eq!(
            after_claim.peer_discovery,
            PeerDiscoverySnapshot::UncoveredLease
        );
    }
    after_claim.assert_unrelated_untouched(&before);
    assert_eq!(project.starts(), 0);

    // 3. Direct process.start intent is detected; unrelated rows stay untouched.
    mutate_add_start_intent(store.storage()).await;
    let after_intent = snapshot(store, &probe_runs).await;
    assert_ne!(
        after_intent, after_claim,
        "oracle missed direct process.start intent"
    );
    assert_eq!(after_intent.pending_intents.len(), 1);
    assert_eq!(after_intent.intents.len(), 1);
    assert_eq!(
        after_intent.intents[0].payload,
        IntentPayload::ProcessStart {
            run: MUTATED_RUN.into()
        }
    );
    after_intent.assert_unrelated_untouched(&before);
    assert_eq!(project.starts(), 0);

    // 4. Direct peer reservation (SQLite) is detected; unrelated rows stay untouched.
    let after_peer = if store.supports_peer_reservations() {
        mutate_reserve_peer(store.storage(), lease).await;
        let snap = snapshot(store, &probe_runs).await;
        assert_ne!(
            snap, after_intent,
            "oracle missed direct SQLite peer reservation"
        );
        let PeerDiscoverySnapshot::Complete(discovery) = &snap.peer_discovery else {
            panic!(
                "expected complete SQLite peer discovery after reserve_peer, got {:?}",
                snap.peer_discovery
            );
        };
        assert_eq!(discovery.len(), 1);
        assert!(matches!(
            &discovery[0],
            PeerDiscovery::Uncertain(res)
                if res.alias == REMOTE_ALIAS && res.execution_key == MUTATED_RUN
        ));
        let probed = snap
            .probed_reservations
            .iter()
            .find(|(key, _)| key == MUTATED_RUN)
            .and_then(|(_, row)| row.as_ref())
            .expect("SQLite point-read found mutated peer reservation");
        assert_eq!(probed.state, PeerReservationState::Uncertain);
        snap.assert_unrelated_untouched(&before);
        assert_eq!(project.starts(), 0);
        snap
    } else {
        after_intent
    };

    // 5. Direct saved-dispatch mutation (off -> on) is detected; unrelated rows stay untouched.
    store.save_dispatch(true).await;
    let after_switch = snapshot(store, &probe_runs).await;
    assert_ne!(
        after_switch, after_peer,
        "oracle missed direct saved-dispatch switch mutation"
    );
    assert_eq!(after_switch.dispatch.enabled, Some(true));
    assert_eq!(after_switch.dispatch.revision, Some(2));
    after_switch.assert_unrelated_untouched(&before);
    assert_eq!(project.starts(), 0);
}

#[tokio::test]
async fn r44_remote_storage_refusal_controls_on_file() {
    let fixture = Project::fresh();
    {
        let data = fixture.lock_data();
        let store = FileStorage::native(&data).expect("open native file reference");
        let handle = DispatchStore::File(&store);
        seed_remote_project(&handle, &fixture, RemoteSeed::SAVED_OFF_DUE_RETRY).await;
        assert_eq!(handle.read_dispatch().await.enabled, Some(false));
    }

    // Reopen on a fresh DataDir lock and verify saved-off persists and all
    // direct storage mutations are caught without touching unrelated rows.
    let reopened_data = fixture.lock_data();
    let reopened = FileStorage::native(&reopened_data).expect("reopen native file reference");
    let handle = DispatchStore::File(&reopened);
    exercise_storage_controls_after_reopen(&handle, &fixture).await;
}

#[tokio::test]
async fn r44_remote_storage_refusal_controls_on_sqlite() {
    let fixture = Project::fresh();
    {
        let data = fixture.lock_data();
        let store =
            SqliteStorage::open(data, StorageOptions::default()).expect("open SQLite R44 fixture");
        // Non-owner callers cannot open the SQLite saved-dispatch store.
        assert!(
            store.saved_dispatch(worker_caller()).is_err(),
            "worker principal must be refused saved_dispatch access"
        );
        let handle = DispatchStore::Sqlite(&store);
        seed_remote_project(&handle, &fixture, RemoteSeed::SAVED_OFF_DUE_RETRY).await;
        assert_eq!(handle.read_dispatch().await.enabled, Some(false));
        store.close().await.expect("close seeded SQLite R44 store");
    }

    // Reopen on a fresh DataDir lock and verify saved-off persists and all
    // direct storage mutations are caught without touching unrelated rows.
    let reopened_data = fixture.lock_data();
    let reopened = SqliteStorage::open(reopened_data, StorageOptions::default())
        .expect("reopen SQLite R44 fixture");
    let handle = DispatchStore::Sqlite(&reopened);
    exercise_storage_controls_after_reopen(&handle, &fixture).await;
    reopened
        .close()
        .await
        .expect("close reopened SQLite R44 store");
}

#[test]
fn r44_remote_shutdown_and_drain_refusal_expectations_are_distinct() {
    // #1568 shutdown seal vs #1569 drain-alone vs R44 saved-off and unreadable.
    assert_eq!(
        RemoteRefusalExpectation::ShutdownSealed.blocked_reason(),
        Some("shutting_down")
    );
    assert_eq!(
        RemoteRefusalExpectation::ShutdownSealed.controls_refusal(),
        Some(ControlsRefusal::ShuttingDown)
    );
    assert!(!RemoteRefusalExpectation::ShutdownSealed.expects_stopped_error());
    assert_eq!(
        RemoteRefusalExpectation::ShutdownSealed.stopped_error_text(),
        None
    );

    assert_eq!(RemoteRefusalExpectation::DrainAlone.blocked_reason(), None);
    assert_eq!(
        RemoteRefusalExpectation::DrainAlone.controls_refusal(),
        None
    );
    assert!(RemoteRefusalExpectation::DrainAlone.expects_stopped_error());
    assert_eq!(
        RemoteRefusalExpectation::DrainAlone.stopped_error_text(),
        Some("lifecycle stopped or full")
    );

    assert_eq!(
        RemoteRefusalExpectation::SavedOff.blocked_reason(),
        Some("switched_off")
    );
    assert_eq!(
        RemoteRefusalExpectation::SavedOff.controls_refusal(),
        Some(ControlsRefusal::SwitchedOff)
    );
    assert!(!RemoteRefusalExpectation::SavedOff.expects_stopped_error());

    assert_eq!(
        RemoteRefusalExpectation::SwitchUnreadable.blocked_reason(),
        Some("switch_unreadable")
    );
    assert_eq!(
        RemoteRefusalExpectation::SwitchUnreadable.controls_refusal(),
        Some(ControlsRefusal::Unreadable)
    );
    assert!(!RemoteRefusalExpectation::SwitchUnreadable.expects_stopped_error());

    assert_ne!(
        RemoteRefusalExpectation::ShutdownSealed.blocked_reason(),
        RemoteRefusalExpectation::DrainAlone.blocked_reason()
    );
    assert_ne!(
        RemoteRefusalExpectation::ShutdownSealed.expects_stopped_error(),
        RemoteRefusalExpectation::DrainAlone.expects_stopped_error()
    );

    // Pure R44 startup decision rules (no dispatch, daemon, or process).
    assert_eq!(
        dispatch::decide(Some(false), DataOrigin::Existing, false, None),
        StartupDispatch {
            enabled: false,
            reason: DispatchReason::Saved,
        }
    );
    assert_eq!(
        dispatch::decide(None, DataOrigin::Existing, false, None),
        StartupDispatch {
            enabled: false,
            reason: DispatchReason::NoSavedState,
        }
    );
    assert_eq!(
        dispatch::decide(Some(true), DataOrigin::Import, false, None),
        StartupDispatch {
            enabled: false,
            reason: DispatchReason::Import,
        }
    );
    assert_eq!(
        dispatch::decide(Some(true), DataOrigin::Restore, false, None),
        StartupDispatch {
            enabled: false,
            reason: DispatchReason::Restore,
        }
    );
    assert_eq!(
        dispatch::decide(Some(true), DataOrigin::Existing, true, None),
        StartupDispatch {
            enabled: false,
            reason: DispatchReason::Migration,
        }
    );
    assert_eq!(
        dispatch::decide(Some(false), DataOrigin::Restore, true, Some(true)),
        StartupDispatch {
            enabled: true,
            reason: DispatchReason::Override,
        }
    );
}

// Hosted-only refusals of the remote entry (E696). Not run locally.

const WORKER_INSTANCE: &str = "r44-worker-instance";
const WAIT: Duration = Duration::from_secs(30);
const GIB: u64 = 1024 * 1024 * 1024;

async fn within<T>(work: impl Future<Output = T>) -> T {
    tokio::time::timeout(WAIT, work)
        .await
        .expect("hosted R44 remote refusal timed out")
}

/// Stands in for the peer transport and records every call made on it. It has
/// no socket and no worker, and refuses a Submit after recording it.
#[derive(Default)]
struct RecordingLink {
    calls: Mutex<Vec<&'static str>>,
}

impl RecordingLink {
    fn record(&self, call: &'static str) {
        self.calls.lock().expect("link calls").push(call);
    }

    fn calls(&self) -> Vec<&'static str> {
        self.calls.lock().expect("link calls").clone()
    }

    fn refused_submit(&self, call: &'static str) -> orch_core::Result<RemoteExecuteHandle> {
        self.record(call);
        Err(orch_core::Error::other(
            "the synthetic link carries nothing",
        ))
    }
}

#[async_trait]
impl RemoteBridge for RecordingLink {
    fn submit(&self, _: RemoteSubmit) -> orch_core::Result<RemoteExecuteHandle> {
        self.refused_submit("bridge.submit")
    }

    async fn cancel(&self, _: &str, _: &str) -> orch_core::Result<()> {
        self.record("cancel");
        Ok(())
    }

    async fn send_msg(&self, _: &str, _: &Message) -> orch_core::Result<()> {
        self.record("send_msg");
        Ok(())
    }
}

#[async_trait]
impl RemoteExecutionAuthority for RecordingLink {
    fn pin_original(&self, _: &str, _: &str) -> orch_core::Result<()> {
        self.record("pin_original");
        Ok(())
    }

    fn pin_selected(&self, _: &str, _: &str, _: &str) -> orch_core::Result<()> {
        self.record("pin_selected");
        Ok(())
    }

    fn preflight_original(&self, _: &RemoteSubmit) -> orch_core::Result<()> {
        self.record("preflight_original");
        Ok(())
    }

    fn submit_original(&self, _: RemoteSubmit) -> orch_core::Result<RemoteExecuteHandle> {
        self.refused_submit("submit_original")
    }
}

struct AmpleDisk;

#[async_trait]
impl DiskProbe for AmpleDisk {
    async fn space(&self, _: &Path) -> io::Result<FilesystemSpace> {
        Ok(FilesystemSpace {
            available_bytes: 8 * GIB,
            total_bytes: 16 * GIB,
        })
    }
}

/// Publish the remote agent as online in the invented project's peer record.
/// The returned publisher holds the health lease that keeps it online, and the
/// status is what the peer advertised.
async fn advertise_remote_agents(
    project: &Project,
    advertised: &[&str],
) -> (FileRemoteStore, RemoteStatus) {
    let paths = Paths::new(&project.project_root);
    // The directory calls a peer online only under a live project owner.
    fs::write(paths.lock_path(), std::process::id().to_string())
        .expect("write the invented owner lock");
    let agents = advertised
        .iter()
        .map(|advertised| {
            let (agent_id, _) = advertised
                .split_once('@')
                .expect("a remote agent id names its alias");
            serde_json::from_value(json!({
                "id": agent_id,
                "name": format!("Invented remote agent {agent_id}"),
                "adapter": "shell",
                "status": "idle",
                "config": {},
                "stats": {
                    "tasks_completed": 0,
                    "tasks_failed": 0,
                    "total_runs": 0,
                    "total_runtime_ms": 0
                }
            }))
            .expect("valid advertised agent")
        })
        .collect();
    let publisher = FileRemoteStore::new(paths.clone());
    publisher
        .add(RemoteConfig {
            alias: REMOTE_ALIAS.into(),
            addr: "127.0.0.1:9".into(),
            added_at: STAMP.into(),
        })
        .await
        .expect("register the invented peer");
    let status = RemoteStatus {
        alias: REMOTE_ALIAS.into(),
        addr: "127.0.0.1:9".into(),
        online: true,
        last_seen: None,
        last_error: None,
        peer_name: Some("invented-worker".into()),
        instance_id: Some(WORKER_INSTANCE.into()),
        os: Some("linux".into()),
        agents,
        peer_version: None,
        link_state: LinkState::Online,
        next_retry_at: None,
        attempts: 0,
    };
    publisher
        .write_status(&status)
        .await
        .expect("publish the invented peer status");

    let observed = RemoteAgentDirectory::new(paths)
        .observe()
        .await
        .expect("read the invented peer directory");
    assert_eq!(observed.len(), advertised.len(), "{observed:?}");
    for wanted in advertised {
        assert!(
            observed.iter().any(|(agent, instance)| agent.id == *wanted
                && agent.remote.as_ref().is_some_and(|remote| remote.online)
                && instance.as_deref() == Some(WORKER_INSTANCE)),
            "the invented remote agent is not dispatchable: {observed:?}"
        );
    }
    (publisher, status)
}

/// Report the invented peer's link ready to the runtime, as the transport does
/// after its handshake. The built runtime takes liveness from this alone: the
/// published record's online flag needs the 1.0 lock that it never holds.
async fn report_link_ready(runtime: &NativeRuntime, status: &RemoteStatus) {
    let owner = runtime.owner();
    // The numbers are read before the registry, as a link attempt does.
    let numbers = owner.link_numbers();
    let registry = within(owner.remotes())
        .await
        .expect("read the invented peer registry");
    let [config] = registry.as_slice() else {
        panic!("expected the one invented peer");
    };
    let number = numbers.get(&config.alias).copied().unwrap_or(0);
    let ticket = owner
        .link_begin(config, number)
        .expect("begin the invented link");
    owner.link_ready(&ticket, status);
}

/// Records entry into the fixture bootstrap before it can send a hello.
struct BootstrapWitness {
    image: PathBuf,
    marker: PathBuf,
}

impl BootstrapWitness {
    fn install(project: &Project) -> Self {
        let recorder = project.project_root.join("bootstrap-recorder");
        fs::write(
            &recorder,
            b"#!/bin/sh\nset -eu\nprintf 'started\\n' >> \"$0.starts\"\nexit 97\n",
        )
        .expect("write the synthetic bootstrap recorder");
        fs::set_permissions(&recorder, fs::Permissions::from_mode(0o700))
            .expect("make the synthetic bootstrap recorder executable");

        // The image is opened via a close-on-exec descriptor. The interpreter
        // must use its own named path and must never reopen the image.
        let path = recorder.to_str().expect("UTF-8 fixture interpreter path");
        assert!(!path.bytes().any(|byte| byte.is_ascii_whitespace()));
        let shebang = format!("#!{path}\n");
        assert!(
            shebang.len() < 256,
            "fixture interpreter exceeds the Linux shebang bound"
        );
        let image = project.project_root.join("recording-image");
        fs::write(&image, shebang).expect("write the recording bootstrap image");
        fs::set_permissions(&image, fs::Permissions::from_mode(0o700))
            .expect("make the recording bootstrap image executable");
        Self {
            image,
            marker: recorder.with_extension("starts"),
        }
    }

    fn assert_no_attempt(&self) {
        assert!(
            !self
                .marker
                .try_exists()
                .expect("check the fixture bootstrap marker"),
            "a local bootstrap was attempted"
        );
    }

    async fn prove_sensitive(&self, project: &Project) {
        self.assert_no_attempt();
        let manager = LinuxHeldProcessManager::new(
            &self.image,
            Some(EnvSnapshot::default()),
            Arc::new(SpawnWork::default()),
            1,
        )
        .expect("open the exact recording image used by the stopped runtime");
        let launch = LaunchRecord::new();
        let result = within(manager.spawn_held_recorded(
            NoopSpawnAdmission.reserve().await,
            HeldSpawn {
                command: "/bin/false",
                args: &[],
                entry: HeldEntry::SharedRoot(&project.project_root),
                env: Default::default(),
                stdin: StdioMode::Ignore,
                inherit_env: EnvInheritance::Full,
            },
            &launch,
        ))
        .await;
        if let Ok(child) = result {
            within(child.abort())
                .await
                .expect("reap the unexpectedly held control child");
            panic!("the recorder must exit before the bootstrap handshake");
        }
        let settlement = launch.settle_within(Duration::from_secs(5)).await;
        let LaunchSettlement::Reaped(exit) = settlement else {
            panic!("the failed bootstrap must be reaped: {settlement:?}");
        };
        assert_eq!(exit.code, Some(97), "the synthetic recorder must exit");
        assert_eq!(
            fs::read(&self.marker)
                .expect("a failed bootstrap must leave its start marker")
                .as_slice(),
            STARTED,
            "the zero-attempt check must reject exactly one pre-handshake start"
        );
    }
}

/// The inactive runtime over an invented saved-off SQLite project, with the
/// peer advertised, the recording link installed and that link reported ready.
struct Composed {
    runtime: NativeRuntime,
    /// A second handle on the runtime's database, to take snapshots from.
    observer: SqliteStorage,
    publisher: FileRemoteStore,
    link: Arc<RecordingLink>,
    data: Arc<DataDir>,
    // Last, so that its temporary root outlives every handle into it.
    project: Project,
}

impl Composed {
    async fn open() -> Self {
        let project = Project::fresh();
        // The original saved-off scenarios never ask for a local launch.
        let image = project.project_root.join("unused-image");
        fs::write(&image, b"#!/bin/sh\nexit 97\n").expect("write inert bootstrap image");
        fs::set_permissions(&image, fs::Permissions::from_mode(0o700))
            .expect("make inert bootstrap image executable");
        Self::open_with_image(project, image).await
    }

    async fn open_recording() -> (Self, BootstrapWitness) {
        let project = Project::fresh();
        let witness = BootstrapWitness::install(&project);
        let composed = Self::open_with_image(project, witness.image.clone()).await;
        witness.assert_no_attempt();
        (composed, witness)
    }

    async fn open_with_image(project: Project, image: PathBuf) -> Self {
        let seed = RemoteSeed::SAVED_OFF_DUE_RETRY;
        Self::open_seeded(project, image, seed, None, &[REMOTE_AGENT]).await
    }

    async fn open_seeded(
        project: Project,
        image: PathBuf,
        seed: RemoteSeed,
        clock: Option<Arc<PinnedClock>>,
        advertised: &[&str],
    ) -> Self {
        {
            let store = SqliteStorage::open(project.lock_data(), StorageOptions::default())
                .expect("open SQLite R44 fixture");
            seed_remote_project(&DispatchStore::Sqlite(&store), &project, seed).await;
            store.close().await.expect("close seeded SQLite R44 store");
        }

        let data = project.lock_data();
        let mut seams = EngineSeams {
            global_config_path: Some(project.home.join("global.yml")),
            claude_prompt_directory: Some(project.home.join("claude-prompts")),
            ..EngineSeams::default()
        };
        if let Some(clock) = clock {
            seams.clock = clock;
        }
        let runtime = within(NativeRuntime::build(
            project.project_root.clone(),
            data.clone(),
            owner_caller(),
            image,
            EnvSnapshot {
                base: vec![
                    ("PATH".into(), project.project_root.as_os_str().into()),
                    ("HOME".into(), project.home.as_os_str().into()),
                ],
                forced: vec![],
            },
            seams,
        ))
        .await
        .expect("build the inactive runtime");

        let (publisher, status) = advertise_remote_agents(&project, advertised).await;
        let link = Arc::new(RecordingLink::default());
        let startup = within(PeerFacade::prepare(runtime.owner().as_ref()))
            .await
            .expect("prepare peer recovery without a socket");
        assert!(startup.recovered.is_empty(), "nothing was ever handed out");
        runtime
            .install_transport(link.clone(), link.clone(), Vec::new())
            .expect("install the recording link");
        report_link_ready(&runtime, &status).await;

        let observer = SqliteStorage::open(data.clone(), StorageOptions::default())
            .expect("open a second handle for snapshots");
        Self {
            project,
            data,
            runtime,
            observer,
            link,
            publisher,
        }
    }

    async fn snapshot(&self) -> RemoteSnapshot {
        snapshot(
            &DispatchStore::Sqlite(&self.observer),
            &[PRIOR_RUN, MUTATED_RUN],
        )
        .await
    }

    /// One fresh automatic request is refused as `switched_off`, reaches the
    /// link with no call, stores no receipt and changes no durable row.
    async fn assert_switched_off(&self, key: &str, before: &RemoteSnapshot) {
        let outcome = within(self.runtime.dispatch_remote(NativeRemoteDispatch {
            task: TASK.into(),
            agent: REMOTE_AGENT.into(),
            key: key.into(),
            explicit: false,
        }))
        .await
        .expect("a saved-off refusal is an outcome, not an error");
        assert_eq!(outcome, NativeRemoteOutcome::Blocked("switched_off"));
        assert_eq!(self.link.calls(), Vec::<&str>::new(), "nothing handed out");
        self.snapshot().await.assert_refused(before, &self.project);
        assert_eq!(
            receipt(&self.observer, owner_caller(), key, "0".repeat(64), NOW).await,
            KeyCheck::New,
            "a refusal stored a request receipt"
        );
    }

    /// Stop the runtime, then look again from a fresh handle for any write or
    /// link call made late, and check that this comparison can fail.
    async fn assert_unchanged_after_stop(self, before: &RemoteSnapshot) {
        let Self {
            project,
            data,
            runtime,
            observer,
            link,
            publisher: _publisher,
        } = self;
        within(observer.close())
            .await
            .expect("close the snapshot handle");
        drop((observer, data));
        let mut stop = runtime.stop();
        let report = within(stop.wait()).await.as_ref().expect("clean stop");
        assert_eq!(report.failed, 0);
        assert!(report.workspace_outstanding.is_empty());
        assert_eq!(link.calls(), Vec::<&str>::new(), "nothing handed out late");

        let reopened = SqliteStorage::open(project.lock_data(), StorageOptions::default())
            .expect("reopen after stop");
        let handle = DispatchStore::Sqlite(&reopened);
        snapshot(&handle, &[PRIOR_RUN, MUTATED_RUN])
            .await
            .assert_refused(before, &project);
        mutate_delete_retry(&reopened).await;
        assert_ne!(
            &snapshot(&handle, &[PRIOR_RUN, MUTATED_RUN]).await,
            before,
            "the comparison missed a direct storage write"
        );
        reopened.close().await.expect("close reopened R44 store");
    }
}

/// The work a claim would take: saved off, a due retry assigned to the remote
/// agent, and nothing handed out yet.
fn assert_work_waiting(before: &RemoteSnapshot) {
    assert_eq!(before.dispatch.enabled, Some(false));
    assert_eq!(before.task(TASK).status, TaskStatus::Retrying);
    assert_eq!(before.task(TASK).assignee.as_deref(), Some(REMOTE_AGENT));
    assert!(before.retry(TASK).is_some_and(|retry| retry.due_at <= NOW));
    assert_eq!(before.runs.len(), 1);
    assert!(before.leases.is_empty());
    assert!(before.intents.is_empty());
    assert!(
        before
            .probed_reservations
            .iter()
            .all(|(_, row)| row.is_none())
    );
}

/// With no switch writer yet, the built runtime reads the saved row under the
/// claim gate. This refusal therefore rests on the stored `off`.
#[tokio::test]
async fn r44_remote_saved_off_row_refuses_outbound_dispatch_with_nothing_given_out() {
    let composed = Composed::open().await;
    let before = composed.snapshot().await;
    assert_work_waiting(&before);

    composed
        .assert_switched_off("r44-remote-saved-row", &before)
        .await;

    composed.assert_unchanged_after_stop(&before).await;
}

/// The served switch over the same saved `off`, with no override. Nothing
/// activates its book here, so the book refuses automatic work whatever was
/// saved; the test above is what ties the refusal to the stored row.
#[tokio::test]
async fn r44_remote_served_runtime_before_activation_refuses_outbound_dispatch() {
    let composed = Composed::open().await;
    let controls = Arc::new(Controls::new(Instant::now));
    let startup = within(composed.runtime.serve_dispatch(controls, false, None, None))
        .await
        .expect("serve the saved switch");
    assert_eq!(
        startup,
        StartupDispatch {
            enabled: false,
            reason: DispatchReason::Saved,
        }
    );
    // Without both launch routes a served entry answers `not_installed`.
    composed
        .runtime
        .install_launches(Arc::new(AmpleDisk))
        .expect("install the launch routes");
    let before = composed.snapshot().await;
    assert_work_waiting(&before);

    composed
        .assert_switched_off("r44-remote-served-off", &before)
        .await;

    composed.assert_unchanged_after_stop(&before).await;
}

fn require_hosted_remote_proof() {
    assert_eq!(
        std::env::var("GITHUB_ACTIONS").as_deref(),
        Ok("true"),
        "joined remote dispatch proof requires hosted CI"
    );
}

async fn ask_remote(composed: &Composed, key: &str) -> NativeRemoteOutcome {
    within(composed.runtime.dispatch_remote(NativeRemoteDispatch {
        task: TASK.into(),
        agent: REMOTE_AGENT.into(),
        key: key.into(),
        explicit: false,
    }))
    .await
    .expect("the remote entry returned an outcome")
}

/// Names an outcome with fixed words only, for a failure message. A blocked
/// reason is shown only when it is one of the entry's own words, and nothing
/// that an outcome carries besides it is shown.
fn outcome_words(outcome: &NativeRemoteOutcome) -> (&'static str, &'static str) {
    const BLOCKED: [&str; 18] = [
        "approval",
        "criteria",
        "dependency",
        "disk_floor",
        "disk_unavailable",
        "exhausted",
        "goal",
        "interrupted",
        "not_installed",
        "ownership_lost",
        "recovery",
        "remote",
        "scope",
        "seat_mismatch",
        "shutting_down",
        "switch_unreadable",
        "switched_off",
        "unavailable",
    ];
    match outcome {
        NativeRemoteOutcome::Submitted { .. } => ("submitted", ""),
        NativeRemoteOutcome::Held { .. } => ("held", ""),
        NativeRemoteOutcome::Unsendable(_) => ("unsendable", ""),
        NativeRemoteOutcome::Replay(_) => ("replay", ""),
        NativeRemoteOutcome::Blocked(reason) => (
            "blocked",
            BLOCKED
                .iter()
                .copied()
                .find(|word| word == reason)
                .unwrap_or("unlisted"),
        ),
        NativeRemoteOutcome::Refused(_) => ("refused", ""),
        NativeRemoteOutcome::Exhausted(_) => ("exhausted", ""),
    }
}

async fn assert_no_remote_receipt(store: &SqliteStorage, key: &str) {
    // A receipt for this key with any live hash other than this probe gives a
    // conflict, so only New proves the key was left unused. Use the current
    // clock so an erroneously created receipt is still inside its lifetime.
    let now = orch_core::clock::Clock::now_ms(&orch_infra::clock::SystemClock);
    assert_eq!(
        receipt(store, owner_caller(), key, "0".repeat(64), now).await,
        KeyCheck::New,
        "a refused remote start stored a receipt"
    );
}

fn submit_calls(calls: &[&'static str]) -> Vec<&'static str> {
    calls
        .iter()
        .copied()
        .filter(|call| matches!(*call, "submit_original" | "bridge.submit"))
        .collect()
}

async fn claim_remote_once(composed: &Composed, key: &str) -> (String, RemoteSnapshot) {
    let before = composed.snapshot().await;
    assert_work_waiting(&before);
    assert!(submit_calls(&composed.link.calls()).is_empty());
    DispatchStore::Sqlite(&composed.observer)
        .save_dispatch(true)
        .await;

    let outcome = ask_remote(composed, key).await;
    let NativeRemoteOutcome::Held {
        task,
        run,
        agent,
        alias,
        epoch,
        ..
    } = outcome
    else {
        let (kind, reason) = outcome_words(&outcome);
        panic!("expected a committed claim with a refused enqueue, got {kind} {reason}");
    };
    assert_eq!(task, TASK);
    assert_eq!(agent, REMOTE_AGENT);
    assert_eq!(alias, REMOTE_ALIAS);
    let after = composed.snapshot().await;
    assert_eq!(after.dispatch.enabled, Some(true));
    assert_eq!(after.runs.len(), before.runs.len() + 1);
    assert!(after.runs.iter().any(|row| row.entity.id() == run));
    let [lease] = after.leases.as_slice() else {
        panic!("expected a single new lease, got {:?}", after.leases);
    };
    assert_eq!(
        (&lease.task, &lease.run, &lease.agent, lease.epoch),
        (&task, &run, &agent, epoch)
    );
    let mut reservations = after
        .probed_reservations
        .iter()
        .filter_map(|(_, row)| row.as_ref());
    let row = reservations
        .next()
        .expect("the held claim has a durable reservation");
    assert!(reservations.next().is_none(), "more than one reservation");
    assert_eq!(row.state, PeerReservationState::Uncertain);
    assert_eq!(row.reservation.lease, *lease);
    assert_eq!(row.reservation.alias, REMOTE_ALIAS);
    after.assert_unrelated_untouched(&before);
    assert_eq!(composed.project.starts(), 0);
    assert_eq!(submit_calls(&composed.link.calls()), ["submit_original"]);
    (run, after)
}

async fn stop_remote_proof(
    composed: Composed,
    admitted: tokio::time::Instant,
) -> (
    Project,
    Arc<RecordingLink>,
    Result<NativeShutdown, NativeStopError>,
) {
    let Composed {
        runtime,
        observer,
        publisher: _publisher,
        link,
        data,
        project,
    } = composed;
    within(observer.close())
        .await
        .expect("close the snapshot observer");
    drop((observer, data));
    let mut stop = runtime.stop_admitted(admitted);
    let result = within(stop.wait()).await.clone();
    (project, link, result)
}

fn assert_clean_refusal_stop(result: Result<NativeShutdown, NativeStopError>) {
    let report = result.expect("the remote refusal must settle with a successful stop");
    assert_eq!(report.failed, 0, "remote refusal stop reported a failure");
    assert!(
        report.workspace_outstanding.is_empty(),
        "remote refusal stop left workspace duties: {:?}",
        report.workspace_outstanding
    );
}

async fn assert_refusal_through_reopen(
    composed: Composed,
    witness: &BootstrapWitness,
    admitted: tokio::time::Instant,
    key: &str,
    before: &RemoteSnapshot,
) -> Project {
    let (project, link, result) = stop_remote_proof(composed, admitted).await;
    assert_clean_refusal_stop(result);
    witness.assert_no_attempt();
    assert!(
        link.calls().is_empty(),
        "a refusal reached the link during stop"
    );
    let reopened = SqliteStorage::open(project.lock_data(), StorageOptions::default())
        .expect("reopen the invented project after refusal");
    let handle = DispatchStore::Sqlite(&reopened);
    snapshot(&handle, &[PRIOR_RUN, MUTATED_RUN])
        .await
        .assert_refused(before, &project);
    assert_no_remote_receipt(&reopened, key).await;

    // Write through the storage boundary to show that this exact snapshot
    // comparison detects a change in work without dispatching another request.
    mutate_delete_retry(&reopened).await;
    assert_ne!(&snapshot(&handle, &[PRIOR_RUN, MUTATED_RUN]).await, before);
    reopened
        .close()
        .await
        .expect("close the reopened refusal observer");
    project
}

#[tokio::test]
async fn r44_remote_unreadable_row_refuses_outbound_dispatch_with_nothing_given_out() {
    require_hosted_remote_proof();
    let (composed, witness) = Composed::open_recording().await;
    let before = composed.snapshot().await;
    assert_work_waiting(&before);

    let connection = open_connection(&composed.data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the invented switch row for the damage fixture");
    let read_row = || -> (String, i64) {
        connection
            .query_row(
                "SELECT value, revision FROM daemon_config WHERE key = 'dispatch'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("read the raw invented switch row")
    };
    let original = read_row();
    assert_eq!(
        connection
            .execute(
                "UPDATE daemon_config SET value = 'bad' WHERE key = 'dispatch'",
                []
            )
            .expect("damage the invented switch row"),
        1
    );

    let key = "r44-remote-damaged-row";
    let outcome = ask_remote(&composed, key).await;
    assert_eq!(
        read_row(),
        ("bad".into(), original.1),
        "dispatch changed the damaged row"
    );
    assert_eq!(
        connection
            .execute(
                "UPDATE daemon_config SET value = ?1 WHERE key = 'dispatch'",
                [&original.0]
            )
            .expect("restore the exact switch value for snapshotting"),
        1
    );
    drop(connection);
    assert_eq!(
        outcome,
        NativeRemoteOutcome::Blocked(
            RemoteRefusalExpectation::SwitchUnreadable
                .blocked_reason()
                .expect("unreadable blocks")
        )
    );
    assert!(composed.link.calls().is_empty());
    witness.assert_no_attempt();
    composed
        .snapshot()
        .await
        .assert_refused(&before, &composed.project);
    assert_no_remote_receipt(&composed.observer, key).await;
    let project = assert_refusal_through_reopen(
        composed,
        &witness,
        tokio::time::Instant::now(),
        key,
        &before,
    )
    .await;
    // Only after shutdown and the durable comparison. The control neither
    // dispatches work nor runs the selected command.
    witness.prove_sensitive(&project).await;
}

#[tokio::test]
async fn r44_remote_saved_on_claims_once_and_replays_after_off() {
    require_hosted_remote_proof();
    let (composed, witness) = Composed::open_recording().await;
    let key = "r44-remote-claim-then-off";
    let (run, mut claimed) = claim_remote_once(&composed, key).await;
    witness.assert_no_attempt();
    let calls = composed.link.calls();

    let store = DispatchStore::Sqlite(&composed.observer);
    store.save_dispatch(false).await;
    claimed.dispatch = store.read_dispatch().await;
    assert_eq!(claimed.dispatch.enabled, Some(false));
    assert_eq!(
        ask_remote(&composed, key).await,
        NativeRemoteOutcome::Replay(Some(run))
    );
    let fresh = "r44-remote-new-after-off";
    assert_eq!(
        ask_remote(&composed, fresh).await,
        NativeRemoteOutcome::Blocked("switched_off")
    );
    assert_no_remote_receipt(&composed.observer, fresh).await;
    assert_eq!(
        composed.snapshot().await,
        claimed,
        "work changed after saving off"
    );
    assert_eq!(
        composed.link.calls(),
        calls,
        "replay or refusal reached the link"
    );

    witness.assert_no_attempt();
    let (project, link, result) = stop_remote_proof(composed, tokio::time::Instant::now()).await;
    eprintln!("joined remote claim/refusal stop result: {result:?}");
    assert_clean_refusal_stop(result);
    assert_eq!(link.calls(), calls, "stop reached the link after refusal");
    witness.assert_no_attempt();
    assert_eq!(project.starts(), 0);
}

#[tokio::test]
async fn r44_remote_shutdown_seal_refuses_outbound_dispatch_with_nothing_given_out() {
    require_hosted_remote_proof();
    let (composed, witness) = Composed::open_recording().await;
    assert_work_waiting(&composed.snapshot().await);
    DispatchStore::Sqlite(&composed.observer)
        .save_dispatch(true)
        .await;
    let before = composed.snapshot().await;
    assert_eq!(before.dispatch.enabled, Some(true));

    let admitted = tokio::time::Instant::now();
    composed.runtime.seal(admitted);
    let key = "r44-remote-new-after-seal";
    let outcome = ask_remote(&composed, key).await;
    let NativeRemoteOutcome::Blocked(reason) = outcome else {
        panic!("expected the seal to refuse the fresh request, got {outcome:?}");
    };
    RemoteRefusalExpectation::ShutdownSealed.assert_outcome(
        Some(reason),
        false,
        &before,
        &composed.snapshot().await,
        &composed.project,
    );
    assert!(composed.link.calls().is_empty());
    witness.assert_no_attempt();
    assert_no_remote_receipt(&composed.observer, key).await;
    assert_refusal_through_reopen(composed, &witness, admitted, key, &before).await;
}

#[tokio::test]
async fn r44_remote_shutdown_seal_still_replays_a_stored_receipt() {
    require_hosted_remote_proof();
    let (composed, witness) = Composed::open_recording().await;
    let key = "r44-remote-replay-after-seal";
    let (run, claimed) = claim_remote_once(&composed, key).await;
    witness.assert_no_attempt();
    let calls = composed.link.calls();

    let admitted = tokio::time::Instant::now();
    composed.runtime.seal(admitted);
    assert_eq!(
        ask_remote(&composed, key).await,
        NativeRemoteOutcome::Replay(Some(run))
    );
    assert_eq!(
        composed.snapshot().await,
        claimed,
        "replay changed the held claim"
    );
    assert_eq!(
        composed.link.calls(),
        calls,
        "replay reached the link again"
    );

    witness.assert_no_attempt();
    let (project, link, result) = stop_remote_proof(composed, admitted).await;
    // This case only claimed and replayed. Its held reservation may remain.
    eprintln!("joined remote claim/replay stop result: {result:?}");
    assert_eq!(link.calls(), calls, "stop reached the link after replay");
    witness.assert_no_attempt();
    assert_eq!(project.starts(), 0);
}

// Issue 157: the reservation outcomes a remote caller sees.

const SECOND_TASK: &str = "tsk_r157second";
const SECOND_REMOTE_AGENT: &str = "x-agent@worker-alpha";

/// A clock that moves only when a case moves it, handed to the built runtime.
struct PinnedClock(AtomicI64);

impl PinnedClock {
    fn at(now_ms: i64) -> Arc<Self> {
        Arc::new(Self(AtomicI64::new(now_ms)))
    }

    fn set(&self, now_ms: i64) {
        self.0.store(now_ms, Ordering::SeqCst);
    }
}

impl Clock for PinnedClock {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }

    fn now_iso(&self) -> String {
        iso_from_epoch_ms(self.now_ms())
    }
}

/// Saved on, with a due retry assigned to the remote agent.
const SAVED_ON_DUE_RETRY: RemoteSeed = RemoteSeed {
    saved_dispatch_enabled: Some(true),
    ..RemoteSeed::SAVED_OFF_DUE_RETRY
};

/// Makes SQLite refuse the last write of a claim, its receipt.
fn refuse_receipts(data: &DataDir) {
    open_connection(data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the fixture database")
        .execute_batch(
            "CREATE TRIGGER r157_refuse_receipt BEFORE INSERT ON request_keys \
             BEGIN SELECT RAISE(ABORT, 'r157 synthetic receipt failure'); END",
        )
        .expect("install the invented write failure");
}

fn allow_receipts(data: &DataDir) {
    open_connection(data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the fixture database")
        .execute_batch("DROP TRIGGER r157_refuse_receipt")
        .expect("remove the invented write failure");
}

/// The claim a lease request would get now, taken and rolled back.
async fn next_claim(store: &dyn Storage) -> ClaimOutcome {
    let seen = Arc::new(Mutex::new(None));
    let kept = seen.clone();
    let rolled_back = store
        .transaction(owner_caller(), Lane::Claims, move |unit| {
            let outcome = unit.claim_lease(
                &NewLease {
                    task: TASK.into(),
                    agent: "agt_r157probe".into(),
                    run: "run_r157probe".into(),
                },
                NOW,
            )?;
            *kept.lock().expect("keep the probe") = Some(outcome);
            Err::<(), _>(StoreError::Unrepresentable)
        })
        .await;
    assert!(matches!(rolled_back, Err(StoreError::Unrepresentable)));
    seen.lock()
        .expect("read the probe")
        .take()
        .expect("the probe claimed")
}

/// A second ready task beside the seeded one.
async fn seed_second_task(store: &dyn Storage) {
    store
        .transaction(owner_caller(), Lane::Entities, |unit| {
            let task = serde_json::from_value(json!({
                "id": SECOND_TASK,
                "title": "Invented second remote task",
                "description": "",
                "status": "todo",
                "priority": 2,
                "attempts": 0,
                "max_attempts": 3,
                "workspace_mode": "shared",
                "created_at": STAMP,
                "updated_at": STAMP
            }))
            .expect("valid second task");
            unit.create(Entity::Task(Box::new(task)))?;
            Ok(())
        })
        .await
        .expect("commit the second invented task");
}

/// The run a claim added: the only one that was not there before.
fn added_run<'a>(before: &RemoteSnapshot, after: &'a RemoteSnapshot) -> &'a Run {
    let added: Vec<&Run> = after
        .runs
        .iter()
        .filter(|row| {
            before
                .runs
                .iter()
                .all(|old| old.entity.id() != row.entity.id())
        })
        .map(|row| match &row.entity {
            Entity::Run(run) => run.as_ref(),
            other => panic!("expected a run, got {other:?}"),
        })
        .collect();
    let [run] = added.as_slice() else {
        panic!("expected one new run, got {added:?}");
    };
    run
}

impl Composed {
    async fn open_saved_on(seed: RemoteSeed, clock: Option<Arc<PinnedClock>>) -> Self {
        assert_eq!(seed.saved_dispatch_enabled, Some(true));
        let project = Project::fresh();
        let image = project.project_root.join("unused-image");
        fs::write(&image, b"#!/bin/sh\nexit 97\n").expect("write inert bootstrap image");
        fs::set_permissions(&image, fs::Permissions::from_mode(0o700))
            .expect("make inert bootstrap image executable");
        Self::open_seeded(
            project,
            image,
            seed,
            clock,
            &[REMOTE_AGENT, SECOND_REMOTE_AGENT],
        )
        .await
    }

    async fn request(
        &self,
        task: &str,
        agent: &str,
        key: &str,
        explicit: bool,
    ) -> Result<NativeRemoteOutcome, NativeRemoteError> {
        within(self.runtime.dispatch_remote(NativeRemoteDispatch {
            task: task.into(),
            agent: agent.into(),
            key: key.into(),
            explicit,
        }))
        .await
    }

    async fn answer(
        &self,
        task: &str,
        agent: &str,
        key: &str,
        explicit: bool,
    ) -> NativeRemoteOutcome {
        self.request(task, agent, key, explicit)
            .await
            .expect("the remote entry returned an outcome")
    }

    /// A refusal: the answer, no row, no receipt and no Submit. A refusal found
    /// inside the claim transaction has already asked the link to pin.
    async fn assert_refusal(
        &self,
        key: &str,
        explicit: bool,
        expected: NativeRemoteOutcome,
        at: i64,
    ) {
        let before = self.snapshot().await;
        let submitted = submit_calls(&self.link.calls());
        assert_eq!(
            self.answer(TASK, REMOTE_AGENT, key, explicit).await,
            expected
        );
        self.snapshot().await.assert_refused(&before, &self.project);
        assert_eq!(
            receipt(&self.observer, owner_caller(), key, "0".repeat(64), at).await,
            KeyCheck::New,
            "a refusal stored a request receipt"
        );
        assert_eq!(
            submit_calls(&self.link.calls()),
            submitted,
            "a refusal was submitted"
        );
    }

    /// A claim that committed and that the recording link then refused to carry.
    async fn claim(&self, task: &str, agent: &str, key: &str, explicit: bool) -> String {
        let outcome = self.answer(task, agent, key, explicit).await;
        let NativeRemoteOutcome::Held {
            task: held_task,
            run,
            agent: held_agent,
            ..
        } = outcome
        else {
            let (kind, reason) = outcome_words(&outcome);
            panic!("expected a committed claim, got {kind} {reason}");
        };
        assert_eq!((held_task.as_str(), held_agent.as_str()), (task, agent));
        run
    }

    /// Stops the runtime. A case that claimed keeps its held reservation, so only
    /// the end of the stop and the absence of a late Submit are required of it.
    async fn finish(self) {
        let submitted = submit_calls(&self.link.calls());
        let (project, link, result) = stop_remote_proof(self, tokio::time::Instant::now()).await;
        eprintln!("joined remote #157 stop result: {result:?}");
        assert_eq!(
            submit_calls(&link.calls()),
            submitted,
            "stop submitted work"
        );
        assert_eq!(project.starts(), 0);
    }
}

/// The control behind the rollback proof: the invented failure refuses the receipt, and one
/// transaction of a whole remote claim then leaves nothing behind.
#[tokio::test]
async fn r157_remote_storage_refused_receipt_rolls_back_claim_and_reservation_on_sqlite() {
    const KEY: &str = "r157-remote-control-key";
    let project = Project::fresh();
    let data = project.lock_data();
    let store = SqliteStorage::open(data.clone(), StorageOptions::default()).expect("open SQLite");
    let handle = DispatchStore::Sqlite(&store);
    seed_remote_project(&handle, &project, SAVED_ON_DUE_RETRY).await;
    // A lock ownership gets one restart session, as a daemon start does.
    let session = store
        .transaction(owner_caller(), Lane::Claims, |unit| {
            unit.begin_restart_session()
        })
        .await
        .expect("begin the control restart session");
    let before = snapshot(&handle, &[PRIOR_RUN, MUTATED_RUN]).await;
    let revision = before.task_record(TASK).revision;
    let reached = Arc::new(AtomicBool::new(false));
    let claim = || {
        let scope = RequestScope::of(&owner_caller(), KEY).expect("a well-formed key");
        let reached = reached.clone();
        let session = session.clone();
        store.transaction(owner_caller(), Lane::Claims, move |unit| {
            let run = serde_json::from_value(json!({
                "id": MUTATED_RUN, "task_id": TASK, "agent_id": REMOTE_AGENT, "attempt": 2,
                "status": "preparing", "started_at": STAMP,
                "workspace_path": format!("remote:{REMOTE_ALIAS}"), "prompt": ""
            }))
            .expect("valid invented run");
            let lease = match unit.allocate_claimed_run(run, NOW)? {
                ClaimedRunOutcome::Granted { lease, .. } => lease,
                ClaimedRunOutcome::Held(other) => panic!("unexpected lease: {other:?}"),
            };
            unit.delete_retry(TASK)?;
            let row = unit.get(EntityKind::Task, TASK)?.expect("the seeded task");
            let Entity::Task(mut task) = row.entity else {
                panic!("expected a task");
            };
            task.status = TaskStatus::InProgress;
            task.attempts = 2;
            unit.update(Entity::Task(task), revision)?;
            let reservation = PeerReservation {
                lease,
                session: session.sequence,
                controller_id: CONTROLLER_ID.into(),
                alias: REMOTE_ALIAS.into(),
                execution_key: MUTATED_RUN.into(),
            };
            unit.reserve_peer(&session, &reservation)?;
            reached.store(true, Ordering::SeqCst);
            unit.store_request_key(&scope, "run.start", &"a".repeat(64), MUTATED_RUN, NOW)
        })
    };

    refuse_receipts(&data);
    let error = claim()
        .await
        .expect_err("the receipt write must be refused");
    // The port hides SQLite's words, so the flag shows where the unit failed.
    assert!(matches!(error, StoreError::Backend(_)), "{error:?}");
    assert!(
        reached.load(Ordering::SeqCst),
        "the unit failed before its receipt write"
    );
    snapshot(&handle, &[PRIOR_RUN, MUTATED_RUN])
        .await
        .assert_refused(&before, &project);

    allow_receipts(&data);
    claim()
        .await
        .expect("the same writes commit without the failure");
    let after = snapshot(&handle, &[PRIOR_RUN, MUTATED_RUN]).await;
    assert_eq!(after.runs.len(), before.runs.len() + 1);
    assert_eq!(after.leases.len(), 1);
    assert!(after.retry(TASK).is_none());
    assert_eq!(after.task(TASK).status, TaskStatus::InProgress);
    assert!(
        after
            .probed_reservations
            .iter()
            .any(|(_, row)| row.is_some())
    );
    assert_eq!(
        receipt(&store, owner_caller(), KEY, "a".repeat(64), NOW).await,
        KeyCheck::Replay(MUTATED_RUN.into())
    );
    store.close().await.expect("close the control store");
}

#[tokio::test]
async fn r157_remote_awaiting_approval_task_is_claimed_only_after_the_label_goes() {
    require_hosted_remote_proof();
    let composed = Composed::open_saved_on(
        RemoteSeed {
            awaiting_approval: true,
            ..SAVED_ON_DUE_RETRY
        },
        None,
    )
    .await;
    let key = "r157-remote-approval";
    for (key, explicit) in [(key, false), ("r157-remote-approval-explicit", true)] {
        composed
            .assert_refusal(key, explicit, NativeRemoteOutcome::Blocked("approval"), NOW)
            .await;
    }
    assert!(
        composed.link.calls().is_empty(),
        "nothing was pinned or sent"
    );

    composed
        .observer
        .transaction(owner_caller(), Lane::Entities, |unit| {
            let row = unit.get(EntityKind::Task, TASK)?.expect("the held task");
            let Entity::Task(mut task) = row.entity else {
                panic!("expected a task");
            };
            task.labels.clear();
            unit.update(Entity::Task(task), row.revision)?;
            Ok(())
        })
        .await
        .expect("release the held task");
    // The refused request left its key unused, so the same key now claims.
    composed.claim(TASK, REMOTE_AGENT, key, false).await;
    composed.finish().await;
}

#[tokio::test]
async fn r157_remote_awaiting_approval_rerun_is_refused_without_a_budget_reset() {
    require_hosted_remote_proof();
    let composed = Composed::open_saved_on(
        RemoteSeed {
            status: TaskStatus::Failed,
            attempts: 3,
            deadline: None,
            awaiting_approval: true,
            ..SAVED_ON_DUE_RETRY
        },
        None,
    )
    .await;
    composed
        .assert_refusal(
            "r157-remote-approval-rerun",
            true,
            NativeRemoteOutcome::Blocked("approval"),
            NOW,
        )
        .await;
    assert_eq!(composed.snapshot().await.task(TASK).attempts, 3);
    assert!(
        composed.link.calls().is_empty(),
        "nothing was pinned or sent"
    );
    composed.finish().await;
}

#[tokio::test]
async fn r157_remote_spent_retry_budget_fails_the_task_without_a_claim_and_stays_refused() {
    require_hosted_remote_proof();
    let composed = Composed::open_saved_on(
        RemoteSeed {
            attempts: 3,
            ..SAVED_ON_DUE_RETRY
        },
        None,
    )
    .await;
    let before = composed.snapshot().await;
    let key = "r157-remote-exhausted";
    assert_eq!(
        composed.answer(TASK, REMOTE_AGENT, key, false).await,
        NativeRemoteOutcome::Exhausted(1)
    );

    let after = composed.snapshot().await;
    assert_eq!(after.task(TASK).status, TaskStatus::Failed);
    assert_eq!(after.task(TASK).attempts, 3);
    assert!(after.retry(TASK).is_none());
    assert_eq!(after.runs, before.runs);
    assert!(after.leases.is_empty());
    assert!(
        after
            .probed_reservations
            .iter()
            .all(|(_, row)| row.is_none())
    );
    assert!(submit_calls(&composed.link.calls()).is_empty());
    after.assert_unrelated_untouched(&before);
    assert_eq!(
        receipt(&composed.observer, owner_caller(), key, "0".repeat(64), NOW).await,
        KeyCheck::New,
        "an exhausted budget is not a start"
    );
    composed
        .assert_refusal(key, false, NativeRemoteOutcome::Blocked("unavailable"), NOW)
        .await;
    composed.finish().await;
}

#[tokio::test]
async fn r157_remote_explicit_rerun_of_a_spent_terminal_task_is_claimed_on_a_fresh_budget() {
    require_hosted_remote_proof();
    for status in [TaskStatus::Failed, TaskStatus::Cancelled] {
        let composed = Composed::open_saved_on(
            RemoteSeed {
                status,
                attempts: 3,
                deadline: None,
                ..SAVED_ON_DUE_RETRY
            },
            None,
        )
        .await;
        composed
            .assert_refusal(
                "r157-remote-automatic-terminal",
                false,
                NativeRemoteOutcome::Blocked("unavailable"),
                NOW,
            )
            .await;
        let before = composed.snapshot().await;

        composed
            .claim(TASK, REMOTE_AGENT, "r157-remote-rerun", true)
            .await;

        let after = composed.snapshot().await;
        assert_eq!(added_run(&before, &after).attempt, 1, "{status:?}");
        assert_eq!(after.task(TASK).attempts, 1, "{status:?}");
        assert_eq!(after.task(TASK).status, TaskStatus::InProgress);
        after.assert_unrelated_untouched(&before);
        composed.finish().await;
    }
}

#[tokio::test]
async fn r157_remote_supplied_clock_decides_the_retry_deadline_and_stamps_the_claim() {
    require_hosted_remote_proof();
    let clock = PinnedClock::at(DUE - 1);
    let composed = Composed::open_saved_on(SAVED_ON_DUE_RETRY, Some(clock.clone())).await;
    let key = "r157-remote-clock";
    composed
        .assert_refusal(
            key,
            false,
            NativeRemoteOutcome::Refused(ClaimRefusal::RetryNotDue { due_at: DUE }),
            DUE - 1,
        )
        .await;
    let before = composed.snapshot().await;

    let at = DUE + 1_234;
    clock.set(at);
    composed.claim(TASK, REMOTE_AGENT, key, false).await;

    let after = composed.snapshot().await;
    assert_eq!(added_run(&before, &after).started_at, iso_from_epoch_ms(at));
    assert_eq!(after.task(TASK).updated_at, iso_from_epoch_ms(at));
    composed.finish().await;
}

#[tokio::test]
async fn r157_remote_two_callers_for_one_task_commit_one_claim() {
    require_hosted_remote_proof();
    let composed = Composed::open_saved_on(SAVED_ON_DUE_RETRY, None).await;
    let before = composed.snapshot().await;
    let keys = ["r157-remote-race-first", "r157-remote-race-second"];
    let (first, second) = tokio::join!(
        composed.answer(TASK, REMOTE_AGENT, keys[0], false),
        composed.answer(TASK, REMOTE_AGENT, keys[1], false),
    );
    let answers = [first, second];
    let winners: Vec<usize> = (0..2)
        .filter(|&i| matches!(answers[i], NativeRemoteOutcome::Held { .. }))
        .collect();
    let [winner] = winners.as_slice() else {
        let words = answers.each_ref().map(outcome_words);
        panic!("expected one claim, got {words:?}");
    };
    let loser = 1 - winner;
    assert_eq!(answers[loser], NativeRemoteOutcome::Blocked("unavailable"));

    let after = composed.snapshot().await;
    assert_eq!(added_run(&before, &after).agent_id, REMOTE_AGENT);
    assert_eq!(after.leases.len(), 1);
    assert_eq!(after.task(TASK).attempts, 2);
    assert_eq!(
        after
            .probed_reservations
            .iter()
            .filter(|(_, row)| row.is_some())
            .count(),
        1
    );
    assert_eq!(submit_calls(&composed.link.calls()), ["submit_original"]);
    assert_eq!(
        receipt(
            &composed.observer,
            owner_caller(),
            keys[loser],
            "0".repeat(64),
            orch_core::clock::Clock::now_ms(&orch_infra::clock::SystemClock),
        )
        .await,
        KeyCheck::New,
        "the losing caller stored a receipt"
    );
    composed.finish().await;
}

#[tokio::test]
async fn r157_remote_agent_holding_a_lease_is_refused_and_another_agent_progresses() {
    require_hosted_remote_proof();
    let composed = Composed::open_saved_on(SAVED_ON_DUE_RETRY, None).await;
    seed_second_task(&composed.observer).await;
    composed
        .claim(TASK, REMOTE_AGENT, "r157-remote-holder", false)
        .await;
    let held = composed.snapshot().await;
    let [lease] = held.leases.as_slice() else {
        panic!("expected one lease, got {:?}", held.leases);
    };

    // The peer still advertises the held agent as idle: only the lease refuses it.
    assert_eq!(
        composed
            .answer(SECOND_TASK, REMOTE_AGENT, "r157-remote-held", false)
            .await,
        NativeRemoteOutcome::Refused(ClaimRefusal::Held(lease.clone()))
    );
    composed
        .snapshot()
        .await
        .assert_refused(&held, &composed.project);

    composed
        .claim(SECOND_TASK, SECOND_REMOTE_AGENT, "r157-remote-next", false)
        .await;
    let after = composed.snapshot().await;
    assert_eq!(added_run(&held, &after).task_id, SECOND_TASK);
    assert_eq!(after.leases.len(), 2);
    assert_eq!(after.task(TASK), held.task(TASK));
    composed.finish().await;
}

#[tokio::test]
async fn r157_remote_refused_receipt_write_rolls_back_and_the_same_key_claims_after() {
    require_hosted_remote_proof();
    let composed = Composed::open_saved_on(SAVED_ON_DUE_RETRY, None).await;
    let key = "r157-remote-rollback";
    let before = composed.snapshot().await;
    let epoch = next_claim(&composed.observer).await;
    refuse_receipts(&composed.data);

    let failed = composed.request(TASK, REMOTE_AGENT, key, false).await;
    assert!(
        failed.is_err(),
        "the refused write was reported as {failed:?}"
    );
    composed
        .snapshot()
        .await
        .assert_refused(&before, &composed.project);
    assert_eq!(next_claim(&composed.observer).await, epoch);
    assert!(submit_calls(&composed.link.calls()).is_empty());

    allow_receipts(&composed.data);
    let run = composed.claim(TASK, REMOTE_AGENT, key, false).await;
    let after = composed.snapshot().await;
    assert_eq!(added_run(&before, &after).id, run);
    assert_eq!(added_run(&before, &after).attempt, 2);
    assert!(after.retry(TASK).is_none());
    composed.finish().await;
}

#[tokio::test]
async fn r157_remote_claimed_key_with_another_body_is_refused_without_work() {
    require_hosted_remote_proof();
    let composed = Composed::open_saved_on(SAVED_ON_DUE_RETRY, None).await;
    let key = "r157-remote-conflict";
    composed.claim(TASK, REMOTE_AGENT, key, false).await;
    let claimed = composed.snapshot().await;
    let calls = composed.link.calls();

    let Err(error) = composed
        .request(TASK, SECOND_REMOTE_AGENT, key, false)
        .await
    else {
        panic!("a changed body under a live key was admitted");
    };
    assert_eq!(
        error.to_string(),
        "start failed: start request key conflicts with an earlier body"
    );
    assert_eq!(composed.snapshot().await, claimed);
    assert_eq!(composed.link.calls(), calls);
    composed.finish().await;
}
