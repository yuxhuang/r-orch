//! Reusable R44 remote storage-only fixture and sensitivity controls for
//! `tsk_DH-Nqh1`.
//!
//! This file is NOT joined integration. It never enters local or remote
//! dispatch, never starts a daemon, never spawns an agent or helper process,
//! and never opens any existing project or ambient home directory. Every test
//! here seeds an invented saved-off project in its own temporary root, checks
//! that saved-off persists across reopen, snapshots durable dispatch state and
//! remote entry work (tasks/claims, local agents, runs, run events/gaps,
//! leases, retries, intents, and SQLite peer reservations), proves that direct
//! storage mutations are detected by the refusal comparator while unrelated
//! rows stay untouched, and pins the distinct #1568 shutdown-seal and #1569
//! drain-alone refusal expectations for future hosted-only joined proofs.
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
use std::io::ErrorKind;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Arc;

use orch_core::clock::iso_from_epoch_ms;
use orch_core::store::events::{EventGap, SequencedEvent};
use orch_core::store::intents::{Intent, IntentPayload};
use orch_core::store::leases::restart::{
    PeerDiscovery, PeerReservation, PeerReservationRecord, PeerReservationState,
};
use orch_core::store::leases::{ClaimedRunOutcome, Lease};
use orch_core::store::request_keys::{KeyCheck, RequestScope};
use orch_core::store::retries::Retry;
use orch_core::store::{
    Caller, ConfigEntry, Entity, EntityKind, Filter, Lane, PageRequest, Principal, Record,
    Revision, Storage, StorageExt, StoreError,
};
use orch_domain::{Run, RunStatus, TaskStatus};
use orch_engine::joined_controls::Refusal as ControlsRefusal;
use orch_engine::maintenance::dispatch::{self, DataOrigin, DispatchReason, StartupDispatch};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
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
