//! Strict response decoding for inactive protocol-3 ordinary unary operations
//! and `daemon.status` (spec R45 to R51, R97, R134).
//!
//! Every response passes depth verification ([`MAX_DEPTH`]), recursive
//! duplicate-key rejection (protecting [`Versioned`] and `serde_json::Value` /
//! map fields from silent last-key-wins overwrites), root and vector-element
//! JSON shape checks (refusing serde's positional-array form for structs and
//! object-form unit enums), and closed wire validation for protocol-3 response
//! shapes.

use orch_domain::{
    AdapterKind, Agent, GlobalConfig, Goal, Message, NotificationPreferences, OrchestratorState,
    PromptMode, PromptModeSource, RemoteConfig, RunEvent, Task, TuiPaletteName,
    org_templates::AgentDefinition,
};
use orch_proto::bounded::Id;
use orch_proto::frame::MAX_DEPTH;
use orch_proto::ndjson;
use orch_proto::ops::results::{
    AdapterModels, AgentDiagnostic, AgentShopTemplate, AttachmentBytes, CheckStatus, ConfigValue,
    DefinitionDocument, Deployment, DispatchState, DoctorCheck, DoctorReport, EffectiveConfig,
    ExpiryReport, ModelOption, OrgAgentEntry, OrgTemplate, OwnershipStatus, RemoteStatusReport,
    RunHistory, TemplateAgentDeleted, TemplateInit, TemplateListEntry, TemplateView,
    TimingSnapshot, UpdateInfo,
};
use orch_proto::path::WirePath;
use orch_proto::v3::bootstrap::LaunchContext3;
use orch_proto::v3::config_definition::{AgentLimitSource, DefinitionDocument3};
use orch_proto::v3::daemon_status::{DaemonStatus3, Dispatch3, Unreadable};
use orch_proto::v3::doctor_run::DoctorReport3;
use orch_proto::v3::response::OkFrame3;
use orch_proto::v3::revision::{ConfigValue3, Revision, Versioned};
use orch_proto::v3::storage_health::StorageHealth;
use serde::de::{
    self, DeserializeOwned, Deserializer, MapAccess, SeqAccess, Visitor,
    value::{MapAccessDeserializer, StringDeserializer},
};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fmt;
use std::marker::PhantomData;

/// Decoded terminal outcome of a protocol-3 keyed mutation or destructive
/// operation (spec R45 to R47).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyedReply<T> {
    /// Executed on this call (`replayed == false`, `result_truncated == false`).
    Applied(T),
    /// Replayed from a stored request key (`replayed == true`,
    /// `result_truncated == false`).
    Replayed(T),
    /// Replayed from a stored request key whose original result exceeded 64 KiB
    /// and was not retained (`replayed == true`, `result_truncated == true`,
    /// `ok == null`).
    ReplayedTruncated,
}

impl<T> KeyedReply<T> {
    /// The decoded body, or `None` when a replay's original result was
    /// truncated above 64 KiB.
    pub fn into_value(self) -> Option<T> {
        match self {
            Self::Applied(value) | Self::Replayed(value) => Some(value),
            Self::ReplayedTruncated => None,
        }
    }

    /// Whether the daemon answered from a stored request key rather than
    /// executing the change again.
    pub fn is_replayed(&self) -> bool {
        matches!(self, Self::Replayed(_) | Self::ReplayedTruncated)
    }

    /// Whether the reply is a replay whose original result was not kept.
    pub fn is_truncated(&self) -> bool {
        matches!(self, Self::ReplayedTruncated)
    }
}

/// Protocol-3 `status.get` reply: versioned tasks and agents, state snapshot,
/// optional owner-only open-attention count, and optional owner-only storage
/// health (omitted when not disclosed, never `null`).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct StatusSummary3 {
    pub project_name: String,
    pub tasks: Vec<Versioned<Task>>,
    pub agents: Vec<Versioned<Agent>>,
    pub state: OrchestratorState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub open_attention: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub health: Option<StorageHealth>,
}

/// Protocol-3 `agent.get` reply: versioned agent and optional effective prompt
/// configuration.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AgentView3 {
    pub agent: Versioned<Agent>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effective_config: Option<EffectiveConfig>,
}

/// Protocol-3 `agent.create` / `agent.update_fields` reply: versioned agent and
/// effort diagnostics.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AuthoredAgent3 {
    pub agent: Versioned<Agent>,
    pub diagnostics: Vec<AgentDiagnostic>,
}

/// Protocol-3 `goal.get` reply: versioned goal, versioned linked tasks, and
/// optional live progress note.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct GoalView3 {
    pub goal: Versioned<Goal>,
    pub tasks: Vec<Versioned<Task>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub progress: Option<String>,
}

/// Strict protocol-3 reply decode failure. The underlying session is poisoned
/// whenever a reply fails strict decoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("malformed protocol 3 reply")]
pub struct InvalidReply;

/// Strict protocol-3 reply decoder for one operation's `ok` body.
pub trait StrictReply: Sized {
    fn decode_strict(raw: &str) -> Result<Self, InvalidReply>;
}

/// Decode a read or unkeyed-mutation `OkFrame3`: refuses `replayed` or
/// `result_truncated`, then runs strict body decoding.
pub(super) fn decode_plain_frame<T: StrictReply>(frame: &OkFrame3) -> Result<T, InvalidReply> {
    if frame.replayed || frame.result_truncated {
        return Err(InvalidReply);
    }
    T::decode_strict(frame.ok.get())
}

/// Decode a keyed mutation's `OkFrame3`, preserving applied vs replayed vs
/// truncated-replay outcomes without confusing a truncated `null` with an
/// ordinary `Option::None` or `()`.
pub(super) fn decode_keyed_frame<T: StrictReply>(
    frame: &OkFrame3,
) -> Result<KeyedReply<T>, InvalidReply> {
    if frame.result_truncated {
        if !frame.replayed || frame.ok.get() != "null" {
            return Err(InvalidReply);
        }
        return Ok(KeyedReply::ReplayedTruncated);
    }
    let value = T::decode_strict(frame.ok.get())?;
    if frame.replayed {
        Ok(KeyedReply::Replayed(value))
    } else {
        Ok(KeyedReply::Applied(value))
    }
}

/// Check nesting depth and reject duplicate object keys anywhere in `raw`.
fn precheck_json(raw: &str) -> Result<&str, InvalidReply> {
    let trimmed = raw.trim_ascii();
    if trimmed.is_empty() {
        return Err(InvalidReply);
    }
    ndjson::check_depth(trimmed.as_bytes(), MAX_DEPTH).map_err(|_| InvalidReply)?;
    reject_duplicate_keys(trimmed)?;
    Ok(trimmed)
}

pub(crate) fn decode_object<T: DeserializeOwned>(raw: &str) -> Result<T, InvalidReply> {
    let trimmed = precheck_json(raw)?;
    if !trimmed.starts_with('{') {
        return Err(InvalidReply);
    }
    serde_json::from_str(trimmed).map_err(|_| InvalidReply)
}

fn decode_array<T: DeserializeOwned>(raw: &str) -> Result<Vec<T>, InvalidReply> {
    let trimmed = precheck_json(raw)?;
    if !trimmed.starts_with('[') {
        return Err(InvalidReply);
    }
    let items: Vec<ObjectWrap<T>> = serde_json::from_str(trimmed).map_err(|_| InvalidReply)?;
    Ok(items.into_iter().map(|ObjectWrap(item)| item).collect())
}

fn decode_nullable_object<T: DeserializeOwned>(raw: &str) -> Result<Option<T>, InvalidReply> {
    let trimmed = precheck_json(raw)?;
    if trimmed == "null" {
        return Ok(None);
    }
    if !trimmed.starts_with('{') {
        return Err(InvalidReply);
    }
    serde_json::from_str(trimmed)
        .map(Some)
        .map_err(|_| InvalidReply)
}

fn decode_string_enum<T: DeserializeOwned>(raw: &str) -> Result<T, InvalidReply> {
    let trimmed = precheck_json(raw)?;
    if !trimmed.starts_with('"') {
        return Err(InvalidReply);
    }
    serde_json::from_str(trimmed).map_err(|_| InvalidReply)
}

/// Verify that no JSON object anywhere in `raw` repeats a key (including after
/// JSON string unescaping). Depth is bounded before calling this function.
fn reject_duplicate_keys(raw: &str) -> Result<(), InvalidReply> {
    struct NoDuplicates;

    impl<'de> Deserialize<'de> for NoDuplicates {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct V;

            impl<'de> Visitor<'de> for V {
                type Value = NoDuplicates;

                fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.write_str("a JSON value without duplicate object keys")
                }

                fn visit_bool<E>(self, _: bool) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_i64<E>(self, _: i64) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_u64<E>(self, _: u64) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_f64<E>(self, _: f64) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_str<E>(self, _: &str) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_unit<E>(self) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_seq<A: SeqAccess<'de>>(
                    self,
                    mut seq: A,
                ) -> Result<NoDuplicates, A::Error> {
                    while seq.next_element::<NoDuplicates>()?.is_some() {}
                    Ok(NoDuplicates)
                }

                fn visit_map<A: MapAccess<'de>>(
                    self,
                    mut map: A,
                ) -> Result<NoDuplicates, A::Error> {
                    let mut seen = HashSet::new();
                    while let Some(key) = map.next_key::<String>()? {
                        if !seen.insert(key) {
                            return Err(de::Error::custom("duplicate object key"));
                        }
                        let _ = map.next_value::<NoDuplicates>()?;
                    }
                    Ok(NoDuplicates)
                }
            }

            deserializer.deserialize_any(V)
        }
    }

    serde_json::from_str::<NoDuplicates>(raw)
        .map(|_| ())
        .map_err(|_| InvalidReply)
}

fn deserialize_object_only<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<T, D::Error> {
    struct Object<T>(PhantomData<T>);

    impl<'de, T: Deserialize<'de>> Visitor<'de> for Object<T> {
        type Value = T;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a JSON object")
        }

        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
            T::deserialize(MapAccessDeserializer::new(map))
        }
    }

    deserializer.deserialize_map(Object(PhantomData))
}

fn deserialize_string_name<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<T, D::Error> {
    let name = String::deserialize(deserializer)?;
    T::deserialize(StringDeserializer::<D::Error>::new(name))
}

fn present_health<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<StorageHealth>, D::Error> {
    StorageHealth::deserialize(deserializer).map(Some)
}

fn present_u64<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
    u64::deserialize(deserializer).map(Some)
}

fn present_revision<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Revision>, D::Error> {
    Revision::deserialize(deserializer).map(Some)
}

// ── Closed protocol-3 wire mirrors ─────────────────────────────────────────

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DispatchStateWire {
    dispatch_on: bool,
    batch_active: bool,
}

struct Dispatch3Wire(Dispatch3);

impl<'de> Deserialize<'de> for Dispatch3Wire {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;

        impl<'de> Visitor<'de> for V {
            type Value = Dispatch3Wire;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a dispatch state object or \"unreadable\"")
            }

            fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
                if value == "unreadable" {
                    Ok(Dispatch3Wire(Dispatch3::Unread(Unreadable::Unreadable)))
                } else {
                    Err(E::custom("invalid dispatch status"))
                }
            }

            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
                let state = DispatchStateWire::deserialize(MapAccessDeserializer::new(map))?;
                Ok(Dispatch3Wire(Dispatch3::Read(DispatchState {
                    dispatch_on: state.dispatch_on,
                    batch_active: state.batch_active,
                })))
            }
        }

        deserializer.deserialize_any(V)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DaemonStatus3Wire {
    pid: u32,
    #[serde(deserialize_with = "deserialize_object_only")]
    project_root: WirePath,
    #[serde(deserialize_with = "deserialize_object_only")]
    socket: WirePath,
    protocol: u32,
    binary: String,
    instance: String,
    #[serde(deserialize_with = "deserialize_object_only")]
    executable: WirePath,
    started_at: String,
    dispatch: Dispatch3Wire,
    #[serde(deserialize_with = "Option::deserialize")]
    running_tasks: Option<Vec<String>>,
    sessions: u32,
    session_cap: u32,
    busy_rejections: u64,
    #[serde(deserialize_with = "deserialize_string_name")]
    ownership: OwnershipStatus,
    removed_env: Vec<String>,
    #[serde(default, deserialize_with = "present_health")]
    health: Option<StorageHealth>,
}

impl StrictReply for DaemonStatus3 {
    fn decode_strict(raw: &str) -> Result<Self, InvalidReply> {
        let wire: DaemonStatus3Wire = decode_object(raw)?;
        Ok(Self {
            pid: wire.pid,
            project_root: wire.project_root,
            socket: wire.socket,
            protocol: wire.protocol,
            binary: wire.binary,
            instance: wire.instance,
            executable: wire.executable,
            started_at: wire.started_at,
            dispatch: wire.dispatch.0,
            running_tasks: wire.running_tasks,
            sessions: wire.sessions,
            session_cap: wire.session_cap,
            busy_rejections: wire.busy_rejections,
            ownership: wire.ownership,
            removed_env: wire.removed_env,
            health: wire.health,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StatusSummary3Wire {
    project_name: String,
    tasks: Vec<Versioned<Task>>,
    agents: Vec<Versioned<Agent>>,
    #[serde(deserialize_with = "deserialize_object_only")]
    state: OrchestratorState,
    #[serde(default, deserialize_with = "present_u64")]
    open_attention: Option<u64>,
    #[serde(default, deserialize_with = "present_health")]
    health: Option<StorageHealth>,
}

impl StrictReply for StatusSummary3 {
    fn decode_strict(raw: &str) -> Result<Self, InvalidReply> {
        let wire: StatusSummary3Wire = decode_object(raw)?;
        Ok(Self {
            project_name: wire.project_name,
            tasks: wire.tasks,
            agents: wire.agents,
            state: wire.state,
            open_attention: wire.open_attention,
            health: wire.health,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EffectiveConfigWire {
    #[serde(deserialize_with = "deserialize_string_name")]
    prompt_mode: PromptMode,
    #[serde(deserialize_with = "deserialize_string_name")]
    prompt_mode_source: PromptModeSource,
}

fn present_effective_config<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<EffectiveConfig>, D::Error> {
    let wire: EffectiveConfigWire = deserialize_object_only(deserializer)?;
    Ok(Some(EffectiveConfig {
        prompt_mode: wire.prompt_mode,
        prompt_mode_source: wire.prompt_mode_source,
    }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentView3Wire {
    agent: Versioned<Agent>,
    #[serde(default, deserialize_with = "present_effective_config")]
    effective_config: Option<EffectiveConfig>,
}

impl StrictReply for AgentView3 {
    fn decode_strict(raw: &str) -> Result<Self, InvalidReply> {
        let wire: AgentView3Wire = decode_object(raw)?;
        Ok(Self {
            agent: wire.agent,
            effective_config: wire.effective_config,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentDiagnosticWire {
    agent_id: String,
    agent_name: String,
    message: String,
}

#[derive(Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
struct ObjectWrap<T>(#[serde(deserialize_with = "deserialize_object_only")] T);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthoredAgent3Wire {
    agent: Versioned<Agent>,
    diagnostics: Vec<ObjectWrap<AgentDiagnosticWire>>,
}

impl StrictReply for AuthoredAgent3 {
    fn decode_strict(raw: &str) -> Result<Self, InvalidReply> {
        let wire: AuthoredAgent3Wire = decode_object(raw)?;
        Ok(Self {
            agent: wire.agent,
            diagnostics: wire
                .diagnostics
                .into_iter()
                .map(|ObjectWrap(d)| AgentDiagnostic {
                    agent_id: d.agent_id,
                    agent_name: d.agent_name,
                    message: d.message,
                })
                .collect(),
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GoalView3Wire {
    goal: Versioned<Goal>,
    tasks: Vec<Versioned<Task>>,
    #[serde(default)]
    progress: Option<String>,
}

impl StrictReply for GoalView3 {
    fn decode_strict(raw: &str) -> Result<Self, InvalidReply> {
        let wire: GoalView3Wire = decode_object(raw)?;
        Ok(Self {
            goal: wire.goal,
            tasks: wire.tasks,
            progress: wire.progress,
        })
    }
}

fn present_value<'de, D: Deserializer<'de>>(d: D) -> Result<Option<serde_json::Value>, D::Error> {
    serde_json::Value::deserialize(d).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigValue3Wire {
    key: String,
    /// A stored `null` is a value: only an absent member is no value.
    #[serde(default, deserialize_with = "present_value")]
    value: Option<serde_json::Value>,
    #[serde(default, deserialize_with = "present_revision")]
    revision: Option<Revision>,
}

impl StrictReply for ConfigValue3 {
    fn decode_strict(raw: &str) -> Result<Self, InvalidReply> {
        let wire: ConfigValue3Wire = decode_object(raw)?;
        Ok(Self {
            key: wire.key,
            value: wire.value,
            revision: wire.revision,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DefinitionDocument3Wire {
    document: String,
    digest: Id,
    #[serde(deserialize_with = "deserialize_string_name")]
    agent_limit_source: AgentLimitSource,
}

impl StrictReply for DefinitionDocument3 {
    fn decode_strict(raw: &str) -> Result<Self, InvalidReply> {
        let wire: DefinitionDocument3Wire = decode_object(raw)?;
        Ok(Self {
            document: wire.document,
            digest: wire.digest,
            agent_limit_source: wire.agent_limit_source,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NotificationPreferencesWire {
    toast: bool,
    bell: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LaunchContext3Wire {
    project_name: String,
    version: String,
    default_adapter: String,
    #[serde(deserialize_with = "deserialize_string_name")]
    palette: TuiPaletteName,
    activity_filter: String,
    #[serde(deserialize_with = "deserialize_object_only")]
    notifications: NotificationPreferencesWire,
    #[serde(deserialize_with = "Option::deserialize")]
    max_concurrent: Option<u32>,
    max_concurrent_default: bool,
    dispatch_on: bool,
    #[serde(deserialize_with = "deserialize_string_name")]
    prompt_mode: PromptMode,
    startup_warnings: Vec<String>,
}

impl StrictReply for LaunchContext3 {
    fn decode_strict(raw: &str) -> Result<Self, InvalidReply> {
        let wire: LaunchContext3Wire = decode_object(raw)?;
        Ok(Self {
            project_name: wire.project_name,
            version: wire.version,
            default_adapter: wire.default_adapter,
            palette: wire.palette,
            activity_filter: wire.activity_filter,
            notifications: NotificationPreferences {
                toast: wire.notifications.toast,
                bell: wire.notifications.bell,
            },
            max_concurrent: wire.max_concurrent,
            max_concurrent_default: wire.max_concurrent_default,
            dispatch_on: wire.dispatch_on,
            prompt_mode: wire.prompt_mode,
            startup_warnings: wire.startup_warnings,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DoctorCheckWire {
    name: String,
    #[serde(deserialize_with = "deserialize_string_name")]
    status: CheckStatus,
    #[serde(default)]
    detail: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DoctorReport3Wire {
    checks: Vec<ObjectWrap<DoctorCheckWire>>,
    adapters_ready: u64,
    adapters_total: u64,
    #[serde(default, deserialize_with = "present_health")]
    health: Option<StorageHealth>,
}

impl StrictReply for DoctorReport3 {
    fn decode_strict(raw: &str) -> Result<Self, InvalidReply> {
        let wire: DoctorReport3Wire = decode_object(raw)?;
        Ok(Self {
            report: DoctorReport {
                checks: wire
                    .checks
                    .into_iter()
                    .map(|ObjectWrap(c)| DoctorCheck {
                        name: c.name,
                        status: c.status,
                        detail: c.detail,
                    })
                    .collect(),
                adapters_ready: wire.adapters_ready,
                adapters_total: wire.adapters_total,
            },
            health: wire.health,
        })
    }
}

// ── StrictReply impls for remaining ordinary response shapes ───────────────

impl StrictReply for () {
    fn decode_strict(raw: &str) -> Result<Self, InvalidReply> {
        let trimmed = precheck_json(raw)?;
        if trimmed == "null" {
            Ok(())
        } else {
            Err(InvalidReply)
        }
    }
}

impl StrictReply for Option<String> {
    fn decode_strict(raw: &str) -> Result<Self, InvalidReply> {
        let trimmed = precheck_json(raw)?;
        if trimmed == "null" {
            return Ok(None);
        }
        if !trimmed.starts_with('"') {
            return Err(InvalidReply);
        }
        serde_json::from_str(trimmed)
            .map(Some)
            .map_err(|_| InvalidReply)
    }
}

impl StrictReply for PromptMode {
    fn decode_strict(raw: &str) -> Result<Self, InvalidReply> {
        decode_string_enum(raw)
    }
}

impl<T: DeserializeOwned> StrictReply for Versioned<T> {
    fn decode_strict(raw: &str) -> Result<Self, InvalidReply> {
        decode_object(raw)
    }
}

impl<T: DeserializeOwned> StrictReply for Option<Versioned<T>> {
    fn decode_strict(raw: &str) -> Result<Self, InvalidReply> {
        decode_nullable_object(raw)
    }
}

macro_rules! impl_strict_object {
    ($($ty:ty),* $(,)?) => {
        $(
            impl StrictReply for $ty {
                fn decode_strict(raw: &str) -> Result<Self, InvalidReply> {
                    decode_object(raw)
                }
            }
        )*
    };
}

impl_strict_object!(
    OrchestratorState,
    DefinitionDocument,
    AttachmentBytes,
    ExpiryReport,
    ConfigValue,
    GlobalConfig,
    RunHistory,
    TimingSnapshot,
    RemoteConfig,
    RemoteStatusReport,
    Deployment,
    TemplateView,
    TemplateInit,
    TemplateAgentDeleted,
    UpdateInfo,
);

macro_rules! impl_strict_array {
    ($($ty:ty),* $(,)?) => {
        $(
            impl StrictReply for Vec<$ty> {
                fn decode_strict(raw: &str) -> Result<Self, InvalidReply> {
                    decode_array(raw)
                }
            }
        )*
    };
}

impl_strict_array!(
    Versioned<Message>,
    RunEvent,
    RemoteConfig,
    AgentShopTemplate,
    TemplateListEntry,
    AgentDefinition,
);

#[derive(Deserialize)]
struct AdapterModelsWire {
    adapter: AdapterKind,
    models: Vec<ObjectWrap<ModelOption>>,
}

impl StrictReply for Vec<AdapterModels> {
    fn decode_strict(raw: &str) -> Result<Self, InvalidReply> {
        let items: Vec<AdapterModelsWire> = decode_array(raw)?;
        Ok(items
            .into_iter()
            .map(|item| AdapterModels {
                adapter: item.adapter,
                models: item
                    .models
                    .into_iter()
                    .map(|ObjectWrap(model)| model)
                    .collect(),
            })
            .collect())
    }
}

#[derive(Deserialize)]
struct OrgTemplateWire {
    key: String,
    name: String,
    description: String,
    agents: Vec<ObjectWrap<OrgAgentEntry>>,
    lead_index: u64,
}

impl StrictReply for Vec<OrgTemplate> {
    fn decode_strict(raw: &str) -> Result<Self, InvalidReply> {
        let items: Vec<OrgTemplateWire> = decode_array(raw)?;
        Ok(items
            .into_iter()
            .map(|item| OrgTemplate {
                key: item.key,
                name: item.name,
                description: item.description,
                agents: item
                    .agents
                    .into_iter()
                    .map(|ObjectWrap(agent)| agent)
                    .collect(),
                lead_index: item.lead_index,
            })
            .collect())
    }
}
