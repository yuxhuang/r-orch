//! The project settings behind `config.get` and `config.definition.get` (spec
//! R70, T21-O1).
//!
//! Only the keys of [`SETTINGS`] and their parents are known. A requested key is
//! never looked up as a row name, so neither the inert object that holds a 1.0
//! file's other keys nor a row of the daemon's own can be asked for, and no
//! reply holds anything of them.

use crate::ops::protocol3::{display_entity_id, read_error};
use orch_core::store::{Entity, EntityKind, ReadSnapshot};
use orch_domain::{
    ApprovalPolicy, PromptMode, WorkspaceMode, default_config, get_by_path, set_by_path,
};
use orch_engine::run_cap;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::results::ConfigValue;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};

/// How one known setting is read.
#[derive(Clone, Copy)]
enum Setting {
    /// The row under the setting's own key, as the type the reader accepts.
    Stored(fn(&str) -> Option<Value>),
    /// The alias of the run cap: the limit that admission applies, which is not
    /// a row of this name.
    AgentLimit,
}

const TEXT: Setting = Setting::Stored(typed::<String>);
const OPTIONAL_TEXT: Setting = Setting::Stored(typed::<Option<String>>);
const COUNT: Setting = Setting::Stored(typed::<u32>);
const MILLIS: Setting = Setting::Stored(typed::<u64>);

/// Every known setting, in the order 1.0 writes them.
const SETTINGS: [(&str, Setting); 20] = [
    ("project.name", TEXT),
    ("project.description", OPTIONAL_TEXT),
    ("defaults.agent.adapter", TEXT),
    (
        "defaults.agent.approval_policy",
        Setting::Stored(typed::<ApprovalPolicy>),
    ),
    ("defaults.agent.max_turns", COUNT),
    ("defaults.agent.timeout_ms", MILLIS),
    ("defaults.agent.stall_timeout_ms", MILLIS),
    (
        "defaults.agent.workspace_mode",
        Setting::Stored(typed::<WorkspaceMode>),
    ),
    (
        "defaults.agent.prompt_mode",
        Setting::Stored(typed::<PromptMode>),
    ),
    ("defaults.task.max_attempts", COUNT),
    ("defaults.task.priority", Setting::Stored(typed::<i64>)),
    ("scheduling.poll_interval_ms", MILLIS),
    ("scheduling.max_concurrent_agents", Setting::AgentLimit),
    ("scheduling.retry_base_delay_ms", MILLIS),
    ("scheduling.retry_max_delay_ms", MILLIS),
    ("prompt.template", OPTIONAL_TEXT),
    ("prompt.system_template", OPTIONAL_TEXT),
    ("prompt.user_template", OPTIONAL_TEXT),
    ("peer.name", OPTIONAL_TEXT),
    ("peer.listen", OPTIONAL_TEXT),
];

/// `config.get`: a known setting, or a known parent as the document of the
/// settings under it. An unset one has no `value`; an agent limit stored as
/// `null` is a present `null`. Any other key is refused by name.
pub(in crate::ops) async fn value(
    snapshot: &dyn ReadSnapshot,
    key: &str,
) -> Result<ConfigValue, ErrorBody> {
    let value = match SETTINGS.iter().find(|(name, _)| *name == key) {
        Some(&(name, setting)) => read(snapshot, name, setting).await?,
        None => {
            let under = format!("{key}.");
            if !SETTINGS.iter().any(|(name, _)| name.starts_with(&under)) {
                return Err(unknown(key));
            }
            document(snapshot, &under).await?
        }
    };
    Ok(ConfigValue {
        key: key.to_owned(),
        value,
    })
}

/// The canonical document of the known settings, for `config.definition.get`.
/// It is made from the rows alone, so the comments, the order and the unknown
/// keys of a 1.0 file are not in it.
pub(in crate::ops) async fn canonical(snapshot: &dyn ReadSnapshot) -> Result<Value, ErrorBody> {
    // Most settings have a default, so there is always a document.
    Ok(document(snapshot, "").await?.unwrap_or_default())
}

/// The settings under `under` (empty, or a parent and its dot) that have a
/// value, nested as their keys say.
async fn document(snapshot: &dyn ReadSnapshot, under: &str) -> Result<Option<Value>, ErrorBody> {
    let mut document = Value::Object(Map::new());
    let mut found = false;
    for &(name, setting) in &SETTINGS {
        let Some(path) = name.strip_prefix(under) else {
            continue;
        };
        if let Some(value) = read(snapshot, name, setting).await? {
            set_by_path(&mut document, path, value);
            found = true;
        }
    }
    Ok(found.then_some(document))
}

/// One setting. A project with no row for it has what 1.0 has by default, and
/// for the agent limit what T21-O1 says.
async fn read(
    snapshot: &dyn ReadSnapshot,
    name: &str,
    setting: Setting,
) -> Result<Option<Value>, ErrorBody> {
    let row_key = match setting {
        Setting::Stored(_) => name,
        Setting::AgentLimit => run_cap::KEY,
    };
    let row = snapshot
        .get(EntityKind::Config, row_key)
        .await
        .map_err(|e| read_error(&e))?;
    match setting {
        Setting::AgentLimit => {
            let cap = run_cap::resolve(row.as_ref()).map_err(|_| damaged(name))?;
            Ok(Some(json!(cap.limit())))
        }
        Setting::Stored(typed) => {
            let Some(row) = row else {
                let defaults =
                    serde_json::to_value(default_config()).expect("the default config is JSON");
                return Ok(get_by_path(&defaults, name).cloned());
            };
            let value = match &row.entity {
                Entity::Config(entry) => typed(&entry.value),
                _ => None,
            }
            .ok_or_else(|| damaged(name))?;
            // A stored `null` means unset.
            Ok((!value.is_null()).then_some(value))
        }
    }
}

/// Stored JSON text as a `T`, or `None` when it is not one.
fn typed<T: DeserializeOwned + Serialize>(text: &str) -> Option<Value> {
    serde_json::to_value(serde_json::from_str::<T>(text).ok()?).ok()
}

fn unknown(key: &str) -> ErrorBody {
    ErrorBody::new(
        ErrorCode::InvalidArguments,
        &format!(
            "config key {}: not a setting known to 1.1",
            display_entity_id(key)
        ),
        Execution::NotExecuted,
    )
}

/// Names the setting that was read and repeats nothing of what is stored.
fn damaged(name: &str) -> ErrorBody {
    ErrorBody::new(
        ErrorCode::General,
        &format!("the stored setting {name} is not valid"),
        Execution::NotExecuted,
    )
}
