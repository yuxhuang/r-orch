//! The known project settings (spec R70, T21-O1): what `config.get` and
//! `config.definition.get` read, and what the settings writes accept.
//!
//! Only the keys of [`SETTINGS`] and their parents are known. A requested key is
//! never looked up as a row name, so neither the inert object that holds a 1.0
//! file's other keys nor a row of the daemon's own can be asked for, and no
//! reply holds anything of them.

use crate::ops::authored::definition_document;
use crate::ops::protocol3::{display_entity_id, read_error};
use orch_core::store::{Entity, EntityKind, ReadSnapshot, Record};
use orch_domain::{
    ApprovalPolicy, PromptMode, WorkspaceMode, default_config, get_by_path, set_by_path,
};
use orch_engine::maintenance::prune::Retention;
use orch_engine::run_cap;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::v3::config_definition::{AgentLimitSource, DefinitionDocument3};
use orch_proto::v3::revision::{ConfigValue3, Revision};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};

/// How one known setting is read, and what a new value of it may be.
#[derive(Clone, Copy)]
pub(in crate::ops) enum Setting {
    /// The row under the setting's own key, as the type the reader accepts.
    Stored(fn(&str) -> Option<Value>),
    /// [`Setting::Stored`] for a text: a new value is the text that was typed,
    /// whatever else it parses as.
    Text(fn(&str) -> Option<Value>),
    /// The alias of the run cap: the limit that admission applies, which is not
    /// a row of this name.
    AgentLimit,
    /// The days run events are kept, or `"never"` (R62). A 1.0 file has no such
    /// setting: the default is that field of the prune job's [`Retention`].
    Days(fn(Retention) -> Option<u32>),
}

const TEXT: Setting = Setting::Text(typed::<String>);
const OPTIONAL_TEXT: Setting = Setting::Text(typed::<Option<String>>);
const COUNT: Setting = Setting::Stored(typed::<u32>);
const MILLIS: Setting = Setting::Stored(typed::<u64>);

/// Every known setting: those of 1.0 in the order it writes them, then the ones
/// 1.1 adds.
const SETTINGS: [(&str, Setting); 22] = [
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
    (PROMPT_MODE, Setting::Stored(typed::<PromptMode>)),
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
    (
        "retention.events.success_days",
        Setting::Days(|kept| kept.success_days),
    ),
    (
        "retention.events.failed_days",
        Setting::Days(|kept| kept.failed_days),
    ),
];

/// The setting that `config.prompt_mode.set` and `.toggle` write.
pub(in crate::ops) const PROMPT_MODE: &str = "defaults.agent.prompt_mode";

/// Every known setting and how it is read.
pub(in crate::ops) fn settings() -> impl Iterator<Item = (&'static str, Setting)> {
    SETTINGS.into_iter()
}

/// The setting called `key`. Any other key, a parent included, is refused by
/// name.
pub(in crate::ops) fn known(key: &str) -> Result<(&'static str, Setting), ErrorBody> {
    settings()
        .find(|(name, _)| *name == key)
        .ok_or_else(|| unknown(key))
}

impl Setting {
    /// The key of the row that holds the setting `name`.
    pub(in crate::ops) fn row_key(self, name: &'static str) -> &'static str {
        match self {
            Self::AgentLimit => run_cap::KEY,
            _ => name,
        }
    }

    /// The value a row stores for what was typed: JSON first, else plain text,
    /// as in 1.0. `null` unsets an optional setting and, for the agent limit,
    /// means no limit. `None` is a value that is not of the setting's type.
    pub(in crate::ops) fn parse(self, text: &str) -> Option<Value> {
        let mut value =
            serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_owned()));
        if matches!(self, Self::Text(_)) && !value.is_null() && !value.is_string() {
            value = Value::String(text.to_owned());
        }
        self.authored(&value)
    }

    /// The value a row stores for a value that is already JSON, as in a
    /// definition: a text setting takes no other scalar. `None` is a value that
    /// is not of the setting's type.
    pub(in crate::ops) fn authored(self, value: &Value) -> Option<Value> {
        let json = value.to_string();
        match self {
            Self::Stored(typed) | Self::Text(typed) => typed(&json),
            Self::AgentLimit => typed::<Option<usize>>(&json),
            Self::Days(_) => days(&json),
        }
    }
}

/// `config.get`: a known setting, or a known parent as the document of the
/// settings under it. An unset one has no `value`; an agent limit stored as
/// `null` is a present `null`. A setting with a row carries that row's
/// revision. Any other key is refused by name.
pub(in crate::ops) async fn value(
    snapshot: &dyn ReadSnapshot,
    key: &str,
) -> Result<ConfigValue3, ErrorBody> {
    let (value, revision) = match settings().find(|(name, _)| *name == key) {
        Some((name, setting)) => {
            let row = row(snapshot, setting.row_key(name)).await?;
            let value = decode(name, setting, row.as_ref())?;
            let revision = row.and_then(|row| Revision::new(row.revision.get()));
            (value, revision)
        }
        None => {
            let under = format!("{key}.");
            if !settings().any(|(name, _)| name.starts_with(&under)) {
                return Err(unknown(key));
            }
            (document(snapshot, &under).await?, None)
        }
    };
    Ok(ConfigValue3 {
        key: key.to_owned(),
        value,
        revision,
    })
}

/// The canonical document of the known settings, for `config.definition.get`.
/// It is made from the rows alone, so the comments, the order and the unknown
/// keys of a 1.0 file are not in it.
pub(in crate::ops) async fn canonical(snapshot: &dyn ReadSnapshot) -> Result<Value, ErrorBody> {
    // Most settings have a default, so there is always a document.
    Ok(document(snapshot, "").await?.unwrap_or_default())
}

/// The reply of `config.definition.get`: the canonical document, its digest and
/// where the shown agent limit comes from, all of one snapshot.
pub(in crate::ops) async fn definition(
    snapshot: &dyn ReadSnapshot,
) -> Result<DefinitionDocument3, ErrorBody> {
    let document = canonical(snapshot).await?;
    let limit = row(snapshot, run_cap::KEY).await?;
    definition_view(&document, limit_source(limit.as_ref()))
}

/// `document` as a definition reply.
pub(in crate::ops) fn definition_view(
    document: &Value,
    agent_limit_source: AgentLimitSource,
) -> Result<DefinitionDocument3, ErrorBody> {
    let view = definition_document(document)?;
    Ok(DefinitionDocument3 {
        document: view.document,
        digest: view.digest,
        agent_limit_source,
    })
}

/// Whether the agent limit has a row, which the document alone does not tell.
pub(in crate::ops) fn limit_source(row: Option<&Record>) -> AgentLimitSource {
    match row {
        Some(_) => AgentLimitSource::Stored,
        None => AgentLimitSource::Default,
    }
}

/// The settings under `under` (empty, or a parent and its dot) that have a
/// value, nested as their keys say.
async fn document(snapshot: &dyn ReadSnapshot, under: &str) -> Result<Option<Value>, ErrorBody> {
    let mut document = Value::Object(Map::new());
    let mut found = false;
    for (name, setting) in settings() {
        let Some(path) = name.strip_prefix(under) else {
            continue;
        };
        let row = row(snapshot, setting.row_key(name)).await?;
        if let Some(value) = decode(name, setting, row.as_ref())? {
            set_by_path(&mut document, path, value);
            found = true;
        }
    }
    Ok(found.then_some(document))
}

async fn row(snapshot: &dyn ReadSnapshot, key: &str) -> Result<Option<Record>, ErrorBody> {
    snapshot
        .get(EntityKind::Config, key)
        .await
        .map_err(|e| read_error(&e))
}

/// What the row of one setting says; `None` is unset. A project with no row for
/// it has what 1.0 has by default, for the agent limit what T21-O1 says, and
/// for a retention what the prune job applies.
pub(in crate::ops) fn decode(
    name: &str,
    setting: Setting,
    row: Option<&Record>,
) -> Result<Option<Value>, ErrorBody> {
    let typed = match setting {
        Setting::AgentLimit => {
            let cap = run_cap::resolve(row).map_err(|_| damaged(name))?;
            return Ok(Some(json!(cap.limit())));
        }
        Setting::Days(default) => {
            if row.is_none() {
                let days = default(Retention::default());
                return Ok(Some(days.map_or_else(|| json!("never"), Value::from)));
            }
            days
        }
        Setting::Stored(typed) | Setting::Text(typed) => typed,
    };
    let Some(row) = row else {
        let defaults = serde_json::to_value(default_config()).expect("the default config is JSON");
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

/// Stored JSON text as a `T`, or `None` when it is not one.
fn typed<T: DeserializeOwned + Serialize>(text: &str) -> Option<Value> {
    serde_json::to_value(serde_json::from_str::<T>(text).ok()?).ok()
}

/// Stored JSON text as whole days or `"never"`.
fn days(text: &str) -> Option<Value> {
    match serde_json::from_str(text).ok()? {
        Value::String(never) if never == "never" => Some(Value::String(never)),
        days => typed::<u32>(&days.to_string()),
    }
}

pub(in crate::ops) fn unknown(key: &str) -> ErrorBody {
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
pub(in crate::ops) fn damaged(name: &str) -> ErrorBody {
    ErrorBody::new(
        ErrorCode::General,
        &format!("the stored setting {name} is not valid"),
        Execution::NotExecuted,
    )
}
