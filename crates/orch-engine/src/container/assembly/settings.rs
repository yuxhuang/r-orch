//! The project settings as stored, for a start to read: a [`ConfigStore`] over
//! the rows of the served project. Every read takes its own snapshot, so a
//! change is seen by the next one, and no file is consulted.
//!
//! Used by the inactive Slice 5 draft in place of 1.0 config.

use std::sync::{Arc, Weak};

use async_trait::async_trait;
use orch_core::{
    error::{Error, Result},
    storage::ConfigStore,
    store::{Caller, Entity, EntityKind, ReadSnapshot, Record, Storage},
};
use orch_domain::{OrchestratorConfig, default_config, get_by_path, set_by_path};
use serde::Deserialize;
use serde_json::Value;

use super::{NativeRuntime, store_error};
use crate::run_cap;

/// The settings of the runtime config that have a row under their own name. The
/// agent limit has the run cap's row, and a row of any other name is not a
/// setting of this config.
const ROWS: [&str; 19] = [
    "project.name",
    "project.description",
    "defaults.agent.adapter",
    "defaults.agent.approval_policy",
    "defaults.agent.max_turns",
    "defaults.agent.timeout_ms",
    "defaults.agent.stall_timeout_ms",
    "defaults.agent.workspace_mode",
    "defaults.agent.prompt_mode",
    "defaults.task.max_attempts",
    "defaults.task.priority",
    "scheduling.poll_interval_ms",
    "scheduling.retry_base_delay_ms",
    "scheduling.retry_max_delay_ms",
    "prompt.template",
    "prompt.system_template",
    "prompt.user_template",
    "peer.name",
    "peer.listen",
];

/// The name under which the run cap's row is refused.
const AGENT_LIMIT: &str = "scheduling.max_concurrent_agents";

struct StoredSettings {
    /// Weak, so that a source someone kept does not hold the data directory
    /// past the runtime's stop.
    storage: Weak<dyn Storage>,
    caller: Caller,
}

impl NativeRuntime {
    /// A source of the served project's settings as they are stored when it is
    /// read. It changes nothing, and it fails once the runtime has stopped.
    pub fn settings_source(&self) -> Arc<dyn ConfigStore> {
        source(self.inner.storage.clone(), self.inner.caller.clone())
    }
}

/// Bind the served project's settings before recovery has begun.
pub(super) fn source(storage: Arc<dyn Storage>, caller: Caller) -> Arc<dyn ConfigStore> {
    Arc::new(StoredSettings {
        storage: Arc::downgrade(&storage),
        caller,
    })
}

#[async_trait]
impl ConfigStore for StoredSettings {
    /// The stored rows over the defaults, from one snapshot. A row that cannot
    /// be read is refused by its setting's name, never taken as absent.
    async fn read(&self) -> Result<OrchestratorConfig> {
        let storage = self
            .storage
            .upgrade()
            .ok_or_else(|| Error::other("the runtime has stopped"))?;
        let view = storage
            .read(self.caller.clone())
            .await
            .map_err(store_error)?;
        let mut config = default_config();
        let defaults = serde_json::to_value(&config)
            .map_err(|_| Error::other("could not encode the default config"))?;
        let mut merged = defaults.clone();
        for name in ROWS {
            let Some(record) = row(view.as_ref(), name).await? else {
                continue;
            };
            let Entity::Config(entry) = record.entity else {
                return Err(damaged(name));
            };
            let value: Value = serde_json::from_str(&entry.value).map_err(|_| damaged(name))?;
            // `null` unsets an optional setting, which the defaults leave out.
            // For any other it is a damaged value, which decoding refuses.
            if value.is_null() && get_by_path(&defaults, name).is_none() {
                continue;
            }
            set_by_path(&mut merged, name, value);
            config = OrchestratorConfig::deserialize(&merged).map_err(|_| damaged(name))?;
        }
        // Admission reads the cap on its claiming writer (T21-O1). No limit has
        // no number here, so the field keeps its default and limits nothing.
        let cap = row(view.as_ref(), run_cap::KEY).await?;
        if let Some(limit) = run_cap::resolve(cap.as_ref())
            .map_err(|_| damaged(AGENT_LIMIT))?
            .limit()
        {
            config.scheduling.max_concurrent_agents = limit;
        }
        Ok(config)
    }

    async fn write(&self, _: &OrchestratorConfig) -> Result<()> {
        Err(read_only())
    }

    async fn get(&self, key_path: &str) -> Result<Option<Value>> {
        let config = serde_json::to_value(self.read().await?)
            .map_err(|_| Error::other("could not encode the stored config"))?;
        Ok(get_by_path(&config, key_path).cloned())
    }

    async fn set(&self, _: &str, _: Value) -> Result<()> {
        Err(read_only())
    }
}

async fn row(view: &dyn ReadSnapshot, key: &str) -> Result<Option<Record>> {
    view.get(EntityKind::Config, key).await.map_err(store_error)
}

/// Names the setting and repeats nothing of what is stored.
fn damaged(name: &str) -> Error {
    Error::other(format!("the stored setting {name} is not valid"))
}

fn read_only() -> Error {
    Error::other("stored settings are changed by the settings operations")
}
