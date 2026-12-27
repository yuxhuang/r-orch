//! Inactive project settings and onboarding writes. A settings edit checks the
//! candidate it makes of the project's settings and writes at most one row;
//! `config.definition.apply`, in [`definition`], writes the rows that differ.
//! Onboarding checks only its own row. None edits the 1.0 files or the inert
//! `legacy.config` row.
//!
//! A key is stored for an operation only where the retry table says `Keyed`;
//! until then a toggle that is sent again toggles again.

use std::future::Future;

use orch_core::store::{
    self, Caller, ConfigEntry, Entity, EntityKind, Filter, PageRequest, Record, StoreError,
    UnitOfWork, WriteWork,
};
use orch_domain::{Agent, PromptMode, set_by_path};
use orch_engine::NativeReadError;
use orch_engine::prompt_mode::{effective_config_of_raw, validate_project_config_candidate};
use orch_infra::sqlite::WriteAttempt;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::revision::{ConfigValue3, Revision};
use serde_json::{Map, Value};

use super::{AdmittedChange, Authenticated, OpContext, Served};
use crate::ops::get_reply::config::{self, PROMPT_MODE, Setting};
use crate::ops::protocol3::{Executed, display_entity_id, refuse};
use crate::ops::task_changes::EditError;

mod definition;

const ONBOARDING: &str = "onboarding_completed";

/// What one request asks of the settings.
enum Change {
    /// `config.set`: the name of a setting and the value as it was typed.
    Set { key: String, typed: String },
    /// `config.prompt_mode.set`, or `.toggle` for `None`.
    Mode(Option<PromptMode>),
    /// `config.definition.apply`, its document already read and checked.
    Definition(Box<definition::Apply>),
}

pub(in crate::ops::authorization) async fn change_settings<F>(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    request: &RequestFrame3,
    write: impl FnOnce(Caller, WriteWork) -> F,
) -> Result<Executed, ErrorBody>
where
    F: Future<Output = Result<WriteAttempt, NativeReadError>>,
{
    let admitted = AdmittedChange::admit(served, connection, authenticated, request)?;
    let change = match &admitted.request.req {
        Request::ConfigSet(args) => Change::Set {
            key: args.key.as_str().to_owned(),
            typed: args.value.as_str().to_owned(),
        },
        Request::ConfigPromptModeSet(args) => Change::Mode(Some(args.mode)),
        Request::ConfigPromptModeToggle(_) => Change::Mode(None),
        Request::ConfigDefinitionApply(args) => Change::Definition(Box::new(
            definition::Apply::prepare(&args.definition, admitted.request.agent_limit).await?,
        )),
        _ => return Err(refuse("this operation does not change a setting")),
    };
    let expected = admitted.request.expected_revision;
    run_setting_edit(admitted, write, move |unit| match change {
        Change::Set { key, typed } => set(unit, &key, &typed, expected),
        Change::Mode(mode) => set_mode(unit, mode),
        Change::Definition(apply) => apply.run(unit),
    })
    .await
}

impl AdmittedChange {
    pub(in crate::ops::authorization) async fn run_complete_onboarding<F>(
        self,
        write: impl FnOnce(Caller, WriteWork) -> F,
    ) -> Result<Executed, ErrorBody>
    where
        F: Future<Output = Result<WriteAttempt, NativeReadError>>,
    {
        if !matches!(self.request.req, Request::StateCompleteOnboarding(_)) {
            return Err(refuse("this operation does not complete onboarding"));
        }
        run_setting_edit(self, write, complete_onboarding).await
    }
}

pub(super) async fn run_setting_edit<F>(
    admitted: AdmittedChange,
    write: impl FnOnce(Caller, WriteWork) -> F,
    edit: impl FnOnce(&mut dyn UnitOfWork) -> Result<String, EditError> + Send + 'static,
) -> Result<Executed, ErrorBody>
where
    F: Future<Output = Result<WriteAttempt, NativeReadError>>,
{
    let (refused, mut detail) = tokio::sync::oneshot::channel();
    let outcome = admitted
        .run(write, move |unit| {
            edit(unit).map_err(|error| match error {
                EditError::Store(error) => error,
                EditError::Refused(error) => {
                    let _ = refused.send(error);
                    StoreError::Unrepresentable
                }
            })
        })
        .await;
    match outcome {
        // Report the refusal's own text only after rollback is proven.
        Err(error)
            if error.execution == Execution::NotExecuted
                && error.code == ErrorCode::InvalidArguments =>
        {
            Err(detail.try_recv().map_or(error, |mut detail| {
                detail.execution = Execution::NotExecuted;
                detail
            }))
        }
        other => other,
    }
}

fn complete_onboarding(unit: &mut dyn UnitOfWork) -> Result<String, EditError> {
    let completed = Entity::Config(ConfigEntry {
        key: ONBOARDING.to_owned(),
        value: "true".to_owned(),
    });
    match unit.get(EntityKind::Config, ONBOARDING)? {
        None => {
            unit.create(completed)?;
        }
        Some(row) => {
            if !decode_onboarding(&row.entity)? {
                unit.update(completed, row.revision)?;
            }
        }
    }
    Ok("null".to_owned())
}

fn decode_onboarding(entity: &Entity) -> Result<bool, ErrorBody> {
    match entity {
        Entity::Config(entry) => serde_json::from_str(&entry.value).ok(),
        _ => None,
    }
    .ok_or_else(|| {
        ErrorBody::new(
            ErrorCode::General,
            "the stored onboarding state is not valid",
            Execution::NotExecuted,
        )
    })
}

/// Write an already parsed setting using the same candidate checks and
/// revision rules as `config.set`.
pub(super) fn write_typed_leaf(
    unit: &mut dyn UnitOfWork,
    key: &str,
    value: &Value,
) -> Result<(), EditError> {
    let (name, setting) = config::known(key)?;
    let row = unit.get(EntityKind::Config, setting.row_key(name))?;
    write_row(unit, name, setting, row, value)?;
    Ok(())
}

/// `config.set`: the reply is the setting as it is stored, with its revision.
fn set(
    unit: &mut dyn UnitOfWork,
    key: &str,
    typed: &str,
    expected: Option<Revision>,
) -> Result<String, EditError> {
    let (name, setting) = config::known(key)?;
    let value = setting.parse(typed).ok_or_else(|| not_of_its_type(name))?;
    let row = unit.get(EntityKind::Config, setting.row_key(name))?;
    if let Some(expected) = expected {
        check_revision(name, row.as_ref(), expected)?;
    }
    let revision = write_row(unit, name, setting, row, &value)?;
    encode(&ConfigValue3 {
        key: name.to_owned(),
        value: Some(value),
        revision: Revision::new(revision.get()),
    })
}

/// `config.prompt_mode.set`, or `.toggle` for no `mode`: the reply is the mode,
/// as in 1.0. A toggle reads and flips in the same unit.
fn set_mode(unit: &mut dyn UnitOfWork, mode: Option<PromptMode>) -> Result<String, EditError> {
    let (name, setting) = config::known(PROMPT_MODE)?;
    let row = unit.get(EntityKind::Config, setting.row_key(name))?;
    let mode = match mode {
        Some(mode) => mode,
        None => {
            let current = config::decode(name, setting, row.as_ref())?;
            serde_json::from_value::<PromptMode>(current.unwrap_or_default())
                .map_err(|_| config::damaged(name))?
                .toggled()
        }
    };
    write_row(unit, name, setting, row, &Value::from(mode.as_str()))?;
    encode(&mode)
}

/// Check the settings as they would be with `value`, then write the one row. A
/// value the row already holds writes nothing and keeps the revision. A row
/// that does not exist is created, even for the value it would default to.
fn write_row(
    unit: &mut dyn UnitOfWork,
    name: &'static str,
    setting: Setting,
    row: Option<Record>,
    value: &Value,
) -> Result<store::Revision, EditError> {
    check_candidate(unit, name, value)?;
    let entry = |key: &str| {
        Entity::Config(ConfigEntry {
            key: key.to_owned(),
            value: value.to_string(),
        })
    };
    let Some(row) = row else {
        return Ok(unit.create(entry(setting.row_key(name)))?.revision);
    };
    let Entity::Config(stored) = &row.entity else {
        return Err(config::damaged(name).into());
    };
    if serde_json::from_str::<Value>(&stored.value).is_ok_and(|stored| stored == *value) {
        return Ok(row.revision);
    }
    Ok(unit.update(entry(&stored.key), row.revision)?.revision)
}

/// [`check_settings`] with `value` in place of the named setting. Every other
/// known row must read, also one that the check makes no use of. The row being
/// replaced is not read, so a damaged one can be set right.
fn check_candidate(unit: &dyn UnitOfWork, changed: &str, value: &Value) -> Result<(), EditError> {
    let mut values = Vec::new();
    for (name, setting) in config::settings() {
        let value = if name == changed {
            Some(value.clone())
        } else {
            let row = unit.get(EntityKind::Config, setting.row_key(name))?;
            config::decode(name, setting, row.as_ref())?
        };
        values.push((name, setting, value));
    }
    check_settings(unit, values)
}

/// The check 1.0 makes before it writes its file: the project's settings as
/// they would be, against every stored agent.
fn check_settings(
    unit: &dyn UnitOfWork,
    values: impl IntoIterator<Item = (&'static str, Setting, Option<Value>)>,
) -> Result<(), EditError> {
    let mut candidate = Value::Object(Map::new());
    for (name, setting, value) in values {
        // Neither is part of what the check reads, and no limit has no number.
        if matches!(setting, Setting::AgentLimit | Setting::Days(_)) {
            continue;
        }
        if let Some(value) = value.filter(|value| !value.is_null()) {
            set_by_path(&mut candidate, name, value);
        }
    }
    let candidate = effective_config_of_raw(&candidate).map_err(invalid)?;
    validate_project_config_candidate(&candidate, &agents(unit)?).map_err(invalid)?;
    Ok(())
}

fn agents(unit: &dyn UnitOfWork) -> store::Result<Vec<Agent>> {
    let mut page = PageRequest::default();
    let mut agents = Vec::new();
    loop {
        let rows = unit.list(&Filter::Agents, &page)?;
        agents.extend(rows.items.into_iter().filter_map(|row| match row.entity {
            Entity::Agent(agent) => Some(*agent),
            _ => None,
        }));
        let Some(next) = rows.next_cursor else {
            return Ok(agents);
        };
        page.cursor = Some(next);
    }
}

/// A leaf with no row has no revision, so any expected one is stale.
fn check_revision(name: &str, row: Option<&Record>, expected: Revision) -> store::Result<()> {
    let actual = row.map(|row| row.revision);
    if actual.map(store::Revision::get) == Some(expected.get()) {
        return Ok(());
    }
    // Both revision types encode a positive u64.
    let expected = serde_json::from_value(expected.get().into())
        .map_err(|_| StoreError::InvalidPage("revision is out of range".into()))?;
    Err(StoreError::StaleRevision {
        kind: EntityKind::Config,
        id: name.to_owned(),
        expected,
        actual,
    })
}

/// Names the setting and repeats nothing of the value.
fn not_of_its_type(name: &str) -> ErrorBody {
    refusal(&format!(
        "config key {}: the value is not of its type",
        display_entity_id(name)
    ))
}

/// The 1.0 text of a refused candidate.
fn invalid(error: orch_core::Error) -> ErrorBody {
    refusal(&error.to_string())
}

fn refusal(message: &str) -> ErrorBody {
    ErrorBody::new(ErrorCode::InvalidArguments, message, Execution::NotExecuted)
}

fn encode<T: serde::Serialize>(result: &T) -> Result<String, EditError> {
    serde_json::to_string(result).map_err(|_| {
        ErrorBody::new(
            ErrorCode::General,
            "could not encode the setting",
            Execution::NotExecuted,
        )
        .into()
    })
}
