//! Inactive `config.definition.apply` (R70, E576 Q3 and Q4). The inline
//! document is read, and everything it can be refused for by itself is refused,
//! before the writer is asked. One unit then compares the digest and the agent
//! limit's source with what it reads, checks the settings the whole definition
//! makes, and writes only the rows that differ.
//!
//! An `update` is the whole document: an optional setting left out is unset and
//! one with a default goes back to it. A `patch` asks only for what it names,
//! and `null` removes. Going back to a default or unsetting removes the row. The
//! agent limit is apart: the document shows an absent row and a stored six
//! alike, so `agent_limit` states a wish for the row itself.
//!
//! A document sent by transfer is refused: it waits for the session custody of
//! transfers.

use orch_core::store::{ConfigEntry, Entity, EntityKind, Record, UnitOfWork};
use orch_domain::set_by_path;
use orch_proto::bounded::Id;
use orch_proto::error::ErrorBody;
use orch_proto::ops::args::{DefinitionInput, MutationKind};
use orch_proto::v3::config_definition::{AgentLimitArgs, AgentLimitSource, AgentLimitWish};
use serde_json::{Map, Value};

use super::{check_settings, encode, not_of_its_type, refusal};
use crate::ops::authored::{changed_definition, check_digest, parse_document};
use crate::ops::get_reply::config::{self, Setting};
use crate::ops::task_changes::EditError;

#[cfg(test)]
mod tests;

/// What the definition asks of one setting.
enum Asked {
    Keep,
    /// Back to the default, or unset.
    Reset,
    /// A value of the setting's type. `null` unsets an optional setting and,
    /// for the agent limit, means no limit.
    Set(Value),
}

/// What becomes of the row of one setting.
enum Step {
    Keep,
    Remove,
    Store(Value),
}

pub(super) struct Apply {
    /// Every known setting, in the order the reader writes the document.
    asked: Vec<(&'static str, Setting, Asked)>,
    base_digest: Option<Id>,
    limit: AgentLimitArgs,
}

impl Apply {
    pub(super) async fn prepare(
        definition: &DefinitionInput,
        limit: AgentLimitArgs,
    ) -> Result<Self, ErrorBody> {
        if limit.wish.is_some() && limit.base_source.is_none() {
            return Err(refusal(
                "agent_limit needs base_agent_limit_source, the agent_limit_source that \
                 config.definition.get answered",
            ));
        }
        let input = &definition.input;
        let bytes = match (&input.document, &input.input_transfer) {
            (Some(text), None) => text.as_str().as_bytes(),
            (None, Some(_)) => {
                return Err(refusal(
                    "a definition input transfer is not available yet; send the document inline",
                ));
            }
            _ => return Err(refusal("supply exactly one document or input_transfer")),
        };
        let Value::Object(document) = parse_document(input.format, bytes).await? else {
            return Err(refusal("document root: expected an object"));
        };
        // On what was sent: a patch would drop an unknown `null` without trace.
        check_names(&document, "")?;
        let asked = config::settings()
            .map(|(name, setting)| {
                let value = member(&document, name);
                let asked = asked(name, setting, value, definition.kind, limit.wish)?;
                Ok((name, setting, asked))
            })
            .collect::<Result<Vec<_>, ErrorBody>>()?;
        Ok(Self {
            asked,
            base_digest: definition.base_digest.clone(),
            limit,
        })
    }

    /// The one unit of work. The reply is what `config.definition.get` answers
    /// once it commits.
    pub(super) fn run(self, unit: &mut dyn UnitOfWork) -> Result<String, EditError> {
        let mut stored = Vec::new();
        let mut current = Value::Object(Map::new());
        let mut source = AgentLimitSource::Default;
        for (name, setting, asked) in self.asked {
            let row = unit.get(EntityKind::Config, setting.row_key(name))?;
            let value = config::decode(name, setting, row.as_ref())?;
            if let Some(value) = &value {
                set_by_path(&mut current, name, value.clone());
            }
            if matches!(setting, Setting::AgentLimit) {
                source = config::limit_source(row.as_ref());
            }
            stored.push((name, setting, asked, row, value));
        }
        check_digest(&current, self.base_digest.as_ref())?;
        if self.limit.base_source.is_some_and(|seen| seen != source) {
            return Err(changed_definition().into());
        }

        let mut planned = Vec::new();
        for (name, setting, asked, row, value) in stored {
            let default = config::decode(name, setting, None)?;
            let (step, after) = match setting {
                Setting::AgentLimit => {
                    limit_step(self.limit.wish, asked, row.is_some(), value, default)
                }
                _ => step(asked, value, default),
            };
            planned.push((name, setting, row, step, after));
        }
        check_settings(
            unit,
            planned
                .iter()
                .map(|(name, setting, _, _, after)| (*name, *setting, after.clone())),
        )?;

        let mut document = Value::Object(Map::new());
        for (name, setting, row, step, after) in planned {
            if matches!(setting, Setting::AgentLimit) {
                source = match step {
                    Step::Keep => source,
                    Step::Remove => AgentLimitSource::Default,
                    Step::Store(_) => AgentLimitSource::Stored,
                };
            }
            write(unit, setting.row_key(name), row, step)?;
            if let Some(after) = after {
                set_by_path(&mut document, name, after);
            }
        }
        encode(&config::definition_view(&document, source)?)
    }
}

/// Refuses, by name, everything that is not a known setting or a parent holding
/// known settings. A parent is never assigned itself, and a member is one name,
/// never a dotted path.
fn check_names(document: &Map<String, Value>, under: &str) -> Result<(), ErrorBody> {
    for (key, value) in document {
        let path = format!("{under}{key}");
        if key.contains('.') {
            return Err(config::unknown(&path));
        }
        if config::settings().any(|(name, _)| name == path) {
            // What lies under a setting is not a setting.
            if let Some(below) = value.as_object().and_then(|object| object.keys().next()) {
                return Err(config::unknown(&format!("{path}.{below}")));
            }
            continue;
        }
        let below = format!("{path}.");
        if !config::settings().any(|(name, _)| name.starts_with(&below)) {
            return Err(config::unknown(&path));
        }
        let Value::Object(members) = value else {
            return Err(refusal(&format!(
                "config key {path}: a parent is not assigned itself; name the settings under it"
            )));
        };
        check_names(members, &below)?;
    }
    Ok(())
}

/// The member at the dotted `name`, a present `null` included.
fn member<'a>(document: &'a Map<String, Value>, name: &str) -> Option<&'a Value> {
    match name.split_once('.') {
        Some((first, rest)) => member(document.get(first)?.as_object()?, rest),
        None => document.get(name),
    }
}

fn asked(
    name: &'static str,
    setting: Setting,
    value: Option<&Value>,
    kind: MutationKind,
    wish: Option<AgentLimitWish>,
) -> Result<Asked, ErrorBody> {
    let limit = matches!(setting, Setting::AgentLimit);
    let back_to_default = limit && wish == Some(AgentLimitWish::Default);
    let Some(value) = value else {
        return match kind {
            _ if back_to_default => Ok(Asked::Reset),
            MutationKind::Patch => Ok(Asked::Keep),
            MutationKind::Update if limit => Err(refusal(&format!(
                "the definition leaves out {name}: give its value, or send agent_limit \
                 \"default\" to return to the default"
            ))),
            MutationKind::Update => Ok(Asked::Reset),
        };
    };
    if kind == MutationKind::Patch && value.is_null() {
        if limit {
            return Err(refusal(&format!(
                "{name}: a patch cannot hold null; set no limit with config.set, or send \
                 agent_limit \"default\" to return to the default"
            )));
        }
        return Ok(Asked::Reset);
    }
    let value = setting
        .authored(value)
        .ok_or_else(|| not_of_its_type(name))?;
    if back_to_default {
        if Some(value) != config::decode(name, setting, None)? {
            return Err(refusal(&format!(
                "agent_limit \"default\" needs {name} to be the default in the document, or left out"
            )));
        }
        return Ok(Asked::Reset);
    }
    Ok(Asked::Set(value))
}

/// The step for one setting and the value it reads as afterwards. A value that
/// is shown already writes nothing, whether or not a row holds it.
fn step(asked: Asked, current: Option<Value>, default: Option<Value>) -> (Step, Option<Value>) {
    let (target, unsets) = match asked {
        Asked::Keep => return (Step::Keep, current),
        Asked::Reset => (default.clone(), true),
        Asked::Set(value) if value.is_null() => (None, default.is_none()),
        Asked::Set(value) => (Some(value), false),
    };
    let step = if target == current {
        Step::Keep
    } else if unsets {
        Step::Remove
    } else {
        Step::Store(target.clone().unwrap_or_default())
    };
    (step, target)
}

/// [`step`] for the agent limit, where the row itself can be wished for.
fn limit_step(
    wish: Option<AgentLimitWish>,
    asked: Asked,
    stored: bool,
    current: Option<Value>,
    default: Option<Value>,
) -> (Step, Option<Value>) {
    let value = match asked {
        Asked::Set(value) => Some(value),
        Asked::Keep => None,
        Asked::Reset => {
            let step = if stored { Step::Remove } else { Step::Keep };
            return (step, default);
        }
    };
    let explicit = wish == Some(AgentLimitWish::Explicit);
    let after = value.or_else(|| current.clone());
    let step = match &after {
        Some(after) if current.as_ref() != Some(after) || (explicit && !stored) => {
            Step::Store(after.clone())
        }
        _ => Step::Keep,
    };
    (step, after)
}

fn write(
    unit: &mut dyn UnitOfWork,
    key: &str,
    row: Option<Record>,
    step: Step,
) -> Result<(), EditError> {
    let entry = |value: Value| {
        Entity::Config(ConfigEntry {
            key: key.to_owned(),
            value: value.to_string(),
        })
    };
    match (step, row) {
        (Step::Keep, _) | (Step::Remove, None) => {}
        (Step::Remove, Some(row)) => {
            unit.delete(EntityKind::Config, key, row.revision)?;
        }
        (Step::Store(value), None) => {
            unit.create(entry(value))?;
        }
        (Step::Store(value), Some(row)) => {
            unit.update(entry(value), row.revision)?;
        }
    }
    Ok(())
}
