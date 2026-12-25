//! Paged lists on the wire (spec R9, R10, R49).
//!
//! A list operation of protocol 3 takes `limit`, `cursor`, `sort` and
//! `with_count` among its arguments and answers `items`, `next_cursor` and
//! `total`. The bounds are those of the storage port: a limit of 1 to 1,000 (100
//! when absent), a cursor of 1 to 512 bytes that the daemon returns unchanged
//! and the client never reads, and the sorts each family offers.

use crate::error::{ErrorBody, ErrorCode, Execution};
use serde::de::{self, Deserializer};
use serde::ser::{self, Serializer};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::fmt;
use std::num::NonZeroU64;

/// Rows in a page when `limit` is absent.
pub const DEFAULT_LIMIT: u32 = 100;
/// Most rows a page may ask for.
pub const MAX_LIMIT: u32 = 1_000;
/// Longest cursor, in bytes.
pub const MAX_CURSOR_BYTES: usize = 512;

/// The message of the one refusal a walker restarts on (R49, P-E4). Protocol 3
/// adds no error code for it: it travels as `invalid_arguments`, and
/// [`is_invalid_cursor`] is how a client tells it from another.
pub const INVALID_CURSOR_MESSAGE: &str = "invalid cursor";

/// `invalid_arguments` with the message of [`is_invalid_cursor`].
pub fn invalid_cursor_error() -> ErrorBody {
    ErrorBody::new(
        ErrorCode::InvalidArguments,
        INVALID_CURSOR_MESSAGE,
        Execution::NotExecuted,
    )
    .with_hint("the list changed under the walk; start again from the first page")
}

/// Whether `error` is the refusal of a cursor, and so a walk restarts.
pub fn is_invalid_cursor(error: &ErrorBody) -> bool {
    error.code == ErrorCode::InvalidArguments && error.message.as_str() == INVALID_CURSOR_MESSAGE
}

/// An opaque cursor. The daemon makes it and the client passes it back unchanged.
#[derive(Clone, PartialEq, Eq)]
pub struct Cursor(String);

impl Cursor {
    pub fn new(value: impl Into<String>) -> Option<Self> {
        let value = value.into();
        (1..=MAX_CURSOR_BYTES)
            .contains(&value.len())
            .then_some(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Cursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Cursor(..)")
    }
}

impl Serialize for Cursor {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for Cursor {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Self::new(value).ok_or_else(|| de::Error::custom("a cursor is 1 to 512 bytes"))
    }
}

/// The sorts of the lists. `id` is every list's immutable sort, by bytes, and the
/// one a full CLI walk uses (R49).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Sort {
    /// The list's 1.0 order.
    #[default]
    Default,
    Id,
    Position,
    Name,
    Priority,
    CreatedAt,
    UpdatedAt,
    /// Runs of one task, numeric attempt descending.
    Attempt,
}

/// Operations that page stored entities (R49).
/// `agent.list` pages stored agents only. Remote rows belong to the full CLI walk.
/// `message.inbox` uses the message default order (created-at text, position, id).
pub const PAGED_OPS: &[&str] = &[
    "task.list",
    "goal.list",
    "goal.tasks",
    "agent.list",
    "team.list",
    "run.list",
    "message.list",
    "message.inbox",
    "context.list",
    "attention.list",
];

/// The lists whose rows may carry `position`; no other read does. A client that
/// has walked every page needs it to rebuild an order 1.0 took from the order of
/// saves.
pub const POSITIONED_OPS: &[&str] = &[
    "task.list",
    "goal.tasks",
    "goal.list",
    "agent.list",
    "message.list",
    "message.inbox",
];

/// A record's stored position: 1 or more. `null`, zero, a negative number, a
/// fraction and a string are decode errors, so that damage is never read as an
/// absent position.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Position(NonZeroU64);

impl Position {
    pub fn new(value: u64) -> Option<Self> {
        NonZeroU64::new(value).map(Self)
    }

    pub fn get(self) -> u64 {
        self.0.get()
    }
}

/// An entity object with its `position`, when the sender supplied one: the
/// entity's own fields and at most one more. A row of a positioned list is
/// `Versioned<Positioned<T>>`. Built by hand for the reason
/// [`Versioned`](super::revision::Versioned) is, and like it refuses an entity
/// that already has the field.
#[derive(Debug, Clone, PartialEq)]
pub struct Positioned<T> {
    pub entity: T,
    pub position: Option<Position>,
}

impl<T: Serialize> Serialize for Positioned<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Value::Object(mut object) =
            serde_json::to_value(&self.entity).map_err(ser::Error::custom)?
        else {
            return Err(ser::Error::custom("a positioned entity is a JSON object"));
        };
        if object.contains_key("position") {
            return Err(ser::Error::custom(
                "the entity already has a position field",
            ));
        }
        if let Some(position) = self.position {
            object.insert("position".into(), Value::from(position.get()));
        }
        object.serialize(serializer)
    }
}

impl<'de, T: de::DeserializeOwned> Deserialize<'de> for Positioned<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut object = Map::deserialize(deserializer)?;
        let position = object
            .remove("position")
            .map(Position::deserialize)
            .transpose()
            .map_err(de::Error::custom)?;
        let entity = serde_json::from_value(Value::Object(object)).map_err(de::Error::custom)?;
        Ok(Positioned { entity, position })
    }
}

/// Lists outside the storage entity pages (R49).
pub const UNPAGED_LISTS: &[&str] = &[
    "remote.list", // Configured peers.
    "org.list",    // Built-in organisation catalogue.
    // Template directories on disk, separate from the storage template family.
    "org.template.list",
    "org.template.agent.list",
];

/// Reads whose result is not an R49 list.
pub const NOT_A_LIST: &[&str] = &[
    // One entity or its definition, configuration, or attachment.
    "task.get",
    "task.definition.get",
    "task.attachment.read",
    "agent.get",
    "agent.definition.get",
    "team.get",
    "run.get",
    "context.get",
    "config.get",
    "config.definition.get",
    "config.global.get",
    "config.global.show",
    "config.prompt_mode.get",
    "attention.get",
    "policy.get",
    // Event sequences and streaming, with their own boundaries.
    "run.events",
    "run.events_tail",
    "logs.follow",
    // Reports, aggregate views and catalogues, including embedded collections.
    "goal.get",
    "goal.progress",
    "team.for_agent",
    "run.history",
    "run.timings",
    "state.get",
    "status.get",
    "ui.bootstrap",
    "daemon.status",
    "remote.status",
    "doctor.run",
    "models.catalog",
    "catalog.agents",
    "catalog.templates",
    "update.check",
    // Disk-backed template lookups. Stored Config and Templates have port
    // paging only, with no entity-list operation on the wire.
    "org.template.show",
    "org.template.definition.get",
    "org.template.agent.definition.get",
    // Storage diagnostics. Query rows have their own bounds (R74, R130).
    "db.status",
    "db.verify",
    "db.query",
    "metrics.get",
];

/// The sorts `op` offers, or `None` when it does not page. Spec "Storage port
/// v2", the table of default orders and sorts.
pub fn sorts_of(op: &str) -> Option<&'static [Sort]> {
    const TASKS: &[Sort] = &[
        Sort::Default,
        Sort::Id,
        Sort::Position,
        Sort::Priority,
        Sort::CreatedAt,
        Sort::UpdatedAt,
    ];
    Some(match op {
        "task.list" | "goal.tasks" => TASKS,
        "goal.list" => &[Sort::Default, Sort::Id, Sort::CreatedAt],
        "agent.list" | "team.list" => &[Sort::Default, Sort::Id, Sort::Name],
        "run.list" => &[Sort::Default, Sort::Id, Sort::Attempt],
        "message.list" | "message.inbox" | "context.list" | "attention.list" => {
            &[Sort::Default, Sort::Id]
        }
        _ => return None,
    })
}

/// A refused page argument. Becomes `invalid_arguments`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PageError {
    #[error("limit must be 1 to {MAX_LIMIT}")]
    Limit,
    #[error("{op} does not sort by {sort:?}")]
    Sort { op: String, sort: Sort },
    #[error("{op} is not a paged list")]
    NotPaged { op: String },
}

/// The paging arguments of one list request, checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageArgs {
    pub limit: u32,
    pub cursor: Option<Cursor>,
    pub sort: Sort,
    pub with_count: bool,
}

impl Default for PageArgs {
    fn default() -> Self {
        Self {
            limit: DEFAULT_LIMIT,
            cursor: None,
            sort: Sort::Default,
            with_count: false,
        }
    }
}

impl PageArgs {
    /// Check `limit` (absent is 100; 0 and over 1,000 are refused) and that the
    /// sort is one `op` offers. The cursor was checked when it was decoded.
    pub fn check(
        op: &str,
        limit: Option<u64>,
        cursor: Option<Cursor>,
        sort: Option<Sort>,
        with_count: bool,
    ) -> Result<Self, PageError> {
        let allowed = sorts_of(op).ok_or_else(|| PageError::NotPaged { op: op.into() })?;
        let limit = match limit {
            None => DEFAULT_LIMIT,
            Some(n) => u32::try_from(n)
                .ok()
                .filter(|n| (1..=MAX_LIMIT).contains(n))
                .ok_or(PageError::Limit)?,
        };
        let sort = sort.unwrap_or_default();
        if !allowed.contains(&sort) {
            return Err(PageError::Sort {
                op: op.into(),
                sort,
            });
        }
        Ok(Self {
            limit,
            cursor,
            sort,
            with_count,
        })
    }
}

/// What a list answers: `items`, a `next_cursor` while more rows remain, and
/// `total` only when `with_count` was asked.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Page<T> {
    pub items: Vec<T>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<Cursor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total: Option<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v3::revision::{Revision, Versioned};

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Row {
        id: String,
        n: u32,
    }

    fn row(position: Option<u64>) -> Versioned<Positioned<Row>> {
        Versioned {
            entity: Positioned {
                entity: Row {
                    id: "a".into(),
                    n: 7,
                },
                position: position.map(|p| Position::new(p).unwrap()),
            },
            revision: Revision::new(3).unwrap(),
        }
    }

    #[test]
    fn a_position_round_trips_and_an_absent_one_stays_absent() {
        let absent = row(None);
        let json = serde_json::to_string(&absent).unwrap();
        assert_eq!(json, r#"{"id":"a","n":7,"revision":3}"#);
        let back: Versioned<Positioned<Row>> = serde_json::from_str(&json).unwrap();
        assert_eq!(back, absent);

        for value in [1, (1 << 53) + 1, u64::MAX] {
            let present = row(Some(value));
            let json = serde_json::to_string(&present).unwrap();
            assert_eq!(
                json,
                format!(r#"{{"id":"a","n":7,"position":{value},"revision":3}}"#)
            );
            let back: Versioned<Positioned<Row>> = serde_json::from_str(&json).unwrap();
            assert_eq!(back, present);
            assert_eq!(back.entity.position.map(Position::get), Some(value));
        }
        assert_eq!(Position::new(0), None);
    }

    #[test]
    fn a_malformed_position_is_refused_and_not_read_as_absent() {
        for bad in [
            "null",
            "0",
            "-1",
            "1.0",
            "1.5",
            "\"1\"",
            "true",
            "18446744073709551616",
        ] {
            let json = format!(r#"{{"id":"a","n":7,"position":{bad},"revision":3}}"#);
            assert!(
                serde_json::from_str::<Versioned<Positioned<Row>>>(&json).is_err(),
                "{bad}"
            );
        }
        assert!(serde_json::from_str::<Positioned<Row>>("[1]").is_err());
    }

    #[test]
    fn an_entity_with_its_own_position_field_is_not_wrapped() {
        #[derive(Serialize)]
        struct Clash {
            position: u32,
        }
        for position in [None, Position::new(1)] {
            let wrapped = Positioned {
                entity: Clash { position: 9 },
                position,
            };
            assert!(serde_json::to_string(&wrapped).is_err(), "{position:?}");
        }
    }

    #[test]
    fn positioned_ops_are_the_six_lists_that_carry_a_position() {
        assert_eq!(
            POSITIONED_OPS,
            [
                "task.list",
                "goal.tasks",
                "goal.list",
                "agent.list",
                "message.list",
                "message.inbox",
            ]
        );
        for op in POSITIONED_OPS {
            assert!(PAGED_OPS.contains(op), "{op}");
        }
    }

    #[test]
    fn limit_bounds_are_r9() {
        let ok = |n| PageArgs::check("task.list", n, None, None, false).map(|p| p.limit);
        assert_eq!(ok(None), Ok(100));
        assert_eq!(ok(Some(1)), Ok(1));
        assert_eq!(ok(Some(1000)), Ok(1000));
        for bad in [0, 1001, u64::from(u32::MAX) + 1, u64::MAX] {
            assert_eq!(ok(Some(bad)), Err(PageError::Limit), "{bad}");
        }
    }

    #[test]
    fn a_sort_is_one_the_list_offers() {
        let check = |op: &str, sort| PageArgs::check(op, None, None, Some(sort), false).is_ok();
        assert!(check("task.list", Sort::Priority));
        assert!(!check("task.list", Sort::Name));
        assert!(check("agent.list", Sort::Name));
        assert!(!check("agent.list", Sort::Priority));
        assert!(check("goal.list", Sort::CreatedAt));
        assert!(!check("goal.list", Sort::UpdatedAt));
        assert!(check("run.list", Sort::Attempt));
        assert!(!check("message.list", Sort::Name));
        for op in PAGED_OPS {
            assert!(check(op, Sort::Id), "{op} offers the sort id (R49)");
            assert!(check(op, Sort::Default), "{op}");
        }
    }

    #[test]
    fn a_non_list_is_not_paged() {
        assert_eq!(
            PageArgs::check("task.get", None, None, None, false),
            Err(PageError::NotPaged {
                op: "task.get".into()
            })
        );
    }

    #[test]
    fn a_cursor_is_1_to_512_bytes_and_opaque_in_debug() {
        assert!(Cursor::new("").is_none());
        assert!(Cursor::new("a".repeat(512)).is_some());
        assert!(Cursor::new("a".repeat(513)).is_none());
        assert!(serde_json::from_str::<Cursor>("\"\"").is_err());
        assert!(!format!("{:?}", Cursor::new("secret").unwrap()).contains("secret"));
    }

    #[test]
    fn a_page_omits_what_it_does_not_have() {
        let last: Page<u32> = Page {
            items: vec![1, 2],
            next_cursor: None,
            total: None,
        };
        assert_eq!(serde_json::to_string(&last).unwrap(), r#"{"items":[1,2]}"#);
        let more = Page {
            items: vec![1],
            next_cursor: Cursor::new("c"),
            total: Some(9),
        };
        let json = serde_json::to_string(&more).unwrap();
        assert_eq!(json, r#"{"items":[1],"next_cursor":"c","total":9}"#);
        assert_eq!(serde_json::from_str::<Page<u32>>(&json).unwrap(), more);
        assert!(serde_json::from_str::<Page<u32>>(r#"{"items":[],"extra":1}"#).is_err());
        assert!(serde_json::from_str::<Page<u32>>(r#"{"next_cursor":"c"}"#).is_err());
    }

    #[test]
    fn the_walker_restart_refusal_is_recognised_and_no_other() {
        let e = invalid_cursor_error();
        assert!(is_invalid_cursor(&e));
        assert_eq!(e.exit_code, 2);
        assert_eq!(e.execution, Execution::NotExecuted);
        let other = ErrorBody::new(
            ErrorCode::InvalidArguments,
            "limit must be 1 to 1000",
            Execution::NotExecuted,
        );
        assert!(!is_invalid_cursor(&other));
        let wrong_code = ErrorBody::new(
            ErrorCode::NotFound,
            INVALID_CURSOR_MESSAGE,
            Execution::NotExecuted,
        );
        assert!(!is_invalid_cursor(&wrong_code));
    }
}
