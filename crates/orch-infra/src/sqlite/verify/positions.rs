use std::collections::{HashMap, hash_map::Entry};

use rusqlite::{OptionalExtension, Transaction, params, types::ValueRef};
use serde::Serialize;

use super::{Finding, Name, Proofs, Request, Stop};
use crate::sqlite::SqliteError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PositionTable {
    Agents,
    ContextEntries,
    Goals,
    Messages,
    ProjectConfig,
    Runs,
    Tasks,
    Teams,
    Templates,
}

impl PositionTable {
    const ALL: [Self; 9] = [
        Self::Agents,
        Self::ContextEntries,
        Self::Goals,
        Self::Messages,
        Self::ProjectConfig,
        Self::Runs,
        Self::Tasks,
        Self::Teams,
        Self::Templates,
    ];

    /// The record family that a row of this table holds. A corrupt message is
    /// an ordinary result, so it has none.
    fn family(self) -> Option<&'static str> {
        match self {
            Self::Agents => Some("agent"),
            Self::ContextEntries => Some("context"),
            Self::Goals => Some("goal"),
            Self::Messages => None,
            Self::ProjectConfig => Some("config"),
            Self::Runs => Some("run"),
            Self::Tasks => Some("task"),
            Self::Teams => Some("team"),
            Self::Templates => Some("template"),
        }
    }

    /// The canonical table name used in verification diagnostics.
    pub fn as_str(self) -> &'static str {
        self.columns().0
    }

    /// Static identifiers from the current schema. Only Tasks lack a key form.
    fn columns(
        self,
    ) -> (
        &'static str,
        &'static str,
        Option<&'static str>,
        &'static str,
    ) {
        match self {
            Self::Agents => ("agents", "id", Some("id_form"), "position:agent"),
            Self::ContextEntries => (
                "context_entries",
                "key",
                Some("key_form"),
                "position:context",
            ),
            Self::Goals => ("goals", "id", Some("id_form"), "position:goal"),
            Self::Messages => ("messages", "id", Some("id_form"), "position:message"),
            Self::ProjectConfig => ("project_config", "key", Some("key_form"), "position:config"),
            Self::Runs => ("runs", "id", Some("id_form"), "position:run"),
            Self::Tasks => ("tasks", "id", None, "position:task"),
            Self::Teams => ("teams", "id", Some("id_form"), "position:team"),
            Self::Templates => ("templates", "name", Some("name_form"), "position:template"),
        }
    }
}

/// What a position and its stored key prove about a record before its own reader
/// is asked: an identity that no writer stores, or a position that every reader
/// of the family refuses. `key` is NULL where it is over 65,536 bytes.
fn proof(family: &'static str, form: i64, position: i64, key: ValueRef<'_>) -> Option<SqliteError> {
    let identity = !matches!(key, ValueRef::Text(id) if std::str::from_utf8(id).is_ok());
    let (check, locator) = if identity {
        ("identity", "id")
    } else if position > 0 {
        return None;
    } else if family == "task" {
        ("counter", "position")
    } else {
        ("counter", "revision/position")
    };
    Some(if family == "task" {
        SqliteError::TaskCorrupt {
            task: String::new(),
            check,
            locator,
        }
    } else {
        SqliteError::EntityCorrupt {
            family,
            form,
            check,
            locator: locator.into(),
        }
    })
}

/// Read only the admitted project's keys, positions and counters from the
/// verifier's pin. One row budget covers all families, including healthy rows.
/// The sink applies the report's shared finding cap.
pub(super) fn walk(
    tx: &Transaction<'_>,
    request: &Request<'_>,
    proofs: &mut Proofs<'_>,
    mut emit: impl FnMut(Finding) -> Result<(), Stop>,
) -> Result<(), Stop> {
    let project = request.admitted_project;
    let mut remaining = request.bounds.rows_per_walk;
    let mut emit = |finding| {
        request.bounds.check()?;
        emit(finding)
    };
    for table in PositionTable::ALL {
        request.bounds.check()?;
        let (name, key, form, counter_key) = table.columns();
        let counter: Option<i64> = tx
            .query_row(
                "SELECT value FROM main.counters WHERE project_id=?1 AND name=?2",
                params![project, counter_key],
                |row| row.get(0),
            )
            .optional()
            .map_err(|error| request.sql(error))?;
        if let Some(counter) = counter.filter(|value| *value < 0) {
            emit(Finding::NegativePositionCounter { table, counter })?;
        }

        let order = form.map_or_else(|| key.to_owned(), |form| format!("{form}, {key}"));
        let form = form.unwrap_or("0");
        let mut stmt = tx
            .prepare(&format!(
                "SELECT position, {form},
                   CASE WHEN (position <= 0 OR position > ?2)
                          AND length(CAST({key} AS BLOB)) <= 65536 THEN {key} END,
                   rowid
                 FROM main.{name} WHERE project_id=?1 ORDER BY {order}"
            ))
            .map_err(|error| request.sql(error))?;
        let watermark = counter.filter(|value| *value >= 0);
        let mut rows = stmt
            .query(params![project, watermark])
            .map_err(|error| request.sql(error))?;
        // Primary-key order streams even for Messages, which lack a position
        // index. Retain one entry per position scanned in this family, and
        // emit a duplicate finding only on the second occurrence.
        let mut seen = HashMap::new();
        while let Some(row) = rows.next().map_err(|error| request.sql(error))? {
            request.bounds.check()?;
            remaining = remaining.checked_sub(1).ok_or(Stop::RowLimit)?;
            let position: i64 = row.get(0).map_err(|error| request.sql(error))?;
            // Before any finding of this row, the table's included (R140).
            if (position <= 0 || watermark.is_some_and(|value| position > value))
                && let Some(family) = table.family()
            {
                let form = row.get(1).map_err(|error| request.sql(error))?;
                let key = row.get_ref(2).map_err(|error| request.sql(error))?;
                if let Some(error) = proof(family, form, position, key) {
                    let rowid = row.get(3).map_err(|error| request.sql(error))?;
                    proofs.record(name, rowid, &error);
                }
            }
            if seen.is_empty() && counter.is_none() {
                emit(Finding::MissingPositionCounter { table })?;
            }
            match seen.entry(position) {
                Entry::Vacant(entry) => {
                    entry.insert(false);
                }
                Entry::Occupied(mut entry) if !entry.get() => {
                    emit(Finding::DuplicatePosition { table, position })?;
                    entry.insert(true);
                }
                Entry::Occupied(_) => {}
            }
            let locator = || -> Result<Name, Stop> {
                Ok(row_name(
                    row.get(1).map_err(|error| request.sql(error))?,
                    row.get_ref(2).map_err(|error| request.sql(error))?,
                ))
            };
            if position <= 0 {
                emit(Finding::NonpositivePosition {
                    table,
                    row: locator()?,
                    position,
                })?;
            } else if let Some(counter) = watermark.filter(|value| position > *value) {
                emit(Finding::PositionBeyondCounter {
                    table,
                    row: locator()?,
                    position,
                    counter,
                })?;
            }
        }
    }
    request.bounds.check()
}

pub(super) fn row_name(form: i64, value: ValueRef<'_>) -> Name {
    match (form, value) {
        (0, value) => Name::from_value(value),
        (1, ValueRef::Text(digest))
            if digest.len() == 64
                && digest
                    .iter()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')) =>
        {
            Name::Sha256(String::from_utf8_lossy(digest).into_owned())
        }
        _ => Name::Unavailable,
    }
}
