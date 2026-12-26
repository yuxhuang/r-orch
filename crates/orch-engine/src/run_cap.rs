//! The agent limit of a 1.1 project (T21-O1): the stored `run_cap`, or six when
//! the project stores none, imported and new projects alike.
//!
//! Every 1.1 start path takes the limit from here, on its claiming writer. A
//! read of the setting (`ui.bootstrap.max_concurrent` and the
//! `scheduling.max_concurrent_agents` alias, T17) passes the [`KEY`] row of its
//! snapshot to [`resolve`], so it shows the number admission enforces and can
//! mark the default. The 1.0 file daemon does not use this module.

use orch_core::store::{Entity, EntityKind, Record, StoreError, UnitOfWork};

/// The key of the stored setting.
pub const KEY: &str = "run_cap";

/// The limit of a project that stores none.
pub const DEFAULT: usize = 6;

/// A project's limit and where it comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunCap {
    /// The project stores no setting.
    Default,
    /// The stored setting: a number, or `null` for no limit.
    Stored(Option<usize>),
}

impl RunCap {
    /// The most runs the project holds at once. `None` only for a stored `null`.
    pub fn limit(self) -> Option<usize> {
        match self {
            Self::Default => Some(DEFAULT),
            Self::Stored(limit) => limit,
        }
    }
}

/// The limit that the [`KEY`] row of one store view gives. A row that cannot be
/// read is refused, never taken as absent.
pub fn resolve(row: Option<&Record>) -> Result<RunCap, StoreError> {
    let Some(row) = row else {
        return Ok(RunCap::Default);
    };
    let Entity::Config(entry) = &row.entity else {
        return Err(StoreError::Unrepresentable);
    };
    serde_json::from_str(&entry.value)
        .map(RunCap::Stored)
        .map_err(|_| StoreError::Unrepresentable)
}

/// The limit as the claiming writer reads it.
pub(crate) fn on_writer(unit: &dyn UnitOfWork) -> Result<RunCap, StoreError> {
    resolve(unit.get(EntityKind::Config, KEY)?.as_ref())
}

#[cfg(test)]
mod tests {
    use orch_core::store::{ConfigEntry, Revision};

    use super::*;

    fn row(value: &str) -> Record {
        Record {
            entity: Entity::Config(ConfigEntry {
                key: KEY.into(),
                value: value.into(),
            }),
            revision: Revision::ONE,
            position: 1,
        }
    }

    #[test]
    fn an_absent_row_is_six_and_a_stored_value_is_kept() {
        let absent = resolve(None).unwrap();
        assert_eq!((absent, absent.limit()), (RunCap::Default, Some(6)));
        // Stored two, six and twelve stay what they are; six stays a choice.
        for stored in [0, 2, 6, 12] {
            let read = resolve(Some(&row(&stored.to_string()))).unwrap();
            assert_eq!(
                (read, read.limit()),
                (RunCap::Stored(Some(stored)), Some(stored))
            );
        }
        let unlimited = resolve(Some(&row("null"))).unwrap();
        assert_eq!((unlimited, unlimited.limit()), (RunCap::Stored(None), None));
    }

    #[test]
    fn a_damaged_value_is_refused_and_never_read_as_absent() {
        for damaged in ["", "six", "\"6\"", "-1", "6.5", "[6]", "{}"] {
            assert!(
                matches!(
                    resolve(Some(&row(damaged))),
                    Err(StoreError::Unrepresentable)
                ),
                "{damaged:?}"
            );
        }
    }
}
