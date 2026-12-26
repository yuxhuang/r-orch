//! The agent limit of a 1.1 project (T21-O1): the stored `run_cap`, or six when
//! the project stores none, imported and new projects alike.
//!
//! Every 1.1 start path takes the limit from here, on its claiming writer. A
//! read of the setting (`ui.bootstrap.max_concurrent` and the
//! `scheduling.max_concurrent_agents` alias, T17) passes the [`KEY`] row of its
//! snapshot to [`resolve`], so it shows the number admission enforces and can
//! mark the default. The 1.0 file daemon does not use this module.
//!
//! The limit is on this machine, as in 1.0: a run sent to a peer takes no place
//! and is never refused by it, so the outbound claim does not ask. A lease is a
//! peer's when the store holds the peer association of that very claim, which
//! the outbound claim writes in its own unit, or when its stored agent names a
//! remote. Every other lease counts, one whose agent row is gone included.

use orch_core::store::{
    Entity, EntityKind, Record, StoreError, UnitOfWork,
    leases::{Lease, restart::PeerReservationRecord},
};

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

/// The alias and execution key under which an outbound claim records the peer
/// association of a lease. An agent ID with no `@alias` has none.
pub(crate) fn peer_key(lease: &Lease) -> Option<(&str, &str)> {
    let (_, alias) = lease.agent.rsplit_once('@')?;
    Some((alias, &lease.run))
}

/// Whether what was read under [`peer_key`] is the association of this very
/// claim. Renewal and reattach move only the expiry, which is not compared.
pub(crate) fn sent_to_peer(
    lease: &Lease,
    found: Result<Option<PeerReservationRecord>, StoreError>,
) -> Result<bool, StoreError> {
    match found {
        Ok(found) => Ok(found.is_some_and(|record| {
            let claim = record.reservation.lease;
            claim.task == lease.task
                && claim.agent == lease.agent
                && claim.run == lease.run
                && claim.lineage == lease.lineage
                && claim.epoch == lease.epoch
        })),
        // A backend without the peer ports, or a suffix that is no alias, has
        // no association. The run then counts, which refuses more, never less.
        Err(StoreError::StaleEpoch) => Ok(false),
        Err(error) => Err(error),
    }
}

/// [`sent_to_peer`] as the claiming writer reads it.
pub(crate) fn sent_to_peer_on_writer(
    unit: &dyn UnitOfWork,
    lease: &Lease,
) -> Result<bool, StoreError> {
    match peer_key(lease) {
        Some((alias, key)) => sent_to_peer(lease, unit.get_peer_reservation(alias, key)),
        None => Ok(false),
    }
}

/// Whether the local runs of this unit fill the limit, so that one more local
/// start is refused.
pub(crate) fn full_on_writer(unit: &dyn UnitOfWork) -> Result<bool, StoreError> {
    let Some(cap) = on_writer(unit)?.limit() else {
        return Ok(false);
    };
    let leases = unit.list_leases()?;
    // Fewer leases than the limit cannot fill it, whoever holds them.
    if leases.len() < cap {
        return Ok(false);
    }
    let mut local = 0;
    for lease in &leases {
        if sent_to_peer_on_writer(unit, lease)? {
            continue;
        }
        if matches!(
            unit.get(EntityKind::Agent, &lease.agent)?,
            Some(Record { entity: Entity::Agent(agent), .. }) if agent.remote.is_some()
        ) {
            continue;
        }
        local += 1;
    }
    Ok(local >= cap)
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
