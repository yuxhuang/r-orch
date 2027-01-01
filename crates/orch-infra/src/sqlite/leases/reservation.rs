//! Durable original associations, including retired keys. No custody is inferred.
use super::restart::{self, ExecutionIdentity, Session};
use super::*;
use crate::sqlite::storage::PeerRoute;
use orch_core::store::leases::restart::{
    AliasRun, PeerDiscovery, PeerReservation, ReservationOutcome,
};
use orch_domain::RunStatus;
use std::collections::{BTreeMap, BTreeSet};

const FIELDS: &str = "task_id,agent_id,run_id,lineage,epoch,expires_at,session,controller_id,alias,execution_key,state";

pub(crate) fn rows(
    tx: &Transaction<'_>,
    caller: &Caller,
) -> Result<Vec<(PeerReservation, String)>> {
    let mut query = tx.prepare(&format!(
        "SELECT {FIELDS} FROM peer_reservations WHERE project_id=?1 ORDER BY task_id,lineage,epoch"
    ))?;
    let rows = query
        .query_map([&caller.project], reservation_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (reservation, state) in &rows {
        validate_record(tx, reservation, state)?;
    }
    Ok(rows)
}

fn reservation_row(row_data: &rusqlite::Row<'_>) -> rusqlite::Result<(PeerReservation, String)> {
    Ok((
        PeerReservation {
            lease: row(row_data)?,
            session: row_data.get(6)?,
            controller_id: row_data.get(7)?,
            alias: row_data.get(8)?,
            execution_key: row_data.get(9)?,
        },
        row_data.get(10)?,
    ))
}

fn validate_record(
    tx: &Transaction<'_>,
    reservation: &PeerReservation,
    state: &str,
) -> Result<orch_core::store::leases::restart::PeerReservationState> {
    use orch_core::store::leases::restart::PeerReservationState;

    if !reservation.valid() || reservation.lease.epoch == 0 || reservation.session <= 0 {
        return Err(LeaseError::Corrupt("invalid peer reservation".into()));
    }
    let state = match state {
        "uncertain" => PeerReservationState::Uncertain,
        "bound" => PeerReservationState::Bound,
        "closed" => PeerReservationState::Closed,
        _ => return Err(LeaseError::Corrupt("invalid peer reservation state".into())),
    };
    let lineage: Option<String> = tx
        .query_row(
            "SELECT lineage FROM restart_sessions WHERE sequence=?1",
            [reservation.session],
            |row| row.get(0),
        )
        .optional()?;
    if lineage.as_deref() != Some(&reservation.lease.lineage) {
        return Err(LeaseError::Corrupt(
            "reservation session lineage differs".into(),
        ));
    }
    Ok(state)
}

/// Every run the store ties to `alias` in the caller's project, open or
/// closed: by original reservation, by original binding, by the agent of a run
/// and by the agent of a lease. A retry overwrites the binding, a restore
/// deletes all of them and an imported run has no reservation, so any one of
/// the four can be the only record left. A reservation or binding that cannot
/// be read refuses the whole answer, whatever alias it may name.
pub(crate) fn alias_runs(
    tx: &Transaction<'_>,
    caller: &Caller,
    alias: &str,
) -> Result<Vec<AliasRun>> {
    let mut found = BTreeSet::new();
    let mut open = BTreeSet::new();
    for (reservation, state) in rows(tx, caller)? {
        if state != "closed" {
            open.insert(reservation.lease.run.clone());
        }
        if reservation.alias == alias {
            found.insert(reservation.lease.run);
        }
    }
    let tasks = tx
        .prepare("SELECT task_id FROM restart_bindings WHERE project_id=?1")?
        .query_map([&caller.project], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for task in tasks {
        let Some(binding) = restart::read_binding(tx, caller, &task)? else {
            continue;
        };
        if matches!(
            &binding.evidence,
            ExecutionIdentity::Peer { alias: named, .. }
                | ExecutionIdentity::PeerV2 { alias: named, .. } if named == alias
        ) {
            found.insert(binding.lease.run);
        }
    }
    // A remote agent is `<id>@<alias>`. A run whose agent ID is stored only as
    // a hash could name any alias, so it counts against every one.
    let mut query = tx.prepare(
        "SELECT id FROM runs
             WHERE project_id=?1 AND (agent_id_form=1 OR substr(agent_id,-length(?2))=?2)
         UNION
         SELECT run_id FROM leases
             WHERE project_id=?1 AND substr(agent_id,-length(?2))=?2",
    )?;
    let named = query.query_map([&caller.project, &format!("@{alias}")], |row| row.get(0))?;
    for run in named {
        found.insert(run?);
    }
    // A status that is not known to be final counts as open.
    let mut query = tx.prepare(
        "SELECT run_id FROM leases WHERE project_id=?1
         UNION
         SELECT id FROM runs WHERE project_id=?1 AND status NOT IN (?2,?3,?4,?5)",
    )?;
    let unfinished = query.query_map(
        params![
            caller.project,
            RunStatus::Succeeded.to_string(),
            RunStatus::Failed.to_string(),
            RunStatus::TimedOut.to_string(),
            RunStatus::Cancelled.to_string(),
        ],
        |row| row.get(0),
    )?;
    for run in unfinished {
        open.insert(run?);
    }
    Ok(found
        .into_iter()
        .map(|run| AliasRun {
            open: open.contains(&run),
            run,
        })
        .collect())
}

pub(crate) fn stored(
    tx: &Transaction<'_>,
    caller: &Caller,
    expected: &PeerReservation,
) -> Result<String> {
    rows(tx, caller)?
        .into_iter()
        .find(|(r, _)| r == expected)
        .map(|(_, s)| s)
        .ok_or_else(|| StoreError::StaleEpoch.into())
}

pub(crate) fn exact(
    tx: &Transaction<'_>,
    caller: &Caller,
    current: &Session,
    r: &PeerReservation,
) -> Result<()> {
    restart::active(tx, current)?;
    restart::exact_lease(tx, caller, &r.lease)?;
    if !r.valid() || (r.session != current.sequence && Some(r.session) != current.previous) {
        return Err(StoreError::StaleEpoch.into());
    }
    Ok(())
}

pub(crate) fn reserve(
    tx: &Transaction<'_>,
    caller: &Caller,
    current: &Session,
    r: &PeerReservation,
) -> Result<ReservationOutcome> {
    exact(tx, caller, current, r)?;
    if r.session != current.sequence {
        return Err(StoreError::StaleEpoch.into());
    }
    for (old, _) in rows(tx, caller)? {
        if old == *r {
            return Ok(ReservationOutcome::Existing);
        }
        if old.lease.run == r.lease.run
            || (old.lease.task == r.lease.task
                && old.lease.lineage == r.lease.lineage
                && old.lease.epoch == r.lease.epoch)
            || (old.alias == r.alias && old.execution_key == r.execution_key)
        {
            return Err(StoreError::StaleEpoch.into());
        }
    }
    // Complete preexisting peer bindings also own their discovery key. Local
    // bindings for the same attempt cannot be repurposed as remote uncertainty.
    for task in binding_tasks(tx, caller)? {
        let b = restart::read_binding(tx, caller, &task)?.ok_or(StoreError::StaleEpoch)?;
        if same_attempt(&b.lease, &r.lease)
            || key(&b.evidence).is_some_and(|(a, k)| a == r.alias && k == r.execution_key)
        {
            return Err(StoreError::StaleEpoch.into());
        }
    }
    tx.execute("INSERT INTO peer_reservations(project_id,task_id,agent_id,run_id,lineage,epoch,expires_at,session,controller_id,alias,execution_key,state) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,'uncertain')", params![caller.project,r.lease.task,r.lease.agent,r.lease.run,r.lease.lineage,i64::try_from(r.lease.epoch).map_err(|_| StoreError::StaleEpoch)?,r.lease.expires_at,r.session,r.controller_id,r.alias,r.execution_key])?;
    Ok(ReservationOutcome::Created)
}

pub(crate) fn same_attempt(a: &Lease, b: &Lease) -> bool {
    a.task == b.task
        && a.agent == b.agent
        && a.run == b.run
        && a.lineage == b.lineage
        && a.epoch == b.epoch
}
fn key(e: &ExecutionIdentity) -> Option<(&str, &str)> {
    match e {
        ExecutionIdentity::Peer {
            alias,
            execution_key,
            ..
        }
        | ExecutionIdentity::PeerV2 {
            alias,
            execution_key,
            ..
        } => Some((alias, execution_key)),
        _ => None,
    }
}
fn binding_tasks(tx: &Transaction<'_>, caller: &Caller) -> Result<Vec<String>> {
    Ok(tx
        .prepare("SELECT task_id FROM restart_bindings WHERE project_id=?1 ORDER BY task_id")?
        .query_map([&caller.project], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

pub(crate) fn correlated(r: &PeerReservation, evidence: &ExecutionIdentity) -> bool {
    matches!(evidence, ExecutionIdentity::PeerV2 { controller_id, alias, execution_key, .. } if controller_id == &r.controller_id && alias == &r.alias && execution_key == &r.execution_key)
        && evidence.valid_peer_v2()
}

pub(crate) fn retire(
    tx: &Transaction<'_>,
    caller: &Caller,
    r: &PeerReservation,
    state: &str,
) -> Result<()> {
    let changed = tx.execute("UPDATE peer_reservations SET state=?6 WHERE project_id=?1 AND task_id=?2 AND lineage=?3 AND epoch=?4 AND run_id=?5 AND state!='closed'", params![caller.project,r.lease.task,r.lease.lineage,i64::try_from(r.lease.epoch).map_err(|_| StoreError::StaleEpoch)?,r.lease.run,state])?;
    if changed != 1 {
        return Err(StoreError::StaleEpoch.into());
    }
    Ok(())
}

/// A complete set from one snapshot. Missing or contradictory coverage fails
/// the whole read, including uncertainty whose lease was improperly released.
pub(crate) fn discovery(tx: &Transaction<'_>, caller: &Caller) -> Result<Vec<PeerDiscovery>> {
    if !matches!(caller.principal, Principal::Owner { .. }) {
        return Err(StoreError::StaleEpoch.into());
    }
    let reservations = rows(tx, caller)?;
    let leases = list_leases(tx, caller)?;
    let mut covered = BTreeSet::new();
    let mut keys = BTreeMap::new();
    let mut result = Vec::new();
    for (r, state) in &reservations {
        // Match the immutable attempt key before treating a retained row as
        // historical. Expiry may differ after renewal; agent and run may not.
        if let Some(live) = leases.iter().find(|l| {
            l.task == r.lease.task && l.lineage == r.lease.lineage && l.epoch == r.lease.epoch
        }) && !same_attempt(live, &r.lease)
        {
            return Err(LeaseError::Corrupt(
                "peer reservation and live attempt differ".into(),
            ));
        }
        keys.insert((r.alias.clone(), r.execution_key.clone()), r.lease.clone());
        if state == "uncertain" {
            if !leases.contains(&r.lease) {
                return Err(StoreError::StaleEpoch.into());
            }
            covered.insert(r.lease.task.clone());
            result.push(PeerDiscovery::Uncertain(r.clone()));
        }
    }
    for task in binding_tasks(tx, caller)? {
        let b = restart::read_binding(tx, caller, &task)?.ok_or(StoreError::StaleEpoch)?;
        // Retained old bindings do not describe a replacement lease.
        let Some(live) = leases.iter().find(|l| same_attempt(l, &b.lease)) else {
            continue;
        };
        if live != &b.lease || !covered.insert(task) {
            return Err(LeaseError::Corrupt(
                "conflicting active restart binding".into(),
            ));
        }
        if let Some((r, state)) = reservations
            .iter()
            .find(|(r, _)| same_attempt(&r.lease, &b.lease))
            && (state != "bound" || !correlated(r, &b.evidence))
        {
            return Err(LeaseError::Corrupt(
                "peer reservation and binding differ".into(),
            ));
        }
        if let Some((alias, execution_key)) = key(&b.evidence) {
            if let Some(original) = keys.insert(
                (alias.to_owned(), execution_key.to_owned()),
                b.lease.clone(),
            ) && !same_attempt(&original, &b.lease)
            {
                return Err(LeaseError::Corrupt("ambiguous peer discovery key".into()));
            }
            result.push(PeerDiscovery::Bound(b));
        }
    }
    for (r, state) in &reservations {
        if state == "bound"
            && leases.iter().any(|l| same_attempt(l, &r.lease))
            && !covered.contains(&r.lease.task)
        {
            return Err(LeaseError::Corrupt(
                "bound reservation missing complete binding".into(),
            ));
        }
    }
    if leases.iter().any(|l| !covered.contains(&l.task)) {
        // Older/preparing leases can legitimately lack peer discovery data.
        // Refuse dialing without poisoning unrelated local storage operations.
        return Err(StoreError::StaleEpoch.into());
    }
    result.sort_by(|a, b| {
        fn task(x: &PeerDiscovery) -> &str {
            match x {
                PeerDiscovery::Bound(b) => &b.lease.task,
                PeerDiscovery::Uncertain(r) => &r.lease.task,
            }
        }
        task(a).cmp(task(b))
    });
    Ok(result)
}

/// Owner-scoped immutable association lookup, including terminal tombstones.
/// Never substitutes for complete pre-dial discovery or current custody proof.
pub(crate) fn lookup(
    tx: &Transaction<'_>,
    caller: &Caller,
    alias: &str,
    execution_key: &str,
) -> Result<Option<orch_core::store::leases::restart::PeerReservationRecord>> {
    use orch_core::store::leases::restart::PeerReservationRecord;
    if !matches!(caller.principal, Principal::Owner { .. })
        || alias.len() > 1024
        || !alias
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        || !alias
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        || execution_key.is_empty()
        || execution_key.len() > 256
        || execution_key.chars().any(char::is_control)
    {
        return Err(StoreError::StaleEpoch.into());
    }
    let record = tx
        .query_row(
            &format!(
                "SELECT {FIELDS} FROM peer_reservations \
                 WHERE project_id=?1 AND alias=?2 AND execution_key=?3"
            ),
            params![caller.project, alias, execution_key],
            reservation_row,
        )
        .optional()?;
    record
        .map(|(reservation, state)| {
            let state = validate_record(tx, &reservation, &state)?;
            Ok(PeerReservationRecord { reservation, state })
        })
        .transpose()
}

/// Where the live claim `live` was sent, for a state view whose caller has
/// already been checked on this transaction. Only the alias, the key and whether
/// the acknowledgement is bound leave this function.
///
/// The association is found by the claim, never by an alias or key derived from
/// its agent. A row of an earlier claim of the task names another epoch and run,
/// so neither read finds it; a row which contradicts this claim fails the read.
pub(crate) fn displayed(
    tx: &Transaction<'_>,
    caller: &Caller,
    live: &Lease,
) -> Result<Option<PeerRoute>> {
    use orch_core::store::leases::restart::PeerReservationState as State;

    // Two statements rather than one `OR`, so that each uses its index.
    let by_attempt = tx
        .query_row(
            "SELECT task_id,agent_id,run_id,lineage,epoch,expires_at,session,controller_id,alias,execution_key,state \
             FROM peer_reservations \
             WHERE project_id=?1 AND task_id=?2 AND lineage=?3 AND epoch=?4",
            params![
                caller.project,
                live.task,
                live.lineage,
                i64::try_from(live.epoch).map_err(|_| StoreError::StaleEpoch)?
            ],
            reservation_row,
        )
        .optional()?;
    let by_run = tx
        .query_row(
            "SELECT task_id,agent_id,run_id,lineage,epoch,expires_at,session,controller_id,alias,execution_key,state \
             FROM peer_reservations WHERE project_id=?1 AND run_id=?2",
            params![caller.project, live.run],
            reservation_row,
        )
        .optional()?;
    let mut found = None;
    for (reservation, state) in [by_attempt, by_run].into_iter().flatten() {
        let state = validate_record(tx, &reservation, &state)?;
        if !same_attempt(&reservation.lease, live) {
            return Err(LeaseError::Corrupt(
                "peer reservation and live claim differ".into(),
            ));
        }
        found = Some((reservation, state));
    }
    let binding = restart::read_binding(tx, caller, &live.task)?
        .filter(|binding| same_attempt(&binding.lease, live));
    let route = |alias: &str, execution_key: &str, acknowledged| PeerRoute {
        alias: alias.to_owned(),
        execution_key: execution_key.to_owned(),
        acknowledged,
    };
    // The pairs [`discovery`] accepts, for one claim.
    match (found, binding) {
        (Some((r, State::Uncertain)), None) => Ok(Some(route(&r.alias, &r.execution_key, false))),
        (Some((r, State::Bound)), Some(binding)) if correlated(&r, &binding.evidence) => {
            Ok(Some(route(&r.alias, &r.execution_key, true)))
        }
        (Some(_), _) => Err(LeaseError::Corrupt(
            "peer reservation and binding differ".into(),
        )),
        // A binding without a reservation is older than the reservation table.
        (None, binding) => Ok(binding.and_then(|binding| {
            key(&binding.evidence).map(|(alias, execution_key)| route(alias, execution_key, true))
        })),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sqlite::leases::tests::{grant, new, owner};
    use rusqlite::Connection;

    fn database() -> Connection {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(include_str!("../schema.sql")).unwrap();
        db.execute_batch(include_str!("../migrations/008_restart_sessions.sql"))
            .unwrap();
        db.execute_batch(include_str!("../migrations/009_peer_reservations.sql"))
            .unwrap();
        db
    }

    fn local() -> ExecutionIdentity {
        ExecutionIdentity::Local {
            boot_id: "synthetic-boot".into(),
            pid: 42,
            start_ticks: 100,
        }
    }

    fn reservation(
        tx: &Transaction<'_>,
        who: &Caller,
        session: &Session,
        task: &str,
    ) -> PeerReservation {
        let lease = grant(tx, who, new(task, task, task), 0);
        let r = PeerReservation {
            lease,
            session: session.sequence,
            controller_id: "controller".into(),
            alias: "peer".into(),
            execution_key: task.into(),
        };
        assert_eq!(
            reserve(tx, who, session, &r).unwrap(),
            ReservationOutcome::Created
        );
        r
    }

    #[test]
    fn closed_lookup_validates_only_the_selected_project_key() {
        use orch_core::store::leases::restart::PeerReservationState;

        let mut db = database();
        let tx = db.transaction().unwrap();
        let who = owner("p");
        let session = restart::begin_session(&tx, None).unwrap();
        let closed = reservation(&tx, &who, &session, "closed");
        retire(&tx, &who, &closed, "closed").unwrap();
        reservation(&tx, &who, &session, "unrelated");
        tx.execute(
            "UPDATE peer_reservations SET lineage='wrong' WHERE task_id='unrelated'",
            [],
        )
        .unwrap();

        let before = tx.total_changes();
        assert!(matches!(discovery(&tx, &who), Err(LeaseError::Corrupt(_))));
        let record = lookup(&tx, &who, "peer", "closed").unwrap().unwrap();
        assert_eq!(record.reservation, closed);
        assert_eq!(record.state, PeerReservationState::Closed);
        assert!(
            lookup(&tx, &owner("other"), "peer", "closed")
                .unwrap()
                .is_none()
        );
        assert!(lookup(&tx, &who, "peer", "missing").unwrap().is_none());
        assert!(matches!(
            lookup(&tx, &who, "peer", "unrelated"),
            Err(LeaseError::Corrupt(_))
        ));
        assert_eq!(tx.total_changes(), before);
    }

    #[test]
    fn reservation_discovery_rejects_bound_with_local_evidence_without_writes() {
        let mut db = database();
        let tx = db.transaction().unwrap();
        let who = owner("p");
        let session = restart::begin_session(&tx, None).unwrap();
        let r = reservation(&tx, &who, &session, "bound");
        // Construct a contradictory stored snapshot at the transaction seam.
        // Ordinary promotion cannot install Local evidence for a reservation.
        restart::reserve_binding(&tx, &who, &session, &r.lease, &local()).unwrap();
        retire(&tx, &who, &r, "bound").unwrap();
        let before = tx.total_changes();
        assert!(matches!(discovery(&tx, &who), Err(LeaseError::Corrupt(_))));
        assert_eq!(tx.total_changes(), before);
        assert_eq!(stored(&tx, &who, &r).unwrap(), "bound");
        assert_eq!(
            restart::read_binding(&tx, &who, "bound")
                .unwrap()
                .unwrap()
                .evidence,
            local()
        );
    }

    #[test]
    fn reservation_discovery_preserves_mixed_local_bound_and_uncertain() {
        let mut db = database();
        let tx = db.transaction().unwrap();
        let who = owner("p");
        let session = restart::begin_session(&tx, None).unwrap();
        let lease = grant(&tx, &who, new("local", "local", "local"), 0);
        restart::reserve_binding(&tx, &who, &session, &lease, &local()).unwrap();
        assert!(discovery(&tx, &who).unwrap().is_empty());
        let r = reservation(&tx, &who, &session, "bound");
        let evidence = ExecutionIdentity::PeerV2 {
            controller_id: r.controller_id.clone(),
            alias: r.alias.clone(),
            execution_key: r.execution_key.clone(),
            worker_task_id: "mirror".into(),
            session: "worker:0123456789abcdef0123456789abcdef".into(),
        };
        restart::reserve_binding(&tx, &who, &session, &r.lease, &evidence).unwrap();
        retire(&tx, &who, &r, "bound").unwrap();
        let binding = restart::read_binding(&tx, &who, "bound").unwrap().unwrap();
        let uncertain = reservation(&tx, &who, &session, "uncertain");
        let before = tx.total_changes();
        assert_eq!(
            discovery(&tx, &who).unwrap(),
            vec![
                PeerDiscovery::Bound(binding),
                PeerDiscovery::Uncertain(uncertain)
            ]
        );
        assert_eq!(tx.total_changes(), before);
    }

    #[test]
    fn reservation_discovery_preserves_historical_epochs() {
        let mut db = database();
        let tx = db.transaction().unwrap();
        let who = owner("p");
        let session = restart::begin_session(&tx, None).unwrap();
        let old = reservation(&tx, &who, &session, "task");
        // Retain a bound association after its lease has been replaced.
        retire(&tx, &who, &old, "bound").unwrap();
        super::super::release_lease(
            &tx,
            &who,
            &old.lease.task,
            &old.lease.lineage,
            old.lease.epoch,
        )
        .unwrap();
        let next = grant(&tx, &who, new("task", "new-agent", "new-run"), 1);
        assert_ne!(next.epoch, old.lease.epoch);
        restart::reserve_binding(&tx, &who, &session, &next, &local()).unwrap();
        let before = tx.total_changes();
        assert!(discovery(&tx, &who).unwrap().is_empty());
        assert_eq!(tx.total_changes(), before);
        assert_eq!(stored(&tx, &who, &old).unwrap(), "bound");
    }
}
