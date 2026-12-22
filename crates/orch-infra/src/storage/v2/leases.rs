//! Lease state of the file reference, written from the port's rules
//! (`orch_core::store::leases`) and not from the test double. A task holds at
//! most one lease and an agent at most one; a refused claim consumes no epoch;
//! the epoch counter outlives the lease; one fence serves every lease-bound call.

use std::collections::BTreeMap;
use std::ops::Bound;

use orch_core::store::leases::{ClaimOutcome, LEASE_MS, Lease, MAX_LEASE_PAGE, NewLease};
use orch_core::store::{Caller, Principal, StoreError};
use serde::{Deserialize, Serialize};

type Result<T> = std::result::Result<T, StoreError>;

/// What a lease-bound call names the lease by.
#[derive(Clone, Copy)]
pub(super) enum By<'a> {
    Task(&'a str),
    Run(&'a str),
}

#[derive(Clone, Serialize, Deserialize)]
struct LeaseRow {
    agent: String,
    run: String,
    lineage: String,
    epoch: u64,
    expires_at: i64,
}

/// Leases of one project, and the epoch counters that outlive them.
#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Leases {
    /// By task id.
    leases: BTreeMap<String, LeaseRow>,
    /// Highest epoch ever issued per task. Never lowered, never removed.
    epochs: BTreeMap<String, u64>,
}

fn lease(task: &str, row: &LeaseRow) -> Lease {
    Lease {
        task: task.to_owned(),
        agent: row.agent.clone(),
        run: row.run.clone(),
        lineage: row.lineage.clone(),
        epoch: row.epoch,
        expires_at: row.expires_at,
    }
}

fn expiry(now_ms: i64) -> Result<i64> {
    now_ms
        .checked_add(LEASE_MS)
        .ok_or(StoreError::CounterExhausted)
}

impl Leases {
    /// A stored lease must be below its task's counter and must not share an
    /// agent or run with another; anything else is a document nobody wrote.
    pub(super) fn validate(&self) -> std::result::Result<(), String> {
        let mut agents = std::collections::BTreeSet::new();
        let mut runs = std::collections::BTreeSet::new();
        for (task, row) in &self.leases {
            if row.epoch > self.epochs.get(task).copied().unwrap_or(0) {
                return Err(format!("the lease of {task} is past its epoch counter"));
            }
            if !agents.insert(&row.agent) || !runs.insert(&row.run) {
                return Err(format!("the lease of {task} shares an agent or a run"));
            }
        }
        Ok(())
    }

    pub(super) fn is_empty(&self) -> bool {
        self.leases.is_empty()
    }

    pub(super) fn claim(
        &mut self,
        lineage: &str,
        new: &NewLease,
        now_ms: i64,
    ) -> Result<ClaimOutcome> {
        new.validate_ids()?;
        let by_task = self.leases.get_key_value(&new.task);
        let by_agent = || self.leases.iter().find(|(_, l)| l.agent == new.agent);
        let by_run = || self.leases.iter().find(|(_, l)| l.run == new.run);
        if let Some((task, row)) = by_task.or_else(by_agent).or_else(by_run) {
            return Ok(ClaimOutcome::Held(lease(task, row)));
        }
        let expires_at = expiry(now_ms)?;
        let epoch = self
            .epochs
            .get(&new.task)
            .copied()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or(StoreError::CounterExhausted)?;
        self.epochs.insert(new.task.clone(), epoch);
        let row = LeaseRow {
            agent: new.agent.clone(),
            run: new.run.clone(),
            lineage: lineage.to_owned(),
            epoch,
            expires_at,
        };
        let granted = lease(&new.task, &row);
        self.leases.insert(new.task.clone(), row);
        Ok(ClaimOutcome::Granted(granted))
    }

    pub(super) fn renew(
        &mut self,
        caller: &Caller,
        current: &str,
        task: &str,
        (lineage, epoch): (&str, u64),
        now_ms: i64,
    ) -> Result<Lease> {
        self.check(caller, current, By::Task(task), lineage, epoch)?;
        let expires_at = expiry(now_ms)?;
        let row = self.leases.get_mut(task).ok_or(StoreError::StaleEpoch)?;
        row.expires_at = expires_at;
        Ok(lease(task, row))
    }

    pub(super) fn release(
        &mut self,
        caller: &Caller,
        current: &str,
        task: &str,
        (lineage, epoch): (&str, u64),
    ) -> Result<Lease> {
        self.check(caller, current, By::Task(task), lineage, epoch)?;
        let row = self.leases.remove(task).ok_or(StoreError::StaleEpoch)?;
        Ok(lease(task, &row))
    }

    /// The one fence every lease-bound call shares, event append included. A
    /// missing lease, another lineage or epoch, or a task principal that is not
    /// this lease's holder are all the same refusal: stale.
    pub(super) fn check(
        &self,
        caller: &Caller,
        current: &str,
        by: By<'_>,
        lineage: &str,
        epoch: u64,
    ) -> Result<()> {
        let (task, row) = match by {
            By::Task(task) => self.leases.get_key_value(task),
            By::Run(run) => self.leases.iter().find(|(_, l)| l.run == run),
        }
        .ok_or(StoreError::StaleEpoch)?;
        if lineage != current || row.lineage != lineage || row.epoch != epoch {
            return Err(StoreError::StaleEpoch);
        }
        if let Principal::Task {
            task: held,
            run,
            lineage,
            epoch,
            ..
        } = &caller.principal
            && (held != task || run != &row.run || lineage != &row.lineage || *epoch != row.epoch)
        {
            return Err(StoreError::StaleEpoch);
        }
        Ok(())
    }

    pub(super) fn by_task(&self, task: &str) -> Option<Lease> {
        self.leases.get_key_value(task).map(|(t, l)| lease(t, l))
    }

    pub(super) fn by_agent(&self, agent: &str) -> Option<Lease> {
        self.leases
            .iter()
            .find(|(_, l)| l.agent == agent)
            .map(|(t, l)| lease(t, l))
    }

    /// In task order.
    pub(super) fn all(&self) -> Vec<Lease> {
        self.leases.iter().map(|(t, l)| lease(t, l)).collect()
    }

    /// Up to `limit` leases strictly after the task id `after`, in task order.
    pub(super) fn page(&self, after: Option<&str>, limit: usize) -> Result<Vec<Lease>> {
        if !(1..=MAX_LEASE_PAGE).contains(&limit) {
            return Err(StoreError::Unrepresentable);
        }
        let start = after.map_or(Bound::Unbounded, Bound::Excluded);
        Ok(self
            .leases
            .range::<str, _>((start, Bound::Unbounded))
            .take(limit)
            .map(|(t, l)| lease(t, l))
            .collect())
    }

    /// A restore ends every lease and keeps every counter (R138).
    pub(super) fn end_all(&mut self) {
        self.leases.clear();
    }
}

/// Durable allocation state is independent of the live leases. The map key is
/// the complete logical task id, so literal and oversized ids never alias.
#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Allocations {
    watermarks: BTreeMap<String, Watermarks>,
    bindings: BTreeMap<String, Binding>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct Watermarks {
    run_no: u64,
    attempt_no: u64,
}

#[derive(Clone, Serialize, Deserialize)]
struct Binding {
    task: String,
    agent: String,
    run_no: u64,
    counted: bool,
    epoch: u64,
    #[serde(deserialize_with = "required_attempt_no")]
    attempt_no: Option<u64>,
}

impl Allocations {
    pub(super) fn finish_claim(&self, run: &str) -> Option<(String, String, u64)> {
        self.bindings
            .get(run)
            .map(|binding| (binding.task.clone(), binding.agent.clone(), binding.epoch))
    }

    pub(super) fn validate(
        &self,
        rows: &BTreeMap<(orch_core::store::EntityKind, String), orch_core::store::Record>,
        leases: &Leases,
    ) -> std::result::Result<(), String> {
        use orch_core::store::{Entity, EntityKind};
        let mut run_numbers = std::collections::BTreeSet::new();
        let mut attempts = std::collections::BTreeSet::new();
        let mut epochs = std::collections::BTreeSet::new();
        for marks in self.watermarks.values() {
            if marks.run_no > i64::MAX as u64 || marks.attempt_no > i64::MAX as u64 {
                return Err("allocation watermark is out of range".into());
            }
        }
        for (id, binding) in &self.bindings {
            let Some(record) = rows.get(&(EntityKind::Run, id.clone())) else {
                return Err("allocation binding has no Run".into());
            };
            let Entity::Run(run) = &record.entity else {
                return Err("allocation binding is not a Run".into());
            };
            let Some(marks) = self.watermarks.get(&binding.task) else {
                return Err("allocation watermark is missing".into());
            };
            if run.task_id != binding.task
                || run.agent_id != binding.agent
                || binding.run_no > marks.run_no
                || binding.counted != binding.attempt_no.is_some()
                || binding.attempt_no.is_some_and(|n| n > marks.attempt_no)
                || binding.epoch > leases.epochs.get(&binding.task).copied().unwrap_or(0)
                || !run_numbers.insert((&binding.task, binding.run_no))
                || !epochs.insert((&binding.task, binding.epoch))
                || binding
                    .attempt_no
                    .is_some_and(|n| !attempts.insert((&binding.task, n)))
            {
                return Err("allocation binding is inconsistent".into());
            }
        }
        Ok(())
    }

    pub(super) fn check_identity(&self, run: &orch_domain::Run) -> Result<()> {
        if let Some(binding) = self.bindings.get(&run.id)
            && (binding.task != run.task_id || binding.agent != run.agent_id)
        {
            return Err(StoreError::Unrepresentable);
        }
        Ok(())
    }

    pub(super) fn bind(&mut self, run: &orch_domain::Run, lease: &Lease) -> Result<()> {
        let marks = self
            .watermarks
            .get(&run.task_id)
            .cloned()
            .unwrap_or_default();
        let next = |last: u64| {
            last.checked_add(1)
                .filter(|n| *n <= i64::MAX as u64)
                .ok_or(StoreError::CounterExhausted)
        };
        let run_no = next(marks.run_no)?;
        let attempt_no = next(marks.attempt_no)?;
        self.watermarks
            .insert(run.task_id.clone(), Watermarks { run_no, attempt_no });
        self.bindings.insert(
            run.id.clone(),
            Binding {
                task: run.task_id.clone(),
                agent: run.agent_id.clone(),
                run_no,
                counted: true,
                epoch: lease.epoch,
                attempt_no: Some(attempt_no),
            },
        );
        Ok(())
    }

    pub(super) fn remove(&mut self, id: &str) {
        self.bindings.remove(id);
    }
}

// An uncounted imported binding must explicitly store null, rather than omit
// part of its tuple. Serde's normal Option handling would accept a missing key.
fn required_attempt_no<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<u64>, D::Error> {
    Option::<u64>::deserialize(deserializer)
}
