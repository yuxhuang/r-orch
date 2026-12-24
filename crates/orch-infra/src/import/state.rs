//! Deterministic database-only recovery of an admitted legacy snapshot.
use super::memory::Catalogue;
use orch_core::store::{Entity, EntityKind, retries::Retry};
use orch_domain::{AgentStatus, RunStatus, TaskStatus};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StateSource {
    pub(crate) root: (u64, u64),
    pub(crate) directory: (u64, u64),
    pub(crate) file: Option<(u64, u64)>,
    pub(crate) bytes: u64,
    pub(crate) sha256: String,
}

/// Only IDs/statuses are retained from entity preflight, never Run bodies.
#[derive(Default)]
pub(super) struct Identities {
    pub(crate) tasks: Catalogue<String, TaskStatus>,
    pub(crate) runs: Catalogue<String, ([u8; 32], [u8; 32], RunStatus)>,
    pub(crate) agents: Catalogue<String, (Option<[u8; 32]>, bool)>,
}

#[derive(Clone, Debug)]
pub struct StateChange {
    pub(crate) kind: EntityKind,
    pub(crate) id: String,
    pub(crate) group: usize,
    pub(crate) orphan_run: bool,
    pub(crate) preserve: bool,
    /// This invocation's `--assume-stopped` names the run (R119). It belongs to the
    /// invocation and not to the plan, so the plan digest leaves it out: a resume
    /// need not repeat a name that only confirmed a dead pid.
    pub(crate) stated: bool,
}

/// Recovery decisions shared by a prepared import's state-plan handles.
///
/// Handles returned by `PreparedImport::state_plan` retain the complete plan's
/// selected-ledger admission even after the prepared import is dropped. Ordinary
/// release succeeds only once every external handle has been dropped; dropping a
/// handle alone does not request release from a still-live prepared import.
#[derive(Clone, Debug)]
pub struct StatePlan {
    pub(crate) fingerprint: Option<String>,
    pub(crate) source: StateSource,
    pub(crate) changes: Vec<StateChange>,
    pub(crate) groups: usize,
    pub(crate) retries: Vec<Retry>,
    pub(crate) totals: [(String, u64); 9],
    pub(crate) onboarding: bool,
    pub(crate) onboarding_position: u64,
    // Drop the plan allocations before the shared admission for them.
    pub(crate) index: Option<std::sync::Arc<StateIndex>>,
}
#[derive(Debug)]
pub(crate) struct StateIndex {
    rows: super::memory::AdmittedCatalogue<(EntityKind, String), usize>,
    groups: Vec<usize>,
    _reservation: super::memory::Reservation,
}
impl StatePlan {
    pub fn groups(&self) -> usize {
        self.groups
    }
    pub fn retries(&self) -> usize {
        self.retries.len()
    }
    pub(crate) fn digest(&self) -> Result<String, serde_json::Error> {
        if let Some(digest) = &self.fingerprint {
            return Ok(digest.clone());
        }
        super::work::add(
            super::work::Counter::StatePlanRowsEncoded,
            self.changes.len() as u64,
        );
        use sha2::{Digest, Sha256};
        // Streaming serialization preserves the existing persisted digest bytes
        // without retaining a serialized plan or a second list of its changes.
        struct HashWriter(Sha256);
        impl std::io::Write for HashWriter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.update(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        struct Changes<'a>(&'a [StateChange]);
        impl Serialize for Changes<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeSeq;
                let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
                for c in self.0 {
                    seq.serialize_element(&(c.kind, &c.id, c.group, c.orphan_run, c.preserve))?;
                }
                seq.end()
            }
        }
        struct Retries<'a>(&'a [Retry]);
        impl Serialize for Retries<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeSeq;
                let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
                for r in self.0 {
                    seq.serialize_element(&(&r.task, r.attempt, r.due_at, &r.error))?;
                }
                seq.end()
            }
        }
        let mut hash = HashWriter(Sha256::new());
        serde_json::to_writer(
            &mut hash,
            &(
                1,
                &self.source,
                Changes(&self.changes),
                self.groups,
                Retries(&self.retries),
                &self.totals,
                self.onboarding,
                self.onboarding_position,
            ),
        )?;
        Ok(format!("{:x}", hash.0.finalize()))
    }
    pub(crate) fn index_selected(
        &mut self,
        budget: &super::memory::Budget,
        plan_hold: Option<super::memory::Reservation>,
    ) -> Result<(), super::memory::CatalogueError> {
        use super::memory::{AdmittedCatalogue, Mechanism};
        // Orphan preparing Runs create recovery groups even without state.json.
        // Pin every prepared plan, including the empty one, before any step.
        let bytes = self
            .groups
            .checked_add(1)
            .and_then(|n| n.checked_mul(std::mem::size_of::<usize>()))
            .and_then(|n| {
                n.checked_add(
                    std::mem::size_of::<StateIndex>() + 2 * std::mem::size_of::<usize>() + 256,
                )
            })
            .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
        let mut held = budget.reserve(Mechanism::Orch, bytes as u64)?;
        // The existing shared index owns the plan charge too, so teardown cannot
        // release it while a state-plan handle still retains the allocation.
        if let Some(plan_hold) = plan_hold {
            held.absorb(plan_hold)
                .map_err(|_| super::memory::CatalogueError::InvalidKey)?;
        }
        self.fingerprint = Some(
            self.digest()
                .map_err(|_| super::memory::CatalogueError::InvalidKey)?,
        );
        let rows = AdmittedCatalogue::build_projected(
            budget,
            self.changes
                .iter()
                .enumerate()
                .map(|(i, c)| ((c.kind, c.id.as_str()), i)),
        )?;
        let mut groups = Vec::with_capacity(self.groups + 1);
        let mut next = 0;
        for group in 0..self.groups {
            groups.push(next);
            while self.changes.get(next).is_some_and(|c| c.group == group) {
                next += 1;
            }
        }
        groups.push(next);
        self.index = Some(std::sync::Arc::new(StateIndex {
            rows,
            groups,
            _reservation: held,
        }));
        Ok(())
    }
    pub fn change_for(&self, entity: &Entity) -> Option<&StateChange> {
        self.change_for_id(entity.kind(), entity.id())
    }
    pub(crate) fn change_for_id(&self, kind: EntityKind, id: &str) -> Option<&StateChange> {
        if let Some(index) = &self.index {
            super::work::add(
                super::work::Counter::StateIndexKeyBytes,
                (id.len() + 2) as u64,
            );
            index.rows.get_key(&(kind, id)).map(|i| &self.changes[*i])
        } else {
            self.changes.iter().find(|c| {
                super::work::add(super::work::Counter::StateLookupRowsVisited, 1);
                c.kind == kind && c.id == id
            })
        }
    }
    pub fn group_changes(&self, group: usize) -> &[StateChange] {
        if group >= self.groups {
            return &[];
        }
        if let Some(index) = &self.index {
            &self.changes[index.groups[group]..index.groups[group + 1]]
        } else {
            let start = self.changes.partition_point(|c| c.group < group);
            let end = self.changes.partition_point(|c| c.group <= group);
            &self.changes[start..end]
        }
    }
    pub fn group_for(&self, entity: &Entity) -> Option<usize> {
        self.change_for(entity).map(|change| change.group)
    }
    #[cfg(test)]
    pub(crate) fn target_projection_count(next: Option<u64>) -> Option<u64> {
        TARGET_PROJECTIONS.replace(next)
    }

    pub fn target(&self, original: &Entity) -> Entity {
        #[cfg(test)]
        TARGET_PROJECTIONS.set(TARGET_PROJECTIONS.get().map(|count| count + 1));
        self.target_or_original(original).into_owned()
    }
    // Preserved values stay in the selected source row. Changed targets retain
    // the same owned allocation and mutation as the public owned projection.
    pub(crate) fn target_or_original<'a>(
        &self,
        original: &'a Entity,
    ) -> std::borrow::Cow<'a, Entity> {
        let Some(change) = self.change_for(original) else {
            return std::borrow::Cow::Borrowed(original);
        };
        if change.preserve {
            return std::borrow::Cow::Borrowed(original);
        }
        let mut entity = original.clone();
        match &mut entity {
            Entity::Task(task) => task.status = TaskStatus::Cancelled,
            Entity::Run(run) => {
                run.status = RunStatus::Cancelled;
                run.error = Some(
                    if change.orphan_run {
                        "Orphaned preparing run (orchestrator restarted)"
                    } else {
                        "Orchestrator restarted"
                    }
                    .into(),
                );
            }
            Entity::Agent(agent) => {
                agent.status = AgentStatus::Idle;
                agent.current_task = None;
            }
            _ => unreachable!("state changes name only Task, Run or Agent"),
        }
        std::borrow::Cow::Owned(entity)
    }
}

pub(super) fn identity(text: &str) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    Sha256::digest(text.as_bytes()).into()
}

#[cfg(test)]
thread_local! {
    static TARGET_PROJECTIONS: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}
