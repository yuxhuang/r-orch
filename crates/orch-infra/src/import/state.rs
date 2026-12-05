//! Deterministic database-only recovery of an admitted legacy snapshot.
use orch_core::store::{Entity, EntityKind, retries::Retry};
use orch_domain::{AgentStatus, RunStatus, TaskStatus};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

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
    pub tasks: BTreeMap<String, TaskStatus>,
    pub runs: BTreeMap<String, ([u8; 32], [u8; 32], RunStatus)>,
    pub agents: BTreeMap<String, (Option<[u8; 32]>, bool)>,
}

#[derive(Clone, Debug)]
pub struct StateChange {
    pub kind: EntityKind,
    pub id: String,
    pub group: usize,
    pub(crate) orphan_run: bool,
    pub(crate) preserve: bool,
}

#[derive(Clone, Debug)]
pub struct StatePlan {
    pub source: StateSource,
    pub changes: Vec<StateChange>,
    pub groups: usize,
    pub retries: Vec<Retry>,
    pub totals: [(String, u64); 9],
    pub onboarding: bool,
    pub onboarding_position: u64,
}
impl StatePlan {
    pub fn group_for(&self, entity: &Entity) -> Option<usize> {
        self.changes
            .iter()
            .find(|change| change.kind == entity.kind() && change.id == entity.id())
            .map(|change| change.group)
    }
    pub fn target(&self, original: &Entity) -> Entity {
        let Some(change) = self
            .changes
            .iter()
            .find(|change| change.kind == original.kind() && change.id == original.id())
        else {
            return original.clone();
        };
        if change.preserve {
            return original.clone();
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
        entity
    }
}

pub(super) fn identity(text: &str) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    Sha256::digest(text.as_bytes()).into()
}
