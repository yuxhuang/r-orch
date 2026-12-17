//! The scheduler port: a read-only decision over a snapshot.
//!
//! A [`Scheduler`] receives a [`SchedulerView`], plain data that holds no store
//! handle, and returns a [`Decision`]: the task-to-agent pairs it would start and
//! the tasks it holds back for a reason the engine reports. It never writes, and
//! it never starts anything. The engine's claim transaction is what stops a
//! double dispatch, so a pair that loses its claim costs one wasted attempt and
//! starts no run (spec R55, ADR 0017 decision 14).
//!
//! The view carries the order that 1.0 kept in `_index.json` as an explicit
//! `ordinal` on every task and agent. A tie between equal scores goes to the
//! lower ordinal, so the rotation of tied agents (every agent save moved the
//! agent to the end of the index) is a property of the data the adapter
//! supplies and not of the order of a slice.

use std::collections::BTreeSet;

use orch_domain::{Agent, RunStatus, Task};

use crate::store::{Entity, Record, leases::Lease, retries::Retry};

/// A task as the scheduler sees it, with its place in the store's order.
#[derive(Debug, Clone, PartialEq)]
pub struct SchedTask {
    /// Position in the store's order; lower comes first. Equal candidates keep
    /// this order. An adapter gives every task its own ordinal; a repeat is
    /// broken by task id and never by the order of the view.
    pub ordinal: u64,
    pub task: Task,
}

impl SchedTask {
    /// The task a stored record holds, ordered by the record's `position`. A
    /// record of another kind is not a task and gives `None`.
    pub fn from_record(record: Record) -> Option<Self> {
        match record.entity {
            Entity::Task(task) => Some(Self {
                ordinal: record.position,
                task: *task,
            }),
            _ => None,
        }
    }
}

/// An agent as the scheduler sees it, with its place in the store's order.
#[derive(Debug, Clone, PartialEq)]
pub struct SchedAgent {
    /// Position in the store's order; lower comes first. Agents with equal
    /// scores are chosen in this order, and 1.0 moved an agent to the end on
    /// every save, which is what rotated them. An adapter gives every agent its
    /// own ordinal; a repeat is broken by agent id.
    pub ordinal: u64,
    pub agent: Agent,
}

impl SchedAgent {
    /// The agent a stored record holds, ordered by the record's `position`. A
    /// record of another kind is not an agent and gives `None`.
    pub fn from_record(record: Record) -> Option<Self> {
        match record.entity {
            Entity::Agent(agent) => Some(Self {
                ordinal: record.position,
                agent: *agent,
            }),
            _ => None,
        }
    }
}

/// How far a task has got once something holds it. Every phase keeps the task
/// from starting again; the phase says what else the lease holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeasePhase {
    /// Claimed, with no run or preparation recorded (a claim that a crash left).
    /// It holds the task and its scope, and neither an agent nor a local slot.
    Claimed,
    /// An agent is reserved and its workspace and prompt are being prepared.
    /// It holds the task, its scope, the agent and, unless remote, a local slot.
    Preparing,
    /// A run is in progress. It holds what `Preparing` held.
    Running,
    /// The run has ended and its output is still being collected. 1.0 offered
    /// the agent again at this point, so it holds the task alone: no scope, no
    /// agent, no local slot.
    Draining,
}

/// A task held by the engine, and the agent reserved for it, if any.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseView {
    pub task_id: String,
    /// The agent the lease reserves. Only a `Preparing` or `Running` lease
    /// reserves one; the scheduler ignores the field in the other phases.
    pub agent_id: Option<String>,
    pub phase: LeasePhase,
    /// The agent is a remote peer's; it holds no local slot.
    pub remote: bool,
}

impl LeaseView {
    /// The view of a stored lease. `run` is the status of the run the lease
    /// names, or `None` when no such run is recorded, and `remote` says whether
    /// the leased agent is a peer's. The lease says what holds the task; the
    /// run says how far it has got: a preparing run is `Preparing`, a running
    /// one `Running`, one that has ended while the lease is still held (its
    /// output is being collected) `Draining`, and a lease with no run `Claimed`.
    pub fn from_lease(lease: &Lease, run: Option<RunStatus>, remote: bool) -> Self {
        let phase = match run {
            None => LeasePhase::Claimed,
            Some(RunStatus::Preparing) => LeasePhase::Preparing,
            Some(RunStatus::Running) => LeasePhase::Running,
            Some(
                RunStatus::Succeeded
                | RunStatus::Failed
                | RunStatus::TimedOut
                | RunStatus::Cancelled,
            ) => LeasePhase::Draining,
        };
        Self {
            task_id: lease.task.clone(),
            agent_id: Some(lease.agent.clone()),
            phase,
            remote,
        }
    }
}

/// A retry that is queued and not yet due.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryWait {
    pub task_id: String,
    /// When the retry comes due. An entry whose time cannot be read is left out
    /// by the adapter: 1.0 never held a task back for one.
    pub due_at_ms: i64,
}

impl From<&Retry> for RetryWait {
    /// The stored row says when the retry comes due, and nothing else of it
    /// reaches the scheduler: the budget is the task's own count.
    fn from(retry: &Retry) -> Self {
        Self {
            task_id: retry.task.clone(),
            due_at_ms: retry.due_at,
        }
    }
}

/// What the caller asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    /// A tick: every dispatchable task, in dispatch order.
    Tick,
    /// One task, as `orch run <id>` asks for it. `override_retry_wait` starts a
    /// `retrying` task before its back-off is due.
    Launch {
        task_id: String,
        override_retry_wait: bool,
    },
}

/// Everything the 1.0 selection rules read, as plain data.
#[derive(Debug, Clone, PartialEq)]
pub struct SchedulerView {
    pub request: Request,
    pub now_ms: i64,
    /// Every task of the project, whatever its status: dependencies and scope
    /// overlap are judged against all of them. A view of open tasks only would
    /// resolve a `failed` or `cancelled` dependency, which 1.0 holds forever.
    pub tasks: Vec<SchedTask>,
    /// The agent directory, local and remote.
    pub agents: Vec<SchedAgent>,
    pub leases: Vec<LeaseView>,
    pub retries: Vec<RetryWait>,
    /// Goals whose tasks must wait.
    pub paused_goals: BTreeSet<String>,
    /// The controller session that remote mirrors belong to, when one is
    /// attached.
    pub controller: Option<String>,
    /// `scheduling.max_concurrent_agents`: local runs and local preparations
    /// together. A remote agent is exempt.
    pub max_local_runs: usize,
}

/// A pair the scheduler would start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assignment {
    pub task_id: String,
    pub agent_id: String,
}

/// Why a task was held back for a reason the engine reports or acts on. A task
/// held for any other reason (not dispatchable, awaiting approval, blocked, no
/// agent free) simply waits and appears nowhere.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HoldReason {
    /// Its scope overlaps a task that holds a lease. `blocker` is the lowest
    /// id among them. 1.0 reports this once and repeats it after five minutes;
    /// that policy, and its remembered blocker, stay with the engine.
    ScopeOverlap { blocker: String },
    /// A `retrying` task with no attempt left: its last failure is counted and
    /// recording it, which writes, is the engine's job.
    FinalFailureUnrecorded,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Held {
    pub task_id: String,
    pub reason: HoldReason,
}

/// What a scheduler decided. Pairs come in dispatch order; each already counts
/// the agent and the slot taken by the pairs before it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Decision {
    pub assignments: Vec<Assignment>,
    pub held: Vec<Held>,
}

/// Decides which task goes to which agent. It has no access to a store, a
/// clock or a process: everything it may read is in the view.
pub trait Scheduler: Send + Sync {
    fn decide(&self, view: &SchedulerView) -> Decision;
}
