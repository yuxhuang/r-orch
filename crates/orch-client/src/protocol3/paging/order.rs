//! The 1.0 order of a completed walk (spec R49, AP4).
//!
//! A walk reads a list by the sort `id`. 1.0 ordered it by a key of each entity
//! and, among equal keys, by the order of saves, for which a row carries the
//! store's `position`. A row without one cannot be placed, so then the whole
//! walk keeps the order it was received in, and [`Restored::Received`] says so.
//! There is no partial sort, no second walk, no tie break by id and no error.
//! Teams and runs have no position: 1.0 orders them by their own members.
//!
//! Pages may come from different states. The result is the rows as each was
//! observed, sorted by the keys observed with them; it is not a claim that the
//! list was ever in that order at one instant.

use orch_domain::{Agent, Goal, Message, Run, Task, TaskStatus, Team, goal_status_order};
use orch_proto::v3::page::Positioned;
use orch_proto::v3::revision::Versioned;
use std::cmp::Ordering;

/// One row of a positioned list, as [`walk_all`](super::walk_all) collects it.
pub type Row<T> = Versioned<Positioned<T>>;

/// The entities of a completed walk, without `position` or `revision`, and which
/// order they are in.
#[derive(Debug, Clone, PartialEq)]
#[must_use]
pub enum Restored<T> {
    /// Every row had a position: sorted by 1.0's keys, then by position.
    Legacy(Vec<T>),
    /// At least one row had none: the walk's own order, unchanged.
    Received(Vec<T>),
}

impl<T> Restored<T> {
    /// The entities, whichever order they are in.
    pub fn into_rows(self) -> Vec<T> {
        match self {
            Self::Legacy(rows) | Self::Received(rows) => rows,
        }
    }
}

/// `task.list` and `goal.tasks`.
pub fn tasks(rows: Vec<Row<Task>>) -> Restored<Task> {
    restore(rows, |a, b| {
        task_rank(a.status)
            .cmp(&task_rank(b.status))
            .then_with(|| b.updated_at.cmp(&a.updated_at))
    })
}

/// `goal.list`.
pub fn goals(rows: Vec<Row<Goal>>) -> Restored<Goal> {
    restore(rows, |a, b| {
        goal_status_order(a.status)
            .cmp(&goal_status_order(b.status))
            .then_with(|| {
                // 1.0 sorts an absent `updated_at` as an empty one.
                let a_time = a.updated_at.as_deref().unwrap_or("");
                let b_time = b.updated_at.as_deref().unwrap_or("");
                b_time.cmp(a_time)
            })
    })
}

/// `agent.list`, whose order is that of saves alone. The rows are the stored
/// agents only: the caller appends the remote ones once, afterwards.
pub fn agents(rows: Vec<Row<Agent>>) -> Restored<Agent> {
    restore(rows, |_, _| Ordering::Equal)
}

/// `message.list` and `message.inbox`.
pub fn messages(rows: Vec<Row<Message>>) -> Restored<Message> {
    restore(rows, |a, b| a.created_at.cmp(&b.created_at))
}

/// `team.list`: by original creation text and then ID.
pub fn teams(rows: Vec<Versioned<Team>>) -> Vec<Team> {
    let mut teams: Vec<_> = rows.into_iter().map(|row| row.entity).collect();
    teams.sort_by(|a, b| {
        a.created_at
            .cmp(&b.created_at)
            .then_with(|| a.id.cmp(&b.id))
    });
    teams
}

/// `run.list`: by original start text, newest first, and then ID.
pub fn runs(rows: Vec<Versioned<Run>>) -> Vec<Run> {
    let mut runs: Vec<_> = rows.into_iter().map(|row| row.entity).collect();
    runs.sort_by(|a, b| {
        b.started_at
            .cmp(&a.started_at)
            .then_with(|| a.id.cmp(&b.id))
    });
    runs
}

/// 1.0's display rank of a task status. The file store's own is private, and the
/// client has no dependency on it.
fn task_rank(status: TaskStatus) -> u8 {
    match status {
        TaskStatus::InProgress => 0,
        TaskStatus::Retrying => 1,
        TaskStatus::Review => 2,
        TaskStatus::Todo => 3,
        TaskStatus::Done => 4,
        TaskStatus::Failed => 5,
        TaskStatus::Cancelled => 6,
    }
}

/// Sort by `key`, then by position, when every row has one.
fn restore<T>(mut rows: Vec<Row<T>>, key: impl Fn(&T, &T) -> Ordering) -> Restored<T> {
    let positioned = rows.iter().all(|row| row.entity.position.is_some());
    if positioned {
        rows.sort_by(|a, b| {
            key(&a.entity.entity, &b.entity.entity)
                .then_with(|| a.entity.position.cmp(&b.entity.position))
        });
    }
    let entities = rows.into_iter().map(|row| row.entity.entity).collect();
    if positioned {
        Restored::Legacy(entities)
    } else {
        Restored::Received(entities)
    }
}
