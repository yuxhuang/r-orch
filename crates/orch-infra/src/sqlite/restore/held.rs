//! D-1: the finishes that the replaced state still holds, and what a restore of
//! the backup would do to each. Read only. It classifies no finish: an entry is
//! held and not applied, whatever became of it.
use super::close;
use crate::data_dir::{confined::ConfinedDir, spool};
use rusqlite::Transaction;
use serde::Serialize;

/// The held finishes of one replaced spool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "listing", rename_all = "snake_case")]
pub enum HeldFinishes {
    Listed {
        finishes: Vec<HeldFinish>,
        /// Entries whose name, size, form, checksum or error object fails.
        failed_check: u64,
        unreadable: u64,
    },
    /// What is held is unknown.
    NotListed { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HeldFinish {
    pub project: String,
    pub run: String,
    #[serde(flatten)]
    pub effect: HeldEffect,
}

/// What the backup records of the run, and what R100 would do with that.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "effect", rename_all = "snake_case")]
pub enum HeldEffect {
    Absent,
    Finished {
        lease_ends: bool,
    },
    /// Unfinished and without a lease: a restore leaves it.
    Unleased,
    /// Unfinished, leased and not the owner of a task: only the run and the
    /// lease end.
    RunCancelled,
    TaskCancelled {
        task: String,
    },
    /// A proven transfer: the task waits for its new assignee.
    TaskReturned {
        task: String,
    },
    NotJudged,
}

impl HeldFinishes {
    /// Nothing is held, and that is known.
    pub fn is_clear(&self) -> bool {
        matches!(self, Self::Listed { finishes, failed_check: 0, unreadable: 0 } if finishes.is_empty())
    }
}

/// The finishes below `root`, not yet judged against a backup.
pub(super) fn inventory(root: &ConfinedDir) -> HeldFinishes {
    match spool::inventory(root) {
        Ok(found) => HeldFinishes::Listed {
            finishes: found
                .valid
                .into_iter()
                .map(|(project, run)| HeldFinish {
                    project,
                    run,
                    effect: HeldEffect::NotJudged,
                })
                .collect(),
            failed_check: found.failed_check,
            unreadable: found.unreadable,
        },
        Err(error) => HeldFinishes::NotListed {
            reason: format!("spool/finish: {error}"),
        },
    }
}

/// [`spool::fingerprint`] of the finishes below `root`. `None` where they
/// cannot be listed, which [`inventory`] then says.
pub(super) fn fingerprint(root: &ConfinedDir) -> Option<[u8; 32]> {
    spool::fingerprint(root).ok()
}

/// Fill in each effect from the backup that `tx` reads. A record that cannot be
/// judged says so and hides none of the others.
pub(super) fn judge(held: &mut HeldFinishes, tx: &Transaction<'_>) {
    if let HeldFinishes::Listed { finishes, .. } = held {
        for held in finishes {
            held.effect =
                close::effect_of(tx, &held.project, &held.run).unwrap_or(HeldEffect::NotJudged);
        }
    }
}
