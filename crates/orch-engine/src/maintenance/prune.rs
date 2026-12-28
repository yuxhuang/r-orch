//! The daily `events.prune` job (R62) for the inactive SQLite runtime.
//!
//! The job holds no storage of its own. Its caller hands it an [`EventPruner`],
//! so this service names no concrete backend (ARCHITECTURE §3.1).

use std::num::NonZeroU64;

use async_trait::async_trait;
use orch_core::clock::Clock;
use orch_core::store::{self, Caller, Entity, Record, StoreError};
use serde_json::Value;

use super::timer::next_due_at;

/// The period of [`Job::PruneEvents`](super::timer::Job::PruneEvents).
pub const PERIOD_MS: NonZeroU64 = NonZeroU64::new(24 * 60 * 60 * 1_000).unwrap();

/// `retention.events.*` of a project in whole days. `None` is `never`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retention {
    pub success_days: Option<u32>,
    /// Every finished run that did not succeed.
    pub failed_days: Option<u32>,
}

impl Default for Retention {
    fn default() -> Self {
        Self {
            success_days: Some(90),
            failed_days: Some(365),
        }
    }
}

impl Retention {
    /// Decode one stored JSON setting. The inner `None` is the explicit
    /// `"never"`; the outer `None` indicates malformed data.
    pub fn decode_days(text: &str) -> Option<Option<u32>> {
        match serde_json::from_str(text).ok()? {
            Value::String(value) if value == "never" => Some(None),
            Value::Number(value) => Some(Some(u32::try_from(value.as_u64()?).ok()?)),
            _ => None,
        }
    }

    /// Read a setting row, falling back to the supplied default when absent.
    pub fn decode_row(row: Option<&Record>, default: Option<u32>) -> Option<Option<u32>> {
        match row {
            None => Some(default),
            Some(Record {
                entity: Entity::Config(entry),
                ..
            }) => Self::decode_days(&entry.value),
            Some(_) => None,
        }
    }
}

/// The events one pass deleted and the runs that held them.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Pruned {
    pub runs: u64,
    pub events: u64,
}

/// The storage side of the job.
#[async_trait]
pub trait EventPruner: Send + Sync {
    /// Deletes the events that `retention` no longer keeps in the caller's
    /// project, in bounded transactions. It never deletes a run or a result. A
    /// pass that fails keeps what it committed, and a later one resumes.
    async fn prune(&self, caller: Caller, retention: Retention) -> store::Result<Pruned>;
}

/// A pass that completed, and the due time that replaces the job's old one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Completion {
    pub pruned: Pruned,
    pub next_due_at: i64,
}

/// Why a pass yielded no [`Completion`]. The job keeps its old due time.
///
/// Neither variant means that nothing was deleted. What a failing pass
/// committed stays committed.
#[derive(Debug, thiserror::Error)]
pub enum PruneError {
    #[error(transparent)]
    Store(#[from] StoreError),
    /// Found only after the storage pass succeeded: its deletions may already
    /// be committed, and their counts are not returned.
    #[error("the next event prune is past the largest timestamp")]
    DueOutOfRange,
}

/// One pass of the job over the caller's project, under its configured
/// `retention`. The next pass is due one period after this one completed; the
/// caller saves that time, so this writes no schedule.
pub async fn run(
    pruner: &dyn EventPruner,
    clock: &dyn Clock,
    caller: Caller,
    retention: Retention,
) -> Result<Completion, PruneError> {
    let pruned = pruner.prune(caller, retention).await?;
    let next_due_at = next_due_at(clock.now_ms(), PERIOD_MS).ok_or(PruneError::DueOutOfRange)?;
    Ok(Completion {
        pruned,
        next_due_at,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicI64, Ordering};

    use orch_core::store::Principal;

    const DAY: i64 = 86_400_000;

    #[derive(Default)]
    struct At(AtomicI64);
    impl Clock for At {
        fn now_ms(&self) -> i64 {
            self.0.load(Ordering::SeqCst)
        }
        fn now_iso(&self) -> String {
            orch_core::clock::iso_from_epoch_ms(self.now_ms())
        }
    }

    /// A pass that records what it was asked and moves the clock as it runs.
    struct Scripted<'a> {
        clock: &'a At,
        ends_at: i64,
        fails: bool,
        asked: Mutex<Vec<(String, Retention)>>,
    }
    impl<'a> Scripted<'a> {
        fn new(clock: &'a At, ends_at: i64) -> Self {
            Self {
                clock,
                ends_at,
                fails: false,
                asked: Mutex::default(),
            }
        }
    }
    #[async_trait]
    impl EventPruner for Scripted<'_> {
        async fn prune(&self, caller: Caller, retention: Retention) -> store::Result<Pruned> {
            self.asked.lock().unwrap().push((caller.project, retention));
            self.clock.0.store(self.ends_at, Ordering::SeqCst);
            if self.fails {
                return Err(StoreError::CounterExhausted);
            }
            Ok(Pruned { runs: 2, events: 5 })
        }
    }

    fn owner() -> Caller {
        Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    #[test]
    fn the_default_ages_are_90_and_365_days() {
        let retention = Retention::default();
        assert_eq!(
            (retention.success_days, retention.failed_days),
            (Some(90), Some(365))
        );
    }

    #[tokio::test]
    async fn the_next_pass_is_due_a_day_after_this_one_completed() {
        let clock = At::default();
        let pruner = Scripted::new(&clock, 7_000);
        let retention = Retention {
            success_days: None,
            failed_days: Some(3),
        };
        let done = run(&pruner, &clock, owner(), retention).await.unwrap();
        assert_eq!(
            done,
            Completion {
                pruned: Pruned { runs: 2, events: 5 },
                next_due_at: 7_000 + DAY,
            }
        );
        assert_eq!(*pruner.asked.lock().unwrap(), [("p".into(), retention)]);
    }

    #[tokio::test]
    async fn a_failed_pass_yields_no_due_time() {
        let clock = At::default();
        let mut pruner = Scripted::new(&clock, 0);
        pruner.fails = true;
        let got = run(&pruner, &clock, owner(), Retention::default()).await;
        assert!(matches!(got, Err(PruneError::Store(_))), "{got:?}");
    }

    #[tokio::test]
    async fn an_unrepresentable_due_time_is_refused() {
        let clock = At::default();
        let pruner = Scripted::new(&clock, i64::MAX - DAY + 1);
        let got = run(&pruner, &clock, owner(), Retention::default()).await;
        assert!(matches!(got, Err(PruneError::DueOutOfRange)), "{got:?}");
        // The refusal follows the storage pass, which may have deleted.
        assert_eq!(pruner.asked.lock().unwrap().len(), 1);
    }
}
