//! One inactive pass of the daily `db.optimize` job.

use std::num::NonZeroU64;

use async_trait::async_trait;
use orch_core::clock::Clock;
use orch_core::store::{self, Caller, StoreError};

use super::timer::next_due_at;

/// The period of [`Job::OptimizeDb`](super::timer::Job::OptimizeDb).
pub const PERIOD_MS: NonZeroU64 = NonZeroU64::new(24 * 60 * 60 * 1_000).unwrap();

/// The storage side of the job.
#[async_trait]
pub trait Optimizer: Send + Sync {
    /// Refresh database-wide planner statistics as the owner. Return success
    /// only when the write is known to have committed.
    async fn optimize_database(&self, caller: Caller) -> store::Result<()>;
}

/// A confirmed pass and the due time its caller can save.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Completion {
    pub next_due_at: i64,
}

/// Why the pass yielded no replacement deadline.
#[derive(Debug, thiserror::Error)]
pub enum OptimizeError {
    #[error(transparent)]
    Store(#[from] StoreError),
    /// The statistics write has already succeeded.
    #[error("the next database optimization is past the largest timestamp")]
    DueOutOfRange,
}

/// Run one pass and compute the next due time from its confirmed completion.
pub async fn run(
    optimizer: &dyn Optimizer,
    clock: &dyn Clock,
    caller: Caller,
) -> Result<Completion, OptimizeError> {
    optimizer.optimize_database(caller).await?;
    let next_due_at = next_due_at(clock.now_ms(), PERIOD_MS).ok_or(OptimizeError::DueOutOfRange)?;
    Ok(Completion { next_due_at })
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_core::store::Principal;
    use std::sync::atomic::{AtomicI64, Ordering};

    #[derive(Default)]
    struct TestClock(AtomicI64);

    impl Clock for TestClock {
        fn now_ms(&self) -> i64 {
            self.0.load(Ordering::Relaxed)
        }

        fn now_iso(&self) -> String {
            orch_core::clock::iso_from_epoch_ms(self.now_ms())
        }
    }

    struct Scripted<'a> {
        clock: &'a TestClock,
        completed_at: Option<i64>,
    }

    fn owner() -> Caller {
        Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    #[async_trait]
    impl Optimizer for Scripted<'_> {
        async fn optimize_database(&self, caller: Caller) -> store::Result<()> {
            assert_eq!(caller, owner());
            let completed_at = self.completed_at.ok_or(StoreError::CounterExhausted)?;
            self.clock.0.store(completed_at, Ordering::Relaxed);
            Ok(())
        }
    }

    #[tokio::test]
    async fn next_pass_is_due_one_day_after_completion() {
        let clock = TestClock::default();
        let optimizer = Scripted {
            clock: &clock,
            completed_at: Some(7_000),
        };
        assert_eq!(
            run(&optimizer, &clock, owner()).await.unwrap(),
            Completion {
                next_due_at: 7_000 + 86_400_000
            }
        );
    }

    #[tokio::test]
    async fn storage_error_yields_no_completion() {
        let clock = TestClock::default();
        let optimizer = Scripted {
            clock: &clock,
            completed_at: None,
        };
        assert!(matches!(
            run(&optimizer, &clock, owner()).await,
            Err(OptimizeError::Store(StoreError::CounterExhausted))
        ));
    }

    #[tokio::test]
    async fn unrepresentable_deadline_yields_no_completion() {
        let clock = TestClock::default();
        let optimizer = Scripted {
            clock: &clock,
            completed_at: Some(i64::MAX),
        };
        assert!(matches!(
            run(&optimizer, &clock, owner()).await,
            Err(OptimizeError::DueOutOfRange)
        ));
        assert_eq!(clock.now_ms(), i64::MAX);
    }
}
