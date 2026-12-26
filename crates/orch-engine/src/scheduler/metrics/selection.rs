use std::ops::Deref;
use std::sync::{Arc, Mutex, PoisonError};

use orch_core::scheduler::{Decision, Request, Scheduler, SchedulerView};
use orch_core::store::Storage;

use super::{MonotonicClock, TickRecorder};
use crate::scheduler::stored::{Provider, Selection, StoredInputError};

/// Carries the same scheduler into the writer recheck and measures only the
/// decision taken while selecting from the complete stored view.
pub(crate) struct RecordedScheduler<S, C> {
    scheduler: S,
    measurement: Arc<Mutex<Option<TickRecorder<C>>>>,
}

impl<S: Scheduler, C: MonotonicClock> Scheduler for RecordedScheduler<S, C> {
    fn decide(&self, view: &SchedulerView) -> Decision {
        let mut measurement = self
            .measurement
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(recorder) = measurement.as_mut() {
            return recorder.decide(&self.scheduler, view);
        }
        drop(measurement);
        self.scheduler.decide(view)
    }
}

impl<C: MonotonicClock> TickRecorder<C> {
    /// Record the decision that supplied the stored selection. A completed
    /// tick that chooses no pair still records a sample. If the provider
    /// cannot finish reading the snapshot, keep the previous sample.
    #[cfg_attr(not(test), expect(dead_code, reason = "inactive until T14 wiring"))]
    pub(crate) async fn select<H, T, S>(
        &mut self,
        provider: &Provider<H>,
        scheduler: S,
        page_limit: usize,
        request: Request,
        now_ms: i64,
    ) -> Result<Option<Selection<RecordedScheduler<S, C>>>, StoredInputError>
    where
        H: Deref<Target = T>,
        T: Storage + ?Sized,
        S: Scheduler,
    {
        let measurement = Arc::new(Mutex::new(Some(Self {
            clock: Arc::clone(&self.clock),
            last: None,
        })));
        let scheduler = RecordedScheduler {
            scheduler,
            measurement: Arc::clone(&measurement),
        };
        let selection = provider
            .select(scheduler, page_limit, request, now_ms)
            .await?;
        // Before handing out the selection, detach the recorder so its writer
        // recheck cannot read the monotonic clock or replace the initial sample.
        let staged = measurement
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(sample) = staged.and_then(|recorder| recorder.last) {
            self.last = Some(sample);
        }
        Ok(selection)
    }
}

#[cfg(test)]
mod tests;
