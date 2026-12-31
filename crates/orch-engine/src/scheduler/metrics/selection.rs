use std::ops::Deref;
use std::sync::{Arc, Mutex, PoisonError};

use orch_core::scheduler::{Decision, Request, Scheduler, SchedulerView};

use super::{MonotonicClock, TickRecorder};
use crate::scheduler::stored::{
    AdmittedPlan, Pass, PlanInput, Planned, Provider, Selection, StoredInputError, TickStore,
};

/// Where one decision is measured until the recorder takes it.
type Staged<C> = Arc<Mutex<Option<TickRecorder<C>>>>;

/// Carries the same scheduler into the writer recheck and measures only the
/// decision taken while selecting from the complete stored view.
pub(crate) struct RecordedScheduler<S, C> {
    scheduler: S,
    measurement: Staged<C>,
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
        T: TickStore + ?Sized,
        S: Scheduler,
    {
        let (scheduler, measurement) = self.staged(scheduler);
        let selection = provider
            .select(scheduler, page_limit, request, now_ms)
            .await?;
        // Before handing out the selection, detach the recorder so its writer
        // recheck cannot read the monotonic clock or replace the initial sample.
        self.adopt(&measurement);
        Ok(selection)
    }

    /// The recorder of one pass, which may plan several times.
    pub(crate) fn pass(&mut self) -> RecordedPass<'_, C> {
        RecordedPass {
            recorder: self,
            recorded: false,
        }
    }

    /// `scheduler`, measured apart until [`TickRecorder::adopt`] takes it.
    fn staged<S>(&self, scheduler: S) -> (RecordedScheduler<S, C>, Staged<C>) {
        let measurement = Arc::new(Mutex::new(Some(Self {
            clock: Arc::clone(&self.clock),
            last: None,
        })));
        let scheduler = RecordedScheduler {
            scheduler,
            measurement: Arc::clone(&measurement),
        };
        (scheduler, measurement)
    }

    /// Detach the staged recorder and keep its sample, if it decided a tick.
    /// Says whether it did.
    fn adopt(&mut self, measurement: &Staged<C>) -> bool {
        let staged = measurement
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let Some(sample) = staged.and_then(|recorder| recorder.last) else {
            return false;
        };
        self.last = Some(sample);
        true
    }
}

/// One pass of a tick. It plans again after a refused pair and is measured once.
pub(crate) struct RecordedPass<'a, C> {
    recorder: &'a mut TickRecorder<C>,
    recorded: bool,
}

impl<C: MonotonicClock> RecordedPass<'_, C> {
    /// The first tick sample from this pass, once decided.
    pub(crate) fn sample(&self) -> Option<&super::TickSample> {
        self.recorder.last()
    }

    /// [`Provider::plan`], recording the first tick decision of the pass. A
    /// failed read, a refusal and a launch leave the last sample as it was.
    pub(crate) async fn plan<H, T, S>(
        &mut self,
        provider: &Provider<H>,
        scheduler: S,
        page_limit: usize,
        request: Request,
        pass: &Pass<'_>,
        now_ms: i64,
    ) -> Result<Planned, StoredInputError>
    where
        H: Deref<Target = T>,
        T: TickStore + ?Sized,
        S: Scheduler,
    {
        if self.recorded {
            return provider
                .plan(scheduler, page_limit, request, pass, now_ms)
                .await;
        }
        let (scheduler, measurement) = self.recorder.staged(scheduler);
        let planned = provider
            .plan(scheduler, page_limit, request, pass, now_ms)
            .await?;
        self.recorded = self.recorder.adopt(&measurement);
        Ok(planned)
    }

    /// Record the first completed joined plan and hand off its original
    /// evidence. A failed evidence read leaves the previous sample in place.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "C2 connects the existing joined route")
    )]
    pub(crate) async fn plan_admitted<H, T, S>(
        &mut self,
        provider: &Provider<H>,
        scheduler: S,
        input: PlanInput<'_>,
    ) -> Result<AdmittedPlan, StoredInputError>
    where
        H: Deref<Target = T>,
        T: TickStore + ?Sized,
        S: Scheduler,
    {
        if self.recorded {
            return provider.plan_admitted(scheduler, input).await;
        }
        let (scheduler, measurement) = self.recorder.staged(scheduler);
        let planned = provider.plan_admitted(scheduler, input).await?;
        self.recorded = self.recorder.adopt(&measurement);
        Ok(planned)
    }
}

#[cfg(test)]
mod tests;
