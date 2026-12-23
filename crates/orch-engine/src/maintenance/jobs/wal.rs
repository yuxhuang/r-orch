//! The `wal.checkpoint` job (R43, R126, R137, R139, R140): when to call the
//! write-ahead-log port, what a call's outcome is named and what is reported.
//!
//! [`WalCheckpoint::look`] is one step: it makes at most one call and never
//! sleeps. Whoever runs the job awaits each look to its end and looks again
//! within [`LOOK_INTERVAL`]. A look reads the backlog before it decides, and
//! again after a call that it made.
//!
//! A caller that has to go on observing while a call is in progress takes the
//! two halves apart: [`WalCheckpoint::sample`] reads, and
//! [`WalCheckpoint::call`] makes the call that the caller has chosen. Such a
//! caller holds the due time itself.
//!
//! The due time is held in memory and nothing stores it, so it survives a
//! restart only where the caller hands a saved one to [`WalCheckpoint::new`].

use std::num::NonZeroU64;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use orch_core::clock::Clock;
use orch_core::store::wal::{
    CheckpointCall, CheckpointExtent, CheckpointFacts, WalBacklog, WalStore,
};
use orch_core::store::{Caller, Result};
use tokio::time::{Instant, sleep_until};
use tokio_util::sync::CancellationToken;

use crate::maintenance::timer::next_due_at;

/// From the end of a completed call to the next timer call (R126, R137).
pub const PERIOD_MS: NonZeroU64 = NonZeroU64::new(5 * 60 * 1000).expect("five minutes is not zero");

/// A backlog of this size or more starts a call (R126).
pub const SIZE_TRIGGER_BYTES: u64 = 64 * 1024 * 1024;

/// A backlog that stays over this is reported (R127, R140).
pub const CEILING_BYTES: u64 = 256 * 1024 * 1024;

/// The longest time between two looks (R126), the shortest between the starts of
/// two calls and the shortest wait after a call that did not complete (R137).
pub const LOOK_INTERVAL: Duration = Duration::from_secs(1);

const CEILING_GRACE: Duration = Duration::from_secs(5 * 60);
const FAILED_CALLS_REPORTED: u32 = 3;

/// What started a call (R137). R137 also names `shutdown`: a stop starts no
/// call (R139), so this job never records it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trigger {
    Timer,
    Size,
}

impl Trigger {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Timer => "timer",
            Self::Size => "size",
        }
    }
}

/// The one outcome of a call (R137).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    CopiedAll,
    CopiedPart,
    NothingToCopy,
    HeldBack,
    Busy,
    Failed,
    /// The call succeeded and what it copied cannot be told.
    Unknown,
}

impl Outcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CopiedAll => "copied_all",
            Self::CopiedPart => "copied_part",
            Self::NothingToCopy => "nothing_to_copy",
            Self::HeldBack => "held_back",
            Self::Busy => "busy",
            Self::Failed => "failed",
            Self::Unknown => "unknown",
        }
    }

    /// Whether the call succeeded, which is what moves the timer (R137).
    const fn completed(self) -> bool {
        !matches!(self, Self::Busy | Self::Failed)
    }
}

/// One call that was made (R126, R137).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallRecord {
    pub trigger: Trigger,
    /// UTC milliseconds.
    pub started_at: i64,
    pub duration: Duration,
    pub outcome: Outcome,
    /// Frames this call copied. `None`: no copy is credited.
    pub copied: Option<u64>,
    /// The result as the port gave it, frame counts included.
    pub call: CheckpointCall,
}

/// One call, and what it establishes for the timer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Called {
    pub record: CallRecord,
    /// The due time that replaces the old one, in UTC milliseconds. `None`:
    /// the call did not succeed (R137), or the time after it cannot be stored.
    pub next_due_at: Option<i64>,
}

/// What R140 reports from memory, as of the last look.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WalReports {
    /// Calls in a row that ended `busy` or `failed`, once there are three.
    pub failing_calls: Option<u32>,
    pub backlog_stays: Option<BacklogStays>,
}

/// A backlog that has stayed over [`CEILING_BYTES`] for more than 5 minutes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BacklogStays {
    pub bytes: u64,
    pub over_for: Duration,
    pub oldest_read: Option<Duration>,
    pub last_outcome: Option<Outcome>,
}

#[derive(Debug, Clone, Copy)]
struct OverCeiling {
    since: Instant,
    seen: Instant,
    bytes: u64,
    oldest_read: Option<Duration>,
}

/// The job's state between looks. Inactive: nothing builds one.
pub struct WalCheckpoint {
    store: Arc<dyn WalStore>,
    caller: Caller,
    clock: Arc<dyn Clock>,
    stop: CancellationToken,
    /// Locked for one bounded update at a time and never across a call, so
    /// that a sample answers while a call is in progress.
    state: Mutex<State>,
}

struct State {
    due_at: i64,
    not_before: Option<Instant>,
    failed_calls: u32,
    last_outcome: Option<Outcome>,
    over_ceiling: Option<OverCeiling>,
}

impl WalCheckpoint {
    /// `due_at` is the saved due time of the timer call, in UTC milliseconds.
    /// Once `stop` is cancelled no call starts; one in progress is left to
    /// return (R139).
    pub fn new(
        store: Arc<dyn WalStore>,
        caller: Caller,
        clock: Arc<dyn Clock>,
        stop: CancellationToken,
        due_at: i64,
    ) -> Self {
        Self {
            store,
            caller,
            clock,
            stop,
            state: Mutex::new(State {
                due_at,
                not_before: None,
                failed_calls: 0,
                last_outcome: None,
                over_ceiling: None,
            }),
        }
    }

    /// The due time of the next timer call, in UTC milliseconds.
    pub fn due_at(&self) -> i64 {
        self.state().due_at
    }

    pub fn reports(&self) -> WalReports {
        let state = self.state();
        WalReports {
            failing_calls: (state.failed_calls >= FAILED_CALLS_REPORTED)
                .then_some(state.failed_calls),
            backlog_stays: state.over_ceiling.and_then(|over| {
                let over_for = over.seen.duration_since(over.since);
                (over_for > CEILING_GRACE).then_some(BacklogStays {
                    bytes: over.bytes,
                    over_for,
                    oldest_read: over.oldest_read,
                    last_outcome: state.last_outcome,
                })
            }),
        }
    }

    /// Read the backlog and keep R127's report of it. Makes no call. An error
    /// keeps what the report holds.
    pub fn sample(&self) -> Result<WalBacklog> {
        // Read and applied under one lock, so that a read from before a
        // complete call cannot be applied after it.
        let mut state = self.state();
        let backlog = self.store.wal_backlog(self.caller.clone())?;
        state.watch_ceiling(backlog, Instant::now());
        Ok(backlog)
    }

    /// Make one call for a trigger that the caller has chosen from a
    /// [`sample`](Self::sample). Waits out the spacing from the call before
    /// (R137) instead of refusing. `Ok(None)`: a stop came first and no call
    /// was made. `Err`: the port refused the call, so none was made. The caller
    /// awaits each call to its end before it makes the next.
    pub async fn call(&self, trigger: Trigger) -> Result<Option<Called>> {
        let not_before = self.state().not_before;
        if let Some(at) = not_before.filter(|&at| at > Instant::now()) {
            tokio::select! {
                () = self.stop.cancelled() => return Ok(None),
                () = sleep_until(at) => {}
            }
        }
        let started_at = self.clock.now_ms();
        self.submit(trigger, started_at).await
    }

    /// Read the backlog, and make one call if its size or the due time asks for
    /// one. `Ok(None)`: no call was due or allowed. `Err`: the backlog could
    /// not be read or the port refused the call, so none was made and the due
    /// time stays.
    pub async fn look(&mut self) -> Result<Option<CallRecord>> {
        if self.stop.is_cancelled() {
            return Ok(None);
        }
        let backlog = self.sample()?;
        if self
            .state()
            .not_before
            .is_some_and(|at| Instant::now() < at)
        {
            return Ok(None);
        }
        let started_at = self.clock.now_ms();
        let trigger = if backlog
            .bytes
            .is_some_and(|bytes| bytes >= SIZE_TRIGGER_BYTES)
        {
            Trigger::Size
        } else if self.due_at() <= started_at {
            Trigger::Timer
        } else {
            return Ok(None);
        };

        let called = self.submit(trigger, started_at).await?;
        Ok(called.map(|called| called.record))
    }

    /// The call itself, its record and what it leaves behind.
    async fn submit(&self, trigger: Trigger, started_at: i64) -> Result<Option<Called>> {
        let caller = self.caller.clone();
        let started = {
            let mut state = self.state();
            // A stop can arrive during the earlier reads or while acquiring
            // this lock. Check again immediately before submission (R139).
            if self.stop.is_cancelled() {
                return Ok(None);
            }
            // Start the interval here, after all blocking preparation. Set it
            // before the call so dropping the future does not lift the limit.
            let started = Instant::now();
            state.not_before = Some(started + LOOK_INTERVAL);
            started
        };
        let result = self.store.checkpoint_wal(caller).await;
        let ended = Instant::now();
        if !matches!(result, Ok(CheckpointCall::Succeeded(_))) {
            self.state().not_before = Some(ended + LOOK_INTERVAL);
        }
        let call = result?;

        let (outcome, copied) = outcome_of(&call);
        // An unrepresentable deadline is refused and the old one stays.
        let next_due_at = outcome
            .completed()
            .then(|| next_due_at(self.clock.now_ms(), PERIOD_MS))
            .flatten();
        {
            let mut state = self.state();
            if outcome.completed() {
                state.failed_calls = 0;
                state.due_at = next_due_at.unwrap_or(state.due_at);
            } else {
                state.failed_calls = state.failed_calls.saturating_add(1);
            }
            state.last_outcome = Some(outcome);
        }
        self.watch_ceiling_after(&call);

        let record = CallRecord {
            trigger,
            started_at,
            duration: ended.duration_since(started),
            outcome,
            copied,
            call,
        };
        tracing::debug!(
            trigger = trigger.as_str(),
            outcome = outcome.as_str(),
            ?record,
            "wal.checkpoint"
        );
        Ok(Some(Called {
            record,
            next_due_at,
        }))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The ceiling after a call. A complete one left no frame, so the stay over
    /// is ended whether or not a copy can be credited: a backlog found over
    /// afterwards is counted anew. Any other extent leaves that to the backlog,
    /// read again because the one before the call does not count what it copied
    /// and the port assumes the larger one where it cannot tell. A refused read
    /// keeps what is held and does not lose the call's record.
    fn watch_ceiling_after(&self, call: &CheckpointCall) {
        let mut state = self.state();
        if let CheckpointCall::Succeeded(facts) = call
            && facts.extent == CheckpointExtent::Complete
        {
            state.over_ceiling = None;
        }
        if let Ok(backlog) = self.store.wal_backlog(self.caller.clone()) {
            state.watch_ceiling(backlog, Instant::now());
        }
    }
}

impl State {
    fn watch_ceiling(&mut self, backlog: WalBacklog, now: Instant) {
        self.over_ceiling = backlog
            .bytes
            .filter(|&bytes| bytes > CEILING_BYTES)
            .map(|bytes| OverCeiling {
                since: self.over_ceiling.map_or(now, |over| over.since),
                seen: now,
                bytes,
                oldest_read: backlog.oldest_read,
            });
    }
}

/// R137's name for a call, and the frames to credit to it.
fn outcome_of(call: &CheckpointCall) -> (Outcome, Option<u64>) {
    match call {
        CheckpointCall::Busy => (Outcome::Busy, None),
        CheckpointCall::Failed => (Outcome::Failed, None),
        CheckpointCall::Succeeded(facts) => match copied_frames(facts) {
            None => (Outcome::Unknown, None),
            Some(copied) => {
                let all = facts.extent == CheckpointExtent::Complete;
                let outcome = match (all, copied > 0) {
                    (true, true) => Outcome::CopiedAll,
                    (true, false) => Outcome::NothingToCopy,
                    (false, true) => Outcome::CopiedPart,
                    (false, false) => Outcome::HeldBack,
                };
                (outcome, Some(copied))
            }
        },
    }
}

/// The difference of the call's own counts within one generation of the log.
fn copied_frames(facts: &CheckpointFacts) -> Option<u64> {
    if facts.extent == CheckpointExtent::Uncertain {
        return None;
    }
    facts.after.copied.checked_sub(facts.before?.copied)
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::{Mutex, MutexGuard};

    use async_trait::async_trait;
    use futures::{FutureExt, pin_mut};
    use orch_core::store::wal::WalFrames;
    use orch_core::store::{Principal, StoreError};
    use orch_core::test_support::{FIXED_NOW_MS, FixedClock};
    use tokio::sync::Notify;
    use tokio::time::advance;

    use super::*;

    const DUE_LATER: i64 = FIXED_NOW_MS + 60_000;
    const PERIOD: i64 = 300_000;
    const MS: Duration = Duration::from_millis(1);

    #[derive(Default)]
    struct State {
        bytes: Option<u64>,
        oldest_read: Option<Duration>,
        backlog_refused: bool,
        /// Answers in order. When empty, a call finds nothing to copy.
        answers: VecDeque<Result<CheckpointCall>>,
        calls: usize,
        /// How long each call takes, on both clocks.
        takes: Duration,
        /// Cancelled while the next call is in progress.
        stop_during: Option<CancellationToken>,
        /// Cancelled during the next read of the backlog.
        stop_during_backlog: Option<CancellationToken>,
        /// Cancelled during the next read of the wall clock.
        stop_during_now: Option<CancellationToken>,
        /// Synchronous delay in the next wall-clock read.
        delay_during_now: Option<Duration>,
        /// The backlog that the next call leaves behind.
        leaves: Option<WalBacklog>,
        /// Reads of the backlog are refused once the next call has returned.
        refuses_backlog_after: bool,
        /// Regrowth to expose during the first resample after the next call.
        regrows_after_checkpoint: Option<WalBacklog>,
        regrows_on_read: Option<WalBacklog>,
        /// The next call does not return until this is notified.
        held: Option<Arc<Notify>>,
        /// When each call reached the store.
        started: Vec<Instant>,
    }

    struct Fake {
        clock: Arc<FixedClock>,
        state: Mutex<State>,
    }

    impl Fake {
        fn state(&self) -> MutexGuard<'_, State> {
            self.state.lock().unwrap()
        }
    }

    impl Clock for Fake {
        fn now_ms(&self) -> i64 {
            if let Some(stop) = self.state().stop_during_now.take() {
                stop.cancel();
            }
            let delay = self.state().delay_during_now.take();
            if let Some(delay) = delay {
                // Let monotonic time elapse while the runtime cannot poll.
                tokio::time::resume();
                std::thread::sleep(delay);
                tokio::time::pause();
            }
            self.clock.now_ms()
        }

        fn now_iso(&self) -> String {
            self.clock.now_iso()
        }
    }

    #[async_trait]
    impl WalStore for Fake {
        fn wal_backlog(&self, _caller: Caller) -> Result<WalBacklog> {
            let mut state = self.state();
            if let Some(stop) = state.stop_during_backlog.take() {
                stop.cancel();
            }
            if state.backlog_refused {
                return Err(StoreError::Unrepresentable);
            }
            if let Some(regrown) = state.regrows_on_read.take() {
                // The clock advances on the first poll, before advance yields.
                // This models a synchronous read without sleeping in real time.
                let _ = advance(LOOK_INTERVAL).now_or_never();
                state.bytes = regrown.bytes;
                state.oldest_read = regrown.oldest_read;
            }
            Ok(WalBacklog {
                bytes: state.bytes,
                oldest_read: state.oldest_read,
            })
        }

        async fn checkpoint_wal(&self, _caller: Caller) -> Result<CheckpointCall> {
            let (takes, held) = {
                let mut state = self.state();
                state.calls += 1;
                state.started.push(Instant::now());
                if let Some(stop) = state.stop_during.take() {
                    stop.cancel();
                }
                (state.takes, state.held.take())
            };
            if let Some(held) = held {
                held.notified().await;
            }
            advance(takes).await;
            self.clock
                .advance_ms(i64::try_from(takes.as_millis()).unwrap());
            let mut state = self.state();
            if let Some(left) = state.leaves.take() {
                state.bytes = left.bytes;
                state.oldest_read = left.oldest_read;
            }
            state.backlog_refused |= std::mem::take(&mut state.refuses_backlog_after);
            state.regrows_on_read = state.regrows_after_checkpoint.take();
            state
                .answers
                .pop_front()
                .unwrap_or_else(|| Ok(succeeded(Some((0, 0)), (0, 0), CheckpointExtent::Complete)))
        }
    }

    fn succeeded(
        before: Option<(u64, u64)>,
        after: (u64, u64),
        extent: CheckpointExtent,
    ) -> CheckpointCall {
        let frames = |(log, copied)| WalFrames { log, copied };
        CheckpointCall::Succeeded(CheckpointFacts {
            before: before.map(frames),
            after: frames(after),
            extent,
            oldest_read: None,
            interrupted_reads: 0,
        })
    }

    struct Fixture {
        fake: Arc<Fake>,
        clock: Arc<FixedClock>,
        stop: CancellationToken,
        job: WalCheckpoint,
    }

    impl Fixture {
        fn due(due_at: i64) -> Self {
            let clock = Arc::new(FixedClock::new());
            let fake = Arc::new(Fake {
                clock: clock.clone(),
                state: Mutex::default(),
            });
            let stop = CancellationToken::new();
            let caller = Caller {
                project: "p".into(),
                principal: Principal::Owner {
                    identity: "synthetic".into(),
                },
            };
            let job = WalCheckpoint::new(fake.clone(), caller, fake.clone(), stop.clone(), due_at);
            Self {
                fake,
                clock,
                stop,
                job,
            }
        }

        fn backlog(&self, bytes: u64) {
            self.fake.state().bytes = Some(bytes);
        }

        fn answer(&self, answer: Result<CheckpointCall>) {
            self.fake.state().answers.push_back(answer);
        }

        fn calls(&self) -> usize {
            self.fake.state().calls
        }

        /// Move both clocks.
        async fn wait(&self, by: Duration) {
            advance(by).await;
            self.clock
                .advance_ms(i64::try_from(by.as_millis()).unwrap());
        }

        async fn called(&mut self) -> CallRecord {
            self.job.look().await.unwrap().expect("a call")
        }

        async fn idle(&mut self) {
            let calls = self.calls();
            assert_eq!(self.job.look().await.unwrap(), None);
            assert_eq!(self.calls(), calls);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_timer_calls_at_its_due_time_and_counts_from_the_end() {
        let mut f = Fixture::due(DUE_LATER);
        f.fake.state().takes = Duration::from_secs(7);
        f.wait(Duration::from_millis(59_999)).await;
        f.idle().await;
        f.wait(MS).await;
        let record = f.called().await;
        assert_eq!(record.trigger, Trigger::Timer);
        assert_eq!(record.started_at, DUE_LATER);
        assert_eq!(record.duration, Duration::from_secs(7));
        assert_eq!(f.job.due_at(), DUE_LATER + 7_000 + PERIOD);
    }

    #[tokio::test(start_paused = true)]
    async fn an_overdue_saved_time_runs_once() {
        let mut f = Fixture::due(FIXED_NOW_MS - 10 * PERIOD);
        assert_eq!(f.called().await.trigger, Trigger::Timer);
        assert_eq!(f.job.due_at(), FIXED_NOW_MS + PERIOD);
        f.wait(LOOK_INTERVAL).await;
        f.idle().await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_backlog_of_64_mib_starts_a_call_and_one_byte_less_does_not() {
        let mut f = Fixture::due(DUE_LATER);
        f.idle().await;
        f.backlog(SIZE_TRIGGER_BYTES - 1);
        f.idle().await;
        f.backlog(SIZE_TRIGGER_BYTES);
        assert_eq!(f.called().await.trigger, Trigger::Size);
        // A size call moves the next timer call.
        assert_eq!(f.job.due_at(), FIXED_NOW_MS + PERIOD);
    }

    #[tokio::test(start_paused = true)]
    async fn a_due_timer_at_64_mib_is_a_size_call() {
        let mut f = Fixture::due(FIXED_NOW_MS);
        f.backlog(SIZE_TRIGGER_BYTES);
        let record = f.called().await;
        assert_eq!(record.trigger, Trigger::Size);
        assert_eq!(record.trigger.as_str(), "size");
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_backlog_gets_one_call_a_look_and_no_more_than_one_a_second() {
        let mut f = Fixture::due(DUE_LATER);
        f.backlog(SIZE_TRIGGER_BYTES);
        f.called().await;
        assert_eq!(f.calls(), 1);
        f.idle().await;
        f.wait(LOOK_INTERVAL - MS).await;
        f.idle().await;
        f.wait(MS).await;
        f.called().await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_or_failed_call_keeps_the_due_time_and_waits_from_its_end() {
        for (answer, outcome) in [
            (CheckpointCall::Busy, Outcome::Busy),
            (CheckpointCall::Failed, Outcome::Failed),
        ] {
            let mut f = Fixture::due(FIXED_NOW_MS);
            f.fake.state().takes = Duration::from_secs(5);
            f.answer(Ok(answer));
            let record = f.called().await;
            assert_eq!((record.outcome, record.copied), (outcome, None));
            assert_eq!(f.job.due_at(), FIXED_NOW_MS);
            // A backlog over the trigger does not shorten the wait.
            f.backlog(SIZE_TRIGGER_BYTES);
            f.wait(LOOK_INTERVAL - MS).await;
            f.idle().await;
            f.wait(MS).await;
            f.called().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_wall_clock_step_back_does_not_stall_a_retry() {
        let mut f = Fixture::due(FIXED_NOW_MS);
        f.backlog(SIZE_TRIGGER_BYTES);
        f.answer(Ok(CheckpointCall::Busy));
        f.called().await;
        f.clock.advance_ms(-3_600_000);
        advance(LOOK_INTERVAL).await;
        f.called().await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_call_is_no_call_and_is_tried_again_after_a_second() {
        let mut f = Fixture::due(FIXED_NOW_MS);
        f.fake.state().takes = Duration::from_secs(5);
        for _ in 0..FAILED_CALLS_REPORTED {
            f.answer(Err(StoreError::Unrepresentable));
            assert!(matches!(
                f.job.look().await,
                Err(StoreError::Unrepresentable)
            ));
            assert_eq!(f.job.due_at(), FIXED_NOW_MS);
            f.wait(LOOK_INTERVAL - MS).await;
            f.idle().await;
            f.wait(MS).await;
        }
        assert_eq!(f.job.reports(), WalReports::default());
    }

    #[tokio::test(start_paused = true)]
    async fn an_unreadable_backlog_makes_no_call() {
        let mut f = Fixture::due(FIXED_NOW_MS);
        f.fake.state().backlog_refused = true;
        assert!(matches!(
            f.job.look().await,
            Err(StoreError::Unrepresentable)
        ));
        assert_eq!(f.calls(), 0);
        assert_eq!(f.job.due_at(), FIXED_NOW_MS);
    }

    #[tokio::test(start_paused = true)]
    async fn each_result_has_one_outcome_and_only_a_known_copy_is_credited() {
        use CheckpointExtent::{Complete, Remaining, Uncertain};
        use Outcome::{CopiedAll, CopiedPart, HeldBack, NothingToCopy, Unknown};
        let cases = [
            (Some((9, 4)), (9, 9), Complete, CopiedAll, Some(5)),
            (Some((9, 4)), (9, 7), Remaining, CopiedPart, Some(3)),
            (Some((9, 9)), (9, 9), Complete, NothingToCopy, Some(0)),
            (Some((9, 4)), (9, 4), Remaining, HeldBack, Some(0)),
            // Commits arrived during the call: equal counts, and frames are left.
            (Some((9, 4)), (9, 9), Remaining, CopiedPart, Some(5)),
            (None, (9, 9), Complete, Unknown, None),
            (None, (9, 7), Remaining, Unknown, None),
            (Some((9, 4)), (9, 9), Uncertain, Unknown, None),
            (Some((9, 9)), (9, 4), Remaining, Unknown, None),
        ];
        for (before, after, extent, outcome, copied) in cases {
            let mut f = Fixture::due(FIXED_NOW_MS);
            f.answer(Ok(succeeded(before, after, extent)));
            let record = f.called().await;
            assert_eq!(
                (record.outcome, record.copied),
                (outcome, copied),
                "{before:?} {after:?} {extent:?}"
            );
            // Whatever it copied, a call that succeeded moves the timer.
            assert_eq!(f.job.due_at(), FIXED_NOW_MS + PERIOD);
        }
    }

    #[test]
    fn the_recorded_names_are_those_of_r137() {
        let outcomes = [
            Outcome::CopiedAll,
            Outcome::CopiedPart,
            Outcome::NothingToCopy,
            Outcome::HeldBack,
            Outcome::Busy,
            Outcome::Failed,
            Outcome::Unknown,
        ];
        assert_eq!(
            outcomes.map(Outcome::as_str),
            [
                "copied_all",
                "copied_part",
                "nothing_to_copy",
                "held_back",
                "busy",
                "failed",
                "unknown"
            ]
        );
        assert_eq!(Trigger::Timer.as_str(), "timer");
    }

    #[tokio::test(start_paused = true)]
    async fn three_calls_in_a_row_that_did_not_complete_are_reported_until_one_does() {
        let mut f = Fixture::due(FIXED_NOW_MS);
        let answers = [
            (Ok(CheckpointCall::Busy), None),
            (Ok(CheckpointCall::Failed), None),
            // A refusal is not a call: it neither counts nor clears.
            (Err(StoreError::Unrepresentable), None),
            (Ok(CheckpointCall::Busy), Some(3)),
            (Ok(CheckpointCall::Failed), Some(4)),
            (
                Ok(succeeded(None, (1, 0), CheckpointExtent::Remaining)),
                None,
            ),
        ];
        for (answer, reported) in answers {
            f.answer(answer);
            let _ = f.job.look().await;
            assert_eq!(f.job.reports().failing_calls, reported);
            f.wait(LOOK_INTERVAL).await;
        }
        assert_eq!(f.calls(), 6);
    }

    #[tokio::test(start_paused = true)]
    async fn a_backlog_over_256_mib_for_more_than_5_minutes_is_reported_until_it_is_under() {
        let mut f = Fixture::due(DUE_LATER);
        // At the ceiling is not over it, however long it stays.
        f.backlog(CEILING_BYTES);
        f.called().await;
        f.wait(CEILING_GRACE * 2).await;
        f.called().await;
        assert_eq!(f.job.reports().backlog_stays, None);

        f.wait(LOOK_INTERVAL).await;
        f.backlog(CEILING_BYTES + 1);
        f.fake.state().oldest_read = Some(Duration::from_secs(40));
        f.answer(Ok(CheckpointCall::Busy));
        f.called().await;
        f.wait(CEILING_GRACE).await;
        f.answer(Ok(CheckpointCall::Busy));
        f.called().await;
        assert_eq!(f.job.reports().backlog_stays, None);
        f.wait(MS).await;
        f.idle().await;
        assert_eq!(
            f.job.reports().backlog_stays,
            Some(BacklogStays {
                bytes: CEILING_BYTES + 1,
                over_for: CEILING_GRACE + MS,
                oldest_read: Some(Duration::from_secs(40)),
                last_outcome: Some(Outcome::Busy),
            })
        );

        f.backlog(CEILING_BYTES);
        f.idle().await;
        assert_eq!(f.job.reports().backlog_stays, None);
        // Over again is counted from nothing.
        f.backlog(CEILING_BYTES + 1);
        f.idle().await;
        assert_eq!(f.job.reports().backlog_stays, None);
    }

    /// A job whose report of a backlog that stays over the ceiling is on, one
    /// second after its last call.
    async fn reporting_a_backlog() -> Fixture {
        let mut f = Fixture::due(DUE_LATER);
        f.backlog(CEILING_BYTES + 1);
        f.answer(Ok(CheckpointCall::Busy));
        f.called().await;
        f.wait(CEILING_GRACE + MS).await;
        f.answer(Ok(CheckpointCall::Busy));
        f.called().await;
        assert!(f.job.reports().backlog_stays.is_some());
        f.wait(LOOK_INTERVAL).await;
        f
    }

    #[tokio::test(start_paused = true)]
    async fn a_complete_result_ends_the_report_and_a_regrown_backlog_is_counted_anew() {
        // With a copy to credit, and without one.
        for before in [Some((9, 4)), None] {
            let mut f = reporting_a_backlog().await;
            // The backlog is over again when the call returns: nothing finds it under.
            f.fake.state().takes = Duration::from_secs(2);
            f.answer(Ok(succeeded(before, (9, 9), CheckpointExtent::Complete)));
            f.called().await;
            assert_eq!(f.job.reports().backlog_stays, None, "{before:?}");

            f.fake.state().takes = Duration::ZERO;
            f.wait(CEILING_GRACE).await;
            f.answer(Ok(CheckpointCall::Busy));
            f.called().await;
            assert_eq!(f.job.reports().backlog_stays, None, "{before:?}");
            f.wait(MS).await;
            f.idle().await;
            assert_eq!(
                f.job.reports().backlog_stays.map(|stays| stays.over_for),
                Some(CEILING_GRACE + MS),
                "{before:?}"
            );
        }
    }

    async fn delayed_regrowth_starts_at_observation(split_api: bool) {
        let mut f = reporting_a_backlog().await;
        const CALL_DURATION: Duration = Duration::from_secs(2);
        let regrown = WalBacklog {
            bytes: Some(CEILING_BYTES + 1),
            oldest_read: Some(Duration::from_secs(41)),
        };
        {
            let mut state = f.fake.state();
            state.takes = CALL_DURATION;
            state.leaves = Some(WalBacklog {
                bytes: Some(0),
                oldest_read: None,
            });
            state.regrows_after_checkpoint = Some(regrown);
        }
        f.answer(Ok(succeeded(
            Some((9, 4)),
            (9, 9),
            CheckpointExtent::Complete,
        )));
        let ended = Instant::now() + CALL_DURATION;
        let record = if split_api {
            assert!(f.job.sample().unwrap().bytes.unwrap() > CEILING_BYTES);
            f.job.call(Trigger::Size).await.unwrap().unwrap().record
        } else {
            f.called().await
        };
        assert_eq!(record.outcome, Outcome::CopiedAll);
        assert_eq!(record.duration, CALL_DURATION);
        assert_eq!(Instant::now(), ended + LOOK_INTERVAL);
        assert_eq!(f.job.reports().backlog_stays, None);

        f.fake.state().takes = Duration::ZERO;
        f.wait(CEILING_GRACE - MS).await;
        if split_api {
            assert_eq!(f.job.sample().unwrap(), regrown);
        } else {
            f.answer(Ok(CheckpointCall::Busy));
            assert_eq!(f.called().await.outcome, Outcome::Busy);
        }
        assert_eq!(
            f.job.reports().backlog_stays,
            None,
            "a high observation before +301 s must stay silent"
        );

        f.wait(MS).await;
        assert_eq!(Instant::now(), ended + Duration::from_secs(301));
        if split_api {
            assert_eq!(f.job.sample().unwrap(), regrown);
        } else {
            f.idle().await;
        }
        assert_eq!(f.job.reports().backlog_stays, None);

        f.wait(MS).await;
        // Polling the report alone does not extend the observed interval.
        assert_eq!(f.job.reports().backlog_stays, None);
        if split_api {
            assert_eq!(f.job.sample().unwrap(), regrown);
        } else {
            f.idle().await;
        }
        assert_eq!(
            f.job.reports().backlog_stays,
            Some(BacklogStays {
                bytes: CEILING_BYTES + 1,
                over_for: CEILING_GRACE + MS,
                oldest_read: regrown.oldest_read,
                last_outcome: Some(if split_api {
                    Outcome::CopiedAll
                } else {
                    Outcome::Busy
                }),
            })
        );
    }

    #[tokio::test(start_paused = true)]
    async fn delayed_regrowth_starts_at_observation_through_look() {
        delayed_regrowth_starts_at_observation(false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn delayed_regrowth_starts_at_observation_through_sample_and_call() {
        delayed_regrowth_starts_at_observation(true).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_result_that_leaves_frames_or_cannot_tell_keeps_the_report() {
        for extent in [CheckpointExtent::Remaining, CheckpointExtent::Uncertain] {
            let mut f = reporting_a_backlog().await;
            // Equal counts do not say that nothing is left: the extent does.
            f.answer(Ok(succeeded(None, (9, 9), extent)));
            f.called().await;
            assert_eq!(
                f.job.reports().backlog_stays.map(|stays| stays.over_for),
                Some(CEILING_GRACE + MS + LOOK_INTERVAL),
                "{extent:?}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_backlog_that_a_call_leaves_is_what_is_reported_after_it() {
        let mut f = reporting_a_backlog().await;
        let partial = || Ok(succeeded(Some((9, 4)), (9, 7), CheckpointExtent::Remaining));
        let left = |bytes| {
            Some(WalBacklog {
                bytes: Some(bytes),
                oldest_read: Some(Duration::from_secs(7)),
            })
        };
        f.fake.state().leaves = left(CEILING_BYTES + 9);
        f.answer(partial());
        f.called().await;
        assert_eq!(
            f.job.reports().backlog_stays,
            Some(BacklogStays {
                bytes: CEILING_BYTES + 9,
                over_for: CEILING_GRACE + MS + LOOK_INTERVAL,
                oldest_read: Some(Duration::from_secs(7)),
                last_outcome: Some(Outcome::CopiedPart),
            })
        );

        f.wait(LOOK_INTERVAL).await;
        f.fake.state().leaves = left(CEILING_BYTES);
        f.answer(partial());
        f.called().await;
        assert_eq!(f.job.reports().backlog_stays, None);

        // Over again is counted from nothing, though no look found it under.
        f.wait(LOOK_INTERVAL).await;
        f.backlog(CEILING_BYTES + 1);
        f.answer(Ok(CheckpointCall::Busy));
        f.called().await;
        assert_eq!(f.job.reports().backlog_stays, None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_backlog_read_refused_after_a_call_loses_neither_record_nor_report() {
        let mut f = reporting_a_backlog().await;
        f.fake.state().refuses_backlog_after = true;
        f.answer(Ok(succeeded(
            Some((9, 4)),
            (9, 7),
            CheckpointExtent::Remaining,
        )));
        assert_eq!(f.called().await.outcome, Outcome::CopiedPart);
        assert!(f.job.reports().backlog_stays.is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_during_the_backlog_read_starts_no_call() {
        let mut f = Fixture::due(FIXED_NOW_MS);
        f.backlog(SIZE_TRIGGER_BYTES);
        f.fake.state().stop_during_backlog = Some(f.stop.clone());
        f.idle().await;
        assert!(f.stop.is_cancelled());
        assert_eq!(f.calls(), 0);
        assert_eq!(f.job.due_at(), FIXED_NOW_MS);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_during_the_wall_clock_read_starts_no_call() {
        let mut f = Fixture::due(FIXED_NOW_MS);
        f.fake.state().stop_during_now = Some(f.stop.clone());
        f.idle().await;
        assert!(f.stop.is_cancelled());
        assert_eq!(f.calls(), 0);
        assert_eq!(f.job.due_at(), FIXED_NOW_MS);
    }

    #[tokio::test(start_paused = true)]
    async fn after_a_stop_no_call_starts() {
        let mut f = Fixture::due(FIXED_NOW_MS);
        f.backlog(SIZE_TRIGGER_BYTES);
        f.stop.cancel();
        f.idle().await;
        assert_eq!(f.calls(), 0);
        assert_eq!(f.job.due_at(), FIXED_NOW_MS);
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_in_progress_at_a_stop_returns_and_is_recorded() {
        let mut f = Fixture::due(FIXED_NOW_MS);
        f.backlog(SIZE_TRIGGER_BYTES);
        {
            let mut state = f.fake.state();
            state.takes = Duration::from_secs(2);
            state.stop_during = Some(f.stop.clone());
        }
        let record = f.called().await;
        assert_eq!(record.duration, Duration::from_secs(2));
        assert_eq!(f.job.due_at(), FIXED_NOW_MS + 2_000 + PERIOD);
        f.wait(Duration::from_secs(600)).await;
        f.idle().await;
    }

    async fn made(f: &Fixture, trigger: Trigger) -> Called {
        f.job.call(trigger).await.unwrap().expect("a call")
    }

    #[tokio::test(start_paused = true)]
    async fn a_sample_reads_the_backlog_and_keeps_the_ceiling_report_without_a_call() {
        let f = Fixture::due(FIXED_NOW_MS);
        f.backlog(CEILING_BYTES + 1);
        assert_eq!(f.job.sample().unwrap().bytes, Some(CEILING_BYTES + 1));
        f.wait(CEILING_GRACE + MS).await;
        f.job.sample().unwrap();
        assert_eq!(
            f.job.reports().backlog_stays.map(|stays| stays.over_for),
            Some(CEILING_GRACE + MS)
        );
        f.fake.state().bytes = None;
        assert_eq!(f.job.sample().unwrap().bytes, None);
        assert_eq!(f.job.reports().backlog_stays, None);
        // Due and over the size trigger, and still a sample made no call.
        assert_eq!(f.calls(), 0);
        f.fake.state().backlog_refused = true;
        assert!(matches!(f.job.sample(), Err(StoreError::Unrepresentable)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_sample_answers_while_a_call_is_in_progress() {
        let f = Fixture::due(FIXED_NOW_MS);
        let held = Arc::new(Notify::new());
        f.fake.state().held = Some(held.clone());
        let call = f.job.call(Trigger::Timer);
        pin_mut!(call);
        assert!(call.as_mut().now_or_never().is_none());
        assert_eq!(f.calls(), 1);
        f.backlog(CEILING_BYTES + 1);
        assert_eq!(f.job.sample().unwrap().bytes, Some(CEILING_BYTES + 1));
        assert_eq!(f.job.reports(), WalReports::default());
        assert_eq!(f.job.due_at(), FIXED_NOW_MS);
        held.notify_one();
        call.await.unwrap().expect("a call");
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_records_the_trigger_it_was_given_and_gives_the_next_due() {
        for trigger in [Trigger::Timer, Trigger::Size] {
            // Neither due nor over the size trigger: its caller has decided.
            let f = Fixture::due(DUE_LATER);
            f.fake.state().takes = Duration::from_secs(7);
            let called = made(&f, trigger).await;
            assert_eq!(called.record.trigger, trigger);
            assert_eq!(called.record.started_at, FIXED_NOW_MS);
            assert_eq!(called.record.duration, Duration::from_secs(7));
            assert_eq!(called.next_due_at, Some(FIXED_NOW_MS + 7_000 + PERIOD));
            assert_eq!(f.job.due_at(), FIXED_NOW_MS + 7_000 + PERIOD);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_successful_call_gives_a_due() {
        for answer in [CheckpointCall::Busy, CheckpointCall::Failed] {
            let f = Fixture::due(FIXED_NOW_MS);
            f.answer(Ok(answer));
            assert_eq!(made(&f, Trigger::Timer).await.next_due_at, None);
            assert_eq!(f.job.due_at(), FIXED_NOW_MS);
        }
        let f = Fixture::due(FIXED_NOW_MS);
        f.answer(Err(StoreError::Unrepresentable));
        assert!(matches!(
            f.job.call(Trigger::Timer).await,
            Err(StoreError::Unrepresentable)
        ));
        assert_eq!(f.job.due_at(), FIXED_NOW_MS);
    }

    #[tokio::test(start_paused = true)]
    async fn a_due_that_cannot_be_stored_is_not_given() {
        let f = Fixture::due(FIXED_NOW_MS);
        f.clock.advance_ms(i64::MAX - FIXED_NOW_MS);
        let called = made(&f, Trigger::Timer).await;
        assert_eq!(called.record.outcome, Outcome::NothingToCopy);
        assert_eq!(called.next_due_at, None);
        assert_eq!(f.job.due_at(), FIXED_NOW_MS);
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_waits_out_the_spacing_instead_of_refusing() {
        let f = Fixture::due(DUE_LATER);
        made(&f, Trigger::Size).await;
        advance(Duration::from_millis(300)).await;
        made(&f, Trigger::Size).await;
        // Start to start after a success.
        let started = f.fake.state().started.clone();
        assert_eq!(started[1] - started[0], LOOK_INTERVAL);

        // From its end after a call that did not complete.
        f.fake.state().takes = Duration::from_secs(5);
        f.answer(Ok(CheckpointCall::Busy));
        made(&f, Trigger::Size).await;
        f.fake.state().takes = Duration::ZERO;
        made(&f, Trigger::Size).await;
        let started = f.fake.state().started.clone();
        assert_eq!(
            started[3] - started[2],
            Duration::from_secs(5) + LOOK_INTERVAL
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_clock_read_does_not_spend_split_call_spacing() {
        let f = Fixture::due(DUE_LATER);
        f.fake.state().delay_during_now = Some(LOOK_INTERVAL);
        made(&f, Trigger::Size).await;
        made(&f, Trigger::Size).await;

        let state = f.fake.state();
        let spacing = state.started[1] - state.started[0];
        assert!(spacing >= LOOK_INTERVAL, "actual call spacing: {spacing:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_clock_read_does_not_spend_legacy_call_spacing() {
        let mut f = Fixture::due(DUE_LATER);
        f.backlog(SIZE_TRIGGER_BYTES);
        f.fake.state().delay_during_now = Some(LOOK_INTERVAL);
        f.called().await;

        f.wait(LOOK_INTERVAL - MS).await;
        f.idle().await;
        f.wait(MS).await;
        f.called().await;
        let state = f.fake.state();
        assert_eq!(state.started[1] - state.started[0], LOOK_INTERVAL);
    }

    #[tokio::test(start_paused = true)]
    async fn split_calls_wait_after_a_failure_or_refusal() {
        for answer in [
            Ok(CheckpointCall::Busy),
            Ok(CheckpointCall::Failed),
            Err(StoreError::Unrepresentable),
        ] {
            let f = Fixture::due(DUE_LATER);
            f.fake.state().takes = Duration::from_secs(5);
            let expected = answer.as_ref().ok().copied();
            f.answer(answer);
            let result = f.job.call(Trigger::Size).await;
            match expected {
                Some(call) => assert_eq!(result.unwrap().unwrap().record.call, call),
                None => assert!(matches!(result, Err(StoreError::Unrepresentable))),
            }
            assert_eq!(f.job.due_at(), DUE_LATER);
            f.fake.state().takes = Duration::ZERO;
            made(&f, Trigger::Size).await;

            let state = f.fake.state();
            assert_eq!(
                state.started[1] - state.started[0],
                Duration::from_secs(5) + LOOK_INTERVAL
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_while_a_call_waits_submits_nothing() {
        let f = Fixture::due(DUE_LATER);
        made(&f, Trigger::Size).await;
        let waiting = Instant::now();
        let call = f.job.call(Trigger::Size);
        pin_mut!(call);
        assert!(call.as_mut().now_or_never().is_none());
        f.stop.cancel();
        assert_eq!(call.await.unwrap(), None);
        // It does not sit out the rest of the wait either.
        assert!(waiting.elapsed() < LOOK_INTERVAL);
        assert_eq!(f.calls(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_during_the_wall_clock_read_of_a_call_submits_nothing() {
        let f = Fixture::due(FIXED_NOW_MS);
        f.fake.state().stop_during_now = Some(f.stop.clone());
        assert_eq!(f.job.call(Trigger::Timer).await.unwrap(), None);
        assert_eq!(f.calls(), 0);
    }
}
