//! The one writer for the joined saved dispatch state.

use super::{StopPart, StopReporter};
use std::{
    collections::HashMap,
    future::Future,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, AtomicU64, Ordering::SeqCst},
    },
    time::Duration,
};

use async_trait::async_trait;
use futures::future::BoxFuture;
use orch_core::store::{self, StoreError};
use tokio::{
    sync::{OwnedMutexGuard, oneshot, watch},
    task::JoinHandle,
    time::Instant,
};

use crate::joined_controls::{
    Answer, Book, BookLines, Controls, DRAIN_BOUND, LineEnd, Sample, SaveEnd, Seen, SetRefusal,
    Setting, Ticket, TicketKind,
};

/// The bound of one observer's watching (controls 6.2). It ends no save and
/// no debt. A save that storage has not ended within it gives up the claim
/// gate and stays the one attempt until its end is known (3.2 point 5).
pub(super) const ANSWER_BOUND: Duration = Duration::from_secs(10);
/// The pause after a failed save or refresh, doubled up to the longest.
const FIRST_PAUSE: Duration = Duration::from_millis(250);
const LONGEST_PAUSE: Duration = Duration::from_secs(5);

/// The coordinator's claim gate. A save holds it, so that no claim reads
/// the row before the save and commits after it (R44).
pub(super) type ClaimGate = Arc<dyn Fn() -> BoxFuture<'static, OwnedMutexGuard<()>> + Send + Sync>;

/// What one observer gets: the book's answer, and the error of its own
/// save or refresh if that is what ended the watching.
pub(super) type Told = (Answer, Option<StoreError>);

/// How a presentation ended, with the error that said so.
pub(super) type Ended = (SaveEnd, Option<StoreError>);

/// The proven state to publish to the claim provider.
#[derive(Clone, Copy)]
pub(super) struct SettledSwitch {
    pub(super) enabled: bool,
    pub(super) revision: u64,
}

/// Who chose the value of this start. An automatic start keeps the origin
/// saved beside the switch and an explicit one clears it (R44).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StartChoice {
    Automatic,
    Explicit,
}

/// The composer activates only after it has installed the prepared transport.
#[derive(Clone, Copy)]
pub(super) enum Activation {
    Standalone,
    Composer,
}

/// What the start's own save leaves the build with (rule 3).
pub(super) enum Installed {
    /// Set zero is durable, or Stop or a loss refused it before it was
    /// entered: the writer serves.
    Serving(SwitchWriter),
    /// Set zero ended with a failure of storage: the build has failed.
    Failed(StoreError),
    /// Set zero was entered and `cut` came first: the build has not returned,
    /// and this keeps the attempt.
    Outstanding(Box<OutstandingSave>),
    /// Set zero was entered and its call ended without proving an effect: the
    /// build has not returned. The ticket stays in the book, and this keeps
    /// the writer. The error is the diagnostic and proves no rollback.
    Undecided(Box<OutstandingSave>, StoreError),
}

/// The custody of a start's save with no known end or effect. Dropping it
/// gives up the writer, and with it any wait for that end.
pub(super) struct OutstandingSave {
    writer: Writer,
}

impl OutstandingSave {
    /// The book's stop lines while the attempt is kept.
    pub(super) fn lines(&self) -> BookLines {
        self.writer.shared.lines()
    }
}

/// How many of the saved switch's stop lines did not end done.
pub(super) fn unresolved(lines: BookLines) -> usize {
    usize::from(lines.owed_off != Some(LineEnd::Done))
        + usize::from(lines.save_in_flight != Some(LineEnd::Done))
}

/// The start's error where storage gave none.
fn unsettled() -> StoreError {
    StoreError::Backend(orch_core::Error::other(
        "the start's dispatch save did not settle",
    ))
}

/// The storage side of the writer.
#[async_trait]
pub(super) trait SwitchPort: Send + Sync + 'static {
    /// Present `value` once, asking `enter` inside the transaction.
    /// `keep_origin` leaves the saved origin as it is.
    async fn present(
        &self,
        value: bool,
        keep_origin: bool,
        enter: Box<dyn FnOnce() -> bool + Send>,
    ) -> Ended;

    /// Sync a committed `on` again without presenting another replacement.
    async fn sync_on(&self, enter: Box<dyn FnOnce() -> bool + Send>) -> Ended;

    /// Publish the settled row for future selections.
    async fn refresh(&self, saved: SettledSwitch) -> store::Result<()>;
}

struct Watcher {
    deadline: Instant,
    failure: Option<StoreError>,
    reply: oneshot::Sender<Told>,
}

struct Shared {
    controls: Arc<Controls>,
    /// Taken under the book's lock only.
    watchers: Mutex<HashMap<u64, Watcher>>,
    /// Counts the sets and stops that the writer has to look at.
    wake: watch::Sender<u64>,
    /// The number of the newest admitted set.
    newest: AtomicU64,
    /// The writer task ended unexpectedly.
    dead: AtomicBool,
    /// Taken under the book lock when the debt first has a final end.
    debt_reporter: Mutex<Option<StopReporter>>,
}

impl Shared {
    /// One book step, which then gives each answer it made to its observer.
    fn step<T>(&self, step: impl FnOnce(&mut Book, Seen, &mut HashMap<u64, Watcher>) -> T) -> T {
        let (out, debt) = self.controls.step(|book, seen| {
            let mut watchers = self.watchers.lock().unwrap_or_else(PoisonError::into_inner);
            let out = step(book, seen, &mut watchers);
            for answer in book.take_answers() {
                if let Some(watcher) = watchers.remove(&answer.number) {
                    let _ = watcher.reply.send((answer, watcher.failure));
                }
            }
            let debt = if seen.t0().is_some() {
                let mut reporter = self
                    .debt_reporter
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if reporter.is_some() {
                    book.lines(false, seen).owed_off.map(|end| {
                        (
                            reporter.take().expect("debt reporter is installed"),
                            end,
                            seen.now(),
                        )
                    })
                } else {
                    None
                }
            } else {
                None
            };
            (out, debt)
        });
        if let Some((report, end, at)) = debt {
            report(StopPart::OwedOff, end, at);
        }
        out
    }

    /// Expire a pending watch before a late end can change its certainty.
    /// The writer still records the end and settles any debt in this step.
    fn settle(
        &self,
        number: u64,
        failure: Option<StoreError>,
        settle: impl FnOnce(&mut Book, Seen),
    ) {
        self.step(|book, seen, watchers| {
            if let Some(watcher) = watchers.get_mut(&number) {
                if Instant::from_std(seen.now()) >= watcher.deadline {
                    book.expire(number, seen);
                } else {
                    watcher.failure = failure;
                }
            }
            settle(book, seen);
        });
    }

    /// The stop lines of a book whose start's build has returned.
    fn lines(&self) -> BookLines {
        self.step(|book, seen, _| book.lines(false, seen))
    }

    fn wake(&self) {
        self.wake
            .send_modify(|count| *count = count.wrapping_add(1));
    }

    /// Returns at the end of an admitted stop's drain, also for a stop that
    /// reached only the fences, as one during the build.
    async fn cut(&self) {
        self.controls.fences().stopped().await;
        match self.controls.fences().t0() {
            Some(t0) => tokio::time::sleep_until(Instant::from_std(t0 + DRAIN_BOUND)).await,
            None => std::future::pending().await,
        }
    }

    /// `work`, or `None` when `limit` or the cut of a stop comes first.
    async fn before_cut<F: Future + Unpin>(
        &self,
        work: &mut F,
        limit: Option<Duration>,
    ) -> Option<F::Output> {
        let limit = async {
            match limit {
                Some(limit) => tokio::time::sleep(limit).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            output = work => Some(output),
            () = self.cut() => None,
            () = limit => None,
        }
    }

    /// The claim gate, or `None` at the cut of a stop.
    async fn held(&self, gate: &ClaimGate) -> Option<OwnedMutexGuard<()>> {
        let mut claim = gate();
        self.before_cut(&mut claim, None).await
    }

    /// Release observers without changing the order of real requests.
    fn end_observations(&self) {
        self.dead.store(true, SeqCst);
        self.step(|book, seen, watchers| {
            book.switch_writer_ended(seen);
            let watched: Vec<u64> = watchers.keys().copied().collect();
            for number in watched {
                book.expire(number, seen);
            }
        });
    }
}

/// Ends the watching of an observer that goes away.
struct Watching {
    shared: Arc<Shared>,
    number: u64,
}

impl Drop for Watching {
    fn drop(&mut self) {
        self.shared.step(|book, seen, watchers| {
            book.lose_observer(self.number, seen);
            watchers.remove(&self.number);
        });
    }
}

/// Releases observers unless the writer ended normally.
struct Alive {
    shared: Arc<Shared>,
    ended: bool,
}

impl Drop for Alive {
    fn drop(&mut self) {
        if !self.ended {
            self.shared.end_observations();
        }
    }
}

/// The one switch writer of a runtime and its `dispatch.set` entry.
pub(super) struct SwitchWriter {
    shared: Arc<Shared>,
    task: tokio::sync::Mutex<Option<JoinHandle<()>>>,
}

impl SwitchWriter {
    /// The build presents set zero, then hands the book and pending work to
    /// the one writer. The supplied controls already see Stop and ownership.
    /// The build stays outstanding while its own save is entered, up to the
    /// cut of a stop; the claim gate is free from the observation bound on.
    pub(super) async fn install(
        controls: Arc<Controls>,
        port: Arc<dyn SwitchPort>,
        gate: ClaimGate,
        initial: Setting,
        choice: StartChoice,
        activation: Activation,
    ) -> Installed {
        let mut writer = Writer::new(controls, port, gate);
        writer.keep_origin = choice == StartChoice::Automatic;
        if !writer
            .shared
            .step(|book, seen, _| book.start_decision(initial, seen))
        {
            return Installed::Failed(StoreError::Backend(orch_core::Error::other(
                "the dispatch book already has a startup decision",
            )));
        }
        writer.present().await;
        if let Some(pending) = writer.pending.take() {
            writer.await_end(pending).await;
        }
        if writer.pending.is_some() {
            return Installed::Outstanding(Box::new(OutstandingSave { writer }));
        }
        // The book alone says whether the end settled the entered ticket.
        let undecided = writer
            .shared
            .step(|book, _, _| book.ticket().is_some_and(|ticket| ticket.entered));
        match writer.start_failure.take() {
            failure if undecided => Installed::Undecided(
                Box::new(OutstandingSave { writer }),
                failure.unwrap_or_else(unsettled),
            ),
            Some(error) => Installed::Failed(error),
            None => Installed::Serving(Self::start(writer, activation)),
        }
    }

    fn start(writer: Writer, activation: Activation) -> Self {
        let shared = writer.shared.clone();
        if matches!(activation, Activation::Standalone) {
            shared.step(|book, seen, _| book.activate(seen));
        }
        let alive = Alive {
            shared: shared.clone(),
            ended: false,
        };
        let task = tokio::spawn(async move {
            // The whole guard, so that an unwind drops it.
            let mut alive = alive;
            writer.run().await;
            alive.ended = true;
        });
        Self {
            shared,
            task: tokio::sync::Mutex::new(Some(task)),
        }
    }

    /// Admit one set and watch it for at most [`ANSWER_BOUND`]. The writer
    /// owns the save, also when this future is dropped.
    pub(super) fn set(
        &self,
        value: Setting,
    ) -> impl Future<Output = Result<Told, SetRefusal>> + Send + 'static + use<> {
        let shared = &self.shared;
        let admitted = shared
            .step(|book, seen, watchers| {
                let now = Instant::from_std(seen.now());
                // After admission the book can answer older sets as replaced.
                // Expire their overdue observations while they are still current.
                for (&number, watcher) in watchers.iter() {
                    if now >= watcher.deadline {
                        book.expire(number, seen);
                    }
                }
                let number = book.admit_set(value, seen)?;
                let deadline = now + ANSWER_BOUND;
                shared.newest.store(number, SeqCst);
                let (reply, told) = oneshot::channel();
                watchers.insert(
                    number,
                    Watcher {
                        deadline,
                        failure: None,
                        reply,
                    },
                );
                Ok((number, told, deadline))
            })
            .map(|(number, told, deadline)| {
                let watching = Watching {
                    shared: shared.clone(),
                    number,
                };
                shared.wake();
                (watching, told, deadline)
            });
        async move {
            let (watching, mut told, deadline) = admitted?;
            let shared = &watching.shared;
            let deadline = if shared.dead.load(SeqCst) {
                Instant::now()
            } else {
                deadline
            };
            let told = tokio::select! {
                biased;
                told = &mut told => told,
                () = tokio::time::sleep_until(deadline) => {
                    shared.step(|book, seen, _| book.expire(watching.number, seen));
                    told.await
                }
            };
            Ok(told.expect("the book answers every set it watches"))
        }
    }

    pub(super) fn sample(&self) -> Sample {
        self.shared.step(|book, seen, _| book.sample(seen))
    }

    /// Publish the stop's T0, seal the book and wake the writer. The first
    /// time stands. It saves nothing by itself.
    pub(super) fn stop(&self, admitted: Instant) {
        self.shared
            .controls
            .fences()
            .publish_stop(admitted.into_std());
        self.shared.step(|book, seen, _| book.seal(seen));
        self.shared.wake();
    }

    /// Watch the debt from Stop admission through its final book transition.
    /// The writer's join and the claim gate are independent of this notice.
    pub(super) fn observe_debt(&self, report: StopReporter) {
        self.shared.step(|_, _, _| {
            *self
                .shared
                .debt_reporter
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(report);
        });
    }

    /// Wait for the writer: it ends once it owes nothing it can still do,
    /// and at the latest at the cut of the stop.
    pub(super) async fn join(&self) {
        self.stop(Instant::now());
        let mut task = self.task.lock().await;
        // By reference, so that a dropped caller leaves the join here.
        if let Some(running) = task.as_mut() {
            // A writer that panicked has already released its observers.
            let _ = running.await;
            *task = None;
        }
    }

    /// The book's stop lines as they stand.
    pub(super) fn lines(&self) -> BookLines {
        self.shared.lines()
    }

    #[cfg(test)]
    pub(super) fn owes_off(&self) -> bool {
        self.shared.step(|book, _, _| book.owed_off().is_some())
    }
}

impl Drop for SwitchWriter {
    /// An owner dropped with no stop must not keep storage open.
    fn drop(&mut self) {
        if let Some(task) = self.task.get_mut().take() {
            task.abort();
        }
    }
}

/// What one look for work did.
enum Chosen {
    /// A choice was presented, or the cut came before one.
    Work,
    /// The book had nothing to present. `stopped` is what that same step saw.
    Nothing { stopped: bool },
}

/// The one attempt whose end storage has not said yet.
struct Pending {
    ticket: Ticket,
    save: BoxFuture<'static, Ended>,
}

struct Writer {
    shared: Arc<Shared>,
    /// Marked seen just before a choice, so that what comes after it wakes.
    woken: watch::Receiver<u64>,
    port: Arc<dyn SwitchPort>,
    gate: ClaimGate,
    pending: Option<Pending>,
    /// A durable newest set whose refresh failed.
    unrefreshed: Option<(u64, SettledSwitch)>,
    /// Before the next retry; zero after a success.
    pause: Duration,
    /// Whether set zero keeps the saved origin.
    keep_origin: bool,
    /// Why the start's own save failed, if it did.
    start_failure: Option<StoreError>,
    /// Runs once, between an empty choice and what the writer does about it.
    #[cfg(test)]
    after_empty_choice: Option<EmptyChoiceHook>,
}

/// A test's step between an empty choice and what the writer does about it.
#[cfg(test)]
type EmptyChoiceHook = Box<dyn FnOnce(&Shared) + Send>;

impl Writer {
    fn new(controls: Arc<Controls>, port: Arc<dyn SwitchPort>, gate: ClaimGate) -> Self {
        let shared = Arc::new(Shared {
            controls,
            watchers: Mutex::default(),
            wake: watch::Sender::new(0),
            newest: AtomicU64::new(0),
            dead: AtomicBool::new(false),
            debt_reporter: Mutex::default(),
        });
        Self {
            woken: shared.wake.subscribe(),
            shared,
            port,
            gate,
            pending: None,
            unrefreshed: None,
            pause: Duration::ZERO,
            keep_origin: false,
            start_failure: None,
            #[cfg(test)]
            after_empty_choice: None,
        }
    }

    async fn run(mut self) {
        loop {
            let (sealed, past_cut) = self.shared.step(|book, seen, _| {
                // Applies a pending seal or loss.
                book.sample(seen);
                (seen.t0().is_some(), seen.past_cut())
            });
            if past_cut {
                return;
            }
            if let Some(pending) = self.pending.take() {
                self.await_end(pending).await;
            } else if let Some((number, revision)) = self.unrefreshed {
                if sealed || number != self.shared.newest.load(SeqCst) {
                    self.unrefreshed = None;
                    continue;
                }
                self.paused().await;
                self.woken.borrow_and_update();
                if number == self.shared.newest.load(SeqCst)
                    && let Some(_held) = self.shared.held(&self.gate).await
                {
                    self.refresh(number, revision).await;
                }
            } else {
                self.paused().await;
                match self.present().await {
                    Chosen::Work => {}
                    // The choice and the sight of T0 are one book step: a set
                    // admitted before it was in front of this choice, and none
                    // is admitted after it.
                    Chosen::Nothing { stopped: true } => return,
                    Chosen::Nothing { stopped: false } => self.wait().await,
                }
            }
        }
    }

    /// Until a set or a stop that no choice has seen.
    async fn wait(&mut self) {
        // The sender lives in `shared`, which this writer holds.
        let _ = self.woken.changed().await;
    }

    /// The growing pause, cut short by a new set, a stop or its cut.
    async fn paused(&mut self) {
        if self.pause.is_zero() {
            return;
        }
        let shared = self.shared.clone();
        let mut pause = Box::pin(tokio::time::sleep(self.pause));
        tokio::select! {
            _ = shared.before_cut(&mut pause, None) => {}
            () = self.wait() => {}
        }
    }

    fn lengthen(&mut self) {
        self.pause = (self.pause * 2).clamp(FIRST_PAUSE, LONGEST_PAUSE);
    }

    /// Choose under the claim gate and present the choice.
    async fn present(&mut self) -> Chosen {
        let Some(held) = self.shared.held(&self.gate).await else {
            return Chosen::Work;
        };
        self.woken.borrow_and_update();
        let (ticket, stopped) = self
            .shared
            .step(|book, seen, _| (book.pick(seen), seen.t0().is_some()));
        let Some(ticket) = ticket else {
            #[cfg(test)]
            if let Some(hook) = self.after_empty_choice.take() {
                hook(&self.shared);
            }
            return Chosen::Nothing { stopped };
        };
        let controls = self.shared.controls.clone();
        let serial = ticket.serial;
        let enter = Box::new(move || controls.step(|book, seen| book.enter(serial, seen)));
        let port = self.port.clone();
        let value = ticket.value == Setting::On;
        // Only the start's own value keeps an origin: every set is explicit.
        let keep_origin = ticket.number == 0 && self.keep_origin;
        let mut save: BoxFuture<'static, Ended> = Box::pin(async move {
            if ticket.kind == TicketKind::Retry {
                port.sync_on(enter).await
            } else {
                port.present(value, keep_origin, enter).await
            }
        });
        match self.shared.before_cut(&mut save, Some(ANSWER_BOUND)).await {
            Some(ended) => self.settle(ticket, ended, true).await,
            None => {
                // Undecided: the gate is given up and the attempt stays.
                self.pending = Some(Pending { ticket, save });
            }
        }
        drop(held);
        Chosen::Work
    }

    /// The late end of the one attempt. At the cut the wait ends and the
    /// attempt stays, its end unknown.
    async fn await_end(&mut self, mut pending: Pending) {
        let Some(ended) = self.shared.before_cut(&mut pending.save, None).await else {
            self.pending = Some(pending);
            return;
        };
        // Record immediately; only the provider refresh needs the gate.
        self.settle(pending.ticket, ended, false).await;
    }

    async fn settle(&mut self, ticket: Ticket, (end, mut failure): Ended, gate_held: bool) {
        let storage_failed = failure.is_some();
        // The start has no observer: its error decides the build. A refusal
        // that carries none came from Stop or a loss and fails nothing.
        let refused = end == SaveEnd::NotEntered && !storage_failed;
        if ticket.number == 0 && !matches!(end, SaveEnd::Durable { .. }) && !refused {
            self.start_failure = Some(failure.take().unwrap_or_else(unsettled));
        }
        self.shared.settle(ticket.number, failure, |book, seen| {
            book.end(ticket.serial, end, seen);
        });
        match end {
            SaveEnd::Durable { revision } => {
                self.pause = Duration::ZERO;
                if ticket.number == self.shared.newest.load(SeqCst) {
                    let saved = SettledSwitch {
                        enabled: ticket.value == Setting::On,
                        revision,
                    };
                    if gate_held {
                        self.refresh(ticket.number, saved).await;
                    } else {
                        self.unrefreshed = Some((ticket.number, saved));
                    }
                }
            }
            SaveEnd::NotEntered if !storage_failed => {}
            _ => self.lengthen(),
        }
    }

    /// The refresh of the durable newest set, under the held gate.
    async fn refresh(&mut self, number: u64, saved: SettledSwitch) {
        let current = self.shared.step(|book, seen, _| {
            book.sample(seen);
            seen.fresh() && number == self.shared.newest.load(SeqCst)
        });
        if !current {
            self.unrefreshed = None;
            return;
        }
        let port = self.port.clone();
        let mut read: BoxFuture<'static, store::Result<()>> =
            Box::pin(async move { port.refresh(saved).await });
        let read = self.shared.before_cut(&mut read, Some(ANSWER_BOUND)).await;
        let refreshed = matches!(read, Some(Ok(())));
        let failure = read.and_then(Result::err);
        self.shared.settle(number, failure, |book, seen| {
            book.refreshed(number, refreshed.then_some(saved.revision), seen);
        });
        if refreshed {
            self.unrefreshed = None;
            self.pause = Duration::ZERO;
        } else {
            self.unrefreshed = Some((number, saved));
            self.lengthen();
        }
    }
}

/// Invented work only: a scripted or a temporary store, a plain claim gate
/// and no dispatch.
#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use super::*;
    use crate::joined_controls::{Cause, Certainty, ErrorClass};

    enum Save {
        Ends(SaveEnd),
        Waits(oneshot::Receiver<SaveEnd>),
        /// Storage answers at this instant.
        At(Instant, SaveEnd),
        Panics,
    }

    const DURABLE: SaveEnd = SaveEnd::Durable { revision: 1 };
    const NOTHING_WRITTEN: SaveEnd = SaveEnd::NotCommitted {
        class: ErrorClass::NotExecuted,
    };

    /// A port that ends each presentation as scripted, then durably.
    #[derive(Default)]
    struct Script {
        saves: Mutex<VecDeque<Save>>,
        refreshes: Mutex<VecDeque<bool>>,
        refresh_hold: Mutex<Option<oneshot::Receiver<()>>>,
        presented: Mutex<Vec<(bool, Instant)>>,
        /// For each presentation, whether it keeps the saved origin.
        kept: Mutex<Vec<bool>>,
        /// A stop that storage sees before it asks to enter.
        stop_before_enter: Mutex<Option<Arc<Controls>>>,
        syncs: AtomicU64,
    }

    impl Script {
        fn values(&self) -> Vec<bool> {
            let presented = self.presented.lock().expect("presented values");
            presented.iter().map(|(value, _)| *value).collect()
        }

        async fn end(&self) -> Ended {
            let next = self.saves.lock().expect("scripted saves").pop_front();
            let end = match next.unwrap_or(Save::Ends(DURABLE)) {
                Save::Ends(end) => end,
                Save::Waits(end) => end.await.expect("the test ends the save"),
                Save::At(at, end) => {
                    tokio::time::sleep_until(at).await;
                    end
                }
                Save::Panics => panic!("scripted writer failure"),
            };
            let error = (!matches!(end, SaveEnd::Durable { .. })).then(failed);
            (end, error)
        }
    }

    fn failed() -> StoreError {
        StoreError::Backend(orch_core::Error::other("scripted failure"))
    }

    #[async_trait]
    impl SwitchPort for Script {
        async fn present(
            &self,
            value: bool,
            keep_origin: bool,
            enter: Box<dyn FnOnce() -> bool + Send>,
        ) -> Ended {
            let stop = self.stop_before_enter.lock().expect("scripted stop").take();
            if let Some(controls) = stop {
                controls.fences().publish_stop(Instant::now().into_std());
            }
            if !enter() {
                return (SaveEnd::NotEntered, None);
            }
            self.kept.lock().expect("origin choices").push(keep_origin);
            self.presented
                .lock()
                .expect("presented values")
                .push((value, Instant::now()));
            self.end().await
        }

        async fn sync_on(&self, enter: Box<dyn FnOnce() -> bool + Send>) -> Ended {
            if !enter() {
                return (SaveEnd::NotEntered, None);
            }
            self.syncs.fetch_add(1, SeqCst);
            self.end().await
        }

        async fn refresh(&self, _: SettledSwitch) -> store::Result<()> {
            let hold = self.refresh_hold.lock().expect("refresh hold").take();
            if let Some(hold) = hold {
                hold.await.expect("the test releases the refresh");
            }
            let next = self
                .refreshes
                .lock()
                .expect("scripted refreshes")
                .pop_front();
            if next.unwrap_or(true) {
                Ok(())
            } else {
                Err(failed())
            }
        }
    }

    struct Rig {
        writer: Arc<SwitchWriter>,
        port: Arc<Script>,
        gate: Arc<tokio::sync::Mutex<()>>,
    }

    fn rig(saves: impl IntoIterator<Item = Save>) -> Rig {
        let port = Arc::new(Script::default());
        port.saves.lock().expect("scripted saves").extend(saves);
        let gate = Arc::new(tokio::sync::Mutex::new(()));
        let claims = gate.clone();
        let writer = Arc::new(SwitchWriter::start(
            Writer::new(
                Arc::new(Controls::new(|| Instant::now().into_std())),
                port.clone(),
                Arc::new(move || Box::pin(claims.clone().lock_owned())),
            ),
            Activation::Standalone,
        ));
        Rig { writer, port, gate }
    }

    impl Rig {
        fn ask(&self, value: Setting) -> JoinHandle<Result<Told, SetRefusal>> {
            let writer = self.writer.clone();
            tokio::spawn(async move { writer.set(value).await })
        }

        /// The answer of one set: its cause, its certainty and the latch.
        async fn set(&self, value: Setting) -> (Cause, Certainty, bool) {
            told(self.writer.set(value).await)
        }

        fn latch(&self) -> bool {
            self.writer
                .shared
                .step(|book, seen, _| book.sample(seen).dispatch_on)
        }
    }

    fn told(end: Result<Told, SetRefusal>) -> (Cause, Certainty, bool) {
        let (answer, _) = end.expect("an admitted set");
        (answer.cause, answer.certainty, answer.sample.dispatch_on)
    }

    /// Let every task that can run do so; time is paused.
    async fn idle() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_an_unpolled_switch_reply_leaves_its_off_with_the_writer() {
        let rig = rig([]);
        let reply = rig.writer.set(Setting::Off);
        assert_eq!(rig.writer.shared.newest.load(SeqCst), 1);
        drop(reply);
        assert!(
            rig.writer
                .shared
                .watchers
                .lock()
                .expect("watchers")
                .is_empty()
        );

        idle().await;
        assert_eq!(rig.port.values(), [false]);
        assert!(!rig.writer.owes_off());
        rig.writer.join().await;
    }

    #[tokio::test(start_paused = true)]
    async fn an_entered_off_answers_unknown_if_its_writer_is_lost_before_reply_poll() {
        let (_end, save) = oneshot::channel();
        let rig = rig([Save::Waits(save)]);
        let reply = rig.writer.set(Setting::Off);
        idle().await;
        assert_eq!(rig.port.values(), [false]);

        let writer = rig
            .writer
            .task
            .lock()
            .await
            .take()
            .expect("installed writer");
        writer.abort();
        assert!(
            writer
                .await
                .expect_err("the writer was lost")
                .is_cancelled()
        );
        assert_eq!(
            told(reply.await),
            (Cause::TimedOut, Certainty::Unknown, false)
        );
        assert!(rig.writer.owes_off());
    }

    #[tokio::test(start_paused = true)]
    async fn a_never_polled_reply_times_out_before_an_off_blocked_past_admission_deadline() {
        let rig = rig([]);
        let claim = rig.gate.lock().await;
        let reply = rig.writer.set(Setting::Off);
        tokio::time::advance(ANSWER_BOUND + Duration::from_millis(1)).await;
        assert!(rig.writer.owes_off());
        assert!(rig.port.values().is_empty());

        drop(claim);
        idle().await;
        assert_eq!(rig.port.values(), [false]);
        assert!(!rig.writer.owes_off(), "the durable off settled");
        assert_eq!(
            told(reply.await),
            (Cause::TimedOut, Certainty::Unknown, false)
        );
        rig.writer.join().await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_resumed_reply_times_out_when_the_entered_off_ends_after_its_deadline() {
        let (end, save) = oneshot::channel();
        let rig = rig([Save::Waits(save)]);
        let admitted = Instant::now();
        let mut reply = Box::pin(rig.writer.set(Setting::Off));
        assert!(futures::poll!(&mut reply).is_pending());
        idle().await;
        assert_eq!(rig.port.values(), [false]);
        tokio::time::sleep_until(admitted + ANSWER_BOUND + Duration::from_millis(1)).await;
        assert!(rig.writer.owes_off());

        end.send(DURABLE).expect("the writer awaits the save");
        idle().await;
        assert!(!rig.writer.owes_off(), "the durable off settled");
        let answer = reply.await.expect("an admitted set");
        assert!(answer.1.is_none());
        assert_eq!(
            told(Ok(answer)),
            (Cause::TimedOut, Certainty::Unknown, false)
        );
        rig.writer.join().await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_timely_durable_off_still_succeeds_if_the_reply_is_polled_late() {
        let (end, save) = oneshot::channel();
        let rig = rig([Save::Waits(save)]);
        let admitted = Instant::now();
        let mut reply = Box::pin(rig.writer.set(Setting::Off));
        assert!(futures::poll!(&mut reply).is_pending());
        idle().await;
        assert!(rig.writer.owes_off());
        end.send(DURABLE).expect("the writer awaits the save");
        idle().await;
        assert!(!rig.writer.owes_off(), "the durable off settled");
        assert!(Instant::now() < admitted + ANSWER_BOUND);

        tokio::time::advance(ANSWER_BOUND).await;
        assert_eq!(told(reply.await), (Cause::OwnEnd, Certainty::Done, false));
        assert_eq!(rig.port.values(), [false]);
        rig.writer.join().await;
    }

    #[tokio::test(start_paused = true)]
    async fn an_off_observer_expires_at_the_deadline_before_its_debt_is_replaced() {
        let rig = rig([]);
        let claim = rig.gate.lock().await;
        let reply = rig.writer.set(Setting::Off);
        tokio::time::advance(ANSWER_BOUND).await;
        assert!(rig.port.values().is_empty());

        let replacement = rig.writer.set(Setting::Off);
        assert_eq!(
            told(reply.await),
            (Cause::TimedOut, Certainty::Unknown, false)
        );
        assert!(rig.writer.owes_off());
        drop(claim);
        assert_eq!(
            told(replacement.await),
            (Cause::OwnEnd, Certainty::Done, false)
        );
        assert_eq!(rig.port.values(), [false]);
        assert!(!rig.writer.owes_off());
        rig.writer.join().await;
    }

    // Hosted only: the scripted writer saves dispatch on. Keep its refresh
    // pending until the replacement is admitted at the chosen clock reading.
    async fn replace_a_durable_unrefreshed_on(
        after_admission: Duration,
        expected: (Cause, Certainty),
    ) {
        let (end, save) = oneshot::channel();
        let rig = rig([Save::Waits(save)]);
        let (release, hold) = oneshot::channel();
        *rig.port.refresh_hold.lock().expect("refresh hold") = Some(hold);
        let admitted = Instant::now();
        let reply = rig.writer.set(Setting::On);
        idle().await;
        assert_eq!(rig.port.values(), [true]);
        tokio::time::advance(Duration::from_secs(1)).await;
        end.send(DURABLE).expect("the writer awaits the save");
        idle().await;
        assert!(
            rig.port
                .refresh_hold
                .lock()
                .expect("refresh hold")
                .is_none()
        );
        assert!(!rig.latch());

        let replaces_at = admitted + after_admission;
        tokio::time::advance(replaces_at - Instant::now()).await;
        assert_eq!(Instant::now(), replaces_at);
        let replacement = rig.writer.set(Setting::Off);
        assert!(rig.writer.owes_off());
        release.send(()).expect("the refresh is still pending");
        assert_eq!(
            told(replacement.await),
            (Cause::OwnEnd, Certainty::Done, false)
        );
        assert!(!rig.writer.owes_off());
        assert_eq!(rig.port.values(), [true, false]);
        tokio::time::advance(Duration::from_millis(2)).await;
        assert!(Instant::now() > admitted + ANSWER_BOUND);
        assert_eq!(told(reply.await), (expected.0, expected.1, false));
        rig.writer.join().await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_durable_unrefreshed_on_times_out_when_replaced_at_or_after_the_deadline() {
        for elapsed in [ANSWER_BOUND, ANSWER_BOUND + Duration::from_millis(1)] {
            replace_a_durable_unrefreshed_on(elapsed, (Cause::TimedOut, Certainty::Unknown)).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_durable_unrefreshed_on_replaced_before_the_deadline_succeeds_when_polled_late() {
        replace_a_durable_unrefreshed_on(
            ANSWER_BOUND - Duration::from_millis(1),
            (Cause::Replaced, Certainty::Done),
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_durable_set_is_done_and_an_equal_value_is_saved_again() {
        let rig = rig([]);
        for value in [Setting::On, Setting::On] {
            assert_eq!(rig.set(value).await, (Cause::OwnEnd, Certainty::Done, true));
        }
        assert_eq!(
            rig.set(Setting::Off).await,
            (Cause::OwnEnd, Certainty::Done, false)
        );
        assert_eq!(rig.port.values(), [true, true, false]);
        assert!(!rig.writer.owes_off());
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_refresh_keeps_the_latch_closed_until_a_retry_succeeds() {
        let rig = rig([]);
        rig.port
            .refreshes
            .lock()
            .expect("scripted refreshes")
            .extend([false, false]);
        let (answer, error) = rig.writer.set(Setting::On).await.expect("admitted");
        assert_eq!(
            (answer.cause, answer.certainty, answer.sample.dispatch_on),
            (Cause::OwnEnd, Certainty::Unknown, false)
        );
        assert!(error.is_some());
        assert!(!rig.latch());
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(rig.latch());
        assert_eq!(rig.port.values(), [true], "the save is not repeated");
    }

    #[tokio::test(start_paused = true)]
    async fn an_off_that_did_not_commit_is_unknown_and_retried_with_a_growing_pause() {
        let rig = rig([Save::Ends(NOTHING_WRITTEN), Save::Ends(NOTHING_WRITTEN)]);
        // E641: the admitted off can still take effect, so not NotExecuted.
        assert_eq!(
            rig.set(Setting::Off).await,
            (Cause::OwnEnd, Certainty::Unknown, false)
        );
        assert!(rig.writer.owes_off());
        tokio::time::sleep(Duration::from_secs(2)).await;
        let presented = rig.port.presented.lock().expect("presented values").clone();
        assert_eq!(presented.len(), 3);
        assert_eq!(presented[1].1 - presented[0].1, FIRST_PAUSE);
        assert_eq!(presented[2].1 - presented[1].1, FIRST_PAUSE * 2);
        assert!(!rig.writer.owes_off());
    }

    #[tokio::test(start_paused = true)]
    async fn an_on_that_did_not_commit_is_not_tried_again() {
        let rig = rig([Save::Ends(NOTHING_WRITTEN)]);
        assert_eq!(
            rig.set(Setting::On).await,
            (Cause::OwnEnd, Certainty::NotExecuted, false)
        );
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(rig.port.values(), [true]);
        assert!(!rig.latch());
    }

    #[tokio::test(start_paused = true)]
    async fn an_unsynced_on_over_an_owed_off_retries_only_its_sync() {
        let rig = rig([Save::Ends(NOTHING_WRITTEN), Save::Ends(SaveEnd::Unsynced)]);
        assert_eq!(rig.set(Setting::Off).await.1, Certainty::Unknown);
        assert_eq!(
            rig.set(Setting::On).await,
            (Cause::OwnEnd, Certainty::Unknown, false)
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(rig.port.values(), [false, true]);
        assert_eq!(rig.port.syncs.load(SeqCst), 1);
        assert!(rig.latch());
        assert!(!rig.writer.owes_off());
    }

    #[tokio::test(start_paused = true)]
    async fn an_unsynced_on_without_older_debt_does_not_retry() {
        let rig = rig([Save::Ends(SaveEnd::Unsynced)]);
        assert_eq!(rig.set(Setting::On).await.1, Certainty::Unknown);
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(rig.port.values(), [true]);
        assert_eq!(rig.port.syncs.load(SeqCst), 0);
        assert!(!rig.latch());
    }

    #[tokio::test(start_paused = true)]
    async fn an_undecided_on_keeps_the_stop_incomplete_without_an_owed_off() {
        let rig = rig([Save::Ends(SaveEnd::Undecided)]);
        assert_eq!(rig.set(Setting::On).await.1, Certainty::Unknown);
        assert!(!rig.writer.owes_off());
        rig.writer.join().await;
        assert_eq!(unresolved(rig.writer.lines()), 1);
        assert_eq!(rig.port.values(), [true]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_undecided_save_frees_the_gate_and_holds_back_every_newer_set() {
        let (end, save) = oneshot::channel();
        let rig = rig([Save::Waits(save)]);
        assert_eq!(rig.set(Setting::Off).await.1, Certainty::Unknown);
        idle().await;
        assert!(rig.gate.try_lock().is_ok(), "the claim gate is free");
        let on = rig.ask(Setting::On);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(rig.port.values(), [false], "nothing newer is presented");
        assert!(rig.writer.owes_off());
        end.send(DURABLE).expect("the writer awaits the save");
        assert_eq!(
            told(on.await.expect("the observer")),
            (Cause::OwnEnd, Certainty::Done, true)
        );
        assert_eq!(rig.port.values(), [false, true]);
        assert!(!rig.writer.owes_off());
    }

    #[tokio::test(start_paused = true)]
    async fn a_save_that_settles_after_its_answer_still_opens_the_latch() {
        let (end, save) = oneshot::channel();
        let rig = rig([Save::Waits(save)]);
        assert_eq!(rig.set(Setting::On).await.1, Certainty::Unknown);
        assert!(!rig.latch());
        end.send(DURABLE).expect("the writer awaits the save");
        idle().await;
        assert!(rig.latch());
    }

    #[tokio::test(start_paused = true)]
    async fn a_save_holds_the_claim_gate_and_a_newer_set_replaces_a_waiting_one() {
        let rig = rig([]);
        let claim = rig.gate.clone().lock_owned().await;
        let on = rig.ask(Setting::On);
        idle().await;
        assert!(rig.port.values().is_empty(), "a claim holds the gate");
        let off = rig.ask(Setting::Off);
        assert_eq!(
            told(on.await.expect("the observer")),
            (Cause::Replaced, Certainty::NotExecuted, false)
        );
        drop(claim);
        assert_eq!(
            told(off.await.expect("the observer")),
            (Cause::OwnEnd, Certainty::Done, false)
        );
        assert_eq!(rig.port.values(), [false]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_refuses_new_sets_and_drops_an_on_never_presented() {
        let rig = rig([]);
        let claim = rig.gate.clone().lock_owned().await;
        let on = rig.ask(Setting::On);
        idle().await;
        rig.writer.stop(Instant::now());
        assert_eq!(
            told(on.await.expect("the observer")),
            (Cause::Sealed, Certainty::NotExecuted, false)
        );
        assert_eq!(
            rig.writer.set(Setting::Off).await.expect_err("sealed"),
            SetRefusal::ShuttingDown
        );
        drop(claim);
        rig.writer.join().await;
        assert!(rig.port.values().is_empty());
        assert!(!rig.writer.owes_off(), "a stop alone saves no off");
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_has_an_owed_off_presented_at_once() {
        let rig = rig([Save::Ends(NOTHING_WRITTEN)]);
        assert_eq!(rig.set(Setting::Off).await.1, Certainty::Unknown);
        let from = Instant::now();
        rig.writer.stop(from);
        rig.writer.join().await;
        assert_eq!(rig.port.values(), [false, false]);
        assert!(from.elapsed() < FIRST_PAUSE);
        assert!(!rig.writer.owes_off());
    }

    #[tokio::test(start_paused = true)]
    async fn an_off_storage_cannot_take_is_still_owed_at_the_cut() {
        let rig = rig(std::iter::repeat_with(|| Save::Ends(NOTHING_WRITTEN)).take(64));
        assert_eq!(rig.set(Setting::Off).await.1, Certainty::Unknown);
        let from = Instant::now();
        rig.writer.stop(from);
        rig.writer.join().await;
        assert!(from.elapsed() >= DRAIN_BOUND - LONGEST_PAUSE);
        assert!(from.elapsed() <= DRAIN_BOUND + Duration::from_millis(1));
        assert!(rig.writer.owes_off());
        let presented = rig.port.values().len();
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(rig.port.values().len(), presented);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_gives_up_an_undecided_save_at_the_cut() {
        let (end, save) = oneshot::channel();
        let rig = rig([Save::Waits(save)]);
        let off = rig.ask(Setting::Off);
        idle().await;
        let from = Instant::now();
        rig.writer.stop(from);
        assert_eq!(
            told(off.await.expect("the observer")),
            (Cause::Sealed, Certainty::Unknown, false)
        );
        rig.writer.join().await;
        assert!(from.elapsed() <= DRAIN_BOUND + Duration::from_millis(1));
        assert!(rig.writer.owes_off());
        assert!(end.is_closed(), "the wait is dropped");
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_save_is_never_repeated() {
        let refused = SaveEnd::Refused {
            class: ErrorClass::NotExecuted,
        };
        let rig = rig([Save::Ends(refused)]);
        assert_eq!(rig.set(Setting::Off).await.1, Certainty::NotExecuted);
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(rig.port.values(), [false]);
        assert!(rig.writer.owes_off());
    }

    #[tokio::test(start_paused = true)]
    async fn writer_death_closes_an_open_book_without_an_extra_set() {
        let rig = rig([]);
        assert_eq!(rig.set(Setting::On).await.1, Certainty::Done);
        assert!(rig.latch());
        let task = rig
            .writer
            .task
            .lock()
            .await
            .take()
            .expect("the installed writer");
        task.abort();
        assert!(task.await.expect_err("the writer ended").is_cancelled());
        assert!(!rig.latch());
        assert_eq!(rig.writer.shared.newest.load(SeqCst), 1);
        assert_eq!(rig.set(Setting::On).await.1, Certainty::Unknown);
        assert_eq!(rig.port.values(), [true]);
    }

    #[tokio::test(start_paused = true)]
    async fn pending_loss_wins_before_a_stop_samples_the_admitted_off() {
        let (end, save) = oneshot::channel();
        let rig = rig([Save::Waits(save)]);
        let off = rig.ask(Setting::Off);
        idle().await;
        rig.writer.shared.controls.fences().publish_loss();
        rig.writer.stop(Instant::now());
        assert_eq!(
            told(off.await.expect("the observer")),
            (Cause::OwnershipLost, Certainty::Unknown, false)
        );
        end.send(DURABLE)
            .expect("the entered off still has custody");
        rig.writer.join().await;
        assert_eq!(rig.port.values(), [false]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_writer_that_ends_unexpectedly_closes_the_latch() {
        let rig = rig([Save::Ends(DURABLE), Save::Panics]);
        assert_eq!(
            rig.set(Setting::On).await,
            (Cause::OwnEnd, Certainty::Done, true)
        );
        assert_eq!(rig.set(Setting::Off).await.1, Certainty::Unknown);
        assert_eq!(rig.writer.shared.newest.load(SeqCst), 2);
        let from = Instant::now();
        assert_eq!(
            rig.set(Setting::On).await,
            (Cause::TimedOut, Certainty::Unknown, false)
        );
        assert_eq!(from.elapsed(), Duration::ZERO, "no writer to wait for");
        assert!(!rig.latch());
        assert!(rig.writer.owes_off());
        rig.writer.join().await;
    }

    fn manual_controls() -> Arc<Controls> {
        Arc::new(Controls::new(|| Instant::now().into_std()))
    }

    fn scripted(saves: impl IntoIterator<Item = Save>) -> Arc<Script> {
        let port = Arc::new(Script::default());
        port.saves.lock().expect("scripted saves").extend(saves);
        port
    }

    fn building(
        controls: &Arc<Controls>,
        port: &Arc<Script>,
        gate: &Arc<tokio::sync::Mutex<()>>,
        value: Setting,
        choice: StartChoice,
    ) -> JoinHandle<Installed> {
        let gate = gate.clone();
        let install = SwitchWriter::install(
            controls.clone(),
            port.clone(),
            Arc::new(move || Box::pin(gate.clone().lock_owned())),
            value,
            choice,
            Activation::Standalone,
        );
        tokio::spawn(install)
    }

    async fn installed(
        controls: &Arc<Controls>,
        port: &Arc<Script>,
        value: Setting,
        choice: StartChoice,
    ) -> Installed {
        let gate = Arc::default();
        building(controls, port, &gate, value, choice)
            .await
            .expect("the build task")
    }

    /// Rule 3 point 4: only Stop's refusal of an unentered `on` is no failure.
    #[tokio::test(start_paused = true)]
    async fn a_stop_that_refuses_the_start_save_does_not_fail_the_build() {
        // T0 before the choice, and T0 between the choice and `enter`.
        for before_choice in [true, false] {
            let controls = manual_controls();
            let port = scripted([]);
            if before_choice {
                controls.fences().publish_stop(Instant::now().into_std());
            } else {
                *port.stop_before_enter.lock().expect("scripted stop") = Some(controls.clone());
            }
            let outcome = installed(&controls, &port, Setting::On, StartChoice::Automatic).await;
            let Installed::Serving(writer) = outcome else {
                panic!("a refusal by Stop fails no build: {before_choice}");
            };
            writer.join().await;
            assert!(port.values().is_empty(), "{before_choice}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_save_that_ends_with_a_failure_fails_the_build() {
        for value in [Setting::On, Setting::Off] {
            for end in [
                NOTHING_WRITTEN,
                SaveEnd::Unsynced,
                SaveEnd::Refused {
                    class: ErrorClass::NotExecuted,
                },
            ] {
                let controls = manual_controls();
                let port = scripted([Save::Ends(end)]);
                let outcome = installed(&controls, &port, value, StartChoice::Automatic).await;
                assert!(matches!(outcome, Installed::Failed(_)), "{value:?} {end:?}");
                tokio::time::sleep(Duration::from_secs(60)).await;
                assert_eq!(port.values().len(), 1, "no writer remains to retry");
            }
        }
    }

    /// An end that proves neither a commit nor a rollback is no returned
    /// build: the ticket stays entered and the writer stays in custody.
    #[tokio::test(start_paused = true)]
    async fn an_undecided_start_save_keeps_its_ticket_and_writer_in_custody() {
        for value in [Setting::On, Setting::Off] {
            // An entered ticket cannot prove that it never entered.
            for end in [SaveEnd::Undecided, SaveEnd::NotEntered] {
                let controls = manual_controls();
                let port = scripted([Save::Ends(end)]);
                let from = Instant::now();
                let outcome = installed(&controls, &port, value, StartChoice::Automatic).await;
                let Installed::Undecided(custody, _) = outcome else {
                    panic!("no proven effect: {value:?} {end:?}");
                };
                assert!(from.elapsed() < ANSWER_BOUND, "the answer is not held");
                let entered = || {
                    controls.step(|book, _| {
                        book.ticket()
                            .is_some_and(|ticket| ticket.number == 0 && ticket.entered)
                    })
                };
                assert!(entered(), "{value:?} {end:?}");
                assert_eq!(custody.lines().save_in_flight, None);
                controls.fences().publish_stop(Instant::now().into_std());
                tokio::time::sleep(DRAIN_BOUND + Duration::from_secs(1)).await;
                assert!(entered(), "the same ticket through cut");
                assert_ne!(custody.lines().save_in_flight, Some(LineEnd::Done));
                if value == Setting::Off {
                    assert_ne!(custody.lines().owed_off, Some(LineEnd::Done));
                }
                assert_eq!(port.values().len(), 1, "nothing is presented again");
                assert!(Arc::strong_count(&port) > 1, "custody owns the port");
                drop(custody);
                assert_eq!(Arc::strong_count(&port), 1);
            }
        }
    }

    /// Rule 3 point 7: an entered save keeps the build outstanding.
    #[tokio::test(start_paused = true)]
    async fn an_entered_start_save_keeps_the_build_outstanding_until_its_end_or_cut() {
        for ends in [Some(DURABLE), Some(NOTHING_WRITTEN), None] {
            let controls = manual_controls();
            let (end, save) = oneshot::channel();
            let port = scripted([Save::Waits(save)]);
            let gate = Arc::new(tokio::sync::Mutex::new(()));
            let build = building(&controls, &port, &gate, Setting::On, StartChoice::Automatic);
            tokio::time::sleep(ANSWER_BOUND + Duration::from_secs(1)).await;
            assert!(!build.is_finished(), "{ends:?}");
            assert!(gate.try_lock().is_ok(), "the claim gate is free");
            if let Some(ends) = ends {
                end.send(ends).expect("the build awaits the save");
                let outcome = build.await.expect("the build task");
                match outcome {
                    Installed::Serving(writer) => {
                        assert_eq!(ends, DURABLE);
                        writer.join().await;
                    }
                    Installed::Failed(_) => assert_eq!(ends, NOTHING_WRITTEN),
                    Installed::Outstanding(_) | Installed::Undecided(..) => {
                        panic!("the save has ended: {ends:?}")
                    }
                }
            } else {
                // The composer publishes on the fences alone during a build.
                let from = Instant::now();
                controls.fences().publish_stop(from.into_std());
                let outcome = build.await.expect("the build task");
                assert!(from.elapsed() >= DRAIN_BOUND);
                assert!(from.elapsed() <= DRAIN_BOUND + Duration::from_millis(1));
                let Installed::Outstanding(custody) = outcome else {
                    panic!("an unknown end is not a returned build");
                };
                assert!(!end.is_closed(), "the attempt is kept");
                drop(custody);
                assert!(end.is_closed());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn only_the_start_value_of_an_automatic_start_keeps_the_origin() {
        for (choice, keeps) in [
            (StartChoice::Automatic, true),
            (StartChoice::Explicit, false),
        ] {
            let controls = manual_controls();
            let port = scripted([]);
            let outcome = installed(&controls, &port, Setting::Off, choice).await;
            let Installed::Serving(writer) = outcome else {
                panic!("a durable start: {choice:?}");
            };
            let (answer, _) = writer.set(Setting::Off).await.expect("an explicit set");
            assert_eq!(answer.certainty, Certainty::Done);
            assert_eq!(*port.kept.lock().expect("origin choices"), [keeps, false]);
            writer.join().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_live_replacement_keeps_debt_open_until_settlement() {
        let stuck = SaveEnd::Refused {
            class: ErrorClass::NotExecuted,
        };
        for (settled, debt) in [(DURABLE, LineEnd::Done), (NOTHING_WRITTEN, LineEnd::Failed)] {
            let (end, save) = oneshot::channel();
            let rig = rig([Save::Ends(stuck), Save::Waits(save)]);
            assert_eq!(rig.set(Setting::Off).await.1, Certainty::NotExecuted);
            let replacement = rig.ask(Setting::On);
            idle().await;
            tokio::time::sleep(FIRST_PAUSE).await;
            assert_eq!(rig.port.values(), [false, true], "the replacement entered");
            let (notice, mut notices) = tokio::sync::mpsc::unbounded_channel();
            rig.writer.observe_debt(Arc::new(move |part, end, _| {
                notice
                    .send((part, end))
                    .expect("the test receives the notice");
            }));
            rig.writer.stop(Instant::now());
            assert_eq!(rig.writer.lines().owed_off, None);
            assert!(
                notices.try_recv().is_err(),
                "live replacement is still Open"
            );
            end.send(settled).expect("settle the live replacement");
            assert_eq!(notices.recv().await, Some((StopPart::OwedOff, debt)));
            replacement
                .await
                .expect("join the request")
                .expect("admit On");
            rig.writer.join().await;
            assert!(notices.try_recv().is_err(), "the debt reports once");
        }
    }

    /// Let the real saved-row port enter and commit, then hold its receipt
    /// away from the startup ticket until after cut.
    struct HeldReceipt {
        row: super::super::saved_dispatch::SavedRow,
        committed: Mutex<Option<oneshot::Sender<()>>>,
        release: tokio::sync::Notify,
    }

    #[async_trait]
    impl SwitchPort for HeldReceipt {
        async fn present(
            &self,
            value: bool,
            keep_origin: bool,
            enter: Box<dyn FnOnce() -> bool + Send>,
        ) -> Ended {
            let ended = self.row.present(value, keep_origin, enter).await;
            assert!(matches!(ended.0, SaveEnd::Durable { .. }));
            self.committed
                .lock()
                .expect("receipt handoff")
                .take()
                .expect("one write")
                .send(())
                .expect("observe the commit");
            self.release.notified().await;
            ended
        }

        async fn sync_on(&self, enter: Box<dyn FnOnce() -> bool + Send>) -> Ended {
            self.row.sync_on(enter).await
        }

        async fn refresh(&self, saved: SettledSwitch) -> store::Result<()> {
            self.row.refresh(saved).await
        }
    }

    #[tokio::test]
    async fn a_startup_commit_with_a_held_receipt_earns_no_save_done_at_cut() {
        let invented = super::super::saved_dispatch::tests::Invented::open();
        let controls = manual_controls();
        let (committed, commit) = oneshot::channel();
        let port = Arc::new(HeldReceipt {
            row: invented.port("held-startup-receipt"),
            committed: Mutex::new(Some(committed)),
            release: tokio::sync::Notify::new(),
        });
        let gate = Arc::new(tokio::sync::Mutex::new(()));
        let build = tokio::spawn(SwitchWriter::install(
            controls.clone(),
            port.clone(),
            Arc::new(move || Box::pin(gate.clone().lock_owned())),
            Setting::Off,
            StartChoice::Automatic,
            Activation::Composer,
        ));
        tokio::time::timeout(DRAIN_BOUND, commit)
            .await
            .expect("commit bound")
            .expect("the row committed");
        assert_eq!(invented.saved().await, Some(false));
        let admitted = Instant::now() - DRAIN_BOUND + Duration::from_secs(1);
        controls.fences().publish_stop(admitted.into_std());

        let outcome = tokio::time::timeout(DRAIN_BOUND, build)
            .await
            .expect("cut bound")
            .expect("the build task");
        let Installed::Outstanding(save) = outcome else {
            panic!("an entered save with a hidden receipt stays in custody");
        };
        assert!(controls.step(|book, _| book.ticket().is_some_and(|ticket| ticket.entered)));
        assert_eq!(save.lines().save_in_flight, None);
        assert_eq!(save.lines().owed_off, None);
        let told = super::super::stop_report::tests::Told::default();
        super::super::stop_report::switch(&told.reporter(), Some(save.lines()), true);
        assert!(told.parts().is_empty());
        assert!(
            Arc::strong_count(&port) > 1,
            "the outstanding save owns the port"
        );
        drop(save);
        drop(port);
        invented.close().await;
    }

    /// Rule 5: the line open at `cut` stays open, also when the reply and the
    /// cut wake the writer together and the reply is taken first.
    #[tokio::test(start_paused = true)]
    async fn an_end_that_wakes_with_the_cut_earns_the_stop_nothing() {
        let millisecond = Duration::from_millis(1);
        for (after, open, owed) in [
            (DRAIN_BOUND - millisecond, 0, false),
            (DRAIN_BOUND, 2, false),
            (DRAIN_BOUND + millisecond, 2, true),
        ] {
            let from = Instant::now();
            let rig = rig([Save::At(from + after, DURABLE)]);
            let off = rig.ask(Setting::Off);
            idle().await;
            rig.writer.stop(from);
            rig.writer.join().await;
            assert_eq!(unresolved(rig.writer.lines()), open, "{after:?}");
            assert_eq!(rig.writer.owes_off(), owed, "{after:?}");
            off.await.expect("the observer").expect("an admitted set");
        }
    }

    /// An `off` admitted after the writer found nothing, and before the stop,
    /// is saved: the witness is the stored row.
    #[tokio::test]
    async fn an_off_admitted_after_an_empty_choice_is_saved_before_the_stop() {
        let invented = super::super::saved_dispatch::tests::Invented::open();
        let port = invented.port("empty-choice-proof");
        let gate = Arc::new(tokio::sync::Mutex::new(()));
        let mut writer = Writer::new(
            manual_controls(),
            Arc::new(port),
            Arc::new(move || Box::pin(gate.clone().lock_owned())),
        );
        assert!(
            writer
                .shared
                .step(|book, seen, _| book.start_decision(Setting::On, seen))
        );
        writer.present().await;
        assert_eq!(invented.saved().await, Some(true));
        writer.after_empty_choice = Some(Box::new(|shared: &Shared| {
            let number = shared
                .step(|book, seen, _| book.admit_set(Setting::Off, seen))
                .expect("admit the off before the stop");
            shared.newest.store(number, SeqCst);
            shared
                .controls
                .fences()
                .publish_stop(Instant::now().into_std());
            shared.step(|book, seen, _| book.seal(seen));
            shared.wake();
        }));
        let writer = SwitchWriter::start(writer, Activation::Standalone);
        // Without `join`, which would publish a stop of its own.
        let task = writer.task.lock().await.take().expect("the writer task");
        task.await.expect("the writer ends after the stop");
        assert_eq!(invented.saved().await, Some(false));
        assert!(!writer.owes_off());
        drop(writer);
        invented.close().await;
    }
}
