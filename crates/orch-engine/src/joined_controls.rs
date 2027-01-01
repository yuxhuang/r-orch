//! Pure rules of the joined daemon's `dispatch.*` and stop controls: the two
//! one-way values every step reads, and the order book. The book holds the
//! order of `dispatch.set` requests and their save tickets, the certainty of
//! each answer, final admission of a start, the second permission `go`, the
//! effect log of a launch and the `until_terminal` batch.
//!
//! Every step is synchronous and does no input or output. The book is a leaf
//! lock of the caller: nothing here waits for anything. Nothing is wired to
//! it, so it releases no hold and gives out no work.
//!
//! [`Controls`], [`Launch`] and [`Start`] are how a starting route would hold
//! the book: no production path makes them.
//!
//! Rule numbers in the comments are those of the controls contract: 1 the
//! sampling rule of `dispatch.set`, 2 admission of Stop, 3 the start's own
//! save, 5 when a stop line is final.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use orch_core::remote::{RemoteExecuteHandle, RemoteSubmit};
use orch_core::store::StoreError;
use tokio_util::sync::CancellationToken;

/// The end of a stop's drain, counted from T0 (R139, E868): one second after the
/// kill that ends the 10 s grace of a process that ignored TERM. The native stop,
/// the stop ledger, the switch writer and the parking of a begun build all use
/// this one value.
pub const DRAIN_BOUND: Duration = Duration::from_secs(11);

/// The two one-way values every step reads: T0, the admission of Stop, and the
/// loss of ownership. Neither needs a lock, so a stalled lock holder cannot
/// delay a stop (rule 2).
#[derive(Debug)]
pub struct Fences {
    origin: Instant,
    /// Nanoseconds from `origin` to T0, plus one. Zero while no stop is
    /// admitted.
    t0: AtomicU64,
    lost: AtomicBool,
    /// Cancelled after T0 is stored, for a waiter that has no step to take.
    stopped: CancellationToken,
}

impl Fences {
    /// `origin` is a reading of the monotonic clock taken before any stop.
    pub fn new(origin: Instant) -> Self {
        Self {
            origin,
            t0: AtomicU64::new(0),
            lost: AtomicBool::new(false),
            stopped: CancellationToken::new(),
        }
    }

    /// Admits Stop. Only the first publication sets T0; answers whether this
    /// one did.
    pub fn publish_stop(&self, now: Instant) -> bool {
        let since = now.saturating_duration_since(self.origin).as_nanos();
        let stored = u64::try_from(since).unwrap_or(u64::MAX - 1) + 1;
        let first = self.t0.compare_exchange(0, stored, SeqCst, SeqCst).is_ok();
        if first {
            self.stopped.cancel();
        }
        first
    }

    /// Returns once T0 is published, whoever published it.
    pub(crate) async fn stopped(&self) {
        self.stopped.cancelled().await;
    }

    /// Records that ownership is lost. The publisher calls this first and
    /// [`Fences::publish_stop`] after it: from here on every fresh permission
    /// is refused, also while T0 is still missing.
    pub fn publish_loss(&self) {
        self.lost.store(true, SeqCst);
    }

    /// T0, without a lock.
    pub fn t0(&self) -> Option<Instant> {
        match self.t0.load(SeqCst) {
            0 => None,
            stored => Some(self.origin + Duration::from_nanos(stored - 1)),
        }
    }

    /// One ordered observation for one step, taken after the step has its
    /// lock: T0 first, then the loss, each once, and then the clock. The loss
    /// is one-way, so a T0 that was absent and a loss that is absent were both
    /// absent at one instant.
    pub fn see(&self, clock: impl FnOnce() -> Instant) -> Seen {
        self.see_between(|| (), clock)
    }

    fn see_between(&self, between: impl FnOnce(), clock: impl FnOnce() -> Instant) -> Seen {
        let t0 = self.t0();
        between();
        let lost = self.lost.load(SeqCst);
        Seen {
            t0,
            lost,
            now: clock(),
        }
    }
}

/// What one step saw. Only [`Fences::see`] makes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Seen {
    t0: Option<Instant>,
    lost: bool,
    now: Instant,
}

impl Seen {
    pub fn t0(self) -> Option<Instant> {
        self.t0
    }

    pub fn lost(self) -> bool {
        self.lost
    }

    pub fn now(self) -> Instant {
        self.now
    }

    /// No stop and no loss: a fresh permission may be given.
    pub fn fresh(self) -> bool {
        self.t0.is_none() && !self.lost
    }

    /// At or after `cut`. The cutoff instant itself counts as after it.
    pub fn past_cut(self) -> bool {
        self.t0.is_some_and(|t0| self.now >= t0 + DRAIN_BOUND)
    }

    /// Ownership is held and the drain has not ended.
    fn common(self) -> bool {
        !self.lost && !self.past_cut()
    }
}

/// The value of the saved dispatch switch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Setting {
    On,
    Off,
}

/// What the saved row read as, before final admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Row {
    On,
    /// Saved off, or never saved.
    Off,
    Unreadable,
}

/// Who asked for a start. It is not the `explicit` flag of a launch, which
/// only chooses task states and the retry wait.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Origin {
    /// The daemon's own loop, and every caller that says nothing.
    #[default]
    Automatic,
    /// An authorized owner's launch operation.
    Owner,
    /// A start of the owner's `until_terminal` batch with this id.
    Batch(u64),
}

/// Whether what a request asked for can have happened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Certainty {
    Done,
    Unknown,
    NotExecuted,
}

/// The class of a failed save's error: a backend error says nothing about
/// whether the write happened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorClass {
    Unknown,
    NotExecuted,
}

/// How one presentation of the switch to storage ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaveEnd {
    /// Committed and synced.
    Durable { revision: u64 },
    /// Committed, but the sync failed.
    Unsynced,
    /// Known: nothing was written.
    NotCommitted { class: ErrorClass },
    /// May have been committed and may still land. An error that does not
    /// prove its end counts as this.
    Undecided,
    /// The call returned without passing `enter`.
    NotEntered,
    /// A typed refusal before any write that no repetition can change: an
    /// exhausted revision or a damaged row.
    Refused { class: ErrorClass },
}

/// What a ticket presents.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TicketKind {
    /// The newest `on`, never entered.
    FreshOn,
    /// The sync of an unsynced `on` again, to serve an owed `off`.
    Retry,
    /// An `off`.
    Off,
}

/// Leave to present one value to storage, good for one entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ticket {
    pub serial: u64,
    pub number: u64,
    pub value: Setting,
    pub kind: TicketKind,
    /// Passed `enter`: the save is in flight until its end is known.
    pub entered: bool,
}

/// The event that ended an observer's watching. It selects the error code and
/// never the certainty.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cause {
    OwnEnd,
    Replaced,
    Sealed,
    OwnershipLost,
    TimedOut,
}

/// What a reply may show: `dispatch_on` only for an open latch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sample {
    pub dispatch_on: bool,
    pub batch_active: bool,
}

/// The answer to the observer of one `dispatch.set`. It never changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Answer {
    pub number: u64,
    pub cause: Cause,
    pub certainty: Certainty,
    pub sample: Sample,
    /// This `off` was refused for good: it is never presented again (3.4).
    pub final_off: bool,
}

/// Why a `dispatch.set` was not admitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetRefusal {
    ShuttingDown,
    OwnershipLost,
}

/// How a stop line of the book became final. An open line is missed at its
/// limit by the ledger, not here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LineEnd {
    Done,
    Failed,
}

/// The three stop lines the book decides (rule 5). `None` is still open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BookLines {
    pub save_in_flight: Option<LineEnd>,
    pub owed_off: Option<LineEnd>,
    pub seats: Option<LineEnd>,
}

/// One launch request. [`Book::open_request`] gives each id once.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct RequestId(u64);

/// One admitted start, until it has settled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct SeatId(u64);

/// One durable write of a start in its request's effect log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    /// Written in final admission, before the commit is sent.
    Admitted,
    Committed {
        run: String,
    },
    /// The retry exhaustion was written and no run exists.
    CommittedNoRun,
    NotCommitted,
    Undecided,
    /// A run that existed already. It is no effect of this request.
    Observed {
        run: String,
    },
}

/// Why final admission did not start. It is no failed attempt and writes
/// nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    ShuttingDown,
    OwnershipLost,
    Interrupted,
    SwitchedOff,
    Unreadable,
    /// The seat given for a further write is not this start's: it is missing
    /// or ended, belongs to another request or origin, or its write before
    /// has no known end without a run.
    SeatMismatch,
}

/// A granted final admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Admission {
    seat: SeatId,
    /// The index of this write in the request's effect log.
    entry: usize,
}

/// What a request's effect log says at one instant.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LaunchSample {
    pub effect_possible: bool,
    /// The runs this request committed.
    pub runs: Vec<String>,
}

impl LaunchSample {
    /// About a request the book no longer holds: it cannot deny an effect.
    fn unknown() -> Self {
        Self {
            effect_possible: true,
            runs: Vec::new(),
        }
    }

    fn of(log: &[Effect]) -> Self {
        Self {
            effect_possible: log
                .iter()
                .any(|e| !matches!(e, Effect::NotCommitted | Effect::Observed { .. })),
            runs: log
                .iter()
                .filter_map(|e| match e {
                    Effect::Committed { run } => Some(run.clone()),
                    _ => None,
                })
                .collect(),
        }
    }

    /// Unknown if the log can have an effect, else what the operation's table
    /// says, and then never better than not executed.
    pub fn certainty(&self, table: Certainty) -> Certainty {
        if self.effect_possible || table == Certainty::Unknown {
            Certainty::Unknown
        } else {
            Certainty::NotExecuted
        }
    }
}

/// The `until_terminal` batch.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Batch {
    #[default]
    Idle,
    Active(u64),
    Ending(u64),
}

/// Why a batch was not registered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchRefusal {
    ShuttingDown,
    OwnershipLost,
    /// Dispatch is on, or an `on` is still in progress.
    DispatchOn,
    /// Another batch is active or ending.
    Busy,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Phase {
    #[default]
    Dormant,
    Active,
    Sealed,
}

#[derive(Debug)]
struct SetState {
    value: Setting,
    watched: bool,
    entered: bool,
    /// An own ticket ended durable, unsynced or undecided. Never removed.
    marked: bool,
    /// An own ticket was refused for good. Never removed.
    refused: bool,
    durable: bool,
    refreshed: bool,
    /// The newer `off` that took over this set's unsettled debt.
    carried: Option<u64>,
    /// The last known error of an own ticket was a backend error.
    unknown_error: bool,
}

impl SetState {
    fn new(value: Setting, watched: bool) -> Self {
        Self {
            value,
            watched,
            entered: false,
            marked: false,
            refused: false,
            durable: false,
            refreshed: false,
            carried: None,
            unknown_error: false,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Debt {
    number: u64,
    /// Refused for good: never presented again.
    stuck: bool,
}

#[derive(Debug, Default)]
struct Request {
    /// The sample of the step that first stopped watching this request. A
    /// later end of a write changes the log and never this.
    interrupted: Option<LaunchSample>,
    /// The batch its starts belong to.
    batch: Option<u64>,
    log: Vec<Effect>,
    /// The owner has taken the last reply and gives the request up.
    released: bool,
}

impl Request {
    /// Stops watching: only the first stop samples.
    fn interrupt(&mut self) -> &LaunchSample {
        self.interrupted
            .get_or_insert_with(|| LaunchSample::of(&self.log))
    }
}

/// One admitted start that has not settled.
#[derive(Debug)]
struct Seat {
    request: RequestId,
    origin: Origin,
    /// The index of its latest write in the request's log.
    entry: usize,
}

/// The order book. One per process, made before the build is admitted.
#[derive(Debug, Default)]
pub struct Book {
    phase: Phase,
    lost: bool,
    /// Number of the newest admitted set; 0 is the decision made at start.
    last: u64,
    /// The newest set, while it is not finished.
    want: Option<u64>,
    owed: Option<Debt>,
    ticket: Option<Ticket>,
    serial: u64,
    sets: BTreeMap<u64, SetState>,
    /// The last committed save, if it is an `on` whose sync failed.
    unsynced_on: Option<u64>,
    /// Value and revision of the last durable save.
    settled: Option<(Setting, u64)>,
    latch_open: bool,
    switch_writer_ended: bool,
    batch: Batch,
    batches: u64,
    /// The guard of the ending batch has run; its seats may not have settled.
    batch_released: bool,
    seats: BTreeMap<SeatId, Seat>,
    seat_serial: u64,
    /// The newest request id given out. No id is given twice.
    request_serial: u64,
    /// A seat that was outstanding when Stop began failed its custody.
    drain_failed: bool,
    /// Only the requests that still owe something: see `retire_request`.
    requests: BTreeMap<RequestId, Request>,
    answers: Vec<Answer>,
    /// The stop lines as they stood at `cut`, fixed by the first step that
    /// reads it, before that step's own change (rule 5).
    at_cut: Option<BookLines>,
}

impl Book {
    /// The answers that earlier steps gave. Each was sampled inside its step.
    #[must_use]
    pub fn take_answers(&mut self) -> Vec<Answer> {
        std::mem::take(&mut self.answers)
    }

    /// The one sample for `daemon.status` and `ui.bootstrap`, taken after
    /// their row read. It is a book step: a pending loss or seal is applied
    /// first (rule 2).
    pub fn sample(&mut self, seen: Seen) -> Sample {
        self.apply(seen);
        self.snapshot()
    }

    /// The raw fields, only for a step that has applied its observation.
    fn snapshot(&self) -> Sample {
        Sample {
            dispatch_on: self.latch_open,
            batch_active: matches!(self.batch, Batch::Active(_)),
        }
    }

    pub fn ticket(&self) -> Option<Ticket> {
        self.ticket
    }

    /// The number of the owed `off`, and whether it is stuck.
    pub fn owed_off(&self) -> Option<(u64, bool)> {
        self.owed.map(|debt| (debt.number, debt.stuck))
    }

    /// Applies what a step saw before the step's own change: a loss that is
    /// not recorded yet, and the seal if T0 is set. Both pending are one
    /// event. Every step but `enter` and `go` begins here.
    fn apply(&mut self, seen: Seen) {
        self.retire_sets();
        let loss = seen.lost && !self.lost;
        let seal = seen.t0.is_some() && self.phase != Phase::Sealed;
        if loss {
            self.lost = true;
            self.latch_open = false;
            self.drop_picked(|_| true);
            self.stop_batch();
        }
        if seal {
            self.phase = Phase::Sealed;
            self.latch_open = false;
            self.drop_picked(|kind| kind == TicketKind::FreshOn);
            self.stop_batch();
            for request in self.requests.values_mut() {
                request.interrupt();
            }
        }
        if seen.past_cut() {
            // What is open here stays open: an end that comes later is kept as
            // evidence of the save and earns the stop no credit.
            if self.at_cut.is_none() {
                self.at_cut = Some(self.judged(seen, !self.lost));
            }
            self.drop_picked(|_| true);
        }
        if loss || seal {
            let cause = if self.lost {
                Cause::OwnershipLost
            } else {
                Cause::Sealed
            };
            let watched: Vec<u64> = self.watched().collect();
            for number in watched {
                self.answer(number, cause, seen);
            }
        }
    }

    /// Drops every set nothing can name again: it has no observer, and it is
    /// not the newest, the ticketed one, the owed `off` or the unsynced `on`.
    /// An observer's answer was sampled when its watching ended. So the sets a
    /// step walks stay few however many were admitted.
    fn retire_sets(&mut self) {
        let named = [
            Some(self.last),
            self.ticket.map(|ticket| ticket.number),
            self.owed.map(|debt| debt.number),
            self.unsynced_on,
        ];
        self.sets
            .retain(|number, set| set.watched || named.contains(&Some(*number)));
    }

    fn drop_picked(&mut self, dropped: impl FnOnce(TicketKind) -> bool) {
        if self.ticket.is_some_and(|t| !t.entered && dropped(t.kind)) {
            self.ticket = None;
        }
    }

    fn watched(&self) -> impl Iterator<Item = u64> + '_ {
        self.sets
            .iter()
            .filter(|(_, set)| set.watched)
            .map(|(number, _)| *number)
    }

    fn answer(&mut self, number: u64, cause: Cause, seen: Seen) {
        if !self.sets.get(&number).is_some_and(|set| set.watched) {
            return;
        }
        let certainty = self.certainty_at(number, cause, seen);
        let sample = self.snapshot();
        let mut final_off = false;
        if let Some(set) = self.sets.get_mut(&number) {
            set.watched = false;
            final_off = set.refused && set.value == Setting::Off;
        }
        self.answers.push(Answer {
            number,
            cause,
            certainty,
            sample,
            final_off,
        });
    }

    fn fresh(&self, number: u64, seen: Seen) -> bool {
        number == self.last
            && self.sets.get(&number).is_some_and(|set| !set.entered)
            && self.phase != Phase::Sealed
            && seen.t0.is_none()
    }

    fn retry(&self, number: u64) -> bool {
        self.unsynced_on == Some(number)
            && self.owed.is_some_and(|debt| debt.number < number)
            && self.sets.get(&number).is_some_and(|set| !set.refused)
    }

    fn debt(&self, number: u64) -> bool {
        self.owed
            .is_some_and(|debt| debt.number == number && !debt.stuck)
    }

    /// Whether set `number` can still be presented. A ticket that exists, or
    /// another candidate that comes first, does not change this. It applies no
    /// pending event, so only a step that has applied its own may ask.
    fn selectable(&self, number: u64, seen: Seen) -> bool {
        seen.common() && self.candidate(number, seen)
    }

    /// The three tests of rule 1, without the common condition.
    fn candidate(&self, number: u64, seen: Seen) -> bool {
        self.fresh(number, seen) || self.retry(number) || self.debt(number)
    }

    /// Rule 1: the first line that is true decides. A caller outside the book
    /// reads it only from the [`Answer`] of an ordered step.
    fn certainty_at(&self, number: u64, cause: Cause, seen: Seen) -> Certainty {
        let Some(set) = self.sets.get(&number) else {
            return Certainty::NotExecuted;
        };
        if set.durable && (set.value == Setting::Off || set.refreshed || cause == Cause::Replaced) {
            return Certainty::Done;
        }
        let in_flight = self.ticket.is_some_and(|t| t.entered && t.number == number);
        let carried = set.value == Setting::Off
            && set.carried.is_some_and(|newer| {
                self.owed.is_some_and(|debt| debt.number == newer) && self.selectable(newer, seen)
            });
        if in_flight || set.marked || self.selectable(number, seen) || carried || set.unknown_error
        {
            Certainty::Unknown
        } else {
            Certainty::NotExecuted
        }
    }

    /// Dormant to active, after the daemon has a fresh permission to be ready.
    pub fn activate(&mut self, seen: Seen) {
        self.apply(seen);
        if self.phase == Phase::Dormant && seen.fresh() {
            self.phase = Phase::Active;
            self.try_open();
        }
    }

    /// The book's part of the locked step of Stop. T0 is already published.
    pub fn seal(&mut self, seen: Seen) {
        self.apply(seen);
    }

    /// Closes automatic admission after unexpected switch writer termination.
    /// The guard calls this through `Controls::step` before waking waiters.
    /// The caller answers later sets Unknown and reports an incomplete stop
    /// if debt remains. This step neither settles storage nor ends a watch
    /// on behalf of the writer.
    #[allow(
        dead_code,
        reason = "the inactive switch writer guard is not wired yet"
    )]
    pub(crate) fn switch_writer_ended(&mut self, seen: Seen) {
        self.apply(seen);
        self.switch_writer_ended = true;
        self.latch_open = false;
    }

    /// Records the one decision of this start as number 0, before its first
    /// presentation. It may be recorded in a sealed book: the begun build owes
    /// it. Answers false once any decision or set is in the book.
    pub fn start_decision(&mut self, value: Setting, seen: Seen) -> bool {
        self.apply(seen);
        if self.last != 0 || !self.sets.is_empty() {
            return false;
        }
        self.sets.insert(0, SetState::new(value, false));
        self.want = Some(0);
        if value == Setting::Off {
            self.owed = Some(Debt {
                number: 0,
                stuck: false,
            });
        }
        true
    }

    /// Admits a `dispatch.set`: takes its number, closes the latch for `on`
    /// too, ends an active batch and records the debt of an `off`.
    pub fn admit_set(&mut self, value: Setting, seen: Seen) -> Result<u64, SetRefusal> {
        self.apply(seen);
        if self.lost {
            return Err(SetRefusal::OwnershipLost);
        }
        if seen.t0.is_some() || self.phase == Phase::Sealed {
            return Err(SetRefusal::ShuttingDown);
        }
        let older: Vec<u64> = self.watched().collect();
        // A spent counter refuses: no number is used twice.
        let number = self.last.checked_add(1).ok_or(SetRefusal::ShuttingDown)?;
        self.drop_picked(|_| true);
        self.latch_open = false;
        self.stop_batch();
        if value == Setting::Off {
            // The unsettled debt moves on, also from the `off`s it came through.
            if let Some(debt) = self.owed {
                for (older, set) in &mut self.sets {
                    if set.value == Setting::Off
                        && (*older == debt.number || set.carried == Some(debt.number))
                    {
                        set.carried = Some(number);
                    }
                }
            }
            self.owed = Some(Debt {
                number,
                stuck: false,
            });
        }
        self.sets.insert(number, SetState::new(value, true));
        self.last = number;
        self.want = Some(number);
        for older in older {
            self.answer(older, Cause::Replaced, seen);
        }
        Ok(number)
    }

    /// Chooses what to present next and tickets it, in one step. Nothing is
    /// chosen while a ticket exists.
    pub fn pick(&mut self, seen: Seen) -> Option<Ticket> {
        self.apply(seen);
        if !seen.common() || self.ticket.is_some() {
            return None;
        }
        let (number, value, kind) = if self.fresh(self.last, seen) {
            match self.sets.get(&self.last)?.value {
                Setting::On => (self.last, Setting::On, TicketKind::FreshOn),
                Setting::Off => (self.last, Setting::Off, TicketKind::Off),
            }
        } else if let Some(number) = self.unsynced_on.filter(|number| self.retry(*number)) {
            (number, Setting::On, TicketKind::Retry)
        } else {
            let debt = self.owed.filter(|debt| !debt.stuck)?;
            (debt.number, Setting::Off, TicketKind::Off)
        };
        self.serial = self.serial.checked_add(1)?;
        self.ticket = Some(Ticket {
            serial: self.serial,
            number,
            value,
            kind,
            entered: false,
        });
        self.ticket
    }

    /// The handoff to storage, called by the storage writer as the first
    /// action in the transaction. It changes nothing in the book but the
    /// ticket: it only judges its own permission (rules 2 and 3).
    pub fn enter(&mut self, serial: u64, seen: Seen) -> bool {
        let sealed = self.phase == Phase::Sealed;
        let Some(ticket) = self.ticket.as_mut() else {
            return false;
        };
        let allowed = match ticket.kind {
            TicketKind::FreshOn => seen.fresh() && !sealed,
            TicketKind::Retry | TicketKind::Off => seen.common(),
        };
        if ticket.serial != serial || ticket.entered || !allowed {
            return false;
        }
        ticket.entered = true;
        let number = ticket.number;
        if let Some(set) = self.sets.get_mut(&number) {
            set.entered = true;
        }
        true
    }

    /// The end of a storage call, or of giving it up. A ticket that never
    /// entered is dropped: nothing happened. An undecided ticket stays.
    pub fn end(&mut self, serial: u64, end: SaveEnd, seen: Seen) {
        self.apply(seen);
        let Some(ticket) = self.ticket.filter(|t| t.serial == serial) else {
            return;
        };
        if !ticket.entered {
            self.ticket = None;
            return;
        }
        let number = ticket.number;
        let newest = number == self.last;
        let Some(set) = self.sets.get_mut(&number) else {
            return;
        };
        match end {
            SaveEnd::Durable { revision } => {
                set.marked = true;
                set.durable = true;
                self.settled = Some((ticket.value, revision));
                self.unsynced_on = None;
                self.ticket = None;
                if self.owed.is_some_and(|debt| debt.number <= number) {
                    self.owed = None;
                }
                // For the newest `on` the end comes with its refresh.
                if ticket.value == Setting::On && newest {
                    return;
                }
                if self.want == Some(number) {
                    self.want = None;
                }
            }
            SaveEnd::Unsynced => {
                set.marked = true;
                self.unsynced_on = (ticket.value == Setting::On).then_some(number);
                self.ticket = None;
            }
            SaveEnd::NotCommitted { class } => {
                set.unknown_error = class == ErrorClass::Unknown;
                self.ticket = None;
                if self.want == Some(number) {
                    self.want = None;
                }
            }
            // An entered ticket cannot prove it never entered.
            SaveEnd::Undecided | SaveEnd::NotEntered => set.marked = true,
            SaveEnd::Refused { class } => {
                set.refused = true;
                set.unknown_error = class == ErrorClass::Unknown;
                self.ticket = None;
                if let Some(debt) = self.owed.as_mut()
                    && debt.number == number
                {
                    debt.stuck = true;
                }
                if self.want == Some(number) {
                    self.want = None;
                }
            }
        }
        self.answer(number, Cause::OwnEnd, seen);
    }

    /// The result of the provider refresh after a durable `on`; `None` is a
    /// failed one. The retry of an older set is dropped.
    pub fn refreshed(&mut self, number: u64, revision: Option<u64>, seen: Seen) {
        self.apply(seen);
        if number != self.last {
            return;
        }
        let current =
            revision.is_some() && self.settled == revision.map(|revision| (Setting::On, revision));
        let Some(set) = self.sets.get_mut(&number) else {
            return;
        };
        if set.value != Setting::On || !set.durable {
            return;
        }
        if current {
            set.refreshed = true;
            if self.want == Some(number) {
                self.want = None;
            }
            self.try_open();
        }
        self.answer(number, Cause::OwnEnd, seen);
    }

    /// Reopening is one step: active, owner held, the newest set, an `on`,
    /// durable and refreshed at the settled revision.
    fn try_open(&mut self) {
        if self.phase == Phase::Active
            && !self.lost
            && !self.switch_writer_ended
            && self
                .sets
                .get(&self.last)
                .is_some_and(|set| set.value == Setting::On && set.durable && set.refreshed)
        {
            self.latch_open = true;
        }
    }

    /// The observer's time limit. It ends no save and no debt.
    pub fn expire(&mut self, number: u64, seen: Seen) {
        self.apply(seen);
        self.answer(number, Cause::TimedOut, seen);
    }

    /// A lost client: watching ends without an answer.
    pub fn lose_observer(&mut self, number: u64, seen: Seen) {
        self.apply(seen);
        if let Some(set) = self.sets.get_mut(&number) {
            set.watched = false;
        }
    }

    /// Rule 5: a line is final only when nothing can change it, and from `cut`
    /// on as it stood there. `build_outstanding` is true from an admitted build
    /// until it returns.
    pub fn lines(&mut self, build_outstanding: bool, seen: Seen) -> BookLines {
        self.apply(seen);
        let mut lines = self
            .at_cut
            .unwrap_or_else(|| self.judged(seen, seen.common()));
        if build_outstanding {
            // Only a stuck debt can be final: it has failed.
            lines.save_in_flight = None;
            lines.owed_off = lines.owed_off.filter(|end| *end == LineEnd::Failed);
            lines.seats = None;
        }
        lines
    }

    /// The lines for what the book holds now, with no build outstanding.
    /// `may_select` is the common condition at the instant that is judged.
    fn judged(&self, seen: Seen, may_select: bool) -> BookLines {
        let sealed = self.phase == Phase::Sealed;
        let selectable = may_select
            && [
                Some(self.last),
                self.unsynced_on,
                self.owed.map(|d| d.number),
            ]
            .into_iter()
            .flatten()
            .any(|number| self.candidate(number, seen));
        let owed_off = match self.owed {
            None => sealed.then_some(LineEnd::Done),
            Some(debt) => (sealed && debt.stuck && !self.live_replacement(debt.number, may_select))
                .then_some(LineEnd::Failed),
        };
        BookLines {
            save_in_flight: (sealed && self.ticket.is_none() && !selectable)
                .then_some(LineEnd::Done),
            owed_off,
            seats: (sealed && self.seats.is_empty()).then_some(if self.drain_failed {
                LineEnd::Failed
            } else {
                LineEnd::Done
            }),
        }
    }

    /// An `on` newer than the stuck `off` that can still clear it.
    fn live_replacement(&self, stuck: u64, may_select: bool) -> bool {
        let presented = self.ticket.is_some_and(|t| {
            t.value == Setting::On && t.number > stuck && (t.entered || t.kind == TicketKind::Retry)
        });
        presented
            || self
                .unsynced_on
                .is_some_and(|number| may_select && self.retry(number))
    }

    /// Takes the identity of one launch request, before anything is asked for
    /// it. `None` once the ids are spent: none is ever given again.
    pub fn open_request(&mut self, seen: Seen) -> Option<RequestId> {
        self.apply(seen);
        self.request_serial = self.request_serial.checked_add(1)?;
        let request = RequestId(self.request_serial);
        self.requests.insert(request, Request::default());
        Some(request)
    }

    /// The owner takes the last reply about `request` and gives the request up:
    /// nothing is admitted for it again. Its log stays while a seat of it is
    /// outstanding or one of its writes has no known end.
    pub fn release_request(&mut self, request: RequestId, seen: Seen) -> LaunchSample {
        let reply = self.stop_watching(request, seen);
        if let Some(state) = self.requests.get_mut(&request) {
            state.released = true;
        }
        self.retire_request(request);
        reply
    }

    /// A released request with nothing left to settle is dropped whole. Its id
    /// stays spent.
    fn retire_request(&mut self, request: RequestId) {
        let settled = self.requests.get(&request).is_some_and(|state| {
            state.released
                && !state
                    .log
                    .iter()
                    .any(|effect| matches!(effect, Effect::Admitted | Effect::Undecided))
        });
        if settled && !self.seats.values().any(|seat| seat.request == request) {
            self.requests.remove(&request);
        }
    }

    /// Final admission: the last step that can refuse a start, directly before
    /// a durable write. Each write of a start passes it and gets its own log
    /// entry. `seat` is `None` for a start's first write and the seat of the
    /// same start for a further one, such as the claim after an exhaustion.
    /// Only a [`Start`] holds a seat, so no one else can present it.
    fn admit(
        &mut self,
        request: RequestId,
        seat: Option<SeatId>,
        origin: Origin,
        row: Row,
        seen: Seen,
    ) -> Result<Admission, Refusal> {
        self.apply(seen);
        if self.lost {
            return Err(Refusal::OwnershipLost);
        }
        if seen.t0.is_some() || self.phase != Phase::Active {
            return Err(Refusal::ShuttingDown);
        }
        // A retired request is as closed as an interrupted one.
        if self
            .requests
            .get(&request)
            .is_none_or(|r| r.interrupted.is_some())
        {
            return Err(Refusal::Interrupted);
        }
        if let Origin::Batch(id) = origin
            && !self.batch_is_active(id)
        {
            return Err(Refusal::Interrupted);
        }
        if row == Row::Unreadable {
            return Err(Refusal::Unreadable);
        }
        if origin == Origin::Automatic && !(self.latch_open && row == Row::On) {
            return Err(Refusal::SwitchedOff);
        }
        if seat.is_some_and(|seat| !self.continues(seat, request, origin)) {
            return Err(Refusal::SeatMismatch);
        }
        let seat = match seat {
            Some(seat) => seat,
            None => {
                self.seat_serial = self
                    .seat_serial
                    .checked_add(1)
                    .ok_or(Refusal::ShuttingDown)?;
                SeatId(self.seat_serial)
            }
        };
        let Some(state) = self.requests.get_mut(&request) else {
            return Err(Refusal::Interrupted);
        };
        if let Origin::Batch(id) = origin {
            state.batch = Some(id);
        }
        state.log.push(Effect::Admitted);
        let entry = state.log.len() - 1;
        self.seats.insert(
            seat,
            Seat {
                request,
                origin,
                entry,
            },
        );
        Ok(Admission { seat, entry })
    }

    /// Whether a further write may use `seat`: it is live, it is this
    /// request's and origin's, and its write before is known to have made no
    /// run. That is the exhaustion, or a `select` admitted with it that wrote
    /// nothing.
    fn continues(&self, seat: SeatId, request: RequestId, origin: Origin) -> bool {
        self.seats.get(&seat).is_some_and(|held| {
            held.request == request
                && held.origin == origin
                && matches!(
                    self.requests
                        .get(&request)
                        .and_then(|r| r.log.get(held.entry)),
                    Some(Effect::CommittedNoRun | Effect::NotCommitted)
                )
        })
    }

    /// Writes how an admitted or undecided write ended. A known end does not
    /// change again.
    pub fn settle_entry(&mut self, request: RequestId, entry: usize, effect: Effect, seen: Seen) {
        self.apply(seen);
        if let Some(slot) = self
            .requests
            .get_mut(&request)
            .and_then(|r| r.log.get_mut(entry))
            && matches!(slot, Effect::Admitted | Effect::Undecided)
        {
            *slot = effect;
        }
        self.retire_request(request);
    }

    /// Notes a run this request found already running. A request that only
    /// observes belongs to its batch like one that starts: it is stopped with
    /// it, and at once if the batch has ended.
    pub fn observe(&mut self, request: RequestId, origin: Origin, run: String, seen: Seen) {
        self.apply(seen);
        let Some(state) = self.requests.get_mut(&request) else {
            return;
        };
        state.log.push(Effect::Observed { run });
        if let Origin::Batch(id) = origin {
            state.batch = Some(id);
            if self.batch != Batch::Active(id) {
                state.interrupt();
            }
        }
    }

    /// The one step for a cancel and a lost observer: it stops watching the
    /// request and samples its log. The seal and an ended batch do the same to
    /// the requests they stop. Only the first stop samples.
    pub fn stop_watching(&mut self, request: RequestId, seen: Seen) -> LaunchSample {
        self.apply(seen);
        self.requests
            .get_mut(&request)
            .map_or_else(LaunchSample::unknown, |r| r.interrupt().clone())
    }

    /// What a reply about this request says: the sample taken when its
    /// watching was stopped, else the log as it stands after this step. A
    /// batch that ends answers `interrupted`, a success value, whatever this
    /// says about effects.
    pub fn launch_sample(&mut self, request: RequestId, seen: Seen) -> LaunchSample {
        self.apply(seen);
        self.requests
            .get(&request)
            .map_or_else(LaunchSample::unknown, |r| {
                r.interrupted
                    .clone()
                    .unwrap_or_else(|| LaunchSample::of(&r.log))
            })
    }

    /// The second permission: the last step before a child is started, and
    /// directly before a remote transport accepts a Submit.
    fn go(&self, seat: SeatId, seen: Seen) -> bool {
        seen.common() && self.seats.contains_key(&seat)
    }

    /// The seat's start has settled. `custody_failed` says that what the seat
    /// held could not be settled; an operation error that settled cleanly is
    /// not that. It counts only for a seat still outstanding when Stop begins:
    /// the step that sees T0 seals first (rule 5).
    fn end_seat(&mut self, seat: SeatId, custody_failed: bool, seen: Seen) {
        self.apply(seen);
        if let Some(ended) = self.seats.remove(&seat) {
            self.drain_failed |= custody_failed && self.phase == Phase::Sealed;
            self.idle_batch();
            self.retire_request(ended.request);
        }
    }

    /// Registers an `until_terminal` batch. The caller has read the row.
    pub fn register_batch(&mut self, seen: Seen) -> Result<u64, BatchRefusal> {
        self.apply(seen);
        if self.lost {
            return Err(BatchRefusal::OwnershipLost);
        }
        if seen.t0.is_some() || self.phase != Phase::Active {
            return Err(BatchRefusal::ShuttingDown);
        }
        let is_on = |number: u64| {
            self.sets
                .get(&number)
                .is_some_and(|set| set.value == Setting::On)
        };
        let on_pending = self.want.is_some_and(is_on)
            || self
                .ticket
                .is_some_and(|t| t.entered && t.value == Setting::On)
            || self.unsynced_on.is_some();
        if self.latch_open || on_pending {
            return Err(BatchRefusal::DispatchOn);
        }
        if self.batch != Batch::Idle {
            return Err(BatchRefusal::Busy);
        }
        self.batches = self.batches.checked_add(1).ok_or(BatchRefusal::Busy)?;
        self.batch = Batch::Active(self.batches);
        self.batch_released = false;
        Ok(self.batches)
    }

    /// Checks the id against the batch after the current observation is applied.
    pub(crate) fn batch_is_active(&self, id: u64) -> bool {
        self.batch == Batch::Active(id)
    }

    /// A cancel or a disconnect of the batch's observer.
    pub fn end_batch(&mut self, id: u64, seen: Seen) {
        self.apply(seen);
        if self.batch == Batch::Active(id) {
            self.stop_batch();
        }
    }

    /// The batch's guard. It sets idle only for its own id, and only after the
    /// last start of the batch has settled.
    pub fn release_batch(&mut self, id: u64, seen: Seen) {
        self.apply(seen);
        if matches!(self.batch, Batch::Active(own) | Batch::Ending(own) if own == id) {
            self.stop_batch();
            self.batch_released = true;
            self.idle_batch();
        }
    }

    /// Active to ending, however it comes: its requests are stopped here.
    fn stop_batch(&mut self) {
        if let Batch::Active(id) = self.batch {
            self.batch = Batch::Ending(id);
            for request in self.requests.values_mut() {
                if request.batch == Some(id) {
                    request.interrupt();
                }
            }
        }
    }

    fn idle_batch(&mut self) {
        if let Batch::Ending(id) = self.batch
            && self.batch_released
            && !self
                .seats
                .values()
                .any(|seat| seat.origin == Origin::Batch(id))
        {
            self.batch = Batch::Idle;
        }
    }
}

/// The one book of a process with the fences and the clock its steps read, for
/// the routes that start work. Nothing in production makes one.
pub struct Controls {
    fences: Fences,
    clock: Box<dyn Fn() -> Instant + Send + Sync>,
    book: Mutex<Book>,
}

impl Controls {
    /// The first reading of `clock` is the origin of the fences.
    pub fn new(clock: impl Fn() -> Instant + Send + Sync + 'static) -> Self {
        Self {
            fences: Fences::new(clock()),
            clock: Box::new(clock),
            book: Mutex::default(),
        }
    }

    pub fn fences(&self) -> &Fences {
        &self.fences
    }

    /// One book step: the lock first, then the observation (rule 2).
    pub fn step<T>(&self, step: impl FnOnce(&mut Book, Seen) -> T) -> T {
        let mut book = self.book.lock().unwrap_or_else(PoisonError::into_inner);
        let seen = self.see();
        step(&mut book, seen)
    }

    fn see(&self) -> Seen {
        self.fences.see(|| (self.clock)())
    }
}

/// One launch request as the route that starts it holds it. `origin` is the
/// caller's authority and `row` the saved row the caller read for it.
pub struct Launch {
    controls: Arc<Controls>,
    request: RequestId,
    origin: Origin,
    row: Row,
}

impl Launch {
    /// `None` once the request ids are spent.
    pub fn open(controls: Arc<Controls>, origin: Origin, row: Row) -> Option<Self> {
        let request = controls.step(Book::open_request)?;
        Some(Self {
            controls,
            request,
            origin,
            row,
        })
    }

    /// Who asked for this launch.
    #[cfg(target_os = "linux")]
    pub(crate) fn origin(&self) -> Origin {
        self.origin
    }

    pub fn request(&self) -> RequestId {
        self.request
    }

    /// Final admission of a new start, directly before its first durable write.
    pub fn admit(&self) -> Result<Start, Refusal> {
        let admission = self
            .controls
            .step(|book, seen| book.admit(self.request, None, self.origin, self.row, seen))?;
        Ok(Start {
            controls: self.controls.clone(),
            request: self.request,
            origin: self.origin,
            row: self.row,
            seat: admission.seat,
            entry: admission.entry,
        })
    }

    /// Notes a run this request found already running.
    pub fn observe(&self, run: String) {
        self.controls
            .step(|book, seen| book.observe(self.request, self.origin, run, seen));
    }

    pub fn sample(&self) -> LaunchSample {
        self.controls
            .step(|book, seen| book.launch_sample(self.request, seen))
    }

    /// Takes the last reply and gives the request up.
    pub fn release(&self) -> LaunchSample {
        self.controls
            .step(|book, seen| book.release_request(self.request, seen))
    }
}

/// How a transport answered its one acceptance of an original Submit.
pub enum Accepted {
    /// Enqueued. From here on zero bytes sent is no proof of nothing sent.
    Accepted(RemoteExecuteHandle),
    /// Not accepted: nothing of it was enqueued and the Submit comes back.
    Returned {
        request: Box<RemoteSubmit>,
        reason: String,
    },
}

/// The transport's side of a gated remote start. Both steps are synchronous and
/// run under the lock that orders the transport's close.
pub trait Acceptance: Send + Sync {
    /// Asks `permit` under that lock and enqueues only if it allows.
    fn accept_original(&self, request: RemoteSubmit, permit: &dyn Fn() -> bool) -> Accepted;

    /// Withdraws an accepted Submit. `true` is proof that no byte of it left
    /// and that no send path remains. `false` proves nothing.
    #[must_use]
    fn discard_unsent(&self, alias: &str, exec_key: &str) -> bool;
}

/// The one holder of a start's seat. It is not cloned, and dropping it ends
/// nothing: a seat left open stays owed, and the stop's line waits for it.
#[must_use]
pub struct Start {
    controls: Arc<Controls>,
    request: RequestId,
    origin: Origin,
    row: Row,
    seat: SeatId,
    /// The log entry of the latest write.
    entry: usize,
}

impl Start {
    /// Final admission of a further write of this start, on its own seat. It
    /// never continues another start's seat, whatever request and origin that
    /// one has.
    pub fn admit_next(&mut self) -> Result<(), Refusal> {
        let admission = self.controls.step(|book, seen| {
            book.admit(self.request, Some(self.seat), self.origin, self.row, seen)
        })?;
        self.entry = admission.entry;
        Ok(())
    }

    /// How the latest admitted write ended.
    pub fn settle(&self, effect: Effect) {
        self.controls
            .step(|book, seen| book.settle_entry(self.request, self.entry, effect, seen));
    }

    /// The second permission, as a book step. The error says why it is
    /// refused.
    pub fn go(&self) -> Result<(), Refusal> {
        self.controls.step(|book, seen| {
            if book.go(self.seat, seen) {
                Ok(())
            } else if seen.lost {
                Err(Refusal::OwnershipLost)
            } else {
                Err(Refusal::ShuttingDown)
            }
        })
    }

    /// The common condition of `go` read again without the book, for a
    /// transport under the lock that also orders its close. A step that holds
    /// that lock takes no book lock.
    #[must_use]
    pub fn may_accept(&self) -> bool {
        self.controls.see().common()
    }

    /// The start has settled.
    pub fn end(self, custody_failed: bool) {
        self.controls
            .step(|book, seen| book.end_seat(self.seat, custody_failed, seen));
    }

    /// The end of a start that was refused and is held: the typed answer ends
    /// the seat before `cut`. From `cut` on the seat stays open, so the stop's
    /// line is missed.
    pub fn end_held(self) {
        self.controls.step(|book, seen| {
            if !seen.past_cut() {
                book.end_seat(self.seat, false, seen);
            }
        });
    }

    /// The latest admitted write returned `error`. A backend error says nothing
    /// about the write, so its custody is not settled either.
    pub fn fail(self, error: &StoreError) {
        let unknown = matches!(error, StoreError::Backend(_));
        self.settle(if unknown {
            Effect::Undecided
        } else {
            Effect::NotCommitted
        });
        self.end(unknown);
    }
}

#[cfg(test)]
mod tests {
    //! Paper traces of the controls contract as book steps with a fake clock.
    //! A `k` number names its trace. No test starts, sends or stores anything.

    use super::*;

    const R: RequestId = RequestId(1);

    struct Clock {
        base: Instant,
        fences: Fences,
    }

    impl Clock {
        fn new() -> Self {
            let base = Instant::now();
            Self {
                base,
                fences: Fences::new(base),
            }
        }

        fn at(&self, ms: u64) -> Seen {
            self.fences.see(|| self.base + Duration::from_millis(ms))
        }

        fn stop(&self, ms: u64) {
            self.fences
                .publish_stop(self.base + Duration::from_millis(ms));
        }

        fn lose(&self) {
            self.fences.publish_loss();
        }
    }

    /// `cut` of a stop admitted at 0.
    const CUT: u64 = DRAIN_BOUND.as_secs() * 1_000;

    /// An active book with requests [`R`] and 2 open.
    fn active(clock: &Clock) -> Book {
        let mut book = Book::default();
        book.activate(clock.at(0));
        assert_eq!(book.open_request(clock.at(0)), Some(R));
        assert_eq!(book.open_request(clock.at(0)), Some(RequestId(2)));
        book
    }

    /// What an observer of set `number` would be told by a step at `seen`.
    fn would_tell(book: &Book, number: u64, seen: Seen) -> Certainty {
        book.certainty_at(number, Cause::OwnEnd, seen)
    }

    fn set(book: &mut Book, clock: &Clock, value: Setting) -> u64 {
        book.admit_set(value, clock.at(0)).expect("an admitted set")
    }

    fn entered(book: &mut Book, clock: &Clock) -> Ticket {
        let ticket = book.pick(clock.at(0)).expect("a ticket");
        assert!(book.enter(ticket.serial, clock.at(0)));
        ticket
    }

    fn save(book: &mut Book, clock: &Clock, end: SaveEnd) -> Ticket {
        let ticket = entered(book, clock);
        book.end(ticket.serial, end, clock.at(0));
        ticket
    }

    const DURABLE: SaveEnd = SaveEnd::Durable { revision: 1 };
    const FAILED: SaveEnd = SaveEnd::NotCommitted {
        class: ErrorClass::NotExecuted,
    };
    const BACKEND: SaveEnd = SaveEnd::NotCommitted {
        class: ErrorClass::Unknown,
    };
    const REFUSED: SaveEnd = SaveEnd::Refused {
        class: ErrorClass::NotExecuted,
    };

    fn told(book: &mut Book) -> Vec<(u64, Cause, Certainty)> {
        book.take_answers()
            .into_iter()
            .map(|a| (a.number, a.cause, a.certainty))
            .collect()
    }

    /// Latch open through a durable, refreshed `on`.
    fn switched_on(clock: &Clock) -> Book {
        let mut book = active(clock);
        let on = set(&mut book, clock, Setting::On);
        save(&mut book, clock, DURABLE);
        book.refreshed(on, Some(1), clock.at(0));
        assert!(book.snapshot().dispatch_on);
        let _ = book.take_answers();
        book
    }

    /// Debt 1 owed, `on` set 2 unsynced: the state the retry serves.
    fn unsynced_on_over_debt(clock: &Clock) -> Book {
        let mut book = active(clock);
        set(&mut book, clock, Setting::Off);
        save(&mut book, clock, FAILED);
        set(&mut book, clock, Setting::On);
        save(&mut book, clock, SaveEnd::Unsynced);
        let _ = book.take_answers();
        assert_eq!(book.owed_off(), Some((1, false)));
        book
    }

    #[test]
    fn k1_the_seal_before_enter_refuses_a_fresh_on() {
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::On);
        let ticket = book.pick(clock.at(0)).expect("a ticket");
        clock.stop(0);
        book.seal(clock.at(1));
        assert_eq!(
            told(&mut book),
            [(1, Cause::Sealed, Certainty::NotExecuted)]
        );
        assert!(!book.enter(ticket.serial, clock.at(2)));

        // K-1b: still waiting at the seal, no ticket is ever made.
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::On);
        clock.stop(0);
        book.seal(clock.at(1));
        assert_eq!(
            told(&mut book),
            [(1, Cause::Sealed, Certainty::NotExecuted)]
        );
        assert_eq!(book.pick(clock.at(2)), None);
    }

    #[test]
    fn k2_an_entered_on_is_unknown_at_the_seal() {
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::On);
        let ticket = entered(&mut book, &clock);
        clock.stop(0);
        book.seal(clock.at(1));
        assert_eq!(told(&mut book), [(1, Cause::Sealed, Certainty::Unknown)]);
        book.end(ticket.serial, DURABLE, clock.at(2));
        book.refreshed(1, Some(1), clock.at(3));
        assert!(!book.snapshot().dispatch_on, "a sealed book never reopens");
        assert_eq!(
            book.lines(false, clock.at(4)).save_in_flight,
            Some(LineEnd::Done)
        );
    }

    #[test]
    fn k3_a_picked_off_keeps_its_ticket_across_the_seal() {
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::Off);
        let ticket = book.pick(clock.at(0)).expect("a ticket");
        clock.stop(0);
        book.seal(clock.at(1));
        assert_eq!(told(&mut book), [(1, Cause::Sealed, Certainty::Unknown)]);
        assert!(book.enter(ticket.serial, clock.at(CUT - 1)));
        book.end(ticket.serial, DURABLE, clock.at(CUT - 1));
        assert_eq!(book.owed_off(), None);
    }

    #[test]
    fn k4_an_off_that_did_not_commit_is_ticketed_again_before_cut() {
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::Off);
        let first = entered(&mut book, &clock);
        clock.stop(0);
        book.seal(clock.at(1));
        book.end(first.serial, FAILED, clock.at(2));
        let second = book.pick(clock.at(CUT - 1)).expect("a ticket");
        assert_ne!(second.serial, first.serial);
        assert!(!book.enter(first.serial, clock.at(CUT - 1)));
        assert!(book.enter(second.serial, clock.at(CUT - 1)));
    }

    #[test]
    fn k5_a_newer_set_drops_a_picked_on() {
        for newer in [Setting::On, Setting::Off] {
            let clock = Clock::new();
            let mut book = active(&clock);
            set(&mut book, &clock, Setting::On);
            let old = book.pick(clock.at(0)).expect("a ticket");
            set(&mut book, &clock, newer);
            assert_eq!(
                told(&mut book),
                [(1, Cause::Replaced, Certainty::NotExecuted)]
            );
            assert!(!book.enter(old.serial, clock.at(0)), "{newer:?}");
            assert_eq!(book.pick(clock.at(0)).expect("a ticket").number, 2);
        }
    }

    #[test]
    fn k6_nothing_newer_is_picked_until_an_entered_save_has_ended() {
        for first_value in [Setting::On, Setting::Off] {
            let clock = Clock::new();
            let mut book = active(&clock);
            set(&mut book, &clock, first_value);
            let first = entered(&mut book, &clock);
            set(&mut book, &clock, Setting::Off);
            book.expire(2, clock.at(10_000));
            assert_eq!(
                told(&mut book),
                [
                    (1, Cause::Replaced, Certainty::Unknown),
                    (2, Cause::TimedOut, Certainty::Unknown),
                ]
            );
            book.end(first.serial, SaveEnd::Undecided, clock.at(10_001));
            assert_eq!(book.pick(clock.at(10_002)), None);
            book.end(first.serial, DURABLE, clock.at(10_003));
            assert_eq!(book.pick(clock.at(10_004)).expect("a ticket").number, 2);
        }
    }

    #[test]
    fn k7_a_newer_off_carries_the_debt_of_a_picked_off() {
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::Off);
        book.pick(clock.at(0)).expect("a ticket");
        set(&mut book, &clock, Setting::Off);
        assert_eq!(told(&mut book), [(1, Cause::Replaced, Certainty::Unknown)]);
        assert_eq!(book.owed_off(), Some((2, false)));
        save(&mut book, &clock, DURABLE);
        assert_eq!(told(&mut book), [(2, Cause::OwnEnd, Certainty::Done)]);
        assert_eq!(book.owed_off(), None);
    }

    #[test]
    fn k7b_and_k7c_the_carried_debt_is_sampled_apart_from_the_new_set() {
        // K-7b: Off2 fails before the seal.
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::Off);
        book.pick(clock.at(0)).expect("a ticket");
        set(&mut book, &clock, Setting::Off);
        assert_eq!(told(&mut book), [(1, Cause::Replaced, Certainty::Unknown)]);
        let second = entered(&mut book, &clock);
        assert_eq!(second.number, 2);
        book.end(second.serial, FAILED, clock.at(0));
        assert_eq!(told(&mut book), [(2, Cause::OwnEnd, Certainty::Unknown)]);
        clock.stop(0);
        book.seal(clock.at(1));
        assert!(!book.selectable(1, clock.at(1)));
        assert!(book.selectable(2, clock.at(1)));
        assert_eq!(book.pick(clock.at(1)).expect("a ticket").number, 2);

        // K-7c: the seal comes before Off2's end.
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::Off);
        book.pick(clock.at(0)).expect("a ticket");
        set(&mut book, &clock, Setting::Off);
        entered(&mut book, &clock);
        clock.stop(0);
        book.seal(clock.at(1));
        assert_eq!(
            told(&mut book),
            [
                (1, Cause::Replaced, Certainty::Unknown),
                (2, Cause::Sealed, Certainty::Unknown),
            ]
        );
    }

    #[test]
    fn k8_the_first_off_gets_the_same_answer_whatever_the_newer_on_does() {
        for on_end in [DURABLE, FAILED, SaveEnd::Unsynced, SaveEnd::Undecided] {
            let clock = Clock::new();
            let mut book = active(&clock);
            set(&mut book, &clock, Setting::Off);
            book.pick(clock.at(0)).expect("a ticket");
            set(&mut book, &clock, Setting::On);
            // Sampled at On2's admission, before anything On2 does.
            assert_eq!(
                told(&mut book),
                [(1, Cause::Replaced, Certainty::Unknown)],
                "{on_end:?}"
            );
            save(&mut book, &clock, on_end);
            match on_end {
                // K-8a: the debt is cleared and Off1 is never written.
                DURABLE => assert_eq!(book.owed_off(), None),
                // K-8b: Off1 is picked again.
                FAILED => assert_eq!(book.pick(clock.at(0)).expect("a ticket").number, 1),
                // K-8c: the debt stands.
                _ => assert_eq!(book.owed_off(), Some((1, false))),
            }
        }
    }

    #[test]
    fn k9_ownership_lost_before_enter_is_not_executed() {
        for value in [Setting::On, Setting::Off] {
            let clock = Clock::new();
            let mut book = active(&clock);
            set(&mut book, &clock, value);
            let ticket = book.pick(clock.at(0)).expect("a ticket");
            clock.lose();
            book.seal(clock.at(1));
            assert_eq!(
                told(&mut book),
                [(1, Cause::OwnershipLost, Certainty::NotExecuted)]
            );
            assert!(!book.enter(ticket.serial, clock.at(1)));
            assert_eq!(book.ticket(), None);
            let debt = (value == Setting::Off).then_some((1, false));
            assert_eq!(book.owed_off(), debt);
        }
    }

    #[test]
    fn k10_ownership_lost_after_enter_is_unknown_and_nothing_more_is_picked() {
        for value in [Setting::On, Setting::Off] {
            let clock = Clock::new();
            let mut book = active(&clock);
            set(&mut book, &clock, value);
            let ticket = entered(&mut book, &clock);
            clock.lose();
            book.seal(clock.at(1));
            assert_eq!(
                told(&mut book),
                [(1, Cause::OwnershipLost, Certainty::Unknown)]
            );
            book.end(ticket.serial, FAILED, clock.at(2));
            assert_eq!(book.pick(clock.at(3)), None);
        }
    }

    #[test]
    fn k11_to_k14_entry_is_refused_at_the_cut_and_after_a_dropped_ticket() {
        for (at, enters) in [(CUT - 1, true), (CUT, false), (CUT + 1, false)] {
            let clock = Clock::new();
            let mut book = active(&clock);
            set(&mut book, &clock, Setting::Off);
            let ticket = book.pick(clock.at(0)).expect("a ticket");
            clock.stop(0);
            // K-12: the book has not been stepped, so the stop's timer is late.
            assert_eq!(book.enter(ticket.serial, clock.at(at)), enters, "{at}");
        }

        // K-14: the waiter gave the call up, then the queued job runs.
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::Off);
        let ticket = book.pick(clock.at(0)).expect("a ticket");
        book.end(ticket.serial, SaveEnd::NotEntered, clock.at(1));
        assert!(!book.enter(ticket.serial, clock.at(2)));
        let next = book.pick(clock.at(2)).expect("a ticket");
        assert!(
            !book.enter(ticket.serial, clock.at(2)),
            "serial is compared"
        );
        assert!(book.enter(next.serial, clock.at(2)));
        assert!(
            !book.enter(next.serial, clock.at(2)),
            "one entry per ticket"
        );
    }

    #[test]
    fn t25_each_cause_drops_a_picked_ticket_and_never_an_entered_one() {
        #[derive(Debug, Clone, Copy)]
        enum DropBy {
            NewerSet,
            Loss,
            Cut,
            Seal,
        }
        for cause in [DropBy::NewerSet, DropBy::Loss, DropBy::Cut, DropBy::Seal] {
            for value in [Setting::On, Setting::Off] {
                for enter in [false, true] {
                    let clock = Clock::new();
                    let mut book = active(&clock);
                    set(&mut book, &clock, value);
                    let ticket = book.pick(clock.at(0)).expect("a ticket");
                    if enter {
                        assert!(book.enter(ticket.serial, clock.at(0)));
                    }
                    match cause {
                        DropBy::NewerSet => {
                            set(&mut book, &clock, value);
                            if !enter {
                                let next = book.pick(clock.at(0)).expect("a replacement");
                                assert_ne!(next.serial, ticket.serial);
                                assert!(!book.enter(ticket.serial, clock.at(0)), "old serial");
                                assert!(book.enter(next.serial, clock.at(0)));
                                assert!(!book.enter(next.serial, clock.at(0)), "one entry");
                                continue;
                            }
                        }
                        DropBy::Loss => {
                            clock.lose();
                            book.seal(clock.at(1));
                        }
                        DropBy::Cut => {
                            clock.stop(0);
                            book.seal(clock.at(CUT));
                        }
                        DropBy::Seal => {
                            clock.stop(0);
                            book.seal(clock.at(1));
                        }
                    }
                    let kept = enter || matches!(cause, DropBy::Seal) && value == Setting::Off;
                    assert_eq!(
                        book.ticket().is_some(),
                        kept,
                        "{cause:?} {value:?} entered={enter}"
                    );
                }
            }
        }
    }

    #[test]
    fn k16_the_retry_of_an_unsynced_on_survives_the_seal() {
        let clock = Clock::new();
        let mut book = unsynced_on_over_debt(&clock);
        let retry = book.pick(clock.at(0)).expect("a ticket");
        assert_eq!((retry.number, retry.kind), (2, TicketKind::Retry));
        clock.stop(0);
        book.seal(clock.at(1));
        assert_eq!(would_tell(&book, 2, clock.at(1)), Certainty::Unknown);
        assert!(book.enter(retry.serial, clock.at(CUT - 1)));
        book.end(retry.serial, DURABLE, clock.at(CUT - 1));
        assert_eq!(book.owed_off(), None);
        assert!(!book.snapshot().dispatch_on);

        // K-16b: sealed before the retry is picked.
        let clock = Clock::new();
        let mut book = unsynced_on_over_debt(&clock);
        clock.stop(0);
        book.seal(clock.at(1));
        assert_eq!(
            book.pick(clock.at(2)).expect("a ticket").kind,
            TicketKind::Retry
        );

        // K-16c: `cut` comes before `enter`.
        let clock = Clock::new();
        let mut book = unsynced_on_over_debt(&clock);
        let retry = book.pick(clock.at(0)).expect("a ticket");
        clock.stop(0);
        book.seal(clock.at(1));
        assert!(!book.enter(retry.serial, clock.at(CUT)));
        assert_eq!(book.lines(false, clock.at(CUT)).owed_off, None);

        // K-16d: entered just before `cut`, the end unknown at `cut`.
        let clock = Clock::new();
        let mut book = unsynced_on_over_debt(&clock);
        let retry = book.pick(clock.at(0)).expect("a ticket");
        clock.stop(0);
        book.seal(clock.at(1));
        assert!(book.enter(retry.serial, clock.at(CUT - 1)));
        let lines = book.lines(false, clock.at(CUT));
        assert_eq!((lines.save_in_flight, lines.owed_off), (None, None));
    }

    #[test]
    fn k16a_the_retry_enters_while_the_seal_is_still_pending() {
        let clock = Clock::new();
        let mut book = unsynced_on_over_debt(&clock);
        let retry = book.pick(clock.at(0)).expect("a ticket");
        clock.stop(0);
        assert!(book.enter(retry.serial, clock.at(CUT - 1)));
        assert_eq!(book.phase, Phase::Active, "the seal is still pending");
        assert_eq!(told(&mut book), []);

        let clock = Clock::new();
        let mut book = unsynced_on_over_debt(&clock);
        let retry = book.pick(clock.at(0)).expect("a ticket");
        clock.stop(0);
        assert!(!book.enter(retry.serial, clock.at(CUT)), "at cut");

        let clock = Clock::new();
        let mut book = unsynced_on_over_debt(&clock);
        let retry = book.pick(clock.at(0)).expect("a ticket");
        clock.lose();
        clock.stop(0);
        assert!(!book.enter(retry.serial, clock.at(1)), "loss visible");
    }

    #[test]
    fn k49_an_off_after_the_seal_leaves_no_debt() {
        let clock = Clock::new();
        let mut book = active(&clock);
        clock.stop(0);
        book.seal(clock.at(1));
        assert_eq!(
            book.admit_set(Setting::Off, clock.at(2)),
            Err(SetRefusal::ShuttingDown)
        );
        assert_eq!(book.owed_off(), None);
    }

    #[test]
    fn k50_to_k52_and_k55_a_final_refusal_leaves_a_stuck_debt() {
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::Off);
        save(&mut book, &clock, REFUSED);
        assert_eq!(
            told(&mut book),
            [(1, Cause::OwnEnd, Certainty::NotExecuted)]
        );
        assert_eq!(book.owed_off(), Some((1, true)));
        assert_eq!(book.pick(clock.at(0)), None, "never presented again");

        // K-52: a newer off meets the same refusal under its own number.
        set(&mut book, &clock, Setting::Off);
        save(&mut book, &clock, REFUSED);
        assert_eq!(
            told(&mut book),
            [(2, Cause::OwnEnd, Certainty::NotExecuted)]
        );
        assert_eq!(book.owed_off(), Some((2, true)));

        // K-55: an `on` is refused too and the debt stays.
        set(&mut book, &clock, Setting::On);
        save(&mut book, &clock, REFUSED);
        assert_eq!(book.owed_off(), Some((2, true)));

        // K-51: a durable `on` clears it and opens the latch.
        let on = set(&mut book, &clock, Setting::On);
        save(&mut book, &clock, DURABLE);
        assert_eq!(book.owed_off(), None);
        book.refreshed(on, Some(1), clock.at(0));
        assert!(book.snapshot().dispatch_on);
    }

    #[test]
    fn k53_and_k54_an_answer_does_not_change_when_the_save_moves_on() {
        // K-53: undecided, answered, proven not committed, then refused.
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::Off);
        let ticket = entered(&mut book, &clock);
        book.expire(1, clock.at(10_000));
        assert_eq!(told(&mut book), [(1, Cause::TimedOut, Certainty::Unknown)]);
        book.end(ticket.serial, FAILED, clock.at(10_001));
        save(&mut book, &clock, REFUSED);
        assert_eq!(told(&mut book), []);
        assert_eq!(book.owed_off(), Some((1, true)));

        // K-54: a backend error that is proven not committed, then durable.
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::Off);
        save(&mut book, &clock, BACKEND);
        assert_eq!(told(&mut book), [(1, Cause::OwnEnd, Certainty::Unknown)]);
        save(&mut book, &clock, DURABLE);
        assert_eq!(book.owed_off(), None);
    }

    #[test]
    fn an_on_that_did_not_commit_is_classed_by_its_error() {
        for (end, certainty) in [
            (FAILED, Certainty::NotExecuted),
            (BACKEND, Certainty::Unknown),
        ] {
            let clock = Clock::new();
            let mut book = active(&clock);
            set(&mut book, &clock, Setting::On);
            save(&mut book, &clock, end);
            assert_eq!(told(&mut book), [(1, Cause::OwnEnd, certainty)]);
            assert_eq!(book.pick(clock.at(0)), None, "an on is not tried again");
        }
    }

    #[test]
    fn the_latch_opens_only_for_the_newest_durable_and_refreshed_on() {
        let clock = Clock::new();
        let mut book = active(&clock);
        let on = set(&mut book, &clock, Setting::On);
        save(&mut book, &clock, DURABLE);
        assert_eq!(told(&mut book), [], "the end comes with the refresh");
        assert!(!book.snapshot().dispatch_on);
        book.refreshed(on, Some(1), clock.at(0));
        assert_eq!(told(&mut book), [(on, Cause::OwnEnd, Certainty::Done)]);
        assert!(book.snapshot().dispatch_on);

        // A failed refresh, then the writer's retry.
        let on = set(&mut book, &clock, Setting::On);
        assert!(!book.snapshot().dispatch_on, "every set closes the latch");
        save(&mut book, &clock, SaveEnd::Durable { revision: 2 });
        book.refreshed(on, None, clock.at(0));
        assert_eq!(told(&mut book), [(on, Cause::OwnEnd, Certainty::Unknown)]);
        book.refreshed(on, Some(1), clock.at(0));
        assert!(!book.snapshot().dispatch_on, "an older revision");
        book.refreshed(on, Some(2), clock.at(0));
        assert!(book.snapshot().dispatch_on);

        // A newer off before the refresh returns.
        let on = set(&mut book, &clock, Setting::On);
        save(&mut book, &clock, SaveEnd::Durable { revision: 3 });
        set(&mut book, &clock, Setting::Off);
        assert_eq!(told(&mut book), [(on, Cause::Replaced, Certainty::Done)]);
        book.refreshed(on, Some(3), clock.at(0));
        assert!(!book.snapshot().dispatch_on);
    }

    #[test]
    fn switch_writer_death_closes_an_open_latch_without_admitting_a_set() {
        let now = Instant::now();
        let controls = Controls::new(move || now);
        controls.step(Book::activate);
        let on = controls
            .step(|book, seen| book.admit_set(Setting::On, seen))
            .expect("admit on");
        let ticket = controls.step(Book::pick).expect("pick on");
        assert!(controls.step(|book, seen| book.enter(ticket.serial, seen)));
        controls.step(|book, seen| book.end(ticket.serial, DURABLE, seen));
        controls.step(|book, seen| book.refreshed(on, Some(1), seen));
        assert!(controls.step(Book::sample).dispatch_on);

        controls.step(Book::switch_writer_ended);
        controls.step(Book::switch_writer_ended);
        controls.step(|book, seen| {
            assert!(!book.sample(seen).dispatch_on);
            assert_eq!(book.last, on);
            assert_eq!(book.want, None);
            assert_eq!(book.settled, Some((Setting::On, 1)));
            assert_eq!(book.phase, Phase::Active);
            assert!(!book.lost);
            assert!(seen.fresh());
            assert_eq!(book.owed_off(), None);
            assert_eq!(told(book), [(on, Cause::OwnEnd, Certainty::Done)]);
        });
    }

    #[test]
    fn switch_writer_death_preserves_debt_and_ticket_evidence() {
        for handoff in [false, true] {
            let clock = Clock::new();
            let mut book = active(&clock);
            let off = set(&mut book, &clock, Setting::Off);
            let ticket = book.pick(clock.at(0)).expect("pick owed off");
            if handoff {
                assert!(book.enter(ticket.serial, clock.at(0)));
                book.end(ticket.serial, SaveEnd::Undecided, clock.at(0));
            }
            let evidence = book.ticket();

            book.switch_writer_ended(clock.at(1));
            assert_eq!(book.ticket(), evidence);
            assert_eq!(book.owed_off(), Some((off, false)));
            assert_eq!(book.last, off);
            assert_eq!(book.want, Some(off));
            assert!(!book.snapshot().dispatch_on);
            assert_eq!(would_tell(&book, off, clock.at(1)), Certainty::Unknown);
            assert_eq!(book.sets[&off].marked, handoff);
            assert_eq!(book.sets[&off].watched, !handoff);
        }
    }

    #[test]
    fn an_unsynced_on_has_no_retry_without_older_debt() {
        let clock = Clock::new();
        let mut book = active(&clock);
        let on = set(&mut book, &clock, Setting::On);
        save(&mut book, &clock, SaveEnd::Unsynced);
        assert_eq!(told(&mut book), [(on, Cause::OwnEnd, Certainty::Unknown)]);
        assert_eq!(book.owed_off(), None);
        assert_eq!(book.pick(clock.at(0)), None);
    }

    #[test]
    fn switch_writer_death_blocks_a_late_refresh_and_orders_pending_fences() {
        for (stop, loss, cause) in [
            (false, false, Cause::OwnEnd),
            (true, false, Cause::Sealed),
            (false, true, Cause::OwnershipLost),
            (true, true, Cause::OwnershipLost),
        ] {
            let clock = Clock::new();
            let mut book = active(&clock);
            let on = set(&mut book, &clock, Setting::On);
            save(&mut book, &clock, DURABLE);
            if loss {
                clock.lose();
            }
            if stop {
                clock.stop(0);
            }

            book.switch_writer_ended(clock.at(1));
            let prior_answer = if stop || loss {
                vec![(on, cause, Certainty::Unknown)]
            } else {
                vec![]
            };
            assert_eq!(told(&mut book), prior_answer);
            assert_eq!(book.phase == Phase::Sealed, stop);
            assert_eq!(book.lost, loss);
            book.refreshed(on, Some(1), clock.at(2));
            assert!(book.sets[&on].refreshed);
            assert!(!book.snapshot().dispatch_on);
            if stop || loss {
                assert!(told(&mut book).is_empty());
            } else {
                assert_eq!(told(&mut book), [(on, cause, Certainty::Done)]);
            }
        }
    }

    #[test]
    fn k61_a_fresh_startup_on_loses_to_stop_and_to_loss() {
        let clock = Clock::new();
        let mut book = Book::default();
        assert!(book.start_decision(Setting::On, clock.at(0)));
        let ticket = book.pick(clock.at(0)).expect("a ticket");
        assert!(book.enter(ticket.serial, clock.at(0)), "positive control");

        for lose in [false, true] {
            let clock = Clock::new();
            let mut book = Book::default();
            book.start_decision(Setting::On, clock.at(0));
            let ticket = book.pick(clock.at(0)).expect("a ticket");
            if lose {
                clock.lose();
            } else {
                clock.stop(0);
            }
            assert!(!book.enter(ticket.serial, clock.at(1)), "lose={lose}");
        }
    }

    #[test]
    fn k62_to_k65_an_entered_start_save_stays_open_while_the_build_runs() {
        let clock = Clock::new();
        let mut book = Book::default();
        book.start_decision(Setting::On, clock.at(0));
        let ticket = entered(&mut book, &clock);
        clock.stop(0);
        book.seal(clock.at(1));
        // K-63: a proven rollback leaves the line open while the build runs.
        book.end(ticket.serial, FAILED, clock.at(2));
        assert_eq!(book.lines(true, clock.at(3)).save_in_flight, None);
        // K-62: the build has returned.
        assert_eq!(
            book.lines(false, clock.at(3)).save_in_flight,
            Some(LineEnd::Done)
        );

        // K-64: still in COMMIT at `cut`.
        let clock = Clock::new();
        let mut book = Book::default();
        book.start_decision(Setting::On, clock.at(0));
        let ticket = entered(&mut book, &clock);
        clock.stop(0);
        book.seal(clock.at(1));
        assert_eq!(book.lines(true, clock.at(CUT)).save_in_flight, None);
        assert_eq!(book.lines(false, clock.at(CUT)).save_in_flight, None);
        book.end(ticket.serial, FAILED, clock.at(CUT + 1));
        assert_eq!(book.lines(false, clock.at(CUT + 1)).save_in_flight, None);
    }

    /// Rule 5 at `cut`: a line open there stays open, whatever settles later.
    #[test]
    fn a_line_open_at_cut_stays_open_after_a_late_end() {
        for (at, line) in [(CUT - 1, Some(LineEnd::Done)), (CUT, None), (CUT + 1, None)] {
            let clock = Clock::new();
            let mut book = active(&clock);
            set(&mut book, &clock, Setting::Off);
            let ticket = entered(&mut book, &clock);
            clock.stop(0);
            book.seal(clock.at(1));
            book.end(ticket.serial, DURABLE, clock.at(at));
            // The evidence of the save stands either way.
            assert_eq!(book.owed_off(), None, "at {at}");
            let lines = book.lines(false, clock.at(CUT + 2));
            assert_eq!(
                (lines.save_in_flight, lines.owed_off),
                (line, line),
                "at {at}"
            );
        }

        // A debt that still waits to enter is open at `cut`, although `cut`
        // drops its ticket.
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::Off);
        book.pick(clock.at(0)).expect("a ticket");
        clock.stop(0);
        book.seal(clock.at(1));
        let lines = book.lines(false, clock.at(CUT));
        assert_eq!((lines.save_in_flight, lines.owed_off), (None, None));
        assert_eq!(book.ticket(), None);

        // The same for a seat that ends late.
        let clock = Clock::new();
        let mut book = active(&clock);
        let start = admitted(&mut book, &clock, R);
        clock.stop(0);
        book.seal(clock.at(1));
        book.end_seat(start.seat, false, clock.at(CUT));
        assert_eq!(book.lines(false, clock.at(CUT + 1)).seats, None);
    }

    #[test]
    fn k66_to_k68_the_owed_off_of_a_begun_build_outlives_t0() {
        let clock = Clock::new();
        let mut book = Book::default();
        clock.stop(0);
        book.seal(clock.at(0));
        assert!(book.start_decision(Setting::Off, clock.at(1)));
        let ticket = book.pick(clock.at(2)).expect("a ticket");
        assert!(book.enter(ticket.serial, clock.at(CUT - 1)), "K-66");
        book.end(ticket.serial, DURABLE, clock.at(CUT - 1));
        assert_eq!(book.owed_off(), None);
        assert_eq!(book.lines(true, clock.at(CUT - 1)).owed_off, None);
        assert_eq!(
            book.lines(false, clock.at(CUT - 1)).owed_off,
            Some(LineEnd::Done)
        );

        // K-66b: the loss is visible before `enter`. K-67: `cut` is.
        for (lose, at) in [(true, 2), (false, CUT)] {
            let clock = Clock::new();
            let mut book = Book::default();
            book.start_decision(Setting::Off, clock.at(0));
            let ticket = book.pick(clock.at(0)).expect("a ticket");
            clock.stop(0);
            if lose {
                clock.lose();
            }
            assert!(!book.enter(ticket.serial, clock.at(at)), "lose={lose}");
            assert_eq!(book.owed_off(), Some((0, false)));
            assert_eq!(book.lines(false, clock.at(at)).owed_off, None);
        }

        // K-68: entered before `cut`, the commit lands after it.
        let clock = Clock::new();
        let mut book = Book::default();
        book.start_decision(Setting::Off, clock.at(0));
        let ticket = book.pick(clock.at(0)).expect("a ticket");
        clock.stop(0);
        assert!(book.enter(ticket.serial, clock.at(CUT - 1)));
        assert_eq!(book.lines(false, clock.at(CUT)).owed_off, None);
    }

    #[test]
    fn k74_and_k75_no_line_is_done_while_something_can_still_happen() {
        // K-74: a second save is still possible after the first end.
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::Off);
        let ticket = entered(&mut book, &clock);
        clock.stop(0);
        book.seal(clock.at(1));
        book.end(ticket.serial, FAILED, clock.at(2));
        let lines = book.lines(false, clock.at(3));
        assert_eq!((lines.save_in_flight, lines.owed_off), (None, None));

        // K-75: sealed with no debt while the build has not decided.
        let clock = Clock::new();
        let mut book = Book::default();
        clock.stop(0);
        let lines = book.lines(true, clock.at(1));
        assert_eq!(
            (lines.save_in_flight, lines.owed_off, lines.seats),
            (None, None, None)
        );
        book.start_decision(Setting::Off, clock.at(2));
        save(&mut book, &clock, DURABLE);
        let lines = book.lines(false, clock.at(3));
        assert_eq!(
            (lines.save_in_flight, lines.owed_off, lines.seats),
            (
                Some(LineEnd::Done),
                Some(LineEnd::Done),
                Some(LineEnd::Done)
            )
        );
    }

    /// Debt 1 stuck, `on` set 2 entered, then the stop.
    fn stuck_with_entered_on(clock: &Clock) -> (Book, Ticket) {
        let mut book = active(clock);
        set(&mut book, clock, Setting::Off);
        save(&mut book, clock, REFUSED);
        set(&mut book, clock, Setting::On);
        let ticket = entered(&mut book, clock);
        clock.stop(0);
        book.seal(clock.at(1));
        assert_eq!(book.lines(false, clock.at(2)).owed_off, None, "live");
        (book, ticket)
    }

    #[test]
    fn k76_a_stuck_debt_fails_when_its_last_live_replacement_ends() {
        // a: durable before `cut`.
        let clock = Clock::new();
        let (mut book, on) = stuck_with_entered_on(&clock);
        book.end(on.serial, DURABLE, clock.at(3));
        assert_eq!(book.lines(false, clock.at(4)).owed_off, Some(LineEnd::Done));

        // b: proven not committed.
        let clock = Clock::new();
        let (mut book, on) = stuck_with_entered_on(&clock);
        book.end(on.serial, FAILED, clock.at(3));
        assert_eq!(
            book.lines(false, clock.at(4)).owed_off,
            Some(LineEnd::Failed)
        );

        // c and d: unsynced, then the retry.
        for (retry_end, line) in [(DURABLE, LineEnd::Done), (REFUSED, LineEnd::Failed)] {
            let clock = Clock::new();
            let (mut book, on) = stuck_with_entered_on(&clock);
            book.end(on.serial, SaveEnd::Unsynced, clock.at(3));
            assert_eq!(book.lines(false, clock.at(4)).owed_off, None);
            let retry = book.pick(clock.at(5)).expect("a ticket");
            assert!(book.enter(retry.serial, clock.at(5)));
            book.end(retry.serial, retry_end, clock.at(6));
            assert_eq!(book.lines(false, clock.at(7)).owed_off, Some(line));
            assert_eq!(book.pick(clock.at(8)), None, "no further retry");
        }

        // e: not known at `cut`. The ledger misses the open line.
        let clock = Clock::new();
        let (mut book, _) = stuck_with_entered_on(&clock);
        assert_eq!(book.lines(false, clock.at(CUT)).owed_off, None);
    }

    #[test]
    fn k77_a_picked_on_is_no_replacement_once_stop_drops_it() {
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::Off);
        save(&mut book, &clock, REFUSED);
        set(&mut book, &clock, Setting::On);
        book.pick(clock.at(0)).expect("a ticket");
        let _ = book.take_answers();
        clock.stop(0);
        let lines = book.lines(false, clock.at(1));
        assert_eq!(
            told(&mut book),
            [(2, Cause::Sealed, Certainty::NotExecuted)]
        );
        assert_eq!(lines.owed_off, Some(LineEnd::Failed));
    }

    #[test]
    fn k78_a_published_t0_refuses_every_fresh_permission_before_the_seal() {
        let clock = Clock::new();
        let mut book = switched_on(&clock);
        let first = book
            .admit(R, None, Origin::Owner, Row::On, clock.at(0))
            .expect("an admission");
        book.settle_entry(R, first.entry, Effect::CommittedNoRun, clock.at(0));
        clock.stop(0);
        assert_eq!(
            book.admit(R, Some(first.seat), Origin::Owner, Row::On, clock.at(1)),
            Err(Refusal::ShuttingDown),
            "the separate claim after an exhaustion"
        );
        assert_eq!(
            book.launch_sample(R, clock.at(1))
                .certainty(Certainty::NotExecuted),
            Certainty::Unknown
        );
        assert_eq!(
            book.admit_set(Setting::On, clock.at(1)),
            Err(SetRefusal::ShuttingDown)
        );
        assert_eq!(
            book.register_batch(clock.at(1)),
            Err(BatchRefusal::ShuttingDown)
        );
        let mut dormant = Book::default();
        dormant.activate(clock.at(1));
        assert_eq!(
            dormant.admit(R, None, Origin::Owner, Row::On, clock.at(1)),
            Err(Refusal::ShuttingDown)
        );
    }

    #[test]
    fn k79_a_step_that_read_no_t0_is_earlier_and_stop_finds_its_grant() {
        let clock = Clock::new();
        let mut book = switched_on(&clock);
        let seen = clock.at(0);
        clock.stop(0);
        let admitted = book
            .admit(R, None, Origin::Owner, Row::On, seen)
            .expect("an admission");
        book.seal(clock.at(1));
        assert_eq!(book.lines(false, clock.at(2)).seats, None);
        book.end_seat(admitted.seat, false, clock.at(3));
        assert_eq!(book.lines(false, clock.at(4)).seats, Some(LineEnd::Done));
    }

    #[test]
    fn k34_to_k36_and_k79b_go_needs_the_seat_the_owner_and_a_time_before_cut() {
        let clock = Clock::new();
        let mut book = switched_on(&clock);
        let admitted = book
            .admit(R, None, Origin::Automatic, Row::On, clock.at(0))
            .expect("an admission");
        assert!(book.go(admitted.seat, clock.at(0)));
        clock.stop(0);
        assert!(book.go(admitted.seat, clock.at(CUT - 1)), "seal pending");
        assert_eq!(book.phase, Phase::Active, "`go` applies nothing");
        book.seal(clock.at(1));
        assert!(book.go(admitted.seat, clock.at(CUT - 1)));
        assert!(!book.go(admitted.seat, clock.at(CUT)));
        assert!(!book.go(admitted.seat, clock.at(CUT + 1)));
        clock.lose();
        assert!(!book.go(admitted.seat, clock.at(2)));

        let clock = Clock::new();
        let mut book = switched_on(&clock);
        let admitted = book
            .admit(R, None, Origin::Owner, Row::On, clock.at(0))
            .expect("an admission");
        book.end_seat(admitted.seat, false, clock.at(0));
        assert!(!book.go(admitted.seat, clock.at(0)), "no seat");
    }

    #[test]
    fn k81_the_seal_answers_before_the_end_of_the_same_step() {
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::On);
        let ticket = entered(&mut book, &clock);
        clock.stop(0);
        book.end(ticket.serial, DURABLE, clock.at(1));
        assert_eq!(told(&mut book), [(1, Cause::Sealed, Certainty::Unknown)]);
        assert!(!book.snapshot().dispatch_on);
    }

    #[test]
    fn k83_a_loss_before_the_stop_owner_runs_refuses_everything() {
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::Off);
        let ticket = book.pick(clock.at(0)).expect("a ticket");
        clock.lose();
        clock.stop(0);
        assert_eq!(book.pick(clock.at(1)), None);
        assert_eq!(
            told(&mut book),
            [(1, Cause::OwnershipLost, Certainty::NotExecuted)]
        );
        assert!(!book.enter(ticket.serial, clock.at(1)));
    }

    #[test]
    fn k86_a_visible_loss_refuses_while_t0_is_still_missing() {
        let clock = Clock::new();
        let mut book = switched_on(&clock);
        let admitted = book
            .admit(R, None, Origin::Owner, Row::On, clock.at(0))
            .expect("an admission");
        set(&mut book, &clock, Setting::Off);
        let ticket = book.pick(clock.at(0)).expect("a ticket");
        clock.lose();
        assert!(!book.enter(ticket.serial, clock.at(1)));
        assert!(!book.go(admitted.seat, clock.at(1)));
        assert_eq!(
            book.admit(R, None, Origin::Owner, Row::On, clock.at(1)),
            Err(Refusal::OwnershipLost)
        );
        assert_eq!(
            told(&mut book),
            [(2, Cause::OwnershipLost, Certainty::NotExecuted)]
        );
        assert_eq!(
            book.admit_set(Setting::On, clock.at(1)),
            Err(SetRefusal::OwnershipLost)
        );
        assert_eq!(
            book.register_batch(clock.at(1)),
            Err(BatchRefusal::OwnershipLost)
        );
        assert!(!book.snapshot().dispatch_on);
        // T0 follows, and the next step seals.
        clock.stop(2);
        assert_eq!(
            book.lines(false, clock.at(3)).save_in_flight,
            Some(LineEnd::Done)
        );
    }

    /// Publishes a loss and its T0 between the two reads of one observation,
    /// or before both.
    fn lose_and_stop(clock: &Clock) {
        clock.lose();
        clock.stop(0);
    }

    #[test]
    fn k87a_a_loss_published_between_the_reads_is_seen_as_the_loss() {
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::On);
        let seen = clock
            .fences
            .see_between(|| lose_and_stop(&clock), || clock.base);
        assert_eq!((seen.t0(), seen.lost()), (None, true));
        assert_eq!(
            book.admit_set(Setting::Off, seen),
            Err(SetRefusal::OwnershipLost)
        );
        assert_eq!(
            told(&mut book),
            [(1, Cause::OwnershipLost, Certainty::NotExecuted)]
        );
    }

    #[test]
    fn k87b_to_k87d_the_code_is_ownership_once_a_loss_is_recorded() {
        // K-87b: both published before the step: one event.
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::On);
        lose_and_stop(&clock);
        book.seal(clock.at(1));
        assert_eq!(
            told(&mut book),
            [(1, Cause::OwnershipLost, Certainty::NotExecuted)]
        );

        // K-87c: both published after the reads: the step is earlier.
        let clock = Clock::new();
        let mut book = active(&clock);
        let seen = clock.fences.see_between(
            || (),
            || {
                lose_and_stop(&clock);
                clock.base
            },
        );
        assert!(seen.fresh());
        assert_eq!(book.admit_set(Setting::On, seen), Ok(1));

        // K-87d: stop by a signal first, the loss later.
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::Off);
        entered(&mut book, &clock);
        clock.stop(0);
        book.seal(clock.at(1));
        clock.lose();
        book.seal(clock.at(2));
        assert_eq!(told(&mut book), [(1, Cause::Sealed, Certainty::Unknown)]);
        assert_eq!(
            book.admit_set(Setting::Off, clock.at(3)),
            Err(SetRefusal::OwnershipLost)
        );
    }

    #[test]
    fn t0_is_set_once() {
        let clock = Clock::new();
        assert!(
            clock
                .fences
                .publish_stop(clock.base + Duration::from_secs(1))
        );
        assert!(
            !clock
                .fences
                .publish_stop(clock.base + Duration::from_secs(2))
        );
        assert_eq!(clock.fences.t0(), Some(clock.base + Duration::from_secs(1)));
    }

    #[test]
    fn t1_the_whole_policy_matrix() {
        use Refusal::{Interrupted, SwitchedOff, Unreadable};
        #[derive(Debug, Clone, Copy)]
        enum Column {
            OnOpen,
            OnClosed,
            Off,
            Unreadable,
        }
        let columns = [
            Column::OnOpen,
            Column::OnClosed,
            Column::Off,
            Column::Unreadable,
        ];
        let automatic = [None, Some(SwitchedOff), Some(SwitchedOff), Some(Unreadable)];
        let owner = [None, None, None, Some(Unreadable)];
        for (origin, expected) in [(Origin::Automatic, automatic), (Origin::Owner, owner)] {
            for (column, expected) in columns.into_iter().zip(expected) {
                let clock = Clock::new();
                let mut book = match column {
                    Column::OnOpen => switched_on(&clock),
                    _ => active(&clock),
                };
                let row = match column {
                    Column::OnOpen | Column::OnClosed => Row::On,
                    Column::Off => Row::Off,
                    Column::Unreadable => Row::Unreadable,
                };
                let got = book.admit(R, None, origin, row, clock.at(0));
                assert_eq!(got.err(), expected, "{origin:?} {column:?}");
            }
        }
        // The latch alone is not enough: the row read now must say on.
        let clock = Clock::new();
        let got = switched_on(&clock).admit(R, None, Origin::Automatic, Row::Off, clock.at(0));
        assert_eq!(got.err(), Some(SwitchedOff));
        // A batch start needs its own batch to be the active one.
        for (row, expected) in [
            (Row::On, None),
            (Row::Off, None),
            (Row::Unreadable, Some(Unreadable)),
        ] {
            let clock = Clock::new();
            let mut book = active(&clock);
            let id = book.register_batch(clock.at(0)).expect("a batch");
            let got = book.admit(R, None, Origin::Batch(id), row, clock.at(0));
            assert_eq!(got.err(), expected, "{row:?}");
            let other = book.admit(R, None, Origin::Batch(id + 1), row, clock.at(0));
            assert_eq!(other.err(), Some(Interrupted));
        }
        // Dormant and sealed start nothing, whatever the origin.
        for origin in [Origin::Automatic, Origin::Owner, Origin::Batch(1)] {
            let clock = Clock::new();
            let got = Book::default().admit(R, None, origin, Row::On, clock.at(0));
            assert_eq!(got.err(), Some(Refusal::ShuttingDown), "{origin:?}");
        }
        assert_eq!(Origin::default(), Origin::Automatic);
    }

    fn admitted(book: &mut Book, clock: &Clock, request: RequestId) -> Admission {
        book.admit(request, None, Origin::Owner, Row::On, clock.at(0))
            .expect("an admission")
    }

    fn certainty(sample: &LaunchSample) -> Certainty {
        sample.certainty(Certainty::NotExecuted)
    }

    #[test]
    fn k39_to_k41_and_k48_cancel_is_ordered_against_admission() {
        // K-39: stopped first. K-48 is the same step for a lost observer.
        let clock = Clock::new();
        let mut book = active(&clock);
        let sample = book.stop_watching(R, clock.at(0));
        assert_eq!(certainty(&sample), Certainty::NotExecuted);
        assert_eq!(
            book.admit(R, None, Origin::Owner, Row::On, clock.at(0)),
            Err(Refusal::Interrupted)
        );
        assert_eq!(book.launch_sample(R, clock.at(0)), LaunchSample::default());

        // K-40: admitted first; the commit goes on.
        let clock = Clock::new();
        let mut book = active(&clock);
        let first = admitted(&mut book, &clock, R);
        let sample = book.stop_watching(R, clock.at(0));
        assert_eq!(certainty(&sample), Certainty::Unknown);
        let run = "run_1".to_owned();
        book.settle_entry(
            R,
            first.entry,
            Effect::Committed { run: run.clone() },
            clock.at(1),
        );
        assert_eq!(live(&book, R).runs, [run]);
        let reply = book.launch_sample(R, clock.at(1));
        assert_eq!(certainty(&reply), Certainty::Unknown);
        assert_eq!(
            reply.runs,
            Vec::<String>::new(),
            "sampled before the commit"
        );
        assert!(book.go(first.seat, clock.at(1)));

        // K-41: proven not committed before the cancel.
        let clock = Clock::new();
        let mut book = active(&clock);
        let first = admitted(&mut book, &clock, R);
        book.settle_entry(R, first.entry, Effect::NotCommitted, clock.at(0));
        let sample = book.stop_watching(R, clock.at(0));
        assert_eq!(certainty(&sample), Certainty::NotExecuted);
        assert_eq!(sample.certainty(Certainty::Unknown), Certainty::Unknown);
    }

    #[test]
    fn k42_to_k45_a_retry_exhaustion_is_an_effect_without_a_run() {
        // K-42 and K-43: admitted, then committed.
        let clock = Clock::new();
        let mut book = active(&clock);
        let first = admitted(&mut book, &clock, R);
        assert_eq!(
            certainty(&book.launch_sample(R, clock.at(0))),
            Certainty::Unknown
        );
        book.settle_entry(R, first.entry, Effect::CommittedNoRun, clock.at(0));
        assert_eq!(
            certainty(&book.launch_sample(R, clock.at(0))),
            Certainty::Unknown
        );
        book.settle_entry(R, first.entry, Effect::NotCommitted, clock.at(0));
        assert_eq!(
            certainty(&book.launch_sample(R, clock.at(0))),
            Certainty::Unknown,
            "a known end does not change"
        );

        // K-45: the cancel between the two writes refuses the claim.
        book.stop_watching(R, clock.at(1));
        assert_eq!(
            book.admit(R, Some(first.seat), Origin::Owner, Row::On, clock.at(1)),
            Err(Refusal::Interrupted)
        );

        // Positive control: the second write uses the same seat.
        let clock = Clock::new();
        let mut book = active(&clock);
        let first = admitted(&mut book, &clock, R);
        book.settle_entry(R, first.entry, Effect::CommittedNoRun, clock.at(0));
        let second = book
            .admit(R, Some(first.seat), Origin::Owner, Row::On, clock.at(0))
            .expect("an admission");
        assert_eq!((second.seat, second.entry), (first.seat, 1));

        // K-44: undecided, then proven rolled back.
        let clock = Clock::new();
        let mut book = active(&clock);
        let first = admitted(&mut book, &clock, R);
        book.settle_entry(R, first.entry, Effect::Undecided, clock.at(0));
        assert_eq!(
            certainty(&book.launch_sample(R, clock.at(0))),
            Certainty::Unknown
        );
        book.settle_entry(R, first.entry, Effect::NotCommitted, clock.at(0));
        assert_eq!(
            certainty(&book.launch_sample(R, clock.at(0))),
            Certainty::NotExecuted
        );
    }

    #[test]
    fn k46_and_k47_the_seal_and_an_ended_batch() {
        // K-46: one run observed and one exhaustion committed, then the seal.
        let clock = Clock::new();
        let mut book = active(&clock);
        book.observe(R, Origin::Owner, "run_1".to_owned(), clock.at(0));
        let first = admitted(&mut book, &clock, R);
        book.settle_entry(R, first.entry, Effect::CommittedNoRun, clock.at(0));
        let only_observed = RequestId(2);
        book.observe(
            only_observed,
            Origin::Owner,
            "run_2".to_owned(),
            clock.at(0),
        );
        clock.stop(0);
        book.seal(clock.at(1));
        assert_eq!(
            certainty(&book.launch_sample(R, clock.at(0))),
            Certainty::Unknown
        );
        let observed = book.launch_sample(only_observed, clock.at(1));
        assert_eq!(certainty(&observed), Certainty::NotExecuted);
        assert_eq!(observed.runs, Vec::<String>::new());
        // The seal stopped both requests.
        assert!(book.requests.values().all(|r| r.interrupted.is_some()));

        // K-47: a set ends the batch; its settled start does not hold it.
        let clock = Clock::new();
        let mut book = active(&clock);
        let id = book.register_batch(clock.at(0)).expect("a batch");
        let start = book
            .admit(R, None, Origin::Batch(id), Row::On, clock.at(0))
            .expect("an admission");
        book.settle_entry(R, start.entry, Effect::CommittedNoRun, clock.at(0));
        book.end_seat(start.seat, false, clock.at(0));
        set(&mut book, &clock, Setting::Off);
        assert_eq!(book.batch, Batch::Ending(id));
        book.release_batch(id, clock.at(1));
        assert_eq!(book.batch, Batch::Idle);
    }

    #[test]
    fn t9_a_batch_waits_for_its_starts_and_only_its_own_guard_clears_it() {
        let clock = Clock::new();
        let mut book = active(&clock);
        let first = book.register_batch(clock.at(0)).expect("a batch");
        assert_eq!(book.register_batch(clock.at(0)), Err(BatchRefusal::Busy));
        let start = book
            .admit(R, None, Origin::Batch(first), Row::Off, clock.at(0))
            .expect("an admission");
        book.end_batch(first, clock.at(0));
        assert_eq!(
            book.admit(R, None, Origin::Batch(first), Row::Off, clock.at(0)),
            Err(Refusal::Interrupted)
        );
        book.release_batch(first, clock.at(0));
        assert_eq!(book.batch, Batch::Ending(first), "a start is admitted");
        assert_eq!(book.register_batch(clock.at(0)), Err(BatchRefusal::Busy));
        book.end_seat(start.seat, false, clock.at(0));
        assert_eq!(book.batch, Batch::Idle);
        let second = book.register_batch(clock.at(0)).expect("a batch");
        book.release_batch(first, clock.at(0));
        assert_eq!(book.batch, Batch::Active(second), "an old guard");
    }

    #[test]
    fn a_batch_needs_dispatch_off_and_no_on_in_progress() {
        let clock = Clock::new();
        assert_eq!(
            switched_on(&clock).register_batch(clock.at(0)),
            Err(BatchRefusal::DispatchOn)
        );
        // Waiting, unsynced, undecided and durable but not refreshed.
        for end in [
            None,
            Some(SaveEnd::Unsynced),
            Some(SaveEnd::Undecided),
            Some(DURABLE),
        ] {
            let mut book = active(&clock);
            set(&mut book, &clock, Setting::On);
            if let Some(end) = end {
                save(&mut book, &clock, end);
            }
            assert_eq!(
                book.register_batch(clock.at(0)),
                Err(BatchRefusal::DispatchOn),
                "{end:?}"
            );
        }
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::On);
        save(&mut book, &clock, FAILED);
        assert!(book.register_batch(clock.at(0)).is_ok());
    }

    #[test]
    fn a_debt_carried_twice_can_still_land_for_the_first_off() {
        let clock = Clock::new();
        let mut book = active(&clock);
        for _ in 0..3 {
            set(&mut book, &clock, Setting::Off);
        }
        assert_eq!(book.owed_off(), Some((3, false)));
        // Each was answered when it was replaced, while the debt that carried
        // it could still be presented. A later cut changes no given answer.
        clock.stop(0);
        book.seal(clock.at(CUT));
        assert_eq!(
            told(&mut book),
            [
                (1, Cause::Replaced, Certainty::Unknown),
                (2, Cause::Replaced, Certainty::Unknown),
                (3, Cause::Sealed, Certainty::NotExecuted),
            ]
        );
    }

    #[test]
    fn activation_opens_the_latch_only_for_a_refreshed_start_on() {
        for refreshed in [false, true] {
            let clock = Clock::new();
            let mut book = Book::default();
            assert!(book.start_decision(Setting::On, clock.at(0)));
            save(&mut book, &clock, DURABLE);
            if refreshed {
                book.refreshed(0, Some(1), clock.at(0));
            }
            assert!(!book.snapshot().dispatch_on, "a dormant book is closed");
            book.activate(clock.at(0));
            assert_eq!(book.snapshot().dispatch_on, refreshed);
        }
    }

    #[test]
    fn an_observed_run_is_no_effect_of_the_request() {
        let clock = Clock::new();
        let mut book = active(&clock);
        book.observe(R, Origin::Owner, "run_1".to_owned(), clock.at(0));
        let sample = book.launch_sample(R, clock.at(0));
        assert_eq!(certainty(&sample), Certainty::NotExecuted);
        assert_eq!(sample.runs, Vec::<String>::new(), "not committed by it");
        admitted(&mut book, &clock, R);
        assert_eq!(
            certainty(&book.launch_sample(R, clock.at(0))),
            Certainty::Unknown
        );
    }

    #[test]
    fn an_unsynced_on_under_a_newer_off_still_refuses_a_batch() {
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::On);
        save(&mut book, &clock, SaveEnd::Unsynced);
        set(&mut book, &clock, Setting::Off);
        assert_eq!(
            book.register_batch(clock.at(0)),
            Err(BatchRefusal::DispatchOn)
        );
        save(&mut book, &clock, DURABLE);
        assert!(book.register_batch(clock.at(0)).is_ok());
    }

    #[test]
    fn a_lost_client_gets_no_answer_and_its_debt_stays() {
        let clock = Clock::new();
        let mut book = active(&clock);
        let off = set(&mut book, &clock, Setting::Off);
        book.lose_observer(off, clock.at(0));
        save(&mut book, &clock, FAILED);
        assert_eq!(told(&mut book), []);
        assert_eq!(book.pick(clock.at(0)).expect("a ticket").number, off);
    }

    /// The request's log as it stands, whatever its reply said.
    fn live(book: &Book, request: RequestId) -> LaunchSample {
        LaunchSample::of(&book.requests[&request].log)
    }

    /// A step's way to learn that nothing fresh may start.
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Fence {
        /// T0 is published and the locked step of Stop has not run.
        PendingStop,
        /// The loss is visible and T0 is not.
        Loss,
        /// Both, neither applied yet.
        LossAndStop,
        /// The seal has been applied.
        Sealed,
    }

    const FENCES: [Fence; 4] = [
        Fence::PendingStop,
        Fence::Loss,
        Fence::LossAndStop,
        Fence::Sealed,
    ];

    fn raise(fence: Fence, clock: &Clock, book: &mut Book) {
        if matches!(fence, Fence::Loss | Fence::LossAndStop) {
            clock.lose();
        }
        if fence != Fence::Loss {
            clock.stop(0);
        }
        if fence == Fence::Sealed {
            book.seal(clock.at(0));
        }
    }

    #[test]
    fn a_status_sample_applies_a_pending_stop_or_loss_first() {
        let closed = Sample {
            dispatch_on: false,
            batch_active: false,
        };
        for fence in [Fence::PendingStop, Fence::Loss, Fence::LossAndStop] {
            // Against a durable, refreshed `on`.
            let clock = Clock::new();
            let mut book = switched_on(&clock);
            assert!(book.sample(clock.at(0)).dispatch_on, "positive control");
            raise(fence, &clock, &mut book);
            assert_eq!(book.sample(clock.at(1)), closed, "{fence:?}");

            // Against an active batch.
            let clock = Clock::new();
            let mut book = active(&clock);
            book.register_batch(clock.at(0)).expect("a batch");
            assert!(book.sample(clock.at(0)).batch_active, "positive control");
            raise(fence, &clock, &mut book);
            assert_eq!(book.sample(clock.at(1)), closed, "{fence:?}");
        }
    }

    #[test]
    fn a_status_sample_answers_watchers_as_any_step_and_keeps_given_answers() {
        // Stop first, the loss later.
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::On);
        entered(&mut book, &clock);
        clock.stop(0);
        book.sample(clock.at(1));
        assert_eq!(told(&mut book), [(1, Cause::Sealed, Certainty::Unknown)]);
        clock.lose();
        book.sample(clock.at(2));
        assert_eq!(told(&mut book), [], "answered once");

        // Both pending are one event under the code for ownership.
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::On);
        entered(&mut book, &clock);
        raise(Fence::LossAndStop, &clock, &mut book);
        book.sample(clock.at(1));
        assert_eq!(
            told(&mut book),
            [(1, Cause::OwnershipLost, Certainty::Unknown)]
        );
    }

    #[test]
    fn no_fence_lets_the_latch_open_again() {
        for fence in FENCES {
            // A refresh that returns late.
            let clock = Clock::new();
            let mut book = active(&clock);
            let on = set(&mut book, &clock, Setting::On);
            save(&mut book, &clock, DURABLE);
            raise(fence, &clock, &mut book);
            book.refreshed(on, Some(1), clock.at(1));
            assert!(!book.snapshot().dispatch_on, "{fence:?}");

            // Activation with a refreshed start `on`.
            let clock = Clock::new();
            let mut book = Book::default();
            book.start_decision(Setting::On, clock.at(0));
            save(&mut book, &clock, DURABLE);
            book.refreshed(0, Some(1), clock.at(0));
            raise(fence, &clock, &mut book);
            book.activate(clock.at(1));
            assert!(!book.snapshot().dispatch_on, "{fence:?}");
        }
    }

    #[test]
    fn t1_no_origin_starts_or_writes_after_a_stop_or_a_loss() {
        for fence in FENCES {
            for origin in [Origin::Automatic, Origin::Owner, Origin::Batch(1)] {
                let clock = Clock::new();
                let mut book = if origin == Origin::Batch(1) {
                    let mut book = active(&clock);
                    assert_eq!(book.register_batch(clock.at(0)), Ok(1));
                    book
                } else {
                    switched_on(&clock)
                };
                raise(fence, &clock, &mut book);
                let expected = match fence {
                    Fence::Loss | Fence::LossAndStop => Refusal::OwnershipLost,
                    Fence::PendingStop | Fence::Sealed => Refusal::ShuttingDown,
                };
                let got = book.admit(R, None, origin, Row::On, clock.at(1));
                assert_eq!(got, Err(expected), "{fence:?} {origin:?}");
                assert!(book.seats.is_empty() && book.seat_serial == 0);
                assert_eq!(book.requests[&R].log, [], "nothing logged");
            }
        }
    }

    #[test]
    fn not_entered_drops_a_picked_ticket_and_keeps_an_entered_one() {
        // Picked: proven without effect, and nobody is answered by it.
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::On);
        let ticket = book.pick(clock.at(0)).expect("a ticket");
        book.end(ticket.serial, SaveEnd::NotEntered, clock.at(0));
        assert_eq!(book.ticket(), None);
        assert_eq!(told(&mut book), []);

        // Entered: the end contradicts `enter`, so it proves nothing.
        let clock = Clock::new();
        let mut book = active(&clock);
        set(&mut book, &clock, Setting::On);
        let ticket = entered(&mut book, &clock);
        book.end(ticket.serial, SaveEnd::NotEntered, clock.at(0));
        assert_eq!(book.ticket().map(|t| t.serial), Some(ticket.serial));
        assert_eq!(told(&mut book), [(1, Cause::OwnEnd, Certainty::Unknown)]);
        // The same serial, later proven rolled back.
        book.end(ticket.serial, FAILED, clock.at(1));
        assert_eq!(book.ticket(), None);
        assert_eq!(would_tell(&book, 1, clock.at(1)), Certainty::Unknown);
    }

    /// Every way a batch's watching ends.
    #[derive(Debug, Clone, Copy)]
    enum BatchEnd {
        Cancel,
        Guard,
        NewSet,
        Loss,
        Seal,
    }

    fn end_the_batch(end: BatchEnd, id: u64, clock: &Clock, book: &mut Book) {
        match end {
            BatchEnd::Cancel => book.end_batch(id, clock.at(1)),
            BatchEnd::Guard => book.release_batch(id, clock.at(1)),
            BatchEnd::NewSet => {
                set(book, clock, Setting::Off);
            }
            BatchEnd::Loss => {
                clock.lose();
                book.seal(clock.at(1));
            }
            BatchEnd::Seal => {
                clock.stop(0);
                book.seal(clock.at(1));
            }
        }
    }

    #[test]
    fn k45_to_k48_a_batch_end_samples_once_in_its_own_step() {
        use BatchEnd::{Cancel, Guard, Loss, NewSet, Seal};
        for end in [Cancel, Guard, NewSet, Loss, Seal] {
            for open in [Effect::Admitted, Effect::Undecided] {
                for rollback_first in [false, true] {
                    let clock = Clock::new();
                    let mut book = active(&clock);
                    let id = book.register_batch(clock.at(0)).expect("a batch");
                    let start = book
                        .admit(R, None, Origin::Batch(id), Row::On, clock.at(0))
                        .expect("an admission");
                    book.settle_entry(R, start.entry, open.clone(), clock.at(0));
                    if rollback_first {
                        book.settle_entry(R, start.entry, Effect::NotCommitted, clock.at(0));
                    }
                    end_the_batch(end, id, &clock, &mut book);
                    book.settle_entry(R, start.entry, Effect::NotCommitted, clock.at(1));
                    assert_eq!(certainty(&live(&book, R)), Certainty::NotExecuted);
                    let expected = if rollback_first {
                        Certainty::NotExecuted
                    } else {
                        Certainty::Unknown
                    };
                    let case = format!("{end:?} {open:?} rollback_first={rollback_first}");
                    let reply = book.launch_sample(R, clock.at(1));
                    assert_eq!(certainty(&reply), expected, "{case}");
                    // T-19: a second interruption reads the first sample.
                    let again = book.stop_watching(R, clock.at(1));
                    assert_eq!(again, reply, "{case}");
                    assert_eq!(book.batch, Batch::Ending(id), "{case}");
                }
            }
        }
    }

    #[test]
    fn k41_to_k46_a_cancel_or_the_seal_samples_once_in_its_own_step() {
        for seal in [false, true] {
            for open in [Effect::Admitted, Effect::Undecided] {
                for rollback_first in [false, true] {
                    let clock = Clock::new();
                    let mut book = active(&clock);
                    let first = admitted(&mut book, &clock, R);
                    book.settle_entry(R, first.entry, open.clone(), clock.at(0));
                    if rollback_first {
                        book.settle_entry(R, first.entry, Effect::NotCommitted, clock.at(0));
                    }
                    if seal {
                        clock.stop(0);
                        book.seal(clock.at(1));
                    } else {
                        book.stop_watching(R, clock.at(1));
                    }
                    book.settle_entry(R, first.entry, Effect::NotCommitted, clock.at(1));
                    let expected = if rollback_first {
                        Certainty::NotExecuted
                    } else {
                        Certainty::Unknown
                    };
                    let case = format!("seal={seal} {open:?} rollback_first={rollback_first}");
                    let reply = book.stop_watching(R, clock.at(2));
                    assert_eq!(certainty(&reply), expected, "{case}");
                    // Neither a later seal nor a later cancel samples again.
                    clock.stop(0);
                    book.seal(clock.at(3));
                    assert_eq!(book.launch_sample(R, clock.at(3)), reply, "{case}");
                    assert_eq!(certainty(&live(&book, R)), Certainty::NotExecuted);
                }
            }
        }
    }

    #[test]
    fn k46_the_step_that_records_an_end_applies_a_pending_seal_first() {
        let clock = Clock::new();
        let mut book = active(&clock);
        let first = admitted(&mut book, &clock, R);
        clock.stop(0);
        // One call: it seals, which samples, and then records the rollback.
        book.settle_entry(R, first.entry, Effect::NotCommitted, clock.at(1));
        let reply = book.launch_sample(R, clock.at(1));
        assert_eq!(certainty(&reply), Certainty::Unknown);
        assert_eq!(certainty(&live(&book, R)), Certainty::NotExecuted);

        // A reply asked while the seal is pending is the seal's sample too.
        let clock = Clock::new();
        let mut book = active(&clock);
        let first = admitted(&mut book, &clock, R);
        clock.stop(0);
        let reply = book.launch_sample(R, clock.at(1));
        book.settle_entry(R, first.entry, Effect::NotCommitted, clock.at(1));
        assert_eq!(certainty(&reply), Certainty::Unknown);
        assert_eq!(book.launch_sample(R, clock.at(2)), reply);
    }

    /// A refused further write allocates and logs nothing.
    fn assert_no_seat(
        book: &mut Book,
        clock: &Clock,
        request: RequestId,
        seat: SeatId,
        origin: Origin,
    ) {
        let before = (book.seats.len(), book.seat_serial);
        let logged = book.requests.get(&request).map(|r| r.log.clone());
        let got = book.admit(request, Some(seat), origin, Row::On, clock.at(0));
        assert_eq!(got, Err(Refusal::SeatMismatch), "{seat:?} {origin:?}");
        assert_eq!((book.seats.len(), book.seat_serial), before);
        assert_eq!(book.requests.get(&request).map(|r| r.log.clone()), logged);
    }

    #[test]
    fn a_further_write_needs_the_live_seat_of_the_same_start() {
        let other = RequestId(2);
        let clock = Clock::new();
        let mut book = active(&clock);
        let id = book.register_batch(clock.at(0)).expect("a batch");
        let first = admitted(&mut book, &clock, R);
        // The write before has no known end.
        assert_no_seat(&mut book, &clock, R, first.seat, Origin::Owner);
        book.settle_entry(R, first.entry, Effect::Undecided, clock.at(0));
        assert_no_seat(&mut book, &clock, R, first.seat, Origin::Owner);
        // Foreign, of another origin, missing.
        let mut book = active(&clock);
        let id_again = book.register_batch(clock.at(0)).expect("a batch");
        assert_eq!(id, id_again);
        let first = admitted(&mut book, &clock, R);
        book.settle_entry(R, first.entry, Effect::CommittedNoRun, clock.at(0));
        assert_no_seat(&mut book, &clock, other, first.seat, Origin::Owner);
        assert_no_seat(&mut book, &clock, R, first.seat, Origin::Batch(id));
        assert_no_seat(&mut book, &clock, R, SeatId(99), Origin::Owner);
        // Positive control, then a claim admits no further write.
        let second = book
            .admit(R, Some(first.seat), Origin::Owner, Row::On, clock.at(0))
            .expect("the claim");
        assert_eq!((second.seat, second.entry), (first.seat, 1));
        assert_no_seat(&mut book, &clock, R, first.seat, Origin::Owner);
        let run = "run_1".to_owned();
        book.settle_entry(R, second.entry, Effect::Committed { run }, clock.at(0));
        assert_no_seat(&mut book, &clock, R, first.seat, Origin::Owner);
        // A `select` that wrote nothing, then its claim.
        let third = admitted(&mut book, &clock, other);
        book.settle_entry(other, third.entry, Effect::NotCommitted, clock.at(0));
        let claim = book.admit(other, Some(third.seat), Origin::Owner, Row::On, clock.at(0));
        assert_eq!(claim.map(|a| a.seat), Ok(third.seat));
        // Ended.
        let mut book = active(&clock);
        let first = admitted(&mut book, &clock, R);
        book.settle_entry(R, first.entry, Effect::CommittedNoRun, clock.at(0));
        book.end_seat(first.seat, false, clock.at(0));
        assert_no_seat(&mut book, &clock, R, first.seat, Origin::Owner);
    }

    #[test]
    fn only_a_custody_failure_of_a_seat_in_the_drain_fails_the_seats_line() {
        // History: ended before T0, also with a loss already visible.
        for lose in [false, true] {
            let clock = Clock::new();
            let mut book = active(&clock);
            let start = admitted(&mut book, &clock, R);
            if lose {
                clock.lose();
            }
            book.end_seat(start.seat, true, clock.at(0));
            clock.stop(0);
            book.seal(clock.at(1));
            assert_eq!(book.lines(false, clock.at(2)).seats, Some(LineEnd::Done));
        }

        // Outstanding at T0: the end sees it before or after the seal.
        for sealed in [false, true] {
            for failed in [false, true] {
                let clock = Clock::new();
                let mut book = active(&clock);
                let start = admitted(&mut book, &clock, R);
                clock.stop(0);
                if sealed {
                    book.seal(clock.at(1));
                }
                book.end_seat(start.seat, failed, clock.at(1));
                let line = if failed {
                    LineEnd::Failed
                } else {
                    LineEnd::Done
                };
                assert_eq!(book.lines(false, clock.at(2)).seats, Some(line));
            }
        }

        // The failure stays until the last seat and the build are gone.
        let clock = Clock::new();
        let mut book = active(&clock);
        let bad = admitted(&mut book, &clock, R);
        let good = admitted(&mut book, &clock, RequestId(2));
        clock.stop(0);
        book.end_seat(bad.seat, true, clock.at(1));
        assert_eq!(book.lines(false, clock.at(2)).seats, None);
        book.end_seat(good.seat, false, clock.at(3));
        assert_eq!(book.lines(true, clock.at(4)).seats, None);
        assert_eq!(book.lines(false, clock.at(4)).seats, Some(LineEnd::Failed));

        // A seat refused at `cut` stays open, for the ledger to miss.
        let clock = Clock::new();
        let mut book = active(&clock);
        let start = admitted(&mut book, &clock, R);
        clock.stop(0);
        assert!(!book.go(start.seat, clock.at(CUT)));
        assert_eq!(book.lines(false, clock.at(CUT)).seats, None);
    }

    #[test]
    fn the_sets_a_step_walks_do_not_grow_with_history() {
        let clock = Clock::new();
        let mut book = active(&clock);
        // Entered and then superseded: kept until its end is known.
        set(&mut book, &clock, Setting::Off);
        let held = entered(&mut book, &clock);
        for _ in 0..200 {
            set(&mut book, &clock, Setting::Off);
            set(&mut book, &clock, Setting::On);
            assert!(book.sets.len() <= 4, "{}", book.sets.len());
        }
        assert!(book.sets.contains_key(&held.number), "the entered ticket");
        assert!(book.sets.contains_key(&400), "the owed off");
        assert_eq!(book.ticket().map(|t| t.serial), Some(held.serial));
        // Its late end still lands on it.
        book.end(held.serial, DURABLE, clock.at(0));
        assert_eq!(book.owed_off(), Some((400, false)));
        for _ in 0..200 {
            set(&mut book, &clock, Setting::Off);
            save(&mut book, &clock, DURABLE);
            set(&mut book, &clock, Setting::On);
            save(&mut book, &clock, SaveEnd::Unsynced);
            assert!(book.sets.len() <= 4, "{}", book.sets.len());
        }
        // Every admitted set was answered once, in its own step.
        assert_eq!(book.take_answers().len(), 801);
    }

    #[test]
    fn a_released_request_leaves_the_book_when_nothing_is_owed() {
        let clock = Clock::new();
        let mut book = active(&clock);
        for _ in 0..200 {
            let request = book.open_request(clock.at(0)).expect("an id");
            let first = admitted(&mut book, &clock, request);
            book.settle_entry(request, first.entry, Effect::NotCommitted, clock.at(0));
            book.end_seat(first.seat, false, clock.at(0));
            book.release_request(request, clock.at(0));
        }
        // Only the two that `active` opened and nobody released.
        assert_eq!((book.requests.len(), book.seats.len()), (2, 0));
    }

    #[test]
    fn a_late_settlement_or_end_retires_and_no_id_comes_back() {
        for seat_ends_first in [false, true] {
            let clock = Clock::new();
            let mut book = active(&clock);
            let start = admitted(&mut book, &clock, R);
            let reply = book.release_request(R, clock.at(0));
            assert_eq!(certainty(&reply), Certainty::Unknown);
            // Nothing more is admitted, on its own seat either.
            assert_eq!(
                book.admit(R, Some(start.seat), Origin::Owner, Row::On, clock.at(0)),
                Err(Refusal::Interrupted)
            );
            if seat_ends_first {
                book.end_seat(start.seat, false, clock.at(0));
                assert!(book.requests.contains_key(&R), "an unsettled write");
                book.settle_entry(R, start.entry, Effect::Undecided, clock.at(0));
                assert!(book.requests.contains_key(&R), "still undecided");
                book.settle_entry(R, start.entry, Effect::NotCommitted, clock.at(0));
            } else {
                book.settle_entry(R, start.entry, Effect::NotCommitted, clock.at(0));
                assert!(book.requests.contains_key(&R), "a live seat");
                book.end_seat(start.seat, false, clock.at(0));
            }
            assert!(!book.requests.contains_key(&R));
            // Retired: refused, and it denies no effect.
            assert_eq!(
                book.admit(R, None, Origin::Owner, Row::On, clock.at(0)),
                Err(Refusal::Interrupted)
            );
            book.observe(R, Origin::Owner, "run_1".to_owned(), clock.at(0));
            for sample in [
                book.launch_sample(R, clock.at(0)),
                book.stop_watching(R, clock.at(0)),
                book.release_request(R, clock.at(0)),
            ] {
                assert_eq!(certainty(&sample), Certainty::Unknown);
            }
            assert!(!book.requests.contains_key(&R), "never made again");
            assert_eq!(book.open_request(clock.at(0)), Some(RequestId(3)));
        }
    }

    #[test]
    fn a_spent_counter_refuses_and_reuses_nothing() {
        let clock = Clock::new();
        let mut book = active(&clock);
        book.request_serial = u64::MAX;
        assert_eq!(book.open_request(clock.at(0)), None);
        book.seat_serial = u64::MAX;
        assert_eq!(
            book.admit(R, None, Origin::Owner, Row::On, clock.at(0)),
            Err(Refusal::ShuttingDown)
        );
        assert!(book.seats.is_empty() && book.requests[&R].log.is_empty());
        book.batches = u64::MAX;
        assert_eq!(book.register_batch(clock.at(0)), Err(BatchRefusal::Busy));
        book.serial = u64::MAX;
        set(&mut book, &clock, Setting::Off);
        assert_eq!(book.pick(clock.at(0)), None);
        book.last = u64::MAX;
        assert_eq!(
            book.admit_set(Setting::Off, clock.at(0)),
            Err(SetRefusal::ShuttingDown)
        );
    }

    #[test]
    fn an_observation_only_request_belongs_to_its_batch() {
        let clock = Clock::new();
        let mut book = active(&clock);
        let id = book.register_batch(clock.at(0)).expect("a batch");
        book.observe(R, Origin::Batch(id), "run_1".to_owned(), clock.at(0));
        assert!(book.requests[&R].interrupted.is_none());
        set(&mut book, &clock, Setting::Off);
        assert!(book.requests[&R].interrupted.is_some(), "stopped with it");
        // Observed after its batch ended: stopped at once.
        let late = RequestId(2);
        book.observe(late, Origin::Batch(id), "run_2".to_owned(), clock.at(0));
        assert!(book.requests[&late].interrupted.is_some());
    }

    /// A process whose clock reads the number of milliseconds in `.1`.
    fn process() -> (Arc<Controls>, Arc<AtomicU64>) {
        let base = Instant::now();
        let ms = Arc::new(AtomicU64::new(0));
        let read = ms.clone();
        let controls = Arc::new(Controls::new(move || {
            base + Duration::from_millis(read.load(SeqCst))
        }));
        controls.step(Book::activate);
        (controls, ms)
    }

    fn launch(controls: &Arc<Controls>) -> Launch {
        Launch::open(controls.clone(), Origin::Owner, Row::On).expect("an id")
    }

    fn stop(controls: &Controls) {
        controls.fences().publish_stop((controls.clock)());
    }

    fn open_seats(controls: &Controls) -> usize {
        controls.step(|book, _| book.seats.len())
    }

    #[test]
    fn a_start_continues_only_its_own_seat() {
        let (controls, _) = process();
        let launch = launch(&controls);
        // The same request and origin twice, each on its own seat.
        let mut first = launch.admit().expect("a start");
        let second = launch.admit().expect("another start");
        assert_ne!(first.seat, second.seat);
        second.settle(Effect::NotCommitted);
        // The other one could be continued; this one still cannot.
        assert_eq!(first.admit_next(), Err(Refusal::SeatMismatch));
        first.settle(Effect::CommittedNoRun);
        assert_eq!(first.admit_next(), Ok(()));
        // An omitted seat is a new start: the first one stays owed.
        let third = controls
            .step(|book, seen| book.admit(launch.request(), None, Origin::Owner, Row::On, seen));
        assert!(third.is_ok_and(|a| a.seat != first.seat && a.seat != second.seat));
        assert_eq!(open_seats(&controls), 3);
    }

    #[test]
    fn a_dropped_start_ends_nothing() {
        let (controls, _) = process();
        let launch = launch(&controls);
        drop(launch.admit().expect("a start"));
        assert_eq!(open_seats(&controls), 1);
    }

    #[test]
    fn go_and_may_accept_say_no_from_the_cut_and_after_a_loss() {
        let (controls, ms) = process();
        let start = launch(&controls).admit().expect("a start");
        stop(&controls);
        ms.store(CUT - 1, SeqCst);
        assert_eq!(start.go(), Ok(()));
        assert!(start.may_accept());
        ms.store(CUT, SeqCst);
        assert_eq!(start.go(), Err(Refusal::ShuttingDown));
        assert!(!start.may_accept());

        let (controls, _) = process();
        let start = launch(&controls).admit().expect("a start");
        controls.fences().publish_loss();
        assert!(!start.may_accept(), "also before a step records it");
        assert_eq!(start.go(), Err(Refusal::OwnershipLost));
    }

    #[test]
    fn a_held_start_ends_before_the_cut_and_stays_open_from_it() {
        for (at, left) in [(CUT - 1, 0), (CUT, 1)] {
            let (controls, ms) = process();
            let start = launch(&controls).admit().expect("a start");
            stop(&controls);
            ms.store(at, SeqCst);
            start.end_held();
            assert_eq!(open_seats(&controls), left, "at {at}");
        }
    }

    #[test]
    fn a_failed_write_is_classed_by_its_error() {
        for (error, effect_possible) in [
            (StoreError::StaleEpoch, false),
            (
                StoreError::Backend(orch_core::Error::other("lost receipt")),
                true,
            ),
        ] {
            let (controls, _) = process();
            let launch = launch(&controls);
            launch.admit().expect("a start").fail(&error);
            assert_eq!(launch.sample().effect_possible, effect_possible, "{error}");
            assert_eq!(open_seats(&controls), 0);
            stop(&controls);
            let line = controls.step(|book, seen| book.lines(false, seen).seats);
            // Ended before the stop: history, whatever its custody was.
            assert_eq!(line, Some(LineEnd::Done));
        }
    }
}
