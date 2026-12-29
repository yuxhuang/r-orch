//! Standalone shutdown deadline guard. Composition wiring and the process
//! terminator belong to the later integration and switch.

use std::io;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const T0_POLL: Duration = Duration::from_millis(10);
const SETTLE_AFTER: Duration = Duration::from_secs(19);
const EXIT_AFTER: Duration = Duration::from_secs(20);

/// Spawn before taking either ownership lock. The caller provides the same
/// monotonic clock that serves T0 and an OS-thread wait that may wake early.
/// Reading T0 and settling the ledger must be lock-free and allocation-free.
/// Settlement returns whether the fixed outcome is clean. Only the injected
/// test terminator may return.
pub(crate) fn spawn(
    now: impl Fn() -> Instant + Send + 'static,
    wait_until: impl Fn(Instant) + Send + 'static,
    read_t0: impl Fn() -> Option<Instant> + Send + 'static,
    settle_clean: impl FnOnce() -> bool + Send + 'static,
    terminate: impl FnOnce(i32) + Send + 'static,
) -> io::Result<JoinHandle<()>> {
    thread::Builder::new()
        .name("orch-exit-guard".into())
        .spawn(move || {
            let t0 = loop {
                // Sample before reading T0 so a pause in the reader does not
                // extend the polling delay.
                let poll = now() + T0_POLL;
                if let Some(t0) = read_t0() {
                    break t0;
                }
                wait_until(poll);
            };

            let settle_at = t0 + SETTLE_AFTER;
            while now() < settle_at {
                wait_until(settle_at);
            }
            let clean = settle_clean();

            let exit_at = t0 + EXIT_AFTER;
            while now() < exit_at {
                wait_until(exit_at);
            }
            terminate(if clean { 0 } else { 1 });
        })
}

/// Keep at the composition owner's unwind boundary. The callback publishes
/// through the shared first-wins stop fence and reports the owner's failure.
/// It needs to run ahead of any potentially blocking cleanup.
#[must_use]
pub(crate) struct ArmOnPanic<'a>(pub(crate) &'a dyn Fn());

impl Drop for ArmOnPanic<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            (self.0)();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::panic::catch_unwind;
    use std::sync::atomic::{AtomicU8, AtomicU64, Ordering::SeqCst};
    use std::sync::{Arc, Mutex, mpsc};
    use std::thread::ThreadId;

    #[derive(Clone)]
    struct Clock {
        origin: Instant,
        millis: Arc<AtomicU64>,
    }

    impl Clock {
        fn new() -> Self {
            Self {
                origin: Instant::now(),
                millis: Arc::new(AtomicU64::new(0)),
            }
        }

        fn now(&self) -> Instant {
            self.origin + Duration::from_millis(self.millis.load(SeqCst))
        }

        fn elapsed(&self) -> Duration {
            self.now() - self.origin
        }

        fn wait_until(&self, until: Instant) {
            // Advance by at most 7 ms to model early wakes as well as the
            // final wake exactly on the requested deadline.
            let step = until
                .saturating_duration_since(self.now())
                .min(Duration::from_millis(7));
            self.millis.fetch_add(
                u64::try_from(step.as_millis()).expect("clock step fits"),
                SeqCst,
            );
        }
    }

    #[derive(Default)]
    struct FirstT0(AtomicU64);

    impl FirstT0 {
        fn publish(&self, millis: u64) {
            let _ = self.0.compare_exchange(0, millis + 1, SeqCst, SeqCst);
        }

        fn read(&self, origin: Instant) -> Option<Instant> {
            self.0
                .load(SeqCst)
                .checked_sub(1)
                .map(|millis| origin + Duration::from_millis(millis))
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    enum Event {
        Settled(Duration),
        Terminated(Duration, i32),
    }

    fn run(
        clock: Clock,
        read_t0: impl Fn() -> Option<Instant> + Send + 'static,
        settled_clean: bool,
    ) -> Vec<Event> {
        let (tx, rx) = mpsc::channel();
        let settle_tx = tx.clone();
        let settle_clock = clock.clone();
        let exit_clock = clock.clone();
        let now = clock.clone();
        let worker = spawn(
            move || now.now(),
            move |deadline| clock.wait_until(deadline),
            read_t0,
            move || {
                settle_tx
                    .send(Event::Settled(settle_clock.elapsed()))
                    .expect("record settlement");
                settled_clean
            },
            move |status| {
                tx.send(Event::Terminated(exit_clock.elapsed(), status))
                    .expect("record exit");
            },
        )
        .expect("spawn exit guard");
        let result = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("guard settles");
        let exit = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("guard terminates");
        worker.join().expect("exit guard returns");
        assert_eq!(rx.try_recv(), Err(mpsc::TryRecvError::Disconnected));
        vec![result, exit]
    }

    #[test]
    fn prior_clean_settlement_exits_once_with_zero_at_twenty() {
        let clock = Clock::new();
        let origin = clock.origin;
        assert_eq!(
            run(clock, move || Some(origin), true),
            [
                Event::Settled(Duration::from_secs(19)),
                Event::Terminated(Duration::from_secs(20), 0),
            ]
        );
    }

    #[test]
    fn late_observation_keeps_the_first_publications_deadlines() {
        let clock = Clock::new();
        let origin = clock.origin;
        let first = FirstT0::default();
        first.publish(3);
        first.publish(31);
        clock.millis.store(35, SeqCst);
        assert_eq!(
            run(clock, move || first.read(origin), false,),
            [
                Event::Settled(Duration::from_millis(19_003)),
                Event::Terminated(Duration::from_millis(20_003), 1),
            ]
        );
    }

    #[test]
    fn a_guard_scheduled_after_both_deadlines_still_settles_before_terminating() {
        let clock = Clock::new();
        let origin = clock.origin;
        clock.millis.store(21_000, SeqCst);
        assert_eq!(
            run(clock, move || Some(origin), false),
            [
                Event::Settled(Duration::from_secs(21)),
                Event::Terminated(Duration::from_secs(21), 1),
            ]
        );
    }

    #[test]
    fn owner_unwind_arms_stop_but_normal_scope_exit_does_not() {
        let clock = Clock::new();
        let first = Arc::new(FirstT0::default());
        let read = Arc::clone(&first);
        let origin = clock.origin;

        {
            let _owner = ArmOnPanic(&|| first.publish(1));
        }
        assert_eq!(first.read(origin), None);
        assert!(
            catch_unwind(|| {
                let _owner = ArmOnPanic(&|| first.publish(13));
                panic!("invented owner panic");
            })
            .is_err()
        );
        first.publish(98);

        assert_eq!(
            run(clock, move || read.read(origin), false),
            [
                Event::Settled(Duration::from_millis(19_013)),
                Event::Terminated(Duration::from_millis(20_013), 1),
            ]
        );
    }

    #[test]
    fn stalled_owner_keeps_both_handles_as_an_independent_thread_exits_unclean() {
        struct Ownership(Arc<AtomicU8>);
        impl Drop for Ownership {
            fn drop(&mut self) {
                self.0.fetch_add(1, SeqCst);
            }
        }

        let clock = Clock::new();
        let now = clock.clone();
        let wait = clock.clone();
        let settle = clock.clone();
        let exit = clock.clone();
        let first = Arc::new(FirstT0::default());
        let reader = Arc::clone(&first);
        let waiting_on = Arc::clone(&first);
        let (polling, first_poll) = mpsc::channel();
        let (admitted, admission) = mpsc::channel();
        let origin = clock.origin;
        let drops = Arc::new(AtomicU8::new(0));
        let observed_drops = Arc::clone(&drops);
        let missed_at = Arc::new(AtomicU64::new(0));
        let observed_miss = Arc::clone(&missed_at);
        let (tx, rx) = mpsc::channel::<(ThreadId, Duration, i32, u8)>();
        let worker = spawn(
            move || now.now(),
            move |deadline| {
                // The fixture blocks only the pre-T0 poll. The owner never
                // participates in either deadline wait.
                if waiting_on.read(origin).is_none() {
                    polling.send(()).expect("guard started before acquisition");
                    admission
                        .recv_timeout(Duration::from_secs(5))
                        .expect("admission start");
                } else {
                    wait.wait_until(deadline);
                }
            },
            move || reader.read(origin),
            move || {
                let millis =
                    u64::try_from(settle.elapsed().as_millis()).expect("clock reading fits");
                missed_at.store(millis, SeqCst);
                false
            },
            move |status| {
                tx.send((
                    thread::current().id(),
                    exit.elapsed(),
                    status,
                    observed_drops.load(SeqCst),
                ))
                .expect("record exit with custody");
            },
        )
        .expect("spawn before taking ownership");

        first_poll
            .recv_timeout(Duration::from_secs(5))
            .expect("guard polls before acquisition");
        let control = Mutex::new(Ownership(Arc::clone(&drops)));
        let book = Mutex::new(Ownership(Arc::clone(&drops)));
        let control_held = control.lock().expect("hold control");
        let book_held = book.lock().expect("hold book");
        first.publish(0);
        admitted.send(()).expect("release the pre-admission poll");

        let (terminator_thread, elapsed, status, dropped) = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("exit while owner is stalled");
        assert_ne!(terminator_thread, thread::current().id());
        assert_eq!(
            (observed_miss.load(SeqCst), elapsed, status, dropped),
            (19_000, Duration::from_secs(20), 1, 0)
        );
        worker
            .join()
            .expect("guard returns while owner still holds both");
        drop((book_held, control_held));
        drop((book, control));
        assert_eq!(drops.load(SeqCst), 2);
    }
}
