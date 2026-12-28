//! The paired observation R85 needs before one start. **Inactive**: no route
//! calls it, and nothing here admits or refuses a start.
//!
//! The caller owns the trusted paths, the probe and what each answer means to
//! a request. An observation reserves no space and is not kept.

use std::path::Path;

use tokio::time::{Instant, timeout_at};

use crate::attention::inputs::{DiskProbe, SAMPLE_LIMIT};
use crate::disk_floor::{FilesystemSpace, below_disk_floor};

/// What one complete pair of observations shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Floor {
    /// Both filesystems were measured and each meets its floor.
    Clear,
    /// Both were measured and at least one is under its floor.
    Below,
}

/// Why there is no observation. Neither free space nor a shortage is known, so
/// the caller can neither admit on this nor report the floor as breached.
#[derive(Debug, thiserror::Error)]
pub(crate) enum Unavailable {
    #[error("disk measurement unavailable")]
    Failed,
    #[error("disk measurement timed out")]
    TimedOut,
}

/// Measure the data and workspaces filesystems together and judge the pair by
/// [`below_disk_floor`]. Every call measures anew, under one [`SAMPLE_LIMIT`]
/// for both.
///
/// The first failure ends the attempt, so a short filesystem beside one that
/// cannot be measured is [`Unavailable`], not [`Floor::Below`], whichever
/// answers first, provided the deadline has not expired. Returning or
/// dropping this future discards its private answers. The probe keeps any
/// outstanding filesystem calls bounded and owned until they return.
pub(crate) async fn observe(
    probe: &dyn DiskProbe,
    data: &Path,
    workspaces: &Path,
) -> Result<Floor, Unavailable> {
    let deadline = Instant::now() + SAMPLE_LIMIT;
    let both = async { tokio::try_join!(measure(probe, data), measure(probe, workspaces)) };
    let measured = timeout_at(deadline, both)
        .await
        .map_err(|_| Unavailable::TimedOut)?;
    if Instant::now() >= deadline {
        // The timer may observe ready answers and the deadline in the same poll.
        return Err(Unavailable::TimedOut);
    }
    let (data, workspaces) = measured?;
    Ok(if below_disk_floor(data, workspaces) {
        Floor::Below
    } else {
        Floor::Clear
    })
}

async fn measure(probe: &dyn DiskProbe, path: &Path) -> Result<FilesystemSpace, Unavailable> {
    probe.space(path).await.map_err(|_| Unavailable::Failed)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::io;
    use std::path::PathBuf;
    use std::pin::Pin;
    use std::sync::Mutex;
    use std::task::Poll;
    use std::time::Duration;

    use async_trait::async_trait;
    use futures::poll;
    use tokio::sync::oneshot;

    use super::*;

    const DATA: &str = "/invented/data";
    const WORKSPACES: &str = "/invented/workspaces";
    const BOTH: [&str; 2] = [DATA, WORKSPACES];
    const GIB: u64 = 1024 * 1024 * 1024;
    /// Small enough that the absolute floor of 5 GiB applies.
    const SMALL: u64 = 10 * GIB;
    /// Large enough that its own 5% floor of 10 GiB applies.
    const LARGE: u64 = 200 * GIB;
    const HEALTHY: FilesystemSpace = space(5 * GIB, SMALL);
    const SHORT: FilesystemSpace = space(5 * GIB - 1, SMALL);
    const TICK: Duration = Duration::from_millis(1);

    const fn space(available_bytes: u64, total_bytes: u64) -> FilesystemSpace {
        FilesystemSpace {
            available_bytes,
            total_bytes,
        }
    }

    type Measured = io::Result<FilesystemSpace>;

    /// Answers each measurement only when the test says so. The sender of an
    /// answer is closed exactly when the measurement's future has been dropped.
    #[derive(Default)]
    struct Probe {
        queued: Mutex<HashMap<PathBuf, oneshot::Receiver<Measured>>>,
        started: Mutex<Vec<PathBuf>>,
    }

    impl Probe {
        /// Queue the next measurement of `path`.
        fn queue(&self, path: &str) -> oneshot::Sender<Measured> {
            let (answer, answered) = oneshot::channel();
            self.queued
                .lock()
                .expect("probe queue")
                .insert(path.into(), answered);
            answer
        }

        fn queue_both(&self) -> [oneshot::Sender<Measured>; 2] {
            BOTH.map(|path| self.queue(path))
        }

        /// The paths measured so far, in path order.
        fn started(&self) -> Vec<PathBuf> {
            let mut started = self.started.lock().expect("probe log").clone();
            started.sort();
            started
        }
    }

    #[async_trait]
    impl DiskProbe for Probe {
        async fn space(&self, path: &Path) -> Measured {
            self.started
                .lock()
                .expect("probe log")
                .push(path.to_owned());
            let answered = self
                .queued
                .lock()
                .expect("probe queue")
                .remove(path)
                .expect("the test queued this measurement");
            answered
                .await
                .expect("the test answers or keeps the sender")
        }
    }

    type Attempt<'a> = Pin<Box<dyn Future<Output = Result<Floor, Unavailable>> + Send + 'a>>;

    fn attempt(probe: &Probe) -> Attempt<'_> {
        Box::pin(observe(probe, Path::new(DATA), Path::new(WORKSPACES)))
    }

    /// Start one observation and check that it now waits on both filesystems.
    async fn begin(probe: &Probe) -> Attempt<'_> {
        let before = probe.started().len();
        let mut running = attempt(probe);
        assert!(poll!(running.as_mut()).is_pending());
        assert_eq!(probe.started().len(), before + 2);
        running
    }

    fn answer(sender: oneshot::Sender<Measured>, measured: Measured) {
        sender
            .send(measured)
            .expect("the measurement still waits for its answer");
    }

    fn denied() -> Measured {
        Err(io::ErrorKind::PermissionDenied.into())
    }

    #[tokio::test]
    async fn both_filesystems_are_measured_at_the_same_time() {
        let probe = Probe::default();
        let [data, workspaces] = probe.queue_both();

        let mut running = begin(&probe).await;
        assert_eq!(probe.started(), BOTH.map(PathBuf::from));

        answer(workspaces, Ok(HEALTHY));
        assert!(poll!(running.as_mut()).is_pending());
        answer(data, Ok(HEALTHY));
        assert!(matches!(
            poll!(running.as_mut()),
            Poll::Ready(Ok(Floor::Clear))
        ));
    }

    #[tokio::test]
    async fn equality_on_both_floors_is_clear() {
        let probe = Probe::default();
        let [data, workspaces] = probe.queue_both();
        let running = begin(&probe).await;

        answer(data, Ok(HEALTHY));
        answer(workspaces, Ok(space(10 * GIB, LARGE)));

        assert!(matches!(running.await, Ok(Floor::Clear)));
    }

    #[tokio::test]
    async fn one_byte_under_either_floor_is_below() {
        for (data, workspaces) in [
            (SHORT, space(10 * GIB, LARGE)),
            (HEALTHY, space(10 * GIB - 1, LARGE)),
            (space(10 * GIB - 1, LARGE), HEALTHY),
            (space(10 * GIB, LARGE), SHORT),
        ] {
            let probe = Probe::default();
            let [data_answer, workspaces_answer] = probe.queue_both();
            let running = begin(&probe).await;

            answer(data_answer, Ok(data));
            answer(workspaces_answer, Ok(workspaces));

            let observed = running.await;
            assert!(
                matches!(observed, Ok(Floor::Below)),
                "{data:?} {workspaces:?} gave {observed:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_failed_measurement_is_unavailable_and_drops_the_other() {
        for failing in 0..2 {
            let probe = Probe::default();
            let mut answers = probe.queue_both().map(Some);
            let mut running = begin(&probe).await;

            answer(answers[failing].take().expect("unused"), denied());

            let Poll::Ready(Err(failure @ Unavailable::Failed)) = poll!(running.as_mut()) else {
                panic!("a failure must end the attempt at once, side {failing}");
            };
            assert_eq!(failure.to_string(), "disk measurement unavailable");
            let peer = answers[1 - failing].take().expect("unused");
            assert!(peer.is_closed(), "the outstanding measurement was kept");
        }
    }

    /// The other side's answer, healthy or short, never decides over a failure.
    #[tokio::test]
    async fn a_failure_after_an_answer_is_neither_clear_nor_below() {
        for first in [HEALTHY, SHORT] {
            for failing in 0..2 {
                let probe = Probe::default();
                let mut answers = probe.queue_both().map(Some);
                let mut running = begin(&probe).await;

                answer(answers[1 - failing].take().expect("unused"), Ok(first));
                assert!(poll!(running.as_mut()).is_pending());
                answer(answers[failing].take().expect("unused"), denied());

                let observed = running.await;
                assert!(
                    matches!(&observed, Err(Unavailable::Failed)),
                    "{first:?} then side {failing} failing gave {observed:?}"
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_hung_measurement_ends_at_the_shared_deadline() {
        for hung in 0..2 {
            let probe = Probe::default();
            let mut answers = probe.queue_both().map(Some);
            let mut running = begin(&probe).await;

            tokio::time::advance(SAMPLE_LIMIT - TICK).await;
            answer(answers[1 - hung].take().expect("unused"), Ok(SHORT));
            assert!(poll!(running.as_mut()).is_pending());
            // One tick for the deadline and one for the timer's rounding. An
            // answer from one side must not have restarted the clock.
            tokio::time::advance(TICK + TICK).await;

            assert!(matches!(
                poll!(running.as_mut()),
                Poll::Ready(Err(Unavailable::TimedOut))
            ));
            let outstanding = answers[hung].take().expect("unused");
            assert!(outstanding.is_closed(), "the hung measurement was kept");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn answers_seen_after_the_deadline_are_not_an_observation() {
        let probe = Probe::default();
        let [data, workspaces] = probe.queue_both();
        let running = begin(&probe).await;

        tokio::time::advance(SAMPLE_LIMIT + TICK).await;
        answer(data, Ok(HEALTHY));
        answer(workspaces, Ok(HEALTHY));

        assert!(matches!(running.await, Err(Unavailable::TimedOut)));
    }

    #[tokio::test(start_paused = true)]
    async fn answers_at_deadline_equality_are_timed_out() {
        for failing in [false, true] {
            let probe = Probe::default();
            let [data, workspaces] = probe.queue_both();
            let running = begin(&probe).await;

            tokio::time::advance(SAMPLE_LIMIT).await;
            answer(data, if failing { denied() } else { Ok(HEALTHY) });
            answer(workspaces, Ok(HEALTHY));

            assert!(matches!(running.await, Err(Unavailable::TimedOut)));
        }
    }

    #[tokio::test]
    async fn cancelling_the_observation_drops_both_measurements() {
        let probe = Probe::default();
        let [data, workspaces] = probe.queue_both();
        let running = begin(&probe).await;
        assert!(!data.is_closed() && !workspaces.is_closed());

        drop(running);

        assert!(data.is_closed(), "the data measurement outlived it");
        assert!(workspaces.is_closed(), "the other measurement outlived it");
    }

    #[tokio::test]
    async fn every_attempt_measures_both_again() {
        let probe = Probe::default();

        let [data, workspaces] = probe.queue_both();
        let running = begin(&probe).await;
        answer(data, Ok(SHORT));
        answer(workspaces, Ok(HEALTHY));
        assert!(matches!(running.await, Ok(Floor::Below)));

        // An abandoned attempt leaves nothing that the next one waits for.
        let _abandoned = probe.queue_both();
        drop(begin(&probe).await);

        let [data, workspaces] = probe.queue_both();
        let running = begin(&probe).await;
        answer(data, Ok(HEALTHY));
        answer(workspaces, Ok(HEALTHY));
        assert!(matches!(running.await, Ok(Floor::Clear)));
        assert_eq!(probe.started().len(), 6);
    }
}
