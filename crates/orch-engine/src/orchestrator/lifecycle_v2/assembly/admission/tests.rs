//! The decision alone, over synthetic directories and answers. Nothing here
//! dispatches.

use std::future::{pending, ready};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use async_trait::async_trait;
use futures::poll;
use tokio::sync::oneshot;

use super::{DiskAdmission, Held, Refusal};
use crate::attention::inputs::{DiskProbe, SAMPLE_LIMIT};
use crate::disk_floor::FilesystemSpace;

const DATA: &str = "/invented/data";
const WORKSPACES: &str = "/invented/workspaces";
const GIB: u64 = 1024 * 1024 * 1024;
const HEALTHY: FilesystemSpace = FilesystemSpace {
    available_bytes: 5 * GIB,
    total_bytes: 10 * GIB,
};
const SHORT: FilesystemSpace = FilesystemSpace {
    available_bytes: 5 * GIB - 1,
    total_bytes: 10 * GIB,
};

type Measured = io::Result<FilesystemSpace>;

/// Answers each measurement when the test says so. A sender is closed exactly
/// when its measurement has been dropped.
#[derive(Default)]
struct Probe {
    queued: Mutex<Vec<(PathBuf, oneshot::Receiver<Measured>)>>,
}

impl Probe {
    fn queue_both(&self) -> [oneshot::Sender<Measured>; 2] {
        [DATA, WORKSPACES].map(|path| {
            let (answer, answered) = oneshot::channel();
            self.queued
                .lock()
                .expect("probe queue")
                .push((path.into(), answered));
            answer
        })
    }
}

#[async_trait]
impl DiskProbe for Probe {
    async fn space(&self, path: &Path) -> Measured {
        let answered = {
            let mut queued = self.queued.lock().expect("probe queue");
            let next = queued
                .iter()
                .position(|(queued, _)| queued == path)
                .expect("the test queued this measurement");
            queued.remove(next).1
        };
        answered
            .await
            .expect("the test answers or keeps the sender")
    }
}

fn admission() -> (Arc<Probe>, DiskAdmission) {
    let probe = Arc::new(Probe::default());
    let admission = DiskAdmission::new(probe.clone(), DATA.into(), WORKSPACES.into());
    (probe, admission)
}

fn answer(sender: oneshot::Sender<Measured>, measured: Measured) {
    sender
        .send(measured)
        .expect("the measurement still waits for its answer");
}

/// One decision with both measurements already answered.
async fn decided(
    data: Measured,
    workspaces: Measured,
    fences: Option<&'static str>,
) -> Option<Held<&'static str>> {
    let (probe, admission) = admission();
    let [first, second] = probe.queue_both();
    answer(first, data);
    answer(second, workspaces);
    admission.hold(pending(), ready(fences)).await
}

#[tokio::test]
async fn both_filesystems_at_their_floor_let_the_start_go_on() {
    assert_eq!(decided(Ok(HEALTHY), Ok(HEALTHY), None).await, None);
}

#[tokio::test]
async fn either_filesystem_under_its_floor_or_unmeasured_holds_the_start() {
    let low = Some(Held::Floor(Refusal::Low));
    assert_eq!(decided(Ok(SHORT), Ok(HEALTHY), None).await, low);
    assert_eq!(decided(Ok(HEALTHY), Ok(SHORT), None).await, low);

    let unavailable = Some(Held::Floor(Refusal::Unavailable));
    let denied = || Err(io::ErrorKind::PermissionDenied.into());
    assert_eq!(decided(denied(), Ok(HEALTHY), None).await, unavailable);
    assert_eq!(decided(Ok(SHORT), denied(), None).await, unavailable);
}

#[tokio::test(start_paused = true)]
async fn a_hung_measurement_is_unavailable_at_the_shared_deadline() {
    let (probe, admission) = admission();
    let [data, hung] = probe.queue_both();
    answer(data, Ok(HEALTHY));
    let mut deciding = Box::pin(admission.hold(pending(), ready(None::<()>)));
    assert!(poll!(deciding.as_mut()).is_pending());
    tokio::time::advance(SAMPLE_LIMIT + Duration::from_millis(1)).await;
    assert_eq!(deciding.await, Some(Held::Floor(Refusal::Unavailable)));
    assert!(hung.is_closed(), "the hung measurement was kept");
}

#[tokio::test]
async fn the_fences_are_asked_after_the_sample_and_outrank_it() {
    for measured in [HEALTHY, SHORT] {
        let (probe, admission) = admission();
        let [data, workspaces] = probe.queue_both();
        let asked = AtomicBool::new(false);
        let fences = async {
            asked.store(true, Ordering::SeqCst);
            Some("lost")
        };
        let mut deciding = Box::pin(admission.hold(pending(), fences));
        assert!(poll!(deciding.as_mut()).is_pending());
        assert!(!asked.load(Ordering::SeqCst), "asked before the sample");
        answer(data, Ok(measured));
        answer(workspaces, Ok(HEALTHY));
        assert_eq!(deciding.await, Some(Held::Fence("lost")));
    }
}

#[tokio::test]
async fn a_stop_cuts_a_hung_sample_and_is_never_an_admission() {
    for fenced in [Some("stopping"), None] {
        let (probe, admission) = admission();
        let [data, workspaces] = probe.queue_both();
        let (stop, stopped) = oneshot::channel::<()>();
        let stopped = async {
            stopped.await.expect("the test stops");
        };
        let mut deciding = Box::pin(admission.hold(stopped, ready(fenced)));
        assert!(poll!(deciding.as_mut()).is_pending());
        stop.send(()).expect("stop");
        let held = fenced.map_or(Held::Stopped, Held::Fence);
        assert_eq!(poll!(deciding.as_mut()), Poll::Ready(Some(held)));
        assert!(data.is_closed() && workspaces.is_closed());
    }
}

#[tokio::test]
async fn a_stop_seen_with_a_clear_sample_still_holds_the_start() {
    let (probe, admission) = admission();
    let [data, workspaces] = probe.queue_both();
    answer(data, Ok(HEALTHY));
    answer(workspaces, Ok(HEALTHY));
    assert_eq!(
        admission.hold(ready(()), ready(None::<()>)).await,
        Some(Held::Stopped)
    );
}
