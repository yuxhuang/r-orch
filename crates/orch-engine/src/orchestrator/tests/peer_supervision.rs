//! Custody follows an owned local stream, never saved running state.
use super::harness::Harness;
use futures::{FutureExt, StreamExt, poll};
use orch_core::adapter::{AdapterError, AgentEvent};
use orch_core::remote::{RunEventTap, RunSupervision};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[derive(Default)]
struct Custody {
    live: AtomicBool,
    starts: AtomicUsize,
}
struct Guard(Arc<Custody>);
impl RunSupervision for Guard {}
impl Drop for Guard {
    fn drop(&mut self) {
        assert!(self.0.live.swap(false, Ordering::SeqCst));
    }
}
struct Tap(Arc<Custody>);
impl RunEventTap for Tap {
    fn supervise(&self, task: &str, run: &str) -> Option<Box<dyn RunSupervision>> {
        assert_eq!((task, run), ("task", "run"));
        assert!(!self.0.live.swap(true, Ordering::SeqCst));
        self.0.starts.fetch_add(1, Ordering::SeqCst);
        Some(Box::new(Guard(self.0.clone())))
    }
    fn record(&self, _: &str, _: &str, _: &AgentEvent) {
        assert!(self.0.live.load(Ordering::SeqCst));
    }
}

fn setup() -> (Harness, Arc<Custody>) {
    let h = Harness::builder().build();
    let custody = Arc::new(Custody::default());
    h.orchestrator
        .set_run_event_tap(Arc::new(Tap(custody.clone())));
    (h, custody)
}

type Input = std::result::Result<AgentEvent, AdapterError>;
fn channel() -> (
    tokio::sync::mpsc::UnboundedSender<Input>,
    futures::stream::BoxStream<'static, Input>,
) {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    (
        tx,
        futures::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        })
        .boxed(),
    )
}

async fn finish(error: bool) {
    let (h, custody) = setup();
    let (tx, stream) = channel();
    let future = h
        .orchestrator
        .collect_events(stream, "run", "task", "agent");
    assert!(!custody.live.load(Ordering::SeqCst));
    assert_eq!(custody.starts.load(Ordering::SeqCst), 0);
    let mut future = Box::pin(future);
    assert!(poll!(&mut future).is_pending());
    assert!(custody.live.load(Ordering::SeqCst));
    // An event traverses the real collector and tap before stream termination.
    tx.send(Ok(AgentEvent::new(
        orch_core::adapter::AgentEventKind::Output,
        super::harness::NOW_ISO,
        serde_json::json!({"text":"owned"}),
    )))
    .unwrap();
    assert!(poll!(&mut future).is_pending());
    assert!(custody.live.load(Ordering::SeqCst));
    let state = h.orchestrator.inner.state.lock().await;
    if error {
        tx.send(Err(AdapterError::new("stream lost", None)))
            .unwrap();
    }
    drop(tx);
    assert!(
        poll!(&mut future).is_pending(),
        "terminal settlement waits for state"
    );
    assert!(
        !custody.live.load(Ordering::SeqCst),
        "custody ends before settlement"
    );
    drop(state);
    future.await.unwrap();
    assert!(!custody.live.load(Ordering::SeqCst));
    assert_eq!(custody.starts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn local_owned_stream_revokes_before_success_settlement() {
    finish(false).await;
}
#[tokio::test]
async fn local_owned_stream_revokes_before_error_settlement() {
    finish(true).await;
}

#[tokio::test]
async fn blocked_collector_future_drop_revokes_custody() {
    let (h, custody) = setup();
    h.set_state(super::harness::state_running(
        "task",
        "agent",
        "run",
        42,
        super::harness::NOW_ISO,
    ))
    .await;
    h.orchestrator
        .inner
        .active_collectors
        .lock()
        .await
        .insert("task".into());
    assert!(!custody.live.load(Ordering::SeqCst));
    assert_eq!(custody.starts.load(Ordering::SeqCst), 0);
    let (_tx, stream) = channel();
    let mut future = Box::pin(
        h.orchestrator
            .collect_events(stream, "run", "task", "agent"),
    );
    assert!(poll!(&mut future).is_pending());
    assert!(custody.live.load(Ordering::SeqCst));
    drop(future);
    assert!(!custody.live.load(Ordering::SeqCst));
    assert!(
        h.orchestrator
            .inner
            .state
            .lock()
            .await
            .as_ref()
            .unwrap()
            .running
            .contains_key("task")
    );
    assert!(
        h.orchestrator
            .inner
            .active_collectors
            .lock()
            .await
            .contains("task")
    );
}

#[tokio::test]
async fn blocked_collector_abort_revokes_custody() {
    let (h, custody) = setup();
    let (_tx, stream) = channel();
    let (started, observed) = tokio::sync::oneshot::channel();
    let stream = futures::stream::once(async move {
        started.send(()).unwrap();
        futures::future::pending::<Input>().await
    })
    .chain(stream)
    .boxed();
    let collector = tokio::spawn(async move {
        h.orchestrator
            .collect_events(stream, "run", "task", "agent")
            .await
    });
    observed.await.unwrap();
    assert!(custody.live.load(Ordering::SeqCst));
    collector.abort();
    assert!(collector.await.unwrap_err().is_cancelled());
    assert!(!custody.live.load(Ordering::SeqCst));
}

#[tokio::test]
async fn stream_poll_panic_revokes_custody() {
    let (h, custody) = setup();
    let stream =
        futures::stream::poll_fn(|_| -> std::task::Poll<Option<Input>> { panic!("stream panic") })
            .boxed();
    let result = std::panic::AssertUnwindSafe(
        h.orchestrator
            .collect_events(stream, "run", "task", "agent"),
    )
    .catch_unwind()
    .await;
    assert!(result.is_err());
    assert_eq!(custody.starts.load(Ordering::SeqCst), 1);
    assert!(!custody.live.load(Ordering::SeqCst));
}

#[tokio::test]
async fn event_storage_error_revokes_custody() {
    let (h, custody) = setup();
    h.runs.faults.fail_once("append refused");
    let event = AgentEvent::new(
        orch_core::adapter::AgentEventKind::Output,
        super::harness::NOW_ISO,
        serde_json::json!({"text":"owned"}),
    );
    let result = h
        .orchestrator
        .collect_events(
            futures::stream::iter([Ok(event)]).boxed(),
            "run",
            "task",
            "agent",
        )
        .await;
    assert!(result.unwrap_err().to_string().contains("append refused"));
    assert_eq!(custody.starts.load(Ordering::SeqCst), 1);
    assert!(!custody.live.load(Ordering::SeqCst));
}

#[tokio::test]
async fn remote_stream_does_not_mint_local_supervision() {
    let (h, custody) = setup();
    let (_tx, stream) = channel();
    let stream = stream
        .map(|event| orch_core::remote::RemoteRunEvent::Event(event.unwrap()))
        .boxed();
    let mut future = Box::pin(h.orchestrator.collect_remote_events(
        stream,
        "run",
        "task",
        "agent@worker",
        false,
        tokio_util::sync::CancellationToken::new(),
    ));
    assert!(poll!(&mut future).is_pending());
    assert_eq!(custody.starts.load(Ordering::SeqCst), 0);
    assert!(!custody.live.load(Ordering::SeqCst));
    drop(future);
    assert!(!custody.live.load(Ordering::SeqCst));
}
