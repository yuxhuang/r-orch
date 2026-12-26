use super::*;
use std::cell::RefCell;
use std::future::Future;
use std::io;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use tokio::sync::oneshot;

#[derive(Default)]
struct Progress {
    accepted: Vec<u8>,
    flushed_offsets: Vec<usize>,
    terminal_flush_pending: bool,
    terminal_flush_error: Option<io::ErrorKind>,
    shutdowns: usize,
}

// Model a buffered writer. A successful flush advances the visible prefix.
// The terminal flush waits for an explicit outcome from the test.
struct TerminalFlushGate {
    progress: Rc<RefCell<Progress>>,
    part_count: usize,
    outcome: oneshot::Receiver<io::Result<()>>,
}

impl AsyncWrite for TerminalFlushGate {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let count = bytes.len().min(64 * 1024);
        self.progress
            .borrow_mut()
            .accepted
            .extend_from_slice(&bytes[..count]);
        Poll::Ready(Ok(count))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let at_terminal = self.progress.borrow().flushed_offsets.len() == self.part_count;
        if at_terminal {
            match Pin::new(&mut self.outcome).poll(cx) {
                Poll::Pending => {
                    self.progress.borrow_mut().terminal_flush_pending = true;
                    return Poll::Pending;
                }
                Poll::Ready(result) => {
                    if let Err(error) = result.expect("the test supplies a flush outcome") {
                        self.progress.borrow_mut().terminal_flush_error = Some(error.kind());
                        return Poll::Ready(Err(error));
                    }
                }
            }
        }
        let mut progress = self.progress.borrow_mut();
        let offset = progress.accepted.len();
        progress.flushed_offsets.push(offset);
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.progress.borrow_mut().shutdowns += 1;
        Poll::Ready(Ok(()))
    }
}

async fn check_terminal_flush(outcome: io::Result<()>) {
    let cap = limits::MAX_QUEUED_OUTPUT_BYTES_PER_SESSION;
    let budget = Arc::new(Semaphore::new(cap));
    let (queue, queued) = mpsc::channel(64);
    let outbox = Outbox {
        queue,
        budget: Arc::clone(&budget),
    };
    let id = RequestId(7.try_into().unwrap());
    let raw = serde_json::value::to_raw_value(&"a".repeat(MAX_FRAME_BYTES)).unwrap();
    let reply = ReadReply::new(
        orch_proto::v3::response::OkFrame3::applied(id, raw, 3),
        || "synthetic result".into(),
    )
    .unwrap();
    let reply_budget = Arc::new(Semaphore::new(17));
    let charge = reply_budget.clone().try_acquire_many_owned(17).unwrap();
    let reply = reply.with_charge(Some(charge));
    let lines: Vec<_> = reply.lines().collect();
    assert!(lines.len() > 2 && lines.len() < 64);
    let part_count = lines.len() - 1;
    for line in &lines[..part_count] {
        let part: serde_json::Value = serde_json::from_slice(line).unwrap();
        assert_eq!(part["id"], 7);
        assert_eq!(part["part"]["kind"], "result_chunk");
        assert!(part.get("ok").is_none());
    }
    let terminal_line = &lines[part_count];
    let terminal: serde_json::Value = serde_json::from_slice(terminal_line).unwrap();
    assert_eq!(terminal["id"], 7);
    assert_eq!(terminal["ok"]["streamed"], true);
    let expected = lines.concat();
    assert!(expected.len() < cap);
    let expected_offsets: Vec<_> = lines
        .iter()
        .scan(0, |offset, line| {
            *offset += line.len();
            Some(*offset)
        })
        .collect();

    let within = Duration::from_secs(1);
    assert!(
        tokio::time::timeout(within, outbox.read_reply(id, Ok(reply)))
            .await
            .expect("all encoded frames fit in the queue and budget")
    );
    assert_eq!(queued.len(), lines.len());
    assert_eq!(budget.available_permits(), cap - expected.len());
    drop(outbox);

    let progress = Rc::new(RefCell::new(Progress::default()));
    let (finish, receive) = oneshot::channel();
    let gate = TerminalFlushGate {
        progress: Rc::clone(&progress),
        part_count,
        outcome: receive,
    };
    let events = crate::hub::EventOutput::new(Arc::clone(&budget));
    let mut writer = pin!(tokio::task::unconstrained(write_loop(gate, queued, events)));
    assert!(
        writer
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    {
        let progress = progress.borrow();
        assert!(progress.terminal_flush_pending);
        assert_eq!(progress.accepted, expected);
        assert_eq!(
            progress.flushed_offsets.as_slice(),
            &expected_offsets[..part_count]
        );
        assert_eq!(progress.shutdowns, 0);
        assert_eq!(budget.available_permits(), cap - terminal_line.len());
    }

    assert!(reply_budget.clone().try_acquire_owned().is_err());
    let expected_error = outcome.as_ref().err().map(io::Error::kind);
    finish.send(outcome).unwrap();
    tokio::time::timeout(within, writer.as_mut())
        .await
        .expect("the writer settles before the production write deadline");

    let progress = progress.borrow();
    assert_eq!(progress.accepted, expected);
    assert_eq!(progress.terminal_flush_error, expected_error);
    if expected_error.is_some() {
        assert_eq!(
            progress.flushed_offsets.as_slice(),
            &expected_offsets[..part_count]
        );
        assert_eq!(progress.shutdowns, 0);
    } else {
        assert_eq!(progress.flushed_offsets, expected_offsets);
        assert_eq!(progress.shutdowns, 1);
    }
    assert_eq!(budget.available_permits(), cap);
    assert_eq!(reply_budget.available_permits(), 17);
}

#[tokio::test(start_paused = true)]
async fn terminal_frame_keeps_permits_until_flush_succeeds() {
    check_terminal_flush(Ok(())).await;
}

#[tokio::test(start_paused = true)]
async fn terminal_flush_error_returns_permits_without_flushing_terminal_bytes() {
    check_terminal_flush(Err(io::Error::other("synthetic terminal flush error"))).await;
}

#[tokio::test(start_paused = true)]
async fn producer_and_writer_cancellation_keep_charge_until_partial_reply_is_discarded() {
    let frame_cap = limits::MAX_QUEUED_OUTPUT_BYTES_PER_SESSION;
    let frame_budget = Arc::new(Semaphore::new(frame_cap));
    let (queue, queued) = mpsc::channel(1);
    let outbox = Outbox {
        queue,
        budget: frame_budget.clone(),
    };
    let reply_budget = Arc::new(Semaphore::new(17));
    let charge = reply_budget.clone().try_acquire_many_owned(17).unwrap();
    let id = RequestId(7.try_into().unwrap());
    let raw = serde_json::value::to_raw_value(&"a".repeat(MAX_FRAME_BYTES)).unwrap();
    let reply = ReadReply::new(
        orch_proto::v3::response::OkFrame3::applied(id, raw, 3),
        || "synthetic result".into(),
    )
    .unwrap()
    .with_charge(Some(charge));
    let first = reply.lines().next().unwrap();
    let mut producer = Box::pin(outbox.read_reply(id, Ok(reply)));
    let mut context = Context::from_waker(Waker::noop());
    assert!(producer.as_mut().poll(&mut context).is_pending());
    assert_eq!(queued.len(), 1);
    drop(producer);
    assert!(reply_budget.clone().try_acquire_owned().is_err());

    let cut = first.len() / 2;
    let (write, mut recipient) = tokio::io::duplex(cut);
    let events = crate::hub::EventOutput::new(frame_budget.clone());
    let mut writer = Box::pin(write_loop(write, queued, events));
    assert!(writer.as_mut().poll(&mut context).is_pending());
    assert!(reply_budget.clone().try_acquire_owned().is_err());
    assert_eq!(frame_budget.available_permits(), frame_cap - first.len());

    drop(writer);
    let mut prefix = Vec::new();
    tokio::time::timeout(Duration::from_secs(1), recipient.read_to_end(&mut prefix))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(prefix, first[..cut]);
    assert!(outbox.queue.is_closed());
    assert_eq!(frame_budget.available_permits(), frame_cap);
    assert_eq!(reply_budget.available_permits(), 17);
}
