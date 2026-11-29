//! Inactive T12 recovery policy for one provisional retry diagnostic page.

use orch_core::store::retries::{
    RetryCursor, check_limit,
    stream::{Result, RetryStreamError, RetryTextPage, RetryTextRead, RetryTextSink, check_cancel},
};
use tokio_util::sync::CancellationToken;

/// Read and verify a page before exposing its provisional output to the caller.
///
/// `fresh` must create an isolated, bounded sink and its provisional owner. The
/// owner must discard unpublished output on drop, including when this future is
/// dropped while a blocking adapter is still exiting. Callbacks must obey the
/// port's synchronous backpressure and shared-admission rules; a spool may hold
/// arbitrary logical text on disk, but an unbounded in-memory collector may not.
/// Neither the sink nor its owner may publish output or advance a cursor.
///
/// Only Resource is recoverable here. Every failed attempt drops its entire
/// provisional owner before opening another sink, on the same snapshot/cursor.
/// The returned limit should be retained for the next page, whose cursor comes
/// from the verified page. Publication remains the caller's responsibility.
pub(super) async fn recover_retry_page<R, T, F>(
    snapshot: &R,
    after: Option<&RetryCursor>,
    mut limit: usize,
    cancellation: CancellationToken,
    mut fresh: F,
) -> Result<(RetryTextPage, T, usize)>
where
    R: RetryTextRead + ?Sized,
    F: FnMut() -> Result<(Box<dyn RetryTextSink>, T)>,
{
    check_limit(limit)?;
    loop {
        check_cancel(&cancellation)?;
        let attempt = async {
            let (sink, provisional) = fresh()?;
            let page = snapshot
                .read_retry_text(after, limit, sink, cancellation.clone())
                .await?;
            check_cancel(&cancellation)?;
            Ok((page, provisional, limit))
        }
        .await;
        match attempt {
            Err(RetryStreamError::Resource) if limit > 1 => limit /= 2,
            result => return result,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use orch_core::{
        Error,
        store::{
            StoreError,
            retries::stream::{RetryStreamAdmission, RetryTextRow},
        },
    };

    #[derive(Clone, Copy)]
    enum Fault {
        Resource,
        Backend,
        Corrupt,
        Cancelled,
        CancelResource,
        None,
    }

    struct Reader {
        fault: Fault,
        failures: usize,
        calls: Mutex<Vec<(Option<RetryCursor>, usize)>>,
        discarded: Arc<Mutex<Vec<usize>>>,
        max_attempts: usize,
    }

    #[async_trait]
    impl RetryTextRead for Reader {
        async fn read_retry_text(
            &self,
            after: Option<&RetryCursor>,
            limit: usize,
            mut sink: Box<dyn RetryTextSink>,
            cancellation: CancellationToken,
        ) -> Result<RetryTextPage> {
            let attempt = {
                let mut calls = self.calls.lock().unwrap();
                // A missing terminal rule or retry-on-any-error must assert,
                // rather than spin until a test timeout.
                assert!(calls.len() < self.max_attempts, "attempt bound exceeded");
                if !calls.is_empty() {
                    assert_eq!(self.discarded.lock().unwrap().len(), calls.len());
                }
                calls.push((after.cloned(), limit));
                calls.len()
            };
            let admission = RetryStreamAdmission::new(64);
            sink.begin(
                RetryTextRow {
                    task: "synthetic",
                    attempt: 1,
                    due_at: 7,
                    bytes: 3,
                },
                &admission,
            )?;
            sink.write(b"abc", &admission)?;
            if attempt <= self.failures {
                return Err(match self.fault {
                    Fault::Resource => RetryStreamError::Resource,
                    Fault::Backend => {
                        StoreError::Backend(Error::other("synthetic backend detail")).into()
                    }
                    Fault::Corrupt => RetryStreamError::Corrupt,
                    Fault::Cancelled => {
                        cancellation.cancel();
                        RetryStreamError::Cancelled
                    }
                    Fault::CancelResource => {
                        cancellation.cancel();
                        RetryStreamError::Resource
                    }
                    Fault::None => unreachable!(),
                });
            }
            Ok(RetryTextPage {
                rows: 1,
                bytes: 3,
                next: Some(RetryCursor {
                    due_at: 7,
                    task: "synthetic".into(),
                }),
            })
        }
    }

    struct Provisional {
        bytes: Arc<Mutex<usize>>,
        discarded: Arc<Mutex<Vec<usize>>>,
    }
    impl Drop for Provisional {
        fn drop(&mut self) {
            self.discarded
                .lock()
                .unwrap()
                .push(*self.bytes.lock().unwrap());
        }
    }
    struct Sink(Arc<Mutex<usize>>);
    impl RetryTextSink for Sink {
        fn begin(&mut self, _: RetryTextRow<'_>, _: &RetryStreamAdmission) -> Result<()> {
            Ok(())
        }
        fn write(&mut self, bytes: &[u8], _: &RetryStreamAdmission) -> Result<()> {
            // Counters only: no diagnostic payload or uncharged accumulation.
            *self.0.lock().unwrap() += bytes.len();
            Ok(())
        }
    }
    fn reader(fault: Fault, failures: usize, max_attempts: usize) -> Reader {
        Reader {
            fault,
            failures,
            max_attempts,
            calls: Mutex::new(Vec::new()),
            discarded: Arc::default(),
        }
    }
    fn fresh(reader: &Reader) -> Result<(Box<dyn RetryTextSink>, Provisional)> {
        let bytes = Arc::default();
        Ok((
            Box::new(Sink(Arc::clone(&bytes))),
            Provisional {
                bytes,
                discarded: Arc::clone(&reader.discarded),
            },
        ))
    }
    fn cursor() -> RetryCursor {
        RetryCursor {
            due_at: 5,
            task: "committed".into(),
        }
    }

    #[tokio::test]
    async fn resource_replays_same_cursor_with_fresh_output_and_retains_limit() {
        let reader = reader(Fault::Resource, 3, 4);
        let committed = cursor();
        let (page, output, limit) = recover_retry_page(
            &reader,
            Some(&committed),
            1000,
            CancellationToken::new(),
            || fresh(&reader),
        )
        .await
        .unwrap();
        assert_eq!(limit, 125);
        assert_eq!(page.rows, 1);
        assert_eq!(page.bytes, 3);
        assert_eq!(
            page.next,
            Some(RetryCursor {
                due_at: 7,
                task: "synthetic".into()
            })
        );
        assert_eq!(*output.bytes.lock().unwrap(), 3);
        assert_eq!(*reader.discarded.lock().unwrap(), vec![3; 3]);
        assert_eq!(
            *reader.calls.lock().unwrap(),
            [1000, 500, 250, 125].map(|n| (Some(committed.clone()), n))
        );
    }

    #[tokio::test]
    async fn resource_at_one_is_terminal_with_bounded_attempts() {
        let reader = reader(Fault::Resource, usize::MAX, 10);
        let committed = cursor();
        let result = recover_retry_page(
            &reader,
            Some(&committed),
            1000,
            CancellationToken::new(),
            || fresh(&reader),
        )
        .await;
        assert!(matches!(result, Err(RetryStreamError::Resource)));
        assert_eq!(
            *reader.calls.lock().unwrap(),
            [1000, 500, 250, 125, 62, 31, 15, 7, 3, 1].map(|n| (Some(committed.clone()), n))
        );
        assert_eq!(*reader.discarded.lock().unwrap(), vec![3; 10]);
        let reader = super::tests::reader(Fault::Resource, usize::MAX, 1);
        assert!(matches!(
            recover_retry_page(&reader, None, 1, CancellationToken::new(), || fresh(
                &reader
            ))
            .await,
            Err(RetryStreamError::Resource)
        ));
        assert_eq!(reader.calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn non_resource_errors_propagate_once_with_detail_and_no_output() {
        for fault in [Fault::Backend, Fault::Corrupt, Fault::Cancelled] {
            let reader = reader(fault, usize::MAX, 1);
            let committed = cursor();
            let result = recover_retry_page(
                &reader,
                Some(&committed),
                999,
                CancellationToken::new(),
                || fresh(&reader),
            )
            .await;
            match (fault, result) {
                (Fault::Backend, Err(RetryStreamError::Store(StoreError::Backend(error)))) => {
                    assert_eq!(error.to_string(), "synthetic backend detail")
                }
                (Fault::Corrupt, Err(RetryStreamError::Corrupt))
                | (Fault::Cancelled, Err(RetryStreamError::Cancelled)) => {}
                _ => panic!("error was changed or swallowed"),
            }
            assert_eq!(*reader.calls.lock().unwrap(), vec![(Some(committed), 999)]);
            assert_eq!(*reader.discarded.lock().unwrap(), vec![3]);
        }
    }

    #[tokio::test]
    async fn cancellation_prevents_a_resource_retry() {
        let reader = reader(Fault::CancelResource, usize::MAX, 1);
        assert!(matches!(
            recover_retry_page(&reader, None, 8, CancellationToken::new(), || fresh(
                &reader
            ))
            .await,
            Err(RetryStreamError::Cancelled)
        ));
        assert_eq!(reader.calls.lock().unwrap().len(), 1);
        assert_eq!(*reader.discarded.lock().unwrap(), vec![3]);
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        assert!(matches!(
            recover_retry_page::<_, (), _>(&reader, None, 8, cancelled, || panic!(
                "opened after cancellation"
            ))
            .await,
            Err(RetryStreamError::Cancelled)
        ));
        assert_eq!(reader.calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn invalid_limits_never_open_a_sink_or_read() {
        let reader = reader(Fault::None, 0, 0);
        for limit in [0, 1001, usize::MAX] {
            assert!(matches!(
                recover_retry_page::<_, (), _>(
                    &reader,
                    None,
                    limit,
                    CancellationToken::new(),
                    || panic!("opened invalid request")
                )
                .await,
                Err(RetryStreamError::Store(_))
            ));
        }
        assert!(reader.calls.lock().unwrap().is_empty());
    }
    struct BlockingReader;
    #[async_trait]
    impl RetryTextRead for BlockingReader {
        async fn read_retry_text(
            &self,
            _: Option<&RetryCursor>,
            _: usize,
            mut sink: Box<dyn RetryTextSink>,
            cancellation: CancellationToken,
        ) -> Result<RetryTextPage> {
            tokio::task::spawn_blocking(move || {
                sink.write(b"abc", &RetryStreamAdmission::new(64))?;
                check_cancel(&cancellation)?;
                Ok(RetryTextPage {
                    rows: 1,
                    bytes: 3,
                    next: None,
                })
            })
            .await
            .unwrap()
        }
    }
    struct BlockingSink {
        entered: Option<tokio::sync::oneshot::Sender<()>>,
        release: std::sync::mpsc::Receiver<()>,
        exited: Option<tokio::sync::oneshot::Sender<()>>,
    }
    impl RetryTextSink for BlockingSink {
        fn begin(&mut self, _: RetryTextRow<'_>, _: &RetryStreamAdmission) -> Result<()> {
            Ok(())
        }
        fn write(&mut self, _: &[u8], _: &RetryStreamAdmission) -> Result<()> {
            self.entered.take().unwrap().send(()).unwrap();
            self.release.recv().unwrap();
            Ok(())
        }
    }
    impl Drop for BlockingSink {
        fn drop(&mut self) {
            let _ = self.exited.take().unwrap().send(());
        }
    }

    #[tokio::test]
    async fn callback_backpressure_and_dropped_future_do_not_publish_output() {
        for abandon in [false, true] {
            let (entered_tx, entered) = tokio::sync::oneshot::channel();
            let (exited_tx, exited) = tokio::sync::oneshot::channel();
            let (release, release_rx) = std::sync::mpsc::channel();
            let mut sink = Some(BlockingSink {
                entered: Some(entered_tx),
                release: release_rx,
                exited: Some(exited_tx),
            });
            let discarded = Arc::new(Mutex::new(Vec::new()));
            let seen = Arc::clone(&discarded);
            let pending = tokio::spawn(async move {
                recover_retry_page(&BlockingReader, None, 1, CancellationToken::new(), || {
                    Ok((
                        Box::new(sink.take().unwrap()) as Box<dyn RetryTextSink>,
                        Provisional {
                            bytes: Arc::default(),
                            discarded: Arc::clone(&seen),
                        },
                    ))
                })
                .await
            });
            entered.await.unwrap();
            assert!(!pending.is_finished(), "backpressure was bypassed");
            assert!(discarded.lock().unwrap().is_empty());
            if abandon {
                pending.abort();
                match pending.await {
                    Err(error) => assert!(error.is_cancelled()),
                    Ok(_) => panic!("aborted recovery returned output"),
                }
                assert_eq!(*discarded.lock().unwrap(), vec![0]);
                release.send(()).unwrap();
            } else {
                release.send(()).unwrap();
                let (page, provisional, limit) = pending.await.unwrap().unwrap();
                assert_eq!(page.bytes, 3);
                assert_eq!(limit, 1);
                assert!(discarded.lock().unwrap().is_empty());
                drop(provisional);
                assert_eq!(*discarded.lock().unwrap(), vec![0]);
            }
            exited.await.unwrap();
        }
    }
}
