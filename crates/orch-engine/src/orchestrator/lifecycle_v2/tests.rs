//! Consumer-level call order. Concrete process/workspace acceptance stays held.
use super::*;
use crate::container::diagnostic_fixture::{Fixture, available};
use async_trait::async_trait;
use orch_core::store::{
    StoreError,
    retries::{RetryCursor, stream::*},
};
use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};

struct Pages {
    scratch: Arc<RetryDiagnosticScratch>,
    consumed: Arc<AtomicUsize>,
    calls: Mutex<Vec<(Option<RetryCursor>, usize)>>,
    fault: usize,
}

#[async_trait]
impl RetryTextRead for Pages {
    async fn read_retry_text(
        &self,
        after: Option<&RetryCursor>,
        limit: usize,
        mut sink: Box<dyn RetryTextSink>,
        cancel: CancellationToken,
    ) -> Result<RetryTextPage> {
        let mut calls = self.calls.lock().unwrap();
        assert!(calls.len() < 3, "consumer retried a non-Resource failure");
        calls.push((after.cloned(), limit));
        drop(calls);
        if after.is_some() {
            assert_eq!(
                self.consumed.load(Ordering::SeqCst),
                1,
                "next page awaited before consumption"
            );
            assert_eq!(
                available(&self.scratch),
                61,
                "previous output retained across next admission"
            );
        }
        let admission = RetryStreamAdmission::new(64);
        sink.begin(
            RetryTextRow {
                task: "row",
                attempt: 1,
                due_at: 7,
                bytes: 3,
            },
            &admission,
        )?;
        sink.write(b"abc", &admission)?;
        if limit > 2 {
            return Err(RetryStreamError::Resource);
        }
        if after.is_some() {
            match self.fault {
                1 => {
                    return Err(StoreError::Backend(orch_core::Error::other(
                        "exact lifecycle detail",
                    ))
                    .into());
                }
                2 => return Err(RetryStreamError::Corrupt),
                3 => {
                    cancel.cancel();
                    return Err(RetryStreamError::Cancelled);
                }
                _ => {}
            }
        }
        Ok(RetryTextPage {
            rows: 1,
            bytes: 3,
            next: after.is_none().then(|| RetryCursor {
                due_at: 7,
                task: "row".into(),
            }),
        })
    }
}

fn consumer(consumed: Arc<AtomicUsize>) -> impl FnMut(&mut dyn Read) -> Result<()> + Send {
    move |reader| {
        let mut bytes = [0; 34];
        reader.read_exact(&mut bytes).map_err(|e| {
            RetryStreamError::Store(StoreError::Backend(orch_core::Error::other(e.to_string())))
        })?;
        assert_eq!(&bytes[28..], b"rowabc");
        consumed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn lifecycle_consumer_drops_output_before_next_await_and_retains_reduced_limit() {
    let fixture = Fixture::new("memory").await;
    let consumed = Arc::new(AtomicUsize::new(0));
    let pages = Pages {
        scratch: fixture.scratch.clone(),
        consumed: consumed.clone(),
        calls: Mutex::new(vec![]),
        fault: 0,
    };
    consume_retry_diagnostics(
        fixture.scratch.clone(),
        &pages,
        4,
        CancellationToken::new(),
        consumer(consumed.clone()),
    )
    .await
    .unwrap();
    assert_eq!(consumed.load(Ordering::SeqCst), 2);
    assert_eq!(
        *pages.calls.lock().unwrap(),
        vec![
            (None, 4),
            (None, 2),
            (
                Some(RetryCursor {
                    due_at: 7,
                    task: "row".into()
                }),
                2
            )
        ]
    );
    assert_eq!(available(&fixture.scratch), 64);
}

#[tokio::test]
async fn lifecycle_consumer_does_not_act_or_retry_after_provisional_typed_failures() {
    for fault in [1, 2, 3] {
        let fixture = Fixture::new("memory").await;
        let consumed = Arc::new(AtomicUsize::new(0));
        let pages = Pages {
            scratch: fixture.scratch.clone(),
            consumed: consumed.clone(),
            calls: Mutex::new(vec![]),
            fault,
        };
        let error = consume_retry_diagnostics(
            fixture.scratch.clone(),
            &pages,
            4,
            CancellationToken::new(),
            consumer(consumed.clone()),
        )
        .await
        .unwrap_err();
        match fault {
            1 => assert!(
                matches!(error,RetryStreamError::Store(StoreError::Backend(ref e)) if e.to_string()=="exact lifecycle detail")
            ),
            2 => assert!(matches!(error, RetryStreamError::Corrupt)),
            3 => assert!(matches!(error, RetryStreamError::Cancelled)),
            _ => unreachable!(),
        }
        assert_eq!(consumed.load(Ordering::SeqCst), 1);
        assert_eq!(pages.calls.lock().unwrap().len(), 3);
        assert_eq!(
            pages.calls.lock().unwrap()[2],
            (
                Some(RetryCursor {
                    due_at: 7,
                    task: "row".into()
                }),
                2
            )
        );
        assert_eq!(available(&fixture.scratch), 64);
    }
}
