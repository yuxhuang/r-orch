//! One snapshot's diagnostic walk; only a verified page commits cursor/limit.
use std::sync::Arc;

use orch_core::store::retries::{
    RetryCursor, check_limit,
    stream::{Result, RetryTextRead, check_cancel},
};
use tokio_util::sync::CancellationToken;

use super::super::retry_diagnostics::{VerifiedDiagnosticFile, read_retry_diagnostics};
use crate::container::RetryDiagnosticScratch;

#[allow(
    dead_code,
    reason = "verified page metadata is consumed when inactive T12 is activated"
)]
pub(super) struct DiagnosticPage {
    pub(super) rows: usize,
    pub(super) bytes: u64,
    pub(super) output: VerifiedDiagnosticFile,
}

/// Consume and drop each page's output before awaiting `next` again. Output
/// retains the whole reservation; holding earlier pages across admission can
/// saturate the shared bound and form a hold-and-wait cycle. The full lifecycle
/// consumer must preserve this order, including when it performs page actions.
pub(super) struct DiagnosticSession<'a> {
    snapshot: &'a dyn RetryTextRead,
    scratch: Arc<RetryDiagnosticScratch>,
    after: Option<RetryCursor>,
    limit: usize,
    finished: bool,
}

#[allow(
    dead_code,
    reason = "inactive T12 session entry points await integrated first-use acceptance"
)]
impl<'a> DiagnosticSession<'a> {
    pub(super) fn new(
        scratch: Arc<RetryDiagnosticScratch>,
        snapshot: &'a dyn RetryTextRead,
        limit: usize,
    ) -> Result<Self> {
        check_limit(limit)?;
        Ok(Self {
            snapshot,
            scratch,
            after: None,
            limit,
            finished: false,
        })
    }

    pub(super) async fn next(
        &mut self,
        cancellation: CancellationToken,
    ) -> Result<Option<DiagnosticPage>> {
        check_cancel(&cancellation)?;
        if self.finished {
            return Ok(None);
        }
        if let Some(after) = &self.after {
            after.validate()?;
        }
        let reservation = self.scratch.reserve(self.limit, &cancellation).await?;
        let scratch = self.scratch.clone();
        let (page, output, effective) = read_retry_diagnostics(
            self.snapshot,
            move |count| scratch.files(count),
            self.after.as_ref(),
            self.limit,
            cancellation,
            reservation,
        )
        .await?;
        // Move the unbounded cursor once; verification retains only scalars.
        self.limit = effective;
        self.after = page.next;
        self.finished = self.after.is_none();
        Ok(Some(DiagnosticPage {
            rows: page.rows,
            bytes: page.bytes,
            output,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::container::diagnostic_fixture::{Fixture, available};
    use async_trait::async_trait;
    use orch_core::{
        Error,
        store::{
            Caller, Lane, Principal, StorageExt, StoreError,
            retries::{Retry, stream::*},
        },
    };
    use std::io::{Read, Seek, SeekFrom};
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    fn caller() -> Caller {
        Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    struct Script {
        fault: AtomicUsize,
        calls: Mutex<Vec<(Option<RetryCursor>, usize)>>,
        maximum: usize,
    }
    #[async_trait]
    impl RetryTextRead for Script {
        async fn read_retry_text(
            &self,
            after: Option<&RetryCursor>,
            limit: usize,
            mut sink: Box<dyn RetryTextSink>,
            cancellation: CancellationToken,
        ) -> Result<RetryTextPage> {
            let mut calls = self.calls.lock().unwrap();
            assert!(
                calls.len() < self.maximum,
                "real session attempt bound exceeded"
            );
            calls.push((after.cloned(), limit));
            drop(calls);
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
            match self.fault.load(Ordering::SeqCst) {
                1 => {
                    return Err(
                        StoreError::Backend(Error::other("exact session backend detail")).into(),
                    );
                }
                2 => return Err(RetryStreamError::Corrupt),
                3 => {
                    cancellation.cancel();
                    return Err(RetryStreamError::Cancelled);
                }
                4 if limit > 125 => return Err(RetryStreamError::Resource),
                5 => return Err(RetryStreamError::Resource),
                _ => {}
            }
            Ok(RetryTextPage {
                rows: 1,
                bytes: 3,
                next: Some(RetryCursor {
                    due_at: 7,
                    task: "committed".into(),
                }),
            })
        }
    }
    fn script(fault: usize, maximum: usize) -> Script {
        Script {
            fault: AtomicUsize::new(fault),
            maximum,
            calls: Mutex::new(vec![]),
        }
    }

    #[tokio::test]
    async fn session_commits_only_verified_cursor_limit_and_output() {
        for fault in [1, 2, 3] {
            let fixture = Fixture::new("memory").await;
            let reader = script(4, 5);
            let mut session =
                DiagnosticSession::new(fixture.scratch.clone(), &reader, 1000).unwrap();
            let first = session
                .next(CancellationToken::new())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(session.limit, 125);
            let committed = RetryCursor {
                due_at: 7,
                task: "committed".into(),
            };
            assert_eq!(session.after.as_ref(), Some(&committed));
            assert_eq!(
                *reader.calls.lock().unwrap(),
                [1000, 500, 250, 125].map(|n| (None, n))
            );
            let mut output = first.output;
            let extent = output.seek(SeekFrom::End(0)).unwrap();
            assert_eq!(extent, 40);
            for from in [
                SeekFrom::Start(41),
                SeekFrom::Current(1),
                SeekFrom::End(1),
                SeekFrom::Start(u64::MAX),
            ] {
                assert!(output.seek(from).is_err());
                assert_eq!(output.stream_position().unwrap(), 40);
            }
            output.rewind().unwrap();
            assert!(output.seek(SeekFrom::Current(-1)).is_err());
            let mut bytes = vec![];
            output.read_to_end(&mut bytes).unwrap();
            assert_eq!(&bytes[37..], b"abc");
            drop(output);
            assert_eq!(available(&fixture.scratch), 64);
            reader.fault.store(fault, Ordering::SeqCst);
            let error = session.next(CancellationToken::new()).await.err().unwrap();
            match fault {
                1 => assert!(
                    matches!(error, RetryStreamError::Store(StoreError::Backend(ref error)) if error.to_string() == "exact session backend detail")
                ),
                2 => assert!(matches!(error, RetryStreamError::Corrupt)),
                3 => assert!(matches!(error, RetryStreamError::Cancelled)),
                _ => unreachable!(),
            }
            assert_eq!(
                reader.calls.lock().unwrap()[4],
                (Some(committed.clone()), 125)
            );
            assert_eq!(session.after, Some(committed));
            assert_eq!(session.limit, 125);
            assert!(!session.finished);
            assert_eq!(available(&fixture.scratch), 64);
            assert!(
                std::fs::read_dir(fixture.root.path().join("data/blobs/tmp"))
                    .unwrap()
                    .next()
                    .is_none()
            );
        }
    }

    #[tokio::test]
    async fn saturated_sessions_hold_admission_through_final_output_and_shutdown() {
        let fixture = Fixture::new("memory").await;
        let mut outputs = vec![];
        // Five ten-attempt reservations and one eight-attempt reservation fill64.
        let reader = script(0, 7);
        for limit in [1000, 1000, 1000, 1000, 1000, 255] {
            let mut session =
                DiagnosticSession::new(fixture.scratch.clone(), &reader, limit).unwrap();
            let result = session
                .next(CancellationToken::new())
                .await
                .unwrap()
                .unwrap();
            outputs.push(result.output);
        }
        assert_eq!(available(&fixture.scratch), 0);
        let mut competitor =
            DiagnosticSession::new(fixture.scratch.clone(), &reader, 1000).unwrap();
        let token = CancellationToken::new();
        let mut pending = Box::pin(competitor.next(token.clone()));
        assert!(futures::poll!(&mut pending).is_pending());
        assert_eq!(reader.calls.lock().unwrap().len(), 6);
        token.cancel();
        assert!(matches!(pending.await, Err(RetryStreamError::Cancelled)));
        fixture.scratch.shutdown();
        let mut closing = DiagnosticSession::new(fixture.scratch.clone(), &reader, 1).unwrap();
        assert!(matches!(
            closing.next(CancellationToken::new()).await,
            Err(RetryStreamError::Cancelled)
        ));
        assert_eq!(available(&fixture.scratch), 0);
        // Shutdown cannot revoke successful verified readers or their permits.
        let mut last = outputs.pop().unwrap();
        let mut byte = [0];
        assert_eq!(last.read(&mut byte).unwrap(), 1);
        drop(outputs);
        assert_eq!(available(&fixture.scratch), 55);
        drop(last);
        assert_eq!(available(&fixture.scratch), 64);
    }

    fn decode(mut file: VerifiedDiagnosticFile, expected: &[(String, String)]) {
        for (task, text) in expected {
            let mut header = [0; 28];
            file.read_exact(&mut header).unwrap();
            assert_eq!(
                u64::from_le_bytes(header[..8].try_into().unwrap()),
                task.len() as u64
            );
            assert_eq!(
                u64::from_le_bytes(header[20..28].try_into().unwrap()),
                text.len() as u64
            );
            let mut name = vec![0; task.len()];
            file.read_exact(&mut name).unwrap();
            assert_eq!(name, task.as_bytes());
            let mut window = [0; 65536];
            for chunk in text.as_bytes().chunks(65536) {
                file.read_exact(&mut window[..chunk.len()]).unwrap();
                assert_eq!(&window[..chunk.len()], chunk);
            }
        }
        let mut end = [0];
        assert_eq!(file.read(&mut end).unwrap(), 0);
    }

    #[tokio::test]
    async fn real_session_walks_inline_single_multi_repeated_and_split_utf8_whole() {
        for kind in ["memory", "backed", "file", "sqlite"] {
            let fixture = Fixture::new(kind).await;
            let split = format!("{}€{}", "a".repeat(65535), "b".repeat(65536));
            let repeated = "r".repeat(65536 * 3 + 1);
            let texts = [
                "".into(),
                "inline".into(),
                "s".repeat(65537),
                split,
                repeated.clone(),
                repeated,
            ];
            let expected: Vec<_> = texts
                .into_iter()
                .enumerate()
                .map(|(n, t)| (format!("task-{n}"), t))
                .collect();
            let rows = expected.clone();
            fixture
                .storage
                .transaction(caller(), Lane::Entities, move |u| {
                    for (n, (task, text)) in rows.iter().enumerate() {
                        u.put_retry(&Retry {
                            task: task.clone(),
                            attempt: 1,
                            due_at: n as i64,
                            error: text.clone(),
                        })?;
                    }
                    Ok(())
                })
                .await
                .unwrap();
            let snapshot = fixture.storage.read(caller()).await.unwrap();
            let mut session =
                DiagnosticSession::new(fixture.scratch.clone(), snapshot.as_ref(), 2).unwrap();
            let mut offset = 0;
            while let Some(page) = session.next(CancellationToken::new()).await.unwrap() {
                assert_eq!(
                    page.bytes,
                    expected[offset..offset + page.rows]
                        .iter()
                        .map(|(_, t)| t.len() as u64)
                        .sum::<u64>()
                );
                decode(page.output, &expected[offset..offset + page.rows]);
                offset += page.rows;
                assert_eq!(session.limit, 2);
            }
            assert_eq!(offset, expected.len());
            assert_eq!(available(&fixture.scratch), 64);
            drop(snapshot);
            if let Some(sql) = fixture.sqlite {
                sql.close().await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn real_session_ignores_unselected_damage_and_discards_selected_damage() {
        for kind in ["backed", "file", "sqlite"] {
            for missing in [false, true] {
                let fixture = Fixture::new(kind).await;
                let text = "x".repeat(65537);
                let row_text = text.clone();
                fixture
                    .storage
                    .transaction(caller(), Lane::Entities, move |u| {
                        u.put_retry(&Retry {
                            task: "a".into(),
                            attempt: 1,
                            due_at: 1,
                            error: "good".into(),
                        })?;
                        u.put_retry(&Retry {
                            task: "z".into(),
                            attempt: 1,
                            due_at: 2,
                            error: row_text,
                        })
                    })
                    .await
                    .unwrap();
                let object = fixture.object(text.as_bytes());
                if missing {
                    std::fs::remove_file(object).unwrap();
                } else {
                    std::fs::write(object, "y".repeat(65537)).unwrap();
                }
                let snapshot = fixture.storage.read(caller()).await.unwrap();
                let mut session =
                    DiagnosticSession::new(fixture.scratch.clone(), snapshot.as_ref(), 1).unwrap();
                let page = session
                    .next(CancellationToken::new())
                    .await
                    .unwrap()
                    .unwrap();
                decode(page.output, &[("a".into(), "good".into())]);
                let error = session.next(CancellationToken::new()).await.err().unwrap();
                assert!(
                    matches!(error, RetryStreamError::Corrupt),
                    "{kind}: {error}"
                );
                assert_eq!(
                    session.after,
                    Some(RetryCursor {
                        task: "a".into(),
                        due_at: 1
                    })
                );
                assert_eq!(session.limit, 1);
                assert_eq!(available(&fixture.scratch), 64);
                drop(snapshot);
                if let Some(sql) = fixture.sqlite {
                    sql.close().await.unwrap();
                }
            }
        }
    }
    #[tokio::test]
    async fn real_session_walks_four_adapters_at_1000_and_retains_each_effective_limit() {
        for kind in ["memory", "backed", "file", "sqlite"] {
            let fixture = Fixture::new(kind).await;
            fixture
                .storage
                .transaction(caller(), Lane::Entities, |u| {
                    for index in 0..1001 {
                        u.put_retry(&Retry {
                            task: format!("inline-{index:04}"),
                            attempt: 1,
                            due_at: index as i64,
                            error: "x".repeat(65536),
                        })?;
                    }
                    Ok(())
                })
                .await
                .unwrap();
            let snapshot = fixture.storage.read(caller()).await.unwrap();
            let mut session =
                DiagnosticSession::new(fixture.scratch.clone(), snapshot.as_ref(), 1000).unwrap();
            let mut total = 0;
            let mut retained = None;
            while let Some(page) = session.next(CancellationToken::new()).await.unwrap() {
                let effective = *retained.get_or_insert(session.limit);
                assert_eq!(session.limit, effective);
                assert!(page.rows <= effective);
                assert_eq!(page.bytes, page.rows as u64 * 65536);
                let expected: Vec<_> = (total..total + page.rows)
                    .map(|n| (format!("inline-{n:04}"), "x".repeat(65536)))
                    .collect();
                decode(page.output, &expected);
                total += page.rows;
                assert!(total <= 1001);
                assert_eq!(available(&fixture.scratch), 64);
            }
            assert_eq!(total, 1001);
            drop(snapshot);
            if let Some(sql) = fixture.sqlite {
                sql.close().await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn real_session_allocation_refusal_discards_page_and_releases_both_admissions() {
        struct Capture(Arc<Mutex<Option<RetryStreamAdmission>>>);
        impl RetryTextSink for Capture {
            fn begin(
                &mut self,
                _: RetryTextRow<'_>,
                admission: &RetryStreamAdmission,
            ) -> Result<()> {
                *self.0.lock().unwrap() = Some(admission.clone());
                Ok(())
            }
            fn write(&mut self, _: &[u8], _: &RetryStreamAdmission) -> Result<()> {
                Ok(())
            }
        }
        for kind in ["memory", "backed", "file", "sqlite"] {
            let fixture = Fixture::new(kind).await;
            fixture
                .storage
                .transaction(caller(), Lane::Entities, |u| {
                    u.put_retry(&Retry {
                        task: "a".into(),
                        attempt: 1,
                        due_at: 1,
                        error: "x".repeat(65537),
                    })
                })
                .await
                .unwrap();
            let snapshot = fixture.storage.read(caller()).await.unwrap();
            let captured = Arc::new(Mutex::new(None));
            snapshot
                .read_retry_text(
                    None,
                    1,
                    Box::new(Capture(captured.clone())),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            let admission = captured.lock().unwrap().take().unwrap();
            admission.fail_next_buffer_allocation();
            let mut terminal =
                DiagnosticSession::new(fixture.scratch.clone(), snapshot.as_ref(), 1).unwrap();
            assert!(matches!(
                terminal.next(CancellationToken::new()).await,
                Err(RetryStreamError::Resource)
            ));
            assert_eq!(terminal.after, None);
            assert_eq!(terminal.limit, 1);
            assert_eq!(admission.used_bytes(), 0);
            assert_eq!(available(&fixture.scratch), 64);
            admission.fail_next_buffer_allocation();
            let mut recover =
                DiagnosticSession::new(fixture.scratch.clone(), snapshot.as_ref(), 2).unwrap();
            let page = recover
                .next(CancellationToken::new())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(recover.limit, 1);
            decode(page.output, &[("a".into(), "x".repeat(65537))]);
            assert_eq!(admission.used_bytes(), 0);
            assert_eq!(available(&fixture.scratch), 64);
            drop(snapshot);
            if let Some(sql) = fixture.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
    #[tokio::test]
    async fn concurrent_sessions_cannot_exceed_saturated_factory_admission() {
        struct Holding {
            started: tokio::sync::mpsc::UnboundedSender<()>,
            release: tokio::sync::Semaphore,
        }
        #[async_trait]
        impl RetryTextRead for Holding {
            async fn read_retry_text(
                &self,
                _: Option<&RetryCursor>,
                _: usize,
                mut sink: Box<dyn RetryTextSink>,
                _: CancellationToken,
            ) -> Result<RetryTextPage> {
                let admission = RetryStreamAdmission::new(64);
                sink.begin(
                    RetryTextRow {
                        task: "synthetic",
                        attempt: 1,
                        due_at: 0,
                        bytes: 3,
                    },
                    &admission,
                )?;
                sink.write(b"abc", &admission)?;
                self.started.send(()).unwrap();
                self.release.acquire().await.unwrap().forget();
                Ok(RetryTextPage {
                    rows: 1,
                    bytes: 3,
                    next: None,
                })
            }
        }
        let fixture = Fixture::new("memory").await;
        let (started, mut entries) = tokio::sync::mpsc::unbounded_channel();
        let reader = Arc::new(Holding {
            started,
            release: tokio::sync::Semaphore::new(0),
        });
        let mut workers = tokio::task::JoinSet::new();
        for limit in [1000, 1000, 1000, 1000, 1000, 255] {
            let scratch = fixture.scratch.clone();
            let reader = reader.clone();
            workers.spawn(async move {
                let mut session = DiagnosticSession::new(scratch, reader.as_ref(), limit).unwrap();
                session
                    .next(CancellationToken::new())
                    .await
                    .unwrap()
                    .unwrap()
                    .output
            });
        }
        for _ in 0..6 {
            tokio::time::timeout(std::time::Duration::from_secs(5), entries.recv())
                .await
                .unwrap()
                .unwrap();
        }
        assert_eq!(available(&fixture.scratch), 0);
        let mut competitor =
            DiagnosticSession::new(fixture.scratch.clone(), reader.as_ref(), 1000).unwrap();
        let mut blocked = Box::pin(competitor.next(CancellationToken::new()));
        assert!(futures::poll!(&mut blocked).is_pending());
        assert!(entries.try_recv().is_err());
        fixture.scratch.shutdown();
        assert!(matches!(blocked.await, Err(RetryStreamError::Cancelled)));
        reader.release.add_permits(6);
        let mut retained = vec![];
        while let Some(result) = workers.join_next().await {
            retained.push(result.unwrap());
        }
        assert_eq!(available(&fixture.scratch), 0);
        drop(retained);
        assert_eq!(available(&fixture.scratch), 64);
    }
}
