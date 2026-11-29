//! Provisional retry diagnostic pages, streamed to anonymous confined files.
//!
//! This is an inactive T12 component: registration here does not permit a
//! daemon caller before the integrated first-use proofs have been accepted.

use orch_core::{
    Error,
    store::{
        StoreError,
        retries::{RetryCursor, check_limit, stream::*},
    },
};
use orch_infra::data_dir::confined::ConfinedDir;
use std::{
    fs::File,
    io::{Seek, Write},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio_util::sync::CancellationToken;

use super::retry_page_recovery::recover_retry_page;

// 1000,500,250,125,62,31,15,7,3,1: the frozen maximum takes ten attempts.
const MAX_ATTEMPTS: usize = 10;
static NEXT_FILE: AtomicU64 = AtomicU64::new(0);

fn backend(error: impl std::fmt::Display) -> RetryStreamError {
    StoreError::Backend(Error::other(format!("retry diagnostic spool: {error}"))).into()
}

struct Output {
    file: File,
    remaining: u64,
    rows: usize,
    bytes: u64,
    failed: bool,
}

struct Sink {
    output: Arc<Mutex<Output>>,
    cancellation: CancellationToken,
}

impl Sink {
    fn apply(&mut self, write: impl FnOnce(&mut Output) -> Result<()>) -> Result<()> {
        check_cancel(&self.cancellation)?;
        let mut output = self.output.lock().unwrap_or_else(|e| e.into_inner());
        if output.failed {
            return Err(RetryStreamError::Corrupt);
        }
        let result = write(&mut output);
        output.failed |= result.is_err();
        result
    }
}

impl RetryTextSink for Sink {
    fn begin(&mut self, row: RetryTextRow<'_>, _: &RetryStreamAdmission) -> Result<()> {
        self.apply(|out| {
            if out.remaining != 0 {
                return Err(RetryStreamError::Corrupt);
            }
            let rows = out.rows.checked_add(1).ok_or(RetryStreamError::Resource)?;
            let bytes = out
                .bytes
                .checked_add(row.bytes)
                .ok_or(RetryStreamError::Resource)?;
            let task_bytes =
                u64::try_from(row.task.len()).map_err(|_| RetryStreamError::Resource)?;
            // Ephemeral framing: task length, attempt, deadline, diagnostic
            // length, task bytes, diagnostic bytes. No payload is retained.
            for header in [
                task_bytes.to_le_bytes().as_slice(),
                row.attempt.to_le_bytes().as_slice(),
                row.due_at.to_le_bytes().as_slice(),
                row.bytes.to_le_bytes().as_slice(),
                row.task.as_bytes(),
            ] {
                out.file.write_all(header).map_err(backend)?;
            }
            out.rows = rows;
            out.bytes = bytes;
            out.remaining = row.bytes;
            Ok(())
        })
    }
    fn write(&mut self, bytes: &[u8], _: &RetryStreamAdmission) -> Result<()> {
        self.apply(|out| {
            let length = u64::try_from(bytes.len()).map_err(|_| RetryStreamError::Resource)?;
            let remaining = out
                .remaining
                .checked_sub(length)
                .ok_or(RetryStreamError::Corrupt)?;
            if bytes.len() > RETRY_STREAM_WINDOW_BYTES {
                return Err(RetryStreamError::Corrupt);
            }
            out.file.write_all(bytes).map_err(backend)?;
            out.remaining = remaining;
            Ok(())
        })
    }
}

fn anonymous_files(
    directory: &ConfinedDir,
    attempts: usize,
) -> Result<[Option<File>; MAX_ATTEMPTS]> {
    let mut files = std::array::from_fn(|_| None);
    for slot in files.iter_mut().take(attempts) {
        let number = NEXT_FILE
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| RetryStreamError::Resource)?;
        // Only daemon-generated names enter this descriptor-confined directory.
        let name = format!("retry-read-{}-{number}", std::process::id());
        let file = directory.create_file(&name).map_err(backend)?;
        // Unlink BEFORE any diagnostic is written. Aborted futures and workers
        // can retain descriptors, but no name can expose provisional bytes.
        directory.remove_file(&name).map_err(backend)?;
        *slot = Some(file);
    }
    Ok(files)
}

/// Read a verified page without retaining diagnostic payload in memory.
///
/// The caller supplies a daemon-owned confined scratch directory, never an id
/// or stored path. At most ten anonymous descriptors exist per in-flight call.
/// File creation and final rewind run on blocking tasks; synchronous callbacks
/// write directly on the adapter's blocking worker with backpressure. Failed
/// attempts close their owners before reuse. If a worker outlives cancellation,
/// its final close discards the anonymous file without asynchronous cleanup.
///
/// The returned file contains ONLY the successful page, including its framing;
/// it escapes only after final adapter verification and cancellation checks.
/// `after` is borrowed and never advanced here. The caller must keep the returned
/// effective limit for later pages, and publish or act only on successful output.
/// This is transient scratch, not the durable R129 finish spool.
pub(super) async fn read_retry_diagnostics<R: RetryTextRead + ?Sized>(
    snapshot: &R,
    directory: Arc<ConfinedDir>,
    after: Option<&RetryCursor>,
    limit: usize,
    cancellation: CancellationToken,
) -> Result<(RetryTextPage, File, usize)> {
    check_limit(limit)?;
    if let Some(after) = after {
        after.validate()?;
    }
    check_cancel(&cancellation)?;
    let attempts = usize::BITS as usize - limit.leading_zeros() as usize;
    let mut files = tokio::task::spawn_blocking(move || anonymous_files(&directory, attempts))
        .await
        .map_err(backend)??
        .into_iter()
        .flatten();
    let token = cancellation.clone();
    let (page, output, effective_limit) =
        recover_retry_page(snapshot, after, limit, cancellation.clone(), || {
            let file = files.next().ok_or(RetryStreamError::Resource)?;
            let output = Arc::new(Mutex::new(Output {
                file,
                remaining: 0,
                rows: 0,
                bytes: 0,
                failed: false,
            }));
            Ok((
                Box::new(Sink {
                    output: output.clone(),
                    cancellation: token.clone(),
                }),
                output,
            ))
        })
        .await?;
    let expected = page.clone();
    let file = tokio::task::spawn_blocking(move || {
        let mutex = Arc::try_unwrap(output).map_err(|_| RetryStreamError::Resource)?;
        let mut output = mutex.into_inner().unwrap_or_else(|e| e.into_inner());
        if output.failed
            || output.remaining != 0
            || output.rows != expected.rows
            || output.bytes != expected.bytes
        {
            return Err(RetryStreamError::Corrupt);
        }
        output.file.rewind().map_err(backend)?;
        Ok(output.file)
    })
    .await
    .map_err(backend)??;
    check_cancel(&cancellation)?;
    Ok((page, file, effective_limit))
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use orch_core::store::{StoreError, retries::RetryCursor};
    use orch_infra::data_dir::confined::ConfinedDir;
    use std::sync::{Arc, Mutex};
    use tokio_util::sync::CancellationToken;

    #[derive(Clone, Copy)]
    enum Fault {
        None,
        Resource,
        Backend,
        Corrupt,
        Cancelled,
    }
    struct Reader {
        fault: Fault,
        calls: Mutex<Vec<(Option<RetryCursor>, usize)>>,
        max_calls: usize,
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
            let mut calls = self.calls.lock().unwrap();
            assert!(calls.len() < self.max_calls, "attempt bound exceeded");
            calls.push((after.cloned(), limit));
            drop(calls);
            let admission = RetryStreamAdmission::new(64);
            sink.begin(
                RetryTextRow {
                    task: "synthetic",
                    attempt: 2,
                    due_at: 8,
                    bytes: 3,
                },
                &admission,
            )?;
            sink.write(b"abc", &admission)?;
            match self.fault {
                Fault::Resource if limit > 125 => return Err(RetryStreamError::Resource),
                Fault::Backend => {
                    return Err(StoreError::Backend(orch_core::Error::other(
                        "synthetic backend detail",
                    ))
                    .into());
                }
                Fault::Corrupt => return Err(RetryStreamError::Corrupt),
                Fault::Cancelled => {
                    cancellation.cancel();
                    return Err(RetryStreamError::Cancelled);
                }
                _ => {}
            }
            Ok(RetryTextPage {
                rows: 1,
                bytes: 3,
                next: Some(RetryCursor {
                    due_at: 8,
                    task: "synthetic".into(),
                }),
            })
        }
    }
    fn cursor() -> RetryCursor {
        RetryCursor {
            due_at: 5,
            task: "committed".into(),
        }
    }
    fn fixture() -> (tempfile::TempDir, Arc<ConfinedDir>) {
        let tmp = tempfile::tempdir().unwrap();
        let dir = Arc::new(ConfinedDir::open(tmp.path()).unwrap());
        (tmp, dir)
    }
    #[tokio::test]
    async fn consuming_call_discards_failed_output_and_keeps_original_cursor() {
        for fault in [Fault::Backend, Fault::Corrupt, Fault::Cancelled] {
            let (tmp, dir) = fixture();
            let reader = Reader {
                fault,
                calls: Mutex::new(vec![]),
                max_calls: 1,
            };
            let committed = cursor();
            let error = read_retry_diagnostics(
                &reader,
                dir,
                Some(&committed),
                1000,
                CancellationToken::new(),
            )
            .await
            .err()
            .unwrap();
            match fault {
                Fault::Backend => assert!(
                    matches!(error, RetryStreamError::Store(StoreError::Backend(ref e)) if e.to_string() == "synthetic backend detail")
                ),
                Fault::Corrupt => assert!(matches!(error, RetryStreamError::Corrupt)),
                Fault::Cancelled => assert!(matches!(error, RetryStreamError::Cancelled)),
                _ => unreachable!(),
            }
            assert_eq!(*reader.calls.lock().unwrap(), vec![(Some(cursor()), 1000)]);
            assert_eq!(committed, cursor());
            assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 0);
        }
    }
    #[tokio::test]
    async fn consuming_call_reduces_only_resource_and_returns_only_verified_file() {
        use std::io::{Read, Seek};
        let (tmp, dir) = fixture();
        let reader = Reader {
            fault: Fault::Resource,
            calls: Mutex::new(vec![]),
            max_calls: 4,
        };
        let (page, mut output, limit) = read_retry_diagnostics(
            &reader,
            dir,
            Some(&cursor()),
            1000,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(limit, 125);
        assert_eq!(page.rows, 1);
        assert_eq!(page.bytes, 3);
        assert_eq!(
            *reader.calls.lock().unwrap(),
            [1000, 500, 250, 125].map(|n| (Some(cursor()), n))
        );
        output.rewind().unwrap();
        let mut bytes = vec![];
        output.read_to_end(&mut bytes).unwrap();
        let mut expected = vec![];
        expected.extend_from_slice(&9u64.to_le_bytes());
        expected.extend_from_slice(&2u32.to_le_bytes());
        expected.extend_from_slice(&8i64.to_le_bytes());
        expected.extend_from_slice(&3u64.to_le_bytes());
        expected.extend_from_slice(b"syntheticabc");
        assert_eq!(bytes, expected); // No provisional attempt's bytes survived.
        assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 0);
    }
    #[tokio::test]
    async fn pre_cancelled_call_opens_no_reader_or_published_output() {
        let (tmp, dir) = fixture();
        let reader = Reader {
            fault: Fault::None,
            calls: Mutex::new(vec![]),
            max_calls: 0,
        };
        let token = CancellationToken::new();
        token.cancel();
        assert!(matches!(
            read_retry_diagnostics(&reader, dir, None, 1000, token).await,
            Err(RetryStreamError::Cancelled)
        ));
        assert!(reader.calls.lock().unwrap().is_empty());
        assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 0);
    }
    #[tokio::test]
    async fn dropping_consumer_discards_file_while_blocking_worker_exits() {
        use std::sync::Condvar;
        struct Delayed {
            started: Arc<tokio::sync::Notify>,
            ended: Arc<tokio::sync::Notify>,
            release: Arc<(Mutex<bool>, Condvar)>,
        }
        #[async_trait]
        impl RetryTextRead for Delayed {
            async fn read_retry_text(
                &self,
                _: Option<&RetryCursor>,
                _: usize,
                mut sink: Box<dyn RetryTextSink>,
                token: CancellationToken,
            ) -> Result<RetryTextPage> {
                let token = token.child_token();
                let _guard = token.clone().drop_guard();
                let started = self.started.clone();
                let ended = self.ended.clone();
                let release = self.release.clone();
                tokio::task::spawn_blocking(move || {
                    let admission = RetryStreamAdmission::new(64);
                    sink.begin(
                        RetryTextRow {
                            task: "synthetic",
                            attempt: 1,
                            due_at: 0,
                            bytes: 6,
                        },
                        &admission,
                    )
                    .unwrap();
                    sink.write(b"abc", &admission).unwrap();
                    started.notify_one();
                    let (lock, ready) = &*release;
                    let mut open = lock.lock().unwrap();
                    while !*open {
                        open = ready.wait(open).unwrap();
                    }
                    drop(open);
                    assert!(matches!(
                        check_cancel(&token),
                        Err(RetryStreamError::Cancelled)
                    ));
                    // The anonymous descriptor stays owned until this worker exits.
                    drop(sink);
                    ended.notify_one();
                    Err(RetryStreamError::Cancelled)
                })
                .await
                .unwrap()
            }
        }
        let (tmp, dir) = fixture();
        let reader = Delayed {
            started: Arc::default(),
            ended: Arc::default(),
            release: Arc::new((Mutex::new(false), Condvar::new())),
        };
        let mut pending = Box::pin(read_retry_diagnostics(
            &reader,
            dir,
            None,
            1000,
            CancellationToken::new(),
        ));
        tokio::select! {
            _ = reader.started.notified() => {},
            result = &mut pending => panic!("unexpected early completion: {:?}", result.err()),
        }
        drop(pending);
        assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 0);
        *reader.release.0.lock().unwrap() = true;
        reader.release.1.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(5), reader.ended.notified())
            .await
            .unwrap();
        assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 0);
    }
}
