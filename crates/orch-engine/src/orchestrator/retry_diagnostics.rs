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
use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
    sync::{Arc, Mutex},
};
use tokio_util::sync::CancellationToken;

use super::retry_page_recovery::recover_retry_page;

// 1000,500,250,125,62,31,15,7,3,1: the frozen maximum takes ten attempts.
const MAX_ATTEMPTS: usize = 10;

fn backend(error: impl std::fmt::Display) -> RetryStreamError {
    StoreError::Backend(Error::other(format!("retry diagnostic spool: {error}"))).into()
}

struct Output {
    file: File,
    remaining: u64,
    rows: usize,
    bytes: u64,
    failed: bool,
    // Fields drop in declaration order: close the descriptor before capacity.
    _reservation: Arc<tokio::sync::OwnedSemaphorePermit>,
}

/// A verified, rewound frame extent. No writable or raw handle escapes.
pub(super) struct VerifiedDiagnosticFile {
    // Keep the file before the guard: close before releasing final capacity.
    file: File,
    length: u64,
    position: u64,
    _reservation: Arc<tokio::sync::OwnedSemaphorePermit>,
}

impl Read for VerifiedDiagnosticFile {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let bound = usize::try_from(self.length - self.position).unwrap_or(usize::MAX);
        let length = bytes.len().min(bound);
        let read = self.file.read(&mut bytes[..length])?;
        self.position += read as u64;
        Ok(read)
    }
}

impl Seek for VerifiedDiagnosticFile {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        let position = match from {
            SeekFrom::Start(value) => i128::from(value),
            SeekFrom::Current(value) => i128::from(self.position) + i128::from(value),
            SeekFrom::End(value) => i128::from(self.length) + i128::from(value),
        };
        if position < 0 || position > i128::from(self.length) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "outside verified diagnostic extent",
            ));
        }
        let position = position as u64;
        self.file.seek(SeekFrom::Start(position))?;
        self.position = position;
        Ok(position)
    }
}

// The completed blocking result and the unused slots retain the same guard.
struct Files {
    // Close every unused file before releasing this guard.
    files: std::array::IntoIter<Option<File>, MAX_ATTEMPTS>,
    reservation: Arc<tokio::sync::OwnedSemaphorePermit>,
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

/// Read a verified page without retaining diagnostic payload in memory.
///
/// The caller supplies a factory for the requested number of anonymous file
/// handles. Trusted composition acquires private confined scratch and admission
/// before queuing this call; neither ids nor stored paths select its files.
/// The factory returns exactly the requested number of distinct handles in the
/// leading slots, with every remaining slot empty. Each file must be created
/// exclusively, mode 0600, open for read and write, initially empty and at offset
/// zero, and unlinked before the factory returns (before any payload is written).
/// Handles must not alias each other or a previously used output. These are
/// trusted composition postconditions, not properties inferred from a page's
/// counts. At most ten spool descriptors exist per in-flight call; composition also
/// accounts for transient factory verification handles. Composition must
/// retain admission while either a detached worker or a returned file owns any
/// of these descriptors, including after caller cancellation and shutdown.
/// The supplied reservation must cover `bit_length(limit)` spool slots plus
/// every transient factory descriptor (one extra for the production factory),
/// acquired from the shared bound before queue submission. This internal entry
/// point trusts that composition contract.
/// File creation and final rewind run on blocking tasks; synchronous callbacks
/// write directly on the adapter's blocking worker with backpressure. Failed
/// attempts close their owners before reuse. If a worker outlives cancellation,
/// its final close discards the anonymous file without asynchronous cleanup.
///
/// The returned file contains ONLY the successful page, including its framing;
/// it escapes only after final adapter verification and cancellation checks.
/// Framing is a 28-byte little-endian header (u64 task byte length, u32 attempt,
/// i64 deadline, u64 diagnostic byte length), followed by task bytes and the
/// diagnostic. Records are concatenated without padding.
/// `after` is borrowed and never advanced here. The caller must keep the returned
/// effective limit for later pages, and publish or act only on successful output.
/// This is transient scratch, not the durable R129 finish spool.
#[allow(
    dead_code,
    reason = "inactive T12 entry point awaits integrated first-use acceptance"
)]
pub(super) async fn read_retry_diagnostics<R, F>(
    snapshot: &R,
    fresh: F,
    after: Option<&RetryCursor>,
    limit: usize,
    cancellation: CancellationToken,
    reservation: Arc<tokio::sync::OwnedSemaphorePermit>,
) -> Result<(RetryTextPage, VerifiedDiagnosticFile, usize)>
where
    R: RetryTextRead + ?Sized,
    F: FnOnce(usize) -> Result<[Option<File>; MAX_ATTEMPTS]> + Send + 'static,
{
    check_limit(limit)?;
    if let Some(after) = after {
        after.validate()?;
    }
    check_cancel(&cancellation)?;
    let attempts = usize::BITS as usize - limit.leading_zeros() as usize;
    let mut files = tokio::task::spawn_blocking(move || {
        let files = fresh(attempts)?;
        // Reject miswired slot counts before any callback. Trust the factory's
        // exclusive, read/write and anonymous ownership postconditions.
        for (index, file) in files.iter().enumerate() {
            if file.is_some() != (index < attempts) {
                return Err(RetryStreamError::Corrupt);
            }
        }
        Ok(Files {
            files: files.into_iter(),
            reservation,
        })
    })
    .await
    .map_err(backend)??;
    let token = cancellation.clone();
    let (page, output, effective_limit) =
        recover_retry_page(snapshot, after, limit, cancellation.clone(), || {
            let file = files
                .files
                .next()
                .flatten()
                .ok_or(RetryStreamError::Resource)?;
            let output = Arc::new(Mutex::new(Output {
                file,
                remaining: 0,
                rows: 0,
                bytes: 0,
                failed: false,
                _reservation: files.reservation.clone(),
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
    let expected = (page.rows, page.bytes);
    let file = tokio::task::spawn_blocking(move || {
        let mutex = Arc::try_unwrap(output).map_err(|_| RetryStreamError::Resource)?;
        let mut output = mutex.into_inner().unwrap_or_else(|e| e.into_inner());
        if output.failed
            || output.remaining != 0
            || output.rows != expected.0
            || output.bytes != expected.1
        {
            return Err(RetryStreamError::Corrupt);
        }
        let length = output.file.stream_position().map_err(backend)?;
        output.file.rewind().map_err(backend)?;
        Ok(VerifiedDiagnosticFile {
            file: output.file,
            length,
            position: 0,
            _reservation: output._reservation,
        })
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
    use std::sync::{Arc, Mutex};
    use tokio_util::sync::CancellationToken;

    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT_FILE: AtomicU64 = AtomicU64::new(0);

    fn anonymous_files(
        directory: &std::path::Path,
        attempts: usize,
    ) -> Result<[Option<File>; MAX_ATTEMPTS]> {
        let mut files = std::array::from_fn(|_| None);
        for slot in files.iter_mut().take(attempts) {
            let number = NEXT_FILE
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
                .map_err(|_| RetryStreamError::Resource)?;
            let path = directory.join(format!("retry-read-{}-{number}", std::process::id()));
            let mut options = std::fs::OpenOptions::new();
            options.create_new(true).read(true).write(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let file = options.open(&path).map_err(backend)?;
            std::fs::remove_file(path).map_err(backend)?;
            *slot = Some(file);
        }
        Ok(files)
    }

    async fn read_retry_diagnostics<R: RetryTextRead + ?Sized>(
        snapshot: &R,
        directory: Arc<std::path::PathBuf>,
        after: Option<&RetryCursor>,
        limit: usize,
        token: CancellationToken,
    ) -> Result<(RetryTextPage, VerifiedDiagnosticFile, usize)> {
        super::read_retry_diagnostics(
            snapshot,
            move |count| anonymous_files(&directory, count),
            after,
            limit,
            token,
            test_reservation().await,
        )
        .await
    }

    async fn test_reservation() -> Arc<tokio::sync::OwnedSemaphorePermit> {
        Arc::new(
            Arc::new(tokio::sync::Semaphore::new(10))
                .acquire_many_owned(10)
                .await
                .unwrap(),
        )
    }

    #[derive(Clone, Copy)]
    enum Fault {
        None,
        Resource,
        Backend,
        Corrupt,
        Cancelled,
        UntilOne,
        AlwaysResource,
        Short,
        WrongRows,
        WrongBytes,
        Swallowed,
        MidRow,
        Window,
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
                    bytes: match self.fault {
                        Fault::Short | Fault::MidRow => 6,
                        Fault::Window => 65_537,
                        _ => 3,
                    },
                },
                &admission,
            )?;
            match self.fault {
                Fault::Swallowed => {
                    let _ = sink.write(b"abcd", &admission);
                    sink.write(b"abc", &admission)?;
                }
                Fault::Window => sink.write(&vec![b'x'; 65_537], &admission)?,
                Fault::MidRow => {
                    sink.write(b"abc", &admission)?;
                    sink.begin(
                        RetryTextRow {
                            task: "second",
                            attempt: 1,
                            due_at: 9,
                            bytes: 3,
                        },
                        &admission,
                    )?;
                    sink.write(b"abc", &admission)?;
                }
                _ => sink.write(b"abc", &admission)?,
            }
            match self.fault {
                Fault::Resource if limit > 125 => return Err(RetryStreamError::Resource),
                Fault::UntilOne if limit > 1 => return Err(RetryStreamError::Resource),
                Fault::AlwaysResource => return Err(RetryStreamError::Resource),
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
                rows: match self.fault {
                    Fault::WrongRows | Fault::MidRow => 2,
                    _ => 1,
                },
                bytes: match self.fault {
                    Fault::WrongBytes => 4,
                    Fault::Short => 6,
                    Fault::MidRow => 9,
                    Fault::Window => 65_537,
                    _ => 3,
                },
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
    fn fixture() -> (tempfile::TempDir, Arc<std::path::PathBuf>) {
        let tmp = tempfile::tempdir().unwrap();
        let dir = Arc::new(tmp.path().to_owned());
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
        let capacity = Arc::new(tokio::sync::Semaphore::new(10));
        let reservation = Arc::new(capacity.clone().acquire_many_owned(10).await.unwrap());
        let mut pending = Box::pin(super::read_retry_diagnostics(
            &reader,
            move |count| anonymous_files(&dir, count),
            None,
            1000,
            CancellationToken::new(),
            reservation,
        ));
        tokio::select! {
            _ = reader.started.notified() => {},
            result = &mut pending => panic!("unexpected early completion: {:?}", result.err()),
        }
        #[cfg(target_os = "linux")]
        assert_eq!(spool_descriptors(tmp.path()), 10);
        drop(pending);
        assert_eq!(
            capacity.available_permits(),
            0,
            "adapter retained files without capacity"
        );
        #[cfg(target_os = "linux")]
        assert_eq!(spool_descriptors(tmp.path()), 1);
        assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 0);
        *reader.release.0.lock().unwrap() = true;
        reader.release.1.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(5), reader.ended.notified())
            .await
            .unwrap();
        #[cfg(target_os = "linux")]
        assert_eq!(spool_descriptors(tmp.path()), 0);
        assert_eq!(capacity.available_permits(), 10);
        assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 0);
    }
    #[cfg(target_os = "linux")]
    fn spool_descriptors(root: &std::path::Path) -> usize {
        std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
            .filter(|path| {
                path.parent() == Some(root)
                    && path
                        .file_name()
                        .unwrap()
                        .to_string_lossy()
                        .starts_with("retry-read-")
            })
            .count()
    }

    #[tokio::test]
    async fn consuming_call_reaches_one_and_all_resource_is_terminal_without_leaks() {
        for initial in [1usize, 2, 3, 1000] {
            for fault in [Fault::UntilOne, Fault::AlwaysResource] {
                let (tmp, dir) = fixture();
                let depth = usize::BITS as usize - initial.leading_zeros() as usize;
                let reader = Reader {
                    fault,
                    calls: Mutex::new(vec![]),
                    max_calls: depth,
                };
                let result = read_retry_diagnostics(
                    &reader,
                    dir,
                    Some(&cursor()),
                    initial,
                    CancellationToken::new(),
                )
                .await;
                if matches!(fault, Fault::UntilOne) {
                    let (_, file, effective) = result.unwrap();
                    assert_eq!(effective, 1);
                    #[cfg(target_os = "linux")]
                    {
                        use std::os::unix::fs::MetadataExt;
                        assert_eq!(file.file.metadata().unwrap().nlink(), 0);
                        assert_eq!(spool_descriptors(tmp.path()), 1);
                    }
                    drop(file);
                } else {
                    assert!(matches!(result, Err(RetryStreamError::Resource)));
                }
                let mut expected = vec![];
                let mut limit = initial;
                loop {
                    expected.push((Some(cursor()), limit));
                    if limit == 1 {
                        break;
                    }
                    limit /= 2;
                }
                assert_eq!(*reader.calls.lock().unwrap(), expected);
                #[cfg(target_os = "linux")]
                assert_eq!(spool_descriptors(tmp.path()), 0);
                assert!(std::fs::read_dir(tmp.path()).unwrap().next().is_none());
            }
        }
    }

    #[tokio::test]
    async fn consuming_call_refuses_short_mismatched_or_swallowed_callback_output() {
        for fault in [
            Fault::Short,
            Fault::WrongRows,
            Fault::WrongBytes,
            Fault::Swallowed,
            Fault::MidRow,
            Fault::Window,
        ] {
            let (tmp, dir) = fixture();
            let reader = Reader {
                fault,
                calls: Mutex::new(vec![]),
                max_calls: 1,
            };
            let result = read_retry_diagnostics(
                &reader,
                dir,
                Some(&cursor()),
                1000,
                CancellationToken::new(),
            )
            .await;
            assert!(matches!(result, Err(RetryStreamError::Corrupt)));
            assert_eq!(*reader.calls.lock().unwrap(), vec![(Some(cursor()), 1000)]);
            #[cfg(target_os = "linux")]
            assert_eq!(spool_descriptors(tmp.path()), 0);
        }
    }

    #[tokio::test]
    async fn admission_remains_charged_until_returned_output_closes() {
        let (tmp, directory) = fixture();
        let capacity = Arc::new(tokio::sync::Semaphore::new(10));
        let reservation = Arc::new(capacity.clone().acquire_many_owned(10).await.unwrap());
        let reader = Reader {
            fault: Fault::None,
            calls: Mutex::new(vec![]),
            max_calls: 1,
        };
        let (_, output, _) = super::read_retry_diagnostics(
            &reader,
            move |count| anonymous_files(&directory, count),
            None,
            1000,
            CancellationToken::new(),
            reservation,
        )
        .await
        .unwrap();
        assert_eq!(
            capacity.available_permits(),
            0,
            "returned file lost admission"
        );
        #[cfg(target_os = "linux")]
        assert_eq!(spool_descriptors(tmp.path()), 1);
        drop(output);
        assert_eq!(capacity.available_permits(), 10);
        #[cfg(target_os = "linux")]
        assert_eq!(spool_descriptors(tmp.path()), 0);
    }

    #[tokio::test]
    async fn factory_receives_exact_attempt_counts_once() {
        for (limit, expected) in [(1, 1), (2, 2), (3, 2), (4, 3), (1000, 10)] {
            let (_tmp, directory) = fixture();
            let reader = Reader {
                fault: Fault::UntilOne,
                calls: Mutex::new(vec![]),
                max_calls: expected,
            };
            let (_, output, effective) = super::read_retry_diagnostics(
                &reader,
                move |count| {
                    assert_eq!(count, expected);
                    anonymous_files(&directory, count)
                },
                None,
                limit,
                CancellationToken::new(),
                test_reservation().await,
            )
            .await
            .unwrap();
            assert_eq!(effective, 1);
            drop(output);
        }
    }

    #[tokio::test]
    async fn consuming_file_io_failure_is_backend_without_retry() {
        let (tmp, _) = fixture();
        let path = tmp.path().join("read-only");
        std::fs::write(&path, b"").unwrap();
        let reader = Reader {
            fault: Fault::None,
            calls: Mutex::new(vec![]),
            max_calls: 1,
        };
        let error = super::read_retry_diagnostics(
            &reader,
            move |count| {
                let mut files = std::array::from_fn(|_| None);
                for slot in files.iter_mut().take(count) {
                    *slot = Some(File::open(&path).unwrap());
                }
                std::fs::remove_file(path).unwrap();
                Ok(files)
            },
            Some(&cursor()),
            1000,
            CancellationToken::new(),
            test_reservation().await,
        )
        .await
        .err()
        .unwrap();
        assert!(
            matches!(error, RetryStreamError::Store(StoreError::Backend(ref error)) if error.to_string().starts_with("retry diagnostic spool: "))
        );
        assert_eq!(*reader.calls.lock().unwrap(), vec![(Some(cursor()), 1000)]);
    }

    #[test]
    fn factory_cancellation_and_completed_uncollected_result_keep_admission() {
        // One blocking worker makes the barrier prove the factory completed;
        // the consumer future remains unpolled, so its result is uncollected.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            for abandon_outstanding in [false, true] {
                let (tmp, directory) = fixture();
                let capacity = Arc::new(tokio::sync::Semaphore::new(10));
                let reservation = Arc::new(capacity.clone().acquire_many_owned(10).await.unwrap());
                let (entered_tx, entered) = tokio::sync::oneshot::channel();
                let (release, release_rx) = std::sync::mpsc::channel();
                let reader = Reader {
                    fault: Fault::None,
                    calls: Mutex::new(vec![]),
                    max_calls: 0,
                };
                let mut pending = Box::pin(super::read_retry_diagnostics(
                    &reader,
                    move |count| {
                        let files = anonymous_files(&directory, count)?;
                        entered_tx.send(()).unwrap();
                        release_rx.recv().unwrap();
                        Ok(files)
                    },
                    None,
                    1000,
                    CancellationToken::new(),
                    reservation,
                ));
                assert!(futures::poll!(&mut pending).is_pending());
                entered.await.unwrap();
                assert_eq!(capacity.available_permits(), 0);
                #[cfg(target_os = "linux")]
                assert_eq!(spool_descriptors(tmp.path()), 10);
                if abandon_outstanding {
                    drop(pending);
                    assert_eq!(capacity.available_permits(), 0);
                    release.send(()).unwrap();
                    tokio::task::spawn_blocking(|| ()).await.unwrap();
                } else {
                    release.send(()).unwrap();
                    tokio::task::spawn_blocking(|| ()).await.unwrap();
                    assert_eq!(
                        capacity.available_permits(),
                        0,
                        "completed uncollected result lost guard"
                    );
                    #[cfg(target_os = "linux")]
                    assert_eq!(spool_descriptors(tmp.path()), 10);
                    drop(pending);
                }
                assert_eq!(capacity.available_permits(), 10);
                #[cfg(target_os = "linux")]
                assert_eq!(spool_descriptors(tmp.path()), 0);
                assert!(reader.calls.lock().unwrap().is_empty());
            }
        });
    }

    #[tokio::test]
    async fn partial_factory_failure_closes_files_before_returning_capacity() {
        let (tmp, directory) = fixture();
        let capacity = Arc::new(tokio::sync::Semaphore::new(10));
        let reservation = Arc::new(capacity.clone().acquire_many_owned(10).await.unwrap());
        let reader = Reader {
            fault: Fault::None,
            calls: Mutex::new(vec![]),
            max_calls: 0,
        };
        let error = super::read_retry_diagnostics(
            &reader,
            move |_| {
                let _files = anonymous_files(&directory, 3)?;
                Err(backend("synthetic partial creation failure"))
            },
            None,
            1000,
            CancellationToken::new(),
            reservation,
        )
        .await
        .err()
        .unwrap();
        assert!(
            matches!(error,RetryStreamError::Store(StoreError::Backend(ref e)) if e.to_string().contains("synthetic partial creation failure"))
        );
        assert_eq!(capacity.available_permits(), 10);
        #[cfg(target_os = "linux")]
        assert_eq!(spool_descriptors(tmp.path()), 0);
    }

    #[test]
    fn runtime_shutdown_keeps_outstanding_factory_charged_until_files_close() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (tmp, directory) = fixture();
        let capacity = Arc::new(tokio::sync::Semaphore::new(10));
        let (release, release_rx) = std::sync::mpsc::channel();
        let (entered_tx, entered) = tokio::sync::oneshot::channel();
        runtime.block_on(async {
            let reservation = Arc::new(capacity.clone().acquire_many_owned(10).await.unwrap());
            let reader = Reader {
                fault: Fault::None,
                calls: Mutex::new(vec![]),
                max_calls: 0,
            };
            let mut pending = Box::pin(super::read_retry_diagnostics(
                &reader,
                move |count| {
                    let files = anonymous_files(&directory, count)?;
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    Ok(files)
                },
                None,
                1000,
                CancellationToken::new(),
                reservation,
            ));
            assert!(futures::poll!(&mut pending).is_pending());
            entered.await.unwrap();
            drop(pending);
        });
        runtime.shutdown_background();
        assert_eq!(capacity.available_permits(), 0);
        #[cfg(target_os = "linux")]
        assert_eq!(spool_descriptors(tmp.path()), 10);
        release.send(()).unwrap();
        // A second runtime can wait for the last owner; the original runtime is
        // gone and cannot perform cleanup or release capacity on its behalf.
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let permit = tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    capacity.clone().acquire_many_owned(10),
                )
                .await
                .unwrap()
                .unwrap();
                #[cfg(target_os = "linux")]
                assert_eq!(spool_descriptors(tmp.path()), 0);
                drop(permit);
            });
        assert_eq!(capacity.available_permits(), 10);
    }

    #[tokio::test]
    async fn malformed_factory_slots_are_corrupt_before_callbacks() {
        for shape in 0..3 {
            let (tmp, directory) = fixture();
            let capacity = Arc::new(tokio::sync::Semaphore::new(10));
            let reservation = Arc::new(capacity.clone().acquire_many_owned(10).await.unwrap());
            let reader = Reader {
                fault: Fault::None,
                calls: Mutex::new(vec![]),
                max_calls: 0,
            };
            let result = super::read_retry_diagnostics(
                &reader,
                move |count| {
                    assert_eq!(count, 3);
                    let mut files = anonymous_files(
                        &directory,
                        match shape {
                            0 => count - 1,
                            1 => count + 1,
                            _ => count,
                        },
                    )?;
                    if shape == 2 {
                        files[1].take();
                    }
                    Ok(files)
                },
                None,
                4,
                CancellationToken::new(),
                reservation,
            )
            .await;
            assert!(matches!(result, Err(RetryStreamError::Corrupt)));
            assert!(reader.calls.lock().unwrap().is_empty());
            assert_eq!(capacity.available_permits(), 10);
            #[cfg(target_os = "linux")]
            assert_eq!(spool_descriptors(tmp.path()), 0);
        }
    }

    fn direct_sink(file: File, token: CancellationToken) -> Sink {
        Sink {
            output: Arc::new(Mutex::new(Output {
                file,
                remaining: 0,
                rows: 0,
                bytes: 0,
                failed: false,
                _reservation: Arc::new(
                    Arc::new(tokio::sync::Semaphore::new(10))
                        .try_acquire_many_owned(10)
                        .unwrap(),
                ),
            })),
            cancellation: token,
        }
    }

    #[test]
    fn spool_write_error_stays_backend_and_latches_failure() {
        let (tmp, _) = fixture();
        let path = tmp.path().join("synthetic");
        std::fs::write(&path, b"").unwrap();
        // A synthetic read-only descriptor makes write fail on every uid;
        // no chmod assumptions, process limits or special devices are used.
        let mut sink = direct_sink(File::open(path).unwrap(), CancellationToken::new());
        let admission = RetryStreamAdmission::new(64);
        let result = sink.begin(
            RetryTextRow {
                task: "synthetic",
                attempt: 1,
                due_at: 0,
                bytes: 3,
            },
            &admission,
        );
        assert!(matches!(
            result,
            Err(RetryStreamError::Store(StoreError::Backend(_)))
        ));
        assert!(matches!(
            sink.write(b"", &admission),
            Err(RetryStreamError::Corrupt)
        ));
    }

    #[test]
    fn sink_refuses_callbacks_after_cancellation() {
        let (_tmp, dir) = fixture();
        let mut files = anonymous_files(&dir, 1).unwrap();
        let token = CancellationToken::new();
        let mut sink = direct_sink(files[0].take().unwrap(), token.clone());
        let admission = RetryStreamAdmission::new(64);
        sink.begin(
            RetryTextRow {
                task: "synthetic",
                attempt: 1,
                due_at: 0,
                bytes: 3,
            },
            &admission,
        )
        .unwrap();
        let before = sink.output.lock().unwrap().file.metadata().unwrap().len();
        token.cancel();
        assert!(matches!(
            sink.write(b"abc", &admission),
            Err(RetryStreamError::Cancelled)
        ));
        assert_eq!(
            sink.output.lock().unwrap().file.metadata().unwrap().len(),
            before
        );
    }
}
