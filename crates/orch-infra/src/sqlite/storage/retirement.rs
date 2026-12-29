//! The retirement receipt of one bootstrap read snapshot: the reader's answer
//! that its transaction has ended and its connection is back in the pool.

use super::*;

/// One bootstrap snapshot and the receipt that its reader has retired it.
///
/// The snapshot is an ordinary read snapshot. The receipt is answered only
/// after the reader returned from `ReadPool::read_tracked`, so the read
/// transaction has ended (committed, rolled back or never pinned) and its
/// connection lease is back in the pool. Awaiting [`Self::retire`] drops the
/// snapshot handle and then waits for that answer. An error, and a reader
/// that left without answering, is never a retirement.
pub struct BootstrapSnapshot {
    snapshot: Snapshot,
    retirement: SnapshotRetirement,
}

impl BootstrapSnapshot {
    /// The snapshot to read from.
    pub fn snapshot(&self) -> &dyn ReadSnapshot {
        &self.snapshot
    }

    /// Drop the snapshot handle and wait until its reader has ended the
    /// transaction and released the connection.
    pub async fn retire(self) -> store::Result<()> {
        let Self {
            snapshot,
            retirement,
        } = self;
        drop(snapshot);
        retirement.retire().await
    }
}

/// The one answer that a bootstrap snapshot's reader has retired it.
pub struct SnapshotRetirement {
    retired: oneshot::Receiver<store::Result<()>>,
}

impl SnapshotRetirement {
    pub(crate) fn new(retired: oneshot::Receiver<store::Result<()>>) -> Self {
        Self { retired }
    }

    /// Wait for the reader's answer. `Ok(())` only when `read_tracked`
    /// returned cleanly; a reader error and a missing answer are errors.
    pub async fn retire(self) -> store::Result<()> {
        match self.retired.await {
            Ok(answer) => answer,
            Err(_) => Err(backend("snapshot retirement unanswered")),
        }
    }
}

impl SqliteStorage {
    /// A bootstrap read snapshot in the caller's project and the one receipt
    /// that its reader has retired it. The ordinary [`Storage::read`] is
    /// unchanged; no trait method is added.
    pub async fn read_bootstrap(&self, caller: Caller) -> store::Result<BootstrapSnapshot> {
        let (snapshot, retirement) = self.snapshot_with_retirement(caller).await?;
        Ok(BootstrapSnapshot {
            snapshot,
            retirement: SnapshotRetirement::new(retirement),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sqlite::{ConnectionRole, FatalCause, Synchronous, open_connection};
    use orch_core::store::Principal;
    use std::future::Future;
    use std::task::Poll;

    /// A bound for what must happen at once. No test waits it out when it passes.
    const PATIENCE: Duration = Duration::from_secs(30);

    fn owner() -> Caller {
        Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    /// One invented project's storage with one reader connection, so that a
    /// pinned snapshot visibly holds the next read back.
    fn storage() -> (tempfile::TempDir, Arc<DataDir>, SqliteStorage) {
        opened(false)
    }

    fn opened(unbounded_read_admission: bool) -> (tempfile::TempDir, Arc<DataDir>, SqliteStorage) {
        let (temp, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(
            data.clone(),
            StorageOptions {
                read_connections: 1,
                snapshot_idle: Duration::from_secs(60),
                unbounded_read_admission,
                ..StorageOptions::default()
            },
        )
        .expect("synthetic storage opens");
        (temp, data, storage)
    }

    /// Waits without blocking the runtime, which the paused reader may need.
    async fn reached(at_job: &mpsc::Receiver<()>) {
        let deadline = Instant::now() + PATIENCE;
        while at_job.try_recv().is_err() {
            assert!(
                Instant::now() < deadline,
                "the reader never reached the pause"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// One job of `snapshot` that reports its arrival and waits for `release`.
    fn paused_job(
        snapshot: &Arc<Snapshot>,
    ) -> (
        tokio::task::JoinHandle<store::Result<()>>,
        mpsc::Receiver<()>,
        mpsc::Sender<()>,
    ) {
        let (entered, at_job) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let snapshot = snapshot.clone();
        let job = tokio::spawn(async move {
            snapshot
                .call(move |_| {
                    let _ = entered.send(());
                    let _ = released.recv_timeout(PATIENCE);
                    Ok(())
                })
                .await
        });
        (job, at_job, release)
    }

    /// Polls `future` once and returns what that poll returned.
    async fn poll_once<F: Future>(future: std::pin::Pin<&mut F>) -> Poll<F::Output> {
        let mut future = future;
        std::future::poll_fn(move |cx| Poll::Ready(future.as_mut().poll(cx))).await
    }

    /// Polls `future`, which must stay pending, until `done` holds.
    async fn pending_until<F: Future>(
        mut future: std::pin::Pin<&mut F>,
        mut done: impl FnMut() -> bool,
        what: &str,
    ) {
        let deadline = Instant::now() + PATIENCE;
        while !done() {
            assert!(
                poll_once(future.as_mut()).await.is_pending(),
                "{what}: the call site went on before it was due"
            );
            assert!(
                Instant::now() < deadline,
                "{what}: the call site never got there"
            );
            tokio::task::yield_now().await;
        }
    }

    /// Polls `future` to its answer, which a released reader gives at once.
    async fn answered<F: Future>(mut future: std::pin::Pin<&mut F>) -> F::Output {
        let deadline = Instant::now() + PATIENCE;
        loop {
            if let Poll::Ready(answer) = poll_once(future.as_mut()).await {
                return answer;
            }
            assert!(Instant::now() < deadline, "the call site never answered");
            tokio::task::yield_now().await;
        }
    }

    /// The engine's call site of a bootstrap read: one public read, then the
    /// receipt, then the next read. The value is given out only after the
    /// receipt answered, and the next read is attempted only after it. The
    /// sender is used once the public read has answered.
    async fn call_site(
        storage: &SqliteStorage,
        bootstrap: BootstrapSnapshot,
        after_read: mpsc::Sender<()>,
    ) -> store::Result<Option<Record>> {
        let value = bootstrap.snapshot().get(EntityKind::Team, "absent").await?;
        let _ = after_read.send(());
        bootstrap.retire().await?;
        storage.read(owner()).await?;
        Ok(value)
    }

    /// The reader is paused at the end of the bootstrap snapshot's
    /// transaction: the receipt is still pending and the call site has
    /// attempted no next read. What every pause shows, before the commit and
    /// before the lease is returned alike.
    async fn held_at_the_pause<F: Future<Output = store::Result<Option<Record>>>>(
        mut site: std::pin::Pin<&mut F>,
        storage: &SqliteStorage,
        attempts: usize,
        pause: &str,
    ) {
        assert!(
            poll_once(site.as_mut()).await.is_pending(),
            "{pause}: the receipt answered while the reader had not released the transaction"
        );
        assert_eq!(
            storage.read_attempts(),
            attempts,
            "{pause}: a next read was attempted before the retirement"
        );
    }

    /// The reader is paused after its last job and before the commit, and
    /// once more after the commit and before its lease is returned. At both
    /// pauses the receipt is pending and the call site has attempted no next
    /// read; after the release the next read is attempted exactly once. The
    /// next read is counted where its request is made, not where the pool
    /// would queue it, so a reader that answered before the commit or before
    /// the lease returned lets the call site past the receipt while a pause is
    /// held, and this fails whichever connection is free.
    #[tokio::test]
    async fn a_paused_retirement_holds_the_next_read_until_the_reader_ends() {
        let (_temp, _data, storage) = storage();
        let bootstrap = storage
            .read_bootstrap(owner())
            .await
            .expect("bootstrap snapshot");
        assert!(
            bootstrap
                .snapshot()
                .get(EntityKind::Team, "absent")
                .await
                .expect("the snapshot reads")
                .is_none()
        );
        let attempts = storage.read_attempts();
        let (at_pause, release) = storage.pause_next_transaction_end();
        let (read, at_read) = mpsc::channel();
        let mut site = std::pin::pin!(call_site(&storage, bootstrap, read));
        pending_until(
            site.as_mut(),
            || at_read.try_recv().is_ok(),
            "the public read",
        )
        .await;

        // The reader is past its last job: the transaction is still pinned.
        reached(&at_pause).await;
        held_at_the_pause(site.as_mut(), &storage, attempts, "before the commit").await;
        release.send(()).expect("resume the reader to its commit");
        // The transaction is committed; the lease is not returned yet.
        reached(&at_pause).await;
        held_at_the_pause(
            site.as_mut(),
            &storage,
            attempts,
            "before the lease is returned",
        )
        .await;
        release
            .send(())
            .expect("resume the reader to return its lease");

        assert_eq!(
            answered(site.as_mut()).await.expect("the reader retired"),
            None
        );
        assert_eq!(
            storage.read_attempts(),
            attempts + 1,
            "the next read was attempted exactly once, after the release"
        );
        storage.close().await.expect("close");
    }

    /// The public read answered with a value. A fatal observation latched
    /// after it, before the end of the transaction, makes the receipt an
    /// error: the call site gives no value out and attempts no next read.
    #[tokio::test]
    async fn a_successful_read_then_a_late_retirement_failure_withholds_the_value() {
        let (_temp, _data, storage) = storage();
        let bootstrap = storage
            .read_bootstrap(owner())
            .await
            .expect("bootstrap snapshot");
        let attempts = storage.read_attempts();
        let (at_pause, release) = storage.pause_next_transaction_end();
        let (read, at_read) = mpsc::channel();
        let mut site = std::pin::pin!(call_site(&storage, bootstrap, read));
        pending_until(
            site.as_mut(),
            || at_read.try_recv().is_ok(),
            "the public read",
        )
        .await;
        reached(&at_pause).await;
        // The reader is past its last job and before the commit: the value
        // was read, and the transaction is still open.
        storage
            .failure_state()
            .latch(FailureSource::Checkpoint, FatalCause::SqliteCorrupt);
        release.send(()).expect("resume the reader to its commit");
        reached(&at_pause).await;
        held_at_the_pause(
            site.as_mut(),
            &storage,
            attempts,
            "before the lease is returned",
        )
        .await;
        release
            .send(())
            .expect("resume the reader to return its lease");

        let withheld = answered(site.as_mut()).await;
        let error = withheld.expect_err("a failed retirement withholds the value");
        assert!(error.to_string().contains("storage_unavailable"), "{error}");
        assert_eq!(
            storage.read_attempts(),
            attempts,
            "no next read was attempted after the failed retirement"
        );
        storage.close().await.expect("close");
    }

    /// The receipt is polled to pending while the reader holds the lease,
    /// then the waiting future is cancelled. The reader still ends the
    /// transaction and returns its lease: the next read on the one connection
    /// opens.
    #[tokio::test]
    async fn a_cancelled_retirement_wait_still_returns_the_lease() {
        let (_temp, _data, storage) = storage();
        let bootstrap = storage
            .read_bootstrap(owner())
            .await
            .expect("bootstrap snapshot");
        assert!(
            bootstrap
                .snapshot()
                .get(EntityKind::Team, "absent")
                .await
                .expect("the snapshot reads")
                .is_none()
        );
        let (at_pause, release) = storage.pause_next_transaction_end();
        {
            let mut retiring = std::pin::pin!(bootstrap.retire());
            assert!(
                poll_once(retiring.as_mut()).await.is_pending(),
                "the receipt answered before the reader released the transaction"
            );
            reached(&at_pause).await;
        }
        // The wait is cancelled with the lease still held by the reader.
        release.send(()).expect("resume the reader to its commit");
        release
            .send(())
            .expect("resume the reader to return its lease");
        let next = tokio::time::timeout(PATIENCE, storage.read(owner()))
            .await
            .expect("the connection is released")
            .expect("the next read opens");
        assert!(
            next.get(EntityKind::Team, "absent")
                .await
                .expect("the next snapshot reads")
                .is_none()
        );
        drop(next);
        storage.close().await.expect("close");
    }

    #[tokio::test]
    async fn a_late_reader_error_answers_the_receipt_and_prevents_the_next_read() {
        let (_temp, _data, storage) = storage();
        let BootstrapSnapshot {
            snapshot,
            retirement,
        } = storage
            .read_bootstrap(owner())
            .await
            .expect("bootstrap snapshot");
        let snapshot = Arc::new(snapshot);
        // The reader is paused inside its job: the value is being computed and
        // the transaction is pinned.
        let (job, at_job, release) = paused_job(&snapshot);
        reached(&at_job).await;
        // A fatal observation made after the job ran and before `read_tracked`
        // returned: the end of the transaction is refused.
        storage
            .failure_state()
            .latch(FailureSource::Checkpoint, FatalCause::SqliteCorrupt);
        release.send(()).expect("resume the reader");
        let answered = job.await.expect("job task");
        assert!(
            matches!(&answered, Err(error) if error.to_string().contains("storage_unavailable")),
            "the late error refuses the job's value: {answered:?}"
        );
        drop(snapshot);
        let retired = tokio::time::timeout(PATIENCE, retirement.retire())
            .await
            .expect("the receipt answers");
        // The caller proceeds to its next read only on `Ok(())`. The error
        // stops it here; a fresh snapshot would still be served, so the
        // refusal is the receipt's answer alone.
        let next_read_issued = retired.is_ok();
        assert!(!next_read_issued, "a late error prevents the next read");
        let error = retired.expect_err("a late reader error is not a retirement");
        assert!(error.to_string().contains("storage_unavailable"), "{error}");
        storage.close().await.expect("close");
    }

    #[tokio::test]
    async fn a_dropped_retirement_future_still_retires() {
        let (_temp, _data, storage) = storage();
        let bootstrap = storage
            .read_bootstrap(owner())
            .await
            .expect("bootstrap snapshot");
        assert!(
            bootstrap
                .snapshot()
                .get(EntityKind::Team, "absent")
                .await
                .expect("the snapshot reads")
                .is_none()
        );
        // The caller drops the future that would have awaited the receipt.
        let retiring = bootstrap.retire();
        drop(retiring);
        // The reader still ends the transaction and releases the connection:
        // the next read on the one connection opens.
        let next = tokio::time::timeout(PATIENCE, storage.read(owner()))
            .await
            .expect("the connection is released")
            .expect("the next read opens");
        assert!(
            next.get(EntityKind::Team, "absent")
                .await
                .expect("the next snapshot reads")
                .is_none()
        );
        drop(next);
        storage.close().await.expect("close");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stop_answers_a_live_bootstrap_snapshot_within_its_bound() {
        let (_temp, _data, storage) = storage();
        let bootstrap = storage
            .read_bootstrap(owner())
            .await
            .expect("bootstrap snapshot");
        assert!(
            bootstrap
                .snapshot()
                .get(EntityKind::Team, "absent")
                .await
                .expect("the snapshot reads")
                .is_none()
        );
        // Stop ends the live snapshot and is bounded: it does not wait for
        // the receipt to be awaited, nor close the pool to make the reader go.
        tokio::time::timeout(Duration::from_secs(10), storage.close())
            .await
            .expect("stop is bounded")
            .expect("stop completes");
        tokio::time::timeout(PATIENCE, bootstrap.retire())
            .await
            .expect("the receipt answers")
            .expect("the stopped reader answers the receipt");
    }

    #[tokio::test]
    async fn a_missing_retirement_answer_is_an_error() {
        let (sender, receiver) = oneshot::channel::<store::Result<()>>();
        drop(sender);
        let error = SnapshotRetirement::new(receiver)
            .retire()
            .await
            .expect_err("a missing answer is not a retirement");
        assert!(
            error.to_string().contains("snapshot retirement unanswered"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn a_cancelled_opener_answers_the_receipt_with_an_error() {
        let (_temp, _data, storage) = storage();
        // The opener gave up before the reader took the request: the worker
        // answers the receipt with an error and never enters the pool.
        let (_commands, commands) = mpsc::sync_channel(1);
        let (ready, answer) = oneshot::channel::<Result<()>>();
        drop(answer);
        let (retired, retirement) = oneshot::channel::<store::Result<()>>();
        let request = OpenRead {
            expired: Arc::new(AtomicBool::new(false)),
            caller: owner(),
            deadline: Instant::now() + Duration::from_secs(2),
            commands,
            ready,
            retired,
        };
        storage
            .owner
            .reads
            .try_send(request)
            .expect("the reader admits the request");
        let error = tokio::time::timeout(PATIENCE, retirement)
            .await
            .expect("the worker answers the receipt")
            .expect("the worker answered")
            .expect_err("a cancelled opener is not a retirement");
        assert!(
            error.to_string().contains("SQLite reader closed"),
            "{error}"
        );
        storage.close().await.expect("close");
    }

    /// The refusal paths before the pool answer the receipt with an error too.
    #[tokio::test]
    async fn an_expired_admission_answers_the_receipt_with_an_error() {
        let (_temp, _data, storage) = storage();
        let (_commands, commands) = mpsc::sync_channel(1);
        let (ready, answer) = oneshot::channel::<Result<()>>();
        let (retired, retirement) = oneshot::channel::<store::Result<()>>();
        let request = OpenRead {
            expired: Arc::new(AtomicBool::new(false)),
            caller: owner(),
            deadline: Instant::now(),
            commands,
            ready,
            retired,
        };
        storage
            .owner
            .reads
            .try_send(request)
            .expect("the reader admits the request");
        let refusal = tokio::time::timeout(PATIENCE, answer)
            .await
            .expect("the opener answers")
            .expect("the opener answered");
        assert!(
            matches!(refusal, Err(SqliteError::Overloaded)),
            "{refusal:?}"
        );
        let error = tokio::time::timeout(PATIENCE, retirement)
            .await
            .expect("the worker answers the receipt")
            .expect("the worker answered")
            .expect_err("an expired admission is not a retirement");
        assert!(error.to_string().contains("overloaded"), "{error}");
        storage.close().await.expect("close");
    }

    /// A reader fault (the synthetic `fail_next_read` refusal) happens before
    /// the snapshot exists; nothing is retired and no receipt is handed out.
    #[tokio::test]
    async fn a_refused_open_hands_out_no_receipt() {
        let (_temp, _data, storage) = storage();
        storage.fail_next_read();
        match storage.read_bootstrap(owner()).await {
            Err(error) => assert!(
                error.to_string().contains("synthetic read fault"),
                "{error}"
            ),
            Ok(_) => panic!("the refused open handed out a snapshot"),
        }
        storage.close().await.expect("close");
    }

    /// A write commits after the receipt answers, as it does after the
    /// ordinary snapshot ends.
    #[tokio::test]
    async fn the_retirement_precedes_the_next_write() {
        let (_temp, data, storage) = storage();
        let bootstrap = storage
            .read_bootstrap(owner())
            .await
            .expect("bootstrap snapshot");
        assert!(
            bootstrap
                .snapshot()
                .get(EntityKind::Team, "absent")
                .await
                .expect("the snapshot reads")
                .is_none()
        );
        bootstrap.retire().await.expect("the reader retired");
        // The connection is free and the database is writable.
        let mut connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("a second writer opens");
        let tx = connection.transaction().expect("a transaction begins");
        tx.execute(
            "INSERT INTO projects VALUES ('q','q','synthetic','active',0,1)",
            [],
        )
        .expect("the synthetic row writes");
        tx.commit().expect("the synthetic row commits");
        storage.close().await.expect("close");
    }
}
