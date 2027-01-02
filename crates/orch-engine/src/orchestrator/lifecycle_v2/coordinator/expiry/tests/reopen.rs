//! A completion that commits and loses its reply, then a reopen of the same
//! database file: the saved due holds the next pass back and is consumed once.

use super::*;
use std::sync::atomic::AtomicUsize;

/// The timer's own expiry port, counting what it is asked and telling the test
/// what each pass answered.
struct Told {
    timer: Arc<TimerExpiry>,
    asked: Arc<AtomicUsize>,
    answers: mpsc::UnboundedSender<Result<i64, String>>,
}

#[async_trait::async_trait]
impl LeaseExpiry for Told {
    async fn pass(&self) -> Result<i64, JobError> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        let answer = self.timer.pass().await;
        let told = answer.as_ref().copied().map_err(ToString::to_string);
        let _ = self.answers.send(told);
        answer
    }
}

impl Fixture {
    /// End this lifetime and begin the next one over the same database file:
    /// a new restart session, startup recovery and the timer's hold on a newly
    /// opened writer.
    async fn reopen(self, stop: CancellationToken) -> (Self, Arc<TimerExpiry>) {
        let Fixture {
            coordinator,
            writer,
            store,
            data,
            authority,
            spool,
            faults,
            clock,
            storage_clock,
            processes,
            finish,
            binding,
            at,
            _fixture: fixture,
        } = self;
        coordinator.shutdown().await;
        store.close().await.expect("close fixture storage");
        // The data directories admit one holder each.
        drop((
            coordinator,
            writer,
            store,
            data,
            authority,
            spool,
            processes,
        ));

        let (data, store) = open(fixture.root.path(), storage_clock.clone());
        let authority = Arc::new(
            Authority::begin(store.clone(), caller())
                .await
                .expect("begin the next restart session"),
        );
        let ports = diagnostic_fixture::native_runtime_ports(fixture.root.path()).await;
        let spool = ports.spool.clone();
        let processes = Arc::new(Processes::new(None));
        let coordinator = Arc::new(
            runtime(
                &fixture,
                ports,
                authority.clone(),
                processes.clone(),
                clock.clone(),
            )
            .await,
        );
        let opened = authority
            .open_expiry(store.clone())
            .await
            .expect("reopen the expiry writer");
        let timer = Arc::new(coordinator.timer_expiry(opened, stop));
        let writer = timer.writer.clone();
        let next = Self {
            coordinator,
            writer,
            store,
            data,
            authority,
            spool,
            faults,
            clock,
            storage_clock,
            processes,
            finish,
            binding,
            at,
            _fixture: fixture,
        };
        (next, timer)
    }

    /// Run one whole pass and drop it while the writer holds its completion
    /// unit. The unit then commits and nothing receives the answer.
    async fn pass_losing_the_completion_reply(&self, writer: &mut ExpiryWriter) {
        let (row, release_row) = self.storage_clock.arm_at_row(&self.processes);
        let fence = Fence::default();
        let release_completion = {
            let mut pass = std::pin::pin!(self.coordinator.expire_pass(writer, &fence));
            tokio::select! {
                biased;
                _ = &mut pass => panic!("the pass ended before its member row"),
                reached = within("the member row", row) => reached.expect("the row unit"),
            }
            // Queue behind the member, so the pass stops before its completion.
            let mut gate = std::pin::pin!(self.coordinator.serial.clone().lock_owned());
            assert!(futures::poll!(&mut gate).is_pending());
            release_row.send(()).expect("release the row unit");
            let gate = tokio::select! {
                biased;
                _ = &mut pass => panic!("the pass ran past the coordinator lock"),
                gate = within("the coordinator lock", &mut gate) => gate,
            };
            let (completion, release_completion) = self.storage_clock.arm_next();
            drop(gate);
            tokio::select! {
                biased;
                _ = &mut pass => panic!("the pass heard the answer to its completion"),
                reached = within("the completion unit", completion) => {
                    reached.expect("the completion unit");
                }
            }
            release_completion
        };
        release_completion
            .send(())
            .expect("release the completion unit");
        within("the unheard completion", async {
            while self.job().await.map(|job| job.step) != Some(ExpiryStepKind::Complete) {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }
}

#[tokio::test]
async fn a_completion_with_a_lost_reply_is_consumed_once_after_reopen_by_a_pass_at_its_due() {
    let f = Fixture::new(Identity::Matching).await;
    let due = f.at + PERIOD_MS;
    {
        let mut writer = f.writer.lock().await;
        f.pass_losing_the_completion_reply(&mut writer).await;
        assert_eq!(writer.due_at(), None, "the owner never heard of the due");
    }
    let committed = f.job().await.expect("the unheard completion");
    assert_eq!(
        (committed.submission, committed.pass_due, committed.due_at),
        (2, None, Some(due))
    );

    f.clock.set_ms(due - 1);
    let stop = CancellationToken::new();
    let (f, timer) = f.reopen(stop.clone()).await;
    // Expired already, so any pass before the saved due would end it.
    f.add_independent(["r2", "t2", "a2"]).await;
    let waiting = f.view().await.read_lease("t2").await.expect("read t2");
    assert!(waiting.is_some());

    let (answers, mut answered) = mpsc::unbounded_channel();
    let asked = Arc::new(AtomicUsize::new(0));
    let told = Arc::new(Told {
        timer: timer.clone(),
        asked: asked.clone(),
        answers,
    });
    let prune = Arc::new(HeldPrune::default());
    // As the daemon's start loads it: a job with no saved due is due at once.
    let loaded = timer.due_at().unwrap_or(due - 1);

    let stopped = drive(
        &f,
        told,
        &stop,
        prune.clone(),
        Arc::default(),
        [(Job::PruneEvents, due - 1), (Job::LeaseExpiry, loaded)],
        async {
            // The driver has scheduled its due jobs once the prune is in.
            within("the prune", prune.entered.notified()).await;
            assert_eq!(asked.load(Ordering::SeqCst), 0, "asked before the due");
            assert_eq!(f.job().await, Some(committed));
            assert_eq!(
                f.view().await.read_lease("t2").await.expect("read t2"),
                waiting
            );

            f.clock.set_ms(due);
            assert_eq!(
                within("the due pass", answered.recv()).await,
                Some(Ok(due + PERIOD_MS))
            );
        },
    )
    .await;

    within("settlement", timer.settled()).await;
    assert_eq!(asked.load(Ordering::SeqCst), 1, "one pass after the reopen");
    assert_eq!(stopped.due[&Job::LeaseExpiry], due + PERIOD_MS);
    f.assert_ended("r2", "t2").await;
    let job = f.job().await.expect("the due pass");
    assert_eq!(
        (job.submission, job.pass_due, job.due_at, job.at, job.step),
        (
            4,
            Some(due),
            Some(due + PERIOD_MS),
            due,
            ExpiryStepKind::Complete
        )
    );
    f.close().await;
}
