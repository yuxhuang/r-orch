//! The output of runs whose lease still stands. A registered run keeps its
//! collector in its control. A worker that ended in an error before any finish,
//! with lines that have neither a row nor a gap, leaves its run here, so that
//! expiry and R37 still find them. In memory only: a later daemon holds nothing
//! and writes no gap.
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, atomic::Ordering},
};

use orch_core::store::{StoreError, leases::Lease};

use super::{Controls, Runtime};
use crate::orchestrator::lifecycle_v2::{
    cancel,
    finish::collector::{Collector, joined},
    start::same_lease,
};

/// By run. Only one run of a task can hold its lease, but the stale entry of an
/// earlier one may remain beside it. Shared with a release that outlives its
/// caller.
pub(super) type LeftRuns = Arc<Mutex<BTreeMap<String, (Lease, Collector)>>>;

// Run by the next join on this thread once it has decided to keep a run, and
// before it does.
#[cfg(test)]
thread_local! {
    pub(super) static JOIN_DECIDED: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        Default::default();
}

/// Remove the entry of exactly `lease`.
fn retire(left: &LeftRuns, lease: &Lease) {
    let mut left = left.lock().unwrap_or_else(|e| e.into_inner());
    if left
        .get(&lease.run)
        .is_some_and(|(held, _)| same_lease(held, lease))
    {
        left.remove(&lease.run);
    }
}

/// A successful worker that never claimed has no output or lease to hand
/// over at join. Clear its slot before waking a competing planner.
pub(super) fn retire_start(cancels: &Controls, task: &str) {
    cancels
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(task);
}

impl Runtime {
    /// Take the control of `task`'s joined worker out of the registry, and keep
    /// its run if it `failed` with output of its own. The move is made under
    /// the registry's lock: no reader finds the run in neither place.
    pub(super) fn unregister(&self, task: &str, failed: bool) {
        let mut cancels = self.cancels.lock().unwrap_or_else(|e| e.into_inner());
        let Some(control) = cancels.remove(task) else {
            return;
        };
        // A finish that took the collector also took the duty to say what
        // became of its lines: a row written here could fall inside its gap.
        if !failed || control.finish_submitted.load(Ordering::Acquire) {
            return;
        }
        let Some((lease, collector)) = control.retained() else {
            return;
        };
        // One decision under one lock: a release marks its run before it takes
        // this lock to retire the entry, so a run it ends is refused here or
        // retired there.
        let mut left = self.left.lock().unwrap_or_else(|e| e.into_inner());
        // A released run has no lease left to store its lines under.
        if !collector.unsettled() || collector.released() {
            return;
        }
        #[cfg(test)]
        if let Some(decided) = JOIN_DECIDED.take() {
            decided();
        }
        // An entry of an earlier lease of this task is dead.
        left.retain(|_, (held, _)| held.task != lease.task);
        left.insert(lease.run.clone(), (lease, collector));
    }

    /// The output left behind under exactly `lease`.
    pub(super) fn left_run(&self, lease: &Lease) -> Option<Collector> {
        self.left
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&lease.run)
            .filter(|(held, _)| same_lease(held, lease))
            .map(|(_, collector)| collector.share())
    }

    /// Find output for this exact lease without scanning other executions.
    pub(in crate::orchestrator::lifecycle_v2) fn agent_stop_collector(
        &self,
        lease: &Lease,
    ) -> Option<Collector> {
        let cancels = self.cancels.lock().unwrap_or_else(|e| e.into_inner());
        cancels
            .get(&lease.task)
            .and_then(|control| control.retained())
            .filter(|(held, _)| same_lease(held, lease))
            .map(|(_, collector)| collector)
            .or_else(|| self.left_run(lease))
    }

    /// Registered and left runs, the registered ones first, read under the
    /// registry's lock.
    pub(in crate::orchestrator::lifecycle_v2) fn retained_runs(&self) -> Vec<(Lease, Collector)> {
        let cancels = self.cancels.lock().unwrap_or_else(|e| e.into_inner());
        let left = self.left.lock().unwrap_or_else(|e| e.into_inner());
        cancels
            .values()
            .filter_map(|control| control.retained())
            .chain(
                left.values()
                    .map(|(lease, collector)| (lease.clone(), collector.share())),
            )
            .collect()
    }

    /// The hold that `shutdown` waits for, refused once it has begun. A release
    /// keeps it until its cut has its end.
    pub(in crate::orchestrator::lifecycle_v2) async fn hold_release(
        &self,
    ) -> orch_core::store::Result<impl Send + 'static> {
        let releasing = self.continuations.releases.clone().read_owned().await;
        // Read under that hold: `shutdown` closes before it waits for it.
        if self.closed.load(Ordering::Acquire) {
            return Err(StoreError::Backend(orch_core::Error::other(
                "the coordinator is stopping".to_owned(),
            )));
        }
        Ok(releasing)
    }

    /// Forget a left run whose lease is known to be gone.
    pub(in crate::orchestrator::lifecycle_v2) fn forget_left(&self, lease: &Lease) {
        retire(&self.left, lease);
    }

    /// Retire only the exact lease the pause task confirmed ended. This
    /// shares the lock used by a worker joining across the release.
    pub(in crate::orchestrator::lifecycle_v2) fn pause_retirement(
        &self,
    ) -> impl Fn(&Lease) + Send + 'static + use<> {
        let left = self.left.clone();
        move |lease| retire(&left, lease)
    }

    /// R37 over `retained` as one owned operation: the release, then the entry
    /// of the lease it ended, and only then `hold`. A caller that stops waiting
    /// withdraws none of the three.
    pub(super) async fn release_retained(
        &self,
        hold: impl Send + 'static,
        cancellation: Arc<cancel::Transaction>,
        request: impl Into<cancel::Order>,
        retained: Option<(Lease, Collector)>,
    ) -> orch_core::store::Result<cancel::Outcome> {
        let order = request.into();
        let left = self.left.clone();
        let nominated = retained
            .as_ref()
            .map(|(lease, collector)| (lease.clone(), collector.share()));
        joined(tokio::spawn(async move {
            let hold = hold;
            let outcome = cancellation.apply_retained(order, retained).await;
            // A cancelled task holds no lease. Behind any other answer the cut
            // ends only on a lease confirmed or read as gone.
            if let Some((lease, collector)) = nominated
                && (matches!(outcome, Ok(cancel::Outcome::Cancelled)) || collector.released())
            {
                retire(&left, &lease);
            }
            drop(hold);
            outcome
        }))
        .await
    }
}

#[cfg(test)]
mod start_registration_tests {
    use super::*;
    use crate::joined_controls::{Controls as BookControls, Launch, Origin, Refusal, Row};
    use crate::orchestrator::lifecycle_v2::{
        assembly::recovery_fixture::registration_fixture,
        coordinator::{
            Blocked, Control, Dispatch, Error, Outcome, StartDisposition, tests::HANG_GUARD,
        },
    };
    use orch_core::store::{ConfigEntry, Entity, Filter, Lane, PageRequest, Storage, StorageExt};
    use std::pin::pin;
    use tokio::sync::oneshot;

    async fn set_cap(storage: &dyn Storage, caller: orch_core::store::Caller, value: &'static str) {
        storage
            .transaction(caller, Lane::Entities, move |unit| {
                unit.create(Entity::Config(ConfigEntry {
                    key: crate::run_cap::KEY.into(),
                    value: value.into(),
                }))?;
                Ok(())
            })
            .await
            .expect("configure the worker limit");
    }

    async fn overlap(drop_first: bool, capped: bool) {
        let (_root, owner, caller, request) = registration_fixture().await;
        if capped {
            set_cap(owner.storage.as_ref(), caller.clone(), "1").await;
        }
        let runtime = owner.lifecycle.runtime();
        let book = Arc::new(BookControls::new(std::time::Instant::now));
        book.step(|book, seen| book.activate(seen));
        let launch = |book: &Arc<BookControls>| {
            Arc::new(Launch::open(book.clone(), Origin::Owner, Row::Off).expect("owner start"))
        };
        let old = launch(&book);
        let (begin, old_reply) = oneshot::channel();
        let mut old_reply = Some(old_reply);
        let serial = runtime.serial.lock().await;
        let job = runtime
            .start_controlled(request.clone(), old.clone(), begin)
            .await
            .expect("old worker registers before taking serial");
        let (reached, entered) = oneshot::channel();
        let (resume, held) = oneshot::channel();
        let (retired, retirement) = oneshot::channel();
        let (join, before_join) = oneshot::channel();
        {
            let registrations = runtime.cancels.lock().expect("read old registration");
            let seams = &registrations.get(&request.task).expect("old worker").seams;
            let barrier = if drop_first {
                &seams.before_worker_outcome
            } else {
                &seams.before_release
            };
            *barrier.lock().expect("arm worker barrier") = Some((reached, held));
            if capped {
                *seams
                    .after_start_retired
                    .lock()
                    .expect("pin retired worker") = Some((retired, before_join));
            }
        }
        if drop_first {
            book.step(|book, seen| book.stop_watching(old.request(), seen));
            drop(old_reply.take());
            assert!(!old.sample().effect_possible);
        }
        let mut fresh = request;
        fresh.key = "new-start-fixture-key".into();
        let (begin, _reply) = oneshot::channel();
        let result = runtime
            .start_controlled(fresh.clone(), launch(&book), begin)
            .await;
        assert!(
            matches!(&result, Err(Error::Registered(Some(_)))),
            "a registered worker that cannot yet join must not look like shutdown"
        );
        let Err(Error::Registered(Some(registration))) = result else {
            unreachable!("checked the overlap decision");
        };
        let mut wait = pin!(registration.settled());
        assert!(futures::poll!(wait.as_mut()).is_pending());
        drop(serial);
        entered
            .await
            .expect("worker cannot finish past the barrier");
        assert!(runtime.workers.lock().await.tasks.try_join_next().is_none());

        let run = if drop_first {
            assert!(futures::poll!(wait.as_mut()).is_pending());
            resume.send(()).expect("allow the refused start to retire");
            assert_eq!(wait.await, Some(StartDisposition::Retired));
            assert!(
                !runtime
                    .cancels
                    .lock()
                    .expect("read registrations")
                    .contains_key(&fresh.task)
            );
            let serial = runtime.serial.lock().await;
            if capped {
                retirement.await.expect("retired worker stays in the table");
                assert!(
                    runtime.workers.lock().await.tasks.try_join_next().is_none(),
                    "the retired worker still occupies a JoinSet entry"
                );
            }
            let (begin, started) = oneshot::channel();
            let fresh_job = runtime
                .start_controlled(fresh.clone(), launch(&book), begin)
                .await
                .expect("a new start can register after retirement");
            if capped {
                let other = Dispatch {
                    task: "tsk_other".into(),
                    key: "other-start-fixture-key".into(),
                    ..fresh.clone()
                };
                let (begin, _reply) = oneshot::channel();
                assert!(
                    matches!(
                        runtime.start_controlled(other, launch(&book), begin).await,
                        Err(Error::Full)
                    ),
                    "the replacement fills the one active slot"
                );
                join.send(()).expect("let the retired worker finish");
            }
            let result = job.wait().await.expect("refused worker ends");
            assert!(matches!(
                result.as_ref(),
                Ok(Outcome::Blocked(Blocked::Controls(Refusal::Interrupted)))
            ));
            drop(serial);
            let crate::orchestrator::lifecycle_v2::assembly::Began::Released { run } =
                started.await.expect("new start receipt")
            else {
                panic!("replacement must launch");
            };
            assert!(matches!(
                fresh_job.wait().await.expect("replacement ends").as_ref(),
                Ok(Outcome::Finished(_))
            ));
            assert!(old.sample().runs.is_empty());
            run
        } else {
            assert_eq!(wait.await, Some(StartDisposition::Occupied));
            assert!(
                runtime.workers.lock().await.tasks.try_join_next().is_none(),
                "an occupied answer does not need a child or worker to finish"
            );
            let sample = old.sample();
            assert_eq!(sample.runs.len(), 1);
            resume
                .send(())
                .expect("allow the admitted child to release");
            drop(old_reply);
            assert!(matches!(
                job.wait().await.expect("admitted worker ends").as_ref(),
                Ok(Outcome::Finished(_))
            ));
            sample.runs[0].clone()
        };
        let snapshot = owner.storage.read(caller).await.expect("settled snapshot");
        let runs = snapshot
            .list(
                &Filter::Runs {
                    task: None,
                    agent: None,
                    finished_since: None,
                },
                &PageRequest::default(),
            )
            .await
            .expect("settled runs");
        assert_eq!(runs.items.len(), 1);
        assert!(matches!(&runs.items[0].entity, Entity::Run(row)
            if row.id == run && row.agent_id == fresh.agent && row.status != orch_domain::RunStatus::Running));
        assert!(
            snapshot
                .read_leases()
                .await
                .expect("settled leases")
                .is_empty()
        );
        assert!(
            snapshot
                .read_pending_intents(0, 16)
                .await
                .expect("settled intents")
                .is_empty()
        );
        drop(snapshot);
        owner.shutdown().await.expect("clean fixture shutdown");
    }

    #[tokio::test]
    async fn a_worker_held_before_join_reports_its_exact_registration() {
        tokio::time::timeout(HANG_GUARD, overlap(true, false))
            .await
            .expect("retirement-first proof");
    }

    #[tokio::test]
    async fn the_competing_start_observes_custody_before_child_release() {
        tokio::time::timeout(HANG_GUARD, overlap(false, false))
            .await
            .expect("admission-first proof");
    }

    #[tokio::test]
    async fn a_retired_worker_does_not_use_the_configured_slot() {
        tokio::time::timeout(HANG_GUARD, overlap(true, true))
            .await
            .expect("retired accounting and genuine capacity proof");
    }

    #[tokio::test]
    async fn an_unlimited_start_distinguishes_worker_table_contention_from_capacity() {
        let (_root, owner, caller, request) = registration_fixture().await;
        set_cap(owner.storage.as_ref(), caller, "null").await;
        let runtime = owner.lifecycle.runtime();
        let book = Arc::new(BookControls::new(std::time::Instant::now));
        book.step(|book, seen| book.activate(seen));
        let launch =
            || Arc::new(Launch::open(book.clone(), Origin::Owner, Row::Off).expect("owner start"));
        let serial = runtime.serial.lock().await;
        let old = launch();
        let (begin, _old_reply) = oneshot::channel();
        let job = runtime
            .start_controlled(request.clone(), old.clone(), begin)
            .await
            .expect("register the first worker");
        book.step(|book, seen| book.stop_watching(old.request(), seen));

        let workers = runtime.workers.lock().await;
        let fresh = Dispatch {
            key: "new-start-fixture-key".into(),
            ..request
        };
        let (begin, _reply) = oneshot::channel();
        assert!(matches!(
            tokio::time::timeout(
                HANG_GUARD,
                runtime.start_controlled(fresh.clone(), launch(), begin)
            )
            .await
            .expect("busy answer without waiting for the worker table"),
            Err(Error::WorkerTableBusy)
        ));
        drop(workers);
        let (begin, _reply) = oneshot::channel();
        let Err(Error::Registered(Some(registration))) =
            runtime.start_controlled(fresh, launch(), begin).await
        else {
            panic!("the same registration is visible once the table is available");
        };
        drop(serial);
        assert_eq!(
            registration.settled().await,
            Some(StartDisposition::Retired)
        );
        assert!(job.wait().await.expect("refused worker ends").is_ok());
        owner.shutdown().await.expect("clean fixture shutdown");
    }

    #[tokio::test]
    async fn a_lost_registration_answer_does_not_report_a_retirement() {
        let mut control = Control::new();
        let decision = control.track_start();
        let Error::Registered(Some(registration)) = control.registered_start() else {
            panic!("expected a tracked start");
        };
        drop(decision);
        assert_eq!(registration.settled().await, None);
    }
}
