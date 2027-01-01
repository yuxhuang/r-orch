//! `task.cancel` on the inactive joined runtime. It runs the R37 transaction
//! (`lifecycle_v2::cancel`) under this owner's write custody. After commit the
//! runtime carries out the exact stop intent before it answers success.

use std::{
    cell::RefCell,
    pin::Pin,
    sync::{Arc, Mutex, OnceLock},
};

use orch_core::store::{Caller, Principal, Revision, StoreError, WriteWork};
use orch_domain::{Task, TaskStatus};
use orch_infra::sqlite::WriteOutcome;
use tokio::sync::oneshot;

use super::{Lifecycle, NativeReadError, NativeRuntime, SpawnWork, SqliteStorage, write};
use crate::orchestrator::lifecycle_v2::cancel;

/// Words the cancelled task for the reply and the key.
type Encode = Box<dyn FnOnce(&Task, Revision) -> Result<String, StoreError> + Send>;
/// Watches the committing unit, for the caller's certainty.
type Watch = Box<dyn FnOnce(WriteWork) -> WriteWork + Send>;
/// What became of a unit handed to the writer: its receipt, `None` while none
/// has come back, or why this owner did not admit it.
type Written = Result<Option<WriteOutcome>, NativeReadError>;
type Submitted = Pin<Box<dyn Future<Output = Result<(), StoreError>> + Send>>;

/// One cancellation asked of the joined runtime.
pub struct CancelTask {
    pub task: String,
    /// `None` applies to the stored revision.
    pub expected: Option<Revision>,
    /// Request key; `None` stores and replays nothing.
    pub key: Option<String>,
    /// What `key` is bound to: the caller's hash of its request.
    pub hash: String,
    pub encode: Encode,
    pub watch: Watch,
}

/// The settled answer to a [`CancelTask`].
#[derive(Debug)]
pub enum TaskCancelled {
    /// The cancellation is stored and any identified process has ended.
    Applied(String),
    /// The key had answered already; `None` when its reply was too large.
    Replayed(Option<String>),
    /// The cancellation committed and its identified stop remains unconfirmed.
    StopUnconfirmed,
    KeyConflict,
    NotFound,
    NotCancellable(TaskStatus),
    /// Completion retained a merge warning. The cancel itself did not apply.
    MergeConflict(String),
    /// A run or recovery holds the task. Nothing was changed.
    Busy,
    /// The submitted unit failed. `outcome` is the writer's receipt, `None`
    /// when there is none.
    Failed {
        error: StoreError,
        outcome: Option<WriteOutcome>,
    },
}

tokio::task_local! {
    static COMMIT_NOTICE: RefCell<Option<oneshot::Sender<TaskCancelled>>>;
}

impl TaskCancelled {
    /// Let the served caller publish the durable result before it waits for
    /// process exit. The notice is emitted only when an exit wait follows.
    pub async fn with_commit_notice<T>(
        notice: oneshot::Sender<Self>,
        cancel: impl Future<Output = T>,
    ) -> T {
        COMMIT_NOTICE
            .scope(RefCell::new(Some(notice)), cancel)
            .await
    }
}

impl NativeRuntime {
    /// Cancel one task of the served project for its owner. A lease, expired or
    /// not, ends with its run. A replay is answered before the lifecycle can
    /// refuse. Once the unit is admitted it belongs to the runtime through
    /// settlement, even if the reply is dropped.
    pub async fn cancel_task(
        &self,
        caller: Caller,
        request: CancelTask,
    ) -> Result<TaskCancelled, NativeReadError> {
        let written = Arc::default();
        let settled = write::settle(
            self.begin_cancel_task(caller, request, Arc::clone(&written)),
            "task cancel receipt lost",
        )
        .await;
        match (settled, take(&written)) {
            // The job that ran this cancellation is gone with its answer. Its
            // writer kept the unit, so what it recorded stands in for the
            // answer: a receipt, or its own refusal, or nothing submitted.
            (Err(NativeReadError::Store(error)), Some(recorded)) => match recorded {
                Ok(outcome) => Ok(TaskCancelled::Failed { error, outcome }),
                Err(refused) => Err(refused),
            },
            (settled, _) => settled,
        }
    }

    pub(super) fn begin_cancel_task(
        &self,
        caller: Caller,
        request: CancelTask,
        written: Arc<Mutex<Option<Written>>>,
    ) -> Result<write::Receipt<TaskCancelled>, NativeReadError> {
        if !matches!(caller.principal, Principal::Owner { .. }) {
            return Err(NativeReadError::NotPermitted);
        }
        let notice = COMMIT_NOTICE
            .try_with(|slot| slot.borrow_mut().take())
            .ok()
            .flatten();
        self.admit_request(caller, |inner, caller| {
            inner.transitions.start(cancel(
                inner.lifecycle.clone(),
                inner.storage.clone(),
                inner.writes.clone(),
                inner.work.clone(),
                caller,
                request,
                written,
                notice,
                #[cfg(test)]
                inner
                    .cancel_between_units
                    .lock()
                    .expect("cancel phase")
                    .take(),
            ))
        })
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "separate owned transition inputs and its phase observers"
)]
async fn cancel(
    lifecycle: Arc<Lifecycle>,
    storage: Arc<SqliteStorage>,
    writes: Arc<write::Writes>,
    work: Arc<SpawnWork>,
    caller: Caller,
    request: CancelTask,
    written: Arc<Mutex<Option<Written>>>,
    notice: Option<oneshot::Sender<TaskCancelled>>,
    #[cfg(test)] between_units: Option<super::stop_tests::CancelPhase>,
) -> Result<TaskCancelled, NativeReadError> {
    let CancelTask {
        task,
        expected,
        key,
        hash,
        encode,
        watch,
    } = request;
    let reply = Arc::new(OnceLock::new());
    let worded = Arc::clone(&reply);
    let seen = Arc::new(cancel::Seen::default());
    let looked = Arc::default();
    let mut order = cancel::Order {
        task,
        revision: expected,
        key,
        hash: Some(hash),
        caller: Some(caller),
        result: Box::new(move |task: &Task, revision| {
            let encoded = encode(task, revision)?;
            let _ = worded.set(encoded.clone());
            Ok(encoded)
        }),
        writer: Some(writer(
            storage.clone(),
            writes.clone(),
            None,
            Arc::clone(&looked),
        )),
        seen: Arc::clone(&seen),
    };
    match lifecycle.cancel_answered(&order).await {
        Ok(None) => {}
        Ok(Some(outcome)) => {
            return Ok(answer(&lifecycle, outcome, &seen, &reply, &written, notice).await);
        }
        // The lookup changes nothing, whatever became of its unit.
        Err(error) => {
            return Err(match take(&looked) {
                Some(Err(refused)) => refused,
                _ => NativeReadError::Store(error),
            });
        }
    }
    #[cfg(test)]
    if let Some(phase) = between_units {
        phase.wait().await;
    }
    let recorded = Arc::clone(&written);
    order.writer = Some(writer(storage, writes, Some(watch), recorded));
    match lifecycle.cancel_unleased(order).await {
        Ok(outcome) => Ok(answer(&lifecycle, outcome, &seen, &reply, &written, notice).await),
        Err(error) => {
            let error = match error {
                cancel::Error::Store(error) => error,
                cancel::Error::Admission(error) => {
                    StoreError::Backend(orch_core::Error::other(error.to_string()))
                }
            };
            // An uncertain candidate grants no authority. A replay can begin
            // a stop only after reading a committed request receipt.
            match take(&written) {
                Some(Ok(outcome)) => Ok(TaskCancelled::Failed { error, outcome }),
                Some(Err(refused)) => Err(refused),
                // No unit was submitted, so nothing was changed.
                None if work.is_sealed() => Err(NativeReadError::Stopping),
                None => Err(NativeReadError::Store(error)),
            }
        }
    }
}

fn take(written: &Mutex<Option<Written>>) -> Option<Written> {
    written.lock().unwrap_or_else(|e| e.into_inner()).take()
}

/// The order's writer on this owner: the same custody and receipt every other
/// joined change gets.
fn writer(
    storage: Arc<SqliteStorage>,
    writes: Arc<write::Writes>,
    watch: Option<Watch>,
    written: Arc<Mutex<Option<Written>>>,
) -> cancel::Writer {
    let watch = Mutex::new(watch);
    Arc::new(move |caller: Caller, work: WriteWork| -> Submitted {
        let storage = storage.clone();
        let writes = writes.clone();
        let written = Arc::clone(&written);
        let watch = watch.lock().unwrap_or_else(|e| e.into_inner()).take();
        Box::pin(async move {
            let work = match watch {
                Some(watch) => watch(work),
                None => work,
            };
            // Recorded before the await: a release task cancelled in it must
            // not read as one that submitted nothing.
            *written.lock().unwrap_or_else(|e| e.into_inner()) = Some(Ok(None));
            let receipt = writes.write_job(storage, caller, |mut write| async move {
                write.attempt(work).await
            });
            let (receipt, result) = match write::settle(Ok(receipt), "native write receipt lost")
                .await
            {
                Ok(attempt) => (Ok(Some(attempt.outcome)), attempt.result),
                Err(NativeReadError::Store(error)) => (Ok(None), Err(error)),
                Err(refused) => {
                    let error = StoreError::Backend(orch_core::Error::other(refused.to_string()));
                    (Err(refused), Err(error))
                }
            };
            *written.lock().unwrap_or_else(|e| e.into_inner()) = Some(receipt);
            result
        })
    })
}

async fn answer(
    lifecycle: &Lifecycle,
    outcome: cancel::Outcome,
    seen: &cancel::Seen,
    reply: &OnceLock<String>,
    written: &Mutex<Option<Written>>,
    notice: Option<oneshot::Sender<TaskCancelled>>,
) -> TaskCancelled {
    if matches!(
        outcome,
        cancel::Outcome::Cancelled | cancel::Outcome::Replay
    ) && let Some(stop) = seen.stop.get()
    {
        // A lost runtime job must still report the committed cancellation,
        // including when this call read its receipt instead of writing it.
        *written.lock().unwrap_or_else(|e| e.into_inner()) =
            Some(Ok(Some(WriteOutcome::Committed)));
        if let Some(notice) = notice {
            let phase = match outcome {
                cancel::Outcome::Cancelled => reply.get().cloned().map(TaskCancelled::Applied),
                cancel::Outcome::Replay => Some(TaskCancelled::Replayed(
                    seen.stored.get().cloned().flatten(),
                )),
                _ => None,
            };
            if let Some(phase) = phase {
                let _ = notice.send(phase);
            }
        }
        if !lifecycle.stop_cancelled(stop).await {
            return TaskCancelled::StopUnconfirmed;
        }
    }
    match outcome {
        cancel::Outcome::Cancelled => match reply.get() {
            Some(reply) => TaskCancelled::Applied(reply.clone()),
            None => TaskCancelled::Failed {
                error: StoreError::Unrepresentable,
                outcome: Some(WriteOutcome::Committed),
            },
        },
        cancel::Outcome::Replay => TaskCancelled::Replayed(seen.stored.get().cloned().flatten()),
        cancel::Outcome::KeyConflict => TaskCancelled::KeyConflict,
        cancel::Outcome::MergeConflict(message) => TaskCancelled::MergeConflict(message),
        cancel::Outcome::Missing => TaskCancelled::NotFound,
        cancel::Outcome::NotCancellable => match seen.status.get() {
            Some(status) => TaskCancelled::NotCancellable(*status),
            None => TaskCancelled::Busy,
        },
        cancel::Outcome::ActiveExecution | cancel::Outcome::RecoveryPending => TaskCancelled::Busy,
    }
}

#[cfg(test)]
mod tests {
    use super::super::{
        survivor_cutoff_tests::{open_scripted_with_faults, owner as caller},
        tests as fixture,
    };
    use super::*;
    use async_trait::async_trait;
    use orch_core::{
        process::{
            HeldChild, HeldProcessManager, HeldSpawn, IdentifiedStop, ProcessIdentity,
            ProcessStart, SpawnReservation,
        },
        store::{
            Entity, EntityKind, Lane, Storage, StorageExt,
            leases::{ClaimOutcome, NewLease},
            request_keys::{KEY_TTL_MS, KeyCheck, MAX_RESULT_BYTES, RequestScope},
        },
        test_support::{make_agent, make_run, make_task},
    };
    use orch_domain::{AgentStatus, RunStatus};
    use orch_infra::sqlite::test_support::{CommitControl, CommitFault};
    use std::{os::unix::fs::PermissionsExt, path::Path, time::Duration};
    use tokio::sync::{mpsc, oneshot};

    const TASK: &str = "tsk_cancel_exit";
    const AGENT: &str = "agt_cancel_exit";
    const FIRST: &str = "run_cancel_exit";
    const NEXT: &str = "run_later";
    const PID: u32 = 4_194_305;
    const START: &str = "linux:synthetic-cancel-boot:1";
    const KEY: &str = "cancel-exit-synthetic";
    const WAIT: Duration = Duration::from_secs(10);
    const REPLY_BUDGET: usize = MAX_RESULT_BYTES - "\0stop:1:run_cancel_exit:+".len();

    type Stop = (ProcessIdentity, oneshot::Sender<IdentifiedStop>);

    struct Process(mpsc::UnboundedSender<Stop>);

    #[async_trait]
    impl HeldProcessManager for Process {
        async fn spawn_held(
            &self,
            _: Box<dyn SpawnReservation>,
            _: HeldSpawn<'_>,
        ) -> orch_core::Result<HeldChild> {
            panic!("cancellation must not launch a process")
        }

        fn observe(&self, _: u32) -> orch_core::Result<Option<ProcessStart>> {
            Ok(None)
        }

        async fn stop_identified(
            &self,
            identity: &ProcessIdentity,
            _: Duration,
        ) -> orch_core::Result<IdentifiedStop> {
            let (reply, result) = oneshot::channel();
            self.0
                .send((identity.clone(), reply))
                .expect("observe the stop attempt");
            result
                .await
                .map_err(|_| orch_core::Error::other("stop unconfirmed"))
        }
    }

    async fn open(root: &Path, calls: mpsc::UnboundedSender<Stop>) -> NativeRuntime {
        open_with_faults(root, calls, None).await
    }

    async fn open_with_faults(
        root: &Path,
        calls: mpsc::UnboundedSender<Stop>,
        faults: Option<std::sync::mpsc::Sender<CommitControl>>,
    ) -> NativeRuntime {
        let image = root.join("unused-held-image");
        std::fs::write(&image, b"#!/bin/sh\nexit 127\n")
            .expect("write a never-launched fixture image");
        std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700))
            .expect("set fixture image permissions");
        open_scripted_with_faults(root, &image, Arc::new(Process(calls)), faults).await
    }

    async fn seed(runtime: &NativeRuntime, process: bool) {
        seed_identity(runtime, process.then(|| (PID, START.to_owned()))).await;
    }

    async fn seed_identity(runtime: &NativeRuntime, identity: Option<(u32, String)>) {
        runtime
            .inner
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let mut task = make_task();
                task.id = TASK.into();
                task.status = if identity.is_some() {
                    TaskStatus::InProgress
                } else {
                    TaskStatus::Todo
                };
                unit.create(Entity::Task(Box::new(task)))?;
                if let Some((pid, start)) = identity {
                    let mut agent = make_agent();
                    agent.id = AGENT.into();
                    agent.status = AgentStatus::Running;
                    agent.current_task = Some(TASK.into());
                    unit.create(Entity::Agent(Box::new(agent)))?;
                    insert_run(unit, FIRST, pid, &start)?;
                }
                Ok(())
            })
            .await
            .expect("seed the cancellation fixture");
    }

    fn insert_run(
        unit: &mut dyn orch_core::store::UnitOfWork,
        run_id: &str,
        pid: u32,
        start: &str,
    ) -> Result<(), StoreError> {
        let mut run = make_run();
        run.id = run_id.into();
        run.task_id = TASK.into();
        run.agent_id = AGENT.into();
        run.status = RunStatus::Running;
        run.pid = Some(pid);
        run.process_start = Some(start.into());
        unit.create(Entity::Run(Box::new(run)))?;
        let claim = unit.claim_lease(
            &NewLease {
                task: TASK.into(),
                agent: AGENT.into(),
                run: run_id.into(),
            },
            0,
        )?;
        assert!(matches!(claim, ClaimOutcome::Granted(_)));
        Ok(())
    }

    fn request(reply: String) -> CancelTask {
        CancelTask {
            task: TASK.into(),
            expected: None,
            key: Some(KEY.into()),
            hash: "0".repeat(64),
            encode: Box::new(move |_, _| Ok(reply)),
            watch: Box::new(|work| work),
        }
    }

    fn begin(runtime: &NativeRuntime, reply: String) -> write::Receipt<TaskCancelled> {
        runtime
            .begin_cancel_task(caller(), request(reply), Arc::default())
            .expect("runtime admits cancellation")
    }

    async fn answered(waiting: write::Receipt<TaskCancelled>) -> TaskCancelled {
        tokio::time::timeout(WAIT, waiting)
            .await
            .expect("cancellation answered")
            .expect("owned answer arrived")
            .expect("cancellation answered with its outcome")
    }

    async fn entered(
        calls: &mut mpsc::UnboundedReceiver<Stop>,
        waiting: &mut write::Receipt<TaskCancelled>,
    ) -> oneshot::Sender<IdentifiedStop> {
        tokio::time::timeout(WAIT, async {
            tokio::select! {
                reply = waiting => panic!("cancellation answered before its stop: {reply:?}"),
                call = calls.recv() => {
                    let (identity, answer) = call.expect("entered identified performer");
                    assert_eq!(identity.pid, PID);
                    assert_eq!(identity.start.as_str(), START);
                    answer
                }
            }
        })
        .await
        .expect("performer entered before the bound")
    }

    async fn fixture(
        process: bool,
    ) -> (
        tempfile::TempDir,
        NativeRuntime,
        mpsc::UnboundedReceiver<Stop>,
    ) {
        let root = fixture::fixture_root();
        std::fs::create_dir(root.path().join(".orchestry"))
            .expect("create invented project marker");
        let (send, receive) = mpsc::unbounded_channel();
        let runtime = Box::pin(open(root.path(), send)).await;
        Box::pin(seed(&runtime, process)).await;
        (root, runtime, receive)
    }

    async fn pending(runtime: &NativeRuntime) -> u64 {
        let view = runtime
            .inner
            .storage
            .read(caller())
            .await
            .expect("read committed rows");
        let task = view
            .get(EntityKind::Task, TASK)
            .await
            .expect("read task")
            .expect("task remains");
        assert!(matches!(task.entity, Entity::Task(task) if task.status == TaskStatus::Cancelled));
        assert_eq!(task.revision.get(), 2);
        assert!(view.read_leases().await.expect("read leases").is_empty());
        let rows = view
            .read_pending_intents(0, 10)
            .await
            .expect("read pending stops");
        let [intent] = rows.as_slice() else {
            panic!("one pending intent: {rows:?}")
        };
        assert_eq!(
            intent.payload,
            orch_core::store::intents::IntentPayload::ProcessStop { run: FIRST.into() }
        );
        intent.id
    }

    async fn finished(runtime: &NativeRuntime, id: u64) {
        let view = runtime
            .inner
            .storage
            .read(caller())
            .await
            .expect("read committed rows");
        let intent = view
            .read_intent(id)
            .await
            .expect("read completed intent")
            .expect("intent remains");
        assert!(intent.done_at.is_some());
    }

    #[tokio::test]
    async fn committed_cancel_and_duplicate_wait_for_the_same_exit() {
        let (_root, runtime, mut calls) = Box::pin(fixture(true)).await;
        let reply = "a".repeat(REPLY_BUDGET);
        let mut first = begin(&runtime, reply.clone());
        let exit = entered(&mut calls, &mut first).await;
        let id = pending(&runtime).await;
        let mut duplicate = begin(&runtime, "must not re-encode".into());
        assert!(matches!(
            first.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(matches!(
            duplicate.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        exit.send(IdentifiedStop::Stopped)
            .expect("the performer still awaits exit");
        assert!(matches!(answered(first).await, TaskCancelled::Applied(value) if value == reply));
        assert!(
            matches!(answered(duplicate).await, TaskCancelled::Replayed(Some(value)) if value == reply)
        );
        finished(&runtime, id).await;
        assert!(matches!(
            calls.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn stop_receipt_counts_against_the_reply_cap() {
        for bytes in [
            REPLY_BUDGET - 1,
            REPLY_BUDGET,
            REPLY_BUDGET + 1,
            MAX_RESULT_BYTES,
            MAX_RESULT_BYTES + 1,
        ] {
            let (_root, runtime, mut calls) = Box::pin(fixture(true)).await;
            let reply = "a".repeat(bytes);
            let mut first = begin(&runtime, reply.clone());
            let exit = entered(&mut calls, &mut first).await;
            let id = pending(&runtime).await;
            assert_eq!(id, 1);
            let expected = (bytes <= REPLY_BUDGET).then_some(reply.clone());

            let (notice, committed) = oneshot::channel();
            let duplicate = TaskCancelled::with_commit_notice(notice, async {
                answered(begin(&runtime, "must not re-encode".into())).await
            });
            tokio::pin!(duplicate);
            let phase = tokio::time::timeout(WAIT, async {
                tokio::select! {
                    phase = committed => phase.expect("replay reached the exact stop"),
                    answer = &mut duplicate => panic!("replay answered before exit: {answer:?}"),
                    stop = calls.recv() => panic!("replay started another stop: {}", stop.is_some()),
                }
            })
            .await
            .expect("replay joined before the bound");
            assert!(matches!(phase, TaskCancelled::Replayed(value) if value == expected));
            assert!(matches!(
                first.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            tokio::select! {
                biased;
                answer = &mut duplicate => panic!("replay answered before exit: {answer:?}"),
                stop = calls.recv() => panic!("replay started another stop: {}", stop.is_some()),
                () = tokio::task::yield_now() => {}
            }
            exit.send(IdentifiedStop::Stopped)
                .expect("report exact worker exit");
            assert!(
                matches!(answered(first).await, TaskCancelled::Applied(value) if value == reply)
            );
            assert!(matches!(duplicate.await, TaskCancelled::Replayed(value) if value == expected));
            finished(&runtime, id).await;
            assert!(matches!(
                calls.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
            assert_eq!(expire_receipts(&runtime).await, 1, "reply length {bytes}");
        }
    }

    #[tokio::test]
    async fn near_cap_cancel_keeps_the_independent_request_key_available() {
        for foreign_first in [false, true] {
            let (_root, runtime, mut calls) = Box::pin(fixture(true)).await;
            // The key that the former auxiliary receipt could occupy.
            let foreign = crate::container::held_launch::request_hash(
                format!("task.cancel.reply:{KEY}:{}:1:0", "0".repeat(64)).as_bytes(),
            );
            let now = orch_core::clock::Clock::now_ms(&orch_infra::clock::SystemClock);
            let claim_foreign = || {
                let scope = RequestScope::of(&caller(), &foreign).expect("wire-valid key");
                runtime
                    .inner
                    .storage
                    .transaction(caller(), Lane::Entities, move |unit| {
                        let hash = "1".repeat(64);
                        assert_eq!(
                            unit.check_request_key(&scope, "task.update", &hash, now)?,
                            KeyCheck::New
                        );
                        unit.store_request_key(&scope, "task.update", &hash, "independent", now)
                    })
            };
            if foreign_first {
                claim_foreign()
                    .await
                    .expect("independent request commits first");
            }
            let reply = "a".repeat(MAX_RESULT_BYTES);
            let mut first = begin(&runtime, reply.clone());
            let exit = entered(&mut calls, &mut first).await;
            let id = pending(&runtime).await;
            assert_eq!(id, 1);
            exit.send(IdentifiedStop::Stopped)
                .expect("report worker exit");
            assert!(
                matches!(answered(first).await, TaskCancelled::Applied(value) if value == reply)
            );
            if !foreign_first {
                claim_foreign()
                    .await
                    .expect("independent request commits second");
            }
            let scope = RequestScope::of(&caller(), &foreign).expect("independent scope");
            runtime
                .inner
                .storage
                .transaction(caller(), Lane::Entities, move |unit| {
                    assert_eq!(
                        unit.check_request_key(&scope, "task.update", &"1".repeat(64), now)?,
                        KeyCheck::Replay("independent".into())
                    );
                    Ok(())
                })
                .await
                .expect("independent request keeps its original answer");
            assert!(matches!(
                answered(begin(&runtime, "must replay".into())).await,
                TaskCancelled::Replayed(None)
            ));
            finished(&runtime, id).await;
            assert_eq!(expire_receipts(&runtime).await, 2);
        }
    }

    async fn expire_receipts(runtime: &NativeRuntime) -> usize {
        let now = orch_core::clock::Clock::now_ms(&orch_infra::clock::SystemClock);
        runtime
            .inner
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                unit.delete_expired_request_keys(now + KEY_TTL_MS, 10)
            })
            .await
            .expect("count all request rows in the invented project")
    }

    #[tokio::test]
    async fn committed_unknown_waits_for_replay_to_start_the_stop() {
        uncertain_cancel(CommitFault::CommittedUnknown).await;
    }

    #[tokio::test]
    async fn rolled_back_unknown_waits_for_retry_to_start_the_stop() {
        uncertain_cancel(CommitFault::RolledBackUnknown).await;
    }

    async fn uncertain_cancel(fault: CommitFault) {
        let root = fixture::fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).expect("invented project marker");
        let (send, mut calls) = mpsc::unbounded_channel();
        let (faults, controls) = std::sync::mpsc::channel();
        let runtime = Box::pin(open_with_faults(root.path(), send, Some(faults))).await;
        let control = controls.try_recv().expect("get writer test control");
        Box::pin(seed(&runtime, true)).await;
        let mut request = request("original".into());
        request.encode = Box::new(move |_, _| {
            control.arm(fault).expect("fault the cancellation commit");
            Ok("original".into())
        });
        let first = runtime
            .begin_cancel_task(caller(), request, Arc::default())
            .expect("admit");
        let answer = tokio::select! {
            attempt = calls.recv() => panic!("uncertain cancellation entered the performer: {}", attempt.is_some()),
            reply = answered(first) => reply,
        };
        assert!(matches!(
            answer,
            TaskCancelled::Failed {
                outcome: Some(WriteOutcome::Unknown),
                ..
            }
        ));
        if fault == CommitFault::CommittedUnknown {
            pending(&runtime).await;
        } else {
            let view = runtime
                .inner
                .storage
                .read(caller())
                .await
                .expect("read rolled-back rows");
            assert_eq!(
                view.read_leases().await.expect("read retained lease").len(),
                1
            );
            assert!(
                view.read_pending_intents(0, 10)
                    .await
                    .expect("read stop intents")
                    .is_empty()
            );
        }
        let mut retry = begin(&runtime, "retry".into());
        let exit = entered(&mut calls, &mut retry).await;
        let id = pending(&runtime).await;
        exit.send(IdentifiedStop::Stopped)
            .expect("confirmed stop owns the attempt");
        match fault {
            CommitFault::CommittedUnknown => assert!(matches!(answered(retry).await,
                TaskCancelled::Replayed(Some(reply)) if reply == "original")),
            CommitFault::RolledBackUnknown => assert!(matches!(answered(retry).await,
                TaskCancelled::Applied(reply) if reply == "retry")),
        }
        finished(&runtime, id).await;
    }

    #[tokio::test]
    async fn shutdown_releases_the_cancel_wait_and_leaves_the_stop_pending() {
        let (_root, runtime, mut calls) = Box::pin(fixture(true)).await;
        let mut first = begin(&runtime, "cancelled".into());
        let exit = entered(&mut calls, &mut first).await;
        let id = pending(&runtime).await;
        runtime.seal(tokio::time::Instant::now());
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(2), answered(first)).await,
            Ok(TaskCancelled::StopUnconfirmed)
        ));
        assert!(exit.is_closed());
        assert_eq!(pending(&runtime).await, id);
    }

    #[tokio::test]
    async fn a_committed_cancel_keeps_its_shorter_stop_during_shutdown_grace() {
        use orch_core::process::{
            EnvInheritance, HeldEntry, NoopSpawnAdmission, SpawnAdmission, StdioMode,
        };

        let root = tempfile::tempdir().expect("invented project");
        let path = root.path();
        let runtime = super::super::stop_tests::open_with_worker(path, caller()).await;
        let args = [
            "-c".to_owned(),
            "trap 'printf t >> term' TERM; : > ready; while :; do /bin/sleep 0.05; done".to_owned(),
        ];
        let held = runtime
            .inner
            .held
            .spawn_held(
                NoopSpawnAdmission.reserve().await,
                HeldSpawn {
                    command: "/bin/sh",
                    args: &args,
                    entry: HeldEntry::SharedRoot(path),
                    env: Default::default(),
                    stdin: StdioMode::Ignore,
                    inherit_env: EnvInheritance::Full,
                },
            )
            .await
            .expect("held fake worker");
        let identity = held.identity().clone();
        let guard = runtime
            .inner
            .held
            .retain_child(&identity)
            .expect("original custody");
        seed_identity(
            &runtime,
            Some((identity.pid, identity.start.as_str().to_owned())),
        )
        .await;
        let child = held.release().expect("release fake worker");
        let wait_for = |name| async move {
            tokio::time::timeout(Duration::from_secs(3), async {
                while !path.join(name).exists() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("fake worker signal marker");
        };
        wait_for("ready").await;
        let cancel = begin(&runtime, "cancelled".into());
        wait_for("term").await;
        let at = tokio::time::Instant::now();
        runtime.stop_seal()(at);
        assert!(matches!(
            answered(cancel).await,
            TaskCancelled::StopUnconfirmed
        ));
        let id = pending(&runtime).await;
        assert!(child.exit.try_get().is_none());
        let exit = tokio::time::timeout(Duration::from_secs(8), child.exit.wait())
            .await
            .expect("identified stop reaped before the shutdown cutoff");
        assert_eq!(exit.signal, Some(9));
        assert_eq!(pending(&runtime).await, id);
        guard.disarm();
        let report = runtime
            .stop_admitted(at)
            .wait()
            .await
            .clone()
            .expect("ordered stop");
        assert_eq!(report.failed, 0);
    }

    #[tokio::test]
    async fn a_dropped_cancel_caller_does_not_interrupt_the_stop() {
        let (_root, runtime, mut calls) = Box::pin(fixture(true)).await;
        let mut first = begin(&runtime, "cancelled".into());
        let exit = entered(&mut calls, &mut first).await;
        let id = pending(&runtime).await;
        drop(first);
        exit.send(IdentifiedStop::Stopped)
            .expect("runtime still owns the stop");
        assert!(
            matches!(answered(begin(&runtime, "different".into())).await,
            TaskCancelled::Replayed(Some(reply)) if reply == "cancelled")
        );
        finished(&runtime, id).await;
        assert!(matches!(
            calls.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn timed_out_cancel_is_recorded_and_same_key_retries_the_pending_stop() {
        let (_root, runtime, mut calls) = Box::pin(fixture(true)).await;
        let mut first = begin(&runtime, "cancelled".into());
        let exit = entered(&mut calls, &mut first).await;
        let id = pending(&runtime).await;
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(20), first).await,
            Ok(Ok(Ok(TaskCancelled::StopUnconfirmed)))
        ));
        assert!(exit.is_closed());
        assert_eq!(pending(&runtime).await, id);
        let mut retry = begin(&runtime, "different".into());
        let exit = entered(&mut calls, &mut retry).await;
        exit.send(IdentifiedStop::Stopped)
            .expect("retry owns the same stop");
        assert!(
            matches!(answered(retry).await, TaskCancelled::Replayed(Some(reply)) if reply == "cancelled")
        );
        finished(&runtime, id).await;
    }

    #[tokio::test]
    async fn replay_after_restart_can_only_wait_for_the_original_run() {
        let (root, runtime, mut calls) = Box::pin(fixture(true)).await;
        let oversized = "a".repeat(orch_core::store::request_keys::MAX_RESULT_BYTES + 1);
        let mut first = begin(&runtime, oversized);
        let exit = entered(&mut calls, &mut first).await;
        let id = pending(&runtime).await;
        drop(exit);
        assert!(matches!(
            answered(first).await,
            TaskCancelled::StopUnconfirmed
        ));
        let mut stop = runtime.stop();
        assert_eq!(
            stop.wait()
                .await
                .as_ref()
                .expect("stop the invented runtime")
                .failed,
            0
        );
        drop(stop);

        let (send, mut calls) = mpsc::unbounded_channel();
        let startup = Box::pin(open(root.path(), send));
        tokio::pin!(startup);
        let exit = tokio::time::timeout(WAIT, async {
            tokio::select! {
                _ = &mut startup => panic!("restart skipped the pending stop"),
                stop = calls.recv() => {
                    let (identity, exit) = stop.expect("restart repeats the pending stop");
                    assert_eq!(identity.pid, PID);
                    assert_eq!(identity.start.as_str(), START);
                    exit
                }
            }
        })
        .await
        .expect("restart tries the old stop");
        exit.send(IdentifiedStop::Replaced)
            .expect("restart still awaits that identity");
        let runtime = tokio::time::timeout(WAIT, startup)
            .await
            .expect("restart finished");
        finished(&runtime, id).await;
        runtime
            .inner
            .storage
            .transaction(caller(), Lane::Entities, |unit| {
                let task = unit.get(EntityKind::Task, TASK)?.expect("task remains");
                let Entity::Task(mut row) = task.entity else {
                    panic!("task row")
                };
                row.status = TaskStatus::InProgress;
                unit.update(Entity::Task(row), task.revision)?;
                let agent = unit.get(EntityKind::Agent, AGENT)?.expect("agent remains");
                let Entity::Agent(mut row) = agent.entity else {
                    panic!("agent row")
                };
                row.status = AgentStatus::Running;
                row.current_task = Some(TASK.into());
                unit.update(Entity::Agent(row), agent.revision)?;
                insert_run(unit, NEXT, PID, "linux:synthetic-cancel-boot:2")
            })
            .await
            .expect("record a later run using the same numeric PID");
        let replay = answered(begin(&runtime, "different".into())).await;
        assert!(matches!(replay, TaskCancelled::Replayed(None)));
        assert!(matches!(
            calls.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        let view = runtime
            .inner
            .storage
            .read(caller())
            .await
            .expect("read the later run");
        let leases = view.read_leases().await.expect("read the later lease");
        assert_eq!(leases.len(), 1);
        assert_eq!(leases[0].run, NEXT);
    }

    #[tokio::test]
    async fn cancel_without_a_process_never_enters_the_performer() {
        let (_root, runtime, mut calls) = Box::pin(fixture(false)).await;
        assert!(matches!(
            answered(begin(&runtime, "cancelled".into())).await,
            TaskCancelled::Applied(_)
        ));
        assert!(
            matches!(answered(begin(&runtime, "different".into())).await, TaskCancelled::Replayed(Some(reply)) if reply == "cancelled")
        );
        assert!(matches!(
            calls.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }
}
