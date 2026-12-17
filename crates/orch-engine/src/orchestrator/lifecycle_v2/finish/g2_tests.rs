//! Evidence checks for one logical finish, independent of the owner's answer.

use super::super::tests::seed_named;
use super::{
    Caller, CommitControl, CommitEvidence, CommitFault, Disposition, Entity, EntityKind,
    EvidenceGate, Lane, ObservedEvidence, Owner, ReadSnapshot, SqliteStorage, Storage, WriteWork,
    caller, finish_spool, seed, synthetic_sqlite,
};
use orch_core::store::{Result, leases::Lease};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering::SeqCst},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Identity<'a> {
    key: &'a str,
    body: &'a str,
    run: &'a str,
    epoch: u64,
}

#[derive(Clone, Copy, Debug)]
enum Submission<'a> {
    Executed(Identity<'a>),
    Replayed(Identity<'a>),
    RefusedStaleEpoch(Identity<'a>),
}

impl<'a> Submission<'a> {
    fn identity(self) -> Identity<'a> {
        match self {
            Self::Executed(identity)
            | Self::Replayed(identity)
            | Self::RefusedStaleEpoch(identity) => identity,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Settlement<'a> {
    identity: Identity<'a>,
    outcome: orch_domain::RunStatus,
}

#[derive(Debug, PartialEq, Eq)]
enum Violation {
    SubmissionCount,
    IdentityChanged,
    StaleEpoch,
    DeliveryMissing,
    DeliveryDuplicated,
    OutcomeChanged,
}

fn check_finish(
    submitted: &[Submission<'_>],
    permitted: usize,
    durable: Settlement<'_>,
    delivered: &[Settlement<'_>],
) -> Vec<Violation> {
    let mut violations = Vec::new();
    if submitted.len() != permitted {
        violations.push(Violation::SubmissionCount);
    }
    if submitted
        .iter()
        .any(|submit| submit.identity() != durable.identity)
    {
        violations.push(Violation::IdentityChanged);
    }
    if submitted
        .iter()
        .any(|submit| matches!(submit, Submission::RefusedStaleEpoch(_)))
    {
        violations.push(Violation::StaleEpoch);
    }
    match delivered {
        [] => violations.push(Violation::DeliveryMissing),
        [answer] if *answer != durable => violations.push(Violation::OutcomeChanged),
        [_] => {}
        _ => violations.push(Violation::DeliveryDuplicated),
    }
    violations
}

const CLEAN: Settlement<'static> = Settlement {
    identity: Identity {
        key: "finish-key",
        body: "finish-body",
        run: "run",
        epoch: 7,
    },
    outcome: orch_domain::RunStatus::Succeeded,
};

#[test]
fn harness_control_flags_a_duplicate_submission() {
    let original = Submission::Executed(CLEAN.identity);
    assert_eq!(check_finish(&[original], 1, CLEAN, &[CLEAN]), []);
    let replay = Submission::Replayed(CLEAN.identity);
    let same_identity = check_finish(&[original, replay], 1, CLEAN, &[CLEAN]);
    assert_eq!(same_identity, [Violation::SubmissionCount]);
    let wrong = Identity {
        key: "new-key",
        ..CLEAN.identity
    };
    let refused = Submission::RefusedStaleEpoch(wrong);
    let different_identity = check_finish(&[original, refused], 1, CLEAN, &[CLEAN]);
    assert_eq!(
        different_identity,
        [
            Violation::SubmissionCount,
            Violation::IdentityChanged,
            Violation::StaleEpoch,
        ]
    );
    eprintln!("H1 at B7: same-body replay {same_identity:?}; fresh key {different_identity:?}");
}

#[test]
fn harness_control_flags_a_dropped_callback() {
    let submitted = [Submission::Executed(CLEAN.identity)];
    assert_eq!(check_finish(&submitted, 1, CLEAN, &[CLEAN]), []);
    let dropped = check_finish(&submitted, 1, CLEAN, &[]);
    assert_eq!(dropped, [Violation::DeliveryMissing]);
    eprintln!("H2 at quiesce: durable settlement present, delivery absent {dropped:?}");
}

struct HoldFinishReadback {
    sql: SqliteStorage,
    fault: CommitControl,
    first_fault: Arc<Mutex<Option<CommitFault>>>,
    lease: Lease,
    gate: Arc<EvidenceGate>,
    submissions: AtomicUsize,
    executions: Arc<AtomicUsize>,
    answers: Arc<Mutex<Vec<bool>>>,
}

#[async_trait::async_trait]
impl Storage for HoldFinishReadback {
    async fn read(&self, c: Caller) -> Result<Box<dyn ReadSnapshot>> {
        self.sql.read(c).await
    }

    async fn write(&self, c: Caller, lane: Lane, work: WriteWork) -> Result<()> {
        self.sql.write(c, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        c: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        assert_eq!(c, caller());
        assert_eq!(lane, Lane::Entities);
        self.submissions.fetch_add(1, SeqCst);
        let fault = self.fault.clone();
        let first_fault = self.first_fault.clone();
        let lease = self.lease.clone();
        let executions = self.executions.clone();
        self.sql
            .write_daemon_owned(
                c,
                lane,
                Box::new(move |unit| {
                    executions.fetch_add(1, SeqCst);
                    let same_lease = unit.get_lease(&lease.task)?.as_ref() == Some(&lease);
                    work(unit)?;
                    let terminal = matches!(
                        unit.get(EntityKind::Run, &lease.run)?,
                        Some(row) if matches!(row.entity, Entity::Run(ref run)
                            if run.status == orch_domain::RunStatus::Failed)
                    );
                    if same_lease
                        && terminal
                        && unit.get_lease(&lease.task)?.is_none()
                        && let Some(first) = first_fault.lock().unwrap().take()
                    {
                        fault.arm(first).unwrap();
                    }
                    Ok(())
                }),
                Arc::new(ObservedEvidence {
                    inner: evidence,
                    answers: self.answers.clone(),
                    gate: Some(self.gate.clone()),
                }),
            )
            .await
    }
}

#[tokio::test]
async fn committed_unknown_finish_holds_spool_and_owner_result_until_readback() {
    assert_finish_unknown(CommitFault::CommittedUnknown).await;
}

#[tokio::test]
async fn rolled_back_unknown_finish_retries_once_after_absent_readback() {
    assert_finish_unknown(CommitFault::RolledBackUnknown).await;
}

async fn assert_finish_unknown(first_fault: CommitFault) {
    let committed = first_fault == CommitFault::CommittedUnknown;
    let (_root, data, sql, fault) = synthetic_sqlite();
    let mut record = seed(&sql).await;
    record.outcome.error = Some("synthetic finish failure".into());
    let view = sql.read(caller()).await.unwrap();
    let before = view
        .get(EntityKind::Run, &record.run)
        .await
        .unwrap()
        .unwrap();
    let lease = view.read_lease(&record.task).await.unwrap().unwrap();
    drop(view);
    assert_eq!((&lease.run, lease.epoch), (&record.run, record.epoch));

    let gate = Arc::new(EvidenceGate {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    let store = Arc::new(HoldFinishReadback {
        sql: sql.clone(),
        fault,
        first_fault: Arc::new(Mutex::new(Some(first_fault))),
        lease: lease.clone(),
        gate: gate.clone(),
        submissions: AtomicUsize::new(0),
        executions: Arc::new(AtomicUsize::new(0)),
        answers: Arc::new(Mutex::new(Vec::new())),
    });
    let spool = finish_spool::open(data).await.unwrap();
    let owner = Owner::new(
        store.clone(),
        spool.clone(),
        caller(),
        record.lineage.clone(),
    );
    let result = tokio::spawn({
        let owner = owner.clone();
        let record = record.clone();
        async move { owner.submit(record).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(10), gate.entered.notified())
        .await
        .expect("B6: expected readback for the exact terminal transition");

    let view = sql.read(caller()).await.unwrap();
    let durable = view
        .get(EntityKind::Run, &record.run)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        durable.revision.get(),
        before.revision.get() + u64::from(committed)
    );
    let expected_status = if committed {
        record.outcome.status
    } else {
        orch_domain::RunStatus::Running
    };
    assert!(matches!(&durable.entity, Entity::Run(run) if run.status == expected_status));
    assert_eq!(
        view.read_lease(&record.task).await.unwrap(),
        (!committed).then_some(lease)
    );
    assert!(!result.is_finished());
    assert_eq!(owner.report().await.active, 1);
    assert_eq!(store.submissions.load(SeqCst), 1);
    assert_eq!(store.executions.load(SeqCst), 1);
    assert!(spool.select_exact(record.clone()).await.unwrap().is_some());
    assert!(store.answers.lock().unwrap().is_empty());
    eprintln!(
        "B6 held: run={} epoch={}, committed={committed}, submissions=1 executions=1, spool held, no owner return",
        record.run, record.epoch
    );
    drop(view);

    gate.release.notify_one();
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), result)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(outcome, Ok(Disposition::Committed));
    assert_eq!(*store.answers.lock().unwrap(), [committed]);
    let expected_calls = 1 + usize::from(!committed);
    assert_eq!(store.submissions.load(SeqCst), expected_calls);
    assert_eq!(store.executions.load(SeqCst), expected_calls);
    assert_eq!(owner.report().await.removed, 1);
    assert!(spool.select_exact(record.clone()).await.unwrap().is_none());
    let view = sql.read(caller()).await.unwrap();
    let settled = view
        .get(EntityKind::Run, &record.run)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(settled.revision, before.revision.next().unwrap());
    assert!(matches!(settled.entity, Entity::Run(run) if run.status == record.outcome.status));
    if committed {
        assert_eq!(settled.revision, durable.revision);
    }
    assert!(view.read_lease(&record.task).await.unwrap().is_none());
    assert_eq!(view.read_totals().await.unwrap().runs, 1);
    eprintln!(
        "B6 confirmed: readback={committed}, submissions={expected_calls} executions={expected_calls}, one committed owner return, one durable terminal transition, one spool acknowledgement"
    );
    drop(view);
    owner.shutdown().await.unwrap();
    sql.close().await.unwrap();
}

#[derive(Default)]
struct DeferredWriter {
    durable: Option<Settlement<'static>>,
    executions: usize,
}

impl DeferredWriter {
    fn read(&self) -> Option<Settlement<'static>> {
        self.durable
    }

    fn submit(&mut self, offer: Settlement<'static>) -> Submission<'static> {
        match self.durable {
            Some(row) if row.identity == offer.identity => Submission::Replayed(offer.identity),
            Some(_) => Submission::RefusedStaleEpoch(offer.identity),
            None => {
                self.executions += 1;
                self.durable = Some(offer);
                Submission::Executed(offer.identity)
            }
        }
    }
}

#[test]
fn aa2_mock_late_original_commit_replays_the_queued_same_body_once() {
    // The mock exposes DEFERRED. The real daemon-owned SQLite writer retains
    // its operation through readback and cannot return this queued state.
    let mut writer = DeferredWriter::default();
    let original = CLEAN;
    let stale_readback = writer.read();
    assert_eq!(stale_readback, None);
    let retry = original;
    assert_eq!(
        writer.executions, 0,
        "AA2 original still held before execution"
    );
    let first = writer.submit(original);
    assert!(matches!(first, Submission::Executed(identity) if identity == original.identity));
    assert_eq!(stale_readback, None);
    let second = writer.submit(retry);
    assert!(
        matches!(second, Submission::Replayed(identity) if identity == original.identity),
        "AA2 matching retry must replay"
    );
    let durable = writer.read().unwrap();
    assert_eq!(check_finish(&[first, second], 2, durable, &[durable]), []);
    assert_eq!(writer.executions, 1);

    let wrong_epoch = Settlement {
        identity: Identity {
            epoch: original.identity.epoch + 1,
            ..original.identity
        },
        ..original
    };
    let refusal = writer.submit(wrong_epoch);
    assert!(
        matches!(refusal, Submission::RefusedStaleEpoch(identity) if identity == wrong_epoch.identity)
    );
    assert_eq!(writer.read(), Some(original));
    assert_eq!(writer.executions, 1);
    eprintln!(
        "AA2 mock: absent before J1, J1 executed, queued same-identity J2 replayed, stale epoch refused"
    );
}

/// Counts physical callbacks on the shared port, independently of the caller's
/// typed result and the finish owner's delivered events.
struct WitnessWrites {
    inner: Arc<dyn Storage>,
    executions: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl Storage for WitnessWrites {
    async fn read(&self, c: Caller) -> Result<Box<dyn ReadSnapshot>> {
        self.inner.read(c).await
    }

    async fn write(&self, c: Caller, lane: Lane, work: WriteWork) -> Result<()> {
        self.inner.write(c, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        c: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        let executions = self.executions.clone();
        self.inner
            .write_daemon_owned(
                c,
                lane,
                Box::new(move |u| {
                    executions.fetch_add(1, SeqCst);
                    work(u)
                }),
                evidence,
            )
            .await
    }
}

#[derive(Clone, Copy)]
enum WitnessControl {
    ExactResubmit,
    AlteredEpoch,
    MissingDelivery,
}

#[tokio::test]
async fn join_h1a_exact_record_resubmit_is_counted_on_both_stores() {
    assert_join_witness(WitnessControl::ExactResubmit).await;
}

#[tokio::test]
async fn join_h1b_wrong_epoch_executes_and_refuses_on_both_stores() {
    assert_join_witness(WitnessControl::AlteredEpoch).await;
}

#[tokio::test]
async fn join_h2_missing_delivery_is_detected_with_effects_intact_on_both_stores() {
    assert_join_witness(WitnessControl::MissingDelivery).await;
}

#[derive(Debug, PartialEq)]
struct FinishFootprint {
    run: orch_core::store::Record,
    task: orch_core::store::Record,
    agent: orch_core::store::Record,
    lease: Option<Lease>,
    usage: Option<orch_core::RunUsage>,
    result: Option<orch_core::store::finish::RunResult>,
    retry: Option<orch_core::store::retries::Retry>,
    totals: orch_core::store::finish::ProjectTotals,
}

async fn finish_footprint(
    storage: &dyn Storage,
    record: &crate::container::finish_spool::port::FinishRecord,
) -> FinishFootprint {
    let view = storage.read(caller()).await.unwrap();
    FinishFootprint {
        run: view
            .get(EntityKind::Run, &record.run)
            .await
            .unwrap()
            .unwrap(),
        task: view
            .get(EntityKind::Task, &record.task)
            .await
            .unwrap()
            .unwrap(),
        agent: view
            .get(EntityKind::Agent, &record.agent)
            .await
            .unwrap()
            .unwrap(),
        lease: view.read_lease(&record.task).await.unwrap(),
        usage: view.read_run_usage(&record.run).await.unwrap(),
        result: view.read_run_result(&record.run).await.unwrap(),
        retry: view.read_retry(&record.task).await.unwrap(),
        totals: view.read_totals().await.unwrap(),
    }
}

/// Private test commitment. The tuple encoding frames values separately and
/// covers the full immutable offer without relying on the disk spool encoder.
fn witness_digest(record: &crate::container::finish_spool::port::FinishRecord) -> String {
    let outcome = &record.outcome;
    let usage = &record.usage;
    let policy = &record.policy;
    let body = serde_json::to_vec(&(
        (
            &record.project,
            &record.run,
            &record.task,
            &record.agent,
            &record.lineage,
            record.epoch,
        ),
        (
            &outcome.status,
            &outcome.finished_at,
            &outcome.error,
            &outcome.error_kind,
            &outcome.tokens,
        ),
        &record.result,
        (
            usage.tokens_input,
            usage.tokens_output,
            usage.tokens_reasoning,
            usage.tokens_cache_read,
            usage.tokens_cache_write,
            &usage.model,
            &usage.adapter_version,
        ),
        (record.last_event_number, &record.event_gaps),
        (
            &policy.decision,
            policy.attempt,
            policy.max_attempts,
            policy.task_autonomous,
            policy.remote_controlled,
            policy.approval_policy,
            policy.completion_override,
            policy.local_accounting,
            policy.runtime_ms,
            policy.remove_workspace,
            policy.now_ms,
            policy.retry.as_ref().map(|r| {
                (
                    r.next_attempt,
                    r.base_delay_ms,
                    r.max_delay_ms,
                    r.sampled_delay_ms,
                    r.due_at_ms,
                )
            }),
        ),
    ))
    .unwrap();
    crate::container::held_launch::request_hash(&body)
}

async fn bind_witness_start(
    storage: &dyn Storage,
    record: &crate::container::finish_spool::port::FinishRecord,
) -> (String, String) {
    use crate::orchestrator::lifecycle_v2::start::{StartError, replay_start};
    use orch_core::store::{StorageExt, request_keys::RequestScope};

    let key = format!("joined-start-{}", record.run);
    let body = |explicit| {
        let encoded =
            serde_json::to_vec(&("run.start", &record.task, &record.agent, explicit)).unwrap();
        crate::container::held_launch::request_hash(&encoded)
    };
    let hash = body(false);
    let scope = RequestScope::of(&caller(), &key).unwrap();
    storage
        .transaction(caller(), Lane::Entities, {
            let hash = hash.clone();
            let run = record.run.clone();
            let now = record.policy.now_ms;
            move |unit| unit.store_request_key(&scope, "run.start", &hash, &run, now)
        })
        .await
        .unwrap();
    let replay = replay_start(
        storage,
        caller(),
        key.clone(),
        hash.clone(),
        record.policy.now_ms,
    )
    .await
    .unwrap();
    assert_eq!(replay, Some(Some(record.run.clone())));
    assert!(matches!(
        replay_start(
            storage,
            caller(),
            key.clone(),
            body(true),
            record.policy.now_ms
        )
        .await,
        Err(StartError::RequestKeyConflict)
    ));
    (key, hash)
}

/// The same transcript feeds both oracles with the real B7, with only B7
/// withheld, then with it restored. The caller has independently read the
/// completed intent and checked workspace absence before passing this trace.
pub(in crate::orchestrator::lifecycle_v2) fn check_joined_h2(
    trace: &[super::owner::FinishEvent],
    record: &crate::container::finish_spool::port::FinishRecord,
    intent: u64,
    key: &str,
) {
    use super::owner::FinishEvent::*;
    let digest = witness_digest(record);
    let body = serde_json::to_vec(&("run.start", &record.task, &record.agent, false)).unwrap();
    let hash = crate::container::held_launch::request_hash(&body);
    let start = serde_json::to_string(&(key, hash)).unwrap();
    let identity = Identity {
        key: &start,
        body: &digest,
        run: &record.run,
        epoch: record.epoch,
    };
    let durable = Settlement {
        identity,
        outcome: record.outcome.status,
    };
    let offered = [Submission::Executed(identity)];
    for omit in [false, true, false] {
        let projected = trace
            .iter()
            .filter(|event| !omit || !matches!(event, SettlementConsumed(_)))
            .cloned()
            .collect::<Vec<_>>();
        let callbacks = projected
            .iter()
            .filter_map(|event| match event {
                SettlementConsumed(body) => {
                    assert_eq!(body, record);
                    Some(durable)
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        let retirement = projected
            .iter()
            .filter(|event| !matches!(event, SettlementConsumed(_)))
            .collect::<Vec<_>>();
        assert!(matches!(retirement.as_slice(), [
            Published(published), Ack(acknowledged, Ok(())),
            CoordinatorReturn(returned, Ok(Disposition::Committed)), Forgot(run, id),
        ] if [published, acknowledged, returned].iter().all(|body| *body == record)
            && run == &record.run && *id == intent));
        let expected = if omit {
            &[Violation::DeliveryMissing][..]
        } else {
            &[]
        };
        assert_eq!(check_finish(&offered, 1, durable, &callbacks), expected);
        assert_eq!(callbacks.len(), usize::from(!omit));
        assert_eq!(projected.len() + usize::from(omit), trace.len());
    }
}

async fn assert_join_witness(control: WitnessControl) {
    use super::{FinishOutcome, FinishRefusal, RunOnlyWrite, finish_once, owner::FinishEvent};
    use crate::container::diagnostic_fixture::Fixture;

    for kind in ["sqlite", "file"] {
        for inject in [false, true, false] {
            let f = Fixture::new(kind).await;
            let mut record = seed(f.storage.as_ref()).await;
            record.usage.tokens_output = Some(3);
            record.usage.tokens_cache_read = Some(4);
            record.usage.model = Some("synthetic-model".into());
            let (start_key, start_hash) = bind_witness_start(f.storage.as_ref(), &record).await;
            let spool = super::spool(&f).await;
            let writes = Arc::new(WitnessWrites {
                inner: f.storage.clone(),
                executions: Arc::new(AtomicUsize::new(0)),
            });
            let owner = Owner::new(
                writes.clone(),
                spool.clone(),
                caller(),
                record.lineage.clone(),
            );
            let delivered = Arc::new(Mutex::new(Vec::new()));
            *owner.finish_observer.lock().unwrap() = Some(Box::new({
                let delivered = delivered.clone();
                move |event| {
                    if let FinishEvent::SettlementConsumed(record) = event {
                        delivered.lock().unwrap().push(record);
                    }
                }
            }));
            let before = finish_footprint(f.storage.as_ref(), &record).await;
            assert_eq!(
                owner.submit(record.clone()).await,
                Ok(Disposition::Committed)
            );
            let durable = finish_footprint(f.storage.as_ref(), &record).await;
            assert_eq!(durable.run.revision, before.run.revision.next().unwrap());
            assert_eq!(durable.task.revision, before.task.revision.next().unwrap());
            assert!(durable.agent.revision.get() > before.agent.revision.get());
            assert!(matches!(&durable.agent.entity, Entity::Agent(agent)
                if agent.status == orch_domain::AgentStatus::Idle && agent.current_task.is_none()));
            assert!(durable.lease.is_none());
            assert_eq!(durable.usage.as_ref(), Some(&record.usage));
            assert_eq!(
                durable.result.as_ref().map(|result| &result.summary),
                record.result.as_ref()
            );
            assert_eq!(durable.totals.runs, 1);
            assert!(spool.select_exact(record.clone()).await.unwrap().is_none());
            assert_eq!(writes.executions.load(SeqCst), 1);

            let mut submitted = vec![record.clone()];
            let mut actual = delivered.lock().unwrap().clone();
            assert_eq!(actual.as_slice(), std::slice::from_ref(&record));
            let refusal = match (inject, control) {
                (true, WitnessControl::ExactResubmit) => {
                    let offered = record.clone();
                    let outcome = finish_once(writes.as_ref(), caller(), offered.clone())
                        .await
                        .unwrap();
                    assert!(matches!(
                        outcome,
                        FinishOutcome::RunOnly {
                            wrote: RunOnlyWrite::Nothing,
                            ..
                        }
                    ));
                    submitted.push(offered);
                    false
                }
                (true, WitnessControl::AlteredEpoch) => {
                    let mut offered = record.clone();
                    offered.epoch = offered.epoch.checked_add(1).unwrap();
                    let outcome = finish_once(writes.as_ref(), caller(), offered.clone())
                        .await
                        .unwrap();
                    assert_eq!(outcome, FinishOutcome::Refused(FinishRefusal::NotTheClaim));
                    submitted.push(offered);
                    true
                }
                (true, WitnessControl::MissingDelivery) => {
                    actual
                        .pop()
                        .expect("one actual B7 to remove from the transcript");
                    false
                }
                _ => false,
            };
            assert_eq!(writes.executions.load(SeqCst), submitted.len());
            assert_eq!(finish_footprint(f.storage.as_ref(), &record).await, durable);
            let mut violations = Vec::new();
            if writes.executions.load(SeqCst) != 1 {
                violations.push(Violation::SubmissionCount);
            }
            if submitted.iter().any(|offered| offered != &record) {
                violations.push(Violation::IdentityChanged);
            }
            if refusal {
                violations.push(Violation::StaleEpoch);
            }
            if actual.is_empty() {
                violations.push(Violation::DeliveryMissing);
            }
            let wanted: &[_] = match (inject, control) {
                (true, WitnessControl::ExactResubmit) => &[Violation::SubmissionCount],
                (true, WitnessControl::AlteredEpoch) => &[
                    Violation::SubmissionCount,
                    Violation::IdentityChanged,
                    Violation::StaleEpoch,
                ],
                (true, WitnessControl::MissingDelivery) => &[Violation::DeliveryMissing],
                _ => &[],
            };
            assert_eq!(violations, wanted);
            let offered_digests = submitted.iter().map(witness_digest).collect::<Vec<_>>();
            let delivered_digests = actual.iter().map(witness_digest).collect::<Vec<_>>();
            let committed_digest = witness_digest(&record);
            let canonical_start = serde_json::to_string(&(&start_key, &start_hash)).unwrap();
            let identity = |body, epoch| Identity {
                key: &canonical_start,
                body,
                run: &record.run,
                epoch,
            };
            let durable = Settlement {
                identity: identity(&committed_digest, record.epoch),
                outcome: record.outcome.status,
            };
            let projected = submitted
                .iter()
                .zip(&offered_digests)
                .enumerate()
                .map(|(index, (record, digest))| {
                    let identity = identity(digest, record.epoch);
                    match (index, refusal) {
                        (0, _) => Submission::Executed(identity),
                        (_, true) => Submission::RefusedStaleEpoch(identity),
                        _ => Submission::Replayed(identity),
                    }
                })
                .collect::<Vec<_>>();
            let delivered = actual
                .iter()
                .zip(&delivered_digests)
                .map(|(body, digest)| Settlement {
                    identity: identity(digest, body.epoch),
                    outcome: body.outcome.status,
                })
                .collect::<Vec<_>>();
            assert_eq!(check_finish(&projected, 1, durable, &delivered), wanted);
            eprintln!(
                "start key={start_key} hash={start_hash}; finish tuple={}/{}/{}/{}/{}:{} sha256={committed_digest}",
                record.project, record.run, record.task, record.agent, record.lineage, record.epoch
            );
            eprintln!(
                "{kind}: callbacks={} deliveries={} oracle={violations:?}",
                writes.executions.load(SeqCst),
                actual.len()
            );
            owner.shutdown().await.unwrap();
            if let Some(sql) = &f.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

use crate::container::finish_spool::port::{
    self as spool_port, FinishRecord, FinishSpool, FinishTraversal, SelectedFinish, Selection,
    StoredFinish, TraversalStep,
};

struct HoldPortAcknowledgement {
    inner: Arc<dyn FinishSpool>,
    gate: EvidenceGate,
}

#[async_trait::async_trait]
impl FinishSpool for HoldPortAcknowledgement {
    async fn persist(&self, record: FinishRecord) -> spool_port::Result<()> {
        self.inner.persist(record).await
    }

    async fn select(&self) -> spool_port::Result<Selection> {
        self.inner.select().await
    }

    async fn traverse(&self, cursor: &FinishTraversal) -> spool_port::Result<TraversalStep> {
        self.inner.traverse(cursor).await
    }

    async fn select_exact(
        &self,
        record: FinishRecord,
    ) -> spool_port::Result<Option<Arc<dyn SelectedFinish>>> {
        let selected = self.inner.select_exact(record).await?;
        self.gate.entered.notify_one();
        self.gate.release.notified().await;
        Ok(selected)
    }
}

struct PortCut {
    state: FinishFootprint,
    storage: Arc<dyn Storage>,
    physical: Option<CommitControl>,
    committed: bool,
    selected: Arc<std::sync::atomic::AtomicBool>,
    executions: Arc<AtomicUsize>,
    admissions: AtomicUsize,
    guard_pending_admission: bool,
    readback: Arc<PortReadback>,
}

struct PortReadback {
    refusals: usize,
    arrivals: AtomicUsize,
    entered: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
    answers: Mutex<Vec<bool>>,
}

struct PortEvidence {
    inner: Arc<dyn CommitEvidence>,
    readback: Arc<PortReadback>,
}

#[async_trait::async_trait]
impl CommitEvidence for PortEvidence {
    async fn committed(&self, snapshot: &dyn ReadSnapshot) -> Result<bool> {
        assert_eq!(snapshot.caller(), &caller());
        let pass = self.readback.arrivals.fetch_add(1, SeqCst);
        self.readback.entered.notify_one();
        self.readback.release.acquire().await.unwrap().forget();
        if pass < self.readback.refusals {
            return Err(orch_core::store::StoreError::Backend(
                orch_core::Error::other("scripted retained finish readback refusal"),
            ));
        }
        let answer = self.inner.committed(snapshot).await?;
        self.readback.answers.lock().unwrap().push(answer);
        Ok(answer)
    }
}

#[async_trait::async_trait]
impl Storage for PortCut {
    async fn read(&self, c: Caller) -> Result<Box<dyn ReadSnapshot>> {
        self.storage.read(c).await
    }

    async fn write(&self, c: Caller, lane: Lane, work: WriteWork) -> Result<()> {
        self.storage.write(c, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        c: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        assert_eq!(c, caller());
        let previous = self.admissions.fetch_add(1, SeqCst);
        if self.guard_pending_admission
            && previous != 0
            && self.readback.answers.lock().unwrap().is_empty()
        {
            // Count the first forbidden attempt at port entry. There is no
            // delegated write to queue behind the physical SQLite writer.
            assert_eq!(previous, 1, "AU2 repeated the forbidden reissue");
            return Err(orch_core::store::StoreError::Backend(
                orch_core::Error::other("AU2 test guard refused pre-evidence port entry"),
            ));
        }
        let run = self.state.run.clone();
        let task = self.state.task.clone();
        let lease = self.state.lease.clone().unwrap();
        let physical = self.physical.clone();
        let committed = self.committed;
        let selected = self.selected.clone();
        let executions = self.executions.clone();
        let work = Box::new(move |unit: &mut dyn orch_core::store::UnitOfWork| {
            executions.fetch_add(1, SeqCst);
            let exact_before = unit.get_lease(&lease.task)?.as_ref() == Some(&lease)
                && unit.get(EntityKind::Run, &lease.run)?.as_ref() == Some(&run)
                && unit.get(EntityKind::Task, &lease.task)?.as_ref() == Some(&task);
            work(unit)?;
            let staged = exact_before
                && unit.get_lease(&lease.task)?.is_none()
                && unit.get(EntityKind::Run, &lease.run)?.is_some_and(|row| {
                    row.revision == run.revision.next().unwrap()
                        && matches!(row.entity, Entity::Run(run) if run.status == orch_domain::RunStatus::Failed)
                })
                && unit.get(EntityKind::Task, &lease.task)?.is_some_and(|row| {
                    row.revision == task.revision.next().unwrap()
                        && matches!(row.entity, Entity::Task(task) if task.status == orch_domain::TaskStatus::Retrying)
                });
            if staged && !selected.swap(true, SeqCst) {
                if let Some(physical) = physical {
                    let fault = if committed {
                        CommitFault::CommittedUnknown
                    } else {
                        CommitFault::RolledBackUnknown
                    };
                    physical.arm(fault).unwrap();
                } else if !committed {
                    return Err(orch_core::store::StoreError::Backend(
                        orch_core::Error::other("scripted file rollback before publication"),
                    ));
                }
            }
            Ok(())
        });
        let observed = Arc::new(PortEvidence {
            inner: evidence,
            readback: self.readback.clone(),
        });
        if self.physical.is_some() {
            return self
                .storage
                .write_daemon_owned(c, lane, work, observed)
                .await;
        }
        let before = self.selected.load(SeqCst);
        let result = self
            .storage
            .write_daemon_owned(c.clone(), lane, work, observed.clone())
            .await;
        if before || !self.selected.load(SeqCst) {
            return result;
        }
        // FileStorage already applied or aborted its real callback. Withhold
        // that response and run the real predicate on a new file snapshot.
        assert_eq!(result.is_ok(), committed);
        for pass in 0..=self.readback.refusals {
            let snapshot = self.storage.read(c.clone()).await?;
            let answer = observed.committed(snapshot.as_ref()).await;
            if pass < self.readback.refusals {
                assert!(matches!(
                    answer,
                    Err(orch_core::store::StoreError::Backend(_))
                ));
            } else {
                assert_eq!(answer?, committed);
            }
        }
        result
    }
}

#[tokio::test]
async fn join_ac1_common_port_holds_the_first_committed_effect() {
    for (committed, kind) in [(true, "sqlite"), (true, "file")] {
        assert_port_cut(committed, kind, false, 0).await;
    }
}

#[tokio::test]
async fn join_ac1_file_selected_publication_holds_first_effect() {
    assert_port_cut_case(true, "file", PortObservation::TypedDisposition, 0, false).await;
}

#[tokio::test]
async fn join_aa1_common_port_retries_only_after_the_first_effect_is_absent() {
    assert_port_cut(false, "sqlite", false, 0).await;
}

#[tokio::test]
async fn join_aa1_file_port_retries_only_after_the_first_effect_is_absent() {
    assert_port_cut(false, "file", false, 0).await;
}

#[tokio::test]
async fn join_au2_admitted_sqlite_evidence_outlives_owner_entry_budget() {
    assert_port_cut(true, "sqlite", true, 0).await;
}

#[tokio::test]
async fn join_au1a_retains_committed_sqlite_finish_across_two_readback_refusals() {
    assert_port_cut(true, "sqlite", false, 2).await;
}

#[tokio::test]
async fn join_au1b_retries_sqlite_finish_only_after_absence_following_two_readback_refusals() {
    assert_port_cut(false, "sqlite", false, 2).await;
}

#[tokio::test]
async fn join_au1a_retains_published_file_finish_across_two_simulated_readback_refusals() {
    assert_port_cut(true, "file", false, 2).await;
}

#[tokio::test]
async fn join_au1b_retries_file_finish_only_after_absence_following_two_simulated_readback_refusals()
 {
    assert_port_cut(false, "file", false, 2).await;
}

async fn assert_port_cut(committed: bool, kind: &str, hold_past_budget: bool, refusals: usize) {
    let observation = if hold_past_budget {
        PortObservation::Budget
    } else {
        PortObservation::Standard
    };
    assert_port_cut_case(committed, kind, observation, refusals, false).await;
}

#[tokio::test]
async fn join_ac2_original_owner_recovery_waits_for_committed_evidence_on_both_ports() {
    for kind in ["sqlite", "file"] {
        assert_port_cut_case(true, kind, PortObservation::Standard, 2, true).await;
    }
}

#[tokio::test]
async fn join_ac2_original_owner_recovery_waits_for_absence_and_exact_retry_on_both_ports() {
    for kind in ["sqlite", "file"] {
        assert_port_cut_case(false, kind, PortObservation::Standard, 2, true).await;
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PortObservation {
    Standard,
    TypedDisposition,
    Budget,
    Sustained,
    Contender,
    BlindReissue,
}

#[tokio::test]
async fn join_au2_sustained_physical_readback_retains_custody_until_joined_release() {
    assert_port_cut_case(true, "sqlite", PortObservation::Sustained, 2, false).await;
}

#[tokio::test]
async fn join_gd5_physical_sqlite_writer_waits_until_original_readback() {
    assert_port_cut_case(true, "sqlite", PortObservation::Contender, 2, false).await;
}

#[tokio::test]
async fn join_gd5_file_owner_excludes_duplicate_before_delegated_readback() {
    assert_port_cut_case(true, "file", PortObservation::Contender, 2, false).await;
}

#[tokio::test]
async fn join_ac1_sqlite_first_delivery_matches_durable_outcome_before_ack() {
    assert_port_cut_case(true, "sqlite", PortObservation::TypedDisposition, 0, false).await;
}

#[tokio::test]
async fn join_au2_blind_reissue_refuses_while_physical_sqlite_evidence_is_unresolved() {
    assert_port_cut_case(true, "sqlite", PortObservation::BlindReissue, 2, false).await;
}

#[tokio::test]
async fn join_au2_blind_reissue_refuses_during_file_port_readback_simulation() {
    assert_port_cut_case(true, "file", PortObservation::BlindReissue, 2, false).await;
}

fn assert_first_port_delivery(delivered: &FinishRecord, durable: &FinishFootprint) {
    let Entity::Run(run) = &durable.run.entity else {
        panic!("finish footprint must contain a Run");
    };
    assert_eq!(
        (
            &run.id,
            &run.task_id,
            &run.agent_id,
            run.status,
            run.finished_at.as_ref(),
            &run.error,
            run.error_kind,
            run.tokens,
            durable.result.as_ref().map(|result| &result.summary),
            durable.usage.as_ref(),
        ),
        (
            &delivered.run,
            &delivered.task,
            &delivered.agent,
            delivered.outcome.status,
            Some(&delivered.outcome.finished_at),
            &delivered.outcome.error,
            delivered.outcome.error_kind,
            delivered.outcome.tokens,
            delivered.result.as_ref(),
            Some(&delivered.usage),
        ),
        "I5 first Owner delivery differs from durable finish before acknowledgement"
    );
}

async fn assert_port_cut_case(
    committed: bool,
    kind: &str,
    observation: PortObservation,
    refusals: usize,
    wait_for_recovery: bool,
) {
    use super::owner::FinishEvent;
    use crate::container::diagnostic_fixture::Fixture;
    use futures::FutureExt;
    use std::panic::AssertUnwindSafe;
    use std::time::Duration;

    // The owner's 60 s receipt budget is a stimulus a held case waits out. The hang guard is added on top
    // of it and is never a measurement.
    const OWNER_RECEIPT_BUDGET: Duration = Duration::from_secs(60);
    const HANG_GUARD: Duration = Duration::from_secs(120);

    let blind_reissue = observation == PortObservation::BlindReissue;
    let sustained =
        observation == PortObservation::Sustained || (blind_reissue && kind == "sqlite");
    let hold_past_budget = observation == PortObservation::Budget || sustained;
    // Recovery and GD5 have their own acknowledgement/order checks.
    let check_first_delivery = !wait_for_recovery && observation != PortObservation::Contender;
    let fixture = Fixture::new(if kind == "sqlite" { "memory" } else { kind }).await;
    let (storage, physical, spool, native) = if kind == "sqlite" {
        let (root, data, sql, control) = if hold_past_budget {
            // Keep the isolated readback alive beyond the owner budget.
            super::synthetic_sqlite_with_snapshot_idle(OWNER_RECEIPT_BUDGET + HANG_GUARD)
        } else {
            synthetic_sqlite()
        };
        let spool = finish_spool::open(data).await.unwrap();
        (
            Arc::new(sql.clone()) as Arc<dyn Storage>,
            Some(control),
            spool,
            Some((root, sql)),
        )
    } else {
        (
            fixture.storage.clone(),
            None,
            super::spool(&fixture).await,
            None,
        )
    };
    let record = if observation == PortObservation::TypedDisposition {
        seed_named(storage.as_ref(), "p", "ac1-typed-disposition").await
    } else {
        seed(storage.as_ref()).await
    };
    let before = finish_footprint(storage.as_ref(), &record).await;
    let cut = Arc::new(PortCut {
        state: finish_footprint(storage.as_ref(), &record).await,
        storage: storage.clone(),
        physical,
        committed,
        selected: Default::default(),
        executions: Default::default(),
        admissions: Default::default(),
        guard_pending_admission: blind_reissue,
        readback: Arc::new(PortReadback {
            refusals,
            arrivals: Default::default(),
            entered: Default::default(),
            release: tokio::sync::Semaphore::new(0),
            answers: Default::default(),
        }),
    });
    let acknowledgement = Arc::new(HoldPortAcknowledgement {
        inner: spool.clone(),
        gate: EvidenceGate {
            entered: Default::default(),
            release: Default::default(),
        },
    });
    let owned_spool = if check_first_delivery {
        acknowledgement.clone() as Arc<dyn FinishSpool>
    } else {
        spool.clone()
    };
    let owner = Owner::new(cut.clone(), owned_spool, caller(), record.lineage.clone());
    let events = Arc::new(Mutex::new(Vec::new()));
    *owner.finish_observer.lock().unwrap() = Some(Box::new({
        let events = events.clone();
        move |event| events.lock().unwrap().push(event)
    }));
    let drive = async {
        let started = std::time::Instant::now();
        let settlement = owner.submit(record.clone());
        tokio::pin!(settlement);
        let recovery = owner.recover();
        tokio::pin!(recovery);
        // The direct retry probes the real storage lane below Owner's admission
        // guard. It uses the identical body and never produces another B7.
        let retry = super::finish_once(cut.as_ref(), caller(), record.clone());
        tokio::pin!(retry);
        let mut committed_at_b6 = None;
        for pass in 0..=refusals {
            tokio::select! {
                _ = cut.readback.entered.notified() => {}
                answer = &mut settlement => panic!(
                    "B6 request returned before confirmed readback {pass}: {answer:?}, callbacks={}",
                    cut.executions.load(SeqCst),
                ),
            }
            assert_eq!(cut.readback.arrivals.load(SeqCst), pass + 1);
            let held = finish_footprint(storage.as_ref(), &record).await;
            if committed {
                assert!(held.lease.is_none());
                assert_eq!(held.run.revision, before.run.revision.next().unwrap());
                assert_eq!(held.task.revision, before.task.revision.next().unwrap());
                assert_eq!(held.usage.as_ref(), Some(&record.usage));
                assert_eq!(held.totals.runs, 1);
            } else {
                assert_eq!(held, before);
            }
            let selected = spool
                .select_exact(record.clone())
                .await
                .unwrap()
                .expect("B6 exact spool custody must survive unresolved readback");
            assert!(
                matches!(selected.record(), crate::container::finish_spool::port::StoredFinish::V2(exact) if exact.as_ref() == &record)
            );
            drop(selected);
            if pass == 0 && !hold_past_budget && !blind_reissue {
                use super::owner::Failure;
                use crate::container::finish_spool::port::SpoolError;
                assert!(owner.holds_unconfirmed_finish(&record).await);
                assert_eq!(owner.submit(record.clone()).await, Err(Failure::Full));
                let mut crossed = record.clone();
                crossed.result = Some("different body for the retained attempt".into());
                assert_eq!(
                    owner.submit(crossed).await,
                    Err(Failure::Spool(SpoolError::Conflict))
                );
                assert!(owner.holds_unconfirmed_finish(&record).await);
                assert_eq!(finish_footprint(storage.as_ref(), &record).await, held);
                eprintln!(
                    "{kind}: exact and altered concurrent offers refused before another writer callback"
                );
            }
            assert!(matches!(events.lock().unwrap().as_slice(),
                [FinishEvent::Published(body)] if body == &record));
            assert_eq!(
                cut.executions.load(SeqCst),
                1,
                "B6 callback executed before evidence authorized another submission"
            );
            assert!(cut.readback.answers.lock().unwrap().is_empty());
            if observation == PortObservation::Contender {
                if kind == "sqlite" {
                    assert!(
                        futures::poll!(&mut retry).is_pending(),
                        "GD5 competing physical write returned before original evidence"
                    );
                    assert_eq!(cut.admissions.load(SeqCst), 2);
                }
                assert_eq!(
                    cut.executions.load(SeqCst),
                    1,
                    "GD5 competing callback executed before original evidence"
                );
                assert_eq!(finish_footprint(storage.as_ref(), &record).await, held);
            }
            if hold_past_budget && pass == refusals {
                assert!(owner.holds_unconfirmed_finish(&record).await);
                let observe_bound = async {
                    if sustained {
                        // The retained writer's receipt deadline interrupts
                        // the held read and admits the bounded final evidence.
                        cut.readback.entered.notified().await;
                        assert_eq!(cut.readback.arrivals.load(SeqCst), refusals + 2);
                        assert!(started.elapsed() >= Duration::from_secs(60));
                    } else {
                        tokio::time::sleep(Duration::from_secs(61)).await;
                    }
                };
                tokio::select! {
                    _ = observe_bound => {}
                    result = &mut settlement => panic!(
                        "AU2 delivered a terminal result while physical evidence was pending: {result:?}"
                    ),
                }
                assert!(owner.holds_unconfirmed_finish(&record).await);
                assert_eq!(cut.executions.load(SeqCst), 1);
                assert!(cut.readback.answers.lock().unwrap().is_empty());
                assert!(matches!(events.lock().unwrap().as_slice(),
                [FinishEvent::Published(body)] if body == &record));
                let retained = spool.select_exact(record.clone()).await.unwrap();
                assert!(
                    matches!(retained.as_ref().map(|entry| entry.record()),
                        Some(crate::container::finish_spool::port::StoredFinish::V2(body)) if **body == record),
                    "AU2 exact spool custody lost while physical evidence was pending"
                );
                drop(retained);
                assert_eq!(finish_footprint(storage.as_ref(), &record).await, held);
                eprintln!(
                    "AU2 physical SQLite: {refusals} prior readback refusals, {:.1?} since submission with exact custody and no delivery",
                    started.elapsed()
                );
            }
            if blind_reissue && pass == refusals {
                let offered = record.clone();
                let digest = witness_digest(&offered);
                assert_eq!(cut.admissions.load(SeqCst), 1);
                assert!(cut.readback.answers.lock().unwrap().is_empty());
                assert!(owner.holds_unconfirmed_finish(&record).await);
                let refusal = owner.submit(offered).await;
                assert_eq!(refusal, Err(super::owner::Failure::Full));
                assert!(owner.holds_unconfirmed_finish(&record).await);
                let original = spool.select_exact(record.clone()).await.unwrap().unwrap();
                assert!(matches!(original.record(), StoredFinish::V2(body)
                    if body.as_ref() == &record && witness_digest(body) == digest));
                assert!(matches!(events.lock().unwrap().as_slice(),
                    [FinishEvent::Published(body)] if body == &record));
                assert_eq!(cut.executions.load(SeqCst), 1);
                assert_eq!(finish_footprint(storage.as_ref(), &record).await, held);
                eprintln!(
                    "AU2 {kind}: exact competing offer {digest} refused with Full; {} port entries, one callback, original custody and zero delivery",
                    cut.admissions.load(SeqCst)
                );
            }
            if wait_for_recovery {
                assert!(
                    futures::poll!(&mut recovery).is_pending(),
                    "AC2 original Owner recovery overtook B6 evidence"
                );
                let report = owner.report().await;
                assert_eq!(
                    report.active, 2,
                    "AC2 settlement and original recovery must both remain active"
                );
                assert!(!report.claims_allowed());
                assert_eq!(report.unspooled, 0);
                assert!(owner.workspace_intent(&record.run).await.is_none());
            }
            if refusals != 0 {
                if !wait_for_recovery {
                    assert!(owner.holds_unconfirmed_finish(&record).await);
                }
                eprintln!(
                    "{kind} B6 readback {}: one callback, exact spool and owner retained, zero delivery",
                    pass + 1
                );
            }
            if observation == PortObservation::TypedDisposition {
                eprintln!(
                    "AC1 {kind} B6: run={} lineage={} epoch={} exact input={} one execution, durable first effect",
                    record.run,
                    record.lineage,
                    record.epoch,
                    witness_digest(&record),
                );
                committed_at_b6 = Some(held);
            }
            cut.readback.release.add_permits(1);
        }
        if check_first_delivery {
            tokio::select! {
                _ = acknowledgement.gate.entered.notified() => {}
                answer = &mut settlement => {
                    if let Some(at_b6) = committed_at_b6 {
                        assert_eq!(&*cut.readback.answers.lock().unwrap(), &[true]);
                        assert_eq!(cut.executions.load(SeqCst), 1);
                        assert_eq!(cut.admissions.load(SeqCst), 1);
                        let durable = finish_footprint(storage.as_ref(), &record).await;
                        assert_eq!(durable, at_b6);
                        let selected = spool.select_exact(record.clone()).await.unwrap().unwrap();
                        assert!(
                            matches!(selected.record(), StoredFinish::V2(body) if body.as_ref() == &record)
                        );
                        let events = events.lock().unwrap();
                        let Some(FinishEvent::Published(published)) = events.first() else {
                            panic!("AC1 expected the original publication");
                        };
                        assert_eq!(published, &record);
                        assert_first_port_delivery(published, &durable);
                        let deliveries = events.iter().filter(|event| {
                            matches!(event, FinishEvent::SettlementConsumed(_))
                        }).count();
                        let acknowledgements = events.iter().filter(|event| {
                            matches!(event, FinishEvent::Ack(..))
                        }).count();
                        eprintln!(
                            "AC1 {kind} pre-cleanup: genuine evidence=true, durable footprint and exact spool unchanged, run={} input={}, observer B7={deliveries} B11={acknowledgements}, caller={answer:?}",
                            record.run, witness_digest(published),
                        );
                        assert_eq!(
                            (answer, deliveries, acknowledgements),
                            (Ok(Disposition::Committed), 1, 0),
                            "AC1 I5: actual typed disposition or first B7 differs from confirmed durable finish"
                        );
                    }
                    panic!("Owner returned before first delivery and checked acknowledgement: {answer:?}");
                },
            }
            let delivered = {
                let events = events.lock().unwrap();
                let [
                    FinishEvent::Published(published),
                    FinishEvent::SettlementConsumed(delivered),
                ] = events.as_slice()
                else {
                    panic!("expected publication and first B7 before B11: {events:?}");
                };
                assert_eq!(published, &record);
                delivered.clone()
            };
            let selected = spool.select_exact(record.clone()).await.unwrap().unwrap();
            assert!(
                matches!(selected.record(), StoredFinish::V2(body) if body.as_ref() == &record)
            );
            let durable = finish_footprint(storage.as_ref(), &record).await;
            if let Some(at_b6) = committed_at_b6 {
                assert_eq!(durable, at_b6);
                assert_eq!(&*cut.readback.answers.lock().unwrap(), &[true]);
            }
            assert_first_port_delivery(&delivered, &durable);
            assert_eq!(delivered, record);
            assert_eq!(durable.totals.runs, 1);
            assert!(durable.lease.is_none());
            assert_eq!(durable.run.revision, before.run.revision.next().unwrap());
            assert_eq!(durable.task.revision, before.task.revision.next().unwrap());
            eprintln!(
                "{kind}: first B7 matches independently read outcome, result and usage while exact B11 custody is retained"
            );
            acknowledgement.gate.release.notify_one();
        }
        let outcome = settlement.await;
        if observation == PortObservation::Contender && kind == "sqlite" {
            let before_retry = finish_footprint(storage.as_ref(), &record).await;
            let answer = retry.await.unwrap();
            assert!(matches!(
                answer,
                super::FinishOutcome::RunOnly {
                    wrote: super::RunOnlyWrite::Nothing,
                    ..
                }
            ));
            assert_eq!(cut.executions.load(SeqCst), 2);
            assert_eq!(
                finish_footprint(storage.as_ref(), &record).await,
                before_retry
            );
            eprintln!(
                "GD5 physical SQLite: competing exact callback executed only after original evidence and changed no durable row"
            );
        }
        if wait_for_recovery {
            assert!(spool.select_exact(record.clone()).await.unwrap().is_none());
            let report = recovery.await.unwrap();
            assert!(
                report.claims_allowed(),
                "AC2 original recovery did not clear admission: {report:?}"
            );
            assert_eq!(report.pending, 0);
            let recovered = finish_footprint(storage.as_ref(), &record).await;
            let callbacks = cut.executions.load(SeqCst);
            assert_eq!(
                callbacks,
                if committed { 1 } else { 2 },
                "AC2 recovery re-executed a disposed record"
            );
            let repeated = owner.recover().await.unwrap();
            assert!(repeated.claims_allowed());
            assert_eq!(cut.executions.load(SeqCst), callbacks);
            assert_eq!(finish_footprint(storage.as_ref(), &record).await, recovered);
        }
        outcome
    };
    // The 60 s owner receipt budget is the stimulus a held case waits out; the guard is on top of it.
    let watchdog = if hold_past_budget {
        OWNER_RECEIPT_BUDGET + HANG_GUARD
    } else {
        HANG_GUARD
    };
    let outcome = tokio::time::timeout(watchdog, AssertUnwindSafe(drive).catch_unwind()).await;
    cut.readback.release.add_permits(refusals + 1);
    acknowledgement.gate.release.notify_one();
    owner.shutdown().await.unwrap();
    let outcome = match outcome.expect("selected port operation and delegated evidence") {
        Ok(answer) => answer,
        Err(panic) => {
            if let Some((_root, sql)) = native {
                sql.close().await.unwrap();
            }
            std::panic::resume_unwind(panic);
        }
    };
    let after = finish_footprint(storage.as_ref(), &record).await;
    assert_eq!(
        after.run.revision,
        before.run.revision.next().unwrap(),
        "B6 reported a finish without the physical first effect"
    );
    assert_eq!(after.task.revision, before.task.revision.next().unwrap());
    assert_eq!(after.totals.runs, 1);
    assert_eq!(after.usage.as_ref(), Some(&record.usage));
    assert_eq!(
        after.result.as_ref().map(|value| &value.summary),
        record.result.as_ref()
    );
    assert_eq!(after.retry.as_ref().unwrap().due_at, 1020);
    assert_eq!(
        after.agent.revision,
        before.agent.revision.next().unwrap().next().unwrap()
    );
    assert_eq!(
        outcome,
        Ok(Disposition::Committed),
        "B6 delivered a wrong Owner disposition"
    );
    assert!(matches!(events.lock().unwrap().as_slice(),
        [FinishEvent::Published(published), FinishEvent::SettlementConsumed(delivered),
            FinishEvent::Ack(acknowledged, Ok(()))]
        if published == &record && delivered == &record && acknowledged == &record));
    assert_eq!(&*cut.readback.answers.lock().unwrap(), &[committed]);
    assert_eq!(
        cut.executions.load(SeqCst),
        if !committed || (observation == PortObservation::Contender && kind == "sqlite") {
            2
        } else {
            1
        }
    );
    assert!(spool.select_exact(record).await.unwrap().is_none());
    assert_eq!(owner.report().await.active, 0);
    assert_eq!(owner.report().await.removed, 1);
    if observation == PortObservation::TypedDisposition {
        eprintln!(
            "AC1 {kind}: caller={outcome:?}, one execution, one confirmed B7 and one checked B11"
        );
    }
    eprintln!(
        "{kind}: {} evidence={committed}; callbacks={}, terminal effects=1, deliveries=1",
        if kind == "sqlite" {
            "physical SQLite fault"
        } else {
            "file response simulation"
        },
        cut.executions.load(SeqCst)
    );
    if let Some((_root, sql)) = native {
        sql.close().await.unwrap();
    }
    if blind_reissue {
        assert_eq!(
            cut.admissions.load(SeqCst),
            1,
            "AU2 I6/I7 first forbidden reissue reached port entry before evidence"
        );
    }
}

#[tokio::test]
async fn join_collector_resumes_a_nonzero_sequence_and_reports_exact_loss() {
    use super::super::collector::Collector;
    use crate::container::diagnostic_fixture::Fixture;
    use orch_core::store::events::EventGap;

    fn output(text: &str) -> orch_domain::RunEvent {
        orch_domain::RunEvent {
            timestamp: "2026-01-01T00:00:00.000Z".into(),
            event_type: orch_domain::RunEventType::AgentOutput,
            data: serde_json::json!({"text": text}),
        }
    }

    for kind in ["sqlite", "file"] {
        let f = Fixture::new(kind).await;
        let mut record = seed(f.storage.as_ref()).await;
        let mut prefix = Collector::default();
        prefix.push(output("one")).unwrap();
        prefix.push(output("two")).unwrap();
        prefix
            .drain(f.storage.as_ref(), caller(), &mut record)
            .await;
        assert_eq!(record.last_event_number, Some(2));
        for text in ["three", "duplicate cannot replace three"] {
            let mut resumed = Collector::after(2);
            resumed.push(output(text)).unwrap();
            assert_eq!(resumed.last_sequence(), 3);
            resumed
                .drain(f.storage.as_ref(), caller(), &mut record)
                .await;
        }
        let first = f.storage.read(caller()).await.unwrap();
        let prefix = first.read_events(&record.run, 0, 10).await.unwrap();
        assert_eq!(
            prefix.iter().map(|row| row.seq).collect::<Vec<_>>(),
            [1, 2, 3]
        );
        assert_eq!(prefix[2].event, output("three"));
        drop(first);

        let mut tail = Collector::after(3);
        for _ in 0..300 {
            tail.push(output("retained tail")).unwrap();
        }
        assert_eq!(tail.last_sequence(), 303);
        tail.drain(f.storage.as_ref(), caller(), &mut record).await;
        assert_eq!(record.last_event_number, Some(303));
        assert_eq!(record.event_gaps, [(3, 44)]);
        let view = f.storage.read(caller()).await.unwrap();
        let remaining = view.read_events(&record.run, 3, 300).await.unwrap();
        assert_eq!(remaining.len(), 256);
        assert_eq!(remaining.first().unwrap().seq, 48);
        assert_eq!(remaining.last().unwrap().seq, 303);
        assert_eq!(
            view.read_event_gaps(&record.run).await.unwrap(),
            [EventGap {
                after_seq: 3,
                dropped: 44
            }]
        );
        let mut exhausted = Collector::after(u64::MAX);
        assert!(matches!(
            exhausted.push(output("overflow")),
            Err(orch_core::store::StoreError::CounterExhausted)
        ));
        assert_eq!(exhausted.last_sequence(), u64::MAX);
        eprintln!("{kind}: durable collector prefix 1..=3, gap 4..=47, tail 48..=303");
        drop(view);
        if let Some(sql) = &f.sqlite {
            sql.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn join_r36_policy_provenance_matches_independent_durable_effects_on_both_ports() {
    use crate::container::{
        diagnostic_fixture::Fixture,
        finish_spool::port::{
            CriteriaObservation, CriteriaState, CriterionOutcome, DecisionContext,
        },
    };
    use orch_core::store::{
        ConfigEntry, StorageExt, StoreError,
        finish::{FinishOutcome, RetryDisposition, RunOnlyWrite},
        intents::IntentPayload,
    };
    use orch_domain::{ApprovalPolicy, ReviewCriterion::Lint, RunStatus, TaskStatus};

    #[derive(Clone, Copy, Debug)]
    enum Policy {
        Retry,
        Exhausted,
        OrdinarySuccess,
        Explicit,
        CriteriaPassed,
        CriteriaDenied,
        AutoEnabled,
        AutoRevoked,
    }

    for kind in ["sqlite", "file"] {
        for policy in [
            Policy::Retry,
            Policy::Exhausted,
            Policy::OrdinarySuccess,
            Policy::Explicit,
            Policy::CriteriaPassed,
            Policy::CriteriaDenied,
            Policy::AutoEnabled,
            Policy::AutoRevoked,
        ] {
            let f = Fixture::new(kind).await;
            let mut record = seed(f.storage.as_ref()).await;
            let has_criteria = matches!(policy, Policy::CriteriaPassed | Policy::CriteriaDenied);
            let preapproved = matches!(policy, Policy::AutoEnabled);
            let exhausted = matches!(policy, Policy::Exhausted);
            f.storage
                .transaction(caller(), Lane::Entities, move |unit| {
                    let row = unit.get(EntityKind::Task, "task")?.unwrap();
                    let Entity::Task(mut task) = row.entity else {
                        unreachable!()
                    };
                    task.review_criteria = has_criteria.then(|| vec![Lint]);
                    if exhausted {
                        task.max_attempts = 1;
                    }
                    unit.update(Entity::Task(task), row.revision)?;
                    unit.create(Entity::Config(ConfigEntry {
                        key: "preapproval".into(),
                        value: preapproved.to_string(),
                    }))?;
                    Ok(())
                })
                .await
                .unwrap();
            let expected = match policy {
                Policy::Retry => TaskStatus::Retrying,
                Policy::Exhausted => TaskStatus::Failed,
                Policy::OrdinarySuccess | Policy::CriteriaDenied | Policy::AutoRevoked => {
                    TaskStatus::Review
                }
                Policy::Explicit | Policy::CriteriaPassed | Policy::AutoEnabled => TaskStatus::Done,
            };
            let success = !matches!(policy, Policy::Retry | Policy::Exhausted);
            if success {
                record.outcome.status = RunStatus::Succeeded;
                record.outcome.error = None;
                record.outcome.error_kind = None;
            }
            if !matches!(policy, Policy::Retry) {
                record.policy.retry = None;
            }
            if exhausted {
                record.policy.max_attempts = 1;
            }
            let decision = match policy {
                Policy::Explicit => {
                    record.policy.completion_override = Some(TaskStatus::Done);
                    record.policy.remove_workspace = true;
                    DecisionContext::ExplicitOverride
                }
                Policy::CriteriaPassed | Policy::CriteriaDenied => {
                    let passed = matches!(policy, Policy::CriteriaPassed);
                    record.policy.completion_override = Some(expected);
                    record.policy.remove_workspace = passed;
                    DecisionContext::Criteria {
                        configuration: vec![Lint],
                        observation: CriteriaObservation {
                            state: CriteriaState::Observed,
                            results: vec![CriterionOutcome {
                                criterion: Lint,
                                passed,
                            }],
                        },
                    }
                }
                Policy::AutoEnabled | Policy::AutoRevoked => {
                    record.policy.approval_policy = Some(ApprovalPolicy::Auto);
                    record.policy.remove_workspace = true;
                    DecisionContext::Auto {
                        configuration: vec![],
                        observation: CriteriaObservation {
                            state: CriteriaState::Observed,
                            results: vec![],
                        },
                    }
                }
                _ => DecisionContext::Ordinary,
            };
            record.policy.decision = Some(decision);
            let before = finish_footprint(f.storage.as_ref(), &record).await;
            let writes = WitnessWrites {
                inner: f.storage.clone(),
                executions: Default::default(),
            };
            let mut invalid = record.clone();
            invalid.policy.decision = Some(DecisionContext::ExplicitOverride);
            invalid.policy.completion_override = None;
            assert!(matches!(
                super::finish_once(&writes, caller(), invalid).await,
                Err(StoreError::Unrepresentable)
            ));
            assert_eq!(
                writes.executions.load(SeqCst),
                0,
                "R36 invalid provenance reached a physical callback"
            );
            assert_eq!(finish_footprint(f.storage.as_ref(), &record).await, before);
            let FinishOutcome::Finished(typed) =
                super::finish_once(&writes, caller(), record.clone())
                    .await
                    .unwrap()
            else {
                panic!("{kind}/{policy:?}: R36 live lease did not finish");
            };
            assert_eq!(writes.executions.load(SeqCst), 1);
            let after = finish_footprint(f.storage.as_ref(), &record).await;
            let view = f.storage.read(caller()).await.unwrap();
            let intents = view.read_pending_intents(0, 2).await.unwrap();
            let cleanup = expected == TaskStatus::Done;
            assert_eq!(
                intents.len(),
                usize::from(cleanup),
                "{kind}/{policy:?}: R36 durable cleanup policy"
            );
            assert_eq!(typed.workspace_intent.as_ref(), intents.first());
            if let Some(intent) = intents.first() {
                assert_eq!(
                    intent.payload,
                    IntentPayload::WorkspaceRemove {
                        task: record.task.clone()
                    }
                );
                assert!(intent.done_at.is_none());
            }
            assert_eq!(&typed.released, before.lease.as_ref().unwrap());
            assert_eq!(
                (&typed.run, typed.task.as_ref(), typed.agent.as_ref()),
                (&after.run, Some(&after.task), Some(&after.agent))
            );
            assert_eq!(after.run.revision, before.run.revision.next().unwrap());
            assert_eq!(after.task.revision, before.task.revision.next().unwrap());
            assert_eq!(
                after.agent.revision,
                before.agent.revision.next().unwrap().next().unwrap()
            );
            assert!(after.lease.is_none());
            let Entity::Run(run) = &after.run.entity else {
                unreachable!()
            };
            assert_eq!(
                (run.status, &run.error, &run.tokens),
                (
                    record.outcome.status,
                    &record.outcome.error,
                    &record.outcome.tokens
                )
            );
            let Entity::Task(task) = &after.task.entity else {
                unreachable!()
            };
            assert_eq!(
                task.status, expected,
                "{kind}/{policy:?}: R36 durable task policy"
            );
            assert_eq!(task.attempts, 1);
            let Entity::Agent(agent) = &after.agent.entity else {
                unreachable!()
            };
            let Entity::Agent(old_agent) = &before.agent.entity else {
                unreachable!()
            };
            assert_eq!(agent.status, orch_domain::AgentStatus::Idle);
            assert!(agent.current_task.is_none());
            assert_eq!(agent.stats.total_runs, old_agent.stats.total_runs + 1);
            assert_eq!(
                agent.stats.tasks_completed,
                old_agent.stats.tasks_completed + u64::from(success)
            );
            assert_eq!(
                agent.stats.tasks_failed,
                old_agent.stats.tasks_failed + u64::from(!success)
            );
            assert_eq!(
                agent.stats.total_runtime_ms,
                old_agent.stats.total_runtime_ms + record.policy.runtime_ms
            );
            assert_eq!(after.usage.as_ref(), Some(&record.usage));
            assert_eq!(
                after.result.as_ref().map(|r| &r.summary),
                record.result.as_ref()
            );
            assert_eq!(after.totals.runs, 1);
            assert_eq!(after.totals.tasks_completed, u64::from(success));
            assert_eq!(after.totals.tasks_failed, u64::from(exhausted));
            if matches!(policy, Policy::Retry) {
                assert_eq!(typed.retry, RetryDisposition::Stored);
                let retry = after.retry.as_ref().unwrap();
                assert_eq!(
                    (&retry.task, retry.attempt, retry.due_at),
                    (&record.task, 2, 1020)
                );
                assert_eq!(Some(&retry.error), record.outcome.error.as_ref());
            } else {
                assert_eq!(typed.retry, RetryDisposition::None);
                assert!(after.retry.is_none());
            }
            drop(view);
            assert!(matches!(
                super::finish_once(&writes, caller(), record.clone())
                    .await
                    .unwrap(),
                FinishOutcome::RunOnly {
                    wrote: RunOnlyWrite::Nothing,
                    ..
                }
            ));
            assert_eq!(writes.executions.load(SeqCst), 2);
            assert_eq!(finish_footprint(f.storage.as_ref(), &record).await, after);
            let replay = f.storage.read(caller()).await.unwrap();
            assert_eq!(replay.read_pending_intents(0, 2).await.unwrap(), intents);
            drop(replay);
            eprintln!(
                "{kind}/{policy:?}: finish {}:{} {}, typed first effect and inert replay",
                record.lineage,
                record.epoch,
                witness_digest(&record)
            );
            if let Some(sql) = f.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn join_aa2_real_ports_distinguish_held_stale_and_refused_finishes() {
    use crate::container::diagnostic_fixture::Fixture;
    use orch_core::store::{
        StorageExt,
        finish::{FinishOutcome, FinishRefusal, RunOnlyWrite},
    };

    #[derive(Clone, Copy, Debug)]
    enum Claim {
        Held,
        WrongEpoch,
        Stale,
        EarlierLineage,
    }

    for kind in ["sqlite", "file"] {
        for claim in [
            Claim::Held,
            Claim::WrongEpoch,
            Claim::Stale,
            Claim::EarlierLineage,
        ] {
            let fixture = Fixture::new(kind).await;
            let mut record = seed(fixture.storage.as_ref()).await;
            match claim {
                Claim::Held => {}
                Claim::WrongEpoch => record.epoch += 1,
                Claim::EarlierLineage => record.lineage = "earlier-synthetic".into(),
                Claim::Stale => {
                    let old = record.clone();
                    fixture
                        .storage
                        .transaction(caller(), Lane::Claims, move |unit| {
                            unit.release_lease(&old.task, &old.lineage, old.epoch)
                        })
                        .await
                        .unwrap();
                }
            }
            let before = finish_footprint(fixture.storage.as_ref(), &record).await;
            let writes = WitnessWrites {
                inner: fixture.storage.clone(),
                executions: Default::default(),
            };
            let mut wrong_project = record.clone();
            wrong_project.project = "different-project".into();
            assert!(matches!(
                super::finish_once(&writes, caller(), wrong_project).await,
                Err(orch_core::store::StoreError::Unrepresentable)
            ));
            assert_eq!(writes.executions.load(SeqCst), 0);
            assert_eq!(
                finish_footprint(fixture.storage.as_ref(), &record).await,
                before
            );
            let outcome = super::finish_once(&writes, caller(), record.clone())
                .await
                .unwrap();
            let after = finish_footprint(fixture.storage.as_ref(), &record).await;
            assert_eq!(writes.executions.load(SeqCst), 1);
            assert!(
                matches!(
                    (&claim, &outcome),
                    (Claim::Held, FinishOutcome::Finished(_))
                        | (
                            Claim::WrongEpoch,
                            FinishOutcome::Refused(FinishRefusal::NotTheClaim)
                        )
                        | (
                            Claim::Stale,
                            FinishOutcome::RunOnly {
                                wrote: RunOnlyWrite::Outcome,
                                ..
                            }
                        )
                        | (
                            Claim::EarlierLineage,
                            FinishOutcome::Refused(FinishRefusal::EarlierLineage)
                        )
                ),
                "AA2 {kind} {claim:?}: typed finish classification"
            );
            match claim {
                Claim::WrongEpoch | Claim::EarlierLineage => assert_eq!(after, before),
                Claim::Held | Claim::Stale => {
                    assert!(after.lease.is_none());
                    assert_eq!(after.run.revision, before.run.revision.next().unwrap());
                    assert_eq!(after.usage.as_ref(), Some(&record.usage));
                    if matches!(claim, Claim::Held) {
                        assert_eq!(after.totals.runs, 1);
                        assert_eq!(after.retry.as_ref().unwrap().due_at, 1020);
                        assert_eq!(
                            after.result.as_ref().map(|r| &r.summary),
                            record.result.as_ref()
                        );
                    } else {
                        assert_eq!(after.task, before.task);
                        assert_eq!(after.agent, before.agent);
                        assert_eq!(after.retry, before.retry);
                        assert_eq!(after.result, before.result);
                        assert_eq!(after.totals, before.totals);
                    }
                    assert!(matches!(
                        super::finish_once(&writes, caller(), record.clone())
                            .await
                            .unwrap(),
                        FinishOutcome::RunOnly {
                            wrote: RunOnlyWrite::Nothing,
                            ..
                        }
                    ));
                    assert_eq!(writes.executions.load(SeqCst), 2);
                    assert_eq!(
                        finish_footprint(fixture.storage.as_ref(), &record).await,
                        after
                    );
                }
            }
            eprintln!("AA2 {kind} {claim:?}: exact typed answer and independent first effects");
            if let Some(sql) = fixture.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn join_s3_earlier_lineage_live_refuses_before_spool_and_recovery_retains_the_exact_record() {
    use crate::container::{diagnostic_fixture::Fixture, finish_spool::port::StoredFinish};
    use orch_core::store::finish::{FinishOutcome, FinishRefusal};

    for kind in ["sqlite", "file"] {
        let f = Fixture::new(kind).await;
        let live = seed(f.storage.as_ref()).await;
        let mut earlier = live.clone();
        earlier.lineage = "earlier-synthetic".into();
        let before = finish_footprint(f.storage.as_ref(), &live).await;
        let spool = super::spool(&f).await;
        let writes = Arc::new(WitnessWrites {
            inner: f.storage.clone(),
            executions: Default::default(),
        });
        let owner = Owner::new(
            writes.clone(),
            spool.clone(),
            caller(),
            live.lineage.clone(),
        );

        assert_eq!(
            owner.submit(earlier.clone()).await,
            Ok(Disposition::RecoveryRequired),
            "S3 live Owner accepted an earlier lineage"
        );
        assert_eq!(writes.executions.load(SeqCst), 0);
        assert!(spool.select_exact(earlier.clone()).await.unwrap().is_none());
        assert_eq!(finish_footprint(f.storage.as_ref(), &live).await, before);

        assert!(matches!(
            super::finish_once(writes.as_ref(), caller(), earlier.clone())
                .await
                .unwrap(),
            FinishOutcome::Refused(FinishRefusal::EarlierLineage)
        ));
        assert_eq!(writes.executions.load(SeqCst), 1);
        assert_eq!(finish_footprint(f.storage.as_ref(), &live).await, before);

        spool.persist(earlier.clone()).await.unwrap();
        let report = owner.recover().await.unwrap();
        assert!(report.recovered && report.recovery_required);
        assert!(!report.claims_allowed());
        assert_eq!(report.removed, 0);
        assert_eq!(report.pending, 1);
        assert_eq!(writes.executions.load(SeqCst), 2);
        let exact = spool.select_exact(earlier.clone()).await.unwrap().unwrap();
        assert!(matches!(exact.record(), StoredFinish::V2(r) if r.as_ref() == &earlier));
        drop(exact);
        assert_eq!(finish_footprint(f.storage.as_ref(), &live).await, before);
        assert!(
            f.storage
                .read(caller())
                .await
                .unwrap()
                .read_pending_intents(0, 2)
                .await
                .unwrap()
                .is_empty()
        );
        owner.shutdown().await.unwrap();
        eprintln!(
            "{kind}: earlier lineage refused in live Owner without a callback; direct writer refused; checked recovery retained {}",
            witness_digest(&earlier)
        );
        if let Some(sql) = f.sqlite {
            sql.close().await.unwrap();
        }
    }
}

/// The held launch has already published its Running receipt. Crossed writers
/// can reach storage at this point, while same-runtime recovery waits on serial.
pub(in crate::orchestrator::lifecycle_v2) async fn assert_b2_writer_exclusions(
    storage: Arc<dyn Storage>,
    live: &Lease,
    prior: &Lease,
) {
    use orch_core::store::{
        StorageExt,
        finish::{FinishOutcome, FinishRefusal},
    };
    use orch_domain::RunStatus;

    let fixture = crate::container::diagnostic_fixture::Fixture::new("memory").await;
    let mut crossed = seed(fixture.storage.as_ref()).await;
    crossed.run = live.run.clone();
    crossed.task = live.task.clone();
    crossed.agent = live.agent.clone();
    crossed.lineage = live.lineage.clone();
    crossed.epoch = live.epoch.checked_add(1).unwrap();

    let writes = WitnessWrites {
        inner: storage.clone(),
        executions: Default::default(),
    };
    let before = finish_footprint(storage.as_ref(), &crossed).await;
    assert_eq!(before.lease.as_ref(), Some(live));
    assert_eq!(
        super::finish_once(&writes, caller(), crossed.clone())
            .await
            .unwrap(),
        FinishOutcome::Refused(FinishRefusal::NotTheClaim),
    );
    assert_eq!(writes.executions.load(SeqCst), 1);
    assert_eq!(finish_footprint(storage.as_ref(), &crossed).await, before);

    let old = finish_footprint(
        storage.as_ref(),
        &crate::container::finish_spool::port::FinishRecord {
            run: prior.run.clone(),
            ..crossed.clone()
        },
    )
    .await;
    for (offset, status) in [None, Some(RunStatus::Succeeded), Some(RunStatus::Running)]
        .into_iter()
        .enumerate()
    {
        for identity in 0..4 {
            let mut offered = crossed.clone();
            offered.run = format!("run_b2_fallback_{offset}_{identity}");
            offered.epoch = prior.epoch;
            let staged = if let Some(status) = status {
                let offered = offered.clone();
                Some(
                    storage
                        .transaction(caller(), Lane::Entities, move |unit| {
                            let mut run = orch_core::test_support::make_run();
                            run.id = offered.run;
                            run.task_id = offered.task;
                            run.agent_id = offered.agent;
                            run.status = status;
                            unit.create(Entity::Run(Box::new(run)))
                        })
                        .await
                        .unwrap(),
                )
            } else {
                None
            };
            let crossed_field = match identity {
                0 => "run only",
                1 => {
                    offered.agent.push_str("-other");
                    "agent"
                }
                2 => {
                    offered.lineage.push_str("-other");
                    "lineage"
                }
                _ => {
                    offered.epoch = live.epoch;
                    "epoch"
                }
            };
            super::close_ended(&writes, caller(), offered.clone())
                .await
                .unwrap();
            assert_eq!(writes.executions.load(SeqCst), offset * 4 + identity + 2);
            assert_eq!(
                finish_footprint(storage.as_ref(), &crossed).await,
                before,
                "crossed fallback must preserve the live run, owner and fence"
            );
            let view = storage.read(caller()).await.unwrap();
            let offered_row = view.get(EntityKind::Run, &offered.run).await.unwrap();
            if status == Some(RunStatus::Running) {
                let row = offered_row.unwrap();
                assert_eq!(row.revision, staged.unwrap().revision.next().unwrap());
                assert!(
                    matches!(row.entity, Entity::Run(run) if run.status == RunStatus::Cancelled)
                );
            } else {
                assert_eq!(offered_row, staged);
            }
            assert_eq!(
                view.get(EntityKind::Run, &prior.run).await.unwrap(),
                Some(old.run.clone())
            );
            eprintln!(
                "B2 fallback {status:?} {crossed_field}: writer entered for {}:{} while {}:{} remained held",
                offered.run, offered.epoch, live.run, live.epoch
            );
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FallbackBranch {
    Missing,
    Terminal,
    Unfinished,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FallbackIdentity {
    Run,
    Agent,
    Lineage,
    Epoch,
    Matched,
}

#[tokio::test]
async fn join_s3_i4_sqlite_fallback_missing() {
    check_fallback_guard("sqlite", FallbackBranch::Missing).await;
}

#[tokio::test]
async fn join_s3_i4_file_fallback_missing() {
    check_fallback_guard("file", FallbackBranch::Missing).await;
}

#[tokio::test]
async fn join_s3_i4_sqlite_fallback_terminal() {
    check_fallback_guard("sqlite", FallbackBranch::Terminal).await;
}

#[tokio::test]
async fn join_s3_i4_file_fallback_terminal() {
    check_fallback_guard("file", FallbackBranch::Terminal).await;
}

#[tokio::test]
async fn join_s3_i4_sqlite_fallback_unfinished() {
    check_fallback_guard("sqlite", FallbackBranch::Unfinished).await;
}

#[tokio::test]
async fn join_s3_i4_file_fallback_unfinished() {
    check_fallback_guard("file", FallbackBranch::Unfinished).await;
}

#[derive(Debug, PartialEq)]
struct FallbackRunRows {
    run: Option<orch_core::store::Record>,
    gaps: Vec<orch_core::store::events::EventGap>,
    events: Vec<orch_core::store::events::SequencedEvent>,
    usage: Option<orch_core::RunUsage>,
    result: Option<orch_core::store::finish::RunResult>,
}

#[derive(Debug, PartialEq)]
struct FallbackRows {
    fenced_run: FallbackRunRows,
    other_run: FallbackRunRows,
    leases: Vec<Lease>,
    agent_lease: Option<Lease>,
    task: orch_core::store::Record,
    agent: orch_core::store::Record,
    retry: Option<orch_core::store::retries::Retry>,
    totals: orch_core::store::finish::ProjectTotals,
    intents: Vec<orch_core::store::intents::Intent>,
}

impl FallbackRunRows {
    fn cancel(&mut self, finished_at: &str) {
        let row = self.run.as_mut().unwrap();
        let Entity::Run(run) = &mut row.entity else {
            panic!()
        };
        run.status = orch_domain::RunStatus::Cancelled;
        run.finished_at = Some(finished_at.into());
        run.error = Some("supervised process ended; finish requires recovery".into());
        run.error_kind = None;
        row.revision = row.revision.next().unwrap();
    }

    async fn read(view: &dyn ReadSnapshot, run: &str) -> Self {
        Self {
            run: view.get(EntityKind::Run, run).await.unwrap(),
            gaps: view.read_event_gaps(run).await.unwrap(),
            events: view.read_events(run, 0, 10).await.unwrap(),
            usage: view.read_run_usage(run).await.unwrap(),
            result: view.read_run_result(run).await.unwrap(),
        }
    }
}

impl FallbackRows {
    fn cancel_owner(&mut self, finished_at: &str) {
        let Entity::Task(task) = &mut self.task.entity else {
            panic!()
        };
        task.status = orch_domain::TaskStatus::Cancelled;
        finished_at.clone_into(&mut task.updated_at);
        self.task.revision = self.task.revision.next().unwrap();
        let Entity::Agent(agent) = &mut self.agent.entity else {
            panic!()
        };
        agent.status = orch_domain::AgentStatus::Idle;
        agent.current_task = None;
        self.agent.revision = self.agent.revision.next().unwrap();
        self.retry = None;
    }

    async fn read(storage: &dyn Storage, fence: &Lease, other_run: &str) -> Self {
        let view = storage.read(caller()).await.unwrap();
        let leases = view.read_leases().await.unwrap();
        assert_eq!(
            view.read_lease(&fence.task).await.unwrap(),
            leases.first().cloned()
        );
        Self {
            fenced_run: FallbackRunRows::read(view.as_ref(), &fence.run).await,
            other_run: FallbackRunRows::read(view.as_ref(), other_run).await,
            leases,
            agent_lease: view.read_agent_lease(&fence.agent).await.unwrap(),
            task: view
                .get(EntityKind::Task, &fence.task)
                .await
                .unwrap()
                .unwrap(),
            agent: view
                .get(EntityKind::Agent, &fence.agent)
                .await
                .unwrap()
                .unwrap(),
            retry: view.read_retry(&fence.task).await.unwrap(),
            totals: view.read_totals().await.unwrap(),
            intents: view.read_pending_intents(0, 10).await.unwrap(),
        }
    }
}

async fn fallback_lease(storage: &dyn Storage, task: &str) -> Lease {
    storage
        .read(caller())
        .await
        .unwrap()
        .read_lease(task)
        .await
        .unwrap()
        .unwrap()
}

async fn close_fallback_setup(
    storage: &Arc<dyn Storage>,
    original: &FinishRecord,
    other_run: &str,
    stale_epoch: bool,
) {
    use orch_core::store::finish::{FinishOutcome, FinishRefusal};
    use orch_domain::{AgentStatus, RunStatus, TaskStatus};

    let fence = fallback_lease(storage.as_ref(), &original.task).await;
    assert_eq!(fence.run, original.run);
    assert_eq!(fence.agent, original.agent);
    assert_eq!(fence.lineage, original.lineage);
    assert_eq!(fence.epoch, original.epoch);

    let before = FallbackRows::read(storage.as_ref(), &fence, other_run).await;
    assert_eq!(before.leases.as_slice(), std::slice::from_ref(&fence));
    assert_eq!(before.agent_lease.as_ref(), Some(&fence));
    let Entity::Run(run) = &before.fenced_run.run.as_ref().unwrap().entity else {
        panic!()
    };
    assert_eq!(run.status, RunStatus::Running);
    assert_eq!(run.attempt, original.policy.attempt);
    assert_eq!(run.task_id, fence.task);
    assert_eq!(run.agent_id, fence.agent);
    // The reap precondition is staged: no process was started or registered
    // for either allocation. The stored run is still unfinished at admission.
    assert!(run.pid.is_none() && run.process_start.is_none());
    let Entity::Task(task) = &before.task.entity else {
        panic!()
    };
    assert_eq!(task.status, TaskStatus::InProgress);
    assert_eq!(task.assignee.as_deref(), Some(fence.agent.as_str()));
    let Entity::Agent(agent) = &before.agent.entity else {
        panic!()
    };
    assert_eq!(agent.status, AgentStatus::Running);
    assert_eq!(agent.current_task.as_deref(), Some(fence.task.as_str()));

    let mut ended = original.clone();
    if stale_epoch {
        // R129 row 9: this token matches neither the allocation's epoch
        // nor its lease. Allocation bound both to the original epoch.
        ended.epoch = fence.epoch + 1;
        let refusal = WitnessWrites {
            inner: storage.clone(),
            executions: Default::default(),
        };
        assert!(matches!(
            super::finish_once(&refusal, caller(), ended.clone())
                .await
                .unwrap(),
            FinishOutcome::Refused(FinishRefusal::NotTheClaim)
        ));
        let arrivals = refusal.executions.load(SeqCst);
        assert_eq!(arrivals, 1, "row 9 refusal callback count");
        assert_eq!(
            FallbackRows::read(storage.as_ref(), &fence, other_run).await,
            before,
            "row 9 refusal must preserve all measured rows"
        );
        eprintln!("row 9 refusal: {arrivals} callback, no row effects");
    }

    let mut expected = before;
    expected.fenced_run.cancel(&ended.outcome.finished_at);
    if !stale_epoch {
        expected.leases.clear();
        expected.agent_lease = None;
        expected.cancel_owner(&ended.outcome.finished_at);
    }
    let setup = WitnessWrites {
        inner: storage.clone(),
        executions: Default::default(),
    };
    super::close_ended(&setup, caller(), ended).await.unwrap();
    let arrivals = setup.executions.load(SeqCst);
    assert_eq!(arrivals, 1, "terminal setup closure callback count");
    assert_eq!(
        FallbackRows::read(storage.as_ref(), &fence, other_run).await,
        expected,
        "terminal setup closure exact row effects"
    );
    if stale_epoch {
        // T22 diagnoses this writer-produced residual as damage.
        eprintln!(
            "row 9 setup closure: {arrivals} callback, only Run cancelled, exact fence retained"
        );
    } else {
        eprintln!(
            "old allocation closure: {arrivals} callback, Run and Task cancelled, Agent idle, fence released"
        );
    }
}

async fn check_fallback_guard(kind: &str, branch: FallbackBranch) {
    use crate::container::diagnostic_fixture::Fixture;
    use orch_core::store::{StorageExt, events::EventGap, leases::ClaimedRunOutcome};
    use orch_domain::{AgentStatus, RunStatus, TaskStatus};

    let cases: &[FallbackIdentity] = match branch {
        // R129 calls a lease that names a missing Run damage. The only
        // one-field crossing on an intact fixture is a different, absent Run.
        FallbackBranch::Missing => &[FallbackIdentity::Run],
        FallbackBranch::Terminal | FallbackBranch::Unfinished => &[
            FallbackIdentity::Run,
            FallbackIdentity::Agent,
            FallbackIdentity::Lineage,
            FallbackIdentity::Epoch,
            FallbackIdentity::Matched,
        ],
    };
    for &identity in cases {
        let fixture = Fixture::new(kind).await;
        let storage = fixture.storage.as_ref();
        let mut original = seed(storage).await;
        let mut other_run = "run_absent".to_owned();

        if identity == FallbackIdentity::Run && branch != FallbackBranch::Missing {
            let old_is_terminal = branch == FallbackBranch::Terminal;
            if old_is_terminal {
                // Close the old allocation normally before reactivating the
                // task and claiming a distinct attempt.
                close_fallback_setup(&fixture.storage, &original, &other_run, false).await;
            }
            let seed = original.clone();
            let now_ms = if old_is_terminal {
                1_767_225_602_000
            } else {
                10
            };
            let (replacement, attempt) = storage
                .transaction(caller(), Lane::Claims, move |unit| {
                    if !old_is_terminal {
                        unit.release_lease(&seed.task, &seed.lineage, seed.epoch)?;
                    }
                    let row = unit.get(EntityKind::Run, &seed.run)?.unwrap();
                    let Entity::Run(old) = row.entity else {
                        panic!()
                    };
                    let task_row = unit.get(EntityKind::Task, &seed.task)?.unwrap();
                    let Entity::Task(mut task) = task_row.entity else {
                        panic!()
                    };
                    let mut task_revision = task_row.revision;
                    if old_is_terminal {
                        assert_eq!(old.status, RunStatus::Cancelled);
                        assert_eq!(task.status, TaskStatus::Cancelled);
                        task.status = TaskStatus::Todo;
                        task.attempts = 0;
                        task.updated_at = orch_core::clock::iso_from_epoch_ms(now_ms);
                        task_revision = unit
                            .update(Entity::Task(task.clone()), task_revision)?
                            .revision;

                        let agent_row = unit.get(EntityKind::Agent, &seed.agent)?.unwrap();
                        let Entity::Agent(mut agent) = agent_row.entity else {
                            panic!()
                        };
                        assert_eq!(agent.status, AgentStatus::Idle);
                        assert_eq!(agent.current_task, None);
                        agent.status = AgentStatus::Running;
                        agent.current_task = Some(seed.task.clone());
                        unit.update(Entity::Agent(agent), agent_row.revision)?;
                    }

                    let mut run = orch_core::test_support::make_run();
                    run.id = "run_replacement".into();
                    run.task_id = seed.task;
                    run.agent_id = seed.agent;
                    let attempt = task.attempts + 1;
                    run.attempt = attempt;
                    run.status = RunStatus::Running;
                    if old_is_terminal {
                        run.started_at.clone_from(&task.updated_at);
                        assert!(run.started_at.as_str() > old.finished_at.as_deref().unwrap());
                    }
                    task.status = TaskStatus::InProgress;
                    task.attempts = attempt;
                    unit.update(Entity::Task(task), task_revision)?;
                    let ClaimedRunOutcome::Granted { lease, .. } =
                        unit.allocate_claimed_run(run, now_ms)?
                    else {
                        panic!("fixture did not allocate a single replacement");
                    };
                    Ok((lease, attempt))
                })
                .await
                .unwrap();
            assert!(replacement.epoch > original.epoch);
            other_run = original.run;
            original.run = replacement.run;
            original.epoch = replacement.epoch;
            original.policy.attempt = attempt;
            if old_is_terminal {
                original.policy.now_ms = now_ms + 1_000;
                original.outcome.finished_at =
                    orch_core::clock::iso_from_epoch_ms(original.policy.now_ms);
            }
            if let Some(retry) = &mut original.policy.retry {
                retry.next_attempt = original.policy.attempt + 1;
            }
        }
        if branch == FallbackBranch::Terminal {
            close_fallback_setup(&fixture.storage, &original, &other_run, true).await;
        }
        original.event_gaps = vec![(0, 2)];

        let fence = fallback_lease(storage, &original.task).await;
        let mut offered = original.clone();
        match identity {
            FallbackIdentity::Run => offered.run.clone_from(&other_run),
            FallbackIdentity::Agent => offered.agent = "other_agent".into(),
            FallbackIdentity::Lineage => offered.lineage = "earlier_fixture_lineage".into(),
            FallbackIdentity::Epoch => offered.epoch = fence.epoch + 1,
            FallbackIdentity::Matched => {}
        }
        let before = FallbackRows::read(storage, &fence, &other_run).await;
        assert_eq!(before.leases.as_slice(), std::slice::from_ref(&fence));
        assert_eq!(before.agent_lease.as_ref(), Some(&fence));
        assert_eq!(offered.task, fence.task);
        assert_eq!(offered.run != fence.run, identity == FallbackIdentity::Run);
        assert_eq!(
            offered.agent != fence.agent,
            identity == FallbackIdentity::Agent
        );
        assert_eq!(
            offered.lineage != fence.lineage,
            identity == FallbackIdentity::Lineage
        );
        assert_eq!(
            offered.epoch != fence.epoch,
            identity == FallbackIdentity::Epoch
        );
        assert_eq!(offered.project, caller().project);

        let mut expected = before;
        let target = if identity == FallbackIdentity::Run {
            &mut expected.other_run
        } else {
            &mut expected.fenced_run
        };
        let status = target.run.as_ref().map(|row| {
            let Entity::Run(run) = &row.entity else {
                panic!()
            };
            assert_eq!(run.id, offered.run);
            assert_eq!(run.task_id, fence.task);
            assert_eq!(run.agent_id, fence.agent);
            assert!(run.pid.is_none() && run.process_start.is_none());
            run.status
        });
        assert_eq!(
            status,
            match branch {
                FallbackBranch::Missing => None,
                FallbackBranch::Terminal => Some(RunStatus::Cancelled),
                FallbackBranch::Unfinished => Some(RunStatus::Running),
            }
        );
        assert!(target.gaps.is_empty());

        let matched = identity == FallbackIdentity::Matched;
        if matched {
            expected.leases.clear();
            expected.agent_lease = None;
            target.gaps.push(EventGap {
                after_seq: 0,
                dropped: 2,
            });
        }
        if branch == FallbackBranch::Unfinished {
            target.cancel(&offered.outcome.finished_at);
            if matched {
                expected.cancel_owner(&offered.outcome.finished_at);
            }
        }

        let writes = WitnessWrites {
            inner: fixture.storage.clone(),
            executions: Default::default(),
        };
        super::close_ended(&writes, caller(), offered)
            .await
            .unwrap();
        let arrivals = writes.executions.load(SeqCst);
        let actual = FallbackRows::read(storage, &fence, &other_run).await;
        if let Some(sql) = &fixture.sqlite {
            sql.close().await.unwrap();
        }
        eprintln!(
            "S3/I4 {kind} {branch:?} {identity:?}: writer arrivals={arrivals}, original fence {fence:?}, remaining leases {:?}",
            actual.leases
        );
        assert_eq!(
            arrivals, 1,
            "S3/I4 {branch:?} {identity:?}: writer arrival count"
        );
        assert_eq!(
            actual.leases, expected.leases,
            "S3/I4 {branch:?} {identity:?}: original fence"
        );
        assert_eq!(
            actual, expected,
            "S3/I4 {branch:?} {identity:?}: exact row effects"
        );
    }
}

#[tokio::test]
async fn join_aa2_sqlite_earlier_lineage_is_a_typed_refusal() {
    check_aa2_typed_refusal("sqlite").await;
}

#[tokio::test]
async fn join_aa2_file_earlier_lineage_is_a_typed_refusal() {
    check_aa2_typed_refusal("file").await;
}

async fn check_aa2_typed_refusal(kind: &str) {
    use orch_core::store::finish::{FinishOutcome, FinishRefusal};

    let fixture = crate::container::diagnostic_fixture::Fixture::new(kind).await;
    let original = seed(fixture.storage.as_ref()).await;
    let mut earlier = original.clone();
    earlier.lineage = "earlier-synthetic".into();
    let before = finish_footprint(fixture.storage.as_ref(), &original).await;
    let writes = WitnessWrites {
        inner: fixture.storage.clone(),
        executions: Default::default(),
    };
    let returned = super::finish_once(&writes, caller(), earlier)
        .await
        .unwrap();
    assert_eq!(writes.executions.load(SeqCst), 1);
    assert_eq!(
        finish_footprint(fixture.storage.as_ref(), &original).await,
        before
    );
    if let Some(sql) = fixture.sqlite {
        sql.close().await.unwrap();
    }
    eprintln!("AA2 {kind}: actual callback returned {returned:?}; durable footprint unchanged");
    assert_eq!(
        returned,
        FinishOutcome::Refused(FinishRefusal::EarlierLineage),
        "AA2 I5: typed refusal was classified as accepted"
    );
}
