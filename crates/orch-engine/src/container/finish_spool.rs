//! Concrete, inactive async finish-spool assembly. Construct once per locked
//! data directory; inject into the accepted lifecycle consumer, never the file
//! daemon. Keeping the data handle in every worker/selection retains its lock.
#![allow(
    dead_code,
    reason = "T12 consumer acceptance and T24 activation remain held"
)]
use std::sync::Arc;

use self::port::{FinishSpool, Result, SpoolError};
use super::finish_spool_infra::{DataDir, spool as disk};
use async_trait::async_trait;

struct Spool {
    disk: disk::FinishSpool,
    _data: Arc<DataDir>,
}

struct Selected {
    spool: Arc<Spool>,
    selected: disk::SelectedFinish,
    record: port::StoredFinish,
}

fn error(error: disk::SpoolError) -> SpoolError {
    match error {
        disk::SpoolError::Conflict => SpoolError::Conflict,
        disk::SpoolError::UnsupportedVersion => SpoolError::UnsupportedVersion,
        disk::SpoolError::InvalidRecord
        | disk::SpoolError::TooLarge
        | disk::SpoolError::InvalidBlob
        | disk::SpoolError::RecoveryRequired => SpoolError::Invalid,
        disk::SpoolError::Confined(_) | disk::SpoolError::Io(_) | disk::SpoolError::Unavailable => {
            SpoolError::Unavailable
        }
    }
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|_| SpoolError::Unavailable)?
}

pub(crate) async fn open(data: Arc<DataDir>) -> Result<Arc<dyn FinishSpool>> {
    blocking(move || {
        let disk = disk::FinishSpool::open(data.root()).map_err(error)?;
        Ok(Arc::new(Arc::new(Spool { disk, _data: data })) as Arc<dyn FinishSpool>)
    })
    .await
}

fn encode(finish: port::FinishRecord, blob: Option<disk::ErrorBlob>) -> disk::FinishRecordV2 {
    let policy = finish.policy;
    disk::FinishRecordV2 {
        project: finish.project,
        run: finish.run,
        task: finish.task,
        agent: finish.agent,
        lineage: finish.lineage,
        epoch: finish.epoch,
        status: finish.outcome.status,
        finished_at: finish.outcome.finished_at,
        result: finish.result,
        error: blob,
        error_kind: finish.outcome.error_kind,
        tokens: finish.outcome.tokens,
        usage: finish.usage.into(),
        last_event_number: finish.last_event_number,
        event_gaps: finish.event_gaps,
        policy: policy_to_disk(policy),
    }
}

fn policy_to_disk(policy: port::FinishPolicy) -> disk::FinishPolicy {
    disk::FinishPolicy {
        attempt: policy.attempt,
        max_attempts: policy.max_attempts,
        task_autonomous: policy.task_autonomous,
        remote_controlled: policy.remote_controlled,
        approval_policy: policy.approval_policy,
        completion_override: policy.completion_override,
        local_accounting: policy.local_accounting,
        runtime_ms: policy.runtime_ms,
        remove_workspace: policy.remove_workspace,
        now_ms: policy.now_ms,
        retry: policy.retry.map(|r| disk::RetryObservation {
            next_attempt: r.next_attempt,
            base_delay_ms: r.base_delay_ms,
            max_delay_ms: r.max_delay_ms,
            sampled_delay_ms: r.sampled_delay_ms,
            due_at_ms: r.due_at_ms,
        }),
    }
}

fn decode(
    spool: Arc<Spool>,
    selected: disk::SelectedFinish,
) -> Result<Arc<dyn port::SelectedFinish>> {
    let decision = match selected.finish() {
        disk::StoredFinish::V3(r) => Some(r.decision.clone()),
        _ => None,
    };
    let facts = match selected.finish() {
        disk::StoredFinish::V3(r) => disk::StoredFinish::V2(Box::new(r.facts.clone())),
        other => other.clone(),
    };
    let record = match &facts {
        disk::StoredFinish::Damaged => port::StoredFinish::Damaged,
        disk::StoredFinish::Legacy(r) => port::StoredFinish::Legacy {
            project: r.project.clone(),
            run: r.run.clone(),
            lineage: r.lineage.clone(),
            epoch: r.epoch,
        },
        disk::StoredFinish::V3(_) => unreachable!("normalized above"),
        disk::StoredFinish::V2(r) => {
            let p = &r.policy;
            port::StoredFinish::V2(Box::new(port::FinishRecord {
                project: r.project.clone(),
                run: r.run.clone(),
                task: r.task.clone(),
                agent: r.agent.clone(),
                lineage: r.lineage.clone(),
                epoch: r.epoch,
                outcome: orch_core::store::finish::RunOutcome {
                    status: r.status,
                    finished_at: r.finished_at.clone(),
                    error: r
                        .error
                        .as_ref()
                        .map(|blob| spool.disk.read_error(blob))
                        .transpose()
                        .map_err(error)?,
                    error_kind: r.error_kind,
                    tokens: r.tokens,
                },
                result: r.result.clone(),
                usage: r.usage.clone().into(),
                last_event_number: r.last_event_number,
                event_gaps: r.event_gaps.clone(),
                policy: port::FinishPolicy {
                    decision,
                    attempt: p.attempt,
                    max_attempts: p.max_attempts,
                    task_autonomous: p.task_autonomous,
                    remote_controlled: p.remote_controlled,
                    approval_policy: p.approval_policy,
                    completion_override: p.completion_override,
                    local_accounting: p.local_accounting,
                    runtime_ms: p.runtime_ms,
                    remove_workspace: p.remove_workspace,
                    now_ms: p.now_ms,
                    retry: p.retry.as_ref().map(|r| port::RetryObservation {
                        next_attempt: r.next_attempt,
                        base_delay_ms: r.base_delay_ms,
                        max_delay_ms: r.max_delay_ms,
                        sampled_delay_ms: r.sampled_delay_ms,
                        due_at_ms: r.due_at_ms,
                    }),
                },
            }))
        }
    };
    Ok(Arc::new(Selected {
        spool,
        selected,
        record,
    }) as Arc<dyn port::SelectedFinish>)
}

// The inner Arc is the filesystem worker's lifetime, independent of its waiter.
#[async_trait]
impl FinishSpool for Arc<Spool> {
    async fn persist(&self, finish: port::FinishRecord) -> Result<()> {
        let spool = self.clone();
        blocking(move || {
            let blob = finish
                .outcome
                .error
                .as_deref()
                .map(|text| spool.disk.write_error(text))
                .transpose()
                .map_err(error)?;
            let decision = finish.policy.decision.clone();
            let facts = encode(finish, blob);
            match decision {
                Some(decision) => spool
                    .disk
                    .write_v3(&disk::FinishRecordV3 { facts, decision }),
                None => spool.disk.write_checked(&facts),
            }
            .map_err(error)
        })
        .await
    }

    async fn select(&self) -> Result<port::Selection> {
        let spool = self.clone();
        blocking(move || {
            let selection = spool.disk.select().map_err(error)?;
            let selected = selection
                .selected
                .map(|selected| decode(spool.clone(), selected))
                .transpose()?;
            Ok(port::Selection {
                selected,
                unrecognized: selection.unrecognized,
            })
        })
        .await
    }
    async fn traverse(&self, cursor: &port::FinishTraversal) -> Result<port::TraversalStep> {
        let spool = self.clone();
        let cursor = cursor.clone();
        blocking(move || {
            let initial = disk::FinishTraversal::default();
            let cursor = cursor
                .state
                .as_ref()
                .map(|state| {
                    state
                        .downcast_ref::<disk::FinishTraversal>()
                        .ok_or(SpoolError::Invalid)
                })
                .transpose()?
                .unwrap_or(&initial);
            let step = spool.disk.traverse(cursor).map_err(error)?;
            Ok(port::TraversalStep {
                cursor: port::FinishTraversal {
                    state: Some(Arc::new(step.cursor)),
                },
                entry: step.entry.map(|entry| {
                    entry
                        .map_err(error)
                        .and_then(|selected| decode(spool.clone(), selected))
                }),
                pending: step.pending,
                unexamined: step.unexamined,
                unrecognized: step.unrecognized,
                changed: step.changed,
            })
        })
        .await
    }

    async fn select_exact(
        &self,
        finish: port::FinishRecord,
    ) -> Result<Option<Arc<dyn port::SelectedFinish>>> {
        let spool = self.clone();
        blocking(move || {
            // Compute the reference only. Lookup must never publish/retry bytes.
            let blob = finish.outcome.error.as_deref().map(|text| disk::ErrorBlob {
                hash: super::finish_spool_blob_hash::of(text.as_bytes()).to_string(),
                bytes: text.len() as u64,
            });
            let decision = finish.policy.decision.clone();
            let facts = encode(finish, blob);
            let selected = match decision {
                Some(decision) => spool
                    .disk
                    .select_exact_v3(&disk::FinishRecordV3 { facts, decision }),
                None => spool.disk.select_exact(&facts),
            };
            selected
                .map_err(error)?
                .map(|selected| decode(spool.clone(), selected))
                .transpose()
        })
        .await
    }
}

#[async_trait]
impl port::SelectedFinish for Selected {
    fn record(&self) -> &port::StoredFinish {
        &self.record
    }
    async fn acknowledge(&self) -> Result<()> {
        let spool = self.spool.clone();
        let selected = self.selected.clone();
        blocking(move || spool.disk.acknowledge(&selected).map_err(error)).await
    }
}

#[cfg(test)]
mod tests {
    use super::super::finish_spool_infra::{Holder, LockKind};
    use super::*;
    use crate::container::finish_spool::port::*;
    use orch_core::store::finish::RunOutcome;

    fn data(root: &tempfile::TempDir) -> Arc<DataDir> {
        Arc::new(
            DataDir::acquire(
                &root.path().join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .unwrap(),
        )
    }
    fn record() -> FinishRecord {
        FinishRecord {
            project: "p".into(),
            run: "r".into(),
            task: "t".into(),
            agent: "a".into(),
            lineage: "l".into(),
            epoch: 1,
            outcome: RunOutcome {
                status: orch_domain::RunStatus::Failed,
                finished_at: "synthetic".into(),
                error: Some("whole\0erroré".repeat(10000)),
                error_kind: Some(orch_domain::AdapterErrorKind::Unknown),
                tokens: None,
            },
            result: Some("independent summary".into()),
            usage: orch_core::RunUsage::default(),
            last_event_number: Some(5),
            event_gaps: vec![(2, 3)],
            policy: FinishPolicy {
                decision: None,
                attempt: 1,
                max_attempts: 3,
                task_autonomous: true,
                remote_controlled: false,
                approval_policy: None,
                completion_override: None,
                local_accounting: true,
                runtime_ms: 12,
                remove_workspace: false,
                now_ms: 17,
                retry: Some(RetryObservation {
                    next_attempt: 2,
                    base_delay_ms: 20,
                    max_delay_ms: 10,
                    sampled_delay_ms: 7,
                    due_at_ms: 24,
                }),
            },
        }
    }

    #[tokio::test]
    async fn traversal_bridge_passes_parked_v2_and_retires_committed_later_record() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let spool = open(data.clone()).await.unwrap();
        let a = record();
        let mut b = record();
        b.run = "later".into();
        spool.persist(a.clone()).await.unwrap();
        spool.persist(b.clone()).await.unwrap();
        let first = spool.traverse(&FinishTraversal::default()).await.unwrap();
        assert_eq!(first.pending, 2);
        assert_eq!(first.unexamined, 1);
        let first_record = first
            .entry
            .as_ref()
            .unwrap()
            .as_ref()
            .unwrap()
            .record()
            .clone();
        let second = spool.traverse(&first.cursor).await.unwrap();
        assert!(!second.exhausted());
        assert_eq!(second.unexamined, 0);
        assert_eq!(second.pending, 2);
        let StoredFinish::V2(later) = second.entry.as_ref().unwrap().as_ref().unwrap().record()
        else {
            panic!("v2")
        };
        assert_ne!(&first_record, &StoredFinish::V2(later.clone()));
        // This boundary uses a synthetic settled writer, not the full database
        // consumer: the registry awaits its disposition before exact retirement.
        #[derive(Default)]
        struct Writer(std::sync::Mutex<Vec<StoredFinish>>);
        #[async_trait::async_trait]
        impl ApplyFinish for Writer {
            async fn apply(&self, finish: &StoredFinish) -> Result<Disposition> {
                self.0.lock().unwrap().push(finish.clone());
                Ok(Disposition::Retain)
            }
        }
        let writer = Arc::new(Writer::default());
        let owner = ReplayOwner::default();
        assert_eq!(
            owner
                .replay_selected(
                    second.entry.as_ref().unwrap().as_ref().unwrap().clone(),
                    writer.clone(),
                    tokio_util::sync::CancellationToken::new()
                )
                .await,
            Ok(Disposition::Retain)
        );
        owner.shutdown().await.unwrap();
        let later = *later.clone();
        spool
            .select_exact(later.clone())
            .await
            .unwrap()
            .unwrap()
            .acknowledge()
            .await
            .unwrap();
        assert!(spool.select_exact(later.clone()).await.unwrap().is_none());
        assert_eq!(
            *writer.0.lock().unwrap(),
            vec![StoredFinish::V2(Box::new(later.clone()))]
        );
        let invalidated = spool.traverse(&second.cursor).await.unwrap();
        assert!(invalidated.changed);
        assert!(!invalidated.exhausted());
        assert_eq!(invalidated.pending, 1);
        drop(spool);
        let spool = open(data).await.unwrap();
        let remaining = spool.traverse(&FinishTraversal::default()).await.unwrap();
        assert!(!remaining.exhausted());
        assert_eq!(remaining.pending, 1);
        assert!(spool.traverse(&remaining.cursor).await.unwrap().exhausted());
        assert_eq!(remaining.entry.unwrap().unwrap().record(), &first_record);
    }

    fn finish_bytes(
        root: &tempfile::TempDir,
    ) -> std::collections::BTreeMap<std::ffi::OsString, Vec<u8>> {
        std::fs::read_dir(root.path().join("data/spool/finish"))
            .unwrap()
            .map(|e| {
                let e = e.unwrap();
                (e.file_name(), std::fs::read(e.path()).unwrap())
            })
            .collect()
    }

    #[tokio::test]
    async fn traversal_bridge_stable_backlog_exhausts_after_interruption_and_reopen() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let spool = open(data.clone()).await.unwrap();
        for n in 0..17 {
            let mut r = record();
            r.run = format!("run-{n}");
            spool.persist(r).await.unwrap();
        }
        std::fs::write(root.path().join("data/spool/finish/unknown"), b"keep").unwrap();
        let before = finish_bytes(&root);
        let mut cursor = FinishTraversal::default();
        for _ in 0..4 {
            cursor = spool.traverse(&cursor).await.unwrap().cursor;
        }
        drop(cursor);
        drop(spool);
        let spool = open(data).await.unwrap();
        let mut cursor = FinishTraversal::default();
        let mut seen = std::collections::BTreeSet::new();
        for n in 0..17 {
            let step = spool.traverse(&cursor).await.unwrap();
            assert_eq!(step.pending, 17);
            assert_eq!(step.unexamined, 16 - n);
            assert!(!step.exhausted());
            assert_eq!(step.unrecognized, vec![std::ffi::OsString::from("unknown")]);
            let entry = step.entry.unwrap().unwrap();
            let StoredFinish::V2(r) = entry.record() else {
                panic!("v2")
            };
            assert!(seen.insert(r.run.clone()));
            cursor = step.cursor;
        }
        let step = spool.traverse(&cursor).await.unwrap();
        assert!(step.entry.is_none());
        assert!(step.exhausted());
        assert_eq!(finish_bytes(&root), before);
    }

    #[tokio::test]
    async fn traversal_bridge_exact_lookup_and_ack_retain_same_length_replacement() {
        let root = tempfile::tempdir().unwrap();
        let spool = open(data(&root)).await.unwrap();
        let original = record();
        spool.persist(original.clone()).await.unwrap();
        let selected = spool
            .traverse(&FinishTraversal::default())
            .await
            .unwrap()
            .entry
            .unwrap()
            .unwrap();
        let replacement_root = tempfile::tempdir().unwrap();
        let replacement_spool = open(data(&replacement_root)).await.unwrap();
        let mut replacement = original.clone();
        replacement.result = Some("independent changed".into());
        // Equal encoded lengths make the digest check independently necessary.
        assert_eq!(
            original.result.as_ref().unwrap().len(),
            replacement.result.as_ref().unwrap().len()
        );
        replacement_spool
            .persist(replacement.clone())
            .await
            .unwrap();
        let file = disk::finish_file_name(&original.project, &original.run);
        let path = root.path().join("data/spool/finish").join(&file);
        let bytes =
            std::fs::read(replacement_root.path().join("data/spool/finish").join(file)).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().len(), bytes.len() as u64);
        std::fs::write(&path, &bytes).unwrap();
        assert!(matches!(
            spool.select_exact(original).await,
            Err(SpoolError::Conflict)
        ));
        assert_eq!(selected.acknowledge().await, Err(SpoolError::Conflict));
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        let matching = spool.select_exact(replacement).await.unwrap().unwrap();
        assert!(matches!(matching.record(), StoredFinish::V2(_)));
        // A matching token still grants no authority to auto-retire it.
        drop(matching);
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }

    #[tokio::test]
    async fn traversal_bridge_retains_unsupported_damaged_and_invalid_error_entries() {
        let root = tempfile::tempdir().unwrap();
        let spool = open(data(&root)).await.unwrap();
        let good = record();
        spool.persist(good.clone()).await.unwrap();
        for (run, bytes) in [
            (
                "future",
                [
                    br#"{"version":99,"tail":""#.as_slice(),
                    &vec![b'x'; 131_100],
                ]
                .concat(),
            ),
            ("indeterminate", vec![b' '; 131_100]),
            ("damaged", b"damaged".to_vec()),
        ] {
            let mut r = record();
            r.run = run.into();
            spool.persist(r).await.unwrap();
            std::fs::write(
                root.path()
                    .join("data/spool/finish")
                    .join(disk::finish_file_name("p", run)),
                bytes,
            )
            .unwrap();
        }
        let mut invalid = record();
        invalid.run = "invalid-error".into();
        invalid.outcome.error = Some("unique invalid error".into());
        spool.persist(invalid.clone()).await.unwrap();
        let hash = super::super::finish_spool_blob_hash::of(
            invalid.outcome.error.as_ref().unwrap().as_bytes(),
        );
        std::fs::write(
            root.path()
                .join("data/spool/error-blobs/objects")
                .join(hash.to_string()),
            b"damage",
        )
        .unwrap();
        let before = finish_bytes(&root);
        let mut cursor = FinishTraversal::default();
        let (mut unsupported, mut damaged, mut bad_error, mut valid) = (0, 0, 0, 0);
        for n in 0..5 {
            let step = spool.traverse(&cursor).await.unwrap();
            assert_eq!(step.pending, 5);
            assert_eq!(step.unexamined, 4 - n);
            match step.entry.unwrap() {
                Err(SpoolError::UnsupportedVersion) => unsupported += 1,
                Err(SpoolError::Invalid) => bad_error += 1,
                Ok(entry) => match entry.record() {
                    StoredFinish::Damaged => damaged += 1,
                    StoredFinish::V2(r) => {
                        assert_eq!(**r, good);
                        valid += 1;
                    }
                    _ => panic!("unexpected legacy"),
                },
                Err(e) => panic!("unexpected {e}"),
            }
            cursor = step.cursor;
        }
        assert_eq!((unsupported, damaged, bad_error, valid), (1, 1, 2, 1));
        let end = spool.traverse(&cursor).await.unwrap();
        assert!(end.exhausted());
        assert!(end.entry.is_none());
        assert_eq!(end.pending, 5);
        assert_eq!(finish_bytes(&root), before);
        assert!(matches!(
            spool.select_exact(invalid).await,
            Err(SpoolError::Invalid)
        ));
    }

    #[tokio::test]
    async fn traversal_bridge_inventory_changes_never_report_all_clear() {
        let root = tempfile::tempdir().unwrap();
        let spool = open(data(&root)).await.unwrap();
        let r = record();
        spool.persist(r.clone()).await.unwrap();
        let step = spool.traverse(&FinishTraversal::default()).await.unwrap();
        assert!(step.entry.is_some());
        assert!(!step.exhausted());
        let closing = spool.traverse(&step.cursor).await.unwrap();
        assert!(closing.entry.is_none());
        assert!(closing.exhausted());
        // Even an equivalent sanctioned write invalidates a live pass.
        spool.persist(r.clone()).await.unwrap();
        let changed = spool.traverse(&step.cursor).await.unwrap();
        assert!(changed.changed);
        assert!(!changed.exhausted());
        assert_eq!(changed.pending, 1);
        let step = spool.traverse(&FinishTraversal::default()).await.unwrap();
        let mut later = r.clone();
        later.run = "new-run".into();
        spool.persist(later).await.unwrap();
        let changed = spool.traverse(&step.cursor).await.unwrap();
        assert!(changed.changed);
        assert!(!changed.exhausted());
        assert_eq!(changed.pending, 2);
        assert_eq!(changed.unexamined, 1);
        let mut cursor = FinishTraversal::default();
        for _ in 0..2 {
            cursor = spool.traverse(&cursor).await.unwrap().cursor;
        }
        let hash =
            super::super::finish_spool_blob_hash::of(r.outcome.error.as_ref().unwrap().as_bytes());
        std::fs::write(
            root.path()
                .join("data/spool/error-blobs/objects")
                .join(hash.to_string()),
            b"edited",
        )
        .unwrap();
        let changed = spool.traverse(&cursor).await.unwrap();
        assert!(changed.changed);
        assert!(!changed.exhausted());
        assert_eq!(changed.pending, 2);
    }

    #[tokio::test]
    async fn traversal_bridge_closing_check_sees_a_record_after_the_last_entry() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let spool = open(data.clone()).await.unwrap();
        spool.persist(record()).await.unwrap();
        let last = spool.traverse(&FinishTraversal::default()).await.unwrap();
        assert!(last.entry.is_some());
        assert_eq!(last.unexamined, 0);
        assert!(!last.exhausted());
        // Written through another handle, so only the closing inventory check
        // can see it.
        let mut later = record();
        later.run = "new-run".into();
        open(data).await.unwrap().persist(later).await.unwrap();
        let closing = spool.traverse(&last.cursor).await.unwrap();
        assert!(closing.entry.is_none());
        assert!(closing.changed);
        assert!(!closing.exhausted());
        assert_eq!(closing.pending, 2);
        assert_eq!(closing.unexamined, 1);
    }

    #[tokio::test]
    async fn traversal_bridge_exact_lookup_never_publishes_error_or_record() {
        let root = tempfile::tempdir().unwrap();
        let spool = open(data(&root)).await.unwrap();
        assert!(spool.select_exact(record()).await.unwrap().is_none());
        assert!(finish_bytes(&root).is_empty());
        let objects = root.path().join("data/spool/error-blobs/objects");
        assert_eq!(std::fs::read_dir(&objects).unwrap().count(), 0);
        let original = record();
        spool.persist(original.clone()).await.unwrap();
        let before = finish_bytes(&root);
        let mut mismatch = original.clone();
        mismatch.outcome.error = Some("never publish me".into());
        assert!(matches!(
            spool.select_exact(mismatch).await,
            Err(SpoolError::Conflict)
        ));
        assert_eq!(finish_bytes(&root), before);
        assert_eq!(std::fs::read_dir(&objects).unwrap().count(), 1);
        let selected = spool.select_exact(original.clone()).await.unwrap().unwrap();
        // Simulate lost persistence response: settle/reconcile once, reopen, lookup,
        // durable acknowledgement and absence; no second persist/application.
        drop(selected);
        drop(spool);
        let reopened = open(data(&root)).await.unwrap();
        let selected = reopened
            .select_exact(original.clone())
            .await
            .unwrap()
            .unwrap();
        selected.acknowledge().await.unwrap();
        selected.acknowledge().await.unwrap();
        assert!(reopened.select_exact(original).await.unwrap().is_none());
        assert_eq!(std::fs::read_dir(objects).unwrap().count(), 1);
    }

    #[test]
    fn traversal_bridge_cancelled_blocking_result_preserves_input_and_records() {
        // A single blocking worker makes cancellation deterministic: actual bridge
        // I/O is queued, its async waiter is dropped, then the worker is released.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let root = tempfile::tempdir().unwrap();
            let spool = open(data(&root)).await.unwrap();
            spool.persist(record()).await.unwrap();
            let before = finish_bytes(&root);
            let cursor = FinishTraversal::default();
            let (entered, wait) = tokio::sync::oneshot::channel();
            let (release, gate) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                entered.send(()).unwrap();
                gate.recv().unwrap();
            });
            wait.await.unwrap();
            let mut future = Box::pin(spool.traverse(&cursor));
            assert!(matches!(
                futures::poll!(&mut future),
                std::task::Poll::Pending
            ));
            drop(future);
            release.send(()).unwrap();
            blocker.await.unwrap();
            // Sequential blocking work drains the queued traversal before reuse.
            let first = spool.traverse(&cursor).await.unwrap();
            let same = spool.traverse(&cursor).await.unwrap();
            assert_eq!(
                first.entry.unwrap().unwrap().record(),
                same.entry.unwrap().unwrap().record()
            );
            assert_eq!(finish_bytes(&root), before);
        });
    }

    #[tokio::test]
    async fn traversal_bridge_registered_selected_application_settles_after_cancellation() {
        let owner = Arc::new(ReplayOwner::default());
        let root = tempfile::tempdir().unwrap();
        let spool = open(data(&root)).await.unwrap();
        spool.persist(record()).await.unwrap();
        let step = spool.traverse(&FinishTraversal::default()).await.unwrap();
        let selected = step.entry.unwrap().unwrap();
        let apply = application(spool.clone(), Disposition::Acknowledge);
        let cancellation = tokio_util::sync::CancellationToken::new();
        let task_owner = owner.clone();
        let task_apply = apply.clone();
        let token = cancellation.clone();
        let waiter = tokio::spawn(async move {
            task_owner
                .replay_selected(selected, task_apply, token)
                .await
        });
        apply.entered.notified().await;
        cancellation.cancel();
        assert!(spool.select_exact(record()).await.unwrap().is_some());
        apply.release.notify_one();
        assert_eq!(waiter.await.unwrap(), Ok(Disposition::Retain));
        owner.shutdown().await.unwrap();
        assert!(spool.select_exact(record()).await.unwrap().is_some());
    }

    #[test]
    fn traversal_bridge_owned_publication_settles_before_exact_retirement() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let root = tempfile::tempdir().unwrap();
            let spool = open(data(&root)).await.unwrap();
            let r = record();
            let (entered, wait) = tokio::sync::oneshot::channel();
            let (release, gate) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                entered.send(()).unwrap();
                gate.recv().unwrap();
            });
            wait.await.unwrap();
            let publishing = spool.clone();
            let finish = r.clone();
            // The operation handle belongs to the lifecycle, independently of
            // its request waiter. Cancellation of this wait cannot forget I/O.
            let mut operation = tokio::spawn(async move { publishing.persist(finish).await });
            tokio::task::yield_now().await;
            {
                let mut waiter = Box::pin(async { (&mut operation).await });
                assert!(matches!(
                    futures::poll!(&mut waiter),
                    std::task::Poll::Pending
                ));
            }
            release.send(()).unwrap();
            blocker.await.unwrap();
            operation.await.unwrap().unwrap();
            // Model the lost publication response by reconciling from disk;
            // neither another publication nor another writer call is necessary.
            let selected = spool.select_exact(r.clone()).await.unwrap().unwrap();
            selected.acknowledge().await.unwrap();
            assert!(spool.select_exact(r).await.unwrap().is_none());
            assert!(finish_bytes(&root).is_empty());
        });
    }

    #[tokio::test(flavor = "current_thread")]
    async fn concrete_async_spool_roundtrips_and_conditionally_retires() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let spool = open(data.clone()).await.unwrap();
        let mut record = record();
        record.usage.tokens_input = Some(0);
        record.usage.model = Some(String::new());
        spool.persist(record.clone()).await.unwrap();
        spool.persist(record.clone()).await.unwrap();
        let selected = spool.select().await.unwrap().selected.unwrap();
        assert_eq!(
            selected.record(),
            &StoredFinish::V2(Box::new(record.clone()))
        );
        let mut other = record;
        other.outcome.error = Some("distinct complete error".into());
        assert_eq!(spool.persist(other).await, Err(SpoolError::Conflict));
        drop(selected);
        drop(spool);
        let spool = open(data).await.unwrap();
        let selected = spool.select().await.unwrap().selected.unwrap();
        selected.acknowledge().await.unwrap();
        selected.acknowledge().await.unwrap();
        assert!(spool.select().await.unwrap().selected.is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn filesystem_worker_does_not_block_the_executor() {
        let executor = std::thread::current().id();
        let (entered, wait) = tokio::sync::oneshot::channel();
        let (release, gate) = std::sync::mpsc::channel();
        let worker = tokio::spawn(blocking(move || {
            assert_ne!(executor, std::thread::current().id());
            entered.send(()).unwrap();
            gate.recv().unwrap();
            Ok(())
        }));
        wait.await.unwrap();
        // On this one-thread runtime this cannot run if I/O owns the executor.
        tokio::task::yield_now().await;
        release.send(()).unwrap();
        worker.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn selected_replacement_cannot_be_acknowledged() {
        let root = tempfile::tempdir().unwrap();
        let spool = open(data(&root)).await.unwrap();
        spool.persist(record()).await.unwrap();
        let selected = spool.select().await.unwrap().selected.unwrap();
        let path = root
            .path()
            .join("data/spool/finish")
            .join(disk::finish_file_name("p", "r"));
        std::fs::write(&path, b"replacement").unwrap();
        assert_eq!(selected.acknowledge().await, Err(SpoolError::Conflict));
        assert_eq!(std::fs::read(path).unwrap(), b"replacement");
    }

    #[tokio::test]
    async fn checked_error_damage_prevents_selection_and_preserves_record() {
        let root = tempfile::tempdir().unwrap();
        let spool = open(data(&root)).await.unwrap();
        spool.persist(record()).await.unwrap();
        let dir = root.path().join("data/spool/error-blobs/objects");
        let blob = std::fs::read_dir(dir)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        std::fs::write(blob, b"altered error").unwrap();
        assert!(matches!(spool.select().await, Err(SpoolError::Invalid)));
        assert_eq!(
            std::fs::read_dir(root.path().join("data/spool/finish"))
                .unwrap()
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn legacy_and_unknown_versions_are_never_filled_with_defaults() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let disk = disk::FinishSpool::open(data.root()).unwrap();
        let legacy = disk::FinishRecord {
            project: "p".into(),
            run: "r".into(),
            lineage: "old".into(),
            epoch: 1,
            status: orch_domain::RunStatus::Failed,
            finished_at: "then".into(),
            result: None,
            usage: None,
            last_event_number: None,
        };
        disk.write(&legacy).unwrap();
        let spool = open(data).await.unwrap();
        let selected = spool.select().await.unwrap().selected.unwrap();
        assert!(
            matches!(selected.record(), StoredFinish::Legacy { lineage, .. } if lineage == "old")
        );
        assert_eq!(spool.persist(record()).await, Err(SpoolError::Conflict));
        drop(selected); // An uncertain legacy recovery remains on disk.
        let path = root
            .path()
            .join("data/spool/finish")
            .join(disk::finish_file_name("p", "r"));
        std::fs::write(&path, br#"{"version":99}"#).unwrap();
        assert!(matches!(
            spool.select().await,
            Err(SpoolError::UnsupportedVersion)
        ));
        assert_eq!(std::fs::read(path).unwrap(), br#"{"version":99}"#);
    }

    struct Application {
        spool: Arc<dyn FinishSpool>,
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
        settled: tokio::sync::Notify,
        disposition: Disposition,
    }
    #[async_trait::async_trait]
    impl ApplyFinish for Application {
        async fn apply(&self, selected: &StoredFinish) -> Result<Disposition> {
            let StoredFinish::V2(record) = selected else {
                panic!("expected v2")
            };
            // Same spool, awaited from inside application: selection holds no lock.
            self.spool.persist(*record.clone()).await?;
            self.entered.notify_one();
            self.release.notified().await;
            self.settled.notify_one();
            Ok(self.disposition)
        }
    }
    fn application(spool: Arc<dyn FinishSpool>, disposition: Disposition) -> Arc<Application> {
        Arc::new(Application {
            spool,
            entered: Default::default(),
            release: Default::default(),
            settled: Default::default(),
            disposition,
        })
    }

    async fn replay_one(
        owner: Arc<ReplayOwner>,
        spool: Arc<dyn FinishSpool>,
        apply: Arc<dyn ApplyFinish>,
        cancellation: tokio_util::sync::CancellationToken,
    ) -> Result<Disposition> {
        owner.replay_one(spool, apply, cancellation).await
    }

    #[tokio::test]
    async fn replay_waits_for_settlement_and_retains_cancelled_application() {
        let owner = Arc::new(ReplayOwner::default());
        let root = tempfile::tempdir().unwrap();
        let spool = open(data(&root)).await.unwrap();
        spool.persist(record()).await.unwrap();
        let apply = application(spool.clone(), Disposition::Acknowledge);
        let cancellation = tokio_util::sync::CancellationToken::new();
        let waiter = tokio::spawn(replay_one(
            owner.clone(),
            spool.clone(),
            apply.clone(),
            cancellation.clone(),
        ));
        apply.entered.notified().await;
        cancellation.cancel();
        assert!(!waiter.is_finished());
        assert!(spool.select().await.unwrap().selected.is_some());
        apply.release.notify_one();
        assert_eq!(waiter.await.unwrap().unwrap(), Disposition::Retain);
        assert!(spool.select().await.unwrap().selected.is_some());
        // A subsequent authoritative reconciliation can retire the committed file.
        let next = application(spool.clone(), Disposition::Acknowledge);
        next.release.notify_one();
        assert_eq!(
            replay_one(
                owner.clone(),
                spool.clone(),
                next,
                tokio_util::sync::CancellationToken::new()
            )
            .await
            .unwrap(),
            Disposition::Acknowledge
        );
        assert!(spool.select().await.unwrap().selected.is_none());
        owner.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn dropping_waiter_leaves_settlement_owner_and_recovery_file_alive() {
        let owner = Arc::new(ReplayOwner::default());
        let root = tempfile::tempdir().unwrap();
        let spool = open(data(&root)).await.unwrap();
        spool.persist(record()).await.unwrap();
        let apply = application(spool.clone(), Disposition::Acknowledge);
        let waiter = tokio::spawn(replay_one(
            owner.clone(),
            spool.clone(),
            apply.clone(),
            tokio_util::sync::CancellationToken::new(),
        ));
        apply.entered.notified().await;
        waiter.abort();
        assert!(waiter.await.unwrap_err().is_cancelled());
        apply.release.notify_one();
        apply.settled.notified().await;
        assert!(spool.select().await.unwrap().selected.is_some());
        owner.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn retained_or_failed_application_never_retires_a_record() {
        let owner = Arc::new(ReplayOwner::default());
        struct Failure;
        #[async_trait::async_trait]
        impl ApplyFinish for Failure {
            async fn apply(&self, _: &StoredFinish) -> Result<Disposition> {
                Err(SpoolError::Unavailable)
            }
        }
        let root = tempfile::tempdir().unwrap();
        let spool = open(data(&root)).await.unwrap();
        spool.persist(record()).await.unwrap();
        let apply = application(spool.clone(), Disposition::Retain);
        apply.release.notify_one();
        assert_eq!(
            replay_one(
                owner.clone(),
                spool.clone(),
                apply,
                tokio_util::sync::CancellationToken::new()
            )
            .await
            .unwrap(),
            Disposition::Retain
        );
        assert_eq!(
            replay_one(
                owner.clone(),
                spool.clone(),
                Arc::new(Failure),
                tokio_util::sync::CancellationToken::new()
            )
            .await,
            Err(SpoolError::Unavailable)
        );
        assert!(spool.select().await.unwrap().selected.is_some());
        owner.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn shutdown_drains_settlement_retains_record_and_refuses_new_replay() {
        let owner = Arc::new(ReplayOwner::default());
        let root = tempfile::tempdir().unwrap();
        let spool = open(data(&root)).await.unwrap();
        spool.persist(record()).await.unwrap();
        let apply = application(spool.clone(), Disposition::Acknowledge);
        let original = tokio_util::sync::CancellationToken::new();
        let waiter = tokio::spawn(replay_one(
            owner.clone(),
            spool.clone(),
            apply.clone(),
            original.clone(),
        ));
        apply.entered.notified().await;
        waiter.abort();
        assert!(waiter.await.unwrap_err().is_cancelled());
        assert!(
            !original.is_cancelled(),
            "request drop cannot cancel a shared caller token"
        );
        let draining = owner.clone();
        let mut shutdown = tokio::spawn(async move { draining.shutdown().await });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(25), &mut shutdown)
                .await
                .is_err(),
            "shutdown must retain and await the admitted application"
        );
        apply.release.notify_one();
        shutdown.await.unwrap().unwrap();
        assert!(spool.select().await.unwrap().selected.is_some());
        assert_eq!(
            owner
                .replay_one(
                    spool.clone(),
                    apply,
                    tokio_util::sync::CancellationToken::new()
                )
                .await,
            Err(SpoolError::Unavailable)
        );
    }

    async fn panic_history_survives_replay_and_drain(drop_waiter: bool) {
        struct Panic {
            entered: tokio::sync::Notify,
            release: tokio::sync::Notify,
            finished: tokio_util::sync::CancellationToken,
        }
        #[async_trait::async_trait]
        impl ApplyFinish for Panic {
            async fn apply(&self, _: &StoredFinish) -> Result<Disposition> {
                let _finished = self.finished.clone().drop_guard();
                self.entered.notify_one();
                self.release.notified().await;
                panic!("synthetic callback panic")
            }
        }
        let owner = Arc::new(ReplayOwner::default());
        let root = tempfile::tempdir().unwrap();
        let spool = open(data(&root)).await.unwrap();
        spool.persist(record()).await.unwrap();
        let panic = Arc::new(Panic {
            entered: Default::default(),
            release: Default::default(),
            finished: Default::default(),
        });
        let waiter = tokio::spawn(replay_one(
            owner.clone(),
            spool.clone(),
            panic.clone(),
            tokio_util::sync::CancellationToken::new(),
        ));
        panic.entered.notified().await;
        if drop_waiter {
            waiter.abort();
            assert!(waiter.await.unwrap_err().is_cancelled());
            panic.release.notify_one();
            // These tests use a one-thread executor: unwind and task completion
            // finish in the same poll that signals this guard.
            panic.finished.cancelled().await;
        } else {
            panic.release.notify_one();
            assert_eq!(waiter.await.unwrap(), Err(SpoolError::Unavailable));
        }
        assert!(spool.select().await.unwrap().selected.is_some());
        // Reap the completed panic, then a successful retained replay. Neither
        // may erase the failure that shutdown must eventually report.
        let retained = application(spool.clone(), Disposition::Retain);
        retained.release.notify_one();
        assert_eq!(
            replay_one(
                owner.clone(),
                spool.clone(),
                retained,
                tokio_util::sync::CancellationToken::new(),
            )
            .await,
            Ok(Disposition::Retain)
        );
        let pending = application(spool.clone(), Disposition::Acknowledge);
        let waiter = tokio::spawn(replay_one(
            owner.clone(),
            spool.clone(),
            pending.clone(),
            tokio_util::sync::CancellationToken::new(),
        ));
        pending.entered.notified().await;
        let draining = owner.clone();
        let mut shutdown = tokio::spawn(async move { draining.shutdown().await });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(25), &mut shutdown)
                .await
                .is_err(),
            "prior failure must not bypass settlement"
        );
        assert!(spool.select().await.unwrap().selected.is_some());
        pending.release.notify_one();
        assert_eq!(waiter.await.unwrap(), Ok(Disposition::Retain));
        assert_eq!(shutdown.await.unwrap(), Err(SpoolError::Unavailable));
        assert!(spool.select().await.unwrap().selected.is_some());
        assert_eq!(owner.shutdown().await, Err(SpoolError::Unavailable));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn callback_panic_history_survives_subsequent_replay_and_final_drain() {
        panic_history_survives_replay_and_drain(false).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dropped_waiter_panic_history_survives_subsequent_replay_and_final_drain() {
        panic_history_survives_replay_and_drain(true).await;
    }

    #[tokio::test]
    async fn callback_panic_is_reported_and_retained_until_owned_shutdown() {
        struct Panic;
        #[async_trait::async_trait]
        impl ApplyFinish for Panic {
            async fn apply(&self, _: &StoredFinish) -> Result<Disposition> {
                panic!("synthetic callback panic")
            }
        }
        let owner = ReplayOwner::default();
        let root = tempfile::tempdir().unwrap();
        let spool = open(data(&root)).await.unwrap();
        spool.persist(record()).await.unwrap();
        assert_eq!(
            owner
                .replay_one(
                    spool.clone(),
                    Arc::new(Panic),
                    tokio_util::sync::CancellationToken::new()
                )
                .await,
            Err(SpoolError::Unavailable)
        );
        assert!(spool.select().await.unwrap().selected.is_some());
        assert_eq!(owner.shutdown().await, Err(SpoolError::Unavailable));
        assert_eq!(owner.shutdown().await, Err(SpoolError::Unavailable));
    }

    #[tokio::test]
    async fn all_seven_ids_preserve_canary_unknown_names_and_policy() {
        use std::os::unix::fs::MetadataExt;
        let root = tempfile::tempdir().unwrap();
        let canary = root.path().join("outside-canary");
        std::fs::write(&canary, b"outside").unwrap();
        let before = std::fs::metadata(&canary).unwrap();
        let spool = open(data(&root)).await.unwrap();
        let unknown = root.path().join("data/spool/finish/unrecognized");
        std::fs::write(&unknown, b"untouched").unwrap();
        for (project, run) in [
            ("prj_test1", "run_test1"),
            ("prj_test1", "../../../../outside-canary"),
            ("prj_test1", "/outside-canary"),
            ("prj_test1", "a\0b"),
            ("prj_test1", "a/b"),
            ("prj_test1", ".."),
            ("prj_test", "1run_test1"),
        ] {
            let mut record = record();
            record.project = project.into();
            record.run = run.into();
            record.policy.retry = Some(RetryObservation {
                next_attempt: 2,
                base_delay_ms: 100,
                max_delay_ms: 50,
                sampled_delay_ms: 43,
                due_at_ms: 123,
            });
            record.policy.completion_override = Some(orch_domain::TaskStatus::Review);
            record.usage.tokens_input = Some(0);
            record.usage.tokens_output = Some(17);
            record.usage.model = Some(String::new());
            record.usage.adapter_version = Some("synthetic".into());
            spool.persist(record.clone()).await.unwrap();
            let selected = spool.select().await.unwrap();
            assert_eq!(
                selected.unrecognized,
                vec![std::ffi::OsString::from("unrecognized")]
            );
            let selected = selected.selected.unwrap();
            assert_eq!(
                selected.record(),
                &StoredFinish::V2(Box::new(record.clone()))
            );
            let step = spool.traverse(&FinishTraversal::default()).await.unwrap();
            assert!(!step.exhausted());
            assert!(spool.traverse(&step.cursor).await.unwrap().exhausted());
            assert_eq!(step.pending, 1);
            assert_eq!(
                step.unrecognized,
                vec![std::ffi::OsString::from("unrecognized")]
            );
            assert_eq!(step.entry.unwrap().unwrap().record(), selected.record());
            let exact = spool.select_exact(record).await.unwrap().unwrap();
            assert_eq!(exact.record(), selected.record());
            exact.acknowledge().await.unwrap();
            selected.acknowledge().await.unwrap();
        }
        let after = std::fs::metadata(&canary).unwrap();
        assert_eq!(
            (
                before.ino(),
                before.mode(),
                before.len(),
                before.mtime(),
                before.ctime()
            ),
            (
                after.ino(),
                after.mode(),
                after.len(),
                after.mtime(),
                after.ctime()
            )
        );
        assert_eq!(std::fs::read(canary).unwrap(), b"outside");
        assert_eq!(std::fs::read(unknown).unwrap(), b"untouched");
    }
}

// Engine-private injectable contract; no filesystem capability leaves assembly.
pub(crate) mod port {
    //! Inactive T12 recovery seam. The container owns filesystem capabilities;
    //! the consumer owns fresh fenced evaluation and authoritative reconciliation.
    #![allow(
        dead_code,
        reason = "T12 consumer acceptance and T24 activation remain held"
    )]

    use std::ffi::OsString;
    use std::sync::Arc;

    pub(crate) use super::disk::{
        CriteriaObservation, CriteriaState, CriterionOutcome, DecisionContext,
    };
    use async_trait::async_trait;
    use orch_core::RunUsage;
    use orch_core::store::finish::RunOutcome;
    use orch_domain::{ApprovalPolicy, TaskStatus};
    use tokio_util::sync::CancellationToken;

    #[derive(Debug, Clone, PartialEq)]
    pub(crate) struct FinishRecord {
        pub project: String,
        pub run: String,
        pub task: String,
        pub agent: String,
        pub lineage: String,
        pub epoch: u64,
        pub outcome: RunOutcome,
        pub result: Option<String>,
        pub usage: RunUsage,
        pub last_event_number: Option<u64>,
        pub event_gaps: Vec<(u64, u64)>,
        pub policy: FinishPolicy,
    }

    impl FinishRecord {
        pub(crate) fn valid_decision(&self) -> bool {
            self.policy.decision.as_ref().is_none_or(|decision| {
                decision.valid(
                    self.outcome.status,
                    &super::policy_to_disk(self.policy.clone()),
                )
            })
        }
    }
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(crate) struct FinishPolicy {
        /// None is authentic historical v2 absence, never inferred from results.
        pub decision: Option<DecisionContext>,
        pub attempt: u32,
        pub max_attempts: u32,
        pub task_autonomous: bool,
        pub remote_controlled: bool,
        pub approval_policy: Option<ApprovalPolicy>,
        pub completion_override: Option<TaskStatus>,
        pub local_accounting: bool,
        pub runtime_ms: u64,
        pub remove_workspace: bool,
        pub now_ms: i64,
        pub retry: Option<RetryObservation>,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(crate) struct RetryObservation {
        pub next_attempt: u32,
        pub base_delay_ms: u64,
        pub max_delay_ms: u64,
        pub sampled_delay_ms: u64,
        pub due_at_ms: i64,
    }

    /// Legacy facts are deliberately opaque here. They cannot become a v2 record.
    /// Identity suffices to ask an authoritative reader for an independently
    /// provable already-settled/earlier-lineage disposition; uncertainty retains it.
    #[derive(Debug, Clone, PartialEq)]
    pub(crate) enum StoredFinish {
        /// Checked facts, with Some(decision) for v3 and authentic None for v2.
        V2(Box<FinishRecord>),
        Legacy {
            project: String,
            run: String,
            lineage: String,
            epoch: u64,
        },
        Damaged,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
    pub(crate) enum SpoolError {
        #[error("finish spool unavailable; retain recovery and suppress admission")]
        Unavailable,
        #[error("finish spool data invalid; retain recovery and suppress admission")]
        Invalid,
        #[error("finish spool conflict; retain recovery and suppress admission")]
        Conflict,
        #[error(
            "unsupported finish spool version; use a compatible recovery reader before admission"
        )]
        UnsupportedVersion,
    }

    pub(crate) type Result<T> = std::result::Result<T, SpoolError>;

    pub(crate) struct Selection {
        pub selected: Option<Arc<dyn SelectedFinish>>,
        pub unrecognized: Vec<OsString>,
    }

    /// Opaque immutable process-local cursor. Keep the input until disposition
    /// is recorded; restart after interruption, reopen or changed inventory.
    #[derive(Clone, Default)]
    pub(crate) struct FinishTraversal {
        pub(super) state: Option<Arc<dyn std::any::Any + Send + Sync>>,
    }

    pub(crate) struct TraversalStep {
        pub cursor: FinishTraversal,
        pub entry: Option<Result<Arc<dyn SelectedFinish>>>,
        /// All recognized current names, including retained and failed entries.
        pub pending: usize,
        pub unexamined: usize,
        pub unrecognized: Vec<OsString>,
        /// Sticky within a pass, including our own retirement/publication attempts.
        pub changed: bool,
    }
    impl TraversalStep {
        /// Stable examination only, reported by the step that ran the closing
        /// inventory check. Parked/error dispositions still govern claims.
        pub(crate) fn exhausted(&self) -> bool {
            self.entry.is_none() && !self.changed && self.unexamined == 0
        }
    }

    #[async_trait]
    pub(crate) trait SelectedFinish: Send + Sync {
        fn record(&self) -> &StoredFinish;
        /// Retire only after a permitted authoritative disposition. Implementations
        /// must compare exact selected identity and content under serialization.
        async fn acknowledge(&self) -> Result<()>;
    }

    #[async_trait]
    pub(crate) trait FinishSpool: Send + Sync {
        async fn persist(&self, finish: FinishRecord) -> Result<()>;
        /// Loads and verifies complete error bytes before handing anything to the
        /// fenced writer. Selection holds no filesystem mutex across application.
        async fn select(&self) -> Result<Selection>;
        /// At most one checked payload/error per step; no deletion or application.
        async fn traverse(&self, cursor: &FinishTraversal) -> Result<TraversalStep>;
        /// After publication and writer settlement/reconciliation, find only the
        /// unchanged expected content. Synced absence is not a future-write fence:
        /// the caller must own/drain publication before using it as final evidence.
        async fn select_exact(
            &self,
            finish: FinishRecord,
        ) -> Result<Option<Arc<dyn SelectedFinish>>>;
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Disposition {
        Retain,
        /// The consumer has settled/reconciled its writer and proven an R36/N5 or
        /// existing damaged-file disposition. This is not inferred from cancellation.
        Acknowledge,
    }

    #[async_trait]
    pub(crate) trait ApplyFinish: Send + Sync + 'static {
        /// Own admitted writer settlement through cancellation/CommitUnknown.
        async fn apply(&self, finish: &StoredFinish) -> Result<Disposition>;
    }

    /// Own replay workers independently of their request waiters. The lifecycle
    /// keeps this owner until shutdown has drained every admitted application.
    #[derive(Default)]
    pub(crate) struct ReplayOwner {
        workers: tokio::sync::Mutex<ReplayWorkers>,
        shutdown: CancellationToken,
    }

    #[derive(Default)]
    struct ReplayWorkers {
        tasks: tokio::task::JoinSet<()>,
        failed: bool,
    }

    impl ReplayOwner {
        /// Dropping this waiter cancels acknowledgement, not the registered
        /// application. Its worker stays owned until settlement or shutdown.
        pub(crate) async fn replay_one(
            &self,
            spool: Arc<dyn FinishSpool>,
            apply: Arc<dyn ApplyFinish>,
            cancellation: CancellationToken,
        ) -> Result<Disposition> {
            self.replay_selection(
                async move { Ok(spool.select().await?.selected) },
                apply,
                cancellation,
            )
            .await
        }

        /// Apply a checked traversal/exact token through the same settlement and
        /// shutdown owner as legacy selection. No filename authority is granted.
        pub(crate) async fn replay_selected(
            &self,
            selected: Arc<dyn SelectedFinish>,
            apply: Arc<dyn ApplyFinish>,
            cancellation: CancellationToken,
        ) -> Result<Disposition> {
            self.replay_selection(async move { Ok(Some(selected)) }, apply, cancellation)
                .await
        }

        async fn replay_selection(
            &self,
            selection: impl std::future::Future<Output = Result<Option<Arc<dyn SelectedFinish>>>>
            + Send
            + 'static,
            apply: Arc<dyn ApplyFinish>,
            cancellation: CancellationToken,
        ) -> Result<Disposition> {
            // Request cancellation must never cancel a shared caller token.
            let cancellation = cancellation.child_token();
            let guard = cancellation.clone().drop_guard();
            if self.shutdown.is_cancelled() {
                return Err(SpoolError::Unavailable);
            }
            let (send, receive) = tokio::sync::oneshot::channel();
            let mut workers = self.workers.lock().await;
            if self.shutdown.is_cancelled() {
                return Err(SpoolError::Unavailable);
            }
            while let Some(result) = workers.tasks.try_join_next() {
                workers.failed |= result.is_err();
            }
            let shutdown = self.shutdown.clone();
            workers.tasks.spawn(async move {
                let result = async {
                    let Some(selected) = selection.await? else {
                        return Ok(Disposition::Retain);
                    };
                    if cancellation.is_cancelled() || shutdown.is_cancelled() {
                        return Ok(Disposition::Retain);
                    }
                    let disposition = apply.apply(selected.record()).await?;
                    if cancellation.is_cancelled() || shutdown.is_cancelled() {
                        return Ok(Disposition::Retain);
                    }
                    if disposition == Disposition::Acknowledge {
                        selected.acknowledge().await?;
                    }
                    Ok(disposition)
                }
                .await;
                // A dropped waiter leaves recovery intact; the registered worker
                // still reaches settlement before its handle can be reaped.
                let _ = send.send(result);
            });
            drop(workers);
            let result = receive.await.map_err(|_| SpoolError::Unavailable)?;
            guard.disarm();
            result
        }

        /// Stop new replay and acknowledgement, then await every application.
        /// This holds the worker registry, never the filesystem spool mutex.
        /// A callback reentering replay after shutdown is refused before locking.
        pub(crate) async fn shutdown(&self) -> Result<()> {
            self.shutdown.cancel();
            let mut workers = self.workers.lock().await;
            while let Some(result) = workers.tasks.join_next().await {
                workers.failed |= result.is_err();
            }
            if workers.failed {
                Err(SpoolError::Unavailable)
            } else {
                Ok(())
            }
        }
    }
}
