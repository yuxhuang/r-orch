//! The disk-floor and dispatch-off decisions applied to the stored queue (R82,
//! R83). Inactive until the daemon owns the evaluator, probes and clock.
//!
//! Each subject is serialized from before the sighting through settlement.
//! Even a healthy observation that writes nothing participates in this order.
//! The store still compares the sighted row when applying a mutation because
//! acknowledgement and retention can change it independently of evaluation.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use async_trait::async_trait;
use orch_core::store::attention::{
    Attention, AttentionFacts, AttentionFilter, DiskSubject, MAX_ATTENTION_PAGE,
};
use orch_core::store::{
    Caller, CommitEvidence, Lane, Principal, ReadSnapshot, Result, Storage, StoreError,
};
use orch_domain::DomainError;
use tokio::sync::{Mutex as AsyncMutex, RwLock};
use tokio_util::sync::CancellationToken;

use super::{AttentionStep, WaitingWork, dispatch_off_step};
use crate::disk_floor::{FilesystemSpace, disk_floor_step};

/// One evaluator owned by the trusted caller for the lifetime of a store
/// generation. Share this instance across all attention evaluations. The
/// storage handle must remain bound to that generation. Before replacing or
/// restoring it, retire this evaluator and await its drain.
pub struct Evaluator {
    storage: Arc<dyn Storage>,
    principal: Principal,
    subjects: Mutex<HashMap<Subject, Weak<AsyncMutex<()>>>>,
    retired: CancellationToken,
    settling: Arc<RwLock<()>>,
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum Subject {
    DataDirectory,
    ProjectWorkspaces(String),
    Dispatch(String),
}

impl Subject {
    fn matches(&self, facts: &AttentionFacts) -> bool {
        match (self, facts) {
            (
                Self::DataDirectory,
                AttentionFacts::DiskFloor {
                    subject: DiskSubject::DataDirectory,
                    ..
                },
            ) => true,
            (
                Self::ProjectWorkspaces(project),
                AttentionFacts::DiskFloor {
                    subject: DiskSubject::ProjectWorkspaces { project: stored },
                    ..
                },
            ) => project == stored,
            (Self::Dispatch(_), AttentionFacts::DispatchOffWithWork { .. }) => true,
            _ => false,
        }
    }
}

impl Evaluator {
    pub fn new(storage: Arc<dyn Storage>, principal: Principal) -> Self {
        Self {
            storage,
            principal,
            subjects: Mutex::new(HashMap::new()),
            retired: CancellationToken::new(),
            settling: Arc::new(RwLock::new(())),
        }
    }

    /// Discard queued evaluations and unfinished observations. A write already
    /// executing may finish on this generation. Wait for it before replacement.
    pub async fn retire(&self) {
        self.retired.cancel();
        let _drained = self.settling.write().await;
    }

    /// Sample the filesystem and its observation time after sighting this subject.
    ///
    /// If storage refuses a stale sighting, the next call takes a new sighting
    /// and invokes a fresh sampler. The refused observation cannot be replayed.
    pub async fn disk_floor(
        &self,
        subject: DiskSubject,
        sample: impl AsyncFnOnce() -> Result<(FilesystemSpace, i64)>,
    ) -> Result<Option<Attention>> {
        let key = match &subject {
            DiskSubject::DataDirectory => Subject::DataDirectory,
            DiskSubject::ProjectWorkspaces { project } => {
                Subject::ProjectWorkspaces(project.clone())
            }
        };
        self.evaluate(key, async |open| {
            let (space, at) = sample().await?;
            Ok((disk_floor_step(&subject, space, open), at))
        })
        .await
    }

    /// Sample dispatch, eligible work and observation time after sighting the project.
    pub async fn dispatch_off(
        &self,
        project: &str,
        sample: impl AsyncFnOnce() -> Result<(bool, Option<WaitingWork>, i64)>,
    ) -> Result<Option<Attention>> {
        self.evaluate(Subject::Dispatch(project.into()), async |open| {
            let (enabled, waiting, at) = sample().await?;
            Ok((dispatch_off_step(enabled, waiting, open, at), at))
        })
        .await
    }

    fn subject_lock(&self, key: &Subject) -> Arc<AsyncMutex<()>> {
        let mut subjects = self
            .subjects
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        subjects.retain(|_, lock| lock.strong_count() != 0);
        if let Some(lock) = subjects.get(key).and_then(Weak::upgrade) {
            return lock;
        }
        let lock = Arc::new(AsyncMutex::new(()));
        subjects.insert(key.clone(), Arc::downgrade(&lock));
        lock
    }

    async fn evaluate(
        &self,
        subject: Subject,
        sample: impl AsyncFnOnce(bool) -> Result<(AttentionStep, i64)>,
    ) -> Result<Option<Attention>> {
        let lock = self.subject_lock(&subject);
        let caller = Caller {
            project: match &subject {
                Subject::Dispatch(project) => project.clone(),
                // Workspace disk items also belong to the daemon-wide queue.
                _ => String::new(),
            },
            principal: self.principal.clone(),
        };
        let (subject_guard, seen, step, at) = tokio::select! {
            biased;
            _ = self.retired.cancelled() => return Err(generation_retired()),
            result = async {
                let guard = lock.lock_owned().await;
                let seen = sight(self.storage.as_ref(), caller.clone(), &subject).await?;
                if self.retired.is_cancelled() {
                    return Err(generation_retired());
                }
                let (step, at) = sample(is_open(seen.as_ref())).await?;
                Ok::<_, StoreError>((guard, seen, step, at))
            } => result?,
        };
        if step == AttentionStep::Retain {
            return Ok(None);
        }

        let settlement = self.settling.clone().read_owned().await;
        if self.retired.is_cancelled() {
            return Err(generation_retired());
        }
        let storage = self.storage.clone();
        let retired = self.retired.clone();
        // The waiter can disappear after the backend accepted the write.
        // The owned task keeps both guards until the writer settles it.
        tokio::spawn(async move {
            let _settlement = settlement;
            let _subject = subject_guard;
            let observation = Observation { caller, subject, seen, step, at };
            let result = apply(storage.as_ref(), &observation, &retired).await;
            if matches!(&result, Err(StoreError::Backend(orch_core::Error::Domain(DomainError::Other(message)))) if message == "overloaded") {
                // Admission refused before running the callback. Keep the
                // subject while giving a busy writer one more opportunity.
                tokio::select! {
                    biased;
                    _ = retired.cancelled() => return Err(generation_retired()),
                    _ = tokio::time::sleep(Duration::from_millis(50)) => {},
                }
                return apply(storage.as_ref(), &observation, &retired).await;
            }
            result
        })
        .await
        .map_err(|error| orch_core::Error::other(format!("attention settlement stopped: {error}")))?
    }
}

impl Drop for Evaluator {
    fn drop(&mut self) {
        self.retired.cancel();
    }
}

fn generation_retired() -> StoreError {
    orch_core::Error::other("attention evaluator retired").into()
}

fn is_open(item: Option<&Attention>) -> bool {
    item.is_some_and(|row| row.resolution.is_none())
}

/// The newest item of one subject, open or resolved, in one snapshot.
async fn sight(
    storage: &dyn Storage,
    caller: Caller,
    subject: &Subject,
) -> Result<Option<Attention>> {
    let snapshot = storage.read(caller).await?;
    let (mut newest, mut after) = (None, None);
    loop {
        let page = snapshot
            .read_attention_page(AttentionFilter::All, after.as_ref(), MAX_ATTENTION_PAGE)
            .await?;
        // Pages ascend by id, so the last match is the newest.
        newest = page
            .items
            .into_iter()
            .rfind(|row| subject.matches(&row.facts))
            .or(newest);
        if page.next.is_none() {
            return Ok(newest);
        }
        after = page.next;
    }
}

#[derive(Clone)]
struct Observation {
    caller: Caller,
    subject: Subject,
    seen: Option<Attention>,
    step: AttentionStep,
    at: i64,
}

#[derive(Default)]
struct Applied(OnceLock<Option<Attention>>);

#[async_trait]
impl CommitEvidence for Applied {
    async fn committed(&self, snapshot: &dyn ReadSnapshot) -> Result<bool> {
        match self.0.get() {
            Some(Some(row)) => Ok(snapshot.read_attention(row.id).await?.as_ref() == Some(row)),
            Some(None) => Ok(true), // The callback completed without a mutation.
            None => Ok(false),
        }
    }
}

async fn apply(
    storage: &dyn Storage,
    observation: &Observation,
    generation: &CancellationToken,
) -> Result<Option<Attention>> {
    let Observation {
        caller,
        subject,
        seen,
        step,
        at,
    } = observation.clone();
    let applied = Arc::new(Applied::default());
    let staged = applied.clone();
    let generation = generation.clone();
    storage
        .write_daemon_owned(
            caller,
            Lane::Maintenance,
            Box::new(move |unit| {
                if generation.is_cancelled() {
                    return Err(generation_retired());
                }
                let row = match step {
                    AttentionStep::Open(facts) => {
                        let (mut newest, mut after) = (None, None);
                        loop {
                            let page = unit.attention_page(
                                AttentionFilter::All,
                                after.as_ref(),
                                MAX_ATTENTION_PAGE,
                            )?;
                            newest = page
                                .items
                                .into_iter()
                                .rfind(|row| subject.matches(&row.facts))
                                .or(newest);
                            if page.next.is_none() {
                                break;
                            }
                            after = page.next;
                        }
                        // By id only: acknowledging a resolved item is not news.
                        if newest.as_ref().map(|row| row.id) == seen.map(|row| row.id) {
                            Some(unit.open_attention(&facts, at)?)
                        } else if is_open(newest.as_ref()) {
                            None
                        } else {
                            return Err(StoreError::InvalidAttention(
                                "observation is out of date".into(),
                            ));
                        }
                    }
                    AttentionStep::Resolve(reason) => seen
                        .map(|row| unit.resolve_attention(row.id, row.revision, reason, at))
                        .transpose()?,
                    AttentionStep::Retain => None,
                };
                let _ = staged.0.set(row);
                Ok(())
            }),
            applied.clone(),
        )
        .await?;
    applied.0.get().cloned().ok_or_else(|| {
        orch_core::Error::other("writer returned without executing attention work").into()
    })
}
