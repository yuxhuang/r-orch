//! Attention records (R8, R81–R84, R131). No probes, timers or UI policy.
//!
//! A session with the reserved empty project names the daemon-wide table:
//! only `disk_floor` belongs there. A nonempty project names its local table:
//! `dispatch_off_with_work`, `stranded_lease` and `retry_diagnostic_deleted`
//! belong there. Project reads do not implicitly include daemon records. A
//! consumer showing daemon health must read the daemon scope explicitly as well;
//! two sessions are two snapshots.
//!
//! Like the other operational ports, this does not authorize. The dispatcher
//! permits only daemon opens/resolutions/expiry and local owner acknowledgements
//! (R54). Ack identity must come from `Caller.principal`, never request text.
//! No title, detail, remedy, author or resolution text is accepted as input.
//! Times are UTC milliseconds supplied by the daemon, never a clock read here.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use super::{Result, Revision, StoreError};

#[cfg(feature = "test-support")]
pub mod fake;

pub const MAX_ATTENTION_PAGE: usize = 1_000;
pub const MAX_ATTENTION_DELETE: usize = 1_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttentionKind {
    DiskFloor,
    DispatchOffWithWork,
    /// A released lease left a task or agent behind. No [`ResolutionReason`]
    /// applies: acknowledgement consumes the finding and it stays open.
    StrandedLease,
    /// A retry row was deleted before its diagnostic was proved readable. The
    /// owner's acknowledgement resolves it in the same write.
    RetryDiagnosticDeleted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Severity {
    Blocking,
    Warning,
}

/// A checked id is data, never a path or executable action.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DiskSubject {
    DataDirectory,
    ProjectWorkspaces { project: String },
}

/// A retry deletion fact names a task or a run by the id itself when it passes
/// [`check_id`] and is at most this many bytes long, otherwise by `sha256:` and
/// the lowercase hex digest of its bytes. So every fact fits its 512 bytes,
/// whatever ids were imported, and a reader that holds the id can still match it.
const MAX_REFERENCE_ID_BYTES: usize = 64;

/// Accepts exactly those two forms. A checked id has no `:`, so they never
/// collide. Displayed facts are checked again with this.
fn check_reference(reference: &str) -> Result<()> {
    let digest = reference.strip_prefix("sha256:").is_some_and(|hex| {
        hex.len() == 64 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    });
    if digest || (reference.len() <= MAX_REFERENCE_ID_BYTES && check_id(reference).is_ok()) {
        Ok(())
    } else {
        Err(StoreError::InvalidAttention(
            "invalid retry deletion reference".into(),
        ))
    }
}

/// The admitted write that deleted the retry row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetryDeletionRoute {
    StandaloneDue,
    LocalClaim,
    OutboundClaim,
    ExhaustionRoot,
    ExhaustionCascade,
    LiveFinish,
    RecoveredFinish,
}

impl RetryDeletionRoute {
    fn as_str(self) -> &'static str {
        match self {
            Self::StandaloneDue => "standalone_due",
            Self::LocalClaim => "local_claim",
            Self::OutboundClaim => "outbound_claim",
            Self::ExhaustionRoot => "exhaustion_root",
            Self::ExhaustionCascade => "exhaustion_cascade",
            Self::LiveFinish => "live_finish",
            Self::RecoveredFinish => "recovered_finish",
        }
    }
}

/// How the retry wait bore on the deletion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeadlineGate {
    /// The claim applied the wait and the deadline had passed.
    Elapsed,
    /// A claim that does not wait: an automatic `todo` or an explicit override.
    Bypassed,
    /// Exhaustion and finish have no wait.
    NotApplicable,
}

/// Why a deleted diagnostic was not proved readable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiagnosticClass {
    /// A demonstrated defect in the stored value.
    Damaged,
    /// The text is in blob objects, which classification never opens.
    UnverifiedExternal,
    /// The stored value is past the inline proof's bound.
    UnverifiedBudget,
    /// The value names a format version this binary does not read.
    UnverifiedRepresentation,
}

impl DiagnosticClass {
    fn as_str(self) -> &'static str {
        match self {
            Self::Damaged => "damaged",
            Self::UnverifiedExternal => "unverified_external",
            Self::UnverifiedBudget => "unverified_budget",
            Self::UnverifiedRepresentation => "unverified_representation",
        }
    }
}

/// The unit that deleted the row. Ids are references: a short checked id or its
/// digest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RetryOperation {
    /// The reservation that took the task.
    Claim {
        run: String,
        attempt: u32,
        epoch: u64,
    },
    /// `root_revision` is the revision the failing write consumed. `position`
    /// and `count` number this unit's reports, from 1, in traversal order.
    Exhaustion {
        root: String,
        root_revision: u64,
        position: u32,
        count: u32,
    },
    /// The Run the finish closed, and its lease epoch when it held one.
    Finish {
        run: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        epoch: Option<u64>,
    },
}

/// The only variable item content admitted in 1.1.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AttentionFacts {
    DiskFloor {
        subject: DiskSubject,
        free_bytes: u64,
        floor_bytes: u64,
    },
    DispatchOffWithWork {
        waiting_tasks: u64,
        oldest_waiting_at: i64,
    },
    /// `(lineage, epoch)` is the released lease's generation. At least one of
    /// the two flags is set. The preserved run names the agent.
    StrandedLease {
        run: String,
        task: String,
        lineage: String,
        epoch: u64,
        task_in_progress: bool,
        agent_busy: bool,
    },
    /// `task` and the ids in `operation` are references, as [`RetryOperation`].
    /// `due_at` is the deleted row's deadline. No diagnostic text, object name,
    /// backend text, token, request key or caller field is ever stored.
    RetryDiagnosticDeleted {
        task: String,
        route: RetryDeletionRoute,
        due_at: i64,
        gate: DeadlineGate,
        class: DiagnosticClass,
        operation: RetryOperation,
    },
}

/// Route, gate and operation must describe one write.
fn check_deletion(
    route: RetryDeletionRoute,
    due_at: i64,
    gate: DeadlineGate,
    task: &str,
    operation: &RetryOperation,
    at: i64,
) -> Result<()> {
    use RetryDeletionRoute as Route;
    let positive = |n: u64| (1..=i64::MAX as u64).contains(&n);
    let gate_fits = match route {
        Route::StandaloneDue => gate == DeadlineGate::Elapsed,
        Route::LocalClaim | Route::OutboundClaim => gate != DeadlineGate::NotApplicable,
        Route::ExhaustionRoot
        | Route::ExhaustionCascade
        | Route::LiveFinish
        | Route::RecoveredFinish => gate == DeadlineGate::NotApplicable,
    };
    let operation_fits = match (route, operation) {
        (
            Route::StandaloneDue | Route::LocalClaim | Route::OutboundClaim,
            RetryOperation::Claim {
                run,
                attempt,
                epoch,
            },
        ) => {
            check_reference(run)?;
            *attempt > 0 && positive(*epoch)
        }
        (
            Route::ExhaustionRoot | Route::ExhaustionCascade,
            RetryOperation::Exhaustion {
                root,
                root_revision,
                position,
                count,
            },
        ) => {
            check_reference(root)?;
            (root == task) == (route == Route::ExhaustionRoot)
                && positive(*root_revision)
                && (1..=*count).contains(position)
        }
        (Route::LiveFinish | Route::RecoveredFinish, RetryOperation::Finish { run, epoch }) => {
            check_reference(run)?;
            epoch.is_none_or(positive)
        }
        _ => false,
    };
    if due_at < 0 || (gate == DeadlineGate::Elapsed && due_at > at) || !gate_fits || !operation_fits
    {
        return Err(StoreError::InvalidAttention(
            "invalid retry deletion route, gate or operation".into(),
        ));
    }
    Ok(())
}

pub fn check_id(id: &str) -> Result<()> {
    if id.is_empty()
        || id.len() > 128
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(StoreError::InvalidAttention("invalid diagnostic id".into()));
    }
    Ok(())
}

pub fn check_time(at: i64) -> Result<()> {
    if at < 0 {
        Err(StoreError::InvalidAttention(
            "time is before the epoch".into(),
        ))
    } else {
        Ok(())
    }
}

impl AttentionFacts {
    pub fn kind(&self) -> AttentionKind {
        match self {
            Self::DiskFloor { .. } => AttentionKind::DiskFloor,
            Self::DispatchOffWithWork { .. } => AttentionKind::DispatchOffWithWork,
            Self::StrandedLease { .. } => AttentionKind::StrandedLease,
            Self::RetryDiagnosticDeleted { .. } => AttentionKind::RetryDiagnosticDeleted,
        }
    }

    /// Checks scope and facts before even a duplicate-open lookup.
    pub fn validate(&self, project: &str, at: i64) -> Result<()> {
        check_time(at)?;
        match self {
            Self::DiskFloor {
                subject,
                free_bytes,
                floor_bytes,
            } => {
                if !project.is_empty()
                    || *floor_bytes == 0
                    || free_bytes >= floor_bytes
                    || *floor_bytes > i64::MAX as u64
                {
                    return Err(StoreError::InvalidAttention(
                        "invalid disk-floor scope or sizes".into(),
                    ));
                }
                if let DiskSubject::ProjectWorkspaces { project } = subject {
                    check_id(project)?;
                }
            }
            Self::DispatchOffWithWork {
                waiting_tasks,
                oldest_waiting_at,
            } => {
                if project.is_empty()
                    || *waiting_tasks == 0
                    || *waiting_tasks > i64::MAX as u64
                    || *oldest_waiting_at < 0
                    || *oldest_waiting_at > at
                {
                    return Err(StoreError::InvalidAttention(
                        "invalid dispatch scope, count or time".into(),
                    ));
                }
            }
            Self::StrandedLease {
                run,
                task,
                lineage,
                epoch,
                task_in_progress,
                agent_busy,
            } => {
                check_id(run)?;
                check_id(task)?;
                if project.is_empty()
                    || lineage.len() != 32
                    || !lineage
                        .bytes()
                        .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
                    || *epoch == 0
                    || *epoch > i64::MAX as u64
                    || !(*task_in_progress || *agent_busy)
                {
                    return Err(StoreError::InvalidAttention(
                        "invalid stranded-lease scope, generation or flags".into(),
                    ));
                }
            }
            Self::RetryDiagnosticDeleted {
                task,
                route,
                due_at,
                gate,
                class: _,
                operation,
            } => {
                if project.is_empty() {
                    return Err(StoreError::InvalidAttention(
                        "invalid retry deletion scope".into(),
                    ));
                }
                check_reference(task)?;
                check_deletion(*route, *due_at, *gate, task, operation, at)?;
            }
        }
        Ok(())
    }

    /// Stable uniqueness key within kind and scope, matching the schema index.
    pub fn subject_id(&self) -> String {
        match self {
            Self::DiskFloor {
                subject: DiskSubject::DataDirectory,
                ..
            } => "data_directory".into(),
            Self::DiskFloor {
                subject: DiskSubject::ProjectWorkspaces { project },
                ..
            } => format!("workspaces_{project}"),
            Self::DispatchOffWithWork { .. } => "dispatch".into(),
            Self::StrandedLease { run, .. } => run.clone(),
            // Route, task and operation. An exhaustion group's position and
            // count are left out. No part holds a `:` except a digest, whose
            // form is fixed, so different operations never meet.
            Self::RetryDiagnosticDeleted {
                task,
                route,
                operation,
                ..
            } => {
                let route = route.as_str();
                match operation {
                    RetryOperation::Claim {
                        run,
                        attempt,
                        epoch,
                    } => format!("{route}:{task}:{run}:{attempt}:{epoch}"),
                    RetryOperation::Exhaustion {
                        root,
                        root_revision,
                        ..
                    } => format!("{route}:{task}:{root}:{root_revision}"),
                    RetryOperation::Finish { run, epoch } => match epoch {
                        Some(epoch) => format!("{route}:{task}:{run}:{epoch}"),
                        None => format!("{route}:{task}:{run}"),
                    },
                }
            }
        }
    }

    pub fn severity(&self) -> Severity {
        match self {
            Self::DiskFloor { .. } => Severity::Blocking,
            Self::DispatchOffWithWork { .. }
            | Self::StrandedLease { .. }
            | Self::RetryDiagnosticDeleted { .. } => Severity::Warning,
        }
    }

    pub fn title(&self) -> &'static str {
        match self {
            Self::DiskFloor { .. } => "Free disk space is below the floor",
            Self::DispatchOffWithWork { .. } => "Dispatch is off with work waiting",
            Self::StrandedLease { .. } => "A released lease left stranded work",
            Self::RetryDiagnosticDeleted { .. } => "A retry diagnostic was deleted unverified",
        }
    }

    /// Fixed prose plus typed daemon facts, with ids rechecked before display.
    pub fn detail(&self) -> Result<String> {
        self.remedy()?;
        Ok(match self {
            Self::DiskFloor {
                subject,
                free_bytes,
                floor_bytes,
            } => {
                let subject = match subject {
                    DiskSubject::DataDirectory => "data directory".into(),
                    DiskSubject::ProjectWorkspaces { project } => {
                        format!("workspaces of project {project}")
                    }
                };
                format!(
                    "The filesystem for {subject} has {free_bytes} free bytes; the floor is {floor_bytes} bytes."
                )
            }
            Self::DispatchOffWithWork {
                waiting_tasks,
                oldest_waiting_at,
            } => format!(
                "Dispatch is off with {waiting_tasks} tasks waiting; the oldest has waited since UTC millisecond {oldest_waiting_at}."
            ),
            Self::StrandedLease {
                run,
                task,
                epoch,
                task_in_progress,
                agent_busy,
                ..
            } => {
                let left = match (task_in_progress, agent_busy) {
                    (true, true) => "the task in progress and the run's agent busy",
                    (true, false) => "the task in progress",
                    (false, _) => "the run's agent busy",
                };
                format!("Releasing lease epoch {epoch} of run {run} on task {task} left {left}.")
            }
            Self::RetryDiagnosticDeleted {
                task, route, class, ..
            } => format!(
                "Route {} deleted the retry of task {task} with diagnostic class {}.",
                route.as_str(),
                class.as_str()
            ),
        })
    }

    /// Rechecks ids at display time as required by R131, including loaded data.
    pub fn remedy(&self) -> Result<&'static str> {
        if let Self::DiskFloor {
            subject: DiskSubject::ProjectWorkspaces { project },
            ..
        } = self
        {
            check_id(project)?;
        }
        if let Self::StrandedLease { run, task, .. } = self {
            check_id(run)?;
            check_id(task)?;
        }
        if let Self::RetryDiagnosticDeleted {
            task, operation, ..
        } = self
        {
            check_reference(task)?;
            check_reference(match operation {
                RetryOperation::Claim { run, .. } | RetryOperation::Finish { run, .. } => run,
                RetryOperation::Exhaustion { root, .. } => root,
            })?;
        }
        Ok(match self {
            Self::DiskFloor { .. } => "Free disk space on the affected filesystem.",
            Self::DispatchOffWithWork { .. } => "Enable dispatch or remove the waiting work.",
            Self::StrandedLease { .. } => {
                "Inspect the run and its task, then acknowledge this item."
            }
            Self::RetryDiagnosticDeleted { .. } => {
                "Check the task's earlier failure in its runs, then acknowledge this item."
            }
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Acknowledgement {
    pub identity: String,
    pub at: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResolutionReason {
    DiskSpaceRecovered,
    DispatchEnabled,
    NoDispatchableWork,
    /// Written only by the owner's acknowledgement of a retry deletion.
    Acknowledged,
}

impl ResolutionReason {
    /// The check for a resolution the daemon asks for. It refuses
    /// `Acknowledged` for every kind: only the owner's acknowledgement writes
    /// that reason, and each backend checks a stored one against it.
    pub fn validate(self, kind: AttentionKind) -> Result<()> {
        if matches!(
            (self, kind),
            (Self::DiskSpaceRecovered, AttentionKind::DiskFloor)
                | (
                    Self::DispatchEnabled | Self::NoDispatchableWork,
                    AttentionKind::DispatchOffWithWork
                )
        ) {
            Ok(())
        } else {
            Err(StoreError::InvalidAttention(
                "resolution does not match kind".into(),
            ))
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Resolution {
    pub reason: ResolutionReason,
    pub at: i64,
}

/// The id is the decimal TEXT schema id; allocation is monotonic per scope,
/// never reused after retention. Authorship is always the daemon and resolution
/// is always by the daemon, so neither is caller-supplied mutable data.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Attention {
    pub id: u64,
    pub facts: AttentionFacts,
    pub opened_at: i64,
    pub acknowledgement: Option<Acknowledgement>,
    pub resolution: Option<Resolution>,
    pub revision: Revision,
}

impl Attention {
    pub fn check_transition_time(&self, at: i64) -> Result<()> {
        check_time(at)?;
        let last = self
            .opened_at
            .max(self.acknowledgement.as_ref().map_or(0, |a| a.at))
            .max(self.resolution.as_ref().map_or(0, |r| r.at));
        if at < last {
            return Err(StoreError::InvalidAttention(
                "transition time moved backwards".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttentionFilter {
    All,
    Open,
    Resolved,
}

impl AttentionFilter {
    pub fn matches(self, row: &Attention) -> bool {
        match self {
            Self::All => true,
            Self::Open => row.resolution.is_none(),
            Self::Resolved => row.resolution.is_some(),
        }
    }
}

/// A last-id cursor, bound to scope and filter. It retains no snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttentionCursor {
    project: String,
    filter: AttentionFilter,
    after: u64,
}

impl AttentionCursor {
    pub fn after(project: &str, filter: AttentionFilter, id: u64) -> Self {
        Self {
            project: project.into(),
            filter,
            after: id,
        }
    }
    pub fn check(&self, project: &str, filter: AttentionFilter) -> Result<u64> {
        if self.project != project || self.filter != filter {
            return Err(StoreError::InvalidCursor);
        }
        Ok(self.after)
    }
}

pub struct AttentionPage {
    pub items: Vec<Attention>,
    pub next: Option<AttentionCursor>,
}

pub fn check_limit(limit: usize) -> Result<()> {
    if (1..=MAX_ATTENTION_PAGE).contains(&limit) {
        Ok(())
    } else {
        Err(StoreError::InvalidAttention(
            "limit must be in 1..=1000".into(),
        ))
    }
}

#[async_trait]
pub trait AttentionRead: Send + Sync {
    async fn read_attention(&self, id: u64) -> Result<Option<Attention>>;
    /// Ascending id; page repeatedly to enumerate the whole snapshot.
    async fn read_attention_page(
        &self,
        filter: AttentionFilter,
        after: Option<&AttentionCursor>,
        limit: usize,
    ) -> Result<AttentionPage>;
}

pub trait AttentionWrite {
    fn get_attention(&self, id: u64) -> Result<Option<Attention>>;
    fn attention_page(
        &self,
        filter: AttentionFilter,
        after: Option<&AttentionCursor>,
        limit: usize,
    ) -> Result<AttentionPage>;
    /// Returns an existing open row unchanged (including its facts and revision).
    /// A retry deletion is the exception: an open row with its subject refuses
    /// the insert, so the unit that would lose a report fails whole.
    fn open_attention(&mut self, facts: &AttentionFacts, at: i64) -> Result<Attention>;
    /// First acknowledgement wins; a current-revision repeat is a no-op. For a
    /// retry deletion the same write resolves it as
    /// [`ResolutionReason::Acknowledged`].
    fn ack_attention(&mut self, id: u64, expected: Revision, at: i64) -> Result<Attention>;
    /// A current-revision repeat on a resolved row is a no-op.
    fn resolve_attention(
        &mut self,
        id: u64,
        expected: Revision,
        reason: ResolutionReason,
        at: i64,
    ) -> Result<Attention>;
    /// Deletes at most 1000 resolved rows with resolved_at < cutoff, in id order.
    /// Open and merely acknowledged rows are never removed. Caller computes
    /// cutoff from the configured retention; equality is retained.
    fn expire_attention(&mut self, cutoff: i64, limit: usize) -> Result<usize>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    const LINEAGE: &str = "0123456789abcdef0123456789abcdef";

    fn stranded() -> AttentionFacts {
        AttentionFacts::StrandedLease {
            run: "run_1".into(),
            task: "tsk_1".into(),
            lineage: LINEAGE.into(),
            epoch: 7,
            task_in_progress: true,
            agent_busy: true,
        }
    }

    fn with(edit: impl FnOnce(&mut Value)) -> AttentionFacts {
        let mut value = serde_json::to_value(stranded()).unwrap();
        edit(&mut value);
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn stranded_lease_is_a_project_warning_keyed_by_run_with_fixed_text() {
        let facts = stranded();
        facts.validate("p1", 0).unwrap();
        assert_eq!(facts.kind(), AttentionKind::StrandedLease);
        assert_eq!(facts.subject_id(), "run_1");
        assert_eq!(facts.severity(), Severity::Warning);
        assert_eq!(facts.title(), "A released lease left stranded work");
        assert_eq!(
            facts.remedy().unwrap(),
            "Inspect the run and its task, then acknowledge this item."
        );
        assert_eq!(
            serde_json::to_value(&facts).unwrap(),
            json!({
                "kind": "stranded_lease",
                "run": "run_1",
                "task": "tsk_1",
                "lineage": LINEAGE,
                "epoch": 7,
                "task_in_progress": true,
                "agent_busy": true,
            })
        );
    }

    #[test]
    fn stranded_lease_detail_names_what_was_left() {
        for (task_in_progress, agent_busy, left) in [
            (true, true, "the task in progress and the run's agent busy"),
            (true, false, "the task in progress"),
            (false, true, "the run's agent busy"),
        ] {
            let facts = with(|v| {
                v["task_in_progress"] = json!(task_in_progress);
                v["agent_busy"] = json!(agent_busy);
            });
            facts.validate("p1", 0).unwrap();
            assert_eq!(
                facts.detail().unwrap(),
                format!("Releasing lease epoch 7 of run run_1 on task tsk_1 left {left}.")
            );
        }
    }

    #[test]
    fn stranded_lease_refuses_wrong_scope_generation_flags_and_ids() {
        assert!(stranded().validate("", 0).is_err());
        assert!(stranded().validate("p1", -1).is_err());
        let refused = [
            with(|v| v["run"] = json!("")),
            with(|v| v["run"] = json!("run\n$(canary)")),
            with(|v| v["task"] = json!("../tsk")),
            with(|v| v["task"] = json!("t".repeat(129))),
            with(|v| v["lineage"] = json!(&LINEAGE[1..])),
            with(|v| v["lineage"] = json!(format!("{LINEAGE}0"))),
            with(|v| v["lineage"] = json!(LINEAGE.to_uppercase())),
            with(|v| v["lineage"] = json!(format!("g{}", &LINEAGE[1..]))),
            with(|v| v["epoch"] = json!(0)),
            with(|v| v["epoch"] = json!(i64::MAX as u64 + 1)),
            with(|v| {
                v["task_in_progress"] = json!(false);
                v["agent_busy"] = json!(false);
            }),
        ];
        for facts in refused {
            assert!(facts.validate("p1", 0).is_err(), "{facts:?}");
        }
        for facts in [
            with(|v| v["run"] = json!("run\n$(canary)")),
            with(|v| v["task"] = json!("../tsk")),
        ] {
            assert!(facts.remedy().is_err());
            assert!(facts.detail().is_err());
        }
    }

    #[test]
    fn no_resolution_reason_applies_to_a_stranded_lease() {
        for reason in [
            ResolutionReason::DiskSpaceRecovered,
            ResolutionReason::DispatchEnabled,
            ResolutionReason::NoDispatchableWork,
        ] {
            assert!(reason.validate(AttentionKind::StrandedLease).is_err());
        }
    }

    use DeadlineGate::{Bypassed, Elapsed, NotApplicable};
    use RetryDeletionRoute as Route;

    fn claim(attempt: u32, epoch: u64) -> RetryOperation {
        RetryOperation::Claim {
            run: "run_1".into(),
            attempt,
            epoch,
        }
    }

    fn exhaustion(root: &str, position: u32, count: u32) -> RetryOperation {
        RetryOperation::Exhaustion {
            root: root.into(),
            root_revision: 3,
            position,
            count,
        }
    }

    fn finish(epoch: Option<u64>) -> RetryOperation {
        RetryOperation::Finish {
            run: "run_1".into(),
            epoch,
        }
    }

    /// A deletion of `tsk_1`'s retry, due at 5.
    fn deleted(route: Route, gate: DeadlineGate, operation: RetryOperation) -> AttentionFacts {
        AttentionFacts::RetryDiagnosticDeleted {
            task: "tsk_1".into(),
            route,
            due_at: 5,
            gate,
            class: DiagnosticClass::Damaged,
            operation,
        }
    }

    #[test]
    fn a_retry_reference_is_a_short_checked_id_or_its_digest() {
        let named = |task: &str, run: &str| AttentionFacts::RetryDiagnosticDeleted {
            task: task.into(),
            route: Route::LocalClaim,
            due_at: 5,
            gate: Bypassed,
            class: DiagnosticClass::Damaged,
            operation: RetryOperation::Claim {
                run: run.into(),
                attempt: 1,
                epoch: 1,
            },
        };
        let digest = format!("sha256:{}", "0123456789abcdef".repeat(4));
        for reference in ["tsk_1".to_owned(), "t".repeat(64), digest] {
            named(&reference, "run_1").validate("p1", 5).unwrap();
            named("tsk_1", &reference).validate("p1", 5).unwrap();
        }
        for reference in [
            String::new(),
            "t".repeat(65),
            "tsk:1".into(),
            "../tsk".into(),
            format!("sha256:{}", "a".repeat(63)),
            format!("sha256:{}", "A".repeat(64)),
        ] {
            for facts in [named(&reference, "run_1"), named("tsk_1", &reference)] {
                assert!(facts.validate("p1", 5).is_err(), "{reference:?}");
                assert!(facts.remedy().is_err(), "{reference:?}");
            }
        }
    }

    #[test]
    fn the_largest_retry_deletion_facts_fit_512_bytes() {
        let digest = |byte: &str| format!("sha256:{}", byte.repeat(64));
        let facts = AttentionFacts::RetryDiagnosticDeleted {
            task: digest("a"),
            route: Route::ExhaustionCascade,
            due_at: i64::MAX,
            gate: NotApplicable,
            class: DiagnosticClass::UnverifiedRepresentation,
            operation: RetryOperation::Exhaustion {
                root: digest("b"),
                root_revision: i64::MAX as u64,
                position: u32::MAX,
                count: u32::MAX,
            },
        };
        facts.validate("p1", 0).unwrap();
        let encoded = serde_json::to_vec(&facts).unwrap();
        assert!(encoded.len() <= 512, "{}", encoded.len());
    }

    #[test]
    fn a_retry_deletion_is_a_project_warning_with_fixed_text() {
        let facts = deleted(Route::LocalClaim, Elapsed, claim(2, 7));
        facts.validate("p1", 5).unwrap();
        assert_eq!(facts.kind(), AttentionKind::RetryDiagnosticDeleted);
        assert_eq!(facts.severity(), Severity::Warning);
        assert_eq!(facts.subject_id(), "local_claim:tsk_1:run_1:2:7");
        assert_eq!(
            facts.detail().unwrap(),
            "Route local_claim deleted the retry of task tsk_1 with diagnostic class damaged."
        );
        assert_eq!(
            serde_json::to_value(&facts).unwrap(),
            json!({
                "kind": "retry_diagnostic_deleted",
                "task": "tsk_1",
                "route": "local_claim",
                "due_at": 5,
                "gate": "elapsed",
                "class": "damaged",
                "operation": {"kind": "claim", "run": "run_1", "attempt": 2, "epoch": 7},
            })
        );
        assert_eq!(
            serde_json::to_value(finish(None)).unwrap(),
            json!({"kind": "finish", "run": "run_1"})
        );
    }

    #[test]
    fn an_exhaustion_subject_leaves_out_the_position_and_count() {
        let subject = |position, count| {
            deleted(
                Route::ExhaustionCascade,
                NotApplicable,
                exhaustion("tsk_0", position, count),
            )
            .subject_id()
        };
        assert_eq!(subject(1, 1), "exhaustion_cascade:tsk_1:tsk_0:3");
        assert_eq!(subject(1, 1), subject(2, 9));
        let finished = |route, epoch| deleted(route, NotApplicable, finish(epoch)).subject_id();
        assert_eq!(finished(Route::LiveFinish, None), "live_finish:tsk_1:run_1");
        assert_eq!(
            finished(Route::RecoveredFinish, Some(4)),
            "recovered_finish:tsk_1:run_1:4"
        );
    }

    #[test]
    fn a_retry_deletion_route_fixes_its_gate_and_operation() {
        let allowed = [
            deleted(Route::StandaloneDue, Elapsed, claim(1, 1)),
            deleted(Route::LocalClaim, Bypassed, claim(1, 1)),
            deleted(Route::OutboundClaim, Elapsed, claim(1, 1)),
            deleted(
                Route::ExhaustionRoot,
                NotApplicable,
                exhaustion("tsk_1", 1, 2),
            ),
            deleted(
                Route::ExhaustionCascade,
                NotApplicable,
                exhaustion("tsk_0", 2, 2),
            ),
            deleted(Route::LiveFinish, NotApplicable, finish(Some(1))),
            deleted(Route::RecoveredFinish, NotApplicable, finish(None)),
        ];
        for facts in &allowed {
            facts.validate("p1", 5).unwrap();
            assert!(facts.validate("", 5).is_err(), "{facts:?}");
        }
        // An elapsed deadline cannot be later than the write that applied it.
        assert!(allowed[0].validate("p1", 4).is_err());
        allowed[1].validate("p1", 4).unwrap();
        for facts in [
            deleted(Route::StandaloneDue, Bypassed, claim(1, 1)),
            deleted(Route::LocalClaim, NotApplicable, claim(1, 1)),
            deleted(Route::LocalClaim, Elapsed, claim(0, 1)),
            deleted(Route::LocalClaim, Elapsed, claim(1, 0)),
            deleted(Route::LocalClaim, Elapsed, claim(1, i64::MAX as u64 + 1)),
            deleted(Route::LocalClaim, Elapsed, finish(Some(1))),
            deleted(Route::LiveFinish, Bypassed, finish(Some(1))),
            deleted(Route::LiveFinish, NotApplicable, finish(Some(0))),
            deleted(
                Route::ExhaustionRoot,
                NotApplicable,
                exhaustion("tsk_0", 1, 1),
            ),
            deleted(
                Route::ExhaustionCascade,
                NotApplicable,
                exhaustion("tsk_1", 1, 1),
            ),
            deleted(
                Route::ExhaustionCascade,
                NotApplicable,
                exhaustion("tsk_0", 0, 1),
            ),
            deleted(
                Route::ExhaustionCascade,
                NotApplicable,
                exhaustion("tsk_0", 2, 1),
            ),
            deleted(Route::ExhaustionCascade, NotApplicable, claim(1, 1)),
        ] {
            assert!(facts.validate("p1", 5).is_err(), "{facts:?}");
        }
    }

    #[test]
    fn only_an_acknowledgement_resolves_a_retry_deletion() {
        for kind in [
            AttentionKind::DiskFloor,
            AttentionKind::DispatchOffWithWork,
            AttentionKind::StrandedLease,
            AttentionKind::RetryDiagnosticDeleted,
        ] {
            assert!(ResolutionReason::Acknowledged.validate(kind).is_err());
        }
        for reason in [
            ResolutionReason::DiskSpaceRecovered,
            ResolutionReason::DispatchEnabled,
            ResolutionReason::NoDispatchableWork,
        ] {
            assert!(
                reason
                    .validate(AttentionKind::RetryDiagnosticDeleted)
                    .is_err()
            );
        }
    }
}
