//! Checked v2 recovery primitives. Call off the executor with the data-dir lock
//! held. A selection grants no write authority: its owner must evaluate R36 in
//! a fresh fenced transaction before acknowledging it. Dropping it does nothing.
use super::*;
#[cfg(test)]
#[path = "checked/recovery_tests.rs"]
mod recovery_tests;
mod v3;
use orch_domain::{AdapterErrorKind, ApprovalPolicy, TaskStatus, TokenUsage};
pub use v3::{
    CriteriaObservation, CriteriaState, CriterionOutcome, DecisionContext, FinishRecordV3,
};
use v3::{EnvelopeV3, encode_v3};

/// Content-addressed, spool-pinned UTF-8. Objects live in spool/error-blobs,
/// outside blob GC. This version never deletes them, even after retirement.
/// The blob adapter's per-object ceiling cannot bound a complete R97 error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ErrorBlob {
    #[serde(rename = "hash")]
    pub hash: String,
    #[serde(rename = "bytes")]
    pub bytes: u64,
}

/// Captured choices/observations, never staged Task/Agent values or revisions.
/// Recompute transitions and checked accounting against current fenced rows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FinishPolicy {
    #[serde(rename = "attempt")]
    pub attempt: u32,
    #[serde(rename = "max_attempts")]
    pub max_attempts: u32,
    #[serde(rename = "task_autonomous")]
    pub task_autonomous: bool,
    #[serde(rename = "remote_controlled")]
    pub remote_controlled: bool,
    #[serde(deserialize_with = "required_option")]
    #[serde(rename = "approval_policy")]
    pub approval_policy: Option<ApprovalPolicy>,
    #[serde(deserialize_with = "required_option")]
    #[serde(rename = "completion_override")]
    pub completion_override: Option<TaskStatus>,
    #[serde(rename = "local_accounting")]
    pub local_accounting: bool,
    #[serde(rename = "runtime_ms")]
    pub runtime_ms: u64,
    #[serde(rename = "remove_workspace")]
    pub remove_workspace: bool,
    /// Original clock basis for result/intents, not the replay clock.
    #[serde(rename = "now_ms")]
    pub now_ms: i64,
    #[serde(deserialize_with = "required_option")]
    #[serde(rename = "retry")]
    pub retry: Option<RetryObservation>,
}

/// Retain sampled timing even when publication/replay is delayed. The current
/// retry row still wins; these facts never advance an existing row's attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryObservation {
    #[serde(rename = "next_attempt")]
    pub next_attempt: u32,
    #[serde(rename = "base_delay_ms")]
    pub base_delay_ms: u64,
    #[serde(rename = "max_delay_ms")]
    pub max_delay_ms: u64,
    #[serde(rename = "sampled_delay_ms")]
    pub sampled_delay_ms: u64,
    #[serde(rename = "due_at_ms")]
    pub due_at_ms: i64,
}

/// V2 field inventory (source -> replay target):
///
/// - supervisor claim -> project/run/task/agent/lineage/epoch + policy.attempt;
/// - terminal observation -> RunFinish.outcome (status/time/error/kind/tokens);
/// - collector observations -> RunFinish.usage and bounded result.summary;
/// - flush/gap accounting -> last_event_number/event_gaps before release;
/// - finish-time task/agent/config choices -> policy, for fresh task/agent
///   transitions, retry, totals and remove_workspace, never old revisions;
/// - sampled clock/delay -> policy.now_ms/runtime_ms/retry, never resampled.
///
/// Model/version/result fields are each at most 65,536 UTF-8 bytes;
/// finished_at at most 128. Identities are bounded only by the encoded ceiling,
/// retaining N5's no-result exceptions. Every numeric observation retains its full width;
/// usage counts must be nonnegative. The complete escaped envelope, including
/// checksum, must fit 131,072 bytes. No identity or observation is truncated.
/// Error bytes have no logical size limit. All fields are required on the wire,
/// with explicit nulls for absent observations; missing fields are damage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FinishRecordV2 {
    #[serde(rename = "project")]
    pub project: String,
    #[serde(rename = "run")]
    pub run: String,
    #[serde(rename = "task")]
    pub task: String,
    #[serde(rename = "agent")]
    pub agent: String,
    #[serde(rename = "lineage")]
    pub lineage: String,
    #[serde(rename = "epoch")]
    pub epoch: u64,
    #[serde(rename = "status")]
    pub status: RunStatus,
    #[serde(rename = "finished_at")]
    pub finished_at: String,
    /// Already independently bounded by the collector, never the full error.
    #[serde(deserialize_with = "required_option")]
    #[serde(rename = "result")]
    pub result: Option<String>,
    #[serde(deserialize_with = "required_option")]
    #[serde(rename = "error")]
    pub error: Option<ErrorBlob>,
    #[serde(deserialize_with = "required_option")]
    #[serde(rename = "error_kind")]
    pub error_kind: Option<AdapterErrorKind>,
    #[serde(deserialize_with = "required_option")]
    #[serde(rename = "tokens")]
    pub tokens: Option<TokenUsage>,
    #[serde(deserialize_with = "required_usage")]
    #[serde(rename = "usage")]
    pub usage: FinishUsage,
    #[serde(deserialize_with = "required_option")]
    #[serde(rename = "last_event_number")]
    pub last_event_number: Option<u64>,
    /// Inclusive missing event-number ranges, emitted durably before release.
    #[serde(rename = "event_gaps")]
    pub event_gaps: Vec<(u64, u64)>,
    #[serde(rename = "policy")]
    pub policy: FinishPolicy,
}

// Option normally treats a missing wire field as None. V2 must distinguish an
// explicit unknown observation from an incomplete payload; v1 stays untouched.
fn required_option<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::deserialize(deserializer)
}
fn required_usage<'de, D>(deserializer: D) -> Result<FinishUsage, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Usage {
        #[serde(deserialize_with = "required_option")]
        #[serde(rename = "tokens_input")]
        tokens_input: Option<i64>,
        #[serde(deserialize_with = "required_option")]
        #[serde(rename = "tokens_output")]
        tokens_output: Option<i64>,
        #[serde(deserialize_with = "required_option")]
        #[serde(rename = "tokens_reasoning")]
        tokens_reasoning: Option<i64>,
        #[serde(deserialize_with = "required_option")]
        #[serde(rename = "tokens_cache_read")]
        tokens_cache_read: Option<i64>,
        #[serde(deserialize_with = "required_option")]
        #[serde(rename = "tokens_cache_write")]
        tokens_cache_write: Option<i64>,
        #[serde(deserialize_with = "required_option")]
        #[serde(rename = "model")]
        model: Option<String>,
        #[serde(deserialize_with = "required_option")]
        #[serde(rename = "adapter_version")]
        adapter_version: Option<String>,
    }
    let usage = Usage::deserialize(deserializer)?;
    Ok(FinishUsage {
        tokens_input: usage.tokens_input,
        tokens_output: usage.tokens_output,
        tokens_reasoning: usage.tokens_reasoning,
        tokens_cache_read: usage.tokens_cache_read,
        tokens_cache_write: usage.tokens_cache_write,
        model: usage.model,
        adapter_version: usage.adapter_version,
    })
}

impl FinishRecordV2 {
    fn valid(&self) -> bool {
        let p = &self.policy;
        !matches!(self.status, RunStatus::Preparing | RunStatus::Running)
            && self
                .result
                .as_ref()
                .is_none_or(|s| s.len() <= INLINE_TEXT_MAX_BYTES)
            && self.finished_at.len() <= 128
            && self
                .usage
                .model
                .as_ref()
                .is_none_or(|s| s.len() <= INLINE_TEXT_MAX_BYTES)
            && self
                .usage
                .adapter_version
                .as_ref()
                .is_none_or(|s| s.len() <= INLINE_TEXT_MAX_BYTES)
            && [
                self.usage.tokens_input,
                self.usage.tokens_output,
                self.usage.tokens_reasoning,
                self.usage.tokens_cache_read,
                self.usage.tokens_cache_write,
            ]
            .iter()
            .all(|n| n.is_none_or(|n| n >= 0))
            && self
                .error
                .as_ref()
                .is_none_or(|b| b.hash.parse::<BlobHash>().is_ok())
            && self
                .event_gaps
                .iter()
                .all(|(a, b)| a <= b && self.last_event_number.is_some_and(|last| *b <= last))
            && self.event_gaps.windows(2).all(|w| w[0].1 < w[1].0)
            && p.completion_override.is_none_or(|s| {
                matches!(
                    s,
                    TaskStatus::Review
                        | TaskStatus::Done
                        | TaskStatus::Failed
                        | TaskStatus::Cancelled
                )
            })
            && p.retry.as_ref().is_none_or(|r| {
                p.attempt.checked_add(1) == Some(r.next_attempt)
                    && r.next_attempt <= p.max_attempts
                    && r.sampled_delay_ms <= r.max_delay_ms
            })
    }
}

/// Legacy facts remain visibly incomplete; only independent authoritative
/// reconciliation can justify their retirement. Damage has its existing R129
/// discard disposition. Unsupported versions never yield a selection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredFinish {
    Legacy(Box<FinishRecord>),
    V2(Box<FinishRecordV2>),
    V3(Box<FinishRecordV3>),
    Damaged,
}

/// Opaque content-bound capability to conditionally retire the selected bytes.
/// It contains no commit receipt. Do not acknowledge on cancellation/unknown
/// commit: wait for writer settlement and authoritative reconciliation first.
#[derive(Debug, Clone)]
pub struct SelectedFinish {
    name: String,
    content_hash: String,
    byte_len: u64,
    finish: StoredFinish,
}
impl SelectedFinish {
    pub fn finish(&self) -> &StoredFinish {
        &self.finish
    }
}

/// Explicit recovery result; admission must remain off while a selection or
/// an error remains. Unknown names are retained without opening them.
#[derive(Debug)]
pub struct CheckedFinish {
    pub selected: Option<SelectedFinish>,
    pub unrecognized: Vec<OsString>,
}

#[cfg(test)]
thread_local! {
    /// Directory listings made by traversals on this thread.
    static LISTINGS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Recognized finish names with the stamp each had when listed.
type Inventory = Vec<(OsString, Option<FileStamp>)>;

/// Immutable, process-local traversal state. Keep the input until the returned
/// entry's disposition is recorded; dropping a result never skips that entry.
/// Start a new pass after reopen or a changed inventory. This is not a receipt.
#[derive(Debug, Clone, Default)]
pub struct FinishTraversal {
    inventory: Option<Inventory>,
    position: usize,
    generation: Option<Arc<()>>,
    unrecognized: Option<Vec<OsString>>,
    changed: bool,
    blobs: Vec<(ErrorBlob, FileStamp)>,
}

/// One checked record (or its retained failure), with explicit remaining work.
/// `exhausted` means this stable pass examined every inventoried name, not that
/// the spool is empty or that the caller may ignore a parked/failed disposition.
/// All counts and unknown names describe the pass's latest directory listing.
#[derive(Debug)]
pub struct TraversalStep {
    pub cursor: FinishTraversal,
    pub entry: Option<Result<SelectedFinish, SpoolError>>,
    pub pending: usize,
    pub unexamined: usize,
    pub unrecognized: Vec<OsString>,
    pub changed: bool,
}
impl TraversalStep {
    pub fn exhausted(&self) -> bool {
        self.entry.is_none() && !self.changed && self.unexamined == 0
    }
}

// Metadata detects replacement and in-place edits between traversal steps,
// including same-length writes and restored mtimes (ctime still changes).
#[derive(Debug, Clone, PartialEq, Eq)]
struct FileStamp {
    device: u64,
    inode: u64,
    bytes: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}
impl From<std::fs::Metadata> for FileStamp {
    fn from(m: std::fs::Metadata) -> Self {
        use std::os::unix::fs::MetadataExt;
        Self {
            device: m.dev(),
            inode: m.ino(),
            bytes: m.len(),
            modified: (m.mtime(), m.mtime_nsec()),
            changed: (m.ctime(), m.ctime_nsec()),
        }
    }
}

/// Bytes per read while an oversized record is hashed. Each read is one
/// [`Step::Digest`], the unit at which tests pause or fault recovery.
const DIGEST_CHUNK_BYTES: usize = 64 * 1024;

/// A record over the ceiling: opened and prefix-checked, tail not yet read.
struct Oversized {
    name: String,
    file: File,
    prefix: Vec<u8>,
    stamp: FileStamp,
}
enum Loaded {
    Ready(SelectedFinish),
    Oversized(Oversized),
}

#[derive(Deserialize)]
struct Version {
    #[serde(rename = "version")]
    version: serde_json::Value,
}
pub(super) fn version(bytes: &[u8]) -> Result<Option<u64>, SpoolError> {
    Ok(serde_json::from_slice::<Version>(bytes)
        .ok()
        .map(|v| v.version.as_u64().unwrap_or(0)))
}

// Inspect only the bounded prefix. Stop at the discriminator rather than
// requiring a complete oversized envelope or buffering its tail.
pub(super) fn oversized_version(bytes: &[u8]) -> Result<u64, SpoolError> {
    oversized_version_for(bytes, 2)
}
pub(super) fn oversized_version_for(bytes: &[u8], latest: u64) -> Result<u64, SpoolError> {
    struct Probe<'a>(&'a mut Option<u64>);
    impl<'de> serde::de::Visitor<'de> for Probe<'_> {
        type Value = ();
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("an explicit finish version")
        }
        fn visit_map<M: serde::de::MapAccess<'de>>(self, mut map: M) -> Result<(), M::Error> {
            while let Some(key) = map.next_key::<String>()? {
                if key == "version" {
                    let value = map.next_value::<serde_json::Value>()?;
                    *self.0 = Some(value.as_u64().unwrap_or(0));
                    // Success would make serde consume the rest of the map.
                    return Err(serde::de::Error::custom("version probe complete"));
                }
                map.next_value::<serde::de::IgnoredAny>()?;
            }
            Err(serde::de::Error::missing_field("version"))
        }
    }
    let mut found = None;
    let mut cursor = io::Cursor::new(bytes);
    let mut decoder = serde_json::Deserializer::from_reader(&mut cursor);
    let _ = serde::Deserializer::deserialize_map(&mut decoder, Probe(&mut found));
    // The reader peeks the field delimiter. A number ending at the prefix
    // boundary might be only part of a future version, so cannot prove support.
    let end = cursor.position() as usize;
    if !matches!(bytes[..end].last(), Some(b',' | b'}')) {
        return Err(SpoolError::RecoveryRequired);
    }
    match found {
        Some(v) if (1..=latest).contains(&v) => Ok(v),
        Some(_) => Err(SpoolError::UnsupportedVersion),
        None => Err(SpoolError::RecoveryRequired),
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EnvelopeV2 {
    #[serde(rename = "version")]
    version: u32,
    #[serde(rename = "finish")]
    finish: FinishRecordV2,
    #[serde(rename = "checksum")]
    checksum: String,
}
fn digest<T: Serialize>(value: &T) -> Result<String, SpoolError> {
    let mut writer = HashWriter(Sha256::new());
    serde_json::to_writer(&mut writer, value).map_err(|_| SpoolError::InvalidRecord)?;
    Ok(format!("{:x}", writer.0.finalize()))
}
fn encode_v2(finish: &FinishRecordV2) -> Result<Vec<u8>, SpoolError> {
    if !finish.valid() {
        return Err(SpoolError::InvalidRecord);
    }
    #[derive(Serialize)]
    struct EncodedV2<'a> {
        #[serde(rename = "version")]
        version: u32,
        #[serde(rename = "finish")]
        finish: &'a FinishRecordV2,
        #[serde(rename = "checksum")]
        checksum: String,
    }
    let envelope = EncodedV2 {
        version: 2,
        finish,
        checksum: digest(finish)?,
    };
    let mut writer = BoundedBytes::default();
    serde_json::to_writer(&mut writer, &envelope).map_err(|_| {
        if writer.full {
            SpoolError::TooLarge
        } else {
            SpoolError::InvalidRecord
        }
    })?;
    Ok(writer.bytes)
}

impl FinishSpool {
    fn error_dir(&self) -> Result<ConfinedDir, SpoolError> {
        // finish's sibling is retained through the root descriptor captured at
        // open; no identifier or serialized path participates in traversal.
        Ok(self.errors.open_dir("objects")?)
    }

    /// Durably publish the complete text before publishing its record. No
    /// logical text ceiling or truncation. OS/resource failures retain failure.
    pub fn write_error(&self, text: &str) -> Result<ErrorBlob, SpoolError> {
        let _guard = self.lock_mutation()?;
        let blob = ErrorBlob {
            hash: BlobHash::of(text.as_bytes()).to_string(),
            bytes: text.len() as u64,
        };
        let dir = self.error_dir()?;
        match dir.open_file(&blob.hash, FileAccess::Untrusted) {
            Ok(mut file) => {
                verify_text(&mut file, &blob)?;
                file.sync_all()?;
                dir.sync()?;
                self.temporary.sync()?;
                return Ok(blob);
            }
            Err(e) if absent(&e) => {}
            Err(e) => return Err(e.into()),
        }
        let mut scratch = Scratch::create(&self.temporary)?;
        let result = (|| {
            self.hooks.run(Step::Write, &mut || {
                Ok(scratch.file.write_all(text.as_bytes())?)
            })?;
            self.hooks
                .run(Step::SyncFile, &mut || Ok(scratch.file.sync_all()?))?;
            self.hooks
                .run(Step::SyncScratch, &mut || Ok(self.temporary.sync()?))?;
            self.hooks.run(Step::Publish, &mut || {
                Ok(self.temporary.rename(&scratch.name, &dir, &blob.hash)?)
            })?;
            self.hooks.run(Step::SyncFinish, &mut || Ok(dir.sync()?))?;
            self.hooks
                .run(Step::SyncScratchAfter, &mut || Ok(self.temporary.sync()?))?;
            Ok(())
        })();
        if result.is_err() {
            let _ = self.temporary.remove_file(&scratch.name);
            let _ = self.temporary.sync();
        }
        result.map(|()| blob)
    }

    /// Verify again while loading, so a changed object cannot supply unchecked
    /// text after selection. Errors never include payloads, identifiers or paths.
    pub fn read_error(&self, blob: &ErrorBlob) -> Result<String, SpoolError> {
        let mut file = self.open_error(blob)?;
        if file.metadata()?.len() != blob.bytes {
            return Err(SpoolError::InvalidBlob);
        }
        let mut text = String::new();
        let size = usize::try_from(blob.bytes).map_err(|_| SpoolError::InvalidBlob)?;
        text.try_reserve_exact(size)
            .map_err(|_| SpoolError::InvalidBlob)?;
        (&mut file)
            .take(blob.bytes.saturating_add(1))
            .read_to_string(&mut text)
            .map_err(|_| SpoolError::InvalidBlob)?;
        if text.len() as u64 != blob.bytes || BlobHash::of(text.as_bytes()).to_string() != blob.hash
        {
            return Err(SpoolError::InvalidBlob);
        }
        Ok(text)
    }
    fn open_error(&self, blob: &ErrorBlob) -> Result<File, SpoolError> {
        if blob.hash.parse::<BlobHash>().is_err() {
            return Err(SpoolError::InvalidBlob);
        }
        // A missing referenced directory is an invalid blob, not an absent
        // finish. Keep downstream lookup errors out of target-absence handling.
        self.error_dir()
            .map_err(|_| SpoolError::InvalidBlob)?
            .open_file(&blob.hash, FileAccess::Untrusted)
            .map_err(|_| SpoolError::InvalidBlob)
    }
    fn verify_error(&self, finish: &FinishRecordV2) -> Result<(), SpoolError> {
        if let Some(blob) = &finish.error {
            verify_text(&mut self.open_error(blob)?, blob)?;
        }
        Ok(())
    }

    pub fn write_checked(&self, finish: &FinishRecordV2) -> Result<(), SpoolError> {
        self.write_encoded(finish, encode_v2(finish)?)
    }
    pub fn write_v3(&self, finish: &FinishRecordV3) -> Result<(), SpoolError> {
        self.write_encoded(&finish.facts, encode_v3(finish)?)
    }
    fn write_encoded(&self, finish: &FinishRecordV2, bytes: Vec<u8>) -> Result<(), SpoolError> {
        let _guard = self.lock_mutation()?;
        self.verify_error(finish)?;
        let name = finish_file_name(&finish.project, &finish.run);
        match self.load_prefix(&name) {
            Ok(Loaded::Ready(existing))
                if existing.byte_len == bytes.len() as u64
                    && existing.content_hash == BlobHash::of(&bytes).to_string() =>
            {
                self.finish
                    .open_file(&name, FileAccess::Untrusted)?
                    .sync_all()?;
                self.finish.sync()?;
                self.temporary.sync()?;
                return Ok(());
            }
            // An oversized file cannot equal an encoded record.
            Ok(_) => return Err(SpoolError::Conflict),
            Err(SpoolError::Confined(e)) if absent(&e) => {}
            // No invalid, unsupported or incomplete existing file is replaceable.
            Err(
                SpoolError::UnsupportedVersion
                | SpoolError::RecoveryRequired
                | SpoolError::InvalidBlob,
            ) => {
                return Err(SpoolError::Conflict);
            }
            Err(e) => return Err(e),
        }
        let mut scratch = Scratch::create(&self.temporary)?;
        let result = (|| {
            self.hooks
                .run(Step::Write, &mut || Ok(scratch.file.write_all(&bytes)?))?;
            self.hooks
                .run(Step::SyncFile, &mut || Ok(scratch.file.sync_all()?))?;
            self.hooks
                .run(Step::SyncScratch, &mut || Ok(self.temporary.sync()?))?;
            self.hooks.run(Step::Publish, &mut || {
                Ok(self.temporary.rename(&scratch.name, &self.finish, &name)?)
            })?;
            self.hooks
                .run(Step::SyncFinish, &mut || Ok(self.finish.sync()?))?;
            self.hooks
                .run(Step::SyncScratchAfter, &mut || Ok(self.temporary.sync()?))?;
            Ok(())
        })();
        if result.is_err() {
            let _ = self.temporary.remove_file(&scratch.name);
            let _ = self.temporary.sync();
        }
        result
    }

    /// Select at most one owned, bounded record and release serialization before
    /// returning. Verify full error bytes without buffering them into selection.
    pub fn select(&self) -> Result<CheckedFinish, SpoolError> {
        let guard = self.serial.lock().map_err(|_| SpoolError::Unavailable)?;
        let mut checked = CheckedFinish {
            selected: None,
            unrecognized: Vec::new(),
        };
        let mut loaded = None;
        for name in self.finish.list()? {
            if let Some(name) = name.to_str().filter(|n| n.parse::<BlobHash>().is_ok()) {
                if loaded.is_none() {
                    loaded = Some(self.load_prefix(name)?);
                }
            } else {
                checked.unrecognized.push(name);
            }
        }
        // An oversized record's digest reads its whole tail. Do that without
        // the serialization lock so unrelated persists are never behind it.
        drop(guard);
        checked.selected = loaded.map(|l| self.complete(l)).transpose()?;
        Ok(checked)
    }

    /// Walk a stable inventory without deleting retained records. The directory
    /// is listed as a pass begins and again as it ends, never per record (E456):
    /// a change through this handle is seen at the next call, any other one
    /// before the pass can end as exhausted. At most one record and its
    /// referenced error are checked per call. No lock escapes
    /// this function. A failed entry advances only the returned cursor and must
    /// retain its applicable admission hold in the consumer.
    pub fn traverse(&self, cursor: &FinishTraversal) -> Result<TraversalStep, SpoolError> {
        let guard = self.serial.lock().map_err(|_| SpoolError::Unavailable)?;
        let mut next = cursor.clone();
        let generation = next.generation.get_or_insert_with(|| Arc::clone(&guard));
        next.changed |= !Arc::ptr_eq(generation, &guard);
        let ending = next
            .inventory
            .as_ref()
            .is_some_and(|all| next.position >= all.len());
        let mut listed = None;
        if next.inventory.is_none() || ending {
            let (inventory, unrecognized) = self.inventory()?;
            let original = next.inventory.get_or_insert_with(|| inventory.clone());
            next.changed |= *original != inventory;
            next.changed |= *next
                .unrecognized
                .get_or_insert_with(|| unrecognized.clone())
                != unrecognized;
            listed = Some((inventory, unrecognized));
        }
        for (blob, stamp) in &next.blobs {
            let current = self
                .open_error(blob)
                .and_then(|f| Ok(FileStamp::from(f.metadata()?)));
            next.changed |= current.as_ref().ok() != Some(stamp);
        }
        let original = next.inventory.as_deref().unwrap_or_default();
        let loaded = if let Some((name, _)) = original.get(next.position) {
            // Inventoried names are recognized UTF-8, never caller paths.
            let loaded = self.load_prefix(name.to_str().ok_or(SpoolError::Unavailable)?);
            let facts = loaded.as_ref().ok().and_then(|l| match l {
                Loaded::Ready(s) => match s.finish() {
                    StoredFinish::V2(f) => Some(f.as_ref()),
                    StoredFinish::V3(f) => Some(&f.facts),
                    _ => None,
                },
                Loaded::Oversized(_) => None,
            });
            if let Some(blob) = facts.and_then(|f| f.error.as_ref()) {
                let stamp = FileStamp::from(self.open_error(blob)?.metadata()?);
                next.blobs.push((blob.clone(), stamp));
            }
            next.position += 1;
            Some(loaded)
        } else {
            None
        };
        // The cursor is final; hash an oversized record's tail unlocked.
        drop(guard);
        let entry = loaded.map(|loaded| loaded.and_then(|l| self.complete(l)));
        // Between its two listings a pass has only its first one to count.
        let (unexamined, pending, unrecognized) = match listed {
            Some((current, unrecognized)) => (
                current
                    .iter()
                    .filter(|entry| {
                        original
                            .binary_search_by(|old| old.0.cmp(&entry.0))
                            .ok()
                            .is_none_or(|i| i >= next.position || original[i] != **entry)
                    })
                    .count(),
                current.len(),
                unrecognized,
            ),
            None => (
                original.len().saturating_sub(next.position),
                original.len(),
                next.unrecognized.clone().unwrap_or_default(),
            ),
        };
        Ok(TraversalStep {
            unexamined,
            pending,
            unrecognized,
            changed: next.changed,
            cursor: next,
            entry,
        })
    }

    /// List the finish directory: hash names with their stamps, then the rest.
    fn inventory(&self) -> Result<(Inventory, Vec<OsString>), SpoolError> {
        #[cfg(test)]
        LISTINGS.with(|listings| listings.set(listings.get() + 1));
        let mut inventory = Vec::new();
        let mut unrecognized = Vec::new();
        for name in self.finish.list()? {
            if name.to_str().is_some_and(|n| n.parse::<BlobHash>().is_ok()) {
                // An unsafe/unreadable entry remains inventoried. Its concrete
                // error is returned at its turn, without blocking later records.
                let stamp = name.to_str().and_then(|n| {
                    self.finish
                        .open_file(n, FileAccess::Untrusted)
                        .ok()
                        .and_then(|f| f.metadata().ok())
                        .map(FileStamp::from)
                });
                inventory.push((name, stamp));
            } else {
                unrecognized.push(name);
            }
        }
        Ok((inventory, unrecognized))
    }

    /// Find precisely the expected published v2 bytes without publishing or
    /// resubmitting anything. Use after writer settlement/reconciliation even
    /// when publication reported an ambiguous sync failure. Absence is explicit;
    /// replacement/damage/unsupported versions retain their existing evidence.
    /// Absence is directory-synced before returning None. The returned token
    /// still requires conditional durable `acknowledge`.
    pub fn select_exact(
        &self,
        expected: &FinishRecordV2,
    ) -> Result<Option<SelectedFinish>, SpoolError> {
        self.select_exact_encoded(expected, || encode_v2(expected))
    }
    pub fn select_exact_v3(
        &self,
        expected: &FinishRecordV3,
    ) -> Result<Option<SelectedFinish>, SpoolError> {
        self.select_exact_encoded(&expected.facts, || encode_v3(expected))
    }
    fn select_exact_encoded(
        &self,
        expected: &FinishRecordV2,
        encode: impl FnOnce() -> Result<Vec<u8>, SpoolError>,
    ) -> Result<Option<SelectedFinish>, SpoolError> {
        let _guard = self.serial.lock().map_err(|_| SpoolError::Unavailable)?;
        let name = finish_file_name(&expected.project, &expected.run);
        let loaded = match self.load_prefix(&name) {
            Ok(loaded) => loaded,
            Err(SpoolError::Confined(e)) if absent(&e) => {
                // A committed finish need not fit the spool envelope. Only the
                // confined lookup and durability barrier can prove its absence.
                self.hooks
                    .run(Step::SyncRemoval, &mut || Ok(self.finish.sync()?))?;
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        let bytes = encode()?;
        // An encoded record never exceeds the ceiling, so an oversized file is
        // a conflict without reading its tail.
        match loaded {
            Loaded::Ready(selected)
                if selected.byte_len == bytes.len() as u64
                    && selected.content_hash == BlobHash::of(&bytes).to_string() =>
            {
                Ok(Some(selected))
            }
            _ => Err(SpoolError::Conflict),
        }
    }

    /// Conditional retirement after the caller's authoritative disposition.
    /// Replacements, including damage, conflict; a missing file is idempotent.
    /// Blobs stay pinned. This never invokes a callback or a database operation.
    pub fn acknowledge(&self, selected: &SelectedFinish) -> Result<(), SpoolError> {
        let guard = self.lock_mutation()?;
        match self.load_prefix(&selected.name) {
            Ok(Loaded::Ready(current))
                if current.byte_len == selected.byte_len
                    && current.content_hash == selected.content_hash =>
            {
                self.remove(&selected.name)
            }
            Ok(Loaded::Ready(_)) => Err(SpoolError::Conflict),
            Ok(Loaded::Oversized(big)) => {
                if big.stamp.bytes != selected.byte_len {
                    return Err(SpoolError::Conflict);
                }
                // Check the complete content without the lock, then retire only
                // the exact file that was checked: any change meanwhile (or a
                // replacement under the name) is a conflict and keeps it.
                drop(guard);
                let digested = self.digest_oversized(big);
                let _guard = self.lock_mutation()?;
                let open = self.finish.open_file(&selected.name, FileAccess::Untrusted);
                if matches!(&open, Err(e) if absent(e)) {
                    // Another acknowledgement retired it while this one read.
                    return self.sync_removal();
                }
                let (current, stamp) = digested?;
                match open {
                    Ok(file)
                        if current.content_hash == selected.content_hash
                            && FileStamp::from(file.metadata()?) == stamp =>
                    {
                        self.remove(&selected.name)
                    }
                    Ok(_) => Err(SpoolError::Conflict),
                    Err(e) => Err(e.into()),
                }
            }
            Err(SpoolError::Confined(e)) if absent(&e) => self
                .hooks
                .run(Step::SyncRemoval, &mut || Ok(self.finish.sync()?)),
            Err(e) => Err(e),
        }
    }

    /// Read at most the bounded prefix. An oversized record is returned open,
    /// unhashed: `complete` or `digest_oversized` finishes it, so the caller
    /// chooses whether the lock is held (it must not be) for the long read.
    fn load_prefix(&self, name: &str) -> Result<Loaded, SpoolError> {
        let mut file = self.finish.open_file(name, FileAccess::Untrusted)?;
        // Before the first byte, so a later change shows in the final check.
        let stamp = FileStamp::from(file.metadata()?);
        let mut bytes = Vec::new();
        (&mut file)
            .take(MAX_FINISH_BYTES as u64 + 1)
            .read_to_end(&mut bytes)?;
        // Oversized damage is represented by a digest, not retained unbounded
        // bytes, so acknowledgement still checks its complete content.
        if bytes.len() > MAX_FINISH_BYTES {
            oversized_version_for(&bytes, 3)?;
            return Ok(Loaded::Oversized(Oversized {
                name: name.to_owned(),
                file,
                prefix: bytes,
                stamp,
            }));
        }
        let finish = decode(name, &bytes)?;
        match &finish {
            StoredFinish::V2(finish) => self.verify_error(finish)?,
            StoredFinish::V3(finish) => self.verify_error(&finish.facts)?,
            StoredFinish::Legacy(_) | StoredFinish::Damaged => {}
        }
        Ok(Loaded::Ready(SelectedFinish {
            name: name.to_owned(),
            content_hash: BlobHash::of(&bytes).to_string(),
            byte_len: bytes.len() as u64,
            finish,
        }))
    }

    fn sync_removal(&self) -> Result<(), SpoolError> {
        self.hooks
            .run(Step::SyncRemoval, &mut || Ok(self.finish.sync()?))
    }

    fn complete(&self, loaded: Loaded) -> Result<SelectedFinish, SpoolError> {
        match loaded {
            Loaded::Ready(selected) => Ok(selected),
            Loaded::Oversized(big) => Ok(self.digest_oversized(big)?.0),
        }
    }

    /// Hash an oversized record in bounded reads. Takes no lock and must not be
    /// called with one held. Fail closed if the file changed while it was read:
    /// a digest of torn content never becomes a capability.
    fn digest_oversized(&self, big: Oversized) -> Result<(SelectedFinish, FileStamp), SpoolError> {
        let Oversized {
            name,
            mut file,
            prefix,
            stamp,
        } = big;
        let mut hash = Sha256::new();
        hash.update(&prefix);
        let mut total = prefix.len() as u64;
        let mut chunk = vec![0u8; DIGEST_CHUNK_BYTES];
        loop {
            let mut read = 0;
            self.hooks.run(Step::Digest, &mut || {
                read = loop {
                    match file.read(&mut chunk) {
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                        result => break result?,
                    }
                };
                Ok(())
            })?;
            if read == 0 {
                break;
            }
            hash.update(&chunk[..read]);
            total = total.checked_add(read as u64).ok_or(SpoolError::TooLarge)?;
        }
        if total != stamp.bytes || FileStamp::from(file.metadata()?) != stamp {
            return Err(SpoolError::Conflict);
        }
        Ok((
            SelectedFinish {
                name,
                content_hash: format!("{:x}", hash.finalize()),
                byte_len: total,
                finish: StoredFinish::Damaged,
            },
            stamp,
        ))
    }
}

/// R129's check of one record that is within the ceiling: name, version, form
/// and checksum. The referenced error object is the caller's to verify.
pub(super) fn decode(name: &str, bytes: &[u8]) -> Result<StoredFinish, SpoolError> {
    Ok(match version(bytes)? {
        Some(1) => match serde_json::from_slice::<Envelope>(bytes) {
            Ok(e)
                if e.finish.valid()
                    && finish_file_name(&e.finish.project, &e.finish.run) == name
                    && checksum(&e.finish)? == e.checksum =>
            {
                StoredFinish::Legacy(Box::new(e.finish))
            }
            _ => StoredFinish::Damaged,
        },
        Some(2) => match serde_json::from_slice::<EnvelopeV2>(bytes) {
            Ok(e)
                if e.finish.valid()
                    && finish_file_name(&e.finish.project, &e.finish.run) == name
                    && digest(&e.finish)? == e.checksum =>
            {
                StoredFinish::V2(Box::new(e.finish))
            }
            _ => StoredFinish::Damaged,
        },
        Some(3) => match serde_json::from_slice::<EnvelopeV3>(bytes) {
            Ok(e)
                if e.finish.valid()
                    && finish_file_name(&e.finish.facts.project, &e.finish.facts.run) == name
                    && digest(&e.finish)? == e.checksum =>
            {
                StoredFinish::V3(Box::new(e.finish))
            }
            _ => StoredFinish::Damaged,
        },
        Some(_) => return Err(SpoolError::UnsupportedVersion),
        None => StoredFinish::Damaged,
    })
}

/// Streaming UTF-8 verification keeps selection bounded even for full errors
/// larger than one blob adapter object. Preserve an incomplete codepoint across
/// reads. Hand-rolled framing is required by the existing confined-file contract;
/// serde and std supply the actual parsing/encoding and UTF-8 validation.
pub(super) fn verify_text(file: &mut File, blob: &ErrorBlob) -> Result<(), SpoolError> {
    if file.metadata()?.len() != blob.bytes {
        return Err(SpoolError::InvalidBlob);
    }
    let mut hash = Sha256::new();
    let mut count = 0u64;
    let mut buffer = [0u8; 8196];
    let mut pending = 0;
    loop {
        let n = file
            .read(&mut buffer[pending..8192])
            .map_err(|_| SpoolError::InvalidBlob)?;
        if n == 0 {
            break;
        }
        count = count.checked_add(n as u64).ok_or(SpoolError::InvalidBlob)?;
        if count > blob.bytes {
            return Err(SpoolError::InvalidBlob);
        }
        hash.update(&buffer[pending..pending + n]);
        let total = pending + n;
        pending = match std::str::from_utf8(&buffer[..total]) {
            Ok(_) => 0,
            Err(e) if e.error_len().is_none() => {
                let left = total - e.valid_up_to();
                buffer.copy_within(e.valid_up_to()..total, 0);
                left
            }
            Err(_) => return Err(SpoolError::InvalidBlob),
        };
    }
    if pending != 0 || count != blob.bytes || format!("{:x}", hash.finalize()) != blob.hash {
        return Err(SpoolError::InvalidBlob);
    }
    Ok(())
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    pub(super) fn fixture() -> (tempfile::TempDir, ConfinedDir, FinishSpool) {
        let temp = tempfile::tempdir().unwrap();
        orch_core::test_support::assert_hermetic(temp.path());
        let root = ConfinedDir::open(temp.path()).unwrap();
        root.create_dir("spool")
            .unwrap()
            .create_dir("finish")
            .unwrap();
        root.create_dir("blobs").unwrap().create_dir("tmp").unwrap();
        let spool = FinishSpool::open(&root).unwrap();
        (temp, root, spool)
    }
    pub(in crate::data_dir) fn record() -> FinishRecordV2 {
        FinishRecordV2 {
            project: "project".into(),
            run: "run".into(),
            task: "task".into(),
            agent: "agent".into(),
            lineage: "lineage".into(),
            epoch: 7,
            status: RunStatus::Failed,
            finished_at: "2026-11-29T00:00:00.000Z".into(),
            result: Some("summary".into()),
            error: None,
            error_kind: Some(AdapterErrorKind::ProcessCrash),
            tokens: Some(TokenUsage::default()),
            usage: FinishUsage {
                tokens_output: Some(0),
                model: Some(String::new()),
                ..Default::default()
            },
            last_event_number: Some(5),
            event_gaps: vec![(2, 3)],
            policy: FinishPolicy {
                attempt: 1,
                max_attempts: 3,
                task_autonomous: false,
                remote_controlled: false,
                approval_policy: None,
                completion_override: None,
                local_accounting: true,
                runtime_ms: 1200,
                remove_workspace: true,
                now_ms: 1_796_000_000_000,
                retry: Some(RetryObservation {
                    next_attempt: 2,
                    base_delay_ms: 100,
                    max_delay_ms: 1000,
                    sampled_delay_ms: 137,
                    due_at_ms: 1_796_000_000_137,
                }),
            },
        }
    }
    pub(super) fn selected(spool: &FinishSpool) -> SelectedFinish {
        spool.select().unwrap().selected.unwrap()
    }
    pub(super) fn path(temp: &tempfile::TempDir, f: &FinishRecordV2) -> std::path::PathBuf {
        temp.path()
            .join("spool/finish")
            .join(finish_file_name(&f.project, &f.run))
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_sweep_waits_for_checked_publications_however_old() {
        use super::super::tests::SweepAtPublish;
        use crate::blob::TemporarySweep;

        let (temp, _root, mut spool) = fixture();
        let swept = SweepAtPublish::install(&mut spool, temp.path());
        let blob = spool.write_error("synthetic error text").unwrap();
        assert_eq!(spool.read_error(&blob).unwrap(), "synthetic error text");
        spool.write_checked(&record()).unwrap();
        assert_eq!(*swept.lock().unwrap(), [TemporarySweep::Deferred; 2]);
        assert!(spool.temporary.list().unwrap().is_empty());
    }

    #[test]
    fn traversal_passes_parked_v2_and_retires_only_exact_later_record() {
        let (temp, root, spool) = fixture();
        let a = record();
        let mut b = a.clone();
        b.run = "later".into();
        spool.write_checked(&a).unwrap();
        spool.write_checked(&b).unwrap();
        let first = spool.traverse(&FinishTraversal::default()).unwrap();
        assert_eq!(first.pending, 2);
        assert_eq!(first.unexamined, 1);
        assert!(!first.exhausted());
        let parked = first.entry.unwrap().unwrap();
        let second = spool.traverse(&first.cursor).unwrap();
        assert_eq!(second.unexamined, 0);
        assert!(!second.exhausted());
        let committed = second.entry.unwrap().unwrap();
        assert_ne!(parked.name, committed.name);
        // Lookup is not a second publication or writer submission.
        let StoredFinish::V2(f) = committed.finish() else {
            panic!("v2")
        };
        let exact = spool.select_exact(f).unwrap().unwrap();
        spool.acknowledge(&exact).unwrap();
        assert_eq!(
            std::fs::read(temp.path().join("spool/finish").join(&parked.name)).unwrap(),
            encode_v2(match parked.finish() {
                StoredFinish::V2(f) => f,
                _ => panic!("v2"),
            })
            .unwrap()
        );
        let changed = spool.traverse(&second.cursor).unwrap();
        assert!(changed.changed);
        assert!(!changed.exhausted());
        assert_eq!(changed.pending, 1);
        let reopened = FinishSpool::open(&root).unwrap();
        let pass = reopened.traverse(&FinishTraversal::default()).unwrap();
        assert!(!pass.exhausted());
        assert_eq!(pass.pending, 1);
        assert_eq!(pass.entry.unwrap().unwrap().name, parked.name);
    }

    #[test]
    fn traversal_cancelled_result_and_replacement_cannot_clear_inventory() {
        let (temp, _root, spool) = fixture();
        let f = record();
        spool.write_checked(&f).unwrap();
        let cursor = FinishTraversal::default();
        let cancelled = spool.traverse(&cursor).unwrap();
        let old = cancelled.entry.unwrap().unwrap();
        // Dropping an async result must leave the input cursor reusable.
        let retry = spool.traverse(&cursor).unwrap();
        assert_eq!(retry.entry.unwrap().unwrap().name, old.name);
        let mut replacement = f.clone();
        replacement.result = Some("changed".into());
        std::fs::write(path(&temp, &f), encode_v2(&replacement).unwrap()).unwrap();
        let end = spool.traverse(&cancelled.cursor).unwrap();
        assert!(end.changed);
        assert!(!end.exhausted());
        assert!(matches!(spool.select_exact(&f), Err(SpoolError::Conflict)));
        assert!(matches!(spool.acknowledge(&old), Err(SpoolError::Conflict)));
        assert!(path(&temp, &f).exists());
    }

    #[test]
    fn traversal_retains_unsupported_and_damaged_entries_without_hiding_later_work() {
        let (temp, _root, spool) = fixture();
        let mut records = Vec::new();
        for run in ["one", "two", "three"] {
            let mut f = record();
            f.run = run.into();
            spool.write_checked(&f).unwrap();
            records.push(f);
        }
        records.sort_by_key(|f| finish_file_name(&f.project, &f.run));
        std::fs::write(path(&temp, &records[0]), br#"{"version":99}"#).unwrap();
        std::fs::write(path(&temp, &records[1]), b"damaged").unwrap();
        let first = spool.traverse(&FinishTraversal::default()).unwrap();
        assert!(matches!(
            first.entry,
            Some(Err(SpoolError::UnsupportedVersion))
        ));
        assert_eq!(first.unexamined, 2);
        let second = spool.traverse(&first.cursor).unwrap();
        assert_eq!(
            second.entry.unwrap().unwrap().finish(),
            &StoredFinish::Damaged
        );
        let third = spool.traverse(&second.cursor).unwrap();
        assert!(!third.exhausted());
        assert_eq!(third.pending, 3); // Exhaustion is never an admission decision.
        assert_eq!(
            third.entry.unwrap().unwrap().finish(),
            &StoredFinish::V2(Box::new(records[2].clone()))
        );
        assert!(matches!(
            spool.select_exact(&records[0]),
            Err(SpoolError::UnsupportedVersion)
        ));
        assert!(matches!(
            spool.select_exact(&records[1]),
            Err(SpoolError::Conflict)
        ));
        for f in &records {
            assert!(path(&temp, f).exists());
        }
    }

    #[test]
    fn traversal_reports_new_work_and_changed_error_after_last_record() {
        let (temp, _root, spool) = fixture();
        let mut f = record();
        f.error = Some(spool.write_error("full error").unwrap());
        spool.write_checked(&f).unwrap();
        let first = spool.traverse(&FinishTraversal::default()).unwrap();
        assert!(!first.exhausted());
        let mut later = record();
        later.run = "new record".into();
        spool.write_checked(&later).unwrap();
        let end = spool.traverse(&first.cursor).unwrap();
        assert!(end.changed);
        assert!(!end.exhausted());
        assert_eq!(end.pending, 2);
        assert_eq!(end.unexamined, 1);
        // A fresh pass observes both; later modification of referenced bytes
        // also invalidates its claim to stable completion.
        let a = spool.traverse(&FinishTraversal::default()).unwrap();
        let b = spool.traverse(&a.cursor).unwrap();
        assert!(!b.exhausted());
        assert!(spool.traverse(&b.cursor).unwrap().exhausted());
        let blob = f.error.as_ref().unwrap();
        std::fs::write(
            temp.path()
                .join("spool/error-blobs/objects")
                .join(&blob.hash),
            b"wrong text",
        )
        .unwrap();
        let changed = spool.traverse(&b.cursor).unwrap();
        assert!(changed.changed);
        assert!(!changed.exhausted());
        assert!(matches!(
            spool.select_exact(&f),
            Err(SpoolError::InvalidBlob)
        ));
        assert!(path(&temp, &f).exists());
    }

    #[test]
    fn exact_retirement_reconciles_ambiguous_publication_without_second_write() {
        for step in [Step::Publish, Step::SyncFinish, Step::SyncScratchAfter] {
            let (_temp, root, mut spool) = fixture();
            let mut parked = record();
            parked.run = "parked".into();
            spool.write_checked(&parked).unwrap();
            let f = record();
            spool.hooks = Box::new(Fault {
                step,
                after: true,
                kill: false,
            });
            assert!(spool.write_checked(&f).is_err());
            drop(spool); // Writer committed; reopen and reconcile, do not submit again.
            let mut spool = FinishSpool::open(&root).unwrap();
            spool.hooks = Box::new(Fault {
                step: Step::Write,
                after: false,
                kill: false,
            });
            let exact = spool.select_exact(&f).unwrap().unwrap();
            spool.acknowledge(&exact).unwrap();
            spool.acknowledge(&exact).unwrap();
            assert!(spool.select_exact(&f).unwrap().is_none());
            assert!(spool.select_exact(&parked).unwrap().is_some());
        }
    }

    #[test]
    fn exact_missing_error_directory_preserves_normal_expected_finish() {
        missing_error_directory_preserves_finish(false);
    }

    #[test]
    fn exact_missing_error_directory_preserves_oversized_expected_finish() {
        missing_error_directory_preserves_finish(true);
    }

    fn missing_error_directory_preserves_finish(oversized: bool) {
        let (temp, _root, spool) = fixture();
        let mut f = record();
        let blob = spool.write_error("complete error").unwrap();
        f.error = Some(blob.clone());
        spool.write_checked(&f).unwrap();
        let selected = spool.select_exact(&f).unwrap().unwrap();
        let original = std::fs::read(path(&temp, &f)).unwrap();
        let objects = temp.path().join("spool/error-blobs/objects");
        let retained = temp.path().join("retained-objects");
        std::fs::rename(&objects, &retained).unwrap();
        let mut expected = f.clone();
        if oversized {
            expected.result = Some("\n".repeat(INLINE_TEXT_MAX_BYTES));
            assert!(matches!(encode_v2(&expected), Err(SpoolError::TooLarge)));
        }
        assert!(matches!(
            spool.select_exact(&expected),
            Err(SpoolError::InvalidBlob)
        ));
        assert!(matches!(
            spool.read_error(&blob),
            Err(SpoolError::InvalidBlob)
        ));
        assert!(matches!(spool.select(), Err(SpoolError::InvalidBlob)));
        assert!(matches!(
            spool.traverse(&FinishTraversal::default()).unwrap().entry,
            Some(Err(SpoolError::InvalidBlob))
        ));
        assert!(matches!(
            spool.acknowledge(&selected),
            Err(SpoolError::InvalidBlob)
        ));
        assert!(matches!(
            spool.write_checked(&f),
            Err(SpoolError::InvalidBlob)
        ));
        assert_eq!(std::fs::read(path(&temp, &f)).unwrap(), original);
        std::fs::rename(&retained, &objects).unwrap();
        assert_eq!(spool.read_error(&blob).unwrap(), "complete error");
        assert!(spool.select_exact(&f).unwrap().is_some());
        spool.acknowledge(&selected).unwrap();
        assert!(spool.select_exact(&f).unwrap().is_none());
    }

    #[test]
    fn exact_absence_does_not_require_an_encodable_expected_envelope() {
        let (_temp, _root, spool) = fixture();
        let mut f = record();
        f.result = Some("\n".repeat(INLINE_TEXT_MAX_BYTES));
        assert!(matches!(encode_v2(&f), Err(SpoolError::TooLarge)));
        assert!(spool.select_exact(&f).unwrap().is_none());
    }

    #[test]
    fn exact_absence_accepts_oversized_expected_only_after_durable_lookup() {
        for oversized in [false, true] {
            let (_temp, _root, mut spool) = fixture();
            let mut f = record();
            if oversized {
                f.result = Some("\n".repeat(INLINE_TEXT_MAX_BYTES));
                assert!(matches!(encode_v2(&f), Err(SpoolError::TooLarge)));
            }
            for after in [false, true] {
                spool.hooks = Box::new(Fault {
                    step: Step::SyncRemoval,
                    after,
                    kill: false,
                });
                assert!(matches!(spool.select_exact(&f), Err(SpoolError::Io(_))));
            }
            spool.hooks = Box::new(Direct);
            assert!(spool.select_exact(&f).unwrap().is_none());
        }
    }

    #[test]
    fn exact_present_entries_never_grant_oversized_expected_removal() {
        let (temp, _root, spool) = fixture();
        let f = record();
        spool.write_checked(&f).unwrap();
        let old = spool.select_exact(&f).unwrap().unwrap();
        let mut oversized = f.clone();
        oversized.result = Some("\n".repeat(INLINE_TEXT_MAX_BYTES));
        assert!(matches!(
            spool.select_exact(&oversized),
            Err(SpoolError::TooLarge)
        ));
        let original = std::fs::read(path(&temp, &f)).unwrap();
        assert_eq!(original, encode_v2(&f).unwrap());
        let mut changed = f.clone();
        changed.result = Some("replacement".into());
        let replacement = encode_v2(&changed).unwrap();
        std::fs::write(path(&temp, &f), &replacement).unwrap();
        assert!(matches!(spool.select_exact(&f), Err(SpoolError::Conflict)));
        assert!(matches!(spool.acknowledge(&old), Err(SpoolError::Conflict)));
        assert!(spool.select_exact(&oversized).is_err());
        assert_eq!(std::fs::read(path(&temp, &f)).unwrap(), replacement);
        for damage in [b"damaged".as_slice(), br#"{"version":99}"#] {
            std::fs::write(path(&temp, &f), damage).unwrap();
            assert!(spool.select_exact(&f).is_err());
            assert!(spool.select_exact(&oversized).is_err());
            assert!(spool.acknowledge(&old).is_err());
            assert_eq!(std::fs::read(path(&temp, &f)).unwrap(), damage);
        }
    }

    #[test]
    fn exact_absence_is_not_reported_durable_until_directory_sync_succeeds() {
        let (_temp, _root, mut spool) = fixture();
        let f = record();
        spool.hooks = Box::new(Fault {
            step: Step::SyncRemoval,
            after: false,
            kill: false,
        });
        assert!(spool.select_exact(&f).is_err());
        spool.hooks = Box::new(Direct);
        assert!(spool.select_exact(&f).unwrap().is_none());
    }

    #[test]
    fn traversal_interruption_restarts_and_exhausts_a_stable_retained_backlog() {
        let (temp, root, spool) = fixture();
        let mut before = Vec::new();
        for n in 0..17 {
            let mut f = record();
            f.run = format!("retained-{n}");
            spool.write_checked(&f).unwrap();
            before.push((path(&temp, &f), encode_v2(&f).unwrap()));
        }
        let mut cursor = FinishTraversal::default();
        for _ in 0..4 {
            let step = spool.traverse(&cursor).unwrap();
            assert!(!step.exhausted());
            cursor = step.cursor;
        }
        drop(cursor);
        drop(spool); // Interrupted recovery performs no retirement.
        let spool = FinishSpool::open(&root).unwrap();
        let mut cursor = FinishTraversal::default();
        let mut seen = std::collections::BTreeSet::new();
        for n in 0..17 {
            let step = spool.traverse(&cursor).unwrap();
            assert_eq!(step.unexamined, 16 - n);
            assert_eq!(step.pending, 17);
            assert!(!step.exhausted());
            assert!(seen.insert(step.entry.unwrap().unwrap().name));
            cursor = step.cursor;
        }
        let done = spool.traverse(&cursor).unwrap();
        assert!(done.entry.is_none());
        assert!(done.exhausted());
        for (path, bytes) in before {
            assert_eq!(std::fs::read(path).unwrap(), bytes);
        }
    }

    #[test]
    fn traversal_lists_the_directory_as_a_pass_begins_and_ends_only() {
        let (_temp, _root, spool) = fixture();
        for run in ["one", "two", "three"] {
            let mut f = record();
            f.run = run.into();
            spool.write_checked(&f).unwrap();
        }
        let before = LISTINGS.get();
        let mut cursor = FinishTraversal::default();
        let mut seen = Vec::new();
        loop {
            let step = spool.traverse(&cursor).unwrap();
            assert_eq!(step.pending, 3);
            seen.push(LISTINGS.get() - before);
            if step.entry.is_none() {
                assert!(step.exhausted());
                break;
            }
            cursor = step.cursor;
        }
        assert_eq!(seen, [1, 1, 1, 2]);
    }

    /// Changes made around this handle, which only a listing can find.
    #[test]
    fn traversal_finds_a_foreign_change_before_the_pass_ends() {
        for change in ["added", "removed", "edited", "unknown"] {
            let (temp, _root, spool) = fixture();
            let mut records = Vec::new();
            for run in ["one", "two", "three"] {
                let mut f = record();
                f.run = run.into();
                spool.write_checked(&f).unwrap();
                records.push(f);
            }
            records.sort_by_key(|f| finish_file_name(&f.project, &f.run));
            let first = spool.traverse(&FinishTraversal::default()).unwrap();
            // The first record is already examined.
            let examined = path(&temp, &records[0]);
            match change {
                "added" => {
                    let mut f = record();
                    f.run = "added".into();
                    std::fs::copy(&examined, path(&temp, &f)).unwrap();
                }
                "removed" => std::fs::remove_file(&examined).unwrap(),
                "edited" => std::fs::write(&examined, b"damaged").unwrap(),
                _ => std::fs::write(examined.with_file_name("unknown"), b"x").unwrap(),
            }
            let mut step = first;
            while step.entry.is_some() {
                step = spool.traverse(&step.cursor).unwrap();
            }
            assert!(step.changed, "{change}");
            assert!(!step.exhausted(), "{change}");
            assert_eq!(
                step.pending,
                match change {
                    "added" => 4,
                    "removed" => 2,
                    _ => 3,
                },
                "{change}"
            );
            assert_eq!(step.unrecognized.len(), usize::from(change == "unknown"));
        }
    }

    #[test]
    fn traversal_mutating_operation_invalidates_pass_even_with_equal_inventory() {
        let (_temp, _root, spool) = fixture();
        let f = record();
        spool.write_checked(&f).unwrap();
        let first = spool.traverse(&FinishTraversal::default()).unwrap();
        assert!(!first.exhausted());
        // An equal publication only resyncs; invalidation must not depend on
        // filesystem timestamp resolution or inode reuse between steps.
        spool.write_checked(&f).unwrap();
        let after = spool.traverse(&first.cursor).unwrap();
        assert!(after.changed);
        assert!(!after.exhausted());
        assert_eq!(after.pending, 1);
        let fresh = spool.traverse(&FinishTraversal::default()).unwrap();
        assert!(!fresh.exhausted());
        let closed = spool.traverse(&fresh.cursor).unwrap();
        assert!(closed.exhausted());
        assert_eq!(
            fresh.entry.unwrap().unwrap().finish(),
            &StoredFinish::V2(Box::new(f))
        );
    }

    #[test]
    fn absent_and_empty_outcomes_and_zero_tokens_remain_distinct() {
        let (_temp, _root, spool) = fixture();
        let mut absent = record();
        absent.result = None;
        absent.error = None;
        absent.tokens = None;
        absent.usage = FinishUsage::default();
        spool.write_checked(&absent).unwrap();
        let mut empty = absent.clone();
        empty.result = Some(String::new());
        empty.error = Some(spool.write_error("").unwrap());
        empty.tokens = Some(TokenUsage::default());
        empty.usage.tokens_input = Some(0);
        empty.usage.model = Some(String::new());
        empty.usage.adapter_version = Some(String::new());
        assert_ne!(encode_v2(&absent).unwrap(), encode_v2(&empty).unwrap());
        assert!(matches!(
            spool.write_checked(&empty),
            Err(SpoolError::Conflict)
        ));
        let selected_absent = selected(&spool);
        assert_eq!(
            selected_absent.finish(),
            &StoredFinish::V2(Box::new(absent))
        );
        spool.acknowledge(&selected_absent).unwrap();
        spool.write_checked(&empty).unwrap();
        assert_eq!(
            selected(&spool).finish(),
            &StoredFinish::V2(Box::new(empty.clone()))
        );
        assert_eq!(spool.read_error(empty.error.as_ref().unwrap()).unwrap(), "");
    }

    #[test]
    fn no_result_preserves_n5_long_identity_and_retry_cap_exceptions() {
        for field in ["run", "task"] {
            let (_temp, _root, spool) = fixture();
            let mut f = record();
            f.result = None;
            let long = "x".repeat(65_537);
            if field == "run" {
                f.run = long;
            } else {
                f.task = long;
            }
            let retry = f.policy.retry.as_mut().unwrap();
            retry.base_delay_ms = 10_000; // Domain min(base * 2^n, max).
            retry.max_delay_ms = 1000;
            retry.sampled_delay_ms = 1000;
            retry.due_at_ms = f.policy.now_ms + 1000;
            spool.write_checked(&f).unwrap();
            assert_eq!(selected(&spool).finish(), &StoredFinish::V2(Box::new(f)));
            spool.acknowledge(&selected(&spool)).unwrap();
        }
    }

    #[test]
    fn absent_v2_observation_fields_are_not_synthesized_as_null() {
        let (temp, _root, spool) = fixture();
        let f = record();
        for field in [
            "error",
            "tokens",
            "error_kind",
            "result",
            "last_event_number",
        ] {
            let mut json: serde_json::Value =
                serde_json::from_slice(&encode_v2(&f).unwrap()).unwrap();
            json["finish"].as_object_mut().unwrap().remove(field);
            std::fs::write(path(&temp, &f), serde_json::to_vec(&json).unwrap()).unwrap();
            assert_eq!(selected(&spool).finish(), &StoredFinish::Damaged, "{field}");
        }
        let mut json: serde_json::Value = serde_json::from_slice(&encode_v2(&f).unwrap()).unwrap();
        json["finish"]["usage"]
            .as_object_mut()
            .unwrap()
            .remove("tokens_input");
        std::fs::write(path(&temp, &f), serde_json::to_vec(&json).unwrap()).unwrap();
        assert_eq!(selected(&spool).finish(), &StoredFinish::Damaged);
    }

    #[test]
    fn frozen_v2_bytes_and_dispatch_are_stable() {
        let bytes = include_bytes!("fixtures/v2.json");
        assert_eq!(encode_v2(&record()).unwrap(), bytes);
        let (temp, _root, spool) = fixture();
        std::fs::write(path(&temp, &record()), bytes).unwrap();
        assert_eq!(
            selected(&spool).finish(),
            &StoredFinish::V2(Box::new(record()))
        );
    }

    #[test]
    fn full_errors_are_independent_from_result_and_nullable_usage_after_reopen() {
        let (_temp, root, spool) = fixture();
        let mut a = record();
        let mut b = a.clone();
        b.run = "other".into();
        let error = "é".repeat(100_000);
        a.error = Some(spool.write_error(&error).unwrap());
        b.error = Some(spool.write_error(&(error.clone() + "different")).unwrap());
        assert_ne!(a.error, b.error);
        spool.write_checked(&a).unwrap();
        let mut conflicting = a.clone();
        conflicting.error = b.error.clone();
        // Identical old v1 facts and independent summary, different full error:
        // equivalence must not collapse them or overwrite the first record.
        assert!(matches!(
            spool.write_checked(&conflicting),
            Err(SpoolError::Conflict)
        ));
        spool.write_checked(&b).unwrap();
        drop(spool);
        let spool = FinishSpool::open(&root).unwrap();
        let mut found = Vec::new();
        while let Some(s) = spool.select().unwrap().selected {
            let StoredFinish::V2(f) = s.finish() else {
                panic!("wrong version")
            };
            assert_eq!(f.result.as_deref(), Some("summary"));
            assert_eq!(f.usage.tokens_input, None);
            assert_eq!(f.usage.tokens_output, Some(0));
            assert_eq!(f.usage.model.as_deref(), Some(""));
            assert_eq!(f.usage.adapter_version, None);
            let text = spool.read_error(f.error.as_ref().unwrap()).unwrap();
            assert!(text == error || text == error.clone() + "different");
            found.push((**f).clone());
            spool.acknowledge(&s).unwrap();
            // Retirement never deletes error pins.
            assert_eq!(spool.read_error(f.error.as_ref().unwrap()).unwrap(), text);
        }
        assert!(found.contains(&a) && found.contains(&b));
    }

    #[test]
    fn legacy_bytes_keep_original_checksum_and_require_independent_disposition() {
        let (_temp, _root, spool) = fixture();
        let old = FinishRecord {
            project: "project".into(),
            run: "run".into(),
            lineage: "old".into(),
            epoch: 1,
            status: RunStatus::Failed,
            finished_at: "then".into(),
            result: None,
            usage: None,
            last_event_number: None,
        };
        let bytes = encode(&old).unwrap();
        assert_eq!(
            std::str::from_utf8(&bytes).unwrap(),
            concat!(
                "{\"version\":1,\"finish\":{\"project\":\"project\",\"run\":\"run\",\"lineage\":\"old\",\"epoch\":1,",
                "\"status\":\"failed\",\"finished_at\":\"then\",\"result\":null,\"usage\":null,\"last_event_number\":null},",
                "\"checksum\":\"0bb5d5250e28250912d97da559f0e0950f58935704dc8050ac62c9c0c7d9fa4c\"}"
            )
        );
        spool.write(&old).unwrap();
        let s = selected(&spool);
        assert_eq!(s.finish(), &StoredFinish::Legacy(Box::new(old)));
        drop(s); // Uncertain recovery/cancelled application retains it.
        assert!(spool.select().unwrap().selected.is_some());
        // Synthetic authoritative already-settled proof, not conversion.
        spool.acknowledge(&selected(&spool)).unwrap();
    }

    #[test]
    fn unsupported_version_is_retained_and_legacy_entry_never_deletes_v2() {
        let (temp, _root, spool) = fixture();
        let f = record();
        spool.write_checked(&f).unwrap();
        assert!(matches!(
            spool.replay(|_| Ok::<_, ()>(ReplayDisposition::Committed)),
            Err(ReplayError::Spool(SpoolError::RecoveryRequired))
        ));
        let mut json: serde_json::Value = serde_json::from_slice(&encode_v2(&f).unwrap()).unwrap();
        json["version"] = 999.into();
        let bytes = serde_json::to_vec(&json).unwrap();
        std::fs::write(path(&temp, &f), &bytes).unwrap();
        assert!(matches!(
            spool.select(),
            Err(SpoolError::UnsupportedVersion)
        ));
        assert!(matches!(spool.write_checked(&f), Err(SpoolError::Conflict)));
        assert_eq!(std::fs::read(path(&temp, &f)).unwrap(), bytes);
    }

    #[test]
    fn oversized_future_and_indeterminate_versions_are_retained_by_both_readers() {
        for len in [
            MAX_FINISH_BYTES - 1,
            MAX_FINISH_BYTES,
            MAX_FINISH_BYTES + 1,
            MAX_FINISH_BYTES * 2,
        ] {
            for late in [false, true] {
                let (temp, _root, spool) = fixture();
                let f = record();
                let template = if late {
                    r#"{"future":"","version":99}"#
                } else {
                    r#"{"version":99,"future":""}"#
                };
                let bytes = template
                    .replacen(
                        r#""""#,
                        &format!("\"{}\"", "x".repeat(len - template.len())),
                        1,
                    )
                    .into_bytes();
                assert_eq!(bytes.len(), len);
                spool.write_checked(&f).unwrap();
                let prior = selected(&spool);
                std::fs::write(path(&temp, &f), &bytes).unwrap();
                assert!(spool.acknowledge(&prior).is_err());
                assert!(spool.select().is_err(), "checked len={len} late={late}");
                assert!(
                    spool
                        .replay(|_| Ok::<_, ()>(ReplayDisposition::Committed))
                        .is_err(),
                    "legacy len={len} late={late}"
                );
                assert!(matches!(spool.write_checked(&f), Err(SpoolError::Conflict)));
                let legacy = FinishRecord {
                    project: f.project.clone(),
                    run: f.run.clone(),
                    lineage: "old".into(),
                    epoch: 1,
                    status: RunStatus::Failed,
                    finished_at: "then".into(),
                    result: None,
                    usage: None,
                    last_event_number: None,
                };
                assert!(spool.write(&legacy).is_err());
                assert_eq!(std::fs::read(path(&temp, &f)).unwrap(), bytes);
            }
        }
    }

    #[test]
    fn oversized_indeterminate_version_is_retained_without_scanning_the_tail() {
        for prefix in ["X", r#"{"future":""#, r#"{"version":"future","padding":""#] {
            let (temp, _root, spool) = fixture();
            let f = record();
            let bytes = format!("{prefix}{}", "x".repeat(MAX_FINISH_BYTES * 2)).into_bytes();
            std::fs::write(path(&temp, &f), &bytes).unwrap();
            assert!(spool.select().is_err());
            assert!(
                spool
                    .replay(|_| Ok::<_, ()>(ReplayDisposition::Committed))
                    .is_err()
            );
            assert_eq!(std::fs::read(path(&temp, &f)).unwrap(), bytes);
        }
    }

    #[test]
    fn version_number_cut_by_probe_boundary_is_indeterminate() {
        let (temp, _root, spool) = fixture();
        let f = record();
        let start = "{\"version\":";
        let bytes = format!("{start}{}199}}", " ".repeat(MAX_FINISH_BYTES - start.len()));
        std::fs::write(path(&temp, &f), &bytes).unwrap();
        assert!(matches!(spool.select(), Err(SpoolError::RecoveryRequired)));
        assert!(
            spool
                .replay(|_| Ok::<_, ()>(ReplayDisposition::Committed))
                .is_err()
        );
        assert_eq!(std::fs::read(path(&temp, &f)).unwrap(), bytes.as_bytes());
    }

    #[test]
    fn supported_oversized_damage_keeps_conditional_ack_and_legacy_discard() {
        for version in [1, 2] {
            let (temp, _root, spool) = fixture();
            let f = record();
            let bytes = format!(
                "{{\"version\":{version},\"padding\":\"{}",
                "x".repeat(MAX_FINISH_BYTES)
            );
            std::fs::write(path(&temp, &f), &bytes).unwrap();
            let s = selected(&spool);
            assert_eq!(s.finish(), &StoredFinish::Damaged);
            let mut replacement = bytes.clone().into_bytes();
            *replacement.last_mut().unwrap() = b'y';
            std::fs::write(path(&temp, &f), &replacement).unwrap();
            assert!(matches!(spool.acknowledge(&s), Err(SpoolError::Conflict)));
            assert!(matches!(spool.write_checked(&f), Err(SpoolError::Conflict)));
            spool.acknowledge(&selected(&spool)).unwrap();
            std::fs::write(path(&temp, &f), &bytes).unwrap();
            let replay = spool.replay(|_| Ok::<_, ()>(ReplayDisposition::Committed));
            if version == 1 {
                assert_eq!(replay.unwrap().discarded, 1);
                assert!(!path(&temp, &f).exists());
            } else {
                assert!(replay.is_err());
                assert_eq!(std::fs::read(path(&temp, &f)).unwrap(), bytes.as_bytes());
            }
        }
    }

    #[test]
    fn changed_record_cannot_be_acknowledged_or_overwritten() {
        let (temp, _root, spool) = fixture();
        let f = record();
        spool.write_checked(&f).unwrap();
        spool.write_checked(&f).unwrap();
        let s = selected(&spool);
        let mut other = f.clone();
        other.result = Some("different".into());
        assert!(matches!(
            spool.write_checked(&other),
            Err(SpoolError::Conflict)
        ));
        std::fs::write(path(&temp, &f), encode_v2(&other).unwrap()).unwrap();
        assert!(matches!(spool.acknowledge(&s), Err(SpoolError::Conflict)));
        assert_eq!(
            selected(&spool).finish(),
            &StoredFinish::V2(Box::new(other))
        );
        std::fs::write(path(&temp, &f), b"damaged").unwrap();
        assert!(matches!(spool.acknowledge(&s), Err(SpoolError::Conflict)));
        assert!(matches!(spool.write_checked(&f), Err(SpoolError::Conflict)));
        let damaged = selected(&spool);
        assert_eq!(damaged.finish(), &StoredFinish::Damaged);
        spool.acknowledge(&damaged).unwrap();
        spool.acknowledge(&damaged).unwrap();
    }

    #[test]
    fn missing_changed_invalid_utf8_or_wrong_length_error_blocks_application_and_ack() {
        for kind in ["missing", "digest", "utf8", "length"] {
            let (temp, _root, spool) = fixture();
            let mut f = record();
            f.error = Some(spool.write_error("full error").unwrap());
            spool.write_checked(&f).unwrap();
            let s = selected(&spool);
            let b = f.error.as_ref().unwrap();
            let object = temp.path().join("spool/error-blobs/objects").join(&b.hash);
            match kind {
                "missing" => std::fs::remove_file(&object).unwrap(),
                "digest" => std::fs::write(&object, b"same size!").unwrap(),
                "utf8" => std::fs::write(&object, [255; 10]).unwrap(),
                _ => std::fs::write(&object, b"short").unwrap(),
            }
            assert!(spool.select().is_err(), "{kind}");
            assert!(spool.acknowledge(&s).is_err(), "{kind}");
            assert!(spool.read_error(b).is_err(), "{kind}");
            assert!(path(&temp, &f).exists());
        }
    }

    #[test]
    fn valid_digest_non_utf8_and_split_codepoints_are_checked() {
        let (temp, _root, spool) = fixture();
        let mut f = record();
        let text = "a".repeat(8191) + "😀";
        f.error = Some(spool.write_error(&text).unwrap());
        spool.write_checked(&f).unwrap();
        assert!(spool.select().is_ok());
        spool.acknowledge(&selected(&spool)).unwrap();
        let raw = [255u8];
        let hash = BlobHash::of(&raw).to_string();
        std::fs::write(
            temp.path().join("spool/error-blobs/objects").join(&hash),
            raw,
        )
        .unwrap();
        f.error = Some(ErrorBlob { hash, bytes: 1 });
        assert!(matches!(
            spool.write_checked(&f),
            Err(SpoolError::InvalidBlob)
        ));
    }

    #[test]
    fn bounds_integrity_and_full_encoded_size_are_enforced() {
        let (temp, _root, spool) = fixture();
        let mut f = record();
        f.result = Some("r".repeat(INLINE_TEXT_MAX_BYTES + 1));
        assert!(matches!(
            spool.write_checked(&f),
            Err(SpoolError::InvalidRecord)
        ));
        f.result = Some("\0".repeat(INLINE_TEXT_MAX_BYTES));
        assert!(matches!(spool.write_checked(&f), Err(SpoolError::TooLarge)));
        f = record();
        f.usage.tokens_input = Some(-1);
        assert!(matches!(
            spool.write_checked(&f),
            Err(SpoolError::InvalidRecord)
        ));
        f = record();
        f.event_gaps = vec![(3, 2)];
        assert!(!f.valid());
        f = record();
        let mut bytes = encode_v2(&f).unwrap();
        let i = bytes.windows(7).position(|w| w == b"summary").unwrap();
        bytes[i] = b'X';
        std::fs::write(path(&temp, &f), &bytes).unwrap();
        assert_eq!(selected(&spool).finish(), &StoredFinish::Damaged);
        spool.acknowledge(&selected(&spool)).unwrap();
        // Even very large damage is selected with bounded memory and its exact digest.
        std::fs::write(
            path(&temp, &f),
            format!(
                "{{\"version\":2,\"damage\":\"{}",
                "X".repeat(MAX_FINISH_BYTES + 1024)
            ),
        )
        .unwrap();
        spool.acknowledge(&selected(&spool)).unwrap();
        let mut moved = f.clone();
        moved.run = "different".into();
        std::fs::write(path(&temp, &f), encode_v2(&moved).unwrap()).unwrap();
        assert_eq!(selected(&spool).finish(), &StoredFinish::Damaged);
    }

    #[test]
    fn selection_does_not_hold_mutex_or_ack_on_callback_failure_or_cancellation() {
        let (_temp, root, spool) = fixture();
        let f = record();
        spool.write_checked(&f).unwrap();
        let s = selected(&spool);
        // A reentrant synthetic writer can inspect or persist without deadlock.
        spool.write_checked(&f).unwrap();
        assert!(spool.select().unwrap().selected.is_some());
        drop(s);
        drop(spool); // Callback cancellation / commit unknown: no ack.
        let spool = FinishSpool::open(&root).unwrap();
        let s = selected(&spool);
        let mut applications = std::collections::BTreeSet::new();
        assert!(applications.insert("exact-run")); // Simulated durable commit.
        drop(s); // Crash after commit, before unlink.
        let s = selected(&spool);
        assert!(!applications.insert("exact-run")); // Reconcile already committed.
        spool.acknowledge(&s).unwrap();
        assert!(spool.select().unwrap().selected.is_none());
    }

    const STEPS: [Step; 6] = [
        Step::Write,
        Step::SyncFile,
        Step::SyncScratch,
        Step::Publish,
        Step::SyncFinish,
        Step::SyncScratchAfter,
    ];
    #[derive(Debug)]
    struct Fault {
        step: Step,
        after: bool,
        kill: bool,
    }
    impl Hooks for Fault {
        fn run(
            &self,
            step: Step,
            op: &mut dyn FnMut() -> Result<(), SpoolError>,
        ) -> Result<(), SpoolError> {
            if step != self.step || self.after {
                op()?;
            }
            if step == self.step {
                if self.kill {
                    nix::sys::signal::kill(
                        nix::unistd::getpid(),
                        nix::sys::signal::Signal::SIGKILL,
                    )
                    .unwrap();
                }
                return Err(io::Error::other("synthetic spool fault").into());
            }
            Ok(())
        }
    }

    #[test]
    fn full_error_publication_faults_require_successful_durable_retry() {
        for step in STEPS {
            for after in [false, true] {
                let (_temp, _root, mut spool) = fixture();
                spool.hooks = Box::new(Fault {
                    step,
                    after,
                    kill: false,
                });
                assert!(spool.write_error("full error").is_err(), "{step:?}/{after}");
                assert!(spool.select().unwrap().selected.is_none());
                spool.hooks = Box::new(Direct);
                let mut f = record();
                f.error = Some(spool.write_error("full error").unwrap());
                spool.write_checked(&f).unwrap();
                assert_eq!(selected(&spool).finish(), &StoredFinish::V2(Box::new(f)));
            }
        }
    }

    #[test]
    fn checked_publication_and_ack_faults_are_retryable_before_and_after_every_step() {
        for step in STEPS.into_iter().chain([Step::Remove, Step::SyncRemoval]) {
            for after in [false, true] {
                let (_temp, _root, mut spool) = fixture();
                let mut f = record();
                f.error = Some(spool.write_error("full error").unwrap());
                let removal = matches!(step, Step::Remove | Step::SyncRemoval);
                if removal {
                    spool.write_checked(&f).unwrap();
                }
                let selected = if removal {
                    Some(selected(&spool))
                } else {
                    None
                };
                spool.hooks = Box::new(Fault {
                    step,
                    after,
                    kill: false,
                });
                let result = if let Some(s) = &selected {
                    spool.acknowledge(s)
                } else {
                    spool.write_checked(&f)
                };
                assert!(result.is_err(), "{step:?}/{after}");
                spool.hooks = Box::new(Direct);
                if let Some(s) = &selected {
                    spool.acknowledge(s).unwrap();
                } else {
                    spool.write_checked(&f).unwrap();
                    let s = self::selected(&spool);
                    assert_eq!(s.finish(), &StoredFinish::V2(Box::new(f)));
                    spool.acknowledge(&s).unwrap();
                }
                assert!(spool.select().unwrap().selected.is_none());
            }
        }
    }

    #[test]
    fn checked_crash_child() {
        let Ok(root) = std::env::var("ORCH_CHECKED_SPOOL_CRASH_ROOT") else {
            return;
        };
        let mut spool =
            FinishSpool::open(&ConfinedDir::open(std::path::Path::new(&root)).unwrap()).unwrap();
        let mut f = record();
        f.error = Some(spool.write_error("full error").unwrap());
        let index: usize = std::env::var("ORCH_CHECKED_SPOOL_CRASH_STEP")
            .unwrap()
            .parse()
            .unwrap();
        let after = std::env::var("ORCH_CHECKED_SPOOL_CRASH_AFTER").unwrap() == "true";
        spool.hooks = Box::new(Fault {
            step: STEPS[index],
            after,
            kill: true,
        });
        spool.write_checked(&f).unwrap();
        panic!("crash hook did not kill publisher");
    }

    #[test]
    fn checked_kill_reopen_never_exposes_partial_record_or_missing_error() {
        use std::os::unix::process::ExitStatusExt;
        for (index, step) in STEPS.iter().enumerate() {
            for after in [false, true] {
                let (temp, root, spool) = fixture();
                drop(spool);
                let output = super::super::tests::crash_command(temp.path())
                    .args([
                        "--exact",
                        "data_dir::spool::checked::tests::checked_crash_child",
                    ])
                    .env("ORCH_CHECKED_SPOOL_CRASH_ROOT", temp.path())
                    .env("ORCH_CHECKED_SPOOL_CRASH_STEP", index.to_string())
                    .env("ORCH_CHECKED_SPOOL_CRASH_AFTER", after.to_string())
                    .output()
                    .unwrap();
                assert_eq!(output.status.signal(), Some(9), "{output:?}");
                let spool = FinishSpool::open(&root).unwrap();
                let s = spool.select().unwrap().selected;
                let published = matches!(step, Step::SyncFinish | Step::SyncScratchAfter)
                    || (*step == Step::Publish && after);
                assert_eq!(s.is_some(), published, "{step:?}/{after}");
                if let Some(s) = s {
                    let StoredFinish::V2(f) = s.finish() else {
                        panic!("partial record")
                    };
                    assert_eq!(
                        spool.read_error(f.error.as_ref().unwrap()).unwrap(),
                        "full error"
                    );
                    spool.acknowledge(&s).unwrap();
                }
            }
        }
    }
}
