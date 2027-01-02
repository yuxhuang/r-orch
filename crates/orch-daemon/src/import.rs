//! Offline bounded import. No daemon, protocol operation or storage handle escapes.
mod archive;
pub use archive::{ArchiveImportRequest, import_archive_stopped};
mod confirmed;
mod space;

use confirmed::SourceBinding;
#[cfg(test)]
use native_tests::stage;
#[cfg(test)]
pub(crate) use native_tests::stop_after_import_rows;
use orch_core::store::{Caller, Principal};
use orch_infra::data_dir::confined::{ConfinedDir, ConfinedError};
use orch_infra::data_dir::{DataDir, Holder, ImportGuard, LockKind, paths};
use orch_infra::import::completion::{BudgetedCompletion, CompletionError};
use orch_infra::import::memory::{
    Budget, CatalogueError, Mechanism, MemoryFailure, MemoryLimit, Phase, Reservation,
};
use orch_infra::import::{ImportBatch, preflight};
use orch_infra::sqlite::{
    ImportReadWindow, SqliteError, SqliteMemory, SqliteStorage, StorageOptions, WriteOutcome,
};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

/// Where a test may hold or latch a ledger charge at a named point of one invocation
/// (keyed by its destination); production has no such point.
#[cfg(not(test))]
fn stage(_: &Path, _: &'static str, _: &Budget) -> Vec<Reservation> {
    Vec::new()
}

/// Environment choices are captured by the CLI before entering the operation.
pub struct ImportRequest {
    pub source: PathBuf,
    pub data_home: PathBuf,
    pub data_dir: Option<PathBuf>,
    pub tmp_dir: PathBuf,
    pub socket: Option<PathBuf>,
    pub dry_run: bool,
    pub resume: bool,
    pub confirm_preapproval: bool,
    pub assume_stopped: Vec<String>,
    /// The raw `--memory-limit-bytes` text. The importer's one grammar parses it
    /// (1 through 9,223,372,036,854,775,807, ASCII decimal) before any other
    /// access, and an invalid value is exit 2. `None` selects 1,073,741,824. A
    /// resume is a new invocation and does not remember an earlier choice.
    pub memory_limit: Option<String>,
}

/// A refusal by the selected memory budget (ADR 0026 d3), distinct from every
/// refusal of the source. `observed` is the accounted bytes the work needed, as a
/// decimal string, or null when no trustworthy count exists; never RSS.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
struct MemoryRefusal {
    limit: u64,
    observed: Option<String>,
    mechanism: Mechanism,
    phase: Phase,
    /// Escaped, relative to the project; empty when no single item is implicated.
    path: String,
}
impl MemoryRefusal {
    /// The `memory_budget` object, already serialized like the report it is attached to.
    fn json(&self) -> String {
        serde_json::to_string(self).unwrap_or_else(|_| "null".into())
    }
    fn new(failure: MemoryFailure, phase: Phase, path: &str) -> Self {
        Self {
            limit: failure.limit,
            observed: failure.observed.map(|bytes| bytes.to_string()),
            mechanism: failure.mechanism,
            phase,
            path: if path.is_empty() {
                String::new()
            } else {
                format!(".orchestry/{path}")
            },
        }
    }
}

/// JSON is the bounded preflight report, not a storage or execution interface.
pub struct ImportOutcome {
    pub exit_code: u8,
    pub report_json: String,
    pub imported: u64,
    pub unfinished: bool,
    pub procedural_exclusion: bool,
    pub detail: String,
}

/// Set cancellation and keep awaiting this future. The owned task also drains
/// blocking work, admitted writes and storage shutdown if its waiter is dropped.
pub async fn import_offline(request: ImportRequest, cancel: Arc<AtomicBool>) -> ImportOutcome {
    let scratch_candidates = preflight::planning_scratch_candidates(request.tmp_dir.clone());
    let approved = confirmed::take(&cancel, request.confirm_preapproval);
    match tokio::spawn(execute(request, cancel, scratch_candidates, approved)).await {
        Ok(outcome) => outcome,
        Err(_) => {
            let mut result = outcome(1, "offline import worker failed; write outcome unknown");
            result.unfinished = true;
            result
        }
    }
}

/// The refusal text for a destination whose schema is not the current one. A
/// bare "delete the destination" is not enough: the project record under the data
/// home still names the removed directory and a completed import leaves a pointer
/// in the source, and either refuses the next import. Name every entry that
/// exists. Nothing is deleted here; paths are `Debug`-escaped so a hostile name
/// cannot shape the text.
fn reimport_guidance(dest: &Path, record: &Path, source: &Path) -> String {
    let pointer = source.join(".orch-project");
    let mut entries = vec![format!("the destination {dest:?}")];
    for (what, path) in [
        ("its project record", record),
        ("the source pointer", &pointer),
    ] {
        if std::fs::symlink_metadata(path).is_ok() {
            entries.push(format!("{what} {path:?}"));
        }
    }
    format!(
        "incompatible destination schema; import refused before writing, nothing changed; \
         to import again, delete {}",
        entries.join(", ")
    )
}

/// The refusal text for an unfinished import that stored an agent limit the source
/// does not set (T21-O1). A stop late enough to have published the project record
/// leaves it naming this destination, and a new destination under the same data
/// home is then refused, so the advice covers both.
fn stored_limit_guidance(dest: &Path, record: &Path) -> String {
    let home = if std::fs::symlink_metadata(record).is_ok() {
        format!(
            ", and ORCH_DATA_HOME to a new private directory, because the project record {record:?} names this destination"
        )
    } else {
        String::new()
    };
    format!(
        "the unfinished import in {dest:?} stored an agent limit that the source does not set; \
         resume refused before writing, nothing changed; start the import again into a new destination, \
         without --resume: set ORCH_DATA_DIR to a directory that does not exist yet{home}"
    )
}

fn outcome(exit_code: u8, detail: &str) -> ImportOutcome {
    ImportOutcome {
        exit_code,
        report_json: "null".into(),
        imported: 0,
        unfinished: false,
        procedural_exclusion: false,
        detail: detail.into(),
    }
}

const SOURCE_CHANGED: &str = "source project changed while awaiting confirmation";

const PRE_WRITE_MEMORY: &str =
    "memory budget exhausted before any write; nothing was changed; raise --memory-limit-bytes";
/// A refusal before the first table or row write whose new destination could not be
/// taken away again. It is the one pre-write refusal that is not exit 2: the report
/// is the refusal's, the destination is an empty leftover, and the import stays
/// marked unfinished.
const PRE_WRITE_RESIDUE: &str = "memory budget exhausted before any table or row write, but the new destination could not be removed; remove it before importing again";
const POST_WRITE_MEMORY: &str = "memory budget exhausted after writes began; import unfinished; resume with a larger --memory-limit-bytes";
/// The SQLite heap is fixed whatever `--memory-limit-bytes` says, so for that mechanism the
/// advice to resume with a larger limit would send the owner round again. The figure is the
/// real cap, pinned by a test.
const POST_WRITE_SQLITE_HEAP: &str = "SQLite heap exhausted after writes began; import unfinished. The SQLite heap is at most 134217728 bytes whatever --memory-limit-bytes, so a larger limit helps only when the selected limit left the heap below that cap";
/// E104: a Run's Task ID is too long for the fixed SQLite heap to hold the first write of its
/// allocation keys. Refused before any write, in a dry run as in an import.
const FIXED_HEAP_PRE_WRITE: &str = "SQLite heap cannot hold a Run's first Task-identity key write: observed is a lower bound on the bytes it needs (not a measurement), and the SQLite heap is fixed at 134217728 bytes whatever --memory-limit-bytes; nothing was changed";

/// What a refusal after the first write says, by the mechanism that ran out.
fn post_write_text(mechanism: Mechanism) -> &'static str {
    match mechanism {
        Mechanism::SqliteHeap => POST_WRITE_SQLITE_HEAP,
        _ => POST_WRITE_MEMORY,
    }
}

/// Exit 2, before the first destination write. After a write the refusal is an
/// `EventFailure`, which leaves the import unfinished and resumable (R112).
fn memory_outcome(failure: MemoryFailure) -> ImportOutcome {
    let mut result = outcome(2, PRE_WRITE_MEMORY);
    result.report_json = refusal_only(&MemoryRefusal::new(failure, Phase::PreWrite, ""));
    result
}

/// The outcome's report text for a refusal that has no source report to carry it: an
/// object whose one member is `memory_budget`. The CLI lifts that member into its
/// envelope, so the facade's outcome keeps its reviewed shape.
fn refusal_only(refusal: &MemoryRefusal) -> String {
    format!("{{\"memory_budget\":{}}}", refusal.json())
}

/// Room rendered after a report for the `memory_budget` member a later refusal adds
/// in place. The escaped path is bounded by the report's path caps, so this exceeds
/// the longest member; if it were ever too small the report is replaced rather than
/// grown (a growth could move and double the live text).
const REFUSAL_SPARE: usize = 4_096;

/// Add the refusal as the last member of the rendered report, without allocating. A
/// report that cannot take it is replaced by the refusal alone, which the terminal
/// reserve always covers.
fn attach_refusal(result: &mut ImportOutcome, refusal: &MemoryRefusal) {
    let member = format!(",\"memory_budget\":{}", refusal.json());
    let report = &mut result.report_json;
    if report.starts_with('{')
        && report.ends_with('}')
        && report.capacity() - report.len() > member.len()
    {
        report.pop();
        report.push_str(&member);
        report.push('}');
    } else {
        *report = refusal_only(refusal);
    }
}
/// Whether the outcome's report already carries the `memory_budget` member: the first
/// refusal is the one reported, and a later boundary must not add a second key.
fn carries_refusal(result: &ImportOutcome) -> bool {
    result.report_json.contains("\"memory_budget\":")
}
/// Ends a refusal's text when preparation saw neither a lock nor its absence, so that
/// its `procedural_exclusion: false` is not read as a lock that is there.
const LOCK_UNKNOWN: &str = "; source owner lock state unknown";

/// The lock report for a refusal that has no prepared source to copy it from: what
/// preparation's own guard saw. Nothing is looked up again.
fn report_exclusion(result: &mut ImportOutcome, observed: Option<bool>) {
    match observed {
        Some(procedural) => result.procedural_exclusion = procedural,
        None => result.detail.push_str(LOCK_UNKNOWN),
    }
}
/// The E26 phase of a refusal after the destination was acquired: relative to the first
/// destination table or row write of this invocation, not to the holder, a directory
/// or an earlier invocation's prefix. A possible write, even an uncertain migration,
/// is a write; a retained destination nothing has yet changed is not.
fn phase_of(memory: &SqliteMemory) -> Phase {
    if memory.destination_written() {
        Phase::PostWrite
    } else {
        Phase::PreWrite
    }
}
/// A memory refusal that keeps the source report the outcome already carries, so the
/// refusal joins the report rather than replacing it. Before the first write it is
/// exit 2; after it the import is unfinished and resumable (exit 1).
fn refuse_memory(mut result: ImportOutcome, failure: MemoryFailure, phase: Phase) -> ImportOutcome {
    if carries_refusal(&result) {
        return result;
    }
    result.detail = match phase {
        Phase::PreWrite => PRE_WRITE_MEMORY,
        Phase::PostWrite => post_write_text(failure.mechanism),
    }
    .into();
    match phase {
        Phase::PreWrite => result.exit_code = 2,
        Phase::PostWrite => {
            result.exit_code = 1;
            result.unfinished = true;
        }
    }
    attach_refusal(&mut result, &MemoryRefusal::new(failure, phase, ""));
    result
}
/// The end of an import that stopped with the writer drained. The selected budget's
/// first failure, latched by any owner (a raw SQLite heap refusal no layer could
/// carry included), outranks the generic text of the step that noticed it; `typed` is
/// the failure that step itself saw. With none latched the ordinary detail stands. A
/// failed shutdown is kept either way.
fn finish_failure(
    memory: &SqliteMemory,
    mut result: ImportOutcome,
    typed: Option<MemoryFailure>,
    closed: bool,
) -> ImportOutcome {
    if let Some(failure) = memory.budget().failure().or(typed) {
        result = refuse_memory(result, failure, phase_of(memory));
    }
    if !closed {
        result.detail.push_str("; writer shutdown failed");
    }
    result
}
/// Stop an unfinished import once the writer is open: the writer is drained and
/// closed before the outcome is returned, and the import stays resumable.
async fn close_and_stop(
    storage: &SqliteStorage,
    memory: &SqliteMemory,
    mut result: ImportOutcome,
    detail: &str,
    typed: Option<MemoryFailure>,
) -> ImportOutcome {
    result.detail = detail.into();
    let closed = storage.close().await.is_ok();
    finish_failure(memory, result, typed, closed)
}
fn cancelled(cancel: &AtomicBool) -> bool {
    cancel.load(Ordering::Relaxed)
}

/// The whole-source byte observations of `state.json` that this locked
/// invocation makes (escalation 21, boundaries 4–6). Between them the loop checks
/// root, directory and file identity and size only, and the authenticated
/// immutable plan alone supplies every write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StateBoundary {
    /// 4: after the first full state validation.
    AfterFirstValidation,
    /// 5: before the first state step of this invocation.
    BeforeFirstStateStep,
    /// 6: the iteration that observes completion, after the last state step.
    AfterLastStateStep,
}

fn observe_state_bytes(
    prepared: &preflight::PreparedImport,
    boundary: StateBoundary,
) -> Result<(), preflight::PreflightError> {
    #[cfg(test)]
    if fault::before(boundary) {
        return Err(preflight::PreflightError::Source(
            "injected state source verifier failure".into(),
        ));
    }
    #[cfg(not(test))]
    let _ = boundary;
    prepared.verify_state_source()
}

/// Test seam: run a closure at each boundary, before the real verifier, and let
/// it fail that observation without touching the source. Thread-local, so
/// concurrent tests on the current-thread test runtime do not interfere.
#[cfg(test)]
mod fault {
    use super::StateBoundary;
    use std::cell::RefCell;

    pub(super) type Hook = Box<dyn FnMut(StateBoundary) -> bool>;
    thread_local! {
        static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
        static FLOOR: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        static STORAGE_FULL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        static STOP_AFTER_EVENT_BATCH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }
    /// Make `disk_floor` answer "below" on this thread, without filling a disk.
    pub(super) fn set_floor_below(below: bool) {
        FLOOR.set(below);
    }
    pub(super) fn refuse_next_task_write_as_full() {
        STORAGE_FULL.set(true);
    }
    pub(super) fn take_storage_full() -> bool {
        STORAGE_FULL.take()
    }
    pub(super) fn stop_after_event_batch() {
        STOP_AFTER_EVENT_BATCH.set(true);
    }
    pub(super) fn take_event_stop() -> bool {
        STOP_AFTER_EVENT_BATCH.take()
    }
    pub(super) fn floor_below() -> bool {
        FLOOR.get()
    }
    pub(super) fn install(hook: Hook) {
        HOOK.with(|slot| *slot.borrow_mut() = Some(hook));
    }
    pub(super) fn clear() {
        HOOK.with(|slot| *slot.borrow_mut() = None);
        set_floor_below(false);
        STORAGE_FULL.set(false);
        STOP_AFTER_EVENT_BATCH.set(false);
    }
    pub(super) fn before(boundary: StateBoundary) -> bool {
        HOOK.with(|slot| {
            slot.borrow_mut()
                .as_mut()
                .is_some_and(|hook| hook(boundary))
        })
    }
}

async fn no_listener(source: &Path, request: &ImportRequest) -> Result<(), ()> {
    use crate::discovery::{SocketState, classify_socket, endpoint, read_record};
    let mut sockets = vec![endpoint(source, None, &request.tmp_dir).map_err(|_| ())?];
    if let Some(socket) = &request.socket {
        sockets.push(socket.clone());
    }
    if let Some(record) = read_record(source).map_err(|_| ())? {
        sockets.push(record.socket.as_path().to_owned());
    }
    for socket in sockets {
        match classify_socket(&socket).await.map_err(|_| ())? {
            SocketState::Absent | SocketState::Stale { .. } => {}
            _ => return Err(()),
        }
    }
    Ok(())
}

// Borrow the source report throughout both passes. In particular, findings do
// not need a Value tree or an owned copy of their prefixed path.
struct RenderedReport<'a>(&'a preflight::Report);
struct RenderedFindings<'a>(&'a preflight::Capped<preflight::Finding>);
struct RenderedFinding<'a>(&'a preflight::Finding);
/// A finding's path as the report shows it: below the project's `.orchestry/`. A
/// resource finding that implicates no single item has the empty path, which stays
/// empty: it is the process-level sentinel and names nothing below the source.
struct ReportPath<'a>(&'a preflight::Finding);

impl serde::Serialize for ReportPath<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let finding = self.0;
        if finding.rule == preflight::MEMORY_RULE && finding.path.is_empty() {
            return serializer.serialize_str("");
        }
        serializer.collect_str(&format_args!(".orchestry/{}", finding.path))
    }
}

impl serde::Serialize for RenderedFinding<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let f = self.0;
        let resource = usize::from(f.mechanism.is_some()) + usize::from(f.phase.is_some());
        let mut value = serializer.serialize_struct("Finding", 5 + resource)?;
        value.serialize_field("path", &ReportPath(f))?;
        value.serialize_field("rule", &f.rule)?;
        value.serialize_field("limit", &f.limit)?;
        value.serialize_field("observed", &f.observed)?;
        value.serialize_field("detail", &f.detail)?;
        if let Some(mechanism) = &f.mechanism {
            value.serialize_field("mechanism", mechanism)?;
        }
        if let Some(phase) = &f.phase {
            value.serialize_field("phase", phase)?;
        }
        value.end()
    }
}

impl serde::Serialize for RenderedFindings<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::{SerializeSeq, SerializeStruct};
        struct Listed<'a>(&'a [preflight::Finding]);
        impl serde::Serialize for Listed<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let mut list = serializer.serialize_seq(Some(self.0.len()))?;
                for finding in self.0 {
                    list.serialize_element(&RenderedFinding(finding))?;
                }
                list.end()
            }
        }
        let mut value = serializer.serialize_struct("Capped", 2)?;
        value.serialize_field("listed", &Listed(&self.0.listed))?;
        value.serialize_field("more", &self.0.more)?;
        value.end()
    }
}

impl serde::Serialize for RenderedReport<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let r = self.0;
        let mut value = serializer.serialize_struct("Report", 10)?;
        value.serialize_field("counts", &r.counts)?;
        value.serialize_field("order", &r.order)?;
        value.serialize_field("run_cap", &r.run_cap)?;
        value.serialize_field("run_cap_default", &r.run_cap_default)?;
        value.serialize_field("legacy_config_bytes", &r.legacy_config_bytes)?;
        value.serialize_field(
            "preapproval_requires_confirmation",
            &r.preapproval_requires_confirmation,
        )?;
        value.serialize_field("refusals", &RenderedFindings(&r.refusals))?;
        value.serialize_field("notes", &RenderedFindings(&r.notes))?;
        value.serialize_field("confirmations", &r.confirmations)?;
        value.serialize_field("assumed_stopped", &r.assumed_stopped)?;
        value.end()
    }
}

#[derive(Default)]
struct ReportSize(usize);
impl std::io::Write for ReportSize {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self
            .0
            .checked_add(bytes.len())
            .ok_or_else(|| std::io::Error::other("report size overflow"))?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn write_report(
    report: &preflight::Report,
    writer: impl std::io::Write,
) -> Result<(), serde_json::Error> {
    serde_json::to_writer(writer, &RenderedReport(report))
}

/// The uncharged rendering, for the buffer tests that compare it with the charged one.
#[cfg(test)]
fn render_report(report: &preflight::Report) -> Result<String, serde_json::Error> {
    let mut size = ReportSize::default();
    write_report(report, &mut size)?;
    render_sized(report, size.0, 0)
}

#[derive(Debug)]
enum RenderError {
    Encode,
    Memory(MemoryFailure),
}

/// The same rendering, with its exact output reserved on the invocation's ledger
/// between the counting pass and the allocation. The guard is held while the text
/// lives in the outcome.
fn render_report_charged(
    report: &preflight::Report,
    budget: &Budget,
) -> Result<(String, Reservation), RenderError> {
    let mut size = ReportSize::default();
    write_report(report, &mut size).map_err(|_| RenderError::Encode)?;
    let bytes = size
        .0
        .checked_add(REFUSAL_SPARE)
        .and_then(|bytes| u64::try_from(bytes).ok())
        .ok_or_else(|| RenderError::Memory(budget.overflow(Mechanism::Orch)))?;
    let held = budget
        .reserve(Mechanism::Orch, bytes)
        .map_err(RenderError::Memory)?;
    let text = render_sized(report, size.0, REFUSAL_SPARE).map_err(|_| RenderError::Encode)?;
    Ok((text, held))
}

fn render_sized(
    report: &preflight::Report,
    size: usize,
    spare: usize,
) -> Result<String, serde_json::Error> {
    // Request the complete logical output before writing; the fixed slice below
    // cannot reallocate. Allocator excess and failure-path residency are separate
    // process-budget obligations, not established by try_reserve_exact.
    let mut bytes = report_buffer_with_spare(size, spare)?;
    let mut writer = std::io::Cursor::new(bytes.as_mut_slice());
    write_report(report, &mut writer)?;
    if u64::try_from(size).ok() != Some(writer.position()) {
        return Err(serde_json::Error::io(std::io::Error::other(
            "report size changed",
        )));
    }
    String::from_utf8(bytes)
        .map_err(|_| serde_json::Error::io(std::io::Error::other("report output was not UTF-8")))
}

#[cfg(test)]
fn report_buffer(size: usize) -> Result<Vec<u8>, serde_json::Error> {
    report_buffer_with_spare(size, 0)
}

/// `size` zeroed bytes with `spare` more in the same allocation.
fn report_buffer_with_spare(size: usize, spare: usize) -> Result<Vec<u8>, serde_json::Error> {
    let mut bytes = Vec::new();
    let capacity = size
        .checked_add(spare)
        .ok_or_else(|| serde_json::Error::io(std::io::Error::other("report size overflow")))?;
    bytes.try_reserve_exact(capacity).map_err(|_| {
        serde_json::Error::io(std::io::Error::other("report output allocation failed"))
    })?;
    bytes.resize(size, 0);
    Ok(bytes)
}

fn future_destination(path: &Path) -> std::io::Result<PathBuf> {
    let mut anchor = path;
    let mut tail = Vec::new();
    loop {
        match std::fs::symlink_metadata(anchor) {
            Ok(metadata) => {
                // Reject a final symlink before canonicalization touches it.
                // Looking up a missing descendant can already traverse an
                // ancestor symlink and advance that ancestor's atime.
                if metadata.file_type().is_symlink() {
                    return Err(std::io::Error::other("destination alias refused"));
                }
                let mut resolved = anchor.canonicalize()?;
                for part in tail.into_iter().rev() {
                    resolved.push(part);
                }
                return Ok(resolved);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                tail.push(
                    anchor
                        .file_name()
                        .ok_or_else(|| std::io::Error::other("invalid destination component"))?
                        .to_owned(),
                );
                anchor = anchor
                    .parent()
                    .ok_or_else(|| std::io::Error::other("destination has no existing ancestor"))?;
            }
            Err(e) => return Err(e),
        }
    }
}

fn acquire_data(
    path: &Path,
    existing: Option<ImportGuard>,
    wrote: &mut bool,
) -> Result<DataDir, ()> {
    let holder = Holder {
        kind: LockKind::Import,
        pid: std::process::id(),
        started_at: orch_core::clock::Clock::now_iso(&orch_infra::clock::SystemClock),
        binary_version: env!("CARGO_PKG_VERSION").into(),
        executable: "orch import".into(),
    };
    match existing {
        Some(guard) => match guard.into_data_dir(&holder) {
            Ok(data) => {
                *wrote = true;
                Ok(data)
            }
            Err(error) => {
                *wrote |= error.may_have_written;
                Err(())
            }
        },
        None => {
            // Exclusive creation cannot repair a destination that appeared since
            // preflight. Mark the actual mkdir before any subsequent fallible I/O.
            let parent = ConfinedDir::open(path.parent().ok_or(())?).map_err(|_| ())?;
            create_private_dir(&parent, path.file_name().ok_or(())?, wrote).map_err(|_| ())?;
            DataDir::acquire(path, &holder).map_err(|_| ())
        }
    }
}

fn create_private_dir(
    parent: &ConfinedDir,
    name: &std::ffi::OsStr,
    wrote: &mut bool,
) -> Result<ConfinedDir, ConfinedError> {
    use nix::sys::stat::{Mode, fchmod, mkdirat};
    // R112 needs the mkdir outcome before open/chmod can fail. The confined
    // create helper intentionally hides that checkpoint; use the same nix API.
    mkdirat(parent, name, Mode::S_IRWXU).map_err(std::io::Error::from)?;
    *wrote = true;
    let dir = parent.open_dir(name)?;
    fchmod(&dir, Mode::S_IRWXU).map_err(std::io::Error::from)?;
    dir.sync()?;
    parent.sync()?;
    Ok(dir)
}

/// Make the data home and any missing ancestors, appending each directory this
/// call created (outermost first) to `created`, so a refusal that leaves the new
/// destination empty can take them away again.
fn ensure_data_home(
    path: &Path,
    wrote: &mut bool,
    created: &mut Vec<PathBuf>,
) -> Result<ConfinedDir, ()> {
    match ConfinedDir::open(path) {
        Ok(dir) => Ok(dir),
        Err(ConfinedError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
            let parent = ensure_data_home(path.parent().ok_or(())?, wrote, created)?;
            let name = path.file_name().ok_or(())?;
            match create_private_dir(&parent, name, wrote) {
                Ok(dir) => {
                    created.push(path.to_owned());
                    Ok(dir)
                }
                Err(ConfinedError::Io(e)) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    parent.open_dir(name).map_err(|_| ())
                }
                Err(_) => Err(()),
            }
        }
        Err(_) => Err(()),
    }
}

/// Why the free-space check refused: the size could not be read, or it is under
/// the floor. Callers that only need the refusal use `is_err()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FloorRefusal {
    Unreadable,
    Below,
}

/// Why an existing data home, or the record directory inside it, cannot take the
/// project record this import publishes last, as a refusal worded for the operator
/// (E93); `None` when it can, or when nothing there exists yet or can be opened.
/// Publication has always refused a directory not owned by the importing user or open
/// to group or other (`data_dir::paths::write_project_record`), after every row was
/// written. This asks the same question of the same directories before the first
/// destination write, so it refuses nothing that completed before. It only reads: the
/// directory, its mode and its entries are left as they are, and a missing or
/// unopenable directory is left to the setup that follows, which decides as before.
fn data_home_refusal(home: &Path) -> Option<String> {
    use nix::sys::stat::fstat;
    let uid = nix::unistd::geteuid().as_raw();
    let judge = |dir: &ConfinedDir, path: &Path, what: &str| {
        let stat = fstat(dir).ok()?;
        if stat.st_uid != uid {
            return Some(format!(
                "{what} {path:?} is owned by uid {}, not by the importing user (uid {uid}); \
                 import refused before writing, nothing changed; \
                 point ORCH_DATA_HOME at a private directory you own and retry",
                stat.st_uid
            ));
        }
        (stat.st_mode & 0o077 != 0).then(|| {
            format!(
                "{what} {path:?} has mode {:04o}, but the import publishes its project record \
                 there and requires a directory private to its owner; \
                 import refused before writing, nothing changed; \
                 run `chmod 700 {path:?}` and retry, or point ORCH_DATA_HOME at a private directory",
                stat.st_mode & 0o7777
            )
        })
    };
    let dir = ConfinedDir::open(home).ok()?;
    judge(&dir, home, "data home").or_else(|| {
        let records = dir.open_dir("projects").ok()?;
        judge(&records, &home.join("projects"), "project record directory")
    })
}

/// Take away a destination this invocation created, and the data-home directories
/// made for it, after a refusal that came before any table or row was written (E26,
/// R112). Everything it removes is named: the holder, the layout directories
/// `DataDir` makes and the database files SQLite opens. A directory is removed only
/// when empty and the destination only when the name still reaches the directory
/// that was locked, so an entry that is not this invocation's is never deleted: it
/// stops the removal with `Err` and stays. A data-home directory that is no longer
/// empty belongs to someone else by now and stays without an error.
fn remove_fresh_destination(
    data: Arc<DataDir>,
    dest: &Path,
    created_home: &[PathBuf],
) -> Result<(), ()> {
    use nix::sys::stat::fstat;
    use std::io::ErrorKind::{DirectoryNotEmpty, NotFound};
    fn absent<T>(result: Result<T, ConfinedError>) -> Result<(), ()> {
        match result {
            Ok(_) => Ok(()),
            Err(ConfinedError::Io(e)) if e.kind() == NotFound => Ok(()),
            Err(_) => Err(()),
        }
    }
    // Every storage worker has stopped and dropped its clone before the open failed.
    let data = Arc::try_unwrap(data).map_err(|_| ())?;
    let root = data.root();
    for name in ["orch.db-wal", "orch.db-shm", "orch.db-journal", "orch.db"] {
        absent(root.remove_file(name))?;
    }
    for (parent, child) in [("blobs", "sha256"), ("blobs", "tmp"), ("spool", "finish")] {
        match root.open_dir(parent) {
            Ok(dir) => absent(dir.remove_dir(child))?,
            Err(error) => absent(Err::<(), _>(error))?,
        }
    }
    for name in ["blobs", "repos", "spool", "backups", "run"] {
        absent(root.remove_dir(name))?;
    }
    // The lock is held through its open description, so it can go while it is held.
    absent(root.remove_file("orch.lock"))?;
    if !root.list().map_err(|_| ())?.is_empty() {
        return Err(());
    }
    let name = dest.file_name().ok_or(())?;
    let parent = ConfinedDir::open(dest.parent().ok_or(())?).map_err(|_| ())?;
    let named = parent.open_dir(name).map_err(|_| ())?;
    let (named, locked) = (fstat(&named).map_err(|_| ())?, fstat(root).map_err(|_| ())?);
    if (named.st_dev, named.st_ino) != (locked.st_dev, locked.st_ino) {
        return Err(());
    }
    parent.remove_dir(name).map_err(|_| ())?;
    parent.sync().map_err(|_| ())?;
    drop(data);
    for path in created_home.iter().rev() {
        let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
            return Err(());
        };
        let parent = ConfinedDir::open(parent).map_err(|_| ())?;
        match parent.remove_dir(name) {
            Ok(()) => parent.sync().map_err(|_| ())?,
            Err(ConfinedError::Io(e)) if matches!(e.kind(), NotFound | DirectoryNotEmpty) => {}
            Err(_) => return Err(()),
        }
    }
    Ok(())
}

fn disk_floor(data: &DataDir) -> Result<(), FloorRefusal> {
    #[cfg(test)]
    if fault::floor_below() {
        return Err(FloorRefusal::Below);
    }
    let space = orch_infra::sqlite::migrations::DiskSpace::read(data)
        .map_err(|_| FloorRefusal::Unreadable)?;
    if space.available < (5 * 1024 * 1024 * 1024).max(space.total / 20) {
        return Err(FloorRefusal::Below);
    }
    Ok(())
}

/// The stage at which opening the native writer stopped. A fixed set of categories:
/// the detail names the stage and the kind of refusal, never an error text, a path
/// or a value, so it is safe to print and to compare.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartupStop {
    FloorBelow,
    FloorUnreadable,
    /// Another connection was attached to the destination for the whole
    /// retry window of a startup statement.
    DatabaseBusy,
    /// Any other error from the open, the configuration or the migration.
    OpenFailed,
    /// The blocking worker did not return.
    WorkerFailed,
}

impl StartupStop {
    fn of_open(error: &SqliteError) -> Self {
        match error {
            SqliteError::DiskFloor { .. } => Self::FloorBelow,
            error if error.is_busy() => Self::DatabaseBusy,
            _ => Self::OpenFailed,
        }
    }

    fn detail(self) -> &'static str {
        match self {
            Self::FloorBelow => "cannot start native writer: free disk space is below the floor",
            Self::FloorUnreadable => "cannot start native writer: free disk space cannot be read",
            Self::DatabaseBusy => {
                "cannot start native writer: the database stayed busy; another connection is attached"
            }
            Self::OpenFailed => "cannot start native writer: the database did not open",
            Self::WorkerFailed => "cannot start native writer: the startup worker failed",
        }
    }
}

/// A stopped writer startup: the stage, and the typed memory failure when the open
/// itself returned one.
struct StartupFailure {
    stop: StartupStop,
    memory: Option<MemoryFailure>,
}

/// The invocation's one SQLite context, made when SQLite is first needed and then
/// shared by every read, the migration and the writer. It charges the SQLite heap
/// and log allowances to `budget`, the same ledger as every other owner: a context
/// made from another budget would leave that work outside the selected limit.
fn sqlite_memory(
    budget: &Budget,
    slot: &mut Option<SqliteMemory>,
) -> Result<SqliteMemory, MemoryFailure> {
    if let Some(memory) = slot {
        return Ok(memory.clone());
    }
    match SqliteMemory::new(budget.clone()) {
        Ok(memory) => Ok(slot.insert(memory).clone()),
        Err(SqliteError::Memory(failure)) => Err(failure),
        Err(_) => Err(budget
            .failure()
            .unwrap_or_else(|| budget.overflow(Mechanism::Fixed))),
    }
}

async fn validate_native_source(
    prepared: &Arc<preflight::PreparedImport>,
    storage: &SqliteStorage,
    task_session: &mut orch_infra::sqlite::ImportTaskSession,
    cancel: &Arc<AtomicBool>,
) -> Result<(), &'static str> {
    if cancelled(cancel) {
        return Err("source changed or load cancelled during resume validation; import unfinished");
    }
    let checked = storage
        .validate_import_source_in_session(task_session, prepared.clone())
        .await;
    if !matches!(checked, Ok(ref attempt) if attempt.outcome == WriteOutcome::Committed && attempt.result.is_ok())
    {
        return Err("native payload check refused resume; import unfinished");
    }
    Ok(())
}

async fn execute(
    request: ImportRequest,
    cancel: Arc<AtomicBool>,
    scratch_candidates: [PathBuf; 3],
    approved: Option<SourceBinding>,
) -> ImportOutcome {
    if std::env::var_os("ORCH_TASK_ID").is_some() || std::env::var_os("ORCH_AGENT_ID").is_some() {
        return outcome(2, "import is an owner-only offline operation");
    }
    // The selection is checked before any source or destination access, and the
    // invocation's one ledger is made here: every later owner reserves on it. The
    // terminal reserve (report lists and the final diagnostic) comes first, so a
    // refusal can always be reported and a limit too small for it is refused at once.
    let limit = match request
        .memory_limit
        .as_deref()
        .map(str::parse::<MemoryLimit>)
    {
        None => MemoryLimit::DEFAULT,
        Some(Ok(limit)) => limit,
        Some(Err(error)) => return outcome(2, &format!("invalid --memory-limit-bytes: {error}")),
    };
    let budget = Budget::new(limit);
    let _terminal = match budget.reserve(Mechanism::Fixed, preflight::TERMINAL_RESERVE_BYTES) {
        Ok(held) => held,
        Err(failure) => return memory_outcome(failure),
    };
    let mut sqlite = None;
    let source = match request.source.canonicalize() {
        Ok(p) => p,
        Err(_) if approved.is_some() => return outcome(2, SOURCE_CHANGED),
        Err(_) => return outcome(2, "cannot resolve source project"),
    };
    let mut binding = approved;
    if let Some(bound) = &binding {
        if !bound.matches_path(&source) || !bound.is_current(&request.source) {
            return outcome(2, SOURCE_CHANGED);
        }
    } else if !request.dry_run && !request.confirm_preapproval && !request.assume_stopped.is_empty()
    {
        // Bind the selection before inspecting the destination. Every source
        // open that contributes to the question must reach this directory.
        binding = SourceBinding::open(&request.source, &source);
        if binding.is_none() {
            return outcome(2, "cannot bind source project directory");
        }
    }
    let project = paths::default_name_from_canonical(&source);
    if !request.data_home.is_absolute()
        || request.data_dir.as_ref().is_some_and(|p| !p.is_absolute())
    {
        return outcome(2, "data home and data directory must be absolute");
    }
    // Do not reinterpret an interrupted record as absence and retarget it.
    let dest = if let Some(path) = &request.data_dir {
        path.clone()
    } else {
        let records = request.data_home.join("projects");
        let hash = {
            use sha2::{Digest, Sha256};
            format!("{:x}", Sha256::digest(project.as_bytes()))
        };
        match std::fs::symlink_metadata(records.join(hash)) {
            Ok(_) => match paths::read_project_record_for_import(&request.data_home, &project) {
                Ok(path) => path,
                Err(_) => return outcome(2, "project record is invalid; refusing to retarget it"),
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => request.data_home.join(&project),
            Err(_) => return outcome(2, "cannot inspect project record"),
        }
    };
    // Resolve the deepest existing ancestor, including aliases above a missing
    // data home. A failed resolution is not permission to create below source.
    let resolved_dest = match future_destination(&dest) {
        Ok(path) => path,
        Err(_) => return outcome(2, "cannot resolve destination before writing"),
    };
    if resolved_dest.starts_with(&source) {
        return outcome(2, "destination must be outside the source project");
    }
    let mut scratch_exclusions = vec![resolved_dest.clone()];
    for record_path in [&request.data_home, &request.data_home.join("projects")] {
        match future_destination(record_path) {
            Ok(home) if !home.starts_with(&source) => scratch_exclusions.push(home),
            _ => return outcome(2, "project record home must be outside the source project"),
        }
    }
    let record_name = {
        use sha2::{Digest, Sha256};
        format!("{:x}", Sha256::digest(project.as_bytes()))
    };
    match std::fs::symlink_metadata(request.data_home.join("projects").join(&record_name)) {
        Ok(_)
            if paths::read_project_record_for_import(&request.data_home, &project)
                .ok()
                .as_ref()
                == Some(&dest) => {}
        Ok(_) => return outcome(2, "project record conflicts with the import destination"),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
        Err(_) => return outcome(2, "cannot inspect project record"),
    }
    if source.to_str().is_none() {
        return outcome(
            2,
            "this bounded caller cannot represent a non-UTF8 source identity",
        );
    }
    let mut result = outcome(2, "");
    let mut existing = match std::fs::symlink_metadata(&dest) {
        Ok(_) => {
            let path = dest.clone();
            match tokio::task::spawn_blocking(move || ImportGuard::acquire(&path)).await {
                Ok(Ok(guard)) => Some(guard),
                _ => {
                    return outcome(
                        2,
                        "cannot acquire existing destination without modification",
                    );
                }
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(_) => return outcome(2, "cannot inspect destination"),
    };
    // A retained destination is opened by SQLite for the replay check below, and even
    // a read rewrites its shared-memory index. An unsuitable data home, which
    // publication would refuse after every row, is refused before that first access.
    // A dry run writes nothing, so it keeps reporting what it always reported.
    if existing.is_some()
        && !request.dry_run
        && let Some(detail) = data_home_refusal(&request.data_home)
    {
        return outcome(2, &detail);
    }
    // Completed replay is read-only until a missing pointer is repaired. In
    // particular it never opens the writer, reruns recovery or sets policy.
    if existing.is_some() {
        let destination = dest.clone();
        let id = project.clone();
        let memory = match sqlite_memory(&budget, &mut sqlite) {
            Ok(memory) => memory,
            Err(failure) => return memory_outcome(failure),
        };
        // A cancelled async caller must not drop exclusion while its blocking
        // SQLite read still runs. Transfer the guard with the work, then retain
        // the same locked description for baseline checking and publication.
        let _held = stage(&dest, "replay", &budget);
        let guard = existing.take().expect("existing destination guard");
        let completed = tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            native_tests::pause_completion(&destination);
            let result = orch_infra::import::completion::read_completion_with_memory(
                &destination,
                &id,
                &memory,
            );
            (result, guard)
        })
        .await;
        let completed = match completed {
            Ok((result, guard)) => {
                existing = Some(guard);
                Ok(result)
            }
            Err(error) => Err(error),
        };
        match completed {
            Ok(Err(CompletionError::Memory(failure))) => return memory_outcome(failure),
            Ok(Err(
                error @ (CompletionError::MissingProjectDirectory
                | CompletionError::OtherCompletedImport),
            )) => {
                return outcome(2, &error.to_string());
            }
            Ok(Ok(BudgetedCompletion {
                completion: Some((record, _files)),
                ..
            })) => {
                let guard = match preflight::RepairGuard::acquire(source.clone()) {
                    Ok(guard) => guard,
                    Err(_)
                        if binding
                            .as_ref()
                            .is_some_and(|bound| !bound.is_current(&request.source)) =>
                    {
                        return outcome(2, SOURCE_CHANGED);
                    }
                    Err(_) => return outcome(2, "cannot acquire completed source owner guard"),
                };
                let repair_outcome = |code, detail: &str| {
                    let mut result = outcome(code, detail);
                    result.procedural_exclusion = guard.procedural_exclusion();
                    result
                };
                let root = guard.root();
                if binding
                    .as_ref()
                    .is_some_and(|bound| !bound.admits(&request.source, root))
                {
                    return repair_outcome(2, SOURCE_CHANGED);
                }
                let identity = match nix::sys::stat::fstat(root) {
                    Ok(meta) => (meta.st_dev, meta.st_ino),
                    Err(_) => {
                        return repair_outcome(2, "cannot identify completed source directory");
                    }
                };
                if identity != (record.project_dir_dev, record.project_dir_ino)
                    || paths::read_project_record_for_import(&request.data_home, &project)
                        .ok()
                        .as_ref()
                        != Some(&dest)
                    || no_listener(&source, &request).await.is_err()
                {
                    return repair_outcome(
                        2,
                        "completed import directory, record or listener conflict",
                    );
                }
                let pointer = match read_pointer(root) {
                    Ok(pointer) => pointer,
                    Err(_) => return repair_outcome(2, "completed import pointer is invalid"),
                };
                if pointer.as_ref().is_some_and(|id| id != &project) {
                    return repair_outcome(2, "completed import pointer conflicts");
                }
                if guard.verify().is_err() {
                    return repair_outcome(2, "completed source owner guard changed");
                }
                // A completion marker is not evidence that the destination is
                // still intact. Run the full check before any publication, and
                // before a dry run reports the pointer as repairable.
                let _destination_lock; // exclusion lasts until this branch returns
                {
                    let held = existing.take();
                    let id = project.clone();
                    let path = dest.clone();
                    let selected = budget.clone();
                    let checked = tokio::task::spawn_blocking(move || {
                        #[cfg(test)]
                        native_tests::pause_verification(&path);
                        let checked = orch_infra::import::completion::verify_completion(
                            &path, &id, &selected,
                        );
                        (checked, held)
                    })
                    .await;
                    match checked {
                        Ok((checked, held)) => {
                            _destination_lock = held;
                            if let Err(reason) = checked {
                                if let Some(failure) = budget.failure() {
                                    return memory_outcome(failure);
                                }
                                return repair_outcome(
                                    2,
                                    &format!(
                                        "completed import refused: {reason}; pointer not published"
                                    ),
                                );
                            }
                        }
                        Err(_) => {
                            return repair_outcome(
                                1,
                                "completion check worker failed; pointer not published",
                            );
                        }
                    }
                }
                if request.dry_run {
                    return repair_outcome(
                        0,
                        if pointer.is_none() {
                            "dry run; completed import has a repairable missing pointer"
                        } else {
                            "dry run; import already complete"
                        },
                    );
                }
                if cancelled(&cancel) {
                    return repair_outcome(1, "cancelled before completed pointer repair");
                }
                let durable = ConfinedDir::open(&dest)
                    .map_err(|_| ())
                    .and_then(|data_root| durable_completion(&data_root));
                if durable.is_err() {
                    return repair_outcome(
                        1,
                        "completion durability barrier failed; pointer not published",
                    );
                }
                if cancelled(&cancel) {
                    return repair_outcome(1, "cancelled before completed pointer repair");
                }
                if binding
                    .as_ref()
                    .is_some_and(|bound| !bound.is_current(&request.source))
                {
                    return repair_outcome(2, SOURCE_CHANGED);
                }
                if guard.verify().is_err() {
                    return repair_outcome(
                        1,
                        "completed source owner guard changed before publication",
                    );
                }
                if pointer.is_none() {
                    if publish_pointer(root, &project).is_err() {
                        return repair_outcome(1, "completed import pointer repair failed");
                    }
                    return repair_outcome(0, "completed import; missing pointer repaired");
                }
                // Also sync on matching replay after an ambiguous publication.
                if publish_pointer(root, &project).is_err() {
                    return repair_outcome(1, "completed import pointer synchronization failed");
                }
                return repair_outcome(0, "import already complete");
            }
            // Owner ruling (escalation 83): a destination whose schema is not this
            // binary's exact one, older or newer, finished or not, is never migrated,
            // resumed, replayed or pointer-repaired. Nothing has been opened for
            // writing; the owner removes the destination and imports again.
            Ok(Err(CompletionError::Schema)) => {
                let record = request.data_home.join("projects").join(&record_name);
                return outcome(2, &reimport_guidance(&dest, &record, &source));
            }
            Ok(Ok(BudgetedCompletion {
                completion: None, ..
            })) => (),
            // The read's own error is opaque: a refusal latched where SQLite hit its
            // heap is a resource refusal, not an invalid snapshot.
            _ => {
                return match budget.failure() {
                    Some(failure) => memory_outcome(failure),
                    None => outcome(2, "completed import snapshot is invalid"),
                };
            }
        }
    }
    let project_root = match ConfinedDir::open(&source) {
        Ok(root) => root,
        Err(_)
            if binding
                .as_ref()
                .is_some_and(|bound| !bound.is_current(&request.source)) =>
        {
            return outcome(2, SOURCE_CHANGED);
        }
        Err(_) => return outcome(2, "cannot open source directory"),
    };
    // Preflight must report this same directory, so this binds what it reads too.
    if binding
        .as_ref()
        .is_some_and(|bound| !bound.admits(&request.source, &project_root))
    {
        return outcome(2, SOURCE_CHANGED);
    }
    match read_pointer(&project_root) {
        Ok(None) => (),
        _ => {
            return outcome(
                2,
                "source already has a pointer or an invalid pointer entry",
            );
        }
    }
    let mut options = preflight::Options::new(budget.clone());
    options.scratch_exclusions = scratch_exclusions;
    options.scratch_candidates = scratch_candidates;
    options.assume_stopped = request.assume_stopped.iter().cloned().collect();
    options.confirmed = request.confirm_preapproval;
    options.cancel = cancel.clone();
    let prepared = match preflight::prepare_offline_observed(
        source.clone(),
        options,
        Arc::new(preflight::SystemProbe),
    )
    .await
    {
        Ok(prepared) => Arc::new(prepared),
        // The first failure on the ledger is the cause: a check that stopped on the
        // limit leaves the ledger too full for a small later reservation, and that
        // one's refusal is only where the missing room showed.
        Err((preflight::PreflightError::Memory(failure), observed)) => {
            let mut refused = memory_outcome(budget.failure().unwrap_or(failure));
            refused.unfinished = existing.is_some();
            report_exclusion(&mut refused, observed);
            return refused;
        }
        Err((error @ preflight::PreflightError::ScratchUnavailable { .. }, _))
            if !cancel.load(Ordering::Relaxed) =>
        {
            return outcome(2, &format!("{error}; no import batches admitted"));
        }
        Err(_) => {
            return outcome(
                2,
                "source check failed or was cancelled; no import batches admitted",
            );
        }
    };
    let root_identity = match nix::sys::stat::fstat(&project_root) {
        Ok(meta) => (meta.st_dev, meta.st_ino),
        Err(_) => return outcome(2, "cannot identify source directory"),
    };
    if prepared.project_identity().ok() != Some(root_identity) {
        return outcome(2, "source directory changed before preflight");
    }
    result.procedural_exclusion = prepared.procedural_exclusion();
    if no_listener(&source, &request).await.is_err() {
        return outcome(
            2,
            "a daemon may still be listening; stop both daemons before import",
        );
    }
    if prepared.verify_source().is_err() {
        return outcome(2, "source owner guard or directory changed");
    }
    if binding
        .as_ref()
        .is_some_and(|bound| !bound.is_current(&request.source))
    {
        return outcome(2, SOURCE_CHANGED);
    }
    let _rendered;
    result.report_json = match render_report_charged(&prepared.report, &budget) {
        Ok((text, held)) => {
            _rendered = held;
            text
        }
        Err(RenderError::Memory(failure)) => {
            // A check that stopped on the selected limit may have left the ledger no
            // room to render its own report. That refusal is the cause and carries the
            // finding's mechanism and path (empty for aggregate metadata); the
            // rendering's refusal is only where the missing room showed.
            let mut refused = match report_memory_refusal(&prepared.report) {
                Some(refusal) => {
                    let mut refused = outcome(2, PRE_WRITE_MEMORY);
                    refused.report_json = refusal_only(&refusal);
                    refused
                }
                None => memory_outcome(failure),
            };
            refused.procedural_exclusion = result.procedural_exclusion;
            refused.unfinished = existing.is_some();
            return refused;
        }
        Err(RenderError::Encode) => return outcome(2, "cannot encode source report"),
    };
    // R119: a named local run that may still be at work goes on only with `--yes`, which
    // confirms it and clears no refusal.
    if prepared.report.refused()
        || (!prepared.report.confirmations.is_empty() && !request.confirm_preapproval)
    {
        result.detail = "source refused; no import batches admitted".into();
        if let Some(refusal) = report_memory_refusal(&prepared.report) {
            result.detail = PRE_WRITE_MEMORY.into();
            result.unfinished = existing.is_some();
            attach_refusal(&mut result, &refusal);
        }
        // Only a confirmation can lift this one: hold what it reports on (#1239).
        if !prepared.report.refused()
            && let Some(bound) = binding.take()
        {
            confirmed::keep(&cancel, bound);
        }
        drop(stage(&dest, "refused", &budget));
        return result;
    }
    if cancelled(&cancel) {
        result.detail = "cancelled before writing".into();
        return result;
    }
    // Every mode, a dry run included, charges SQLite's heap and log allowances here,
    // before the first destination write, so one selection refuses the same work
    // whether or not the storage is opened below.
    let memory = match sqlite_memory(&budget, &mut sqlite) {
        Ok(memory) => memory,
        Err(failure) => return refuse_memory(result, failure, Phase::PreWrite),
    };
    if existing.is_some() {
        let _held = stage(&dest, "baseline", &budget);
        match SqliteStorage::check_import_baseline_at_with_memory(
            &dest,
            &project,
            source.to_str().expect("validated UTF-8 source"),
            &prepared.legacy_pins(),
            &memory,
        ) {
            // Only a development build stored a `run_cap` for a source that sets
            // no limit (T21-O1). Such an import cannot be finished; refuse it here,
            // before any write and alike in a dry run.
            Ok(true) if prepared.report.run_cap_default => {
                let record = request.data_home.join("projects").join(&record_name);
                result.unfinished = true;
                result.detail = stored_limit_guidance(&dest, &record);
                return result;
            }
            Ok(_) => (),
            Err(SqliteError::Memory(failure)) => {
                result.unfinished = existing.is_some();
                return refuse_memory(result, failure, Phase::PreWrite);
            }
            // A raw SQLite refusal was latched where it happened and carries no
            // typed error to this point.
            Err(_) if let Some(failure) = budget.failure() => {
                result.unfinished = existing.is_some();
                return refuse_memory(result, failure, Phase::PreWrite);
            }
            Err(_) => {
                result.detail =
                    "legacy source baseline changed; resume refused before writing".into();
                return result;
            }
        }
    }
    if prepared.row_count() == 0 {
        result.detail = "bounded caller has no supported rows to import".into();
        return result;
    }
    if prepared.verify_legacy_sources().is_err() {
        result.detail = "state source changed before writing".into();
        return result;
    }
    // Perform the first verified second read before creating the destination. This read is
    // the gate; nothing writes its value. Its custody ends with the gate, because the
    // write loop loads row 0 again, like every other row, so no later phase may count it
    // as live.
    let input = prepared.clone();
    let first = {
        let _held = stage(&dest, "first_row", &budget);
        match tokio::task::spawn_blocking(move || input.load_row(0)).await {
            Ok(Ok(row)) => row,
            // The selected ledger refused the row's read or decode: the source may be
            // fine and the limit too low, and nothing has been written.
            Ok(Err(preflight::PreflightError::Memory(failure))) => {
                result.unfinished = existing.is_some();
                return refuse_memory(result, failure, Phase::PreWrite);
            }
            // A raw SQLite refusal or an owner whose error did not reach here typed
            // was latched where it happened.
            Ok(Err(_)) if let Some(failure) = budget.failure() => {
                result.unfinished = existing.is_some();
                return refuse_memory(result, failure, Phase::PreWrite);
            }
            _ => {
                result.detail = "source changed or load was cancelled before writing".into();
                return result;
            }
        }
    };
    if cancelled(&cancel) {
        result.detail = "cancelled before writing".into();
        return result;
    }
    if prepared.verify_state_source().is_err() {
        result.detail = "state source changed before writing".into();
        return result;
    }
    drop(first);
    // The storage owner's construction envelope is admitted before the destination
    // is created or acquired, so a limit that cannot hold it refuses with nothing
    // changed (a fresh path stays absent, a retained prefix stays as it was). The
    // guard moves into the storage below and lives until its last worker stops.
    let mut storage_options = StorageOptions::default();
    let workers = {
        let _held = stage(&dest, "workers", &budget);
        match SqliteStorage::reserve_workers(&storage_options, &memory) {
            Ok(workers) => workers,
            Err(SqliteError::Memory(failure)) => {
                result.unfinished = existing.is_some();
                return refuse_memory(result, failure, Phase::PreWrite);
            }
            Err(_) => return outcome(2, "cannot admit the storage workers"),
        }
    };
    // Every codec and recovery copy is covered while any blocking/queued owner
    // may retain it. The immutable maxima came from authenticated typed values,
    // so this acquisition introduces no source read or destination write.
    let _storage_working = match prepared.reserve_storage_working() {
        Ok(working) => Arc::new(working),
        Err(failure) => {
            result.unfinished = existing.is_some();
            return refuse_memory(result, failure, Phase::PreWrite);
        }
    };
    #[cfg(test)]
    native_tests::observe_codec(&dest, &_storage_working);
    storage_options.import_custody = Some(_storage_working.clone());
    // The capacity is charged only while a lease reads, never for the whole import.
    let storage_window = match prepared.storage_window(existing.is_none()) {
        Ok(window) => Arc::new(window),
        Err(failure) => {
            result.unfinished = existing.is_some();
            return refuse_memory(result, failure, Phase::PreWrite);
        }
    };
    storage_options.import_read_window = Some(storage_window.clone());
    // A lease and a staged row are live together; completion hydration and the event
    // walks hold the lease and no row. Probe the staging envelope beside the read window
    // and the largest custody a row keeps, and the completion envelopes beside the window
    // alone, so a row never counts as live in a phase it has left. Neither the window nor
    // a row is held when the row loads and the migration startup are probed beside the
    // workers.
    let prediction = (|| {
        let window = storage_window.hold()?;
        let _snapshot = orch_infra::import::completion::reserve_snapshot_working(&budget)?;
        let _index = orch_infra::import::completion::reserve_snapshot_index_limit(&budget)?;
        let _catalogues = admit_completion(&prepared, &budget).map_err(|error| match error {
            CatalogueError::Memory(failure) => failure,
            _ => budget.overflow(Mechanism::Orch),
        })?;
        {
            let _row = prepared.reserve_row_custody()?;
            // Where a test reads the ledger beside the window and the row.
            let _held = stage(&dest, "staging_probe", &budget);
            prepared.check_staging_admission()?;
        }
        {
            // Beside the window alone.
            let _held = stage(&dest, "completion_probe", &budget);
            prepared.check_completion_admission()?;
        }
        drop(window);
        // Beside neither.
        let _held = stage(&dest, "row_probe", &budget);
        prepared.check_row_admission()
    })()
    .and_then(|()| {
        // The migration owner keeps this construction charge through startup. Probe
        // that same envelope beside the workers, before either mode can succeed or
        // create a destination. Startup takes its actual guard again below; the
        // predictive probe must not charge that working set twice.
        orch_infra::sqlite::migrations::reserve_startup_working(
            &budget,
            &orch_infra::sqlite::migrations::SHIPPED_STEPS,
        )
        .map(drop)
    });
    if let Err(failure) = prediction {
        result.unfinished = existing.is_some();
        return refuse_memory(result, failure, Phase::PreWrite);
    }
    // E104: the last pre-write gate, after every ledger probe and before the dry-run return, so
    // a dry run and an import reach it with the same facts. It reads the authenticated source
    // alone and writes nothing: a Run whose Task ID is too long for the fixed SQLite heap could
    // never commit its allocation keys, however large the selected limit. A retained
    // destination stays as it was and stays unfinished. Nothing earlier can have latched a
    // failure on the ledger, because each earlier failure returned.
    if let Some(refusal) = prepared.fixed_heap_refusal() {
        let failure = MemoryFailure {
            limit: budget.limit().bytes(),
            observed: Some(refusal.lower_bound),
            mechanism: Mechanism::SqliteHeap,
        };
        result.unfinished = existing.is_some();
        result.exit_code = 2;
        result.detail = FIXED_HEAP_PRE_WRITE.into();
        attach_refusal(
            &mut result,
            &MemoryRefusal::new(failure, Phase::PreWrite, &refusal.path),
        );
        return result;
    }
    // R68: check before creating the destination or publishing its lock or layout.
    // Charge the full source on resume, independently of any retained checkpoint.
    let needs = match space::check(
        &project_root,
        &source,
        &resolved_dest,
        prepared.source_bytes(),
    ) {
        Ok(needs) => needs,
        Err(refusal) => {
            result.unfinished = existing.is_some();
            result.detail = refusal.detail(result.unfinished);
            return result;
        }
    };
    if request.dry_run {
        result.unfinished = false;
        result.exit_code = 0;
        result.detail = format!("dry run; no import batches admitted; {}", needs.describe());
        return result;
    }
    if prepared.report.preapproval_requires_confirmation && !request.confirm_preapproval {
        result.detail = "owner confirmation of preapproval is required: it grants implicit trust to agents; confirm with --yes".into();
        return result;
    }
    if existing.is_some() && !request.resume {
        result.detail = "existing destination requires --resume; no import batches admitted".into();
        return result;
    }
    // Only a successful mkdir or holder publication makes the destination exist.
    // Unknown publication/startup outcomes remain conservatively unfinished; whether a
    // later memory refusal is pre- or post-write is decided by the first table or row
    // write, which the storage records on `memory`.
    // The project record goes into the data home last and is refused there when the
    // home is not private to its owner. Say so now, before the destination or any
    // row exists, and without touching the home. A retained destination was already
    // judged at its start; this is the first point at which a fresh one can be, after
    // the source's own refusals, which keep their precedence and their report.
    if let Some(detail) = data_home_refusal(&request.data_home) {
        return outcome(2, &detail);
    }
    if binding
        .as_ref()
        .is_some_and(|bound| !bound.is_current(&request.source))
    {
        return outcome(2, SOURCE_CHANGED);
    }
    let fresh = existing.is_none();
    let (data, created_home) = {
        let home = request.data_home.clone();
        let create_home = request.data_dir.is_none();
        let path = dest.clone();
        match tokio::task::spawn_blocking(move || {
            let mut wrote = false;
            let mut created = Vec::new();
            let result = (|| {
                if existing.is_none() && create_home {
                    ensure_data_home(&home, &mut wrote, &mut created)?;
                }
                acquire_data(&path, existing, &mut wrote)
            })();
            (result, wrote, created)
        })
        .await
        {
            Ok((Ok(data), _, created)) => (Arc::new(data), created),
            Ok((Err(()), wrote, _)) => {
                result.exit_code = if wrote { 1 } else { 2 };
                result.unfinished = wrote;
                result.detail =
                    "cannot create private destination; existing entries are never repaired".into();
                return result;
            }
            Err(_) => {
                result.exit_code = 1;
                result.unfinished = true;
                result.detail = "destination setup failed; write outcome unknown".into();
                return result;
            }
        }
    };
    result.exit_code = 1;
    result.unfinished = true;
    let owned = data.clone();
    let storage_memory = memory.clone();
    let storage = match tokio::task::spawn_blocking(move || {
        disk_floor(&owned).map_err(|refusal| StartupFailure {
            stop: match refusal {
                FloorRefusal::Below => StartupStop::FloorBelow,
                FloorRefusal::Unreadable => StartupStop::FloorUnreadable,
            },
            memory: None,
        })?;
        SqliteStorage::open_with_workers(owned, storage_options, storage_memory, workers).map_err(
            |error| StartupFailure {
                stop: StartupStop::of_open(&error),
                memory: match error {
                    SqliteError::Memory(failure) => Some(failure),
                    _ => None,
                },
            },
        )
    })
    .await
    {
        Ok(Ok(storage)) => storage,
        // Startup stopped: the first failure on the ledger (a raw SQLite heap refusal
        // from a connection or the migration, for one) is the cause, not the disk.
        Ok(Err(stopped)) => {
            result.detail = stopped.stop.detail().into();
            let Some(failure) = memory.budget().failure().or(stopped.memory) else {
                return result;
            };
            let phase = phase_of(&memory);
            let mut result = refuse_memory(result, failure, phase);
            // A refusal before any table or row write promises that nothing changed.
            // A destination this invocation created is therefore taken away again
            // (a retained one is the stopped import's own and stays as it was).
            if fresh && matches!(phase, Phase::PreWrite) {
                let dest = dest.clone();
                let removed = tokio::task::spawn_blocking(move || {
                    remove_fresh_destination(data, &dest, &created_home)
                })
                .await;
                if matches!(removed, Ok(Ok(()))) {
                    result.unfinished = false;
                } else {
                    result.exit_code = 1;
                    result.detail = PRE_WRITE_RESIDUE.into();
                }
            }
            return result;
        }
        Err(_) => {
            result.detail = StartupStop::WorkerFailed.detail().into();
            return result;
        }
    };
    let caller = Caller {
        project,
        principal: Principal::Owner {
            identity: "local_owner".into(),
        },
    };
    let pinned = storage
        .pin_import_legacy(
            caller.clone(),
            source.to_string_lossy().into_owned(),
            prepared.legacy_pins(),
        )
        .await;
    if !matches!(pinned,Ok(ref a) if a.outcome==WriteOutcome::Committed && a.result.is_ok()) {
        return close_and_stop(
            &storage,
            &memory,
            result,
            "legacy baseline differs or is missing; import unfinished",
            None,
        )
        .await;
    }
    let _held = stage(&dest, "pinned", &budget);
    // The selected inventories are built on the invocation's ledger, from borrowed
    // source fields, before any copy; the storage checks only consume them.
    let inventory = match prepared.inventory_with_budget(&budget) {
        Ok(inventory) => inventory,
        Err(error) => {
            return close_and_stop(
                &storage,
                &memory,
                result,
                "native source/manifest check refused resume; import unfinished",
                match error {
                    CatalogueError::Memory(failure) => Some(failure),
                    _ => None,
                },
            )
            .await;
        }
    };
    let checked = storage
        .check_import_source_with_inventory(
            caller.clone(),
            source.to_string_lossy().into_owned(),
            inventory,
        )
        .await;
    if !matches!(checked, Ok(ref attempt) if attempt.outcome == WriteOutcome::Committed && attempt.result.is_ok())
    {
        return close_and_stop(
            &storage,
            &memory,
            result,
            "native source/manifest check refused resume; import unfinished",
            None,
        )
        .await;
    }
    let inventory = match prepared.event_inventory_with_budget(&budget) {
        Ok(inventory) => inventory,
        Err(error) => {
            return close_and_stop(
                &storage,
                &memory,
                result,
                "event source inventory refused resume; import unfinished",
                match error {
                    CatalogueError::Memory(failure) => Some(failure),
                    _ => None,
                },
            )
            .await;
        }
    };
    let event_check = storage
        .check_import_events_with_inventory(
            caller.clone(),
            source.to_string_lossy().into_owned(),
            inventory,
        )
        .await;
    if !matches!(event_check, Ok(ref a) if a.outcome == WriteOutcome::Committed && a.result.is_ok())
    {
        return close_and_stop(
            &storage,
            &memory,
            result,
            "event source inventory refused resume; import unfinished",
            None,
        )
        .await;
    }
    for index in 0..prepared.event_file_count() {
        let _held = stage(&dest, "event_validation", &budget);
        if let Err(failure) = import_event_file(
            &prepared,
            &storage,
            &caller,
            &data,
            &cancel,
            &storage_window,
            index,
            true,
        )
        .await
        {
            failure.apply(&mut result, &memory);
            let closed = storage.close().await.is_ok();
            return finish_failure(&memory, result, None, closed);
        }
    }
    let inventory = match prepared.attachment_inventory_with_budget(&budget) {
        Ok(inventory) => inventory,
        Err(error) => {
            return close_and_stop(
                &storage,
                &memory,
                result,
                "attachment source inventory refused resume; import unfinished",
                match error {
                    CatalogueError::Memory(failure) => Some(failure),
                    _ => None,
                },
            )
            .await;
        }
    };
    let attachment_check = storage
        .check_import_attachments_with_inventory(
            caller.clone(),
            source.to_string_lossy().into_owned(),
            inventory,
        )
        .await;
    if !matches!(attachment_check, Ok(ref a) if a.outcome == WriteOutcome::Committed && a.result.is_ok())
    {
        return close_and_stop(
            &storage,
            &memory,
            result,
            "attachment source inventory refused resume; import unfinished",
            None,
        )
        .await;
    }
    for index in 0..prepared.attachment_count() {
        if let Err(detail) =
            import_attachment(&prepared, &storage, &caller, &data, &cancel, index, true).await
        {
            return close_and_stop(&storage, &memory, result, &detail, None).await;
        }
    }
    // Observe the retained Tasks cold, once. The session then trusts that
    // observation and each confirmed receipt within this locked invocation.
    let mut task_session = match storage
        .begin_import_tasks(caller.clone(), source.to_string_lossy().into_owned())
        .await
    {
        Ok((attempt, Some(session)))
            if attempt.outcome == WriteOutcome::Committed && attempt.result.is_ok() =>
        {
            session
        }
        _ => {
            return close_and_stop(
                &storage,
                &memory,
                result,
                "native Task prefix check refused resume; import unfinished",
                None,
            )
            .await;
        }
    };
    let state_plan = prepared.state_plan();
    let mut completion_refusal = None;
    let mut completion_unknown = false;
    let state_status = match storage
        .check_import_state(
            caller.clone(),
            source.to_string_lossy().into_owned(),
            state_plan.clone(),
        )
        .await
    {
        Ok((attempt, status))
            if attempt.outcome == WriteOutcome::Committed && attempt.result.is_ok() =>
        {
            status
        }
        _ => {
            return close_and_stop(
                &storage,
                &memory,
                result,
                "native state prefix check refused resume; import unfinished",
                None,
            )
            .await;
        }
    };
    if observe_state_bytes(&prepared, StateBoundary::AfterFirstValidation).is_err() {
        return close_and_stop(
            &storage,
            &memory,
            result,
            "state source changed; import unfinished",
            None,
        )
        .await;
    }
    let _held = stage(&dest, "validation", &budget);
    if let Err(detail) =
        validate_native_source(&prepared, &storage, &mut task_session, &cancel).await
    {
        result.detail = detail.into();
    }
    if !result.detail.is_empty() {
        let closed = storage.close().await.is_ok();
        return finish_failure(&memory, result, None, closed);
    }
    for index in 0..prepared.row_count() {
        if cancelled(&cancel) {
            result.detail = "cancelled; import unfinished".into();
            break;
        }
        let row = {
            let input = prepared.clone();
            match tokio::task::spawn_blocking(move || input.load_row(index)).await {
                Ok(Ok(row)) => row,
                _ => {
                    result.detail = "source changed or load cancelled; import unfinished".into();
                    break;
                }
            }
        };
        if cancelled(&cancel) || prepared.verify_source().is_err() || disk_floor(&data).is_err() {
            result.detail =
                "cancelled, source guard changed or disk below floor; import unfinished".into();
            break;
        }
        if state_plan
            .group_for(&row.entity)
            .is_some_and(|group| group < state_status.0)
            && state_plan.target(&row.entity) != row.entity
        {
            // Every retained row was verified against this exact prefix above.
            result.imported += 1;
            continue;
        }
        if matches!(row.entity, orch_core::store::Entity::Task(_)) {
            let mut current = Some(row);
            loop {
                if prepared.verify_task_source(index).is_err() {
                    result.detail = "Task source identity changed; import unfinished".into();
                    break;
                }
                // The session retains the one bounded, verified source value and
                // its compiled plan throughout this admitted Task; nothing is
                // cloned or rebuilt per stage. Restart rebuilds both from
                // confined bytes. Drain every receipt before shutdown or unlock.
                let step = match current.take() {
                    Some(row) => {
                        // Where a test may hold ledger room between this row's load and
                        // the stage envelope the storage admits for it.
                        let _held = stage(&dest, "task_stage", &budget);
                        let write =
                            storage.stage_import_task_in_session(&mut task_session, row, false);
                        #[cfg(test)]
                        let write = async {
                            if fault::take_storage_full() {
                                Err(orch_core::Error::Io {
                                    context: "synthetic Task write failure".into(),
                                    path: None,
                                    source: std::io::Error::from_raw_os_error(nix::libc::ENOSPC),
                                }
                                .into())
                            } else {
                                write.await
                            }
                        };
                        write.await
                    }
                    None => {
                        storage
                            .continue_import_task_in_session(&mut task_session)
                            .await
                    }
                };
                match step {
                    Ok((attempt, sealed))
                        if attempt.outcome == WriteOutcome::Committed && attempt.result.is_ok() =>
                    {
                        if sealed {
                            result.imported += 1;
                            break;
                        }
                    }
                    _ => {
                        result.detail = "native batch did not confirm success; import unfinished, no automatic retry".into();
                        break;
                    }
                }
                if cancelled(&cancel)
                    || prepared.verify_source().is_err()
                    || disk_floor(&data).is_err()
                {
                    result.detail =
                        "cancelled, source guard changed or disk below floor; import unfinished"
                            .into();
                    break;
                }
            }
        } else {
            // Never select cancellation against this admitted future.
            match storage
                .import_batch(
                    caller.clone(),
                    ImportBatch {
                        source: source.to_string_lossy().into_owned(),
                        rows: vec![row],
                    },
                )
                .await
            {
                Ok(attempt)
                    if attempt.outcome == WriteOutcome::Committed && attempt.result.is_ok() =>
                {
                    result.imported += 1
                }
                _ => {
                    result.detail = "native batch did not confirm success; import unfinished, no automatic retry".into();
                }
            }
        }
        if !result.detail.is_empty() {
            break;
        }
    }

    #[cfg(test)]
    drop(stage(&dest, "rows_imported", &budget));
    if result.detail.is_empty() {
        let session = storage
            .begin_import_state(
                caller.clone(),
                source.to_string_lossy().into_owned(),
                state_plan.clone(),
            )
            .await;
        let mut session = match session {
            Ok((attempt, Some(session)))
                if attempt.outcome == WriteOutcome::Committed && attempt.result.is_ok() =>
            {
                Some(session)
            }
            _ => {
                result.detail =
                    "native state prefix check refused resume; import unfinished".into();
                None
            }
        };
        let mut stepped = false;
        while let Some(session) = session.as_mut() {
            if cancelled(&cancel)
                || prepared.verify_state_identity().is_err()
                || disk_floor(&data).is_err()
            {
                result.detail =
                    "state source changed, cancelled or disk below floor; import unfinished".into();
                break;
            }
            let status = session.status();
            // R119: statements owed to committed groups are written first, each
            // admitted as a state step is, even when the state is already complete.
            let catching_up = session.statement_pending();
            if status.2 && !catching_up {
                break;
            }
            if !stepped {
                // Native rows were imported since the last full observation.
                // Authenticate the bytes once before any state progress is
                // written; later groups of this invocation rely on identity.
                if observe_state_bytes(&prepared, StateBoundary::BeforeFirstStateStep).is_err() {
                    result.detail =
                        "state source bytes changed before the first state step; import unfinished"
                            .into();
                    break;
                }
                stepped = true;
            }
            let rows = if !catching_up && status.0 < state_plan.groups() {
                let input = prepared.clone();
                match tokio::task::spawn_blocking(move || {
                    input.load_state_group_in_session(status.0)
                })
                .await
                {
                    Ok(Ok(rows)) => rows,
                    _ => {
                        result.detail = "state group source changed; import unfinished".into();
                        break;
                    }
                }
            } else {
                Vec::new()
            };
            let _held = catching_up.then(|| stage(&dest, "statement_write", &budget));
            if cancelled(&cancel) || prepared.verify_state_identity().is_err() {
                result.detail = "state source changed or cancelled; import unfinished".into();
                break;
            }
            // The byte observation above takes time; a statement write asks the
            // floor again after it.
            if catching_up && disk_floor(&data).is_err() {
                result.detail =
                    "disk below floor before a statement write; import unfinished".into();
                break;
            }
            let written = if catching_up {
                storage.import_state_session_statement(session).await
            } else {
                storage.import_state_session_step(session, rows).await
            };
            match written {
                Ok(attempt)
                    if attempt.outcome == WriteOutcome::Committed && attempt.result.is_ok() => {}
                _ => {
                    result.detail = "native state batch did not confirm success; import unfinished, no automatic retry".into();
                    break;
                }
            }
        }
    }
    if result.detail.is_empty()
        && observe_state_bytes(&prepared, StateBoundary::AfterLastStateStep).is_err()
    {
        result.detail =
            "state source changed before final state validation; import unfinished".into();
    }
    if result.detail.is_empty() {
        let check = storage
            .check_import_state(
                caller.clone(),
                source.to_string_lossy().into_owned(),
                state_plan.clone(),
            )
            .await;
        if !matches!(check,Ok((ref a,(_,_,true))) if a.outcome == WriteOutcome::Committed && a.result.is_ok())
        {
            result.detail = "native state completion check refused; import unfinished".into();
        }
    }

    #[cfg(test)]
    drop(stage(&dest, "state_imported", &budget));
    if result.detail.is_empty() {
        for index in 0..prepared.event_file_count() {
            let _held = stage(&dest, "event_write", &budget);
            if let Err(failure) = import_event_file(
                &prepared,
                &storage,
                &caller,
                &data,
                &cancel,
                &storage_window,
                index,
                false,
            )
            .await
            {
                failure.apply(&mut result, &memory);
                break;
            }
        }
    }
    #[cfg(test)]
    drop(stage(&dest, "events_imported", &budget));
    if result.detail.is_empty() {
        for index in 0..prepared.attachment_count() {
            if let Err(detail) =
                import_attachment(&prepared, &storage, &caller, &data, &cancel, index, false).await
            {
                result.detail = detail;
                break;
            }
        }
    }
    #[cfg(test)]
    drop(stage(&dest, "attachments_imported", &budget));
    // Final fixed point: compare every retained native value to authenticated
    // source/target values again. A coherent but persistent payload change must
    // not pass merely because SQLite and its projections agree with each other.
    if result.detail.is_empty()
        && let Err(detail) =
            validate_native_source(&prepared, &storage, &mut task_session, &cancel).await
    {
        result.detail = detail.into();
    }
    if result.detail.is_empty() {
        for index in 0..prepared.event_file_count() {
            if let Err(failure) = import_event_file(
                &prepared,
                &storage,
                &caller,
                &data,
                &cancel,
                &storage_window,
                index,
                true,
            )
            .await
            {
                failure.apply(&mut result, &memory);
                break;
            }
        }
    }
    if result.detail.is_empty() {
        for index in 0..prepared.attachment_count() {
            if let Err(detail) =
                import_attachment(&prepared, &storage, &caller, &data, &cancel, index, true).await
            {
                result.detail = detail;
                break;
            }
        }
    }
    if result.detail.is_empty() {
        if cancelled(&cancel)
            || prepared.verify_legacy_sources().is_err()
            || no_listener(&source, &request).await.is_err()
        {
            result.detail = "source changed, listener appeared or cancelled before completion; import unfinished".into();
        } else {
            let record =
                ensure_data_home(&request.data_home, &mut true, &mut Vec::new()).and_then(|_| {
                    paths::write_project_record(&request.data_home, &caller.project, &dest)
                        .map_err(|_| ())
                });
            if record.is_err() {
                result.detail = "project record publication failed; import unfinished".into();
            } else if cancelled(&cancel) || prepared.verify_legacy_sources().is_err() {
                result.detail =
                    "source changed or cancelled before completion; import unfinished".into();
            } else if disk_floor(&data).is_err() {
                result.detail = "disk below floor before completion; import unfinished".into();
            } else {
                // All three selected catalogues are admitted on the invocation's ledger
                // before any is constructed, are charged together, and are held (here
                // and in the retained write) until its terminal receipt, so a tight
                // remainder refuses the whole set rather than the one that came last.
                let _held = stage(&dest, "completion", &budget);
                match admit_completion(&prepared, &budget) {
                    Err(error) => {
                        result.detail =
                            "completion inventory refused; import unfinished, retry with --resume"
                                .into();
                        completion_refusal = match error {
                            CatalogueError::Memory(failure) => Some(failure),
                            _ => None,
                        };
                    }
                    Ok((inventory, events, attachments)) => {
                        // The inventory has copied the config keys it needs, and nothing
                        // reads the compatibility rows after it: they and their
                        // reservation leave the ledger together, before the completion
                        // transaction and the integrity pass that follows it.
                        prepared.release_config_rows();
                        let _released = stage(&dest, "released", &budget);
                        let held = (inventory.clone(), events.clone(), attachments.clone());
                        let attempt = storage
                            .finish_import_with_inventory(
                                caller.clone(),
                                orch_infra::import::completion::AdmittedFinishImport {
                                    source: source.to_str().expect("validated UTF-8 source").into(),
                                    inventory,
                                    state: state_plan.clone(),
                                    events,
                                    attachments,
                                    directory: root_identity,
                                    preapproval: prepared.report.preapproval_requires_confirmation,
                                },
                            )
                            .await;
                        drop(held);
                        completion_unknown =
                            matches!(&attempt, Ok(a) if a.outcome == WriteOutcome::Unknown);
                        if !matches!(attempt,Ok(ref a) if a.outcome==WriteOutcome::Committed && a.result.is_ok())
                        {
                            result.detail =
                                "completion transaction did not confirm success; retry with --resume"
                                    .into();
                        }
                    }
                }
            }
        }
    }
    #[cfg(test)]
    drop(stage(&dest, "completion_finished", &budget));
    let closed = storage.close().await.is_ok();
    // The writer is drained: nothing reads the state plan again. Its handles and the
    // reservation for it leave the ledger before the integrity pass, the largest charge
    // of the import. A handle still alive would keep the plan, and so its charge.
    drop(state_plan);
    let _plan = stage(
        &dest,
        if prepared.release_state_plan() {
            "state_released"
        } else {
            "state_retained"
        },
        &budget,
    );
    // The writer is drained and closed; the ledger's first failure is consulted last, so
    // a refusal that surfaced only in a receipt or in close is still reported. An outcome
    // the writer could not confirm and a failed shutdown stay named beside it.
    let latched = (!result.detail.is_empty() || !closed)
        .then(|| memory.budget().failure().or(completion_refusal))
        .flatten();
    if let Some(failure) = latched {
        result = refuse_memory(result, failure, phase_of(&memory));
        if !closed {
            result.detail.push_str("; writer shutdown failed");
        }
        if !closed || completion_unknown {
            result.detail.push_str("; completion durability unknown");
        }
    } else if !closed {
        result.detail = "writer shutdown failed; completion durability unknown".into();
    }
    if result.detail.is_empty() {
        if durable_completion(data.root()).is_err() {
            result.detail = "completion durability barrier failed; pointer not published".into();
        } else if let Err(reason) = {
            // Full completion check under the destination lock; the blocking
            // read owns a clone of it, so cancellation cannot release it early.
            let held = data.clone();
            let path = dest.clone();
            let id = caller.project.clone();
            let selected = budget.clone();
            let window = storage_window.clone();
            let codec = _storage_working.clone();
            tokio::task::spawn_blocking(move || {
                #[cfg(test)]
                let _verifier_done = native_tests::verifier_done(&path);
                // Move the captures into locals that drop before the marker on unwind.
                #[cfg(test)]
                let (held, path, id, selected, window, codec) =
                    (held, path, id, selected, window, codec);
                // This worker may outlive its async caller and all storage
                // clients. Retain the original codec ledger until hydration ends.
                let _codec = codec;
                #[cfg(test)]
                native_tests::pause_fresh_completion(&path);
                let checked = orch_infra::import::completion::verify_completion_with_window(
                    &path, &id, &selected, &window,
                );
                drop(held);
                checked.map(|_| ())
            })
            .await
            .unwrap_or_else(|_| Err("completion check worker failed".into()))
        } {
            result.detail = format!("completion durable; {reason}; pointer not published");
            if let Some(failure) = budget.failure() {
                result = refuse_memory(result, failure, Phase::PostWrite);
            }
        } else if cancelled(&cancel) {
            result.detail =
                "completion durable; cancelled before pointer publication, rerun import to repair"
                    .into();
        } else if binding
            .as_ref()
            .is_some_and(|bound| !bound.is_current(&request.source))
        {
            result.detail =
                "completion durable; source project changed, pointer not published".into();
        } else if publish_pointer(&project_root, &caller.project).is_err() {
            result.detail =
                "completion durable; pointer publication failed, rerun import to repair".into();
        } else {
            result.exit_code = 0;
            result.unfinished = false;
            result.detail = if prepared.report.preapproval_requires_confirmation {
                "import complete; preapproval enabled: implicit trust of agents"
            } else {
                "import complete"
            }
            .into();
        }
    }
    // `storage.close` has drained before these held guards leave scope.
    drop(storage);
    drop(data);
    drop(prepared);
    result
}

/// The three selected catalogues of the completion transaction. Each is built on the
/// invocation's ledger from borrowed source fields, which reserves its whole working
/// set before it clones a byte; one that does not fit refuses the set, and the guards
/// of those already built are released with it.
fn admit_completion(
    prepared: &orch_infra::import::preflight::PreparedImport,
    budget: &Budget,
) -> Result<
    (
        orch_infra::import::AdmittedImportInventory,
        orch_infra::import::AdmittedEventInventory,
        orch_infra::import::AdmittedAttachmentInventory,
    ),
    CatalogueError,
> {
    Ok((
        prepared.inventory_with_budget(budget)?,
        prepared.event_inventory_with_budget(budget)?,
        prepared.attachment_inventory_with_budget(budget)?,
    ))
}

async fn import_attachment(
    prepared: &Arc<orch_infra::import::preflight::PreparedImport>,
    storage: &SqliteStorage,
    caller: &Caller,
    data: &Arc<orch_infra::data_dir::DataDir>,
    cancel: &Arc<AtomicBool>,
    index: usize,
    check_only: bool,
) -> Result<(), String> {
    if cancelled(cancel) || prepared.verify_source().is_err() || disk_floor(data).is_err() {
        return Err(
            "attachment source changed, cancelled or disk below floor; import unfinished".into(),
        );
    }
    let input = prepared.clone();
    let attachment = tokio::task::spawn_blocking(move || input.load_attachment(index))
        .await
        .map_err(|_| "attachment read worker failed; import unfinished".to_owned())?
        .map_err(|_| "attachment read failed or source changed; import unfinished".to_owned())?;
    if cancelled(cancel) || prepared.verify_source().is_err() || disk_floor(data).is_err() {
        return Err(
            "attachment source changed, cancelled or disk below floor; import unfinished".into(),
        );
    }
    let attempt = storage
        .import_attachment(caller.clone(), attachment, check_only)
        .await;
    if !matches!(attempt,Ok(ref a) if a.outcome==WriteOutcome::Committed && a.result.is_ok()) {
        return Err("attachment prefix or batch refused; import unfinished".into());
    }
    Ok(())
}

/// Why one event file stopped. A memory refusal keeps its own variant so it is
/// reported as one, with the item it implicates (a resume with a larger limit completes).
enum EventFailure {
    Detail(String),
    Memory(MemoryFailure, String),
}
impl From<&str> for EventFailure {
    fn from(detail: &str) -> Self {
        Self::Detail(detail.to_owned())
    }
}
impl EventFailure {
    fn apply(self, result: &mut ImportOutcome, memory: &SqliteMemory) {
        match self {
            Self::Detail(detail) => result.detail = detail,
            Self::Memory(failure, path) => {
                let phase = phase_of(memory);
                result.detail = match phase {
                    Phase::PreWrite => PRE_WRITE_MEMORY,
                    Phase::PostWrite => post_write_text(failure.mechanism),
                }
                .into();
                // Exit 2 before the first destination write, 1 (unfinished) after it.
                result.exit_code = if phase == Phase::PostWrite { 1 } else { 2 };
                attach_refusal(result, &MemoryRefusal::new(failure, phase, &path));
            }
        }
    }
}

#[expect(clippy::too_many_arguments, reason = "offline import phase inputs")]
async fn import_event_file(
    prepared: &Arc<orch_infra::import::preflight::PreparedImport>,
    storage: &SqliteStorage,
    caller: &Caller,
    data: &Arc<orch_infra::data_dir::DataDir>,
    cancel: &Arc<AtomicBool>,
    storage_window: &Arc<ImportReadWindow>,
    index: usize,
    check_only: bool,
) -> Result<(), EventFailure> {
    let input = prepared.clone();
    let mut stream = match tokio::task::spawn_blocking(move || input.open_events(index)).await {
        Ok(Ok(stream)) => stream,
        Ok(Err(preflight::PreflightError::Memory(failure))) => {
            return Err(EventFailure::Memory(failure, String::new()));
        }
        Ok(Err(_)) => return Err("event source changed; import unfinished".into()),
        Err(_) => return Err("event open worker failed; import unfinished".into()),
    };
    loop {
        if cancelled(cancel) || prepared.verify_source().is_err() || disk_floor(data).is_err() {
            return Err(
                "event source changed, cancelled or disk below floor; import unfinished".into(),
            );
        }
        let window = storage_window.clone();
        let (next, returned) = tokio::task::spawn_blocking(move || {
            // Size the batch beside the read window and the stream's existing writer
            // allowance. Storage takes its own window lease once the batch is lent.
            let next = match window.hold() {
                Ok(_capacity) => stream.next_batch(),
                Err(failure) => Err(preflight::PreflightError::Memory(failure)),
            };
            (next, stream)
        })
        .await
        .map_err(|_| EventFailure::from("event read worker failed; import unfinished"))?;
        stream = returned;
        let batch = match next {
            Ok(Some(batch)) => batch,
            Ok(None) => break,
            Err(preflight::PreflightError::Memory(failure)) => {
                return Err(EventFailure::Memory(failure, stream.path().to_owned()));
            }
            Err(_) => {
                return Err("event read failed or source changed; import unfinished".into());
            }
        };
        if cancelled(cancel) || prepared.verify_source().is_err() || disk_floor(data).is_err() {
            return Err(
                "event source changed, cancelled or disk below floor; import unfinished".into(),
            );
        }
        // The writer's own working set, reserved before it starts and held until its
        // receipt: the batch itself is still charged by the stream (lent batch).
        let step = stream
            .reserve_writer_step()
            .map_err(|failure| EventFailure::Memory(failure, stream.path().to_owned()))?;
        let attempt = storage
            .import_events(caller.clone(), batch, check_only)
            .await;
        drop(step);
        if !matches!(attempt,Ok(ref a) if a.outcome==WriteOutcome::Committed && a.result.is_ok()) {
            return Err("event prefix or batch refused; import unfinished".into());
        }
        #[cfg(test)]
        if !check_only && fault::take_event_stop() {
            cancel.store(true, Ordering::Relaxed);
        }
    }
    Ok(())
}

/// The finding the check recorded when the selected budget refused its work. The
/// report keeps the terminal one apart from its capped list, so a list that earlier
/// findings filled still yields it; searching `refusals.listed` alone would lose it (E26).
fn report_memory_refusal(report: &preflight::Report) -> Option<MemoryRefusal> {
    let finding = report.memory_refusal()?;
    Some(MemoryRefusal {
        limit: finding.limit.unwrap_or_default(),
        observed: finding.observed.clone(),
        mechanism: finding.mechanism.unwrap_or(Mechanism::Orch),
        phase: finding.phase.unwrap_or(Phase::PreWrite),
        path: if finding.path.is_empty() {
            String::new()
        } else {
            format!(".orchestry/{}", finding.path)
        },
    })
}

fn durable_completion(root: &ConfinedDir) -> Result<(), ()> {
    use orch_infra::data_dir::confined::FileAccess;
    // All SQLite connections have drained. Sync both possible durable homes of
    // the final transaction, then the directory entries, before exposing it.
    for name in ["orch.db", "orch.db-wal"] {
        match root.open_file(name, FileAccess::Read) {
            Ok(file) => file.sync_all().map_err(|_| ())?,
            Err(ConfinedError::Io(e))
                if name == "orch.db-wal" && e.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return Err(()),
        }
    }
    root.sync().map_err(|_| ())
}

fn publish_pointer(root: &ConfinedDir, project: &str) -> Result<(), ()> {
    root.publish_project_pointer(project).map_err(|_| ())
}

fn read_pointer(root: &ConfinedDir) -> Result<Option<String>, ()> {
    use orch_infra::data_dir::confined::FileAccess;
    use std::io::Read;
    let file = match root.open_file(".orch-project", FileAccess::Untrusted) {
        Ok(file) => file,
        Err(ConfinedError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(()),
    };
    let mut bytes = Vec::new();
    file.take(65).read_to_end(&mut bytes).map_err(|_| ())?;
    let text = std::str::from_utf8(&bytes).map_err(|_| ())?;
    let id = text.strip_suffix('\n').ok_or(())?;
    paths::validate_project_id(id).map_err(|_| ())?;
    Ok(Some(id.into()))
}

#[cfg(test)]
mod native_tests {
    mod admission;
    mod calibration;
    mod catalogue;
    mod confirmed;
    mod r39;

    use super::*;
    use std::io::Write;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::time::Duration;
    use tokio::sync::oneshot;

    #[derive(Debug, PartialEq, Eq)]
    pub(super) enum VerifierExit {
        Finished,
        Unwound,
    }

    pub(super) struct VerifierDone(Option<oneshot::Sender<VerifierExit>>);

    impl Drop for VerifierDone {
        fn drop(&mut self) {
            let exit = if std::thread::panicking() {
                VerifierExit::Unwound
            } else {
                VerifierExit::Finished
            };
            let _ = self.0.take().unwrap().send(exit);
        }
    }

    type ReportRetention = Box<dyn Fn(&Path) -> std::io::Result<()>>;

    // The constructor arms exactly one verifier. Only a signal from that
    // worker authorizes normal TempDir cleanup.
    struct VerifierFixture {
        root: Option<tempfile::TempDir>,
        completion: oneshot::Receiver<VerifierExit>,
        confirmed: bool,
        report_retention: ReportRetention,
    }

    impl VerifierFixture {
        fn new() -> (Self, oneshot::Sender<VerifierExit>) {
            Self::with_report(|path| {
                writeln!(
                    std::io::stderr().lock(),
                    "cleanup unresolved: verifier fixture retained at {path:?}"
                )
            })
        }

        fn with_report(
            report_retention: impl Fn(&Path) -> std::io::Result<()> + 'static,
        ) -> (Self, oneshot::Sender<VerifierExit>) {
            let (finished, completion) = oneshot::channel();
            (
                Self {
                    root: Some(tempfile::tempdir().unwrap()),
                    completion,
                    confirmed: false,
                    report_retention: Box::new(report_retention),
                },
                finished,
            )
        }

        fn path(&self) -> &Path {
            self.root.as_ref().unwrap().path()
        }

        async fn confirm(&mut self, bound: Duration) -> Option<VerifierExit> {
            let exit = tokio::time::timeout(bound, &mut self.completion)
                .await
                .ok()?
                .ok()?;
            self.confirmed = true;
            Some(exit)
        }
    }

    impl Drop for VerifierFixture {
        fn drop(&mut self) {
            if !self.confirmed {
                let kept = self.root.take().unwrap().keep();
                if let Err(payload) = catch_unwind(AssertUnwindSafe(|| {
                    let _ = (self.report_retention)(&kept);
                })) {
                    // Even a panic payload's destructor must not interrupt unwind.
                    std::mem::forget(payload);
                }
            }
        }
    }

    type VerifierRegistration = (PathBuf, oneshot::Sender<VerifierExit>);
    static VERIFIER_DONE: std::sync::Mutex<Option<VerifierRegistration>> =
        std::sync::Mutex::new(None);

    pub(super) fn verifier_done(destination: &Path) -> Option<VerifierDone> {
        let mut slot = VERIFIER_DONE.lock().unwrap();
        if slot.as_ref().is_some_and(|(path, _)| path == destination) {
            return slot.take().map(|(_, sender)| VerifierDone(Some(sender)));
        }
        None
    }

    #[tokio::test]
    async fn verifier_fixture_waits_for_delayed_completion_after_codec_release() {
        let (mut fixture, finished) = VerifierFixture::new();
        let path = fixture.path().to_path_buf();
        let probe = path.join("probe");
        std::fs::write(&probe, b"synthetic").unwrap();
        let codec = Arc::new(());
        let weak_codec = Arc::downgrade(&codec);
        let (released_codec, codec_released) = oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let worker = tokio::task::spawn_blocking(move || {
            let _done = VerifierDone(Some(finished));
            drop(codec);
            released_codec.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(10)).unwrap();
            std::fs::read(probe).unwrap()
        });

        tokio::time::timeout(Duration::from_secs(10), codec_released)
            .await
            .unwrap()
            .unwrap();
        assert!(weak_codec.upgrade().is_none());
        {
            let mut completion = std::pin::pin!(fixture.confirm(Duration::from_secs(10)));
            std::future::poll_fn(|cx| {
                assert!(completion.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            release.send(()).unwrap();
            assert_eq!(completion.await, Some(VerifierExit::Finished));
        }
        assert_eq!(worker.await.unwrap(), b"synthetic");
        drop(fixture);
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn verifier_fixture_is_retained_after_completion_timeout() {
        let (mut fixture, finished) = VerifierFixture::new();
        let path = fixture.path().to_path_buf();
        let probe = path.join("probe");
        std::fs::write(&probe, b"synthetic").unwrap();
        let (release, wait) = std::sync::mpsc::channel();
        let worker = tokio::task::spawn_blocking(move || {
            let _done = VerifierDone(Some(finished));
            wait.recv_timeout(Duration::from_secs(10)).unwrap();
            std::fs::read(probe).unwrap()
        });

        assert_eq!(fixture.confirm(Duration::ZERO).await, None);
        drop(fixture);
        release.send(()).unwrap();
        assert_eq!(worker.await.unwrap(), b"synthetic");
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn verifier_fixture_is_retained_when_the_worker_never_claims_the_signal() {
        let (mut fixture, unclaimed) = VerifierFixture::new();
        let path = fixture.path().to_path_buf();
        drop(unclaimed);
        assert_eq!(fixture.confirm(Duration::from_secs(10)).await, None);
        drop(fixture);
        assert!(path.is_dir());
        std::fs::remove_dir(path).unwrap();
    }

    #[tokio::test]
    async fn verifier_fixture_observes_worker_unwind_before_cleanup() {
        let (mut fixture, finished) = VerifierFixture::new();
        let path = fixture.path().to_path_buf();
        let worker = tokio::task::spawn_blocking(move || {
            let _done = VerifierDone(Some(finished));
            panic!("synthetic verifier failure");
        });
        assert_eq!(
            fixture.confirm(Duration::from_secs(10)).await,
            Some(VerifierExit::Unwound)
        );
        assert!(worker.await.unwrap_err().is_panic());
        drop(fixture);
        assert!(!path.exists());
    }

    #[test]
    fn verifier_fixture_retains_root_and_original_panic_when_reporting_fails() {
        for panic_in_report in [false, true] {
            let reported = std::rc::Rc::new(std::cell::Cell::new(false));
            let report_observed = reported.clone();
            let (fixture, _unconfirmed) = VerifierFixture::with_report(move |_| {
                report_observed.set(true);
                assert!(!panic_in_report, "synthetic reporter panic");
                Err(std::io::Error::other("synthetic reporter failure"))
            });
            let path = fixture.path().to_path_buf();
            let panic = catch_unwind(AssertUnwindSafe(move || {
                let _fixture = fixture;
                panic!("original assertion");
            }))
            .unwrap_err();
            assert_eq!(panic.downcast_ref::<&str>(), Some(&"original assertion"));
            assert!(reported.get());
            assert!(path.is_dir());
            std::fs::remove_dir(path).unwrap();
        }
    }

    const FRESH_COMPLETION_HOOK_TIMEOUT: Duration = Duration::from_secs(60);

    type CodecWeak = std::sync::Weak<orch_infra::import::memory::Reservation>;
    type CodecObserver = (std::path::PathBuf, tokio::sync::oneshot::Sender<CodecWeak>);
    static CODEC_OBSERVER: std::sync::Mutex<Option<CodecObserver>> = std::sync::Mutex::new(None);
    pub(super) fn observe_codec(
        destination: &Path,
        codec: &Arc<orch_infra::import::memory::Reservation>,
    ) {
        let mut observer = CODEC_OBSERVER.lock().unwrap();
        if observer
            .as_ref()
            .is_some_and(|(path, _)| path == destination)
        {
            let (_, sender) = observer.take().unwrap();
            let _ = sender.send(Arc::downgrade(codec));
        }
    }

    #[tokio::test]
    async fn abandoned_terminal_worker_keeps_the_original_codec_custody() {
        let (mut root, finished) = VerifierFixture::new();
        let source = root.path().join("source");
        std::fs::create_dir_all(source.join(".orchestry/templates")).unwrap();
        std::fs::write(source.join(".orchestry/templates/probe.md"), "small").unwrap();
        let tmp = root.path().join("tmp");
        std::fs::create_dir(&tmp).unwrap();
        let destination = root.path().join("destination");
        let (entered, observed) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        *FRESH_COMPLETION_PAUSE.lock().unwrap() = Some(CompletionPause {
            destination: destination.clone(),
            entered,
            release: wait,
        });
        *VERIFIER_DONE.lock().unwrap() = Some((destination.clone(), finished));
        let (send_codec, codec) = tokio::sync::oneshot::channel();
        *CODEC_OBSERVER.lock().unwrap() = Some((destination.clone(), send_codec));
        let cancel = Arc::new(AtomicBool::new(false));
        let importing = tokio::spawn(execute(
            ImportRequest {
                source: source.clone(),
                data_home: root.path().join("home"),
                data_dir: Some(destination.clone()),
                tmp_dir: tmp.clone(),
                socket: None,
                dry_run: false,
                resume: false,
                confirm_preapproval: false,
                assume_stopped: vec![],
                memory_limit: None,
            },
            cancel.clone(),
            std::array::from_fn(|_| tmp.clone()),
            None,
        ));
        let codec = tokio::time::timeout(FRESH_COMPLETION_HOOK_TIMEOUT, codec)
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(FRESH_COMPLETION_HOOK_TIMEOUT, observed)
            .await
            .unwrap()
            .unwrap();
        cancel.store(true, Ordering::Relaxed);
        importing.abort();
        assert!(matches!(importing.await, Err(error) if error.is_cancelled()));
        // Allow the ordinary storage workers to drain, leaving the actual
        // detached terminal worker as the only legitimate codec custodian.
        let alive = codec.upgrade().is_some();
        release.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while codec.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(
            alive,
            "codec released while abandoned terminal worker can still hydrate"
        );
        assert!(!source.join(".orch-project").exists());
        assert_eq!(
            root.confirm(Duration::from_secs(10)).await,
            Some(VerifierExit::Finished),
            "verifier did not confirm normal completion"
        );
    }

    struct CompletionPause {
        destination: std::path::PathBuf,
        entered: tokio::sync::oneshot::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
    }
    static COMPLETION_PAUSE: std::sync::Mutex<Option<CompletionPause>> =
        std::sync::Mutex::new(None);

    static FRESH_COMPLETION_PAUSE: std::sync::Mutex<Option<CompletionPause>> =
        std::sync::Mutex::new(None);

    static VERIFY_PAUSE: std::sync::Mutex<Option<CompletionPause>> = std::sync::Mutex::new(None);
    pub(super) fn pause_verification(destination: &Path) {
        pause(destination, &VERIFY_PAUSE, Duration::from_secs(10));
    }
    pub(super) fn pause_completion(destination: &Path) {
        pause(destination, &COMPLETION_PAUSE, Duration::from_secs(10));
    }
    pub(super) fn pause_fresh_completion(destination: &Path) {
        pause(
            destination,
            &FRESH_COMPLETION_PAUSE,
            FRESH_COMPLETION_HOOK_TIMEOUT,
        );
    }
    fn pause(
        destination: &Path,
        slot: &std::sync::Mutex<Option<CompletionPause>>,
        release_timeout: Duration,
    ) {
        let pause = {
            let mut hook = slot.lock().unwrap();
            if hook.as_ref().is_some_and(|p| p.destination == destination) {
                hook.take()
            } else {
                None
            }
        };
        if let Some(pause) = pause {
            let _ = pause.entered.send(());
            pause.release.recv_timeout(release_timeout).unwrap();
        }
    }

    /// The one place a test starts the system python3: an isolated interpreter with
    /// an emptied environment, working on a synthetic SQLite fixture.
    fn python(home: &Path, script: &str) -> std::process::Command {
        let mut command = std::process::Command::new("/usr/bin/python3");
        command
            .env_clear()
            .env("HOME", home)
            .env("TMPDIR", home)
            .args(["-I", "-c", script]);
        command
    }

    fn change_projection(destination: &Path, title: &str) {
        let output = python(destination.parent().unwrap(), "import sqlite3,sys;c=sqlite3.connect(sys.argv[1]);c.execute('UPDATE tasks SET title=?',(sys.argv[2],));c.commit();assert c.execute('PRAGMA quick_check').fetchall()==[('ok',)];c.close()")
            .arg(destination.join("orch.db")).arg(title).output().unwrap();
        assert!(output.status.success(), "{output:?}");
    }

    #[tokio::test]
    async fn fresh_completion_authenticates_blob_bytes_after_durability() {
        use sha2::{Digest, Sha256};
        for fault in ["healthy", "same length", "missing", "projection"] {
            let root = tempfile::tempdir().unwrap();
            let source = root.path().join("source");
            let base = source.join(".orchestry");
            std::fs::create_dir_all(base.join("tasks")).unwrap();
            std::fs::create_dir_all(base.join("attachments/attached")).unwrap();
            std::fs::write(base.join("tasks/attached.yml"), "id: attached\ntitle: synthetic\ndescription: source file\nstatus: todo\npriority: 1\ncreated_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\nattempts: 0\nmax_attempts: 3\nattachments: [bytes.bin]\n").unwrap();
            let bytes = b"synthetic destination blob";
            std::fs::write(base.join("attachments/attached/bytes.bin"), bytes).unwrap();
            let tmp = root.path().join("tmp");
            std::fs::create_dir(&tmp).unwrap();
            let destination = root.path().join("destination");
            let request = ImportRequest {
                source: source.clone(),
                data_home: root.path().join("home"),
                data_dir: Some(destination.clone()),
                tmp_dir: tmp,
                socket: None,
                dry_run: false,
                resume: false,
                confirm_preapproval: false,
                assume_stopped: vec![],
                memory_limit: None,
            };
            let (entered, observed) = tokio::sync::oneshot::channel();
            let (release, wait) = std::sync::mpsc::channel();
            *FRESH_COMPLETION_PAUSE.lock().unwrap() = Some(CompletionPause {
                destination: destination.clone(),
                entered,
                release: wait,
            });
            let importing = tokio::spawn(import_offline(request, Arc::new(AtomicBool::new(false))));
            tokio::time::timeout(FRESH_COMPLETION_HOOK_TIMEOUT, observed)
                .await
                .unwrap()
                .unwrap();
            assert!(!source.join(".orch-project").exists());
            assert!(orch_infra::data_dir::ImportGuard::acquire(&destination).is_err());
            let digest = format!("{:x}", Sha256::digest(bytes));
            let blob = destination
                .join("blobs/sha256")
                .join(&digest[..2])
                .join(&digest[2..4])
                .join(&digest);
            assert_eq!(std::fs::read(&blob).unwrap(), bytes);
            match fault {
                "same length" => std::fs::write(&blob, vec![b'X'; bytes.len()]).unwrap(),
                "missing" => std::fs::remove_file(&blob).unwrap(),
                "projection" => change_projection(&destination, "persistent native mismatch"),
                _ => (),
            }
            release.send(()).unwrap();
            let result = importing.await.unwrap();
            if fault == "healthy" {
                assert_eq!(result.exit_code, 0, "{}", result.detail);
                assert!(source.join(".orch-project").exists());
            } else {
                assert_eq!(result.exit_code, 1, "{}", result.detail);
                assert!(result.unfinished);
                assert!(
                    result
                        .detail
                        .starts_with("completion durable; destination failed its integrity check"),
                    "{}",
                    result.detail
                );
                assert!(!source.join(".orch-project").exists());
                // The completion marker remains durable, so persistent damage
                // also refuses the shared cold publication check.
                let project = paths::default_name(&source).unwrap();
                let guard = orch_infra::data_dir::ImportGuard::acquire(&destination).unwrap();
                assert!(
                    orch_infra::import::completion::read_completion(
                        &destination,
                        &project,
                        root.path()
                    )
                    .unwrap()
                    .is_some()
                );
                assert!(
                    orch_infra::import::completion::verify_completion(
                        &destination,
                        &project,
                        &Budget::new(Default::default())
                    )
                    .is_err()
                );
                std::fs::write(&blob, bytes).unwrap();
                if fault == "projection" {
                    change_projection(&destination, "synthetic");
                }
                assert!(
                    orch_infra::import::completion::verify_completion(
                        &destination,
                        &project,
                        &Budget::new(Default::default())
                    )
                    .is_ok()
                );
                drop(guard);
            }
        }
    }

    #[tokio::test]
    async fn cancelled_native_validation_retains_exclusion_until_worker_exit() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        std::fs::create_dir_all(source.join(".orchestry")).unwrap();
        let tmp = root.path().join("tmp");
        std::fs::create_dir(&tmp).unwrap();
        let destination = root.path().join("destination");
        let request = || ImportRequest {
            source: source.clone(),
            data_home: root.path().join("home"),
            data_dir: Some(destination.clone()),
            tmp_dir: tmp.clone(),
            socket: None,
            dry_run: false,
            resume: true,
            confirm_preapproval: false,
            assume_stopped: vec![],
            memory_limit: None,
        };
        assert_eq!(
            import_offline(request(), Arc::new(AtomicBool::new(false)))
                .await
                .exit_code,
            0
        );
        std::fs::remove_file(source.join(".orch-project")).unwrap();
        let (entered, observed) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        *VERIFY_PAUSE.lock().unwrap() = Some(CompletionPause {
            destination: destination.clone(),
            entered,
            release: wait,
        });
        let cancel = Arc::new(AtomicBool::new(false));
        let running = tokio::spawn(import_offline(request(), cancel.clone()));
        tokio::time::timeout(std::time::Duration::from_secs(10), observed)
            .await
            .unwrap()
            .unwrap();
        cancel.store(true, Ordering::Relaxed);
        assert!(ImportGuard::acquire(&destination).is_err());
        assert!(!source.join(".orch-project").exists());
        release.send(()).unwrap();
        let result = running.await.unwrap();
        assert_eq!(result.exit_code, 1, "{}", result.detail);
        assert!(!source.join(".orch-project").exists());
        drop(ImportGuard::acquire(&destination).unwrap());
        assert_eq!(
            import_offline(request(), Arc::new(AtomicBool::new(false)))
                .await
                .exit_code,
            0
        );
    }

    /// A test's action at a named point of one invocation: it may latch a failure on
    /// the ledger or hand back charges that the facade holds past the point.
    type StageHook = Box<dyn FnMut(&str, &Budget) -> Vec<Reservation> + Send>;
    static STAGES: std::sync::Mutex<Vec<(PathBuf, StageHook)>> = std::sync::Mutex::new(Vec::new());

    pub(super) fn stage(
        destination: &Path,
        point: &'static str,
        budget: &Budget,
    ) -> Vec<Reservation> {
        let mut hooks = STAGES.lock().unwrap();
        match hooks.iter_mut().find(|(path, _)| path == destination) {
            Some((_, hook)) => hook(point, budget),
            None => Vec::new(),
        }
    }
    /// Remove the hook with the test, even when it fails.
    struct Staged(PathBuf);
    impl Drop for Staged {
        fn drop(&mut self) {
            STAGES.lock().unwrap().retain(|(path, _)| *path != self.0);
        }
    }
    fn staged(destination: PathBuf, hook: StageHook) -> Staged {
        STAGES.lock().unwrap().push((destination.clone(), hook));
        Staged(destination)
    }

    /// Cancel at the existing post-row boundary for the joined import proof.
    /// The destination-keyed hook is removed when the invocation finishes.
    pub(crate) async fn stop_after_import_rows(
        request: ImportRequest,
        cancel: Arc<AtomicBool>,
    ) -> ImportOutcome {
        let destination = request
            .data_dir
            .clone()
            .expect("the joined import proof supplies a private destination");
        let signal = cancel.clone();
        let _hook = staged(
            destination,
            Box::new(move |point, _| {
                if point == "rows_imported" {
                    signal.store(true, Ordering::Relaxed);
                }
                Vec::new()
            }),
        );
        Box::pin(import_offline(request, cancel)).await
    }

    #[tokio::test]
    async fn aborted_completion_caller_keeps_destination_locked_until_read_exits() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        std::fs::create_dir_all(source.join(".orchestry")).unwrap();
        let tmp = root.path().join("tmp");
        std::fs::create_dir(&tmp).unwrap();
        let destination = root.path().join("destination");
        let request = || ImportRequest {
            source: source.clone(),
            data_home: root.path().join("home"),
            data_dir: Some(destination.clone()),
            tmp_dir: tmp.clone(),
            socket: None,
            dry_run: true,
            resume: false,
            confirm_preapproval: false,
            memory_limit: None,
            assume_stopped: Vec::new(),
        };
        let mut initial = request();
        initial.dry_run = false;
        assert_eq!(
            import_offline(initial, Arc::new(AtomicBool::new(false)))
                .await
                .exit_code,
            0
        );
        let (entered, observed) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        *COMPLETION_PAUSE.lock().unwrap() = Some(CompletionPause {
            destination: destination.clone(),
            entered,
            release: wait,
        });
        let replay = request();
        // Abort the owned worker directly to model runtime shutdown; dropping
        // import_offline alone already leaves that worker draining.
        let candidates = std::array::from_fn(|_| replay.tmp_dir.clone());
        let task = tokio::spawn(execute(
            replay,
            Arc::new(AtomicBool::new(false)),
            candidates,
            None,
        ));
        tokio::time::timeout(std::time::Duration::from_secs(5), observed)
            .await
            .unwrap()
            .unwrap();
        task.abort();
        assert!(matches!(task.await, Err(error) if error.is_cancelled()));
        let held = ImportGuard::acquire(&destination).is_err();
        release.send(()).unwrap();
        assert!(
            held,
            "aborting the caller must not release a running read's lock"
        );
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Ok(guard) = ImportGuard::acquire(&destination) {
                    drop(guard);
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }

    /// One task and a run's event file, in a private temporary directory.
    fn ledger_source(root: &Path, events: usize) -> PathBuf {
        let source = root.join("source");
        std::fs::create_dir_all(source.join(".orchestry/tasks")).unwrap();
        std::fs::create_dir_all(source.join(".orchestry/runs")).unwrap();
        std::fs::write(source.join(".orchestry/tasks/alpha.yml"), "id: alpha\ntitle: synthetic\ndescription: source file\nstatus: todo\npriority: 1\ncreated_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\nattempts: 0\nmax_attempts: 3\n").unwrap();
        std::fs::write(
            source.join(".orchestry/tasks/_index.json"),
            r#"[{"id":"alpha"}]"#,
        )
        .unwrap();
        let line = "{\"timestamp\":\"2025-01-01T00:00:00.000Z\",\"type\":\"done\",\"data\":{\"k\":[1,2,3]}}\n";
        std::fs::write(
            source.join(".orchestry/runs/run_a.jsonl"),
            line.repeat(events),
        )
        .unwrap();
        std::fs::create_dir(root.join("tmp")).unwrap();
        source
    }
    fn ledger_request(
        root: &Path,
        source: &Path,
        limit: Option<&str>,
        dry_run: bool,
        resume: bool,
    ) -> ImportRequest {
        ImportRequest {
            source: source.to_owned(),
            data_home: root.join("unused"),
            data_dir: Some(root.join("destination")),
            tmp_dir: root.join("tmp"),
            socket: None,
            dry_run,
            resume,
            confirm_preapproval: false,
            memory_limit: limit.map(str::to_owned),
            assume_stopped: vec![],
        }
    }
    fn refusal_of(result: &ImportOutcome) -> serde_json::Value {
        let report: serde_json::Value = serde_json::from_str(&result.report_json).unwrap();
        report
            .get("memory_budget")
            .cloned()
            .expect("a memory refusal")
    }
    fn has_refusal(result: &ImportOutcome) -> bool {
        serde_json::from_str::<serde_json::Value>(&result.report_json)
            .is_ok_and(|report| report.get("memory_budget").is_some())
    }
    async fn run(request: ImportRequest) -> ImportOutcome {
        import_offline(request, Arc::new(AtomicBool::new(false))).await
    }

    #[tokio::test]
    async fn import_scratch_falls_through_a_missing_or_protected_preferred_directory() {
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 1);
        write_run(&source, "run_a", "run_a", 5);
        let alias = root.path().join("source-alias");
        std::os::unix::fs::symlink(&source, &alias).unwrap();

        for preferred in [root.path().join("missing"), alias] {
            let mut request = ledger_request(root.path(), &source, None, true, false);
            request.tmp_dir = preferred.clone();
            let candidates = [
                preferred,
                root.path().join("also-missing"),
                root.path().join("tmp"),
            ];
            let result = execute(request, Arc::new(AtomicBool::new(false)), candidates, None).await;
            assert_eq!(result.exit_code, 0, "{}", result.detail);
            assert_eq!(
                std::fs::read_dir(root.path().join("tmp")).unwrap().count(),
                0
            );
        }

        assert!(!root.path().join("destination").exists());
        assert!(!root.path().join("unused").exists());
        assert!(!source.join(".orch-project").exists());
    }

    #[tokio::test]
    async fn import_scratch_exhaustion_refuses_before_writing_and_redacts_the_cause() {
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 1);
        write_run(&source, "run_a", "run_a", 5);
        let file = root.path().join("synthetic-private-scratch-name");
        std::fs::write(&file, "synthetic-private-scratch-bytes").unwrap();
        let home = root.path().join("unused");
        std::fs::create_dir(&home).unwrap();
        let home_alias = root.path().join("home-alias");
        std::os::unix::fs::symlink(&home, &home_alias).unwrap();

        for dry_run in [true, false] {
            let mut request = ledger_request(root.path(), &source, None, dry_run, false);
            request.tmp_dir = file.clone();
            let candidates = [file.clone(), source.clone(), home_alias.clone()];
            let result = execute(request, Arc::new(AtomicBool::new(false)), candidates, None).await;

            assert_eq!(result.exit_code, 2);
            assert_eq!(
                result.detail,
                "cannot create import planner scratch (cannot open an anonymous file: not a directory); no import batches admitted"
            );
            assert!(!result.report_json.contains("synthetic-private-scratch"));
            assert_eq!(result.imported, 0);
            assert!(!result.unfinished);
            assert!(!root.path().join("destination").exists());
            assert_eq!(std::fs::read_dir(&home).unwrap().count(), 0);
            assert!(!source.join(".orch-project").exists());
        }
    }

    #[tokio::test]
    async fn an_invalid_memory_limit_is_exit_2_before_any_access() {
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 1);
        for bad in [
            "",
            "0",
            "00",
            "+1",
            "-1",
            " 1",
            "1 ",
            "1_000",
            "1GB",
            "1.5",
            "1e9",
            "0x10",
            "9223372036854775808",
            "18446744073709551616",
        ] {
            let result = run(ledger_request(
                root.path(),
                &source,
                Some(bad),
                false,
                false,
            ))
            .await;
            assert_eq!(result.exit_code, 2, "{bad:?}");
            assert!(
                result.detail.starts_with("invalid --memory-limit-bytes"),
                "{bad:?}"
            );
            assert!(!has_refusal(&result), "{bad:?}");
            assert!(!root.path().join("destination").exists(), "{bad:?}");
        }
        // The endpoints of the range are valid; this one only fails later for being small.
        let result = run(ledger_request(root.path(), &source, Some("1"), true, false)).await;
        assert_eq!(refusal_of(&result)["limit"], 1);
        let result = run(ledger_request(
            root.path(),
            &source,
            Some("9223372036854775807"),
            true,
            false,
        ))
        .await;
        assert_eq!(result.exit_code, 0, "{}", result.detail);
        assert!(!has_refusal(&result));
    }

    #[tokio::test]
    async fn dry_run_admits_storage_workers_even_without_a_native_json_row() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("tmp")).unwrap();
        let source = root.path().join("source");
        let templates = source.join(".orchestry/templates");
        std::fs::create_dir_all(&templates).unwrap();
        std::fs::write(templates.join("probe.md"), "synthetic template").unwrap();
        let mut refusals = Vec::new();
        for dry in [true, false] {
            let request = ledger_request(root.path(), &source, Some("402653184"), dry, false);
            let destination = request.data_dir.clone();
            let result = run(request).await;
            assert_eq!(result.exit_code, 2, "{}", result.detail);
            assert!(!result.unfinished);
            assert_eq!(result.imported, 0);
            if let Some(destination) = destination {
                assert!(!destination.exists());
            }
            assert!(!root.path().join("unused").exists());
            let refusal = refusal_of(&result);
            assert_eq!(refusal["phase"], "pre_write");
            refusals.push(refusal);
        }
        assert_eq!(refusals[0], refusals[1]);
    }

    #[tokio::test]
    async fn dry_run_admits_migration_startup_before_creating_a_destination() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("tmp")).unwrap();
        let source = root.path().join("source");
        let templates = source.join(".orchestry/templates");
        std::fs::create_dir_all(&templates).unwrap();
        std::fs::write(templates.join("probe.md"), "synthetic template").unwrap();
        // The worker and row-load admission fits here, but the shipped migration
        // construction envelope does not. Neither mode may create a destination.
        let mut refusals = Vec::new();
        for dry in [true, false] {
            let request = ledger_request(root.path(), &source, Some("404429824"), dry, false);
            let destination = request.data_dir.clone();
            let result = run(request).await;
            assert_eq!(result.exit_code, 2, "dry={dry}: {}", result.detail);
            assert!(!result.unfinished);
            assert_eq!(result.imported, 0);
            if let Some(destination) = destination {
                assert!(!destination.exists());
            }
            assert!(!root.path().join("unused").exists());
            let refusal = refusal_of(&result);
            assert_eq!(refusal["phase"], "pre_write");
            refusals.push(refusal);
        }
        assert_eq!(refusals[0], refusals[1]);
    }

    #[tokio::test]
    async fn dry_run_admits_completion_snapshot_before_creating_a_destination() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("tmp")).unwrap();
        let source = root.path().join("source");
        let templates = source.join(".orchestry/templates");
        std::fs::create_dir_all(&templates).unwrap();
        std::fs::write(templates.join("probe.md"), "synthetic template").unwrap();
        // Startup fits here, but the completion owner's fixed snapshot working
        // set does not. Neither mode may create a destination.
        let mut refusals = Vec::new();
        for dry in [true, false] {
            let request = ledger_request(root.path(), &source, Some("406000000"), dry, false);
            let destination = request.data_dir.clone();
            let result = run(request).await;
            assert_eq!(result.exit_code, 2, "dry={dry}: {}", result.detail);
            assert!(!result.unfinished);
            assert_eq!(result.imported, 0);
            if let Some(destination) = destination {
                assert!(!destination.exists());
            }
            assert!(!root.path().join("unused").exists());
            let refusal = refusal_of(&result);
            assert_eq!(refusal["phase"], "pre_write");
            refusals.push(refusal);
        }
        assert_eq!(refusals[0], refusals[1]);
    }

    #[tokio::test]
    async fn dry_run_admits_physical_hydration_before_creating_a_destination() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("tmp")).unwrap();
        let source = root.path().join("source");
        let state = source.join(".orchestry");
        std::fs::create_dir_all(state.join("templates")).unwrap();
        std::fs::create_dir_all(state.join("context")).unwrap();
        std::fs::write(state.join("templates/probe.md"), "synthetic template").unwrap();
        std::fs::write(
            state.join("context/a.json"),
            serde_json::to_vec(&serde_json::json!({
                "key": "a", "value": "x".repeat(8 * 1024 * 1024),
                "created_at": "2025-01-01T00:00:00.000Z",
                "updated_at": "2025-01-01T00:00:00.000Z"
            }))
            .unwrap(),
        )
        .unwrap();
        let mut refusals = Vec::new();
        for dry in [true, false] {
            let result = run(ledger_request(root.path(), &source, None, dry, false)).await;
            assert_eq!(result.exit_code, 2, "dry={dry}: {}", result.detail);
            assert!(!result.unfinished);
            assert_eq!(result.imported, 0);
            assert!(!root.path().join("unused").exists());
            let refusal = refusal_of(&result);
            assert_eq!(refusal["phase"], "pre_write");
            refusals.push(refusal);
        }
        assert_eq!(refusals[0], refusals[1]);
    }

    #[tokio::test]
    async fn a_limit_below_the_fixed_reserve_is_refused_first_in_every_mode() {
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 1);
        let reserve = preflight::TERMINAL_RESERVE_BYTES;
        for (dry_run, resume) in [(true, false), (false, false), (false, true)] {
            let limit = (reserve - 1).to_string();
            let result = run(ledger_request(
                root.path(),
                &source,
                Some(&limit),
                dry_run,
                resume,
            ))
            .await;
            assert_eq!(result.exit_code, 2, "{dry_run} {resume}: {}", result.detail);
            assert_eq!(result.report_json.matches("memory_budget").count(), 1);
            assert!(!result.unfinished && result.imported == 0);
            let refusal = refusal_of(&result);
            assert_eq!(
                refusal,
                serde_json::json!({
                    "limit": reserve - 1, "observed": reserve.to_string(),
                    "mechanism": "fixed", "phase": "pre_write", "path": "",
                })
            );
            assert!(!root.path().join("destination").exists());
        }
    }

    #[tokio::test]
    async fn a_dry_run_and_an_import_refuse_before_any_write_when_an_event_cannot_be_admitted() {
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 3);
        // The fixed reserve and the rendered report (with its spare room) fit; the first
        // event file's buffers (about 140 KB) do not.
        let limit =
            (preflight::TERMINAL_RESERVE_BYTES + u64::try_from(REFUSAL_SPARE).unwrap() + 20_000)
                .to_string();
        for dry_run in [true, false] {
            let result = run(ledger_request(
                root.path(),
                &source,
                Some(&limit),
                dry_run,
                false,
            ))
            .await;
            assert_eq!(result.exit_code, 2, "{dry_run}: {}", result.detail);
            assert!(!result.unfinished);
            let refusal = refusal_of(&result);
            assert_eq!(refusal["mechanism"], "orch");
            assert_eq!(refusal["phase"], "pre_write");
            assert_eq!(refusal["path"], ".orchestry/runs/run_a.jsonl");
            assert_eq!(refusal["limit"], limit.parse::<u64>().unwrap());
            assert!(
                refusal["observed"]
                    .as_str()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap()
                    > 0
            );
            let report: serde_json::Value = serde_json::from_str(&result.report_json).unwrap();
            let finding = &report["refusals"]["listed"][0];
            assert_eq!(finding["rule"], "memory_budget");
            assert_eq!(finding["phase"], "pre_write");
            assert_ne!(finding["rule"], "event_readback");
            assert!(
                !root.path().join("destination").exists(),
                "nothing was written"
            );
        }
    }

    /// The invocation's ledger as a hook saw it, kept to be read once the outcome is
    /// back: a clone shares the invocation's accounting.
    type SeenLedger = Arc<std::sync::Mutex<Option<Budget>>>;
    fn capturing(seen: SeenLedger, mut inner: Option<StageHook>) -> StageHook {
        Box::new(move |at, budget| {
            *seen.lock().unwrap() = Some(budget.clone());
            inner
                .as_mut()
                .map_or_else(Vec::new, |hook| hook(at, budget))
        })
    }
    fn ledger_of(seen: &SeenLedger) -> Budget {
        seen.lock().unwrap().clone().expect("the hook ran")
    }

    /// `ledger_source` plus `ordinary` run files whose stems fall outside the id
    /// alphabet: each is an ordinary refusal that costs no read, so the capped list
    /// fills before the ledger refuses the one valid event file.
    fn ordinary_refusals_source(root: &Path, ordinary: usize) -> PathBuf {
        let source = ledger_source(root, 2);
        for n in 0..ordinary {
            std::fs::write(
                source
                    .join(".orchestry/runs")
                    .join(format!("run_ {n:04}.jsonl")),
                "",
            )
            .unwrap();
        }
        source
    }
    /// The tightest limit at which the check of `source` still ends on the ledger: one
    /// byte below the smallest limit that completes it. It is searched on the library's
    /// own record of the refusal, which does not depend on the facade mapping under test,
    /// with the terminal reserve held as the invocation holds it. The refusal then lies
    /// after every ordinary finding was listed.
    async fn tightest_refusing_limit(source: &Path) -> u64 {
        let source = source.canonicalize().unwrap();
        let probe = |limit: u64| {
            let source = source.clone();
            async move {
                let budget = Budget::new(limit.to_string().parse::<MemoryLimit>().unwrap());
                let _terminal = budget
                    .reserve(Mechanism::Fixed, preflight::TERMINAL_RESERVE_BYTES)
                    .unwrap();
                match preflight::prepare_offline(
                    source,
                    preflight::Options::new(budget.clone()),
                    Arc::new(preflight::SystemProbe),
                )
                .await
                {
                    Ok(prepared) => prepared.report.memory_refusal().is_some(),
                    Err(preflight::PreflightError::Memory(_)) => true,
                    Err(error) => panic!("{error}"),
                }
            }
        };
        let mut refusing =
            preflight::TERMINAL_RESERVE_BYTES + u64::try_from(REFUSAL_SPARE).unwrap() + 20_000;
        let mut passing = 64 * 1024 * 1024;
        assert!(probe(refusing).await && !probe(passing).await);
        while passing - refusing > 1 {
            let middle = refusing + (passing - refusing) / 2;
            if probe(middle).await {
                refusing = middle;
            } else {
                passing = middle;
            }
        }
        refusing
    }
    fn listed_rules(result: &ImportOutcome) -> Vec<String> {
        let report: serde_json::Value = serde_json::from_str(&result.report_json).unwrap();
        report["refusals"]["listed"]
            .as_array()
            .unwrap()
            .iter()
            .map(|finding| finding["rule"].as_str().unwrap().to_owned())
            .collect()
    }
    fn omitted_refusals(result: &ImportOutcome) -> u64 {
        let report: serde_json::Value = serde_json::from_str(&result.report_json).unwrap();
        report["refusals"]["more"].as_u64().unwrap()
    }

    /// E26 through the consuming facade: the terminal memory refusal reaches the outcome
    /// whether or not earlier findings filled the report's capped list. The library test
    /// of the retained finding does not pass through this mapping.
    #[tokio::test]
    async fn a_terminal_refusal_after_a_full_list_reaches_the_outcome_exactly_as_after_a_short_one()
    {
        const ORDINARY: usize = preflight::REPORT_LIMIT + 7;
        for (ordinary, full) in [(3, false), (ORDINARY, true)] {
            let root = tempfile::tempdir().unwrap();
            let source = ordinary_refusals_source(root.path(), ordinary);
            let dest = root.path().join("destination");
            let tight = tightest_refusing_limit(&source).await;
            for dry_run in [true, false] {
                let seen = SeenLedger::default();
                let result = {
                    let _hook = staged(dest.clone(), capturing(seen.clone(), None));
                    run(ledger_request(
                        root.path(),
                        &source,
                        Some(&tight.to_string()),
                        dry_run,
                        false,
                    ))
                    .await
                };
                let context = format!("{ordinary} ordinary, dry run {dry_run}: {}", result.detail);
                // Before any write: exit 2, the E26 guidance, the destination never made.
                assert_eq!(result.exit_code, 2, "{context}");
                assert!(!result.unfinished && result.imported == 0, "{context}");
                assert_eq!(result.detail, PRE_WRITE_MEMORY, "{context}");
                assert!(!dest.exists(), "{context}");
                // The members of the signed diagnostic are the ledger's first failure.
                let ledger = ledger_of(&seen);
                let failure = ledger.failure().expect("the ledger latched its refusal");
                let refusal = refusal_of(&result);
                assert_eq!(refusal["limit"], tight, "{context}");
                assert_eq!(refusal["limit"], failure.limit, "{context}");
                assert_eq!(
                    refusal["observed"],
                    failure.observed.unwrap().to_string(),
                    "{context}"
                );
                assert_eq!(refusal["mechanism"], "orch", "{context}");
                assert_eq!(refusal["phase"], "pre_write", "{context}");
                assert!(
                    refusal["path"]
                        .as_str()
                        .unwrap()
                        .starts_with(".orchestry/runs/run_"),
                    "{context}: {refusal}"
                );
                // The report keeps its ordinary lists: order, cap and the count of the rest.
                let rules = listed_rules(&result);
                if full {
                    assert_eq!(rules.len(), preflight::REPORT_LIMIT, "{context}");
                    assert!(rules.iter().all(|rule| rule == "id"), "{context}");
                    assert_eq!(omitted_refusals(&result), 8, "{context}");
                } else {
                    assert_eq!(rules.len(), ordinary + 1, "{context}");
                    assert_eq!(rules.last().unwrap(), "memory_budget", "{context}");
                    assert_eq!(omitted_refusals(&result), 0, "{context}");
                }
                // The ledger is whole again: nothing the refused check held outlives it.
                assert_eq!(
                    ledger.remaining().unwrap(),
                    ledger.limit().bytes(),
                    "{context}"
                );
            }
            // Control, no memory refusal: one byte more completes the check, so the
            // ordinary refusals alone stop the import and no `memory_budget` is added.
            let result = run(ledger_request(
                root.path(),
                &source,
                Some(&(tight + 1).to_string()),
                false,
                false,
            ))
            .await;
            assert_eq!(result.exit_code, 2, "{}", result.detail);
            assert_eq!(result.detail, "source refused; no import batches admitted");
            assert!(!has_refusal(&result));
            assert_eq!(
                listed_rules(&result).len(),
                ordinary.min(preflight::REPORT_LIMIT)
            );
            assert!(!dest.exists());
        }
    }

    /// M2: the ledger refuses the first native row's read or decode after the check
    /// passed and before the destination is touched. The outcome keeps the signed fields
    /// and guidance, for a fresh import and for a resume; a source that really changed
    /// stays an ordinary refusal.
    // Earlier fixed small limits now deliberately refuse in the pre-write
    // prediction. To exercise a shortage after schema writes, let that admission
    // finish and inject competing custody at the event validation boundary.
    async fn unfinished_event_prefix(root: &Path, source: &Path, resume: bool) -> ImportOutcome {
        let _hook = staged(
            root.join("destination"),
            leave_at("event_validation", 1_000_000),
        );
        run(ledger_request(
            root,
            source,
            Some("900000000"),
            false,
            resume,
        ))
        .await
    }

    #[tokio::test]
    async fn a_refused_first_native_load_is_a_pre_write_resource_refusal_fresh_and_resumed() {
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 3);
        let dest = root.path().join("destination");
        let default = MemoryLimit::DEFAULT.bytes();
        let assert_refusal = |result: &ImportOutcome, ledger: &Budget, what: &str, kept: bool| {
            assert_eq!(result.exit_code, 2, "{what}: {}", result.detail);
            assert_eq!(result.unfinished, kept, "{what}");
            assert_eq!(result.imported, 0, "{what}");
            assert_eq!(result.detail, PRE_WRITE_MEMORY, "{what}");
            let failure = ledger.failure().expect("the ledger latched its refusal");
            let refusal = refusal_of(result);
            assert_eq!(refusal["limit"], default, "{what}");
            assert_eq!(
                refusal["observed"],
                failure.observed.unwrap().to_string(),
                "{what}"
            );
            assert_eq!(refusal["mechanism"], "orch", "{what}");
            assert_eq!(refusal["phase"], "pre_write", "{what}");
            // The source report is kept and the refusal joins it.
            let report: serde_json::Value = serde_json::from_str(&result.report_json).unwrap();
            assert!(
                report["counts"]["run_event_files"].as_u64().unwrap() >= 1,
                "{what}"
            );
            // Everything is released but SQLite's invocation-wide heap of 128 MiB, retained by
            // design (`Budget::sqlite_heap`).
            assert_eq!(
                ledger.remaining().unwrap(),
                default - 128 * 1024 * 1024,
                "{what}: released"
            );
        };

        // Fresh: the destination is never made.
        let seen = SeenLedger::default();
        let fresh = {
            let _hook = staged(
                dest.clone(),
                capturing(seen.clone(), Some(leave_at("first_row", 1))),
            );
            run(ledger_request(root.path(), &source, None, false, false)).await
        };
        assert_refusal(&fresh, &ledger_of(&seen), "fresh", false);
        assert!(!dest.exists(), "a fresh destination stays absent");

        // Resume: leave a prefix, refuse the first load again, and every byte stays.
        let first = unfinished_event_prefix(root.path(), &source, false).await;
        assert_eq!(first.exit_code, 1, "{}", first.detail);
        let before = fingerprint(&dest);
        let seen = SeenLedger::default();
        let resumed = {
            let _hook = staged(
                dest.clone(),
                capturing(seen.clone(), Some(leave_at("first_row", 1))),
            );
            run(ledger_request(root.path(), &source, None, false, true)).await
        };
        assert_refusal(&resumed, &ledger_of(&seen), "resume", true);
        assert_eq!(
            fingerprint(&dest),
            before,
            "the retained destination is unchanged"
        );

        // A failure latched where it happened outranks the generic text of a load that
        // failed as a source error; without it the same change stays an ordinary refusal.
        let task_path = source.join(".orchestry/tasks/alpha.yml");
        let original = std::fs::read(&task_path).unwrap();
        let touch = |latch: bool| -> StageHook {
            let task = task_path.clone();
            Box::new(move |at, budget| {
                if at == "first_row" {
                    if latch {
                        budget.opaque_heap_failure();
                    }
                    let mut text = std::fs::read(&task).unwrap();
                    text.extend_from_slice(b"# changed\n");
                    std::fs::write(&task, text).unwrap();
                }
                Vec::new()
            })
        };
        let latched = {
            let _hook = staged(dest.clone(), touch(true));
            run(ledger_request(root.path(), &source, None, false, true)).await
        };
        assert_eq!(latched.exit_code, 2, "{}", latched.detail);
        assert_eq!(refusal_of(&latched)["mechanism"], "sqlite_heap");
        assert_eq!(refusal_of(&latched)["phase"], "pre_write");
        assert_eq!(latched.detail, PRE_WRITE_MEMORY);
        assert!(latched.unfinished);
        assert_eq!(fingerprint(&dest), before);
        std::fs::write(&task_path, &original).unwrap();
        let changed = {
            let _hook = staged(dest.clone(), touch(false));
            run(ledger_request(root.path(), &source, None, false, true)).await
        };
        assert!(!has_refusal(&changed), "{}", changed.report_json);
        // [#758] Only the memory refusal reports the prefix; a source refusal is as before.
        assert!(!changed.unfinished);
        assert!(
            changed.detail.contains("source changed"),
            "{}",
            changed.detail
        );
        assert_eq!(fingerprint(&dest), before);

        // Control, no refusal: the same resume finishes.
        std::fs::write(&task_path, &original).unwrap();
        let done = run(ledger_request(root.path(), &source, None, false, true)).await;
        assert_eq!(done.exit_code, 0, "{}", done.detail);
    }

    #[tokio::test]
    async fn exhaustion_after_writes_exits_1_leaves_a_resumable_import_and_a_larger_limit_finishes()
    {
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 3);
        // Admission fits, then competing custody leaves too little room for
        // event validation after the schema has been written.
        let first = unfinished_event_prefix(root.path(), &source, false).await;
        assert_eq!(first.exit_code, 1, "{}", first.detail);
        assert!(first.unfinished);
        let refusal = refusal_of(&first);
        // The source report is kept and the refusal joins it; neither replaces the other.
        let report: serde_json::Value = serde_json::from_str(&first.report_json).unwrap();
        assert!(report["counts"]["run_event_files"].as_u64().unwrap() >= 1);
        assert_eq!(refusal["phase"], "post_write");
        assert_eq!(refusal["mechanism"], "orch");
        assert_eq!(refusal["path"], ".orchestry/runs/run_a.jsonl");
        assert!(
            first
                .detail
                .contains("resume with a larger --memory-limit-bytes")
        );
        assert!(root.path().join("destination").exists());
        // The same selected limit and competing custody refuse a resume again. This invocation
        // has changed no destination table or row by then, so the phase is pre_write
        // (exit 2) although the retained prefix was written by the first one.
        let before = fingerprint(&root.path().join("destination"));
        let again = unfinished_event_prefix(root.path(), &source, true).await;
        assert_eq!(again.exit_code, 2, "{}", again.detail);
        assert_eq!(refusal_of(&again)["phase"], "pre_write");
        assert_eq!(refusal_of(&again)["path"], ".orchestry/runs/run_a.jsonl");
        assert!(again.detail.contains("raise --memory-limit-bytes"));
        assert_eq!(fingerprint(&root.path().join("destination")), before);
        // A resume whose limit cannot hold SQLite's allowances is refused before it
        // writes or opens anything, and the prefix is still there for the next one.
        let starved = run(ledger_request(
            root.path(),
            &source,
            Some(&below_sqlite_limit()),
            false,
            true,
        ))
        .await;
        assert_eq!(starved.exit_code, 2, "{}", starved.detail);
        assert_eq!(refusal_of(&starved)["phase"], "pre_write");
        assert_eq!(refusal_of(&starved)["mechanism"], "log");
        // A resume does not remember the low limit: the default finishes it.
        let done = run(ledger_request(root.path(), &source, None, false, true)).await;
        assert_eq!(done.exit_code, 0, "{}", done.detail);
        assert!(!done.unfinished && !has_refusal(&done));
    }

    /// The selected limit also governs the Task working set. A limit that holds
    /// SQLite, the storage workers and the preflight but not one large Task's
    /// source, compiled plan and codec overlap refuses that Task, says so, and
    /// leaves the import resumable.
    #[tokio::test]
    async fn exhaustion_at_a_task_stage_exits_1_and_a_larger_limit_resumes() {
        // 22 MB admits the Task's envelope (about 8.5 MB) but not reading and decoding
        // it, which is charged before the first byte is read: the load's working set
        // and the row's custody are about 25.5 MB together. Without that charge the
        // Task would be imported.
        let headroom = 22_000_000u64;
        {
            let root = tempfile::tempdir().unwrap();
            let source = ledger_source(root.path(), 0);
            // A Task-only project whose one Task carries 64 KiB of description: its
            // envelope is 128 bytes per serialised byte plus 64 KiB, about 8 MiB.
            std::fs::remove_file(source.join(".orchestry/runs/run_a.jsonl")).unwrap();
            std::fs::write(
            source.join(".orchestry/tasks/alpha.yml"),
            format!(
                "id: alpha\ntitle: synthetic\ndescription: {}\nstatus: todo\npriority: 1\ncreated_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\nattempts: 0\nmax_attempts: 3\n",
                "x".repeat(65_536)
            ),
        )
        .unwrap();
            // Room for the migrations and the preflight (about 1 MB), not for the Task.
            let limit = (preflight::TERMINAL_RESERVE_BYTES
                + sqlite_charge()
                + storage_workers_charge()
                + headroom)
                .to_string();
            let first = {
                // Admission now catches a fixed low selection before writes. Inject
                // the shortage after writes to keep testing rollback and resume.
                let _hook = staged(
                    root.path().join("destination"),
                    leave_at("validation", headroom),
                );
                run(ledger_request(root.path(), &source, None, false, false)).await
            };
            assert_eq!(first.exit_code, 1, "{}", first.detail);
            assert!(first.unfinished);
            let refusal = refusal_of(&first);
            assert_eq!(refusal["phase"], "post_write");
            assert_eq!(refusal["mechanism"], "orch");
            assert!(
                first
                    .detail
                    .contains("resume with a larger --memory-limit-bytes"),
                "{}",
                first.detail
            );
            assert!(root.path().join("destination").exists());
            // The same limit refuses the same Task again. This invocation wrote nothing:
            // the destination's migrations and tables were already current, so the
            // refusal is pre-write (exit 2) and the retained prefix is untouched.
            let again = run(ledger_request(
                root.path(),
                &source,
                Some(&limit),
                false,
                true,
            ))
            .await;
            assert_eq!(again.exit_code, 2, "{}", again.detail);
            assert!(again.unfinished, "{}", again.detail);
            assert_eq!(refusal_of(&again)["phase"], "pre_write");
            assert_eq!(refusal_of(&again)["mechanism"], "orch");
            assert!(root.path().join("destination").exists());
            // A resume does not remember the low limit: the default finishes it.
            let done = run(ledger_request(root.path(), &source, None, false, true)).await;
            assert_eq!(done.exit_code, 0, "{}", done.detail);
            assert!(!done.unfinished && !has_refusal(&done));
        }
    }

    /// The Task's stage envelope is admitted on its own, after the row was loaded and
    /// while it is held, beside the read window its lease charges. The test above
    /// refuses the load; this one leaves the load all it needs and refuses only the
    /// stage, so a stage that stopped charging its envelope or its window would let this
    /// Task through.
    #[tokio::test]
    async fn a_task_stage_envelope_that_does_not_fit_is_refused_and_a_resume_completes() {
        async fn with_room(leave: u64) -> (tempfile::TempDir, PathBuf, ImportOutcome) {
            let root = tempfile::tempdir().unwrap();
            let source = ledger_source(root.path(), 0);
            std::fs::remove_file(source.join(".orchestry/runs/run_a.jsonl")).unwrap();
            let dest = root.path().join("destination");
            let outcome = {
                let _hook = staged(dest, leave_at("task_stage", leave));
                run(ledger_request(root.path(), &source, None, false, false)).await
            };
            (root, source, outcome)
        }
        // The least room the stage needs: bisect the one place the hook acts.
        let window = orch_infra::sqlite::ImportReadWindow::bytes().unwrap();
        let (mut none, mut enough) = (0u64, (64 << 20) + window);
        assert_eq!(with_room(enough).await.2.exit_code, 0);
        while enough - none > 1 {
            let middle = none + (enough - none) / 2;
            if with_room(middle).await.2.exit_code == 0 {
                enough = middle;
            } else {
                none = middle;
            }
        }
        assert!(
            enough > window + 65_536,
            "the envelope is more than its fixed allowance, beside the window"
        );
        let (root, source, refused) = with_room(enough - 1).await;
        assert_eq!(refused.exit_code, 1, "{}", refused.detail);
        assert!(
            refused.unfinished && refused.imported == 0,
            "{}",
            refused.detail
        );
        let refusal = refusal_of(&refused);
        assert_eq!(refusal["phase"], "post_write");
        assert_eq!(refusal["mechanism"], "orch");
        assert!(
            refused
                .detail
                .contains("resume with a larger --memory-limit-bytes")
        );
        // Not the earlier boundary: the first Task was loaded, so only the stage said no.
        assert!(root.path().join("destination").exists());
        let done = run(ledger_request(root.path(), &source, None, false, true)).await;
        assert_eq!(done.exit_code, 0, "{}", done.detail);
        assert!(!done.unfinished && !has_refusal(&done));
    }

    /// The first row is only the gate, and the read window is only a lease's: after the
    /// gate no row is held through the workers, and the row the write loop loads is held
    /// beside no window, so the loop's load and its stage are admitted one at a time.
    #[tokio::test]
    async fn neither_the_gate_row_nor_the_read_window_is_held_outside_its_phase() {
        let _serial = SERIAL.lock().await;
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 0);
        std::fs::remove_file(source.join(".orchestry/runs/run_a.jsonl")).unwrap();
        let used = Arc::new(std::sync::Mutex::new(Vec::<(String, u64)>::new()));
        let sink = used.clone();
        let _hook = staged(
            root.path().join("destination"),
            Box::new(move |at, budget| {
                let held = MemoryLimit::DEFAULT.bytes() - budget.remaining().unwrap();
                sink.lock().unwrap().push((at.to_owned(), held));
                Vec::new()
            }),
        );
        let done = run(ledger_request(root.path(), &source, None, false, false)).await;
        assert_eq!(done.exit_code, 0, "{}", done.detail);
        let at = |point: &str| {
            let seen = used.lock().unwrap();
            seen.iter()
                .find(|(at, _)| at == point)
                .unwrap_or_else(|| panic!("no {point}"))
                .1
        };
        assert_eq!(
            at("workers"),
            at("first_row"),
            "the gate row's custody ended with the gate"
        );
        let window = orch_infra::sqlite::ImportReadWindow::bytes().unwrap();
        assert!(
            at("task_stage") < at("workers") + window,
            "the loaded row waits for its stage beside no read window"
        );
    }

    /// The synthetic sources of the E84 catalogue, as the parts that make them: `task1m`, one
    /// 1 MiB flow Task of about 174,000 scalars; `tasks3k`, 3,000 small Tasks; `run0`, one
    /// Run; `run200`, 200 Runs of 2,000 characters; `state`, a 4 MiB state with retries; and
    /// `config`, a config whose `prompt.template` is a million characters. The completion
    /// hydration of a source with `config` is a million-character config's, which is large
    /// by itself; a Task's row custody is large too, but no row is held while the completion
    /// runs.
    fn config_source(root: &Path, parts: &[&str]) -> PathBuf {
        let source = root.join("source");
        let orch = source.join(".orchestry");
        std::fs::create_dir_all(orch.join("tasks")).unwrap();
        std::fs::create_dir_all(orch.join("runs")).unwrap();
        std::fs::create_dir(root.join("tmp")).unwrap();
        let pad = |mut text: String, to: usize| {
            assert!(text.len() <= to);
            text.push_str(&" ".repeat(to - text.len()));
            text
        };
        let run = |id: &str, prompt: &str| {
            format!(
                r#"{{"id":"run_{id}","task_id":"task_missing","agent_id":"agent_missing","attempt":0,"status":"succeeded","started_at":"opaque","workspace_path":"/never/open","prompt":"{prompt}"}}"#
            )
        };
        for part in parts {
            match *part {
                "task1m" => {
                    let flow = "{id: t1, title: t, description: d, status: todo, priority: 1, created_at: '2025-01-01T00:00:00.000Z', updated_at: '2025-01-01T00:00:00.000Z', attempts: 0, max_attempts: 3, extra: [";
                    let items = vec!["10000"; (1_048_576 - flow.len() - 8) / 6].join(",");
                    std::fs::write(
                        orch.join("tasks/t1.yml"),
                        pad(format!("{flow}{items}]}}\n"), 1_048_576),
                    )
                    .unwrap();
                }
                "tasks3k" => {
                    for i in 0..3000 {
                        std::fs::write(
                            orch.join(format!("tasks/t{i:04}.yml")),
                            format!("{{id: t{i:04}, title: t, description: d, status: todo, priority: 1, created_at: '2025-01-01T00:00:00.000Z', updated_at: '2025-01-01T00:00:00.000Z', attempts: 0, max_attempts: 3}}\n"),
                        )
                        .unwrap();
                    }
                }
                "run0" => {
                    std::fs::write(orch.join("runs/run_empty.json"), run("empty", "")).unwrap()
                }
                "run200" => {
                    for i in 0..200 {
                        std::fs::write(
                            orch.join(format!("runs/run_{i:04}.json")),
                            run(&format!("{i:04}"), &"x".repeat(2000)),
                        )
                        .unwrap();
                    }
                }
                "state" => {
                    let mut state = String::from(
                        r#"{"version":1,"onboardingCompleted":true,"running":{},"claimed":[],"retry_queue":["#,
                    );
                    let mut entries = Vec::new();
                    let mut size = state.len();
                    for i in 0.. {
                        let entry = format!(
                            r#"{{"task_id":"{i:08x}-aaaa-bbbb-cccc-{i:012x}","attempt":1,"due_at":"2026-01-01T00:00:00.000Z","error":"temporary failure"}}"#
                        );
                        if size + entry.len() + 40 > 4_194_304 {
                            break;
                        }
                        size += entry.len() + usize::from(!entries.is_empty());
                        entries.push(entry);
                    }
                    state.push_str(&entries.join(","));
                    state.push_str("]}");
                    std::fs::write(orch.join("state.json"), pad(state, 4_194_304)).unwrap();
                }
                "config" => std::fs::write(
                    orch.join("config.yml"),
                    format!("{{prompt: {{template: {}}}}}\n", "x".repeat(1_000_000)),
                )
                .unwrap(),
                other => panic!("unknown part {other}"),
            }
        }
        source
    }

    /// The mixed source of the E84 catalogue: `task1m+run0+state+config`.
    fn mixed_source(root: &Path) -> PathBuf {
        config_source(root, &["task1m", "run0", "state", "config"])
    }

    /// The parent imported this source at 2 GiB in both modes. Its largest row's custody
    /// belongs to staging, beside the read window; the completion hydration that the
    /// config makes large runs after every row is gone, so the two are never summed.
    #[tokio::test]
    async fn the_largest_row_is_not_charged_beside_the_completion_hydration() {
        let _serial = SERIAL.lock().await;
        let root = tempfile::tempdir().unwrap();
        let source = mixed_source(root.path());
        let two_gib = "2147483648";
        for dry_run in [true, false] {
            let done = run(ledger_request(
                root.path(),
                &source,
                Some(two_gib),
                dry_run,
                false,
            ))
            .await;
            assert_eq!(done.exit_code, 0, "dry {dry_run}: {}", done.detail);
            assert!(!has_refusal(&done), "dry {dry_run}");
            assert_eq!(
                done.imported,
                if dry_run { 0 } else { 20 },
                "dry {dry_run}: {}",
                done.detail
            );
        }
    }

    /// The five config-bearing shapes of the E84 catalogue. The parent refused every one at the
    /// default limit before any write, because the completion hydration of a
    /// million-character config was predicted at nine times its text; the walk reserves
    /// about once. They import at the default in both modes now, and the full import
    /// reads back complete.
    #[tokio::test]
    async fn the_config_bearing_catalogue_imports_at_the_default_limit() {
        let _serial = SERIAL.lock().await;
        for (parts, imported) in [
            (vec!["task1m", "state", "config"], 19),
            (vec!["tasks3k", "config"], 3018),
            (vec!["run0", "state", "config"], 19),
            (vec!["run200", "state", "config"], 218),
            (vec!["task1m", "run0", "state", "config"], 20),
        ] {
            for dry_run in [true, false] {
                let root = tempfile::tempdir().unwrap();
                let source = config_source(root.path(), &parts);
                let done = run(ledger_request(root.path(), &source, None, dry_run, false)).await;
                assert_eq!(
                    done.exit_code, 0,
                    "{parts:?} dry {dry_run}: {}",
                    done.detail
                );
                assert!(!has_refusal(&done), "{parts:?} dry {dry_run}");
                assert_eq!(
                    done.imported,
                    if dry_run { 0 } else { imported },
                    "{parts:?} dry {dry_run}: {}",
                    done.detail
                );
            }
        }
    }

    /// The ledger at each probe of the prediction: the staging envelope is probed beside
    /// the read window and the largest row custody, the completion envelopes beside the
    /// window alone, and the row loads beside neither. A probe that gained or lost a
    /// charge it does not hold in the import fails here, whatever limit it would admit.
    #[tokio::test]
    async fn each_probe_holds_the_window_and_the_row_only_while_they_are_live_together() {
        let _serial = SERIAL.lock().await;
        let root = tempfile::tempdir().unwrap();
        let source = mixed_source(root.path());
        let used = Arc::new(std::sync::Mutex::new(Vec::<(String, u64)>::new()));
        let sink = used.clone();
        let _hook = staged(
            root.path().join("destination"),
            Box::new(move |at, budget| {
                let held = budget.limit().bytes() - budget.remaining().unwrap();
                sink.lock().unwrap().push((at.to_owned(), held));
                Vec::new()
            }),
        );
        let done = run(ledger_request(
            root.path(),
            &source,
            Some("2147483648"),
            true,
            false,
        ))
        .await;
        assert_eq!(done.exit_code, 0, "{}", done.detail);
        let at = |point: &str| {
            let seen = used.lock().unwrap();
            seen.iter()
                .find(|(at, _)| at == point)
                .unwrap_or_else(|| panic!("no {point}"))
                .1
        };
        let window = orch_infra::sqlite::ImportReadWindow::bytes().unwrap();
        let (staging, completion, rows) =
            (at("staging_probe"), at("completion_probe"), at("row_probe"));
        assert!(
            staging > completion + (1 << 20),
            "a staged row is held beside the window: {staging} against {completion}"
        );
        assert_eq!(
            completion,
            rows + window,
            "completion is probed beside the window, and the row loads beside neither"
        );
    }

    /// The prediction is no looser than the import: the least limit a dry run admits, to
    /// 64 MiB, also admits the full import, and 64 MiB less refuses before any write.
    /// Dropping the row from the completion probe must not drop it from staging.
    #[tokio::test]
    async fn the_least_dry_limit_of_the_mixed_source_admits_the_full_import() {
        let _serial = SERIAL.lock().await;
        let root = tempfile::tempdir().unwrap();
        let source = mixed_source(root.path());
        let dry = |limit: u64| {
            let request =
                ledger_request(root.path(), &source, Some(&limit.to_string()), true, false);
            async move { run(request).await }
        };
        let step = 64u64 << 20;
        let (mut refused, mut admitted) = (512 << 20, 1024 << 20);
        assert_eq!(dry(refused).await.exit_code, 2);
        assert_eq!(dry(admitted).await.exit_code, 0);
        while admitted - refused > step {
            let middle = refused + (admitted - refused) / 2;
            if dry(middle).await.exit_code == 0 {
                admitted = middle;
            } else {
                refused = middle;
            }
        }
        let below = dry(refused).await;
        assert_eq!(below.exit_code, 2, "{}", below.detail);
        assert_eq!(below.detail, PRE_WRITE_MEMORY);
        assert!(!root.path().join("destination").exists());
        let full = run(ledger_request(
            root.path(),
            &source,
            Some(&admitted.to_string()),
            false,
            false,
        ))
        .await;
        assert_eq!(full.exit_code, 0, "{}", full.detail);
        assert_eq!(full.imported, 20, "{}", full.detail);
    }

    /// What one SQLite context takes from a ledger: its fixed record, the write-ahead-log
    /// allowance and the heap, as the ledger itself reports it.
    fn sqlite_charge() -> u64 {
        let budget = Budget::new(MemoryLimit::DEFAULT);
        let before = budget.remaining().unwrap();
        let _memory = SqliteMemory::new(budget.clone()).unwrap();
        before - budget.remaining().unwrap()
    }
    /// What the storage workers take: a stack and a mailbox for each of the default
    /// four readers, the owner and the writer.
    fn storage_workers_charge() -> u64 {
        let options = StorageOptions::default();
        (u64::try_from(options.read_connections).unwrap() + 2) * (8 * 1024 * 1024 + 65_536)
    }
    /// A selection that holds the fixed report reserve and the rendered report but not
    /// the write-ahead-log allowance: far below SQLite's needs, far above 1 byte.
    fn below_sqlite_limit() -> String {
        (preflight::TERMINAL_RESERVE_BYTES
            + u64::try_from(REFUSAL_SPARE).unwrap()
            + 64 * 1024 * 1024)
            .to_string()
    }

    #[tokio::test]
    async fn sqlite_allowances_are_charged_to_the_selected_limit_in_every_mode() {
        // 64 MiB beyond the report is ample for this one-task source and for every
        // orch buffer, yet SQLite's log allowance alone is larger: if SQLite were
        // charged to a ledger of its own these would all succeed.
        assert!(sqlite_charge() > 128 * 1024 * 1024);
        let limit = below_sqlite_limit();
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 1);
        for dry_run in [true, false] {
            let result = run(ledger_request(
                root.path(),
                &source,
                Some(&limit),
                dry_run,
                false,
            ))
            .await;
            assert_eq!(result.exit_code, 2, "{dry_run}: {}", result.detail);
            assert!(!result.unfinished && result.imported == 0);
            let refusal = refusal_of(&result);
            assert_eq!(refusal["mechanism"], "log", "{dry_run}");
            assert_eq!(refusal["phase"], "pre_write");
            assert_eq!(refusal["limit"], limit.parse::<u64>().unwrap());
            assert!(
                !root.path().join("destination").exists(),
                "nothing was written"
            );
        }
        // The same source at the default limit imports: the refusal is the selection.
        let done = run(ledger_request(root.path(), &source, None, false, false)).await;
        assert_eq!(done.exit_code, 0, "{}", done.detail);
        // A completed replay reads the destination under the same selection.
        let replay = run(ledger_request(
            root.path(),
            &source,
            Some(&limit),
            false,
            true,
        ))
        .await;
        assert_eq!(replay.exit_code, 2, "{}", replay.detail);
        assert_eq!(refusal_of(&replay)["mechanism"], "log");
        let replay = run(ledger_request(root.path(), &source, None, false, true)).await;
        assert_eq!(replay.exit_code, 0, "{}", replay.detail);
    }

    #[tokio::test]
    async fn the_default_limit_is_one_gibibyte_and_completes_an_ordinary_import() {
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 200);
        let done = run(ledger_request(root.path(), &source, None, false, false)).await;
        assert_eq!(done.exit_code, 0, "{}", done.detail);
        let explicit = tempfile::tempdir().unwrap();
        let source = ledger_source(explicit.path(), 200);
        let same = run(ledger_request(
            explicit.path(),
            &source,
            Some("1073741824"),
            false,
            false,
        ))
        .await;
        assert_eq!(
            (same.exit_code, same.imported),
            (done.exit_code, done.imported)
        );
    }

    /// What a destination holds, for a before/after comparison: its entries by relative
    /// name and every row of every table. Physical bytes are not compared: reading a
    /// write-ahead-log database may rebuild its index and checkpoint its log, which
    /// changes no table or row (escalation 18).
    type Contents = (Vec<String>, Vec<(String, Vec<Vec<String>>)>);
    fn fingerprint(root: &Path) -> Contents {
        use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
        fn walk(dir: &Path, base: &Path, out: &mut Vec<String>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                let name = path
                    .strip_prefix(base)
                    .unwrap()
                    .to_string_lossy()
                    .into_owned();
                if path.is_dir() {
                    out.push(format!("{name}/"));
                    walk(&path, base, out);
                } else if !name.ends_with("-shm") && !name.ends_with("-wal") {
                    out.push(name);
                }
            }
        }
        let mut names = Vec::new();
        walk(root, root, &mut names);
        names.sort();
        let holder = Holder {
            kind: LockKind::Import,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "orch import".into(),
        };
        let data = DataDir::acquire(root, &holder).unwrap();
        let conn = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        let tables: Vec<String> = conn
            .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        let rows = tables
            .into_iter()
            .map(|table| {
                let mut statement = conn.prepare(&format!("SELECT * FROM \"{table}\"")).unwrap();
                let columns = statement.column_count();
                let mut rows: Vec<Vec<String>> = statement
                    .query_map([], |row| {
                        Ok((0..columns)
                            .map(|index| format!("{:?}", row.get_ref(index).unwrap()))
                            .collect())
                    })
                    .unwrap()
                    .map(Result::unwrap)
                    .collect();
                rows.sort();
                (table, rows)
            })
            .collect();
        (names, rows)
    }

    /// A hook that, at `point`, takes all of the ledger's remainder but `leave` bytes.
    fn leave_at(point: &'static str, leave: u64) -> StageHook {
        Box::new(move |at, budget| {
            let remaining = budget.remaining().unwrap();
            if at == point && remaining > leave {
                vec![budget.reserve(Mechanism::Fixed, remaining - leave).unwrap()]
            } else {
                Vec::new()
            }
        })
    }
    /// A hook that latches the selected ledger's first failure at each of `points`,
    /// the way an owner whose refusal reaches the facade only as a generic error does.
    fn latch_at(points: &'static [&'static str], typed: bool) -> StageHook {
        Box::new(move |at, budget| {
            if points.contains(&at) {
                if typed {
                    assert!(budget.reserve(Mechanism::Orch, u64::MAX).is_err());
                } else {
                    budget.opaque_heap_failure();
                }
            }
            Vec::new()
        })
    }

    /// What the three completion catalogues of `source` need at once from a ledger.
    async fn completion_need(source: &Path) -> u64 {
        let budget = Budget::new(MemoryLimit::DEFAULT);
        let options = preflight::Options::new(budget.clone());
        let prepared = preflight::prepare_offline(
            source.canonicalize().unwrap(),
            options,
            Arc::new(preflight::SystemProbe),
        )
        .await
        .unwrap();
        let before = budget.remaining().unwrap();
        let _inventory = prepared.inventory_with_budget(&budget).unwrap();
        let _events = prepared.event_inventory_with_budget(&budget).unwrap();
        let _attachments = prepared.attachment_inventory_with_budget(&budget).unwrap();
        before - budget.remaining().unwrap()
    }

    #[tokio::test]
    async fn completion_catalogues_are_charged_together_and_a_tight_remainder_refuses_them() {
        // Only the simultaneous catalogue admission is starved. Returning the
        // injected charge at `released` leaves later native integrity checks on
        // the real selected ledger, rather than extending the synthetic shortage.
        fn headroom(leave: u64) -> StageHook {
            let mut held = None;
            Box::new(move |point, budget| {
                if point == "completion" {
                    let remaining = budget.remaining().unwrap();
                    assert!(remaining > leave);
                    held = Some(budget.reserve(Mechanism::Orch, remaining - leave).unwrap());
                } else if point == "released" {
                    drop(held.take());
                }
                Vec::new()
            })
        }
        let probe = tempfile::tempdir().unwrap();
        let need = completion_need(&ledger_source(probe.path(), 3)).await;
        assert!(need > 0);
        // A remainder one byte short of the three together still holds each alone, so
        // only a ledger that charges them simultaneously refuses here.
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 3);
        let dest = root.path().join("destination");
        let refused = {
            let _hook = staged(dest.clone(), headroom(need - 1));
            run(ledger_request(root.path(), &source, None, false, false)).await
        };
        assert_eq!(refused.exit_code, 1, "{}", refused.detail);
        assert!(refused.unfinished && refused.imported > 0);
        let refusal = refusal_of(&refused);
        assert_eq!(refusal["phase"], "post_write");
        assert_eq!(refusal["mechanism"], "orch");
        assert_eq!(refusal["path"], "");
        assert!(
            refusal["observed"]
                .as_str()
                .unwrap()
                .parse::<u64>()
                .unwrap()
                > refusal["limit"].as_u64().unwrap()
        );
        assert!(
            refused
                .detail
                .contains("resume with a larger --memory-limit-bytes")
        );
        assert!(
            !source.join(".orch-project").exists(),
            "no pointer was published"
        );
        // Exactly enough room admits all three catalogues; the synthetic shortage
        // then ends. The one-byte difference is the only change at that boundary,
        // and the refused invocation left a prefix that resumes.
        let exact = tempfile::tempdir().unwrap();
        let exact_source = ledger_source(exact.path(), 3);
        let exact_dest = exact.path().join("destination");
        let done = {
            let _hook = staged(exact_dest, headroom(need));
            run(ledger_request(
                exact.path(),
                &exact_source,
                None,
                false,
                false,
            ))
            .await
        };
        assert_eq!(done.exit_code, 0, "{}", done.detail);
        assert!(exact_source.join(".orch-project").exists());
        let resumed = run(ledger_request(root.path(), &source, None, false, true)).await;
        assert_eq!(resumed.exit_code, 0, "{}", resumed.detail);
        assert!(source.join(".orch-project").exists());
    }

    /// What the compatibility rows of `source` hold on a ledger until they are released.
    async fn config_rows_hold(source: &Path) -> u64 {
        let budget = Budget::new(MemoryLimit::DEFAULT);
        let prepared = preflight::prepare_offline(
            source.canonicalize().unwrap(),
            preflight::Options::new(budget.clone()),
            Arc::new(preflight::SystemProbe),
        )
        .await
        .unwrap();
        let before = budget.remaining().unwrap();
        prepared.release_config_rows();
        budget.remaining().unwrap() - before
    }

    #[tokio::test]
    async fn the_config_rows_leave_the_ledger_after_the_completion_inventory() {
        // A long config value keeps rows of about twice its length, and the reservation
        // for them, for the prepared import. Once the completion inventory has copied
        // the keys it needs they go together, before the completion transaction and the
        // integrity pass that follow it.
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 2);
        std::fs::write(
            source.join(".orchestry/config.yml"),
            format!("note: \"{}\"\n", "x".repeat(40_000)),
        )
        .unwrap();
        let probe = tempfile::tempdir().unwrap();
        let probe_source = ledger_source(probe.path(), 2);
        std::fs::copy(
            source.join(".orchestry/config.yml"),
            probe_source.join(".orchestry/config.yml"),
        )
        .unwrap();
        let hold = config_rows_hold(&probe_source).await;
        let need = completion_need(&probe_source).await;
        assert!(hold > 80_000, "the long value is in the rows: {hold}");

        let seen: Arc<std::sync::Mutex<Vec<(String, u64)>>> = Arc::default();
        let log = seen.clone();
        let dest = root.path().join("destination");
        let done = {
            let _hook = staged(
                dest.clone(),
                Box::new(move |at, budget| {
                    log.lock()
                        .unwrap()
                        .push((at.to_owned(), budget.remaining().unwrap()));
                    Vec::new()
                }),
            );
            run(ledger_request(root.path(), &source, None, false, false)).await
        };
        assert_eq!(done.exit_code, 0, "{}", done.detail);
        let seen = seen.lock().unwrap();
        let at = |point: &str| {
            seen.iter()
                .find(|(name, _)| name == point)
                .unwrap_or_else(|| panic!("no {point} stage in {seen:?}"))
                .1
        };
        // The three catalogues were charged and the rows were released, in that order.
        assert_eq!(at("released") + need, at("completion") + hold);
    }

    #[tokio::test]
    async fn the_state_plan_leaves_the_ledger_when_the_writer_is_closed() {
        // The plan, its hold and every handle to it are gone before the integrity pass:
        // the facade's own handle goes first, and the writer drained at close holds none.
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 2);
        std::fs::write(
            source.join(".orchestry/state.json"),
            r#"{"version":1,"onboardingCompleted":true,"running":{},"claimed":["alpha"],"retry_queue":[]}"#,
        )
        .unwrap();
        let seen: Arc<std::sync::Mutex<Vec<String>>> = Arc::default();
        let log = seen.clone();
        let dest = root.path().join("destination");
        let done = {
            let _hook = staged(
                dest,
                Box::new(move |at, _| {
                    log.lock().unwrap().push(at.to_owned());
                    Vec::new()
                }),
            );
            run(ledger_request(root.path(), &source, None, false, false)).await
        };
        assert_eq!(done.exit_code, 0, "{}", done.detail);
        let seen = seen.lock().unwrap();
        assert!(seen.iter().any(|at| at == "state_released"), "{seen:?}");
        assert!(!seen.iter().any(|at| at == "state_retained"), "{seen:?}");
    }

    #[tokio::test]
    async fn a_retained_resume_that_wrote_rows_is_post_write_when_it_later_exhausts() {
        // The schema is current on resume, so the migration writes nothing: only the rows
        // this invocation imports make its later refusal post_write.
        let probe = tempfile::tempdir().unwrap();
        let need = completion_need(&ledger_source(probe.path(), 3)).await;
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 3);
        let dest = root.path().join("destination");
        let first = unfinished_event_prefix(root.path(), &source, false).await;
        assert_eq!(first.exit_code, 1, "{}", first.detail);
        assert_eq!(first.imported, 0, "the prefix holds no row yet");
        let resumed = {
            let _hook = staged(dest.clone(), leave_at("completion", need - 1));
            run(ledger_request(root.path(), &source, None, false, true)).await
        };
        assert_eq!(resumed.exit_code, 1, "{}", resumed.detail);
        assert!(resumed.unfinished && resumed.imported > 0);
        assert_eq!(refusal_of(&resumed)["phase"], "post_write");
        let done = run(ledger_request(root.path(), &source, None, false, true)).await;
        assert_eq!(done.exit_code, 0, "{}", done.detail);
    }

    #[test]
    fn the_completion_path_builds_only_selected_catalogues() {
        // The compatibility builders clone source strings with no reservation, and the
        // storage's own admission of a second copy cannot charge them retroactively.
        let text = include_str!("import.rs");
        let production = &text[..text.find("#[cfg(test)]\nmod native_tests").unwrap()];
        for bypass in [
            ".inventory()",
            ".event_inventory()",
            ".attachment_inventory()",
            ".finish_import(",
        ] {
            assert!(!production.contains(bypass), "{bypass}");
        }
        for selected in [
            "inventory_with_budget(",
            "event_inventory_with_budget(",
            "attachment_inventory_with_budget(",
            "finish_import_with_inventory(",
        ] {
            assert!(production.contains(selected), "{selected}");
        }
    }

    #[tokio::test]
    async fn a_latched_selected_failure_is_reported_whatever_step_noticed_it() {
        // An opaque SQLite heap refusal has no byte count (observed null); a typed
        // reservation failure does. Each step below sees only a refused write.
        for (typed, mechanism, observed_null) in
            [(false, "sqlite_heap", true), (true, "orch", true)]
        {
            for point in ["pinned", "validation", "completion"] {
                let root = tempfile::tempdir().unwrap();
                let source = ledger_source(root.path(), 3);
                let dest = root.path().join("destination");
                let points: &'static [&'static str] = Box::leak(Box::new([point]));
                let result = {
                    let _hook = staged(dest.clone(), latch_at(points, typed));
                    run(ledger_request(root.path(), &source, None, false, false)).await
                };
                let what = format!("{typed} {point}: {}", result.detail);
                assert_eq!(result.exit_code, 1, "{what}");
                assert!(result.unfinished, "{what}");
                let refusal = refusal_of(&result);
                assert_eq!(refusal["mechanism"], mechanism, "{what}");
                assert_eq!(refusal["phase"], "post_write", "{what}");
                assert_eq!(refusal["observed"].is_null(), observed_null, "{what}");
                assert_eq!(refusal["limit"], MemoryLimit::DEFAULT.bytes(), "{what}");
                // E104 D-A3': the fixed SQLite heap does not grow with the limit, so its
                // refusal after a write does not advise one.
                let expected = if mechanism == "sqlite_heap" {
                    POST_WRITE_SQLITE_HEAP
                } else {
                    POST_WRITE_MEMORY
                };
                assert_eq!(result.detail, expected, "{what}");
                // The generic text of the step is not what the user is told.
                assert!(!result.detail.contains("did not confirm"), "{what}");
                assert!(!source.join(".orch-project").exists(), "{what}");
                // The latch is this invocation's: a resume at the default completes.
                let done = run(ledger_request(root.path(), &source, None, false, true)).await;
                assert_eq!(done.exit_code, 0, "{what}: {}", done.detail);
            }
        }
    }

    #[tokio::test]
    async fn a_storage_reservation_failure_is_reported_as_the_selected_budget() {
        // Nothing is latched by hand: the remainder is taken, so the first reservation
        // a storage owner makes for its own work is the one that fails.
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 3);
        let dest = root.path().join("destination");
        let result = {
            let _hook = staged(dest.clone(), leave_at("validation", 0));
            run(ledger_request(root.path(), &source, None, false, false)).await
        };
        assert_eq!(result.exit_code, 1, "{}", result.detail);
        let refusal = refusal_of(&result);
        assert_eq!(refusal["phase"], "post_write");
        assert!(
            ["orch", "fixed"].contains(&refusal["mechanism"].as_str().unwrap()),
            "{refusal}"
        );
        assert!(refusal["observed"].is_string());
        assert!(
            !result.detail.contains("did not confirm"),
            "{}",
            result.detail
        );
        let done = run(ledger_request(root.path(), &source, None, false, true)).await;
        assert_eq!(done.exit_code, 0, "{}", done.detail);
    }

    #[tokio::test]
    async fn a_latched_failure_in_the_baseline_is_a_resource_refusal_and_a_changed_source_is_not() {
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 3);
        let dest = root.path().join("destination");
        // Leave an unfinished prefix with a post-admission event shortage.
        let first = unfinished_event_prefix(root.path(), &source, false).await;
        assert_eq!(first.exit_code, 1, "{}", first.detail);
        // Control: an ordinary baseline change keeps its own diagnostic and exit.
        std::fs::write(
            source.join(".orchestry/tasks/_index.json"),
            r#"[ {"id":"alpha"} ]"#,
        )
        .unwrap();
        let ordinary = run(ledger_request(root.path(), &source, None, false, true)).await;
        assert_eq!(ordinary.exit_code, 2, "{}", ordinary.detail);
        assert_eq!(
            ordinary.detail,
            "legacy source baseline changed; resume refused before writing"
        );
        assert!(!has_refusal(&ordinary));
        assert!(!ordinary.unfinished);
        // The same refusal, with the first failure latched where SQLite hit its heap:
        // nothing typed reaches the facade, which reports the selected budget.
        let before = fingerprint(&dest);
        let latched = {
            let _hook = staged(dest.clone(), latch_at(&["baseline"], false));
            run(ledger_request(root.path(), &source, None, false, true)).await
        };
        assert_eq!(latched.exit_code, 2, "{}", latched.detail);
        let refusal = refusal_of(&latched);
        assert_eq!(refusal["mechanism"], "sqlite_heap");
        assert_eq!(refusal["phase"], "pre_write");
        assert!(refusal["observed"].is_null());
        assert!(latched.unfinished);
        assert_eq!(fingerprint(&dest), before);
        // The same baseline read refused by the ledger itself, with a typed failure.
        let typed = {
            let _hook = staged(dest.clone(), leave_at("baseline", 0));
            run(ledger_request(root.path(), &source, None, false, true)).await
        };
        assert_eq!(typed.exit_code, 2, "{}", typed.detail);
        assert_eq!(refusal_of(&typed)["phase"], "pre_write");
        assert!(typed.unfinished, "{}", typed.detail);
        assert_eq!(fingerprint(&dest), before);
    }

    #[tokio::test]
    async fn a_latched_failure_in_the_completed_replay_read_is_a_resource_refusal() {
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 1);
        let dest = root.path().join("destination");
        let done = run(ledger_request(root.path(), &source, None, false, false)).await;
        assert_eq!(done.exit_code, 0, "{}", done.detail);
        // Damage the database so the read fails with an opaque error.
        std::fs::write(dest.join("orch.db"), vec![7u8; 8192]).unwrap();
        let _ = std::fs::remove_file(dest.join("orch.db-wal"));
        let ordinary = run(ledger_request(root.path(), &source, None, false, true)).await;
        assert_eq!(ordinary.exit_code, 2, "{}", ordinary.detail);
        assert_eq!(ordinary.detail, "completed import snapshot is invalid");
        assert!(!has_refusal(&ordinary));
        let latched = {
            let _hook = staged(dest.clone(), latch_at(&["replay"], false));
            run(ledger_request(root.path(), &source, None, false, true)).await
        };
        assert_eq!(latched.exit_code, 2, "{}", latched.detail);
        let refusal = refusal_of(&latched);
        assert_eq!(refusal["mechanism"], "sqlite_heap");
        assert_eq!(refusal["phase"], "pre_write");
        assert!(refusal["observed"].is_null());
        assert!(!latched.unfinished);
    }

    #[tokio::test]
    async fn an_ordinary_failure_after_writes_keeps_its_own_detail_and_exit() {
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 3);
        let dest = root.path().join("destination");
        let changed = source.join(".orchestry/tasks/alpha.yml");
        let hook: StageHook = Box::new(move |at, _| {
            if at == "validation" {
                std::fs::write(&changed, "id: alpha\ntitle: changed\n").unwrap();
            }
            Vec::new()
        });
        let result = {
            let _hook = staged(dest.clone(), hook);
            run(ledger_request(root.path(), &source, None, false, false)).await
        };
        assert_eq!(result.exit_code, 1, "{}", result.detail);
        assert!(result.unfinished);
        assert!(!has_refusal(&result), "{}", result.report_json);
        assert!(
            !result.detail.contains("memory budget"),
            "{}",
            result.detail
        );
    }

    #[test]
    fn a_failed_shutdown_and_an_unknown_outcome_stay_named_beside_a_refusal() {
        // `finish_failure` is the one place a stopped import takes its latched first
        // failure; a failed close is appended to it, and with none latched the ordinary
        // detail stands.
        let budget = Budget::new(MemoryLimit::DEFAULT);
        let memory = SqliteMemory::new(budget.clone()).unwrap();
        let stopped = |detail: &str| {
            let mut result = outcome(1, detail);
            result.report_json = "{\"counts\":{}}".into();
            result.unfinished = true;
            result
        };
        let ordinary = finish_failure(&memory, stopped("native batch failed"), None, false);
        assert_eq!(
            ordinary.detail,
            "native batch failed; writer shutdown failed"
        );
        assert!(!has_refusal(&ordinary));
        // A typed failure the step saw is reported even if the ledger kept none.
        let typed = MemoryFailure {
            limit: 7,
            observed: Some(9),
            mechanism: Mechanism::Orch,
        };
        let refused = finish_failure(&memory, stopped("native batch failed"), Some(typed), false);
        assert_eq!(refused.exit_code, 2, "no write was noted on this context");
        assert!(refused.detail.ends_with("; writer shutdown failed"));
        assert_eq!(refusal_of(&refused)["observed"], "9");
        // The ledger's first failure wins over a later typed one.
        budget.opaque_heap_failure();
        let first = finish_failure(&memory, stopped("x"), Some(typed), true);
        assert_eq!(refusal_of(&first)["mechanism"], "sqlite_heap");
        assert_eq!(refusal_of(&first)["phase"], "pre_write");
        assert_eq!(first.report_json.matches("memory_budget").count(), 1);
        // A second boundary adds no second member.
        let again = refuse_memory(first, typed, Phase::PostWrite);
        assert_eq!(again.report_json.matches("memory_budget").count(), 1);
        assert_eq!(refusal_of(&again)["mechanism"], "sqlite_heap");
    }

    #[tokio::test]
    async fn worker_admission_refuses_before_the_destination_exists_and_changes_nothing() {
        let workers = storage_workers_charge();
        // Fresh import: the remainder cannot hold the workers, so nothing is created.
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 3);
        let dest = root.path().join("destination");
        let refused = {
            let _hook = staged(dest.clone(), leave_at("workers", workers - 1));
            run(ledger_request(root.path(), &source, None, false, false)).await
        };
        assert_eq!(refused.exit_code, 2, "{}", refused.detail);
        assert!(!refused.unfinished && refused.imported == 0);
        let refusal = refusal_of(&refused);
        assert_eq!(refusal["phase"], "pre_write");
        assert_eq!(refusal["mechanism"], "fixed");
        assert!(refusal["observed"].is_string());
        assert!(refused.detail.contains("raise --memory-limit-bytes"));
        assert!(!dest.exists(), "a fresh destination stays absent");
        // Retained resume: leave a prefix, then refuse the workers; every byte stays.
        let first = unfinished_event_prefix(root.path(), &source, false).await;
        assert_eq!(first.exit_code, 1, "{}", first.detail);
        let before = fingerprint(&dest);
        let held = {
            let _hook = staged(dest.clone(), leave_at("workers", workers - 1));
            run(ledger_request(root.path(), &source, None, false, true)).await
        };
        assert_eq!(held.exit_code, 2, "{}", held.detail);
        assert!(held.unfinished, "{}", held.detail);
        assert_eq!(refusal_of(&held)["phase"], "pre_write");
        assert_eq!(refusal_of(&held)["mechanism"], "fixed");
        assert_eq!(
            fingerprint(&dest),
            before,
            "the retained destination is unchanged"
        );
        // The envelope is charged once: workers plus ample room completes the resume,
        // which a second charge by the storage would not leave.
        let done = {
            let _hook = staged(
                dest.clone(),
                leave_at("workers", workers + 16 * 1024 * 1024),
            );
            run(ledger_request(root.path(), &source, None, false, true)).await
        };
        assert_eq!(done.exit_code, 0, "{}", done.detail);
    }

    #[tokio::test]
    async fn an_uncertain_migration_is_never_called_pre_write() {
        // The ledger is latched before the storage opens, so the first step to notice
        // is the write after the migration: the destination was written, hence post_write.
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 1);
        let dest = root.path().join("destination");
        let result = {
            let _hook = staged(dest.clone(), latch_at(&["workers"], false));
            run(ledger_request(root.path(), &source, None, false, false)).await
        };
        assert_eq!(result.exit_code, 1, "{}", result.detail);
        assert_eq!(refusal_of(&result)["phase"], "post_write");
        assert!(result.unfinished);
    }

    /// A hook that, at the workers stage, takes the whole remainder except what the
    /// workers need, `behind` bytes for everything the storage keeps afterwards and
    /// `slack` more, and keeps it past the stage until `held` is dropped. At the
    /// pinned stage it records what the open storage still holds into `measured`.
    fn starve_after_workers(
        behind: u64,
        slack: u64,
        held: Arc<std::sync::Mutex<Vec<Reservation>>>,
        measured: Arc<std::sync::Mutex<Option<(u64, u64)>>>,
    ) -> StageHook {
        let workers = storage_workers_charge();
        Box::new(move |at, budget| {
            let remaining = budget.remaining().unwrap();
            match at {
                "workers" => {
                    measured.lock().unwrap().get_or_insert((remaining, 0)).0 = remaining;
                    if behind > 0 {
                        let take = remaining - workers - behind - slack;
                        held.lock()
                            .unwrap()
                            .push(budget.reserve(Mechanism::Fixed, take).unwrap());
                    }
                }
                "pinned" => {
                    if let Some(measured) = measured.lock().unwrap().as_mut() {
                        measured.1 = remaining;
                    }
                }
                _ => {}
            }
            Vec::new()
        })
    }

    /// What the open storage keeps after the workers and the connection: one clean run
    /// measures it, so a starved run can leave room for the connection and for nothing
    /// the migration then asks for.
    async fn startup_behind() -> u64 {
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 1);
        let measured = Arc::new(std::sync::Mutex::new(None));
        let held = Arc::new(std::sync::Mutex::new(Vec::new()));
        let done = {
            let _hook = staged(
                root.path().join("destination"),
                starve_after_workers(0, 0, held.clone(), measured.clone()),
            );
            run(ledger_request(root.path(), &source, None, false, false)).await
        };
        assert_eq!(done.exit_code, 0, "{}", done.detail);
        let (before_workers, at_pinned) = measured.lock().unwrap().unwrap();
        let behind = before_workers - at_pinned - storage_workers_charge();
        assert!(behind > 0, "the connection is charged to the ledger");
        behind
    }

    fn migration_connection_charge() -> u64 {
        use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection_with_memory};

        // Migration opens one writer-role connection before any readers or final
        // writer exist. Measure that connection on a separate selected ledger,
        // rather than granting the later storage's retained caches as allowance.
        let root = tempfile::tempdir().unwrap();
        let budget = Budget::new(MemoryLimit::DEFAULT);
        let memory = SqliteMemory::new(budget.clone()).unwrap();
        let identity = budget.reserve(Mechanism::Orch, 1).unwrap();
        assert!(identity.belongs_to(memory.budget()));
        drop(identity);
        let holder = Holder {
            kind: LockKind::Import,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "orch import".into(),
        };
        let data = DataDir::acquire(&root.path().join("calibration"), &holder).unwrap();
        let before = budget.remaining().unwrap();
        let conn = open_connection_with_memory(
            &data,
            ConnectionRole::Writer,
            Synchronous::Normal,
            &memory,
        )
        .unwrap();
        let live = budget.remaining().unwrap();
        let behind = before - live;
        assert!(
            behind > 0,
            "the migration connection is charged to the ledger"
        );
        assert_eq!(memory.budget().remaining().unwrap(), live);
        drop(conn);
        let released = budget.remaining().unwrap();
        assert_eq!(
            released, before,
            "dropping the connection releases its charge"
        );
        eprintln!(
            "migration connection calibration: before={before} live={live} charge={behind} released={released}"
        );

        behind
    }

    #[tokio::test]
    async fn a_refused_migration_working_set_is_pre_write_exit_2_and_leaves_a_fresh_destination_absent()
     {
        let behind = migration_connection_charge();
        // Below the migration's own deterministic working set (it is at least 160 KiB).
        for slack in [1, 100_000] {
            let root = tempfile::tempdir().unwrap();
            let source = ledger_source(root.path(), 1);
            let dest = root.path().join("destination");
            let held = Arc::new(std::sync::Mutex::new(Vec::new()));
            let refused = {
                let _hook = staged(
                    dest.clone(),
                    starve_after_workers(behind, slack, held.clone(), Arc::default()),
                );
                run(ledger_request(root.path(), &source, None, false, false)).await
            };
            assert_eq!(refused.exit_code, 2, "{slack}: {}", refused.detail);
            let refusal = refusal_of(&refused);
            assert_eq!(refusal["phase"], "pre_write", "{slack}: {refusal}");
            assert_eq!(refusal["mechanism"], "orch", "{slack}: {refusal}");
            assert_eq!(refused.imported, 0);
            assert!(refused.detail.contains("raise --memory-limit-bytes"));
            // "Nothing was changed" is true of the whole destination, not only of its
            // tables: the holder, the layout and the database file are not left behind,
            // and the invocation is not an unfinished import.
            assert!(
                !dest.exists(),
                "{slack}: {:?}",
                std::fs::read_dir(root.path())
            );
            assert!(!refused.unfinished, "{slack}: {}", refused.detail);
            drop(held);
            // The ordinary retry needs no --resume, and the refusal is not remembered.
            let done = run(ledger_request(root.path(), &source, None, false, false)).await;
            assert_eq!(done.exit_code, 0, "{slack}: {}", done.detail);
            assert!(!done.unfinished && !has_refusal(&done));
        }
    }

    #[tokio::test]
    async fn a_refused_fresh_start_removes_the_data_home_it_made_and_keeps_what_it_did_not() {
        let behind = migration_connection_charge();
        for pre_existing in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let source = ledger_source(root.path(), 1);
            let outer = root.path().join("outer");
            if pre_existing {
                // Not made by this invocation: its entry stays, as the directory does.
                std::fs::create_dir(&outer).unwrap();
                std::fs::write(outer.join("keep"), "x").unwrap();
            }
            let home = outer.join("made/home");
            let project = paths::default_name(&source.canonicalize().unwrap()).unwrap();
            let dest = home.join(&project);
            let mut request = ledger_request(root.path(), &source, None, false, false);
            request.data_home = home.clone();
            request.data_dir = None;
            let held = Arc::new(std::sync::Mutex::new(Vec::new()));
            let refused = {
                let _hook = staged(
                    dest.clone(),
                    starve_after_workers(behind, 1, held.clone(), Arc::default()),
                );
                run(request).await
            };
            assert_eq!(refused.exit_code, 2, "{}", refused.detail);
            assert_eq!(refusal_of(&refused)["phase"], "pre_write");
            assert!(!refused.unfinished);
            assert!(!dest.exists() && !home.exists() && !outer.join("made").exists());
            assert_eq!(outer.exists(), pre_existing, "only a made directory goes");
            if pre_existing {
                assert_eq!(std::fs::read_to_string(outer.join("keep")).unwrap(), "x");
            }
            drop(held);
        }
    }

    fn project_directory(dest: &Path) -> Vec<(String, i64)> {
        use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};

        let data = DataDir::acquire(
            dest,
            &Holder {
                kind: LockKind::Import,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "orch import".into(),
            },
        )
        .unwrap();
        let connection =
            open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        let mut statement = connection
            .prepare("SELECT value,revision FROM daemon_config WHERE key='project-directory'")
            .unwrap();
        statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    #[tokio::test]
    async fn final_import_binds_the_canonical_command_path_and_refuses_a_missing_binding() {
        use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};

        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 1);
        write_run(&source, "run_a", "run_a", 5);
        let canonical = source.canonicalize().unwrap();
        let alias = root.path().join("source-alias");
        std::os::unix::fs::symlink(&source, &alias).unwrap();
        assert_ne!(canonical, alias);
        assert_ne!(canonical, std::env::current_dir().unwrap());
        let dest = root.path().join("destination");

        let imported = run(ledger_request(root.path(), &alias, None, false, false)).await;
        assert_eq!(imported.exit_code, 0, "{}", imported.detail);
        assert_eq!(
            project_directory(&dest),
            vec![(canonical.to_str().unwrap().into(), 1)]
        );
        let complete = fingerprint(&dest);
        let replay = run(ledger_request(root.path(), &alias, None, false, true)).await;
        assert_eq!(replay.exit_code, 0, "{}", replay.detail);
        assert_eq!(replay.detail, "import already complete");
        assert_eq!(fingerprint(&dest), complete);

        // Model an old completion and an interrupted pointer publication using
        // only this test's own invented destination and source.
        {
            let data = DataDir::acquire(
                &dest,
                &Holder {
                    kind: LockKind::Import,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "orch import".into(),
                },
            )
            .unwrap();
            let connection =
                open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
            assert_eq!(
                connection
                    .execute(
                        "DELETE FROM daemon_config WHERE key='project-directory'",
                        []
                    )
                    .unwrap(),
                1
            );
        }
        let pointer = source.join(".orch-project");
        std::fs::rename(&pointer, source.join("saved-pointer")).unwrap();
        let legacy = fingerprint(&dest);
        for dry_run in [true, false] {
            let refused = run(ledger_request(root.path(), &alias, None, dry_run, true)).await;
            assert_eq!(refused.exit_code, 2, "{}", refused.detail);
            assert_eq!(
                refused.detail,
                "completed import has no project directory record; import again into a new data directory"
            );
            assert!(!pointer.exists());
            assert_eq!(fingerprint(&dest), legacy);
        }
    }

    #[tokio::test]
    async fn a_refused_start_on_a_retained_destination_changes_no_table_or_row_and_resumes() {
        let behind = startup_behind().await;
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 3);
        let dest = root.path().join("destination");
        // A stopped import has no final project-directory binding yet.
        let first = unfinished_event_prefix(root.path(), &source, false).await;
        assert_eq!(first.exit_code, 1, "{}", first.detail);
        assert!(project_directory(&dest).is_empty());
        let before = fingerprint(&dest);
        let held = Arc::new(std::sync::Mutex::new(Vec::new()));
        let refused = {
            let _hook = staged(
                dest.clone(),
                starve_after_workers(behind, 1, held.clone(), Arc::default()),
            );
            run(ledger_request(root.path(), &source, None, false, true)).await
        };
        assert_eq!(refused.exit_code, 2, "{}", refused.detail);
        assert_eq!(refusal_of(&refused)["phase"], "pre_write");
        // The retained prefix is the earlier import's own: it stays, as it was, and the
        // import it belongs to is still unfinished.
        assert!(refused.unfinished, "{}", refused.detail);
        assert_eq!(fingerprint(&dest), before);
        drop(held);
        let done = run(ledger_request(root.path(), &source, None, false, true)).await;
        assert_eq!(done.exit_code, 0, "{}", done.detail);
        assert!(!done.unfinished && !has_refusal(&done));
        assert_eq!(
            project_directory(&dest),
            vec![(source.canonicalize().unwrap().to_str().unwrap().into(), 1)]
        );
    }

    /// The listing metadata is one aggregate ledger: its exhaustion implicates no source
    /// item, whichever directory the scan was listing. The listing keeps the remainder it
    /// was admitted, so the report is rendered without room, and the refusal that
    /// reaches the caller must still be the listing's, not the rendering's.
    #[tokio::test]
    async fn aggregate_metadata_exhaustion_is_reported_as_metadata_with_the_empty_path() {
        for extra in [1_200_000u64, 1_200_300, 1_200_600, 3_500_000] {
            let root = tempfile::tempdir().unwrap();
            let source = ledger_source(root.path(), 1);
            // Names of several lengths, so the room left after the refused entry differs
            // from one run to the next and a later small reservation may or may not fit.
            for n in 0..5000 {
                let name = format!(".orchestry/tasks/{}{n:04}.yml", "t".repeat(1 + n % 7));
                std::fs::write(source.join(name), "").unwrap();
            }
            let limit = (preflight::TERMINAL_RESERVE_BYTES + extra).to_string();
            let refused = run(ledger_request(
                root.path(),
                &source,
                Some(&limit),
                true,
                false,
            ))
            .await;
            assert_eq!(refused.exit_code, 2, "{extra}: {}", refused.detail);
            assert!(refused.detail.contains("raise --memory-limit-bytes"));
            let refusal = refusal_of(&refused);
            assert_eq!(refusal["mechanism"], "metadata", "{extra}: {refusal}");
            assert_eq!(refusal["phase"], "pre_write", "{extra}: {refusal}");
            assert_eq!(refusal["path"], "", "{extra}: {refusal}");
            assert!(!refused.unfinished, "{extra}");
        }
    }

    /// Stop an import after its rows are written and before its completion record.
    async fn retained_rows(root: &Path, source: &Path) {
        let first = {
            let _hook = staged(root.join("destination"), leave_at("completion", 0));
            run(ledger_request(root, source, None, false, false)).await
        };
        assert_eq!(first.exit_code, 1, "{}", first.detail);
        assert!(first.unfinished && first.imported > 0, "{}", first.detail);
    }

    /// The rows that mark a destination as an import that has not completed.
    fn import_markers(dest: &Path) -> i64 {
        use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
        let holder = Holder {
            kind: LockKind::Import,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "orch import".into(),
        };
        let data = DataDir::acquire(dest, &holder).unwrap();
        let conn = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        conn.query_row(
            "SELECT count(*) FROM daemon_config WHERE substr(key,1,7)='import:'",
            [],
            |row| row.get(0),
        )
        .unwrap()
    }

    /// What the preflight has left on a resume that selects this: room for the completion
    /// read and the report, and far less than scanning a megabyte of flow YAML takes.
    const SCAN_REFUSAL_ROOM: u64 = 16 * 1024 * 1024;

    /// [#758] A retained destination with no completion record is reported unfinished when
    /// the preflight refuses a later run on memory, and keeps every row and its marker.
    #[tokio::test]
    async fn a_preflight_memory_report_on_a_retained_destination_says_it_is_unfinished() {
        let _serial = SERIAL.lock().await;
        for parts in [
            &["task1m"][..],
            &["config"],
            &["task1m", "run0", "state", "config"],
        ] {
            let root = tempfile::tempdir().unwrap();
            let source = config_source(root.path(), parts);
            let dest = root.path().join("destination");
            let room = preflight::TERMINAL_RESERVE_BYTES + SCAN_REFUSAL_ROOM;
            // Fresh control: the same preflight remainder, with no SQLite charge held.
            let refused = run(ledger_request(
                root.path(),
                &source,
                Some(&room.to_string()),
                false,
                false,
            ))
            .await;
            assert_eq!(refused.exit_code, 2, "{parts:?}: {}", refused.detail);
            assert!(has_refusal(&refused), "{parts:?}");
            assert!(!refused.unfinished && !dest.exists(), "{parts:?}");

            retained_rows(root.path(), &source).await;
            let before = fingerprint(&dest);
            assert_eq!(import_markers(&dest), 1, "{parts:?}");
            // A resume charges SQLite before the preflight runs.
            let limit = (sqlite_charge() + room).to_string();
            for dry_run in [true, false] {
                let what = format!("{parts:?} dry {dry_run}");
                let refused = run(ledger_request(
                    root.path(),
                    &source,
                    Some(&limit),
                    dry_run,
                    true,
                ))
                .await;
                assert_eq!(refused.exit_code, 2, "{what}: {}", refused.detail);
                assert_eq!(refused.detail, PRE_WRITE_MEMORY, "{what}");
                let refusal = refusal_of(&refused);
                assert_eq!(refusal["phase"], "pre_write", "{what}");
                assert_ne!(refusal["path"], "", "{what}: {refusal}");
                let report: serde_json::Value = serde_json::from_str(&refused.report_json).unwrap();
                assert!(report["counts"].is_object(), "{what}: the report is kept");
                assert!(refused.unfinished, "{what}");
                assert_eq!(fingerprint(&dest), before, "{what}");
                assert_eq!(import_markers(&dest), 1, "{what}");
                assert!(!source.join(".orch-project").exists(), "{what}");
            }
            // A larger limit resumes: the marker goes, the pointer appears.
            let done = run(ledger_request(
                root.path(),
                &source,
                Some("2147483648"),
                false,
                true,
            ))
            .await;
            assert_eq!(done.exit_code, 0, "{parts:?}: {}", done.detail);
            assert!(!done.unfinished && !has_refusal(&done), "{parts:?}");
            assert_eq!(import_markers(&dest), 0, "{parts:?}");
            assert!(source.join(".orch-project").exists(), "{parts:?}");
        }
    }

    /// [#758] A limit that stops before or inside the completion read cannot tell a
    /// completed destination from a stopped one, so it does not call either unfinished.
    #[tokio::test]
    async fn a_memory_refusal_before_completion_is_known_does_not_claim_an_unfinished_import() {
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 3);
        let dest = root.path().join("destination");
        retained_rows(root.path(), &source).await;
        let before = fingerprint(&dest);
        let no_completion_read = sqlite_charge()
            + preflight::TERMINAL_RESERVE_BYTES
            + u64::try_from(REFUSAL_SPARE).unwrap()
            + 20_000;
        for limit in [below_sqlite_limit(), no_completion_read.to_string()] {
            let unread = run(ledger_request(
                root.path(),
                &source,
                Some(&limit),
                false,
                true,
            ))
            .await;
            assert_eq!(unread.exit_code, 2, "{limit}: {}", unread.detail);
            assert!(has_refusal(&unread) && !unread.unfinished, "{limit}");
            assert_eq!(fingerprint(&dest), before, "{limit}");
        }
        assert_eq!(import_markers(&dest), 1);
    }

    /// [#758] A refused listing keeps what it was admitted, which leaves no room to render
    /// the source report; the refusal goes out alone and still says the retained
    /// destination is unfinished.
    #[tokio::test]
    async fn an_unrendered_memory_report_on_a_retained_destination_says_it_is_unfinished() {
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 1);
        let dest = root.path().join("destination");
        retained_rows(root.path(), &source).await;
        let before = fingerprint(&dest);
        // At 704 + 6 x name bytes each, more listing metadata than the room below.
        let extras: Vec<PathBuf> = (0..12_000)
            .map(|n| {
                source.join(format!(
                    ".orchestry/tasks/{}{n:04}.yml",
                    "t".repeat(1 + n % 7)
                ))
            })
            .collect();
        for path in &extras {
            std::fs::write(path, "").unwrap();
        }
        let room = sqlite_charge() + preflight::TERMINAL_RESERVE_BYTES + 6 * 1024 * 1024;
        // Several remainders: the room left after the refused entry differs between them.
        for extra in [0u64, 300, 600, 1_200] {
            for dry_run in [true, false] {
                let what = format!("{extra} dry {dry_run}");
                let refused = run(ledger_request(
                    root.path(),
                    &source,
                    Some(&(room + extra).to_string()),
                    dry_run,
                    true,
                ))
                .await;
                assert_eq!(refused.exit_code, 2, "{what}: {}", refused.detail);
                let refusal = refusal_of(&refused);
                assert_eq!(refusal["mechanism"], "metadata", "{what}: {refusal}");
                assert_eq!(refusal["phase"], "pre_write", "{what}");
                let report: serde_json::Value = serde_json::from_str(&refused.report_json).unwrap();
                assert!(report.get("counts").is_none(), "{what}: no room to render");
                assert!(refused.unfinished, "{what}");
                assert_eq!(fingerprint(&dest), before, "{what}");
                assert!(!source.join(".orch-project").exists(), "{what}");
            }
        }
        for path in &extras {
            std::fs::remove_file(path).unwrap();
        }
        let done = run(ledger_request(root.path(), &source, None, false, true)).await;
        assert_eq!(done.exit_code, 0, "{}", done.detail);
        assert!(!done.unfinished && !has_refusal(&done));
    }

    /// The two memory exits of the preflight that give no counts. The listener check
    /// tells them apart without the report: it runs only after preparation returns.
    #[derive(Clone, Copy, PartialEq)]
    enum MemoryExit {
        InsidePreparation,
        AtReportRendering,
    }

    /// [#758] Refuse a retained dry run and resume at the limit that takes `exit`, then
    /// complete the resume. Everything but the lock report is checked here. Returns
    /// `procedural_exclusion` of the refused dry run, the refused resume and the
    /// completing resume.
    async fn lock_reports_around(exit: MemoryExit, owner_lock: bool) -> [bool; 3] {
        // One listed entry: 704 + 6 x name bytes.
        const NAME: usize = 200;
        let entry = 704 + 6 * u64::try_from(NAME).unwrap();
        const LISTENING: &str = "a daemon may still be listening; stop both daemons before import";
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 1);
        let dest = root.path().join("destination");
        let lock = source.join(".orchestry/.daemon-owner.lock");
        if owner_lock {
            std::fs::write(&lock, "").unwrap();
        }
        retained_rows(root.path(), &source).await;
        assert_eq!(lock.exists(), owner_lock);
        // Sorts after `runs` and `tasks`, and only its names are listed, so every
        // refused entry has the one size whatever order the filesystem returns.
        let padding = source.join(".orchestry/workspaces");
        std::fs::create_dir(&padding).unwrap();
        for n in 0..4_000 {
            let name = format!("{}{n:05}", "w".repeat(NAME - 5));
            std::fs::write(padding.join(name), "").unwrap();
        }
        let before = fingerprint(&dest);
        let request = |limit: u64, dry_run: bool| {
            ledger_request(
                root.path(),
                &source,
                Some(&limit.to_string()),
                dry_run,
                true,
            )
        };
        let room = sqlite_charge() + preflight::TERMINAL_RESERVE_BYTES + 6 * 1024 * 1024;
        let mut reports = [false; 3];
        for (row, dry_run) in [true, false].into_iter().enumerate() {
            // A refused charge reports what was used plus its own size.
            let first = run(request(room, dry_run)).await;
            let observed: u64 = refusal_of(&first)["observed"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap();
            assert!(observed > room && observed - room <= entry, "{observed}");
            // The same entries fit at both limits, leaving 0 bytes or entry - 1.
            let limit = match exit {
                MemoryExit::InsidePreparation => observed - entry,
                MemoryExit::AtReportRendering => observed - 1,
            };
            let what = format!("dry {dry_run}, limit {limit}, observed {observed}");

            let refused = run(request(limit, dry_run)).await;
            assert_eq!(refused.exit_code, 2, "{what}: {}", refused.detail);
            assert_eq!(refused.detail, PRE_WRITE_MEMORY, "{what}");
            let refusal = refusal_of(&refused);
            assert_eq!(refusal["mechanism"], "metadata", "{what}: {refusal}");
            assert_eq!(refusal["observed"], observed.to_string(), "{what}");
            assert_eq!(refusal["phase"], "pre_write", "{what}");
            assert_eq!(refusal["path"], "", "{what}");
            let report: serde_json::Value = serde_json::from_str(&refused.report_json).unwrap();
            assert!(report.get("counts").is_none(), "{what}");
            assert!(refused.unfinished && refused.imported == 0, "{what}");

            // The independent witness of which exit this limit takes.
            let socket = root.path().join("l.sock");
            let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
            let mut heard = request(limit, dry_run);
            heard.socket = Some(socket.clone());
            let heard = run(heard).await;
            drop(listener);
            std::fs::remove_file(&socket).unwrap();
            let expected = match exit {
                MemoryExit::InsidePreparation => PRE_WRITE_MEMORY,
                MemoryExit::AtReportRendering => LISTENING,
            };
            assert_eq!(heard.detail, expected, "{what}");
            assert!(heard.exit_code == 2 && heard.imported == 0, "{what}");

            assert_eq!(fingerprint(&dest), before, "{what}");
            assert_eq!(import_markers(&dest), 1, "{what}");
            assert!(!source.join(".orch-project").exists(), "{what}");
            reports[row] = refused.procedural_exclusion;
        }
        std::fs::remove_dir_all(&padding).unwrap();
        let done = run(ledger_request(root.path(), &source, None, false, true)).await;
        assert_eq!(done.exit_code, 0, "{}", done.detail);
        assert!(!done.unfinished && !has_refusal(&done));
        assert_eq!(import_markers(&dest), 0);
        assert!(source.join(".orch-project").exists());
        reports[2] = done.procedural_exclusion;
        reports
    }

    /// [#758] Spec: an absent owner lock is reported as procedural exclusion. That holds
    /// when the refusal comes before preparation has finished.
    #[tokio::test]
    async fn lock_report_of_a_missing_lock_is_procedural_when_memory_stops_preparation() {
        let _serial = SERIAL.lock().await;
        let reports = lock_reports_around(MemoryExit::InsidePreparation, false).await;
        assert_eq!(reports, [true; 3], "dry run, resume, completing resume");
    }

    #[tokio::test]
    async fn lock_report_of_a_missing_lock_is_procedural_when_memory_stops_report_rendering() {
        let _serial = SERIAL.lock().await;
        let reports = lock_reports_around(MemoryExit::AtReportRendering, false).await;
        assert_eq!(reports, [true; 3], "dry run, resume, completing resume");
    }

    /// The control: the report follows the lock file, so it cannot be a constant.
    #[tokio::test]
    async fn lock_report_of_a_present_lock_is_not_procedural_at_either_memory_exit() {
        let _serial = SERIAL.lock().await;
        let reports = [
            lock_reports_around(MemoryExit::InsidePreparation, true).await,
            lock_reports_around(MemoryExit::AtReportRendering, true).await,
        ];
        assert_eq!(reports, [[false; 3]; 2]);
    }

    /// [#758] A preparation that saw neither a lock nor its absence says so, rather than
    /// reporting a present lock. Another holder is what stops the observation here.
    #[tokio::test]
    async fn lock_report_of_an_unobservable_lock_says_the_state_is_unknown() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        std::fs::create_dir_all(source.join(".orchestry")).unwrap();
        std::fs::write(source.join(".orchestry/.daemon-owner.lock"), "").unwrap();
        let _owner = orch_infra::data_dir::LegacyGuard::acquire(&source.join(".orchestry"))
            .unwrap()
            .unwrap();
        let refused = preflight::prepare_offline_observed(
            source,
            preflight::Options::default(),
            Arc::new(preflight::SystemProbe),
        )
        .await;
        let Err((preflight::PreflightError::Source(_), observed)) = refused else {
            panic!("a held owner lock refuses preparation");
        };
        assert_eq!(observed, None);
        let report = |observed| {
            let mut refused = outcome(2, PRE_WRITE_MEMORY);
            report_exclusion(&mut refused, observed);
            (refused.procedural_exclusion, refused.detail)
        };
        let unknown = format!("{PRE_WRITE_MEMORY}{LOCK_UNKNOWN}");
        assert_eq!(report(observed), (false, unknown));
        // The controls: both known observations keep the plain text.
        assert_eq!(report(Some(false)), (false, PRE_WRITE_MEMORY.to_string()));
        assert_eq!(report(Some(true)), (true, PRE_WRITE_MEMORY.to_string()));
    }

    /// The same refusal as a report: the finding in the list and the terminal object a
    /// caller reads carry the empty path at the root and in a nested directory, while an
    /// item's finding, memory or not, keeps its `.orchestry/` prefix.
    #[tokio::test]
    async fn aggregate_and_item_memory_findings_render_their_own_paths() {
        use orch_infra::import::memory::MemoryLimit;
        let entry = |name: &str| 704 + 6 * u64::try_from(name.len()).unwrap();
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join(".orchestry/tasks")).unwrap();
        std::fs::write(root.path().join(".orchestry/tasks/a.yml"), "").unwrap();
        let full = entry("tasks") + entry("a.yml");
        // One byte short at the root listing, then in the nested one.
        for (limit, scanning) in [(entry("tasks") - 1, "root"), (full - 1, "tasks")] {
            let budget = Budget::new(limit.to_string().parse::<MemoryLimit>().unwrap());
            let report = preflight::preflight(
                root.path().to_owned(),
                preflight::Options::new(budget),
                Arc::new(preflight::SystemProbe),
            )
            .await
            .unwrap();
            let terminal = report_memory_refusal(&report).expect("a memory refusal");
            assert_eq!(terminal.mechanism, Mechanism::Metadata, "{scanning}");
            assert_eq!(terminal.path, "", "{scanning}");
            let rendered: serde_json::Value =
                serde_json::from_str(&render_report(&report).unwrap()).unwrap();
            let listed = &rendered["refusals"]["listed"];
            assert_eq!(listed.as_array().unwrap().len(), 1, "{scanning}: {listed}");
            assert_eq!(listed[0]["rule"], "memory_budget", "{scanning}");
            assert_eq!(listed[0]["path"], "", "{scanning}: {listed}");
        }
        let finding = |rule, path: &str| preflight::Finding {
            path: path.into(),
            rule,
            limit: Some(1),
            observed: None,
            detail: "d".into(),
            mechanism: Some(Mechanism::Orch),
            phase: Some(Phase::PreWrite),
        };
        let mut report = preflight::Report::default();
        report
            .refusals
            .listed
            .push(finding(preflight::MEMORY_RULE, "runs/a.jsonl"));
        // An ordinary finding is never the aggregate sentinel, even at an empty path.
        report.refusals.listed.push(finding("entries", ""));
        let rendered: serde_json::Value =
            serde_json::from_str(&render_report(&report).unwrap()).unwrap();
        let paths: Vec<_> = rendered["refusals"]["listed"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["path"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(paths, [".orchestry/runs/a.jsonl", ".orchestry/"]);
    }

    #[test]
    fn removing_a_fresh_destination_takes_its_own_entries_and_the_home_it_made() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("a/b");
        let dest = home.join("project");
        let (mut wrote, mut created) = (false, Vec::new());
        ensure_data_home(&home, &mut wrote, &mut created).unwrap();
        assert_eq!(created, [root.path().join("a"), home.clone()]);
        let data = acquire_data(&dest, None, &mut wrote).unwrap();
        // What SQLite's open may have left, and nothing else.
        for name in ["orch.db", "orch.db-wal", "orch.db-shm", "orch.db-journal"] {
            std::fs::write(dest.join(name), "").unwrap();
        }
        remove_fresh_destination(Arc::new(data), &dest, &created).unwrap();
        assert!(!root.path().join("a").exists());
    }

    #[test]
    fn removal_never_deletes_an_entry_it_did_not_name_and_keeps_a_home_that_gained_one() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let dest = home.join("project");
        let (mut wrote, mut created) = (false, Vec::new());
        ensure_data_home(&home, &mut wrote, &mut created).unwrap();
        let data = acquire_data(&dest, None, &mut wrote).unwrap();
        std::fs::write(dest.join("stray"), "x").unwrap();
        assert!(remove_fresh_destination(Arc::new(data), &dest, &created).is_err());
        assert_eq!(std::fs::read_to_string(dest.join("stray")).unwrap(), "x");

        // Another entry in a made home directory is not ours to delete either; the
        // destination itself still goes.
        std::fs::remove_dir_all(&home).unwrap();
        let mut created = Vec::new();
        ensure_data_home(&home, &mut wrote, &mut created).unwrap();
        let data = acquire_data(&dest, None, &mut wrote).unwrap();
        std::fs::write(home.join("sibling"), "y").unwrap();
        remove_fresh_destination(Arc::new(data), &dest, &created).unwrap();
        assert!(!dest.exists());
        assert_eq!(std::fs::read_to_string(home.join("sibling")).unwrap(), "y");
    }

    #[tokio::test]
    async fn config_and_indexed_files_are_retained_without_templates() {
        let _serial = SERIAL.lock().await;
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        std::fs::create_dir_all(source.join(".orchestry/tasks")).unwrap();
        for id in ["alpha", "zulu"] {
            std::fs::write(source.join(format!(".orchestry/tasks/{id}.yml")), format!(
                "id: {id}\ntitle: synthetic\ndescription: source file\nstatus: todo\npriority: 1\ncreated_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\nattempts: 0\nmax_attempts: 3\n"
            )).unwrap();
        }
        std::fs::write(
            source.join(".orchestry/tasks/_index.json"),
            r#"[{"id":"zulu"},{"id":"alpha"}]"#,
        )
        .unwrap();
        std::fs::write(
            source.join(".orchestry/config.yml"),
            "scheduling: {max_concurrent_agents: 2}\ncustom: {preapproval: true}\n",
        )
        .unwrap();
        std::fs::create_dir(root.path().join("tmp")).unwrap();
        let dest = root.path().join("destination");
        let result = import_offline(
            ImportRequest {
                source,
                data_home: root.path().join("unused"),
                data_dir: Some(dest.clone()),
                tmp_dir: root.path().join("tmp"),
                socket: None,
                dry_run: false,
                resume: false,
                confirm_preapproval: false,
                memory_limit: None,
                assume_stopped: vec![],
            },
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        assert_eq!(result.exit_code, 0, "{}", result.detail);
        assert!(!result.unfinished);
        assert_eq!(result.imported, 21, "{}", result.detail);
    }

    /// All entity, manifest and progress columns, including revisions.
    fn import_tables(data: &DataDir) -> [Vec<Vec<String>>; 4] {
        use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
        let conn = open_connection(data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        [
            "tasks",
            "project_config",
            "import_manifest",
            "daemon_config",
        ]
        .map(|table| {
            let mut statement = conn.prepare(&format!("SELECT * FROM {table}")).unwrap();
            let columns = statement.column_count();
            let mut rows: Vec<Vec<String>> = statement
                .query_map([], |row| {
                    Ok((0..columns)
                        .map(|index| format!("{:?}", row.get_ref(index).unwrap()))
                        .collect())
                })
                .unwrap()
                .map(Result::unwrap)
                .collect();
            rows.sort();
            rows
        })
    }

    /// A development build stored a `run_cap` of six for a source that sets no
    /// limit. Its unfinished import is refused before any write, in a dry run as
    /// in a resume (T21-O1); without that row the same partial import finishes.
    #[tokio::test]
    async fn unfinished_import_with_a_stored_default_limit_is_refused_before_writing() {
        let _serial = SERIAL.lock().await;
        use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};

        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        let tasks = source.join(".orchestry/tasks");
        std::fs::create_dir_all(&tasks).unwrap();
        std::fs::write(tasks.join("alpha.yml"), "id: alpha\ntitle: synthetic\ndescription: source file\nstatus: todo\npriority: 1\ncreated_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\nattempts: 0\nmax_attempts: 3\n").unwrap();
        std::fs::create_dir(root.path().join("tmp")).unwrap();
        let dest = root.path().join("destination");
        let request = |dry_run, resume| ImportRequest {
            source: source.clone(),
            data_home: root.path().join("unused"),
            data_dir: Some(dest.clone()),
            tmp_dir: root.path().join("tmp"),
            socket: None,
            dry_run,
            resume,
            confirm_preapproval: false,
            memory_limit: None,
            assume_stopped: vec![],
        };
        let holder = Holder {
            kind: LockKind::Import,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "orch import".into(),
        };
        {
            let data = Arc::new(DataDir::acquire(&dest, &holder).unwrap());
            let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
            storage.close().await.unwrap();
            let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
            conn.execute_batch("CREATE TRIGGER hold_completion BEFORE DELETE ON daemon_config WHEN OLD.key LIKE 'import:%' BEGIN SELECT RAISE(ABORT,'synthetic interruption'); END").unwrap();
        }
        let first = import_offline(request(false, true), Arc::new(AtomicBool::new(false))).await;
        assert!(first.unfinished && first.imported > 0, "{}", first.detail);
        // The row and manifest entry the development build wrote besides.
        let before = {
            let data = Arc::new(DataDir::acquire(&dest, &holder).unwrap());
            let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
            conn.execute_batch("DROP TRIGGER hold_completion").unwrap();
            conn.execute(
                "INSERT INTO import_manifest(project_id,entity,entity_id,source_sha256,imported_at) SELECT project_id,'config','run_cap',source_sha256,imported_at FROM import_manifest WHERE entity='config' LIMIT 1",
                [],
            )
            .unwrap();
            // Written plainly, so the deletes below restore the destination.
            conn.execute(
                "INSERT INTO project_config(project_id,key,value,position,revision) SELECT project_id,'run_cap','6',999,1 FROM import_manifest WHERE entity='config' AND entity_id='run_cap'",
                [],
            )
            .unwrap();
            drop(conn);
            import_tables(&data)
        };
        let mut details = Vec::new();
        for (dry_run, resume) in [(true, false), (true, true), (false, false), (false, true)] {
            let refused =
                import_offline(request(dry_run, resume), Arc::new(AtomicBool::new(false))).await;
            assert_eq!(
                (refused.exit_code, refused.unfinished, refused.imported),
                (2, true, 0),
                "{}",
                refused.detail
            );
            details.push(refused.detail);
            let data = DataDir::acquire(&dest, &holder).unwrap();
            assert_eq!(import_tables(&data), before, "{dry_run} {resume}");
        }
        details.dedup();
        assert_eq!(details.len(), 1, "{details:?}");
        assert!(
            details[0].contains("resume refused before writing")
                && details[0].contains("start the import again into a new destination"),
            "{details:?}"
        );
        // Without that row and its entry, the same partial import finishes.
        {
            let data = Arc::new(DataDir::acquire(&dest, &holder).unwrap());
            let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
            conn.execute(
                "DELETE FROM import_manifest WHERE entity='config' AND entity_id='run_cap'",
                [],
            )
            .unwrap();
            conn.execute("DELETE FROM project_config WHERE key='run_cap'", [])
                .unwrap();
        }
        let done = import_offline(request(false, true), Arc::new(AtomicBool::new(false))).await;
        assert_eq!(done.exit_code, 0, "{}", done.detail);
        assert!(!done.unfinished);
    }

    #[tokio::test]
    async fn retained_config_drift_refuses_resume_before_new_tasks() {
        let _serial = SERIAL.lock().await;
        use orch_core::store::StorageExt;
        use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};

        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        let tasks = source.join(".orchestry/tasks");
        std::fs::create_dir_all(&tasks).unwrap();
        std::fs::write(
            source.join(".orchestry/config.yml"),
            "scheduling: {max_concurrent_agents: 2}\n",
        )
        .unwrap();
        let write_task = |id: &str| {
            std::fs::write(tasks.join(format!("{id}.yml")), format!("id: {id}\ntitle: synthetic\ndescription: source file\nstatus: todo\npriority: 1\ncreated_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\nattempts: 0\nmax_attempts: 3\n")).unwrap();
        };
        write_task("alpha");
        std::fs::create_dir(root.path().join("tmp")).unwrap();
        let dest = root.path().join("destination");
        let request = |resume| ImportRequest {
            source: source.clone(),
            data_home: root.path().join("unused"),
            data_dir: Some(dest.clone()),
            tmp_dir: root.path().join("tmp"),
            socket: None,
            dry_run: false,
            resume,
            confirm_preapproval: false,
            memory_limit: None,
            assume_stopped: vec![],
        };
        let holder = Holder {
            kind: LockKind::Import,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "orch import".into(),
        };
        {
            let data = Arc::new(DataDir::acquire(&dest, &holder).unwrap());
            let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
            storage.close().await.unwrap();
            let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
            conn.execute_batch("CREATE TRIGGER hold_completion BEFORE DELETE ON daemon_config WHEN OLD.key LIKE 'import:%' BEGIN SELECT RAISE(ABORT,'synthetic interruption'); END").unwrap();
        }
        let first = import_offline(request(true), Arc::new(AtomicBool::new(false))).await;
        assert_eq!(first.exit_code, 1, "{}", first.detail);
        assert!(first.unfinished);
        assert_eq!(first.imported, 20, "{}", first.detail);
        let before = {
            let data = Arc::new(DataDir::acquire(&dest, &holder).unwrap());
            let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
            conn.execute_batch("DROP TRIGGER hold_completion").unwrap();
            drop(conn);
            let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
            let caller = Caller {
                project: paths::default_name(&source).unwrap(),
                principal: Principal::Owner {
                    identity: "local_owner".into(),
                },
            };
            // Use a normal native update so detail/column integrity remains
            // valid; only comparison with the retained source can find drift.
            storage
                .transaction(caller, orch_core::store::Lane::Entities, |unit| {
                    use orch_core::store::{Entity, EntityKind};
                    let mut record = unit.get(EntityKind::Config, "run_cap")?.unwrap();
                    let Entity::Config(config) = &mut record.entity else {
                        panic!("config row");
                    };
                    assert_eq!(config.value, "2");
                    config.value = "999".into();
                    unit.update(record.entity, record.revision)
                })
                .await
                .unwrap();
            storage.close().await.unwrap();
            drop(storage);
            import_tables(&data)
        };
        // Tasks load before config: without the all-retained pass this new task
        // would commit before the later run_cap drift is noticed.
        write_task("zulu_new");
        let resumed = import_offline(request(true), Arc::new(AtomicBool::new(false))).await;
        assert_eq!(resumed.exit_code, 1, "{}", resumed.detail);
        assert!(resumed.unfinished);
        assert_eq!(resumed.imported, 0, "{}", resumed.detail);
        assert_eq!(
            resumed.detail,
            "native payload check refused resume; import unfinished"
        );
        let data = DataDir::acquire(&dest, &holder).unwrap();
        assert_eq!(import_tables(&data), before);
        let conn = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        let new_tasks: i64 = conn
            .query_row(
                "SELECT count(*) FROM tasks WHERE id='zulu_new'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(new_tasks, 0);
    }
    /// Native rows plus two recovery groups: a running Task, Agent and Run each.
    /// The files are JSON, which the YAML readers accept.
    fn recoverable_source(root: &Path, groups: usize) -> (PathBuf, PathBuf) {
        let orch = root.join("source/.orchestry");
        std::fs::create_dir_all(root.join("tmp")).unwrap();
        let mut running = serde_json::Map::new();
        for i in 0..groups {
            let (task, agent, run) = (format!("task{i}"), format!("agent{i}"), format!("run_{i}"));
            for directory in ["tasks", "agents", "runs"] {
                std::fs::create_dir_all(orch.join(directory)).unwrap();
            }
            std::fs::write(
                orch.join(format!("tasks/{task}.yml")),
                serde_json::json!({
                    "id": task, "title": "synthetic", "description": "d",
                    "status": "in_progress", "priority": 1,
                    "created_at": "2025-01-01T00:00:00.000Z",
                    "updated_at": "2025-01-01T00:00:00.000Z",
                    "attempts": 1, "max_attempts": 3
                })
                .to_string(),
            )
            .unwrap();
            std::fs::write(
                orch.join(format!("agents/{agent}.yml")),
                serde_json::json!({
                    "id": agent, "name": agent, "adapter": "shell",
                    "config": {"approval_policy": "manual"},
                    "status": "running", "current_task": task,
                    "stats": {"tasks_completed": 0, "tasks_failed": 0,
                              "total_runs": 0, "total_runtime_ms": 0},
                    "capabilities": []
                })
                .to_string(),
            )
            .unwrap();
            std::fs::write(
                orch.join(format!("runs/{run}.json")),
                serde_json::json!({
                    "id": run, "task_id": task, "agent_id": agent, "attempt": 1,
                    "status": "running", "started_at": "2025-01-01T00:00:00.000Z",
                    "workspace_path": "/tmp/ws", "prompt": "p"
                })
                .to_string(),
            )
            .unwrap();
            running.insert(
                task.clone(),
                serde_json::json!({"task_id": task, "run_id": run, "agent_id": agent,
                    "pid": 2147483647u32, "started_at": "opaque", "last_event_at": "opaque"}),
            );
        }
        let state = orch.join("state.json");
        std::fs::write(
            &state,
            serde_json::json!({"version": 8, "running": running, "claimed": [],
                "retry_queue": [], "onboardingCompleted": true,
                "stats": {"total_runs": 7}})
            .to_string(),
        )
        .unwrap();
        (root.join("source"), state)
    }

    fn request(root: &Path, source: &Path, resume: bool) -> ImportRequest {
        ImportRequest {
            source: source.to_owned(),
            data_home: root.join("unused"),
            data_dir: Some(root.join("destination")),
            tmp_dir: root.join("tmp"),
            socket: None,
            dry_run: false,
            resume,
            confirm_preapproval: false,
            assume_stopped: vec![],
            memory_limit: None,
        }
    }

    /// Cancelled Runs are the durable result of state recovery groups.
    fn recovered_runs(root: &Path) -> i64 {
        use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
        let holder = Holder {
            kind: LockKind::Import,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "orch import".into(),
        };
        let data = DataDir::acquire(&root.join("destination"), &holder).unwrap();
        open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
            .unwrap()
            .query_row(
                "SELECT count(*) FROM runs WHERE status='cancelled'",
                [],
                |r| r.get(0),
            )
            .unwrap()
    }

    /// A synthetic data home that already holds entries of its own (a file, a nested
    /// directory and a link), at `mode`, so a refusal that touches any of them shows.
    fn populate_home(home: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::create_dir_all(home.join("nested/deeper")).unwrap();
        std::fs::write(home.join("keep.txt"), "synthetic keep").unwrap();
        std::fs::write(home.join("nested/deeper/inner.bin"), [0u8, 1, 2]).unwrap();
        std::os::unix::fs::symlink("keep.txt", home.join("link")).unwrap();
        std::fs::set_permissions(home, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    fn set_mode(path: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    fn mode_of(path: &Path) -> u32 {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(path).unwrap().mode() & 0o7777
    }

    /// Every entry under `root`, root included: kind, bytes or link target, mode,
    /// owner and modification time, so an entry made and removed again shows too.
    fn snapshot(root: &Path) -> std::collections::BTreeMap<PathBuf, String> {
        use std::os::unix::fs::MetadataExt;
        fn describe(path: &Path) -> (String, bool) {
            let meta = std::fs::symlink_metadata(path).unwrap();
            let kind = if meta.file_type().is_symlink() {
                format!("link {:?}", std::fs::read_link(path).unwrap())
            } else if meta.is_dir() {
                "dir".into()
            } else {
                use sha2::{Digest, Sha256};
                format!(
                    "file sha256 {:x}",
                    Sha256::digest(std::fs::read(path).unwrap())
                )
            };
            (
                format!(
                    "{kind} mode {:o} uid {} mtime {}.{}",
                    meta.mode(),
                    meta.uid(),
                    meta.mtime(),
                    meta.mtime_nsec()
                ),
                meta.is_dir(),
            )
        }
        fn walk(dir: &Path, root: &Path, out: &mut std::collections::BTreeMap<PathBuf, String>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                let (text, is_dir) = describe(&path);
                out.insert(path.strip_prefix(root).unwrap().to_owned(), text);
                if is_dir {
                    walk(&path, root, out);
                }
            }
        }
        let mut out = std::collections::BTreeMap::new();
        out.insert(PathBuf::from("."), describe(root).0);
        walk(root, root, &mut out);
        out
    }

    /// Fail naming only the entries that differ between two snapshots.
    #[track_caller]
    fn assert_untouched(
        after: &std::collections::BTreeMap<PathBuf, String>,
        before: &std::collections::BTreeMap<PathBuf, String>,
        context: &str,
    ) {
        let changed: Vec<_> = after
            .keys()
            .chain(before.keys())
            .filter(|key| after.get(*key) != before.get(*key))
            .map(|key| format!("{key:?}: {:?} -> {:?}", before.get(key), after.get(key)))
            .collect();
        assert!(changed.is_empty(), "{context}: changed {changed:#?}");
    }

    /// `ledger_request` against `home`, in the explicit-destination layout or, when
    /// `default_layout`, with the destination derived inside the home as the CLI does.
    fn home_request(
        root: &Path,
        source: &Path,
        home: &Path,
        default_layout: bool,
        (dry_run, resume): (bool, bool),
    ) -> ImportRequest {
        let mut request = ledger_request(root, source, None, dry_run, resume);
        request.data_home = home.to_owned();
        if default_layout {
            request.data_dir = None;
        }
        request
    }

    /// E93. The import writes its project record into the data home last, and that
    /// publication has always refused a home that is not private to its owner, after
    /// the destination, its rows and its blobs were written. The refusal now comes
    /// before the first destination write, names the remedy, and leaves the home, its
    /// mode and every entry in it exactly as they were.
    #[tokio::test]
    async fn an_unsuitable_existing_data_home_is_refused_before_any_write() {
        let _serial = SERIAL.lock().await;
        for default_layout in [false, true] {
            for mode in [0o755, 0o750, 0o705, 0o777] {
                let root = tempfile::tempdir().unwrap();
                let source = ledger_source(root.path(), 1);
                let home = root.path().join("home");
                populate_home(&home, mode);
                let before = snapshot(&home);
                let context = format!("default layout {default_layout}, mode {mode:o}");
                let result = run(home_request(
                    root.path(),
                    &source,
                    &home,
                    default_layout,
                    (false, false),
                ))
                .await;
                assert_eq!(result.exit_code, 2, "{context}: {}", result.detail);
                assert!(!result.unfinished && result.imported == 0, "{context}");
                for expected in [
                    "data home".to_owned(),
                    format!("{mode:04o}"),
                    "import refused before writing, nothing changed".to_owned(),
                    format!("chmod 700 {home:?}"),
                ] {
                    assert!(
                        result.detail.contains(&expected),
                        "{context}: {:?} lacks {expected:?}",
                        result.detail
                    );
                }
                assert_untouched(
                    &snapshot(&home),
                    &before,
                    &format!("{context}: the home was touched"),
                );
                assert_eq!(mode_of(&home), mode, "{context}");
                assert!(!root.path().join("destination").exists(), "{context}");
                assert!(!source.join(".orch-project").exists(), "{context}");
            }
        }
    }

    /// The record directory inside a private home is held to the same rule.
    #[tokio::test]
    async fn an_unsuitable_existing_record_directory_is_refused_before_any_write() {
        let _serial = SERIAL.lock().await;
        for default_layout in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let source = ledger_source(root.path(), 1);
            let home = root.path().join("home");
            populate_home(&home, 0o700);
            let records = home.join("projects");
            std::fs::create_dir(&records).unwrap();
            std::fs::write(records.join("unrelated"), "synthetic record").unwrap();
            set_mode(&records, 0o755);
            let before = snapshot(&home);
            let result = run(home_request(
                root.path(),
                &source,
                &home,
                default_layout,
                (false, false),
            ))
            .await;
            assert_eq!(result.exit_code, 2, "{default_layout}: {}", result.detail);
            assert!(!result.unfinished && result.imported == 0);
            assert!(
                result.detail.contains(&format!("chmod 700 {records:?}")),
                "{}",
                result.detail
            );
            assert_untouched(&snapshot(&home), &before, "{default_layout}");
            assert!(!root.path().join("destination").exists());
        }
    }

    /// A dry run writes nothing and has never read the home's mode, so it still
    /// reports what it reported before; the real import is what refuses.
    #[tokio::test]
    async fn a_dry_run_is_unchanged_by_an_unsuitable_existing_data_home() {
        let _serial = SERIAL.lock().await;
        for default_layout in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let source = ledger_source(root.path(), 1);
            let home = root.path().join("home");
            populate_home(&home, 0o755);
            let before = snapshot(&home);
            let result = run(home_request(
                root.path(),
                &source,
                &home,
                default_layout,
                (true, false),
            ))
            .await;
            assert_eq!(result.exit_code, 0, "{default_layout}: {}", result.detail);
            assert!(
                result
                    .detail
                    .starts_with("dry run; no import batches admitted;")
            );
            assert_untouched(&snapshot(&home), &before, "dry run");
            assert!(!root.path().join("destination").exists());
        }
    }

    /// A resume that would write more rows into a retained prefix refuses first when
    /// the home became unsuitable since, leaving the prefix and the home as they were;
    /// once the owner follows the remedy the same resume finishes.
    #[tokio::test]
    async fn a_resume_refuses_an_unsuitable_data_home_before_writing_and_then_completes() {
        let _serial = SERIAL.lock().await;
        for default_layout in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let source = ledger_source(root.path(), 0);
            // Inject a shortage after shared pre-write admission to leave the
            // unfinished prefix whose data-home protection this test exercises.
            std::fs::remove_file(source.join(".orchestry/runs/run_a.jsonl")).unwrap();
            std::fs::write(
                source.join(".orchestry/tasks/alpha.yml"),
                format!(
                    "id: alpha\ntitle: synthetic\ndescription: {}\nstatus: todo\npriority: 1\ncreated_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\nattempts: 0\nmax_attempts: 3\n",
                    "x".repeat(65_536)
                ),
            )
            .unwrap();
            let home = root.path().join("home");
            populate_home(&home, 0o700);
            let first = home_request(root.path(), &source, &home, default_layout, (false, false));
            let dest = first.data_dir.clone().unwrap_or_else(|| {
                home.join(paths::default_name(&source.canonicalize().unwrap()).unwrap())
            });
            let first = {
                let _hook = staged(dest, leave_at("validation", 22_000_000));
                run(first).await
            };
            assert_eq!(first.exit_code, 1, "{default_layout}: {}", first.detail);
            assert!(first.unfinished);

            // The retained prefix is the destination: inside the home in the default
            // layout, beside it otherwise. Both are watched.
            let watch = || {
                let mut seen = snapshot(&home);
                if !default_layout {
                    let kept = snapshot(&root.path().join("destination"));
                    seen.extend(
                        kept.into_iter()
                            .map(|(k, v)| (Path::new("destination").join(k), v)),
                    );
                }
                seen
            };
            set_mode(&home, 0o755);
            // A dry run over the retained prefix writes nothing and still reports what
            // it did before; it is the real resume that refuses.
            let dry = run(home_request(
                root.path(),
                &source,
                &home,
                default_layout,
                (true, true),
            ))
            .await;
            assert_eq!(dry.exit_code, 0, "{default_layout}: {}", dry.detail);
            assert!(
                dry.detail
                    .starts_with("dry run; no import batches admitted;")
            );
            let retained = watch();
            let refused = run(home_request(
                root.path(),
                &source,
                &home,
                default_layout,
                (false, true),
            ))
            .await;
            assert_eq!(refused.exit_code, 2, "{default_layout}: {}", refused.detail);
            assert!(!refused.unfinished && refused.imported == 0);
            assert!(refused.detail.contains(&format!("chmod 700 {home:?}")));
            assert_untouched(&watch(), &retained, &format!("{default_layout}"));
            assert!(!source.join(".orch-project").exists());

            set_mode(&home, 0o700);
            let done = run(home_request(
                root.path(),
                &source,
                &home,
                default_layout,
                (false, true),
            ))
            .await;
            assert_eq!(done.exit_code, 0, "{default_layout}: {}", done.detail);
            assert!(source.join(".orch-project").exists());
            assert_eq!(mode_of(&home), 0o700);
            assert_eq!(
                std::fs::read_to_string(home.join("keep.txt")).unwrap(),
                "synthetic keep"
            );
        }
    }

    /// What succeeded before still succeeds, with the home's mode and contents kept:
    /// a private home that already has entries (and a private record directory), a
    /// home that does not exist yet, and the replay of a completed import.
    #[tokio::test]
    async fn suitable_and_absent_data_homes_still_import_and_a_completed_replay_is_unchanged() {
        let _serial = SERIAL.lock().await;
        for default_layout in [false, true] {
            // An existing private home, with a private record directory of its own.
            let root = tempfile::tempdir().unwrap();
            let source = ledger_source(root.path(), 1);
            let home = root.path().join("home");
            populate_home(&home, 0o700);
            let records = home.join("projects");
            std::fs::create_dir(&records).unwrap();
            std::fs::write(records.join("unrelated"), "synthetic record").unwrap();
            set_mode(&records, 0o700);
            let result = run(home_request(
                root.path(),
                &source,
                &home,
                default_layout,
                (false, false),
            ))
            .await;
            assert_eq!(result.exit_code, 0, "{default_layout}: {}", result.detail);
            assert_eq!((mode_of(&home), mode_of(&records)), (0o700, 0o700));
            assert_eq!(
                std::fs::read_to_string(home.join("keep.txt")).unwrap(),
                "synthetic keep"
            );
            assert_eq!(
                std::fs::read_to_string(records.join("unrelated")).unwrap(),
                "synthetic record"
            );
            assert!(source.join(".orch-project").exists());

            // The replay of a completed import is refused before any write while the
            // home is not private, by the project record read that has always come
            // first (its detail says nothing of the mode: that wording is unchanged),
            // and it reports completion once the home is private again.
            let completed = snapshot(&home);
            set_mode(&home, 0o755);
            let held = snapshot(&home);
            let refused = run(home_request(
                root.path(),
                &source,
                &home,
                default_layout,
                (false, true),
            ))
            .await;
            assert_eq!(refused.exit_code, 2, "{default_layout}: {}", refused.detail);
            assert!(
                refused.detail.starts_with("project record "),
                "{}",
                refused.detail
            );
            assert_untouched(&snapshot(&home), &held, "{default_layout}");
            set_mode(&home, 0o700);
            assert_untouched(&snapshot(&home), &completed, "{default_layout}");
            let replayed = run(home_request(
                root.path(),
                &source,
                &home,
                default_layout,
                (false, true),
            ))
            .await;
            assert_eq!(
                replayed.exit_code, 0,
                "{default_layout}: {}",
                replayed.detail
            );
            assert_eq!(replayed.detail, "import already complete");

            // A home that does not exist yet is made private and then holds the record.
            let fresh = tempfile::tempdir().unwrap();
            let fresh_source = ledger_source(fresh.path(), 1);
            let absent = fresh.path().join("not/yet/home");
            let result = run(home_request(
                fresh.path(),
                &fresh_source,
                &absent,
                default_layout,
                (false, false),
            ))
            .await;
            assert_eq!(result.exit_code, 0, "{default_layout}: {}", result.detail);
            assert_eq!(mode_of(&absent), 0o700);
            assert_eq!(mode_of(&absent.join("projects")), 0o700);
        }
    }

    /// The work counters are process-global: tests that run an import serialize.
    static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    fn observed() -> std::rc::Rc<std::cell::RefCell<Vec<StateBoundary>>> {
        Default::default()
    }

    struct ClearFault;
    impl Drop for ClearFault {
        fn drop(&mut self) {
            fault::clear();
        }
    }

    const REFUSED: &str =
        "state source bytes changed before the first state step; import unfinished";

    #[tokio::test]
    async fn an_injected_verifier_failure_before_the_first_state_step_refuses_before_any_progress()
    {
        let _serial = SERIAL.lock().await;
        let _clear = ClearFault;
        let root = tempfile::tempdir().unwrap();
        let (source, _) = recoverable_source(root.path(), 2);
        let seen = observed();
        let log = seen.clone();
        fault::install(Box::new(move |boundary| {
            log.borrow_mut().push(boundary);
            boundary == StateBoundary::BeforeFirstStateStep
        }));
        let first = import_offline(
            request(root.path(), &source, false),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        assert_eq!(
            (first.exit_code, first.unfinished),
            (1, true),
            "{}",
            first.detail
        );
        assert_eq!(first.detail, REFUSED);
        // Point 5 follows point 4, after every native row, and precedes every state step.
        assert_eq!(
            *seen.borrow(),
            [
                StateBoundary::AfterFirstValidation,
                StateBoundary::BeforeFirstStateStep
            ]
        );
        // Every native row (config, Tasks, Agents, Runs) precedes the refused boundary.
        assert_eq!(first.imported, 24, "{}", first.detail);
        assert_eq!(
            recovered_runs(root.path()),
            0,
            "no state progress was written"
        );

        // The identical source then resumes: every boundary is observed in order
        // and both recovery groups commit.
        seen.borrow_mut().clear();
        let log = seen.clone();
        fault::install(Box::new(move |boundary| {
            log.borrow_mut().push(boundary);
            false
        }));
        let resumed = import_offline(
            request(root.path(), &source, true),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        assert_eq!(
            (resumed.exit_code, resumed.unfinished),
            (0, false),
            "{}",
            resumed.detail
        );
        assert_eq!(
            *seen.borrow(),
            [
                StateBoundary::AfterFirstValidation,
                StateBoundary::BeforeFirstStateStep,
                StateBoundary::AfterLastStateStep
            ]
        );
        assert_eq!(recovered_runs(root.path()), 2);
    }

    #[tokio::test]
    async fn a_persistent_same_size_rewrite_after_native_work_is_refused_before_the_first_state_step()
     {
        use std::io::{Read, Seek, SeekFrom, Write};
        use std::os::unix::fs::MetadataExt;
        let _serial = SERIAL.lock().await;
        let _clear = ClearFault;
        let root = tempfile::tempdir().unwrap();
        let (source, state) = recoverable_source(root.path(), 2);
        let original = std::fs::read(&state).unwrap();
        let (inode, length) = {
            let meta = std::fs::metadata(&state).unwrap();
            (meta.ino(), meta.len())
        };
        // After the native rows and before point 5, rewrite one byte in place:
        // same inode, same size. Only a byte hash can see it; it persists.
        let path = state.clone();
        let seen = observed();
        let log = seen.clone();
        fault::install(Box::new(move |boundary| {
            log.borrow_mut().push(boundary);
            if boundary == StateBoundary::BeforeFirstStateStep {
                let mut file = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&path)
                    .unwrap();
                let at = 20;
                let mut byte = [0u8];
                file.seek(SeekFrom::Start(at)).unwrap();
                file.read_exact(&mut byte).unwrap();
                file.seek(SeekFrom::Start(at)).unwrap();
                file.write_all(&[if byte[0] == b'x' { b'y' } else { b'x' }])
                    .unwrap();
            }
            false
        }));
        let first = import_offline(
            request(root.path(), &source, false),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let meta = std::fs::metadata(&state).unwrap();
        assert_eq!((meta.ino(), meta.len()), (inode, length));
        assert_ne!(std::fs::read(&state).unwrap(), original);
        assert_eq!(
            (first.exit_code, first.unfinished),
            (1, true),
            "{}",
            first.detail
        );
        assert_eq!(first.detail, REFUSED);
        assert_eq!(recovered_runs(root.path()), 0);
        assert_eq!(seen.borrow().len(), 2);

        // A fresh invocation authenticates the bytes it finds, so restoring the
        // original bytes lets the same destination resume to the same result.
        fault::clear();
        std::fs::write(&state, &original).unwrap();
        let restored = import_offline(
            request(root.path(), &source, true),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        assert_eq!(
            (restored.exit_code, restored.unfinished),
            (0, false),
            "{}",
            restored.detail
        );
        assert_eq!(recovered_runs(root.path()), 2);
    }
    /// Leave both recovery groups committed and completion not reached, so the next
    /// resume finds the state complete and owes only what its names add (R119).
    async fn recovered_without_completion(root: &Path) -> (PathBuf, PathBuf) {
        let (source, state) = recoverable_source(root, 2);
        fault::install(Box::new(|boundary| {
            boundary == StateBoundary::AfterLastStateStep
        }));
        let first = import_offline(
            request(root, &source, false),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        fault::clear();
        assert_eq!(
            (first.exit_code, first.unfinished),
            (1, true),
            "{}",
            first.detail
        );
        assert_eq!(recovered_runs(root), 2);
        assert!(statements(root).is_empty());
        (source, state)
    }

    fn naming(root: &Path, source: &Path) -> ImportRequest {
        ImportRequest {
            assume_stopped: vec!["run_0".into(), "run_1".into()],
            ..request(root, source, true)
        }
    }

    /// The owner's statements as a cold reader finds them: run id and first time.
    fn statements(root: &Path) -> Vec<(String, i64)> {
        use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
        let holder = Holder {
            kind: LockKind::Import,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "orch import".into(),
        };
        let data = DataDir::acquire(&root.join("destination"), &holder).unwrap();
        let conn = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        conn.prepare(
            "SELECT entity_id,imported_at FROM import_manifest
             WHERE entity='assume_stopped' ORDER BY entity_id",
        )
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
    }

    fn run_ids(rows: &[(String, i64)]) -> Vec<&str> {
        rows.iter().map(|(run, _)| run.as_str()).collect()
    }

    #[tokio::test]
    async fn each_statement_catch_up_write_passes_the_daemon_gates() {
        #[derive(Clone, Copy, Debug)]
        enum Stop {
            Cancel,
            Identity,
            Floor,
        }
        const CHANGED: &str = "state source changed or cancelled; import unfinished";
        let _serial = SERIAL.lock().await;
        let _clear = ClearFault;
        for stop in [Stop::Cancel, Stop::Identity, Stop::Floor] {
            // Stop before the first write of the catch-up, then between its writes.
            for written in 0..2usize {
                let what = format!("{stop:?} after {written}");
                let root = tempfile::tempdir().unwrap();
                let (source, state) = recovered_without_completion(root.path()).await;
                let aside = state.with_extension("aside");
                let cancel = Arc::new(AtomicBool::new(false));
                let refused = {
                    let (flag, state, aside) = (cancel.clone(), state.clone(), aside.clone());
                    let mut reached = 0;
                    let _hook = staged(
                        root.path().join("destination"),
                        Box::new(move |at, _| {
                            if at != "statement_write" {
                                return Vec::new();
                            }
                            if reached == written {
                                match stop {
                                    Stop::Cancel => flag.store(true, Ordering::Relaxed),
                                    Stop::Identity => {
                                        std::fs::rename(&state, &aside).unwrap();
                                        std::fs::copy(&aside, &state).unwrap();
                                    }
                                    Stop::Floor => fault::set_floor_below(true),
                                }
                            }
                            reached += 1;
                            Vec::new()
                        }),
                    );
                    import_offline(naming(root.path(), &source), cancel.clone()).await
                };
                fault::clear();
                assert_eq!(
                    (refused.exit_code, refused.unfinished),
                    (1, true),
                    "{what}: {}",
                    refused.detail
                );
                let expected = match stop {
                    Stop::Floor => "disk below floor before a statement write; import unfinished",
                    _ => CHANGED,
                };
                assert_eq!(refused.detail, expected, "{what}");
                let kept = statements(root.path());
                assert_eq!(run_ids(&kept), ["run_0", "run_1"][..written], "{what}");

                if aside.exists() {
                    std::fs::rename(&aside, &state).unwrap();
                }
                let resumed = import_offline(
                    naming(root.path(), &source),
                    Arc::new(AtomicBool::new(false)),
                )
                .await;
                assert_eq!(resumed.exit_code, 0, "{what}: {}", resumed.detail);
                let all = statements(root.path());
                assert_eq!(run_ids(&all), ["run_0", "run_1"], "{what}");
                assert_eq!(all[..written], kept[..], "{what}");
            }
        }
    }

    #[tokio::test]
    async fn a_statement_catch_up_on_a_complete_state_observes_the_source_bytes_first() {
        let _serial = SERIAL.lock().await;
        let _clear = ClearFault;
        let root = tempfile::tempdir().unwrap();
        let (source, state) = recovered_without_completion(root.path()).await;
        let original = std::fs::read(&state).unwrap();
        // Same inode and size: only the byte observation can see it.
        let mut rewritten = original.clone();
        rewritten[20] = if rewritten[20] == b'x' { b'y' } else { b'x' };
        let seen = observed();
        let log = seen.clone();
        let path = state.clone();
        fault::install(Box::new(move |boundary| {
            log.borrow_mut().push(boundary);
            if boundary == StateBoundary::BeforeFirstStateStep {
                std::fs::write(&path, &rewritten).unwrap();
            }
            false
        }));
        let refused = import_offline(
            naming(root.path(), &source),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        assert_eq!(
            (refused.exit_code, refused.unfinished),
            (1, true),
            "{}",
            refused.detail
        );
        assert_eq!(refused.detail, REFUSED);
        assert_eq!(
            *seen.borrow(),
            [
                StateBoundary::AfterFirstValidation,
                StateBoundary::BeforeFirstStateStep
            ]
        );
        assert!(statements(root.path()).is_empty());

        std::fs::write(&state, &original).unwrap();
        seen.borrow_mut().clear();
        let log = seen.clone();
        fault::install(Box::new(move |boundary| {
            log.borrow_mut().push(boundary);
            false
        }));
        let resumed = import_offline(
            naming(root.path(), &source),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        assert_eq!(resumed.exit_code, 0, "{}", resumed.detail);
        assert_eq!(
            *seen.borrow(),
            [
                StateBoundary::AfterFirstValidation,
                StateBoundary::BeforeFirstStateStep,
                StateBoundary::AfterLastStateStep
            ]
        );
        assert_eq!(run_ids(&statements(root.path())), ["run_0", "run_1"]);
    }

    #[tokio::test]
    async fn the_restored_boundary_adds_one_constant_source_pass_at_1x_2x_and_4x() {
        use orch_infra::import::work::{self, Counter};
        let _serial = SERIAL.lock().await;
        let _clear = ClearFault;
        let mut evidence = Vec::new();
        for groups in [32usize, 64, 128] {
            let root = tempfile::tempdir().unwrap();
            let (source, state) = recoverable_source(root.path(), groups);
            let length = std::fs::metadata(&state).unwrap().len();
            let seen = observed();
            let log = seen.clone();
            fault::install(Box::new(move |boundary| {
                log.borrow_mut().push(boundary);
                false
            }));
            work::reset();
            let done = import_offline(
                request(root.path(), &source, false),
                Arc::new(AtomicBool::new(false)),
            )
            .await;
            assert_eq!(
                (done.exit_code, done.unfinished),
                (0, false),
                "{}",
                done.detail
            );
            assert_eq!(recovered_runs(root.path()), groups as i64);
            // Every pass reads the whole document once, whatever its size: the two
            // rechecks before destination creation (2 and 3), boundaries 4, 5 and
            // 6, and the two legacy-baseline rechecks that bracket the completion.
            assert_eq!(
                *seen.borrow(),
                [
                    StateBoundary::AfterFirstValidation,
                    StateBoundary::BeforeFirstStateStep,
                    StateBoundary::AfterLastStateStep
                ]
            );
            let hashed = work::get(Counter::StateSourceBytesHashed);
            assert_eq!(hashed, 7 * length, "{groups} groups");
            evidence.push((
                hashed / length,
                work::get(Counter::StatePrefixRowsRevisited),
                work::get(Counter::StatePlanRowsEncoded),
                work::get(Counter::StateIndexKeyBytes),
                work::get(Counter::StateLookupRowsVisited),
                work::get(Counter::StateColdTransitions),
                work::get(Counter::ColdTransitions),
            ));
        }
        eprintln!(
            "daemon state passes/prefix/plan/key-bytes/scans/state-cold/task-cold 1x/2x/4x={evidence:?}"
        );
        for row in &evidence {
            assert_eq!(row.4, 0, "source-sized identity lookup remains");
            assert!(row.5 <= 4 && row.6 <= 2, "spurious cold transition");
        }
        for pair in evidence.windows(2) {
            assert_eq!(
                pair[0].0, pair[1].0,
                "source passes must not grow with size"
            );
            assert!(pair[1].1 <= 2 * pair[0].1 + 64);
            assert!(pair[1].2 <= 2 * pair[0].2 + 64);
            assert!(pair[1].3 <= 2 * pair[0].3 + 1024);
            assert_eq!((pair[0].5, pair[0].6), (pair[1].5, pair[1].6));
        }
    }

    /// How long a reader fixture may take to announce that it is attached. Far
    /// above its normal start (an interpreter and one read transaction) and far
    /// below the time a stuck setup should be allowed to hold a test run.
    const READER_READY_DEADLINE: std::time::Duration = std::time::Duration::from_secs(30);

    /// Why a reader fixture was refused before it was handed to a test.
    #[derive(Debug, PartialEq, Eq)]
    enum ReaderSetupFailure {
        /// No announcement arrived within the deadline.
        TimedOut,
        /// The fixture closed its output, or wrote bytes that are not text,
        /// before announcing itself.
        Closed,
        /// The first line was not the announcement.
        Unexpected(String),
    }

    /// Owns a fixture process from the moment it is spawned: dropping it kills
    /// and reaps the process, whatever stopped the test that held it.
    struct ReaderProcess(std::process::Child);
    impl Drop for ReaderProcess {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    /// An independent read-only reader of a destination, in its own process and
    /// holding a read transaction until `release` is called, like the observers
    /// that attach to a destination while the importer starts.
    struct AttachedReader(ReaderProcess);
    impl AttachedReader {
        /// The real fixture: the interpreter reading `destination`'s database.
        fn command(destination: &Path) -> std::process::Command {
            let mut command = python(
                destination.parent().unwrap(),
                "import sqlite3,sys;c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True);c.execute('BEGIN');c.execute('SELECT count(*) FROM sqlite_master').fetchall();print('attached',flush=True);sys.stdin.read()",
            );
            command.arg(destination.join("orch.db"));
            command
        }

        fn attach(destination: &Path) -> Self {
            match Self::start(
                Self::command(destination),
                "attached",
                READER_READY_DEADLINE,
            ) {
                Ok(reader) => reader,
                Err((pid, failure)) => {
                    panic!("reader fixture {pid} was not attached: {failure:?}")
                }
            }
        }

        /// Spawns `command` with piped input and output and waits at most
        /// `deadline` for its first output line to equal `ready`. A refused
        /// fixture is killed and reaped before this returns, and its pid is
        /// returned with the reason.
        fn start(
            mut command: std::process::Command,
            ready: &str,
            deadline: std::time::Duration,
        ) -> Result<Self, (u32, ReaderSetupFailure)> {
            use std::io::BufRead;
            use std::process::Stdio;
            use std::sync::mpsc::RecvTimeoutError;
            let child = command
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            let pid = child.id();
            // From here on every exit path, including a panic, reaps the child.
            let mut process = ReaderProcess(child);
            let output = process.0.stdout.take().unwrap();
            let (sender, receiver) = std::sync::mpsc::channel();
            // The read cannot be interrupted, so it runs on its own thread; killing
            // the process closes the pipe and ends that thread.
            std::thread::spawn(move || {
                let mut line = String::new();
                let read = std::io::BufReader::new(output).read_line(&mut line);
                let _ = sender.send(read.map(|read| (read, line)));
            });
            let failure = match receiver.recv_timeout(deadline) {
                Ok(Ok((_, line))) if line.trim() == ready => return Ok(Self(process)),
                Ok(Ok((0, _))) | Ok(Err(_)) | Err(RecvTimeoutError::Disconnected) => {
                    ReaderSetupFailure::Closed
                }
                Ok(Ok((_, line))) => ReaderSetupFailure::Unexpected(line.trim().to_string()),
                Err(RecvTimeoutError::Timeout) => ReaderSetupFailure::TimedOut,
            };
            drop(process);
            Err((pid, failure))
        }

        fn pid(&self) -> u32 {
            self.0.0.id()
        }

        fn release(mut self) {
            drop(self.0.0.stdin.take());
            assert!(self.0.0.wait().unwrap().success());
        }
    }

    /// A stand-in fixture: the same interpreter and the same pipes as the real
    /// reader, running a script that behaves the way a stuck or failing one would.
    fn fake_reader(script: &str) -> std::process::Command {
        python(Path::new("/"), script)
    }

    /// Far above a kill and a reap, far below the 30 s the scripts would run.
    const PROMPT: std::time::Duration = std::time::Duration::from_secs(20);

    fn refused(
        script: &str,
        deadline: std::time::Duration,
    ) -> ((u32, ReaderSetupFailure), std::time::Duration) {
        let started = std::time::Instant::now();
        match AttachedReader::start(fake_reader(script), "attached", deadline) {
            Ok(_) => panic!("the fixture must be refused"),
            Err(error) => {
                let elapsed = started.elapsed();
                // The scripts that outlive the test would run for 30 s: a refusal
                // that waited for one of them to exit on its own was not a kill.
                assert!(elapsed < PROMPT, "{elapsed:?}");
                (error, elapsed)
            }
        }
    }

    fn attached(script: &str) -> AttachedReader {
        match AttachedReader::start(fake_reader(script), "attached", READER_READY_DEADLINE) {
            Ok(reader) => reader,
            Err(error) => panic!("the fixture announces itself at once: {error:?}"),
        }
    }

    /// A reaped process leaves nothing behind, not even a zombie entry.
    fn is_reaped(pid: u32) -> bool {
        !Path::new(&format!("/proc/{pid}")).exists()
    }

    #[test]
    fn a_reader_that_announces_itself_is_attached_and_released_in_order() {
        let reader = attached("print('attached', flush=True)\nimport sys\nsys.stdin.read()");
        reader.release();
    }

    #[test]
    fn an_attached_reader_that_is_dropped_is_killed_and_reaped() {
        let reader = attached("print('attached', flush=True)\nimport time\ntime.sleep(30)");
        let pid = reader.pid();
        let started = std::time::Instant::now();
        drop(reader);
        assert!(is_reaped(pid));
        assert!(started.elapsed() < PROMPT, "{:?}", started.elapsed());
    }

    #[test]
    fn a_reader_that_never_announces_itself_is_refused_as_timed_out() {
        let ((_, failure), _) = refused(
            "import time\ntime.sleep(30)",
            std::time::Duration::from_millis(300),
        );
        assert_eq!(failure, ReaderSetupFailure::TimedOut);
    }

    #[test]
    fn a_reader_that_never_announces_itself_is_refused_within_the_deadline_not_at_its_exit() {
        let ((_, _), elapsed) = refused(
            "import time\ntime.sleep(30)",
            std::time::Duration::from_millis(300),
        );
        assert!(
            elapsed >= std::time::Duration::from_millis(300),
            "{elapsed:?}"
        );
    }

    #[test]
    fn a_reader_that_never_announces_itself_is_reaped_when_refused() {
        let ((pid, _), _) = refused(
            "import time\ntime.sleep(30)",
            std::time::Duration::from_millis(300),
        );
        assert!(is_reaped(pid));
    }

    #[test]
    fn a_reader_that_exits_before_announcing_is_refused_as_closed_and_reaped() {
        let ((pid, failure), _) = refused("raise SystemExit(3)", READER_READY_DEADLINE);
        assert_eq!(failure, ReaderSetupFailure::Closed);
        assert!(is_reaped(pid));
    }

    #[test]
    fn the_real_fixture_on_a_missing_database_is_refused_as_closed_and_reaped() {
        let root = tempfile::tempdir().unwrap();
        let destination = root.path().join("destination");
        match AttachedReader::start(
            AttachedReader::command(&destination),
            "attached",
            READER_READY_DEADLINE,
        ) {
            Ok(_) => panic!("a reader of a missing database must be refused"),
            Err((pid, failure)) => {
                assert_eq!(failure, ReaderSetupFailure::Closed);
                assert!(is_reaped(pid));
            }
        }
    }

    #[test]
    fn a_reader_that_announces_something_else_is_refused_and_reaped() {
        let ((pid, failure), _) = refused(
            "print('busy', flush=True)\nimport time\ntime.sleep(30)",
            READER_READY_DEADLINE,
        );
        assert_eq!(failure, ReaderSetupFailure::Unexpected("busy".to_string()));
        assert!(is_reaped(pid));
    }

    /// A one-task source and a destination that already holds an empty database
    /// file, so that a resume opens the writer on a file others can attach to.
    fn resumable_destination(root: &Path) -> PathBuf {
        let source = root.join("source");
        let tasks = source.join(".orchestry/tasks");
        std::fs::create_dir_all(&tasks).unwrap();
        std::fs::write(tasks.join("alpha.yml"), "id: alpha\ntitle: synthetic\ndescription: source file\nstatus: todo\npriority: 1\ncreated_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\nattempts: 0\nmax_attempts: 3\n").unwrap();
        std::fs::create_dir(root.join("tmp")).unwrap();
        let holder = Holder {
            kind: LockKind::Import,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "orch import".into(),
        };
        let dest = root.join("destination");
        let data = DataDir::acquire(&dest, &holder).unwrap();
        // An empty database file that is already in write-ahead-log mode is at
        // schema version zero: the import must run every migration, and it leaves
        // the log for the rollback journal first, which is the switch that readers
        // attached to the file refuse.
        {
            use std::os::unix::fs::OpenOptionsExt;
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(dest.join("orch.db"))
                .unwrap();
        }
        let output = python(
            root,
            "import sqlite3,sys;c=sqlite3.connect(sys.argv[1]);assert c.execute('PRAGMA journal_mode=WAL').fetchall()==[('wal',)];c.close()",
        )
        .arg(dest.join("orch.db"))
        .output()
        .unwrap();
        assert!(output.status.success(), "{output:?}");
        drop(data);
        source
    }

    #[tokio::test]
    async fn a_reader_attached_for_the_whole_window_is_refused_as_busy_and_the_resume_completes() {
        let _serial = SERIAL.lock().await;
        let root = tempfile::tempdir().unwrap();
        let source = resumable_destination(root.path());
        let reader = AttachedReader::attach(&root.path().join("destination"));
        let started = std::time::Instant::now();
        let refused = import_offline(
            request(root.path(), &source, true),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        assert_eq!(refused.exit_code, 1, "{}", refused.detail);
        assert!(refused.unfinished);
        assert_eq!(refused.imported, 0);
        assert_eq!(refused.detail, StartupStop::DatabaseBusy.detail());
        assert!(
            started.elapsed() >= std::time::Duration::from_secs(4),
            "the switch was retried for the connection's budget, not refused at once: {:?}",
            started.elapsed()
        );
        assert!(!source.join(".orch-project").exists());
        reader.release();
        let resumed = import_offline(
            request(root.path(), &source, true),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        assert_eq!(resumed.exit_code, 0, "{}", resumed.detail);
        assert!(!resumed.unfinished);
        assert!(source.join(".orch-project").exists());
    }

    #[tokio::test]
    async fn a_short_lived_reader_does_not_stop_the_import() {
        let _serial = SERIAL.lock().await;
        let root = tempfile::tempdir().unwrap();
        let source = resumable_destination(root.path());
        let reader = AttachedReader::attach(&root.path().join("destination"));
        // Detach shortly after the importer starts, from another thread, while
        // the importer's own switch is waiting on it.
        let release = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(400));
            reader.release();
        });
        let result = import_offline(
            request(root.path(), &source, true),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        release.join().unwrap();
        assert_eq!(result.exit_code, 0, "{}", result.detail);
        assert!(!result.unfinished);
        assert!(source.join(".orch-project").exists());
    }

    #[test]
    fn every_startup_stage_has_its_own_fixed_detail() {
        let floor = SqliteError::DiskFloor {
            available: 1,
            required: 2,
        };
        let stages = [
            StartupStop::of_open(&floor),
            StartupStop::FloorUnreadable,
            StartupStop::of_open(&SqliteError::Overloaded),
            StartupStop::WorkerFailed,
        ];
        assert_eq!(stages[0], StartupStop::FloorBelow);
        assert_eq!(stages[2], StartupStop::OpenFailed);
        let mut details: Vec<&str> = [StartupStop::DatabaseBusy]
            .into_iter()
            .chain(stages)
            .map(StartupStop::detail)
            .collect();
        details.sort();
        details.dedup();
        assert_eq!(details.len(), 5, "{details:?}");
        for detail in details {
            assert!(
                detail.starts_with("cannot start native writer: "),
                "{detail}"
            );
            assert!(!detail.contains(['/', '\\']) && !detail.chars().any(|c| c.is_ascii_digit()));
        }
    }

    #[tokio::test]
    async fn cancelled_completed_repair_leaves_the_pointer_missing() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        std::fs::create_dir_all(source.join(".orchestry")).unwrap();
        let tmp = root.path().join("tmp");
        std::fs::create_dir(&tmp).unwrap();
        let request = || ImportRequest {
            source: source.clone(),
            data_home: root.path().join("home"),
            data_dir: None,
            tmp_dir: tmp.clone(),
            socket: None,
            dry_run: false,
            resume: false,
            confirm_preapproval: false,
            memory_limit: None,
            assume_stopped: Vec::new(),
        };
        let completed = import_offline(request(), Arc::new(AtomicBool::new(false))).await;
        assert_eq!(completed.exit_code, 0, "{}", completed.detail);
        std::fs::remove_file(source.join(".orch-project")).unwrap();
        let cancelled = import_offline(request(), Arc::new(AtomicBool::new(true))).await;
        assert_eq!(cancelled.exit_code, 1, "{}", cancelled.detail);
        assert!(!source.join(".orch-project").exists());
    }
    #[tokio::test]
    async fn completed_repair_refuses_an_active_legacy_owner() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        std::fs::create_dir_all(source.join(".orchestry")).unwrap();
        let tmp = root.path().join("tmp");
        std::fs::create_dir(&tmp).unwrap();
        let request = || ImportRequest {
            source: source.clone(),
            data_home: root.path().join("home"),
            data_dir: None,
            tmp_dir: tmp.clone(),
            socket: None,
            dry_run: false,
            resume: false,
            confirm_preapproval: false,
            memory_limit: None,
            assume_stopped: Vec::new(),
        };
        assert_eq!(
            import_offline(request(), Arc::new(AtomicBool::new(false)))
                .await
                .exit_code,
            0
        );
        std::fs::remove_file(source.join(".orch-project")).unwrap();
        std::fs::write(
            source.join(".orchestry/.daemon-owner.lock"),
            b"synthetic owner",
        )
        .unwrap();
        let _owner = orch_infra::data_dir::LegacyGuard::acquire(&source.join(".orchestry"))
            .unwrap()
            .unwrap();
        let refused = import_offline(request(), Arc::new(AtomicBool::new(false))).await;
        assert_eq!(refused.exit_code, 2, "{}", refused.detail);
        assert!(!source.join(".orch-project").exists());
    }

    // ---- E104: the fixed-heap Task-identity gate ----

    /// The original E26 fixture's Task identity length, one past 12 MiB.
    const LONG_TASK_BYTES: usize = 12_582_913;

    /// One Run file whose Task ID has `task_bytes` bytes. Synthetic.
    fn write_run(source: &Path, name: &str, id: &str, task_bytes: usize) {
        std::fs::create_dir_all(source.join(".orchestry/runs")).unwrap();
        std::fs::write(
            source.join(format!(".orchestry/runs/{name}.json")),
            serde_json::json!({
                "id": id, "task_id": "x".repeat(task_bytes), "agent_id": "agent", "attempt": 1,
                "status": "failed", "started_at": "2025-01-01T00:00:00.000Z",
                "workspace_path": "/tmp/ws", "prompt": "p"
            })
            .to_string(),
        )
        .unwrap();
    }
    fn is_fixed_heap_refusal(result: &ImportOutcome) -> bool {
        result.detail == FIXED_HEAP_PRE_WRITE
    }

    #[tokio::test]
    async fn a_task_id_beyond_the_fixed_heap_is_refused_before_any_write_in_both_modes() {
        // E104 TV-1.
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 1);
        write_run(&source, "run_long", "run_long", LONG_TASK_BYTES);
        let before = std::fs::read(source.join(".orchestry/runs/run_long.json")).unwrap();
        let mut reports = Vec::new();
        for dry_run in [true, false] {
            let result = run(ledger_request(root.path(), &source, None, dry_run, false)).await;
            assert_eq!(result.exit_code, 2, "{dry_run}: {}", result.detail);
            assert!(
                is_fixed_heap_refusal(&result),
                "{dry_run}: {}",
                result.detail
            );
            assert!(!result.unfinished && result.imported == 0, "{dry_run}");
            let refusal = refusal_of(&result);
            assert_eq!(refusal["mechanism"], "sqlite_heap");
            assert_eq!(refusal["phase"], "pre_write");
            assert_eq!(refusal["limit"], MemoryLimit::DEFAULT.bytes());
            assert_eq!(refusal["observed"], "138019129");
            assert_eq!(refusal["path"], ".orchestry/runs/run_long.json");
            assert!(!root.path().join("destination").exists(), "{dry_run}");
            assert!(!source.join(".orch-project").exists(), "{dry_run}");
            reports.push(result.report_json);
        }
        assert_eq!(
            reports[0], reports[1],
            "a dry run and an import report alike"
        );
        assert_eq!(
            std::fs::read(source.join(".orchestry/runs/run_long.json")).unwrap(),
            before
        );
        // The limit changes nothing: the heap is fixed whatever the selection.
        let large = run(ledger_request(
            root.path(),
            &source,
            Some("9223372036854775807"),
            true,
            false,
        ))
        .await;
        assert!(is_fixed_heap_refusal(&large), "{}", large.detail);
        assert_eq!(refusal_of(&large)["limit"], 9_223_372_036_854_775_807u64);
    }

    #[tokio::test]
    async fn the_gate_names_the_first_offending_run_in_import_order() {
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 1);
        // Listed in file-name order: the short Run first, then two offenders.
        write_run(&source, "run_a1", "run_a1", 1_000);
        write_run(&source, "run_b2", "run_b2", 12_237_332);
        write_run(&source, "run_c3", "run_c3", 12_237_333);
        let result = run(ledger_request(root.path(), &source, None, true, false)).await;
        assert!(is_fixed_heap_refusal(&result), "{}", result.detail);
        let refusal = refusal_of(&result);
        assert_eq!(refusal["path"], ".orchestry/runs/run_b2.json");
        assert_eq!(refusal["observed"], "134217738");
    }

    #[tokio::test]
    async fn the_gate_refuses_a_retained_destination_and_leaves_it_as_it_was() {
        // E104 TV-6 in kind (the nonempty prefix here comes from an event file, not from
        // the old binary), and the policy that a source-only gate also refuses an
        // out-of-policy retained destination.
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 3);
        let dest = root.path().join("destination");
        let first = unfinished_event_prefix(root.path(), &source, false).await;
        assert_eq!(first.exit_code, 1, "{}", first.detail);
        write_run(&source, "run_long", "run_long", LONG_TASK_BYTES);
        let before = fingerprint(&dest);
        // Both modes, and the write without --resume, which would otherwise be refused for
        // lacking it: the gate comes first.
        for (dry_run, resume) in [(true, true), (false, true), (false, false)] {
            let result = run(ledger_request(root.path(), &source, None, dry_run, resume)).await;
            let context = format!("dry {dry_run}, resume {resume}: {}", result.detail);
            assert_eq!(result.exit_code, 2, "{context}");
            assert!(is_fixed_heap_refusal(&result), "{context}");
            assert!(result.unfinished, "{context}");
            assert_eq!(result.imported, 0, "{context}");
            assert_eq!(refusal_of(&result)["phase"], "pre_write", "{context}");
            assert_eq!(fingerprint(&dest), before, "{context}");
        }
        // With the Run gone, the same prefix still resumes to completion.
        std::fs::remove_file(source.join(".orchestry/runs/run_long.json")).unwrap();
        let done = run(ledger_request(root.path(), &source, None, false, true)).await;
        assert_eq!(done.exit_code, 0, "{}", done.detail);
        assert!(!done.unfinished);
    }

    #[tokio::test]
    async fn earlier_refusals_outrank_the_gate_and_later_ones_yield_to_it() {
        // E104 TV-7, the pairs a fresh destination can reach.
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 1);
        write_run(&source, "run_long", "run_long", LONG_TASK_BYTES);
        // Outranks the gate: a ledger refusal of the storage workers (G10).
        let dest = root.path().join("destination");
        let workers = {
            let _hook = staged(
                dest.clone(),
                leave_at("workers", storage_workers_charge() - 1),
            );
            run(ledger_request(root.path(), &source, None, false, false)).await
        };
        assert_eq!(workers.exit_code, 2, "{}", workers.detail);
        assert_eq!(workers.detail, PRE_WRITE_MEMORY);
        assert_eq!(refusal_of(&workers)["mechanism"], "fixed");
        // Outranks the gate: a source refusal. A Run that is not its own file's ID.
        write_run(&source, "run_liar", "run_other", 10);
        let liar = run(ledger_request(root.path(), &source, None, true, false)).await;
        assert_eq!(liar.exit_code, 2, "{}", liar.detail);
        assert!(!is_fixed_heap_refusal(&liar), "{}", liar.detail);
        assert!(!has_refusal(&liar));
        std::fs::remove_file(source.join(".orchestry/runs/run_liar.json")).unwrap();
        // Outranks the gate: a malformed member.
        std::fs::write(source.join(".orchestry/runs/run_bad.json"), "{").unwrap();
        let bad = run(ledger_request(root.path(), &source, None, true, false)).await;
        assert_eq!(bad.exit_code, 2, "{}", bad.detail);
        assert!(!is_fixed_heap_refusal(&bad), "{}", bad.detail);
        std::fs::remove_file(source.join(".orchestry/runs/run_bad.json")).unwrap();
        // Yields to the gate: the preapproval confirmation (G22) an `auto` agent needs.
        std::fs::create_dir_all(source.join(".orchestry/agents")).unwrap();
        std::fs::write(
            source.join(".orchestry/agents/auto.yml"),
            serde_json::json!({
                "id": "auto", "name": "auto", "adapter": "shell",
                "config": {"approval_policy": "auto"}, "status": "idle",
                "stats": {"tasks_completed": 0, "tasks_failed": 0,
                          "total_runs": 0, "total_runtime_ms": 0},
                "capabilities": []
            })
            .to_string(),
        )
        .unwrap();
        let unconfirmed = run(ledger_request(root.path(), &source, None, false, false)).await;
        assert_eq!(unconfirmed.exit_code, 2, "{}", unconfirmed.detail);
        assert!(
            is_fixed_heap_refusal(&unconfirmed),
            "{}",
            unconfirmed.detail
        );
        assert!(!dest.exists());
    }

    /// Hash every source file, including names, without normalizing its contents.
    fn tv7_source_files(source: &Path) -> Vec<(PathBuf, String)> {
        use sha2::{Digest, Sha256};
        fn walk(base: &Path, dir: &Path, files: &mut Vec<(PathBuf, String)>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk(base, &path, files);
                } else {
                    files.push((
                        path.strip_prefix(base).unwrap().to_owned(),
                        format!("{:x}", Sha256::digest(std::fs::read(&path).unwrap())),
                    ));
                }
            }
        }
        let mut files = Vec::new();
        walk(source, source, &mut files);
        files.sort();
        files
    }

    async fn tv7_oversized_control(root: &Path, source: &Path, retained: bool) {
        let before = tv7_source_files(source);
        let destination = root.join("destination");
        let d0 = retained.then(|| fingerprint(&destination));
        for dry_run in [true, false] {
            let result = run(ledger_request(root, source, None, dry_run, retained)).await;
            assert_eq!(result.exit_code, 2, "{}", result.detail);
            assert!(is_fixed_heap_refusal(&result), "{}", result.detail);
            assert_eq!(refusal_of(&result)["observed"], "138019129");
            assert_eq!(refusal_of(&result)["path"], ".orchestry/runs/run_long.json");
            assert_eq!(tv7_source_files(source), before);
            if let Some(d0) = &d0 {
                assert_eq!(&fingerprint(&destination), d0);
            } else {
                assert!(!destination.exists());
            }
        }
    }

    #[tokio::test]
    async fn tv7_changed_retained_baseline_outranks_an_oversized_run_in_both_modes() {
        let probe = tempfile::tempdir().unwrap();
        let need = completion_need(&ledger_source(probe.path(), 3)).await;
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 3);
        let first = unfinished_event_prefix(root.path(), &source, false).await;
        assert_eq!(first.exit_code, 1, "{}", first.detail);
        // The event prefix holds the genuine baseline but no native rows yet.
        // The existing completion shortage helper then retains committed native rows.
        let first = {
            let _hook = staged(
                root.path().join("destination"),
                leave_at("completion", need - 1),
            );
            run(ledger_request(root.path(), &source, None, false, true)).await
        };
        assert_eq!(first.exit_code, 1, "{}", first.detail);
        assert!(first.unfinished && first.imported > 0, "{}", first.detail);
        write_run(&source, "run_long", "run_long", LONG_TASK_BYTES);
        tv7_oversized_control(root.path(), &source, true).await;
        // Deliberate fixture edit after the real retained baseline was established.
        std::fs::write(
            source.join(".orchestry/tasks/_index.json"),
            r#"[ {"id":"alpha"} ]"#,
        )
        .unwrap();
        let before = tv7_source_files(&source);
        let d0 = fingerprint(&root.path().join("destination"));
        for dry_run in [true, false] {
            let result = run(ledger_request(root.path(), &source, None, dry_run, true)).await;
            assert_eq!(result.exit_code, 2, "{}", result.detail);
            assert_eq!(
                result.detail,
                "legacy source baseline changed; resume refused before writing"
            );
            assert!(!has_refusal(&result));
            assert_eq!(tv7_source_files(&source), before);
            assert_eq!(fingerprint(&root.path().join("destination")), d0);
            eprintln!(
                "TV7 G11 dry={dry_run} resume=true winner={} source={before:?} D1=D0",
                result.detail
            );
        }
    }

    #[tokio::test]
    async fn tv7_row_zero_hash_change_outranks_an_oversized_run_in_both_modes() {
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 1);
        write_run(&source, "run_000", "run_000", 10);
        write_run(&source, "run_long", "run_long", LONG_TASK_BYTES);
        tv7_oversized_control(root.path(), &source, false).await;
        let task = source.join(".orchestry/runs/run_000.json");
        let original = std::fs::read(&task).unwrap();
        let changed = String::from_utf8(original.clone())
            .unwrap()
            .replace("\"prompt\":\"p\"", "\"prompt\":\"q\"")
            .into_bytes();
        assert_ne!(original, changed);
        assert_eq!(
            original.len(),
            changed.len(),
            "isolate hash verification from size checks"
        );
        for dry_run in [true, false] {
            std::fs::write(&task, &original).unwrap();
            let before = tv7_source_files(&source);
            let task = task.clone();
            let staged_bytes = changed.clone();
            let reached = Arc::new(AtomicBool::new(false));
            let seen = reached.clone();
            let _hook = staged(
                root.path().join("destination"),
                Box::new(move |at, _| {
                    if at == "first_row" {
                        // Row zero is run_000: change only its hash after preflight pinned it,
                        // immediately before load_row(0)'s verified second read.
                        std::fs::write(&task, &staged_bytes).unwrap();
                        seen.store(true, Ordering::Relaxed);
                    }
                    Vec::new()
                }),
            );
            let result = run(ledger_request(root.path(), &source, None, dry_run, false)).await;
            assert!(reached.load(Ordering::Relaxed));
            assert_eq!(result.exit_code, 2, "{}", result.detail);
            assert_eq!(
                result.detail,
                "source changed or load was cancelled before writing"
            );
            assert!(!has_refusal(&result));
            let after = tv7_source_files(&source);
            assert_ne!(after, before);
            assert_eq!(
                std::fs::read(source.join(".orchestry/runs/run_000.json")).unwrap(),
                changed
            );
            // Undo only the intentional stage edit; all original source bytes must match.
            std::fs::write(source.join(".orchestry/runs/run_000.json"), &original).unwrap();
            assert_eq!(tv7_source_files(&source), before);
            assert!(!root.path().join("destination").exists());
            eprintln!(
                "TV7 G14 dry={dry_run} row=0 first_row=true same_length_hash_change=true winner={} source_before={before:?} source_after_staged_edit={after:?} destination=absent",
                result.detail
            );
        }
    }

    #[tokio::test]
    async fn tv7_duplicate_member_outranks_an_oversized_run_in_both_modes() {
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 1);
        write_run(&source, "run_long", "run_long", LONG_TASK_BYTES);
        tv7_oversized_control(root.path(), &source, false).await;
        write_run(&source, "run_duplicate", "run_duplicate", 10);
        let path = source.join(".orchestry/runs/run_duplicate.json");
        let text = std::fs::read_to_string(&path).unwrap();
        let duplicate = text.replacen(
            "\"status\":\"failed\"",
            "\"status\":\"failed\",\"status\":\"failed\"",
            1,
        );
        assert_ne!(duplicate, text);
        // It remains syntactically valid JSON: only the typed decoder rejects it.
        assert!(serde_json::from_str::<serde_json::Value>(&duplicate).is_ok());
        std::fs::write(&path, duplicate).unwrap();
        let before = tv7_source_files(&source);
        for dry_run in [true, false] {
            let result = run(ledger_request(root.path(), &source, None, dry_run, false)).await;
            assert_eq!(result.exit_code, 2, "{}", result.detail);
            assert_eq!(result.detail, "source refused; no import batches admitted");
            assert!(!has_refusal(&result));
            let report: serde_json::Value = serde_json::from_str(&result.report_json).unwrap();
            assert!(
                report["refusals"]["listed"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|finding| {
                        finding["path"] == ".orchestry/runs/run_duplicate.json"
                            && finding["detail"]
                                .as_str()
                                .is_some_and(|detail| detail.contains("duplicate field `status`"))
                    }),
                "{}",
                result.report_json
            );
            assert_eq!(tv7_source_files(&source), before);
            assert!(!root.path().join("destination").exists());
            eprintln!(
                "TV7 duplicate dry={dry_run} winner=duplicate field `status` report={} source={before:?} destination=absent",
                result.report_json
            );
        }
    }

    #[tokio::test]
    async fn tv7_live_listener_outranks_an_oversized_run_in_both_modes() {
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 1);
        write_run(&source, "run_long", "run_long", LONG_TASK_BYTES);
        tv7_oversized_control(root.path(), &source, false).await;
        let socket = root.path().join("live.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let before = tv7_source_files(&source);
        for dry_run in [true, false] {
            assert_eq!(
                crate::discovery::classify_socket(&socket).await.unwrap(),
                crate::discovery::SocketState::Live
            );
            let mut request = ledger_request(root.path(), &source, None, dry_run, false);
            request.socket = Some(socket.clone());
            let result = run(request).await;
            assert_eq!(result.exit_code, 2, "{}", result.detail);
            assert_eq!(
                result.detail,
                "a daemon may still be listening; stop both daemons before import"
            );
            assert!(!has_refusal(&result));
            assert_eq!(tv7_source_files(&source), before);
            assert!(!root.path().join("destination").exists());
            assert_eq!(
                crate::discovery::classify_socket(&socket).await.unwrap(),
                crate::discovery::SocketState::Live
            );
            eprintln!(
                "TV7 G6 dry={dry_run} listener=live winner={} source={before:?} destination=absent",
                result.detail
            );
        }
        drop(listener);
    }

    #[tokio::test]
    async fn a_completed_import_replays_unchanged_whatever_the_source_gained() {
        // E104 F-7: the completed-destination branch precedes all source preflight.
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 1);
        let first = run(ledger_request(root.path(), &source, None, false, false)).await;
        assert_eq!(first.exit_code, 0, "{}", first.detail);
        write_run(&source, "run_long", "run_long", LONG_TASK_BYTES);
        let again = run(ledger_request(root.path(), &source, None, false, false)).await;
        assert!(!is_fixed_heap_refusal(&again), "{}", again.detail);
        assert!(!has_refusal(&again));
    }

    #[test]
    fn the_text_that_names_the_heap_names_the_heap_it_really_has() {
        // E104 TV-12: the constants carry the figure the invocation's heap is held at.
        let budget = Budget::new(MemoryLimit::DEFAULT);
        let _memory = SqliteMemory::new(budget.clone()).unwrap();
        let heap = budget.sqlite_heap(u64::MAX).unwrap();
        assert_eq!(heap, 134_217_728);
        for text in [FIXED_HEAP_PRE_WRITE, POST_WRITE_SQLITE_HEAP] {
            assert!(text.contains(&heap.to_string()), "{text}");
        }
    }

    #[test]
    fn only_the_sqlite_heap_drops_the_advice_to_raise_the_limit_after_a_write() {
        // E104 D-A3': other mechanisms keep today's text.
        let failure = |mechanism| MemoryFailure {
            limit: 1,
            observed: Some(2),
            mechanism,
        };
        for mechanism in [
            Mechanism::Fixed,
            Mechanism::Log,
            Mechanism::Metadata,
            Mechanism::Orch,
        ] {
            let result = refuse_memory(outcome(0, "x"), failure(mechanism), Phase::PostWrite);
            assert_eq!(result.detail, POST_WRITE_MEMORY);
            assert_eq!((result.exit_code, result.unfinished), (1, true));
        }
        let heap = refuse_memory(
            outcome(0, "x"),
            failure(Mechanism::SqliteHeap),
            Phase::PostWrite,
        );
        assert_eq!(heap.detail, POST_WRITE_SQLITE_HEAP);
        assert!(!heap.detail.contains("resume with a larger"));
        assert_eq!((heap.exit_code, heap.unfinished), (1, true));
        // Before a write the heap refusal keeps the ordinary text.
        let before = refuse_memory(
            outcome(0, "x"),
            failure(Mechanism::SqliteHeap),
            Phase::PreWrite,
        );
        assert_eq!(before.detail, PRE_WRITE_MEMORY);
    }
}

#[cfg(test)]
mod report_buffer_tests {
    use super::*;

    fn large_report() -> preflight::Report {
        let mut report = preflight::Report::default();
        for i in 0..4000 {
            report.confirmations.push(preflight::Confirmation {
                run_id: format!("run_{i}\"\\\n{}", "r".repeat(97)),
                task_id: format!("task_{i}"),
                pid: i,
                found: "process",
            });
        }
        report.notes.listed.push(preflight::Finding {
            path: "tasks/a\"\\\n.yml".into(),
            rule: "io",
            limit: Some(42),
            observed: Some("\"\n".into()),
            detail: "detail".into(),
            mechanism: None,
            phase: None,
        });
        report.refusals.listed = report.notes.listed.clone();
        report.assumed_stopped = vec!["z".into(), "a".into()];
        report.order.more = 19;
        report.notes.more = 17;
        report
    }

    #[test]
    fn report_buffer_capacity_overflow_is_a_bounded_error() {
        let error = report_buffer(usize::MAX).unwrap_err();
        assert_eq!(error.io_error_kind(), Some(std::io::ErrorKind::Other));
        assert_eq!(error.to_string(), "report output allocation failed");
        assert!(report_buffer(0).unwrap().is_empty());
    }

    #[test]
    fn report_sizing_overflow_and_short_buffer_are_errors() {
        use std::io::Write;
        let mut size = ReportSize(usize::MAX);
        assert!(size.write_all(b"x").is_err());
        assert_eq!(size.0, usize::MAX);
        let report = large_report();
        let expected = render_report(&report).unwrap();
        let mut bytes = vec![0; expected.len()];
        write_report(&report, std::io::Cursor::new(bytes.as_mut_slice())).unwrap();
        assert_eq!(bytes, expected.as_bytes());
        let end = bytes.len() - 1;
        let error = write_report(&report, std::io::Cursor::new(&mut bytes[..end])).unwrap_err();
        assert_eq!(error.io_error_kind(), Some(std::io::ErrorKind::WriteZero));
    }

    #[test]
    fn report_writer_error_is_propagated_at_every_byte() {
        struct FailAt(usize);
        impl std::io::Write for FailAt {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                if self.0 == 0 {
                    return Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied));
                }
                let count = self.0.min(bytes.len());
                self.0 -= count;
                Ok(count)
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let report = preflight::Report::default();
        let expected = render_report(&report).unwrap();
        for stop in 0..expected.len() {
            let error = write_report(&report, FailAt(stop)).unwrap_err();
            assert_eq!(
                error.io_error_kind(),
                Some(std::io::ErrorKind::PermissionDenied)
            );
        }
        write_report(&report, FailAt(expected.len())).unwrap();
    }

    #[test]
    fn report_output_has_exact_buffer_and_preserves_full_shape() {
        let report = large_report();
        let output = render_report(&report).unwrap();
        assert_eq!(
            output.capacity(),
            output.len(),
            "final output must not grow geometrically"
        );
        let mut expected = serde_json::to_value(&report).unwrap();
        for class in ["notes", "refusals"] {
            for finding in expected[class]["listed"].as_array_mut().unwrap() {
                finding["path"] =
                    format!(".orchestry/{}", finding["path"].as_str().unwrap()).into();
            }
        }
        assert_eq!(output, serde_json::to_string(&expected).unwrap());
        assert_eq!(report.confirmations.len(), 4000);
    }

    fn refusal(path: &str) -> MemoryRefusal {
        MemoryRefusal {
            limit: u64::MAX >> 1,
            observed: Some(u64::MAX.to_string()),
            mechanism: Mechanism::Orch,
            phase: Phase::PostWrite,
            path: path.into(),
        }
    }

    #[test]
    fn a_refusal_joins_a_charged_report_in_place_and_keeps_every_other_member() {
        let report = large_report();
        let budget = Budget::new(MemoryLimit::DEFAULT);
        let (text, _held) = render_report_charged(&report, &budget).unwrap();
        let original = text.clone();
        let mut result = outcome(1, "x");
        result.report_json = text;
        let before = (result.report_json.as_ptr(), result.report_json.capacity());
        let longest = refusal(&"\\\"".repeat(REFUSAL_SPARE / 8));
        attach_refusal(&mut result, &longest);
        assert_eq!(
            (result.report_json.as_ptr(), result.report_json.capacity()),
            before,
            "the member must be written into the spare room, not by a growth"
        );
        let mut expected: serde_json::Value = serde_json::from_str(&original).unwrap();
        let actual: serde_json::Value = serde_json::from_str(&result.report_json).unwrap();
        let object = expected.as_object_mut().unwrap();
        object.insert(
            "memory_budget".into(),
            serde_json::from_str(&longest.json()).unwrap(),
        );
        assert_eq!(actual, expected);
        assert_eq!(
            actual.as_object().unwrap().keys().next_back().unwrap(),
            "memory_budget"
        );
    }

    #[test]
    fn a_report_with_no_room_is_replaced_by_the_refusal_alone() {
        let report = large_report();
        let mut result = outcome(1, "x");
        result.report_json = render_report(&report).unwrap();
        let one = refusal("runs/a.jsonl");
        attach_refusal(&mut result, &one);
        let value: serde_json::Value = serde_json::from_str(&result.report_json).unwrap();
        assert_eq!(value.as_object().unwrap().len(), 1);
        assert_eq!(value["memory_budget"]["path"], "runs/a.jsonl");
        assert_eq!(result.report_json, refusal_only(&one));
        // The pre-report "null" is not an object and is replaced the same way.
        let mut result = outcome(2, "x");
        attach_refusal(&mut result, &one);
        assert_eq!(result.report_json, refusal_only(&one));
    }
}

#[cfg(test)]
mod reimport_guidance_tests {
    use super::reimport_guidance;

    #[test]
    fn it_names_only_entries_that_exist_and_escapes_hostile_paths() {
        let root = tempfile::tempdir().unwrap();
        let dest = root.path().join("dest\n\u{1b}[31m\"x");
        let record = root.path().join("record");
        let source = root.path().join("source");
        std::fs::create_dir(&source).unwrap();
        let bare = reimport_guidance(&dest, &record, &source);
        assert_eq!(bare.matches("delete").count(), 1, "{bare}");
        assert!(!bare.contains("project record") && !bare.contains("source pointer"));
        assert!(!bare.contains('\n') && !bare.contains('\u{1b}'), "{bare:?}");
        std::fs::write(&record, b"").unwrap();
        std::fs::write(source.join(".orch-project"), b"").unwrap();
        let full = reimport_guidance(&dest, &record, &source);
        assert!(full.starts_with("incompatible destination schema; import refused before writing"));
        assert!(
            full.contains("its project record") && full.contains("the source pointer"),
            "{full}"
        );
        assert!(!full.contains('\n') && !full.contains('\u{1b}'), "{full:?}");
        assert!(
            !dest.exists() && record.exists(),
            "the guidance deletes nothing"
        );
    }
}
