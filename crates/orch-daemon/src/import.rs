//! Offline bounded import. No daemon, protocol operation or storage handle escapes.
use orch_core::store::{Caller, Principal};
use orch_infra::data_dir::confined::{ConfinedDir, ConfinedError};
use orch_infra::data_dir::{DataDir, Holder, ImportGuard, LockKind, paths};
use orch_infra::import::completion::{BudgetedCompletion, CompletionError};
use orch_infra::import::memory::{
    Budget, CatalogueError, Mechanism, MemoryFailure, MemoryLimit, Phase, Reservation,
};
use orch_infra::import::{ImportBatch, preflight};
use orch_infra::sqlite::{SqliteError, SqliteMemory, SqliteStorage, StorageOptions, WriteOutcome};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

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
    match tokio::spawn(execute(request, cancel)).await {
        Ok(outcome) => outcome,
        Err(_) => {
            let mut result = outcome(1, "offline import worker failed; write outcome unknown");
            result.unfinished = true;
            result
        }
    }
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

const PRE_WRITE_MEMORY: &str =
    "memory budget exhausted before any write; nothing was changed; raise --memory-limit-bytes";
const POST_WRITE_MEMORY: &str = "memory budget exhausted after writes began; import unfinished; resume with a larger --memory-limit-bytes";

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
/// A memory refusal that keeps the source report the outcome already carries, so the
/// refusal joins the report rather than replacing it.
fn refuse_memory(mut result: ImportOutcome, failure: MemoryFailure, phase: Phase) -> ImportOutcome {
    result.detail = match phase {
        Phase::PreWrite => PRE_WRITE_MEMORY,
        Phase::PostWrite => POST_WRITE_MEMORY,
    }
    .into();
    attach_refusal(&mut result, &MemoryRefusal::new(failure, phase, ""));
    result
}
/// Stop an unfinished import once the writer is open: the writer is drained and
/// closed before the outcome is returned, and the import stays resumable.
async fn close_and_stop(
    storage: &SqliteStorage,
    mut result: ImportOutcome,
    detail: &str,
) -> ImportOutcome {
    result.detail = detail.into();
    if storage.close().await.is_err() {
        result.detail.push_str("; writer shutdown failed");
    }
    result
}
async fn close_and_refuse_memory(
    storage: &SqliteStorage,
    result: ImportOutcome,
    failure: MemoryFailure,
) -> ImportOutcome {
    let mut result = refuse_memory(result, failure, Phase::PostWrite);
    if storage.close().await.is_err() {
        result.detail.push_str("; writer shutdown failed");
    }
    result
}
fn cancelled(cancel: &AtomicBool) -> bool {
    cancel.load(Ordering::Relaxed)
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
struct ReportPath<'a>(&'a str);

impl serde::Serialize for ReportPath<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&format_args!(".orchestry/{}", self.0))
    }
}

impl serde::Serialize for RenderedFinding<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let f = self.0;
        let resource = usize::from(f.mechanism.is_some()) + usize::from(f.phase.is_some());
        let mut value = serializer.serialize_struct("Finding", 5 + resource)?;
        value.serialize_field("path", &ReportPath(&f.path))?;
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
        let mut value = serializer.serialize_struct("Report", 9)?;
        value.serialize_field("counts", &r.counts)?;
        value.serialize_field("order", &r.order)?;
        value.serialize_field("run_cap", &r.run_cap)?;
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

fn ensure_data_home(path: &Path, wrote: &mut bool) -> Result<ConfinedDir, ()> {
    match ConfinedDir::open(path) {
        Ok(dir) => Ok(dir),
        Err(ConfinedError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
            let parent = ensure_data_home(path.parent().ok_or(())?, wrote)?;
            let name = path.file_name().ok_or(())?;
            match create_private_dir(&parent, name, wrote) {
                Ok(dir) => Ok(dir),
                Err(ConfinedError::Io(e)) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    parent.open_dir(name).map_err(|_| ())
                }
                Err(_) => Err(()),
            }
        }
        Err(_) => Err(()),
    }
}

fn disk_floor(data: &DataDir) -> Result<(), ()> {
    let space = orch_infra::sqlite::migrations::DiskSpace::read(data).map_err(|_| ())?;
    if space.available < (5 * 1024 * 1024 * 1024).max(space.total / 20) {
        return Err(());
    }
    Ok(())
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

async fn execute(request: ImportRequest, cancel: Arc<AtomicBool>) -> ImportOutcome {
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
        Err(_) => return outcome(2, "cannot resolve source project"),
    };
    let project = match paths::default_name(&source) {
        Ok(id) => id,
        Err(_) => return outcome(2, "cannot derive project identity"),
    };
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
    for record_path in [&request.data_home, &request.data_home.join("projects")] {
        match future_destination(record_path) {
            Ok(home) if !home.starts_with(&source) => (),
            _ => return outcome(2, "project record home must be outside the source project"),
        }
    }
    let record_name = {
        use sha2::{Digest, Sha256};
        format!("{:x}", Sha256::digest(project.as_bytes()))
    };
    match std::fs::symlink_metadata(request.data_home.join("projects").join(record_name)) {
        Ok(_)
            if paths::read_project_record_for_import(&request.data_home, &project)
                .ok()
                .as_ref()
                == Some(&dest) => {}
        Ok(_) => return outcome(2, "project record conflicts with the import destination"),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
        Err(_) => return outcome(2, "cannot inspect project record"),
    }
    match request.tmp_dir.canonicalize() {
        Ok(scratch)
            if !scratch.starts_with(&source)
                && !scratch.starts_with(&resolved_dest)
                && !future_destination(&request.data_home)
                    .is_ok_and(|home| scratch.starts_with(home)) => {}
        _ => {
            return outcome(
                2,
                "import scratch must be outside source and destination state",
            );
        }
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
            Ok(Ok(BudgetedCompletion {
                completion: Some((record, _files)),
                ..
            })) => {
                let guard = match preflight::RepairGuard::acquire(source.clone()) {
                    Ok(guard) => guard,
                    Err(_) => return outcome(2, "cannot acquire completed source owner guard"),
                };
                let repair_outcome = |code, detail: &str| {
                    let mut result = outcome(code, detail);
                    result.procedural_exclusion = guard.procedural_exclusion();
                    result
                };
                let root = guard.root();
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
            Ok(Ok(BudgetedCompletion {
                completion: None, ..
            })) => (),
            _ => return outcome(2, "completed import snapshot is invalid"),
        }
    }
    let project_root = match ConfinedDir::open(&source) {
        Ok(root) => root,
        Err(_) => return outcome(2, "cannot open source directory"),
    };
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
    options.scratch_exclusions = vec![resolved_dest];
    options.assume_stopped = request.assume_stopped.iter().cloned().collect();
    options.cancel = cancel.clone();
    let prepared =
        match preflight::prepare_offline(source.clone(), options, Arc::new(preflight::SystemProbe))
            .await
        {
            Ok(prepared) => Arc::new(prepared),
            Err(preflight::PreflightError::Memory(failure)) => {
                return memory_outcome(failure);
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
    let _rendered;
    result.report_json = match render_report_charged(&prepared.report, &budget) {
        Ok((text, held)) => {
            _rendered = held;
            text
        }
        Err(RenderError::Memory(failure)) => {
            let mut refused = memory_outcome(failure);
            refused.procedural_exclusion = result.procedural_exclusion;
            return refused;
        }
        Err(RenderError::Encode) => return outcome(2, "cannot encode source report"),
    };
    if prepared.report.refused() || !prepared.report.confirmations.is_empty() {
        result.detail = "source refused; no import batches admitted".into();
        if let Some(refusal) = report_memory_refusal(&prepared.report) {
            result.detail = PRE_WRITE_MEMORY.into();
            attach_refusal(&mut result, &refusal);
        }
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
        match SqliteStorage::check_import_baseline_at_with_memory(
            &dest,
            &project,
            source.to_str().expect("validated UTF-8 source"),
            &prepared.legacy_pins(),
            &memory,
        ) {
            Ok(()) => (),
            Err(SqliteError::Memory(failure)) => {
                return refuse_memory(result, failure, Phase::PreWrite);
            }
            Err(_) => {
                result.detail =
                    "legacy source baseline changed; resume refused before writing".into();
                return result;
            }
        }
    }
    if request.dry_run {
        result.exit_code = 0;
        result.detail = "dry run; no import batches admitted".into();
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
    if prepared.row_count() == 0 {
        result.detail = "bounded caller has no supported rows to import".into();
        return result;
    }
    if prepared.verify_legacy_sources().is_err() {
        result.detail = "state source changed before writing".into();
        return result;
    }
    // Perform the first verified second read before creating the destination.
    let input = prepared.clone();
    let first = match tokio::task::spawn_blocking(move || input.load_row(0)).await {
        Ok(Ok(row)) => row,
        _ => {
            result.detail = "source changed or load was cancelled before writing".into();
            return result;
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
    // Only a successful mkdir or holder publication crosses the write boundary.
    // Unknown publication/startup outcomes remain conservatively unfinished.
    let data = {
        let home = request.data_home.clone();
        let create_home = request.data_dir.is_none();
        let path = dest.clone();
        match tokio::task::spawn_blocking(move || {
            let mut wrote = false;
            let result = (|| {
                if existing.is_none() && create_home {
                    ensure_data_home(&home, &mut wrote)?;
                }
                acquire_data(&path, existing, &mut wrote)
            })();
            (result, wrote)
        })
        .await
        {
            Ok((Ok(data), _)) => Arc::new(data),
            Ok((Err(()), wrote)) => {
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
        disk_floor(&owned).map_err(|()| None)?;
        SqliteStorage::open_with_memory(owned, StorageOptions::default(), storage_memory).map_err(
            |error| match error {
                SqliteError::Memory(failure) => Some(failure),
                _ => None,
            },
        )
    })
    .await
    {
        Ok(Ok(storage)) => storage,
        Ok(Err(Some(failure))) => return refuse_memory(result, failure, Phase::PostWrite),
        _ => {
            result.detail = "cannot open native writer or disk is below floor".into();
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
        result.detail = "legacy baseline differs or is missing; import unfinished".into();
        let _ = storage.close().await;
        return result;
    }
    // The selected inventories are built on the invocation's ledger, from borrowed
    // source fields, before any copy; the storage checks only consume them.
    let inventory = match prepared.inventory_with_budget(&budget) {
        Ok(inventory) => inventory,
        Err(CatalogueError::Memory(failure)) => {
            return close_and_refuse_memory(&storage, result, failure).await;
        }
        Err(_) => {
            return close_and_stop(
                &storage,
                result,
                "native source/manifest check refused resume; import unfinished",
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
        result.detail = "native source/manifest check refused resume; import unfinished".into();
        if storage.close().await.is_err() {
            result.detail.push_str("; writer shutdown failed");
        }
        return result;
    }
    let inventory = match prepared.event_inventory_with_budget(&budget) {
        Ok(inventory) => inventory,
        Err(CatalogueError::Memory(failure)) => {
            return close_and_refuse_memory(&storage, result, failure).await;
        }
        Err(_) => {
            return close_and_stop(
                &storage,
                result,
                "event source inventory refused resume; import unfinished",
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
        result.detail = "event source inventory refused resume; import unfinished".into();
        let _ = storage.close().await;
        return result;
    }
    for index in 0..prepared.event_file_count() {
        if let Err(failure) =
            import_event_file(&prepared, &storage, &caller, &data, &cancel, index, true).await
        {
            failure.apply(&mut result);
            let _ = storage.close().await;
            return result;
        }
    }
    let inventory = match prepared.attachment_inventory_with_budget(&budget) {
        Ok(inventory) => inventory,
        Err(CatalogueError::Memory(failure)) => {
            return close_and_refuse_memory(&storage, result, failure).await;
        }
        Err(_) => {
            return close_and_stop(
                &storage,
                result,
                "attachment source inventory refused resume; import unfinished",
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
        result.detail = "attachment source inventory refused resume; import unfinished".into();
        let _ = storage.close().await;
        return result;
    }
    for index in 0..prepared.attachment_count() {
        if let Err(detail) =
            import_attachment(&prepared, &storage, &caller, &data, &cancel, index, true).await
        {
            result.detail = detail;
            let _ = storage.close().await;
            return result;
        }
    }
    let state_plan = prepared.state_plan();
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
            result.detail = "native state prefix check refused resume; import unfinished".into();
            let _ = storage.close().await;
            return result;
        }
    };
    if prepared.verify_state_source().is_err() {
        result.detail = "state source changed; import unfinished".into();
        let _ = storage.close().await;
        return result;
    }
    // Validate every retained payload before admitting any newly added source row.
    // Each load remains bounded and the source guards survive every awaited receipt.
    for index in 0..prepared.row_count() {
        let input = prepared.clone();
        let row = match tokio::task::spawn_blocking(move || input.load_row(index)).await {
            Ok(Ok(row)) if !cancelled(&cancel) => row,
            _ => {
                result.detail =
                    "source changed or load cancelled during resume validation; import unfinished"
                        .into();
                break;
            }
        };
        let recovered = state_plan
            .group_for(&row.entity)
            .is_some_and(|group| group < state_status.0)
            && state_plan.target(&row.entity) != row.entity;
        let checked = if recovered {
            storage
                .validate_recovered_import_row(
                    caller.clone(),
                    source.to_string_lossy().into_owned(),
                    state_plan.clone(),
                    row,
                )
                .await
        } else if matches!(row.entity, orch_core::store::Entity::Task(_)) {
            storage
                .stage_import_task(
                    caller.clone(),
                    source.to_string_lossy().into_owned(),
                    row,
                    true,
                )
                .await
                .map(|(attempt, _)| attempt)
        } else {
            storage
                .validate_import_batch(
                    caller.clone(),
                    ImportBatch {
                        source: source.to_string_lossy().into_owned(),
                        rows: vec![row],
                    },
                )
                .await
        };
        if !matches!(checked, Ok(ref attempt) if attempt.outcome == WriteOutcome::Committed && attempt.result.is_ok())
        {
            result.detail = "native payload check refused resume; import unfinished".into();
            break;
        }
    }
    if !result.detail.is_empty() {
        if storage.close().await.is_err() {
            result.detail.push_str("; writer shutdown failed");
        }
        return result;
    }
    let mut first = Some(first);
    for index in 0..prepared.row_count() {
        if cancelled(&cancel) {
            result.detail = "cancelled; import unfinished".into();
            break;
        }
        let row = if let Some(row) = first.take() {
            row
        } else {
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
            let current = row;
            loop {
                if prepared.verify_task_source(index).is_err() {
                    result.detail = "Task source identity changed; import unfinished".into();
                    break;
                }
                // Retain the one bounded, verified source value throughout
                // this admitted Task. Restart rebuilds it from confined bytes;
                // projection count must not multiply source read passes.
                // Drain every receipt before shutdown or lock release.
                match storage
                    .stage_import_task(
                        caller.clone(),
                        source.to_string_lossy().into_owned(),
                        current.clone(),
                        false,
                    )
                    .await
                {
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

    if result.detail.is_empty() {
        loop {
            if cancelled(&cancel)
                || prepared.verify_state_source().is_err()
                || disk_floor(&data).is_err()
            {
                result.detail =
                    "state source changed, cancelled or disk below floor; import unfinished".into();
                break;
            }
            let status = match storage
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
                    result.detail =
                        "native state prefix check refused resume; import unfinished".into();
                    break;
                }
            };
            if status.2 {
                break;
            }
            let rows = if status.0 < state_plan.groups {
                let input = prepared.clone();
                match tokio::task::spawn_blocking(move || input.load_state_group(status.0)).await {
                    Ok(Ok(rows)) => rows,
                    _ => {
                        result.detail = "state group source changed; import unfinished".into();
                        break;
                    }
                }
            } else {
                Vec::new()
            };
            if cancelled(&cancel) || prepared.verify_state_source().is_err() {
                result.detail = "state source changed or cancelled; import unfinished".into();
                break;
            }
            match storage
                .import_state_step(
                    caller.clone(),
                    source.to_string_lossy().into_owned(),
                    state_plan.clone(),
                    rows,
                )
                .await
            {
                Ok(attempt)
                    if attempt.outcome == WriteOutcome::Committed && attempt.result.is_ok() => {}
                _ => {
                    result.detail = "native state batch did not confirm success; import unfinished, no automatic retry".into();
                    break;
                }
            }
        }
    }
    if result.detail.is_empty() {
        for index in 0..prepared.event_file_count() {
            if let Err(failure) =
                import_event_file(&prepared, &storage, &caller, &data, &cancel, index, false).await
            {
                failure.apply(&mut result);
                break;
            }
        }
    }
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
    if result.detail.is_empty() {
        if cancelled(&cancel)
            || prepared.verify_legacy_sources().is_err()
            || no_listener(&source, &request).await.is_err()
        {
            result.detail = "source changed, listener appeared or cancelled before completion; import unfinished".into();
        } else {
            let record = ensure_data_home(&request.data_home, &mut true).and_then(|_| {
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
                let attempt = storage
                    .finish_import(
                        caller.clone(),
                        orch_infra::import::completion::FinishImport {
                            source: source.to_string_lossy().into_owned(),
                            inventory: prepared.inventory(),
                            state: state_plan.clone(),
                            events: prepared.event_inventory(),
                            attachments: prepared.attachment_inventory(),
                            directory: root_identity,
                            preapproval: prepared.report.preapproval_requires_confirmation,
                        },
                    )
                    .await;
                if !matches!(attempt,Ok(ref a) if a.outcome==WriteOutcome::Committed && a.result.is_ok())
                {
                    result.detail =
                        "completion transaction did not confirm success; retry with --resume"
                            .into();
                }
            }
        }
    }
    if storage.close().await.is_err() {
        result.detail = "writer shutdown failed; completion durability unknown".into();
    }
    if result.detail.is_empty() {
        if durable_completion(data.root()).is_err() {
            result.detail = "completion durability barrier failed; pointer not published".into();
        } else if cancelled(&cancel) {
            result.detail =
                "completion durable; cancelled before pointer publication, rerun import to repair"
                    .into();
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
/// reported as one, after writes began (a resume with a larger limit completes).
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
    fn apply(self, result: &mut ImportOutcome) {
        match self {
            Self::Detail(detail) => result.detail = detail,
            Self::Memory(failure, path) => {
                result.detail = POST_WRITE_MEMORY.into();
                attach_refusal(
                    result,
                    &MemoryRefusal::new(failure, Phase::PostWrite, &path),
                );
            }
        }
    }
}

async fn import_event_file(
    prepared: &Arc<orch_infra::import::preflight::PreparedImport>,
    storage: &SqliteStorage,
    caller: &Caller,
    data: &Arc<orch_infra::data_dir::DataDir>,
    cancel: &Arc<AtomicBool>,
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
        let (next, returned) = tokio::task::spawn_blocking(move || {
            let next = stream.next_batch();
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
    }
    Ok(())
}

/// The finding the check recorded when the selected budget refused its work.
fn report_memory_refusal(report: &preflight::Report) -> Option<MemoryRefusal> {
    let finding = report
        .refusals
        .listed
        .iter()
        .find(|finding| finding.rule == preflight::MEMORY_RULE)?;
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
    use super::*;
    struct CompletionPause {
        destination: std::path::PathBuf,
        entered: tokio::sync::oneshot::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
    }
    static COMPLETION_PAUSE: std::sync::Mutex<Option<CompletionPause>> =
        std::sync::Mutex::new(None);

    pub(super) fn pause_completion(destination: &Path) {
        let pause = {
            let mut hook = COMPLETION_PAUSE.lock().unwrap();
            if hook.as_ref().is_some_and(|p| p.destination == destination) {
                hook.take()
            } else {
                None
            }
        };
        if let Some(pause) = pause {
            let _ = pause.entered.send(());
            pause
                .release
                .recv_timeout(std::time::Duration::from_secs(10))
                .unwrap();
        }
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
        let task = tokio::spawn(execute(replay, Arc::new(AtomicBool::new(false))));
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

    #[tokio::test]
    async fn exhaustion_after_writes_exits_1_leaves_a_resumable_import_and_a_larger_limit_finishes()
    {
        let root = tempfile::tempdir().unwrap();
        let source = ledger_source(root.path(), 3);
        // Preflight, SQLite's allowances, the storage workers and the first rows fit;
        // the writer's step for the events does not.
        let limit = (preflight::TERMINAL_RESERVE_BYTES
            + sqlite_charge()
            + storage_workers_charge()
            + 12_000_000)
            .to_string();
        let first = run(ledger_request(
            root.path(),
            &source,
            Some(&limit),
            false,
            false,
        ))
        .await;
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
        // The same low limit on a resume refuses again, after the same writes, and keeps the prefix.
        let again = run(ledger_request(
            root.path(),
            &source,
            Some(&limit),
            false,
            true,
        ))
        .await;
        assert_eq!(again.exit_code, 1, "{}", again.detail);
        assert_eq!(refusal_of(&again)["phase"], "post_write");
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

    #[tokio::test]
    async fn config_and_indexed_files_are_retained_without_templates() {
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

    #[tokio::test]
    async fn retained_config_drift_refuses_resume_before_new_tasks() {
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
        // Snapshot all entity, manifest and progress columns, including revisions.
        let snapshot = |data: &DataDir| {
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
        };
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
            snapshot(&data)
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
        assert_eq!(snapshot(&data), before);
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
