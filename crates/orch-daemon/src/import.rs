//! Offline bounded import. No daemon, protocol operation or storage handle escapes.
use orch_core::store::{Caller, Principal};
use orch_infra::data_dir::confined::{ConfinedDir, ConfinedError};
use orch_infra::data_dir::{DataDir, Holder, ImportGuard, LockKind, paths};
use orch_infra::import::memory::{Budget, Mechanism, MemoryFailure, MemoryLimit, Phase};
use orch_infra::import::{ImportBatch, preflight};
use orch_infra::sqlite::{SqliteError, SqliteStorage, StorageOptions, WriteOutcome};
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
    }
    pub(super) fn install(hook: Hook) {
        HOOK.with(|slot| *slot.borrow_mut() = Some(hook));
    }
    pub(super) fn clear() {
        HOOK.with(|slot| *slot.borrow_mut() = None);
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

fn render_report(report: &preflight::Report) -> Result<String, serde_json::Error> {
    let mut value = serde_json::to_value(report)?;
    for class in ["refusals", "notes"] {
        if let Some(listed) = value
            .get_mut(class)
            .and_then(|v| v.get_mut("listed"))
            .and_then(|v| v.as_array_mut())
        {
            for finding in listed {
                if let Some(path) = finding.get("path").and_then(|v| v.as_str()) {
                    finding["path"] = format!(".orchestry/{path}").into();
                }
            }
        }
    }
    serde_json::to_string(&value)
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

/// Why the free-space check refused: the size could not be read, or it is under
/// the floor. Callers that only need the refusal use `is_err()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FloorRefusal {
    Unreadable,
    Below,
}

fn disk_floor(data: &DataDir) -> Result<(), FloorRefusal> {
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

async fn execute(request: ImportRequest, cancel: Arc<AtomicBool>) -> ImportOutcome {
    let limit = match request
        .memory_limit
        .as_deref()
        .map(str::parse::<MemoryLimit>)
    {
        None => MemoryLimit::DEFAULT,
        Some(Ok(n)) => n,
        Some(Err(_)) => return outcome(2, "invalid --memory-limit-bytes"),
    };
    let budget = Budget::new(limit);
    let _terminal = match budget.reserve(Mechanism::Fixed, 65536) {
        Ok(r) => r,
        Err(e) => return memory_outcome(e),
    };
    if std::env::var_os("ORCH_TASK_ID").is_some() || std::env::var_os("ORCH_AGENT_ID").is_some() {
        return outcome(2, "import is an owner-only offline operation");
    }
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
        let selected = budget.clone();
        // A cancelled async caller must not drop exclusion while its blocking
        // SQLite read still runs. Transfer the guard with the work, then retain
        // the same locked description for baseline checking and publication.
        let guard = existing.take().expect("existing destination guard");
        let completed = tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            native_tests::pause_completion(&destination);
            let result = orch_infra::import::completion::read_completion_with_budget(
                &destination,
                &id,
                &selected,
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
            Ok(Ok(ref snapshot)) if snapshot.completion.is_some() => {
                let (record, _files) = snapshot.completion.as_ref().expect("matched completion");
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
            Ok(Ok(_)) => (),
            Ok(Err(_)) if budget.failure().is_some() => {
                return memory_outcome(budget.failure().expect("checked budget failure"));
            }
            Ok(Err(reason)) if reason == orch_infra::import::completion::INCOMPATIBLE_SCHEMA => {
                return outcome(
                    2,
                    "incompatible destination schema; import refused before writing",
                );
            }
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
    let options = preflight::Options {
        scratch_exclusions: vec![resolved_dest],
        assume_stopped: request.assume_stopped.iter().cloned().collect(),
        cancel: cancel.clone(),
        ..Default::default()
    };
    let prepared =
        match preflight::prepare_offline(source.clone(), options, Arc::new(preflight::SystemProbe))
            .await
        {
            Ok(prepared) => Arc::new(prepared),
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
    result.report_json = match render_report(&prepared.report) {
        Ok(text) => text,
        Err(_) => return outcome(2, "cannot encode source report"),
    };
    if prepared.report.refused() || !prepared.report.confirmations.is_empty() {
        result.detail = "source refused; no import batches admitted".into();
        return result;
    }
    if cancelled(&cancel) {
        result.detail = "cancelled before writing".into();
        return result;
    }
    if existing.is_some()
        && SqliteStorage::check_import_baseline_at(
            &dest,
            &project,
            source.to_str().expect("validated UTF-8 source"),
            &prepared.legacy_pins(),
            &request.tmp_dir,
        )
        .is_err()
    {
        result.detail = "legacy source baseline changed; resume refused before writing".into();
        return result;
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
    let storage = match tokio::task::spawn_blocking(move || {
        disk_floor(&owned).map_err(|refusal| match refusal {
            FloorRefusal::Below => StartupStop::FloorBelow,
            FloorRefusal::Unreadable => StartupStop::FloorUnreadable,
        })?;
        SqliteStorage::open(owned, StorageOptions::default())
            .map_err(|error| StartupStop::of_open(&error))
    })
    .await
    {
        Ok(Ok(storage)) => storage,
        Ok(Err(stop)) => {
            result.detail = stop.detail().into();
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
        result.detail = "legacy baseline differs or is missing; import unfinished".into();
        let _ = storage.close().await;
        return result;
    }
    let checked = storage
        .check_import_source(
            caller.clone(),
            source.to_string_lossy().into_owned(),
            prepared.inventory(),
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
    let event_check = storage
        .check_import_events(
            caller.clone(),
            source.to_string_lossy().into_owned(),
            prepared.event_inventory(),
        )
        .await;
    if !matches!(event_check, Ok(ref a) if a.outcome == WriteOutcome::Committed && a.result.is_ok())
    {
        result.detail = "event source inventory refused resume; import unfinished".into();
        let _ = storage.close().await;
        return result;
    }
    for index in 0..prepared.event_file_count() {
        if let Err(detail) =
            import_event_file(&prepared, &storage, &caller, &data, &cancel, index, true).await
        {
            result.detail = detail;
            let _ = storage.close().await;
            return result;
        }
    }
    let attachment_check = storage
        .check_import_attachments(
            caller.clone(),
            source.to_string_lossy().into_owned(),
            prepared.attachment_inventory(),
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
            result.detail = "native Task prefix check refused resume; import unfinished".into();
            let _ = storage.close().await;
            return result;
        }
    };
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
    if observe_state_bytes(&prepared, StateBoundary::AfterFirstValidation).is_err() {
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
                .stage_import_task_in_session(&mut task_session, row, true)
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
                        storage
                            .stage_import_task_in_session(&mut task_session, row, false)
                            .await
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
            if status.2 {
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
            let rows = if status.0 < state_plan.groups() {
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
            if cancelled(&cancel) || prepared.verify_state_identity().is_err() {
                result.detail = "state source changed or cancelled; import unfinished".into();
                break;
            }
            match storage.import_state_session_step(session, rows).await {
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

    if result.detail.is_empty() {
        for index in 0..prepared.event_file_count() {
            if let Err(detail) =
                import_event_file(&prepared, &storage, &caller, &data, &cancel, index, false).await
            {
                result.detail = detail;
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
        } else if let Err(reason) = {
            // Full completion check under the destination lock; the blocking
            // read owns a clone of it, so cancellation cannot release it early.
            let held = data.clone();
            let path = dest.clone();
            let id = caller.project.clone();
            let selected = budget.clone();
            tokio::task::spawn_blocking(move || {
                #[cfg(test)]
                native_tests::pause_fresh_completion(&path);
                let checked =
                    orch_infra::import::completion::verify_completion(&path, &id, &selected);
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

async fn import_event_file(
    prepared: &Arc<orch_infra::import::preflight::PreparedImport>,
    storage: &SqliteStorage,
    caller: &Caller,
    data: &Arc<orch_infra::data_dir::DataDir>,
    cancel: &Arc<AtomicBool>,
    index: usize,
    check_only: bool,
) -> Result<(), String> {
    let input = prepared.clone();
    let mut stream = tokio::task::spawn_blocking(move || input.open_events(index))
        .await
        .map_err(|_| "event open worker failed; import unfinished".to_owned())?
        .map_err(|_| "event source changed; import unfinished".to_owned())?;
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
        .map_err(|_| "event read worker failed; import unfinished".to_owned())?;
        stream = returned;
        let Some(batch) =
            next.map_err(|_| "event read failed or source changed; import unfinished".to_owned())?
        else {
            break;
        };
        if cancelled(cancel) || prepared.verify_source().is_err() || disk_floor(data).is_err() {
            return Err(
                "event source changed, cancelled or disk below floor; import unfinished".into(),
            );
        }
        let attempt = storage
            .import_events(caller.clone(), batch, check_only)
            .await;
        if !matches!(attempt,Ok(ref a) if a.outcome==WriteOutcome::Committed && a.result.is_ok()) {
            return Err("event prefix or batch refused; import unfinished".into());
        }
    }
    Ok(())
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

    static FRESH_COMPLETION_PAUSE: std::sync::Mutex<Option<CompletionPause>> =
        std::sync::Mutex::new(None);

    static VERIFY_PAUSE: std::sync::Mutex<Option<CompletionPause>> = std::sync::Mutex::new(None);
    pub(super) fn pause_verification(destination: &Path) {
        pause(destination, &VERIFY_PAUSE);
    }
    pub(super) fn pause_completion(destination: &Path) {
        pause(destination, &COMPLETION_PAUSE);
    }
    pub(super) fn pause_fresh_completion(destination: &Path) {
        pause(destination, &FRESH_COMPLETION_PAUSE);
    }
    fn pause(destination: &Path, slot: &std::sync::Mutex<Option<CompletionPause>>) {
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
            pause
                .release
                .recv_timeout(std::time::Duration::from_secs(10))
                .unwrap();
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
            tokio::time::timeout(std::time::Duration::from_secs(10), observed)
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
            assume_stopped: Vec::new(),
            memory_limit: None,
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
                assume_stopped: vec![],
                memory_limit: None,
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
            assume_stopped: vec![],
            memory_limit: None,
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
    /// Native rows plus two recovery groups: a running Task, Agent and Run each.
    /// The files are JSON, which the YAML readers accept.
    fn recoverable_source(root: &Path, groups: usize) -> (PathBuf, PathBuf) {
        let orch = root.join("source/.orchestry");
        // The offline import canonicalises its scratch directory, so it must exist.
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
        assert_eq!(first.imported, 25, "{}", first.detail);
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
            assume_stopped: Vec::new(),
            memory_limit: None,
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
            assume_stopped: Vec::new(),
            memory_limit: None,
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
