//! Offline bounded import. No daemon, protocol operation or storage handle escapes.
use orch_core::store::{Caller, Principal};
use orch_infra::data_dir::confined::{ConfinedDir, ConfinedError};
use orch_infra::data_dir::{DataDir, Holder, ImportGuard, LockKind, paths};
use orch_infra::import::{ImportBatch, preflight};
use orch_infra::sqlite::{SqliteStorage, StorageOptions, WriteOutcome};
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
    pub assume_stopped: Vec<String>,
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

async fn execute(request: ImportRequest, cancel: Arc<AtomicBool>) -> ImportOutcome {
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
    if source.to_str().is_none() {
        return outcome(
            2,
            "this bounded caller cannot represent a non-UTF8 source identity",
        );
    }
    let mut result = outcome(2, "");
    let existing = match std::fs::symlink_metadata(&dest) {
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
    if request.dry_run {
        result.exit_code = 0;
        result.detail = "dry run; no import batches admitted".into();
        return result;
    }
    if prepared.report.preapproval_requires_confirmation {
        result.detail =
            "owner confirmation of preapproval is required; this candidate cannot enable it".into();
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
    if prepared.verify_state_source().is_err() {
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
        disk_floor(&owned)?;
        SqliteStorage::open(owned, StorageOptions::default()).map_err(|_| ())
    })
    .await
    {
        Ok(Ok(storage)) => storage,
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
    if storage.close().await.is_err() {
        result.detail = "writer shutdown failed; import unfinished".into();
    }
    if result.detail.is_empty() {
        result.detail =
            "supported native rows retained; import unfinished: R121 and R125 are not implemented"
                .into();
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

#[cfg(test)]
mod native_tests {
    use super::*;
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
                assume_stopped: vec![],
            },
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        assert_eq!(result.exit_code, 1, "{}", result.detail);
        assert!(result.unfinished);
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
        let dest = root.path().join("destination");
        let request = |resume| ImportRequest {
            source: source.clone(),
            data_home: root.path().join("unused"),
            data_dir: Some(dest.clone()),
            tmp_dir: root.path().join("tmp"),
            socket: None,
            dry_run: false,
            resume,
            assume_stopped: vec![],
        };
        let first = import_offline(request(false), Arc::new(AtomicBool::new(false))).await;
        assert_eq!(first.exit_code, 1, "{}", first.detail);
        assert!(first.unfinished);
        assert_eq!(first.imported, 20, "{}", first.detail);
        let holder = Holder {
            kind: LockKind::Import,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "orch import".into(),
        };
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
            assume_stopped: vec![],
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
        assert_eq!(resumed.exit_code, 1, "{}", resumed.detail);
        assert!(
            resumed.detail.starts_with("supported native rows retained"),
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
        assert_eq!(restored.exit_code, 1, "{}", restored.detail);
        assert!(
            restored
                .detail
                .starts_with("supported native rows retained"),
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
            assert_eq!(done.exit_code, 1, "{}", done.detail);
            assert!(
                done.detail.starts_with("supported native rows retained"),
                "{}",
                done.detail
            );
            assert_eq!(recovered_runs(root.path()), groups as i64);
            // Boundaries 4, 5 and 6 each cost one whole-document pass, whatever the
            // size, after the two rechecks (2 and 3) before destination creation.
            assert_eq!(
                *seen.borrow(),
                [
                    StateBoundary::AfterFirstValidation,
                    StateBoundary::BeforeFirstStateStep,
                    StateBoundary::AfterLastStateStep
                ]
            );
            let hashed = work::get(Counter::StateSourceBytesHashed);
            assert_eq!(hashed, 5 * length, "{groups} groups");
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
}
