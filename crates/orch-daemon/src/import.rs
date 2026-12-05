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
    pub confirm_preapproval: bool,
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
        let scratch = request.tmp_dir.clone();
        // A cancelled async caller must not drop exclusion while its blocking
        // SQLite read still runs. Transfer the guard with the work, then retain
        // the same locked description for baseline checking and publication.
        let guard = existing.take().expect("existing destination guard");
        let completed = tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            native_tests::pause_completion(&destination);
            let result =
                orch_infra::import::completion::read_completion(&destination, &id, &scratch);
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
            Ok(Ok(Some((record, _files)))) => {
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
            Ok(Ok(None)) => (),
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
