//! Stopped archive import through one held session. No command registers it.

use super::{ImportOutcome, outcome};
use crate::discovery::classify_socket;
use crate::restore::{OfflinePlace, RestorePreview};
use crate::restore_listener::{ListenerRefusal, require_no_listener};
use orch_infra::data_dir::confined::{ConfinedDir, FileAccess};
use orch_infra::data_dir::{Holder, LockKind, paths};
use orch_infra::sqlite::{ArchiveImportPlace, ArchiveImportSession, RestoreRefusal};
use orch_proto::error::exit;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

/// Environment choices are captured by the CLI before entering the operation.
pub struct ArchiveImportRequest {
    /// The export file.
    pub archive: PathBuf,
    pub place: OfflinePlace,
    /// `--yes`.
    pub yes: bool,
    /// Each `--assume-stopped` run id.
    pub assume_stopped: Vec<String>,
}

const RECOVERY: &str = "; an unfinished restore stands: finish it with \
     `orch db restore --continue` or undo it with `orch db restore --abandon`";

/// R113 in one process, with no daemon. One session holds the destination's
/// lock and 1.0's from before the listener is looked for until discovery is
/// published. `show` gets the disclosure in order and answers
/// [`RestorePreview::Question`]; its other answers are not read. `cancel` is
/// read before the locks are taken and up to the restore marker, not after it.
///
/// It blocks, and must be called from a blocking thread of a Tokio runtime.
/// Nothing of the directory importer is reached from here.
pub fn import_archive_stopped(
    request: ArchiveImportRequest,
    show: &mut dyn FnMut(RestorePreview<'_>) -> io::Result<bool>,
    cancel: &AtomicBool,
) -> ImportOutcome {
    // The owner boundary, as the directory importer has it.
    if std::env::var_os("ORCH_TASK_ID").is_some() || std::env::var_os("ORCH_AGENT_ID").is_some() {
        return outcome(2, "import is an owner-only offline operation");
    }
    if cancel.load(Ordering::Relaxed) {
        return outcome(2, "cancelled before import started");
    }
    let (project, data_dir) = match destination(&request.place) {
        Ok(destination) => destination,
        Err(detail) => return outcome(2, &detail),
    };
    let holder = Holder {
        kind: LockKind::Import,
        pid: std::process::id(),
        started_at: orch_core::clock::Clock::now_iso(&orch_infra::clock::SystemClock),
        binary_version: env!("CARGO_PKG_VERSION").into(),
        executable: "orch import".into(),
    };
    let session = match ArchiveImportSession::open(ArchiveImportPlace {
        project: &project,
        data_home: &request.place.data_home,
        data_dir: &data_dir,
        holder: &holder,
    }) {
        Ok(session) => session,
        Err(refusal) => return refused(&refusal, &data_dir),
    };
    let procedural = session.lockless();
    let listener = tokio::runtime::Handle::current().block_on(require_no_listener(
        &project,
        request.place.socket.as_deref(),
        &request.place.tmp_dir,
        async |path: &Path| classify_socket(path).await,
    ));
    let mut result = match listener {
        Err(refusal) => {
            let code = match refusal {
                ListenerRefusal::Running => exit::LOCK_CONFLICT,
                ListenerRefusal::Unproven => exit::GENERAL,
            };
            outcome(u8::try_from(code).unwrap_or(1), &refusal.to_string())
        }
        Ok(()) => match session.import(
            &request.archive,
            request.yes,
            &request.assume_stopped,
            show,
            cancel,
        ) {
            Ok(_) => outcome(0, "the archive is imported"),
            Err(refusal) => refused(&refusal, &data_dir),
        },
    };
    result.procedural_exclusion = procedural;
    result
}

/// The authorized project and data directory (R33, R34), from local owner
/// input and discovery alone. Nothing is taken from the archive and nothing is
/// created.
fn destination(place: &OfflinePlace) -> Result<(PathBuf, PathBuf), String> {
    let project = std::fs::canonicalize(&place.project)
        .map_err(|error| format!("cannot resolve the project directory: {error}"))?;
    if !place.data_home.is_absolute() {
        return Err("data home and data directory must be absolute".into());
    }
    let data_dir = match &place.data_dir {
        Some(path) if path.is_absolute() => path.clone(),
        Some(_) => return Err("data home and data directory must be absolute".into()),
        None => recorded_data_dir(&project, &place.data_home)
            .ok_or("the project's pointer and record name no data directory; set ORCH_DATA_DIR")?,
    };
    Ok((project, data_dir))
}

/// The directory that the record of the project's pointer names (R107). A
/// refusal leaves the access times of both as they were.
fn recorded_data_dir(project: &Path, data_home: &Path) -> Option<PathBuf> {
    let mut bytes = Vec::new();
    let pointer = ConfinedDir::open(project)
        .ok()?
        .open_file(".orch-project", FileAccess::Untrusted)
        .ok()?;
    // On the checked descriptor and before the first read. No ordinary read
    // stands in where this fails.
    preserve_access_time(&pointer).ok()?;
    pointer.take(65).read_to_end(&mut bytes).ok()?;
    let id = std::str::from_utf8(&bytes).ok()?.strip_suffix('\n')?;
    paths::validate_project_id(id).ok()?;
    paths::read_project_record_for_import(data_home, id).ok()
}

#[cfg(target_os = "linux")]
fn preserve_access_time(file: &std::fs::File) -> nix::Result<()> {
    use nix::fcntl::{FcntlArg, OFlag, fcntl};
    let flags = OFlag::from_bits_truncate(fcntl(file, FcntlArg::F_GETFL)?);
    fcntl(file, FcntlArg::F_SETFL(flags | OFlag::O_NOATIME)).map(drop)
}

#[cfg(not(target_os = "linux"))]
fn preserve_access_time(_: &std::fs::File) -> nix::Result<()> {
    Err(nix::errno::Errno::ENOTSUP)
}

/// The refusal's own text and status. A standing marker is left to R138
/// recovery, and the outcome says that the import is unfinished.
fn refused(refusal: &RestoreRefusal, data_dir: &Path) -> ImportOutcome {
    let mut result = outcome(
        u8::try_from(refusal.exit_code()).unwrap_or(1),
        &refusal.to_string(),
    );
    // Any object at the marker's name, or one that cannot be looked at, stands.
    result.unfinished = ConfinedDir::open(data_dir).is_ok_and(|root| {
        !matches!(
            root.open_file_if_present("restore-in-progress", FileAccess::Untrusted),
            Ok(None)
        )
    });
    if result.unfinished {
        result.detail.push_str(RECOVERY);
    }
    result
}

#[cfg(all(test, target_os = "linux"))]
#[path = "archive_tests.rs"]
mod tests;
