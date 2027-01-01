//! Offline stopped restore. No daemon, protocol operation or storage handle
//! escapes, and no command is registered.

#[allow(
    dead_code,
    reason = "archive routing has no caller until the stopped storage façade is joined"
)]
mod archive_route;

use crate::discovery::classify_socket;
use crate::restore_listener::{ListenerRefusal, require_no_listener};
use orch_engine::disk_floor::floor_bytes;
use orch_infra::data_dir::confined::ConfinedDir;
use orch_infra::data_dir::{Holder, LockKind};
use orch_infra::sqlite::{
    RestoreDone, RestorePlace, RestoreRecovery, RestoreRefusal, RestoreSession,
};
use orch_proto::error::exit;
use std::io;
use std::path::{Path, PathBuf};

pub use orch_infra::sqlite::{HeldEffect, HeldFinish, HeldFinishes, RestorePreview};

/// Environment choices are captured by the CLI before entering the operation.
pub struct OfflinePlace {
    /// The project directory.
    pub project: PathBuf,
    pub data_home: PathBuf,
    /// `ORCH_DATA_DIR`, when set.
    pub data_dir: Option<PathBuf>,
    pub tmp_dir: PathBuf,
    /// `ORCH_SOCKET`, when set.
    pub socket: Option<PathBuf>,
}

/// One form of `orch db restore`.
pub enum RestoreRequest {
    /// Restore the backup in this directory; `yes` is `--yes`.
    Restore {
        backup: PathBuf,
        yes: bool,
        /// `--stop-runs`.
        stop_runs: bool,
        /// Each `--assume-stopped` run id.
        assume_stopped: Vec<String>,
    },
    /// `--continue`.
    Continue,
    /// `--abandon`.
    Abandon,
}

/// How one form ended.
#[derive(Debug)]
pub struct RestoreOutcome {
    pub exit_code: u8,
    pub detail: String,
    /// This and the next two are set when a restore is in place.
    pub lineage: Option<String>,
    pub generation: Option<String>,
    /// The directory below `backups/` that holds the replaced state.
    pub pre_restore: Option<String>,
    /// `None` after a continuation too, which does not count them again.
    pub ended_leases: Option<usize>,
    /// D-1: set when a restore is in place. A continuation recomputes it.
    pub held_finishes: Option<HeldFinishes>,
}

/// R138 in one process, with no daemon. The caller has refused an agent context.
/// `show` gets the disclosure in order and answers [`RestorePreview::Question`];
/// its other answers are not read. There is no cancellation: a run that is
/// killed leaves what `--continue` and `--abandon` read.
pub async fn restore_offline(
    place: OfflinePlace,
    request: RestoreRequest,
    show: &mut dyn FnMut(RestorePreview<'_>) -> io::Result<bool>,
) -> RestoreOutcome {
    let project = match std::fs::canonicalize(&place.project) {
        Ok(project) => project,
        Err(error) => {
            return ended(
                exit::GENERAL,
                format!("cannot resolve the project directory: {error}"),
            );
        }
    };
    let holder = Holder {
        kind: LockKind::Restore,
        pid: std::process::id(),
        started_at: orch_core::clock::Clock::now_iso(&orch_infra::clock::SystemClock),
        binary_version: env!("CARGO_PKG_VERSION").into(),
        executable: "orch db restore".into(),
    };
    let at = RestorePlace {
        project: &project,
        data_home: &place.data_home,
        data_dir: place.data_dir.as_deref(),
        holder: &holder,
    };
    match perform(&place, &at, request, show).await {
        Ok(outcome) => outcome,
        Err(stop) => {
            let mut detail = stop.to_string();
            if at.marker_stands().unwrap_or(false) {
                detail.push_str(
                    "; an unfinished restore stands: finish it with \
                     `orch db restore --continue` or undo it with `orch db restore --abandon`",
                );
            }
            ended(stop.exit_code(), detail)
        }
    }
}

/// Each form takes its locks first, and looks for a listener under them before
/// it reads a database.
async fn perform(
    place: &OfflinePlace,
    at: &RestorePlace<'_>,
    request: RestoreRequest,
    show: &mut dyn FnMut(RestorePreview<'_>) -> io::Result<bool>,
) -> Result<RestoreOutcome, Stop> {
    Ok(match request {
        RestoreRequest::Restore {
            backup,
            yes,
            stop_runs,
            assume_stopped,
        } => {
            let session = RestoreSession::open(at)?.with_run_controls(stop_runs, assume_stopped);
            no_listener(place, at.project).await?;
            in_place(session.restore(at, &backup, yes, show, &mut fits)?)
        }
        RestoreRequest::Continue => {
            let recovery = RestoreRecovery::open(at)?;
            // R31: without a 1.0 lock to hold, nothing may be listening.
            if recovery.lockless() {
                no_listener(place, at.project).await?;
            }
            recovery
                .resume(at)?
                .map_or_else(nothing_unfinished, in_place)
        }
        RestoreRequest::Abandon => {
            let recovery = RestoreRecovery::open(at)?;
            if recovery.lockless() {
                no_listener(place, at.project).await?;
            }
            if recovery.abandon(at)? {
                ended(0, "the unfinished restore is undone".into())
            } else {
                nothing_unfinished()
            }
        }
    })
}

/// R106: every endpoint that the project itself gives.
async fn no_listener(place: &OfflinePlace, project: &Path) -> Result<(), ListenerRefusal> {
    require_no_listener(
        project,
        place.socket.as_deref(),
        &place.tmp_dir,
        async |path: &Path| classify_socket(path).await,
    )
    .await
}

/// B11: `size` more bytes leave the disk floor free on the database's filesystem.
fn fits(database: &Path, size: u64) -> io::Result<bool> {
    // fsblkcnt_t is 32 bits on macOS and 64 bits on Linux.
    fn bytes(blocks: impl Into<u64>, block: u64) -> io::Result<u64> {
        blocks
            .into()
            .checked_mul(block)
            .ok_or_else(|| io::Error::other("the filesystem's size does not fit in 64 bits"))
    }
    let parent = database
        .parent()
        .ok_or_else(|| io::Error::other("the database has no directory"))?;
    let directory = ConfinedDir::open(parent).map_err(io::Error::other)?;
    let stat = nix::sys::statvfs::fstatvfs(&directory)?;
    let block = stat.fragment_size();
    let floor = floor_bytes(bytes(stat.blocks(), block)?);
    let available = bytes(stat.blocks_available(), block)?;
    Ok(floor
        .checked_add(size)
        .is_some_and(|needed| needed <= available))
}

/// Why a form did not complete.
#[derive(Debug, thiserror::Error)]
enum Stop {
    #[error(transparent)]
    Storage(#[from] RestoreRefusal),
    #[error(transparent)]
    Listener(#[from] ListenerRefusal),
}

impl Stop {
    fn exit_code(&self) -> i32 {
        match self {
            Self::Storage(refusal) => refusal.exit_code(),
            Self::Listener(ListenerRefusal::Running) => exit::LOCK_CONFLICT,
            Self::Listener(ListenerRefusal::Unproven) => exit::GENERAL,
        }
    }
}

fn ended(exit_code: i32, detail: String) -> RestoreOutcome {
    RestoreOutcome {
        exit_code: u8::try_from(exit_code).unwrap_or(1),
        detail,
        lineage: None,
        generation: None,
        pre_restore: None,
        ended_leases: None,
        held_finishes: None,
    }
}

fn nothing_unfinished() -> RestoreOutcome {
    ended(0, "no restore is unfinished".into())
}

fn in_place(done: RestoreDone) -> RestoreOutcome {
    RestoreOutcome {
        lineage: Some(done.lineage),
        generation: Some(done.generation),
        pre_restore: Some(done.pre_restore),
        ended_leases: done.ended_leases,
        held_finishes: done.held_finishes,
        ..ended(0, "the restore is in place".into())
    }
}
