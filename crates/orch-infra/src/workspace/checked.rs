//! Inactive task-aware lifecycle. Handles are observations, not protection from
//! the six same-user residuals accepted by WO1–WO14.
//!
//! # Construction
//!
//! A checked project is bound only by `GitWorkspaceManager::new_checked`, which
//! opens the trusted root and `.git`, binds their identity and joins the root's
//! shared custody. The inactive SQLite composition uses this constructor. The
//! file engine uses `GitWorkspaceManager::new`, which binds no project and
//! refuses every checked operation.
//!
//! One `cleanup_for_task` answer needs no usable repository (R28 replay): with
//! no recorded branch and nothing of the task's at `workspaces/<id>`, there is
//! nothing to remove, so it succeeds after reading only. That includes a
//! checked construction that bound no project, as in shared mode outside Git.
//!
//! # Mutation custody and settlement (E130-W3)
//!
//! A checked operation holds project custody from its first check to its last.
//! Custody covers every workspace tool it spawns: the tool is *settled* only
//! when its leader's exit has been **affirmatively** observed (an exit code or a
//! terminating signal; an unknown outcome, such as a failed reap or an abandoned
//! notifier, is never evidence) **and** the process group it led is empty. A
//! tool that fails its output read (pipe error, output bound) is killed and
//! settled before the operation returns, so disposal of a failed fill never
//! races it. If settlement cannot be verified within `SETTLE_BOUND`, or the
//! operation is cancelled while a tool runs, the duty stays open on the shared
//! per-project `Custody`: every checked operation of every manager for that
//! root is refused and a failed fill's claim is retained until the duty is
//! discharged.
//!
//! ## Ownership and lifetime
//! - **Owner.** The process-wide registry (`LOCKS`) holds each project's
//!   `Custody` strongly while any duty is open, whatever happens to managers or
//!   watchers. A manager that is dropped and rebuilt for the same root (same
//!   device and inode) meets the same open duties. A healthy entry (no open duty
//!   and no manager or settlement holding it) is reclaimed on the next
//!   registry visit and after a watcher discharges the last duty.
//! - **Verifiers.** A duty is discharged only by `Settlement::settle`, by the
//!   one watcher task a cancelled or failed settlement leaves behind, by
//!   `shutdown`, or by the check made under the project lock before every
//!   checked operation and before a failed fill's disposal. The watcher is
//!   bounded: at most `SETTLE_BOUND` for the leader's exit and `SETTLE_BOUND`
//!   for the group to empty. If it expires, is cancelled (the runtime shut
//!   down) or cannot be spawned (no runtime), the duty stays open and the
//!   project stays refused; the next operation's own check can still discharge
//!   it once the leader's exit and an empty group are observable. Nothing else
//!   clears a duty, and there is no operator reset: a reset would drop the
//!   fence while a tool may still write.
//!
//! ## Signalling (E138)
//! A workspace tool is signalled only through the owner of its child: the one
//! task that holds the unreaped `tokio::process::Child` and reaps it
//! (`process::manager::supervise`). A request reaches it through the tool's
//! `ExitSignal`; the owner polls the wait first and serves a request only after
//! a poll that found the child unreaped. Nothing else reaps the child, so the
//! leader's pid, which is also its group's id, cannot have been reused while
//! the signal is sent. The observation and the act are one step in one task;
//! this module never reads "unreaped" and signals later. No signal goes by a
//! bare pid or group id: the manager's pid-keyed `kill` is not used here.
//!
//! When authority cannot be established the signal is refused, not guessed:
//! evidence that is unknown (a failed reap, a lost reaper, a notifier dropped
//! without an outcome) or an owner that is gone sends nothing, and the duty
//! stays open and the project refused. After a leader's exit has been observed
//! its group is only observed, by a zero-signal probe that delivers nothing and
//! that, on a reused id, errs toward refusal; descendants that stay in the group
//! are waited for, never signalled. The classification of the exit evidence
//! (`ExitSignal::state`) is a synchronous read and never depends on the task
//! budget.
//!
//! ## Shutdown contract (E138)
//! 1. Every cancellation and shutdown signal is bound to the original child
//!    lifecycle (above); none goes by bare pid.
//! 2. Unknown or ambiguous exit evidence refuses the signal, keeps the claim
//!    held and is reported.
//! 3. Claims stay held through a refusal. Outstanding duties (open tools, the
//!    claims held for them, and why each is unsettled) are visible in every
//!    refusal text, in `outstanding_duties` and in the warning shutdown logs. A
//!    fill's claim is on the custody from the moment its directory is claimed
//!    (`ClaimNote`), so it is listed beside the duty of a tool that is still
//!    running while the fill is pending, whether or not shutdown could settle
//!    that tool. It stays listed if the operation's future is dropped mid-fill
//!    or returns an error, and is dropped from the report only when the last
//!    duty is discharged (or, for a fill still pending, when no duty is open);
//!    the directory itself is never removed while a duty is open.
//! 4. Duties are in-memory. A restarted daemon starts with none, so the refusal
//!    ends with the process; it relies on the restart quiescence assumption
//!    below. This is a restart condition for the T12 restart/orphan row, not a
//!    claim that custody survives a restart. Actual restart and pid reuse are
//!    not verified here.
//! 5. `shutdown_custody` completes only when every owned child has been reaped
//!    (exit affirmed, group empty); anything else is returned as outstanding.
//!    It runs while the runtime is alive: once the owning task is dropped, the
//!    evidence is unknown and nothing can be signalled. Shutdown closes the
//!    shared per-root `Custody`, so every manager of the root that is built while
//!    that custody lives (while any manager or settlement still refers to it, or
//!    a duty is open) is closed with it. A custody that nothing refers to and no
//!    duty keeps is reclaimed, and a manager built after that starts open: the
//!    caller must stop building managers and admitting operations for the
//!    project during teardown, as shutdown cannot close what no longer exists.
//!    Closing and the snapshot of open duties are one step under the
//!    lock that registers a spawned tool, so an operation admitted before
//!    shutdown (past `hold`, queued for a spawn reservation, or between two
//!    tool calls) either has its tool in the snapshot or is refused at its next
//!    spawn. Shutdown does not wait for such an operation: its steps that spawn
//!    nothing (directory checks and removals) may still run after shutdown has
//!    returned, so a caller that needs those quiescent must quiesce the
//!    operations first.
//!
//! ## Assumptions this relies on, none of which the code can observe
//! - **Leader.** The tool leads its own process group (`process_group(0)` in the
//!   system manager), which its owner signals while the leader is unreaped.
//! - **Descendants.** Children that stay in the tool's group are killed (while
//!   the leader is unreaped) and awaited. A descendant that leaves the group
//!   (`setsid`, a daemonised helper, `git gc --auto` with `gc.autoDetach`,
//!   `maintenance.auto`) is outside settlement: the trusted repository
//!   configuration must disable such detach, or the deployment must accept it as
//!   an external residual. After a leader exits on its own, descendants that
//!   stay in the group are waited for but not killed.
//! - **Hooks and filters.** Repository hooks, filters and helpers run inside the
//!   tool's group and must not detach. They are trusted configuration; nothing
//!   here limits what they write.
//! - **External Git quiescence.** The project lock serialises this daemon only.
//!   No other Git client, editor or daemon may mutate the repository, its
//!   worktrees or the `.orchestry` prefix while a checked operation runs.
//! - **Restart quiescence.** See the shutdown contract above, item 4: no tool
//!   from the previous daemon may still be running when a new one first uses a
//!   project.
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::io::{Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use orch_core::Result;
use orch_core::process::{
    ExitOutcome, ExitSignal, ExitState, GroupSignal, Signal, SpawnOptions, SpawnedChild,
    WorkspaceTool,
};
use orch_core::workspace::{LocalWorkspace, MergeResult, TaskWorkspaceManager, WorkspaceDirectory};
use orch_domain::{Agent, OrchestratorConfig, Task, WorkspaceMode};
use tokio::io::AsyncReadExt;

use super::GitWorkspaceManager;
use crate::data_dir::confined::{ConfinedDir, ConfinedError, FileAccess};
use crate::workspace::owned_refs::{check_branch, find_ref, refusal};

const METADATA_LIMIT: u64 = 16 * 1024;
const OUTPUT_LIMIT: u64 = 1024 * 1024;
const ENTRY_LIMIT: usize = 4096;
/// How long one settlement step may wait: for the leader after a kill, and for
/// the tool's process group to empty.
#[cfg(not(test))]
const SETTLE_BOUND: Duration = Duration::from_secs(10);
#[cfg(test)]
const SETTLE_BOUND: Duration = Duration::from_millis(500);
const SETTLE_POLL: Duration = Duration::from_millis(20);
type ProjectLocks = BTreeMap<(u64, u64), Arc<Custody>>;
static LOCKS: OnceLock<Mutex<ProjectLocks>> = OnceLock::new();

fn at<T>(phase: &str, value: impl std::fmt::Display) -> Result<T> {
    Err(refusal(&format!("workspace {phase}: {value}")))
}
fn checked<T, E: std::fmt::Display>(phase: &str, value: std::result::Result<T, E>) -> Result<T> {
    value.map_err(|e| refusal(&format!("workspace {phase}: {e}")))
}
fn missing(error: &ConfinedError) -> bool {
    matches!(error, ConfinedError::Io(e) if e.kind() == std::io::ErrorKind::NotFound)
}
fn names(dir: &ConfinedDir) -> Result<Vec<OsString>> {
    let names = checked("preflight listing", dir.list())?;
    if names.len() > ENTRY_LIMIT {
        return at("preflight", "directory entry bound reached");
    }
    Ok(names)
}
fn exact(list: &[OsString], name: &str) -> bool {
    list.iter().any(|n| n.as_bytes() == name.as_bytes())
}
fn spelling(list: &[OsString], name: &str) -> Result<()> {
    if list.iter().any(|n| {
        n.as_bytes() != name.as_bytes() && n.as_bytes().eq_ignore_ascii_case(name.as_bytes())
    }) {
        return at("preflight", "another listed name has the task's fold key");
    }
    Ok(())
}
/// Metadata leaves use the mount-refusing open (WO7, W2): a regular file bound
/// over a leaf must not supply bytes to an ownership decision. The inherited
/// `open_file` keeps its behaviour for every other caller.
fn leaf(dir: &ConfinedDir, name: impl AsRef<std::ffi::OsStr>) -> Result<std::fs::File> {
    checked(
        "metadata",
        dir.open_file_no_mount(name, FileAccess::Untrusted),
    )
}
/// Only an absent or non-directory `.git` entry is the worktree's link file.
/// A mount, link, permission or unsupported-kernel failure is not permission to
/// read it with a weaker open.
fn not_a_directory(error: &ConfinedError) -> bool {
    missing(error)
        || matches!(error, ConfinedError::Io(e) if e.raw_os_error() == Some(nix::libc::ENOTDIR))
}
fn text(dir: &ConfinedDir, name: &str) -> Result<String> {
    let file = leaf(dir, name)?;
    let mut bytes = Vec::new();
    checked(
        "metadata",
        file.take(METADATA_LIMIT + 1).read_to_end(&mut bytes),
    )?;
    if bytes.len() as u64 > METADATA_LIMIT {
        return at("metadata", "read bound reached");
    }
    checked("metadata", String::from_utf8(bytes))
}
fn line(dir: &ConfinedDir, name: &str) -> Result<String> {
    let value = text(dir, name)?;
    let value = value.strip_suffix('\n').unwrap_or(&value);
    if value.is_empty() || value.contains(['\n', '\r', '\0']) {
        return at("metadata", "expected exactly one nonempty line");
    }
    Ok(value.to_owned())
}
fn private(dir: &ConfinedDir) -> Result<()> {
    let stat = checked("ownership", nix::sys::stat::fstat(dir))?;
    if stat.st_uid != nix::unistd::geteuid().as_raw() || stat.st_mode & 0o7777 != 0o700 {
        return at("ownership", "requires effective owner and mode 0700");
    }
    Ok(())
}

/// Project mutation custody, shared by every manager for one project root.
/// `serial` orders checked operations. `open` lists spawned tools whose
/// settlement has not been verified; while it is non-empty no checked operation
/// starts and a failed fill is not disposed of, so a cancelled or failed tool can
/// neither be raced by the next mutation nor have its claim removed under it.
/// A duty is removed only after the leader's exit has been affirmatively
/// observed and the tool's process group is empty. The registry keeps a
/// `Custody` with an open duty alive for the life of the process. `claims`
/// names the claims of cancelled or failed fills held back because of an open
/// duty, for diagnostics; `OpenDuties::active` names the claims of fills still
/// in progress, so a held claim is reported beside its tool while the fill is
/// pending, not only after it ends.
///
/// `closed` is set by shutdown, on the shared custody and not on a manager, so
/// that every manager for the root (including one built after shutdown began) is
/// closed with it. It is read and set only under the `open` lock, the same lock
/// that registers a spawned tool's duty, so a spawn is either refused or is in
/// the map before shutdown takes its snapshot. It lives as long as the custody:
/// a healthy, unreferenced custody is reclaimed and a later manager for the root
/// starts open.
#[derive(Default)]
struct Custody {
    serial: tokio::sync::Mutex<()>,
    open: Mutex<OpenDuties>,
    claims: Mutex<BTreeSet<String>>,
}
/// The duties of one project: the last ticket issued, the open duties by
/// ticket, and whether shutdown has closed the project to new tools.
#[derive(Default)]
struct OpenDuties {
    last: u64,
    duties: BTreeMap<u64, Duty>,
    closed: bool,
    /// Task ids whose claimed directory is held by an operation still filling
    /// it. Added when the claim is made, removed when the operation ends.
    active: BTreeSet<String>,
}
struct Duty {
    pid: u32,
    exit: ExitSignal,
}
/// What is known of one open duty's tool, from the exit evidence alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Standing {
    /// The leader is unreaped. Its owner can still signal the group.
    Unreaped,
    /// The exit evidence is unknown (failed reap, abandoned notifier). Nothing
    /// is signalled, because nothing establishes that the group is still ours.
    Unknown,
    /// The leader exited; the group still has a member, which is only awaited.
    Occupied,
    /// The leader exited and the group is empty.
    Settled,
}
impl Standing {
    fn describe(self) -> &'static str {
        match self {
            Standing::Unreaped => "leader unreaped",
            Standing::Unknown => "exit evidence unknown, not signalled",
            Standing::Occupied => "leader exited, group not empty",
            Standing::Settled => "settled",
        }
    }
}
impl Duty {
    fn standing(&self) -> Standing {
        match self.exit.state() {
            ExitState::Pending => Standing::Unreaped,
            ExitState::Published(outcome) if outcome.is_affirmed() => {
                if crate::process::manager::group_empty(self.pid) {
                    Standing::Settled
                } else {
                    Standing::Occupied
                }
            }
            ExitState::Published(_) | ExitState::Lost => Standing::Unknown,
        }
    }
}
/// Why a tool could not be settled. Each reason is its own refusal text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unsettled {
    /// The group was asked to die and the owner did not deliver the signal.
    Unsignalled(GroupSignal),
    /// The signal was delivered or the exit awaited, but no exit was observed
    /// within the bound.
    ExitNotObserved,
    /// The exit evidence is unknown; nothing says how, or whether, the leader
    /// ended.
    ExitUnknown,
    /// The leader exited but its group still has a member.
    GroupOccupied,
}
impl std::fmt::Display for Unsettled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Unsettled::Unsignalled(GroupSignal::Failed) => {
                "the kill was refused by the system, so the leader was not stopped"
            }
            Unsettled::Unsignalled(_) => "nothing owns the leader any more, so no kill was sent",
            Unsettled::ExitNotObserved => "the leader's exit was not observed in time",
            Unsettled::ExitUnknown => {
                "the leader's exit is unknown (lost reaper), so it was not signalled"
            }
            Unsettled::GroupOccupied => "the leader exited but its process group did not drain",
        })
    }
}
impl Custody {
    fn register(open: &mut OpenDuties, pid: u32, exit: &ExitSignal) -> u64 {
        open.last += 1;
        let ticket = open.last;
        open.duties.insert(
            ticket,
            Duty {
                pid,
                exit: exit.clone(),
            },
        );
        ticket
    }
    /// Spawn a workspace tool and open its duty in one step, or refuse because
    /// the project is closed. The spawn closure is synchronous and runs under
    /// the `open` lock, so shutdown's snapshot (taken under the same lock after
    /// it sets `closed`) either follows the registration or finds the project
    /// closed here: no tool is ever started that shutdown neither sees nor
    /// refuses. Operations already admitted past `Project::hold` meet this check
    /// at every spawn.
    fn admit(
        self: &Arc<Self>,
        spawn: impl FnOnce() -> Result<SpawnedChild>,
    ) -> Result<(SpawnedChild, Settlement)> {
        let mut open = self.open.lock().unwrap_or_else(|e| e.into_inner());
        if open.closed {
            return at("custody", "project mutation refused; workspace shut down");
        }
        let child = spawn()?;
        let ticket = Self::register(&mut open, child.pid, &child.exit);
        let settlement = Settlement {
            custody: Arc::clone(self),
            pid: child.pid,
            exit: child.exit.clone(),
            ticket: Some(ticket),
        };
        Ok((child, settlement))
    }
    fn is_closed(&self) -> bool {
        self.open.lock().unwrap_or_else(|e| e.into_inner()).closed
    }
    fn discharge(&self, ticket: u64) {
        let mut open = self.open.lock().unwrap_or_else(|e| e.into_inner());
        open.duties.remove(&ticket);
        if open.duties.is_empty() {
            self.claims
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
        }
    }
    fn is_open(&self) -> bool {
        let open = self.open.lock().unwrap_or_else(|e| e.into_inner());
        !open.duties.is_empty()
    }
    /// Note that a fill has claimed its directory, from now until it ends. The
    /// claim is reported with any duty open meanwhile.
    fn begin_claim(&self, id: &str) {
        let mut open = self.open.lock().unwrap_or_else(|e| e.into_inner());
        open.active.insert(id.to_owned());
    }
    /// The fill ended, however it ended: the claim is no longer active. If a
    /// duty is open the directory stays held, so the claim moves, in the same
    /// lock hold, to the retained claims that the last discharge clears.
    fn end_claim(&self, id: &str) {
        let mut open = self.open.lock().unwrap_or_else(|e| e.into_inner());
        open.active.remove(id);
        if !open.duties.is_empty() {
            self.claims
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(id.to_owned());
        }
    }
    /// Note that a claim was left in place because a duty is open. Atomic with
    /// the duty map: a claim is recorded only while some duty is open, and the
    /// discharge of the last duty clears it.
    fn retain_claim(&self, id: &str) {
        let open = self.open.lock().unwrap_or_else(|e| e.into_inner());
        if !open.duties.is_empty() {
            self.claims
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(id.to_owned());
        }
    }
    /// The open duties, after discharging any that can now be verified.
    fn unsettled(&self) -> Option<String> {
        let mut open = self.open.lock().unwrap_or_else(|e| e.into_inner());
        open.duties
            .retain(|_, duty| duty.standing() != Standing::Settled);
        if open.duties.is_empty() {
            self.claims
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
            return None;
        }
        Some(format!(
            "settlement unverified for {}",
            self.outstanding_locked(&open).join(", ")
        ))
    }
    /// Every outstanding duty, one line each, as an operator would read it.
    fn outstanding(&self) -> Vec<String> {
        let open = self.open.lock().unwrap_or_else(|e| e.into_inner());
        self.outstanding_locked(&open)
    }
    fn outstanding_locked(&self, open: &OpenDuties) -> Vec<String> {
        let mut lines: Vec<_> = open
            .duties
            .values()
            .map(|duty| {
                format!(
                    "tool process group {} ({})",
                    duty.pid,
                    duty.standing().describe()
                )
            })
            .collect();
        // A claim is outstanding while a duty is open: those of cancelled or
        // failed fills, and those of fills still pending.
        let mut held: BTreeSet<String> = self
            .claims
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if !open.duties.is_empty() {
            held.extend(open.active.iter().cloned());
        }
        lines.extend(held.iter().map(|id| format!("claim for task {id} held")));
        lines
    }
    /// Close the project to new tools and settle every open duty for shutdown:
    /// ask each unreaped leader's owner to kill its group, observe each exit
    /// and drain, and discharge what is verified. What is left is returned, one
    /// line per outstanding duty: those are children this process could neither
    /// reap nor show to be gone. No tool can start after the snapshot: closing
    /// and the snapshot are one step under the lock `admit` checks.
    async fn shutdown(&self) -> Vec<String> {
        let duties: Vec<(u64, u32, ExitSignal)> = {
            let mut open = self.open.lock().unwrap_or_else(|e| e.into_inner());
            open.closed = true;
            open.duties
                .iter()
                .map(|(ticket, duty)| (*ticket, duty.pid, duty.exit.clone()))
                .collect()
        };
        // Request every kill before waiting on any, so the bounds overlap.
        let requests: Vec<_> = duties
            .iter()
            .map(|(_, _, exit)| exit.signal_group(Signal::Kill))
            .collect();
        let settled = futures::future::join_all(duties.into_iter().zip(requests).map(
            |((ticket, pid, exit), request)| async move {
                let _ = tokio::time::timeout(SETTLE_BOUND, request.outcome()).await;
                let exited = tokio::time::timeout(SETTLE_BOUND, exit.wait())
                    .await
                    .is_ok_and(|outcome| outcome.is_affirmed());
                (ticket, exited && drained(pid).await)
            },
        ))
        .await;
        for (ticket, verified) in settled {
            if verified {
                self.discharge(ticket);
            }
        }
        let _ = self.unsettled();
        self.outstanding()
    }
}
/// Drop the registry's hold on every project that is healthy: no open duty and
/// no manager or settlement referring to it.
fn reclaim() {
    let mut locks = LOCKS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    locks.retain(|_, custody| Arc::strong_count(custody) > 1 || custody.is_open());
}

/// Held while an operation owns a freshly claimed task directory. Created with
/// the claim, it puts the claim on the custody at once, so a tool still running
/// for the fill is reported with the directory it may be writing to, whether or
/// not the fill ever ends. Dropped on every exit, including cancellation of the
/// operation's future, it hands the claim to the retained claims if a duty is
/// still open.
struct ClaimNote<'a> {
    custody: &'a Custody,
    id: &'a str,
}
impl<'a> ClaimNote<'a> {
    fn new(custody: &'a Custody, id: &'a str) -> Self {
        custody.begin_claim(id);
        Self { custody, id }
    }
}
impl Drop for ClaimNote<'_> {
    fn drop(&mut self) {
        self.custody.end_claim(self.id);
    }
}

/// The duty to settle one spawned workspace tool, opened at spawn. Dropping it
/// undischarged (cancellation, or a settlement step that failed) asks the
/// leader's owner to kill the tool's group and leaves the duty open on a watcher
/// until the leader's exit and an empty group are verified; the project stays
/// refused meanwhile. The settlement holds no pid-keyed signalling authority:
/// the only signal it can cause is one the child's own owner serves.
struct Settlement {
    custody: Arc<Custody>,
    pid: u32,
    exit: ExitSignal,
    ticket: Option<u64>,
}
/// After the leader exited: wait, bounded, for its group to empty. Only
/// observes. Descendants that left the group (`setsid`, daemonised hooks or Git
/// maintenance) cannot be observed here; see the quiescence assumptions.
async fn drained(pid: u32) -> bool {
    let deadline = Instant::now() + SETTLE_BOUND;
    loop {
        if crate::process::manager::group_empty(pid) {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(SETTLE_POLL).await;
    }
}
/// A verified settlement: the leader's affirmed exit and an empty group, and
/// what became of the kill that was asked for, if one was.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Settled {
    outcome: ExitOutcome,
    /// The owner's answer to the kill request. `Some(Delivered)` is the only
    /// answer that says a kill was sent; the others, and `None` (no request, or
    /// no answer within the bound), say the leader's exit was observed anyway.
    kill: Option<GroupSignal>,
}
impl Settled {
    /// What this settlement may truthfully be called in a diagnostic.
    fn describe(&self) -> &'static str {
        match self.kill {
            // A delivered signal and a verified exit are two facts; neither
            // says the signal was what ended the leader.
            Some(GroupSignal::Delivered) => "kill signal sent; exit verified and settled",
            Some(GroupSignal::Reaped) => "had already exited and was settled; no kill was sent",
            Some(GroupSignal::Failed) => {
                "exited without a delivered kill and was settled; the kill was refused"
            }
            Some(GroupSignal::Unowned) => {
                "exited without a delivered kill and was settled; nothing owned it"
            }
            None => "exited without a confirmed kill and was settled",
        }
    }
}
impl Settlement {
    /// Open a duty for a synthetic child. Production spawns through
    /// `Custody::admit`, which also refuses once the project is closed.
    #[cfg(test)]
    fn begin(custody: Arc<Custody>, pid: u32, exit: ExitSignal) -> Self {
        let ticket = {
            let mut open = custody.open.lock().unwrap_or_else(|e| e.into_inner());
            Custody::register(&mut open, pid, &exit)
        };
        Self {
            custody,
            pid,
            exit,
            ticket: Some(ticket),
        }
    }
    /// Observe the leader's exit, then an empty group. With `kill`, first ask
    /// the leader's owner to kill the group and bound the leader wait. An `Err`
    /// leaves the duty open and says why.
    async fn settle(&mut self, kill: bool) -> std::result::Result<Settled, Unsettled> {
        let mut unsignalled = None;
        let mut answer = None;
        let outcome = if kill {
            let delivered =
                tokio::time::timeout(SETTLE_BOUND, self.exit.signal_group(Signal::Kill).outcome())
                    .await;
            if let Ok(delivered) = delivered {
                answer = Some(delivered);
                if matches!(delivered, GroupSignal::Failed | GroupSignal::Unowned) {
                    unsignalled = Some(delivered);
                }
            }
            tokio::time::timeout(SETTLE_BOUND, self.exit.wait())
                .await
                .map_err(|_| {
                    unsignalled.map_or(Unsettled::ExitNotObserved, Unsettled::Unsignalled)
                })?
        } else {
            self.exit.wait().await
        };
        if !outcome.is_affirmed() {
            return Err(unsignalled.map_or(Unsettled::ExitUnknown, Unsettled::Unsignalled));
        }
        if !drained(self.pid).await {
            return Err(Unsettled::GroupOccupied);
        }
        if let Some(ticket) = self.ticket.take() {
            self.custody.discharge(ticket);
        }
        Ok(Settled {
            outcome,
            kill: answer,
        })
    }
}
impl Drop for Settlement {
    fn drop(&mut self) {
        let Some(ticket) = self.ticket.take() else {
            return;
        };
        // Sent now, served by the owner if the leader is still unreaped. With
        // no owner, or none left, nothing is signalled and the duty stays open.
        let request = self.exit.signal_group(Signal::Kill);
        let (custody, pid, exit) = (Arc::clone(&self.custody), self.pid, self.exit.clone());
        // Without a runtime nothing can watch; the duty then stays open on the
        // registry and the next operation's own check can still discharge it.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let _ = tokio::time::timeout(SETTLE_BOUND, request.outcome()).await;
                let exited = tokio::time::timeout(SETTLE_BOUND, exit.wait())
                    .await
                    .is_ok_and(|outcome| outcome.is_affirmed());
                if exited && drained(pid).await {
                    custody.discharge(ticket);
                    drop(custody);
                    reclaim();
                } else {
                    tracing::warn!(
                        pid,
                        "workspace tool settlement unverified; project mutation stays refused"
                    );
                }
            });
        }
    }
}

/// Opened once by `GitWorkspaceManager::new_checked`. A failed construction stays failed.
/// The legacy constructor never opens one. Shared mode does not use these handles.
/// A second manager for the same root shares its lock.
pub(super) struct Project {
    root: ConfinedDir,
    common: ConfinedDir,
    custody: Arc<Custody>,
}
impl Project {
    pub(super) fn open(root: &Path, state: &Path) -> std::result::Result<Self, String> {
        (|| -> Result<Self> {
            if !trusted_layout(root, state) {
                return at(
                    "construction",
                    "requires an absolute trusted project and its .orchestry",
                );
            }
            let root = checked("construction", ConfinedDir::open(root))?;
            let stat = checked("construction", nix::sys::stat::fstat(&root))?;
            let common = checked("construction", root.open_dir_no_mount(".git"))?;
            let mut locks = LOCKS
                .get_or_init(Default::default)
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            locks.retain(|_, custody| Arc::strong_count(custody) > 1 || custody.is_open());
            let custody = Arc::clone(locks.entry((stat.st_dev, stat.st_ino)).or_default());
            Ok(Self {
                root,
                common,
                custody,
            })
        })()
        .map_err(|e| e.to_string())
    }
    fn recheck(&self) -> Result<()> {
        checked("project", self.root.check_child_dir(".git", &self.common))
    }
    /// Take project mutation custody, or refuse while a tool's settlement is
    /// unverified. The refusal is read after the lock is held, so the previous
    /// holder's unsettled duty is always visible.
    async fn hold(&self) -> Result<tokio::sync::MutexGuard<'_, ()>> {
        if self.custody.is_closed() {
            return at("custody", "project mutation refused; workspace shut down");
        }
        let guard = self.custody.serial.lock().await;
        // An operation queued behind another is admitted only now.
        if self.custody.is_closed() {
            return at("custody", "project mutation refused; workspace shut down");
        }
        if let Some(open) = self.custody.unsettled() {
            return at("custody", format!("project mutation refused; {open}"));
        }
        Ok(guard)
    }
    /// Outstanding duties of this project, one line each: tools not yet shown
    /// to be reaped with an empty group, and the claims held back by them.
    pub(super) fn outstanding(&self) -> Vec<String> {
        let _ = self.custody.unsettled();
        self.custody.outstanding()
    }
    /// Stop spawning tools for this project, for every manager of its root, and
    /// settle every open duty: each unreaped leader is killed through its
    /// owner, each exit and group is observed. Returns what could not be shown
    /// reaped; empty means every child this process spawned for the project is
    /// reaped, including those of operations admitted before shutdown began
    /// (their next spawn is refused). Duties live only in this process: after a
    /// restart nothing remembers them.
    pub(super) async fn shutdown(&self) -> Vec<String> {
        let outstanding = self.custody.shutdown().await;
        if !outstanding.is_empty() {
            tracing::warn!(
                outstanding = %outstanding.join("; "),
                "workspace shutdown with outstanding duties"
            );
        }
        outstanding
    }
    /// Observe late settlement after shutdown has closed admission. This
    /// retains uncertain duties and sends no further stop requests.
    pub(super) async fn wait_for_custody(&self) {
        while self.custody.unsettled().is_some() {
            tokio::time::sleep(SETTLE_POLL).await;
        }
    }
    fn prefix_if_present(&self) -> Result<Option<Prefix>> {
        self.recheck()?;
        let state = match self.root.open_dir_no_mount(".orchestry") {
            Ok(dir) => dir,
            Err(e) if missing(&e) => return Ok(None),
            Err(e) => return at("prefix", e),
        };
        let parent = match state.open_dir_no_mount("workspaces") {
            Ok(dir) => dir,
            Err(e) if missing(&e) => return Ok(None),
            Err(e) => return at("prefix", e),
        };
        let prefix = Prefix { state, parent };
        prefix.recheck(self)?;
        Ok(Some(prefix))
    }
    fn prefix(&self, create: bool) -> Result<Prefix> {
        self.recheck()?;
        let state = descend(&self.root, ".orchestry", create)?;
        let parent = descend(&state, "workspaces", create)?;
        let prefix = Prefix { state, parent };
        prefix.recheck(self)?;
        Ok(prefix)
    }
}
/// The paths a checked manager may look below: an absolute project root without
/// `.` or `..`, and its own `.orchestry`.
fn trusted_layout(root: &Path, state: &Path) -> bool {
    root.is_absolute()
        && !root
            .components()
            .any(|c| matches!(c, Component::ParentDir | Component::CurDir))
        && state == root.join(".orchestry")
}
fn descend(parent: &ConfinedDir, name: &str, create: bool) -> Result<ConfinedDir> {
    match parent.open_dir_no_mount(name) {
        Ok(dir) => Ok(dir),
        Err(e) if create && missing(&e) => checked("prefix create", parent.claim_dir_private(name)),
        Err(e) => at("prefix", e),
    }
}
struct Prefix {
    state: ConfinedDir,
    parent: ConfinedDir,
}
impl Prefix {
    fn recheck(&self, project: &Project) -> Result<()> {
        project.recheck()?;
        checked(
            "prefix",
            project.root.check_child_dir(".orchestry", &self.state),
        )?;
        checked(
            "prefix",
            self.state.check_child_dir("workspaces", &self.parent),
        )
    }
    fn failed_fill_absent(&self, project: &Project, id: &str, dir: &ConfinedDir) -> Result<bool> {
        self.recheck(project)?;
        private(dir)?;
        let listed = names(&self.parent)?;
        spelling(&listed, id)?;
        if exact(&listed, id) {
            self.task(project, id, dir)?;
            return Ok(false);
        }
        // Confirm absence through a no-follow lookup as well as the exact
        // listing. Only failed initialization may use this disposition.
        match self.parent.open_dir_no_mount(id) {
            Err(error) if missing(&error) => Ok(true),
            Err(error) => at("failed fill identity", error),
            Ok(_) => at("failed fill identity", "task name appeared after listing"),
        }
    }
    fn task(&self, project: &Project, id: &str, dir: &ConfinedDir) -> Result<()> {
        self.recheck(project)?;
        checked("task identity", self.parent.check_child_dir(id, dir))?;
        private(dir)
    }
}
struct Checkout {
    branch: Option<String>,
    oid: Option<String>,
    admin: Option<Admin>,
    /// The held isolated `.git` directory whose marker was verified.
    isolated: Option<ConfinedDir>,
}
struct Admin {
    /// The task's forward `.git` link line as read at preflight.
    link: String,
    parent: ConfinedDir,
    name: String,
    dir: ConfinedDir,
    gitdir: String,
    commondir: String,
    head: String,
}
impl Admin {
    fn linkage(&self, project: &Project) -> Result<()> {
        self.recheck(project)?;
        scan_locks(&self.dir, 0)?;
        if line(&self.dir, "gitdir")? != self.gitdir
            || line(&self.dir, "commondir")? != self.commondir
            || line(&self.dir, "HEAD")? != self.head
        {
            return at("admin linkage", "metadata changed since preflight");
        }
        Ok(())
    }
    fn recheck(&self, project: &Project) -> Result<()> {
        project.recheck()?;
        checked(
            "admin identity",
            project.common.check_child_dir("worktrees", &self.parent),
        )?;
        checked(
            "admin identity",
            self.parent.check_child_dir(&self.name, &self.dir),
        )
    }
}

impl GitWorkspaceManager {
    #[cfg(test)]
    fn boundary(&self, phase: &'static str) -> Result<()> {
        if *self.checked_failure.lock().unwrap() == Some(phase) {
            return at(phase, "injected I/O failure");
        }
        Ok(())
    }
    #[cfg(test)]
    fn mutate_at(&self, phase: &'static str) {
        let mut slot = self.checked_mutation.lock().unwrap();
        if slot.as_ref().is_some_and(|(at, _)| *at == phase) {
            let (_, mutate) = slot.take().unwrap();
            drop(slot);
            mutate();
        }
    }
    /// The last check before phase 1. It is synchronous, so nothing awaits
    /// between it and the first removal. Verification observed the checkout
    /// before awaited ref lookups; this re-reads both sides of the ownership
    /// link (or the isolated marker) and the lock observations as one sequence
    /// against that snapshot. A mismatch removes nothing. Later changes remain
    /// among the accepted same-user residuals.
    fn final_recheck(
        &self,
        project: &Project,
        prefix: &Prefix,
        id: &str,
        dir: &ConfinedDir,
        checkout: &Checkout,
    ) -> Result<()> {
        prefix.task(project, id, dir)?;
        if let Some(admin) = &checkout.admin {
            if line(dir, ".git")? != admin.link {
                return at("ownership", "checkout link changed since preflight");
            }
            // Identity, locks, backlink, commondir and HEAD of the administrative side.
            admin.linkage(project)?;
        }
        if let Some(git) = &checkout.isolated {
            checked("isolated identity", dir.check_child_dir(".git", git))?;
            if text(git, "orch-task")? != marker(&self.project_root, id)? {
                return at("ownership", "isolated marker changed since preflight");
            }
            scan_locks(git, 0)?;
        }
        Ok(())
    }
    fn task_names(&self, parent: &ConfinedDir) -> Result<Vec<OsString>> {
        #[cfg(test)]
        if let Some(names) = self.checked_listing.lock().unwrap().as_ref() {
            return Ok(names.clone());
        }
        names(parent)
    }
    fn project(&self) -> Result<&Project> {
        self.checked.as_deref().map_err(|e| refusal(e))
    }
    /// Whether nothing below `root` is this task's to remove: the prefix or the
    /// entry is absent, or only another name's entry answers to the id (R118).
    /// Reads only. A link, a mount, a non-directory or an unreadable step is a
    /// refusal, not absence.
    fn no_task_directory(&self, root: &ConfinedDir, id: &str) -> Result<bool> {
        let state = match root.open_dir_no_mount(".orchestry") {
            Ok(dir) => dir,
            Err(e) if missing(&e) => return Ok(true),
            Err(e) => return at("prefix", e),
        };
        let parent = match state.open_dir_no_mount("workspaces") {
            Ok(dir) => dir,
            Err(e) if missing(&e) => return Ok(true),
            Err(e) => return at("prefix", e),
        };
        if exact(&self.task_names(&parent)?, id) {
            return Ok(false);
        }
        match parent.open_dir_no_mount(id) {
            Ok(_) => Ok(true),
            Err(e) if missing(&e) => Ok(true),
            Err(e) => at("preflight", e),
        }
    }
    /// Every tool call has a before and after check, even after an exit/spawn
    /// failure. These observations do not close the Git pathname residuals.
    async fn tool(
        &self,
        project: &Project,
        prefix: Option<&Prefix>,
        task: Option<(&str, &ConfinedDir)>,
        tool: WorkspaceTool,
        args: &[String],
        initializing: bool,
    ) -> Result<crate::workspace::Captured> {
        let check = || -> Result<()> {
            project.recheck()?;
            if let Some(prefix) = prefix {
                prefix.recheck(project)?;
                if let Some((id, dir)) = task {
                    prefix.task(project, id, dir)?;
                }
            }
            Ok(())
        };
        check()?;
        let output = self.tool_unbracketed(&project.custody, tool, args).await;
        if let Err(postcheck) = check() {
            if initializing
                && let Ok(output) = &output
                && output.code != 0
                && let (Some(prefix), Some((id, dir))) = (prefix, task)
                && matches!(prefix.failed_fill_absent(project, id, dir), Ok(true))
            {
                return at(
                    "fill",
                    format!(
                        "command exit {}; {}; expected absence after failed initialization",
                        output.code, output.combined
                    ),
                );
            }
            return match output {
                Ok(output) => at(
                    "tool postcheck",
                    format!("command exit {}; {postcheck}", output.code),
                ),
                Err(error) => at("tool postcheck", format!("{error}; {postcheck}")),
            };
        }
        output
    }
    async fn tool_unbracketed(
        &self,
        custody: &Arc<Custody>,
        tool: WorkspaceTool,
        args: &[String],
    ) -> Result<crate::workspace::Captured> {
        // Merge keeps the process-wide admission domain of the owned-ref
        // slice, including when preparation uses a wholly synthetic manager.
        let merge = tool == WorkspaceTool::Git
            && (args.first().is_some_and(|arg| arg == "merge")
                || matches!(args, [option, value, ..] if option == "-c" && value == "user.useConfigOnly=true"));
        let identity_lookup = tool == WorkspaceTool::Git
            && matches!(args, [cmd, scope, includes, ..]
                if cmd == "config" && scope == "--local" && includes == "--no-includes");
        let domain = if merge {
            crate::process::gate::SpawnDomain::default()
        } else {
            self.spawn_domain.clone()
        };
        let reservation = domain
            .reserve(crate::process::gate::SpawnSite::Workspace)
            .await;
        // Admission and the duty are one step: a project closed by shutdown
        // while this operation waited for its reservation spawns nothing.
        let (child, mut settlement) = custody.admit(|| {
            checked(
                "tool spawn",
                reservation.run(|| {
                    self.process_manager.spawn_workspace_tool(
                        tool,
                        args,
                        SpawnOptions {
                            cwd: self.project_root.clone(),
                            ..Default::default()
                        },
                    )
                }),
            )
        })?;
        let combined = Mutex::new(String::new());
        async fn read<R: tokio::io::AsyncRead + Unpin>(
            reader: Option<R>,
            combined: &Mutex<String>,
        ) -> std::io::Result<Vec<u8>> {
            let mut bytes = Vec::new();
            if let Some(mut reader) = reader {
                let mut chunk = [0u8; 8192];
                loop {
                    let count = reader.read(&mut chunk).await?;
                    if count == 0 {
                        break;
                    }
                    if bytes.len() as u64 + count as u64 > OUTPUT_LIMIT {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "tool output read bound reached",
                        ));
                    }
                    bytes.extend_from_slice(&chunk[..count]);
                    let mut combined = combined
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if combined.encode_utf16().count() < crate::workspace::MAX_COMBINED_LEN {
                        combined.push_str(&String::from_utf8_lossy(&chunk[..count]));
                    }
                }
            }
            Ok(bytes)
        }
        let out =
            match tokio::try_join!(read(child.stdout, &combined), read(child.stderr, &combined)) {
                Ok((out, _)) => out,
                Err(error) => {
                    // Custody continues through the kill and the verified exit, so
                    // the caller's disposal never races a tool still settling.
                    let settled = settlement.settle(true).await;
                    return at(
                        "tool output",
                        format!(
                            "{error}; tool {}",
                            match settled {
                                Ok(settled) => settled.describe().to_owned(),
                                Err(why) => format!(
                                    "settlement unverified ({why}), project mutation refused"
                                ),
                            }
                        ),
                    );
                }
            };
        let outcome = match settlement.settle(false).await {
            Ok(settled) => settled.outcome,
            Err(why) => {
                return at(
                    "tool settlement",
                    format!("settlement unverified ({why}); project mutation refused"),
                );
            }
        };
        // A terminating signal must not impersonate a normal conflict or missing key.
        if (merge || identity_lookup) && outcome.code.is_none() {
            return at(
                "merge",
                format!("git terminated without an exit code ({:?})", outcome.signal),
            );
        }
        let stdout = checked("tool output", String::from_utf8(out))?;
        Ok(crate::workspace::Captured {
            combined: combined
                .into_inner()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            stdout,
            code: outcome.code.unwrap_or(1),
        })
    }
    async fn git(
        &self,
        project: &Project,
        prefix: Option<&Prefix>,
        task: Option<(&str, &ConfinedDir)>,
        args: &[&str],
    ) -> Result<crate::workspace::Captured> {
        self.tool(
            project,
            prefix,
            task,
            WorkspaceTool::Git,
            &args.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>(),
            false,
        )
        .await
    }
    async fn initialize_git(
        &self,
        project: &Project,
        prefix: &Prefix,
        id: &str,
        dir: &ConfinedDir,
        args: &[&str],
    ) -> Result<crate::workspace::Captured> {
        self.tool(
            project,
            Some(prefix),
            Some((id, dir)),
            WorkspaceTool::Git,
            &args.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>(),
            true,
        )
        .await
    }
    async fn layout(&self, project: &Project) -> Result<()> {
        let common_names = names(&project.common)?;
        if exact(&common_names, "commondir") {
            return at("preflight", "redirected common repository is unsupported");
        }
        text(&project.common, "config")?;
        // Git interprets its config; do not approximate config syntax ourselves.
        let storage = self
            .git(
                project,
                None,
                None,
                &["config", "--local", "--get", "extensions.refStorage"],
            )
            .await?;
        if !matches!(storage.code, 0 | 1) || (storage.code == 0 && storage.stdout.trim() != "files")
        {
            return at("preflight", "unsupported reference storage");
        }
        for name in names(&project.common)? {
            if name.as_bytes().ends_with(b".lock") || name == "reftable" {
                return at("preflight", "Git lock or unsupported reference storage");
            }
        }
        if exact(&names(&project.common)?, "refs") {
            let refs = checked("refs", project.common.open_dir_no_mount("refs"))?;
            scan_locks(&refs, 0)?;
        }
        Ok(())
    }

    async fn merge_identity(
        &self,
        project: &Project,
        prefix: &Prefix,
        task: (&str, &ConfinedDir),
        branch: &str,
        key: &str,
    ) -> Result<String> {
        let result = self
            .git(
                project,
                Some(prefix),
                Some(task),
                &["config", "--local", "--no-includes", "--null", "--get", key],
            )
            .await?;
        match result.code {
            1 => Err(orch_core::Error::WorkspaceMergeIdentity {
                branch: branch.into(),
            }),
            0 => result
                .stdout
                .strip_suffix('\0')
                .filter(|value| !value.trim().is_empty() && !value.contains(['\0', '\r', '\n']))
                .map(str::to_owned)
                .ok_or_else(|| orch_core::Error::WorkspaceMergeIdentity {
                    branch: branch.into(),
                }),
            code => at(
                "merge identity",
                format!("git config exited with code {code}"),
            ),
        }
    }
    async fn listing(
        &self,
        project: &Project,
        prefix: Option<&Prefix>,
        task: Option<(&str, &ConfinedDir)>,
    ) -> Result<String> {
        let result = self
            .git(
                project,
                prefix,
                task,
                &[
                    "for-each-ref",
                    "--format=%(refname)%00%(objectname)%00%(objecttype)%00%(symref)",
                    "refs/heads",
                ],
            )
            .await?;
        if result.code != 0 {
            return at("preflight", "ref listing failed");
        }
        Ok(result.stdout)
    }
    async fn ref_oid(
        &self,
        project: &Project,
        prefix: Option<&Prefix>,
        task: Option<(&str, &ConfinedDir)>,
        id: &str,
        branch: &str,
    ) -> Result<String> {
        find_ref(id, branch, &self.listing(project, prefix, task).await?)
    }
    async fn verify(
        &self,
        project: &Project,
        prefix: &Prefix,
        id: &str,
        dir: &ConfinedDir,
    ) -> Result<Checkout> {
        prefix.task(project, id, dir)?;
        if names(dir)?.is_empty() {
            return at("preflight", "existing empty directory is not claimed");
        }
        match dir.open_dir_no_mount(".git") {
            Ok(git) => {
                let expected = marker(&self.project_root, id)?;
                if text(&git, "orch-task")? != expected {
                    return at("preflight", "foreign isolated marker");
                }
                scan_locks(&git, 0)?;
                checked("isolated identity", dir.check_child_dir(".git", &git))?;
                return Ok(Checkout {
                    branch: None,
                    oid: None,
                    admin: None,
                    isolated: Some(git),
                });
            }
            Err(e) if not_a_directory(&e) => {}
            Err(e) => return at("preflight", e),
        }
        // Only a non-directory `.git` reaches the link file, which the
        // mount-refusing leaf open then reads: regular file, no symlink, no
        // mount and exactly one hard link.
        let admin = self.admin_for_task(project, id, dir)?;
        let head = &admin.head;
        let branch = head
            .strip_prefix("ref: refs/heads/")
            .ok_or_else(|| refusal("workspace preflight: detached or invalid HEAD"))?;
        check_branch(id, branch)?;
        let oid = self
            .ref_oid(project, Some(prefix), Some((id, dir)), id, branch)
            .await?;
        prefix.task(project, id, dir)?;
        admin.linkage(project)?;
        Ok(Checkout {
            branch: Some(branch.to_owned()),
            oid: Some(oid),
            admin: Some(admin),
            isolated: None,
        })
    }
    fn admin_for_task(&self, project: &Project, id: &str, dir: &ConfinedDir) -> Result<Admin> {
        let link = line(dir, ".git")?;
        let target = link
            .strip_prefix("gitdir: ")
            .ok_or_else(|| refusal("workspace metadata: invalid gitdir"))?;
        let base = self.project_root.join(".git").join("worktrees");
        let target = Path::new(target);
        let component = target
            .strip_prefix(&base)
            .or_else(|_| target.strip_prefix("../../../.git/worktrees"))
            .ok()
            .filter(|p| p.components().count() == 1)
            .and_then(Path::to_str)
            .filter(|s| *s != "." && *s != "..")
            .ok_or_else(|| refusal("workspace metadata: invalid admin component"))?;
        let parent = checked("admin", project.common.open_dir_no_mount("worktrees"))?;
        let admin = checked("admin", parent.open_dir_no_mount(component))?;
        let admin = Admin {
            link: link.clone(),
            gitdir: line(&admin, "gitdir")?,
            commondir: line(&admin, "commondir")?,
            head: line(&admin, "HEAD")?,
            parent,
            name: component.to_owned(),
            dir: admin,
        };
        admin.recheck(project)?;
        let expected = self.orchestry_dir.join("workspaces").join(id).join(".git");
        if Path::new(&line(&admin.dir, "gitdir")?) != expected {
            return at("preflight", "foreign worktree backlink");
        }
        let common_link = line(&admin.dir, "commondir")?;
        if Path::new(&common_link) != Path::new("../..")
            && Path::new(&common_link) != self.project_root.join(".git")
        {
            return at("preflight", "unsupported common directory link");
        }
        // Resolve the supported link through the retained parents, comparing
        // the held common inode without following untrusted '..' components.
        project.recheck()?;
        scan_locks(&admin.dir, 0)?;
        Ok(admin)
    }
    async fn unused(&self, project: &Project, branch: &str, own: Option<&str>) -> Result<()> {
        let target = format!("ref: refs/heads/{branch}");
        if line(&project.common, "HEAD")? == target {
            return at("preflight", "project HEAD uses branch");
        }
        if !exact(&names(&project.common)?, "worktrees") {
            return Ok(());
        }
        let parent = checked(
            "admin listing",
            project.common.open_dir_no_mount("worktrees"),
        )?;
        for name in names(&parent)? {
            let name = name
                .to_str()
                .ok_or_else(|| refusal("workspace preflight: non-UTF8 admin name"))?;
            let admin = checked("admin listing", parent.open_dir_no_mount(name))?;
            checked("admin listing", parent.check_child_dir(name, &admin))?;
            scan_locks(&admin, 0)?;
            if Some(name) != own && line(&admin, "HEAD")? == target {
                return at("preflight", "another checkout uses branch");
            }
        }
        Ok(())
    }
    fn result_directory(
        &self,
        project: &Project,
        prefix: Prefix,
        id: String,
        dir: ConfinedDir,
        branch: Option<String>,
    ) -> Result<LocalWorkspace> {
        prefix.task(project, &id, &dir)?;
        let project = Arc::clone(self.checked.as_ref().map_err(|e| refusal(e))?);
        let path = self.orchestry_dir.join("workspaces").join(&id);
        let directory = WorkspaceDirectory::new(dir.into_file(), move |file| {
            prefix.recheck(&project)?;
            checked("entry", prefix.parent.check_child_file(&id, file))
        });
        Ok(LocalWorkspace::TaskDirectory {
            display_path: checked("display path", path.to_str().ok_or("non-UTF8 project path"))?
                .to_owned(),
            branch,
            directory,
        })
    }
    fn dispose_claim(
        &self,
        project: &Project,
        prefix: &Prefix,
        id: &str,
        dir: &ConfinedDir,
    ) -> Result<()> {
        prefix.task(project, id, dir)?;
        checked("failed fill phase 1 contents", dir.remove_contents())?;
        prefix.task(project, id, dir)?;
        checked(
            "failed fill phase 2 name",
            prefix.parent.remove_empty_child(id, dir),
        )
    }
}

fn marker(project: &Path, id: &str) -> Result<String> {
    checked("marker", serde_json::to_string(&(project, id)))
}
fn scan_locks(dir: &ConfinedDir, depth: usize) -> Result<()> {
    scan_locks_bounded(dir, depth, &mut 8192)
}
fn scan_locks_bounded(dir: &ConfinedDir, depth: usize, remaining: &mut usize) -> Result<()> {
    if depth == 32 {
        return at("preflight", "metadata traversal bound reached");
    }
    for name in names(dir)? {
        *remaining = remaining
            .checked_sub(1)
            .ok_or_else(|| refusal("workspace preflight: metadata entry bound reached"))?;
        if name.as_bytes().ends_with(b".lock") || name == "locked" || name == "reftable" {
            return at("preflight", "Git lock or unsupported storage");
        }
        match dir.open_dir_no_mount(&name) {
            Ok(child) => scan_locks_bounded(&child, depth + 1, remaining)?,
            Err(ConfinedError::WrongType(_)) => {
                leaf(dir, &name)?;
            }
            Err(ConfinedError::Io(e)) if e.raw_os_error() == Some(nix::libc::ENOTDIR) => {
                leaf(dir, &name)?;
            }
            Err(e) => return at("preflight", e),
        }
    }
    Ok(())
}

#[async_trait]
impl TaskWorkspaceManager for GitWorkspaceManager {
    async fn prepare_for_task(
        &self,
        task: &Task,
        agent: &Agent,
        config: &OrchestratorConfig,
    ) -> Result<LocalWorkspace> {
        let mode = Self::resolve_mode(task, agent, config);
        if mode == WorkspaceMode::Shared {
            return Ok(LocalWorkspace::SharedRoot {
                project_root: self.project_root.clone(),
            });
        }
        super::sanitize_path_segment(&task.id).map_err(|e| refusal(&e.to_string()))?;
        let project = self.project()?;
        let _lock = project.hold().await?;
        self.layout(project).await?;
        let existing_prefix = project.prefix_if_present()?;
        if let Some(prefix) = existing_prefix.as_ref() {
            let entries = self.task_names(&prefix.parent)?;
            if !exact(&entries, &task.id) {
                match prefix.parent.open_dir_no_mount(&task.id) {
                    Ok(_) => {
                        spelling(&entries, &task.id)?;
                        return at(
                            "preflight",
                            "opened directory is not listed under the exact task name",
                        );
                    }
                    Err(e) if missing(&e) => {}
                    Err(e) => return at("preflight", e),
                }
            }
            if exact(&entries, &task.id) {
                let dir = checked("preflight", prefix.parent.open_dir_no_mount(&task.id))?;
                let checkout = self.verify(project, prefix, &task.id, &dir).await?;
                if (mode == WorkspaceMode::Worktree) != checkout.branch.is_some() {
                    return at("preflight", "workspace mode does not match checkout");
                }
                return self.result_directory(
                    project,
                    existing_prefix.expect("present prefix"),
                    task.id.clone(),
                    dir,
                    checkout.branch,
                );
            }
        }
        let slug = super::sanitize_title(&task.title);
        let branch = format!(
            "orchestry/{}/{}",
            task.id,
            if slug.is_empty() { &task.id } else { &slug }
        );
        let oid = if mode == WorkspaceMode::Worktree {
            check_branch(&task.id, &branch)?;
            let listing = self
                .listing(project, existing_prefix.as_ref(), None)
                .await?;
            // Validate aliases even when no exact ref exists yet. A deliberately
            // absent exact ref is the only error that means creation is allowed.
            match find_ref(&task.id, &branch, &listing) {
                Ok(oid) => Some(oid),
                Err(e)
                    if listing.lines().all(|row| {
                        row.split('\0').next() != Some(&format!("refs/heads/{branch}"))
                    }) =>
                {
                    validate_new_ref(&task.id, &branch, &listing)?;
                    let _ = e;
                    None
                }
                Err(e) => return Err(e),
            }
        } else {
            None
        };
        let path = self.orchestry_dir.join("workspaces").join(&task.id);
        let path = checked(
            "display path",
            path.to_str().ok_or("non-UTF8 workspace path"),
        )?;
        let prefix = match existing_prefix {
            Some(prefix) => prefix,
            None => project.prefix(true)?,
        };
        let dir = checked("claim", prefix.parent.claim_dir_private(&task.id))?;
        // From here the directory exists. However this operation ends, a claim
        // whose tool is still unsettled is reported with that duty.
        let _claim = ClaimNote::new(&project.custody, &task.id);
        let fill = async {
            #[cfg(test)]
            self.boundary("fill")?;
            if mode == WorkspaceMode::Worktree {
                if let Some(oid) = oid {
                    // Full refs in worktree add otherwise produce a detached
                    // HEAD. First attach detached at that ref, then bind HEAD
                    // explicitly to the same verified full ref (H6).
                    self.unused(project, &branch, None).await?;
                    let full = format!("refs/heads/{branch}");
                    let added = self
                        .initialize_git(
                            project,
                            &prefix,
                            &task.id,
                            &dir,
                            &["worktree", "add", "--detach", path, &full],
                        )
                        .await?;
                    if added.code != 0 {
                        return at("fill", "worktree add failed");
                    }
                    if self
                        .ref_oid(
                            project,
                            Some(&prefix),
                            Some((&task.id, &dir)),
                            &task.id,
                            &branch,
                        )
                        .await?
                        != oid
                    {
                        return at("fill", "surviving ref changed");
                    }
                    let admin = self.admin_for_task(project, &task.id, &dir)?;
                    if admin.head != oid {
                        return at(
                            "fill",
                            "detached initialization does not match surviving ref",
                        );
                    }
                    self.unused(project, &branch, Some(&admin.name)).await?;
                    admin.linkage(project)?;
                    let attach = self
                        .git(
                            project,
                            Some(&prefix),
                            Some((&task.id, &dir)),
                            &["-C", path, "symbolic-ref", "HEAD", &full],
                        )
                        .await?;
                    if attach.code != 0 {
                        return at("fill", "full-ref HEAD attach failed");
                    }
                } else {
                    let result = self
                        .initialize_git(
                            project,
                            &prefix,
                            &task.id,
                            &dir,
                            &["worktree", "add", "-b", &branch, path],
                        )
                        .await?;
                    if result.code != 0 {
                        return at("fill", "worktree add failed");
                    }
                }
            } else {
                let root = checked(
                    "display path",
                    self.project_root.to_str().ok_or("non-UTF8 project path"),
                )?;
                let result = self
                    .initialize_git(
                        project,
                        &prefix,
                        &task.id,
                        &dir,
                        &["clone", "--local", "--no-hardlinks", "--", root, path],
                    )
                    .await?;
                if result.code != 0 {
                    let exclude = format!(
                        "--exclude-from={}",
                        self.orchestry_dir.join("workspace-exclude").display()
                    );
                    let copied = self
                        .tool(
                            project,
                            Some(&prefix),
                            Some((&task.id, &dir)),
                            WorkspaceTool::Rsync,
                            &[
                                "-a".into(),
                                // Preserve mode 0700 on the existing claimed root.
                                "--no-perms".into(),
                                "--exclude=/.orchestry/".into(),
                                exclude,
                                "./".into(),
                                format!("{path}/"),
                            ],
                            false,
                        )
                        .await?;
                    if copied.code != 0 {
                        return at("fill", "clone and copy failed");
                    }
                }
                let git = checked("fill marker", dir.open_dir_no_mount(".git"))?;
                let mut file = checked("fill marker", git.create_file("orch-task"))?;
                checked(
                    "fill marker",
                    file.write_all(marker(&self.project_root, &task.id)?.as_bytes()),
                )?;
            }
            prefix.task(project, &task.id, &dir)?;
            // Strip nested state through the held directory, with the same
            // mount refusal and object-relative cleanup as the task root.
            if exact(&names(&dir)?, ".orchestry") {
                let nested = checked("nested state", dir.open_dir_no_mount(".orchestry"))?;
                checked("nested state", nested.remove_contents())?;
                checked(
                    "nested state",
                    dir.remove_empty_child(".orchestry", &nested),
                )?;
            }
            self.verify(project, &prefix, &task.id, &dir).await
        }
        .await;
        match fill {
            Ok(checkout) => {
                self.result_directory(project, prefix, task.id.clone(), dir, checkout.branch)
            }
            Err(error) => {
                // WO3: a name lost by Git's own failure cleanup is expected.
                // No admin/ref operation is authorized on this path.
                // A tool still settling, or one whose settlement is unverified,
                // may still write here: the claim is left as it is.
                let disposal = if let Some(open) = project.custody.unsettled() {
                    project.custody.retain_claim(&task.id);
                    Err(refusal(&format!(
                        "workspace custody: claim retained; {open}"
                    )))
                } else {
                    match prefix.failed_fill_absent(project, &task.id, &dir) {
                        Ok(true) => {
                            Ok("expected absence after failed initialization; no disposal needed")
                        }
                        Ok(false) => self
                            .dispose_claim(project, &prefix, &task.id, &dir)
                            .map(|()| "contents and name removed"),
                        Err(error) => Err(error),
                    }
                };
                at(
                    "failed fill",
                    format!(
                        "{error}; disposal: {}",
                        disposal.map_or_else(|e| e.to_string(), str::to_owned)
                    ),
                )
            }
        }
    }
    async fn changed_files_for_task(&self, id: &str, branch: &str) -> Result<Vec<String>> {
        check_branch(id, branch)?;
        let project = self.project()?;
        let _lock = project.hold().await?;
        self.layout(project).await?;
        let prefix = project.prefix(false)?;
        let dir = checked("preflight", prefix.parent.open_dir_no_mount(id))?;
        let checkout = self.verify(project, &prefix, id, &dir).await?;
        if checkout.branch.as_deref() != Some(branch) {
            return at("preflight", "recorded branch differs from checkout");
        }
        let oid = checkout
            .oid
            .as_deref()
            .ok_or_else(|| refusal("workspace preflight: missing checkout ref"))?;
        if self
            .ref_oid(project, Some(&prefix), Some((id, &dir)), id, branch)
            .await?
            != oid
        {
            return at("preflight", "ref moved");
        }
        let base = self
            .git(
                project,
                Some(&prefix),
                Some((id, &dir)),
                &["merge-base", "HEAD", oid],
            )
            .await?;
        if base.code != 0 || base.stdout.trim().is_empty() {
            return Ok(Vec::new());
        }
        if self
            .ref_oid(project, Some(&prefix), Some((id, &dir)), id, branch)
            .await?
            != oid
        {
            return at("diff", "ref moved");
        }
        let diff = self
            .git(
                project,
                Some(&prefix),
                Some((id, &dir)),
                &[
                    "diff",
                    "--name-only",
                    &format!("{}...{oid}", base.stdout.trim()),
                ],
            )
            .await?;
        if diff.code != 0 {
            return Ok(Vec::new());
        }
        Ok(diff
            .stdout
            .lines()
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect())
    }
    async fn merge_back_for_task(&self, id: &str, branch: &str) -> Result<MergeResult> {
        // Trial 40 reports the failed stage without echoing Git or workspace details.
        let mut stage = "preflight";
        let result = async {
            check_branch(id, branch)?;
            let project = self.project()?;
            let _lock = project.hold().await?;
            self.layout(project).await?;
            let prefix = project.prefix(false)?;
            let dir = checked("preflight", prefix.parent.open_dir_no_mount(id))?;
            let checkout = self.verify(project, &prefix, id, &dir).await?;
            if checkout.branch.as_deref() != Some(branch) {
                return at("preflight", "recorded branch differs from checkout");
            }
            let oid = checkout
                .oid
                .as_deref()
                .ok_or_else(|| refusal("workspace preflight: missing checkout ref"))?;
            let name = self
                .merge_identity(project, &prefix, (id, &dir), branch, "user.name")
                .await?;
            let email = self
                .merge_identity(project, &prefix, (id, &dir), branch, "user.email")
                .await?;
            if self
                .ref_oid(project, Some(&prefix), Some((id, &dir)), id, branch)
                .await?
                != oid
            {
                return at("preflight", "ref moved");
            }
            stage = "merge code";
            let result = self
                .git(
                    project,
                    Some(&prefix),
                    Some((id, &dir)),
                    &[
                        "-c",
                        "user.useConfigOnly=true",
                        // Pin both roles to the validated local values, even if
                        // trusted Git config also declares role-specific identities.
                        "-c",
                        &format!("author.name={name}"),
                        "-c",
                        &format!("author.email={email}"),
                        "-c",
                        &format!("committer.name={name}"),
                        "-c",
                        &format!("committer.email={email}"),
                        "merge",
                        "--no-ff",
                        oid,
                        "-m",
                        &format!("Merge {branch}"),
                    ],
                )
                .await?;
            if result.code == 0 {
                return Ok(MergeResult::Success);
            }
            let info = crate::workspace::merge::truncate_utf16(result.combined.trim(), 1000);
            if result.code != 1 {
                return at(
                    "merge",
                    format!("git exited with code {}: {info}", result.code),
                );
            }
            stage = "not confirmed";
            let head = self
                .git(
                    project,
                    Some(&prefix),
                    Some((id, &dir)),
                    &["rev-parse", "--verify", "MERGE_HEAD"],
                )
                .await?;
            let unmerged = self
                .git(
                    project,
                    Some(&prefix),
                    Some((id, &dir)),
                    &["-c", "core.quotepath=true", "ls-files", "--unmerged"],
                )
                .await?;
            if head.code != 0
                || head.stdout.trim() != oid
                || unmerged.code != 0
                || unmerged.stdout.is_empty()
            {
                return at("merge", format!("git did not confirm a conflict: {info}"));
            }
            stage = "abort";
            let abort = self
                .git(
                    project,
                    Some(&prefix),
                    Some((id, &dir)),
                    &["merge", "--abort"],
                )
                .await?;
            if abort.code != 0 {
                let diagnostic =
                    crate::workspace::merge::truncate_utf16(abort.combined.trim(), 1000);
                return at(
                    "merge abort",
                    format!("git exited with code {}: {diagnostic}", abort.code),
                );
            }
            Ok(MergeResult::Conflict {
                conflict_info: info,
            })
        }
        .await;
        result.inspect_err(|_| {
            tracing::warn!(target: "trial40_s08b", "s08b merge stage: {stage}");
        })
    }
    async fn cleanup_for_task(&self, id: &str, branch: Option<&str>) -> Result<()> {
        super::sanitize_path_segment(id).map_err(|e| refusal(&e.to_string()))?;
        if let Some(branch) = branch {
            check_branch(id, branch)?;
        }
        // A project that bound no repository still has a root to read. The
        // legacy constructor grants not even that.
        if branch.is_none()
            && let Err(unbound) = &self.checked
            && unbound != super::CHECKED_UNBOUND
            && trusted_layout(&self.project_root, &self.orchestry_dir)
        {
            let root = checked("preflight", ConfinedDir::open(&self.project_root))?;
            if self.no_task_directory(&root, id)? {
                return Ok(());
            }
        }
        let project = self.project()?;
        let _lock = project.hold().await?;
        // Without a recorded branch there is no ref to judge, so an absent
        // workspace does not wait on the repository's layout.
        if branch.is_none() && self.no_task_directory(&project.root, id)? {
            return Ok(());
        }
        self.layout(project).await?;
        let Some(prefix) = project.prefix_if_present()? else {
            return self.missing_cleanup(project, id, branch).await;
        };
        let entries = self.task_names(&prefix.parent)?;
        // A different spelling grants no removal authority, even on a folding FS.
        if !exact(&entries, id) {
            match prefix.parent.open_dir_no_mount(id) {
                Ok(_) => return Ok(()), // Another listed name, never authority.
                Err(e) if missing(&e) => return self.missing_cleanup(project, id, branch).await,
                Err(e) => return at("preflight", e),
            }
        }
        let dir = checked("preflight", prefix.parent.open_dir_no_mount(id))?;
        let checkout = self.verify(project, &prefix, id, &dir).await?;
        if branch.is_some() && checkout.branch.as_deref() != branch {
            return at("preflight", "recorded branch differs from checkout");
        }
        if let Some(actual) = checkout.branch.as_deref() {
            self.unused(
                project,
                actual,
                checkout.admin.as_ref().map(|a| a.name.as_str()),
            )
            .await?;
        }
        let oid = if let Some(branch) = branch {
            self.unused(
                project,
                branch,
                checkout.admin.as_ref().map(|a| a.name.as_str()),
            )
            .await?;
            {
                let oid = self
                    .ref_oid(project, Some(&prefix), Some((id, &dir)), id, branch)
                    .await?;
                if checkout.oid.as_deref() != Some(&oid) {
                    return at("preflight", "ref moved");
                }
                Some(oid)
            }
        } else {
            None
        };
        #[cfg(test)]
        self.mutate_at("phase 1 recheck");
        checked(
            "phase 1 recheck",
            self.final_recheck(project, &prefix, id, &dir, &checkout),
        )?;
        #[cfg(test)]
        self.boundary("phase 1 contents")?;
        checked("phase 1 contents", dir.remove_contents())?;
        #[cfg(test)]
        self.boundary("phase 1 reached")?;
        checked("phase 1 reached", prefix.task(project, id, &dir))?;
        #[cfg(test)]
        self.boundary("phase 2 name")?;
        checked("phase 2 name", prefix.parent.remove_empty_child(id, &dir))?;
        if let Some(admin) = checkout.admin {
            checked("phase 2 reached", prefix.recheck(project))?;
            #[cfg(test)]
            self.boundary("phase 2 reached")?;
            #[cfg(test)]
            self.mutate_at("phase 2 reached");
            checked("phase 3 admin", admin.linkage(project))?;
            checked("phase 3 admin contents", admin.dir.remove_contents())?;
            checked("phase 3 admin identity", admin.recheck(project))?;
            checked(
                "phase 3 admin name",
                admin.parent.remove_empty_child(&admin.name, &admin.dir),
            )?;
        }
        if let (Some(branch), Some(oid)) = (branch, oid) {
            #[cfg(test)]
            self.boundary("phase 3 reached")?;
            checked("phase 3 reached", self.layout(project).await)?;
            checked("phase 3 reached", self.unused(project, branch, None).await)?;
            if checked(
                "phase 3 reached",
                self.ref_oid(project, Some(&prefix), None, id, branch).await,
            )? != oid
            {
                return at("phase 3 reached", "ref moved before deletion");
            }
            let result = checked(
                "phase 4 ref",
                self.git(
                    project,
                    Some(&prefix),
                    None,
                    &[
                        "update-ref",
                        "-d",
                        "--no-deref",
                        &format!("refs/heads/{branch}"),
                        &oid,
                    ],
                )
                .await,
            )?;
            if result.code != 0 {
                return at("phase 4 ref", "compare-and-delete failed");
            }
        }
        Ok(())
    }
}
impl GitWorkspaceManager {
    async fn missing_cleanup(
        &self,
        project: &Project,
        id: &str,
        branch: Option<&str>,
    ) -> Result<()> {
        if let Some(branch) = branch {
            let listing = self.listing(project, None, None).await?;
            if listing
                .lines()
                .any(|row| row.split('\0').next() == Some(&format!("refs/heads/{branch}")))
            {
                return at(
                    "preflight",
                    "missing directory with a recorded ref; removal cannot resume",
                );
            }
            validate_new_ref(id, branch, &listing)?;
        }
        Ok(())
    }
}
fn validate_new_ref(id: &str, branch: &str, listing: &str) -> Result<()> {
    // Reuse the exact parser, appending a synthetic row only to validate absence
    // and aliases. No synthetic object id is ever passed to Git.
    let row = format!(
        "{listing}refs/heads/{branch}\0{}\0commit\0\n",
        "0".repeat(40)
    );
    find_ref(id, branch, &row).map(|_| ())
}

#[cfg(test)]
#[path = "checked/replay_tests.rs"]
mod replay_tests;
#[cfg(test)]
#[path = "checked_tests.rs"]
mod tests;
