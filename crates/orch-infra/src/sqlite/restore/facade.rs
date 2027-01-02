//! Switched-off stopped restore: the offline forms of `orch db restore` over the
//! storage steps. Only the daemon crate's `restore_offline` calls this, and no
//! command is registered.
//!
//! Every form takes 1.0's lock before it looks at anything of the project and
//! holds it until it returns. Where the project has no such file, keeping 1.0
//! out is a procedure and not a lock (R31): the caller has to find no listener,
//! and the file must still be missing wherever the lock is looked at again.
//! Where it has no `.orchestry` at all, that has to stay so too. Neither is made.
//!
//! A fresh restore is a [`Session`] and `--continue` or `--abandon` is a
//! [`Recovery`]. Both take `orch.lock` after 1.0's and before the caller looks
//! for a listener (R106), so before anything is read. A refusal writes nothing
//! but the holder text of `orch.lock`, up to staging, whose leftovers the next
//! run sweeps. A recovery runs only for the project and the directory that the
//! marker names, and holds the marker to the bytes that it admitted.
//!
//! The one effect outside the files is `--stop-runs` (R100): after consent it
//! stops the processes that the replaced state records, and a restore that
//! refuses later does not bring them back.
//!
//! What the restore cannot yet judge it refuses: a database it cannot read and
//! an open peer reservation of the replaced database (D8). A held finish (D-1)
//! refuses nothing: it is disclosed and, on consent, set aside with the replaced
//! state.
use super::{
    Preconditions, SqliteError, abandon_restore, close,
    confirm::{self, Consent},
    continue_restore::{self, ContinueError},
    finish, hash_database_file,
    held::{self, HeldFinishes},
    marker::{self, Marker},
    process_check::{Alive, PreparedStop, Processes, RecordedBy, RecordedRun, Scan},
    recover::Boundary,
    stage_disclosed, swap, sweep,
};
use crate::{
    data_dir::{
        DataDir, DataDirError, Holder, LegacyGuard,
        backup::{
            restore::{
                Kind,
                manifest::{
                    self, FullManifest, Limits,
                    admission::{MAX_ARCHIVE_FILES, MAX_ARCHIVE_MANIFEST_BYTES},
                },
            },
            workspaces,
        },
        confined::{ConfinedDir, ConfinedError, FileAccess},
        paths,
        stopped::{Database, StoppedGuard},
    },
    sqlite::{
        init::PROJECT_DIRECTORY, migrations::SCHEMA_VERSION, task_format::codec::UniqueValue,
    },
};
use nix::{errno::Errno, fcntl::AtFlags, sys::stat::fstatat};
use orch_core::process::{IdentifiedStop, ProcessIdentity, ProcessStart};
use rusqlite::{Connection, OptionalExtension};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    cell::RefCell,
    collections::{BTreeSet, HashSet},
    fmt::Debug,
    io::{self, Read},
    path::{Path, PathBuf},
};

const STATE: &str = ".orchestry";
const LEGACY_LOCK: &str = ".daemon-owner.lock";
const POINTER: &str = ".orch-project";
/// The oldest schema whose run records are read here.
const OLDEST_RUNS: i64 = 4;
/// The longest run id and `local` value that are read.
const RECORD_BYTES: i64 = 65_536;

#[cfg(test)]
thread_local! {
    /// Runs between the backup's verification and the read by name, in each pass
    /// of the checks and in each recomputation.
    static VERIFIED: RefCell<Option<Box<dyn FnMut()>>> = const { RefCell::new(None) };
    /// Times a recomputed listing went to the backup to be judged.
    static REJUDGED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Where one command runs. The caller has refused an agent context before this.
pub struct Place<'a> {
    /// The canonical project directory.
    pub project: &'a Path,
    pub data_home: &'a Path,
    /// `ORCH_DATA_DIR`, when set. It chooses the folder and nothing else.
    pub data_dir: Option<&'a Path>,
    pub holder: &'a Holder,
}

impl Place<'_> {
    /// The id in the project's pointer file.
    fn project_id(&self) -> Result<String> {
        let project = ConfinedDir::open(self.project)?;
        let mut bytes = Vec::new();
        project
            .open_file(POINTER, FileAccess::Untrusted)?
            .take(65)
            .read_to_end(&mut bytes)?;
        let id = String::from_utf8(bytes)
            .ok()
            .and_then(|text| text.strip_suffix('\n').map(str::to_owned))
            .ok_or_else(|| refused("the project's pointer file holds no project id"))?;
        paths::validate_project_id(&id)?;
        Ok(id)
    }

    fn resolve(&self) -> Result<PathBuf> {
        Ok(paths::resolve(
            self.data_dir,
            self.data_home,
            &self.project_id()?,
        )?)
    }

    /// Whether an unfinished restore stands, for the report of a refusal.
    pub fn marker_stands(&self) -> Result<bool> {
        let root = ConfinedDir::open(&self.resolve()?)?;
        Ok(root.has_entry(marker::NAME.as_ref())?)
    }
}

/// What a person is shown before the one question, in this order, and the
/// question itself. Texts of the backup are escaped already.
#[derive(Debug, Clone, Copy)]
pub enum RestorePreview<'a> {
    /// R78's list begins, with what could be learnt of the database that the
    /// restore replaces.
    ReplacedRead,
    ReplacedAbsent,
    ReplacedUnreadable,
    /// R78's warning, shown as it is.
    Warning(&'static str),
    /// An identity that the backup holds enabled.
    Identity {
        id: &'a str,
        kind: &'a str,
        name: &'a str,
        /// Whether the replaced database disabled or revoked it; `None` when
        /// that could not be read.
        marked_off: Option<bool>,
    },
    /// A token that the backup holds enabled. Its hash is not listed.
    Token {
        id: &'a str,
        identity_id: &'a str,
        label: Option<&'a str>,
        allows_destructive: bool,
        expires_at: Option<i64>,
        marked_off: Option<bool>,
    },
    /// R117: the names below `.orchestry/workspaces/` that the backup's tasks
    /// would own, also when there is none.
    Workspaces(&'a [String]),
    /// R133: whether agent tasks are preapproved, after the restore and now.
    Preapproval {
        restored: bool,
        replaced: bool,
    },
    /// Run records with a pid and no start identity, which R100 cannot judge.
    UncheckedRuns(u64),
    /// D-1: what the replaced state's spool holds, also when that is nothing.
    HeldFinishes(&'a HeldFinishes),
    /// All of it has been shown.
    Shown,
    /// Asked only without `--yes`: true when the owner typed the confirmation.
    Question,
}

/// A restore that is in place.
#[derive(Debug)]
pub struct Done {
    pub lineage: String,
    pub generation: String,
    /// The directory below `backups/` that holds the replaced state.
    pub pre_restore: String,
    /// `None` after a continuation, which does not count them again.
    pub ended_leases: Option<usize>,
    /// After a continuation this is a recomputation, not what was shown.
    pub held_finishes: Option<HeldFinishes>,
}

/// Why a form did not complete: its text and its exit status.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct Refusal(Cause);

#[derive(Debug, thiserror::Error)]
enum Cause {
    #[error(transparent)]
    Location(DataDirError),
    #[error(transparent)]
    Restore(SqliteError),
    #[error(transparent)]
    Confirm(confirm::Refusal),
    #[error(transparent)]
    Workspaces(workspaces::Refusal),
    #[error("restore refused: {0}")]
    Refused(String),
    #[error("{cause}; already stopped: {groups}")]
    AfterStops { cause: Box<Refusal>, groups: String },
}

impl From<DataDirError> for Refusal {
    fn from(error: DataDirError) -> Self {
        Self(Cause::Location(error))
    }
}

impl From<ConfinedError> for Refusal {
    fn from(error: ConfinedError) -> Self {
        Self(Cause::Location(error.into()))
    }
}

impl From<io::Error> for Refusal {
    fn from(error: io::Error) -> Self {
        Self(Cause::Location(error.into()))
    }
}

impl From<SqliteError> for Refusal {
    fn from(error: SqliteError) -> Self {
        Self(Cause::Restore(error))
    }
}

impl From<rusqlite::Error> for Refusal {
    fn from(error: rusqlite::Error) -> Self {
        Self(Cause::Restore(error.into()))
    }
}

impl From<confirm::Refusal> for Refusal {
    fn from(error: confirm::Refusal) -> Self {
        Self(Cause::Confirm(error))
    }
}

impl From<workspaces::Refusal> for Refusal {
    fn from(error: workspaces::Refusal) -> Self {
        Self(Cause::Workspaces(error))
    }
}

impl From<ContinueError> for Refusal {
    fn from(error: ContinueError) -> Self {
        match error {
            ContinueError::Custody(error) => error.into(),
            ContinueError::Restore(error) => error.into(),
        }
    }
}

impl Refusal {
    /// A held directory keeps the lock's status and R117 its own. Every refusal
    /// without a status of its own is 1.
    pub fn exit_code(&self) -> i32 {
        match &self.0 {
            Cause::Location(error) => error.exit_code(),
            Cause::Confirm(error) => error.exit_code().unwrap_or(1),
            Cause::Workspaces(error) => error.exit_code().unwrap_or(1),
            Cause::Restore(_) | Cause::Refused(_) => 1,
            Cause::AfterStops { cause, .. } => cause.exit_code(),
        }
    }
}

type Result<T> = std::result::Result<T, Refusal>;

fn refused(reason: impl Into<String>) -> Refusal {
    Refusal(Cause::Refused(reason.into()))
}

fn after_stops(cause: Refusal, stopped: &[String]) -> Refusal {
    if stopped.is_empty() {
        cause
    } else {
        Refusal(Cause::AfterStops {
            cause: Box::new(cause),
            groups: stopped.join(", "),
        })
    }
}

/// R31: 1.0's lock, where the project has its file. Where it has none, that
/// absence is looked at again wherever the lock would be. Nothing is ever
/// created.
struct Legacy {
    project: PathBuf,
    found: Found,
}

/// What stood for 1.0's lock when it was taken.
enum Found {
    Held(LegacyGuard),
    /// A state directory without the file.
    NoFile,
    /// No state directory at all.
    NoDirectory,
}

impl Legacy {
    fn take(project: &Path) -> Result<Self> {
        let found = match state_directory(project)? {
            None => Found::NoDirectory,
            Some(state) => match LegacyGuard::acquire_from(&state)? {
                Some(held) => Found::Held(held),
                None => Found::NoFile,
            },
        };
        Ok(Self {
            project: project.to_owned(),
            found,
        })
    }

    /// The name still leads to the file that is held, or to nothing as before. A
    /// state directory that was absent has to be absent still.
    fn verify(&self) -> Result<()> {
        match (&self.found, state_directory(&self.project)?) {
            (Found::Held(held), Some(state)) => Ok(held.verify(&state)?),
            (Found::NoDirectory | Found::NoFile, None) => Ok(()),
            (Found::NoFile, Some(state)) if named(&state, LEGACY_LOCK)?.is_none() => Ok(()),
            _ => Err(refused(format!(
                "{STATE}/{LEGACY_LOCK} or its directory appeared or disappeared during the restore"
            ))),
        }
    }

    /// [`Self::verify`] as a step of a recovery takes it.
    fn verify_step(&self) -> io::Result<()> {
        self.verify()
            .map_err(|error| io::Error::other(error.to_string()))
    }

    /// The last look, when `done` already holds.
    fn verify_after(&self, done: &str) -> Result<()> {
        self.verify().map_err(|error| {
            refused(format!(
                "{done}, but 1.0 was not kept out throughout: {error}"
            ))
        })
    }
}

fn state_directory(project: &Path) -> Result<Option<ConfinedDir>> {
    match ConfinedDir::open(project)?.open_dir(STATE) {
        Ok(state) => Ok(Some(state)),
        Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Both locks of a fresh restore.
pub struct Session {
    data: DataDir,
    #[cfg(all(test, target_os = "linux"))]
    release_probe: tests::ReleaseProbe,
    legacy: Legacy,
    /// R100: `--stop-runs` and the run ids of `--assume-stopped`.
    stop_runs: bool,
    assume_stopped: BTreeSet<String>,
    processes: Box<dyn Processes>,
    #[cfg(test)]
    after_stage: Option<StageProbe>,
    #[cfg(test)]
    staged_mount_probe: Option<Box<swap::MountProbe>>,
}

#[cfg(test)]
type StageProbe = Box<dyn Fn(StageBoundary, &super::Staged) + Send + Sync>;

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum StageBoundary {
    Created,
    Handoff,
}

impl Session {
    /// Lock and refuse a standing marker. Neither folder nor lock is made.
    pub fn open(place: &Place<'_>) -> Result<Self> {
        let legacy = Legacy::take(place.project)?;
        let data =
            StoppedGuard::acquire(&place.resolve()?)?.admit(place.holder, Database::Required)?;
        Ok(Self {
            data,
            #[cfg(all(test, target_os = "linux"))]
            release_probe: tests::ReleaseProbe(None),
            legacy,
            stop_runs: false,
            assume_stopped: BTreeSet::new(),
            processes: Box::new(Kernel),
            #[cfg(test)]
            after_stage: None,
            #[cfg(test)]
            staged_mount_probe: None,
        })
    }

    /// R100's two options. `stop_runs` stops the process groups that the
    /// replaced state records; `assume_stopped` is the owner's statement that
    /// the named runs have stopped.
    #[must_use]
    pub fn with_run_controls(mut self, stop_runs: bool, assume_stopped: Vec<String>) -> Self {
        self.stop_runs = stop_runs;
        self.assume_stopped = assume_stopped.into_iter().collect();
        self
    }

    /// The caller has found no listener. `yes` is `--yes`; without it `show` is
    /// asked [`RestorePreview::Question`]. `room` answers whether that many bytes
    /// fit on the data directory's filesystem above the disk floor (B11).
    pub fn restore(
        &self,
        place: &Place<'_>,
        backup: &Path,
        yes: bool,
        show: &mut dyn FnMut(RestorePreview<'_>) -> io::Result<bool>,
        room: &mut dyn FnMut(&Path, u64) -> io::Result<bool>,
    ) -> Result<Done> {
        let show = RefCell::new(show);
        let mut typed = || (show.borrow_mut())(RestorePreview::Question);
        let consent = if yes {
            Consent::Flag
        } else {
            Consent::Typed(&mut typed)
        };
        self.restore_agreed(
            place,
            backup,
            &mut |preview| (show.borrow_mut())(preview).map(drop),
            consent,
            room,
        )
    }

    fn restore_agreed(
        &self,
        place: &Place<'_>,
        backup: &Path,
        show: &mut dyn FnMut(RestorePreview<'_>) -> io::Result<()>,
        consent: Consent<'_>,
        room: &mut dyn FnMut(&Path, u64) -> io::Result<bool>,
    ) -> Result<Done> {
        self.legacy.verify()?;
        let requested_backup = backup;
        let backup = std::fs::canonicalize(requested_backup)?;
        let checked = self.check(place, &backup, room)?;
        let entries = checked.manifest.entries();
        let mut pre = Preconditions {
            backup: &checked.root,
            kind: Kind::Full,
            schema_version: checked.manifest.schema_version,
            files: &entries,
            task_ids_and_workspaces_checked: true,
            no_recorded_process_alive: true,
            confirmed: false,
            space_checked: true,
            // Neither a database nor a file of this release records a number.
            generations: super::Generations {
                replaced_file: 0,
                replaced_database: 0,
                backup: 0,
            },
            // A restore keeps what the backup records, which `check` holds to
            // this place.
            project_directory: None,
        };

        let show = RefCell::new(show);
        let confirmed = confirm::confirm_bound(
            &self.data,
            &pre,
            &backup,
            &mut |row| (show.borrow_mut())(listed(&row)),
            checked.evidence,
            &mut || {
                let mut show = show.borrow_mut();
                show(RestorePreview::Workspaces(&checked.workspaces))?;
                show(RestorePreview::Preapproval {
                    restored: checked.restored_preapproval,
                    replaced: checked.replaced_preapproval,
                })?;
                if checked.unchecked_runs > 0 {
                    show(RestorePreview::UncheckedRuns(checked.unchecked_runs))?;
                }
                show(RestorePreview::HeldFinishes(&checked.held))?;
                show(RestorePreview::Shown)
            },
            consent,
        )?;
        let confirmation = confirmed.confirmation();
        pre.confirmed = true;

        // Nothing is signalled unless the whole plan still stands.
        self.legacy.verify()?;
        let current_backup = std::fs::canonicalize(requested_backup)?;
        let name = current_backup
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| refused("the backup directory's name is not text"))?;
        if !marker::is_name(name) {
            return Err(refused(
                "the backup directory's name is outside the marker bounds",
            ));
        }
        let before = self.check(place, &current_backup, room)?;
        if current_backup != backup
            || before.stops != checked.stops
            || (!checked.stops.is_empty() && before.evidence != checked.evidence)
        {
            return Err(refused(
                "what was checked changed while the question stood; nothing was stopped",
            ));
        }
        confirm::held_to(
            &self.data,
            &pre,
            &current_backup,
            &confirmed,
            before.evidence,
        )?;
        self.legacy.verify()?;
        self.data.check_lock_names()?;
        for member in &marker::MEMBERS {
            swap::present(self.data.root(), member)?;
        }
        let disclosed = Disclosed {
            project: place.project,
            id: &checked.id,
            directory: &checked.directory,
            runs: checked.backup_runs,
            listed: confirmed.listed(),
            workspaces: &checked.workspaces,
            preapproval: checked.restored_preapproval,
            held: &checked.held,
        };
        // Finish the real cleanup and stage the candidate once. Both can
        // refuse an unchanged tree, so neither may run after a signal.
        let now = now_ms()?;
        sweep::sweep(&self.data)?;
        let staged = stage_disclosed(
            &self.data,
            &pre,
            &|database| {
                check_disclosed(database, &disclosed)
                    .map_err(|error| io::Error::other(error.to_string()).into())
            },
            now,
        )?;
        #[cfg(test)]
        if let Some(probe) = &self.after_stage {
            probe(StageBoundary::Created, &staged);
        }
        let record = swap::Record {
            backup: name,
            manifest_sha256: &checked.manifest_sha256,
            destination_sha256: &destination(&checked.id, &checked.directory),
            confirmation,
        };
        let prepared = swap::prepare(&self.data, &pre, &record, staged)?;
        let root = self.data.root();
        let check_custody = || {
            self.legacy.verify()?;
            self.data.check_lock_names()?;
            if file_record(root)? != before.replaced_files
                || held::inventory(root) != before.held_inventory
                || held::fingerprint(root) != before.held_fingerprint
            {
                return Err(refused(
                    "the replaced database or held finishes changed after consent",
                ));
            }
            Ok(())
        };
        let check_source = || {
            if std::fs::canonicalize(requested_backup)? != current_backup
                || manifest_digest(pre.backup)? != checked.manifest_sha256
            {
                return Err(refused("the confirmed backup changed after consent"));
            }
            confirm::held_to(
                &self.data,
                &pre,
                &current_backup,
                &confirmed,
                before.evidence,
            )?;
            check_disclosed(&current_backup.join("orch.db"), &disclosed)
        };
        #[cfg(test)]
        let mount_probe = self.staged_mount_probe.as_deref().unwrap_or(&|_| Ok(()));
        let discard = |error| {
            // If cleanup itself cannot finish, R138 leaves the scratch for
            // the next markerless sweep. Keep the original refusal.
            let _ = prepared.staged().discard(root);
            error
        };

        let stopped = (|| {
            if !before.stops.is_empty() {
                check_source()?;
            }
            prepared.check_staging(
                root,
                pre.files,
                #[cfg(test)]
                mount_probe,
            )?;
            check_custody()?;
            self.stop(&before.stops)
        })()
        .map_err(discard)?;

        let revalidate = || {
            self.check_stopped(&before.stops)?;
            check_custody()?;
            if !before.stops.is_empty() {
                check_source()?;
            }
            Ok(())
        };
        revalidate()
            .map_err(discard)
            .map_err(|error| after_stops(error, &stopped))?;

        let install = || {
            #[cfg(test)]
            if let Some(probe) = &self.after_stage {
                probe(StageBoundary::Handoff, prepared.staged());
            }
            let staged = swap::install(
                &self.data,
                prepared,
                pre.files,
                check_custody,
                #[cfg(test)]
                mount_probe,
            )?;
            self.legacy.verify_after("the restore is in place")?;
            Ok(Done {
                lineage: staged.lineage,
                generation: staged.generation,
                pre_restore: staged.pre_restore,
                ended_leases: Some(staged.ended.len()),
                held_finishes: Some(before.held),
            })
        };
        install().map_err(|error| after_stops(error, &stopped))
    }

    fn check_stopped(&self, stops: &[(String, ProcessIdentity)]) -> Result<()> {
        let mut alive = Vec::new();
        for (run, identity) in stops {
            let pid = identity.pid;
            let live = match self.processes.observe(pid) {
                Ok(Some(observed)) => Ok(observed == identity.start),
                Ok(None) => self.processes.group_remains(pid, identity.start.as_str()),
                Err(error) => Err(error),
            };
            match live {
                Ok(false) => {}
                Ok(true) => alive.push(format!(
                    "process group {pid} of run {run:?}, recorded in the database to be replaced, is still alive after the stop"
                )),
                Err(error) => alive.push(format!(
                    "process group {pid} of run {run:?}, recorded in the database to be replaced, cannot be checked: {error}"
                )),
            }
        }
        if !alive.is_empty() {
            return Err(refused(alive.join("; ")));
        }
        Ok(())
    }

    /// Prepare every group before the first signal, then stop one at a time.
    fn stop(&self, stops: &[(String, ProcessIdentity)]) -> Result<Vec<String>> {
        let mut unique = HashSet::new();
        let prepared = stops
            .iter()
            .filter(|(_, identity)| unique.insert(identity.clone()))
            .map(|(run, identity)| {
                let group = format!("process group {} of run {run:?}", identity.pid);
                let stop = self.processes.prepare_stop(identity).map_err(|error| {
                    refused(format!("{group} could not be prepared for a stop: {error}"))
                })?;
                Ok((group, stop))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut stopped = Vec::with_capacity(prepared.len());
        for (group, stop) in prepared {
            let outcome = stop().map_err(|error| {
                after_stops(
                    refused(format!("{group} could not be stopped: {error}")),
                    &stopped,
                )
            })?;
            if outcome == IdentifiedStop::Stopped {
                stopped.push(group);
            }
        }
        Ok(stopped)
    }

    /// Every check of R138 step 1 that asks nothing. It writes nothing.
    fn check(
        &self,
        place: &Place<'_>,
        backup: &Path,
        room: &mut dyn FnMut(&Path, u64) -> io::Result<bool>,
    ) -> Result<Checked> {
        let data = &self.data;
        let root = data.root();
        data.check_lock_names()?;
        // SR-2: nothing is mounted over where the replaced state goes.
        sweep::open_backups(root, "backups", &mut |_| Ok(()))?;

        let held_backup = ConfinedDir::open(backup)?;
        let manifest_sha256 = manifest_digest(&held_backup)?;
        let manifest = manifest::read(
            &held_backup,
            Limits {
                bytes: MAX_ARCHIVE_MANIFEST_BYTES as u64,
                files: MAX_ARCHIVE_FILES,
            },
        )?;
        if manifest_digest(&held_backup)? != manifest_sha256 {
            return Err(refused("the backup's manifest changed while it was read"));
        }

        let id = place.project_id()?;
        let directory = path_text(place.project)?;
        let held_inventory = held::inventory(root);
        let mut held = held_inventory.clone();

        let mut scan = Scan::new(self.stop_runs, &self.assume_stopped);
        let mut alive = Vec::new();
        let before = file_record(root)?;
        let (replaced_runs, replaced_preapproval) = {
            let (state, connection) = confirm::open_replaced(data)?;
            // An unreadable database records processes that cannot be checked.
            let (confirm::ReplacedState::Read, Some(connection)) = (state, connection) else {
                return Err(refused(
                    "the database to be replaced cannot be read, so the processes \
                     it records cannot be checked",
                ));
            };
            if connection.is_autocommit() {
                connection.execute_batch("BEGIN")?;
            }
            bound_to(&connection, "database to be replaced", &id, directory)?;
            if open_reservations(&connection)? {
                return Err(refused(
                    "the database to be replaced holds an open peer reservation",
                ));
            }
            let authority = close::stop_authority(&connection, &id)?;
            let runs = read_runs(
                &connection,
                RecordedBy::Replaced,
                Some(Judge {
                    scan: &mut scan,
                    alive: &mut alive,
                    processes: self.processes.as_ref(),
                    authority: Some(&authority),
                }),
            )?;
            scan.check_stops(|run, identity| {
                let reason = if !authority.contains(run) {
                    "has no active local lease in its current lineage for that run; this process cannot be signalled"
                } else {
                    match close::records_process(&connection, &id, run, identity) {
                        Ok(true) => return true,
                        Ok(false) => "has inline run detail that disagrees with the recorded process",
                        Err(_) => "cannot authorize a stop without verified inline run detail",
                    }
                };
                alive.push(format!(
                    "process {} of run {run:?} is alive, but the database to be replaced {reason}",
                    identity.pid
                ));
                false
            });
            (runs, preapproval(&connection, &id)?)
        };
        if file_record(root)? != before {
            return Err(refused("the database changed while it was read"));
        }

        #[cfg(test)]
        VERIFIED.with_borrow_mut(|hook| {
            if let Some(hook) = hook {
                hook();
            }
        });
        let database = confirm::open_alone(&backup.join("orch.db"))?;
        let transaction = database.unchecked_transaction()?;
        bound_to(&transaction, "backup", &id, directory)?;
        let backup_runs = read_runs(
            &transaction,
            RecordedBy::Backup,
            Some(Judge {
                scan: &mut scan,
                alive: &mut alive,
                processes: self.processes.as_ref(),
                authority: None,
            }),
        )?;
        if !alive.is_empty() {
            return Err(refused(alive.join("; ")));
        }
        let workspaces = adopted_workspaces(&transaction, place.project)?;
        close::check_closable(&transaction)?;
        held::judge(&mut held, &transaction);
        let restored_preapproval = preapproval(&transaction, &id)?;
        drop(transaction);

        if let Some(run) = scan.unrecorded_name() {
            return Err(refused(format!(
                "--assume-stopped names run {run:?}, which neither state records"
            )));
        }
        let stops = scan.stops().to_vec();
        scan.finish().map_err(|error| refused(error.to_string()))?;

        let size = manifest
            .files
            .iter()
            .try_fold(0_u64, |total, row| total.checked_add(row.size))
            .ok_or_else(|| refused("the backup's size cannot be added up"))?;
        if !room(data.database_path().as_path(), size)? {
            return Err(refused("the backup does not fit above the disk floor"));
        }

        let mut evidence = Sha256::new();
        note(&mut evidence, (replaced_runs.digest, replaced_runs.count));
        note(&mut evidence, (backup_runs.digest, backup_runs.count));
        note(&mut evidence, &before);
        note(&mut evidence, &manifest_sha256);
        note(&mut evidence, identities(data, place.project)?);
        note(&mut evidence, (&id, directory));
        note(&mut evidence, (restored_preapproval, replaced_preapproval));
        note(&mut evidence, &workspaces);
        note(&mut evidence, &held);
        // D-1: consent holds for the held bytes, not for their names alone.
        let held_fingerprint = held::fingerprint(root);
        note(&mut evidence, held_fingerprint);
        Ok(Checked {
            stops,
            held,
            directory: directory.to_owned(),
            id,
            root: held_backup,
            manifest,
            manifest_sha256,
            backup_runs: backup_runs.digest,
            unchecked_runs: replaced_runs.unchecked + backup_runs.unchecked,
            workspaces,
            restored_preapproval,
            replaced_preapproval,
            evidence: evidence.finalize().into(),
            replaced_files: before,
            held_inventory,
            held_fingerprint,
        })
    }
}

/// What one pass of the checks found.
struct Checked {
    /// The project's id and its directory, which the restore is bound to.
    id: String,
    directory: String,
    root: ConfinedDir,
    manifest: FullManifest,
    manifest_sha256: String,
    backup_runs: [u8; 32],
    unchecked_runs: u64,
    workspaces: Vec<String>,
    restored_preapproval: bool,
    replaced_preapproval: bool,
    held: HeldFinishes,
    /// What `--stop-runs` has yet to stop.
    stops: Vec<(String, ProcessIdentity)>,
    /// Everything that was judged, apart from R78's rows, which the plan binds.
    evidence: [u8; 32],
    replaced_files: Vec<Option<[i128; 7]>>,
    // The fingerprint covers finish files; the inventory also verifies each
    // error object they reference.
    held_inventory: HeldFinishes,
    held_fingerprint: Option<[u8; 32]>,
}

fn listed(row: &confirm::Preview) -> RestorePreview<'_> {
    use confirm::{Preview, ReplacedState};
    match row {
        Preview::State(ReplacedState::Read) => RestorePreview::ReplacedRead,
        Preview::State(ReplacedState::Absent) => RestorePreview::ReplacedAbsent,
        Preview::State(ReplacedState::Unreadable) => RestorePreview::ReplacedUnreadable,
        Preview::Warning(message) => RestorePreview::Warning(message),
        Preview::Identity(row) => RestorePreview::Identity {
            id: &row.id,
            kind: &row.kind,
            name: &row.name,
            marked_off: marked_off(row.mark),
        },
        Preview::Token(row) => RestorePreview::Token {
            id: &row.id,
            identity_id: &row.identity_id,
            label: row.label.as_deref(),
            allows_destructive: row.allows_destructive,
            expires_at: row.expires_at,
            marked_off: marked_off(row.mark),
        },
    }
}

fn marked_off(mark: confirm::HistoryMark) -> Option<bool> {
    match mark {
        confirm::HistoryMark::Unmarked => Some(false),
        confirm::HistoryMark::DisabledOrRevoked => Some(true),
        confirm::HistoryMark::Unknown => None,
    }
}

/// Both locks of `--continue` or `--abandon`.
pub struct Recovery {
    legacy: Legacy,
    guard: StoppedGuard,
    /// The data directory that `guard` holds.
    directory: PathBuf,
    /// [`destination`] of the place that recovers.
    destination: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RecoveryPoint {
    Admitted,
    PublishBack,
    RemoveMarker,
    SyncRemoval,
    VerifyLegacy,
}

impl Recovery {
    /// 1.0's lock and then `orch.lock`, both before the caller asks any
    /// endpoint. Nothing of the restore is read.
    pub fn open(place: &Place<'_>) -> Result<Self> {
        let legacy = Legacy::take(place.project)?;
        let id = place.project_id()?;
        let destination = destination(&id, path_text(place.project)?);
        let directory = paths::resolve(place.data_dir, place.data_home, &id)?;
        let guard = StoppedGuard::acquire(&directory)?;
        Ok(Self {
            legacy,
            guard,
            directory,
            destination,
        })
    }

    /// No 1.0 lock file was there to take: the caller has to find no listener.
    pub fn lockless(&self) -> bool {
        !matches!(self.legacy.found, Found::Held(_))
    }

    /// R138 `--continue`. `None` means that no restore is unfinished.
    pub fn resume(self, place: &Place<'_>) -> Result<Option<Done>> {
        self.resume_with(place, &mut |_, _| Ok(()))
    }

    fn resume_with(
        self,
        place: &Place<'_>,
        observe: &mut dyn FnMut(RecoveryPoint, &Path) -> io::Result<()>,
    ) -> Result<Option<Done>> {
        let Self {
            legacy,
            guard,
            directory,
            destination,
        } = self;
        legacy.verify()?;
        let observe = RefCell::new(observe);
        let (data, marker) = continue_restore::continue_held(
            guard,
            place.holder,
            &mut |found| {
                destined(&found.marker, &destination)?;
                observe.borrow_mut()(RecoveryPoint::Admitted, &directory)
            },
            &mut |boundary, step| {
                if matches!(boundary, Boundary::FinalSync) {
                    return observe.borrow_mut()(RecoveryPoint::SyncRemoval, &directory);
                }
                if matches!(
                    step,
                    continue_restore::Step::End(finish::Step::RemoveMarker)
                ) {
                    observe.borrow_mut()(RecoveryPoint::RemoveMarker, &directory)?;
                }
                legacy.verify_step()
            },
        )?;
        observe.into_inner()(RecoveryPoint::VerifyLegacy, &directory)?;
        legacy.verify_after("the restore is as it was left")?;
        Ok(marker.map(|marker| {
            let pre_restore = marker.pre_restore_directory();
            let held = recomputed(
                data.root(),
                &directory,
                &pre_restore,
                &marker.backup,
                &marker.manifest_sha256,
            );
            Done {
                lineage: marker.lineage,
                generation: marker.generation,
                pre_restore,
                ended_leases: None,
                held_finishes: Some(held),
            }
        }))
    }

    /// R138 `--abandon`. `false` means that no restore is unfinished.
    pub fn abandon(self, place: &Place<'_>) -> Result<bool> {
        self.abandon_with(place, &mut |_, _| Ok(()))
    }

    fn abandon_with(
        self,
        place: &Place<'_>,
        observe: &mut dyn FnMut(RecoveryPoint, &Path) -> io::Result<()>,
    ) -> Result<bool> {
        let Self {
            legacy,
            guard,
            directory,
            destination,
        } = self;
        legacy.verify()?;
        let observe = RefCell::new(observe);
        // The data directory stays locked until 1.0's lock was looked at again.
        let (done, _data) = abandon_restore::abandon_held(
            guard,
            place.holder,
            &mut |found| {
                destined(&found.marker, &destination)?;
                observe.borrow_mut()(RecoveryPoint::Admitted, &directory)
            },
            &mut |boundary, step| {
                if matches!(boundary, Boundary::FinalSync) {
                    return observe.borrow_mut()(RecoveryPoint::SyncRemoval, &directory);
                }
                match step {
                    abandon_restore::Step::Swap(swap::Step::PublishMarker) => {
                        observe.borrow_mut()(RecoveryPoint::PublishBack, &directory)?;
                    }
                    abandon_restore::Step::RemoveMarker => {
                        observe.borrow_mut()(RecoveryPoint::RemoveMarker, &directory)?;
                    }
                    _ => {}
                }
                legacy.verify_step()
            },
        )?;
        observe.into_inner()(RecoveryPoint::VerifyLegacy, &directory)?;
        legacy.verify_after("the abandonment has run")?;
        Ok(done)
    }
}

fn path_text(project: &Path) -> Result<&str> {
    project
        .to_str()
        .ok_or_else(|| refused("the project directory's path is not text"))
}

/// What a marker names its restore's destination by: this project at this
/// directory.
fn destination(id: &str, directory: &str) -> String {
    let mut digest = Sha256::new();
    for part in [id, directory] {
        digest.update((part.len() as u64).to_le_bytes());
        digest.update(part.as_bytes());
    }
    crate::blob::BlobHash::from_digest(digest.finalize().into()).to_string()
}

/// The marker names this place as its restore's destination. A project's record
/// binds only its id to the data directory, so another directory with the same
/// pointer file would pass it.
fn destined(marker: &Marker, destination: &str) -> io::Result<()> {
    if marker.destination_sha256 != destination {
        return Err(io::Error::other(
            "the unfinished restore is not of this project at this directory",
        ));
    }
    Ok(())
}

/// What of the backup was put before the owner and judged, to be held against
/// the staged copy: the bytes that the swap installs.
struct Disclosed<'a> {
    project: &'a Path,
    id: &'a str,
    directory: &'a str,
    runs: [u8; 32],
    listed: [u8; 32],
    workspaces: &'a [String],
    preapproval: bool,
    held: &'a HeldFinishes,
}

/// Hold the database about to be used to what was shown. Staging checks its
/// own verified copy again before stamping it.
fn check_disclosed(database: &Path, disclosed: &Disclosed<'_>) -> Result<()> {
    let connection = confirm::open_alone(database)?;
    let transaction = connection.unchecked_transaction()?;
    if read_runs(&transaction, RecordedBy::Backup, None)?.digest != disclosed.runs {
        return Err(refused(
            "the staged copy's run records are not the ones that were checked",
        ));
    }
    bound_to(
        &transaction,
        "staged copy",
        disclosed.id,
        disclosed.directory,
    )?;
    if confirm::listed_digest(&transaction)? != disclosed.listed
        || preapproval(&transaction, disclosed.id)? != disclosed.preapproval
        || adopted_workspaces(&transaction, disclosed.project)? != disclosed.workspaces
    {
        return Err(refused("the staged copy does not hold what was disclosed"));
    }
    // The same finishes, each with the effect that these bytes give it.
    let mut held = disclosed.held.clone();
    held::judge(&mut held, &transaction);
    if held != *disclosed.held {
        return Err(refused("the staged copy does not hold what was disclosed"));
    }
    Ok(())
}

fn now_ms() -> Result<i64> {
    Ok(jiff::Timestamp::now().as_millisecond())
}

fn observe(pid: u32) -> orch_core::Result<Option<ProcessStart>> {
    #[cfg(target_os = "linux")]
    return crate::process::held::kernel_start(pid);
    #[cfg(not(target_os = "linux"))]
    Err(orch_core::Error::other(format!(
        "process {pid} cannot be looked at on this system"
    )))
}

/// This host's process table.
struct Kernel;

impl Processes for Kernel {
    fn observe(&self, pid: u32) -> orch_core::Result<Option<ProcessStart>> {
        observe(pid)
    }

    fn group_remains(&self, pid: u32, start: &str) -> orch_core::Result<bool> {
        #[cfg(target_os = "linux")]
        return crate::process::held::RecordedGroup::remains_without_leader(pid, start);
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (pid, start);
            Err(orch_core::Error::other(
                "process groups cannot be checked on this system",
            ))
        }
    }

    fn prepare_stop(&self, identity: &ProcessIdentity) -> orch_core::Result<PreparedStop<'_>> {
        #[cfg(target_os = "linux")]
        {
            let group = crate::process::held::RecordedGroup::prepare(identity)?;
            Ok(Box::new(move || group.stop()))
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = identity;
            Err(orch_core::Error::other(
                "no process can be stopped on this system",
            ))
        }
    }
}

fn manifest_digest(backup: &ConfinedDir) -> Result<String> {
    let mut file = backup.open_file("manifest.json", FileAccess::Untrusted)?;
    let mut digest = Sha256::new();
    io::copy(
        &mut file.by_ref().take(MAX_ARCHIVE_MANIFEST_BYTES as u64 + 1),
        &mut digest,
    )?;
    Ok(crate::blob::BlobHash::from_digest(digest.finalize().into()).to_string())
}

fn note(evidence: &mut Sha256, fact: impl Debug) {
    let fact = format!("{fact:?}");
    evidence.update((fact.len() as u64).to_le_bytes());
    evidence.update(fact);
}

/// Each database name that stands, with its identity, size and times.
fn file_record(root: &ConfinedDir) -> Result<Vec<Option<[i128; 7]>>> {
    ["orch.db", "orch.db-wal", "orch.db-shm", "orch.db-journal"]
        .into_iter()
        .map(|name| named(root, name))
        .collect()
}

fn named(dir: &ConfinedDir, name: &str) -> Result<Option<[i128; 7]>> {
    match fstatat(dir, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(found) => Ok(Some([
            found.st_dev.into(),
            found.st_ino.into(),
            found.st_size.into(),
            found.st_mtime.into(),
            found.st_mtime_nsec.into(),
            found.st_ctime.into(),
            found.st_ctime_nsec.into(),
        ])),
        Err(Errno::ENOENT) => Ok(None),
        Err(error) => Err(io::Error::from(error).into()),
    }
}

/// The data directory, `orch.lock` and 1.0's lock, by device and inode.
fn identities(data: &DataDir, project: &Path) -> Result<Vec<Option<[i128; 2]>>> {
    let state = state_directory(project)?;
    let pair = |dir: &ConfinedDir, name: &str| -> Result<Option<[i128; 2]>> {
        Ok(named(dir, name)?.map(|found| [found[0], found[1]]))
    };
    Ok(vec![
        pair(data.root(), ".")?,
        pair(data.root(), "orch.lock")?,
        match &state {
            Some(state) => pair(state, LEGACY_LOCK)?,
            None => None,
        },
    ])
}

/// R117: the backup's database keeps task ids apart by case, and these are the
/// names below `.orchestry/workspaces/` that its tasks would own. A name that
/// differs from a task's id only in case refuses.
fn adopted_workspaces(connection: &Connection, project: &Path) -> Result<Vec<String>> {
    let indexed: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master
            WHERE type='index' AND name='tasks_id_ascii_case')",
        [],
        |r| r.get(0),
    )?;
    if !indexed {
        return Err(refused(
            "the backup lacks the index that keeps task ids apart by case",
        ));
    }
    no_twin_task_ids(connection)?;
    let Some(state) = state_directory(project)? else {
        return Ok(Vec::new());
    };
    let ids = connection
        .prepare("SELECT id FROM tasks ORDER BY project_id, id")?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(workspaces::owned_workspaces(
        &state,
        workspaces::Source::Backup,
        &ids,
    )?)
}

/// D-1 after a continuation: the listing again, from the replaced spool below
/// `backups/<pre_restore>`, with each effect judged by the backup the restore
/// was made from where that still reads as the marker recorded it. The marker
/// names it and holds no path, so it is looked for in `backups/` alone. The
/// restore is in place by now: what cannot be read stays unjudged or unlisted.
fn recomputed(
    root: &ConfinedDir,
    data_dir: &Path,
    pre_restore: &str,
    backup: &str,
    manifest_sha256: &str,
) -> HeldFinishes {
    let replaced = root
        .open_dir_no_mount("backups")
        .and_then(|backups| backups.open_dir_no_mount(pre_restore));
    let mut held = match replaced {
        Ok(replaced) => held::inventory(&replaced),
        Err(error) => {
            return HeldFinishes::NotListed {
                reason: format!("backups/{pre_restore}: {error}"),
            };
        }
    };
    // Only a valid finish has an effect to judge.
    if matches!(&held, HeldFinishes::Listed { finishes, .. } if !finishes.is_empty()) {
        // Left unjudged, which the report says of each finish.
        let _ = judge_again(&mut held, root, data_dir, backup, manifest_sha256);
    }
    held
}

/// The database is read once to verify it and again, by name, to judge. The
/// effects are taken only where that name and the folders above it stand as
/// they did before the first read.
fn judge_again(
    held: &mut HeldFinishes,
    data: &ConfinedDir,
    data_dir: &Path,
    backup: &str,
    manifest_sha256: &str,
) -> Result<()> {
    #[cfg(test)]
    REJUDGED.set(REJUDGED.get() + 1);
    let before = backup_record(data, backup)?;
    let backup_dir = data_dir.join("backups").join(backup);
    let root = ConfinedDir::open(&backup_dir)?;
    if manifest_digest(&root)? != manifest_sha256 {
        return Err(refused("the backup is not the one that was restored"));
    }
    let manifest = manifest::read(
        &root,
        Limits {
            bytes: MAX_ARCHIVE_MANIFEST_BYTES as u64,
            files: MAX_ARCHIVE_FILES,
        },
    )?;
    let database = hash_database_file(root.open_file("orch.db", FileAccess::Untrusted)?)?;
    if !manifest
        .entries()
        .iter()
        .any(|entry| entry.name == "orch.db" && entry.sha256 == database)
    {
        return Err(refused("the backup's database changed"));
    }
    #[cfg(test)]
    VERIFIED.with_borrow_mut(|hook| {
        if let Some(hook) = hook {
            hook();
        }
    });
    let database = confirm::open_alone(&backup_dir.join("orch.db"))?;
    let transaction = database.unchecked_transaction()?;
    let mut judged = held.clone();
    held::judge(&mut judged, &transaction);
    if backup_record(data, backup)? != before {
        return Err(refused("the backup changed while it was read"));
    }
    *held = judged;
    Ok(())
}

/// A write, a rename or a replacement changes what one of these names records.
fn backup_record(data: &ConfinedDir, backup: &str) -> Result<[Option<[i128; 7]>; 3]> {
    let folder = format!("backups/{backup}");
    Ok([
        named(data, "backups")?,
        named(data, &folder)?,
        named(data, &format!("{folder}/orch.db"))?,
    ])
}

/// The database holds exactly this project, at this directory.
fn bound_to(connection: &Connection, which: &str, id: &str, directory: &str) -> Result<()> {
    let projects = connection
        .prepare("SELECT project_id,id FROM projects LIMIT 2")?
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if projects != [(id.to_owned(), id.to_owned())] {
        return Err(refused(format!("the {which} is not of this project")));
    }
    let recorded: Option<String> = connection
        .query_row(
            "SELECT value FROM daemon_config WHERE key=?1",
            [PROJECT_DIRECTORY],
            |r| r.get(0),
        )
        .optional()?;
    if recorded.as_deref() != Some(directory) {
        return Err(refused(format!(
            "the {which} records another project directory"
        )));
    }
    Ok(())
}

/// No row means off, as the engine reads it.
fn preapproval(connection: &Connection, id: &str) -> Result<bool> {
    let stored: Option<String> = connection
        .query_row(
            "SELECT value FROM project_config WHERE project_id=?1 AND key='preapproval'",
            [id],
            |r| r.get(0),
        )
        .optional()?;
    match stored.as_deref() {
        Some("true") => Ok(true),
        Some("false") | None => Ok(false),
        Some(_) => Err(refused("a stored preapproval policy cannot be read")),
    }
}

fn open_reservations(connection: &Connection) -> Result<bool> {
    let table: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master
            WHERE type='table' AND name='peer_reservations')",
        [],
        |r| r.get(0),
    )?;
    Ok(table
        && connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM peer_reservations WHERE state<>'closed')",
            [],
            |r| r.get(0),
        )?)
}

/// R117: no two task ids of one project differ only in case.
fn no_twin_task_ids(connection: &Connection) -> Result<()> {
    let twins: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM tasks
            GROUP BY project_id, id COLLATE NOCASE HAVING count(*)>1)",
        [],
        |r| r.get(0),
    )?;
    if twins {
        return Err(refused(
            "the backup holds task ids that differ only in case",
        ));
    }
    Ok(())
}

/// One state's run records as they were read.
struct Runs {
    digest: [u8; 32],
    count: u64,
    /// A pid with no start identity: not counted alive and never observed.
    unchecked: u64,
}

struct Judge<'a> {
    scan: &'a mut Scan,
    alive: &'a mut Vec<String>,
    processes: &'a dyn Processes,
    /// Only the replaced state can supply current local lease authority.
    authority: Option<&'a BTreeSet<String>>,
}

/// Every run record, in key order, inside the caller's read transaction. A
/// record that cannot be read in full refuses; none is taken as ended.
fn read_runs(
    connection: &Connection,
    source: RecordedBy,
    mut judge: Option<Judge<'_>>,
) -> Result<Runs> {
    let version: i64 = connection.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    if !(OLDEST_RUNS..=SCHEMA_VERSION as i64).contains(&version) {
        return Err(refused(format!(
            "the run records of schema version {version} cannot be read"
        )));
    }
    let expected: i64 = connection.query_row("SELECT count(*) FROM runs", [], |r| r.get(0))?;
    let mut statement = connection.prepare(
        "SELECT project_id, id_form,
            CASE WHEN length(CAST(id AS BLOB))<=?1 THEN id END,
            CASE WHEN length(CAST(local AS BLOB))<=?1 THEN local END
         FROM runs ORDER BY project_id, id_form, id",
    )?;
    let mut rows = statement.query([RECORD_BYTES])?;
    let mut digest = Sha256::new();
    let (mut count, mut unchecked) = (0_u64, 0);
    while let Some(row) = rows.next()? {
        let project: String = row.get(0)?;
        let (0, Some(run)) = (row.get::<_, i64>(1)?, row.get::<_, Option<String>>(2)?) else {
            return Err(refused("a run id is too long to be named"));
        };
        let damaged = || refused(format!("the record of run {run:?} cannot be read"));
        // `NULL` is what an oversize value reads as too: the product always
        // stores an object.
        let local: String = row.get::<_, Option<String>>(3)?.ok_or_else(damaged)?;
        let Ok(UniqueValue(Value::Object(local))) = serde_json::from_str(&local) else {
            return Err(damaged());
        };
        let pid = match local.get("pid") {
            None => None,
            Some(value) => Some(
                value
                    .as_u64()
                    .and_then(|pid| u32::try_from(pid).ok())
                    .ok_or_else(damaged)?,
            ),
        };
        let start = match local.get("process_start") {
            None => None,
            Some(value) => Some(value.as_str().ok_or_else(damaged)?),
        };
        unchecked += u64::from(pid.is_some() && start.is_none());
        count += 1;
        note(&mut digest, (&project, &run, pid, start));
        if let Some(Judge {
            scan,
            alive,
            processes,
            authority,
        }) = &mut judge
        {
            let record = RecordedRun {
                source,
                run: &run,
                pid,
                start,
            };
            let mut leader_absent = false;
            let found = match scan.record(&record, &mut |pid| {
                processes
                    .observe(pid)
                    .inspect(|seen| leader_absent = seen.is_none())
            }) {
                Ok(found) => found,
                Err(error) => {
                    let origin = recording_source(source);
                    let pid =
                        pid.map_or_else(|| "no recorded PID".into(), |pid| format!("PID {pid}"));
                    alive.push(format!(
                        "the process of run {run:?} cannot be checked ({pid}, recorded in the {origin}): {error}"
                    ));
                    continue;
                }
            };
            if let Some(found) = found {
                let mut message = alive_text(found);
                if found.source == RecordedBy::Replaced {
                    message.push_str("; use --stop-runs to request an identified stop");
                }
                alive.push(message);
            }
            // A later attempt still refuses a surviving group while the
            // replaced database holds the lease. A reused live PID is not
            // an absent leader.
            if leader_absent
                && authority.is_some_and(|authority| authority.contains(&run))
                && let (Some(pid), Some(start)) = (pid, start)
            {
                match processes.group_remains(pid, start) {
                    Ok(false) => {}
                    Ok(true) => alive.push(format!(
                        "process group {pid} of run {run:?} still has members without its verified leader, recorded in the database to be replaced"
                    )),
                    Err(error) => alive.push(format!(
                        "process group {pid} of run {run:?}, recorded in the database to be replaced, cannot be checked: {error}"
                    )),
                }
            }
        }
    }
    if i64::try_from(count).ok() != Some(expected) {
        return Err(refused("not every run record was read"));
    }
    if let Some(judge) = judge {
        judge.scan.read_whole(source);
    }
    Ok(Runs {
        digest: digest.finalize().into(),
        count,
        unchecked,
    })
}

fn alive_text(found: Alive<'_>) -> String {
    let origin = recording_source(found.source);
    format!(
        "process {} of run {:?}, recorded in the {origin}, is alive",
        found.pid, found.run
    )
}

fn recording_source(source: RecordedBy) -> &'static str {
    match source {
        RecordedBy::Replaced => "database to be replaced",
        RecordedBy::Backup => "backup",
    }
}

/// Invented data only. No agent or process is started and nothing is dispatched.
#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::{
        data_dir::LockKind,
        process::held::kernel_start,
        sqlite::{
            ConnectionRole, DeletionExclusion, SqliteStorage, StorageOptions, Synchronous, backup,
            migrations::migrate, open_connection,
        },
    };
    use orch_core::{
        store::{
            Caller, Entity, EntityKind, Lane, Principal, Storage, UnitOfWork,
            leases::ClaimedRunOutcome, retries::Retry,
        },
        test_support::{make_agent, make_run, make_task},
    };
    use orch_domain::{AgentStatus, RunStatus, TaskStatus};
    use std::{
        fs,
        os::unix::fs::{DirBuilderExt, PermissionsExt},
        sync::Arc,
    };

    const NOW: i64 = 1_767_225_600_000;

    pub(super) struct ReleaseProbe(pub(super) Option<Box<dyn FnOnce() + Send + Sync>>);

    impl Drop for ReleaseProbe {
        fn drop(&mut self) {
            if let Some(check) = self.0.take() {
                check();
            }
        }
    }

    #[tokio::test]
    async fn session_releases_the_native_lock_before_the_legacy_lock() {
        let fixture = Fixture::new().await;
        let holder = holder();
        let mut session = Session::open(&fixture.place(&holder)).expect("lock both directories");
        assert!(matches!(
            StoppedGuard::acquire(&fixture.data_dir),
            Err(DataDirError::Held(_))
        ));
        assert!(matches!(
            Legacy::take(&fixture.project),
            Err(Refusal(Cause::Location(DataDirError::LegacyHeld)))
        ));

        let data_dir = fixture.data_dir.clone();
        let project = fixture.project.clone();
        session.release_probe.0 = Some(Box::new(move || {
            let _native =
                StoppedGuard::acquire(&data_dir).expect("the native lock was released first");
            assert!(matches!(
                Legacy::take(&project),
                Err(Refusal(Cause::Location(DataDirError::LegacyHeld)))
            ));
        }));

        drop(session);
        Legacy::take(&fixture.project).expect("the legacy lock was released last");
    }

    fn holder() -> Holder {
        Holder {
            kind: LockKind::Restore,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        }
    }

    fn write_file(path: &Path, bytes: &[u8]) {
        fs::write(path, bytes).expect("a synthetic file");
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("its mode");
    }

    async fn write(
        storage: &SqliteStorage,
        work: impl FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<()> + Send + 'static,
    ) {
        let caller = Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "local_owner".into(),
            },
        };
        storage
            .write(caller, Lane::Maintenance, Box::new(work))
            .await
            .expect("a synthetic write");
    }

    fn shown_as(preview: RestorePreview<'_>) -> &'static str {
        match preview {
            RestorePreview::Workspaces(_) => "workspaces",
            RestorePreview::Preapproval { .. } => "preapproval",
            RestorePreview::UncheckedRuns(_) => "unchecked",
            RestorePreview::HeldFinishes(_) => "held",
            RestorePreview::Shown => "shown",
            RestorePreview::Question => "question",
            _ => "account",
        }
    }

    fn nothing_held() -> HeldFinishes {
        HeldFinishes::Listed {
            finishes: Vec::new(),
            failed_check: 0,
            unreadable: 0,
        }
    }

    /// A private `spool/finish` below `data_dir`.
    fn spool_directory(data_dir: &Path) -> PathBuf {
        let held = data_dir.join("spool/finish");
        fs::create_dir_all(&held).expect("the spool");
        for dir in [&data_dir.join("spool"), &held] {
            fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).expect("its mode");
        }
        held
    }

    /// Publish a held finish of `run` as the daemon would.
    fn hold(fixture: &Fixture, run: &str) {
        spool_directory(&fixture.data_dir);
        let root = ConfinedDir::open(&fixture.data_dir).expect("the data directory");
        crate::data_dir::spool::FinishSpool::open(&root)
            .expect("the spool")
            .write(&crate::data_dir::spool::FinishRecord {
                project: "p".into(),
                run: run.into(),
                lineage: "synthetic".into(),
                epoch: 1,
                status: RunStatus::Failed,
                finished_at: "2026-11-28T00:00:00Z".into(),
                result: None,
                usage: None,
                last_event_number: None,
            })
            .expect("a held finish");
    }

    /// Every file and directory below `root` with its bytes.
    fn tree(root: &Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
        let mut found = std::collections::BTreeMap::new();
        let mut pending = vec![root.to_owned()];
        while let Some(path) = pending.pop() {
            let meta = fs::symlink_metadata(&path).expect("an entry");
            let bytes = if meta.is_dir() {
                for entry in fs::read_dir(&path).expect("a directory") {
                    pending.push(entry.expect("an entry").path());
                }
                Vec::new()
            } else {
                fs::read(&path).unwrap_or_default()
            };
            found.insert(path, bytes);
        }
        // `orch.lock` holds the holder's text, which each run writes.
        found.remove(&root.join("orch.lock"));
        found
    }

    /// The disclosed inventory, the outcome and whether the question was asked.
    fn disclose(fixture: &Fixture, yes: bool) -> (Vec<HeldFinishes>, Result<Done>, bool) {
        let holder = holder();
        let place = fixture.place(&holder);
        let (mut disclosed, mut asked) = (Vec::new(), false);
        let result = Session::open(&place).and_then(|session| {
            session.restore(
                &place,
                &fixture.backup,
                yes,
                &mut |preview| {
                    match preview {
                        RestorePreview::HeldFinishes(held) => disclosed.push(held.clone()),
                        RestorePreview::Question => asked = true,
                        _ => {}
                    }
                    Ok(true)
                },
                &mut |_, _| Ok(true),
            )
        });
        (disclosed, result, asked)
    }

    #[tokio::test]
    async fn no_held_finish_is_disclosed_before_the_question_and_in_the_report() {
        for yes in [false, true] {
            let fixture = Fixture::new().await;
            let (disclosed, result, asked) = disclose(&fixture, yes);
            assert_eq!(disclosed, [nothing_held()]);
            assert_eq!(
                result.expect("a restore").held_finishes,
                Some(nothing_held())
            );
            assert_eq!(asked, !yes);
        }
    }

    #[tokio::test]
    async fn a_finish_that_appears_while_the_question_stands_refuses() {
        let fixture = Fixture::new().await;
        let before = fs::read(fixture.live()).expect("the live database");
        let mut appears = || -> io::Result<bool> {
            hold(&fixture, "run_test1");
            Ok(true)
        };
        let (result, _) = fixture.restore(Consent::Typed(&mut appears));
        fixture.assert_refused(&before, result, "changed after it was confirmed");
        assert!(fixture.data_dir.join("spool/finish").exists());
    }

    /// The effect disclosed for the held finish of `run_test1` over a backup and
    /// live state that `arrange` made, and what the restore itself then does.
    async fn predicted_and_done(
        arrange: Option<Work>,
        unleased: bool,
    ) -> (held::HeldEffect, String) {
        let mut fixture = Fixture::with(arrange).await;
        if unleased {
            fixture.change_backup("DELETE FROM leases");
        }
        hold(&fixture, "run_test1");
        let (disclosed, result, _) = disclose(&fixture, true);
        result.expect("a restore");
        let [HeldFinishes::Listed { finishes, .. }] = disclosed.as_slice() else {
            panic!("{disclosed:?}");
        };
        (finishes[0].effect.clone(), fixture.read(STATES))
    }

    /// Change the claimed task before the backup is taken.
    fn retask(change: fn(&mut orch_domain::Task)) -> Work {
        Box::new(move |u| {
            let record = u.get(EntityKind::Task, "tsk_test1")?.expect("the task");
            let Entity::Task(mut task) = record.entity else {
                panic!("not a task");
            };
            change(&mut task);
            u.update(Entity::Task(task), record.revision)?;
            let mut other = make_agent();
            other.id = "agt_other".into();
            other.name = "other".into();
            u.create(Entity::Agent(Box::new(other)))?;
            Ok(())
        })
    }

    #[tokio::test]
    async fn each_disclosed_effect_is_what_the_restore_does() {
        use held::HeldEffect as Effect;
        let task = || "tsk_test1".to_owned();

        let (effect, done) = predicted_and_done(None, false).await;
        assert_eq!(effect, Effect::TaskCancelled { task: task() });
        assert_eq!(done, "cancelled/cancelled/idle/0/0/off");

        let transfer = retask(|task| {
            task.attempts = 1;
            task.assignee = Some("agt_other".into());
        });
        let (effect, done) = predicted_and_done(Some(transfer), false).await;
        assert_eq!(effect, Effect::TaskReturned { task: task() });
        assert!(done.starts_with("todo/cancelled/"), "{done}");

        let unowned = retask(|task| task.status = TaskStatus::Review);
        let (effect, done) = predicted_and_done(Some(unowned), false).await;
        assert_eq!(effect, Effect::RunCancelled);
        assert!(done.starts_with("review/cancelled/"), "{done}");

        let finished: Work = Box::new(|u| {
            let record = u.get(EntityKind::Run, "run_test1")?.expect("the run");
            let Entity::Run(mut run) = record.entity else {
                panic!("not a run");
            };
            run.status = RunStatus::Succeeded;
            u.update(Entity::Run(run), record.revision)?;
            Ok(())
        });
        let (effect, done) = predicted_and_done(Some(finished), false).await;
        assert_eq!(effect, Effect::Finished { lease_ends: true });
        assert!(done.starts_with("in_progress/succeeded/"), "{done}");

        let (effect, done) = predicted_and_done(None, true).await;
        assert_eq!(effect, Effect::Unleased);
        assert!(done.starts_with("in_progress/running/"), "{done}");
    }

    mod custody;
    mod killed;
    mod run_controls;

    fn abandon(place: &Place<'_>) -> Result<bool> {
        Recovery::open(place)?.abandon(place)
    }

    fn resume(place: &Place<'_>) -> Result<Option<Done>> {
        Recovery::open(place)?.resume(place)
    }

    type Work = Box<dyn FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<()> + Send>;

    /// One project with a leased running run, a full backup of it, and the same
    /// state live.
    struct Fixture {
        temp: tempfile::TempDir,
        project: PathBuf,
        data_dir: PathBuf,
        backup: PathBuf,
        files: Vec<(String, u64, String)>,
    }

    impl Fixture {
        async fn new() -> Self {
            Self::with(None).await
        }

        async fn with(more: Option<Work>) -> Self {
            let temp = tempfile::tempdir().expect("a temporary directory");
            let base = temp.path().canonicalize().expect("its canonical path");
            let project = base.join("project");
            fs::create_dir(&project).expect("the project directory");
            write_file(&project.join(POINTER), b"p\n");
            let state = ConfinedDir::create(&project.join(STATE)).expect("the state directory");
            state.create_file(LEGACY_LOCK).expect("1.0's lock file");

            let data_dir = base.join("data");
            let data = Arc::new(DataDir::acquire(&data_dir, &holder()).expect("a new directory"));
            let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                .expect("a writer");
            migrate(&data, &mut conn).expect("the schema");
            conn.execute(
                "INSERT INTO projects VALUES ('p','p','synthetic','active',0,1)",
                [],
            )
            .expect("the project row");
            conn.execute(
                "INSERT INTO daemon_config(key,value,revision) VALUES(?1,?2,1)",
                (PROJECT_DIRECTORY, project.to_str().expect("a text path")),
            )
            .expect("the recorded directory");
            drop(conn);
            let storage =
                SqliteStorage::open(data.clone(), StorageOptions::default()).expect("the storage");
            write(&storage, |u| {
                let mut agent = make_agent();
                agent.status = AgentStatus::Running;
                agent.current_task = Some("tsk_test1".into());
                u.create(Entity::Agent(Box::new(agent)))?;
                let mut task = make_task();
                task.status = TaskStatus::InProgress;
                task.assignee = Some("agt_test1".into());
                u.create(Entity::Task(Box::new(task)))?;
                let ClaimedRunOutcome::Granted { record, .. } =
                    u.allocate_claimed_run(make_run(), 0)?
                else {
                    panic!("the run was not claimed");
                };
                let Entity::Run(mut run) = record.entity else {
                    panic!("not a run");
                };
                run.status = RunStatus::Running;
                u.update(Entity::Run(run), record.revision)?;
                u.put_retry(&Retry {
                    task: "tsk_test1".into(),
                    attempt: 1,
                    due_at: 0,
                    error: "synthetic".into(),
                })
            })
            .await;
            if let Some(work) = more {
                write(&storage, work).await;
            }
            storage.close().await.expect("a closed storage");
            let copy = backup::copy(
                &data,
                &DeletionExclusion::default(),
                "p",
                "synthetic-generation1",
            )
            .expect("a full backup");
            let fixture = Self {
                backup: data_dir.join("backups").join(&copy.directory),
                files: copy
                    .files
                    .into_iter()
                    .map(|file| (file.name, file.size, file.sha256))
                    .collect(),
                temp,
                project,
                data_dir,
            };
            fixture.write_manifest();
            fixture
        }

        fn write_manifest(&self) {
            let files: Vec<_> = self
                .files
                .iter()
                .map(|(name, size, sha256)| {
                    serde_json::json!({"name":name,"size":size,"sha256":sha256})
                })
                .collect();
            let manifest = serde_json::json!({
                "kind":"full","schema_version":SCHEMA_VERSION,"files":files
            });
            write_file(
                &self.backup.join("manifest.json"),
                &serde_json::to_vec(&manifest).expect("a manifest"),
            );
        }

        fn live(&self) -> PathBuf {
            self.data_dir.join("orch.db")
        }

        fn change_live(&self, sql: &str) {
            change(&self.live(), sql);
        }

        /// Change the backup's database and state the changed file in the manifest.
        fn change_backup(&mut self, sql: &str) {
            let path = self.backup.join("orch.db");
            change(&path, sql);
            let bytes = fs::read(&path).expect("the backup's database");
            let entry = self
                .files
                .iter_mut()
                .find(|file| file.0 == "orch.db")
                .expect("its row");
            (entry.1, entry.2) = (
                bytes.len() as u64,
                crate::blob::BlobHash::of(&bytes).to_string(),
            );
            self.write_manifest();
        }

        /// Stage the fixture's own state and stop the swap at its first move in.
        fn stop_a_swap(&self, holder: &Holder) {
            let data = DataDir::acquire(&self.data_dir, holder).expect("the lock");
            self.swap_by_steps(&data, &mut |step| {
                if matches!(step, swap::Step::Move(swap::Phase::In, _)) {
                    return Err(io::Error::other("synthetic stop"));
                }
                Ok(())
            })
            .expect_err("the swap was stopped");
            drop(data);
        }

        /// The restore by its steps, until `gate` refuses one of the swap's or
        /// of the end's. True when it refused.
        fn stop_restore(&self, gate: &mut dyn FnMut() -> io::Result<()>) -> bool {
            let holder = holder();
            let data = DataDir::acquire(&self.data_dir, &holder).expect("the lock");
            self.swap_by_steps(&data, &mut |_| gate())
                .and_then(|()| finish::finish_at(&data, &mut |_| gate()))
                .is_err()
        }

        fn swap_by_steps(
            &self,
            data: &DataDir,
            gate: &mut dyn FnMut(swap::Step<'_>) -> io::Result<()>,
        ) -> std::result::Result<(), SqliteError> {
            let backup = ConfinedDir::open(&self.backup).expect("the backup");
            let files: Vec<_> = self
                .files
                .iter()
                .map(
                    |(name, size, sha256)| crate::data_dir::backup::restore::Entry {
                        name,
                        size: *size,
                        sha256,
                    },
                )
                .collect();
            let pre = Preconditions {
                backup: &backup,
                kind: Kind::Full,
                schema_version: SCHEMA_VERSION as u32,
                files: &files,
                task_ids_and_workspaces_checked: true,
                no_recorded_process_alive: true,
                confirmed: true,
                space_checked: true,
                generations: super::super::Generations {
                    replaced_file: 0,
                    replaced_database: 0,
                    backup: 0,
                },
                project_directory: None,
            };
            let staged = super::super::stage(data, &pre, NOW).expect("a staged copy");
            let record = swap::Record {
                backup: self
                    .backup
                    .file_name()
                    .and_then(|name| name.to_str())
                    .expect("a text name"),
                manifest_sha256: &manifest_digest(&backup).expect("its digest"),
                destination_sha256: &destination("p", self.project.to_str().expect("a text path")),
                confirmation: marker::Confirmation::Yes,
            };
            swap::swap_at(data, &pre, &record, &staged, gate)
        }

        fn workspace(&self, name: &str) {
            let dir = self.project.join(STATE).join("workspaces").join(name);
            fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&dir)
                .expect("a workspace");
            write_file(&dir.join("canary"), name.as_bytes());
        }

        fn place<'a>(&'a self, holder: &'a Holder) -> Place<'a> {
            Place {
                project: &self.project,
                data_home: self.temp.path(),
                data_dir: Some(&self.data_dir),
                holder,
            }
        }

        fn restore(&self, consent: Consent<'_>) -> (Result<Done>, Vec<&'static str>) {
            self.restore_with(consent, true)
        }

        fn restore_with(
            &self,
            consent: Consent<'_>,
            fits: bool,
        ) -> (Result<Done>, Vec<&'static str>) {
            let holder = holder();
            let place = self.place(&holder);
            let mut shown = Vec::new();
            let result = Session::open(&place).and_then(|session| {
                session.restore_agreed(
                    &place,
                    &self.backup,
                    &mut |preview| {
                        shown.push(shown_as(preview));
                        Ok(())
                    },
                    consent,
                    &mut |_, _| Ok(fits),
                )
            });
            (result, shown)
        }

        /// The refusal holds `reason`, and the live database, the marker's name
        /// and the data directory's scratch are as they were.
        #[track_caller]
        fn assert_refused(&self, before: &[u8], result: Result<Done>, reason: &str) {
            let message = result.expect_err(reason).to_string();
            assert!(message.contains(reason), "{reason}: {message}");
            assert_eq!(fs::read(self.live()).expect("the live database"), before);
            for entry in fs::read_dir(&self.data_dir).expect("the data directory") {
                let name = entry.expect("an entry").file_name();
                let name = name.to_string_lossy();
                assert!(
                    name != marker::NAME && !name.starts_with("restore-staging-"),
                    "{reason}: {name}"
                );
            }
        }

        fn read(&self, sql: &str) -> String {
            let conn = Connection::open(self.live()).expect("the live database");
            conn.query_row(sql, [], |r| r.get(0)).expect("one text")
        }
    }

    fn change(database: &Path, sql: &str) {
        let conn = Connection::open(database).expect("a synthetic database");
        conn.execute_batch(sql).expect("a synthetic change");
        conn.close().expect("a closed database");
    }

    /// The run records the process `pid` with `start`.
    fn records(pid: u32, start: &str) -> String {
        format!("UPDATE runs SET local=json_set(local,'$.pid',{pid},'$.process_start','{start}')")
    }

    fn own_start() -> String {
        kernel_start(std::process::id())
            .expect("this process can be read")
            .expect("this process is alive")
            .as_str()
            .to_owned()
    }

    const RESERVED: &str = "
        INSERT INTO restart_sessions(identity,lineage,previous)
            SELECT lower(hex(randomblob(16))),value,NULL
            FROM daemon_config WHERE key='lineage';
        INSERT INTO restart_head(singleton,session)
            SELECT 1,max(sequence) FROM restart_sessions;
        INSERT INTO peer_reservations(project_id,task_id,agent_id,run_id,lineage,epoch,
                expires_at,session,controller_id,alias,execution_key,state)
            SELECT project_id,task_id,agent_id,run_id,lineage,epoch,expires_at,
                (SELECT session FROM restart_head),'controller','alias','key','uncertain'
            FROM leases;";

    const STATES: &str = "SELECT
        (SELECT group_concat(status) FROM tasks) || '/' ||
        (SELECT group_concat(status) FROM runs) || '/' ||
        (SELECT group_concat(status) FROM agents) || '/' ||
        (SELECT count(*) FROM leases) || '/' ||
        (SELECT count(*) FROM retry_queue) || '/' ||
        (SELECT value FROM daemon_config WHERE key='dispatch')";

    const LINEAGE: &str = "SELECT value FROM daemon_config WHERE key='lineage'";

    #[tokio::test]
    async fn a_fresh_restore_installs_the_backup_closed_and_with_dispatch_off() {
        let fixture = Fixture::new().await;
        let lineage = fixture.read(LINEAGE);
        let (result, shown) = fixture.restore(Consent::Flag);
        let done = result.expect("a restore");
        assert_eq!(done.ended_leases, Some(1));
        assert_eq!(done.held_finishes, Some(nothing_held()));
        assert_eq!(
            shown[shown.len() - 4..],
            ["workspaces", "preapproval", "held", "shown"],
            "{shown:?}"
        );
        assert_eq!(fixture.read(STATES), "cancelled/cancelled/idle/0/0/off");
        assert_eq!(fixture.read(LINEAGE), done.lineage);
        assert_ne!(done.lineage, lineage);
        assert!(!fixture.data_dir.join(marker::NAME).exists());
    }

    #[tokio::test]
    async fn a_recorded_live_process_refuses_by_run_and_pid() {
        let pid = std::process::id();
        let alive = format!("process {pid} of run \"run_test1\"");
        for in_backup in [false, true] {
            let mut fixture = Fixture::new().await;
            if in_backup {
                fixture.change_backup(&records(pid, &own_start()));
            } else {
                fixture.change_live(&records(pid, &own_start()));
            }
            let before = fs::read(fixture.live()).expect("the live database");
            fixture.assert_refused(&before, fixture.restore(Consent::Flag).0, &alive);
        }
        // The same pid under another start identity is another process.
        let fixture = Fixture::new().await;
        fixture.change_live(&records(pid, "linux:synthetic:1"));
        fixture.restore(Consent::Flag).0.expect("a restore");
    }

    #[tokio::test]
    async fn what_cannot_be_judged_is_refused_with_nothing_changed() {
        type Arrange = fn(&Fixture);
        let cases: [(&str, Arrange); 4] = [
            ("workspace_alias", |f| f.workspace("tsk_TEST1")),
            ("is not of this project", |f| {
                write_file(&f.project.join(POINTER), b"q\n");
            }),
            ("records another project directory", |f| {
                f.change_live(
                    "UPDATE daemon_config SET value='/synthetic/elsewhere'
                     WHERE key='project-directory'",
                );
            }),
            ("record of run", |f| {
                f.change_live("UPDATE runs SET local=NULL");
            }),
        ];
        for (reason, arrange) in cases {
            let fixture = Fixture::new().await;
            arrange(&fixture);
            let before = fs::read(fixture.live()).expect("the live database");
            fixture.assert_refused(&before, fixture.restore(Consent::Flag).0, reason);
        }

        let fixture = Fixture::new().await;
        let before = fs::read(fixture.live()).expect("the live database");
        fixture.assert_refused(
            &before,
            fixture.restore_with(Consent::Flag, false).0,
            "disk floor",
        );

        let mut fixture = Fixture::new().await;
        fixture.change_backup("DROP INDEX tasks_id_ascii_case");
        let before = fs::read(fixture.live()).expect("the live database");
        fixture.assert_refused(&before, fixture.restore(Consent::Flag).0, "lacks the index");
    }

    #[tokio::test]
    async fn a_workspace_at_its_tasks_exact_name_is_listed_and_left_alone() {
        let fixture = Fixture::new().await;
        for name in ["tsk_test1", "tsk_unrelated"] {
            fixture.workspace(name);
        }
        let holder = holder();
        let place = fixture.place(&holder);
        let mut listed = Vec::new();
        Session::open(&place)
            .and_then(|session| {
                session.restore_agreed(
                    &place,
                    &fixture.backup,
                    &mut |preview| {
                        if let RestorePreview::Workspaces(names) = preview {
                            listed.extend_from_slice(names);
                        }
                        Ok(())
                    },
                    Consent::Flag,
                    &mut |_, _| Ok(true),
                )
            })
            .expect("a restore");
        assert_eq!(listed, ["tsk_test1"]);
        for name in ["tsk_test1", "tsk_unrelated"] {
            let canary = fixture.project.join(STATE).join("workspaces").join(name);
            assert_eq!(
                fs::read(canary.join("canary")).expect("the canary"),
                name.as_bytes()
            );
        }
    }

    #[tokio::test]
    async fn the_question_is_asked_once_and_only_without_yes() {
        for yes in [false, true] {
            let fixture = Fixture::new().await;
            let holder = holder();
            let place = fixture.place(&holder);
            let mut shown = Vec::new();
            let session = Session::open(&place).expect("both locks");
            session
                .restore(
                    &place,
                    &fixture.backup,
                    yes,
                    &mut |preview| {
                        shown.push(shown_as(preview));
                        Ok(true)
                    },
                    &mut |_, _| Ok(true),
                )
                .expect("a restore");
            let asked = shown.iter().filter(|name| **name == "question").count();
            assert_eq!(asked, usize::from(!yes), "{shown:?}");
        }
    }

    #[tokio::test]
    async fn without_a_10_lock_file_a_restore_goes_on_and_makes_none() {
        let fixture = Fixture::new().await;
        let lock = fixture.project.join(STATE).join(LEGACY_LOCK);
        fs::remove_file(&lock).expect("removed");
        let holder = holder();
        let place = fixture.place(&holder);
        assert!(Recovery::open(&place).expect("nothing held").lockless());
        assert!(!abandon(&place).expect("nothing to abandon"));
        assert!(resume(&place).expect("nothing to continue").is_none());
        fixture.restore(Consent::Flag).0.expect("a restore");
        assert!(!lock.exists());

        // A file that appears while the question stands refuses.
        let fixture = Fixture::new().await;
        let lock = fixture.project.join(STATE).join(LEGACY_LOCK);
        fs::remove_file(&lock).expect("removed");
        let before = fs::read(fixture.live()).expect("the live database");
        let mut appears = || -> io::Result<bool> {
            write_file(&lock, b"");
            Ok(true)
        };
        let (result, _) = fixture.restore(Consent::Typed(&mut appears));
        fixture.assert_refused(&before, result, "appeared or disappeared");
    }

    #[tokio::test]
    async fn a_stopped_swap_is_continued_once() {
        let fixture = Fixture::new().await;
        let lineage = fixture.read(LINEAGE);
        let holder = holder();
        fixture.stop_a_swap(&holder);

        let place = fixture.place(&holder);
        let done = resume(&place)
            .expect("a continuation")
            .expect("an unfinished restore");
        assert_eq!(done.ended_leases, None);
        assert!(!place.marker_stands().expect("the marker can be looked for"));
        assert_eq!(fixture.read(LINEAGE), done.lineage);
        assert_ne!(done.lineage, lineage);
        assert!(resume(&place).expect("nothing to continue").is_none());
    }

    #[tokio::test]
    async fn a_marker_that_changes_under_a_recovery_is_not_removed() {
        for back in [false, true] {
            let fixture = Fixture::new().await;
            let holder = holder();
            fixture.stop_a_swap(&holder);
            let place = fixture.place(&holder);
            let marker = fixture.data_dir.join(marker::NAME);
            let mut stood = Vec::new();
            let mut change = |point, _: &Path| {
                if point == RecoveryPoint::RemoveMarker {
                    stood = fs::read(&marker).expect("the standing marker");
                    write_file(&marker, &[stood.as_slice(), b" "].concat());
                }
                Ok(())
            };
            let recovery = Recovery::open(&place).expect("1.0's lock");
            let refusal = if back {
                recovery.abandon_with(&place, &mut change).map(drop)
            } else {
                recovery.resume_with(&place, &mut change).map(drop)
            };
            let message = refusal.expect_err("changed bytes").to_string();
            assert!(message.contains("marker's bytes changed"), "{message}");
            assert!(place.marker_stands().expect("the marker can be looked for"));

            // With the bytes that stood, the same form runs to its end.
            write_file(&marker, &stood);
            if back {
                assert!(abandon(&place).expect("an abandonment"));
            } else {
                assert!(resume(&place).expect("a continuation").is_some());
            }
            assert!(!place.marker_stands().expect("the marker can be looked for"));
        }
    }

    /// Whitespace leaves every value of the marker as it was.
    #[tokio::test]
    async fn a_marker_that_changes_once_admitted_stops_a_recovery_before_it_moves_anything() {
        for back in [false, true] {
            let fixture = Fixture::new().await;
            let holder = holder();
            fixture.stop_a_swap(&holder);
            let place = fixture.place(&holder);
            let marker = fixture.data_dir.join(marker::NAME);
            let mut change = |point, _: &Path| {
                if point == RecoveryPoint::Admitted {
                    let stood = fs::read(&marker).expect("the standing marker");
                    write_file(&marker, &[stood.as_slice(), b" "].concat());
                }
                Ok(())
            };
            let recovery = Recovery::open(&place).expect("both locks");
            let refusal = if back {
                recovery.abandon_with(&place, &mut change).map(drop)
            } else {
                recovery.resume_with(&place, &mut change).map(drop)
            };
            let message = refusal.expect_err("changed bytes").to_string();
            assert!(
                message.contains("observations changed after admission"),
                "{message}"
            );
            assert!(place.marker_stands().expect("the marker can be looked for"));
            assert!(!fixture.live().exists(), "a member was moved");
        }
    }

    #[tokio::test]
    async fn recovery_checks_legacy_custody_before_unlink_and_after_the_final_sync() {
        for back in [false, true] {
            for (disagreement, sync_fails) in [
                (RecoveryPoint::RemoveMarker, false),
                (RecoveryPoint::SyncRemoval, false),
                (RecoveryPoint::SyncRemoval, true),
            ] {
                let fixture = Fixture::new().await;
                let holder = holder();
                fixture.stop_a_swap(&holder);
                let place = fixture.place(&holder);
                let marker = fixture.data_dir.join(marker::NAME);
                let lock = fixture.project.join(STATE).join(LEGACY_LOCK);
                fs::remove_file(&lock).expect("a lockless fixture");

                let mut sync_attempted = false;
                let mut verified = false;
                let mut observe = |point, _: &Path| {
                    if point == disagreement {
                        write_file(&lock, b"");
                    }
                    if point == RecoveryPoint::SyncRemoval {
                        assert!(!marker.exists());
                        assert!(StoppedGuard::acquire(&fixture.data_dir).is_err());
                        sync_attempted = true;
                        if sync_fails {
                            return Err(io::Error::other("synthetic final sync failure"));
                        }
                    }
                    if point == RecoveryPoint::VerifyLegacy {
                        assert!(sync_attempted);
                        assert!(StoppedGuard::acquire(&fixture.data_dir).is_err());
                        verified = true;
                    }
                    Ok(())
                };
                let recovery = Recovery::open(&place).expect("native custody");
                let refusal = if back {
                    recovery.abandon_with(&place, &mut observe).map(drop)
                } else {
                    recovery.resume_with(&place, &mut observe).map(drop)
                };
                let message = refusal
                    .expect_err("recovery must report an error")
                    .to_string();
                let before_unlink = disagreement == RecoveryPoint::RemoveMarker;
                assert_eq!(marker.exists(), before_unlink);
                assert_eq!(sync_attempted, !before_unlink);
                assert_eq!(verified, !before_unlink && !sync_fails);
                let expected = if before_unlink {
                    "appeared or disappeared"
                } else if sync_fails {
                    assert!(
                        message.contains("synthetic final sync failure"),
                        "{message}"
                    );
                    "its removal may not be durable"
                } else {
                    "1.0 was not kept out throughout"
                };
                assert!(message.contains(expected), "{message}");
            }
        }
    }

    #[tokio::test]
    async fn an_empty_continuation_keeps_native_custody_through_legacy_verification() {
        let fixture = Fixture::new().await;
        let holder = holder();
        let place = fixture.place(&holder);
        let recovery = Recovery::open(&place).expect("both locks");
        let mut checked = false;
        let done = recovery
            .resume_with(&place, &mut |point, _| {
                assert!(point == RecoveryPoint::VerifyLegacy);
                assert!(StoppedGuard::acquire(&fixture.data_dir).is_err());
                checked = true;
                Ok(())
            })
            .expect("an empty continuation");
        assert!(done.is_none());
        assert!(checked);
    }

    #[tokio::test]
    async fn a_recovery_takes_both_locks_before_its_caller_looks_for_a_listener() {
        for without_lock_file in [false, true] {
            let fixture = Fixture::new().await;
            let holder = holder();
            fixture.stop_a_swap(&holder);
            if without_lock_file {
                fs::remove_file(fixture.project.join(STATE).join(LEGACY_LOCK)).expect("removed");
            }
            let place = fixture.place(&holder);

            let held = StoppedGuard::acquire(&fixture.data_dir).expect("the native lock");
            assert_eq!(
                Recovery::open(&place).err().map(|error| error.exit_code()),
                Some(4)
            );
            drop(held);

            let recovery = Recovery::open(&place).expect("both locks");
            assert_eq!(recovery.lockless(), without_lock_file);
            assert!(StoppedGuard::acquire(&fixture.data_dir).is_err());
            drop(recovery);
        }
    }

    /// Another directory with a pointer file that leads to the same data
    /// directory, as a copy of the project would.
    #[tokio::test]
    async fn a_recovery_runs_only_for_the_destination_of_its_marker() {
        let fixture = Fixture::new().await;
        let holder = holder();
        fixture.stop_a_swap(&holder);
        let other = fixture.project.with_file_name("copy");
        fs::create_dir(&other).expect("another directory");
        let marker = fixture.data_dir.join(marker::NAME);
        let stood = fs::read(&marker).expect("the standing marker");
        for pointer in [b"p\n", b"q\n"] {
            write_file(&other.join(POINTER), pointer);
            let place = Place {
                project: &other,
                ..fixture.place(&holder)
            };
            for refusal in [abandon(&place).map(drop), resume(&place).map(drop)] {
                let message = refusal.expect_err("another destination").to_string();
                assert!(
                    message.contains("not of this project at this directory"),
                    "{message}"
                );
            }
            assert_eq!(fs::read(&marker).expect("the marker stays"), stood);
            assert!(!fixture.live().exists(), "a member was moved");
        }
        let done = resume(&fixture.place(&holder)).expect("a continuation");
        assert!(done.is_some());
    }

    /// The backup's file holds other bytes whenever a pass of the checks reads it
    /// by name, and the stated bytes whenever it is verified or copied. Its run
    /// records, and so their digest, are the same in both.
    #[tokio::test]
    async fn a_consent_read_from_other_bytes_than_the_staged_ones_installs_nothing() {
        let fixture = Fixture::new().await;
        let database = fixture.backup.join("orch.db");
        let stated = fs::read(&database).expect("the backup's database");
        change(
            &database,
            "INSERT INTO project_config(project_id,key,value,position,revision)
             VALUES('p','preapproval','true',1,1)",
        );
        let other = fs::read(&database).expect("the other bytes");
        write_file(&database, &stated);
        let before = fs::read(fixture.live()).expect("the live database");

        let holder = holder();
        let place = fixture.place(&holder);
        let path = database.clone();
        VERIFIED.set(Some(Box::new(move || write_file(&path, &other))));
        // The last call of each pass of the checks.
        let mut room = |_: &Path, _: u64| -> io::Result<bool> {
            write_file(&database, &stated);
            Ok(true)
        };
        let mut typed = || -> io::Result<bool> { Ok(true) };
        let mut disclosed = Vec::new();
        let result = Session::open(&place).and_then(|session| {
            session.restore_agreed(
                &place,
                &fixture.backup,
                &mut |preview| {
                    if let RestorePreview::Preapproval { restored, .. } = preview {
                        disclosed.push(restored);
                    }
                    Ok(())
                },
                Consent::Typed(&mut typed),
                &mut room,
            )
        });
        assert_eq!(disclosed, [true], "{result:?}");
        let message = result.expect_err("another copy").to_string();
        assert!(
            message.contains("does not hold what was disclosed"),
            "{message}"
        );
        assert_eq!(fs::read(fixture.live()).expect("the live database"), before);
        assert!(!fixture.data_dir.join(marker::NAME).exists());
    }

    #[tokio::test]
    async fn the_staged_copy_is_held_to_the_listed_tokens() {
        let mut fixture = Fixture::new().await;
        fixture.change_backup(
            "INSERT INTO identities(id,kind,name,created_at,revision)
                 VALUES('idn_synthetic','service','synthetic',0,1);
             INSERT INTO identity_tokens(id,identity_id,token_sha256,created_at)
                 VALUES('tok_synthetic','idn_synthetic','first',0);",
        );
        let database = fixture.backup.join("orch.db");
        let connection = confirm::open_alone(&database).expect("the backup");
        let disclosed = Disclosed {
            project: &fixture.project,
            id: "p",
            directory: fixture.project.to_str().expect("a text path"),
            runs: read_runs(&connection, RecordedBy::Backup, None)
                .expect("its run records")
                .digest,
            listed: confirm::listed_digest(&connection).expect("its list"),
            workspaces: &[],
            preapproval: false,
            held: &nothing_held(),
        };
        drop(connection);
        check_disclosed(&database, &disclosed).expect("what was disclosed");

        // The hash is the credential. It is not shown and still has to be the one.
        change(
            &database,
            "UPDATE identity_tokens SET token_sha256='second'",
        );
        let message = check_disclosed(&database, &disclosed)
            .expect_err("another token")
            .to_string();
        assert!(
            message.contains("does not hold what was disclosed"),
            "{message}"
        );
    }

    #[tokio::test]
    async fn a_lease_that_does_not_fit_its_run_refuses() {
        for sql in [
            "UPDATE leases SET epoch=epoch+1",
            "UPDATE leases SET agent_id='agt_other'",
            "DELETE FROM runs",
        ] {
            let mut fixture = Fixture::new().await;
            fixture.change_backup(sql);
            let before = fs::read(fixture.live()).expect("the live database");
            fixture.assert_refused(
                &before,
                fixture.restore(Consent::Flag).0,
                "does not fit its run",
            );
        }
    }

    #[tokio::test]
    async fn without_a_state_directory_a_restore_goes_on_and_makes_none() {
        let fixture = Fixture::new().await;
        let state = fixture.project.join(STATE);
        fs::remove_dir_all(&state).expect("removed");
        let holder = holder();
        let place = fixture.place(&holder);
        assert!(Recovery::open(&place).expect("nothing to hold").lockless());
        fixture.restore(Consent::Flag).0.expect("a restore");
        assert!(!state.exists());

        // One that appears while the question stands refuses, also without the
        // lock file.
        let fixture = Fixture::new().await;
        let state = fixture.project.join(STATE);
        fs::remove_dir_all(&state).expect("removed");
        let before = fs::read(fixture.live()).expect("the live database");
        let mut appears = || -> io::Result<bool> {
            fs::DirBuilder::new().mode(0o700).create(&state)?;
            Ok(true)
        };
        let (result, _) = fixture.restore(Consent::Typed(&mut appears));
        fixture.assert_refused(&before, result, "appeared or disappeared");
    }

    #[tokio::test]
    async fn only_the_plan_that_was_answered_is_staged() {
        let fixture = Fixture::new().await;
        let before = fs::read(fixture.live()).expect("the live database");
        let (missing, _) = fixture.restore(Consent::Missing);
        assert_eq!(missing.as_ref().map_err(Refusal::exit_code).err(), Some(2));
        fixture.assert_refused(&before, missing, "--yes is needed");

        let mut declined = || Ok(false);
        let (result, _) = fixture.restore(Consent::Typed(&mut declined));
        assert_eq!(result.as_ref().map_err(Refusal::exit_code).err(), Some(1));
        fixture.assert_refused(&before, result, "not confirmed");

        // The policy that was disclosed changes while the question stands.
        let database = fixture.live();
        let mut changes = || {
            change(&database, "UPDATE daemon_config SET revision=revision+1");
            Ok(true)
        };
        let (result, _) = fixture.restore(Consent::Typed(&mut changes));
        let after = fs::read(fixture.live()).expect("the live database");
        fixture.assert_refused(&after, result, "changed after it was confirmed");
    }

    #[tokio::test]
    async fn a_held_directory_keeps_its_lock_exit() {
        let fixture = Fixture::new().await;
        let _held = DataDir::acquire(&fixture.data_dir, &holder()).expect("the lock");
        let (result, shown) = fixture.restore(Consent::Flag);
        assert_eq!(result.map_err(|e| e.exit_code()).err(), Some(4));
        assert!(shown.is_empty());
    }

    #[tokio::test]
    async fn a_peer_attempt_of_the_backup_ends_with_its_lease() {
        // Assigned again after it was claimed, to no agent that proves a
        // transfer: the task ends and keeps the new assignee, and the old agent
        // that still named it is idle.
        let mut fixture = Fixture::with(Some(Box::new(|u| {
            let record = u.get(EntityKind::Task, "tsk_test1")?.expect("the task");
            let Entity::Task(mut task) = record.entity else {
                panic!("not a task");
            };
            task.assignee = Some("agt_other".into());
            u.update(Entity::Task(task), record.revision)?;
            Ok(())
        })))
        .await;
        fixture.change_backup(RESERVED);
        fixture.restore(Consent::Flag).0.expect("a restore");
        assert_eq!(fixture.read(STATES), "cancelled/cancelled/idle/0/0/off");
        assert_eq!(
            fixture.read("SELECT state FROM peer_reservations"),
            "closed"
        );
        assert_eq!(
            fixture.read("SELECT json_extract(detail,'$.assignee') FROM task_details"),
            "agt_other"
        );

        // A peer's agent may have no row. A local one has to.
        for (reserved, admitted) in [(RESERVED, true), ("", false)] {
            let mut fixture = Fixture::new().await;
            fixture.change_backup(&format!("{reserved} DELETE FROM agents;"));
            let before = fs::read(fixture.live()).expect("the live database");
            let (result, _) = fixture.restore(Consent::Flag);
            if admitted {
                result.expect("a restore of a peer's attempt");
                assert_eq!(fixture.read("SELECT status FROM tasks"), "cancelled");
            } else {
                fixture.assert_refused(&before, result, "no agent record");
            }
        }
    }

    #[tokio::test]
    async fn an_open_reservation_that_does_not_agree_refuses() {
        for (sql, reason) in [
            (
                "UPDATE peer_reservations SET state='bound';",
                "its restart binding",
            ),
            ("DELETE FROM leases;", "its lease"),
            ("UPDATE runs SET status='succeeded';", "its unfinished run"),
            ("DELETE FROM restart_head;", "restart head is missing"),
        ] {
            let mut fixture = Fixture::new().await;
            fixture.change_backup(&format!("{RESERVED} {sql}"));
            let before = fs::read(fixture.live()).expect("the live database");
            fixture.assert_refused(&before, fixture.restore(Consent::Flag).0, reason);
        }
        // In the database to be replaced any open one refuses.
        let fixture = Fixture::new().await;
        fixture.change_live(RESERVED);
        let before = fs::read(fixture.live()).expect("the live database");
        fixture.assert_refused(
            &before,
            fixture.restore(Consent::Flag).0,
            "open peer reservation",
        );
    }

    #[tokio::test]
    async fn an_abandonment_puts_back_the_replaced_state_of_a_stopped_swap() {
        let fixture = Fixture::new().await;
        let holder = holder();
        assert!(!abandon(&fixture.place(&holder)).expect("nothing to abandon"));
        let before = fs::read(fixture.live()).expect("the live database");

        fixture.stop_a_swap(&holder);

        let place = fixture.place(&holder);
        assert!(place.marker_stands().expect("the marker can be looked for"));
        assert!(matches!(
            Session::open(&place).err(),
            Some(Refusal(Cause::Location(DataDirError::UnfinishedRestore)))
        ));
        assert!(abandon(&place).expect("an abandonment"));
        assert!(!place.marker_stands().expect("the marker can be looked for"));
        assert_eq!(fs::read(fixture.live()).expect("the live database"), before);
    }

    #[tokio::test]
    async fn back_publication_requires_the_original_marker_bytes() {
        let fixture = Fixture::new().await;
        let holder = holder();
        fixture.stop_a_swap(&holder);
        let place = fixture.place(&holder);
        let marker = fixture.data_dir.join(marker::NAME);
        let admitted = fs::read(&marker).expect("the forward marker");
        // Change only the encoding of the fixture's marker.
        let changed = [admitted.as_slice(), b" "].concat();
        let refusal = Recovery::open(&place)
            .expect("both locks")
            .abandon_with(&place, &mut |point, _| {
                if point == RecoveryPoint::PublishBack {
                    assert_eq!(fs::read(&marker).expect("the standing marker"), admitted);
                    write_file(&marker, &changed);
                }
                Ok(())
            })
            .expect_err("changed bytes");
        let message = refusal.to_string();
        assert!(message.contains("marker's bytes changed"), "{message}");
        assert_eq!(fs::read(&marker).expect("the marker stays"), changed);
        assert!(!fixture.live().exists(), "a member was moved");

        // The next admission can use the valid bytes that now stand.
        assert!(abandon(&place).expect("an abandonment"));
        assert!(fixture.live().exists());
        assert!(!marker.exists());
    }
}
