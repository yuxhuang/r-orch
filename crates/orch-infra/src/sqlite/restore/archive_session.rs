//! Stopped archive import. The caller selects the destination and checks for
//! listeners under the session's locks. No command calls this session yet.

use super::{
    Generations, Preconditions, close,
    confirm::{self, Consent},
    facade::{Done, Refusal, RestorePreview},
    hash_database_file, held, marker,
    process_check::{RecordedBy, RecordedRun, Scan},
    recover::archive::{
        self,
        binding::{self, Found, Selection},
        record, retire, writer,
    },
    stage_disclosed, swap,
};
use crate::data_dir::{
    DataDir, DataDirError, Holder, LegacyGuard,
    backup::{
        restore::{
            Kind,
            manifest::{
                admission,
                archive::{admit, unpack::extract},
            },
        },
        workspaces,
    },
    confined::{ConfinedDir, FileAccess},
    paths::validate_project_id,
    stopped::{Database, StoppedGuard},
};
use crate::sqlite::{
    migrations::{DiskSpace, SCHEMA_VERSION},
    task_format::codec::UniqueValue,
};
use orch_core::process::ProcessStart;
use rusqlite::{Connection, OptionalExtension};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    io::{self, Read},
    path::Path,
    sync::atomic::AtomicBool,
};

// The archive recovery layout. These names are fixed independently of the
// archive's name and all of its contents.
const SCRATCH: &str = "archive-recovery";
const INPUT: &str = "input";
const STATE: &str = ".orchestry";
const LEGACY_LOCK: &str = ".daemon-owner.lock";
const RUN_RECORD_BYTES: i64 = 65_536;

type Result<T> = std::result::Result<T, Refusal>;

/// The owner's independently selected destination. The three directories
/// must already exist. The data directory must have its existing lock file.
pub struct ArchiveImportPlace<'a> {
    pub project: &'a Path,
    pub data_home: &'a Path,
    pub data_dir: &'a Path,
    pub holder: &'a Holder,
}

/// Custody of an inactive archive import through discovery publication.
pub struct ArchiveImportSession<'a> {
    place: ArchiveImportPlace<'a>,
    project: ConfinedDir,
    state: Option<ConfinedDir>,
    // Fields drop in declaration order. Release the native lock first.
    guard: StoppedGuard,
    legacy: Option<LegacyGuard>,
}

impl<'a> ArchiveImportSession<'a> {
    /// Take the existing locks before the caller checks for a listener.
    pub fn open(place: ArchiveImportPlace<'a>) -> Result<Self> {
        let project = ConfinedDir::open(place.project)?;
        let state = project.open_dir_if_present(STATE)?;
        let legacy = state
            .as_ref()
            .map(LegacyGuard::acquire_from)
            .transpose()?
            .flatten();
        let guard = StoppedGuard::acquire(place.data_dir)?;
        Ok(Self {
            place,
            project,
            state,
            legacy,
            guard,
        })
    }

    /// Without the legacy lock file, keeping 1.0 out is procedural (R31).
    pub fn lockless(&self) -> bool {
        self.legacy.is_none()
    }

    /// Import after the caller found no listener. With typed consent, the
    /// renderer must return true to Question for the import to proceed.
    /// A stopped or failed import with a marker must use R138 recovery.
    pub fn import(
        self,
        source: &Path,
        yes: bool,
        assume_stopped: &[String],
        show: &mut dyn FnMut(RestorePreview<'_>) -> io::Result<bool>,
        stop: &AtomicBool,
    ) -> Result<Done> {
        self.import_with(
            source,
            yes,
            assume_stopped,
            show,
            stop,
            DiskSpace::read,
            observe_process,
            &mut |_| Ok(()),
        )
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "private seams for space, process observation and marker failure"
    )]
    fn import_with(
        self,
        source: &Path,
        yes: bool,
        assume_stopped: &[String],
        show: &mut dyn FnMut(RestorePreview<'_>) -> io::Result<bool>,
        stop: &AtomicBool,
        space: impl Fn(&DataDir) -> super::Result<DiskSpace>,
        observe: impl FnMut(u32) -> orch_core::Result<Option<ProcessStart>>,
        gate: &mut dyn FnMut(swap::Step<'_>) -> io::Result<()>,
    ) -> Result<Done> {
        let Self {
            place,
            project,
            state,
            legacy,
            guard,
        } = self;
        let check_legacy = || -> Result<()> {
            // Also hold the project identity across the listener and consent
            // calls. Paths displayed or chosen by those calls grant no custody.
            let named = ConfinedDir::open(place.project)?;
            if directory_id(&named)? != directory_id(&project)? {
                return Err(refused("the destination project changed"));
            }
            match (&state, &legacy, named.open_dir_if_present(STATE)?) {
                (Some(state), legacy, Some(current))
                    if directory_id(state)? == directory_id(&current)? =>
                {
                    if let Some(legacy) = legacy {
                        legacy.verify(&current)?;
                    } else if current.has_entry(LEGACY_LOCK.as_ref())? {
                        return Err(refused("the legacy lock appeared during import"));
                    }
                }
                (None, None, None) => (),
                _ => return Err(refused("the legacy state directory changed during import")),
            }
            Ok(())
        };
        check_legacy()?;
        // R115 retires only proven unmarked archive scratch, even when an
        // already installed database will make this fresh import refuse.
        if guard.root()?.has_entry(marker::NAME.as_ref())? {
            return Err(DataDirError::UnfinishedRestore.into());
        }
        retire::retire(&guard)?;
        let root = guard.root()?;
        database_absent(root)?;
        check_backups(root)?;
        let data = guard.admit(place.holder, Database::Optional)?;
        let check_destination = || {
            check_legacy()?;
            data.check_lock_names()?;
            check_backups(data.root())?;
            database_absent(data.root())
        };

        check_destination()?;
        let name = source
            .file_name()
            .ok_or_else(|| refused("the archive has no name"))?;
        let parent = source
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let source = ConfinedDir::open(parent)?;
        let admitted = admit(&source, name, space(&data)?)?;
        check_destination()?;

        let root = data.root();
        let scratch = writer::create_scratch(&data)?;
        let mut staged = None;
        let mut staging_started = false;
        let observe = RefCell::new(observe);
        let result = (|| -> Result<_> {
            let unpacked = extract(admitted, &source, name, &scratch, INPUT, stop)?;
            let available = space(&data)?;
            if available
                .available
                .checked_sub(admission::floor(available.total))
                .is_none_or(|room| unpacked.payload_bytes > room)
            {
                return Err(refused(
                    "the verified backup does not fit above the disk floor for restore staging",
                ));
            }

            let input = scratch.open_dir_no_mount(INPUT)?;
            let path = data.database_path().with_file_name(SCRATCH).join(INPUT);
            let project_dir = place.project.canonicalize()?;
            let directory = project_dir
                .to_str()
                .ok_or_else(|| refused("the project path is not UTF-8"))?;
            let check_input = || -> Result<()> {
                root.check_child_dir_no_mount(SCRATCH, &scratch)?;
                scratch.check_child_dir_no_mount(INPUT, &input)?;
                let manifest = input.open_file_no_mount("manifest.json", FileAccess::Untrusted)?;
                if hash_database_file(
                    manifest.take(admission::MAX_ARCHIVE_MANIFEST_BYTES as u64 + 1),
                )? != unpacked.manifest_digest.to_string()
                {
                    return Err(refused("the retained manifest changed after extraction"));
                }
                Ok(())
            };
            check_input()?;
            let assumed = assume_stopped.iter().cloned().collect::<BTreeSet<_>>();
            let finishes = held::inventory(root);
            let held_bytes = held::fingerprint(root);
            let check_finishes = || -> Result<()> {
                if held::inventory(root) != finishes || held::fingerprint(root) != held_bytes {
                    return Err(refused(
                        "the held finishes changed during confirmation or staging",
                    ));
                }
                Ok(())
            };
            let mut shown_finishes = finishes.clone();
            let facts = read_backup(
                &path.join("orch.db"),
                &assumed,
                &mut *observe.borrow_mut(),
                &mut shown_finishes,
            )?;
            let check_workspaces = || -> Result<()> {
                if let Some(state) = &state {
                    workspaces::owned_workspaces(state, workspaces::Source::Backup, &facts.tasks)?;
                }
                Ok(())
            };
            check_workspaces()?;
            let files = unpacked.manifest.entries();
            let mut pre = Preconditions {
                backup: &input,
                kind: Kind::Full,
                schema_version: unpacked.manifest.schema_version,
                files: &files,
                task_ids_and_workspaces_checked: true,
                no_recorded_process_alive: true,
                confirmed: false,
                space_checked: true,
                generations: Generations {
                    replaced_file: 0,
                    replaced_database: 0,
                    backup: 0,
                },
                project_directory: Some(directory),
            };
            let selection = Selection {
                data: &data,
                data_home: place.data_home,
                project_dir: place.project,
            };
            let import = writer::Import {
                project_id: &facts.project,
                archive_sha256: &unpacked.archive_digest.to_string(),
                task_ids: &facts.tasks,
            };
            let show = RefCell::new(show);
            let mut confirmation = None;
            let mut refusal = None;
            let record = writer::confirm(&selection, &import, |adoptions| {
                let mut agree = || -> Result<()> {
                    let mut answer = || (show.borrow_mut())(RestorePreview::Question);
                    let consent = if yes {
                        Consent::Flag
                    } else {
                        Consent::Typed(&mut answer)
                    };
                    let adoptions: Vec<_> =
                        adoptions.iter().map(|name| (*name).to_owned()).collect();
                    let confirmed = confirm::confirm_bound(
                        &data,
                        &pre,
                        &path,
                        &mut |row| (show.borrow_mut())(listed(&row)).map(drop),
                        [0; 32],
                        &mut || {
                            let mut show = show.borrow_mut();
                            show(RestorePreview::Workspaces(&adoptions))?;
                            show(RestorePreview::Preapproval {
                                restored: facts.preapproval,
                                replaced: false,
                            })?;
                            if facts.unchecked > 0 {
                                show(RestorePreview::UncheckedRuns(facts.unchecked))?;
                            }
                            show(RestorePreview::HeldFinishes(&shown_finishes))?;
                            show(RestorePreview::Shown).map(drop)
                        },
                        consent,
                    )?;
                    check_destination()?;
                    check_input()?;
                    check_workspaces()?;
                    confirm::held_to(&data, &pre, &path, &confirmed, [0; 32])?;
                    check_finishes()?;
                    if stop.load(std::sync::atomic::Ordering::Relaxed) {
                        return Err(refused("archive import stopped before restore staging"));
                    }
                    confirmation = Some(confirmed);
                    Ok(())
                };
                agree().map_err(|error| capture(&mut refusal, error).into())
            })
            .map_err(|error| refusal.take().unwrap_or_else(|| error.into()))?;
            let confirmed = confirmation.ok_or_else(|| refused("the archive was not confirmed"))?;
            if record.project_dir.path != directory {
                return Err(refused("the confirmed project directory changed"));
            }
            pre.confirmed = true;
            pre.project_directory = Some(&record.project_dir.path);
            check_destination()?;
            check_confirmed_destination(&selection, &record)?;
            check_input()?;
            super::sweep::sweep(&data)?;
            staging_started = true;
            staged = Some(stage_disclosed(
                &data,
                &pre,
                &|database| {
                    let mut finishes = held::inventory(root);
                    let copied = read_backup(
                        database,
                        &assumed,
                        &mut *observe.borrow_mut(),
                        &mut finishes,
                    )
                    .map_err(|error| super::refused(error.to_string()))?;
                    let listing = confirm::listed_digest(&confirm::open_alone(database)?)?;
                    if copied != facts
                        || finishes != shown_finishes
                        || listing != confirmed.listed()
                    {
                        return Err(super::refused(
                            "the staged copy does not hold what was disclosed",
                        ));
                    }
                    Ok(())
                },
                jiff::Timestamp::now().as_millisecond(),
            )?);
            let staged = staged
                .as_ref()
                .ok_or_else(|| refused("the archive was not staged"))?;
            let custody = || -> Result<()> {
                check_destination()?;
                check_confirmed_destination(&selection, &record)?;
                check_input()?;
                check_finishes()?;
                if stop.load(std::sync::atomic::Ordering::Relaxed) {
                    return Err(refused("archive import stopped before marker publication"));
                }
                Ok(())
            };
            custody()?;
            swap::archive::publish_forward(
                &data,
                &pre,
                &swap::Record {
                    backup: INPUT,
                    manifest_sha256: &unpacked.manifest_digest.to_string(),
                    destination_sha256: &destination_hash(&facts.project, directory),
                    confirmation: confirmed.confirmation(),
                },
                staged,
                &record,
                &mut |step| {
                    if matches!(step, swap::Step::PublishMarker) {
                        custody().map_err(|error| capture(&mut refusal, error))?;
                    }
                    gate(step)
                },
            )
            .map_err(|error| refusal.take().unwrap_or_else(|| error.into()))?;
            Ok(Done {
                lineage: staged.lineage.clone(),
                generation: staged.generation.clone(),
                pre_restore: staged.pre_restore.clone(),
                ended_leases: Some(staged.ended.len()),
                held_finishes: Some(shown_finishes),
            })
        })();
        let done = match result {
            Ok(done) => done,
            Err(error) => {
                // A failed sync after the rename is already a marked import.
                // Keep its retained backup for recovery, or if absence cannot
                // be proved. Never discard a replacement scratch directory.
                let cleanup = || -> Result<()> {
                    data.check_lock_names()?;
                    if !root.has_entry(marker::NAME.as_ref())? {
                        root.check_child_dir_no_mount(SCRATCH, &scratch)?;
                        let stage_cleanup = match &staged {
                            Some(staged) => staged.discard(root),
                            None => Ok(()),
                        };
                        let archive_cleanup = retire::retire_held(&data);
                        stage_cleanup?;
                        archive_cleanup?;
                        // The pre-staging sweep left no earlier staging or marker temp.
                        if staging_started {
                            super::sweep::sweep(&data)?;
                        }
                    }
                    Ok(())
                };
                return match cleanup() {
                    Ok(()) => Err(error),
                    Err(_) if error.exit_code() != 1 => Err(error),
                    Err(cleanup) => Err(refused(format!(
                        "{error}; archive import cleanup failed: {cleanup}"
                    ))),
                };
            }
        };
        check_legacy()?;
        let _data =
            archive::resume_published(data, place.data_home, place.project).map_err(|error| {
                match error {
                    archive::resume::ResumeError::Custody(error) => Refusal::from(error),
                    archive::resume::ResumeError::Recovery(error) => Refusal::from(error),
                }
            })?;
        check_legacy().map_err(|error| {
            refused(format!(
                "the archive is installed, but 1.0 was not kept out throughout: {error}"
            ))
        })?;
        Ok(done)
    }
}

fn refused(reason: impl std::fmt::Display) -> Refusal {
    io::Error::other(format!("archive import refused: {reason}")).into()
}

// The helper APIs accept a storage or I/O error. Preserve the original
// refusal and its exit status when using those errors to abort a callback.
fn capture(slot: &mut Option<Refusal>, error: Refusal) -> io::Error {
    let abort = io::Error::other(error.to_string());
    *slot = Some(error);
    abort
}

fn directory_id(dir: &ConfinedDir) -> io::Result<(nix::libc::dev_t, nix::libc::ino_t)> {
    let stat = nix::sys::stat::fstat(dir).map_err(io::Error::from)?;
    Ok((stat.st_dev, stat.st_ino))
}

fn check_backups(root: &ConfinedDir) -> Result<()> {
    super::sweep::open_backups(root, "backups", &mut |_| Ok(()))
        .map(drop)
        .map_err(|error| {
            refused(format_args!(
                "backups/: {error}; correct the layout while stopped and idle, then export to another disk"
            ))
        })
}

fn database_absent(root: &ConfinedDir) -> Result<()> {
    for name in ["orch.db", "orch.db-wal", "orch.db-shm", "orch.db-journal"] {
        if root.has_entry(name.as_ref())? {
            return Err(refused(format!("the destination holds {name}")));
        }
    }
    Ok(())
}

/// Recheck the pre-marker destination against the record the writer just
/// sealed. Open only the independently selected paths and fixed child names.
fn check_confirmed_destination(selection: &Selection<'_>, record: &record::Record) -> Result<()> {
    let identity = |dir: &ConfinedDir| {
        nix::sys::stat::fstat(dir)
            .map(|stat| record::Identity::of(&stat))
            .map_err(io::Error::from)
    };
    let changed = || refused("the confirmed archive destination changed");
    let named = |path: &Path, expected: &record::Place| -> Result<ConfinedDir> {
        let canonical = path.canonicalize()?;
        if canonical.to_str() != Some(expected.path.as_str()) {
            return Err(changed());
        }
        let dir = ConfinedDir::open(&canonical)?;
        if identity(&dir)? != expected.identity {
            return Err(changed());
        }
        Ok(dir)
    };
    let project = named(selection.project_dir, &record.project_dir)?;
    let home = named(selection.data_home, &record.data_home)?;
    let projects = home.open_dir("projects")?;
    let private = |dir: &ConfinedDir| -> Result<()> {
        let stat = nix::sys::stat::fstat(dir).map_err(io::Error::from)?;
        if stat.st_uid != nix::unistd::geteuid().as_raw() || stat.st_mode & 0o077 != 0 {
            return Err(changed());
        }
        Ok(())
    };
    private(&home)?;
    private(&projects)?;
    if identity(&projects)? != record.projects
        || identity(selection.data.root())? != record.data_dir.identity
    {
        return Err(changed());
    }
    let mapping = |dir: &ConfinedDir, name: &str, bytes: String, expected| -> Result<()> {
        match (binding::found(dir, name, bytes.as_bytes())?, expected) {
            (Found::Absent, record::Expected::Absent) => Ok(()),
            (Found::Mapping { identity, .. }, record::Expected::Present(confirmed))
                if identity == confirmed =>
            {
                Ok(())
            }
            _ => Err(changed()),
        }
    };
    mapping(
        &projects,
        &crate::blob::BlobHash::of(record.project_id.as_bytes()).to_string(),
        format!("{}\n", record.data_dir.path),
        record.project_record,
    )?;
    mapping(
        &project,
        ".orch-project",
        format!("{}\n", record.project_id),
        record.pointer,
    )?;
    let mut found = BTreeMap::new();
    if let Some(state) = project.open_dir_if_present(STATE)? {
        let owned =
            workspaces::owned_workspaces(&state, workspaces::Source::Backup, &record.task_ids)?;
        if !owned.is_empty() {
            let dir = state.open_dir("workspaces")?;
            for name in owned {
                let stat = nix::sys::stat::fstatat(
                    &dir,
                    name.as_str(),
                    nix::fcntl::AtFlags::AT_SYMLINK_NOFOLLOW,
                )
                .map_err(io::Error::from)?;
                found.insert(name, record::Identity::of(&stat));
            }
        }
    }
    if found != record.adoptions {
        return Err(changed());
    }
    Ok(())
}

#[derive(PartialEq, Eq)]
struct Facts {
    project: String,
    tasks: Vec<String>,
    preapproval: bool,
    unchecked: u64,
}

/// Read the catalogue and R100 records only from the archive. There is no
/// replaced database, so even a matching live identity can never be stopped.
fn read_backup(
    database: &Path,
    assumed: &BTreeSet<String>,
    observe: &mut impl FnMut(u32) -> orch_core::Result<Option<ProcessStart>>,
    finishes: &mut held::HeldFinishes,
) -> Result<Facts> {
    let connection = confirm::open_alone(database)?;
    let tx = connection.unchecked_transaction()?;
    let unchecked = check_processes(&tx, assumed, observe)?;
    let projects = tx
        .prepare("SELECT project_id,id FROM projects LIMIT 2")?
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let [(project, id)] = projects.as_slice() else {
        return Err(refused("the backup does not hold exactly one project"));
    };
    if project != id {
        return Err(refused("the backup's project ids disagree"));
    }
    validate_project_id(project).map_err(|error| refused(error.to_string()))?;
    let tasks = read_tasks(&tx, writer::MAX_RECORD_BYTES)?;
    let policy: Option<String> = tx
        .query_row(
            "SELECT value FROM project_config WHERE project_id=?1 AND key='preapproval'",
            [project],
            |row| row.get(0),
        )
        .optional()?;
    let preapproval = match policy.as_deref() {
        Some("true") => true,
        Some("false") | None => false,
        Some(_) => return Err(refused("a stored preapproval policy cannot be read")),
    };
    close::check_closable(&tx)?;
    held::judge(finishes, &tx);
    Ok(Facts {
        project: project.clone(),
        tasks,
        preapproval,
        unchecked,
    })
}

/// Bound the retained catalogue before copying an ID out of SQLite. The
/// validated alphabet needs no JSON escaping, so ID bytes, quotes and commas
/// are a lower bound on the encoded record. The writer caps the complete JSON.
fn read_tasks(connection: &Connection, mut budget: u64) -> Result<Vec<String>> {
    let indexed: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='index' AND name='tasks_id_ascii_case')",
        [], |row| row.get(0),
    )?;
    if !indexed {
        return Err(DataDirError::InvalidLocation(
            "the backup lacks the index that keeps task ids apart by case".into(),
        )
        .into());
    }
    let over_budget = || refused("the task catalogue exceeds the recovery record bound");
    budget = budget.checked_sub(2).ok_or_else(over_budget)?; // opening and closing brackets
    let mut statement = connection.prepare("SELECT id FROM tasks")?;
    let mut rows = statement.query([])?;
    let mut tasks = Vec::new();
    while let Some(row) = rows.next()? {
        let rusqlite::types::ValueRef::Text(id) = row.get_ref(0)? else {
            return Err(refused("a backup task id is not text"));
        };
        let cost = id.len() as u64 + 2 + u64::from(!tasks.is_empty());
        budget = budget.checked_sub(cost).ok_or_else(over_budget)?;
        let id = std::str::from_utf8(id).map_err(|_| refused("a backup task id is not UTF-8"))?;
        // R106. These names are checked as text, and are never opened.
        if matches!(id, "" | "." | "..")
            || !id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        {
            return Err(workspaces::Refusal::InvalidId(id.to_owned()).into());
        }
        tasks.push(id.to_owned());
    }
    tasks.sort_by(|left, right| {
        left.bytes()
            .map(|byte| byte.to_ascii_lowercase())
            .cmp(right.bytes().map(|byte| byte.to_ascii_lowercase()))
    });
    for pair in tasks.windows(2) {
        if pair[0].eq_ignore_ascii_case(&pair[1]) {
            return Err(workspaces::Refusal::IdAlias(pair[0].clone(), pair[1].clone()).into());
        }
    }
    tasks.sort();
    Ok(tasks)
}

fn check_processes(
    connection: &Connection,
    assumed: &BTreeSet<String>,
    observe: &mut impl FnMut(u32) -> orch_core::Result<Option<ProcessStart>>,
) -> super::Result<u64> {
    let version: i64 = connection.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    if !(4..=SCHEMA_VERSION as i64).contains(&version) {
        return Err(super::refused(format!(
            "the run records of schema version {version} cannot be read"
        )));
    }
    let expected: i64 = connection.query_row("SELECT count(*) FROM runs", [], |row| row.get(0))?;
    let mut scan = Scan::new(false, assumed);
    scan.read_whole(RecordedBy::Replaced);
    let mut statement = connection.prepare(
        "SELECT id_form,
             CASE WHEN length(CAST(id AS BLOB))<=?1 THEN id END,
             CASE WHEN length(CAST(local AS BLOB))<=?1 THEN local END
         FROM runs ORDER BY project_id, id_form, id",
    )?;
    let mut rows = statement.query([RUN_RECORD_BYTES])?;
    let mut unchecked = 0_u64;
    let mut count = 0_i64;
    let mut refusals = Vec::new();
    while let Some(row) = rows.next()? {
        count += 1;
        let (0, Some(run)) = (row.get::<_, i64>(0)?, row.get::<_, Option<String>>(1)?) else {
            return Err(super::refused("a run id is too long to be named"));
        };
        let damaged = || super::refused(format!("the record of run {run:?} cannot be read"));
        let local: String = row.get::<_, Option<String>>(2)?.ok_or_else(damaged)?;
        let Ok(UniqueValue(Value::Object(local))) = serde_json::from_str(&local) else {
            return Err(damaged());
        };
        let pid = local
            .get("pid")
            .map(|value| {
                value
                    .as_u64()
                    .and_then(|pid| u32::try_from(pid).ok())
                    .ok_or_else(damaged)
            })
            .transpose()?;
        let start = local
            .get("process_start")
            .map(|value| value.as_str().ok_or_else(damaged))
            .transpose()?;
        unchecked += u64::from(pid.is_some() && start.is_none());
        let record = RecordedRun {
            source: RecordedBy::Backup,
            run: &run,
            pid,
            start,
        };
        match scan.record(&record, observe) {
            Ok(Some(alive)) => refusals.push(format!(
                "PID {} of run {:?}, recorded in the backup, is alive",
                alive.pid, alive.run
            )),
            Ok(None) => (),
            Err(error) => refusals.push(format!(
                "the process of run {run:?}, recorded in the backup, cannot be checked: {error}"
            )),
        }
    }
    if count != expected {
        return Err(super::refused("not every run record was read"));
    }
    if !refusals.is_empty() {
        return Err(super::refused(refusals.join("; ")));
    }
    if let Some(run) = scan.unrecorded_name() {
        return Err(super::refused(format!(
            "--assume-stopped names run {run:?}, which the backup does not record"
        )));
    }
    scan.read_whole(RecordedBy::Backup);
    scan.finish()
        .map_err(|error| super::refused(error.to_string()))?;
    Ok(unchecked)
}

fn observe_process(pid: u32) -> orch_core::Result<Option<ProcessStart>> {
    #[cfg(target_os = "linux")]
    return crate::process::held::kernel_start(pid);
    #[cfg(not(target_os = "linux"))]
    Err(orch_core::Error::other(format!(
        "process {pid} cannot be looked at on this system"
    )))
}

fn destination_hash(id: &str, directory: &str) -> String {
    let mut digest = Sha256::new();
    for part in [id, directory] {
        digest.update((part.len() as u64).to_le_bytes());
        digest.update(part.as_bytes());
    }
    crate::blob::BlobHash::from_digest(digest.finalize().into()).to_string()
}

fn listed(row: &confirm::Preview) -> RestorePreview<'_> {
    use confirm::{HistoryMark, Preview, ReplacedState};
    let marked = |mark| match mark {
        HistoryMark::Unmarked => Some(false),
        HistoryMark::DisabledOrRevoked => Some(true),
        HistoryMark::Unknown => None,
    };
    match row {
        Preview::State(ReplacedState::Read) => RestorePreview::ReplacedRead,
        Preview::State(ReplacedState::Absent) => RestorePreview::ReplacedAbsent,
        Preview::State(ReplacedState::Unreadable) => RestorePreview::ReplacedUnreadable,
        Preview::Warning(message) => RestorePreview::Warning(message),
        Preview::Identity(row) => RestorePreview::Identity {
            id: &row.id,
            kind: &row.kind,
            name: &row.name,
            marked_off: marked(row.mark),
        },
        Preview::Token(row) => RestorePreview::Token {
            id: &row.id,
            identity_id: &row.identity_id,
            label: row.label.as_deref(),
            allows_destructive: row.allows_destructive,
            expires_at: row.expires_at,
            marked_off: marked(row.mark),
        },
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::{
        blob::BlobHash,
        data_dir::{LockKind, backup::restore::manifest::archive::pack},
        sqlite::{
            ConnectionRole, Synchronous,
            migrations::{SCHEMA_VERSION, migrate},
            open_connection,
        },
    };
    use std::{
        cell::Cell,
        collections::BTreeMap,
        fs,
        os::unix::fs::{DirBuilderExt, PermissionsExt, symlink},
        path::PathBuf,
        time::{Duration, UNIX_EPOCH},
    };

    struct Fixture {
        temp: tempfile::TempDir,
        home: PathBuf,
        project: PathBuf,
        data: PathBuf,
        source: PathBuf,
        holder: Holder,
    }

    impl Fixture {
        fn new(with_live_record: bool) -> Self {
            Self::with_task(with_live_record, false)
        }

        fn with_task(with_live_record: bool, seed_task: bool) -> Self {
            let temp = tempfile::tempdir().expect("an invented project");
            let home = temp.path().join("home");
            let project = temp.path().join("project");
            let data = temp.path().join("data");
            let source = temp.path().join("source.tar");
            let holder = Holder {
                kind: LockKind::Restore,
                pid: std::process::id(),
                started_at: "2027-01-02T00:00:00Z".into(),
                binary_version: "test".into(),
                executable: "synthetic".into(),
            };
            for path in [&home, &project, &project.join(STATE)] {
                private_directory(path);
            }
            fs::write(project.join("project-canary"), b"destination bytes")
                .expect("a project canary");
            fs::write(project.join(STATE).join(LEGACY_LOCK), b"legacy holder")
                .expect("existing legacy lock");
            // The stopped session rewrites the same lock-holder bytes. The
            // refusal snapshots deliberately compare all other fixture bytes too.
            let target =
                DataDir::acquire(&data, &holder).expect("prepare a database-free destination");
            fs::write(data.join("repos/canary"), b"replaced repository bytes")
                .expect("a replaced member");
            drop(target);

            let from = DataDir::acquire(&temp.path().join("from"), &holder)
                .expect("prepare an invented source");
            let database = from.database_path();
            let mut connection =
                open_connection(&from, ConnectionRole::Writer, Synchronous::Normal)
                    .expect("a fixture connection");
            migrate(&from, &mut connection).expect("create the shipped schema");
            connection
                .execute_batch(
                    "INSERT INTO projects VALUES ('p','p','synthetic','active',0,1);
                 INSERT INTO daemon_config VALUES ('project-directory','/synthetic/source',3);
                 INSERT INTO daemon_config VALUES ('dispatch','on',4);
                 INSERT INTO project_config(project_id,key,value,position,revision)
                   VALUES('p','preapproval','true',1,1);
                 INSERT INTO identities(id,kind,name,created_at,revision)
                   VALUES('idn_synthetic','service','synthetic',0,1);
                 INSERT INTO identity_tokens(id,identity_id,token_sha256,created_at)
                   VALUES('tok_synthetic','idn_synthetic','synthetic-hash',0);",
                )
                .expect("seed the backup disclosures");
            if with_live_record {
                let start = observe_process(std::process::id())
                    .expect("observe the test process")
                    .expect("the test process is alive");
                let local =
                    serde_json::json!({"pid": std::process::id(), "process_start": start.as_str()})
                        .to_string();
                connection
                    .execute(
                        "INSERT INTO runs(id,task_id,agent_id,project_id,status,local,revision)
                     VALUES('run_archive','tsk_synthetic','agt_synthetic','p','succeeded',?1,1)",
                        [local],
                    )
                    .expect("record this test process in an archived run");
            }
            if seed_task {
                connection.execute_batch(
                    "INSERT INTO tasks
                     (project_id,id,title,description,status,priority,attempts,max_attempts,position,
                      created_by_kind,created_at,updated_at,revision)
                     VALUES('p','tsk_Case','synthetic','','todo',1,0,1,1,'user',0,0,1);",
                ).expect("seed the fixture task");
            }
            drop(connection);
            drop(from);

            let backup = temp.path().join("backup");
            for path in [
                &backup,
                &backup.join("blobs"),
                &backup.join("blobs/sha256"),
                &backup.join("repos"),
            ] {
                private_directory(path);
            }
            let bytes = fs::read(database).expect("read the closed synthetic database");
            fs::write(backup.join("orch.db"), &bytes).expect("copy the database");
            let manifest = serde_json::json!({
                "kind": "full", "schema_version": SCHEMA_VERSION,
                "files": [{"name": "orch.db", "size": bytes.len(), "sha256": BlobHash::of(&bytes).to_string()}]
            });
            fs::write(backup.join("manifest.json"), manifest.to_string())
                .expect("write the synthetic manifest");
            for name in ["orch.db", "manifest.json"] {
                fs::set_permissions(backup.join(name), PermissionsExt::from_mode(0o600))
                    .expect("private payload");
            }
            let packed = pack::pack(
                &ConfinedDir::open(&backup).expect("hold the backup"),
                1,
                &ConfinedDir::open(temp.path()).expect("hold the source parent"),
                source.file_name().expect("archive name"),
                &mut |_| Ok(()),
                &mut |_| Ok(()),
            )
            .expect("pack with the product writer");
            assert!(matches!(packed.publication, pack::Publication::Durable));

            Self {
                temp,
                home,
                project,
                data,
                source,
                holder,
            }
        }

        fn session(&self) -> ArchiveImportSession<'_> {
            ArchiveImportSession::open(ArchiveImportPlace {
                project: &self.project,
                data_home: &self.home,
                data_dir: &self.data,
                holder: &self.holder,
            })
            .expect("hold both existing locks")
        }

        fn snapshot(&self) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
            fn walk(root: &Path, dirs: &Path, found: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
                for entry in fs::read_dir(dirs).expect("read an invented fixture directory") {
                    let entry = entry.expect("read an invented entry");
                    let path = entry.path();
                    let relative = path.strip_prefix(root).expect("a fixture path");
                    if entry.file_type().expect("fixture type").is_dir() {
                        found.insert(relative.to_owned(), None);
                        walk(root, &path, found);
                    } else {
                        found.insert(
                            relative.to_owned(),
                            Some(fs::read(path).expect("read the fixture bytes")),
                        );
                    }
                }
            }
            let mut tree = BTreeMap::new();
            walk(self.temp.path(), self.temp.path(), &mut tree);
            tree
        }
    }

    fn private_directory(path: &Path) {
        fs::DirBuilder::new()
            .mode(0o700)
            .create(path)
            .expect("create a private synthetic directory");
    }

    fn room() -> DiskSpace {
        DiskSpace {
            available: 1 << 40,
            total: 1 << 41,
        }
    }

    #[test]
    fn archive_import_discloses_preapproval_before_the_question_under_both_locks() {
        let fixture = Fixture::new(false);
        let session = fixture.session();
        assert!(!session.lockless());
        let mut seen = Vec::new();
        let done = session
            .import_with(
                &fixture.source,
                false,
                &[],
                &mut |preview| {
                    assert!(matches!(
                        StoppedGuard::acquire(&fixture.data),
                        Err(DataDirError::Held(_))
                    ));
                    assert!(matches!(
                        LegacyGuard::acquire(&fixture.project.join(STATE)),
                        Err(DataDirError::LegacyHeld)
                    ));
                    assert!(!fixture.data.join("orch.db").exists());
                    match preview {
                        RestorePreview::Identity {
                            id: "idn_synthetic",
                            ..
                        } => seen.push("identity"),
                        RestorePreview::Token {
                            id: "tok_synthetic",
                            ..
                        } => seen.push("token"),
                        RestorePreview::Workspaces(_) => seen.push("workspaces"),
                        RestorePreview::Preapproval {
                            restored: true,
                            replaced: false,
                        } => seen.push("preapproval"),
                        RestorePreview::Question => {
                            assert_eq!(seen, ["identity", "token", "workspaces", "preapproval"]);
                            seen.push("question");
                        }
                        _ => (),
                    }
                    Ok(true)
                },
                &AtomicBool::new(false),
                |_| Ok(room()),
                |_| panic!("there is no recorded PID"),
                &mut |step| {
                    if matches!(step, swap::Step::PublishMarker) {
                        assert!(matches!(
                            StoppedGuard::acquire(&fixture.data),
                            Err(DataDirError::Held(_))
                        ));
                    }
                    Ok(())
                },
            )
            .expect("install the archive after the answer");
        assert_eq!(seen.last(), Some(&"question"));
        assert_eq!(
            fs::read(fixture.project.join(".orch-project")).expect("the pointer"),
            b"p\n"
        );
        let record = BlobHash::of(b"p").to_string();
        let mapped =
            fs::read_to_string(fixture.home.join("projects").join(record)).expect("the record");
        assert_eq!(
            mapped.trim_end(),
            fixture.data.to_str().expect("a text path")
        );
        let installed = confirm::open_alone(&fixture.data.join("orch.db"))
            .expect("open the installed database");
        for (key, expected) in [
            (
                "project-directory",
                fixture.project.to_str().expect("a text path"),
            ),
            ("dispatch", "off"),
            ("lineage", done.lineage.as_str()),
            ("generation", done.generation.as_str()),
        ] {
            let value: String = installed
                .query_row(
                    "SELECT value FROM daemon_config WHERE key=?1",
                    [key],
                    |row| row.get(0),
                )
                .expect("read the installed stamp");
            assert_eq!(value, expected, "{key}");
        }
        assert!(!fixture.data.join(marker::NAME).exists());
        assert!(!fixture.data.join(SCRATCH).exists());
    }

    #[test]
    fn archive_import_refuses_a_live_recorded_process_without_changing_the_destination() {
        let fixture = Fixture::new(true);
        let before = fixture.snapshot();
        let error = fixture
            .session()
            .import_with(
                &fixture.source,
                false,
                &[],
                &mut |_| panic!("a live process must refuse before any disclosure"),
                &AtomicBool::new(false),
                |_| Ok(room()),
                observe_process,
                &mut |_| panic!("a live process must refuse before marker publication"),
            )
            .expect_err("the test process is still alive");
        let error = error.to_string();
        assert!(
            error.contains(&format!("PID {}", std::process::id())),
            "{error}"
        );
        assert!(
            error.contains("run_archive") && error.contains("recorded in the backup"),
            "{error}"
        );
        assert_eq!(fixture.snapshot(), before);
    }

    #[test]
    fn archive_import_decline_and_the_two_space_refusals_leave_every_fixture_byte() {
        for refused_space_at in [None, Some(1), Some(2)] {
            let fixture = Fixture::new(false);
            let before = fixture.snapshot();
            let calls = Cell::new(0);
            let mut asked = false;
            let error = fixture
                .session()
                .import_with(
                    &fixture.source,
                    false,
                    &[],
                    &mut |preview| {
                        if matches!(preview, RestorePreview::Question) {
                            asked = true;
                        }
                        Ok(false)
                    },
                    &AtomicBool::new(false),
                    |_| {
                        calls.set(calls.get() + 1);
                        if refused_space_at == Some(calls.get()) {
                            assert_eq!(fixture.data.join(SCRATCH).exists(), calls.get() == 2);
                            Ok(DiskSpace {
                                available: if calls.get() == 2 {
                                    exact_staging_room(&fixture) - 1
                                } else {
                                    0
                                },
                                ..room()
                            })
                        } else {
                            Ok(room())
                        }
                    },
                    |_| panic!("there is no recorded PID"),
                    &mut |_| panic!("a pre-staging refusal must never publish a marker"),
                )
                .expect_err("the archive cannot be installed");
            let error = error.to_string();
            match refused_space_at {
                None => assert!(error.contains("not confirmed"), "{error}"),
                Some(1) => assert!(
                    error.contains(
                        "insufficient free space for packed backup extraction and staging"
                    ),
                    "{error}"
                ),
                Some(2) => assert!(error.contains("disk floor for restore staging"), "{error}"),
                _ => unreachable!("the two space checks are the only negative cases"),
            }
            assert_eq!(asked, refused_space_at.is_none());
            assert_eq!(calls.get(), refused_space_at.unwrap_or(2));
            assert_eq!(fixture.snapshot(), before);
        }
    }

    fn exact_staging_room(fixture: &Fixture) -> u64 {
        let payload = fs::metadata(fixture.temp.path().join("backup/orch.db"))
            .expect("the only payload member")
            .len();
        admission::floor(room().total) + payload
    }

    #[test]
    fn archive_import_admits_exact_staging_space_and_a_named_assumption() {
        let fixture = Fixture::new(true);
        let lock = fixture.project.join(STATE).join(LEGACY_LOCK);
        fs::remove_file(lock).expect("a fixture without a legacy lock");
        let session = fixture.session();
        assert!(session.lockless());
        let calls = Cell::new(0);
        session
            .import_with(
                &fixture.source,
                true,
                &["run_archive".into()],
                &mut |_| Ok(false),
                &AtomicBool::new(false),
                |_| {
                    calls.set(calls.get() + 1);
                    Ok(if calls.get() == 2 {
                        DiskSpace {
                            available: exact_staging_room(&fixture),
                            ..room()
                        }
                    } else {
                        room()
                    })
                },
                observe_process,
                &mut |_| Ok(()),
            )
            .expect("exactly enough room and the named run was assumed stopped");
        assert_eq!(calls.get(), 2);
    }

    #[test]
    fn archive_import_refuses_an_unknown_run_assumption() {
        let fixture = Fixture::new(false);
        let error = fixture
            .session()
            .import_with(
                &fixture.source,
                true,
                &["run_absent".into()],
                &mut |_| panic!("unknown assumptions refuse before disclosure"),
                &AtomicBool::new(false),
                |_| Ok(room()),
                observe_process,
                &mut |_| panic!("unknown assumptions refuse before publication"),
            )
            .expect_err("the named run was not recorded");
        assert!(error.to_string().contains("run_absent"), "{error}");
        assert!(!fixture.home.join("projects").exists());
    }

    #[test]
    fn archive_import_retires_unmarked_scratch_before_refusing_an_existing_db() {
        let fixture = Fixture::new(false);
        private_directory(&fixture.data.join(SCRATCH));
        fs::write(fixture.data.join("orch.db"), b"existing destination").expect("database canary");
        let error = fixture
            .session()
            .import_with(
                &fixture.source,
                true,
                &[],
                &mut |_| panic!("an installed database refuses before disclosure"),
                &AtomicBool::new(false),
                |_| panic!("an installed database refuses before space checks"),
                observe_process,
                &mut |_| panic!("an installed database refuses before publication"),
            )
            .expect_err("the destination already has a database");
        assert!(error.to_string().contains("holds orch.db"), "{error}");
        assert!(!fixture.data.join(SCRATCH).exists());
        assert_eq!(
            fs::read(fixture.data.join("orch.db")).expect("database canary"),
            b"existing destination"
        );
    }

    #[test]
    fn archive_import_checks_backup_directory_before_extraction() {
        let fixture = Fixture::new(false);
        fs::remove_dir(fixture.data.join("backups")).expect("remove empty fixture backups");
        symlink(&fixture.home, fixture.data.join("backups")).expect("unsafe backups entry");
        let error = fixture
            .session()
            .import_with(
                &fixture.source,
                false,
                &[],
                &mut |_| panic!("no disclosure with an unsafe backups entry"),
                &AtomicBool::new(false),
                |_| panic!("refuse before checking archive space"),
                observe_process,
                &mut |_| panic!("no publication"),
            )
            .expect_err("the backups entry is refused");
        assert!(error.to_string().contains("backups"), "{error}");
        assert!(!fixture.home.join("projects").exists());
        assert!(!fixture.data.join(SCRATCH).exists());
    }

    #[test]
    fn archive_import_refuses_stale_held_finishes_before_writing_the_record() {
        let fixture = Fixture::new(false);
        let name = fixture.data.join("spool/finish/synthetic");
        fs::create_dir_all(name.parent().expect("finish parent")).expect("fixture spool");
        fs::write(&name, b"original malformed finish").expect("fixture finish");
        let mut asked = false;
        let error = fixture
            .session()
            .import_with(
                &fixture.source,
                false,
                &[],
                &mut |preview| {
                    if matches!(preview, RestorePreview::Question) {
                        asked = true;
                        // The listing is unchanged. Only the byte fingerprint differs.
                        fs::write(&name, b"changed malformed finish").expect("changed finish");
                    }
                    Ok(true)
                },
                &AtomicBool::new(false),
                |_| Ok(room()),
                observe_process,
                &mut |_| panic!("stale consent must stop before staging"),
            )
            .expect_err("the question was based on different finish bytes");
        assert!(asked);
        assert!(
            error.to_string().contains("held finishes changed"),
            "{error}"
        );
        assert!(!fixture.home.join("projects").exists());
        assert!(!fixture.data.join(SCRATCH).exists());
        assert!(!fixture.data.join(marker::NAME).exists());
        assert!(
            fs::read_dir(&fixture.data)
                .expect("fixture directory")
                .all(|entry| !entry
                    .expect("fixture entry")
                    .file_name()
                    .to_string_lossy()
                    .starts_with("restore-staging-"))
        );
    }

    #[test]
    fn archive_import_preserves_the_typed_refusal_from_consent() {
        let fixture = Fixture::new(false);
        let lock = fixture.project.join(STATE).join(LEGACY_LOCK);
        let error = fixture
            .session()
            .import_with(
                &fixture.source,
                false,
                &[],
                &mut |preview| {
                    if matches!(preview, RestorePreview::Question) {
                        fs::rename(&lock, lock.with_extension("old")).expect("move fixture lock");
                        fs::write(&lock, b"replacement").expect("replace fixture lock");
                    }
                    Ok(true)
                },
                &AtomicBool::new(false),
                |_| Ok(room()),
                observe_process,
                &mut |_| panic!("the lock changed during consent"),
            )
            .expect_err("cannot agree under a replacement lock");
        assert_eq!(error.exit_code(), 2, "{error}");
        assert!(!fixture.home.join("projects").exists());
    }

    #[test]
    fn archive_import_preserves_the_typed_refusal_at_publication() {
        let fixture = Fixture::new(false);
        let lock = fixture.project.join(STATE).join(LEGACY_LOCK);
        let error = fixture
            .session()
            .import_with(
                &fixture.source,
                true,
                &[],
                &mut |_| Ok(false),
                &AtomicBool::new(false),
                |_| Ok(room()),
                observe_process,
                &mut |step| {
                    if matches!(step, swap::Step::WriteMarker) {
                        fs::rename(&lock, lock.with_extension("old")).expect("move fixture lock");
                        fs::write(&lock, b"replacement").expect("replace fixture lock");
                    }
                    Ok(())
                },
            )
            .expect_err("cannot publish under a replacement lock");
        assert_eq!(error.exit_code(), 2, "{error}");
        assert!(!fixture.data.join(marker::NAME).exists());
        assert!(!fixture.data.join(SCRATCH).exists());
    }

    #[test]
    fn archive_import_rechecks_retained_input_at_marker_publication() {
        let fixture = Fixture::new(false);
        let manifest = fixture.data.join(SCRATCH).join(INPUT).join("manifest.json");
        let error = fixture
            .session()
            .import_with(
                &fixture.source,
                true,
                &[],
                &mut |_| Ok(false),
                &AtomicBool::new(false),
                |_| Ok(room()),
                observe_process,
                &mut |step| {
                    if matches!(step, swap::Step::WriteMarker) {
                        fs::write(&manifest, b"changed retained manifest")
                            .expect("change fixture input");
                    }
                    Ok(())
                },
            )
            .expect_err("no marker may bind the changed input");
        assert!(
            error.to_string().contains("retained manifest changed"),
            "{error}"
        );
        assert!(!fixture.data.join(marker::NAME).exists());
        assert!(!fixture.data.join(SCRATCH).exists());
    }

    #[test]
    fn archive_import_discovery_preserves_both_access_times_through_refusal_and_recovery() {
        for (conflict, answer) in [
            (None, false),
            (Some(0), false),
            (Some(1), false),
            (None, true),
        ] {
            let fixture = Fixture::new(false);
            let projects = fixture.home.join("projects");
            private_directory(&projects);
            let files = [
                (
                    projects.join(BlobHash::of(b"p").to_string()),
                    format!("{}\n", fixture.data.display()),
                ),
                (fixture.project.join(".orch-project"), "p\n".into()),
            ];
            let atime = UNIX_EPOCH + Duration::from_secs(10);
            for (index, (path, mapping)) in files.iter().enumerate() {
                fs::write(
                    path,
                    if conflict == Some(index) {
                        "conflict\n"
                    } else {
                        mapping
                    },
                )
                .expect("write a discovery fixture");
                fs::File::open(path)
                    .expect("open a discovery fixture")
                    .set_times(fs::FileTimes::new().set_accessed(atime))
                    .expect("set an old access time");
            }
            let mut asked = false;
            let result = fixture.session().import_with(
                &fixture.source,
                false,
                &[],
                &mut |preview| {
                    asked |= matches!(preview, RestorePreview::Question);
                    Ok(answer)
                },
                &AtomicBool::new(false),
                |_| Ok(room()),
                observe_process,
                &mut |_| {
                    assert!(answer, "a refusal must not publish");
                    Ok(())
                },
            );
            if answer {
                result.expect("matching discovery entries are accepted through recovery");
            } else {
                result.expect_err("decline or conflicting discovery mapping");
            }
            assert_eq!(asked, conflict.is_none());
            for (path, _) in files {
                assert_eq!(
                    fs::metadata(path)
                        .expect("fixture metadata")
                        .accessed()
                        .expect("access time"),
                    atime
                );
            }
        }
    }

    #[test]
    fn archive_import_refuses_workspace_alias_with_both_names() {
        let fixture = Fixture::with_task(false, true);
        let workspaces = fixture.project.join(STATE).join("workspaces");
        private_directory(&workspaces);
        private_directory(&workspaces.join("tsk_case"));
        let error = fixture
            .session()
            .import_with(
                &fixture.source,
                true,
                &[],
                &mut |_| panic!("aliases refuse before disclosure"),
                &AtomicBool::new(false),
                |_| Ok(room()),
                observe_process,
                &mut |_| panic!("aliases refuse before publication"),
            )
            .expect_err("the workspace aliases the task");
        assert_eq!(error.exit_code(), 2, "{error}");
        for text in ["workspace_alias", "tsk_Case", "tsk_case"] {
            assert!(error.to_string().contains(text), "{error}");
        }
        assert!(!fixture.home.join("projects").exists());
    }

    #[test]
    fn archive_task_catalogue_checks_its_byte_bound_and_typed_ids() {
        let db = Connection::open_in_memory().expect("fixture database");
        db.execute_batch(
            "CREATE TABLE tasks(id TEXT);
            CREATE INDEX tasks_id_ascii_case ON tasks(id COLLATE NOCASE);
            INSERT INTO tasks VALUES ('abc'),('def');",
        )
        .expect("fixture catalogue");
        assert_eq!(
            read_tasks(&db, 13).expect("exact JSON array size"),
            ["abc", "def"]
        );
        assert!(
            read_tasks(&db, 12)
                .expect_err("one byte short")
                .to_string()
                .contains("record bound")
        );
        db.execute_batch("UPDATE tasks SET id='ABC' WHERE id='def';")
            .expect("fixture alias");
        let error = read_tasks(&db, 13).expect_err("folded collision");
        assert_eq!(error.exit_code(), 2);
        for text in ["id_alias", "abc", "ABC"] {
            assert!(error.to_string().contains(text), "{error}");
        }
        db.execute_batch("UPDATE tasks SET id='../outside';")
            .expect("fixture invalid ID");
        assert_eq!(
            read_tasks(&db, 64)
                .expect_err("invalid task ID")
                .exit_code(),
            2
        );
        db.execute_batch("DROP INDEX tasks_id_ascii_case;")
            .expect("remove the fixture index");
        let error = read_tasks(&db, 64).expect_err("the case index is missing");
        assert_eq!(error.exit_code(), 2, "{error}");
        assert!(error.to_string().contains("lacks the index"), "{error}");
    }

    #[test]
    fn archive_process_scan_rejects_pre_form_schema_before_reading_runs() {
        let db = Connection::open_in_memory().expect("fixture database");
        db.execute_batch("PRAGMA user_version=3")
            .expect("old fixture schema version");
        let error = check_processes(&db, &BTreeSet::new(), &mut |_| panic!("old schema"))
            .expect_err("schema must be checked before reading runs");
        assert!(
            error
                .to_string()
                .contains("run records of schema version 3"),
            "{error}"
        );
    }

    #[test]
    fn archive_import_keeps_the_backup_when_marker_publication_loses_its_sync() {
        for abandon in [false, true] {
            let fixture = Fixture::new(false);
            let standing = fixture.data.join(marker::NAME);
            let source = fs::read(&fixture.source).expect("the source archive");
            let error = fixture
                .session()
                .import_with(
                    &fixture.source,
                    true,
                    &[],
                    &mut |_| Ok(false),
                    &AtomicBool::new(false),
                    |_| Ok(room()),
                    |_| panic!("there is no recorded PID"),
                    &mut |step| {
                        if matches!(step, swap::Step::Sync(_)) && standing.exists() {
                            return Err(io::Error::other("synthetic marker sync failure"));
                        }
                        Ok(())
                    },
                )
                .expect_err("the marker rename was visible before the sync failed");
            assert!(
                error.to_string().contains("synthetic marker sync failure"),
                "{error}"
            );
            assert!(standing.is_file());
            assert!(
                fixture
                    .data
                    .join(SCRATCH)
                    .join(INPUT)
                    .join("orch.db")
                    .is_file()
            );
            assert!(!fixture.project.join(".orch-project").exists());
            if abandon {
                let data = archive::abandon::abandon(
                    &fixture.data,
                    &fixture.holder,
                    &fixture.home,
                    &fixture.project,
                )
                .expect("abandon the marked import")
                .expect("the marker was read");
                assert!(!data.database_path().exists());
                assert_eq!(
                    fs::read(fixture.data.join("repos/canary")).expect("replaced bytes"),
                    b"replaced repository bytes"
                );
                assert!(!fixture.project.join(".orch-project").exists());
            } else {
                let resumed = archive::resume::resume(
                    &fixture.data,
                    &fixture.holder,
                    &fixture.home,
                    &fixture.project,
                )
                .expect("admit continuation")
                .expect("the marker was read");
                let data = archive::complete(resumed, &fixture.home, &fixture.project)
                    .expect("complete discovery");
                assert!(data.database_path().exists());
                assert_eq!(
                    fs::read(fixture.project.join(".orch-project")).expect("publish the pointer"),
                    b"p\n"
                );
            }
            assert!(!standing.exists());
            assert!(!fixture.data.join(SCRATCH).exists());
            assert_eq!(fs::read(&fixture.source).expect("the same archive"), source);
        }
    }
}
