//! What an archive import's recovery reads before it may go on: the marker and
//! the layout, then the recovery record and everything that the record and the
//! marker bind (R113 and R115 at the R138 boundary). Nothing calls it. It writes
//! nothing, and passing permits no change.
use super::{
    Command, LayoutRead, read_layout,
    record::{self, BootId, Expected, Identity, Place, Record},
    retained,
};
use crate::{
    data_dir::{
        DataDir,
        confined::{ConfinedDir, ConfinedError, FileAccess},
        paths::parse_record_path,
    },
    sqlite::{
        Result,
        restore::{
            layout::MemberState,
            marker::archive::{ArchiveDirection, ArchiveMarker},
            recover::{Route, refused},
        },
    },
};
use nix::{
    errno::Errno,
    fcntl::AtFlags,
    sys::stat::{SFlag, fstat, fstatat},
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    ffi::OsStr,
    io::{self, Read},
    path::Path,
};

/// The name of the pointer in the project directory.
pub(super) const POINTER: &str = ".orch-project";

/// The name of the project's record below `<data home>/projects`.
pub(super) fn record_name(project_id: &str) -> String {
    format!("{:x}", Sha256::digest(project_id.as_bytes()))
}

/// What the project record holds: the canonical data directory and a newline.
pub(super) fn record_mapping(data_dir: &str) -> Result<String> {
    let mapping = format!("{data_dir}\n");
    parse_record_path(mapping.as_bytes()).map_err(refused)?;
    Ok(mapping)
}

/// What the pointer holds: the project id and a newline.
pub(super) fn pointer_mapping(project_id: &str) -> String {
    format!("{project_id}\n")
}

/// What the owner's own input selects, under the data directory lock. Nothing is
/// opened at a path that the marker or the record holds.
pub(in crate::sqlite::restore) struct Selection<'a> {
    pub(in crate::sqlite::restore) data: &'a DataDir,
    pub(in crate::sqlite::restore) data_home: &'a Path,
    pub(in crate::sqlite::restore) project_dir: &'a Path,
}

/// Current facts about the destination, compared exactly within one run.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Observed {
    pub(super) data_dir: Place,
    pub(super) project_dir: Place,
    pub(super) data_home: Place,
    /// None during confirmation if the parent does not exist yet.
    pub(super) projects: Option<Identity>,
    pub(super) project_record: Found,
    pub(super) pointer: Found,
    pub(super) adoptions: BTreeMap<String, Identity>,
}

#[derive(Debug)]
pub(in crate::sqlite::restore) struct Verified {
    pub(in crate::sqlite::restore) layout: LayoutRead,
    pub(in crate::sqlite::restore) record: Record,
    pub(super) observed: Observed,
    pub(super) scratch: ConfinedDir,
    /// The discovery entries that drifted. Only `--abandon` before the discovery
    /// transition passes with any, and it leaves them as they are.
    pub(in crate::sqlite::restore) drift: Vec<&'static str>,
}

/// None means nothing has the standing marker's name. Every other refusal is the
/// same for both commands, the drift of the two discovery entries apart.
pub(in crate::sqlite::restore) fn verify(
    selection: &Selection<'_>,
    command: Command,
) -> Result<Option<Verified>> {
    verify_with_boot(selection, command, BootId::current)
}

pub(super) fn verify_with_boot(
    selection: &Selection<'_>,
    command: Command,
    boot: impl FnOnce() -> Result<BootId>,
) -> Result<Option<Verified>> {
    Ok(verify_with_manifest(selection, command, boot)?.map(|(verified, _)| verified))
}

pub(super) fn verify_with_manifest(
    selection: &Selection<'_>,
    command: Command,
    boot: impl FnOnce() -> Result<BootId>,
) -> Result<Option<(Verified, retained::Manifest)>> {
    let root = selection.data.root();
    let Some(layout) = read_layout(root, command)? else {
        return Ok(None);
    };
    let marker = &layout.marker;
    let (scratch, record) = record::read(root)?;
    if record.project_id != marker.project_id() {
        return Err(refused("the recovery record names another project"));
    }
    if record.archive_sha256 != marker.archive_sha256() {
        return Err(refused("the recovery record names another archive"));
    }
    let same_boot = boot()? == record.boot_id;
    // Validate even a prospective mapping, independently of RD-4.
    let mapping = record_mapping(&record.data_dir.path)?;
    let (project, home, projects) = destination(selection, &record, same_boot)?;
    let manifest = retained::verify_input(&scratch, marker)?;
    installed(root, marker, &layout.route)?;
    if layout.route == Route::FinalCheck {
        retained::verify_swap_directories(|_| Ok(root), marker, &manifest)?;
    }
    let actual = adoptions(&project, &record.task_ids)?;
    if actual.len() != record.adoptions.len()
        || actual.iter().any(|(name, current)| {
            !record
                .adoptions
                .get(name)
                .is_some_and(|confirmed| current.matches_confirmation(*confirmed, same_boot))
        })
    {
        return Err(refused(
            "the workspace adoptions are not the confirmed ones",
        ));
    }
    let project_record = found(
        &projects,
        &record_name(&record.project_id),
        mapping.as_bytes(),
    )?;
    let pointer = found(
        &project,
        POINTER,
        pointer_mapping(&record.project_id).as_bytes(),
    )?;
    let drift = discovery(root, &record, marker, same_boot, &project_record, &pointer)?;
    // Under `discovery` the layout read has already refused `--abandon`.
    if !drift.is_empty() && command != Command::Abandon {
        return Err(refused(format_args!(
            "the discovery entries drifted: {}",
            drift.join(", ")
        )));
    }
    // The paths were compared when opening the descriptors. Refresh only the
    // identities of the held directories and the entries checked above.
    let current = |recorded: &Place, dir: &ConfinedDir| -> Result<Place> {
        Ok(Place {
            path: recorded.path.clone(),
            identity: identity(dir)?,
        })
    };
    let observed = Observed {
        data_dir: current(&record.data_dir, root)?,
        project_dir: current(&record.project_dir, &project)?,
        data_home: current(&record.data_home, &home)?,
        projects: Some(identity(&projects)?),
        project_record,
        pointer,
        adoptions: actual,
    };
    Ok(Some((
        Verified {
            layout,
            observed,
            scratch,
            record,
            drift,
        },
        manifest,
    )))
}

/// Hold the selected directories to what was confirmed.
fn destination(
    selection: &Selection<'_>,
    record: &Record,
    same_boot: bool,
) -> Result<(ConfinedDir, ConfinedDir, ConfinedDir)> {
    const DATA: &str = "data directory";
    // The locked directory, and what its path now names.
    let database = selection.data.database_path();
    let data = database.parent().ok_or_else(|| not_recorded(DATA))?;
    let named = recorded(data, &record.data_dir, DATA, same_boot)?;
    if identity(selection.data.root())? != identity(&named)? {
        return Err(not_recorded(DATA));
    }
    let project = recorded(
        selection.project_dir,
        &record.project_dir,
        "project directory",
        same_boot,
    )?;
    let home = recorded(
        selection.data_home,
        &record.data_home,
        "data home",
        same_boot,
    )?;
    private(&home, "data home")?;
    let projects = home.open_dir("projects")?;
    if !identity(&projects)?.matches_confirmation(record.projects, same_boot) {
        return Err(not_recorded("record parent"));
    }
    private(&projects, "record parent")?;
    Ok((project, home, projects))
}

fn recorded(selected: &Path, place: &Place, what: &str, same_boot: bool) -> Result<ConfinedDir> {
    let path = selected.canonicalize()?;
    let dir = ConfinedDir::open(&path)?;
    if path.to_str() != Some(place.path.as_str())
        || !identity(&dir)?.matches_confirmation(place.identity, same_boot)
    {
        return Err(not_recorded(what));
    }
    Ok(dir)
}

fn not_recorded(what: &str) -> crate::sqlite::SqliteError {
    refused(format_args!("the {what} is not the recorded one"))
}

pub(super) fn identity(dir: &ConfinedDir) -> Result<Identity> {
    Ok(Identity::of(&fstat(dir).map_err(io::Error::from)?))
}

pub(super) fn private(dir: &ConfinedDir, what: &str) -> Result<()> {
    let stat = fstat(dir).map_err(io::Error::from)?;
    if stat.st_uid != nix::unistd::geteuid().as_raw() || stat.st_mode & 0o077 != 0 {
        return Err(refused(format_args!("the {what} is not private")));
    }
    Ok(())
}

/// The installed database and generation, where the layout has them installed.
fn installed(root: &ConfinedDir, marker: &ArchiveMarker, route: &Route) -> Result<()> {
    let (database, generation) = match route {
        Route::FinalCheck => (true, true),
        Route::MoveForward(states) | Route::TurnBack(states) | Route::MoveBack(states) => (
            states[0] == MemberState::Installed,
            states[6] == MemberState::Installed,
        ),
        Route::CleanUpBack => (false, false),
    };
    if database && retained::hash_member_database(root)? != marker.common().database_sha256 {
        return Err(refused("the installed database is not the staged one"));
    }
    if generation && retained::read_member_generation(root)? != marker.common().generation {
        return Err(refused("the installed generation is not the marker's"));
    }
    Ok(())
}

/// R117's rule as the confirmation applied it, written again because
/// `data_dir::backup` keeps its walk to itself. Names are listed and looked at,
/// never entered.
pub(super) fn adoptions(
    project: &ConfinedDir,
    task_ids: &[String],
) -> Result<BTreeMap<String, Identity>> {
    let mut tasks = BTreeMap::new();
    for id in task_ids {
        if tasks.insert(id.to_ascii_lowercase(), id).is_some() {
            return Err(refused("two task ids differ only in ASCII case"));
        }
    }
    let mut adopted = BTreeMap::new();
    let Some(orchestry) = existing(project.open_dir(".orchestry"))? else {
        return Ok(adopted);
    };
    let Some(workspaces) = existing(orchestry.open_dir("workspaces"))? else {
        return Ok(adopted);
    };
    for name in workspaces.list()? {
        // A name that is not UTF-8 has no ASCII id's fold key.
        let Some(name) = name.to_str() else { continue };
        let Some(&id) = tasks.get(&name.to_ascii_lowercase()) else {
            continue;
        };
        if name != id {
            return Err(refused(format_args!(
                "the workspace {name:?} aliases a task id"
            )));
        }
        let stat =
            fstatat(&workspaces, name, AtFlags::AT_SYMLINK_NOFOLLOW).map_err(io::Error::from)?;
        adopted.insert(name.to_owned(), Identity::of(&stat));
    }
    Ok(adopted)
}

pub(super) fn existing(
    dir: std::result::Result<ConfinedDir, ConfinedError>,
) -> Result<Option<ConfinedDir>> {
    match dir {
        Ok(dir) => Ok(Some(dir)),
        Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// What stands at one discovery name.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::sqlite::restore) enum Found {
    Absent,
    /// One regular file with one link and exactly the expected mapping.
    Mapping {
        identity: Identity,
        mode: nix::libc::mode_t,
    },
    Other,
}

impl Found {
    pub(super) fn mapping_identity(&self) -> Option<Identity> {
        match self {
            Self::Mapping { identity, .. } => Some(*identity),
            Self::Absent | Self::Other => None,
        }
    }
}

pub(in crate::sqlite::restore) fn found(
    parent: &ConfinedDir,
    name: &str,
    mapping: &[u8],
) -> Result<Found> {
    let stat = match fstatat(parent, OsStr::new(name), AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(stat) => stat,
        Err(Errno::ENOENT) => return Ok(Found::Absent),
        Err(error) => return Err(io::Error::from(error).into()),
    };
    if SFlag::from_bits_truncate(stat.st_mode) != SFlag::S_IFREG || stat.st_nlink != 1 {
        return Ok(Found::Other);
    }
    let file = parent.open_file(name, FileAccess::Untrusted)?;
    let stat = fstat(&file).map_err(io::Error::from)?;
    crate::data_dir::paths::preserve_access_time(&file).map_err(refused)?;
    let mut bytes = Vec::new();
    (&file)
        .take(mapping.len() as u64 + 1)
        .read_to_end(&mut bytes)?;
    let named =
        fstatat(parent, OsStr::new(name), AtFlags::AT_SYMLINK_NOFOLLOW).map_err(io::Error::from)?;
    if SFlag::from_bits_truncate(named.st_mode) != SFlag::S_IFREG
        || named.st_nlink != 1
        || Identity::of(&named) != Identity::of(&stat)
    {
        return Err(refused(format_args!(
            "discovery entry {name:?} changed while read"
        )));
    }
    Ok(if bytes == mapping {
        Found::Mapping {
            identity: Identity::of(&stat),
            mode: stat.st_mode & 0o7777,
        }
    } else {
        Found::Other
    })
}

/// Which of the two discovery names holds what this import may not find there.
fn discovery(
    root: &ConfinedDir,
    record: &Record,
    marker: &ArchiveMarker,
    same_boot: bool,
    project_record: &Found,
    pointer: &Found,
) -> Result<Vec<&'static str>> {
    let publishing = marker.direction() == ArchiveDirection::Discovery;
    // Staging is removed only once both entries stand and are synced.
    let may_be_absent =
        !publishing || root.has_entry(OsStr::new(&marker.common().staging_directory()))?;
    let permitted =
        |expected: Expected, stands: &Found, written: nix::libc::mode_t| match (expected, stands) {
            (Expected::Absent | Expected::Staged(_), Found::Absent) => may_be_absent,
            (Expected::Present(confirmed), Found::Mapping { identity, .. }) => {
                identity.matches_confirmation(confirmed, same_boot)
            }
            // This import writes neither entry before the discovery transition.
            (Expected::Staged(staged), Found::Mapping { identity, mode }) => {
                publishing && identity.matches_confirmation(staged, same_boot) && *mode == written
            }
            _ => false,
        };

    let mut drift = Vec::new();
    if !permitted(record.project_record, project_record, 0o600) {
        drift.push("project record");
    }
    // The record is published and its parent synced before the pointer.
    let pointer_first = matches!(record.pointer, Expected::Staged(_))
        && matches!(project_record, Found::Absent)
        && !matches!(pointer, Found::Absent);
    if pointer_first || !permitted(record.pointer, pointer, 0o644) {
        drift.push("project pointer");
    }
    Ok(drift)
}
