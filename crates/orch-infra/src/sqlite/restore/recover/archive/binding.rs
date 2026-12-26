//! What an archive import's recovery reads before it may go on: the marker and
//! the layout, then the recovery record and everything that the record and the
//! marker bind (R113 and R115 at the R138 boundary). Nothing calls it. It writes
//! nothing, and passing permits no change.
use super::{
    Command, LayoutRead, read_layout,
    record::{self, Expected, Identity, Place, Record},
};
use crate::{
    blob::BlobHash,
    data_dir::{
        DataDir,
        backup::restore::manifest::{
            self, Limits,
            admission::{MAX_ARCHIVE_FILES, MAX_ARCHIVE_MANIFEST_BYTES},
        },
        confined::{ConfinedDir, ConfinedError, FileAccess},
    },
    sqlite::{
        Result,
        restore::{
            hash_database,
            layout::MemberState,
            marker::archive::{ArchiveDirection, ArchiveMarker},
            read_generation,
            recover::{Route, refused, scratch},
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

/// What the owner's own input selects, under the data directory lock. Nothing is
/// opened at a path that the marker or the record holds.
pub(in crate::sqlite::restore) struct Selection<'a> {
    pub(in crate::sqlite::restore) data: &'a DataDir,
    pub(in crate::sqlite::restore) data_home: &'a Path,
    pub(in crate::sqlite::restore) project_dir: &'a Path,
}

#[derive(Debug)]
pub(in crate::sqlite::restore) struct Verified {
    pub(in crate::sqlite::restore) layout: LayoutRead,
    pub(in crate::sqlite::restore) record: Record,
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
    let (project, projects) = destination(selection, &record)?;
    retained_input(&scratch, marker)?;
    installed(root, marker, &layout.route)?;
    if adoptions(&project, &record.task_ids)? != record.adoptions {
        return Err(refused(
            "the workspace adoptions are not the confirmed ones",
        ));
    }
    let drift = discovery(root, &project, &projects, &record, marker)?;
    // Under `discovery` the layout read has already refused `--abandon`.
    if !drift.is_empty() && command != Command::Abandon {
        return Err(refused(format_args!(
            "the discovery entries drifted: {}",
            drift.join(", ")
        )));
    }
    Ok(Some(Verified {
        layout,
        record,
        drift,
    }))
}

/// Hold what is selected to what was confirmed, and give the two parents of the
/// discovery entries: the project directory and the record's.
fn destination(selection: &Selection<'_>, record: &Record) -> Result<(ConfinedDir, ConfinedDir)> {
    const DATA: &str = "data directory";
    // The locked directory, and what its path now names.
    let database = selection.data.database_path();
    let data = database.parent().ok_or_else(|| not_recorded(DATA))?;
    recorded(data, &record.data_dir, DATA)?;
    if identity(selection.data.root())? != record.data_dir.identity {
        return Err(not_recorded(DATA));
    }
    let project = recorded(
        selection.project_dir,
        &record.project_dir,
        "project directory",
    )?;
    let home = recorded(selection.data_home, &record.data_home, "data home")?;
    private(&home, "data home")?;
    let projects = home.open_dir("projects")?;
    if identity(&projects)? != record.projects {
        return Err(not_recorded("record parent"));
    }
    private(&projects, "record parent")?;
    Ok((project, projects))
}

fn recorded(selected: &Path, place: &Place, what: &str) -> Result<ConfinedDir> {
    let path = selected.canonicalize()?;
    let dir = ConfinedDir::open(&path)?;
    if path.to_str() != Some(place.path.as_str()) || identity(&dir)? != place.identity {
        return Err(not_recorded(what));
    }
    Ok(dir)
}

fn not_recorded(what: &str) -> crate::sqlite::SqliteError {
    refused(format_args!("the {what} is not the recorded one"))
}

fn identity(dir: &ConfinedDir) -> Result<Identity> {
    Ok(Identity::of(&fstat(dir).map_err(io::Error::from)?))
}

fn private(dir: &ConfinedDir, what: &str) -> Result<()> {
    let stat = fstat(dir).map_err(io::Error::from)?;
    if stat.st_uid != nix::unistd::geteuid().as_raw() || stat.st_mode & 0o077 != 0 {
        return Err(refused(format_args!("the {what} is not private")));
    }
    Ok(())
}

/// The marker's manifest digest binds the retained manifest, and the manifest
/// binds every other file of the input.
fn retained_input(scratch_dir: &ConfinedDir, marker: &ArchiveMarker) -> Result<()> {
    let input = scratch(scratch_dir, record::INPUT)?
        .ok_or_else(|| refused("the retained input is missing"))?;
    let mut bytes = Vec::new();
    input
        .open_file_no_mount("manifest.json", FileAccess::Untrusted)?
        .take(MAX_ARCHIVE_MANIFEST_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    if BlobHash::of(&bytes).to_string() != marker.common().manifest_sha256 {
        return Err(refused("the retained input's manifest is not the marker's"));
    }
    // No longer than what was just matched.
    let limits = Limits {
        bytes: bytes.len() as u64,
        files: MAX_ARCHIVE_FILES,
    };
    drop(bytes);
    manifest::read(&input, limits).map_err(|error| {
        refused(format_args!(
            "the retained input does not match its manifest: {error}"
        ))
    })?;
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
    if database && hash_database(root)? != marker.common().database_sha256 {
        return Err(refused("the installed database is not the staged one"));
    }
    if generation && read_generation(root)? != marker.common().generation {
        return Err(refused("the installed generation is not the marker's"));
    }
    Ok(())
}

/// R117's rule as the confirmation applied it, written again because
/// `data_dir::backup` keeps its walk to itself. Names are listed and looked at,
/// never entered.
fn adoptions(project: &ConfinedDir, task_ids: &[String]) -> Result<BTreeMap<String, Identity>> {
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

fn existing(dir: std::result::Result<ConfinedDir, ConfinedError>) -> Result<Option<ConfinedDir>> {
    match dir {
        Ok(dir) => Ok(Some(dir)),
        Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// What stands at one discovery name.
enum Found {
    Absent,
    /// One regular file with one link and exactly the expected mapping.
    Mapping {
        identity: Identity,
        mode: nix::libc::mode_t,
    },
    Other,
}

fn found(parent: &ConfinedDir, name: &str, mapping: &[u8]) -> Result<Found> {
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
    let mut bytes = Vec::new();
    file.take(mapping.len() as u64 + 1)
        .read_to_end(&mut bytes)?;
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
    project: &ConfinedDir,
    projects: &ConfinedDir,
    record: &Record,
    marker: &ArchiveMarker,
) -> Result<Vec<&'static str>> {
    let publishing = marker.direction() == ArchiveDirection::Discovery;
    // Staging is removed only once both entries stand and are synced.
    let may_be_absent =
        !publishing || root.has_entry(OsStr::new(&marker.common().staging_directory()))?;
    let permitted =
        |expected: Expected, stands: &Found, written: nix::libc::mode_t| match (expected, stands) {
            (Expected::Absent | Expected::Staged(_), Found::Absent) => may_be_absent,
            (Expected::Present(confirmed), Found::Mapping { identity, .. }) => {
                *identity == confirmed
            }
            // This import writes neither entry before the discovery transition.
            (Expected::Staged(staged), Found::Mapping { identity, mode }) => {
                publishing && *identity == staged && *mode == written
            }
            _ => false,
        };

    let record_name = format!("{:x}", Sha256::digest(record.project_id.as_bytes()));
    let mapping = format!("{}\n", record.data_dir.path);
    let project_record = found(projects, &record_name, mapping.as_bytes())?;
    let mapping = format!("{}\n", record.project_id);
    let pointer = found(project, ".orch-project", mapping.as_bytes())?;

    let mut drift = Vec::new();
    if !permitted(record.project_record, &project_record, 0o600) {
        drift.push("project record");
    }
    // The record is published and its parent synced before the pointer.
    let pointer_first = matches!(record.pointer, Expected::Staged(_))
        && matches!(project_record, Found::Absent)
        && !matches!(pointer, Found::Absent);
    if pointer_first || !permitted(record.pointer, &pointer, 0o644) {
        drift.push("project pointer");
    }
    Ok(drift)
}
