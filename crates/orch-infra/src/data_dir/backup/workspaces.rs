//! R117, R78 and the fifth point of AP14: which names in a project's
//! `.orchestry/workspaces/` the tasks of a restored backup would own, listed
//! before the owner agrees.
//!
//! The owner ruled for option one: a backup is trusted as this project's own
//! state, so a name that is a restored task's id byte for byte is that task's
//! workspace. Nothing shows who wrote a backup. The remaining risk is that a
//! backup made elsewhere names a folder that already stands here, which the
//! task's next run then enters and its cleanup removes. The list is what lets
//! the owner see that before agreeing.
//!
//! Nothing calls this: no restore is built and no command is connected. These
//! functions only read names, so every refusal leaves the project as it was.
//! The restore that connects them still owes:
//!
//! - Database: take the task ids from the backup's verified database, and
//!   refuse a backup whose database lacks R117's unique index before this.
//! - Call [`confirm_restore`] with R117's other checks, before staging writes
//!   anything, and change nothing unless it returns `Ok`.
//! - CLI: `show` prints the trust statement, the risk above and every name,
//!   together with R78's identities and tokens and D-1's held finishes, so that
//!   one confirmation covers all of them. [`Consent::Flag`] is `--yes`;
//!   [`Consent::Typed`] is offered only where there is a terminal to type at.
//! - R118 still decides at every later use of a workspace.
use super::super::confined::{ConfinedDir, ConfinedError};
use std::collections::BTreeMap;
use std::io;

/// Where the task ids come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Source {
    Backup,
    /// An export carries no workspace, so it owns none that already stands.
    Export,
}

/// How the owner can agree to a restore (R78).
pub(super) enum Consent<'a> {
    /// `--yes`.
    Flag,
    /// A terminal: true only when the owner typed the confirmation.
    Typed(&'a mut dyn FnMut() -> io::Result<bool>),
    /// Neither a terminal nor `--yes`.
    Missing,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum Refusal {
    #[error("not a task id: {0:?}")]
    InvalidId(String),
    #[error("id_alias: the task ids {0} and {1} differ only in ASCII case")]
    IdAlias(String, String),
    #[error("workspace_alias: the task {task} may not own workspaces/{entry}")]
    WorkspaceAlias { task: String, entry: String },
    #[error("workspaces/ could not be listed: {0}")]
    Listing(#[from] ConfinedError),
    #[error("the list could not be shown or the answer read: {0}")]
    Answer(#[from] io::Error),
    #[error("the restore was not confirmed")]
    Declined,
    #[error("no terminal to confirm at: --yes is needed")]
    NoTerminal,
}

impl Refusal {
    /// The exit status where the spec gives one (R78; R117 as the import has
    /// it). The command that connects this chooses the others.
    pub(super) fn exit_code(&self) -> Option<i32> {
        match self {
            Self::InvalidId(_)
            | Self::IdAlias(..)
            | Self::WorkspaceAlias { .. }
            | Self::NoTerminal => Some(2),
            Self::Listing(_) | Self::Answer(_) | Self::Declined => None,
        }
    }
}

/// R106: one name of `A-Z a-z 0-9 . _ -` other than `.` and `..`. A backup made
/// elsewhere can hold anything, and these names are shown in a terminal.
fn is_task_id(id: &str) -> bool {
    !matches!(id, "" | "." | "..")
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// The names in `orchestry/workspaces/` that the tasks would own, in byte
/// order. The directory is listed for its names alone: no entry is opened,
/// entered or changed, and a name that matches no task is left out.
///
/// R117's fold key (`A` to `Z` read as `a` to `z`) is only ever compared. Two
/// ids of one key are refused, and so is a name with a task's key that the task
/// may not own: for a backup any spelling but the id itself, for an export any.
pub(super) fn owned_workspaces(
    orchestry: &ConfinedDir,
    source: Source,
    task_ids: &[String],
) -> Result<Vec<String>, Refusal> {
    let mut tasks = BTreeMap::new();
    for id in task_ids {
        if !is_task_id(id) {
            return Err(Refusal::InvalidId(id.clone()));
        }
        if let Some(first) = tasks.insert(id.to_ascii_lowercase(), id) {
            return Err(Refusal::IdAlias(first.clone(), id.clone()));
        }
    }
    let names = match orchestry.open_dir("workspaces") {
        Ok(dir) => dir.list()?,
        Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(e.into()),
    };
    let mut owned = Vec::new();
    for name in &names {
        // A name that is not UTF-8 has no ASCII id's fold key.
        let Some(name) = name.to_str() else { continue };
        let Some(&id) = tasks.get(&name.to_ascii_lowercase()) else {
            continue;
        };
        if source == Source::Export || name != id {
            return Err(Refusal::WorkspaceAlias {
                task: id.clone(),
                entry: name.to_owned(),
            });
        }
        owned.push(id.clone());
    }
    Ok(owned)
}

/// List what a restore of a backup would adopt, then ask. `show` is called with
/// the whole list, empty included, before any consent is read, `--yes` too.
pub(super) fn confirm_restore(
    orchestry: &ConfinedDir,
    task_ids: &[String],
    show: &mut dyn FnMut(&[String]) -> io::Result<()>,
    consent: Consent<'_>,
) -> Result<Vec<String>, Refusal> {
    let owned = owned_workspaces(orchestry, Source::Backup, task_ids)?;
    show(&owned)?;
    match consent {
        Consent::Flag => Ok(owned),
        Consent::Typed(typed) => {
            if typed()? {
                Ok(owned)
            } else {
                Err(Refusal::Declined)
            }
        }
        Consent::Missing => Err(Refusal::NoTerminal),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::ffi::OsStr;
    use std::fs;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
    use std::path::{Path, PathBuf};

    /// A synthetic project: `.orchestry/` and, beside it, a directory that no
    /// call may reach.
    struct Project {
        temp: tempfile::TempDir,
        orchestry: ConfinedDir,
    }

    impl Project {
        fn new() -> Self {
            let temp = tempfile::tempdir().unwrap();
            fs::create_dir_all(temp.path().join(".orchestry/workspaces")).unwrap();
            fs::create_dir(temp.path().join("outside")).unwrap();
            fs::write(temp.path().join("outside/canary"), b"outside").unwrap();
            let orchestry = ConfinedDir::open(&temp.path().join(".orchestry")).unwrap();
            Self { temp, orchestry }
        }

        fn workspaces(&self) -> PathBuf {
            self.temp.path().join(".orchestry/workspaces")
        }

        /// A workspace that nobody but root can open or enter, with a canary.
        fn sealed(&self, name: &str) {
            let dir = self.workspaces().join(name);
            fs::create_dir(&dir).unwrap();
            fs::write(dir.join("canary"), name).unwrap();
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o000)).unwrap();
        }

        fn unseal(&self, name: &str) {
            let dir = self.workspaces().join(name);
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
            assert_eq!(fs::read(dir.join("canary")).unwrap(), name.as_bytes());
        }

        /// Everything about every entry that a change would move. Sealed
        /// directories are recorded and not entered.
        fn snapshot(&self) -> Vec<String> {
            fn walk(dir: &Path, out: &mut Vec<String>) {
                let mut paths: Vec<_> = fs::read_dir(dir)
                    .unwrap()
                    .map(|entry| entry.unwrap().path())
                    .collect();
                paths.sort();
                for path in paths {
                    let m = fs::symlink_metadata(&path).unwrap();
                    let body = if m.is_file() {
                        fs::read(&path).unwrap()
                    } else if m.is_symlink() {
                        fs::read_link(&path)
                            .unwrap()
                            .into_os_string()
                            .into_encoded_bytes()
                    } else {
                        Vec::new()
                    };
                    out.push(format!(
                        "{path:?} {} {:o} {} {}.{} {}.{} {body:?}",
                        m.ino(),
                        m.mode(),
                        m.nlink(),
                        m.mtime(),
                        m.mtime_nsec(),
                        m.ctime(),
                        m.ctime_nsec(),
                    ));
                    if m.is_dir() && m.mode() & 0o777 != 0 {
                        walk(&path, out);
                    }
                }
            }
            let mut out = Vec::new();
            walk(self.temp.path(), &mut out);
            out
        }
    }

    fn ids(names: &[&str]) -> Vec<String> {
        names.iter().map(|&name| name.to_owned()).collect()
    }

    /// One restore attempt, with what it did in order: `show <names>`, `ask`.
    fn attempt(
        project: &Project,
        task_ids: &[&str],
        answer: Option<io::Result<bool>>,
        yes: bool,
    ) -> (Result<Vec<String>, Refusal>, Vec<String>) {
        let steps = RefCell::new(Vec::new());
        let mut answer = answer;
        let mut ask = || {
            steps.borrow_mut().push("ask".to_owned());
            answer.take().expect("asked once")
        };
        let consent = if yes {
            Consent::Flag
        } else {
            Consent::Typed(&mut ask)
        };
        let result = confirm_restore(
            &project.orchestry,
            &ids(task_ids),
            &mut |names| {
                steps.borrow_mut().push(format!("show {}", names.join(" ")));
                Ok(())
            },
            consent,
        );
        (result, steps.into_inner())
    }

    #[test]
    fn restore_lists_the_workspaces_it_adopts_and_needs_confirmation() {
        let project = Project::new();
        project.sealed("tsk_b");
        project.sealed("tsk_a");
        project.sealed("tsk_gone");
        fs::write(project.workspaces().join("notes.txt"), b"kept").unwrap();
        project
            .orchestry
            .open_dir("workspaces")
            .unwrap()
            .create_file(OsStr::from_bytes(b"\xff"))
            .unwrap();
        let before = project.snapshot();
        let tasks = ["tsk_b", "tsk_a", "tsk_without_a_workspace"];
        let listed = ids(&["tsk_a", "tsk_b"]);

        let (result, steps) = attempt(&project, &tasks, None, true);
        assert_eq!(result.unwrap(), listed);
        assert_eq!(steps, ["show tsk_a tsk_b"]);

        let (result, steps) = attempt(&project, &tasks, Some(Ok(true)), false);
        assert_eq!(result.unwrap(), listed);
        assert_eq!(steps, ["show tsk_a tsk_b", "ask"]);

        let (result, steps) = attempt(&project, &tasks, Some(Ok(false)), false);
        assert!(matches!(result, Err(Refusal::Declined)));
        assert_eq!(steps, ["show tsk_a tsk_b", "ask"]);

        let unread = io::Error::other("synthetic");
        let (result, _) = attempt(&project, &tasks, Some(Err(unread)), false);
        assert!(matches!(result, Err(Refusal::Answer(_))));

        let mut shown = Vec::new();
        let result = confirm_restore(
            &project.orchestry,
            &ids(&tasks),
            &mut |names| {
                shown = names.to_vec();
                Ok(())
            },
            Consent::Missing,
        );
        let refusal = result.unwrap_err();
        assert!(matches!(refusal, Refusal::NoTerminal));
        assert_eq!(refusal.exit_code(), Some(2));
        assert_eq!(shown, listed);

        assert_eq!(project.snapshot(), before);
        for name in ["tsk_a", "tsk_b", "tsk_gone"] {
            project.unseal(name);
        }
    }

    #[test]
    fn restore_lists_exact_mixed_case_names_in_byte_order_and_refuses_an_alias() {
        let project = Project::new();
        let tasks = ["tsk_zEbra", "tsk_alpha", "tsk_Beta"];
        for name in tasks {
            fs::create_dir(project.workspaces().join(name)).unwrap();
        }

        let (result, steps) = attempt(&project, &tasks, Some(Ok(true)), false);
        assert_eq!(
            result.unwrap(),
            ids(&["tsk_Beta", "tsk_alpha", "tsk_zEbra"])
        );
        assert_eq!(steps, ["show tsk_Beta tsk_alpha tsk_zEbra", "ask"]);

        fs::remove_dir(project.workspaces().join("tsk_Beta")).unwrap();
        fs::create_dir(project.workspaces().join("tsk_beta")).unwrap();
        let (result, steps) = attempt(&project, &tasks, Some(Ok(true)), false);
        let refusal = result.unwrap_err();
        assert_eq!(refusal.exit_code(), Some(2));
        assert!(matches!(
            refusal,
            Refusal::WorkspaceAlias { task, entry } if task == "tsk_Beta" && entry == "tsk_beta"
        ));
        assert!(steps.is_empty(), "{steps:?}");
    }

    #[test]
    fn a_list_that_cannot_be_shown_is_never_confirmed() {
        let project = Project::new();
        project.sealed("tsk_a");
        let before = project.snapshot();
        let mut asked = false;
        let mut ask = || {
            asked = true;
            Ok(true)
        };
        for consent in [Consent::Flag, Consent::Typed(&mut ask)] {
            let result = confirm_restore(
                &project.orchestry,
                &ids(&["tsk_a"]),
                &mut |_| Err(io::ErrorKind::BrokenPipe.into()),
                consent,
            );
            assert!(matches!(result, Err(Refusal::Answer(_))));
        }
        assert!(!asked);
        assert_eq!(project.snapshot(), before);
        project.unseal("tsk_a");
    }

    // Two names that differ only in case need a filesystem that tells them apart.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_case_alias_is_refused_before_consent_even_beside_the_exact_name() {
        for present in [&["tsk_Case"][..], &["tsk_case", "tsk_Case"], &["TSK_CASE"]] {
            let project = Project::new();
            for name in present {
                project.sealed(name);
            }
            let before = project.snapshot();
            for yes in [true, false] {
                let (result, steps) = attempt(&project, &["tsk_case"], Some(Ok(true)), yes);
                let refusal = result.unwrap_err();
                assert_eq!(refusal.exit_code(), Some(2));
                let Refusal::WorkspaceAlias { task, entry } = refusal else {
                    panic!("{present:?}: {refusal}");
                };
                assert_eq!(task, "tsk_case");
                assert!(present.contains(&entry.as_str()) && entry != task);
                assert!(steps.is_empty(), "{steps:?}");
            }
            assert_eq!(project.snapshot(), before);
            for name in present {
                project.unseal(name);
            }
        }
    }

    #[test]
    fn two_task_ids_of_one_fold_key_are_refused_before_consent() {
        for pair in [["tsk_Case", "tsk_case"], ["tsk_a", "tsk_a"]] {
            let project = Project::new();
            let before = project.snapshot();
            let (result, steps) = attempt(&project, &pair, None, true);
            let refusal = result.unwrap_err();
            assert_eq!(refusal.exit_code(), Some(2));
            let Refusal::IdAlias(first, second) = refusal else {
                panic!("{pair:?}: {refusal}");
            };
            assert_eq!([first.as_str(), second.as_str()], pair);
            assert!(steps.is_empty());
            assert!(matches!(
                owned_workspaces(&project.orchestry, Source::Export, &ids(&pair)),
                Err(Refusal::IdAlias(..))
            ));
            assert_eq!(project.snapshot(), before);
        }
    }

    #[test]
    fn an_id_that_is_not_one_name_is_refused_before_consent() {
        let project = Project::new();
        let before = project.snapshot();
        for bad in [
            "",
            ".",
            "..",
            "../outside",
            "a/b",
            "a\\b",
            "a\0b",
            "é",
            "a\x1b[2J",
        ] {
            let (result, steps) = attempt(&project, &["tsk_a", bad], None, true);
            let refusal = result.unwrap_err();
            assert!(matches!(refusal, Refusal::InvalidId(_)), "{bad:?}");
            assert_eq!(refusal.exit_code(), Some(2));
            assert!(!refusal.to_string().contains('\x1b'));
            assert!(steps.is_empty());
        }
        assert_eq!(project.snapshot(), before);
    }

    #[test]
    fn an_export_owns_no_directory_that_already_stands() {
        for present in ["tsk_case", "tsk_Case"] {
            let project = Project::new();
            project.sealed(present);
            let before = project.snapshot();
            let result = owned_workspaces(&project.orchestry, Source::Export, &ids(&["tsk_case"]));
            assert!(
                matches!(result, Err(Refusal::WorkspaceAlias { ref entry, .. }) if entry == present),
                "{present}"
            );
            assert_eq!(project.snapshot(), before);
            project.unseal(present);
        }
        let project = Project::new();
        project.sealed("tsk_gone");
        let before = project.snapshot();
        let owned = owned_workspaces(&project.orchestry, Source::Export, &ids(&["tsk_case"]));
        assert!(owned.unwrap().is_empty());
        assert_eq!(project.snapshot(), before);
        project.unseal("tsk_gone");
    }

    #[test]
    fn a_link_at_a_tasks_name_is_listed_and_not_followed() {
        let project = Project::new();
        symlink("../../outside", project.workspaces().join("tsk_a")).unwrap();
        let before = project.snapshot();
        let (result, _) = attempt(&project, &["tsk_a"], None, true);
        assert_eq!(result.unwrap(), ids(&["tsk_a"]));
        assert_eq!(project.snapshot(), before);
    }

    #[test]
    fn a_missing_workspaces_directory_owns_nothing_and_is_not_made() {
        let project = Project::new();
        fs::remove_dir(project.workspaces()).unwrap();
        let before = project.snapshot();
        let (result, steps) = attempt(&project, &["tsk_a"], Some(Ok(true)), false);
        assert!(result.unwrap().is_empty());
        assert_eq!(steps, ["show ", "ask"]);
        assert_eq!(project.snapshot(), before);
    }

    #[test]
    fn a_workspaces_entry_that_cannot_be_listed_refuses_before_consent() {
        for link in [false, true] {
            let project = Project::new();
            fs::remove_dir(project.workspaces()).unwrap();
            if link {
                symlink("../outside", project.workspaces()).unwrap();
            } else {
                fs::write(project.workspaces(), b"not a directory").unwrap();
            }
            let before = project.snapshot();
            let (result, steps) = attempt(&project, &["tsk_a"], None, true);
            assert!(matches!(result, Err(Refusal::Listing(_))), "link {link}");
            assert!(steps.is_empty());
            assert_eq!(project.snapshot(), before);
        }
    }
}
