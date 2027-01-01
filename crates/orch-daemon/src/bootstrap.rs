//! Offline project creation. The serving lifecycle never calls this module.
use crate::DaemonError;
use orch_core::error::{Error, Result};
use orch_domain::{WorkspaceMode, default_agents, default_config};
use orch_infra::storage::Paths;
use orch_infra::storage::fs_utils::{
    atomic_write, ensure_dir, owner_only, path_exists, write_yaml_with_mode,
};
use std::path::{Path, PathBuf};

#[cfg(all(test, target_os = "linux"))]
mod creation;

/// The combined default prompt template, from WP-3's
/// `orch_infra::template`.
///
/// WP-0b carried its own byte-exact copy while WP-3 was building in parallel;
/// that copy is gone now the real module has landed, because two sources of
/// truth for a prompt input is exactly the kind of drift that is
/// expensive. Verified byte-identical before the switch.
fn default_prompt_template() -> String {
    orch_infra::template::default_prompt_template()
}

/// `.orchestry/.gitignore` before the daemon's block.
const GITIGNORE_LEGACY: &str = "\
# Runtime state
state.json
*.lock

# Logs and runs
runs/
logs/

# Agent workspaces
workspaces/
";

/// `.orchestry/.gitignore`: the legacy entries, then the daemon's runtime
/// files from the one list `orch daemon start` also ensures (spec R2), so a
/// fresh project needs no append.
fn gitignore() -> String {
    let mut content = format!("{GITIGNORE_LEGACY}\n{}\n", crate::RUNTIME_GITIGNORE_HEADER);
    for entry in crate::RUNTIME_GITIGNORE_ENTRIES {
        content.push_str(entry);
        content.push('\n');
    }
    content
}

/// `.orchestry/workspace-exclude` — the rsync exclude list for `isolated`
/// mode.
const WORKSPACE_EXCLUDE: &str = "\
.orchestry
node_modules
.env
.env.*
dist
build
.next
__pycache__
*.pyc
.venv
";

/// Options of `orch init`, the only project-creation path. Mirrors the CLI's
/// existing `InitArgs`.
#[derive(Debug, Clone, Default)]
pub struct InitOptions {
    pub project_root: PathBuf,
    /// `--name`.
    pub name: Option<String>,
    /// `--adapter`.
    pub adapter: Option<String>,
    /// `--prompt-mode`; omitted writes `normal`.
    pub prompt_mode: Option<orch_domain::PromptMode>,
    /// Both stdout and stdin are a TTY (gates the multi-adapter prompt in the
    /// CLI; the daemon API itself never prompts).
    pub interactive: bool,
}

/// What [`initialize`] did, so the CLI can print the start hint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InitOutcome {
    /// Re-run on an initialized project: nothing was overwritten.
    pub already_initialized: bool,
    pub adapter: String,
}

/// Init-only existence query; no stores or daemon are opened.
pub async fn is_initialized(project_root: &Path) -> bool {
    path_exists(&Paths::new(project_root).root()).await
}

/// Create the project before any daemon exists, without starting one.
pub async fn initialize(options: InitOptions) -> std::result::Result<InitOutcome, DaemonError> {
    initialize_project(options).await.map_err(DaemonError::from)
}

/// Initialize a native project offline, with path and scanner ownership left to the client.
#[cfg(target_os = "linux")]
pub async fn initialize_offline(
    options: InitOptions,
    data_home: PathBuf,
    data_dir: Option<PathBuf>,
    agent_context: bool,
    scan_legacy: fn(std::os::fd::BorrowedFd<'_>, &Path) -> std::result::Result<bool, String>,
) -> std::result::Result<orch_infra::data_dir::Initialized, DaemonError> {
    initialize_offline_with_git(
        options,
        data_home,
        data_dir,
        agent_context,
        scan_legacy,
        "git".into(),
    )
    .await
}

#[cfg(target_os = "linux")]
async fn initialize_offline_with_git(
    options: InitOptions,
    data_home: PathBuf,
    data_dir: Option<PathBuf>,
    agent_context: bool,
    scan_legacy: fn(std::os::fd::BorrowedFd<'_>, &Path) -> std::result::Result<bool, String>,
    git_binary: PathBuf,
) -> std::result::Result<orch_infra::data_dir::Initialized, DaemonError> {
    use orch_infra::data_dir::{
        DataDirError, Holder, InitError, InitSettings, LockKind, confined::ConfinedError,
        init_with_settings,
    };
    use orch_proto::error::{ErrorBody, ErrorCode, Execution, exit};

    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || {
        let holder = Holder {
            kind: LockKind::Import,
            pid: std::process::id(),
            started_at: orch_core::clock::Clock::now_iso(&orch_infra::clock::SystemClock),
            binary_version: env!("CARGO_PKG_VERSION").into(),
            executable: "orch init".into(),
        };
        init_with_settings(
            &options.project_root,
            &data_home,
            data_dir.as_deref(),
            agent_context,
            &holder,
            scan_legacy,
            &InitSettings {
                name: options.name.as_deref(),
                adapter: options.adapter.as_deref().unwrap_or("claude"),
                prompt_mode: options.prompt_mode.unwrap_or_default(),
                prepare_workspace: &|project, root| {
                    Ok(runtime.block_on(prepare_offline_workspace(project, root, &git_binary)))
                },
                gitignore: &gitignore(),
                workspace_exclude: WORKSPACE_EXCLUDE,
            },
        )
        .map_err(|error| {
            let code = match &error {
                InitError::Location(DataDirError::Confined(
                    ConfinedError::InvalidName(_)
                    | ConfinedError::Symlink(_)
                    | ConfinedError::WrongType(_)
                    | ConfinedError::HardLink(_),
                )) => ErrorCode::InvalidArguments,
                InitError::Location(location) => match location.exit_code() {
                    exit::INVALID_ARGUMENTS => ErrorCode::InvalidArguments,
                    exit::LOCK_CONFLICT => ErrorCode::LockConflict,
                    _ => ErrorCode::General,
                },
                InitError::LegacyState => ErrorCode::NotInitialized,
                InitError::Database(_) => ErrorCode::General,
            };
            DaemonError::Operation(Box::new(ErrorBody::new(
                code,
                &error.to_string(),
                Execution::Unknown,
            )))
        })
    })
    .await
    .map_err(|error| Error::other(format!("offline init worker lost: {error}")))?
}

async fn initialize_project(options: InitOptions) -> Result<InitOutcome> {
    let project_root = options.project_root.as_path();
    let paths = Paths::new(project_root);
    if is_initialized(project_root).await {
        return Ok(InitOutcome {
            already_initialized: true,
            adapter: options.adapter.unwrap_or_else(|| "claude".to_owned()),
        });
    }
    let adapter = options
        .adapter
        .clone()
        .unwrap_or_else(|| "claude".to_owned());
    // Create the private boundary before any children. An AlreadyExists race
    // is an error, never permission repair of a directory we did not create.
    tokio::fs::DirBuilder::new()
        .mode(0o700)
        .create(paths.root())
        .await
        .map_err(|err| {
            Error::io(
                format!("create {}", paths.root().display()),
                paths.root(),
                err,
            )
        })?;
    for dir in [
        paths.tasks_dir(),
        paths.agents_dir(),
        paths.goals_dir(),
        paths.runs_dir(),
        paths.templates_dir(),
        paths.logs_dir(),
    ] {
        ensure_dir(&dir).await?;
    }

    // Must happen before the config is written: without git, worktree mode is
    // unusable and the default falls back to `shared`.
    let git_binary = Path::new("git");
    let git_available = ensure_git_repo(project_root, git_binary).await;

    let mut config = default_config();
    config.project.name = options.name.clone().unwrap_or_else(|| {
        project_root
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| "my-project".to_owned())
    });
    config.defaults.agent.adapter = adapter.clone();
    config.defaults.agent.prompt_mode = options.prompt_mode.unwrap_or_default();
    if !git_available {
        config.defaults.agent.workspace_mode = WorkspaceMode::Shared;
    }

    let agents = default_agents(&adapter);

    // Owner-only, like every later write of these two files: `config.yml`
    // carries adapter commands and API-key environment names, and an agent
    // file is the role prompt an AI CLI is run with (security review C3).
    // `init` had its own write path, so routing the stores through
    // `OWNER_ONLY` left the files `init` created at the umask's 0664 — the
    // mode of the file as *first written* is the one that matters, because
    // nothing rewrites them until they are edited.
    write_yaml_with_mode(&paths.config_path(), &config, owner_only()).await?;
    atomic_write(&paths.gitignore_path(), &gitignore()).await?;
    atomic_write(&paths.workspace_exclude_path(), WORKSPACE_EXCLUDE).await?;
    atomic_write(&paths.default_template_path(), &default_prompt_template()).await?;
    for agent in &agents {
        write_yaml_with_mode(&paths.agent_path(&agent.id)?, agent, owner_only()).await?;
    }

    // Keep `.orchestry` out of the repo so worktrees do not nest recursively.
    ensure_root_gitignore(project_root).await?;

    if git_available {
        ensure_git_commit(project_root, git_binary).await;
    }

    Ok(InitOutcome {
        already_initialized: false,
        adapter,
    })
}

#[cfg(target_os = "linux")]
async fn prepare_offline_workspace(
    project: &orch_infra::data_dir::confined::ConfinedDir,
    root: &Path,
    binary: &Path,
) -> WorkspaceMode {
    use std::io::Write as _;
    use std::os::unix::ffi::OsStrExt as _;

    let available = ensure_git_repo(root, binary).await;
    if let Err(error) = ensure_offline_root_gitignore(project) {
        let _ = writeln!(
            std::io::stderr().lock(),
            "  ⚠ could not update project .gitignore: {error}"
        );
    }
    if !available {
        return WorkspaceMode::Shared;
    }
    if git(root, binary, &["rev-parse", "--verify", "HEAD"]).await {
        return WorkspaceMode::Worktree;
    }
    let own_repository = git_command(root, binary, &["rev-parse", "--show-toplevel"])
        .stderr(std::process::Stdio::null())
        .output()
        .await
        .is_ok_and(|output| {
            output.status.success()
                && output.stdout.strip_suffix(b"\n") == Some(root.as_os_str().as_bytes())
        });
    if !own_repository {
        let _ = writeln!(
            std::io::stderr().lock(),
            "  ⚠ no initial Git commit made because the repository root is outside the project; using shared workspaces"
        );
        return WorkspaceMode::Shared;
    }
    ensure_git_commit(root, binary).await;
    if git(root, binary, &["rev-parse", "--verify", "HEAD"]).await {
        return WorkspaceMode::Worktree;
    }
    let _ = writeln!(
        std::io::stderr().lock(),
        "  ⚠ no initial Git commit could be made (is user.name set?); using shared workspaces"
    );
    WorkspaceMode::Shared
}

#[cfg(target_os = "linux")]
fn ensure_offline_root_gitignore(
    root: &orch_infra::data_dir::confined::ConfinedDir,
) -> std::result::Result<(), orch_infra::data_dir::confined::ConfinedError> {
    use orch_infra::data_dir::confined::FileAccess;
    use std::io::{Read as _, Write as _};
    use std::os::unix::fs::MetadataExt as _;

    const NAME: &str = ".gitignore";
    const IGNORE: &str = "# Orchestry state\n.orchestry\n";
    // The ceiling the daemon puts on `.orchestry/.gitignore`.
    const MAX_BYTES: u64 = 64 * 1024;

    let Some(mut file) = root.open_file_if_present(NAME, FileAccess::Modify)? else {
        root.create_file(NAME)?.write_all(IGNORE.as_bytes())?;
        return Ok(());
    };
    let mut content = Vec::new();
    (&file).take(MAX_BYTES + 1).read_to_end(&mut content)?;
    if content.len() as u64 > MAX_BYTES {
        return Err(std::io::Error::other("the file is over 64 KiB and was left unchanged").into());
    }
    let content = String::from_utf8(content)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
    if !content.lines().any(|line| line.trim() == ".orchestry") {
        let named = root.open_file(NAME, FileAccess::Modify)?.metadata()?;
        let held = file.metadata()?;
        if (held.dev(), held.ino()) != (named.dev(), named.ino()) {
            return Err(std::io::Error::other("the file changed while it was read").into());
        }
        // Keep the open descriptor for the append so a changed name cannot
        // redirect the write. The read above left it at the end of the file.
        let separator = if content.ends_with('\n') { "" } else { "\n" };
        write!(file, "{separator}\n{IGNORE}")?;
    }
    Ok(())
}

/// Make sure the project is a git repository, running `git init` when it is
/// not. Returns false only when the `git` binary is unavailable.
async fn ensure_git_repo(project_root: &Path, binary: &Path) -> bool {
    if git(
        project_root,
        binary,
        &["rev-parse", "--is-inside-work-tree"],
    )
    .await
    {
        return true;
    }
    git(project_root, binary, &["init"]).await
}

/// `git worktree add` needs at least one commit, so create one if the repo has
/// none. A failure here is non-fatal: it usually means `user.name` is unset.
async fn ensure_git_commit(project_root: &Path, binary: &Path) {
    if git(project_root, binary, &["rev-parse", "HEAD"]).await {
        return;
    }
    if git(project_root, binary, &["add", "-A"]).await {
        let _ = git(
            project_root,
            binary,
            &["commit", "-m", "Initial commit", "--allow-empty"],
        )
        .await;
    }
}

async fn git(cwd: &Path, binary: &Path, args: &[&str]) -> bool {
    git_command(cwd, binary, args)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .await
        .is_ok_and(|status| status.success())
}

fn git_command(cwd: &Path, binary: &Path, args: &[&str]) -> tokio::process::Command {
    let mut command = tokio::process::Command::new(binary);
    // Repository-local overrides belong to the caller's Git invocation, not
    // the project being initialized. Keep normal config/identity discovery
    // and let Git resolve existing repositories and linked worktrees from cwd.
    for variable in [
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_CONFIG",
        "GIT_CONFIG_PARAMETERS",
        "GIT_CONFIG_COUNT",
        "GIT_OBJECT_DIRECTORY",
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_IMPLICIT_WORK_TREE",
        "GIT_GRAFT_FILE",
        "GIT_INDEX_FILE",
        "GIT_NO_REPLACE_OBJECTS",
        "GIT_REPLACE_REF_BASE",
        "GIT_PREFIX",
        "GIT_SHALLOW_FILE",
        "GIT_COMMON_DIR",
        "GIT_NAMESPACE",
    ] {
        command.env_remove(variable);
    }
    command
        .args(args)
        .current_dir(cwd)
        .stdin(std::process::Stdio::null());
    command
}

/// Append `.orchestry` to the project's root `.gitignore`, creating the file
/// when it does not exist.
async fn ensure_root_gitignore(project_root: &Path) -> Result<()> {
    let path = project_root.join(".gitignore");
    match tokio::fs::read_to_string(&path).await {
        Ok(content) => {
            if content.lines().any(|line| line.trim() == ".orchestry") {
                return Ok(());
            }
            let separator = if content.ends_with('\n') { "" } else { "\n" };
            let appended = format!("{content}{separator}\n# Orchestry state\n.orchestry\n");
            // A whole-file write keeps the atomic-write discipline.
            atomic_write(&path, &appended).await
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            atomic_write(&path, "# Orchestry state\n.orchestry\n").await
        }
        Err(err) => Err(Error::io(format!("read {}", path.display()), &path, err)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_infra::storage::fs_utils::clear_ensured_dirs;

    #[cfg(target_os = "linux")]
    mod offline {
        use super::*;
        use orch_infra::data_dir::{DataDir, Holder, LockKind};
        use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
        use std::fs;
        use std::os::unix::fs::PermissionsExt;

        struct Project {
            sandbox: tempfile::TempDir,
            root: PathBuf,
            git: PathBuf,
        }

        impl Project {
            fn new() -> Self {
                // Private from creation: the sandbox holds an executable wrapper.
                let sandbox = tempfile::Builder::new()
                    .permissions(fs::Permissions::from_mode(0o700))
                    .tempdir()
                    .expect("create an isolated init sandbox");
                let root = sandbox.path().join("project");
                fs::create_dir(&root).expect("create the project");
                let git = sandbox.path().join("fixture-git");
                fs::write(
                    &git,
                    "#!/bin/sh\nexec git -c user.name=Fixture -c user.email=fixture@example.invalid -c commit.gpgSign=false \"$@\"\n",
                )
                .expect("write a Git wrapper with an invented identity");
                fs::set_permissions(&git, fs::Permissions::from_mode(0o700))
                    .expect("make the Git wrapper executable");
                Self { sandbox, root, git }
            }

            async fn run_git(&self, args: &[&str]) -> std::process::Output {
                git_command(&self.root, &self.git, args)
                    .output()
                    .await
                    .expect("run Git in the invented project")
            }

            async fn init(
                &self,
            ) -> std::result::Result<orch_infra::data_dir::Initialized, DaemonError> {
                self.init_at(self.sandbox.path().join("data-home"), None)
                    .await
            }

            async fn init_at(
                &self,
                home: PathBuf,
                data: Option<PathBuf>,
            ) -> std::result::Result<orch_infra::data_dir::Initialized, DaemonError> {
                initialize_offline_with_git(
                    InitOptions {
                        project_root: self.root.clone(),
                        ..InitOptions::default()
                    },
                    home,
                    data,
                    false,
                    |_, _| Ok(false),
                    self.git.clone(),
                )
                .await
            }

            fn assert_no_git_side_effects(&self) {
                assert!(!self.root.join(".git").exists());
                assert!(!self.root.join(".gitignore").exists());
            }
        }

        fn assert_seeded(init: &orch_infra::data_dir::Initialized, mode: WorkspaceMode) {
            let directory = DataDir::acquire_for_start(
                &init.data_dir,
                &Holder {
                    kind: LockKind::Import,
                    pid: std::process::id(),
                    started_at: "2026-01-01T00:00:00Z".into(),
                    binary_version: "fixture".into(),
                    executable: "fixture".into(),
                },
            )
            .expect("lock the initialized fixture for readback");
            let db = open_connection(&directory, ConnectionRole::Reader, Synchronous::Normal)
                .expect("read the initialized database");
            let stored: String = db
                .query_row(
                    "SELECT value FROM project_config WHERE key = 'defaults.agent.workspace_mode'",
                    [],
                    |row| row.get(0),
                )
                .expect("read stored workspace mode");
            assert_eq!(
                serde_json::from_str::<WorkspaceMode>(&stored).expect("decode workspace mode"),
                mode,
            );
            let adapter: String = db
                .query_row(
                    "SELECT adapter FROM agents WHERE id = 'agt_creator'",
                    [],
                    |row| row.get(0),
                )
                .expect("read the default creator agent");
            assert_eq!(adapter, "claude");
        }

        #[tokio::test]
        async fn a_new_project_gets_a_repository_and_an_initial_commit() {
            let project = Project::new();
            let created = project.init().await.expect("initialize the project");
            assert!(created.created);
            assert_seeded(&created, WorkspaceMode::Worktree);
            let tree = project.run_git(&["ls-tree", "--name-only", "HEAD"]).await;
            assert!(tree.status.success());
            assert_eq!(tree.stdout, b".gitignore\n");
            let ignored = project
                .run_git(&["check-ignore", ".orchestry/workspaces"])
                .await;
            assert!(ignored.status.success());
        }

        #[tokio::test]
        async fn an_unborn_repository_gets_its_first_commit() {
            let project = Project::new();
            assert!(project.run_git(&["init"]).await.status.success());
            assert!(
                !project
                    .run_git(&["rev-parse", "--verify", "HEAD"])
                    .await
                    .status
                    .success()
            );
            fs::write(project.root.join("hello"), "hello\n").expect("write an authored file");
            let created = project
                .init()
                .await
                .expect("initialize the unborn repository");
            assert_seeded(&created, WorkspaceMode::Worktree);
            let tree = project.run_git(&["ls-tree", "--name-only", "HEAD"]).await;
            assert!(tree.status.success());
            assert_eq!(tree.stdout, b".gitignore\nhello\n");
        }

        #[tokio::test]
        async fn offline_init_leaves_a_root_ignore_link_and_target_untouched() {
            let project = Project::new();
            let target = project.sandbox.path().join("outside-ignore");
            fs::write(&target, "invented outside contents\n").expect("write the target");
            let ignore = project.root.join(".gitignore");
            std::os::unix::fs::symlink(&target, &ignore).expect("link the root ignore");

            let created = project
                .init()
                .await
                .expect("initialize despite the root ignore link");
            assert!(created.created);
            assert_eq!(fs::read_link(ignore).expect("the link survives"), target);
            assert_eq!(
                fs::read_to_string(target).expect("read the untouched target"),
                "invented outside contents\n"
            );
        }

        #[tokio::test]
        async fn offline_init_stays_retryable_after_a_root_ignore_error() {
            let project = Project::new();
            fs::write(project.root.join(".gitignore"), [0xff]).expect("write invalid UTF-8");

            let created = project
                .init()
                .await
                .expect("ignore the unreadable file during init");
            assert!(created.created);
            assert_eq!(
                fs::read(project.root.join(".gitignore")).expect("read the original bytes"),
                [0xff]
            );
            let repeated = project
                .init()
                .await
                .expect("the repeat finds a completed project");
            assert!(!repeated.created);
            assert_eq!(repeated.project_id, created.project_id);
        }

        /// An invented root ignore without the entry, `length` bytes long.
        fn ignore_of(length: u64) -> Vec<u8> {
            let mut content = vec![b'#'; usize::try_from(length).expect("a small length")];
            content[usize::try_from(length).expect("a small length") - 1] = b'\n';
            content
        }

        #[tokio::test]
        async fn offline_init_appends_to_a_root_ignore_at_the_read_ceiling() {
            let project = Project::new();
            let ignore = project.root.join(".gitignore");
            let original = ignore_of(64 * 1024);
            fs::write(&ignore, &original).expect("write a root ignore at the ceiling");

            let created = project.init().await.expect("initialize the project");
            assert!(created.created);
            let mut expected = original;
            expected.extend_from_slice(b"\n# Orchestry state\n.orchestry\n");
            assert_eq!(fs::read(ignore).expect("read the root ignore"), expected);
        }

        #[tokio::test]
        async fn offline_init_leaves_a_root_ignore_over_the_read_ceiling_whole() {
            let project = Project::new();
            let ignore = project.root.join(".gitignore");
            let original = ignore_of(64 * 1024 + 1);
            fs::write(&ignore, &original).expect("write a root ignore over the ceiling");

            let created = project
                .init()
                .await
                .expect("initialize despite the oversized root ignore");
            assert!(created.created);
            assert_eq!(fs::read(&ignore).expect("read the root ignore"), original);
            assert_eq!(
                fs::read_to_string(project.root.join(".orch-project")).expect("read the pointer"),
                format!("{}\n", created.project_id),
            );
            assert_seeded(&created, WorkspaceMode::Worktree);
            let repeated = project
                .init()
                .await
                .expect("the repeat finds a completed project");
            assert!(!repeated.created);
            assert_eq!(repeated.project_id, created.project_id);
            assert_eq!(fs::read(ignore).expect("read the root ignore"), original);
        }

        #[tokio::test]
        async fn offline_init_leaves_a_hard_linked_root_ignore_untouched() {
            let project = Project::new();
            let target = project.sandbox.path().join("outside-ignore");
            fs::write(&target, "invented outside contents\n").expect("write the target");
            fs::hard_link(&target, project.root.join(".gitignore")).expect("link the root ignore");

            let created = project
                .init()
                .await
                .expect("initialize despite the second link");
            assert!(created.created);
            assert_eq!(
                fs::read_to_string(target).expect("read the untouched target"),
                "invented outside contents\n"
            );
        }

        #[tokio::test]
        async fn root_ignore_access_stays_in_the_admitted_project_directory() {
            let project = Project::new();
            assert!(project.run_git(&["init"]).await.status.success());
            // Replace the project's name after admission and before the ignore
            // access, at the first Git call of the workspace preparation.
            fs::write(
                &project.git,
                "#!/bin/sh\nif [ \"$2\" = --is-inside-work-tree ]; then\n\
                 mv ../project ../admitted && mkdir ../project &&\n\
                 printf 'invented outside canary\\n' > ../project/.gitignore\nfi\n\
                 exec git \"$@\"\n",
            )
            .expect("make Git replace the project name");

            let error = project
                .init()
                .await
                .expect_err("refuse the replaced project directory");
            assert!(error.to_string().contains("changed during init"), "{error}");
            let admitted = project.sandbox.path().join("admitted");
            assert_eq!(
                fs::read_to_string(project.root.join(".gitignore")).expect("read the canary"),
                "invented outside canary\n"
            );
            assert_eq!(
                fs::read_to_string(admitted.join(".gitignore")).expect("read the admitted ignore"),
                "# Orchestry state\n.orchestry\n"
            );
            assert!(!project.root.join(".git").exists());
            assert!(!project.root.join(".orch-project").exists());
            assert!(!admitted.join(".orch-project").exists());
            let staged = git_command(&admitted, Path::new("git"), &["ls-files", "--cached"])
                .output()
                .await
                .expect("read the admitted index");
            assert!(staged.status.success());
            assert!(staged.stdout.is_empty());
        }

        #[test]
        fn the_fixture_sandbox_is_private() {
            let project = Project::new();
            let mode = fs::metadata(project.sandbox.path())
                .expect("read the sandbox mode")
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o700);
        }

        #[tokio::test]
        async fn offline_init_leaves_an_enclosing_unborn_repository_unstaged() {
            let project = Project::new();
            assert!(
                project
                    .run_git(&["-C", "..", "init"])
                    .await
                    .status
                    .success()
            );
            fs::write(project.sandbox.path().join("outside"), "outside\n")
                .expect("write the invented enclosing file");
            fs::write(project.root.join("inside"), "inside\n")
                .expect("write the invented project file");

            let created = project.init().await.expect("initialize the nested project");
            assert_seeded(&created, WorkspaceMode::Shared);
            let staged = project.run_git(&["-C", "..", "ls-files", "--cached"]).await;
            assert!(staged.status.success());
            assert!(staged.stdout.is_empty());
            assert!(
                !project
                    .run_git(&["-C", "..", "rev-parse", "--verify", "HEAD"])
                    .await
                    .status
                    .success()
            );
        }

        #[tokio::test]
        async fn existing_head_and_index_are_untouched_by_init() {
            let project = Project::new();
            assert!(project.run_git(&["init"]).await.status.success());
            assert!(
                project
                    .run_git(&["commit", "--allow-empty", "-m", "Seed"])
                    .await
                    .status
                    .success()
            );
            let head = project.run_git(&["rev-parse", "--verify", "HEAD"]).await;
            fs::write(project.root.join("untracked"), "content\n")
                .expect("write an untracked file");
            let created = project
                .init()
                .await
                .expect("initialize the existing repository");
            assert_seeded(&created, WorkspaceMode::Worktree);
            assert_eq!(
                project
                    .run_git(&["rev-parse", "--verify", "HEAD"])
                    .await
                    .stdout,
                head.stdout
            );
            let staged = project.run_git(&["diff", "--cached", "--name-only"]).await;
            assert!(staged.status.success());
            assert!(staged.stdout.is_empty());
        }

        #[tokio::test]
        async fn missing_git_stores_shared_mode_and_still_writes_root_ignore() {
            let mut project = Project::new();
            project.git = project.sandbox.path().join("missing-git");
            let created = project.init().await.expect("initialize without Git");
            assert_seeded(&created, WorkspaceMode::Shared);
            assert!(!project.root.join(".git").exists());
            assert_eq!(
                fs::read_to_string(project.root.join(".gitignore")).expect("read the root ignore"),
                "# Orchestry state\n.orchestry\n",
            );
        }

        #[tokio::test]
        async fn offline_init_without_a_first_commit_uses_shared_workspaces() {
            let project = Project::new();
            fs::write(
                &project.git,
                "#!/bin/sh\n[ \"$1\" = commit ] && exit 1\nexec git \"$@\"\n",
            )
            .expect("make only the commit command fail");
            let created = project
                .init()
                .await
                .expect("tolerate the failed first commit");
            assert!(created.created);
            assert!(
                !project
                    .run_git(&["rev-parse", "--verify", "HEAD"])
                    .await
                    .status
                    .success()
            );
            assert!(project.root.join(".gitignore").is_file());
            assert_seeded(&created, WorkspaceMode::Shared);
        }

        #[tokio::test]
        async fn refused_pointer_record_and_foreign_database_leave_git_untouched() {
            use sha2::{Digest, Sha256};
            use std::os::unix::fs::DirBuilderExt;

            let project = Project::new();
            let pointer = project.root.join(".orch-project");
            fs::write(&pointer, "another-project\n").expect("write a conflicting pointer");
            let error = project
                .init()
                .await
                .expect_err("refuse a conflicting pointer");
            assert!(
                error.to_string().contains("does not name this project"),
                "{error}"
            );
            project.assert_no_git_side_effects();
            fs::remove_file(pointer).expect("remove the invented pointer");

            let home = project.sandbox.path().join("data-home");
            fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(home.join("projects"))
                .expect("create a private record directory");
            let id = orch_infra::data_dir::paths::default_name_from_canonical(&project.root);
            let record = home
                .join("projects")
                .join(format!("{:x}", Sha256::digest(id.as_bytes())));
            fs::write(&record, "relative\n").expect("write a malformed record");
            fs::set_permissions(&record, fs::Permissions::from_mode(0o600))
                .expect("set the record's private mode");
            let error = project.init().await.expect_err("refuse a malformed record");
            assert!(
                error.to_string().contains("must name an absolute path"),
                "{error}"
            );
            project.assert_no_git_side_effects();
            fs::remove_file(record).expect("remove the malformed fixture record");

            let other = Project::new();
            let owned = other
                .init()
                .await
                .expect("create another project's database");
            let error = project
                .init_at(home, Some(owned.data_dir))
                .await
                .expect_err("refuse another project's database");
            assert!(
                error.to_string().contains("holds another project"),
                "{error}"
            );
            project.assert_no_git_side_effects();
        }
    }

    async fn init(root: &Path, args: InitOptions) -> InitOutcome {
        clear_ensured_dirs();
        initialize(InitOptions {
            project_root: root.to_path_buf(),
            ..args
        })
        .await
        .unwrap()
    }

    fn shell_args() -> InitOptions {
        InitOptions {
            name: Some("proj".into()),
            adapter: Some("shell".into()),
            prompt_mode: None,
            interactive: false,
            project_root: Default::default(),
        }
    }

    #[tokio::test]
    async fn new_state_is_private_and_existing_uninitialized_state_is_untouched() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        assert!(!init(temp.path(), shell_args()).await.already_initialized);
        assert_eq!(
            std::fs::metadata(temp.path().join(".orchestry"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );

        let existing = tempfile::tempdir().unwrap();
        let state = existing.path().join(".orchestry");
        std::fs::create_dir(&state).unwrap();
        std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o775)).unwrap();
        assert!(
            init(existing.path(), shell_args())
                .await
                .already_initialized
        );
        assert_eq!(
            std::fs::metadata(&state).unwrap().permissions().mode() & 0o777,
            0o775
        );
        assert_eq!(std::fs::read_dir(state).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn creates_exactly_the_documented_files() {
        let temp = tempfile::tempdir().unwrap();
        init(temp.path(), shell_args()).await;
        let paths = Paths::new(temp.path());

        // `init` creates only these.
        for path in [
            paths.config_path(),
            paths.gitignore_path(),
            paths.workspace_exclude_path(),
            paths.default_template_path(),
        ] {
            assert!(path_exists(&path).await, "missing {}", path.display());
        }
        // And deliberately no index files.
        assert!(!path_exists(&paths.tasks_dir().join("_index.json")).await);
        assert!(!path_exists(&paths.agents_dir().join("_index.json")).await);
        assert!(!path_exists(&paths.state_path()).await);

        // The directories exist but are empty.
        for dir in [
            paths.tasks_dir(),
            paths.goals_dir(),
            paths.runs_dir(),
            paths.logs_dir(),
        ] {
            assert!(path_exists(&dir).await, "missing {}", dir.display());
        }
    }

    #[tokio::test]
    async fn shell_gets_no_bootstrap_agent_and_other_adapters_do() {
        let temp = tempfile::tempdir().unwrap();
        init(temp.path(), shell_args()).await;
        let paths = Paths::new(temp.path());
        assert!(!path_exists(&paths.agent_path("agt_creator").unwrap()).await);

        let temp = tempfile::tempdir().unwrap();
        init(
            temp.path(),
            InitOptions {
                name: Some("p".into()),
                adapter: Some("claude".into()),
                prompt_mode: None,
                interactive: false,
                project_root: Default::default(),
            },
        )
        .await;
        let paths = Paths::new(temp.path());
        assert!(path_exists(&paths.agent_path("agt_creator").unwrap()).await);

        // Security review C3: the *first* write is the one that matters.
        // These two files are created by `init`'s own path, not by the stores,
        // so routing the stores through OWNER_ONLY was not enough — the review
        // found both at 0664 after a fresh init.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for path in [
                paths.config_path(),
                paths.agent_path("agt_creator").unwrap(),
            ] {
                let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
                assert_eq!(
                    mode,
                    0o600,
                    "{} is {mode:o}, not owner-only",
                    path.display()
                );
            }
        }
    }

    #[tokio::test]
    async fn the_bootstrap_agent_file_keeps_its_role_byte_exact() {
        let temp = tempfile::tempdir().unwrap();
        init(
            temp.path(),
            InitOptions {
                name: Some("p".into()),
                adapter: Some("claude".into()),
                prompt_mode: None,
                interactive: false,
                project_root: Default::default(),
            },
        )
        .await;
        let paths = Paths::new(temp.path());

        let agent: orch_domain::Agent =
            orch_infra::storage::fs_utils::read_yaml(&paths.agent_path("agt_creator").unwrap())
                .await
                .unwrap()
                .unwrap();
        assert_eq!(agent.role.as_deref(), Some(orch_domain::AGENT_CREATOR_ROLE));
        // 300000 here, not the 600000 project default.
        assert_eq!(agent.config.stall_timeout_ms, Some(300_000));
        assert_eq!(
            agent.config.model.as_deref(),
            Some(orch_domain::default_model_for_adapter("claude"))
        );
    }

    #[tokio::test]
    async fn the_config_records_the_chosen_adapter_and_project_name() {
        let temp = tempfile::tempdir().unwrap();
        init(
            temp.path(),
            InitOptions {
                name: Some("proj".into()),
                adapter: Some("codex".into()),
                prompt_mode: None,
                interactive: false,
                project_root: Default::default(),
            },
        )
        .await;

        let content = tokio::fs::read_to_string(Paths::new(temp.path()).config_path())
            .await
            .unwrap();
        assert!(content.contains("name: proj"), "{content}");
        assert!(content.contains("adapter: codex"), "{content}");
    }

    #[tokio::test]
    async fn the_config_records_the_prompt_mode_and_defaults_to_normal() {
        for (mode, expected) in [
            (None, "prompt_mode: normal"),
            (Some(orch_domain::PromptMode::Eco), "prompt_mode: eco"),
        ] {
            let temp = tempfile::tempdir().unwrap();
            init(
                temp.path(),
                InitOptions {
                    prompt_mode: mode,
                    ..shell_args()
                },
            )
            .await;
            let content = tokio::fs::read_to_string(Paths::new(temp.path()).config_path())
                .await
                .unwrap();
            assert!(content.contains(expected), "{content}");
        }
    }

    #[tokio::test]
    async fn the_project_name_defaults_to_the_directory_name() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("my-dir");
        std::fs::create_dir_all(&root).unwrap();
        init(
            &root,
            InitOptions {
                name: None,
                adapter: Some("shell".into()),
                prompt_mode: None,
                interactive: false,
                project_root: Default::default(),
            },
        )
        .await;

        let content = tokio::fs::read_to_string(Paths::new(&root).config_path())
            .await
            .unwrap();
        assert!(content.contains("name: my-dir"), "{content}");
    }

    #[tokio::test]
    async fn the_static_files_are_byte_exact() {
        let temp = tempfile::tempdir().unwrap();
        init(temp.path(), shell_args()).await;
        let paths = Paths::new(temp.path());

        assert_eq!(
            tokio::fs::read_to_string(paths.gitignore_path())
                .await
                .unwrap(),
            "# Runtime state\nstate.json\n*.lock\n\n# Logs and runs\nruns/\nlogs/\n\n# Agent workspaces\nworkspaces/\n\n# Daemon runtime\nrun/\ndaemon.json\ndaemon.log\ndaemon.log.1\n"
        );
        assert_eq!(
            tokio::fs::read_to_string(paths.workspace_exclude_path())
                .await
                .unwrap(),
            ".orchestry\nnode_modules\n.env\n.env.*\ndist\nbuild\n.next\n__pycache__\n*.pyc\n.venv\n"
        );
        assert_eq!(
            tokio::fs::read_to_string(paths.default_template_path())
                .await
                .unwrap(),
            default_prompt_template()
        );
        // The prompt template is a prompt input, so its size is pinned.
        assert_eq!(default_prompt_template().len(), 5113);
    }

    #[tokio::test]
    async fn a_fresh_init_ignores_the_daemon_runtime_files() {
        let temp = tempfile::tempdir().unwrap();
        init(temp.path(), shell_args()).await;
        let content = tokio::fs::read_to_string(Paths::new(temp.path()).gitignore_path())
            .await
            .unwrap();
        for entry in ["run/", "daemon.json", "daemon.log", "daemon.log.1"] {
            assert_eq!(
                content.lines().filter(|line| *line == entry).count(),
                1,
                "{entry} in {content}"
            );
        }
        // Nothing for the daemon's first start to append.
        assert_eq!(crate::ensure_runtime_gitignore(temp.path()), Ok(0));
    }

    #[tokio::test]
    async fn re_running_init_warns_and_changes_nothing() {
        let temp = tempfile::tempdir().unwrap();
        init(temp.path(), shell_args()).await;
        let before = tokio::fs::read_to_string(Paths::new(temp.path()).config_path())
            .await
            .unwrap();

        let outcome = init(
            temp.path(),
            InitOptions {
                name: Some("different".into()),
                adapter: Some("codex".into()),
                prompt_mode: None,
                interactive: false,
                project_root: Default::default(),
            },
        )
        .await;
        assert!(outcome.already_initialized);
        assert_eq!(
            tokio::fs::read_to_string(Paths::new(temp.path()).config_path())
                .await
                .unwrap(),
            before
        );
    }

    #[tokio::test]
    async fn the_root_gitignore_gains_the_orchestry_entry_exactly_once() {
        let temp = tempfile::tempdir().unwrap();
        let gitignore = temp.path().join(".gitignore");
        tokio::fs::write(&gitignore, "target\n").await.unwrap();
        init(temp.path(), shell_args()).await;

        let content = tokio::fs::read_to_string(&gitignore).await.unwrap();
        assert_eq!(content, "target\n\n# Orchestry state\n.orchestry\n");

        // A second init is a no-op, so the entry is not duplicated.
        init(temp.path(), shell_args()).await;
        assert_eq!(content.matches(".orchestry").count(), 1);
    }

    #[tokio::test]
    async fn a_root_gitignore_without_a_trailing_newline_gets_one() {
        let temp = tempfile::tempdir().unwrap();
        let gitignore = temp.path().join(".gitignore");
        tokio::fs::write(&gitignore, "target").await.unwrap();
        clear_ensured_dirs();
        ensure_root_gitignore(temp.path()).await.unwrap();
        assert_eq!(
            tokio::fs::read_to_string(&gitignore).await.unwrap(),
            "target\n\n# Orchestry state\n.orchestry\n"
        );
    }

    #[tokio::test]
    async fn an_existing_orchestry_entry_is_left_alone() {
        let temp = tempfile::tempdir().unwrap();
        let gitignore = temp.path().join(".gitignore");
        tokio::fs::write(&gitignore, "a\n.orchestry\nb\n")
            .await
            .unwrap();
        clear_ensured_dirs();
        ensure_root_gitignore(temp.path()).await.unwrap();
        assert_eq!(
            tokio::fs::read_to_string(&gitignore).await.unwrap(),
            "a\n.orchestry\nb\n"
        );
    }

    #[tokio::test]
    async fn a_missing_root_gitignore_is_created() {
        let temp = tempfile::tempdir().unwrap();
        clear_ensured_dirs();
        ensure_root_gitignore(temp.path()).await.unwrap();
        assert_eq!(
            tokio::fs::read_to_string(temp.path().join(".gitignore"))
                .await
                .unwrap(),
            "# Orchestry state\n.orchestry\n"
        );
    }
}
