//! Temporary S-1 switch-draft restrictions. Remove the workflow gate before
//! any merge decision. The isolated fixture paths are still required.
#![allow(
    dead_code,
    reason = "each integration test uses a subset of this helper"
)]

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

const WORKFLOW_IDENTITY: [&str; 3] = ["GITHUB_ACTIONS", "GITHUB_REPOSITORY", "GITHUB_WORKFLOW_REF"];

fn is_ci_workflow(actions: Option<&str>, repository: Option<&str>, workflow: Option<&str>) -> bool {
    actions == Some("true")
        && repository == Some("yuxhuang/r-orch")
        && workflow
            .and_then(|workflow| {
                workflow.strip_prefix("yuxhuang/r-orch/.github/workflows/ci.yml@refs/")
            })
            .is_some_and(|reference| {
                !reference.is_empty() && !reference.chars().any(char::is_whitespace)
            })
}

#[track_caller]
pub fn require_hosted_ci() {
    let [actions, repository, workflow] = WORKFLOW_IDENTITY.map(|key| std::env::var(key).ok());
    assert!(
        cfg!(target_os = "linux")
            && is_ci_workflow(
                actions.as_deref(),
                repository.as_deref(),
                workflow.as_deref()
            ),
        "S-1 switch-draft daemon fixtures require a Linux GitHub Actions job for yuxhuang/r-orch/.github/workflows/ci.yml"
    );
}

/// Only for a re-executed fixture test binary with a cleared environment.
pub fn forward_workflow_identity(command: &mut Command) {
    require_hosted_ci();
    for key in WORKFLOW_IDENTITY {
        command.env(
            key,
            std::env::var_os(key).expect("checked workflow identity"),
        );
    }
}

#[track_caller]
pub fn check_launch(command: &Command) {
    let mut args = command.get_args();
    match args.next().and_then(|arg| arg.to_str()) {
        Some("daemon") if args.next().is_some_and(|arg| arg == "start") => {
            if !args.any(|arg| arg == "--help" || arg == "-h") {
                require_hosted_ci();
            }
        }
        Some(verb @ ("serve" | "run")) => {
            let args: Vec<_> = args.collect();
            if !args.iter().any(|arg| *arg == "--help" || *arg == "-h")
                && (verb == "serve" && !args.iter().any(|arg| *arg == "--once")
                    || verb == "run" && args.iter().any(|arg| *arg == "--watch"))
            {
                require_hosted_ci();
            }
        }
        _ => {}
    }
}

/// Owns two disjoint directories under one private scratch directory.
pub struct ProjectDir {
    scratch: tempfile::TempDir,
    project: PathBuf,
}

impl ProjectDir {
    pub fn new() -> Self {
        use std::os::unix::fs::PermissionsExt;
        let scratch = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .expect("fixture scratch directory");
        Self::in_scratch(scratch)
    }

    pub fn in_scratch(scratch: tempfile::TempDir) -> Self {
        let project = scratch.path().join("p");
        std::fs::create_dir(&project).expect("fixture project directory");
        prepare_data_home(&project);
        Self { scratch, project }
    }

    pub fn path(&self) -> &Path {
        &self.project
    }

    pub fn into_parts(self) -> (tempfile::TempDir, PathBuf) {
        (self.scratch, self.project)
    }
}

fn sibling_data_home(project: &Path) -> PathBuf {
    let mut name = project.file_name().unwrap_or_default().to_os_string();
    name.push("-data");
    project.with_file_name(name)
}

/// Only call for a project inside its own fixture-owned scratch directory.
pub fn prepare_data_home(project: &Path) {
    use std::os::unix::fs::DirBuilderExt;
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(sibling_data_home(project))
        .expect("private fixture data home");
}

/// Stable across init and restarts. Legacy-only helpers also get a private
/// path, but native init requires the disjoint layout created by ProjectDir.
pub fn data_home(project: &Path) -> PathBuf {
    let sibling = sibling_data_home(project);
    if sibling.is_dir() {
        sibling
    } else {
        project.join(".test-data")
    }
}

pub fn apply_paths(command: &mut Command, project: &Path) {
    command
        .env_remove("ORCH_DATA_DIR")
        .env("ORCH_DATA_HOME", data_home(project));
}

/// Initialise through the binary so the facade, pointer and data records are
/// the same as in a normal project. The explicit shell adapter avoids probes.
pub fn init_project(project: &Path, home: &Path, name: &str) {
    std::fs::create_dir_all(home).expect("fixture HOME");
    let mut command = Command::new(env!("CARGO_BIN_EXE_orch"));
    command
        .env_clear()
        .current_dir(project)
        .env("HOME", home)
        .env("PATH", "/usr/bin:/bin")
        .env("ORCHESTRY_GLOBAL_CONFIG_PATH", home.join("global.yml"))
        .stdin(Stdio::null())
        .args(["init", "--name", name, "--adapter", "shell"]);
    apply_paths(&mut command, project);
    let output = command.output().expect("run fixture orch init");
    assert!(
        output.status.success(),
        "fixture orch init failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
