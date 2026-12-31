//! The one native project layout of the CLI tests.
//!
//! A project of the SQLite draft is *pointed*: `orch init` writes
//! `.orch-project` and records under the data home where the project's
//! database is. `init`, the daemon and every client find it through that data
//! home, so a fixture that gives one of them another has no project. The
//! layout is
//!
//! ```text
//! <scratch>/          fixture-owned, removed with it
//!   <project>/        the pointed project
//!   <project>-data/   ORCH_DATA_HOME: beside the project, never inside it
//! ```
//!
//! plus a `HOME` wherever the fixture keeps it. The directories created here
//! are 0700 from the call that creates them. Nothing here starts a daemon or
//! runs git: `init` does what it does for a user.
#![allow(dead_code, reason = "each test crate uses a subset of this module")]

use std::fs::{DirBuilder, Permissions};
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;

use super::switch_fixture;

/// Create `dir`, and any missing ancestor, with mode 0700. A directory that
/// is already there is left as it is.
pub fn private_dir(dir: &Path) {
    DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .expect("private fixture directory");
}

/// A fixture-owned scratch directory under `TMPDIR`, 0700 from creation.
pub fn scratch(prefix: &str) -> tempfile::TempDir {
    scratch_in(&std::env::temp_dir(), prefix)
}

/// [`scratch`] under `parent`.
pub fn scratch_in(parent: &Path, prefix: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(prefix)
        .permissions(Permissions::from_mode(0o700))
        .tempdir_in(parent)
        .expect("fixture scratch directory")
}

/// Make `project` and `home` ready for `orch init`, before anything looks for
/// the data home. `project` must lie in a scratch directory the fixture owns,
/// which then also holds the data home. Safe to call again.
pub fn prepare(project: &Path, home: &Path) {
    private_dir(project);
    private_dir(home);
    // Without a data home beside the project the helper falls back to one
    // inside it, which `init` refuses.
    if switch_fixture::data_home(project).starts_with(project) {
        switch_fixture::prepare_data_home(project);
    }
}

/// Give `command` the `HOME` and data home that `init`, the daemon and the
/// clients of `project` share.
pub fn apply(command: &mut Command, project: &Path, home: &Path) {
    command.env("HOME", home);
    switch_fixture::apply_paths(command, project);
}

/// [`prepare`] and `orch init --adapter shell`, for a fixture that has no
/// command builder of its own.
pub fn init(project: &Path, home: &Path, name: &str) {
    prepare(project, home);
    switch_fixture::init_project(project, home, name);
}

/// A scratch directory holding one prepared project `p`, whose `HOME` is
/// `p/home`.
pub struct Layout {
    _scratch: tempfile::TempDir,
    project: PathBuf,
}

impl Layout {
    pub fn in_scratch(scratch: tempfile::TempDir) -> Layout {
        let project = scratch.path().join("p");
        prepare(&project, &project.join("home"));
        Layout {
            _scratch: scratch,
            project,
        }
    }

    pub fn path(&self) -> &Path {
        &self.project
    }
}

/// Resolve fixture-owned storage without consulting the test process's environment.
pub fn data_dir(project: &Path) -> PathBuf {
    let id = std::fs::read_to_string(project.join(".orch-project")).expect("fixture pointer");
    orch_client::resolve_data_dir(
        None,
        &switch_fixture::data_home(project),
        id.trim_end_matches('\n'),
    )
    .expect("fixture data directory")
}

pub fn endpoint_record(project: &Path) -> PathBuf {
    data_dir(project).join("run/daemon.json")
}

/// A real protocol-3 client on the fixture's socket. Use explicit paths so
/// typed callers need neither an ambient data home nor a global env change.
pub fn with_client<T>(
    project: &Path,
    socket: &Path,
    request: impl AsyncFnOnce(&mut orch_client::protocol3::ordinary::OrdinarySession) -> T,
) -> T {
    use orch_client::{Project, protocol3::ordinary::OrdinarySession};
    use orch_proto::handshake::{Caller, CallerKind, SessionMode};

    let project = Project::discover(project, Some(project)).expect("fixture project identity");
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("fixture client runtime")
        .block_on(async {
            let stream = tokio::net::UnixStream::connect(socket)
                .await
                .expect("connect to fixture socket");
            let mut client = OrdinarySession::from_stream(
                project,
                stream,
                Caller {
                    kind: CallerKind::Cli,
                    agent_id: None,
                    pid: None,
                },
                SessionMode::Normal,
            )
            .await
            .expect("fixture protocol-3 handshake");
            request(&mut client).await
        })
}

pub fn lock_is_held(project: &Path) -> bool {
    use nix::fcntl::{Flock, FlockArg};
    let file = std::fs::File::open(data_dir(project).join("orch.lock")).expect("fixture data lock");
    match Flock::lock(file, FlockArg::LockExclusiveNonblock) {
        Ok(_) => false,
        Err((_, nix::errno::Errno::EWOULDBLOCK)) => true,
        Err((_, error)) => panic!("cannot check fixture data lock: {error}"),
    }
}
