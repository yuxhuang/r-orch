//! Two-executable version skew (T2a; spec R6, R32; design 8.20): two real
//! `orch` binaries built from this one tree that differ in their native
//! protocol revision, driven both ways.
//!
//! The in-process skew harness proves the daemon's side; this proves what an
//! owner sees: an old binary's daemon and a new binary's clients (and the
//! reverse) must each answer with the uniform skew message that names both
//! protocols and the restart procedure, exit 7, start nothing, change no
//! state, and the daemon must keep serving its own binary afterwards. Only
//! the frozen stop intent crosses the skew, so the owner can always follow
//! the printed restart advice.
//!
//! The second binary is built with the non-default `skew-seam` feature and
//! `ORCH_SEAM_V3_PROTOCOL` set to `SEAM_PROTOCOL`. For timed hosted runs,
//! set `ORCH_TEST_SKEW_BINARY` to the absolute path of the prebuilt executable
//! on the same filesystem as the normal build. Otherwise the test builds it
//! under `CARGO_TARGET_TMPDIR`. Normal builds ignore the override.

mod daemon_support;

use daemon_support::frontends::*;
use daemon_support::*;
use orch_proto::ops::results::DaemonStatus;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Mutex, MutexGuard, OnceLock};

const NORMAL_PROTOCOL: u32 = orch_proto::v3::PROTOCOL;
const SEAM_PROTOCOL: u32 = NORMAL_PROTOCOL + 1;

/// Under `cargo test` the vectors run one at a time (a poisoned lock is still a
/// lock). The watch in `assert_clients_refuse` does not depend on it: each pair
/// runs both binaries from names of its own.
fn serial() -> MutexGuard<'static, ()> {
    static LOCK: Mutex<()> = Mutex::new(());
    LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Use the prepared binary or build it once per test process.
fn skewed_binary() -> &'static Path {
    static BUILT: OnceLock<PathBuf> = OnceLock::new();
    BUILT.get_or_init(|| {
        if let Some(prebuilt) = std::env::var_os("ORCH_TEST_SKEW_BINARY") {
            let exe = PathBuf::from(prebuilt);
            assert!(
                exe.is_absolute() && exe.is_file(),
                "ORCH_TEST_SKEW_BINARY must name an absolute path to a prebuilt orch executable"
            );
            return exe;
        }
        let workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(Path::parent)
            .expect("workspace root");
        let target = Path::new(env!("CARGO_TARGET_TMPDIR")).join("v3-skew-seam-build");
        let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
        let out = Command::new(cargo)
            .current_dir(workspace)
            .args([
                "build",
                "--locked",
                "--offline",
                "--package",
                "orch-cli",
                "--bin",
                "orch",
                "--features",
                "skew-seam",
                "--target-dir",
            ])
            .arg(&target)
            .env("ORCH_SEAM_V3_PROTOCOL", SEAM_PROTOCOL.to_string())
            .output()
            .expect("run cargo");
        assert!(
            out.status.success(),
            "building the protocol-{SEAM_PROTOCOL} binary failed:\n{}",
            text(&out.stderr)
        );
        let exe = target.join("debug").join("orch");
        assert!(exe.is_file(), "{} was not built", exe.display());
        exe
    })
}

/// Which of the two executables of a [`Pair`].
#[derive(Clone, Copy)]
enum Build {
    Normal,
    Skewed,
}

impl Build {
    fn protocol(self) -> u32 {
        match self {
            Self::Normal => NORMAL_PROTOCOL,
            Self::Skewed => SEAM_PROTOCOL,
        }
    }
}

/// A sandbox project with a daemon started by `owner` (explicitly).
struct Pair {
    daemon: DaemonChild,
    sandbox: Sandbox,
    skewed: PathBuf,
    owner: Build,
}

impl Pair {
    fn start(owner: Build) -> Pair {
        switch_fixture::require_hosted_ci();
        let built = skewed_binary();
        let mut sandbox = Sandbox::new().with_own_binary();
        let skewed = sandbox.own_mut().link(built, "orch-skew");
        sandbox.init_project();
        let mut cmd = orch_command_with(
            match owner {
                Build::Normal => sandbox.own().exe(),
                Build::Skewed => &skewed,
            },
            &sandbox.root(),
            &sandbox.socket(),
            sandbox.short_dir(),
        );
        cmd.args(["daemon", "start", "--dispatch", "off"]);
        let mut daemon = DaemonChild::spawn(cmd, sandbox.short_dir().join("owner.err"));
        daemon.expect_ready(&sandbox.socket());
        Pair {
            sandbox,
            daemon,
            skewed,
            owner,
        }
    }

    fn command(&self, build: Build) -> Command {
        let exe = match build {
            Build::Normal => self.sandbox.own().exe(),
            Build::Skewed => &self.skewed,
        };
        orch_command_with(
            exe,
            &self.sandbox.root(),
            &self.sandbox.socket(),
            self.sandbox.short_dir(),
        )
    }

    fn client(&self, build: Build, args: &[&str]) -> std::process::Output {
        let mut cmd = self.command(build);
        cmd.args(args);
        output_with_deadline(cmd, CALL)
    }

    fn assert_served_by(&self, owner: Build, pid: u32) -> DaemonStatus {
        let status = self.client(owner, &["--json", "daemon", "status"]);
        assert!(status.status.success(), "{}", text(&status.stderr));
        let status: DaemonStatus =
            serde_json::from_slice(&status.stdout).expect("daemon status JSON");
        assert_eq!(status.pid, pid);
        assert_eq!(status.protocol, owner.protocol());
        assert!(!status.dispatch.dispatch_on, "fixture dispatch changed");
        status
    }

    fn assert_stopped(&self) {
        assert!(!self.sandbox.socket().exists(), "stop left the socket");
        assert!(
            !native::endpoint_record(&self.sandbox.root()).exists(),
            "stop left the native endpoint record"
        );
        assert!(
            !native::lock_is_held(&self.sandbox.root()),
            "stop kept the native data lock"
        );
    }

    /// The skew text a client of `client_protocol` must print.
    fn assert_skew_text(&self, who: &str, stderr: &str, client_protocol: u32) {
        let root = self.sandbox.root();
        let seen = normalize(stderr);
        let first = format!(
            "No orch daemon is running for {} (daemon is orch {bin} protocol {theirs}, \
             this client is orch {bin} protocol {ours})",
            root.display(),
            bin = orch_proto::BINARY_VERSION,
            theirs = self.owner.protocol(),
            ours = client_protocol,
        );
        assert!(seen.contains(&normalize(&first)), "{who}: {stderr}");
        assert!(
            seen.contains("Start it with: orch daemon stop, then orch daemon start"),
            "{who}: {stderr}"
        );
    }
}

/// Include SQLite's WAL because a committed change may never reach the main
/// file during the refusal checks. The shared-memory index is not state.
fn sqlite_bytes(data: &Path) -> (Vec<u8>, Option<Vec<u8>>) {
    let db = fs::read(data.join("orch.db")).expect("read fixture database");
    let wal = match fs::read(data.join("orch.db-wal")) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(error) => panic!("read fixture WAL: {error}"),
    };
    (db, wal)
}

/// Every non-stop client of `client` against `pair`'s daemon.
fn assert_clients_refuse(pair: &Pair, client: Build) {
    let client_protocol = client.protocol();
    let original = pair.assert_served_by(pair.owner, pair.daemon.pid);
    let watch = Watch::begin();
    let root = pair.sandbox.root();
    let data = native::data_dir(&root);
    let before = tree(&root);
    let data_before = tree(&data);
    let bytes_before = sqlite_bytes(&data);
    for args in [
        vec!["daemon", "status"],
        vec!["daemon", "dispatch", "on"],
        vec!["task", "list"],
        vec!["task", "add", "must not exist"],
        vec!["status"],
    ] {
        let out = pair.client(client, &args);
        assert_eq!(
            out.status.code(),
            Some(7),
            "{args:?}: {}",
            text(&out.stderr)
        );
        assert!(
            out.stdout.is_empty(),
            "{args:?} wrote {}",
            text(&out.stdout)
        );
        pair.assert_skew_text(&format!("{args:?}"), &text(&out.stderr), client_protocol);
    }
    // MCP: the bridge surfaces the same text and stays up.
    let mut cmd = pair.command(client);
    cmd.env("ORCH_PROJECT_ROOT", pair.sandbox.root());
    let mut mcp = Mcp::spawn(cmd, &[]);
    let response = mcp.initialize();
    let failure = mcp_failure("mcp initialize", &response);
    pair.assert_skew_text("mcp initialize", &failure, client_protocol);
    assert_eq!(mcp.finish(), Some(0));

    // Nothing was started, repaired or written; the daemon is still the
    // original and still serves its own binary.
    let started = watch.new_own_orch(pair.sandbox.own());
    assert!(started.is_empty(), "{started:?}");
    assert_eq!(tree(&root), before, "a skewed client changed the project");
    assert_eq!(
        tree(&data),
        data_before,
        "a skewed client changed the data tree"
    );
    assert!(
        sqlite_bytes(&data) == bytes_before,
        "a skewed client changed the SQLite database or WAL"
    );
    let status = pair.assert_served_by(pair.owner, pair.daemon.pid);
    assert_eq!(status.instance, original.instance);
}

#[test]
fn seam_clients_against_a_normal_daemon_print_the_skew_message_and_change_nothing() {
    let _serial = serial();
    let pair = Pair::start(Build::Normal);
    assert_clients_refuse(&pair, Build::Skewed);
}

#[test]
fn normal_clients_against_a_seam_daemon_print_the_skew_message_and_change_nothing() {
    let _serial = serial();
    let pair = Pair::start(Build::Skewed);
    assert_clients_refuse(&pair, Build::Normal);
}

#[test]
fn the_other_binarys_daemon_stop_crosses_the_skew_so_the_printed_restart_advice_works() {
    let _serial = serial();
    let mut pair = Pair::start(Build::Normal);
    pair.assert_served_by(Build::Normal, pair.daemon.pid);
    // `orch daemon stop` of the seam binary stops the normal daemon...
    let out = pair.client(Build::Skewed, &["daemon", "stop"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out.stderr));
    assert_eq!(pair.daemon.wait_exit(READY).code(), Some(0));
    pair.assert_stopped();
    // ...and the explicit start of the seam binary then serves it.
    let mut cmd = pair.command(Build::Skewed);
    cmd.args(["daemon", "start", "--dispatch", "off"]);
    let mut second = DaemonChild::spawn(cmd, pair.sandbox.short_dir().join("second.err"));
    second.expect_ready(&pair.sandbox.socket());
    pair.owner = Build::Skewed;
    pair.assert_served_by(Build::Skewed, second.pid);
    // Reverse: the normal client now refuses the seam daemon, exit 7.
    let refused = pair.client(Build::Normal, &["daemon", "status"]);
    assert_eq!(refused.status.code(), Some(7));
    pair.assert_skew_text("daemon status", &text(&refused.stderr), NORMAL_PROTOCOL);
    let out = pair.client(Build::Normal, &["daemon", "stop"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out.stderr));
    assert_eq!(second.wait_exit(READY).code(), Some(0));
    pair.assert_stopped();
}
