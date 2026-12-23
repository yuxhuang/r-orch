//! Two-executable version skew (T2a; spec R6, R32; design 8.20): two real
//! `orch` binaries built from this one tree that differ ONLY in
//! `LOCAL_PROTOCOL`, driven both ways.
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
//! `ORCH_SEAM_LOCAL_PROTOCOL` set to `SEAM_PROTOCOL` into a private target
//! dir under `CARGO_TARGET_TMPDIR` (cached across runs). Without the feature
//! the normal protocol is used and the variable is ignored, so no shipped
//! binary can differ. The seam is derived from the normal protocol so a
//! protocol bump cannot silently turn these into equal-version vectors.

mod daemon_support;

use daemon_support::frontends::*;
use daemon_support::*;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Mutex, MutexGuard, OnceLock};

const NORMAL_PROTOCOL: u32 = orch_proto::LOCAL_PROTOCOL;
const SEAM_PROTOCOL: u32 = NORMAL_PROTOCOL.wrapping_add(1);

/// Under `cargo test` the vectors run one at a time (a poisoned lock is still a
/// lock). The watch in `assert_clients_refuse` does not depend on it: each pair
/// runs both binaries from names of its own.
fn serial() -> MutexGuard<'static, ()> {
    static LOCK: Mutex<()> = Mutex::new(());
    LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Build (once per run; incremental across runs) the different-protocol binary.
fn skewed_binary() -> &'static Path {
    assert_ne!(
        SEAM_PROTOCOL, NORMAL_PROTOCOL,
        "skew fixture requires different normal and seam protocols before any vector runs"
    );
    static BUILT: OnceLock<PathBuf> = OnceLock::new();
    BUILT.get_or_init(|| {
        let workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(Path::parent)
            .expect("workspace root");
        let target = Path::new(env!("CARGO_TARGET_TMPDIR")).join("skew-seam-build");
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
            .env("ORCH_SEAM_LOCAL_PROTOCOL", SEAM_PROTOCOL.to_string())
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

/// A sandbox project with a daemon started by `owner` (explicitly).
struct Pair {
    sandbox: Sandbox,
    daemon: DaemonChild,
    skewed: PathBuf,
    owner: Build,
    owner_protocol: u32,
}

impl Pair {
    fn start(owner: Build, owner_protocol: u32) -> Pair {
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
        cmd.args(["daemon", "start"]);
        let mut daemon = DaemonChild::spawn(cmd, sandbox.short_dir().join("owner.err"));
        daemon.expect_ready(&sandbox.socket());
        Pair {
            sandbox,
            daemon,
            skewed,
            owner,
            owner_protocol,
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

    /// The skew text a client of `client_protocol` must print.
    fn assert_skew_text(&self, who: &str, stderr: &str, client_protocol: u32) {
        let root = self.sandbox.root();
        let seen = normalize(stderr);
        let first = format!(
            "No orch daemon is running for {} (daemon is orch {bin} protocol {theirs}, \
             this client is orch {bin} protocol {ours})",
            root.display(),
            bin = orch_proto::BINARY_VERSION,
            theirs = self.owner_protocol,
            ours = client_protocol,
        );
        assert!(seen.contains(&normalize(&first)), "{who}: {stderr}");
        assert!(
            seen.contains("Start it with: orch daemon stop, then orch daemon start"),
            "{who}: {stderr}"
        );
    }
}

/// Every non-stop client of `client` against `pair`'s daemon.
fn assert_clients_refuse(pair: &mut Pair, client: Build, client_protocol: u32) {
    let watch = Watch::begin();
    let before = tree(&pair.sandbox.root());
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
    assert_eq!(tree(&pair.sandbox.root()), before, "a skewed client wrote");
    let status = pair.client(pair.owner, &["--json", "daemon", "status"]);
    assert!(status.status.success(), "{}", text(&status.stderr));
    let status: orch_proto::ops::results::DaemonStatus =
        serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(status.pid, pair.daemon.pid);
}

#[test]
fn seam_clients_against_a_normal_daemon_print_the_skew_message_and_change_nothing() {
    let _serial = serial();
    let mut pair = Pair::start(Build::Normal, NORMAL_PROTOCOL);
    assert_clients_refuse(&mut pair, Build::Skewed, SEAM_PROTOCOL);
}

#[test]
fn normal_clients_against_a_seam_daemon_print_the_skew_message_and_change_nothing() {
    let _serial = serial();
    let mut pair = Pair::start(Build::Skewed, SEAM_PROTOCOL);
    assert_clients_refuse(&mut pair, Build::Normal, NORMAL_PROTOCOL);
}

#[test]
fn the_other_binarys_daemon_stop_crosses_the_skew_so_the_printed_restart_advice_works() {
    let _serial = serial();
    let mut pair = Pair::start(Build::Normal, NORMAL_PROTOCOL);
    // `orch daemon stop` of the seam binary stops the normal daemon...
    let out = pair.client(Build::Skewed, &["daemon", "stop"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out.stderr));
    assert_eq!(pair.daemon.wait_exit(READY).code(), Some(0));
    assert!(!pair.sandbox.socket().exists(), "stop left the socket");
    // ...and the explicit start of the seam binary then serves it.
    let mut cmd = pair.command(Build::Skewed);
    cmd.args(["daemon", "start"]);
    let mut second = DaemonChild::spawn(cmd, pair.sandbox.short_dir().join("second.err"));
    second.expect_ready(&pair.sandbox.socket());
    let status = pair.client(Build::Skewed, &["--json", "daemon", "status"]);
    assert!(status.status.success(), "{}", text(&status.stderr));
    // Reverse: the normal client now refuses the seam daemon, exit 7.
    let refused = pair.client(Build::Normal, &["daemon", "status"]);
    assert_eq!(refused.status.code(), Some(7));
}
