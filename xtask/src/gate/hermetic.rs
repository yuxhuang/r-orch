//! One outside-workspace root for the judged suite and both hygiene checks.
use super::files;
use anyhow::{Context, Result, bail, ensure};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Command;

pub(super) const SHIMS: &[&str] = &[
    "claude",
    "codex",
    "cursor",
    "cursor-agent",
    "agent",
    "opencode",
    "pi",
    "grok",
    "agy",
];
pub(super) const SESSION: &[&str] = &[
    "ORCH_AGENT_ID",
    "ORCH_AGENT_NAME",
    "ORCH_TASK_ID",
    "ORCH_SOCKET",
    "ORCH_PROJECT_ROOT",
    "ORCH_TUI_CLIENT",
    "ORCH_WEB_PASSWORD",
    "ORCH_DAEMON_DETACHED_CHILD",
    "ORCHESTRY_TASK_PROMPT",
    "ORCHESTRY_DEBUG",
    "ORCH_TUI_MOUSE",
    "ORCH_REMOTE_ENV_PASSTHROUGH",
];
pub(super) const SET: &[&str] = &[
    "LIBSQLITE3_FLAGS",
    "HOME",
    "PATH",
    "CARGO_HOME",
    "RUSTUP_HOME",
    "RUSTUP_TOOLCHAIN",
    "CARGO_TARGET_DIR",
    "XTASK_GATE_WITNESS_DIR",
    "XTASK_GATE_WITNESS_WRITER",
];

// Temporary S-1 draft forwarding. Remove with the fixture launch restriction
// before merge. Runner kind has no bearing on the ci.yml job identity.
const SWITCH_WORKFLOW_IDENTITY: &[&str] =
    &["GITHUB_ACTIONS", "GITHUB_REPOSITORY", "GITHUB_WORKFLOW_REF"];

/// The one build define the SQLite heap policy cannot run without
/// (`sqlite::heap` refuses to install when the linked library lacks it).
/// `.cargo/config.toml` declares it too, but Cargo reads config from the
/// invocation directory upward and the folded build runs from an outside `cwd`,
/// so that entry never reaches it; the gate supplies this value itself. Fixed,
/// never inherited: `hermetic::tests` keeps it equal to the repository's entry.
pub(super) const SQLITE_FLAGS: (&str, &str) =
    ("LIBSQLITE3_FLAGS", "-DSQLITE_DEFAULT_PCACHE_INITSZ=0");

// No TOML dependency is authorized in this slice. This is a fail-closed reader
// of env *names*, not a TOML parser: accept the repository's simple [env] table,
// refuse a new table/key spelling or multiline shape rather than miss a redirect.
fn config_keys(text: &str) -> Result<BTreeSet<String>> {
    let mut inside = false;
    let mut names = BTreeSet::new();
    for raw in text.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if line.starts_with('[') {
            ensure!(
                !line.starts_with("[env.") && !line.starts_with("[\"env\""),
                "unsupported cargo env table spelling"
            );
            inside = line == "[env]";
            continue;
        }
        if inside {
            let (key, _) = line
                .split_once('=')
                .context("unsupported multiline cargo env")?;
            let key = key.trim().trim_matches('"');
            ensure!(
                !key.is_empty()
                    && key
                        .bytes()
                        .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_'),
                "unsupported cargo env key"
            );
            ensure!(names.insert(key.to_owned()), "duplicate cargo env key");
        }
    }
    Ok(names)
}
pub(super) fn preflight(
    repo: &Path,
    env: &BTreeMap<OsString, OsString>,
) -> Result<BTreeSet<String>> {
    let config = repo.join(".cargo/config.toml");
    let mut removed = if config.try_exists()? {
        config_keys(&files::text(&config, 64 * 1024)?)?
    } else {
        BTreeSet::new()
    };
    removed.extend(SESSION.iter().map(|s| s.to_string()));
    let mut refused = vec![];
    for name in env.keys() {
        let s = name.to_string_lossy();
        if s.starts_with("ORCH_") || s.starts_with("ORCHESTRY_") {
            if !removed.contains(s.as_ref()) {
                refused.push(s.into_owned());
            }
        } else if s.starts_with("XTASK_GATE_")
            || ((s.starts_with("GITHUB_") || s.starts_with("RUNNER_"))
                && !SWITCH_WORKFLOW_IDENTITY.contains(&s.as_ref()))
        {
            removed.insert(s.into_owned());
        }
    }
    ensure!(
        refused.is_empty(),
        "inherited variable: {}; unset the variable or run the opt-in test directly with cargo",
        refused.join(", ")
    );
    removed.extend(
        [
            "XDG_CONFIG_HOME",
            "XDG_CACHE_HOME",
            "XDG_DATA_HOME",
            "XDG_STATE_HOME",
            "CODEX_HOME",
        ]
        .map(str::to_owned),
    );
    Ok(removed)
}

pub(super) struct Hermetic {
    pub root: PathBuf,
    pub home: PathBuf,
    pub cwd: PathBuf,
    pub shims: PathBuf,
    pub witness: PathBuf,
    pub removed: BTreeSet<String>,
    pub pin: String,
    env: BTreeMap<OsString, OsString>,
}
impl Hermetic {
    pub(super) fn new(
        repo: &Path,
        target: &Path,
        parent: &Path,
        inherited: BTreeMap<OsString, OsString>,
    ) -> Result<Self> {
        let removed = preflight(repo, &inherited)?;
        let parent = parent.canonicalize()?;
        files::real_directories(&parent)?;
        ensure!(
            !parent.starts_with(repo)
                && !parent
                    .ancestors()
                    .any(|p| p.file_name().is_some_and(|s| s == ".orchestry")),
            "hermetic root must be outside workspace and .orchestry"
        );
        let root = files::private_dir(&parent, "r-orch-folded")?;
        let home = root.join("home");
        let cwd = root.join("cwd");
        let shims = root.join("shims");
        let witness = root.join("witness");
        for path in [&home, &cwd, &shims] {
            std::fs::create_dir(path)?;
        }
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new().mode(0o700).create(&witness)?;
        let real_home = inherited
            .get(std::ffi::OsStr::new("HOME"))
            .context("HOME required before sentinel setup")?;
        let mut env = inherited.clone();
        for name in &removed {
            env.remove(std::ffi::OsStr::new(name));
        }
        let get = |key: &str, fallback: &str| {
            inherited
                .get(std::ffi::OsStr::new(key))
                .cloned()
                .unwrap_or_else(|| Path::new(real_home).join(fallback).into_os_string())
        };
        let pin = files::text(&repo.join("rust-toolchain.toml"), 16 * 1024)?;
        let channel: Vec<_> = pin
            .lines()
            .filter_map(|s| {
                s.trim()
                    .strip_prefix("channel")
                    .and_then(|s| s.trim().strip_prefix('='))
                    .map(str::trim)
            })
            .collect();
        ensure!(channel.len() == 1, "toolchain channel missing or ambiguous");
        let channel = channel[0].trim_matches('"');
        ensure!(
            channel.split('.').count() == 3
                && channel.bytes().all(|b| b.is_ascii_digit() || b == b'.'),
            "toolchain pin must be numeric"
        );
        let cargo_home = get("CARGO_HOME", ".cargo");
        // rustup prepends CARGO_HOME/bin when absent anywhere in PATH. Include
        // it after shims so the proxy cannot move a real CLI ahead of the shims.
        let mut paths = vec![shims.clone(), Path::new(&cargo_home).join("bin")];
        paths.extend(std::env::split_paths(
            inherited
                .get(std::ffi::OsStr::new("PATH"))
                .context("PATH required")?,
        ));
        for (key, value) in [
            (SQLITE_FLAGS.0, SQLITE_FLAGS.1.into()),
            ("HOME", home.clone().into_os_string()),
            ("PATH", std::env::join_paths(paths)?),
            ("CARGO_HOME", cargo_home),
            ("RUSTUP_HOME", get("RUSTUP_HOME", ".rustup")),
            ("RUSTUP_TOOLCHAIN", channel.into()),
            ("CARGO_TARGET_DIR", target.into()),
            ("XTASK_GATE_WITNESS_DIR", witness.clone().into_os_string()),
            // Fixed command routing, never trust an inherited designation.
            ("XTASK_GATE_WITNESS_WRITER", "unit".into()),
        ] {
            env.insert(key.into(), value);
        }
        env.insert("CARGO_TERM_COLOR".into(), "never".into());
        // A missing explicitly selected tool home must fail, not provision a
        // different environment while the gate is trying to judge it (TV6).
        // This fixed tooling control is not an exported credential/env value.
        env.insert("RUSTUP_AUTO_INSTALL".into(), "0".into());
        files::write(&root.join("calls.log"), b"")?;
        // Fixed script; arguments are length limited, passed through printf as
        // data and never evaluated. One append per invocation. Total evidence
        // reads are bounded; an oversized call log fails rather than passes.
        let script = b"#!/bin/sh\nname=${0##*/}\nargs=$(printf '%s' \"$*\" | /usr/bin/head -c 512)\nprintf '%s %s\\n' \"$name\" \"$args\" >> \"${0%/*}/../calls.log\"\nexit 127\n";
        use std::os::unix::fs::PermissionsExt;
        for name in SHIMS {
            let path = shims.join(name);
            files::write(&path, script)?;
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))?;
        }
        let hermetic = Self {
            root,
            home,
            cwd,
            shims,
            witness,
            removed,
            pin: channel.to_owned(),
            env,
        };
        // Reuse the existing names-only record as witness input. Cargo may
        // reintroduce removed names from its home or cwd-ancestor config.
        files::write(
            &hermetic.witness.join("environment.txt"),
            hermetic.environment().as_bytes(),
        )?;
        Ok(hermetic)
    }
    pub(super) fn command(&self, repo: &Path) -> Command {
        let mut command = self.program("cargo");
        command.arg("--color").arg("never");
        let _ = repo;
        command
    }

    pub(super) fn program(&self, program: &str) -> Command {
        let mut command = Command::new(program);
        command.env_clear().envs(&self.env).current_dir(&self.cwd);
        command
    }

    pub(super) fn available(&self, program: &str) -> bool {
        use std::os::unix::fs::PermissionsExt;
        self.env
            .get(std::ffi::OsStr::new("PATH"))
            .is_some_and(|path| {
                std::env::split_paths(path).any(|p| {
                    p.join(program)
                        .metadata()
                        .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
                })
            })
    }
    pub(super) fn witness(&self) -> Result<()> {
        let path = self.witness.join("witness.txt");
        if !path.try_exists()? {
            bail!("witness missing");
        }
        ensure!(
            files::text(&self.witness.join("environment.txt"), 64 * 1024)? == self.environment(),
            "witness mismatch: environment names changed"
        );
        let text = files::text(&path, 16 * 1024)?;
        let mut fields = BTreeMap::new();
        for line in text.lines() {
            let (key, value) = line.split_once('=').context("witness mismatch: field")?;
            ensure!(
                key != "orch_var",
                "witness mismatch: removed or inherited product variable"
            );
            ensure!(
                fields.insert(key, value).is_none(),
                "witness mismatch: duplicate field"
            );
        }
        ensure!(
            fields.len() == 4
                && fields.get("schema") == Some(&"1")
                && fields.get("global_config_redirect") == Some(&"unset")
                && fields.get("home") == self.home.to_str().as_ref()
                && fields.get("path_first") == self.shims.to_str().as_ref(),
            "witness mismatch"
        );
        Ok(())
    }
    pub(super) fn hygiene(&self) -> Result<String> {
        self.witness().context("not evaluated: sentinel witness")?;
        let mut found = vec![];
        for entry in std::fs::read_dir(&self.home)?.take(128) {
            let entry = entry?;
            if entry.file_name() != ".cargo" && entry.file_name() != ".rustup" {
                found.push(super::report::diagnostic(
                    entry.file_name().as_encoded_bytes(),
                ));
            }
        }
        ensure!(
            found.is_empty(),
            "the suite wrote into a sentinel HOME: {}",
            found
                .iter()
                .map(|p| format!("<HOME>/{p}"))
                .collect::<Vec<_>>()
                .join(", ")
        );
        Ok("a sentinel HOME is still empty after the judged suite (except .cargo/.rustup)".into())
    }
    pub(super) fn cli(&self) -> Result<String> {
        self.witness().context("not evaluated: shim witness")?;
        let bytes = files::read(&self.root.join("calls.log"), 64 * 1024)?;
        ensure!(
            bytes.is_empty(),
            "a test exec'd a real agent CLI (recording shim): {}",
            super::report::diagnostic(&bytes)
        );
        Ok("no test exec'd an agent CLI through the suite PATH; cleared/custom child PATH is outside coverage".into())
    }
    pub(super) fn environment(&self) -> String {
        SET.iter()
            .map(|s| format!("set {s}\n"))
            .chain(
                self.removed
                    .iter()
                    // Required values intentionally restored by this gate are
                    // set, not removed. No name exception is granted to Cargo.
                    .filter(|s| !self.env.contains_key(std::ffi::OsStr::new(s.as_str())))
                    .map(|s| format!("removed {s}\n")),
            )
            .collect()
    }
    // No Drop deletion: the caller may have an unresolved directly started child.
    // A successful caller removes only after Runner::finished and evidence copy.
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn folded_command_forwards_only_the_switch_workflow_identity() {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("workspace root");
        let scratch = tempfile::tempdir().expect("private scratch");
        let inherited = [
            ("HOME", "/synthetic/home"),
            ("PATH", "/synthetic/bin"),
            ("GITHUB_ACTIONS", "true"),
            ("GITHUB_REPOSITORY", "yuxhuang/r-orch"),
            (
                "GITHUB_WORKFLOW_REF",
                "yuxhuang/r-orch/.github/workflows/ci.yml@refs/pull/42/merge",
            ),
            ("RUNNER_ENVIRONMENT", "self-hosted"),
            ("GITHUB_UNRELATED_SENTINEL", "synthetic"),
        ]
        .map(|(name, value)| (name.into(), value.into()))
        .into();
        let gate = Hermetic::new(
            repo,
            &scratch.path().join("target"),
            scratch.path(),
            inherited,
        )
        .expect("synthetic folded environment");

        let command = gate.program("cargo-nextest");
        let forwarded: Vec<_> = command
            .get_envs()
            .filter_map(|(name, value)| {
                let name = name.to_str()?;
                (name.starts_with("GITHUB_") || name.starts_with("RUNNER_"))
                    .then_some((name, value.and_then(|value| value.to_str())))
            })
            .collect();
        assert_eq!(
            forwarded,
            [
                ("GITHUB_ACTIONS", Some("true")),
                ("GITHUB_REPOSITORY", Some("yuxhuang/r-orch")),
                (
                    "GITHUB_WORKFLOW_REF",
                    Some("yuxhuang/r-orch/.github/workflows/ci.yml@refs/pull/42/merge"),
                ),
            ]
        );
    }

    #[test]
    fn suite_environment_witness() {
        let Some(directory) = std::env::var_os("XTASK_GATE_WITNESS_DIR") else {
            return;
        };
        let home = std::env::var("HOME").unwrap();
        let path = std::env::split_paths(&std::env::var_os("PATH").unwrap())
            .next()
            .unwrap();
        let redirect = if std::env::var_os("ORCHESTRY_GLOBAL_CONFIG_PATH").is_some() {
            "set"
        } else {
            "unset"
        };
        let mut text = format!(
            "schema=1\nhome={home}\nglobal_config_redirect={redirect}\npath_first={}\n",
            path.display()
        );
        let removed = files::text(&Path::new(&directory).join("environment.txt"), 64 * 1024)
            .expect("gate supplies environment names");
        let mut names: Vec<_> = std::env::vars_os()
            .map(|(k, _)| k)
            .filter(|k| {
                let s = k.to_string_lossy();
                s.starts_with("ORCH_")
                    || s.starts_with("ORCHESTRY_")
                    || removed
                        .lines()
                        .any(|line| line.strip_prefix("removed ") == Some(s.as_ref()))
            })
            .collect();
        names.sort();
        for name in names {
            text.push_str(&format!("orch_var={}\n", name.to_string_lossy()));
        }
        files::write(&Path::new(&directory).join("witness.txt"), text.as_bytes()).unwrap();
    }
    fn outside_environment(extra: &[(&str, &str)]) -> BTreeMap<OsString, OsString> {
        let home = std::env::var_os("HOME").expect("HOME");
        let or_home = |name: &str, fallback: &str| {
            std::env::var_os(name).unwrap_or_else(|| Path::new(&home).join(fallback).into())
        };
        let mut env: BTreeMap<OsString, OsString> = [
            ("HOME".into(), home.clone()),
            ("PATH".into(), std::env::var_os("PATH").expect("PATH")),
            ("CARGO_HOME".into(), or_home("CARGO_HOME", ".cargo")),
            ("RUSTUP_HOME".into(), or_home("RUSTUP_HOME", ".rustup")),
        ]
        .into();
        env.extend(extra.iter().map(|(k, v)| ((*k).into(), (*v).into())));
        env
    }
    fn declared_sqlite_flags() -> String {
        let config = include_str!("../../../.cargo/config.toml");
        let lines: Vec<_> = config
            .lines()
            .filter(|l| l.starts_with(&format!("{} = ", SQLITE_FLAGS.0)))
            .collect();
        assert_eq!(lines.len(), 1, "one repository declaration expected");
        lines[0]
            .split_once("value = \"")
            .and_then(|(_, rest)| rest.split('"').next())
            .expect("declared value")
            .to_owned()
    }
    /// The gate, not an inherited name, supplies the SQLite build define, and
    /// it is the same define the repository declares for direct builds.
    #[test]
    fn folded_environment_supplies_the_trusted_sqlite_define_not_an_inherited_one() {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        assert_eq!(declared_sqlite_flags(), SQLITE_FLAGS.1);
        for inherited in [
            None,
            Some("-DSQLITE_DEFAULT_PCACHE_INITSZ=20 -DSQLITE_OMIT_WAL"),
        ] {
            let parent = tempfile::tempdir().unwrap();
            let extra: Vec<_> = inherited.map(|v| (SQLITE_FLAGS.0, v)).into_iter().collect();
            let h = Hermetic::new(
                repo,
                &parent.path().join("target"),
                parent.path(),
                outside_environment(&extra),
            )
            .unwrap();
            let command = h.command(repo);
            let flags: Vec<_> = command
                .get_envs()
                .filter(|(k, _)| *k == SQLITE_FLAGS.0)
                .collect();
            assert_eq!(
                flags,
                [(
                    std::ffi::OsStr::new(SQLITE_FLAGS.0),
                    Some(std::ffi::OsStr::new(SQLITE_FLAGS.1))
                )]
            );
            let names = h.environment();
            assert!(
                names
                    .lines()
                    .any(|l| l == format!("set {}", SQLITE_FLAGS.0))
            );
            assert!(
                !names
                    .lines()
                    .any(|l| l == format!("removed {}", SQLITE_FLAGS.0))
            );
            assert!(!names.contains("OMIT_WAL") && !names.contains("-D"));
        }
    }
    /// A build from the folded gate's outside `cwd` links SQLite without the bulk
    /// page-cache slab, and the same build without the define does not: the probe
    /// discriminates, so a regression of the delivery cannot pass unnoticed.
    #[test]
    fn folded_outside_cwd_build_links_sqlite_with_the_required_compile_option() {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        let lock = std::fs::read_to_string(repo.join("Cargo.lock")).unwrap();
        let version = lock
            .split("[[package]]")
            .find(|p| p.trim_start().starts_with("name = \"rusqlite\"\n"))
            .and_then(|p| p.lines().find_map(|l| l.strip_prefix("version = \"")))
            .and_then(|v| v.strip_suffix('"'))
            .expect("rusqlite in Cargo.lock");
        let scratch = tempfile::tempdir().unwrap();
        let probe = scratch.path().join("probe");
        std::fs::create_dir_all(probe.join("src")).unwrap();
        // The workspace's exact locked SQLite, nothing else of the repository.
        std::fs::write(probe.join("Cargo.lock"), &lock).unwrap();
        std::fs::write(
            probe.join("Cargo.toml"),
            format!(
                "[package]\nname = \"sqlite-probe\"\nversion = \"0.0.0\"\nedition = \"2024\"\npublish = false\n\n[workspace]\n\n[dependencies]\nrusqlite = {{ version = \"={version}\", default-features = false, features = [\"bundled\"] }}\n"
            ),
        )
        .unwrap();
        std::fs::write(
            probe.join("src/main.rs"),
            "fn main() {\n    let c = rusqlite::Connection::open_in_memory().unwrap();\n    let v: i64 = c.query_row(\"SELECT sqlite_compileoption_used('DEFAULT_PCACHE_INITSZ=0')\", [], |r| r.get(0)).unwrap();\n    println!(\"compile-option {v}\");\n}\n",
        )
        .unwrap();
        let h = Hermetic::new(
            repo,
            &scratch.path().join("target"),
            scratch.path(),
            outside_environment(&[]),
        )
        .unwrap();
        let observed = |remove: bool| {
            let mut command = h.command(repo);
            command
                .args(["run", "--offline", "--quiet", "--manifest-path"])
                .arg(probe.join("Cargo.toml"));
            if remove {
                // The pre-repair folded environment: nothing supplied the define.
                command.env_remove(SQLITE_FLAGS.0);
            }
            let output = command.output().unwrap();
            let text = format!(
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(output.status.success(), "probe build/run failed: {text}");
            text.lines()
                .find_map(|l| l.strip_prefix("compile-option "))
                .unwrap_or_else(|| panic!("no probe output: {text}"))
                .to_owned()
        };
        assert_eq!(observed(false), "1", "folded build must link the define");
        assert_eq!(
            observed(true),
            "0",
            "negative control: missing define is seen"
        );
        assert_eq!(
            observed(false),
            "1",
            "restoring the define restores the option"
        );
    }
    #[test]
    fn unknown_opt_in_refuses_names_without_values() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        let env = [("ORCH_NEW_KNOB".into(), "SECRET_VALUE".into())].into();
        let e = preflight(root, &env).unwrap_err().to_string();
        assert!(e.contains("ORCH_NEW_KNOB") && !e.contains("SECRET_VALUE"));
        assert!(config_keys("[env.WHATEVER]\nvalue=1").is_err());
    }
}
