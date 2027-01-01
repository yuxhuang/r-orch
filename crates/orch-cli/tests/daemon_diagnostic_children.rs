//! Diagnostic children use the daemon snapshot; their output stays off logs.
mod daemon_support;

use daemon_support::{CALL, DaemonChild, Sandbox, native, output_with_deadline, text};
use orch_domain::AdapterKind;
use orch_proto::{
    bounded::BoundedVec,
    ops::args::{DoctorRunArgs, ModelsCatalogArgs},
};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

const CANARY: &str = "DETACHED_STDERR_CANARY";
const DENIED: &[&str] = &[
    "DEBUG",
    "PWDEBUG",
    "NODE_OPTIONS",
    "ORCH_WEB_PASSWORD",
    "ORCH_AGENT_ID",
    "ORCH_AGENT_NAME",
    "ORCH_TASK_ID",
    "ORCH_TUI_CLIENT",
    "ORCH_DAEMON_DETACHED_CHILD",
];

fn script(path: &Path, body: &str) {
    fs::write(
        path,
        format!("#!/bin/sh\n: \"${{FIXTURE_PROJECT:?missing fixture project}}\"\n{body}\n"),
    )
    .expect("write diagnostic stand-in");
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
        .expect("make diagnostic stand-in executable");
}

fn catalog_args() -> ModelsCatalogArgs {
    ModelsCatalogArgs {
        adapters: Some(BoundedVec::new(vec![AdapterKind::Opencode]).expect("one adapter")),
    }
}

#[test]
fn catalog_children_use_the_sanitised_environment() {
    diagnostic_environment(false);
}

#[test]
fn doctor_children_use_the_sanitised_environment() {
    diagnostic_environment(true);
}

fn diagnostic_environment(doctor: bool) {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let bin = sandbox.root().join("bin");
    fs::create_dir(&bin).expect("diagnostic stand-in directory");
    // Every diagnostic executable is a stand-in, including git and bash.
    for name in [
        "claude",
        "codex",
        "cursor-agent",
        "grok",
        "agy",
        "opencode",
        "pi",
        "bash",
        "git",
    ] {
        let mut checks = String::new();
        for denied in DENIED {
            checks.push_str(&format!(
                "if [ \"${{{denied}+x}}\" = x ]; then printf '%s\\n' {denied}; fi\n"
            ));
        }
        script(
            &bin.join(name),
            &format!(
                "{{ {checks}\n\
                 [ \"$KEPT_OWNER_VALUE\" = retained ] || printf '%s\\n' KEPT_OWNER_VALUE\n\
                 [ \"$ORCH_PROJECT_ROOT\" = \"$FIXTURE_PROJECT\" ] || printf '%s\\n' ORCH_PROJECT_ROOT\n\
                 [ -n \"$FIXTURE_SOCKET\" ] && [ \"$ORCH_SOCKET\" = \"$FIXTURE_SOCKET\" ] || printf '%s\\n' ORCH_SOCKET\n\
                 printf '%s\\n' checked; }} > \"$FIXTURE_PROJECT/{name}-checks\"\n\
                 printf 'diagnostic-ok\\n'"
            ),
        );
    }
    let mut command = sandbox.start_cmd(&["--from-agent"]);
    command
        .env("PATH", &bin)
        .env("KEPT_OWNER_VALUE", "retained")
        .env("FIXTURE_PROJECT", sandbox.root())
        .env("FIXTURE_SOCKET", sandbox.socket());
    for name in DENIED
        .iter()
        .filter(|name| **name != "ORCH_DAEMON_DETACHED_CHILD")
    {
        command.env(
            name,
            if *name == "NODE_OPTIONS" {
                "--inspect=127.0.0.1:9229"
            } else {
                CANARY
            },
        );
    }
    let mut daemon = DaemonChild::spawn(command, sandbox.root().join("stderr"));
    daemon.expect_ready(&sandbox.socket());
    native::with_client(&sandbox.root(), &sandbox.socket(), async |client| {
        if doctor {
            tokio::time::timeout(CALL, client.doctor_run(DoctorRunArgs {}))
                .await
                .expect("doctor deadline")
                .expect("doctor reply");
        } else {
            tokio::time::timeout(CALL, client.models_catalog(catalog_args()))
                .await
                .expect("catalogue deadline")
                .expect("catalogue reply");
        }
    });

    let probes: &[&str] = if doctor {
        &[
            "git",
            "claude",
            "codex",
            "cursor-agent",
            "grok",
            "agy",
            "opencode",
            "pi",
            "bash",
        ]
    } else {
        &["opencode"]
    };
    for name in probes {
        let checks = sandbox.root().join(format!("{name}-checks"));
        assert_eq!(
            fs::read_to_string(&checks).expect("diagnostic stand-in ran"),
            "checked\n",
            "{name}: named environment checks failed"
        );
    }
    assert!(sandbox.run(&["daemon", "stop"]).status.success());
    assert!(daemon.wait_exit(CALL).success());
}

#[test]
fn detached_diagnostic_stderr_never_reaches_daemon_log() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let bin = sandbox.root().join("bin");
    fs::create_dir(&bin).expect("diagnostic stand-in directory");
    script(
        &bin.join("opencode"),
        &format!("printf {CANARY} >&2\n: > \"$FIXTURE_PROJECT/small-ran\"\nexit 2"),
    );
    let mut command = sandbox.start_cmd(&["--detach"]);
    command
        .env("PATH", &bin)
        .env("RUST_LOG", "trace")
        .env("FIXTURE_PROJECT", sandbox.root());
    let started = output_with_deadline(command, CALL);
    assert!(started.status.success(), "{}", text(&started.stderr));
    // Own cleanup even if an assertion fails after detached READY.
    struct Stop<'a>(&'a Sandbox);
    impl Drop for Stop<'_> {
        fn drop(&mut self) {
            let _ = self.0.run(&["daemon", "stop"]);
        }
    }
    let _stop = Stop(&sandbox);
    native::with_client(&sandbox.root(), &sandbox.socket(), async |client| {
        tokio::time::timeout(CALL, client.models_catalog(catalog_args()))
            .await
            .expect("small-stderr catalogue deadline")
            .expect("small-stderr catalogue reply");
        assert!(sandbox.root().join("small-ran").is_file());
        // Reuse the reviewer's 12 MiB noisy-stderr vector.
        script(
            &bin.join("opencode"),
            &format!(
                ": > \"$FIXTURE_PROJECT/noisy-ran\"\n\
                 /usr/bin/yes {CANARY} | /usr/bin/head -c 12582912 >&2\nexit 2"
            ),
        );
        tokio::time::timeout(CALL, client.models_catalog(catalog_args()))
            .await
            .expect("noisy-stderr catalogue deadline")
            .expect("noisy-stderr catalogue reply");
        let noisy = sandbox.root().join("noisy-ran");
        fs::remove_file(&noisy).expect("noisy catalogue stand-in ran");
        tokio::time::timeout(CALL, client.doctor_run(DoctorRunArgs {}))
            .await
            .expect("noisy-stderr doctor deadline")
            .expect("noisy-stderr doctor reply");
        assert!(noisy.is_file(), "noisy doctor stand-in ran");
    });
    let log =
        fs::read_to_string(sandbox.state_dir().join("daemon.log")).expect("detached daemon log");
    assert!(
        !log.contains(CANARY),
        "diagnostic stderr reached daemon.log"
    );
    assert!(log.len() < 64 * 1024, "unexpected log size: {}", log.len());
}
