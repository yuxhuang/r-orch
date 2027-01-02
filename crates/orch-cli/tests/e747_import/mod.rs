//! Invented 1.0 records for the cases whose starting state no operation of 1.1
//! makes: a task in review, a stored effort no validator would accept.
//!
//! This is the half every test binary shares. Each case writes its invented
//! records, runs the real `orch import` into the data home its own daemon is
//! then given, and reads the rows back through the typed client before it acts.

#![allow(dead_code, reason = "each test binary uses a subset of this module")]

use std::fs;
use std::os::unix::fs::DirBuilderExt;
use std::path::Path;

use orch_core::test_support::make_agent;
use orch_domain::{Agent, WorkspaceMode};
use serde::Serialize;
use serde_json::{Value, json};

fn private_dir(dir: &Path) {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .expect("private legacy directory");
}

/// Write one invented record as the YAML 1.0 wrote it, below directories that
/// are 0700 from the call that creates them.
pub(crate) fn write_record(state: &Path, directory: &str, id: &str, record: &impl Serialize) {
    let directory = state.join(directory);
    private_dir(&directory);
    fs::write(
        directory.join(format!("{id}.yml")),
        serde_yaml_ng::to_string(record).expect("an invented 1.0 record"),
    )
    .expect("write the invented 1.0 record");
}

pub(crate) fn write_config(state: &Path, config: &str) {
    write_file(state, "config.yml", config);
}

/// Write one invented 1.0 file at `relative` below the state directory, for
/// the records 1.0 did not keep as YAML: run records, events and `state.json`.
pub(crate) fn write_file(state: &Path, relative: &str, contents: impl AsRef<[u8]>) {
    let path = state.join(relative);
    private_dir(path.parent().expect("a file below the state directory"));
    fs::write(path, contents).expect("write the invented 1.0 file");
}

/// An agent as `agent add --workspace-mode shared` stored it, holding `effort`
/// as written: a 1.0 file never went through today's authoring checks.
pub(crate) fn legacy_agent(
    id: &str,
    name: &str,
    adapter: &str,
    model: Option<&str>,
    effort: Option<&str>,
) -> Agent {
    let mut agent = make_agent();
    agent.id = id.into();
    agent.name = name.into();
    agent.adapter = adapter.into();
    agent.config.command = (adapter == "shell").then(|| "printf shell-ok".into());
    agent.config.model = model.map(Into::into);
    agent.config.effort = effort.map(|effort| {
        serde_json::from_value(json!(effort)).expect("a spelling the 1.0 reader parses")
    });
    agent.config.stall_timeout_ms = Some(600_000);
    agent.config.workspace_mode = Some(WorkspaceMode::Shared);
    agent
}

/// What a clean import of a case's records says.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Completion {
    /// No record hands an agent any trust.
    Plain,
    /// An agent runs with `approval_policy: auto`, so the report names the
    /// preapproval the import grants along with its completion.
    Preapproved,
}

impl Completion {
    fn detail(self) -> &'static str {
        match self {
            Completion::Plain => "import complete",
            Completion::Preapproved => {
                "import complete; preapproval enabled: implicit trust of agents"
            }
        }
    }
}

/// `orch --json import` must say the whole project arrived. A refusal is a
/// finding about that record, never something to seed around.
pub(crate) fn assert_import_complete(
    succeeded: bool,
    stdout: &[u8],
    completion: Completion,
    output: &str,
) {
    assert!(succeeded, "`orch import` failed: {output}");
    let report: Value = serde_json::from_slice(stdout).expect("the import report");
    assert_eq!(report["unfinished"], false, "{report}");
    assert_eq!(report["detail"], completion.detail(), "{report}");
}
