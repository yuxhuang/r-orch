//! `state.json` and the runs it says are at work (R119).
use super::PreflightError;
use super::check::Check;
use super::names::{escape, relative, short};
use super::probe::{Found, ask};
use super::report::Confirmation;
use crate::import::document::Limits;
use crate::import::literal::Literal;
use orch_domain::RunningEntry;
use std::collections::BTreeSet;
use std::ffi::OsStr;

use crate::data_dir::confined::ConfinedDir;

impl Check<'_> {
    pub(super) fn state(
        &mut self,
        orch: &ConfinedDir,
        present: bool,
    ) -> Result<(), PreflightError> {
        let name = OsStr::new("state.json");
        let path = relative(&[name]);
        let mut snapshot = None;
        let mut entries = Vec::new();
        if present && let Some(file) = self.acquire(orch, name, &path) {
            let pin = super::identity(&file)?;
            if let Some(bytes) = self.read(file, Limits::JSON.bytes, &path)?
                && let Some(Literal(value)) = self.json::<Literal>(&bytes, &path)
            {
                let state = orch_domain::OrchestratorState::from_raw(Some(&value));
                let counts = self.counts();
                counts.claimed = state.claimed.len() as u64;
                counts.retry_entries = state.retry_queue.len() as u64;
                entries = self.running(&value, &path);

                self.state_values(&bytes, &value, &state);
                snapshot = Some((state, pin, bytes));
            }
        }
        self.counts().running = entries.len() as u64;
        // R119 is resolved first. A refused liveness/remote check cannot supply
        // authority for identity conversion or recovery planning.
        self.in_flight(&entries);
        drop(entries);
        if !self.report.refused() && (!present || snapshot.is_some()) {
            self.plan_state(orch, snapshot)?;
        }
        Ok(())
    }

    /// 1.0 reads a `running` set it cannot decode as an empty one. The check must not:
    /// a set it cannot read could hide a run that is still at work, so it stops.
    fn running(&mut self, value: &serde_json::Value, path: &str) -> Vec<RunningEntry> {
        let Some(running) = value.get("running") else {
            return Vec::new();
        };
        let Some(map) = running.as_object() else {
            self.refuse(
                path,
                "unreadable",
                None,
                None,
                "the running set is not an object; 1.0 reads such a set as empty",
            );
            return Vec::new();
        };
        let mut entries = Vec::with_capacity(map.len());
        for entry in map.values() {
            match serde_json::from_value::<RunningEntry>(entry.clone()) {
                Ok(entry) => entries.push(entry),
                Err(e) => {
                    self.refuse(
                        path,
                        "unreadable",
                        None,
                        None,
                        &format!(
                            "a running entry does not decode ({e}); 1.0 reads the whole set as empty"
                        ),
                    );
                    return Vec::new();
                }
            }
        }
        entries
    }

    fn in_flight(&mut self, entries: &[RunningEntry]) {
        let path = "state.json";
        let named = &self.options.assume_stopped;
        let mut matched = BTreeSet::new();
        for entry in entries {
            let run = escape(OsStr::new(&entry.run_id));
            let task = escape(OsStr::new(&entry.task_id));
            let assumed = named.contains(&entry.run_id);
            if assumed {
                matched.insert(entry.run_id.clone());
            }
            if let Some(remote) = &entry.remote {
                if assumed {
                    self.report.assumed_stopped.push(run);
                    self.counts().in_flight_to_close += 1;
                } else {
                    self.refuse_safe(
                        path,
                        "in_flight_remote",
                        format!(
                            "recorded on peer {}; run {}; task {}",
                            short(&remote.alias),
                            short(&entry.run_id),
                            short(&entry.task_id)
                        ),
                    );
                }
                continue;
            }
            let found: Found = ask(self.probe, entry.pid);
            let detail = format!(
                "pid {}: {}; run {}; task {}",
                entry.pid,
                found.describe(),
                short(&entry.run_id),
                short(&entry.task_id)
            );
            if !found.any() {
                if assumed {
                    self.report.assumed_stopped.push(run);
                }
                self.counts().in_flight_to_close += 1;
            } else if assumed {
                self.report.confirmations.push(Confirmation {
                    run_id: run,
                    task_id: task,
                    pid: entry.pid,
                    found: found.describe(),
                });
                self.counts().in_flight_to_close += 1;
            } else {
                self.refuse_safe(path, "in_flight_live", detail);
            }
        }
        for run in self.options.assume_stopped.clone() {
            if !matched.contains(&run) {
                self.refuse(
                    path,
                    "assume_stopped_unknown",
                    None,
                    Some(escape(OsStr::new(&run))),
                    "no running entry has this run id",
                );
            }
        }
    }
}

impl Check<'_> {
    fn plan_state(
        &mut self,
        orch: &ConfinedDir,
        snapshot: Option<(orch_domain::OrchestratorState, (u64, u64), Vec<u8>)>,
    ) -> Result<(), PreflightError> {
        use crate::import::state::identity;
        use crate::import::{StateChange, StatePlan, StateSource};
        use orch_core::store::{EntityKind, retries::Retry};
        use orch_domain::{RunStatus, TaskStatus, is_terminal};
        use sha2::{Digest, Sha256};
        let (state, file, bytes) = match snapshot {
            Some((state, file, bytes)) => (state, Some(file), bytes),
            None => (orch_domain::OrchestratorState::default(), None, Vec::new()),
        };
        let source = StateSource {
            // The project descriptor is added by prepare_inner, which owns it.
            root: (0, 0),
            directory: super::identity(orch)?,
            file,
            bytes: bytes.len() as u64,
            sha256: format!("{:x}", Sha256::digest(&bytes)),
        };
        drop(bytes);
        let mut changes = Vec::new();
        let mut groups = 0;
        let mut represented = crate::import::memory::Catalogue::new();
        let mut closed = crate::import::memory::Catalogue::new();
        let mut changed_agents = crate::import::memory::Catalogue::new();
        for (key, entry) in &state.running {
            let task = self.identities.tasks.get(&entry.task_id);
            let run = self.identities.runs.get(&entry.run_id);
            let agent = self.identities.agents.get(&entry.agent_id);
            let conflict = if key != &entry.task_id {
                Some(format!(
                    "running map key {} differs from embedded task {}",
                    short(key),
                    short(&entry.task_id)
                ))
            } else if task.is_none() {
                Some(format!(
                    "running entry names missing Task {}",
                    short(&entry.task_id)
                ))
            } else if run.is_none() {
                Some(format!(
                    "running task {} names missing Run {}",
                    short(&entry.task_id),
                    short(&entry.run_id)
                ))
            } else if run.is_some_and(|(task, _, _)| *task != identity(&entry.task_id)) {
                Some(format!(
                    "Run {} does not name running Task {}",
                    short(&entry.run_id),
                    short(&entry.task_id)
                ))
            } else if run.is_some_and(|(_, agent, _)| *agent != identity(&entry.agent_id)) {
                Some(format!(
                    "Run {} does not name running Agent {}",
                    short(&entry.run_id),
                    short(&entry.agent_id)
                ))
            } else if agent.is_none() {
                Some(format!(
                    "running task {} names missing Agent {}",
                    short(&entry.task_id),
                    short(&entry.agent_id)
                ))
            } else if agent.is_some_and(|(current, _)| {
                current.is_some_and(|current| current != identity(&entry.task_id))
            }) {
                Some(format!(
                    "Agent {} is attached to other work rather than running Task {}",
                    short(&entry.agent_id),
                    short(&entry.task_id)
                ))
            } else if represented.insert(entry.run_id.clone(), ()).is_some() {
                Some(format!(
                    "Run {} occurs in multiple running entries",
                    short(&entry.run_id)
                ))
            } else {
                None
            };
            if let Some(detail) = conflict {
                self.refuse_safe("state.json", "state_running_identity", detail);
                continue;
            }
            let task_status = *task.expect("checked");
            let run_status = run.expect("checked").2;
            let remote_agent = agent.expect("checked").1;
            changes.push(StateChange {
                kind: EntityKind::Task,
                id: entry.task_id.clone(),
                group: groups,
                orphan_run: false,
                preserve: is_terminal(task_status),
            });
            changes.push(StateChange {
                kind: EntityKind::Run,
                id: entry.run_id.clone(),
                group: groups,
                orphan_run: false,
                preserve: !matches!(run_status, RunStatus::Preparing | RunStatus::Running),
            });
            if !remote_agent && changed_agents.insert(entry.agent_id.clone(), ()).is_none() {
                changes.push(StateChange {
                    kind: EntityKind::Agent,
                    id: entry.agent_id.clone(),
                    group: groups,
                    orphan_run: false,
                    preserve: false,
                });
            }
            closed.insert(entry.task_id.clone(), ());
            groups += 1;
        }
        if !state.running.is_empty() {
            for (id, status) in &self.identities.tasks {
                if *status == TaskStatus::InProgress && !state.running.contains_key(id) {
                    changes.push(StateChange {
                        kind: EntityKind::Task,
                        id: id.clone(),
                        group: groups,
                        orphan_run: false,
                        preserve: false,
                    });
                    closed.insert(id.clone(), ());
                    groups += 1;
                }
            }
        }
        for (id, (_, _, status)) in &self.identities.runs {
            if *status == RunStatus::Preparing && !represented.contains_key(id) {
                changes.push(StateChange {
                    kind: EntityKind::Run,
                    id: id.clone(),
                    group: groups,
                    orphan_run: true,
                    preserve: false,
                });
                groups += 1;
            }
        }
        let mut seen = crate::import::memory::Catalogue::new();
        let retries = state
            .retry_queue
            .iter()
            .filter(|entry| {
                seen.insert(entry.task_id.clone(), ()).is_none()
                    && !closed.contains_key(&entry.task_id)
            })
            .map(|entry| {
                use super::state_values::{Deadline, deadline};
                let due_at = match deadline(&entry.due_at) {
                    Ok(Deadline::Exact(value) | Deadline::Rounded(value)) => value,
                    _ => 0, // Invalid range was refused by whole-queue admission.
                };
                Retry {
                    task: entry.task_id.clone(),
                    attempt: entry.attempt,
                    due_at,
                    error: entry.error.clone(),
                }
            })
            .collect();
        let stats = &state.stats;
        let tokens = &stats.total_tokens;
        let totals = [
            ("total:runs", stats.total_runs),
            ("total:tasks_completed", stats.total_tasks_completed),
            ("total:tasks_failed", stats.total_tasks_failed),
            ("total:runtime_ms", stats.total_runtime_ms),
            ("total:tokens_input", tokens.input),
            ("total:tokens_output", tokens.output),
            ("total:tokens_reasoning", tokens.reasoning),
            ("total:tokens_cache_read", tokens.cache_read),
            ("total:tokens_cache_write", tokens.cache_write),
        ]
        .map(|(key, value)| (key.to_owned(), value));
        self.state_plan = Some(StatePlan {
            fingerprint: None,
            index: None,
            source,
            changes,
            groups,
            retries,
            totals,
            onboarding: state.onboarding_completed == Some(true),
            onboarding_position: self.config.rows.len() as u64 + 1,
        });
        Ok(())
    }
}
