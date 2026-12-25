//! `state.json` and the runs it says are at work (R119).
use super::PreflightError;
use super::check::Check;
use super::names::{escape, is_id, relative, short};
use super::probe::{Found, ask};
use super::report::{Confirmation, REPORT_LIMIT};
use crate::import::document::Limits;
use crate::import::literal::Literal;
use crate::import::memory::{MemoryFailure, Reservation};
use orch_domain::RunningEntry;
use std::collections::BTreeSet;
use std::ffi::OsStr;

use crate::data_dir::confined::ConfinedDir;

/// The decoded state while the plan is made from it, with the guards of what it owns.
pub(super) struct Snapshot {
    state: orch_domain::OrchestratorState,
    file: (u64, u64),
    bytes: Vec<u8>,
    /// Admission for `bytes`, and for the typed `state`; each ends with its owner.
    bytes_hold: Reservation,
    state_hold: Reservation,
}

impl Check<'_> {
    pub(super) fn state(
        &mut self,
        orch: &ConfinedDir,
        present: bool,
    ) -> Result<(), PreflightError> {
        use super::admission::{json_growth, json_tree, state_need};
        let name = OsStr::new("state.json");
        let path = relative(&[name]);
        let mut snapshot = None;
        let mut entries = Vec::new();
        let mut entries_hold = None;
        if present && let Some(file) = self.acquire(orch, name, &path) {
            let pin = super::identity(&file)?;
            // Every owner below is reserved on the selected ledger before it is
            // allocated: the bytes, the Literal tree, the typed state and the running
            // entries. A guard is held for as long as its owner lives. The tree is
            // admitted from the shape the structural pass counted, not from the length
            // of the file: a document is as large as what it holds.
            if let Some((bytes, bytes_hold)) =
                self.read_admitted(&file, Limits::JSON.bytes, &path)?
            {
                let literal = self.json::<Literal>(&bytes, &path, |shape| {
                    json_tree(shape)
                        .zip(json_growth(shape))
                        .and_then(|(tree, growth)| tree.checked_add(growth))
                })?;
                if let Some((Literal(value), _literal_hold)) = literal {
                    // `from_raw` decodes each collection from a clone of it, one at a
                    // time. The largest clone is gone when it returns; the typed copy
                    // stays, and so do the running entries decoded next, whose admission
                    // is part of this one: the entries are admitted before anything is built.
                    let need = state_need(&value);
                    let mut state_hold = self.admit(
                        &path,
                        need.and_then(|need| {
                            need.clone
                                .checked_add(need.typed)?
                                .checked_add(need.entries)
                        }),
                    )?;
                    let (clone, entries_bytes) = need.map_or((0, 0), |n| (n.clone, n.entries));
                    let state = orch_domain::OrchestratorState::from_raw(Some(&value));
                    drop(state_hold.split_off(clone));
                    entries_hold = state_hold.split_off(entries_bytes);
                    let counts = self.counts();
                    counts.claimed = state.claimed.len() as u64;
                    counts.retry_entries = state.retry_queue.len() as u64;
                    entries = self.running(&value, &path);

                    self.state_values(&bytes, &value, &state);
                    snapshot = Some(Snapshot {
                        state,
                        file: pin,
                        bytes,
                        bytes_hold,
                        state_hold,
                    });
                }
            }
        }
        self.counts().running = entries.len() as u64;
        // R119 is resolved first. A refused liveness/remote check cannot supply
        // authority for identity conversion or recovery planning.
        self.in_flight(&entries);
        drop(entries);
        drop(entries_hold);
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
            match <RunningEntry as serde::Deserialize>::deserialize(entry) {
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
                if self.options.confirmed {
                    self.report.assumed_stopped.push(run.clone());
                }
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
    /// A refusal of the selected ledger while the plan is built ends the scan, as a
    /// refusal for an event file does; the report keeps its finding.
    fn plan_stopped(&mut self, failure: MemoryFailure) -> PreflightError {
        self.memory_refusal("state.json", failure);
        PreflightError::Memory(failure)
    }

    fn plan_state(
        &mut self,
        orch: &ConfinedDir,
        snapshot: Option<Snapshot>,
    ) -> Result<(), PreflightError> {
        use super::admission::{ChargedVec, id_set, state_plan_fixed};
        use crate::import::state::identity;
        use crate::import::{StateChange, StatePlan, StateSource};
        use orch_core::store::{EntityKind, retries::Retry};
        use orch_domain::{RunStatus, TaskStatus, is_terminal};
        use sha2::{Digest, Sha256};
        let (state, file, bytes, bytes_hold, _state_hold) = match snapshot {
            Some(Snapshot {
                state,
                file,
                bytes,
                bytes_hold,
                state_hold,
            }) => (state, Some(file), bytes, Some(bytes_hold), Some(state_hold)),
            None => (
                orch_domain::OrchestratorState::default(),
                None,
                Vec::new(),
                None,
                None,
            ),
        };
        let budget = self.options.budget.clone();
        // The plan, its fixed text and the Arc that will own it stay on the ledger for
        // as long as the plan does; its two collections join this guard below.
        let mut plan_hold = self.admit("state.json", Some(state_plan_fixed()))?;
        let source = StateSource {
            // The project descriptor is added by prepare_inner, which owns it.
            root: (0, 0),
            directory: super::identity(orch)?,
            file,
            bytes: bytes.len() as u64,
            sha256: format!("{:x}", Sha256::digest(&bytes)),
        };
        drop(bytes);
        drop(bytes_hold);
        // The four working sets below hold ids the plan then drops: a running entry
        // holds at most one id in each of three, and the in-progress Tasks the plan
        // closes are bounded by the identities that were read, the retry queue's
        // ids by its length. Reserved whole, before the first insert.
        let running = state.running.len() as u64;
        let (tasks, task_bytes) = if state.running.is_empty() {
            (0, 0)
        } else {
            self.identities
                .tasks
                .iter()
                .filter(|(_, status)| **status == TaskStatus::InProgress)
                .fold((0u64, 0u64), |(count, bytes), (id, _)| {
                    (count + 1, bytes + id.len() as u64)
                })
        };
        let sum = |text: fn(&orch_domain::RunningEntry) -> usize| {
            state.running.values().map(|e| text(e) as u64).sum::<u64>()
        };
        let sets = [
            (running, sum(|e| e.run_id.len())),
            (running + tasks, sum(|e| e.task_id.len()) + task_bytes),
            (running, sum(|e| e.agent_id.len())),
            (
                state.retry_queue.len() as u64,
                state
                    .retry_queue
                    .iter()
                    .map(|e| e.task_id.len() as u64)
                    .sum(),
            ),
        ];
        let _sets_hold = self.admit(
            "state.json",
            sets.iter().try_fold(0u64, |total, (count, bytes)| {
                total.checked_add(id_set(*count, *bytes)?)
            }),
        )?;
        let mut changes =
            ChargedVec::<StateChange>::new(&budget).map_err(|f| self.plan_stopped(f))?;
        let mut retries = ChargedVec::<Retry>::new(&budget).map_err(|f| self.plan_stopped(f))?;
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
            } else if agent.is_none() && !is_peer_agent(entry) {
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
            // A peer agent can be absent from the local store. Only an existing
            // local Agent gets a state change.
            let agent_new = agent.is_some_and(|(_, remote)| !remote)
                && !changed_agents.contains_key(&entry.agent_id);
            // Each change owns a copy of its id, admitted just before it is made.
            changes
                .admit(entry.task_id.len() as u64)
                .map_err(|f| self.plan_stopped(f))?;
            changes.store(StateChange {
                kind: EntityKind::Task,
                id: entry.task_id.clone(),
                group: groups,
                orphan_run: false,
                preserve: is_terminal(task_status),
                stated: false,
            });
            changes
                .admit(entry.run_id.len() as u64)
                .map_err(|f| self.plan_stopped(f))?;
            changes.store(StateChange {
                kind: EntityKind::Run,
                id: entry.run_id.clone(),
                group: groups,
                orphan_run: false,
                preserve: !matches!(run_status, RunStatus::Preparing | RunStatus::Running),
                stated: self.options.assume_stopped.contains(&entry.run_id),
            });
            if agent_new {
                changed_agents.insert(entry.agent_id.clone(), ());
                changes
                    .admit(entry.agent_id.len() as u64)
                    .map_err(|f| self.plan_stopped(f))?;
                changes.store(StateChange {
                    kind: EntityKind::Agent,
                    id: entry.agent_id.clone(),
                    group: groups,
                    orphan_run: false,
                    preserve: false,
                    stated: false,
                });
            }
            closed.insert(entry.task_id.clone(), ());
            groups += 1;
        }
        let mut stopped = None;
        if !state.running.is_empty() {
            for (id, status) in &self.identities.tasks {
                if *status == TaskStatus::InProgress && !state.running.contains_key(id) {
                    if let Err(failure) = changes.admit(id.len() as u64) {
                        stopped = Some(failure);
                        break;
                    }
                    changes.store(StateChange {
                        kind: EntityKind::Task,
                        id: id.clone(),
                        group: groups,
                        orphan_run: false,
                        preserve: false,
                        stated: false,
                    });
                    closed.insert(id.clone(), ());
                    groups += 1;
                }
            }
        }
        if stopped.is_none() {
            for (id, (_, _, status)) in &self.identities.runs {
                if *status == RunStatus::Preparing && !represented.contains_key(id) {
                    if let Err(failure) = changes.admit(id.len() as u64) {
                        stopped = Some(failure);
                        break;
                    }
                    changes.store(StateChange {
                        kind: EntityKind::Run,
                        id: id.clone(),
                        group: groups,
                        orphan_run: true,
                        preserve: false,
                        stated: false,
                    });
                    groups += 1;
                }
            }
        }
        if let Some(failure) = stopped {
            return Err(self.plan_stopped(failure));
        }
        let mut seen = crate::import::memory::Catalogue::new();
        let mut recovery_skips = 0u64;
        for entry in &state.retry_queue {
            if seen.insert(entry.task_id.clone(), ()).is_some() {
                continue;
            }
            if closed.contains_key(&entry.task_id) {
                recovery_skips += 1;
                continue;
            }
            use super::state_values::{Deadline, deadline};
            let due_at = match deadline(&entry.due_at) {
                Ok(Deadline::Exact(value) | Deadline::Rounded(value)) => value,
                _ => 0, // Invalid range was refused by whole-queue admission.
            };
            retries
                .admit(entry.task_id.len() as u64 + entry.error.len() as u64)
                .map_err(|f| self.plan_stopped(f))?;
            retries.store(Retry {
                task: entry.task_id.clone(),
                attempt: entry.attempt,
                due_at,
                error: entry.error.clone(),
            });
        }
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
        let (changes, changes_hold) = changes.finish();
        let (retries, retries_hold) = retries.finish();
        let joined = |error| {
            let _: crate::import::memory::Reservation = error;
            PreflightError::Source("state plan accounting".into())
        };
        plan_hold.absorb(changes_hold).map_err(joined)?;
        plan_hold.absorb(retries_hold).map_err(joined)?;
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
        self.state_hold = Some(plan_hold);
        if recovery_skips > 0 && !self.report.refused() {
            // Keep the reconciliation total visible even when earlier notes filled
            // the preview. The displaced note still counts toward the omitted total.
            let notes = &mut self.report.notes;
            if notes.listed.len() == REPORT_LIMIT {
                notes.listed.pop();
                notes.more += 1;
            }
            self.note(
                "state.json",
                "state_retry_recovery_skip",
                Some(recovery_skips.to_string()),
                "distinct retries omitted for tasks closed by recovery",
            );
        }
        Ok(())
    }
}

/// The 1.0 overlay names a peer agent `<id>@<alias>`, which the local agent
/// store cannot persist. R119 has already required the remote run to be named.
fn is_peer_agent(entry: &RunningEntry) -> bool {
    let Some(remote) = &entry.remote else {
        return false;
    };
    entry.agent_id.split_once('@').is_some_and(|(id, alias)| {
        alias == remote.alias
            && is_id(id.as_bytes())
            && crate::storage::remote::is_valid_alias(alias)
    })
}

/// The plan's own collections on the selected ledger (E67): what `plan_state` holds
/// while it builds, what it keeps, and that nothing outlives its owner.
#[cfg(test)]
mod plan_tests {
    use super::*;
    use crate::import::StateChange;
    use crate::import::memory::{Budget, MemoryLimit};
    use crate::import::preflight::{Options, SystemProbe, admission::state_plan_fixed};
    use crate::import::state::identity as digest;
    use orch_core::store::retries::Retry;
    use orch_domain::{RunStatus, TaskStatus};
    use std::mem::size_of;

    fn limited(bytes: u64) -> Options {
        Options::new(Budget::new(
            bytes.to_string().parse::<MemoryLimit>().unwrap(),
        ))
    }

    fn check<'a>(
        options: &'a Options,
        probe: &'a SystemProbe,
        runtime: &'a tokio::runtime::Runtime,
    ) -> Check<'a> {
        Check::new(options, probe, runtime)
    }

    /// `n` running entries whose Task, Run and Agent are known to the identities, each
    /// id two bytes long, and a retry queue of `retries` entries with a one-byte error.
    fn populated(check: &mut Check<'_>, running: usize, retries: usize) -> Snapshot {
        let mut state = orch_domain::OrchestratorState::default();
        for i in 0..running {
            let (task, run, agent) = (format!("t{i}"), format!("r{i}"), format!("a{i}"));
            check
                .identities
                .tasks
                .insert(task.clone(), TaskStatus::InProgress);
            check.identities.runs.insert(
                run.clone(),
                (digest(&task), digest(&agent), RunStatus::Running),
            );
            check.identities.agents.insert(agent.clone(), (None, false));
            state.running.insert(
                task.clone(),
                RunningEntry {
                    run_id: run,
                    agent_id: agent,
                    task_id: task,
                    pid: 1,
                    started_at: String::new(),
                    last_event_at: String::new(),
                    remote: None,
                },
            );
        }
        for i in 0..retries {
            state.retry_queue.push(orch_domain::RetryEntry {
                task_id: format!("q{i}"),
                attempt: 1,
                due_at: "2026-01-01T00:00:00Z".into(),
                error: "e".into(),
            });
        }
        let budget = check.options.budget.clone();
        Snapshot {
            state,
            file: (0, 0),
            bytes: Vec::new(),
            // What the caller holds for the bytes and the typed state: nothing here, so
            // the figures below are the plan's alone.
            bytes_hold: budget
                .reserve(crate::import::memory::Mechanism::Orch, 0)
                .unwrap(),
            state_hold: budget
                .reserve(crate::import::memory::Mechanism::Orch, 0)
                .unwrap(),
        }
    }

    /// What is on the ledger once the check exists, before the plan is made.
    fn standing(running: usize, retries: usize) -> u64 {
        let options = limited(u64::MAX / 2);
        let (probe, runtime) = (
            SystemProbe,
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap(),
        );
        let mut c = check(&options, &probe, &runtime);
        let _snapshot = populated(&mut c, running, retries);
        u64::MAX / 2 - options.budget.remaining().unwrap()
    }

    fn plan(
        limit: u64,
        running: usize,
        retries: usize,
    ) -> (Result<(), PreflightError>, Check<'static>, u64) {
        // The options and helpers must outlive the check; leaking them is fine in a test.
        let options: &'static Options = Box::leak(Box::new(limited(limit)));
        let probe: &'static SystemProbe = Box::leak(Box::new(SystemProbe));
        let runtime: &'static tokio::runtime::Runtime = Box::leak(Box::new(
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap(),
        ));
        let dir = tempfile::tempdir().unwrap();
        let orch = ConfinedDir::open(dir.path()).unwrap();
        let mut c = check(options, probe, runtime);
        let snapshot = populated(&mut c, running, retries);
        let result = c.plan_state(&orch, Some(snapshot));
        (result, c, limit)
    }

    #[test]
    fn the_recovery_note_counts_distinct_retries_even_with_a_full_preview() {
        let options = limited(1 << 30);
        let probe = SystemProbe;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut check = check(&options, &probe, &runtime);
        let mut snapshot = populated(&mut check, 1, 1);
        check
            .identities
            .tasks
            .insert("orphan".into(), TaskStatus::InProgress);
        let retained = snapshot.state.retry_queue[0].clone();
        let mut running = retained.clone();
        running.task_id = "t0".into();
        let mut orphan = retained.clone();
        orphan.task_id = "orphan".into();
        snapshot
            .state
            .retry_queue
            .extend([running.clone(), orphan, retained, running]);
        for _ in 0..REPORT_LIMIT {
            check.note("synthetic", "fixture", None, "earlier note");
        }

        let dir = tempfile::tempdir().unwrap();
        let orch = ConfinedDir::open(dir.path()).unwrap();
        check.plan_state(&orch, Some(snapshot)).unwrap();

        assert!(!check.report.refused());
        let retries = &check.state_plan.as_ref().unwrap().retries;
        assert_eq!(retries.len(), 1);
        assert_eq!(retries[0].task, "q0");
        let notes = &check.report.notes;
        assert_eq!(notes.listed.len(), REPORT_LIMIT);
        assert_eq!(notes.more, 1);
        let note = notes.listed.last().unwrap();
        assert_eq!(note.rule, "state_retry_recovery_skip");
        assert_eq!(note.observed.as_deref(), Some("2"));
    }

    #[test]
    fn the_change_list_is_admitted_at_each_doubling_with_the_old_block_still_held() {
        let (running, text) = (5usize, 2u64);
        let slot = size_of::<StateChange>() as u64;
        // Fifteen changes (a Task, a Run and an Agent for each entry) grow the list
        // 4 → 8 → 16. The last growth is the peak: the eight slots and the text of the
        // eight changes made so far, beside the sixteen new slots.
        let sets = {
            // Three times what a catalogue of that many ids needs to be built.
            let set = |count, bytes| {
                3 * crate::import::memory::AdmittedCatalogue::<String, usize>::working_bytes(
                    count, bytes, 0,
                )
                .unwrap()
            };
            set(5, 5 * text) + set(10, 5 * text + 5 * text) + set(5, 5 * text)
        };
        let peak = standing(running, 0) + state_plan_fixed() + sets + 24 * slot + 8 * text;
        let (result, c, _) = plan(peak, running, 0);
        result.unwrap();
        assert!(!c.report.refused());
        let kept = state_plan_fixed() + 16 * slot + 15 * text;
        let hold = c.state_hold.as_ref().expect("the plan keeps its charge");
        assert_eq!(
            hold.bytes(),
            kept,
            "the capacity, the fixed text and the text of each change"
        );
        assert_eq!(c.state_plan.as_ref().unwrap().changes.len(), 15);
        assert_eq!(
            c.options.budget.remaining().unwrap(),
            peak - standing(running, 0) - kept,
            "the working sets are gone; the plan's own charge and the entries remain"
        );

        let (result, c, limit) = plan(peak - 1, running, 0);
        assert!(matches!(result, Err(PreflightError::Memory(_))));
        let finding = &c.report.refusals.listed[0];
        assert_eq!(
            (finding.rule, finding.path.as_str(), finding.limit),
            (
                crate::import::preflight::report::MEMORY_RULE,
                "state.json",
                Some(limit)
            )
        );
        assert!(c.state_plan.is_none() && c.state_hold.is_none());
        assert_eq!(
            c.options.budget.remaining().unwrap(),
            limit - standing(running, 0),
            "a refusal leaves nothing held but what stood before"
        );
    }

    #[test]
    fn the_retry_list_is_admitted_with_its_text_and_released_when_the_plan_is() {
        let retries = 5usize;
        let slot = size_of::<Retry>() as u64;
        let text = 2 + 1; // the id and the error
        // Five retries grow the list 4 → 8; no run is open, so only the retry queue's
        // ids are a working set. The growth holds four slots, eight new slots and the
        // text of the first four.
        let sets = 3 * crate::import::memory::AdmittedCatalogue::<String, usize>::working_bytes(
            5,
            5 * 2,
            0,
        )
        .unwrap();
        let peak = standing(0, retries) + state_plan_fixed() + sets + 12 * slot + 4 * text;
        let (result, mut c, limit) = plan(peak, 0, retries);
        result.unwrap();
        let kept = state_plan_fixed() + 8 * slot + 5 * text;
        assert_eq!(c.state_hold.as_ref().unwrap().bytes(), kept);
        assert_eq!(c.state_plan.as_ref().unwrap().retries.len(), 5);
        let held = limit - c.options.budget.remaining().unwrap();
        assert_eq!(held, standing(0, retries) + kept);
        // Its owner ends it: the guard goes with the plan and nothing else holds it.
        c.state_plan = None;
        drop(c.state_hold.take());
        assert_eq!(
            limit - c.options.budget.remaining().unwrap(),
            standing(0, retries),
            "released exactly"
        );

        let (result, c, limit) = plan(peak - 1, 0, retries);
        assert!(matches!(result, Err(PreflightError::Memory(_))));
        assert_eq!(c.report.refusals.listed[0].limit, Some(limit));
        assert_eq!(
            c.options.budget.remaining().unwrap(),
            limit - standing(0, retries)
        );
    }

    #[test]
    fn an_empty_state_plans_on_the_fixed_charge_alone() {
        let options = limited(state_plan_fixed());
        let (probe, runtime) = (
            SystemProbe,
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap(),
        );
        let dir = tempfile::tempdir().unwrap();
        let orch = ConfinedDir::open(dir.path()).unwrap();
        let mut c = check(&options, &probe, &runtime);
        let base = options.budget.limit().bytes() - options.budget.remaining().unwrap();
        c.plan_state(&orch, None).unwrap();
        assert_eq!(c.state_hold.as_ref().unwrap().bytes(), state_plan_fixed());
        assert_eq!(base, 0);

        let options = limited(state_plan_fixed() - 1);
        let mut c = check(&options, &probe, &runtime);
        assert!(matches!(
            c.plan_state(&orch, None),
            Err(PreflightError::Memory(_))
        ));
    }
}
