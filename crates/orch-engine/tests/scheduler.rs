//! The read-only scheduler decision (spec R55, R56): which task goes to which
//! agent, from synthetic tasks, agents and leases only. No daemon, no agent CLI.
//! The vectors are the 1.0 ones: the stable sort of `find_best_in`, the tick's
//! task order and `daemon_task_eligible`. The tests above `mod stored` build the
//! view by hand; those in it read it from the T12 stores and claim what it
//! decides.

use std::collections::BTreeSet;

use orch_core::scheduler::{
    Assignment, Decision, Held, HoldReason, LeasePhase, LeaseView, Request, RetryWait, SchedAgent,
    SchedTask, Scheduler, SchedulerView,
};
use orch_core::test_support::{make_agent, make_task};
use orch_domain::{Agent, AgentStatus, RemoteRef, Task, TaskStatus};
use orch_engine::scheduler::LegacyScheduler;

const NOW: i64 = 1_000_000;

fn task(id: &str) -> Task {
    Task {
        id: id.into(),
        ..make_task()
    }
}

fn labelled(id: &str, labels: &[&str]) -> Task {
    Task {
        labels: labels.iter().map(|l| (*l).to_owned()).collect(),
        ..task(id)
    }
}

fn agent(id: &str) -> Agent {
    Agent {
        id: id.into(),
        name: format!("name-of-{id}"),
        ..make_agent()
    }
}

fn remote(id: &str, online: bool) -> Agent {
    Agent {
        remote: Some(RemoteRef {
            alias: "peer".into(),
            online,
        }),
        ..agent(id)
    }
}

/// Tasks and agents take their ordinals from their position, as a store lists them.
fn view(tasks: Vec<Task>, agents: Vec<Agent>) -> SchedulerView {
    SchedulerView {
        request: Request::Tick,
        now_ms: NOW,
        tasks: tasks
            .into_iter()
            .enumerate()
            .map(|(n, task)| SchedTask {
                ordinal: n as u64,
                task,
            })
            .collect(),
        agents: agents
            .into_iter()
            .enumerate()
            .map(|(n, agent)| SchedAgent {
                ordinal: n as u64,
                agent,
            })
            .collect(),
        leases: Vec::new(),
        retries: Vec::new(),
        paused_goals: BTreeSet::new(),
        controller: None,
        max_local_runs: 8,
    }
}

fn lease(task_id: &str, agent_id: Option<&str>, phase: LeasePhase) -> LeaseView {
    LeaseView {
        task_id: task_id.into(),
        agent_id: agent_id.map(str::to_owned),
        phase,
        remote: false,
    }
}

fn decide(view: &SchedulerView) -> Decision {
    LegacyScheduler.decide(view)
}

fn pairs(decision: &Decision) -> Vec<(&str, &str)> {
    decision
        .assignments
        .iter()
        .map(|a| (a.task_id.as_str(), a.agent_id.as_str()))
        .collect()
}

/// The agent chosen for one task, with every agent otherwise free.
fn pick(task: Task, agents: Vec<Agent>) -> Option<String> {
    let id = task.id.clone();
    decide(&view(vec![task], agents))
        .assignments
        .into_iter()
        .find(|a| a.task_id == id)
        .map(|a| a.agent_id)
}

// ── R55: it only decides ─────────────────────────────────────────────────

#[test]
fn scheduler_has_no_write_access() {
    // The decision takes the view by shared reference and is not async, so it
    // can reach no store, clock or process; the scheduler itself holds nothing.
    assert_eq!(std::mem::size_of::<LegacyScheduler>(), 0);
    let mut v = view(
        vec![task("tsk_a"), task("tsk_b")],
        vec![agent("agt_1"), agent("agt_2")],
    );
    v.leases
        .push(lease("tsk_c", Some("agt_3"), LeasePhase::Running));
    let before = v.clone();
    let first = decide(&v);
    let second = decide(&v);
    assert_eq!(v, before, "the view is unchanged by a decision");
    assert_eq!(first, second, "a decision is a function of the view");
    assert_eq!(pairs(&first), [("tsk_a", "agt_1"), ("tsk_b", "agt_2")]);
}

#[test]
fn a_decision_can_be_used_through_the_port() {
    let scheduler: Box<dyn Scheduler> = Box::new(LegacyScheduler);
    let v = view(vec![task("tsk_a")], vec![agent("agt_1")]);
    assert_eq!(
        scheduler.decide(&v).assignments,
        [Assignment {
            task_id: "tsk_a".into(),
            agent_id: "agt_1".into()
        }]
    );
}

// ── Task order ───────────────────────────────────────────────────────────

fn with(id: &str, priority: i64, goal: Option<&str>, updated: &str) -> Task {
    Task {
        priority,
        goal_id: goal.map(str::to_owned),
        updated_at: updated.into(),
        ..task(id)
    }
}

fn order_of(tasks: Vec<Task>) -> Vec<String> {
    // Agents enough for every task, so only the order shows.
    let agents = (0..tasks.len())
        .map(|n| agent(&format!("agt_{n}")))
        .collect();
    decide(&view(tasks, agents))
        .assignments
        .into_iter()
        .map(|a| a.task_id)
        .collect()
}

#[test]
fn dispatch_order_is_priority_then_goal_then_recency_then_store_order() {
    let tasks = vec![
        with("tsk_p3_free_new", 3, None, "2026-01-02"),
        with("tsk_p3_goal_old", 3, Some("goal_1"), "2026-01-01"),
        with("tsk_p1_free", 1, None, "2026-01-01"),
        with("tsk_p3_goal_new", 3, Some("goal_1"), "2026-01-02"),
        with("tsk_p3_free_old", 3, None, "2026-01-01"),
        // Equal on every key with tsk_p3_free_new: the store's order decides.
        with("tsk_p3_free_new_later", 3, None, "2026-01-02"),
        with("tsk_p2_goal", 2, Some("goal_2"), "2026-01-01"),
    ];
    assert_eq!(
        order_of(tasks),
        [
            "tsk_p1_free",
            "tsk_p2_goal",
            "tsk_p3_goal_new",
            "tsk_p3_goal_old",
            "tsk_p3_free_new",
            "tsk_p3_free_new_later",
            "tsk_p3_free_old",
        ]
    );
}

#[test]
fn the_order_follows_the_ordinal_and_not_the_position_in_the_view() {
    let mut v = view(
        vec![task("tsk_first"), task("tsk_second"), task("tsk_third")],
        vec![agent("agt_1"), agent("agt_2"), agent("agt_3")],
    );
    v.tasks.reverse();
    v.agents.reverse();
    assert_eq!(
        pairs(&decide(&v)),
        [
            ("tsk_first", "agt_1"),
            ("tsk_second", "agt_2"),
            ("tsk_third", "agt_3")
        ]
    );
}

#[test]
fn only_todo_and_retrying_tasks_are_candidates() {
    let mut tasks = Vec::new();
    for (id, status) in [
        ("tsk_todo", TaskStatus::Todo),
        ("tsk_retrying", TaskStatus::Retrying),
        ("tsk_progress", TaskStatus::InProgress),
        ("tsk_review", TaskStatus::Review),
        ("tsk_done", TaskStatus::Done),
        ("tsk_failed", TaskStatus::Failed),
        ("tsk_cancelled", TaskStatus::Cancelled),
    ] {
        let mut candidate = Task { status, ..task(id) };
        // Give the todo explicit precedence in this eligibility check.
        if status == TaskStatus::Todo {
            candidate.priority = 2;
        }
        tasks.push(candidate);
    }
    assert_eq!(order_of(tasks), ["tsk_todo", "tsk_retrying"]);
}

// ── Agent choice: scores and ties ────────────────────────────────────────

#[test]
fn tied_agents_rotate() {
    // The storage conformance vector: three agents of equal score, listed
    // b, a, c. Each run saves its agent, which 1.0 moved to the end of the
    // index; the ordinal says the same thing explicitly.
    let mut order: Vec<String> = ["agt_b", "agt_a", "agt_c"].map(String::from).to_vec();
    let mut chosen = Vec::new();
    for _ in 0..6 {
        let v = view(
            vec![task("tsk_work")],
            order.iter().map(|id| agent(id)).collect(),
        );
        let picked = pick_one(&v);
        order.retain(|id| *id != picked);
        order.push(picked.clone());
        chosen.push(picked);
    }
    assert_eq!(
        chosen,
        ["agt_b", "agt_a", "agt_c", "agt_b", "agt_a", "agt_c"]
    );
}

fn pick_one(v: &SchedulerView) -> String {
    let decision = decide(v);
    assert_eq!(decision.assignments.len(), 1);
    decision.assignments[0].agent_id.clone()
}

#[test]
fn ties_go_to_the_lower_ordinal_whatever_the_view_order() {
    let mut v = view(
        vec![task("tsk_work")],
        vec![agent("agt_x"), agent("agt_y"), agent("agt_z")],
    );
    v.agents.swap(0, 2);
    assert_eq!(pick_one(&v), "agt_x");
    // An agent saved again takes the next ordinal and so goes last.
    v.agents[2].ordinal = 10;
    assert_eq!(pick_one(&v), "agt_y");
}

#[test]
fn a_repeated_ordinal_is_broken_by_id_and_not_by_the_order_of_the_view() {
    let mut v = view(
        vec![task("tsk_b"), task("tsk_a")],
        vec![agent("agt_y"), agent("agt_x")],
    );
    for t in &mut v.tasks {
        t.ordinal = 7;
    }
    for a in &mut v.agents {
        a.ordinal = 7;
    }
    let forward = pairs(&decide(&v))
        .iter()
        .map(|(t, a)| (t.to_string(), a.to_string()))
        .collect::<Vec<_>>();
    v.tasks.reverse();
    v.agents.reverse();
    let backward = pairs(&decide(&v))
        .iter()
        .map(|(t, a)| (t.to_string(), a.to_string()))
        .collect::<Vec<_>>();
    assert_eq!(forward, backward);
    assert_eq!(
        forward,
        [
            ("tsk_a".to_owned(), "agt_x".to_owned()),
            ("tsk_b".to_owned(), "agt_y".to_owned())
        ]
    );
}

fn skilled(id: &str, skills: &[&str]) -> Agent {
    let mut a = agent(id);
    a.config.skills = Some(skills.iter().map(|s| (*s).to_owned()).collect());
    a
}

fn with_role(id: &str, role: &str) -> Agent {
    Agent {
        role: Some(role.into()),
        ..agent(id)
    }
}

fn with_stats(id: &str, completed: u64, failed: u64) -> Agent {
    let mut a = agent(id);
    a.stats.tasks_completed = completed;
    a.stats.tasks_failed = failed;
    a.stats.total_runs = completed + failed;
    a
}

#[test]
fn a_skill_match_beats_a_role_match() {
    let first = Agent {
        role: Some("backend developer".into()),
        ..skilled("agt_1", &["frontend", "css"])
    };
    let second = skilled("agt_2", &["backend", "api"]);
    assert_eq!(
        pick(labelled("tsk_t", &["backend"]), vec![first, second]).as_deref(),
        Some("agt_2")
    );
}

#[test]
fn a_label_matches_a_role_by_substring_with_its_false_positive() {
    // "end" is inside both roles; the earlier agent wins the tie.
    let agents = vec![
        with_role("agt_1", "frontend"),
        with_role("agt_2", "backend developer"),
    ];
    assert_eq!(
        pick(labelled("tsk_t", &["end"]), agents.clone()).as_deref(),
        Some("agt_1")
    );
    assert_eq!(
        pick(labelled("tsk_t", &["backend"]), agents).as_deref(),
        Some("agt_2")
    );
}

#[test]
fn skills_match_labels_case_insensitively_and_stack_per_label() {
    let agents = vec![
        skilled("agt_1", &["TypeScript"]),
        skilled("agt_2", &["typescript", "REACT"]),
    ];
    assert_eq!(
        pick(labelled("tsk_t", &["typescript", "react"]), agents).as_deref(),
        Some("agt_2")
    );
}

#[test]
fn the_success_rate_breaks_what_labels_leave_equal() {
    // 20 idle + round(10 * rate): 1/3 -> 3, 1/2 -> 5, 2/3 -> 7, 1/1 -> 10,
    // none run -> 0 (a task with no run keeps only the idle bonus).
    let agents = vec![
        with_stats("agt_none", 0, 0),
        with_stats("agt_third", 1, 2),
        with_stats("agt_half", 1, 1),
        with_stats("agt_twothirds", 2, 1),
    ];
    assert_eq!(
        pick(task("tsk_t"), agents.clone()).as_deref(),
        Some("agt_twothirds")
    );
    let mut all = agents;
    all.push(with_stats("agt_perfect", 1, 0));
    assert_eq!(pick(task("tsk_t"), all).as_deref(), Some("agt_perfect"));
}

#[test]
fn the_success_rate_is_rounded_not_floored() {
    // 2/3 scores 20 + round(6.67) = 27, the same as 7/10; the earlier agent
    // wins that tie. A rate that is floored scores 26 and loses.
    let agents = vec![
        with_stats("agt_two_thirds", 2, 1),
        with_stats("agt_seven_tenths", 7, 3),
    ];
    assert_eq!(
        pick(task("tsk_t"), agents).as_deref(),
        Some("agt_two_thirds")
    );
}

#[test]
fn an_explicit_assignee_is_a_hard_constraint_by_id_or_name() {
    let mut named = agent("agt_1");
    named.name = "backend-dev".into();
    let other = agent("agt_2");
    for assignee in ["agt_1", "backend-dev"] {
        let t = Task {
            assignee: Some(assignee.into()),
            ..task("tsk_t")
        };
        assert_eq!(
            pick(t, vec![other.clone(), named.clone()]).as_deref(),
            Some("agt_1"),
            "{assignee}"
        );
    }
    let missing = Task {
        assignee: Some("agt_nonexistent".into()),
        ..task("tsk_t")
    };
    assert_eq!(pick(missing, vec![named.clone(), other.clone()]), None);
}

#[test]
fn a_task_waits_for_a_busy_assignee_and_is_not_handed_to_another_agent() {
    let t = Task {
        assignee: Some("agt_1".into()),
        ..task("tsk_t")
    };
    let mut v = view(vec![t], vec![agent("agt_1"), agent("agt_2")]);
    v.leases
        .push(lease("tsk_other", Some("agt_1"), LeasePhase::Running));
    assert!(decide(&v).assignments.is_empty());
    // Not idle in the directory is the same.
    let mut v = view(
        vec![Task {
            assignee: Some("agt_1".into()),
            ..task("tsk_t")
        }],
        vec![
            Agent {
                status: AgentStatus::Running,
                ..agent("agt_1")
            },
            agent("agt_2"),
        ],
    );
    assert!(decide(&v).assignments.is_empty());
    v.agents[0].agent.status = AgentStatus::Idle;
    assert_eq!(pairs(&decide(&v)), [("tsk_t", "agt_1")]);
}

#[test]
fn capability_labels_and_offline_peers_exclude_an_agent() {
    let mut capable = agent("agt_capable");
    capable.capabilities = vec!["gpu".into()];
    let plain = agent("agt_plain");
    assert_eq!(
        pick(
            labelled("tsk_t", &["cap:gpu"]),
            vec![plain.clone(), capable.clone()]
        )
        .as_deref(),
        Some("agt_capable")
    );
    assert_eq!(
        pick(
            labelled("tsk_t", &["cap:tpu"]),
            vec![plain.clone(), capable]
        ),
        None
    );
    assert_eq!(
        pick(task("tsk_t"), vec![remote("agt_peer", false), plain]).as_deref(),
        Some("agt_plain")
    );
    assert_eq!(pick(task("tsk_t"), vec![remote("agt_peer", false)]), None);
}

// ── Eligibility ──────────────────────────────────────────────────────────

fn assigned(v: &SchedulerView, id: &str) -> bool {
    decide(v).assignments.iter().any(|a| a.task_id == id)
}

#[test]
fn a_task_held_for_approval_waits() {
    let v = view(
        vec![labelled("tsk_t", &["awaiting-approval"])],
        vec![agent("agt_1")],
    );
    assert!(!assigned(&v, "tsk_t"));
}

#[test]
fn a_mirror_runs_only_for_its_controller() {
    let mut v = view(
        vec![labelled("tsk_t", &["remote-ctl:ctl_1"])],
        vec![agent("agt_1")],
    );
    assert!(!assigned(&v, "tsk_t"), "no controller attached");
    v.controller = Some("ctl_2".into());
    assert!(!assigned(&v, "tsk_t"), "another controller");
    v.controller = Some("ctl_1".into());
    assert!(assigned(&v, "tsk_t"));
}

#[test]
fn a_retry_waits_for_its_back_off_unless_overridden() {
    let retrying = Task {
        status: TaskStatus::Retrying,
        attempts: 1,
        ..task("tsk_t")
    };
    let mut v = view(vec![retrying], vec![agent("agt_1")]);
    v.retries.push(RetryWait {
        task_id: "tsk_t".into(),
        due_at_ms: NOW + 1,
    });
    assert!(!assigned(&v, "tsk_t"), "not yet due");
    v.retries[0].due_at_ms = NOW;
    assert!(assigned(&v, "tsk_t"), "due exactly now");
    v.retries[0].due_at_ms = NOW + 1;
    v.request = Request::Launch {
        task_id: "tsk_t".into(),
        override_retry_wait: true,
    };
    assert!(assigned(&v, "tsk_t"), "`orch run <id>` overrides it");
    v.request = Request::Launch {
        task_id: "tsk_t".into(),
        override_retry_wait: false,
    };
    assert!(!assigned(&v, "tsk_t"));
}

#[test]
fn a_back_off_holds_only_a_retrying_task() {
    let mut v = view(vec![task("tsk_t")], vec![agent("agt_1")]);
    v.retries.push(RetryWait {
        task_id: "tsk_t".into(),
        due_at_ms: NOW + 60_000,
    });
    assert!(assigned(&v, "tsk_t"));
}

#[test]
fn retries_dispatch_in_candidate_order_and_not_in_deadline_order() {
    // Issue 109: the retry deadline only decides whether a task is due. Among
    // the due ones the order is the tick's, so a task whose back-off ended
    // later can start first, and a task not yet due is skipped without
    // delaying the ones after it.
    let retrying = |id: &str, priority: i64| Task {
        status: TaskStatus::Retrying,
        attempts: 1,
        priority,
        ..task(id)
    };
    let mut v = view(
        vec![
            retrying("tsk_early_deadline_low", 2),
            retrying("tsk_late_deadline_high", 1),
            retrying("tsk_not_due_highest", 0),
            retrying("tsk_latest_deadline_lowest", 5),
        ],
        vec![agent("agt_1"), agent("agt_2"), agent("agt_3")],
    );
    for (id, due_at_ms) in [
        ("tsk_early_deadline_low", NOW - 5_000),
        ("tsk_late_deadline_high", NOW - 10),
        ("tsk_not_due_highest", NOW + 1),
        ("tsk_latest_deadline_lowest", NOW),
    ] {
        v.retries.push(RetryWait {
            task_id: id.into(),
            due_at_ms,
        });
    }
    assert_eq!(
        pairs(&decide(&v)),
        [
            ("tsk_late_deadline_high", "agt_1"),
            ("tsk_early_deadline_low", "agt_2"),
            ("tsk_latest_deadline_lowest", "agt_3"),
        ]
    );
    // With one agent the first in dispatch order takes it, not the first due.
    v.agents.truncate(1);
    assert_eq!(pairs(&decide(&v)), [("tsk_late_deadline_high", "agt_1")]);
}

#[test]
fn tied_due_retries_dispatch_the_lower_ordinal_even_with_a_later_deadline() {
    let retrying = |id| Task {
        status: TaskStatus::Retrying,
        attempts: 1,
        ..with(id, 3, Some("goal_1"), "2026-01-01T00:00:00Z")
    };
    let mut v = view(
        vec![retrying("tsk_later_due"), retrying("tsk_earlier_due")],
        vec![agent("agt_1")],
    );
    // Put the earlier retry first in both input lists while retaining its higher ordinal.
    v.tasks.reverse();
    v.retries = vec![
        RetryWait {
            task_id: "tsk_earlier_due".into(),
            due_at_ms: NOW - 2,
        },
        RetryWait {
            task_id: "tsk_later_due".into(),
            due_at_ms: NOW - 1,
        },
    ];

    assert_eq!(pairs(&decide(&v)), [("tsk_later_due", "agt_1")]);
}

#[test]
fn a_paused_goal_holds_its_tasks_only() {
    let mut v = view(
        vec![
            Task {
                goal_id: Some("goal_1".into()),
                ..task("tsk_in_goal")
            },
            Task {
                goal_id: Some("goal_2".into()),
                ..task("tsk_other_goal")
            },
            task("tsk_free"),
        ],
        vec![agent("agt_1"), agent("agt_2"), agent("agt_3")],
    );
    v.paused_goals.insert("goal_1".into());
    let decision = decide(&v);
    assert_eq!(
        pairs(&decision),
        [("tsk_other_goal", "agt_1"), ("tsk_free", "agt_2")]
    );
}

#[test]
fn dependencies_block_until_done_and_a_missing_one_is_resolved() {
    let dep = |id: &str, status| Task { status, ..task(id) };
    let dependent = Task {
        depends_on: vec!["tsk_dep".into()],
        ..task("tsk_t")
    };
    let agents = || vec![agent("agt_1")];
    // A failed or cancelled dependency blocks for good: only `Done` resolves it,
    // which is why the view carries every task and not the open ones.
    for status in [
        TaskStatus::Todo,
        TaskStatus::InProgress,
        TaskStatus::Retrying,
        TaskStatus::Review,
        TaskStatus::Failed,
        TaskStatus::Cancelled,
    ] {
        let v = view(vec![dep("tsk_dep", status), dependent.clone()], agents());
        assert!(!assigned(&v, "tsk_t"), "{status:?}");
    }
    let v = view(
        vec![dep("tsk_dep", TaskStatus::Done), dependent.clone()],
        agents(),
    );
    assert!(assigned(&v, "tsk_t"));
    // Deleted after creation: deleted means done.
    let v = view(vec![dependent], agents());
    assert!(assigned(&v, "tsk_t"));
}

#[test]
fn a_task_that_already_holds_a_lease_is_not_started_again() {
    for phase in [
        LeasePhase::Claimed,
        LeasePhase::Preparing,
        LeasePhase::Running,
        LeasePhase::Draining,
    ] {
        let mut v = view(vec![task("tsk_t")], vec![agent("agt_1"), agent("agt_2")]);
        v.leases.push(lease("tsk_t", None, phase));
        assert!(!assigned(&v, "tsk_t"), "{phase:?}");
    }
}

#[test]
fn a_retrying_task_with_no_attempt_left_is_reported_and_not_assigned() {
    let spent = Task {
        status: TaskStatus::Retrying,
        attempts: 3,
        max_attempts: 3,
        ..task("tsk_spent")
    };
    let v = view(vec![spent, task("tsk_next")], vec![agent("agt_1")]);
    let decision = decide(&v);
    assert_eq!(pairs(&decision), [("tsk_next", "agt_1")]);
    assert_eq!(
        decision.held,
        [Held {
            task_id: "tsk_spent".into(),
            reason: HoldReason::FinalFailureUnrecorded
        }]
    );
}

// ── Scope overlap ────────────────────────────────────────────────────────

fn scoped(id: &str, scope: &[&str]) -> Task {
    Task {
        scope: Some(scope.iter().map(|s| (*s).to_owned()).collect()),
        ..task(id)
    }
}

#[test]
fn a_task_overlapping_a_leased_scope_is_held_with_the_lowest_blocker() {
    let mut v = view(
        vec![
            scoped("tsk_new", &["src/api/**"]),
            scoped("tsk_b", &["src/api/**"]),
            scoped("tsk_a", &["src/**"]),
            scoped("tsk_far", &["docs/**"]),
        ],
        vec![agent("agt_1"), agent("agt_2")],
    );
    v.leases
        .push(lease("tsk_b", Some("agt_8"), LeasePhase::Running));
    v.leases.push(lease("tsk_a", None, LeasePhase::Claimed));
    let decision = decide(&v);
    assert_eq!(
        decision.held,
        [Held {
            task_id: "tsk_new".into(),
            reason: HoldReason::ScopeOverlap {
                blocker: "tsk_a".into()
            }
        }]
    );
    assert_eq!(pairs(&decision), [("tsk_far", "agt_1")]);
}

#[test]
fn a_draining_run_no_longer_reserves_its_scope() {
    let mut v = view(
        vec![
            scoped("tsk_new", &["src/**"]),
            scoped("tsk_old", &["src/**"]),
        ],
        vec![agent("agt_1")],
    );
    v.leases.push(lease("tsk_old", None, LeasePhase::Draining));
    assert!(assigned(&v, "tsk_new"));
}

#[test]
fn an_assignment_reserves_its_scope_for_the_tasks_after_it() {
    let v = view(
        vec![
            scoped("tsk_first", &["src/**"]),
            scoped("tsk_second", &["src/lib/**"]),
        ],
        vec![agent("agt_1"), agent("agt_2")],
    );
    let decision = decide(&v);
    assert_eq!(pairs(&decision), [("tsk_first", "agt_1")]);
    assert_eq!(
        decision.held,
        [Held {
            task_id: "tsk_second".into(),
            reason: HoldReason::ScopeOverlap {
                blocker: "tsk_first".into()
            }
        }]
    );
}

#[test]
fn the_overlap_is_reported_even_when_no_agent_is_free() {
    // 1.0 judged eligibility, and so reported, before it looked for an agent.
    let mut v = view(vec![scoped("tsk_new", &["src/**"])], vec![]);
    v.leases.push(lease("tsk_old", None, LeasePhase::Claimed));
    v.tasks.push(SchedTask {
        ordinal: 9,
        task: scoped("tsk_old", &["src/**"]),
    });
    let decision = decide(&v);
    assert!(decision.assignments.is_empty());
    assert_eq!(decision.held.len(), 1);
}

// ── Agents in use and the local slot limit ───────────────────────────────

#[test]
fn agents_that_hold_a_lease_are_not_offered() {
    let mut v = view(
        vec![task("tsk_t")],
        vec![
            agent("agt_running"),
            agent("agt_preparing"),
            agent("agt_free"),
        ],
    );
    v.leases
        .push(lease("tsk_a", Some("agt_running"), LeasePhase::Running));
    v.leases
        .push(lease("tsk_b", Some("agt_preparing"), LeasePhase::Preparing));
    assert_eq!(pairs(&decide(&v)), [("tsk_t", "agt_free")]);
}

#[test]
fn an_agent_whose_run_has_ended_is_offered_while_its_output_drains() {
    // 1.0 removed the running entry when the run ended and idled the agent
    // before the collector finished, so the agent was free again.
    let mut v = view(vec![task("tsk_t")], vec![agent("agt_1")]);
    v.leases
        .push(lease("tsk_done", Some("agt_1"), LeasePhase::Draining));
    assert_eq!(pairs(&decide(&v)), [("tsk_t", "agt_1")]);
}

#[test]
fn a_bare_claim_reserves_no_agent() {
    let mut v = view(vec![task("tsk_t")], vec![agent("agt_1")]);
    v.leases
        .push(lease("tsk_claimed", Some("agt_1"), LeasePhase::Claimed));
    assert_eq!(pairs(&decide(&v)), [("tsk_t", "agt_1")]);
}

#[test]
fn one_agent_serves_one_task_of_a_decision() {
    let v = view(
        vec![task("tsk_a"), task("tsk_b"), task("tsk_c")],
        vec![agent("agt_1"), agent("agt_2")],
    );
    assert_eq!(pairs(&decide(&v)), [("tsk_a", "agt_1"), ("tsk_b", "agt_2")]);
}

#[test]
fn local_slots_cap_local_agents_and_leave_remote_peers_free() {
    let mut v = view(
        vec![task("tsk_a"), task("tsk_b")],
        vec![agent("agt_local"), remote("agt_peer", true)],
    );
    v.leases
        .push(lease("tsk_run", Some("agt_busy"), LeasePhase::Running));
    v.max_local_runs = 1;
    // The local slot is full: the only agent left is the peer's.
    assert_eq!(pairs(&decide(&v)), [("tsk_a", "agt_peer")]);
    v.max_local_runs = 2;
    assert_eq!(
        pairs(&decide(&v)),
        [("tsk_a", "agt_local"), ("tsk_b", "agt_peer")]
    );
}

#[test]
fn each_local_assignment_takes_a_slot_of_the_same_decision() {
    let mut v = view(
        vec![task("tsk_a"), task("tsk_b"), task("tsk_c")],
        vec![agent("agt_1"), agent("agt_2"), remote("agt_peer", true)],
    );
    v.max_local_runs = 1;
    assert_eq!(
        pairs(&decide(&v)),
        [("tsk_a", "agt_1"), ("tsk_b", "agt_peer")]
    );
}

#[test]
fn only_a_preparation_or_a_run_takes_a_local_slot() {
    for (phase, takes_slot) in [
        (LeasePhase::Claimed, false),
        (LeasePhase::Draining, false),
        (LeasePhase::Preparing, true),
        (LeasePhase::Running, true),
    ] {
        let mut v = view(vec![task("tsk_a")], vec![agent("agt_local")]);
        v.leases.push(lease("tsk_held", None, phase));
        v.max_local_runs = 1;
        assert_eq!(assigned(&v, "tsk_a"), !takes_slot, "{phase:?}");
    }
}

#[test]
fn a_remote_run_holds_no_local_slot() {
    let mut v = view(vec![task("tsk_a")], vec![agent("agt_local")]);
    v.leases.push(LeaseView {
        remote: true,
        ..lease("tsk_run", Some("agt_peer"), LeasePhase::Running)
    });
    v.max_local_runs = 1;
    assert_eq!(pairs(&decide(&v)), [("tsk_a", "agt_local")]);
}

#[test]
fn a_zero_slot_limit_starts_nothing_locally() {
    let mut v = view(vec![task("tsk_a")], vec![agent("agt_local")]);
    v.max_local_runs = 0;
    assert!(decide(&v).assignments.is_empty());
}

// ── A launch request ─────────────────────────────────────────────────────

#[test]
fn a_launch_considers_only_the_named_task() {
    let mut v = view(
        vec![task("tsk_a"), task("tsk_b")],
        vec![agent("agt_1"), agent("agt_2")],
    );
    v.request = Request::Launch {
        task_id: "tsk_b".into(),
        override_retry_wait: false,
    };
    assert_eq!(pairs(&decide(&v)), [("tsk_b", "agt_1")]);
    v.request = Request::Launch {
        task_id: "tsk_missing".into(),
        override_retry_wait: false,
    };
    assert_eq!(decide(&v), Decision::default());
}

// ── The tick inputs on stored claims (R55, R56) ──────────────────────────
//
// The same decision, fed from the T12 stores instead of hand-built data: the
// tick view is read from a snapshot (tasks and agents in position order, the
// leases and the run each names, the retry rows) and a chosen pair goes to the
// engine's claim. Nothing here starts a process or a daemon; it checks that
// the decision and the claim agree, on each backend.

mod stored {
    use super::*;

    use orch_core::RunUsage;
    use orch_core::store::fake::FakeStorage;
    use orch_core::store::finish::{
        AgentFinish, FinishOutcome, RunFinish, RunOutcome, TaskFinish, TotalsDelta,
    };
    use orch_core::store::leases::Lease;
    use orch_core::store::retries::Retry;
    use orch_core::store::{
        Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, Record, Revision, Sort,
        Storage, StorageExt, StoreError,
    };
    use orch_core::test_support::make_run;
    use orch_domain::RunStatus;
    use orch_engine::orchestrator::claim_v2::{
        ClaimRequest, ClaimResult, Refusal, claim, claim_due_retry,
    };
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{SqliteStorage, StorageOptions};
    use orch_infra::storage::v2::FileStorage;
    use std::sync::Arc;

    fn caller() -> Caller {
        Caller {
            principal: Principal::Owner {
                identity: "test".into(),
            },
            project: "synthetic".into(),
        }
    }

    struct SqliteFixture {
        storage: SqliteStorage,
        _root: tempfile::TempDir,
    }

    fn sqlite() -> SqliteFixture {
        let root = tempfile::tempdir().unwrap();
        let data = Arc::new(
            DataDir::acquire(
                &root.path().join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .unwrap(),
        );
        SqliteFixture {
            storage: SqliteStorage::open(data, StorageOptions::default()).unwrap(),
            _root: root,
        }
    }

    /// Runs a scenario on the in-memory reference, the file backend and SQLite.
    macro_rules! on_each_backend {
        ($($name:ident),+ $(,)?) => {$(
            mod $name {
                use super::*;

                #[tokio::test]
                async fn in_memory() {
                    super::$name(&FakeStorage::default()).await;
                }

                #[tokio::test]
                async fn on_files() {
                    let root = tempfile::tempdir().unwrap();
                    super::$name(&FileStorage::new(root.path())).await;
                }

                #[tokio::test]
                async fn on_sqlite() {
                    let fixture = sqlite();
                    super::$name(&fixture.storage).await;
                    fixture.storage.close().await.unwrap();
                }
            }
        )+};
    }

    /// Creates the tasks, then the agents, in the order given: each takes the
    /// next position of its kind.
    async fn seed(storage: &dyn Storage, tasks: Vec<Task>, agents: Vec<Agent>) {
        storage
            .transaction(caller(), Lane::Entities, move |unit| {
                for task in tasks {
                    unit.create(Entity::Task(Box::new(task)))?;
                }
                for agent in agents {
                    unit.create(Entity::Agent(Box::new(agent)))?;
                }
                Ok(())
            })
            .await
            .unwrap();
    }

    async fn listed(storage: &dyn Storage, filter: Filter, sort: Sort) -> Vec<Record> {
        let snapshot = storage.read(caller()).await.unwrap();
        let page = snapshot
            .list(
                &filter,
                &PageRequest {
                    limit: 1000,
                    sort,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(page.next_cursor.is_none(), "a page holds the whole fixture");
        page.items
    }

    async fn record(storage: &dyn Storage, kind: EntityKind, id: &str) -> Record {
        storage
            .read(caller())
            .await
            .unwrap()
            .get(kind, id)
            .await
            .unwrap()
            .unwrap()
    }

    /// What a tick reads: every task whatever its status, every agent, the
    /// leases with the status of the run each names, and the retry rows.
    async fn tick_view(storage: &dyn Storage, now_ms: i64) -> SchedulerView {
        let tasks: Vec<SchedTask> = listed(
            storage,
            Filter::Tasks {
                status: None,
                goal: None,
            },
            Sort::Position,
        )
        .await
        .into_iter()
        .map(|r| SchedTask::from_record(r).expect("a task"))
        .collect();
        let agents: Vec<SchedAgent> = listed(storage, Filter::Agents, Sort::Default)
            .await
            .into_iter()
            .map(|r| SchedAgent::from_record(r).expect("an agent"))
            .collect();
        let snapshot = storage.read(caller()).await.unwrap();
        let mut leases = Vec::new();
        for lease in snapshot.read_leases().await.unwrap() {
            let run = match snapshot.get(EntityKind::Run, &lease.run).await.unwrap() {
                Some(Record {
                    entity: Entity::Run(run),
                    ..
                }) => Some(run.status),
                Some(other) => panic!("{other:?}"),
                None => None,
            };
            let remote = agents
                .iter()
                .any(|a| a.agent.id == lease.agent && a.agent.remote.is_some());
            leases.push(LeaseView::from_lease(&lease, run, remote));
        }
        let retries = snapshot
            .read_retries(None, 1000)
            .await
            .unwrap()
            .rows
            .iter()
            .map(RetryWait::from)
            .collect();
        SchedulerView {
            request: Request::Tick,
            now_ms,
            tasks,
            agents,
            leases,
            retries,
            paused_goals: BTreeSet::new(),
            controller: None,
            max_local_runs: 8,
        }
    }

    /// The claim of one pair, with the revisions its tick read.
    async fn request_for(
        storage: &dyn Storage,
        pair: &Assignment,
        run_id: &str,
        now_ms: i64,
    ) -> ClaimRequest {
        ClaimRequest {
            task_id: pair.task_id.clone(),
            task_revision: record(storage, EntityKind::Task, &pair.task_id)
                .await
                .revision,
            agent_id: pair.agent_id.clone(),
            agent_revision: record(storage, EntityKind::Agent, &pair.agent_id)
                .await
                .revision,
            run_id: run_id.into(),
            now_ms,
        }
    }

    async fn runs(storage: &dyn Storage) -> Vec<String> {
        listed(
            storage,
            Filter::Runs {
                task: None,
                agent: None,
                finished_since: None,
            },
            Sort::Id,
        )
        .await
        .into_iter()
        .map(|r| r.entity.id().to_owned())
        .collect()
    }

    fn stored_task(id: &str) -> Task {
        task(id)
    }

    // ── R55: a pair that loses its claim starts no run ───────────────────

    /// The loser of a race is refused, never failed: it reads the winner's task
    /// revision. SQLite's claims lane may instead refuse the second submission
    /// outright (`Overloaded`, mapped to this exact port error), which commits
    /// nothing; the reference backends may not.
    fn is_the_loser(outcome: &Result<ClaimResult, StoreError>, sqlite: bool) -> bool {
        matches!(
            outcome,
            Err(StoreError::StaleRevision {
                kind: EntityKind::Task,
                ..
            })
        ) || (sqlite
            && matches!(outcome,
                Err(StoreError::Backend(orch_core::Error::Domain(
                    orch_domain::DomainError::Other(message)))) if message == "overloaded"))
    }

    async fn a_raced_assignment_starts_one_run(storage: &dyn Storage, sqlite: bool) {
        seed(
            storage,
            vec![stored_task("tsk_a"), stored_task("tsk_b")],
            vec![agent("agt_1"), agent("agt_2")],
        )
        .await;
        // Two ticks read the same snapshot and decide the same pairs.
        let (first_view, second_view) =
            (tick_view(storage, NOW).await, tick_view(storage, NOW).await);
        let (first, second) = (decide(&first_view), decide(&second_view));
        assert_eq!(first, second);
        assert_eq!(pairs(&first), [("tsk_a", "agt_1"), ("tsk_b", "agt_2")]);

        // Each launches the first pair under a run id of its own.
        let pair = first.assignments[0].clone();
        let (a, b) = (
            request_for(storage, &pair, "run_first", NOW).await,
            request_for(storage, &pair, "run_second", NOW).await,
        );
        let (a, b) = tokio::join!(claim(storage, caller(), a), claim(storage, caller(), b));
        let winners = [("run_first", &a), ("run_second", &b)]
            .into_iter()
            .filter(|(_, outcome)| matches!(outcome, Ok(ClaimResult::Reserved { .. })))
            .map(|(run, _)| run)
            .collect::<Vec<_>>();
        assert_eq!(winners.len(), 1, "one claim wins: {a:?} {b:?}");
        let loser = [&a, &b]
            .into_iter()
            .find(|o| !matches!(o, Ok(ClaimResult::Reserved { .. })))
            .unwrap();
        assert!(
            is_the_loser(loser, sqlite),
            "the loser is refused and not failed: {loser:?}"
        );
        assert_eq!(
            runs(storage).await,
            winners,
            "the loser's run was not created"
        );
        let Entity::Task(claimed) = record(storage, EntityKind::Task, "tsk_a").await.entity else {
            panic!("task")
        };
        assert_eq!(
            (claimed.status, claimed.attempts),
            (TaskStatus::InProgress, 1),
            "one attempt is spent"
        );

        // The next tick sees the winner's claim: the task is not started
        // again, its agent is not offered, and the other pair stands.
        let view = tick_view(storage, NOW).await;
        assert_eq!(
            view.leases,
            [LeaseView {
                task_id: "tsk_a".into(),
                agent_id: Some("agt_1".into()),
                phase: LeasePhase::Preparing,
                remote: false,
            }]
        );
        assert_eq!(pairs(&decide(&view)), [("tsk_b", "agt_2")]);
    }

    // ── R55: a stale pair that names another agent starts no run ─────────

    /// Which of two stale pairs for one task commits first.
    #[derive(Clone, Copy, Debug)]
    enum Winner {
        /// The pair of the newer view, which sees the better agent free again.
        NewerView,
        /// The pair of the older view, which sees only the other agent free.
        OlderView,
    }

    async fn set_agent_status(storage: &dyn Storage, id: &str, status: AgentStatus) {
        let Record {
            entity: Entity::Agent(mut agent),
            revision,
            ..
        } = record(storage, EntityKind::Agent, id).await
        else {
            panic!("an agent")
        };
        agent.status = status;
        storage
            .transaction(caller(), Lane::Entities, move |unit| {
                unit.update(Entity::Agent(agent), revision)
            })
            .await
            .unwrap();
    }

    /// Two ticks decide the same task for different agents, because the better
    /// agent was busy when the older one read the snapshot and idle again when
    /// the newer one did. One claim commits; the other, submitted afterwards
    /// with the revisions its own tick read, is refused as stale. Its agent is
    /// a valid, unchanged and unclaimed agent, and the task is still there, so
    /// only the task revision can stop it.
    async fn a_stale_pair_for_another_agent_starts_no_run(storage: &dyn Storage, winner: Winner) {
        // `agt_1` scores higher whenever it is idle, so the two views differ by
        // availability alone.
        seed(
            storage,
            vec![stored_task("tsk_a"), stored_task("tsk_b")],
            vec![
                Agent {
                    status: AgentStatus::Running,
                    ..with_stats("agt_1", 10, 0)
                },
                agent("agt_2"),
            ],
        )
        .await;

        // The older tick sees `agt_1` busy and so chooses `agt_2`.
        let older = decide(&tick_view(storage, NOW).await);
        assert_eq!(pairs(&older), [("tsk_a", "agt_2")]);
        let older_request = request_for(storage, &older.assignments[0], "run_older", NOW).await;

        // `agt_1` frees up. The newer tick chooses it for the same task.
        set_agent_status(storage, "agt_1", AgentStatus::Idle).await;
        let newer = decide(&tick_view(storage, NOW).await);
        assert_eq!(
            pairs(&newer),
            [("tsk_a", "agt_1"), ("tsk_b", "agt_2")],
            "the newer view is valid too and disagrees on the agent"
        );
        let newer_request = request_for(storage, &newer.assignments[0], "run_newer", NOW).await;
        assert_eq!(
            older_request.task_revision, newer_request.task_revision,
            "both views read the same task"
        );

        let ((won, winning_id, winning_agent), (lost, losing_id, losing_agent)) = match winner {
            Winner::NewerView => (
                (newer_request, "run_newer", "agt_1"),
                (older_request, "run_older", "agt_2"),
            ),
            Winner::OlderView => (
                (older_request, "run_older", "agt_2"),
                (newer_request, "run_newer", "agt_1"),
            ),
        };
        let agents_before = (
            record(storage, EntityKind::Agent, "agt_1").await,
            record(storage, EntityKind::Agent, "agt_2").await,
        );

        let ClaimResult::Reserved { task, run, lease } =
            claim(storage, caller(), won).await.unwrap()
        else {
            panic!("the first claim of a todo task is granted")
        };
        assert_eq!(
            (&lease.task[..], &lease.agent[..], &lease.run[..]),
            ("tsk_a", winning_agent, winning_id)
        );
        let leases = storage.read(caller()).await.unwrap().read_leases().await;
        assert_eq!(leases.unwrap(), std::slice::from_ref(&lease));

        // The stale pair is refused for its task and for nothing else.
        let outcome = claim(storage, caller(), lost.clone()).await;
        let Err(StoreError::StaleRevision {
            kind,
            id,
            expected,
            actual,
        }) = outcome
        else {
            panic!("the stale pair is refused and not granted or turned away: {outcome:?}")
        };
        assert_eq!(
            (kind, id.as_str(), expected, actual),
            (
                EntityKind::Task,
                "tsk_a",
                lost.task_revision,
                Some(task.revision)
            ),
            "the task it read is not the task the winner left"
        );

        // One run and one lease stand, and they are the winner's.
        assert_eq!(
            runs(storage).await,
            [winning_id],
            "{losing_id} was not made"
        );
        let leases = storage.read(caller()).await.unwrap().read_leases().await;
        assert_eq!(
            leases.unwrap(),
            [lease],
            "the lease is the winner's, as it was"
        );
        assert_eq!(record(storage, EntityKind::Task, "tsk_a").await, *task);
        assert_eq!(record(storage, EntityKind::Run, winning_id).await, *run);
        let Entity::Task(claimed) = task.entity else {
            panic!("task")
        };
        assert_eq!(
            (
                claimed.status,
                claimed.assignee.as_deref(),
                claimed.attempts
            ),
            (TaskStatus::InProgress, Some(winning_agent), 1),
            "one attempt is spent and the winner is the assignee"
        );

        // Neither agent changed: the loser was not touched, and the winner's
        // lease, not its status, is what holds it.
        assert_eq!(
            (
                record(storage, EntityKind::Agent, "agt_1").await,
                record(storage, EntityKind::Agent, "agt_2").await
            ),
            agents_before
        );

        // A fresh decision leaves the claimed task alone, offers the loser's
        // agent and not the winner's, and gives it the next task.
        let fresh = tick_view(storage, NOW).await;
        assert_eq!(fresh.leases.len(), 1);
        assert_eq!(pairs(&decide(&fresh)), [("tsk_b", losing_agent)]);
    }

    async fn a_stale_pair_of_the_newer_view_starts_no_run(storage: &dyn Storage) {
        a_stale_pair_for_another_agent_starts_no_run(storage, Winner::OlderView).await;
    }

    async fn a_stale_pair_of_the_older_view_starts_no_run(storage: &dyn Storage) {
        a_stale_pair_for_another_agent_starts_no_run(storage, Winner::NewerView).await;
    }

    // ── The run a lease names says how far the claim has got ─────────────

    async fn the_view_follows_the_run_a_lease_names(storage: &dyn Storage) {
        seed(
            storage,
            vec![stored_task("tsk_a"), stored_task("tsk_b")],
            vec![agent("agt_1")],
        )
        .await;
        let view = tick_view(storage, NOW).await;
        let pair = decide(&view).assignments[0].clone();
        let ClaimResult::Reserved { run, .. } = claim(
            storage,
            caller(),
            request_for(storage, &pair, "run_a", NOW).await,
        )
        .await
        .unwrap() else {
            panic!("the only claim is granted")
        };

        // The claim leaves a preparing run: the agent and a local slot are held.
        let phase_and_pairs =
            |view: SchedulerView| (view.leases[0].phase, pairs(&decide(&view)).len());
        assert_eq!(
            phase_and_pairs(tick_view(storage, NOW).await),
            (LeasePhase::Preparing, 0)
        );

        let (Entity::Run(mut run_data), revision) = (run.entity, run.revision) else {
            panic!("run")
        };
        run_data.status = RunStatus::Running;
        let running = storage
            .transaction(caller(), Lane::Entities, move |unit| {
                unit.update(Entity::Run(run_data), revision)
            })
            .await
            .unwrap();
        assert_eq!(
            phase_and_pairs(tick_view(storage, NOW).await),
            (LeasePhase::Running, 0)
        );

        // An ended run whose lease is still held is draining: 1.0 offered its
        // agent again at this point, and the task stays held.
        let (Entity::Run(mut run_data), revision) = (running.entity, running.revision) else {
            panic!("run")
        };
        run_data.status = RunStatus::Succeeded;
        run_data.finished_at = Some("2025-01-01T00:00:01.000Z".into());
        storage
            .transaction(caller(), Lane::Entities, move |unit| {
                unit.update(Entity::Run(run_data), revision)
            })
            .await
            .unwrap();
        let view = tick_view(storage, NOW).await;
        assert_eq!(view.leases[0].phase, LeasePhase::Draining);
        assert_eq!(pairs(&decide(&view)), [("tsk_b", "agt_1")]);
    }

    // ── R56: a retry is assigned exactly when its claim is accepted ──────

    async fn a_retry_is_assigned_exactly_when_its_claim_accepts_it(storage: &dyn Storage) {
        const DUE: i64 = NOW + 50_000;
        let retrying = Task {
            status: TaskStatus::Retrying,
            attempts: 1,
            ..stored_task("tsk_retry")
        };
        seed(storage, vec![retrying], vec![agent("agt_1")]).await;
        storage
            .transaction(caller(), Lane::Entities, |unit| {
                unit.put_retry(&Retry {
                    task: "tsk_retry".into(),
                    attempt: 2,
                    due_at: DUE,
                    error: "synthetic failure".into(),
                })
            })
            .await
            .unwrap();

        // Before the deadline the tick holds the task, and the claim agrees.
        let view = tick_view(storage, DUE - 1).await;
        assert_eq!(
            view.retries,
            [RetryWait {
                task_id: "tsk_retry".into(),
                due_at_ms: DUE
            }]
        );
        assert_eq!(decide(&view), Decision::default());
        let early = ClaimRequest {
            task_id: "tsk_retry".into(),
            task_revision: record(storage, EntityKind::Task, "tsk_retry")
                .await
                .revision,
            agent_id: "agt_1".into(),
            agent_revision: record(storage, EntityKind::Agent, "agt_1").await.revision,
            run_id: "run_retry".into(),
            now_ms: DUE - 1,
        };
        assert_eq!(
            claim_due_retry(storage, caller(), early.clone())
                .await
                .unwrap(),
            ClaimResult::Refused(Refusal::RetryNotDue { due_at: DUE })
        );
        assert!(runs(storage).await.is_empty());

        // At the deadline both accept it, and the claim spends the row.
        let view = tick_view(storage, DUE).await;
        let pair = decide(&view).assignments;
        assert_eq!(
            pair,
            [Assignment {
                task_id: "tsk_retry".into(),
                agent_id: "agt_1".into()
            }]
        );
        let ready = ClaimRequest {
            now_ms: DUE,
            ..early
        };
        assert!(matches!(
            claim_due_retry(storage, caller(), ready).await.unwrap(),
            ClaimResult::Reserved { .. }
        ));
        assert_eq!(runs(storage).await, ["run_retry"]);
        let view = tick_view(storage, DUE).await;
        assert!(view.retries.is_empty(), "the claim removed the row");
        assert_eq!(decide(&view), Decision::default());
    }

    // ── The view keeps every task, so a failed dependency still holds ────

    async fn a_failed_or_cancelled_dependency_still_holds_its_dependent(storage: &dyn Storage) {
        let depending = |id: &str, on: &str| Task {
            depends_on: vec![on.into()],
            ..stored_task(id)
        };
        let ended = |id: &str, status| Task {
            status,
            ..stored_task(id)
        };
        seed(
            storage,
            vec![
                ended("tsk_failed", TaskStatus::Failed),
                ended("tsk_cancelled", TaskStatus::Cancelled),
                depending("tsk_after_failed", "tsk_failed"),
                depending("tsk_after_cancelled", "tsk_cancelled"),
                stored_task("tsk_free"),
            ],
            vec![agent("agt_1"), agent("agt_2"), agent("agt_3")],
        )
        .await;
        let view = tick_view(storage, NOW).await;
        assert_eq!(view.tasks.len(), 5, "the view lists tasks of every status");
        assert_eq!(pairs(&decide(&view)), [("tsk_free", "agt_1")]);
    }

    // ── R56: the 1.0 order and rotation, from the stored positions ───────

    async fn dispatch_order_matches_1_0(storage: &dyn Storage) {
        // Created in store order; ids, goals and times are chosen so that no
        // single key reproduces the order the 1.0 tick used.
        let with_goal = |id: &str, priority, goal: Option<&str>, updated: &str| Task {
            priority,
            goal_id: goal.map(Into::into),
            updated_at: updated.into(),
            ..stored_task(id)
        };
        seed(
            storage,
            vec![
                with_goal("tsk_z_first", 3, None, "2025-01-01T00:00:00.000Z"),
                with_goal("tsk_y_second", 3, None, "2025-01-01T00:00:00.000Z"),
                with_goal("tsk_x_recent", 3, None, "2025-01-02T00:00:00.000Z"),
                with_goal("tsk_w_goal", 3, Some("goal_1"), "2025-01-01T00:00:00.000Z"),
                with_goal("tsk_v_urgent", 1, None, "2024-01-01T00:00:00.000Z"),
            ],
            ["agt_1", "agt_2", "agt_3", "agt_4", "agt_5"]
                .map(agent)
                .to_vec(),
        )
        .await;
        let decided = decide(&tick_view(storage, NOW).await);
        let order: Vec<&str> = decided
            .assignments
            .iter()
            .map(|a| a.task_id.as_str())
            .collect();
        assert_eq!(
            order,
            [
                "tsk_v_urgent",
                "tsk_w_goal",
                "tsk_x_recent",
                "tsk_z_first",
                "tsk_y_second"
            ],
            "priority, then goal-bound before free, then recency, then store order and not id"
        );
    }

    async fn tied_agents_rotate_on_stored_claims(storage: &dyn Storage) {
        seed(
            storage,
            vec![stored_task("tsk_work")],
            ["agt_b", "agt_a", "agt_c"].map(agent).to_vec(),
        )
        .await;
        let mut chosen = Vec::new();
        for turn in 0..6 {
            let view = tick_view(storage, NOW).await;
            let pair = decide(&view).assignments[0].clone();
            let ClaimResult::Reserved { lease, .. } = claim(
                storage,
                caller(),
                request_for(storage, &pair, &format!("run_{turn}"), NOW).await,
            )
            .await
            .unwrap() else {
                panic!("the claim is granted")
            };
            finish_cancelled(storage, &lease).await;
            chosen.push(pair.agent_id);
        }
        assert_eq!(
            chosen,
            ["agt_b", "agt_a", "agt_c", "agt_b", "agt_a", "agt_c"]
        );
    }

    /// The run ends cancelled, the task goes back to `todo` and the agent to
    /// `idle` with one more run and no success or failure, so scores stay equal.
    /// The atomic finish saves the agent, and a save moves it to the end.
    async fn finish_cancelled(storage: &dyn Storage, lease: &Lease) {
        let (lease, run) = (lease.clone(), lease.run.clone());
        let outcome = storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let task = unit.get(EntityKind::Task, &lease.task)?.unwrap();
                let agent = unit.get(EntityKind::Agent, &lease.agent)?.unwrap();
                let (Entity::Task(mut next_task), Entity::Agent(mut next_agent)) =
                    (task.entity, agent.entity)
                else {
                    panic!("kinds")
                };
                next_task.status = TaskStatus::Todo;
                next_task.assignee = None;
                next_agent.status = AgentStatus::Idle;
                next_agent.current_task = None;
                next_agent.stats.total_runs += 1;
                unit.finish_run(
                    &RunFinish {
                        run,
                        lineage: lease.lineage,
                        epoch: lease.epoch,
                        outcome: RunOutcome {
                            status: RunStatus::Cancelled,
                            finished_at: "2025-01-01T00:00:01.000Z".into(),
                            error: None,
                            error_kind: None,
                            tokens: None,
                        },
                        usage: RunUsage::default(),
                        result: None,
                        task: Some(TaskFinish {
                            next: *next_task,
                            expected: task.revision,
                        }),
                        agent: Some(AgentFinish {
                            next: *next_agent,
                            expected: agent.revision,
                        }),
                        retry: None,
                        totals: TotalsDelta {
                            runs: 1,
                            ..Default::default()
                        },
                        remove_workspace: false,
                    },
                    NOW,
                )
            })
            .await
            .unwrap();
        assert!(matches!(outcome, FinishOutcome::Finished(_)), "{outcome:?}");
    }

    mod a_raced_assignment_starts_one_run {
        use super::*;

        #[tokio::test]
        async fn in_memory() {
            super::a_raced_assignment_starts_one_run(&FakeStorage::default(), false).await;
        }

        #[tokio::test]
        async fn on_files() {
            let root = tempfile::tempdir().unwrap();
            super::a_raced_assignment_starts_one_run(&FileStorage::new(root.path()), false).await;
        }

        #[tokio::test]
        async fn on_sqlite() {
            let fixture = sqlite();
            super::a_raced_assignment_starts_one_run(&fixture.storage, true).await;
            fixture.storage.close().await.unwrap();
        }
    }

    on_each_backend!(
        a_stale_pair_of_the_newer_view_starts_no_run,
        a_stale_pair_of_the_older_view_starts_no_run,
        the_view_follows_the_run_a_lease_names,
        a_retry_is_assigned_exactly_when_its_claim_accepts_it,
        a_failed_or_cancelled_dependency_still_holds_its_dependent,
        dispatch_order_matches_1_0,
        tied_agents_rotate_on_stored_claims,
    );

    // ── The conversions are exact ────────────────────────────────────────

    #[test]
    fn a_lease_view_takes_its_phase_from_the_run_and_nothing_else() {
        let lease = Lease {
            task: "tsk_a".into(),
            agent: "agt_1".into(),
            run: "run_a".into(),
            lineage: "lineage".into(),
            epoch: 7,
            expires_at: 0,
        };
        let phase = |run, remote| LeaseView::from_lease(&lease, run, remote);
        assert_eq!(phase(None, false).phase, LeasePhase::Claimed);
        assert_eq!(
            phase(Some(RunStatus::Preparing), false).phase,
            LeasePhase::Preparing
        );
        assert_eq!(
            phase(Some(RunStatus::Running), false).phase,
            LeasePhase::Running
        );
        for ended in [
            RunStatus::Succeeded,
            RunStatus::Failed,
            RunStatus::TimedOut,
            RunStatus::Cancelled,
        ] {
            assert_eq!(
                phase(Some(ended), false).phase,
                LeasePhase::Draining,
                "{ended:?}"
            );
        }
        assert_eq!(
            phase(Some(RunStatus::Running), true),
            LeaseView {
                task_id: "tsk_a".into(),
                agent_id: Some("agt_1".into()),
                phase: LeasePhase::Running,
                remote: true,
            }
        );
    }

    #[test]
    fn a_record_of_another_kind_is_not_a_task_or_an_agent() {
        let record = |entity, position| Record {
            entity,
            revision: Revision::ONE,
            position,
        };
        let task_record = record(Entity::Task(Box::new(task("tsk_a"))), 41);
        let agent_record = record(Entity::Agent(Box::new(agent("agt_1"))), 42);
        let run_record = record(Entity::Run(Box::new(make_run())), 43);
        assert_eq!(
            SchedTask::from_record(task_record.clone()).map(|t| t.ordinal),
            Some(41)
        );
        assert_eq!(
            SchedAgent::from_record(agent_record.clone()).map(|a| a.ordinal),
            Some(42)
        );
        assert!(SchedTask::from_record(agent_record).is_none());
        assert!(SchedAgent::from_record(task_record).is_none());
        assert!(SchedTask::from_record(run_record.clone()).is_none());
        assert!(SchedAgent::from_record(run_record).is_none());
    }
}
