//! R131: the remedy shown for an attention item is fixed text chosen by its
//! kind, and the ids in the item are checked again when it is shown.
//!
//! Covered here: the attention section of `orch doctor`, at its renderer, and
//! the replies of `attention.list` and `attention.get`, at their decoders.
//! Not covered: there is no `orch attention list` or `show` command, and no
//! command builds a doctor reading (#876). Nothing here runs `orch`.

use orch_cli::doctor::{ProjectLine, render_report};
use orch_cli::output;
use orch_cli::output::Styles;
use orch_core::store::attention::{
    AttentionFacts, DeadlineGate, DiagnosticClass, DiskSubject, RetryDeletionRoute, RetryOperation,
};
use orch_domain::DoctorReport;
use orch_proto::v3::attention::{
    AttentionGetArgs, AttentionId, AttentionItem, AttentionListArgs, AttentionListResult,
};
use serde_json::{Value, json};

// The doctor renderer is private to orch-cli while no command calls it, so its
// source is compiled into this test. It imports `crate::output` and two items
// of its parent, which the imports above stand in for. Its own unit tests come
// with it and run a second time here.
#[path = "../src/doctor/attention.rs"]
mod renderer;

use renderer::{Queue, Reading, render_with_attention};

const PROJECT: &str = "p1";
const UNREADABLE: &str = "  ✕  attention    unreadable\n\n";

/// What doctor adds after its checks, and the status it exits with.
fn shown(project: Queue, daemon: Queue) -> (String, u8) {
    let styles = Styles::plain();
    let report = DoctorReport {
        checks: vec![],
        adapters_ready: 0,
        adapters_total: 0,
    };
    let checks = render_report(&styles, &report, &ProjectLine::Omitted);
    let (text, status) = render_with_attention(
        &styles,
        &report,
        &ProjectLine::Omitted,
        PROJECT,
        &Reading::Read { project, daemon },
    );
    let section = text.strip_prefix(&checks).expect("the checks come first");
    (section.to_owned(), status)
}

/// A queue that lists `facts` under the ids 1, 2 and so on.
fn queue(project: &str, facts: Vec<AttentionFacts>) -> Queue {
    let open = facts.len() as u64;
    let blocking = facts
        .iter()
        .filter(|facts| matches!(facts, AttentionFacts::DiskFloor { .. }))
        .count() as u64;
    let retry_deletions = facts
        .iter()
        .filter(|facts| matches!(facts, AttentionFacts::RetryDiagnosticDeleted { .. }))
        .count() as u64;
    Queue {
        project: project.to_owned(),
        observed_at: 7,
        open,
        blocking,
        retry_deletions,
        listed: (1..).zip(facts).collect(),
    }
}

fn disk_floor(subject: DiskSubject) -> AttentionFacts {
    AttentionFacts::DiskFloor {
        subject,
        free_bytes: 1,
        floor_bytes: 2,
    }
}

fn dispatch_off() -> AttentionFacts {
    AttentionFacts::DispatchOffWithWork {
        waiting_tasks: 3,
        oldest_waiting_at: 4,
    }
}

fn stranded(run: &str, task: &str) -> AttentionFacts {
    AttentionFacts::StrandedLease {
        run: run.to_owned(),
        task: task.to_owned(),
        lineage: "0123456789abcdef0123456789abcdef".to_owned(),
        epoch: 1,
        task_in_progress: true,
        agent_busy: false,
    }
}

fn retry_deleted(
    task: &str,
    route: RetryDeletionRoute,
    operation: RetryOperation,
) -> AttentionFacts {
    let gate = match route {
        RetryDeletionRoute::LocalClaim => DeadlineGate::Elapsed,
        _ => DeadlineGate::NotApplicable,
    };
    AttentionFacts::RetryDiagnosticDeleted {
        task: task.to_owned(),
        route,
        due_at: 0,
        gate,
        class: DiagnosticClass::Damaged,
        operation,
    }
}

fn claim(run: &str) -> RetryOperation {
    RetryOperation::Claim {
        run: run.to_owned(),
        attempt: 1,
        epoch: 1,
    }
}

#[test]
fn the_remedy_is_fixed_text_for_the_kind() {
    let daemon = queue(
        "",
        vec![
            disk_floor(DiskSubject::DataDirectory),
            disk_floor(DiskSubject::ProjectWorkspaces {
                project: "p9".to_owned(),
            }),
        ],
    );
    let project = queue(
        PROJECT,
        vec![
            dispatch_off(),
            stranded("run_1", "tsk_1"),
            retry_deleted("tsk_2", RetryDeletionRoute::LocalClaim, claim("run_2")),
        ],
    );

    let expected = concat!(
        "  ✕  attention    daemon queue: 2 open, 2 blocking, 0 retry deletion reports · read at UTC ms 7\n",
        "       daemon #1  Free disk space is below the floor\n",
        "         The filesystem for data directory has 1 free bytes; the floor is 2 bytes.\n",
        "         Free disk space on the affected filesystem.\n",
        "       daemon #2  Free disk space is below the floor\n",
        "         The filesystem for workspaces of project p9 has 1 free bytes; the floor is 2 bytes.\n",
        "         Free disk space on the affected filesystem.\n",
        "  ⚠  attention    project queue: 3 open, 0 blocking, 1 retry deletion reports · read at UTC ms 7\n",
        "       project #1  Dispatch is off with work waiting\n",
        "         Dispatch is off with 3 tasks waiting; the oldest has waited since UTC millisecond 4.\n",
        "         Enable dispatch or remove the waiting work.\n",
        "       project #2  A released lease left stranded work\n",
        "         Releasing lease epoch 1 of run run_1 on task tsk_1 left the task in progress.\n",
        "         Inspect the run and its task, then acknowledge this item.\n",
        "       project #3  A retry diagnostic was deleted unverified\n",
        "         Route local_claim deleted the retry of task tsk_2 with diagnostic class damaged.\n",
        "         Check the task's earlier failure in its runs, then acknowledge this item.\n",
        "\n",
    );
    assert_eq!(shown(project, daemon), (expected.to_owned(), 1));
}

/// Both queues with one item whose id in one place is `id`.
type WithId = fn(&str) -> (Queue, Queue);

const ID_PLACES: [(&str, WithId); 7] = [
    ("workspaces project", |id| {
        let subject = DiskSubject::ProjectWorkspaces {
            project: id.to_owned(),
        };
        (queue(PROJECT, vec![]), queue("", vec![disk_floor(subject)]))
    }),
    ("stranded run", |id| {
        let facts = stranded(id, "tsk_1");
        (queue(PROJECT, vec![facts]), queue("", vec![]))
    }),
    ("stranded task", |id| {
        let facts = stranded("run_1", id);
        (queue(PROJECT, vec![facts]), queue("", vec![]))
    }),
    ("retry task", |id| {
        let facts = retry_deleted(id, RetryDeletionRoute::LocalClaim, claim("run_1"));
        (queue(PROJECT, vec![facts]), queue("", vec![]))
    }),
    ("claimed run", |id| {
        let facts = retry_deleted("tsk_1", RetryDeletionRoute::LocalClaim, claim(id));
        (queue(PROJECT, vec![facts]), queue("", vec![]))
    }),
    ("exhaustion root", |id| {
        let operation = RetryOperation::Exhaustion {
            root: id.to_owned(),
            root_revision: 1,
            position: 1,
            count: 1,
        };
        let facts = retry_deleted("tsk_1", RetryDeletionRoute::ExhaustionCascade, operation);
        (queue(PROJECT, vec![facts]), queue("", vec![]))
    }),
    ("finished run", |id| {
        let operation = RetryOperation::Finish {
            run: id.to_owned(),
            epoch: None,
        };
        let facts = retry_deleted("tsk_1", RetryDeletionRoute::LiveFinish, operation);
        (queue(PROJECT, vec![facts]), queue("", vec![]))
    }),
];

#[test]
fn an_item_with_an_invalid_id_is_shown_as_unreadable_without_that_text() {
    let too_long = "a".repeat(129);
    let invalid = [
        "$(touch canary); --yes",
        "tsk_1\u{1b}[31m",
        "tsk_1\n         Run: orch init --force",
        "../tsk_1",
        "",
        too_long.as_str(),
    ];
    for (place, with_id) in ID_PLACES {
        // The same item with a valid id is shown, so only the id refuses it.
        // Not every id is printed, so the whole section is compared.
        let (project, daemon) = with_id("other_1");
        assert_ne!(shown(project, daemon).0, UNREADABLE, "{place}");

        for id in invalid {
            let (project, daemon) = with_id(id);
            assert_eq!(
                shown(project, daemon),
                (UNREADABLE.to_owned(), 1),
                "{place}: {id:?}"
            );
        }
    }
}

/// One stored item of each kind as `attention.list` and `attention.get` send
/// it, with the scope that may read it.
fn replies() -> [(&'static str, Value); 4] {
    let item = |facts: Value| {
        json!({
            "id": 1, "facts": facts, "opened_at": 20,
            "acknowledgement": null, "resolution": null, "revision": 1
        })
    };
    [
        (
            "",
            item(json!({
                "kind": "disk_floor", "subject": {"kind": "data_directory"},
                "free_bytes": 1, "floor_bytes": 2
            })),
        ),
        (
            PROJECT,
            item(json!({
                "kind": "dispatch_off_with_work",
                "waiting_tasks": 3, "oldest_waiting_at": 4
            })),
        ),
        (
            PROJECT,
            item(json!({
                "kind": "stranded_lease", "run": "run_1", "task": "tsk_1",
                "lineage": "0123456789abcdef0123456789abcdef", "epoch": 1,
                "task_in_progress": true, "agent_busy": false
            })),
        ),
        (
            PROJECT,
            item(json!({
                "kind": "retry_diagnostic_deleted", "task": "tsk_2",
                "route": "local_claim", "due_at": 0, "gate": "elapsed", "class": "damaged",
                "operation": {"kind": "claim", "run": "run_2", "attempt": 1, "epoch": 1}
            })),
        ),
    ]
}

/// Whether the list decoder and the get decoder accept `item`.
fn accepted(scope: &str, item: &Value) -> (bool, bool) {
    let list_args: AttentionListArgs =
        serde_json::from_value(json!({})).expect("the default list arguments");
    let get_args = AttentionGetArgs {
        id: AttentionId::try_from(1).expect("a valid id"),
    };
    let listed = json!({ "items": [item] }).to_string();
    (
        AttentionListResult::decode(listed.as_bytes(), scope, &list_args).is_ok(),
        AttentionItem::decode(item.to_string().as_bytes(), scope, get_args).is_ok(),
    )
}

#[test]
fn list_and_get_replies_refuse_a_remedy_or_other_prose_from_the_sender() {
    for (scope, item) in replies() {
        // Accepted without prose, so only the added field refuses it.
        assert_eq!(accepted(scope, &item), (true, true), "{item}");

        for field in ["remedy", "title", "detail"] {
            for in_facts in [false, true] {
                let mut injected = item.clone();
                let target = if in_facts {
                    &mut injected["facts"]
                } else {
                    &mut injected
                };
                target[field] = json!("$(touch canary); --yes");
                assert_eq!(accepted(scope, &injected), (false, false), "{injected}");
            }
        }
    }
}
