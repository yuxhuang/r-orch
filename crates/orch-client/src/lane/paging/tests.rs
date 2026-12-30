use super::*;
use orch_domain::{
    AgentConfig, AgentStats, GoalStatus, LinkState, MessageChannel, MessageStatus, RunStatus,
    TaskStatus, TeamStatus,
};
use orch_proto::bounded::Id;
use orch_proto::error::{ConnectFailure, ErrorBody, ErrorCode, Execution, NoDaemonDetail};
use orch_proto::frame::RequestId;
use orch_proto::ops::args;
use orch_proto::v3::page::{Cursor, Page, Position, Positioned, invalid_cursor_error};
use orch_proto::v3::revision::Revision;
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::num::NonZeroU64;

const EARLY: &str = "2026-01-01T00:00:00.000Z";
const LATE: &str = "2026-01-02T00:00:00.000Z";

fn id(text: &str) -> Id {
    Id::new(text).expect("an invented id")
}

fn task(id: &str, status: TaskStatus) -> Task {
    Task {
        id: id.into(),
        title: "invented".into(),
        description: "invented".into(),
        status,
        priority: 2,
        assignee: None,
        depends_on: Vec::new(),
        labels: Vec::new(),
        created_at: EARLY.into(),
        updated_at: EARLY.into(),
        attempts: 0,
        max_attempts: 3,
        workspace_mode: None,
        workspace: None,
        proof: None,
        review_criteria: None,
        review_results: None,
        scope: None,
        feedback: None,
        goal_id: None,
        attachments: None,
    }
}

fn goal(id: &str, status: GoalStatus) -> Goal {
    Goal {
        id: id.into(),
        title: "invented".into(),
        description: String::new(),
        status,
        assignee: None,
        created_at: EARLY.into(),
        updated_at: None,
    }
}

pub(in crate::lane) fn agent(id: &str) -> Agent {
    Agent {
        id: id.into(),
        name: format!("name-{id}"),
        adapter: "shell".into(),
        role: None,
        config: AgentConfig::default(),
        status: AgentStatus::Idle,
        current_task: None,
        autonomous: None,
        stats: AgentStats::default(),
        last_error: None,
        capabilities: Vec::new(),
        remote: None,
    }
}

fn team(id: &str, created_at: &str) -> Team {
    Team {
        id: id.into(),
        name: format!("name-{id}"),
        description: None,
        status: TeamStatus::Active,
        members: Vec::new(),
        task_pool: Vec::new(),
        lead_agent_id: "agt_lead".into(),
        created_at: created_at.into(),
        updated_at: LATE.into(),
        config: Default::default(),
    }
}

fn run(id: &str, started_at: &str) -> Run {
    Run {
        id: id.into(),
        task_id: "tsk_a".into(),
        agent_id: "agt_a".into(),
        attempt: 1,
        status: RunStatus::Running,
        started_at: started_at.into(),
        finished_at: None,
        workspace_path: "/invented".into(),
        prompt: "invented".into(),
        pid: None,
        process_start: None,
        error: None,
        error_kind: None,
        tokens: None,
    }
}

fn message(id: &str, created_at: &str) -> Message {
    Message {
        id: id.into(),
        channel: MessageChannel::Direct,
        from_agent_id: "agt_a".into(),
        to_agent_id: Some("agt_b".into()),
        subject: "invented".into(),
        body: "invented".into(),
        created_at: created_at.into(),
        expires_at: None,
        status: MessageStatus::Pending,
        delivered_at: None,
        team_id: None,
        reply_to: None,
    }
}

fn context(key: &str) -> ContextEntry {
    ContextEntry {
        key: key.into(),
        value: "invented".into(),
        created_at: EARLY.into(),
        updated_at: EARLY.into(),
        ttl_ms: None,
        expires_at: None,
    }
}

fn versioned<T>(entity: T) -> Versioned<T> {
    Versioned {
        entity,
        revision: Revision::new(4).expect("positive"),
    }
}

/// The wire rows of a list whose rows carry `position`.
pub(in crate::lane) fn positioned<T: Serialize + Clone>(rows: &[(&T, u64)]) -> Vec<Value> {
    rows.iter()
        .map(|(entity, position)| {
            let row = versioned(Positioned {
                entity: (*entity).clone(),
                position: Some(Position::new(*position).expect("positive")),
            });
            serde_json::to_value(row).expect("a row")
        })
        .collect()
}

pub(in crate::lane) fn plain<T: Serialize + Clone>(rows: &[&T]) -> Vec<Value> {
    rows.iter()
        .map(|entity| serde_json::to_value(versioned((*entity).clone())).expect("a row"))
        .collect()
}

pub(in crate::lane) fn body(items: &[Value], next: Option<&str>) -> String {
    let page = Page {
        items: items.to_vec(),
        next_cursor: next.map(|token| Cursor::new(token).expect("a cursor")),
        total: None,
    };
    serde_json::to_string(&page).expect("a page")
}

fn frame(raw: String) -> OkFrame3 {
    let raw = serde_json::value::RawValue::from_string(raw).expect("JSON text");
    OkFrame3::applied(RequestId(NonZeroU64::MIN), raw, 7)
}

type Answer = Result<String, ClientError>;
type Asked = Vec<(Value, PageArgs)>;

/// [`list_all`] over scripted page bodies, and each request it made.
async fn listed(request: Request, answers: Vec<Answer>) -> (Result<Listed, ClientError>, Asked) {
    let mut answers: VecDeque<_> = answers.into();
    let mut asked = Vec::new();
    let result = list_all(request, async |sent, page| {
        asked.push((serde_json::to_value(&sent).expect("a request"), page));
        answers
            .pop_front()
            .expect("no request beyond the script")
            .map(frame)
    })
    .await;
    assert!(answers.is_empty(), "every scripted answer is used");
    (result, asked)
}

pub(in crate::lane) fn page_args(cursor: Option<&str>) -> PageArgs {
    PageArgs {
        limit: 1000,
        cursor: cursor.map(|token| Cursor::new(token).expect("a cursor")),
        sort: Sort::Id,
        with_count: false,
    }
}

/// The nine operations with their filters set.
pub(in crate::lane) fn nine() -> [Request; 9] {
    [
        Request::TaskList(args::TaskListArgs {
            status: Some(TaskStatus::Todo),
            goal_id: Some(id("goal_a")),
        }),
        Request::GoalTasks(args::GoalTasksArgs { id: id("goal_a") }),
        Request::GoalList(args::GoalListArgs {
            status: Some(GoalStatus::Active),
        }),
        Request::AgentList(args::AgentListArgs {}),
        Request::TeamList(args::TeamListArgs {}),
        Request::RunList(args::RunListArgs {
            task_id: Some(id("tsk_a")),
            agent_id: Some(id("agt_a")),
            since_ms: Some(1000),
            limit: None,
        }),
        Request::MessageList(args::MessageListArgs {
            agent_id: Some(id("agt_a")),
        }),
        Request::MessageInbox(args::MessageInboxArgs {
            agent_id: id("agt_a"),
        }),
        Request::ContextList(args::ContextListArgs {}),
    ]
}

/// Two pages of `request` in the order of the walk, and the list protocol 2
/// would answer: its order differs from the walk's wherever 1.0's does.
pub(in crate::lane) fn two_pages(request: &Request) -> (Vec<Value>, Vec<Value>, Listed) {
    match request {
        Request::TaskList(_) | Request::GoalTasks(_) => {
            let a = task("tsk_a", TaskStatus::Done);
            let b = task("tsk_b", TaskStatus::Todo);
            let c = task("tsk_c", TaskStatus::InProgress);
            (
                positioned(&[(&a, 1), (&b, 2)]),
                positioned(&[(&c, 3)]),
                Listed::Tasks(vec![c, b, a]),
            )
        }
        Request::GoalList(_) => {
            let a = goal("goal_a", GoalStatus::Active);
            let b = goal("goal_b", GoalStatus::Active);
            let c = goal("goal_c", GoalStatus::Active);
            (
                positioned(&[(&a, 3), (&b, 2)]),
                positioned(&[(&c, 1)]),
                Listed::Goals(vec![c, b, a]),
            )
        }
        Request::AgentList(_) => {
            let (a, b, c) = (agent("agt_a"), agent("agt_b"), agent("agt_c"));
            (
                positioned(&[(&a, 3), (&b, 1)]),
                positioned(&[(&c, 2)]),
                Listed::Agents(vec![b, c, a]),
            )
        }
        Request::TeamList(_) => {
            let a = team("team_a", LATE);
            let b = team("team_b", LATE);
            let c = team("team_c", EARLY);
            (plain(&[&a, &b]), plain(&[&c]), Listed::Teams(vec![c, a, b]))
        }
        Request::RunList(_) => {
            let a = run("run_a", EARLY);
            let b = run("run_b", EARLY);
            let c = run("run_c", LATE);
            (plain(&[&a, &b]), plain(&[&c]), Listed::Runs(vec![c, a, b]))
        }
        Request::MessageList(_) | Request::MessageInbox(_) => {
            let a = message("msg_a", LATE);
            let b = message("msg_b", EARLY);
            let c = message("msg_c", EARLY);
            (
                positioned(&[(&a, 1), (&b, 3)]),
                positioned(&[(&c, 2)]),
                Listed::Messages(vec![c, b, a]),
            )
        }
        Request::ContextList(_) => {
            let (a, b, c) = (context("a"), context("b"), context("c"));
            (
                plain(&[&a, &b]),
                plain(&[&c]),
                Listed::Context(vec![a, b, c]),
            )
        }
        other => panic!("{} is not a paged list", other.name()),
    }
}

pub(in crate::lane) fn empty(request: &Request) -> Listed {
    match two_pages(request).2 {
        Listed::Tasks(_) => Listed::Tasks(Vec::new()),
        Listed::Goals(_) => Listed::Goals(Vec::new()),
        Listed::Agents(_) => Listed::Agents(Vec::new()),
        Listed::Teams(_) => Listed::Teams(Vec::new()),
        Listed::Runs(_) => Listed::Runs(Vec::new()),
        Listed::Messages(_) => Listed::Messages(Vec::new()),
        Listed::Context(_) => Listed::Context(Vec::new()),
    }
}

fn not_executed_reply(result: Result<Listed, ClientError>) {
    let error = result.expect_err("no list");
    assert!(
        matches!(&error, ClientError::Remote(body) if body.execution == Execution::NotExecuted),
        "{error:?}"
    );
    assert_eq!(error.exit_code(), 1);
}

#[tokio::test]
async fn every_list_reads_both_pages_and_answers_in_the_1_0_order() {
    for request in nine() {
        let name = request.name();
        let sent = serde_json::to_value(&request).expect("a request");
        let (first, second, expected) = two_pages(&request);
        let (result, asked) = listed(
            request,
            vec![Ok(body(&first, Some("next"))), Ok(body(&second, None))],
        )
        .await;
        assert_eq!(result.expect(name), expected, "{name}");
        assert_eq!(
            asked,
            [
                (sent.clone(), page_args(None)),
                (sent, page_args(Some("next")))
            ],
            "{name} keeps its filters on every page"
        );
    }
}

#[tokio::test]
async fn every_list_can_be_empty() {
    for request in nine() {
        let name = request.name();
        let expected = empty(&request);
        let (result, _) = listed(request, vec![Ok(body(&[], None))]).await;
        assert_eq!(result.expect(name), expected, "{name}");
    }
}

#[tokio::test]
async fn an_unusable_reply_to_any_list_shows_nothing() {
    for request in nine() {
        let (first, _, _) = two_pages(&request);
        for second in [
            "[]".to_owned(),
            r#"{"items":[{}]}"#.to_owned(),
            // The first page again: rows that do not continue the walk.
            body(&first, None),
            body(&[], Some("further")),
        ] {
            let (result, _) = listed(
                request.clone(),
                vec![Ok(body(&first, Some("next"))), Ok(second)],
            )
            .await;
            not_executed_reply(result);
        }
    }
}

#[tokio::test]
async fn a_row_that_repeats_a_member_is_refused() {
    let request = Request::ContextList(args::ContextListArgs {});
    let row = plain(&[&context("a")])[0].to_string();
    let repeated = row.replacen("\"revision\":4", "\"revision\":4,\"revision\":9", 1);
    assert_ne!(repeated, row);
    let (result, _) = listed(request, vec![Ok(format!("{{\"items\":[{repeated}]}}"))]).await;
    not_executed_reply(result);
}

#[tokio::test]
async fn every_list_restarts_on_a_refused_resume_and_gives_up_on_the_fourth() {
    for request in nine() {
        let name = request.name();
        let (first, second, expected) = two_pages(&request);
        let stale = || Ok(body(&first, Some("stale")));
        let refused = || Err(ClientError::Remote(invalid_cursor_error()));

        let (result, asked) = listed(
            request.clone(),
            vec![
                stale(),
                refused(),
                Ok(body(&first, Some("fresh"))),
                Ok(body(&second, None)),
            ],
        )
        .await;
        assert_eq!(result.expect(name), expected, "{name}");
        let cursors: Vec<_> = asked.into_iter().map(|(_, page)| page).collect();
        assert_eq!(
            cursors,
            [
                page_args(None),
                page_args(Some("stale")),
                page_args(None),
                page_args(Some("fresh"))
            ],
            "{name}"
        );

        let answers = (0..4).flat_map(|_| [stale(), refused()]).collect();
        not_executed_reply(listed(request, answers).await.0);
    }
}

#[tokio::test(start_paused = true)]
async fn the_callback_walk_shares_one_completion_deadline() {
    let request = Request::ContextList(args::ContextListArgs {});
    let mut asked = Vec::new();
    let started = Instant::now();
    let result = list_all(request, async |_, page| {
        let first = page.cursor.is_none();
        asked.push(page);
        tokio::time::sleep(LIST_COMPLETION_TIMEOUT * 2 / 3).await;
        let raw = if first {
            body(&plain(&[&context("first")]), Some("next"))
        } else {
            body(&plain(&[&context("second")]), None)
        };
        Ok(frame(raw))
    })
    .await;
    not_executed_reply(result);
    assert_eq!(started.elapsed(), LIST_COMPLETION_TIMEOUT);
    assert_eq!(asked, [page_args(None), page_args(Some("next"))]);
}

#[tokio::test]
async fn a_daemon_refusal_of_any_list_comes_back_unchanged() {
    for request in nine() {
        // A first page has no cursor to lose, so this is not a restart.
        let refusal = invalid_cursor_error();
        let (result, asked) =
            listed(request, vec![Err(ClientError::Remote(refusal.clone()))]).await;
        let error = result.expect_err("refused");
        assert!(
            matches!(&error, ClientError::Remote(body) if *body == refusal),
            "{error:?}"
        );
        assert_eq!(asked.len(), 1);
    }
}

#[tokio::test]
async fn a_lost_reply_ends_the_walk_as_not_executed_without_another_request() {
    for request in nine() {
        let (first, _, _) = two_pages(&request);
        let lost = ClientError::Connection(ConnectFailure::NoDaemon {
            project_root: "/invented".into(),
            detail: NoDaemonDetail::RequestOutcomeUnknown,
        });
        let (result, asked) =
            listed(request, vec![Ok(body(&first, Some("next"))), Err(lost)]).await;
        let error = result.expect_err("no list");
        assert!(
            matches!(&error, ClientError::Remote(body) if body.execution == Execution::NotExecuted),
            "{error:?}"
        );
        assert_eq!(asked.len(), 2);
    }
}

#[tokio::test]
async fn a_refusal_of_unknown_execution_ends_the_walk_as_not_executed() {
    for request in nine() {
        let (first, _, _) = two_pages(&request);
        let sent = ErrorBody::new(ErrorCode::General, "invented", Execution::Unknown);
        let answers = vec![
            Ok(body(&first, Some("next"))),
            Err(ClientError::Remote(sent.clone())),
        ];
        let (result, _) = listed(request, answers).await;
        let error = result.expect_err("no list");
        let expected = ErrorBody {
            execution: Execution::NotExecuted,
            ..sent
        };
        assert!(
            matches!(&error, ClientError::Remote(body) if *body == expected),
            "{error:?}"
        );
    }
}

#[tokio::test]
async fn the_run_cap_is_applied_to_the_newest_and_never_sent() {
    let (older, newer) = (run("run_a", EARLY), run("run_b", LATE));
    let request = Request::RunList(args::RunListArgs {
        task_id: None,
        agent_id: None,
        since_ms: None,
        limit: Some(1),
    });
    let (result, asked) = listed(request, vec![Ok(body(&plain(&[&older, &newer]), None))]).await;
    assert_eq!(result.expect("runs"), Listed::Runs(vec![newer]));
    let uncapped = Request::RunList(args::RunListArgs {
        task_id: None,
        agent_id: None,
        since_ms: None,
        limit: None,
    });
    assert_eq!(
        asked[0].0,
        serde_json::to_value(uncapped).expect("a request")
    );
}

#[tokio::test]
async fn an_operation_that_is_not_a_list_sends_nothing() {
    let (result, asked) = listed(
        Request::TaskGet(args::TaskGetArgs { id: id("tsk_a") }),
        Vec::new(),
    )
    .await;
    assert!(matches!(result, Err(ClientError::InvalidArguments(_))));
    assert!(asked.is_empty());
}

/// Frontends move requests across threads, so a list future must be `Send`.
#[test]
fn a_list_future_can_cross_threads() {
    fn assert_send<T: Send>(_: &T) {}
    let [request, ..] = nine();
    let future = list_all(request, async |_, _| {
        Err(ClientError::InvalidArguments("never polled".into()))
    });
    assert_send(&future);
}

#[test]
fn remote_agents_follow_the_stored_ones_as_protocol_2_shows_them() {
    let remote: RemoteStatus = serde_json::from_value(json!({
        "alias": "peer", "addr": "invented", "online": false,
        "last_seen": null, "last_error": null, "peer_name": null,
        "instance_id": null, "os": null,
        "agents": [serde_json::to_value(agent("agt_r")).expect("an agent")]
    }))
    .expect("a remote status");
    assert_eq!(remote.link_state, LinkState::default());

    let mut expected = agent("agt_r");
    expected.id = "agt_r@peer".into();
    expected.name = "name-agt_r@peer".into();
    expected.adapter = "remote".into();
    expected.autonomous = Some(false);
    expected.status = AgentStatus::Offline;
    expected.remote = Some(RemoteRef {
        alias: "peer".into(),
        online: false,
    });
    assert_eq!(
        append_remote_agents(vec![agent("agt_a")], vec![remote]),
        [agent("agt_a"), expected]
    );
}
