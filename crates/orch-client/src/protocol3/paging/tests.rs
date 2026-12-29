use super::order::{self, Restored, Row};
use super::*;
use orch_domain::{Goal, GoalStatus};
use orch_proto::error::{ErrorCode, Execution};
use orch_proto::frame::RequestId;
use orch_proto::v3::page::{Position, Positioned, invalid_cursor_error};
use orch_proto::v3::revision::{Revision, Versioned};
use std::collections::VecDeque;
use std::num::NonZeroU64;

fn frame(raw: &str) -> OkFrame3 {
    let body = serde_json::value::RawValue::from_string(raw.to_owned()).expect("JSON text");
    OkFrame3::applied(RequestId(NonZeroU64::MIN), body, 7)
}

fn page(ids: &[&str], next: Option<&str>) -> Page<String> {
    Page {
        items: ids.iter().map(|id| (*id).to_owned()).collect(),
        next_cursor: next.map(|token| Cursor::new(token).expect("a cursor")),
        total: None,
    }
}

/// Walk over scripted answers, and the cursor of each request made.
async fn walk(
    answers: Vec<Result<Page<String>, ErrorBody>>,
) -> (Result<Vec<String>, WalkError>, Vec<Option<String>>) {
    let mut answers: VecDeque<_> = answers.into();
    let mut asked = Vec::new();
    let walked = walk_all(
        async |cursor: Option<Cursor>| {
            asked.push(cursor.map(|cursor| cursor.as_str().to_owned()));
            answers.pop_front().expect("no request beyond the script")
        },
        String::as_str,
    )
    .await;
    assert!(answers.is_empty(), "every scripted answer is used");
    (walked, asked)
}

fn cursor(token: &str) -> Option<String> {
    Some(token.to_owned())
}

#[tokio::test]
async fn a_walk_reads_every_page_in_turn() {
    let (walked, asked) = walk(vec![
        Ok(page(&["a", "b"], Some("one"))),
        Ok(page(&["c"], Some("two"))),
        Ok(page(&[], None)),
    ])
    .await;
    assert_eq!(walked, Ok(vec!["a".into(), "b".into(), "c".into()]));
    assert_eq!(asked, [None, cursor("one"), cursor("two")]);
}

#[tokio::test]
async fn a_refused_resume_drops_the_partial_list_and_starts_again() {
    let (walked, asked) = walk(vec![
        Ok(page(&["a"], Some("stale"))),
        Err(invalid_cursor_error()),
        Ok(page(&["b"], None)),
    ])
    .await;
    assert_eq!(walked, Ok(vec!["b".into()]));
    assert_eq!(asked, [None, cursor("stale"), None]);
}

#[tokio::test]
async fn four_refused_resumes_end_the_walk() {
    let answers = (0..=MAX_RESTARTS)
        .flat_map(|_| [Ok(page(&["a"], Some("stale"))), Err(invalid_cursor_error())])
        .collect();
    let (walked, _) = walk(answers).await;
    let error = walked.expect_err("no list");
    assert_eq!(error, WalkError::RestartsExhausted { attempts: 4 });
    assert_eq!(error.exit_code(), 1);
}

#[tokio::test]
async fn a_refused_first_page_is_the_answer() {
    let (walked, asked) = walk(vec![Err(invalid_cursor_error())]).await;
    assert_eq!(walked, Err(WalkError::Daemon(invalid_cursor_error())));
    assert_eq!(asked, [None]);
}

#[tokio::test]
async fn pages_that_do_not_continue_each_other_show_nothing() {
    for answers in [
        // A row not after the last one.
        vec![Ok(page(&["b"], Some("one"))), Ok(page(&["b"], None))],
        vec![Ok(page(&["b", "a"], None))],
        // A cursor that did not advance.
        vec![Ok(page(&["a"], Some("one"))), Ok(page(&["b"], Some("one")))],
    ] {
        assert_eq!(walk(answers).await.0, Err(WalkError::OutOfOrder));
    }
    let (walked, _) = walk(vec![Ok(page(&[], Some("one")))]).await;
    assert_eq!(walked, Err(WalkError::NoProgress));
}

#[test]
fn a_usable_page_is_decoded() {
    let decoded: Page<String> =
        decode_page(&frame(r#"{"items":["a","b"],"next_cursor":"one"}"#), 2).expect("a page");
    assert_eq!(decoded, page(&["a", "b"], Some("one")));
}

#[test]
fn an_unusable_page_is_refused() {
    let long = format!(r#"{{"items":[],"next_cursor":"{}"}}"#, "x".repeat(513));
    let deep = format!(
        r#"{{"items":{}{}}}"#,
        "[".repeat(MAX_DEPTH + 1),
        "]".repeat(MAX_DEPTH + 1)
    );
    for raw in [
        "null",
        r#"["a"]"#,
        r#""a""#,
        "{}",
        r#"{"items":{}}"#,
        r#"{"items":["a"],"items":["b"]}"#,
        r#"{"items":["a"],"more":true}"#,
        r#"{"items":[1]}"#,
        r#"{"items":["a","b","c"]}"#,
        r#"{"items":[],"next_cursor":""}"#,
        &long,
        &deep,
    ] {
        assert!(
            decode_page::<String>(&frame(raw), 2).is_err(),
            "{raw} was accepted"
        );
    }
}

#[test]
fn a_replayed_or_truncated_page_is_refused() {
    let id = RequestId(NonZeroU64::MIN);
    let body = serde_json::value::RawValue::from_string(r#"{"items":[]}"#.into()).expect("JSON");
    for reply in [
        OkFrame3::replay(id, body, 7),
        OkFrame3::replay_without_result(id, 7),
    ] {
        assert!(decode_page::<String>(&reply, 2).is_err());
    }
}

fn goal(id: &str, position: Option<u64>) -> Row<Goal> {
    Versioned {
        entity: Positioned {
            entity: Goal {
                id: id.into(),
                title: "invented".into(),
                description: String::new(),
                status: GoalStatus::Active,
                assignee: None,
                created_at: "2026-01-01T00:00:00.000Z".into(),
                updated_at: None,
            },
            position: position.map(|position| Position::new(position).expect("positive")),
        },
        revision: Revision::new(1).expect("positive"),
    }
}

#[test]
fn equal_keys_keep_the_order_of_saves() {
    let ids = |restored: Restored<Goal>| -> Vec<String> {
        restored.into_rows().into_iter().map(|g| g.id).collect()
    };
    let positioned = order::goals(vec![goal("goal_a", Some(2)), goal("goal_b", Some(1))]);
    assert!(matches!(positioned, Restored::Legacy(_)));
    assert_eq!(ids(positioned), ["goal_b", "goal_a"]);

    let missing = order::goals(vec![goal("goal_a", Some(2)), goal("goal_b", None)]);
    assert!(matches!(missing, Restored::Received(_)));
    assert_eq!(ids(missing), ["goal_a", "goal_b"]);
}

#[test]
fn a_daemon_refusal_keeps_its_own_exit_status() {
    let refused = WalkError::Daemon(ErrorBody::new(
        ErrorCode::InvalidArguments,
        "invented refusal",
        Execution::NotExecuted,
    ));
    assert_eq!(refused.exit_code(), 2);
    assert!(refused.render().contains("invented refusal"));
}
