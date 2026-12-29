//! Inactive protocol-3 client bindings for `task.list` and `goal.tasks`
//! (spec R49, R97; plan T17, T24).
//!
//! Active CLI, TUI, web and MCP commands still speak protocol 2 and do not call
//! this module.
//!
//! Two layers are provided:
//! - [`list_tasks_with_caller`] and [`list_goal_tasks_with_caller`] isolate the
//!   protocol-3 call seam `(Request, PageArgs) -> Result<OkFrame3, ClientError>`.
//!   This matches both [`orch_client::protocol3::invoke`] and the session-lane
//!   `orch_client::protocol3::call::Session::call` contract defined in
//!   `tsk_VEZusjq` (which is not stacked on this commit).
//! - [`invoke_task_list`], [`invoke_goal_tasks`],
//!   [`invoke_task_list_with_transport`] and [`invoke_goal_tasks_with_transport`]
//!   connect directly to the inactive unary caller in
//!   [`orch_client::protocol3`], which handles protocol-3 handshake, `RequestFrame3`
//!   framing and R97 `result_chunk` stream reassembly.
//!
//! Failure handling:
//! - Invalid `--limit` / `--cursor` flags fail before any call is made.
//! - A daemon refusal (`ClientError::Remote`) flows through [`super::list_tasks`] /
//!   [`super::list_goal_tasks`], so a walk resume restarts on `invalid cursor`
//!   (up to [`super::super::MAX_RESTARTS`] times) while discarding buffered rows;
//!   first-page refusals, non-cursor refusals and explicit pages end immediately.
//! - Non-remote client errors (connection/handshake/skew/transport loss, R97
//!   chunk corruption or invalid frame arguments) and malformed `ok` payloads
//!   never trigger a cursor restart and never return a partial result.

use std::collections::HashSet;
use std::fmt;
use std::num::NonZeroU64;

use orch_client::protocol3;
use orch_client::{ClientConfig, ClientError, Project, Transport};
use orch_domain::Task;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::{MAX_DEPTH, RequestId};
use orch_proto::handshake::{Caller, SessionMode};
use orch_proto::ndjson;
use orch_proto::ops::Request;
use orch_proto::ops::args::{GoalTasksArgs, TaskListArgs};
use orch_proto::v3::config_definition::AgentLimitArgs;
use orch_proto::v3::page::{Page, PageArgs};
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::response::OkFrame3;
use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};

use super::order::Row;
use super::{
    ListFlagError, ListFlags, TaskList, TaskListError, WalkError, list_goal_tasks, list_tasks,
};

/// Why a protocol-3 `task.list` or `goal.tasks` request gave no list.
#[derive(Debug)]
pub enum TaskListClientError {
    /// `--limit` or `--cursor` was refused before any request was sent.
    Flags(ListFlagError),
    /// The walk failed or the daemon refused the request. No partial result is
    /// returned.
    List(WalkError),
    /// Connection, transport, handshake, protocol skew, R97 stream, or argument
    /// error from the protocol-3 client. Daemon refusals (`ClientError::Remote`)
    /// are routed through [`Self::List`] so walk restarts and daemon exit codes
    /// apply consistently.
    Client(ClientError),
    /// The daemon returned an `ok` frame whose payload was not a valid
    /// protocol-3 task page (non-object JSON, duplicate keys, unknown fields,
    /// invalid `revision` or `position`, unexpected replay/truncation flag,
    /// over-limit page, or malformed task row).
    InvalidReply(&'static str),
}

impl fmt::Display for TaskListClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Flags(error) => error.fmt(f),
            Self::List(error) => error.fmt(f),
            Self::Client(error) => error.fmt(f),
            Self::InvalidReply(reason) => {
                write!(f, "cannot read the daemon's task page: {reason}")
            }
        }
    }
}

impl std::error::Error for TaskListClientError {}

impl TaskListClientError {
    /// CLI exit status matching the client and walk error boundaries:
    /// `2` for flag/argument errors, the daemon's exit code for daemon refusals,
    /// `7` for connection/transport/stream loss, and `1` for walk or reply errors.
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::Flags(_) => 2,
            Self::List(error) => error.exit_code(),
            Self::Client(error) => error.exit_code(),
            Self::InvalidReply(_) => 1,
        }
    }

    /// Rendered error block with terminal-safe escaping.
    pub fn render(&self, agent_context: bool) -> String {
        match self {
            Self::Flags(error) => format!("  ✕ {error}"),
            Self::List(error) => error.render(),
            Self::Client(error) => error.render(agent_context),
            Self::InvalidReply(_) => format!("  ✕ {self}"),
        }
    }
}

/// Build one protocol-3 paged read frame (`key: None`, `expected_revision: None`,
/// `page: Some(page)`).
pub fn request_frame(id: RequestId, req: Request, page: PageArgs) -> RequestFrame3 {
    RequestFrame3 {
        id,
        key: None,
        req,
        expected_revision: None,
        page: Some(page),
        agent_limit: AgentLimitArgs::default(),
    }
}

/// Strictly decode one protocol-3 `task.list` or `goal.tasks` reply frame.
///
/// Rejects replayed/truncated flags (not valid on reads), non-object outer JSON,
/// nesting past [`MAX_DEPTH`], duplicate object keys anywhere in the payload,
/// unknown page fields, missing/invalid `revision`, malformed `position`, and
/// pages with more rows than `max_items`.
pub fn decode_task_page(ok: &OkFrame3, max_items: u32) -> Result<Page<Row<Task>>, &'static str> {
    if ok.replayed || ok.result_truncated {
        return Err("a paged task read cannot be replayed or truncated");
    }
    let raw = ok.ok.get();
    if !raw.trim_ascii_start().starts_with('{') {
        return Err("reply body is not a JSON object");
    }
    ndjson::check_depth(raw.as_bytes(), MAX_DEPTH).map_err(|_| "reply body nests too deeply")?;
    reject_duplicate_keys(raw)?;
    let page: Page<Row<Task>> =
        serde_json::from_str(raw).map_err(|_| "reply body is not a valid task page")?;
    if page.items.len() > max_items as usize {
        return Err("page returned more items than requested");
    }
    Ok(page)
}

/// Connect `task.list` paging to any protocol-3 caller returning
/// `Result<OkFrame3, ClientError>` (both [`orch_client::protocol3::invoke`] and
/// the `tsk_VEZusjq` `protocol3::call::Session::call` contract).
pub async fn list_tasks_with_caller(
    filters: TaskListArgs,
    flags: ListFlags,
    mut call: impl AsyncFnMut(Request, PageArgs) -> Result<OkFrame3, ClientError>,
) -> Result<TaskList, TaskListClientError> {
    let mut abort: Option<TaskListClientError> = None;
    let listed = list_tasks(filters, flags, async |sent, page| {
        let limit = page.limit;
        match call(Request::TaskList(sent), page).await {
            Ok(ok) => match decode_task_page(&ok, limit) {
                Ok(decoded) => Ok(decoded),
                Err(reason) => {
                    abort = Some(TaskListClientError::InvalidReply(reason));
                    Err(aborted_sentinel())
                }
            },
            Err(ClientError::Remote(body)) => Err(body),
            Err(other) => {
                abort = Some(TaskListClientError::Client(other));
                Err(aborted_sentinel())
            }
        }
    })
    .await;
    finish_listed(listed, abort)
}

/// Connect `goal.tasks` paging to any protocol-3 caller returning
/// `Result<OkFrame3, ClientError>` (both [`orch_client::protocol3::invoke`] and
/// the `tsk_VEZusjq` `protocol3::call::Session::call` contract).
pub async fn list_goal_tasks_with_caller(
    goal: GoalTasksArgs,
    flags: ListFlags,
    mut call: impl AsyncFnMut(Request, PageArgs) -> Result<OkFrame3, ClientError>,
) -> Result<TaskList, TaskListClientError> {
    let mut abort: Option<TaskListClientError> = None;
    let listed = list_goal_tasks(goal, flags, async |sent, page| {
        let limit = page.limit;
        match call(Request::GoalTasks(sent), page).await {
            Ok(ok) => match decode_task_page(&ok, limit) {
                Ok(decoded) => Ok(decoded),
                Err(reason) => {
                    abort = Some(TaskListClientError::InvalidReply(reason));
                    Err(aborted_sentinel())
                }
            },
            Err(ClientError::Remote(body)) => Err(body),
            Err(other) => {
                abort = Some(TaskListClientError::Client(other));
                Err(aborted_sentinel())
            }
        }
    })
    .await;
    finish_listed(listed, abort)
}

/// Run `task.list` over the inactive protocol-3 unary client
/// ([`orch_client::protocol3::invoke`]).
pub async fn invoke_task_list(
    config: &ClientConfig,
    filters: TaskListArgs,
    flags: ListFlags,
) -> Result<TaskList, TaskListClientError> {
    let mut next_id = 1u64;
    list_tasks_with_caller(filters, flags, async |req, page| {
        let id = next_request_id(&mut next_id)?;
        protocol3::invoke(config, request_frame(id, req, page)).await
    })
    .await
}

/// Run `goal.tasks` over the inactive protocol-3 unary client
/// ([`orch_client::protocol3::invoke`]).
pub async fn invoke_goal_tasks(
    config: &ClientConfig,
    goal: GoalTasksArgs,
    flags: ListFlags,
) -> Result<TaskList, TaskListClientError> {
    let mut next_id = 1u64;
    list_goal_tasks_with_caller(goal, flags, async |req, page| {
        let id = next_request_id(&mut next_id)?;
        protocol3::invoke(config, request_frame(id, req, page)).await
    })
    .await
}

/// Harness seam for `task.list` over [`orch_client::protocol3::invoke_with_transport`].
/// Every page still passes the real protocol-3 handshake, project/version checks
/// and R97 chunk reassembly.
pub async fn invoke_task_list_with_transport<T: Transport + 'static>(
    project: &Project,
    caller: &Caller,
    mode: SessionMode,
    filters: TaskListArgs,
    flags: ListFlags,
    mut connect: impl AsyncFnMut() -> Result<T, ClientError>,
) -> Result<TaskList, TaskListClientError> {
    let mut next_id = 1u64;
    list_tasks_with_caller(filters, flags, async |req, page| {
        let id = next_request_id(&mut next_id)?;
        let frame = request_frame(id, req, page);
        protocol3::invoke_with_transport(project, caller, mode, frame, async || connect().await)
            .await
    })
    .await
}

/// Harness seam for `goal.tasks` over [`orch_client::protocol3::invoke_with_transport`].
/// Every page still passes the real protocol-3 handshake, project/version checks
/// and R97 chunk reassembly.
pub async fn invoke_goal_tasks_with_transport<T: Transport + 'static>(
    project: &Project,
    caller: &Caller,
    mode: SessionMode,
    goal: GoalTasksArgs,
    flags: ListFlags,
    mut connect: impl AsyncFnMut() -> Result<T, ClientError>,
) -> Result<TaskList, TaskListClientError> {
    let mut next_id = 1u64;
    list_goal_tasks_with_caller(goal, flags, async |req, page| {
        let id = next_request_id(&mut next_id)?;
        let frame = request_frame(id, req, page);
        protocol3::invoke_with_transport(project, caller, mode, frame, async || connect().await)
            .await
    })
    .await
}

fn next_request_id(counter: &mut u64) -> Result<RequestId, ClientError> {
    let id = NonZeroU64::new(*counter)
        .map(RequestId)
        .ok_or_else(|| ClientError::InvalidArguments("protocol 3 request id exhausted".into()))?;
    *counter = counter.checked_add(1).unwrap_or(0);
    Ok(id)
}

/// Non-cursor sentinel used solely to abort `walk_all` immediately when a
/// non-remote `ClientError` or `InvalidReply` occurs. Because its code is
/// `General`, `is_invalid_cursor` is always false and `walk_all` never restarts.
fn aborted_sentinel() -> ErrorBody {
    ErrorBody::new(
        ErrorCode::General,
        "client call aborted",
        Execution::NotExecuted,
    )
}

fn finish_listed(
    listed: Result<TaskList, TaskListError>,
    abort: Option<TaskListClientError>,
) -> Result<TaskList, TaskListClientError> {
    if let Some(error) = abort {
        return Err(error);
    }
    listed.map_err(|error| match error {
        TaskListError::Flags(flag) => TaskListClientError::Flags(flag),
        TaskListError::List(walk) => TaskListClientError::List(walk),
    })
}

/// Verify that no JSON object anywhere in `raw` repeats a key. `Versioned` and
/// `Positioned` deserialize via `serde_json::Map`, which otherwise lets a later
/// duplicate key overwrite an earlier one. Depth was already bounded by
/// `ndjson::check_depth`.
fn reject_duplicate_keys(raw: &str) -> Result<(), &'static str> {
    struct NoDuplicates;

    impl<'de> serde::Deserialize<'de> for NoDuplicates {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct V;

            impl<'de> Visitor<'de> for V {
                type Value = NoDuplicates;

                fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.write_str("a JSON value without duplicate object keys")
                }

                fn visit_bool<E>(self, _: bool) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_i64<E>(self, _: i64) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_u64<E>(self, _: u64) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_f64<E>(self, _: f64) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_str<E>(self, _: &str) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_unit<E>(self) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_seq<A: SeqAccess<'de>>(
                    self,
                    mut seq: A,
                ) -> Result<NoDuplicates, A::Error> {
                    while seq.next_element::<NoDuplicates>()?.is_some() {}
                    Ok(NoDuplicates)
                }

                fn visit_map<A: MapAccess<'de>>(
                    self,
                    mut map: A,
                ) -> Result<NoDuplicates, A::Error> {
                    let mut seen = HashSet::new();
                    while let Some(key) = map.next_key::<String>()? {
                        if !seen.insert(key) {
                            return Err(de::Error::custom("duplicate object key"));
                        }
                        let _ = map.next_value::<NoDuplicates>()?;
                    }
                    Ok(NoDuplicates)
                }
            }

            deserializer.deserialize_any(V)
        }
    }

    serde_json::from_str::<NoDuplicates>(raw)
        .map(|_| ())
        .map_err(|_| "reply body is malformed or contains duplicate keys")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pure in-memory unit and call-seam tests: no wire transport, no sockets,
    /// no daemon, no filesystem, no joined execution.
    mod unit {
        use std::collections::VecDeque;

        use super::*;
        use crate::list_paging::order::Restored;
        use orch_core::test_support::make_task;
        use orch_domain::TaskStatus;
        use orch_proto::bounded::Id;
        use orch_proto::error::{ConnectFailure, NoDaemonDetail};
        use orch_proto::v3::page::{Cursor, Position, Positioned, Sort, invalid_cursor_error};
        use orch_proto::v3::revision::{Revision, Versioned};
        use serde_json::{Value, json};

        const AT: &str = "2026-01-01T00:00:00.000Z";
        const LATER: &str = "2026-01-02T00:00:00.000Z";

        fn task(id: &str, status: TaskStatus, updated_at: &str) -> Task {
            let mut task = make_task();
            task.id = id.into();
            task.status = status;
            task.updated_at = updated_at.into();
            task
        }

        fn row(task: &Task, position: Option<u64>, revision: u64) -> Row<Task> {
            Versioned {
                entity: Positioned {
                    entity: task.clone(),
                    position: position.map(|p| Position::new(p).expect("positive position")),
                },
                revision: Revision::new(revision).expect("positive revision"),
            }
        }

        fn ok_frame(raw: &str) -> OkFrame3 {
            let body = serde_json::value::RawValue::from_string(raw.to_owned())
                .expect("test JSON payload is syntactically valid");
            OkFrame3::applied(RequestId(NonZeroU64::MIN), body, 7)
        }

        fn page_frame(rows: &[Row<Task>], next: Option<&str>) -> OkFrame3 {
            let page = Page {
                items: rows.to_vec(),
                next_cursor: next.map(|token| Cursor::new(token).expect("valid cursor")),
                total: None,
            };
            let body = serde_json::value::to_raw_value(&page).expect("page serializes");
            OkFrame3::applied(RequestId(NonZeroU64::MIN), body, 7)
        }

        fn no_daemon_error() -> ClientError {
            ClientError::Connection(ConnectFailure::NoDaemon {
                project_root: "/synthetic/project".into(),
                detail: NoDaemonDetail::RequestOutcomeUnknown,
            })
        }

        #[test]
        fn decode_task_page_accepts_valid_page_and_preserves_revisions_positions_and_cursor() {
            let a = task("tsk_a", TaskStatus::Todo, AT);
            let b = task("tsk_b", TaskStatus::Done, LATER);
            let expected_rows = [row(&a, Some(4), 9), row(&b, None, 2)];
            let frame = page_frame(&expected_rows, Some("cursor-1"));
            let decoded = decode_task_page(&frame, 2).expect("valid task page decodes");
            assert_eq!(decoded.items, expected_rows);
            assert_eq!(
                decoded.next_cursor.as_ref().map(Cursor::as_str),
                Some("cursor-1")
            );
            assert_eq!(decoded.total, None);
        }

        #[test]
        fn decode_task_page_rejects_malformed_and_smuggled_replies() {
            let a = task("tsk_a", TaskStatus::Todo, AT);
            let valid_row_json = serde_json::to_string(&row(&a, Some(3), 5)).expect("row JSON");
            let valid_page_json = format!(r#"{{"items":[{valid_row_json}]}}"#);

            let replayed = OkFrame3::replay(
                RequestId(NonZeroU64::MIN),
                serde_json::value::RawValue::from_string(valid_page_json.clone())
                    .expect("valid JSON"),
                7,
            );
            assert!(
                decode_task_page(&replayed, 10).is_err(),
                "replayed read must be refused"
            );

            let truncated = OkFrame3::replay_without_result(RequestId(NonZeroU64::MIN), 7);
            assert!(
                decode_task_page(&truncated, 10).is_err(),
                "truncated replay must be refused"
            );

            // Over-limit page: 2 items when only 1 was requested.
            let two_rows = page_frame(&[row(&a, Some(1), 1), row(&a, Some(2), 1)], None);
            assert!(
                decode_task_page(&two_rows, 1).is_err(),
                "more rows than requested limit must be refused"
            );

            // Duplicate revision inside row object (would otherwise be masked by serde_json::Map).
            let dup_rev =
                valid_row_json.replacen(r#""revision":5"#, r#""revision":5,"revision":99"#, 1);
            let dup_pos =
                valid_row_json.replacen(r#""position":3"#, r#""position":3,"position":1"#, 1);
            let dup_id =
                valid_row_json.replacen(r#""id":"tsk_a""#, r#""id":"tsk_a","id":"tsk_z""#, 1);
            let bad_pos_zero = valid_row_json.replacen(r#""position":3"#, r#""position":0"#, 1);
            let bad_pos_null = valid_row_json.replacen(r#""position":3"#, r#""position":null"#, 1);
            let bad_pos_str = valid_row_json.replacen(r#""position":3"#, r#""position":"3""#, 1);
            let bad_rev_zero = valid_row_json.replacen(r#""revision":5"#, r#""revision":0"#, 1);
            let missing_rev = valid_row_json.replacen(r#","revision":5"#, "", 1);
            let too_deep = format!(
                "{}{}{}",
                r#"{"a":"#.repeat(MAX_DEPTH + 1),
                "1",
                "}".repeat(MAX_DEPTH + 1)
            );
            let oversized_cursor = format!(r#"{{"items":[],"next_cursor":"{}"}}"#, "x".repeat(513));

            for (case, payload) in [
                ("null body", "null".to_owned()),
                ("positional array", "[[],null,null]".to_owned()),
                ("string body", r#""items""#.to_owned()),
                ("number body", "42".to_owned()),
                (
                    "unknown top-level field",
                    r#"{"items":[],"extra":1}"#.to_owned(),
                ),
                ("missing items", r#"{"next_cursor":"c"}"#.to_owned()),
                (
                    "duplicate top-level items",
                    r#"{"items":[],"items":[]}"#.to_owned(),
                ),
                (
                    "duplicate revision in row",
                    format!(r#"{{"items":[{dup_rev}]}}"#),
                ),
                (
                    "duplicate position in row",
                    format!(r#"{{"items":[{dup_pos}]}}"#),
                ),
                ("duplicate id in row", format!(r#"{{"items":[{dup_id}]}}"#)),
                ("zero position", format!(r#"{{"items":[{bad_pos_zero}]}}"#)),
                ("null position", format!(r#"{{"items":[{bad_pos_null}]}}"#)),
                ("string position", format!(r#"{{"items":[{bad_pos_str}]}}"#)),
                ("zero revision", format!(r#"{{"items":[{bad_rev_zero}]}}"#)),
                (
                    "missing revision",
                    format!(r#"{{"items":[{missing_rev}]}}"#),
                ),
                (
                    "empty next_cursor",
                    r#"{"items":[],"next_cursor":""}"#.to_owned(),
                ),
                ("oversized next_cursor", oversized_cursor),
                ("excessive nesting depth", too_deep),
            ] {
                assert!(
                    decode_task_page(&ok_frame(&payload), 10).is_err(),
                    "{case} must be rejected"
                );
            }
        }

        #[tokio::test]
        async fn caller_seam_walks_task_list_and_restores_legacy_order() {
            let a = task("tsk_a", TaskStatus::Todo, AT);
            let b = task("tsk_b", TaskStatus::Todo, AT);
            let c = task("tsk_c", TaskStatus::InProgress, AT);
            let filter = TaskListArgs {
                status: Some(TaskStatus::Todo),
                goal_id: Some(Id::new("goal_a").expect("valid goal id")),
            };
            let mut replies = VecDeque::from([
                Ok(page_frame(
                    &[row(&a, Some(3), 1), row(&b, Some(1), 2)],
                    Some("p2"),
                )),
                Ok(page_frame(&[row(&c, Some(2), 4)], None)),
            ]);
            let mut seen = Vec::new();
            let listed =
                list_tasks_with_caller(filter.clone(), ListFlags::default(), async |req, page| {
                    seen.push((req, page));
                    replies.pop_front().expect("scripted reply")
                })
                .await
                .expect("walk completes");

            assert!(replies.is_empty());
            assert_eq!(
                listed,
                TaskList::All(Restored::Legacy(vec![c.clone(), b.clone(), a.clone()]))
            );
            assert_eq!(seen.len(), 2);
            assert_eq!(seen[0].0, Request::TaskList(filter.clone()));
            assert_eq!(seen[0].1.limit, crate::list_paging::WALK_PAGE_LIMIT);
            assert_eq!(seen[0].1.sort, Sort::Id);
            assert_eq!(seen[0].1.cursor, None);
            assert_eq!(seen[1].0, Request::TaskList(filter));
            assert_eq!(seen[1].1.sort, Sort::Id);
            assert_eq!(seen[1].1.cursor.as_ref().map(Cursor::as_str), Some("p2"));

            // Plain entities carry neither position nor revision.
            let TaskList::All(Restored::Legacy(tasks)) = listed else {
                panic!("legacy walk expected");
            };
            for item in tasks {
                let Value::Object(obj) = serde_json::to_value(item).expect("task JSON") else {
                    panic!("task serializes as object");
                };
                assert!(!obj.contains_key("position"));
                assert!(!obj.contains_key("revision"));
            }
        }

        #[tokio::test]
        async fn caller_seam_explicit_page_preserves_revisions_order_and_cursor() {
            // Daemon default order here puts Done before InProgress; explicit page must not re-sort.
            let first = task("tsk_a", TaskStatus::Done, AT);
            let second = task("tsk_b", TaskStatus::InProgress, LATER);
            let rows = [row(&first, Some(9), 11), row(&second, Some(1), 12)];

            // Cursor-only defaults limit to 100 and uses Sort::Default.
            let mut asked = Vec::new();
            let mut replies = VecDeque::from([Ok(page_frame(&rows, Some("next-tok")))]);
            let listed = list_tasks_with_caller(
                TaskListArgs {
                    status: None,
                    goal_id: None,
                },
                ListFlags {
                    limit: None,
                    cursor: Some("cur-0".into()),
                },
                async |req, page| {
                    asked.push((req, page));
                    replies.pop_front().expect("one page reply")
                },
            )
            .await
            .expect("explicit task page succeeds");

            let expected = Page {
                items: vec![
                    Versioned {
                        entity: first.clone(),
                        revision: Revision::new(11).expect("positive revision"),
                    },
                    Versioned {
                        entity: second.clone(),
                        revision: Revision::new(12).expect("positive revision"),
                    },
                ],
                next_cursor: Some(Cursor::new("next-tok").expect("valid cursor")),
                total: None,
            };
            assert_eq!(listed, TaskList::Page(expected.clone()));
            assert_eq!(asked.len(), 1);
            assert_eq!(asked[0].1.limit, orch_proto::v3::page::DEFAULT_LIMIT);
            assert_eq!(asked[0].1.sort, Sort::Default);
            assert_eq!(
                asked[0].1.cursor.as_ref().map(Cursor::as_str),
                Some("cur-0")
            );

            // goal.tasks explicit page with limit=2 preserves goal_id, order, revisions, cursor.
            let goal = GoalTasksArgs {
                id: Id::new("goal_z").expect("valid goal id"),
            };
            let mut goal_asked = Vec::new();
            let mut goal_replies = VecDeque::from([Ok(page_frame(&rows, Some("next-tok")))]);
            let goal_listed = list_goal_tasks_with_caller(
                goal.clone(),
                ListFlags {
                    limit: Some(2),
                    cursor: Some("cur-1".into()),
                },
                async |req, page| {
                    goal_asked.push((req, page));
                    goal_replies.pop_front().expect("one goal page reply")
                },
            )
            .await
            .expect("explicit goal.tasks page succeeds");
            assert_eq!(goal_listed, TaskList::Page(expected));
            assert_eq!(goal_asked.len(), 1);
            assert_eq!(goal_asked[0].0, Request::GoalTasks(goal));
            assert_eq!(goal_asked[0].1.limit, 2);
            assert_eq!(goal_asked[0].1.sort, Sort::Default);
            assert_eq!(
                goal_asked[0].1.cursor.as_ref().map(Cursor::as_str),
                Some("cur-1")
            );
        }

        #[tokio::test]
        async fn caller_seam_restarts_on_invalid_cursor_and_discards_partial_buffer() {
            let stale = task("tsk_stale", TaskStatus::Todo, AT);
            let fresh = task("tsk_fresh", TaskStatus::Todo, AT);
            let goal = GoalTasksArgs {
                id: Id::new("goal_r").expect("valid goal id"),
            };

            // Resume invalid_cursor discards stale row and restarts with same goal.
            let mut replies = VecDeque::from([
                Ok(page_frame(&[row(&stale, Some(1), 1)], Some("stale-c"))),
                Err(ClientError::Remote(invalid_cursor_error())),
                Ok(page_frame(&[row(&fresh, Some(2), 3)], None)),
            ]);
            let mut seen = Vec::new();
            let listed = list_goal_tasks_with_caller(
                goal.clone(),
                ListFlags::default(),
                async |req, page| {
                    seen.push((req, page));
                    replies.pop_front().expect("reply")
                },
            )
            .await
            .expect("restarted walk completes");
            assert_eq!(listed, TaskList::All(Restored::Legacy(vec![fresh])));
            assert_eq!(seen.len(), 3);
            assert!(
                seen.iter()
                    .all(|(req, _)| *req == Request::GoalTasks(goal.clone()))
            );
            assert_eq!(seen[0].1.cursor, None);
            assert_eq!(
                seen[1].1.cursor.as_ref().map(Cursor::as_str),
                Some("stale-c")
            );
            assert_eq!(seen[2].1.cursor, None);

            // First-page invalid_cursor must NOT restart.
            let mut first_calls = 0usize;
            let err = list_tasks_with_caller(
                TaskListArgs {
                    status: None,
                    goal_id: None,
                },
                ListFlags::default(),
                async |_, _| {
                    first_calls += 1;
                    Err(ClientError::Remote(invalid_cursor_error()))
                },
            )
            .await
            .expect_err("first page refusal ends walk");
            assert_eq!(first_calls, 1);
            assert!(matches!(
                err,
                TaskListClientError::List(WalkError::Daemon(_))
            ));
            assert_eq!(err.exit_code(), 2);

            // Explicit --cursor refusal must NOT restart.
            let mut explicit_calls = 0usize;
            let err = list_goal_tasks_with_caller(
                goal.clone(),
                ListFlags {
                    limit: Some(5),
                    cursor: Some("stale".into()),
                },
                async |_, _| {
                    explicit_calls += 1;
                    Err(ClientError::Remote(invalid_cursor_error()))
                },
            )
            .await
            .expect_err("explicit page refusal does not restart");
            assert_eq!(explicit_calls, 1);
            assert!(matches!(
                err,
                TaskListClientError::List(WalkError::Daemon(_))
            ));

            // Fourth resume refusal exhausts restarts (4 attempts = 8 requests).
            let mut exhausted_calls = 0usize;
            let first_page = page_frame(&[row(&stale, Some(1), 1)], Some("c"));
            let mut exhausted_replies: VecDeque<_> = (0..4)
                .flat_map(|_| {
                    [
                        Ok(first_page.clone()),
                        Err(ClientError::Remote(invalid_cursor_error())),
                    ]
                })
                .collect();
            let err = list_tasks_with_caller(
                TaskListArgs {
                    status: None,
                    goal_id: None,
                },
                ListFlags::default(),
                async |_, _| {
                    exhausted_calls += 1;
                    exhausted_replies.pop_front().expect("reply")
                },
            )
            .await
            .expect_err("fourth refusal exhausts attempts");
            assert_eq!(exhausted_calls, 8);
            assert!(matches!(
                err,
                TaskListClientError::List(WalkError::RestartsExhausted { attempts: 4 })
            ));
            assert_eq!(err.exit_code(), 1);
        }

        #[tokio::test]
        async fn caller_seam_aborts_without_partial_result_on_client_or_decode_failure() {
            let a = task("tsk_a", TaskStatus::Todo, AT);
            let page1 = page_frame(&[row(&a, Some(1), 1)], Some("c1"));

            // Mid-walk transport / connection failure: must NOT restart and returns exit 7.
            let mut calls = 0usize;
            let mut replies = VecDeque::from([Ok(page1.clone()), Err(no_daemon_error())]);
            let err = list_tasks_with_caller(
                TaskListArgs {
                    status: None,
                    goal_id: None,
                },
                ListFlags::default(),
                async |_, _| {
                    calls += 1;
                    replies.pop_front().expect("reply")
                },
            )
            .await
            .expect_err("mid-walk connection error aborts");
            assert_eq!(calls, 2, "transport error must not trigger cursor restart");
            assert!(matches!(
                err,
                TaskListClientError::Client(ClientError::Connection(_))
            ));
            assert_eq!(err.exit_code(), 7);

            // Mid-walk malformed reply: must NOT restart and returns InvalidReply (exit 1).
            let mut bad_calls = 0usize;
            let mut bad_replies =
                VecDeque::from([Ok(page1.clone()), Ok(ok_frame(r#"{"items":[],"extra":1}"#))]);
            let err = list_goal_tasks_with_caller(
                GoalTasksArgs {
                    id: Id::new("goal_a").expect("valid goal id"),
                },
                ListFlags::default(),
                async |_, _| {
                    bad_calls += 1;
                    bad_replies.pop_front().expect("reply")
                },
            )
            .await
            .expect_err("mid-walk malformed page aborts");
            assert_eq!(bad_calls, 2, "malformed page must not trigger restart");
            assert!(matches!(err, TaskListClientError::InvalidReply(_)));
            assert_eq!(err.exit_code(), 1);

            // Mid-walk non-cursor daemon error preserves ErrorBody and does NOT restart.
            let daemon_err = ErrorBody::new(
                ErrorCode::StorageUnavailable,
                "storage unavailable",
                Execution::NotExecuted,
            )
            .with_hint("restart the daemon");
            let mut daemon_calls = 0usize;
            let mut daemon_replies =
                VecDeque::from([Ok(page1), Err(ClientError::Remote(daemon_err.clone()))]);
            let err = list_tasks_with_caller(
                TaskListArgs {
                    status: None,
                    goal_id: None,
                },
                ListFlags::default(),
                async |_, _| {
                    daemon_calls += 1;
                    daemon_replies.pop_front().expect("reply")
                },
            )
            .await
            .expect_err("mid-walk daemon error aborts");
            assert_eq!(daemon_calls, 2);
            match err {
                TaskListClientError::List(WalkError::Daemon(body)) => {
                    assert_eq!(body, daemon_err);
                    assert_eq!(body.execution, Execution::NotExecuted);
                }
                other => panic!("expected daemon error, got {other:?}"),
            }
        }

        #[tokio::test]
        async fn caller_seam_refuses_invalid_flags_before_calling() {
            let bad_flags = [
                ListFlags {
                    limit: Some(0),
                    cursor: None,
                },
                ListFlags {
                    limit: Some(1001),
                    cursor: None,
                },
                ListFlags {
                    limit: None,
                    cursor: Some(String::new()),
                },
                ListFlags {
                    limit: None,
                    cursor: Some("x".repeat(513)),
                },
            ];
            for flags in bad_flags {
                let mut calls = 0usize;
                let err = list_tasks_with_caller(
                    TaskListArgs {
                        status: None,
                        goal_id: None,
                    },
                    flags.clone(),
                    async |_, _| {
                        calls += 1;
                        Err(no_daemon_error())
                    },
                )
                .await
                .expect_err("invalid flags refused before call");
                assert_eq!(calls, 0);
                assert!(matches!(err, TaskListClientError::Flags(_)));
                assert_eq!(err.exit_code(), 2);
            }
        }

        #[test]
        fn task_list_client_error_exit_codes_and_rendering() {
            let flag_err = TaskListClientError::Flags(ListFlagError::Limit);
            assert_eq!(flag_err.exit_code(), 2);
            assert!(flag_err.render(false).contains("--limit"));

            let walk_err = TaskListClientError::List(WalkError::RestartsExhausted { attempts: 4 });
            assert_eq!(walk_err.exit_code(), 1);
            assert!(walk_err.render(false).contains("4 attempts"));

            let escaped_daemon = TaskListClientError::List(WalkError::Daemon(
                ErrorBody::new(
                    ErrorCode::General,
                    "bad \x1b[31mmsg",
                    Execution::NotExecuted,
                )
                .with_hint("safe \x1b[32mhint"),
            ));
            let rendered = escaped_daemon.render(false);
            assert!(
                !rendered.contains('\x1b'),
                "control sequences must be escaped"
            );
            assert!(rendered.contains("hint"));

            let client_err = TaskListClientError::Client(no_daemon_error());
            assert_eq!(client_err.exit_code(), 7);
            assert!(client_err.render(false).contains("✕"));

            let invalid_arg =
                TaskListClientError::Client(ClientError::InvalidArguments("bad arg".into()));
            assert_eq!(invalid_arg.exit_code(), 2);

            let bad_reply = TaskListClientError::InvalidReply("bad shape");
            assert_eq!(bad_reply.exit_code(), 1);
            assert!(bad_reply.render(false).contains("bad shape"));

            let frame = request_frame(
                RequestId(NonZeroU64::MIN),
                Request::TaskList(TaskListArgs {
                    status: None,
                    goal_id: None,
                }),
                PageArgs::default(),
            );
            assert_eq!(frame.key, None);
            assert_eq!(frame.expected_revision, None);
            assert_eq!(frame.page, Some(PageArgs::default()));
            assert_eq!(json!(frame.id.0.get()), json!(1));
        }
    }

    /// Synthetic protocol-3 frame and cross-boundary parity tests over real
    /// NDJSON `HelloFrame`/`Welcome`/`RequestFrame3`/`PartFrame`/`OkFrame3`/`ErrFrame3`
    /// streams and `orch_daemon::ops::protocol3::dispatch_list_reply`.
    ///
    /// Hosted CI is first execution (not run locally per task contract).
    mod synthetic_frame_parity {
        use std::os::unix::fs::DirBuilderExt as _;
        use std::sync::{Arc, Mutex};

        use super::*;
        use crate::list_paging::order::Restored;
        use base64::{Engine as _, engine::general_purpose::STANDARD};
        use orch_core::storage::{TaskFilter, TaskStore};
        use orch_core::store::{
            Caller as StoreCaller, Entity, EntityKind, Lane, Principal, StorageExt,
        };
        use orch_core::test_support::{FACTORY_TIMESTAMP, make_task};
        use orch_daemon::ops::OpContext;
        use orch_daemon::ops::authorization::Authority;
        use orch_daemon::ops::protocol3::dispatch_list_reply;
        use orch_domain::TaskStatus;
        use orch_infra::data_dir::{DataDir, Holder, LockKind};
        use orch_infra::sqlite::{SqliteStorage, StorageOptions};
        use orch_infra::storage::{FileTaskStore, Paths};
        use orch_proto::bounded::{BoundedString, Id};
        use orch_proto::frame::{MAX_FRAME_BYTES, Part, PartFrame, PartKind};
        use orch_proto::handshake::{
            self, CallerKind, HandshakeReply, HelloFrame, Session, Welcome,
        };
        use orch_proto::ndjson::FrameReader;
        use orch_proto::v3::PROTOCOL;
        use orch_proto::v3::page::Cursor;
        use orch_proto::v3::response::ErrFrame3;
        use orch_proto::v3::revision::{Revision, Versioned};
        use serde_json::{Value, json};
        use tokio::io::{AsyncWriteExt as _, BufReader, DuplexStream};

        fn invented_project() -> (tempfile::TempDir, Project) {
            let root = tempfile::tempdir().expect("create private temp project dir");
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(root.path().join(".orchestry"))
                .expect("create private 0700 .orchestry dir");
            let project = Project::discover(root.path(), None).expect("discover temp project");
            (root, project)
        }

        fn cli_caller() -> Caller {
            Caller {
                kind: CallerKind::Cli,
                agent_id: None,
                pid: None,
            }
        }

        fn store_owner() -> StoreCaller {
            StoreCaller {
                principal: Principal::Owner {
                    identity: "synthetic-owner".into(),
                },
                project: "synthetic-project".into(),
            }
        }

        fn open_sqlite(data_dir: &std::path::Path) -> SqliteStorage {
            let data = DataDir::acquire(
                data_dir,
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .expect("acquire private test data dir");
            SqliteStorage::open(Arc::new(data), StorageOptions::default())
                .expect("open test sqlite storage")
        }

        fn make_fixture_task(
            id: &str,
            goal: &str,
            status: TaskStatus,
            updated_at: &str,
            description: String,
        ) -> Task {
            let mut task = make_task();
            task.id = id.into();
            task.goal_id = Some(goal.into());
            task.status = status;
            task.updated_at = updated_at.into();
            task.description = description;
            task
        }

        /// Spawn one synthetic protocol-3 peer answering one `RequestFrame3` with
        /// the lines produced by `answer`.
        fn spawn_peer<F, Fut>(protocol: u32, same_project: bool, answer: F) -> DuplexStream
        where
            F: FnOnce(RequestFrame3) -> Fut + Send + 'static,
            Fut: std::future::Future<Output = Vec<Vec<u8>>> + Send,
        {
            let (client, server) = tokio::io::duplex(256 * 1024);
            tokio::spawn(async move {
                let (reader, mut writer) = tokio::io::split(server);
                let mut reader = FrameReader::new(BufReader::new(reader));
                let Some(hello) = reader
                    .read::<HelloFrame>(handshake::MAX_HANDSHAKE_BYTES)
                    .await
                    .expect("read hello frame")
                else {
                    return;
                };
                let mut project_id = hello.hello.project_id;
                if !same_project {
                    project_id.ino = project_id.ino.wrapping_add(1);
                }
                let welcome = Welcome {
                    protocol,
                    binary: BoundedString::new(orch_proto::BINARY_VERSION)
                        .expect("binary version fits"),
                    project_id,
                    project_root: hello.hello.project_root,
                    instance: Id::new("synthetic-instance").expect("valid instance id"),
                    pid: 1,
                    compatible: true,
                    stop_state: None,
                };
                ndjson::write_frame(
                    &mut writer,
                    &HandshakeReply::welcome(welcome),
                    handshake::MAX_HANDSHAKE_BYTES,
                )
                .await
                .expect("write welcome frame");
                let Ok(Some(line)) = reader.read_line(MAX_FRAME_BYTES).await else {
                    return;
                };
                let request = RequestFrame3::decode(&line).expect("decode protocol 3 request");
                for out_line in answer(request).await {
                    if writer.write_all(&out_line).await.is_err() {
                        return;
                    }
                }
                let _ = writer.shutdown().await;
            });
            client
        }

        async fn dispatch_lines(
            storage: &SqliteStorage,
            request: &RequestFrame3,
            commit_seq: u64,
        ) -> Vec<Vec<u8>> {
            let session = OpContext::new(Session {
                caller: cli_caller(),
                mode: SessionMode::Normal,
            });
            let owner = store_owner();
            let authority = Authority {
                project: "synthetic-project",
                caller: &owner,
                session: Some(&session),
                lease: None,
            };
            match dispatch_list_reply(storage, &authority, request, commit_seq).await {
                Ok(reply) => reply.lines().collect(),
                Err(err) => vec![
                    ndjson::encode(
                        &ErrFrame3 {
                            id: request.id,
                            err,
                        },
                        MAX_FRAME_BYTES,
                    )
                    .expect("encode refusal frame"),
                ],
            }
        }

        #[tokio::test]
        async fn task_list_and_goal_tasks_match_file_store_order_across_reopen_over_protocol3_frames()
         {
            let (root, project) = invented_project();
            let inserted: Vec<Task> = [
                ("tsk_f", "goal_a", TaskStatus::Todo),
                ("tsk_e", "goal_b", TaskStatus::InProgress),
                ("tsk_d", "goal_a", TaskStatus::Done),
                ("tsk_c", "goal_a", TaskStatus::Todo),
                ("tsk_b", "goal_b", TaskStatus::Todo),
                ("tsk_a", "goal_a", TaskStatus::InProgress),
            ]
            .into_iter()
            .map(|(id, goal, status)| {
                make_fixture_task(id, goal, status, FACTORY_TIMESTAMP, String::new())
            })
            .collect();

            let legacy = FileTaskStore::new(Paths::new(root.path().join("legacy")));
            for row in &inserted {
                legacy.save(row).await.expect("save legacy task");
            }
            let expected_goal_a = legacy
                .list(&TaskFilter {
                    status: None,
                    goal_id: Some("goal_a".into()),
                })
                .await
                .expect("list legacy goal_a tasks");

            let data_dir = root.path().join("data");
            let initial = open_sqlite(&data_dir);
            for row in inserted {
                initial
                    .transaction(store_owner(), Lane::Entities, move |unit| {
                        unit.create(Entity::Task(Box::new(row))).map(|_| ())
                    })
                    .await
                    .expect("seed sqlite task");
            }
            let storage = Arc::new(tokio::sync::Mutex::new(Some(initial)));

            let goal = Id::new("goal_a").expect("valid goal id");
            for use_goal_tasks in [false, true] {
                let request_count = Arc::new(Mutex::new(0usize));
                let observed_restarts = Arc::new(Mutex::new(0usize));
                let listed = if use_goal_tasks {
                    invoke_goal_tasks_with_transport(
                        &project,
                        &cli_caller(),
                        SessionMode::Normal,
                        GoalTasksArgs { id: goal.clone() },
                        ListFlags::default(),
                        {
                            let storage = Arc::clone(&storage);
                            let data_dir = data_dir.clone();
                            let request_count = Arc::clone(&request_count);
                            let observed_restarts = Arc::clone(&observed_restarts);
                            async move || {
                                let storage = Arc::clone(&storage);
                                let data_dir = data_dir.clone();
                                let request_count = Arc::clone(&request_count);
                                let observed_restarts = Arc::clone(&observed_restarts);
                                Ok(spawn_peer(PROTOCOL, true, move |mut req| async move {
                                    let index = {
                                        let mut guard =
                                            request_count.lock().expect("lock request counter");
                                        let current = *guard;
                                        *guard += 1;
                                        current
                                    };
                                    let mut guard = storage.lock().await;
                                    if index == 1 {
                                        let old = guard.take().expect("take open storage");
                                        old.close().await.expect("close sqlite before reopen");
                                        *guard = Some(open_sqlite(&data_dir));
                                        *observed_restarts.lock().expect("lock restart counter") +=
                                            1;
                                    }
                                    // Shrink page to 2 rows so the fixture spans multiple pages.
                                    if let Some(page) = &mut req.page {
                                        page.limit = 2;
                                    }
                                    let db = guard.as_ref().expect("sqlite open");
                                    dispatch_lines(db, &req, 10).await
                                }))
                            }
                        },
                    )
                    .await
                    .expect("goal.tasks wire walk completes")
                } else {
                    invoke_task_list_with_transport(
                        &project,
                        &cli_caller(),
                        SessionMode::Normal,
                        TaskListArgs {
                            status: None,
                            goal_id: Some(goal.clone()),
                        },
                        ListFlags::default(),
                        {
                            let storage = Arc::clone(&storage);
                            let data_dir = data_dir.clone();
                            let request_count = Arc::clone(&request_count);
                            let observed_restarts = Arc::clone(&observed_restarts);
                            async move || {
                                let storage = Arc::clone(&storage);
                                let data_dir = data_dir.clone();
                                let request_count = Arc::clone(&request_count);
                                let observed_restarts = Arc::clone(&observed_restarts);
                                Ok(spawn_peer(PROTOCOL, true, move |mut req| async move {
                                    let index = {
                                        let mut guard =
                                            request_count.lock().expect("lock request counter");
                                        let current = *guard;
                                        *guard += 1;
                                        current
                                    };
                                    let mut guard = storage.lock().await;
                                    if index == 1 {
                                        let old = guard.take().expect("take open storage");
                                        old.close().await.expect("close sqlite before reopen");
                                        *guard = Some(open_sqlite(&data_dir));
                                        *observed_restarts.lock().expect("lock restart counter") +=
                                            1;
                                    }
                                    if let Some(page) = &mut req.page {
                                        page.limit = 2;
                                    }
                                    let db = guard.as_ref().expect("sqlite open");
                                    dispatch_lines(db, &req, 10).await
                                }))
                            }
                        },
                    )
                    .await
                    .expect("task.list wire walk completes")
                };

                assert_eq!(
                    listed,
                    TaskList::All(Restored::Legacy(expected_goal_a.clone())),
                    "goal.tasks={use_goal_tasks}"
                );
                assert_eq!(*observed_restarts.lock().expect("read restart counter"), 1);
                // page1 -> reopen/invalid_cursor -> restart page1 -> page2
                assert_eq!(
                    *request_count.lock().expect("read request counter"),
                    4,
                    "goal.tasks={use_goal_tasks}"
                );
            }

            storage
                .lock()
                .await
                .take()
                .expect("take final storage")
                .close()
                .await
                .expect("close sqlite cleanly");
        }

        #[tokio::test]
        async fn explicit_task_and_goal_pages_preserve_revisions_cursor_limit_and_default_order_over_wire()
         {
            const D1: &str = "2026-01-01T00:00:00.000Z";
            const D2: &str = "2026-01-02T00:00:00.000Z";
            let (root, project) = invented_project();
            let initial = open_sqlite(&root.path().join("data"));
            let tasks = [
                make_fixture_task("tsk_c", "goal_a", TaskStatus::Todo, D2, String::new()),
                make_fixture_task("tsk_b", "goal_a", TaskStatus::Todo, D2, String::new()),
                make_fixture_task("tsk_a", "goal_a", TaskStatus::InProgress, D1, String::new()),
            ];
            let revisions: Vec<(String, u64)> = initial
                .transaction(store_owner(), Lane::Entities, move |unit| {
                    for task in &tasks {
                        unit.create(Entity::Task(Box::new(task.clone())))?;
                    }
                    // Move tsk_c to end so its revision bumps to 2 and it sorts after tsk_b on tie.
                    let before = unit.get(EntityKind::Task, "tsk_c")?.expect("tsk_c exists");
                    let moved = unit.move_to_end(EntityKind::Task, "tsk_c", before.revision)?;
                    assert_eq!(moved.revision.get(), 2);
                    let mut out = Vec::new();
                    for id in ["tsk_a", "tsk_b", "tsk_c"] {
                        let rec = unit.get(EntityKind::Task, id)?.expect("task exists");
                        out.push((id.to_owned(), rec.revision.get()));
                    }
                    Ok(out)
                })
                .await
                .expect("seed and move task");
            let storage = Arc::new(tokio::sync::Mutex::new(Some(initial)));

            let expected_rev = |id: &str| {
                revisions
                    .iter()
                    .find(|(k, _)| k == id)
                    .map(|(_, rev)| Revision::new(*rev).expect("positive rev"))
                    .expect("known task id")
            };

            // Explicit page 1 (limit=2) then page 2 (cursor) independently for
            // both task.list and goal.tasks.
            let goal = Id::new("goal_a").expect("valid goal id");
            for use_goal_tasks in [false, true] {
                let page1 = if use_goal_tasks {
                    invoke_goal_tasks_with_transport(
                        &project,
                        &cli_caller(),
                        SessionMode::Normal,
                        GoalTasksArgs { id: goal.clone() },
                        ListFlags {
                            limit: Some(2),
                            cursor: None,
                        },
                        {
                            let storage = Arc::clone(&storage);
                            async move || {
                                let storage = Arc::clone(&storage);
                                Ok(spawn_peer(PROTOCOL, true, move |req| async move {
                                    let guard = storage.lock().await;
                                    dispatch_lines(guard.as_ref().expect("sqlite open"), &req, 20)
                                        .await
                                }))
                            }
                        },
                    )
                    .await
                    .expect("explicit goal.tasks page 1 succeeds")
                } else {
                    invoke_task_list_with_transport(
                        &project,
                        &cli_caller(),
                        SessionMode::Normal,
                        TaskListArgs {
                            status: None,
                            goal_id: Some(goal.clone()),
                        },
                        ListFlags {
                            limit: Some(2),
                            cursor: None,
                        },
                        {
                            let storage = Arc::clone(&storage);
                            async move || {
                                let storage = Arc::clone(&storage);
                                Ok(spawn_peer(PROTOCOL, true, move |req| async move {
                                    let guard = storage.lock().await;
                                    dispatch_lines(guard.as_ref().expect("sqlite open"), &req, 20)
                                        .await
                                }))
                            }
                        },
                    )
                    .await
                    .expect("explicit task.list page 1 succeeds")
                };

                let TaskList::Page(first_page) = page1 else {
                    panic!("expected explicit page 1");
                };
                let first_ids: Vec<&str> = first_page
                    .items
                    .iter()
                    .map(|v| v.entity.id.as_str())
                    .collect();
                assert_eq!(first_ids, ["tsk_a", "tsk_b"], "goal.tasks={use_goal_tasks}");
                assert_eq!(first_page.items[0].revision, expected_rev("tsk_a"));
                assert_eq!(first_page.items[1].revision, expected_rev("tsk_b"));
                let cursor = first_page
                    .next_cursor
                    .as_ref()
                    .expect("more tasks remain")
                    .as_str()
                    .to_owned();

                let page2 = if use_goal_tasks {
                    invoke_goal_tasks_with_transport(
                        &project,
                        &cli_caller(),
                        SessionMode::Normal,
                        GoalTasksArgs { id: goal.clone() },
                        ListFlags {
                            limit: Some(2),
                            cursor: Some(cursor),
                        },
                        {
                            let storage = Arc::clone(&storage);
                            async move || {
                                let storage = Arc::clone(&storage);
                                Ok(spawn_peer(PROTOCOL, true, move |req| async move {
                                    let guard = storage.lock().await;
                                    dispatch_lines(guard.as_ref().expect("sqlite open"), &req, 21)
                                        .await
                                }))
                            }
                        },
                    )
                    .await
                    .expect("explicit goal.tasks page 2 succeeds")
                } else {
                    invoke_task_list_with_transport(
                        &project,
                        &cli_caller(),
                        SessionMode::Normal,
                        TaskListArgs {
                            status: None,
                            goal_id: Some(goal.clone()),
                        },
                        ListFlags {
                            limit: Some(2),
                            cursor: Some(cursor),
                        },
                        {
                            let storage = Arc::clone(&storage);
                            async move || {
                                let storage = Arc::clone(&storage);
                                Ok(spawn_peer(PROTOCOL, true, move |req| async move {
                                    let guard = storage.lock().await;
                                    dispatch_lines(guard.as_ref().expect("sqlite open"), &req, 21)
                                        .await
                                }))
                            }
                        },
                    )
                    .await
                    .expect("explicit task.list page 2 succeeds")
                };

                let TaskList::Page(second_page) = page2 else {
                    panic!("expected explicit page 2");
                };
                assert_eq!(second_page.items.len(), 1, "goal.tasks={use_goal_tasks}");
                assert_eq!(second_page.items[0].entity.id, "tsk_c");
                assert_eq!(second_page.items[0].revision, expected_rev("tsk_c"));
                assert_eq!(second_page.next_cursor, None);
                // Verify position is stripped from Page<Versioned<Task>> serialization.
                let Value::Object(item_obj) =
                    serde_json::to_value(&second_page.items[0]).expect("versioned task JSON")
                else {
                    panic!("versioned task is JSON object");
                };
                assert!(!item_obj.contains_key("position"));
                assert_eq!(item_obj.get("revision"), Some(&json!(2)));
            }

            storage
                .lock()
                .await
                .take()
                .expect("take storage")
                .close()
                .await
                .expect("close sqlite");
        }

        #[tokio::test]
        async fn r97_chunked_result_stream_reassembles_large_task_and_goal_pages_whole() {
            let (root, project) = invented_project();
            let initial = open_sqlite(&root.path().join("data"));
            // > 1 MiB UTF-8 description with multibyte/escaped bytes: exceeds both
            // R97 64 KiB blob threshold and MAX_FRAME_BYTES so dispatch_list_reply
            // emits multiple `result_chunk` PartFrames + streamed summary OkFrame3.
            let big_desc = "é\"\\\n".repeat(220_000);
            assert!(big_desc.len() > MAX_FRAME_BYTES);
            let t_big = make_fixture_task(
                "tsk_a_big",
                "goal_r97",
                TaskStatus::Todo,
                FACTORY_TIMESTAMP,
                big_desc.clone(),
            );
            let t_small = make_fixture_task(
                "tsk_b_small",
                "goal_r97",
                TaskStatus::InProgress,
                FACTORY_TIMESTAMP,
                "short".into(),
            );
            initial
                .transaction(store_owner(), Lane::Entities, {
                    let t_big = t_big.clone();
                    let t_small = t_small.clone();
                    move |unit| {
                        unit.create(Entity::Task(Box::new(t_big)))?;
                        unit.create(Entity::Task(Box::new(t_small)))?;
                        Ok(())
                    }
                })
                .await
                .expect("seed large R97 task");
            let storage = Arc::new(tokio::sync::Mutex::new(Some(initial)));

            let max_lines = Arc::new(Mutex::new(0usize));
            let listed = invoke_goal_tasks_with_transport(
                &project,
                &cli_caller(),
                SessionMode::Normal,
                GoalTasksArgs {
                    id: Id::new("goal_r97").expect("valid goal id"),
                },
                ListFlags::default(),
                {
                    let storage = Arc::clone(&storage);
                    let max_lines = Arc::clone(&max_lines);
                    async move || {
                        let storage = Arc::clone(&storage);
                        let max_lines = Arc::clone(&max_lines);
                        Ok(spawn_peer(PROTOCOL, true, move |req| async move {
                            let guard = storage.lock().await;
                            let lines =
                                dispatch_lines(guard.as_ref().expect("sqlite open"), &req, 30)
                                    .await;
                            let mut count_guard = max_lines.lock().expect("lock line count");
                            *count_guard = (*count_guard).max(lines.len());
                            lines
                        }))
                    }
                },
            )
            .await
            .expect("R97 chunked goal.tasks walk completes");

            assert!(
                *max_lines.lock().expect("read line count") > 2,
                "large R97 task must travel in multiple result_chunk parts"
            );
            let TaskList::All(Restored::Legacy(tasks)) = listed else {
                panic!("expected restored legacy list");
            };
            assert_eq!(tasks.len(), 2);
            assert_eq!(tasks[0].id, "tsk_b_small");
            assert_eq!(tasks[1].id, "tsk_a_big");
            assert!(
                tasks[1].description == big_desc,
                "R97 description must reassemble byte-for-byte"
            );

            // Also verify explicit page over task.list reassembles the >1 MiB row with revision.
            let explicit = invoke_task_list_with_transport(
                &project,
                &cli_caller(),
                SessionMode::Normal,
                TaskListArgs {
                    status: Some(TaskStatus::Todo),
                    goal_id: Some(Id::new("goal_r97").expect("valid goal id")),
                },
                ListFlags {
                    limit: Some(1),
                    cursor: None,
                },
                {
                    let storage = Arc::clone(&storage);
                    async move || {
                        let storage = Arc::clone(&storage);
                        Ok(spawn_peer(PROTOCOL, true, move |req| async move {
                            let guard = storage.lock().await;
                            dispatch_lines(guard.as_ref().expect("sqlite open"), &req, 31).await
                        }))
                    }
                },
            )
            .await
            .expect("R97 chunked explicit task.list succeeds");
            let TaskList::Page(page) = explicit else {
                panic!("expected explicit page");
            };
            assert_eq!(page.items.len(), 1);
            assert_eq!(page.items[0].revision, Revision::new(1).expect("rev 1"));
            assert!(page.items[0].entity.description == big_desc);

            storage
                .lock()
                .await
                .take()
                .expect("take storage")
                .close()
                .await
                .expect("close sqlite");
        }

        #[tokio::test]
        async fn wire_failures_mid_walk_return_no_partial_result_and_never_restart() {
            let (_root, project) = invented_project();
            let first = make_fixture_task(
                "tsk_a",
                "goal_a",
                TaskStatus::Todo,
                FACTORY_TIMESTAMP,
                String::new(),
            );
            let page1_body = serde_json::value::to_raw_value(&Page {
                items: vec![Versioned {
                    entity: orch_proto::v3::page::Positioned {
                        entity: first,
                        position: Some(
                            orch_proto::v3::page::Position::new(1).expect("positive position"),
                        ),
                    },
                    revision: Revision::new(1).expect("positive revision"),
                }],
                next_cursor: Some(Cursor::new("c1").expect("valid cursor")),
                total: None,
            })
            .expect("encode page1");

            #[derive(Clone, Copy)]
            enum SecondPageFault {
                TruncatedChunkStream,
                BadChunkDigest,
                DaemonUnavailable,
                MalformedDuplicateKey,
                ProtocolSkew,
                WrongProject,
            }

            for (case, fault, expected_exit) in [
                (
                    "truncated R97 chunk stream",
                    SecondPageFault::TruncatedChunkStream,
                    7,
                ),
                ("bad R97 chunk digest", SecondPageFault::BadChunkDigest, 7),
                (
                    "daemon storage_unavailable",
                    SecondPageFault::DaemonUnavailable,
                    1,
                ),
                (
                    "duplicate key in ok page",
                    SecondPageFault::MalformedDuplicateKey,
                    1,
                ),
                (
                    "protocol 2 skew on page 2",
                    SecondPageFault::ProtocolSkew,
                    7,
                ),
                ("wrong project on page 2", SecondPageFault::WrongProject, 7),
            ] {
                let calls = Arc::new(Mutex::new(0usize));
                let err = invoke_task_list_with_transport(
                    &project,
                    &cli_caller(),
                    SessionMode::Normal,
                    TaskListArgs {
                        status: None,
                        goal_id: None,
                    },
                    ListFlags::default(),
                    {
                        let page1_body = page1_body.clone();
                        let calls = Arc::clone(&calls);
                        async move || {
                            let idx = {
                                let mut g = calls.lock().expect("lock calls");
                                let cur = *g;
                                *g += 1;
                                cur
                            };
                            if idx == 0 {
                                let body = page1_body.clone();
                                return Ok(spawn_peer(PROTOCOL, true, move |req| async move {
                                    vec![
                                        ndjson::encode(
                                            &OkFrame3::applied(req.id, body, 1),
                                            MAX_FRAME_BYTES,
                                        )
                                        .expect("encode ok"),
                                    ]
                                }));
                            }
                            let (proto, same_proj) = match fault {
                                SecondPageFault::ProtocolSkew => (2, true),
                                SecondPageFault::WrongProject => (PROTOCOL, false),
                                _ => (PROTOCOL, true),
                            };
                            Ok(spawn_peer(proto, same_proj, move |req| async move {
                                match fault {
                                    SecondPageFault::TruncatedChunkStream => {
                                        let part = PartFrame {
                                            id: req.id,
                                            part: Part {
                                                n: 0,
                                                kind: PartKind::ResultChunk,
                                                data: serde_json::value::to_raw_value(
                                                    &STANDARD.encode(br#"{"items":["#),
                                                )
                                                .expect("part JSON"),
                                            },
                                        };
                                        vec![
                                            ndjson::encode(&part, MAX_FRAME_BYTES)
                                                .expect("encode part"),
                                        ]
                                    }
                                    SecondPageFault::BadChunkDigest => {
                                        let payload = br#"{"items":[]}"#;
                                        let part = PartFrame {
                                            id: req.id,
                                            part: Part {
                                                n: 0,
                                                kind: PartKind::ResultChunk,
                                                data: serde_json::value::to_raw_value(
                                                    &STANDARD.encode(payload),
                                                )
                                                .expect("part JSON"),
                                            },
                                        };
                                        let summary = serde_json::value::to_raw_value(&json!({
                                            "streamed": true,
                                            "encoding": "json_utf8",
                                            "bytes": payload.len(),
                                            "sha256": "0".repeat(64)
                                        }))
                                        .expect("summary JSON");
                                        vec![
                                            ndjson::encode(&part, MAX_FRAME_BYTES)
                                                .expect("encode part"),
                                            ndjson::encode(
                                                &OkFrame3::applied(req.id, summary, 2),
                                                MAX_FRAME_BYTES,
                                            )
                                            .expect("encode summary"),
                                        ]
                                    }
                                    SecondPageFault::DaemonUnavailable => {
                                        let err = ErrorBody::new(
                                            ErrorCode::StorageUnavailable,
                                            "storage unavailable",
                                            Execution::NotExecuted,
                                        );
                                        vec![
                                            ndjson::encode(
                                                &ErrFrame3 { id: req.id, err },
                                                MAX_FRAME_BYTES,
                                            )
                                            .expect("encode err"),
                                        ]
                                    }
                                    SecondPageFault::MalformedDuplicateKey => {
                                        let raw = serde_json::value::RawValue::from_string(
                                            r#"{"items":[],"items":[]}"#.to_owned(),
                                        )
                                        .expect("raw JSON");
                                        vec![
                                            ndjson::encode(
                                                &OkFrame3::applied(req.id, raw, 2),
                                                MAX_FRAME_BYTES,
                                            )
                                            .expect("encode ok"),
                                        ]
                                    }
                                    SecondPageFault::ProtocolSkew
                                    | SecondPageFault::WrongProject => Vec::new(),
                                }
                            }))
                        }
                    },
                )
                .await
                .expect_err("mid-walk wire failure must error");

                assert_eq!(
                    *calls.lock().expect("read calls"),
                    2,
                    "{case}: must not restart"
                );
                assert_eq!(err.exit_code(), expected_exit, "{case}: {err}");
            }
        }

        #[tokio::test]
        async fn missing_position_on_wire_falls_back_to_received_order_without_dropping_rows() {
            let (_root, project) = invented_project();
            let first = make_fixture_task(
                "tsk_a",
                "goal_a",
                TaskStatus::Done,
                FACTORY_TIMESTAMP,
                String::new(),
            );
            let second = make_fixture_task(
                "tsk_b",
                "goal_a",
                TaskStatus::InProgress,
                FACTORY_TIMESTAMP,
                String::new(),
            );
            let page1 = serde_json::value::to_raw_value(&Page {
                items: vec![Versioned {
                    entity: orch_proto::v3::page::Positioned {
                        entity: first.clone(),
                        position: Some(
                            orch_proto::v3::page::Position::new(2).expect("positive position"),
                        ),
                    },
                    revision: Revision::new(1).expect("positive revision"),
                }],
                next_cursor: Some(Cursor::new("c1").expect("valid cursor")),
                total: None,
            })
            .expect("page1 JSON");
            let page2 = serde_json::value::to_raw_value(&Page {
                items: vec![Versioned {
                    entity: orch_proto::v3::page::Positioned {
                        entity: second.clone(),
                        position: None,
                    },
                    revision: Revision::new(2).expect("positive revision"),
                }],
                next_cursor: None,
                total: None,
            })
            .expect("page2 JSON");

            let step = Arc::new(Mutex::new(0usize));
            let listed = invoke_task_list_with_transport(
                &project,
                &cli_caller(),
                SessionMode::Normal,
                TaskListArgs {
                    status: None,
                    goal_id: None,
                },
                ListFlags::default(),
                {
                    let step = Arc::clone(&step);
                    async move || {
                        let body = {
                            let mut guard = step.lock().expect("lock step");
                            let cur = *guard;
                            *guard += 1;
                            if cur == 0 {
                                page1.clone()
                            } else {
                                page2.clone()
                            }
                        };
                        Ok(spawn_peer(PROTOCOL, true, move |req| async move {
                            vec![
                                ndjson::encode(
                                    &OkFrame3::applied(req.id, body, 5),
                                    MAX_FRAME_BYTES,
                                )
                                .expect("encode ok"),
                            ]
                        }))
                    }
                },
            )
            .await
            .expect("walk with omitted position succeeds with Restored::Received");

            assert_eq!(
                listed,
                TaskList::All(Restored::Received(vec![first, second]))
            );
        }
    }
}
