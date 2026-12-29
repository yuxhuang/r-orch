//! Inactive protocol 3 adapters for `task.list` and `goal.tasks` (R49, R97, T17, T24).

pub mod protocol3;

pub use protocol3::{
    TaskListClientError, decode_task_page, invoke_goal_tasks, invoke_goal_tasks_with_transport,
    invoke_task_list, invoke_task_list_with_transport, list_goal_tasks_with_caller,
    list_tasks_with_caller, request_frame,
};

use super::order::{self, Restored, Row};
use super::{
    ListFlagError, ListFlags, Listing, WALK_PAGE_LIMIT, WalkError, walk_all, without_position,
};
use orch_domain::Task;
use orch_proto::error::ErrorBody;
use orch_proto::ops::args::{GoalTasksArgs, TaskListArgs};
use orch_proto::v3::page::{Page, PageArgs, Sort};
use orch_proto::v3::revision::Versioned;

/// The entire list or one protocol 3 page.
#[derive(Debug, Clone, PartialEq)]
pub enum TaskList {
    /// Every row. [`Restored::Received`] says that a row had no position, so
    /// that the rows are not in 1.0's order.
    All(Restored<Task>),
    Page(Page<Versioned<Task>>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskListError {
    Flags(ListFlagError),
    List(WalkError),
}

impl std::fmt::Display for TaskListError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Flags(error) => error.fmt(f),
            Self::List(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for TaskListError {}

/// `task.list`, with the same filters on every page.
pub async fn list_tasks(
    filters: TaskListArgs,
    flags: ListFlags,
    fetch: impl AsyncFnMut(TaskListArgs, PageArgs) -> Result<Page<Row<Task>>, ErrorBody>,
) -> Result<TaskList, TaskListError> {
    list(filters, flags, fetch).await
}

/// `goal.tasks`, for the same goal on every page.
pub async fn list_goal_tasks(
    goal: GoalTasksArgs,
    flags: ListFlags,
    fetch: impl AsyncFnMut(GoalTasksArgs, PageArgs) -> Result<Page<Row<Task>>, ErrorBody>,
) -> Result<TaskList, TaskListError> {
    list(goal, flags, fetch).await
}

/// Walk by immutable ID and then order the complete list once. An explicit page
/// keeps the daemon's default order, revisions and cursor.
async fn list<A: Clone>(
    args: A,
    flags: ListFlags,
    mut fetch: impl AsyncFnMut(A, PageArgs) -> Result<Page<Row<Task>>, ErrorBody>,
) -> Result<TaskList, TaskListError> {
    match flags.plan().map_err(TaskListError::Flags)? {
        Listing::Walk => {
            let rows = walk_all(
                async |cursor| {
                    fetch(
                        args.clone(),
                        PageArgs {
                            limit: WALK_PAGE_LIMIT,
                            cursor,
                            sort: Sort::Id,
                            with_count: false,
                        },
                    )
                    .await
                },
                |row| &row.entity.entity.id,
            )
            .await
            .map_err(TaskListError::List)?;
            Ok(TaskList::All(order::tasks(rows)))
        }
        Listing::Page { limit, cursor } => fetch(
            args,
            PageArgs {
                limit,
                cursor,
                sort: Sort::Default,
                with_count: false,
            },
        )
        .await
        .map(|page| TaskList::Page(without_position(page)))
        .map_err(|error| TaskListError::List(WalkError::Daemon(error))),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::num::NonZeroU64;
    use std::sync::Arc;

    use super::*;
    use orch_core::storage::{TaskFilter, TaskStore};
    use orch_core::store::{Caller, Entity, Lane, Principal, StorageExt};
    use orch_core::test_support::{FACTORY_TIMESTAMP, make_task};
    use orch_daemon::ops::protocol3::list_page_at;
    use orch_domain::TaskStatus;
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{SqliteStorage, StorageOptions};
    use orch_infra::storage::{FileTaskStore, Paths};
    use orch_proto::bounded::Id;
    use orch_proto::frame::RequestId;
    use orch_proto::ops::Request;
    use orch_proto::v3::page::{Cursor, Position, Positioned, invalid_cursor_error};
    use orch_proto::v3::request::RequestFrame3;
    use orch_proto::v3::revision::Revision;

    const AT: &str = "2026-01-01T00:00:00Z";
    /// An earlier instant than [`AT`] whose text sorts after it.
    const OFFSET: &str = "2026-01-01T00:30:00+02:00";

    type Answer = Result<Page<Row<Task>>, ErrorBody>;

    fn task(id: &str, status: TaskStatus, updated_at: &str) -> Task {
        let mut task = make_task();
        task.id = id.into();
        task.status = status;
        task.updated_at = updated_at.into();
        task
    }

    fn row(task: &Task, position: Option<u64>) -> Row<Task> {
        Versioned {
            entity: Positioned {
                entity: task.clone(),
                position: position.map(|p| Position::new(p).unwrap()),
            },
            revision: Revision::new(7).unwrap(),
        }
    }

    fn page(rows: &[Row<Task>], next: Option<&str>) -> Page<Row<Task>> {
        Page {
            items: rows.to_vec(),
            next_cursor: next.map(|token| Cursor::new(token).unwrap()),
            total: None,
        }
    }

    fn args(limit: u32, cursor: Option<&str>, sort: Sort) -> PageArgs {
        PageArgs {
            limit,
            cursor: cursor.map(|token| Cursor::new(token).unwrap()),
            sort,
            with_count: false,
        }
    }

    fn filters() -> TaskListArgs {
        TaskListArgs {
            status: Some(TaskStatus::Todo),
            goal_id: Some(Id::new("goal_a").unwrap()),
        }
    }

    async fn scripted(
        flags: ListFlags,
        answers: impl IntoIterator<Item = Answer>,
    ) -> (Result<TaskList, TaskListError>, Vec<PageArgs>) {
        let mut answers: VecDeque<_> = answers.into_iter().collect();
        let mut asked = Vec::new();
        let listed = list_tasks(filters(), flags, async |sent, request| {
            assert_eq!(sent, filters(), "every page carries the filters");
            asked.push(request);
            answers.pop_front().expect("unexpected page request")
        })
        .await;
        assert!(answers.is_empty(), "unused page answers");
        (listed, asked)
    }

    #[tokio::test]
    async fn full_task_list_orders_1001_rows_once_by_status_time_text_and_position() {
        // Positions run against the ids, so every tie is decided by position.
        let mut tasks: Vec<_> = (0..1001)
            .map(|n| task(&format!("tsk_{n:04}"), TaskStatus::Todo, AT))
            .collect();
        tasks[5].updated_at = OFFSET.into();
        tasks[1000].status = TaskStatus::InProgress;
        let rows: Vec<_> = tasks
            .iter()
            .zip((1..=1001).rev())
            .map(|(task, position)| row(task, Some(position)))
            .collect();

        let (listed, asked) = scripted(
            ListFlags::default(),
            [
                Ok(page(&rows[..1000], Some("continue"))),
                Ok(page(&rows[1000..], None)),
            ],
        )
        .await;

        // The running task is on the second page. The tied rows follow the
        // newest time text, in the order of positions.
        let expected = [1000, 5]
            .into_iter()
            .chain((0..1000).rev().filter(|n| *n != 5))
            .map(|n| tasks[n].clone())
            .collect();
        assert_eq!(listed, Ok(TaskList::All(Restored::Legacy(expected))));
        assert_eq!(
            asked,
            [
                args(1000, None, Sort::Id),
                args(1000, Some("continue"), Sort::Id)
            ]
        );
    }

    #[tokio::test]
    async fn one_missing_position_keeps_the_received_order_of_every_task() {
        let first = task("tsk_a", TaskStatus::Done, AT);
        let second = task("tsk_b", TaskStatus::InProgress, AT);
        let (listed, _) = scripted(
            ListFlags::default(),
            [
                Ok(page(&[row(&first, Some(2))], Some("continue"))),
                Ok(page(&[row(&second, None)], None)),
            ],
        )
        .await;
        assert_eq!(
            listed,
            Ok(TaskList::All(Restored::Received(vec![first, second])))
        );
    }

    #[tokio::test]
    async fn an_explicit_task_page_keeps_its_order_revisions_and_cursor() {
        // A sort by 1.0's keys would swap these.
        let tasks = [
            task("tsk_a", TaskStatus::Done, AT),
            task("tsk_b", TaskStatus::InProgress, AT),
        ];
        let rows = [row(&tasks[0], Some(2)), row(&tasks[1], Some(1))];
        for limit in [1, 2] {
            let answered = &rows[..limit as usize];
            let (listed, asked) = scripted(
                ListFlags {
                    limit: Some(limit),
                    cursor: Some("resume".into()),
                },
                [Ok(page(answered, Some("next")))],
            )
            .await;
            let expected = Page {
                items: tasks[..limit as usize]
                    .iter()
                    .map(|entity| Versioned {
                        entity: entity.clone(),
                        revision: Revision::new(7).unwrap(),
                    })
                    .collect(),
                next_cursor: Some(Cursor::new("next").unwrap()),
                total: None,
            };
            assert_eq!(listed, Ok(TaskList::Page(expected)));
            assert_eq!(asked, [args(limit, Some("resume"), Sort::Default)]);
        }
    }

    #[tokio::test]
    async fn task_limit_zero_sends_nothing() {
        let (listed, asked) = scripted(
            ListFlags {
                limit: Some(0),
                cursor: None,
            },
            [],
        )
        .await;
        assert_eq!(listed, Err(TaskListError::Flags(ListFlagError::Limit)));
        assert!(asked.is_empty());
    }

    #[tokio::test]
    async fn refused_task_resume_discards_the_buffer_and_starts_again() {
        let stale = task("tsk_a", TaskStatus::Todo, AT);
        let fresh = task("tsk_b", TaskStatus::Todo, AT);
        let (listed, asked) = scripted(
            ListFlags::default(),
            [
                Ok(page(&[row(&stale, Some(1))], Some("stale"))),
                Err(invalid_cursor_error()),
                Ok(page(&[row(&fresh, Some(2))], None)),
            ],
        )
        .await;
        assert_eq!(
            listed,
            Ok(TaskList::All(Restored::Legacy(vec![fresh.clone()])))
        );
        assert_eq!(
            asked,
            [
                args(1000, None, Sort::Id),
                args(1000, Some("stale"), Sort::Id),
                args(1000, None, Sort::Id),
            ]
        );
    }

    #[tokio::test]
    async fn fourth_task_resume_refusal_returns_exit_one() {
        let first = page(
            &[row(&task("tsk_a", TaskStatus::Todo, AT), Some(1))],
            Some("stale"),
        );
        let (listed, asked) = scripted(
            ListFlags::default(),
            (0..4).flat_map(|_| [Ok(first.clone()), Err(invalid_cursor_error())]),
        )
        .await;
        let Err(TaskListError::List(error)) = listed else {
            panic!("expected a terminal walk error");
        };
        assert_eq!(error, WalkError::RestartsExhausted { attempts: 4 });
        assert_eq!(error.exit_code(), 1);
        assert_eq!(asked.len(), 8);
    }

    fn owner() -> Caller {
        Caller {
            principal: Principal::Owner {
                identity: "owner".into(),
            },
            project: "p".into(),
        }
    }

    /// One page from the daemon's own projection, through both wire forms.
    async fn daemon(storage: &SqliteStorage, req: Request, page: PageArgs) -> Answer {
        let frame = RequestFrame3 {
            id: RequestId(NonZeroU64::MIN),
            key: None,
            req,
            expected_revision: None,
            page: Some(page),
            agent_limit: Default::default(),
        };
        let wire = serde_json::to_string(&frame).unwrap();
        let decoded = RequestFrame3::parse(&wire).unwrap();
        let answer = list_page_at(storage, owner(), &decoded, 0).await?;
        Ok(serde_json::from_value(serde_json::to_value(answer).unwrap()).unwrap())
    }

    /// A database closed and opened between two pages ends the first cursor. The
    /// walk that starts again asks for the same goal, and its rows are those the
    /// 1.0 store lists for it, in that order.
    #[tokio::test]
    async fn goal_filtered_tasks_keep_their_goal_across_a_reopen() {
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
            // SQLite stores a task only with canonical millisecond UTC times.
            let mut task = task(id, status, FACTORY_TIMESTAMP);
            task.goal_id = Some(goal.into());
            task
        })
        .collect();

        let root = tempfile::tempdir().unwrap();
        let legacy = FileTaskStore::new(Paths::new(root.path()));
        for row in &inserted {
            legacy.save(row).await.unwrap();
        }
        let filter = TaskFilter {
            status: None,
            goal_id: Some("goal_a".into()),
        };
        let expected = legacy.list(&filter).await.unwrap();
        let ids: Vec<_> = expected.iter().map(|task| task.id.as_str()).collect();
        assert_eq!(ids, ["tsk_a", "tsk_f", "tsk_c", "tsk_d"]);

        let data = DataDir::acquire(
            &root.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .unwrap();
        let data = Arc::new(data);
        let open = || SqliteStorage::open(Arc::clone(&data), StorageOptions::default()).unwrap();
        let mut storage = Some(open());
        for row in inserted {
            storage
                .as_ref()
                .unwrap()
                .transaction(owner(), Lane::Entities, move |unit| {
                    unit.create(Entity::Task(Box::new(row))).map(|_| ())
                })
                .await
                .unwrap();
        }

        let goal = Id::new("goal_a").unwrap();
        for by_goal_tasks in [false, true] {
            let mut answers: Vec<Answer> = Vec::new();
            // Both operations share this: reopen before the second request, and
            // shrink the page so that the small fixture needs two.
            let mut fetch = async |req: Request, mut page: PageArgs| {
                if answers.len() == 1 {
                    let old = storage.take().unwrap();
                    old.close().await.unwrap();
                    drop(old);
                    storage = Some(open());
                }
                page.limit = 2;
                let answer = daemon(storage.as_ref().unwrap(), req, page).await;
                answers.push(answer.clone());
                answer
            };
            let listed = if by_goal_tasks {
                let args = GoalTasksArgs { id: goal.clone() };
                list_goal_tasks(args.clone(), ListFlags::default(), async |sent, page| {
                    assert_eq!(sent, args);
                    fetch(Request::GoalTasks(sent), page).await
                })
                .await
            } else {
                let args = TaskListArgs {
                    status: None,
                    goal_id: Some(goal.clone()),
                };
                list_tasks(args.clone(), ListFlags::default(), async |sent, page| {
                    assert_eq!(sent, args);
                    fetch(Request::TaskList(sent), page).await
                })
                .await
            };
            assert_eq!(
                listed,
                Ok(TaskList::All(Restored::Legacy(expected.clone()))),
                "goal.tasks: {by_goal_tasks}"
            );
            let [Ok(_), Err(refused), Ok(_), Ok(_)] = answers.as_slice() else {
                panic!("page, refusal, page, page expected: {answers:?}");
            };
            assert_eq!(*refused, invalid_cursor_error());
        }
        storage.unwrap().close().await.unwrap();
    }
}
