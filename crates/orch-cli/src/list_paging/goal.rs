//! Inactive protocol 3 adapter for `goal.list` (R49, T17).

use super::order::{self, Restored, Row};
use super::{
    ListFlagError, ListFlags, Listing, WALK_PAGE_LIMIT, WalkError, walk_all, without_position,
};
use orch_domain::Goal;
use orch_proto::error::ErrorBody;
use orch_proto::ops::args::GoalListArgs;
use orch_proto::v3::page::{Page, PageArgs, Sort};
use orch_proto::v3::revision::Versioned;

/// The entire list or one protocol 3 page.
#[derive(Debug, Clone, PartialEq)]
pub enum GoalList {
    /// Every row. [`Restored::Received`] says that a row had no position, so
    /// that the rows are not in 1.0's order.
    All(Restored<Goal>),
    Page(Page<Versioned<Goal>>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GoalListError {
    Flags(ListFlagError),
    List(WalkError),
}

impl std::fmt::Display for GoalListError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Flags(error) => error.fmt(f),
            Self::List(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for GoalListError {}

/// Walk by immutable ID and then order the complete list once. An explicit page
/// keeps the daemon's default order, revisions and cursor. The status filter is
/// the same on every page.
pub async fn list_goals(
    filters: GoalListArgs,
    flags: ListFlags,
    mut fetch: impl AsyncFnMut(GoalListArgs, PageArgs) -> Result<Page<Row<Goal>>, ErrorBody>,
) -> Result<GoalList, GoalListError> {
    match flags.plan().map_err(GoalListError::Flags)? {
        Listing::Walk => {
            let rows = walk_all(
                async |cursor| {
                    fetch(
                        filters.clone(),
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
            .map_err(GoalListError::List)?;
            Ok(GoalList::All(order::goals(rows)))
        }
        Listing::Page { limit, cursor } => fetch(
            filters,
            PageArgs {
                limit,
                cursor,
                sort: Sort::Default,
                with_count: false,
            },
        )
        .await
        .map(|page| GoalList::Page(without_position(page)))
        .map_err(|error| GoalListError::List(WalkError::Daemon(error))),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::num::NonZeroU64;
    use std::sync::Arc;

    use super::*;
    use orch_core::storage::{GoalFilter, GoalStore};
    use orch_core::store::{Caller, Entity, Lane, Principal, StorageExt};
    use orch_daemon::ops::protocol3::list_page_at;
    use orch_domain::GoalStatus;
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{SqliteStorage, StorageOptions};
    use orch_infra::storage::{FileGoalStore, Paths};
    use orch_proto::frame::RequestId;
    use orch_proto::ops::Request;
    use orch_proto::v3::page::{Cursor, Position, Positioned, invalid_cursor_error};
    use orch_proto::v3::request::RequestFrame3;
    use orch_proto::v3::revision::Revision;

    const AT: &str = "2026-01-01T00:00:00Z";
    /// An earlier instant than [`AT`] whose text sorts after it.
    const OFFSET: &str = "2026-01-01T00:30:00+02:00";

    type Answer = Result<Page<Row<Goal>>, ErrorBody>;

    fn goal(id: &str, status: GoalStatus, updated_at: Option<&str>) -> Goal {
        Goal {
            id: id.into(),
            title: id.into(),
            description: String::new(),
            status,
            assignee: None,
            created_at: AT.into(),
            updated_at: updated_at.map(str::to_owned),
        }
    }

    fn row(goal: &Goal, position: Option<u64>) -> Row<Goal> {
        Versioned {
            entity: Positioned {
                entity: goal.clone(),
                position: position.map(|p| Position::new(p).unwrap()),
            },
            revision: Revision::new(7).unwrap(),
        }
    }

    fn page(rows: &[Row<Goal>], next: Option<&str>) -> Page<Row<Goal>> {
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

    fn filters() -> GoalListArgs {
        GoalListArgs {
            status: Some(GoalStatus::Active),
        }
    }

    async fn scripted(
        flags: ListFlags,
        answers: impl IntoIterator<Item = Answer>,
    ) -> (Result<GoalList, GoalListError>, Vec<PageArgs>) {
        let mut answers: VecDeque<_> = answers.into_iter().collect();
        let mut asked = Vec::new();
        let listed = list_goals(filters(), flags, async |sent, request| {
            assert_eq!(sent, filters(), "every page carries the filter");
            asked.push(request);
            answers.pop_front().expect("unexpected page request")
        })
        .await;
        assert!(answers.is_empty(), "unused page answers");
        (listed, asked)
    }

    #[tokio::test]
    async fn full_goal_list_orders_1001_rows_once_by_status_time_text_and_position() {
        // Positions run against the ids. An absent time ties with an empty one.
        let mut goals: Vec<_> = (0..1001)
            .map(|n| goal(&format!("goal_{n:04}"), GoalStatus::Active, None))
            .collect();
        goals[998].updated_at = Some(String::new());
        goals[3].updated_at = Some(AT.into());
        goals[5].updated_at = Some(OFFSET.into());
        goals[1000].status = GoalStatus::Paused;
        let rows: Vec<_> = goals
            .iter()
            .zip((1..=1001).rev())
            .map(|(goal, position)| row(goal, Some(position)))
            .collect();

        let (listed, asked) = scripted(
            ListFlags::default(),
            [
                Ok(page(&rows[..1000], Some("continue"))),
                Ok(page(&rows[1000..], None)),
            ],
        )
        .await;

        // The paused goal holds the lowest position and is still last.
        let expected = [5, 3]
            .into_iter()
            .chain((0..1000).rev().filter(|n| *n != 5 && *n != 3))
            .chain([1000])
            .map(|n| goals[n].clone())
            .collect();
        assert_eq!(listed, Ok(GoalList::All(Restored::Legacy(expected))));
        assert_eq!(
            asked,
            [
                args(1000, None, Sort::Id),
                args(1000, Some("continue"), Sort::Id)
            ]
        );
    }

    #[tokio::test]
    async fn one_missing_position_keeps_the_received_order_of_every_goal() {
        let first = goal("goal_a", GoalStatus::Paused, None);
        let second = goal("goal_b", GoalStatus::Active, None);
        let (listed, _) = scripted(
            ListFlags::default(),
            [
                Ok(page(&[row(&first, None)], Some("continue"))),
                Ok(page(&[row(&second, Some(1))], None)),
            ],
        )
        .await;
        assert_eq!(
            listed,
            Ok(GoalList::All(Restored::Received(vec![first, second])))
        );
    }

    #[tokio::test]
    async fn an_explicit_goal_page_keeps_its_order_revisions_and_cursor() {
        // A sort by 1.0's keys would swap these.
        let goals = [
            goal("goal_a", GoalStatus::Paused, None),
            goal("goal_b", GoalStatus::Active, None),
        ];
        let rows = [row(&goals[0], Some(2)), row(&goals[1], Some(1))];
        for limit in [1, 2] {
            let (listed, asked) = scripted(
                ListFlags {
                    limit: Some(limit),
                    cursor: Some("resume".into()),
                },
                [Ok(page(&rows[..limit as usize], Some("next")))],
            )
            .await;
            let expected = Page {
                items: goals[..limit as usize]
                    .iter()
                    .map(|entity| Versioned {
                        entity: entity.clone(),
                        revision: Revision::new(7).unwrap(),
                    })
                    .collect(),
                next_cursor: Some(Cursor::new("next").unwrap()),
                total: None,
            };
            assert_eq!(listed, Ok(GoalList::Page(expected)));
            assert_eq!(asked, [args(limit, Some("resume"), Sort::Default)]);
        }
    }

    #[tokio::test]
    async fn goal_limit_zero_sends_nothing() {
        let (listed, asked) = scripted(
            ListFlags {
                limit: Some(0),
                cursor: None,
            },
            [],
        )
        .await;
        assert_eq!(listed, Err(GoalListError::Flags(ListFlagError::Limit)));
        assert!(asked.is_empty());
    }

    #[tokio::test]
    async fn refused_goal_resume_discards_the_buffer_and_starts_again() {
        let stale = goal("goal_a", GoalStatus::Active, None);
        let fresh = goal("goal_b", GoalStatus::Active, None);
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
            Ok(GoalList::All(Restored::Legacy(vec![fresh.clone()])))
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
    async fn fourth_goal_resume_refusal_returns_exit_one() {
        let first = page(
            &[row(&goal("goal_a", GoalStatus::Active, None), Some(1))],
            Some("stale"),
        );
        let (listed, asked) = scripted(
            ListFlags::default(),
            (0..4).flat_map(|_| [Ok(first.clone()), Err(invalid_cursor_error())]),
        )
        .await;
        let Err(GoalListError::List(error)) = listed else {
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
    async fn daemon(storage: &SqliteStorage, goals: GoalListArgs, page: PageArgs) -> Answer {
        let frame = RequestFrame3 {
            id: RequestId(NonZeroU64::MIN),
            key: None,
            req: Request::GoalList(goals),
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
    /// walk that starts again asks with the same status, and its rows are those
    /// the 1.0 store lists for it, in that order.
    #[tokio::test]
    async fn filtered_goals_keep_their_status_across_a_reopen() {
        let inserted = [
            goal("goal_e", GoalStatus::Active, None),
            goal("goal_d", GoalStatus::Paused, Some(AT)),
            goal("goal_c", GoalStatus::Active, Some(AT)),
            goal("goal_b", GoalStatus::Active, None),
            goal("goal_a", GoalStatus::Paused, None),
        ];
        let root = tempfile::tempdir().unwrap();
        let legacy = FileGoalStore::new(Paths::new(root.path()));
        for row in &inserted {
            legacy.save(row).await.unwrap();
        }
        let filter = GoalFilter::with_status(GoalStatus::Active);
        let expected = legacy.list(&filter).await.unwrap();
        let ids: Vec<_> = expected.iter().map(|goal| goal.id.as_str()).collect();
        assert_eq!(ids, ["goal_c", "goal_e", "goal_b"]);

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
                    unit.create(Entity::Goal(Box::new(row))).map(|_| ())
                })
                .await
                .unwrap();
        }

        let mut answers: Vec<Answer> = Vec::new();
        let listed = list_goals(filters(), ListFlags::default(), async |sent, mut page| {
            assert_eq!(sent, filters());
            if answers.len() == 1 {
                let old = storage.take().unwrap();
                old.close().await.unwrap();
                drop(old);
                storage = Some(open());
            }
            // Shrink the page so that the small fixture needs two.
            page.limit = 2;
            let answer = daemon(storage.as_ref().unwrap(), sent, page).await;
            answers.push(answer.clone());
            answer
        })
        .await;

        assert_eq!(listed, Ok(GoalList::All(Restored::Legacy(expected))));
        let [Ok(_), Err(refused), Ok(_), Ok(_)] = answers.as_slice() else {
            panic!("page, refusal, page, page expected: {answers:?}");
        };
        assert_eq!(*refused, invalid_cursor_error());
        storage.unwrap().close().await.unwrap();
    }
}
