//! Inactive protocol 3 adapter for `run.list` (R49, T17).

use super::{ListFlagError, ListFlags, Listing, WALK_PAGE_LIMIT, WalkError, walk_all};
use orch_domain::Run;
use orch_proto::bounded::Id;
use orch_proto::error::ErrorBody;
use orch_proto::ops::args::RunListArgs;
use orch_proto::v3::page::{Page, PageArgs, Sort};
use orch_proto::v3::revision::Versioned;

/// Filters that apply to each page of a run list.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunFilters {
    pub task_id: Option<Id>,
    pub agent_id: Option<Id>,
    pub since_ms: Option<u64>,
}

/// The entire legacy-shaped list or one protocol 3 page.
#[derive(Debug, Clone, PartialEq)]
pub enum RunList {
    All(Vec<Run>),
    Page(Page<Versioned<Run>>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunListError {
    Flags(ListFlagError),
    List(WalkError),
}

impl std::fmt::Display for RunListError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Flags(error) => error.fmt(f),
            Self::List(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for RunListError {}

/// Walk by immutable ID and then order the complete list by original start
/// text (newest first) and ID, including for a task filter. An explicit page
/// keeps the daemon's default order, which for one task is by numeric attempt
/// descending and then by ID.
pub async fn list_runs(
    filters: RunFilters,
    flags: ListFlags,
    mut fetch: impl AsyncFnMut(RunListArgs, PageArgs) -> Result<Page<Versioned<Run>>, ErrorBody>,
) -> Result<RunList, RunListError> {
    let args = RunListArgs {
        task_id: filters.task_id,
        agent_id: filters.agent_id,
        since_ms: filters.since_ms,
        // The protocol 2 field is a row cap. Protocol 3 uses only PageArgs.
        limit: None,
    };
    match flags.plan().map_err(RunListError::Flags)? {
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
                |row| &row.entity.id,
            )
            .await
            .map_err(RunListError::List)?;
            let mut runs: Vec<_> = rows.into_iter().map(|row| row.entity).collect();
            runs.sort_by(|a, b| {
                b.started_at
                    .cmp(&a.started_at)
                    .then_with(|| a.id.cmp(&b.id))
            });
            Ok(RunList::All(runs))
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
        .map(RunList::Page)
        .map_err(|error| RunListError::List(WalkError::Daemon(error))),
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;
    use std::sync::Arc;

    use super::*;
    use orch_core::store::{Caller, Entity, Lane, Principal, StorageExt};
    use orch_core::test_support::make_run;
    use orch_daemon::ops::protocol3::list_page_at;
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{SqliteStorage, StorageOptions};
    use orch_proto::frame::RequestId;
    use orch_proto::ops::Request;
    use orch_proto::v3::request::RequestFrame3;

    fn owner() -> Caller {
        Caller {
            principal: Principal::Owner {
                identity: "owner".into(),
            },
            project: "p".into(),
        }
    }

    async fn sqlite() -> (SqliteStorage, tempfile::TempDir) {
        let root = tempfile::tempdir().unwrap();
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
        let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
        storage
            .transaction(owner(), Lane::Entities, |unit| {
                let tied = "2026-01-01T00:00:00Z";
                for (id, task, attempt, started_at) in [
                    ("run_a", "tsk_x", 10, tied),
                    ("run_z", "tsk_x", 2, "2026-01-01T00:30:00+02:00"),
                    ("run_B", "tsk_x", 10, tied),
                    ("run_other", "tsk_y", 1, "2026-01-02T00:00:00Z"),
                ] {
                    let mut run = make_run();
                    run.id = id.into();
                    run.task_id = task.into();
                    run.attempt = attempt;
                    run.started_at = started_at.into();
                    unit.create(Entity::Run(Box::new(run)))?;
                }
                Ok(())
            })
            .await
            .unwrap();
        (storage, root)
    }

    async fn daemon(
        storage: &SqliteStorage,
        runs: RunListArgs,
        page: PageArgs,
    ) -> Result<Page<Versioned<Run>>, ErrorBody> {
        let frame = RequestFrame3 {
            id: RequestId(NonZeroU64::MIN),
            key: None,
            req: Request::RunList(runs),
            expected_revision: None,
            page: Some(page),
            agent_limit: Default::default(),
        };
        let wire = serde_json::to_string(&frame).expect("only PageArgs supplies a wire limit");
        let decoded = RequestFrame3::parse(&wire).unwrap();
        assert_eq!(decoded, frame);
        let answer = list_page_at(storage, owner(), &decoded, 0).await?;
        Ok(serde_json::from_value(serde_json::to_value(answer).unwrap()).unwrap())
    }

    fn task_filter() -> RunFilters {
        RunFilters {
            task_id: Some(Id::new("tsk_x").unwrap()),
            ..RunFilters::default()
        }
    }

    #[tokio::test]
    async fn full_run_lists_use_original_start_text_even_for_one_task() {
        let (storage, _root) = sqlite().await;
        for (filter, expected) in [
            (
                RunFilters::default(),
                &["run_other", "run_z", "run_B", "run_a"][..],
            ),
            (task_filter(), &["run_z", "run_B", "run_a"][..]),
        ] {
            let mut calls = 0;
            let listed = list_runs(filter, ListFlags::default(), async |runs, mut args| {
                assert_eq!(args.limit, 1000);
                assert_eq!(args.sort, Sort::Id);
                assert!(!args.with_count);
                assert_eq!(args.cursor.is_some(), calls > 0);
                calls += 1;
                // Make the walk cross a page boundary with a small fixture.
                args.limit = 2;
                daemon(&storage, runs, args).await
            })
            .await
            .unwrap();
            let RunList::All(runs) = listed else {
                panic!("expected a full list");
            };
            assert_eq!(calls, 2);
            let ids: Vec<_> = runs.iter().map(|run| run.id.as_str()).collect();
            assert_eq!(ids, expected);
            let offset = runs.iter().find(|run| run.id == "run_z").unwrap();
            assert_eq!(offset.started_at, "2026-01-01T00:30:00+02:00");
        }
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn explicit_task_page_keeps_numeric_attempt_order_and_id_ties() {
        let (storage, _root) = sqlite().await;
        let listed = list_runs(
            task_filter(),
            ListFlags {
                limit: Some(3),
                cursor: None,
            },
            async |runs, args| {
                assert_eq!(args.limit, 3);
                assert_eq!(args.sort, Sort::Default);
                assert!(!args.with_count);
                daemon(&storage, runs, args).await
            },
        )
        .await
        .unwrap();
        let RunList::Page(page) = listed else {
            panic!("expected a single page");
        };
        let rows: Vec<_> = page
            .items
            .iter()
            .map(|row| (row.entity.id.as_str(), row.entity.attempt))
            .collect();
        assert_eq!(rows, [("run_B", 10), ("run_a", 10), ("run_z", 2)]);
        assert_eq!(page.next_cursor, None);
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn run_limit_one_keeps_revision_and_cursor() {
        let (storage, _root) = sqlite().await;
        let mut cursor = None;
        for expected in ["run_B", "run_a"] {
            let mut calls = 0;
            let listed = list_runs(
                task_filter(),
                ListFlags {
                    limit: Some(1),
                    cursor: cursor.clone(),
                },
                async |runs, args| {
                    assert_eq!(args.limit, 1);
                    assert_eq!(
                        args.cursor.as_ref().map(|token| token.as_str()),
                        cursor.as_deref()
                    );
                    calls += 1;
                    daemon(&storage, runs, args).await
                },
            )
            .await
            .unwrap();
            let RunList::Page(page) = listed else {
                panic!("expected a single page");
            };
            assert_eq!(calls, 1);
            assert_eq!(page.items.len(), 1);
            assert_eq!(page.items[0].entity.id, expected);
            assert_eq!(page.items[0].revision.get(), 1);
            let next = page.next_cursor.expect("more runs remain");
            assert_ne!(cursor.as_deref(), Some(next.as_str()));
            cursor = Some(next.as_str().to_owned());
        }
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn run_limit_zero_sends_nothing() {
        let listed = list_runs(
            task_filter(),
            ListFlags {
                limit: Some(0),
                cursor: None,
            },
            async |_, _| panic!("invalid flags must be refused before fetching"),
        )
        .await;
        assert_eq!(listed, Err(RunListError::Flags(ListFlagError::Limit)));
    }
}
