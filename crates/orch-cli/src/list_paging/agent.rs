//! Inactive protocol 3 adapter for `agent.list` (R49, T17).

use super::order::{self, Restored, Row};
use super::{ListFlagError, ListFlags, Listing, WALK_PAGE_LIMIT, WalkError, walk_all};
use orch_domain::Agent;
use orch_proto::error::ErrorBody;
use orch_proto::v3::page::{Page, PageArgs, Sort};

/// Stored agents in the legacy list shape, or one protocol 3 page.
#[derive(Debug, Clone, PartialEq)]
pub enum AgentList {
    All(Vec<Agent>),
    Page(Page<Row<Agent>>),
}

/// Why the adapter gave no list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentListError {
    Flags(ListFlagError),
    List(WalkError),
}

impl std::fmt::Display for AgentListError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Flags(error) => error.fmt(f),
            Self::List(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for AgentListError {}

/// Walk stored agents by ID, then restore the save order when every row has a
/// position. An explicit page keeps the daemon's order and metadata. Both
/// paths keep the capabilities projected by the daemon.
pub async fn list_agents(
    flags: ListFlags,
    mut fetch: impl AsyncFnMut(PageArgs) -> Result<Page<Row<Agent>>, ErrorBody>,
) -> Result<AgentList, AgentListError> {
    match flags.plan().map_err(AgentListError::Flags)? {
        Listing::Walk => {
            let rows = walk_all(
                async |cursor| {
                    fetch(PageArgs {
                        limit: WALK_PAGE_LIMIT,
                        cursor,
                        sort: Sort::Id,
                        with_count: false,
                    })
                    .await
                },
                |row| &row.entity.entity.id,
            )
            .await
            .map_err(AgentListError::List)?;
            let agents = match order::agents(rows) {
                Restored::Legacy(agents) | Restored::Received(agents) => agents,
            };
            Ok(AgentList::All(agents))
        }
        Listing::Page { limit, cursor } => fetch(PageArgs {
            limit,
            cursor,
            sort: Sort::Default,
            with_count: false,
        })
        .await
        .map(AgentList::Page)
        .map_err(|error| AgentListError::List(WalkError::Daemon(error))),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use super::*;
    use orch_infra::storage::agent::host_capability;
    use orch_proto::v3::page::{Cursor, Position, Positioned, invalid_cursor_error};
    use orch_proto::v3::revision::{Revision, Versioned};
    use serde_json::json;

    type Answer = Result<Page<Row<Agent>>, ErrorBody>;

    fn row(id: &str, position: Option<u64>) -> Row<Agent> {
        Versioned {
            entity: Positioned {
                entity: serde_json::from_value(json!({
                    "id": id, "name": id, "adapter": "shell", "config": {},
                    "status": "idle", "capabilities": [host_capability()],
                    "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0,
                              "total_runtime_ms": 0},
                }))
                .unwrap(),
                position: position.map(|position| Position::new(position).unwrap()),
            },
            revision: Revision::new(7).unwrap(),
        }
    }

    fn page(items: Vec<Row<Agent>>, next: Option<&str>) -> Page<Row<Agent>> {
        Page {
            items,
            next_cursor: next.map(|token| Cursor::new(token).unwrap()),
            total: None,
        }
    }

    fn args(limit: u32, cursor: Option<&str>, sort: Sort) -> PageArgs {
        PageArgs::check(
            "agent.list",
            Some(u64::from(limit)),
            cursor.map(|token| Cursor::new(token).unwrap()),
            Some(sort),
            false,
        )
        .unwrap()
    }

    async fn scripted(
        flags: ListFlags,
        answers: impl IntoIterator<Item = Answer>,
    ) -> (Result<AgentList, AgentListError>, Vec<PageArgs>) {
        let mut answers: VecDeque<_> = answers.into_iter().collect();
        let mut asked = Vec::new();
        let listed = list_agents(flags, async |request| {
            asked.push(request);
            answers.pop_front().expect("unexpected page request")
        })
        .await;
        assert!(answers.is_empty(), "unused page answers");
        (listed, asked)
    }

    #[tokio::test]
    async fn complete_walk_restores_1001_agents_in_save_order_with_capabilities() {
        let first: Vec<_> = (0..1000)
            .map(|n| row(&format!("agt_{n:04}"), Some(1001 - n)))
            .collect();
        let mut peer = row("agt_1000", Some(1));
        peer.entity.entity.capabilities = vec!["synthetic-peer-cap".into()];
        peer.entity.entity.remote = Some(orch_domain::remote::RemoteRef {
            alias: "synthetic-peer".into(),
            online: true,
        });
        let expected: Vec<_> = std::iter::once(peer.entity.entity.clone())
            .chain(first.iter().rev().map(|row| row.entity.entity.clone()))
            .collect();
        let (listed, asked) = scripted(
            ListFlags::default(),
            [Ok(page(first, Some("next"))), Ok(page(vec![peer], None))],
        )
        .await;

        assert_eq!(
            asked,
            [
                args(1000, None, Sort::Id),
                args(1000, Some("next"), Sort::Id)
            ]
        );
        let AgentList::All(agents) = listed.unwrap() else {
            panic!("expected the complete list");
        };
        assert_eq!(agents, expected);
        let json = serde_json::to_value(agents).unwrap();
        let rows = json.as_array().unwrap();
        assert_eq!(rows[0]["capabilities"], json!(["synthetic-peer-cap"]));
        assert_eq!(rows[1]["capabilities"], json!([host_capability()]));
        assert!(
            rows.iter()
                .all(|row| row.get("revision").is_none() && row.get("position").is_none())
        );
    }

    #[tokio::test]
    async fn a_missing_position_on_a_later_page_keeps_the_whole_received_order() {
        let first = row("agt_a", Some(10));
        let second = row("agt_b", Some(4));
        let third = row("agt_c", None);
        let expected = [&first, &second, &third]
            .map(|row| row.entity.entity.clone())
            .to_vec();
        let (listed, asked) = scripted(
            ListFlags::default(),
            [
                Ok(page(vec![first, second], Some("next"))),
                Ok(page(vec![third], None)),
            ],
        )
        .await;
        assert_eq!(listed, Ok(AgentList::All(expected)));
        assert_eq!(
            asked,
            [
                args(1000, None, Sort::Id),
                args(1000, Some("next"), Sort::Id)
            ]
        );
    }

    #[tokio::test]
    async fn limit_one_keeps_the_page_and_limit_zero_sends_nothing() {
        let answer = page(vec![row("agt_a", Some(3))], Some("next"));
        let (listed, asked) = scripted(
            ListFlags {
                limit: Some(1),
                cursor: Some("resume".into()),
            },
            [Ok(answer.clone())],
        )
        .await;
        assert_eq!(listed, Ok(AgentList::Page(answer)));
        assert_eq!(asked, [args(1, Some("resume"), Sort::Default)]);

        let (listed, asked) = scripted(
            ListFlags {
                limit: Some(0),
                cursor: None,
            },
            [],
        )
        .await;
        assert_eq!(listed, Err(AgentListError::Flags(ListFlagError::Limit)));
        assert!(asked.is_empty());
    }

    #[tokio::test]
    async fn a_refused_resume_discards_the_partial_walk_and_its_missing_position() {
        let stale = row("agt_a", None);
        let first = row("agt_a", Some(2));
        let second = row("agt_b", Some(1));
        let expected = vec![second.entity.entity.clone(), first.entity.entity.clone()];
        let (listed, asked) = scripted(
            ListFlags::default(),
            [
                Ok(page(vec![stale], Some("old"))),
                Err(invalid_cursor_error()),
                Ok(page(vec![first], Some("new"))),
                Ok(page(vec![second], None)),
            ],
        )
        .await;
        assert_eq!(listed, Ok(AgentList::All(expected)));
        assert_eq!(
            asked,
            [
                args(1000, None, Sort::Id),
                args(1000, Some("old"), Sort::Id),
                args(1000, None, Sort::Id),
                args(1000, Some("new"), Sort::Id),
            ]
        );
    }

    #[tokio::test]
    async fn the_fourth_refused_resume_returns_exit_one() {
        let first = page(vec![row("agt_a", Some(1))], Some("next"));
        let (listed, asked) = scripted(
            ListFlags::default(),
            (0..4).flat_map(|_| [Ok(first.clone()), Err(invalid_cursor_error())]),
        )
        .await;
        let Err(AgentListError::List(error)) = listed else {
            panic!("expected a terminal walk error");
        };
        assert_eq!(error, WalkError::RestartsExhausted { attempts: 4 });
        assert_eq!(error.exit_code(), 1);
        assert_eq!(asked.len(), 8);
        for pair in asked.as_chunks::<2>().0 {
            assert_eq!(
                pair,
                &[
                    args(1000, None, Sort::Id),
                    args(1000, Some("next"), Sort::Id)
                ]
            );
        }
    }
}
