//! Inactive protocol 3 adapter for `team.list` (R49, T17).

use super::{ListFlagError, ListFlags, Listing, WALK_PAGE_LIMIT, WalkError, walk_all};
use orch_domain::Team;
use orch_proto::error::ErrorBody;
use orch_proto::v3::page::{Page, PageArgs, Sort};
use orch_proto::v3::revision::Versioned;

/// The entire legacy-shaped list or one protocol 3 page.
#[derive(Debug, Clone, PartialEq)]
pub enum TeamList {
    All(Vec<Team>),
    Page(Page<Versioned<Team>>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TeamListError {
    Flags(ListFlagError),
    List(WalkError),
}

impl std::fmt::Display for TeamListError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Flags(error) => error.fmt(f),
            Self::List(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for TeamListError {}

/// Walk by immutable ID and then order the complete list by original creation
/// text and ID. An explicit page keeps the daemon's default order and metadata.
pub async fn list_teams(
    flags: ListFlags,
    mut fetch: impl AsyncFnMut(PageArgs) -> Result<Page<Versioned<Team>>, ErrorBody>,
) -> Result<TeamList, TeamListError> {
    match flags.plan().map_err(TeamListError::Flags)? {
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
                |row| &row.entity.id,
            )
            .await
            .map_err(TeamListError::List)?;
            let mut teams: Vec<_> = rows.into_iter().map(|row| row.entity).collect();
            teams.sort_by(|a, b| {
                a.created_at
                    .cmp(&b.created_at)
                    .then_with(|| a.id.cmp(&b.id))
            });
            Ok(TeamList::All(teams))
        }
        Listing::Page { limit, cursor } => fetch(PageArgs {
            limit,
            cursor,
            sort: Sort::Default,
            with_count: false,
        })
        .await
        .map(TeamList::Page)
        .map_err(|error| TeamListError::List(WalkError::Daemon(error))),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use super::*;
    use orch_domain::TeamStatus;
    use orch_proto::v3::page::{Cursor, invalid_cursor_error};
    use orch_proto::v3::revision::Revision;

    const EARLY_TEXT: &str = "2026-01-01T00:00:00Z";
    const LATE_TEXT: &str = "2026-01-01T00:30:00+02:00";

    type Answer = Result<Page<Versioned<Team>>, ErrorBody>;

    fn team(id: &str, created_at: &str) -> Team {
        Team {
            id: id.into(),
            name: format!("Team {id}"),
            description: None,
            status: TeamStatus::Active,
            members: Vec::new(),
            task_pool: Vec::new(),
            lead_agent_id: "agt_lead".into(),
            created_at: created_at.into(),
            updated_at: "2026-01-02T00:00:00Z".into(),
            config: Default::default(),
        }
    }

    fn page(teams: &[Team], next: Option<&str>) -> Page<Versioned<Team>> {
        Page {
            items: teams
                .iter()
                .cloned()
                .map(|entity| Versioned {
                    entity,
                    revision: Revision::new(7).unwrap(),
                })
                .collect(),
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

    async fn scripted(
        flags: ListFlags,
        answers: impl IntoIterator<Item = Answer>,
    ) -> (Result<TeamList, TeamListError>, Vec<PageArgs>) {
        let mut answers: VecDeque<_> = answers.into_iter().collect();
        let mut asked = Vec::new();
        let listed = list_teams(flags, async |request| {
            asked.push(request);
            answers.pop_front().expect("unexpected page request")
        })
        .await;
        assert!(answers.is_empty(), "unused page answers");
        (listed, asked)
    }

    #[tokio::test]
    async fn full_team_list_orders_1001_rows_once_by_creation_text_and_id() {
        let mut by_id: Vec<_> = (0..999)
            .map(|n| team(&format!("team_{n:04}"), LATE_TEXT))
            .collect();
        by_id.extend([team("team_A", EARLY_TEXT), team("team_a", EARLY_TEXT)]);
        let (listed, asked) = scripted(
            ListFlags::default(),
            [
                Ok(page(&by_id[..1000], Some("continue"))),
                Ok(page(&by_id[1000..], None)),
            ],
        )
        .await;

        // The tied rows cross the page boundary. By instant the other rows are older.
        let expected = by_id[999..].iter().chain(&by_id[..999]).cloned().collect();
        assert_eq!(listed, Ok(TeamList::All(expected)));
        assert_eq!(
            asked,
            [
                args(1000, None, Sort::Id),
                args(1000, Some("continue"), Sort::Id)
            ]
        );
    }

    #[tokio::test]
    async fn team_limit_one_keeps_the_revision_and_cursor_and_zero_sends_nothing() {
        let answer = page(&[team("team_A", EARLY_TEXT)], Some("next"));
        let (listed, asked) = scripted(
            ListFlags {
                limit: Some(1),
                cursor: Some("resume".into()),
            },
            [Ok(answer.clone())],
        )
        .await;
        assert_eq!(listed, Ok(TeamList::Page(answer)));
        assert_eq!(asked, [args(1, Some("resume"), Sort::Default)]);

        let (listed, asked) = scripted(
            ListFlags {
                limit: Some(0),
                cursor: None,
            },
            [],
        )
        .await;
        assert_eq!(listed, Err(TeamListError::Flags(ListFlagError::Limit)));
        assert!(asked.is_empty());
    }

    #[tokio::test]
    async fn refused_team_resume_discards_the_buffer_and_starts_again() {
        let stale = team("team_A", EARLY_TEXT);
        let fresh = team("team_B", LATE_TEXT);
        let (listed, asked) = scripted(
            ListFlags::default(),
            [
                Ok(page(&[stale], Some("stale"))),
                Err(invalid_cursor_error()),
                Ok(page(std::slice::from_ref(&fresh), None)),
            ],
        )
        .await;
        assert_eq!(listed, Ok(TeamList::All(vec![fresh])));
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
    async fn fourth_team_resume_refusal_returns_exit_one() {
        let first = page(&[team("team_A", EARLY_TEXT)], Some("stale"));
        let (listed, asked) = scripted(
            ListFlags::default(),
            (0..4).flat_map(|_| [Ok(first.clone()), Err(invalid_cursor_error())]),
        )
        .await;
        let Err(TeamListError::List(error)) = listed else {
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
                    args(1000, Some("stale"), Sort::Id)
                ]
            );
        }
    }
}
