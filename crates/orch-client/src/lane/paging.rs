//! The nine paged lists in their protocol-2 shape, over protocol 3.
//! [`Connection::request`](super::Connection::request) answers them with this on
//! a SQLite project.
//!
//! [`list_all`] takes the protocol-2 request and returns every row, filtered,
//! ordered and capped as protocol 2 answers it. It walks the pages of
//! [`crate::protocol3::paging`] and asks nothing else of its caller than to send
//! one page request. A failure is the answer: there is no partial list and no
//! other protocol to fall back on.
//!
//! `agent.list` pages stored agents only, while protocol 2 also lists the agents
//! of remote peers. [`append_remote_agents`] adds those from `remote.status`; a
//! caller of [`list_all`] must do so before it shows the list. A
//! [`Connection`](super::Connection) has already done it, so its callers must not.

use super::not_executed;
use crate::ClientError;
use crate::protocol3::ordinary::OrdinarySession;
use crate::protocol3::paging::{WALK_PAGE_LIMIT, Walk, WalkError, decode_page, order};
use orch_domain::{Agent, AgentStatus, Goal, Message, RemoteRef, RemoteStatus, Run, Task, Team};
use orch_proto::handshake::STOP_COMPLETION_TIMEOUT;
use orch_proto::ops::Request;
use orch_proto::ops::args::RunListArgs;
use orch_proto::ops::results::ContextEntry;
use orch_proto::v3::page::{Page, PageArgs, Sort};
use orch_proto::v3::response::OkFrame3;
use orch_proto::v3::revision::Versioned;
use serde::de::DeserializeOwned;
use std::future::Future;
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

/// Reuse the bounded daemon-status wait for the entire buffered list, including
/// cursor restarts and the agent list's remote status call.
pub(super) const LIST_COMPLETION_TIMEOUT: Duration = STOP_COMPLETION_TIMEOUT;

/// Every row of one list, as the protocol-2 result of its operation.
#[derive(Debug, Clone, PartialEq)]
pub enum Listed {
    /// `task.list` and `goal.tasks`.
    Tasks(Vec<Task>),
    Goals(Vec<Goal>),
    /// Stored agents only; see [`append_remote_agents`].
    Agents(Vec<Agent>),
    Teams(Vec<Team>),
    Runs(Vec<Run>),
    /// `message.list` and `message.inbox`.
    Messages(Vec<Message>),
    Context(Vec<ContextEntry>),
}

/// Read the whole list `request` names. `fetch` sends one page request and
/// returns its terminal frame. Any other operation is refused before `fetch`.
///
/// A failed read reports `NotExecuted` and discards the buffered rows. A daemon
/// refusal keeps its diagnostics. The completion deadline spans all pages and
/// restarts, and expiry drops an in-flight fetch.
pub async fn list_all(
    request: Request,
    fetch: impl AsyncFnMut(Request, PageArgs) -> Result<OkFrame3, ClientError>,
) -> Result<Listed, ClientError> {
    let deadline = Instant::now() + LIST_COMPLETION_TIMEOUT;
    finish_list(deadline, list_from(request, &mut Fetch(fetch), deadline)).await
}

/// Where the pages of a walk come from. Each call sends one page request.
pub(crate) trait PageSource {
    async fn page<T: DeserializeOwned>(
        &mut self,
        request: Request,
        page: PageArgs,
    ) -> Result<Page<T>, ClientError>;
}

/// The frames of [`list_all`]'s caller, decoded here.
struct Fetch<F>(F);

impl<F> PageSource for Fetch<F>
where
    F: AsyncFnMut(Request, PageArgs) -> Result<OkFrame3, ClientError>,
{
    async fn page<T: DeserializeOwned>(
        &mut self,
        request: Request,
        page: PageArgs,
    ) -> Result<Page<T>, ClientError> {
        let limit = page.limit;
        let ok = (self.0)(request, page).await?;
        decode_page(&ok, limit).map_err(not_executed)
    }
}

/// The session decodes its own pages, so that an unusable one poisons it.
struct SessionPages<'a> {
    session: &'a mut OrdinarySession,
    first_commit_seq: Option<u64>,
}

impl PageSource for SessionPages<'_> {
    async fn page<T: DeserializeOwned>(
        &mut self,
        request: Request,
        page: PageArgs,
    ) -> Result<Page<T>, ClientError> {
        let first = page.cursor.is_none();
        let rows = self.session.read_page(request, page).await?;
        // A cursor refusal restarts the walk with a new first page.
        if first {
            self.first_commit_seq = self.session.last_commit_seq();
        }
        Ok(rows)
    }
}

pub(super) async fn list_on_session(
    request: Request,
    session: &mut OrdinarySession,
    deadline: Instant,
) -> Result<(Listed, Option<u64>), ClientError> {
    let mut source = SessionPages {
        session,
        first_commit_seq: None,
    };
    let listed = list_from(request, &mut source, deadline).await?;
    Ok((listed, source.first_commit_seq))
}

/// [`list_all`] over any [`PageSource`].
async fn list_from(
    request: Request,
    source: &mut impl PageSource,
    deadline: Instant,
) -> Result<Listed, ClientError> {
    Ok(match request {
        Request::TaskList(_) | Request::GoalTasks(_) => Listed::Tasks(
            order::tasks(
                walk(request, source, deadline, |row: &order::Row<Task>| {
                    &row.entity.entity.id
                })
                .await?,
            )
            .into_rows(),
        ),
        Request::GoalList(_) => Listed::Goals(
            order::goals(
                walk(request, source, deadline, |row: &order::Row<Goal>| {
                    &row.entity.entity.id
                })
                .await?,
            )
            .into_rows(),
        ),
        Request::AgentList(_) => Listed::Agents(
            order::agents(
                walk(request, source, deadline, |row: &order::Row<Agent>| {
                    &row.entity.entity.id
                })
                .await?,
            )
            .into_rows(),
        ),
        Request::MessageList(_) | Request::MessageInbox(_) => Listed::Messages(
            order::messages(
                walk(request, source, deadline, |row: &order::Row<Message>| {
                    &row.entity.entity.id
                })
                .await?,
            )
            .into_rows(),
        ),
        Request::TeamList(_) => Listed::Teams(order::teams(
            walk(request, source, deadline, |row: &Versioned<Team>| {
                &row.entity.id
            })
            .await?,
        )),
        Request::RunList(args) => {
            // The protocol-2 member is a cap on the newest rows. Protocol 3
            // bounds each page by `PageArgs`, so the cap is applied here.
            let limit = args.limit;
            let sent = Request::RunList(RunListArgs {
                limit: None,
                ..args
            });
            let rows = walk(sent, source, deadline, |row: &Versioned<Run>| {
                &row.entity.id
            })
            .await?;
            let mut runs = order::runs(rows);
            if let Some(limit) = limit {
                runs.truncate(limit as usize);
            }
            Listed::Runs(runs)
        }
        // For context the sort `id` is the key, which is 1.0's order. Which
        // entries are live is the daemon's answer.
        Request::ContextList(_) => Listed::Context(
            walk(
                request,
                source,
                deadline,
                |row: &Versioned<ContextEntry>| &row.entity.key,
            )
            .await?
            .into_iter()
            .map(|row| row.entity)
            .collect(),
        ),
        other => {
            return Err(ClientError::InvalidArguments(format!(
                "{} is not a paged list",
                other.name()
            )));
        }
    })
}

/// The agents of remote peers after the stored ones, projected from
/// `remote.status` as the daemon's protocol-2 `agent.list` projects them: named
/// `<id>@<alias>`, never autonomous, and offline when the peer is.
pub fn append_remote_agents(mut agents: Vec<Agent>, remotes: Vec<RemoteStatus>) -> Vec<Agent> {
    for remote in remotes {
        for mut agent in remote.agents {
            agent.id = format!("{}@{}", agent.id, remote.alias);
            agent.name = format!("{}@{}", agent.name, remote.alias);
            agent.adapter = "remote".into();
            agent.autonomous = Some(false);
            agent.remote = Some(RemoteRef {
                alias: remote.alias.clone(),
                online: remote.online,
            });
            if !remote.online {
                agent.status = AgentStatus::Offline;
            }
            agents.push(agent);
        }
    }
    agents
}

/// The rows of one walk by the sort `id`.
async fn walk<T: DeserializeOwned>(
    request: Request,
    source: &mut impl PageSource,
    deadline: Instant,
    id_of: fn(&T) -> &str,
) -> Result<Vec<T>, ClientError> {
    let mut walk = Walk::default();
    loop {
        // A ready fetch can complete without yielding to the outer timer.
        check_deadline(deadline)?;
        let page = PageArgs {
            limit: WALK_PAGE_LIMIT,
            cursor: walk.cursor(),
            sort: Sort::Id,
            with_count: false,
        };
        let answer = match source.page::<T>(request.clone(), page).await {
            Ok(page) => Ok(page),
            Err(ClientError::Remote(body)) => Err(body),
            Err(other) => return Err(read_error(other)),
        };
        match walk.accept(answer, id_of) {
            Ok(Some(rows)) => return Ok(rows),
            Ok(None) => {}
            Err(WalkError::Daemon(body)) => return Err(read_error(ClientError::Remote(body))),
            Err(error) => return Err(not_executed(&error.to_string())),
        }
    }
}

pub(super) fn read_error(error: ClientError) -> ClientError {
    super::read_error(
        error,
        "the daemon connection failed or its list reply could not be read",
    )
}

pub(super) fn check_deadline(deadline: Instant) -> Result<(), ClientError> {
    if Instant::now() >= deadline {
        return Err(list_timeout());
    }
    Ok(())
}

pub(super) async fn finish_list<T>(
    deadline: Instant,
    read: impl Future<Output = Result<T, ClientError>>,
) -> Result<T, ClientError> {
    // Dropping an in-flight session read arms its existing poison latch.
    let result = timeout_at(deadline, read)
        .await
        .map_err(|_| list_timeout())?;
    // Include the time spent decoding and ordering pages in the deadline.
    check_deadline(deadline)?;
    result
}

fn list_timeout() -> ClientError {
    not_executed("the list did not finish before its deadline")
}

#[cfg(test)]
pub(super) mod tests;
