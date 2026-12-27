//! Inactive dispatcher entry (T18, R52–R53): the matrix of [`authorize`] decides
//! from the daemon's own facts, and only an admitted call reaches the store opener.
//!
//! Nothing a request or a handshake declares is an input to the scope: the
//! principal comes from the record the daemon made for the connection, the
//! project is the served one, and the fence is the lease the daemon bound to the
//! connection, compared with the lease it holds now.
//!
//! The entry is for calls a connection makes. The daemon's own work has no
//! session and does not pass here: it renews the runs it supervises whatever
//! their deadline (R42).
//!
//! The intent reads, lease changes, list replies and metrics reads below name
//! their own operations. They take authority and served time from the same
//! facts the entry decided on.

use orch_core::store::attention::DiskSubject;
use orch_core::store::intents::Intent;
use orch_core::store::leases::Lease;
use orch_core::store::{Caller, Storage, StoreError};
use orch_engine::disk_floor::FilesystemSpace;
use orch_engine::scheduler::metrics::TickSample;
use orch_infra::sqlite::SqliteStorage;
use orch_infra::storage::v2::FileStorage;
use orch_proto::error::{ErrorBody, Execution};
use orch_proto::ops::Request;
use orch_proto::v3::metrics_get::MetricsGetFrame;
use orch_proto::v3::request::RequestFrame3;

use super::{
    Authority, DaemonOperation, LeaseState, Subject, authorize, intents, leases, refusal,
    work_admission,
};
use crate::ops::protocol3::{admitted_list_reply_at, refuse, team_list_reply};
use crate::ops::read_reply::ReadReply;
use crate::ops::{OpContext, metrics};

/// What the daemon recorded when it authenticated one connection.
#[derive(Debug, Clone)]
pub(super) struct Authenticated {
    /// [`OpContext::session_id`] of that connection.
    pub(super) session_id: u64,
    pub(super) caller: Caller,
    /// The lease the daemon bound to the connection, with its fencing token.
    pub(super) lease: Option<Lease>,
}

/// The daemon's own facts at the moment of one call.
#[derive(Debug, Clone, Copy)]
pub(super) struct Served<'a> {
    pub(super) project: &'a str,
    /// The lease the daemon holds now for the task the connection is bound to.
    pub(super) lease: Option<&'a Lease>,
    /// UTC milliseconds, matching `Clock::now_ms()`.
    pub(super) now_ms: i64,
}

/// `open` runs once, with the authority the matrix admitted, for an admitted
/// call, and not at all for a refused one.
pub(super) fn enter<'a, T>(
    served: &Served<'a>,
    connection: &'a OpContext,
    authenticated: Option<&'a Authenticated>,
    subject: Subject<'_>,
    open: impl FnOnce(Authority<'a>) -> T,
) -> Result<T, ErrorBody> {
    let authenticated = authenticated
        .filter(|record| record.session_id == connection.session_id)
        .ok_or_else(refusal)?;
    let lease = match (&authenticated.lease, served.lease) {
        (Some(bound), Some(current)) => Some(LeaseState {
            current,
            lineage: &bound.lineage,
            epoch: bound.epoch,
            held_by_caller: (&bound.task, &bound.agent, &bound.run)
                == (&current.task, &current.agent, &current.run),
        }),
        // A bound lease that is gone does not leave an unbound connection.
        (Some(_), None) => return Err(refusal()),
        (None, _) => None,
    };
    // Strict, as the expiry contract reads it: at the deadline the lease is held.
    if lease.is_some_and(|lease| lease.current.expires_at < served.now_ms) {
        return Err(refusal());
    }
    let authority = Authority {
        project: served.project,
        caller: &authenticated.caller,
        session: Some(connection),
        lease,
    };
    authorize(&authority, subject)?;
    Ok(open(authority))
}

/// [`enter`] for attachment staging, the one request of R85 that adds work
/// and takes no request key: `open` runs only when both filesystems meet their
/// floor. Task and goal creation replay a stored key, so they are refused inside
/// their change ([`crate::ops::protocol3::dispatch_admitted_change`]).
pub(super) async fn enter_staging<'a, T>(
    served: &Served<'a>,
    connection: &'a OpContext,
    authenticated: Option<&'a Authenticated>,
    request: &Request,
    sample: impl AsyncFnMut(DiskSubject) -> Result<FilesystemSpace, StoreError>,
    open: impl FnOnce(Authority<'a>) -> T,
) -> Result<T, ErrorBody> {
    if !matches!(request, Request::AttachmentStageImage(_)) {
        return Err(refuse("this operation does not stage an attachment"));
    }
    let subject = Subject::Request(request);
    let authority = enter(served, connection, authenticated, subject, |admitted| {
        admitted
    })?;
    work_admission::measure(authority.project, sample)
        .await
        .map_err(|shortage| shortage.error(Execution::NotExecuted))?;
    Ok(open(authority))
}

// Keep the record-based entry points for the existing synthetic callers. The
// inactive intent route takes the connection's binding instead.
#[cfg(test)]
pub(super) async fn read_intent(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    storage: &dyn Storage,
    id: u64,
) -> Result<Option<Intent>, ErrorBody> {
    fixture_binding(connection, authenticated)?
        .read_intent(served, connection, storage, id)
        .await
}

#[cfg(test)]
pub(super) async fn read_pending_intents(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    storage: &dyn Storage,
    after: u64,
    limit: usize,
) -> Result<Vec<Intent>, ErrorBody> {
    fixture_binding(connection, authenticated)?
        .read_pending_intents(served, connection, storage, after, limit)
        .await
}

#[cfg(test)]
fn fixture_binding(
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
) -> Result<ReadBinding, ErrorBody> {
    let mut binding = ReadBinding::new(connection);
    binding.bind(authenticated.cloned().ok_or_else(refusal)?)?;
    Ok(binding)
}

pub(super) async fn renew_lease(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    storage: &dyn Storage,
) -> Result<Lease, ErrorBody> {
    let now_ms = served.now_ms;
    enter(
        served,
        connection,
        authenticated,
        Subject::Daemon(DaemonOperation::RenewLease),
        |authority| async move { leases::renew_lease(storage, &authority, now_ms).await },
    )?
    .await
}

pub(super) async fn release_lease(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    storage: &dyn Storage,
) -> Result<Lease, ErrorBody> {
    enter(
        served,
        connection,
        authenticated,
        Subject::Daemon(DaemonOperation::ReleaseLease),
        |authority| async move { leases::release_lease(storage, &authority).await },
    )?
    .await
}

/// Inactive task list entry (R49).
pub(super) async fn read_task_list(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    storage: &dyn Storage,
    request: &RequestFrame3,
    commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    if !matches!(request.req, Request::TaskList(_)) {
        return Err(refuse("this operation does not list tasks"));
    }
    read_list_page(
        served,
        connection,
        authenticated,
        storage,
        request,
        commit_seq,
    )
    .await
}

/// Inactive run list entry (R49). A `since_ms` walk takes its instant from the
/// served time of its first page.
pub(super) async fn read_run_list(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    storage: &dyn Storage,
    request: &RequestFrame3,
    commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    if !matches!(request.req, Request::RunList(_)) {
        return Err(refuse("this operation does not list runs"));
    }
    read_list_page(
        served,
        connection,
        authenticated,
        storage,
        request,
        commit_seq,
    )
    .await
}

/// SQLite Team pages reserve reply bytes before hydrating rows.
#[derive(Clone, Copy)]
pub(super) enum TeamListStorage<'a> {
    Sqlite(&'a SqliteStorage),
    File(&'a FileStorage),
}

/// Inactive Team list entry (R49). Each page needs fresh session admission.
pub(super) async fn read_team_list(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    storage: TeamListStorage<'_>,
    request: &RequestFrame3,
    commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    if !matches!(request.req, Request::TeamList(_)) {
        return Err(refuse("this operation does not list teams"));
    }
    match storage {
        TeamListStorage::Sqlite(storage) => {
            enter(
                served,
                connection,
                authenticated,
                Subject::Request(&request.req),
                |authority| async move {
                    team_list_reply(storage, &authority, request, commit_seq).await
                },
            )?
            .await
        }
        TeamListStorage::File(storage) => {
            read_list_page(
                served,
                connection,
                authenticated,
                storage,
                request,
                commit_seq,
            )
            .await
        }
    }
}

/// Admit the connection, then let the page reader open its snapshot. The
/// calling entry checks its own operation first.
async fn read_list_page(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    storage: &dyn Storage,
    request: &RequestFrame3,
    commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    enter(
        served,
        connection,
        authenticated,
        Subject::Request(&request.req),
        |authority| async move {
            admitted_list_reply_at(storage, &authority, request, commit_seq, served.now_ms).await
        },
    )?
    .await
}

/// Read authority owned by one connection. The daemon supplies its recorded
/// identity and served facts. Session metadata only narrows the matrix decision.
/// The connection owner retires this handle before accepting more reads on
/// disconnect. Each read borrows it through completion.
pub(super) struct ReadBinding {
    session_id: u64,
    authenticated: Option<Authenticated>,
    retired: bool,
}

pub(super) type MetricsBinding = ReadBinding;

impl ReadBinding {
    pub(super) fn new(connection: &OpContext) -> Self {
        Self {
            session_id: connection.session_id,
            authenticated: None,
            retired: false,
        }
    }

    pub(super) fn bind(&mut self, authenticated: Authenticated) -> Result<(), ErrorBody> {
        if authenticated.session_id != self.session_id
            || self.authenticated.is_some()
            || self.retired
        {
            return Err(refusal());
        }
        self.authenticated = Some(authenticated);
        Ok(())
    }

    pub(super) fn retire(&mut self) {
        self.authenticated = None;
        self.retired = true;
    }

    pub(super) async fn read_intent(
        &self,
        served: &Served<'_>,
        connection: &OpContext,
        storage: &dyn Storage,
        id: u64,
    ) -> Result<Option<Intent>, ErrorBody> {
        enter(
            served,
            connection,
            self.authenticated.as_ref(),
            Subject::Daemon(DaemonOperation::ReadIntents),
            |authority| async move { intents::read_intent(storage, &authority, id).await },
        )?
        .await
    }

    pub(super) async fn read_pending_intents(
        &self,
        served: &Served<'_>,
        connection: &OpContext,
        storage: &dyn Storage,
        after: u64,
        limit: usize,
    ) -> Result<Vec<Intent>, ErrorBody> {
        enter(
            served,
            connection,
            self.authenticated.as_ref(),
            Subject::Daemon(DaemonOperation::ReadIntents),
            |authority| async move {
                intents::read_pending_intents(storage, &authority, after, limit).await
            },
        )?
        .await
    }

    /// `last` reads the tick recorder, once and only for an admitted call.
    pub(super) fn read_last_tick<'a>(
        &self,
        served: &Served<'_>,
        connection: &OpContext,
        last: impl FnOnce() -> Option<&'a TickSample>,
    ) -> Result<Option<&'a TickSample>, ErrorBody> {
        enter(
            served,
            connection,
            self.authenticated.as_ref(),
            Subject::Daemon(DaemonOperation::ReadMetrics),
            |authority| metrics::read_last_tick(&authority, last),
        )?
    }

    /// The reply to `request`, which supplies its id and nothing else.
    /// `observed_commit_seq` reads the daemon's own commit ordinal and `last`
    /// the tick recorder; each runs once, in that order, and only for an
    /// admitted call. No stored snapshot is opened.
    pub(super) fn reply_last_tick<'a>(
        &self,
        served: &Served<'_>,
        connection: &OpContext,
        request: &MetricsGetFrame,
        observed_commit_seq: impl FnOnce() -> u64,
        last: impl FnOnce() -> Option<&'a TickSample>,
    ) -> Result<ReadReply, ErrorBody> {
        enter(
            served,
            connection,
            self.authenticated.as_ref(),
            Subject::Daemon(DaemonOperation::ReadMetrics),
            |authority| {
                let observed = observed_commit_seq();
                metrics::reply_last_tick(&authority, request, observed, last)
            },
        )?
    }
}

#[cfg(test)]
mod list_tests;
#[cfg(test)]
mod metrics_tests;

#[cfg(test)]
mod retirement;
