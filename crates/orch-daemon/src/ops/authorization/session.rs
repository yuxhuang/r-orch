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

use orch_core::store::Caller;
use orch_core::store::leases::Lease;
use orch_proto::error::ErrorBody;

use super::{Authority, LeaseState, Subject, authorize, refusal};
use crate::ops::OpContext;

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

/// `open` runs once, with the authenticated caller, for an admitted call, and not
/// at all for a refused one.
pub(super) fn enter<T>(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    subject: Subject<'_>,
    open: impl FnOnce(Caller) -> T,
) -> Result<T, ErrorBody> {
    let authenticated = authenticated
        .filter(|record| record.session_id == connection.session_id)
        .ok_or_else(refusal)?;
    let lease = authenticated
        .lease
        .as_ref()
        .zip(served.lease)
        .map(|(bound, current)| LeaseState {
            current,
            lineage: &bound.lineage,
            epoch: bound.epoch,
            held_by_caller: (&bound.task, &bound.agent, &bound.run)
                == (&current.task, &current.agent, &current.run),
        });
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
    Ok(open(authenticated.caller.clone()))
}
