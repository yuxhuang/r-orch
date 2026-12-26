//! Inactive `db.verify` session binding (T22, R52–R54, R73): `db.verify` is not
//! registered and no connection reaches this.
//!
//! It adds no rule of its own. The session entry decides under
//! [`DaemonOperation::ReadDbVerify`], and only an admitted call runs the factory
//! that may open and read storage. The matrix restricts admission to CLI sessions.

use orch_core::store::{Caller, Principal};
use orch_proto::error::ErrorBody;

use super::session::{Authenticated, Served, enter};
use super::{Authority, DaemonOperation, Subject};
use crate::ops::OpContext;

pub(crate) mod reply;

/// The owner the schema seeds and the importer writes as.
const LOCAL_OWNER: &str = "local_owner";

/// The `db.verify` authority of one connection. It is bound when it is made,
/// holds no lease and cannot be bound again.
pub(crate) struct DbVerifyBinding {
    authenticated: Option<Authenticated>,
}

impl DbVerifyBinding {
    /// For the connection's owner, once it has made its own checks of the peer.
    /// `project` is the served one: nothing the peer declares or sends chooses
    /// the identity or the project.
    pub(crate) fn local_owner(connection: &OpContext, project: &str) -> Self {
        Self {
            authenticated: Some(Authenticated {
                session_id: connection.session_id,
                caller: Caller {
                    principal: Principal::Owner {
                        identity: LOCAL_OWNER.into(),
                    },
                    project: project.into(),
                },
                lease: None,
            }),
        }
    }

    /// For the connection's owner, when the connection ends.
    pub(crate) fn retire(&mut self) {
        self.authenticated = None;
    }

    /// `open` runs once for an admitted call, with the authority the matrix
    /// admitted, and not at all for a refused one.
    pub(crate) fn admit<'a, T>(
        &'a self,
        project: &'a str,
        connection: &'a OpContext,
        open: impl FnOnce(Authority<'a>) -> T,
    ) -> Result<T, ErrorBody> {
        // No lease is served, so no expiry is checked and the time is not read.
        let served = Served {
            project,
            lease: None,
            now_ms: 0,
        };
        enter(
            &served,
            connection,
            self.authenticated.as_ref(),
            Subject::Daemon(DaemonOperation::ReadDbVerify),
            open,
        )
    }
}
