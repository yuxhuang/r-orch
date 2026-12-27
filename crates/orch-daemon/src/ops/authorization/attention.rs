//! Inactive `attention.list` and `attention.get` session binding (T19, R52–R54):
//! neither operation is registered and no connection reaches this.
//!
//! It adds no rule of its own. The session entry decides under
//! [`DaemonOperation::ReadAttentionList`] or
//! [`DaemonOperation::ReadAttentionItem`], and only an admitted call observes
//! the restart debt, takes a commit ordinal or reads storage. The matrix
//! restricts admission to CLI sessions.

use std::future::Future;

use orch_core::store::{self, Caller, Principal};
use orch_engine::NativeReadError;
use orch_proto::error::ErrorBody;
use orch_proto::v3::attention::{AttentionFrame, AttentionRequest};

use super::session::{Authenticated, Served, enter};
use super::{Authority, DaemonOperation, Subject};
use crate::ops::read_reply::ReadReply;
use crate::ops::{OpContext, attention};

#[cfg(test)]
mod tests;

/// The owner the schema seeds and the importer writes as.
const LOCAL_OWNER: &str = "local_owner";

/// The attention read authority of one connection. It is bound when it is made,
/// holds no lease and cannot be bound again.
pub(crate) struct AttentionBinding {
    authenticated: Option<Authenticated>,
}

impl AttentionBinding {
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

    /// Answers `request` for the served `project`. `commit_seq` and `debt` are
    /// the daemon's own and are not called for a refused request; `debt` is not
    /// called for `attention.get` either.
    pub(crate) async fn reply<F, R>(
        &self,
        project: &str,
        connection: &OpContext,
        request: AttentionFrame,
        read: impl FnOnce(Caller, attention::AttentionRead) -> R,
        commit_seq: impl FnOnce() -> u64,
        debt: impl FnOnce(Caller) -> F,
    ) -> Result<ReadReply, ErrorBody>
    where
        F: Future<Output = store::Result<u64>>,
        R: Future<Output = Result<Result<ReadReply, ErrorBody>, NativeReadError>>,
    {
        let id = request.id;
        match request.req {
            AttentionRequest::List(args) => {
                self.admit(
                    project,
                    connection,
                    DaemonOperation::ReadAttentionList,
                    |authority| async move {
                        let seq = commit_seq();
                        attention::reply_list(&authority, id, &args, read, seq, debt).await
                    },
                )?
                .await
            }
            AttentionRequest::Get(args) => {
                self.admit(
                    project,
                    connection,
                    DaemonOperation::ReadAttentionItem,
                    |authority| async move {
                        let seq = commit_seq();
                        attention::reply_item(&authority, id, args, read, seq).await
                    },
                )?
                .await
            }
        }
    }

    /// `open` runs once for an admitted call, with the authority the matrix
    /// admitted, and not at all for a refused one.
    fn admit<'a, T>(
        &'a self,
        project: &'a str,
        connection: &'a OpContext,
        operation: DaemonOperation,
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
            Subject::Daemon(operation),
            open,
        )
    }
}
