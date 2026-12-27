//! Inactive attention session binding (T19, R52–R54). The list, get and
//! acknowledgement operations have no registered transport route.
//!
//! It adds no rule of its own. The session entry decides under
//! [`DaemonOperation::ReadAttentionList`] or
//! [`DaemonOperation::ReadAttentionItem`], and only an admitted call observes
//! the restart debt, takes a commit ordinal or reads storage. The matrix
//! restricts admission to CLI sessions.

use std::future::Future;

#[cfg(target_os = "linux")]
use orch_core::store::WriteWork;
use orch_core::store::{self, Caller, Principal};
use orch_engine::NativeReadError;
#[cfg(target_os = "linux")]
use orch_infra::sqlite::WriteAttempt;
use orch_proto::error::ErrorBody;
#[cfg(target_os = "linux")]
use orch_proto::v3::attention::AttentionAckFrame;
use orch_proto::v3::attention::{AttentionFrame, AttentionRequest};

#[cfg(target_os = "linux")]
use super::joined_changes::attention::acknowledge;
use super::session::{Authenticated, Served, enter};
use super::{Authority, DaemonOperation, Subject};
#[cfg(target_os = "linux")]
use crate::ops::protocol3::Executed;
use crate::ops::read_reply::ReadReply;
use crate::ops::{OpContext, attention};

#[cfg(test)]
mod tests;

/// The owner the schema seeds and the importer writes as.
const LOCAL_OWNER: &str = "local_owner";

/// The attention authority of one checked local connection. It is bound when it is made,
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

    /// Inactive acknowledgement. The caller supplies the served facts and
    /// writer only after binding a checked local connection.
    #[cfg(target_os = "linux")]
    pub(crate) async fn ack<F>(
        &self,
        project: &str,
        connection: &OpContext,
        request: AttentionAckFrame,
        now_ms: i64,
        write: impl FnOnce(Caller, WriteWork) -> F,
    ) -> Result<Executed, ErrorBody>
    where
        F: Future<Output = Result<WriteAttempt, NativeReadError>>,
    {
        let served = Served {
            project,
            lease: None,
            now_ms,
        };
        acknowledge(
            &served,
            connection,
            self.authenticated.as_ref(),
            request,
            write,
        )
        .await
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
