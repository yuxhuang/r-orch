//! Reads answered by the joined owner while it runs, **inactive** (T24): the
//! context, task, goal and agent point reads and lists.
//!
//! The daemon decides here, once, and the owner of the storage only lends a
//! snapshot. [`AdmittedRead::admit`] makes the decision and reads the request
//! before anything is asked of that owner. [`AdmittedRead::run`] then hands the
//! caller and one piece of work to whoever supplies the snapshot, and gets back
//! an owned reply. Nothing here holds storage, and there is no file fallback.

use std::future::Future;

use orch_core::clock::iso_from_epoch_ms;
use orch_core::store::{Caller, ReadSnapshot};
use orch_engine::{NativeReadError, SnapshotWork};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;
use orch_proto::v3::request::RequestFrame3;

use super::session::{Authenticated, Served, enter};
use super::{OpContext, Subject, refusal};
use crate::ops::get_reply::point_reply;
use crate::ops::protocol3::{ListQuery, list_query, list_reply_in, read_error, refuse};
use crate::ops::read_reply::ReadReply;

/// The work of one admitted read, for whoever can open its snapshot.
pub(super) type ReadWork = Box<
    dyn for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, Result<ReadReply, ErrorBody>>
        + Send,
>;

/// One read the matrix admitted, with everything its reply needs. It owns the
/// time and the commit ordinal observed at admission, so that the reply claims
/// no commit its snapshot may lack.
pub(super) struct AdmittedRead {
    caller: Caller,
    request: RequestFrame3,
    /// The parsed query of a list. A point read has none.
    list: Option<ListQuery>,
    commit_seq: u64,
    now_ms: i64,
}

impl AdmittedRead {
    /// Admit `request` from this connection, or refuse it. A refused call asks
    /// nothing of the owner of the storage.
    pub(super) fn admit(
        served: &Served<'_>,
        connection: &OpContext,
        authenticated: Option<&Authenticated>,
        request: &RequestFrame3,
        commit_seq: u64,
    ) -> Result<Self, ErrorBody> {
        let listed = match request.req {
            Request::ContextGet(_)
            | Request::TaskGet(_)
            | Request::TaskDefinitionGet(_)
            | Request::AgentGet(_)
            | Request::AgentDefinitionGet(_)
            | Request::GoalGet(_)
            | Request::GoalProgress(_) => false,
            Request::ContextList(_)
            | Request::TaskList(_)
            | Request::AgentList(_)
            | Request::GoalList(_)
            | Request::GoalTasks(_) => true,
            _ => return Err(refuse("this operation has no joined read")),
        };
        let caller = enter(
            served,
            connection,
            authenticated,
            Subject::Request(&request.req),
            |authority| authority.caller.clone(),
        )?;
        let list = listed
            .then(|| list_query(request, served.now_ms))
            .transpose()?;
        Ok(Self {
            caller,
            request: request.clone(),
            list,
            commit_seq,
            now_ms: served.now_ms,
        })
    }

    /// Answer the read from the one snapshot `read` lends to its work.
    pub(super) async fn run<F>(
        self,
        read: impl FnOnce(Caller, ReadWork) -> F,
    ) -> Result<ReadReply, ErrorBody>
    where
        F: Future<Output = Result<Result<ReadReply, ErrorBody>, NativeReadError>>,
    {
        let caller = self.caller.clone();
        let work: ReadWork = Box::new(move |snapshot| Box::pin(self.reply(snapshot)));
        match read(caller, work).await {
            Ok(reply) => reply,
            Err(NativeReadError::NotPermitted) => Err(refusal()),
            Err(NativeReadError::Stopping) => Err(ErrorBody::new(
                ErrorCode::ShuttingDown,
                "daemon is stopping",
                Execution::NotExecuted,
            )),
            Err(NativeReadError::Store(error)) => Err(read_error(&error)),
        }
    }

    async fn reply(self, snapshot: &dyn ReadSnapshot) -> Result<ReadReply, ErrorBody> {
        // Whoever supplied the snapshot must have opened it for the admitted caller.
        if *snapshot.caller() != self.caller {
            return Err(refusal());
        }
        let reader = &self.caller.principal;
        match self.list {
            Some(query) => {
                list_reply_in(snapshot, reader, &self.request, query, self.commit_seq).await
            }
            // The same instant and rule as the first page of a context list.
            None => {
                let now = iso_from_epoch_ms(self.now_ms);
                point_reply(snapshot, reader, &self.request, self.commit_seq, &now).await
            }
        }
    }
}
