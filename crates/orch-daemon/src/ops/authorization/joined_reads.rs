//! Reads answered by the joined owner while it runs, **inactive** (T24): the
//! context, task, goal and agent point reads and lists, `team.get`,
//! `team.for_agent`, `team.list`, `message.list` and `message.inbox`.
//!
//! The daemon decides here, once, and the owner of the storage only lends a
//! snapshot. [`AdmittedRead::admit`] makes the decision and reads the request
//! before anything is asked of that owner. [`AdmittedRead::run`] then hands the
//! caller and one piece of work to whoever supplies the snapshot, and gets back
//! an owned reply. `team.list` goes through [`AdmittedRead::run_team_list`]
//! instead, because its page reserves reply bytes before any row is loaded.
//! Nothing here holds storage, and there is no file fallback.

use std::future::Future;
use std::ops::ControlFlow;

use orch_core::clock::iso_from_epoch_ms;
use orch_core::store::{Caller, Page, PageRequest, ReadSnapshot, Record};
use orch_engine::{NativeReadError, SnapshotWork};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;
use orch_proto::v3::request::RequestFrame3;
use tokio::sync::OwnedSemaphorePermit;

use super::session::{Authenticated, Served, enter};
use super::{OpContext, Subject, refusal};
use crate::ops::get_reply::point_reply;
use crate::ops::protocol3::{
    ListQuery, TeamPageReply, list_query, list_reply_in, prepare_team_list_page, read_error, refuse,
};
use crate::ops::read_reply::ReadReply;

/// The work of one admitted read, for whoever can open its snapshot.
pub(super) type ReadWork = Box<
    dyn for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, Result<ReadReply, ErrorBody>>
        + Send,
>;

/// What one admitted `team.list` does with each charged page it is lent: build
/// the reply, or ask for a smaller page.
pub(super) type TeamPageWork = Box<dyn FnMut(&Page<Record>) -> TeamPageReply + Send>;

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
            | Request::GoalProgress(_)
            | Request::TeamGet(_)
            | Request::TeamForAgent(_) => false,
            Request::ContextList(_)
            | Request::TaskList(_)
            | Request::AgentList(_)
            | Request::GoalList(_)
            | Request::GoalTasks(_)
            | Request::TeamList(_)
            | Request::MessageList(_)
            | Request::MessageInbox(_) => true,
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
        // A lent snapshot would load a team page before anything reserved it.
        if matches!(self.request.req, Request::TeamList(_)) {
            return Err(refuse("a team list is read by its charged page"));
        }
        let caller = self.caller.clone();
        let work: ReadWork = Box::new(move |snapshot| Box::pin(self.reply(snapshot)));
        read(caller, work).await.map_err(native_error)?
    }

    /// [`Self::run`] for `team.list`. `read` loads each page under a byte
    /// reservation, and the reply keeps that reservation. The page is read for
    /// the admitted caller, whom the supplier must pass on unchanged.
    pub(super) async fn run_team_list<F>(
        self,
        read: impl FnOnce(Caller, PageRequest, TeamPageWork) -> F,
    ) -> Result<ReadReply, ErrorBody>
    where
        F: Future<
            Output = Result<(Result<ReadReply, ErrorBody>, OwnedSemaphorePermit), NativeReadError>,
        >,
    {
        let (Request::TeamList(_), Some(query)) = (&self.request.req, self.list) else {
            return Err(refuse("this operation does not list teams"));
        };
        let page = query.page.clone();
        let reader = self.caller.principal.clone();
        let (request, commit_seq) = (self.request, self.commit_seq);
        let work: TeamPageWork = Box::new(move |found| {
            prepare_team_list_page(&query, &request, commit_seq, found, &reader)
                .unwrap_or_else(|error| ControlFlow::Break(Err(error)))
        });
        let (reply, charge) = read(self.caller, page, work).await.map_err(native_error)?;
        reply.map(|reply| reply.with_charge(Some(charge)))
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

fn native_error(error: NativeReadError) -> ErrorBody {
    match error {
        NativeReadError::NotPermitted => refusal(),
        NativeReadError::Stopping => ErrorBody::new(
            ErrorCode::ShuttingDown,
            "daemon is stopping",
            Execution::NotExecuted,
        ),
        NativeReadError::Store(error) => read_error(&error),
    }
}
