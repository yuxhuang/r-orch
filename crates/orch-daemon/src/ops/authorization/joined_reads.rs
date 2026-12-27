//! Reads answered by the joined owner while it runs, **inactive** (T24): the
//! context, task, goal and agent point reads and lists, `team.get`,
//! `team.for_agent`, `team.list`, `message.list`, `message.inbox`, `run.get`,
//! `run.list`, `run.history`, `run.timings`, `run.events`, `run.events_tail`,
//! `config.get`, `config.definition.get`, `config.prompt_mode.get` and
//! `task.attachment.read`. `logs.follow` observes the live event bus instead,
//! in [`logs`].
//!
//! The daemon decides here, once. [`AdmittedRead::admit`] makes the decision and
//! reads the request before anything is asked of the owner of the storage. For
//! most reads that owner only lends a snapshot: [`AdmittedRead::run`] hands the
//! caller and one piece of work to whoever supplies it, and gets back an owned
//! reply. `team.list` goes through [`AdmittedRead::run_team_list`] instead,
//! because its page reserves reply bytes before any row is loaded. The event
//! reads go through [`AdmittedRead::run_events`], where the owner reads and
//! bounds the array itself, and `logs.follow` takes a live subscription.
//! `task.attachment.read` goes through `run_attachment`, because a snapshot does
//! not carry attachments. Nothing here holds storage, and there is no file
//! fallback.

mod attachments;

pub(super) mod bootstrap;

pub(super) mod logs;

pub(super) mod metrics;

mod registry;

mod runs;

pub(super) mod status;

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
use super::settings;
use super::{OpContext, Subject, refusal};
use crate::ops::event_reply::{event_array_reply, event_query};
use crate::ops::get_reply::point_reply;
use crate::ops::protocol3::{
    ListQuery, TeamPageReply, list_query, list_reply_in, prepare_team_list_page, read_error, refuse,
};
use crate::ops::read_reply::ReadReply;
use crate::session::MAX_STREAMED_RESULT_BYTES;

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
    /// The parsed query of a list. Other reads have none.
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
            | Request::TeamForAgent(_)
            | Request::RunGet(_)
            | Request::RunHistory(_)
            | Request::RunTimings(_)
            | Request::RunEvents(_)
            | Request::RunEventsTail(_)
            | Request::ConfigGet(_)
            | Request::ConfigDefinitionGet(_)
            | Request::ConfigPromptModeGet(_)
            | Request::TaskAttachmentRead(_)
            | Request::RemoteList(_)
            | Request::RemoteStatus(_) => false,
            Request::ContextList(_)
            | Request::TaskList(_)
            | Request::AgentList(_)
            | Request::GoalList(_)
            | Request::GoalTasks(_)
            | Request::TeamList(_)
            | Request::MessageList(_)
            | Request::MessageInbox(_)
            | Request::RunList(_) => true,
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
        match self.request.req {
            Request::TeamList(_) => return Err(refuse("a team list is read by its charged page")),
            Request::RunEvents(_) | Request::RunEventsTail(_) => {
                return Err(refuse("run events are read as a bounded array"));
            }
            Request::TaskAttachmentRead(_) => {
                return Err(refuse("an attachment is not read from a lent snapshot"));
            }
            Request::RemoteList(_) | Request::RemoteStatus(_) => {
                return Err(refuse(
                    "the remote registry is read outside a lent snapshot",
                ));
            }
            _ => {}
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

    /// Read the selected events through the owner's bounded array entry.
    pub(super) async fn run_events<F>(
        self,
        read: impl FnOnce(Caller, String, Option<u32>, usize) -> F,
    ) -> Result<ReadReply, ErrorBody>
    where
        F: Future<Output = Result<Option<Vec<u8>>, NativeReadError>>,
    {
        let (run, last) = event_query(&self.request)?;
        let json = read(self.caller, run.to_owned(), last, MAX_STREAMED_RESULT_BYTES)
            .await
            .map_err(native_error)?;
        event_array_reply(&self.request, self.commit_seq, run, json)
    }

    async fn reply(self, snapshot: &dyn ReadSnapshot) -> Result<ReadReply, ErrorBody> {
        // Whoever supplied the snapshot must have opened it for the admitted caller.
        if *snapshot.caller() != self.caller {
            return Err(refusal());
        }
        let reader = &self.caller.principal;
        if let Some(query) = self.list {
            return list_reply_in(snapshot, reader, &self.request, query, self.commit_seq).await;
        }
        match self.request.req {
            Request::RunHistory(_) => {
                runs::history(snapshot, self.request.id, self.commit_seq).await
            }
            Request::RunTimings(_) => {
                runs::timings(snapshot, self.request.id, self.commit_seq).await
            }
            Request::ConfigGet(_)
            | Request::ConfigDefinitionGet(_)
            | Request::ConfigPromptModeGet(_) => {
                settings::reply(snapshot, &self.request, self.commit_seq).await
            }
            // The same instant and rule as the first page of a context list.
            Request::ContextGet(_)
            | Request::TaskGet(_)
            | Request::TaskDefinitionGet(_)
            | Request::AgentGet(_)
            | Request::AgentDefinitionGet(_)
            | Request::GoalGet(_)
            | Request::GoalProgress(_)
            | Request::TeamGet(_)
            | Request::TeamForAgent(_)
            | Request::RunGet(_) => {
                let now = iso_from_epoch_ms(self.now_ms);
                point_reply(snapshot, reader, &self.request, self.commit_seq, &now).await
            }
            // Refused before any row is read.
            _ => Err(refuse("this operation has no joined read")),
        }
    }
}

pub(super) fn native_error(error: NativeReadError) -> ErrorBody {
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
