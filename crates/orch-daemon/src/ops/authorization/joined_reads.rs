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
//!
//! `status.get`, `daemon.status` ([`daemon_status`]) and `doctor.run`
//! ([`diagnostics`]) also carry storage health for the owner's CLI session.

mod attachments;

pub(super) mod bootstrap;

pub(super) mod daemon_status;

pub(super) mod diagnostics;

pub(super) mod logs;

pub(super) mod metrics;

mod registry;

mod runs;

pub(super) mod status;

use std::future::Future;
use std::ops::ControlFlow;

use orch_core::clock::iso_from_epoch_ms;
use orch_core::store::{Caller, Page, PageRequest, Principal, ReadSnapshot, Record, StoreError};
use orch_engine::{NativeReadError, SnapshotWork};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::handshake::CallerKind;
use orch_proto::ops::Request;
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::storage_health::StorageHealth;
use serde_json::Value;
use tokio::sync::OwnedSemaphorePermit;

use super::session::{Authenticated, Served, enter};
use super::settings;
use super::{Authority, OpContext, Subject, refusal};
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

/// One read the matrix admitted, with everything its reply needs. For
/// project reads the router pairs the ordinal with the SQLite snapshot.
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

/// Who is told the owner-only parts of a reply: the owner principal on a CLI
/// session. Neither the session's mode nor a claimed agent id narrows it, and
/// it admits nothing: ask inside a successful [`enter`].
fn is_owner_cli_session(authority: &Authority<'_>) -> bool {
    matches!(authority.caller.principal, Principal::Owner { .. })
        && authority
            .session
            .is_some_and(|context| context.session.caller.kind == CallerKind::Cli)
}

/// The `health` member of a reply. `owner_cli` is what
/// [`is_owner_cli_session`] answered at admission: when it is false the
/// supplier is not asked and the reply has no such member. A sealed runtime or
/// another project stays a refusal (C-4).
async fn disclosed_health<H>(
    owner_cli: bool,
    caller: Caller,
    health: impl FnOnce(Caller) -> H,
) -> Result<Option<StorageHealth>, ErrorBody>
where
    H: Future<Output = Result<Value, NativeReadError>>,
{
    if !owner_cli {
        return Ok(None);
    }
    let sample = health(caller).await.map_err(native_error)?;
    serde_json::from_value(sample).map(Some).map_err(|_| {
        ErrorBody::new(
            ErrorCode::General,
            "storage health could not be read",
            Execution::NotExecuted,
        )
    })
}

/// Carry a reply-side refusal through the existing storage pin callbacks.
/// The typed cause distinguishes it from a backend failure with similar text.
#[derive(Debug, thiserror::Error)]
#[error("request cancelled before execution")]
pub(super) struct RetiredRead;

impl RetiredRead {
    fn caused(error: &StoreError) -> bool {
        matches!(
            error,
            StoreError::Backend(orch_core::Error::Io { source, .. })
                if source.get_ref().is_some_and(|cause| cause.is::<Self>())
        )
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
        NativeReadError::Store(error) if RetiredRead::caused(&error) => ErrorBody::new(
            ErrorCode::Conflict,
            &RetiredRead.to_string(),
            Execution::NotExecuted,
        ),
        NativeReadError::Store(error) => read_error(&error),
    }
}

#[cfg(test)]
mod tests {
    use orch_proto::handshake::SessionMode;

    use super::*;
    use crate::ops::authorization::tests::{PROJECT, authority, owner, session, task, worker};

    /// F4: exactly the owner principal on a CLI session, whatever its mode or
    /// claimed agent id. Whether the call is admitted at all is the matrix's.
    #[test]
    fn only_the_owners_cli_session_is_the_owner_audience() {
        const KINDS: [CallerKind; 5] = [
            CallerKind::Cli,
            CallerKind::Tui,
            CallerKind::Web,
            CallerKind::Mcp,
            CallerKind::Agent,
        ];
        const MODES: [SessionMode; 3] = [
            SessionMode::Normal,
            SessionMode::ReadOnly,
            SessionMode::AllowDestructive,
        ];
        let mut audience = Vec::new();
        for (name, caller) in [
            ("owner", owner(PROJECT)),
            ("worker", worker()),
            ("task", task()),
        ] {
            for kind in KINDS {
                for mode in MODES {
                    for claims_agent in [false, true] {
                        let mut connection = session(kind, mode);
                        connection.session.caller.agent_id =
                            claims_agent.then(|| "agt_1".try_into().expect("a bounded id"));
                        let attached = authority(&caller, &connection);
                        if is_owner_cli_session(&attached) {
                            audience.push((name, kind, mode, claims_agent));
                        }
                        let detached = Authority {
                            session: None,
                            ..attached
                        };
                        assert!(!is_owner_cli_session(&detached), "{name} without a session");
                    }
                }
            }
        }
        let expected: Vec<_> = MODES
            .into_iter()
            .flat_map(|mode| [false, true].map(|claims| ("owner", CallerKind::Cli, mode, claims)))
            .collect();
        assert_eq!(audience, expected);
    }

    mod health;
}
