//! Inactive writes of peer registry files and the stored listen preference.

use std::future::Future;

use orch_core::clock::iso_from_epoch_ms;
use orch_core::store::{Caller, WriteWork};
use orch_domain::RemoteConfig;
use orch_engine::NativeReadError;
use orch_engine::peer_facade::{EditError, RegistrationNote, RegistryEdit, RemoveAnswer};
use orch_infra::sqlite::WriteAttempt;
use orch_infra::storage::remote::{FileRemoteStore, RegistryEditError, validate_alias};
use orch_proto::error::{ErrorBody, ErrorCode, Execution, MAX_ERROR_MESSAGE_BYTES};
use orch_proto::ops::Request;
use serde_json::Value;

use super::{AdmittedChange, controls, documents, settings};
use crate::ops::authorization::refusal;
use crate::ops::peripheral::normalize_addr;
use crate::ops::peripheral_reply::encode;
use crate::ops::protocol3::{Executed, read_error, refuse};
use crate::ops::service_error;

impl AdmittedChange {
    pub(in crate::ops::authorization) async fn run_remote_listen<F>(
        self,
        write: impl FnOnce(Caller, WriteWork) -> F,
    ) -> Result<Executed, ErrorBody>
    where
        F: Future<Output = Result<WriteAttempt, NativeReadError>>,
    {
        let Request::RemoteListen(args) = &self.request.req else {
            return Err(refuse("this operation does not set the listen preference"));
        };
        documents::check_live(&self.cancelled)?;
        let value = if args.enabled {
            let address = args
                .addr
                .as_ref()
                .map_or("127.0.0.1:7690", |value| value.as_str())
                .parse::<std::net::SocketAddr>()
                .map_err(|_| refuse("Listen address must be an IP address and port"))?;
            Value::String(address.to_string())
        } else if args.addr.is_some() {
            return Err(refuse("remote listen off does not accept an address"));
        } else {
            Value::Null
        };
        settings::run_setting_edit(self, write, move |unit| {
            settings::write_typed_leaf(unit, "peer.listen", &value)?;
            Ok("null".to_owned())
        })
        .await
    }

    pub(in crate::ops::authorization) async fn run_remote_add(
        self,
        files: impl FnOnce() -> FileRemoteStore,
        note: RegistrationNote,
    ) -> Result<Executed, ErrorBody> {
        let Request::RemoteAdd(args) = self.request.req else {
            return Err(refuse("this operation does not add a remote"));
        };
        let entry = RemoteConfig {
            alias: args.alias.into_inner(),
            addr: normalize_addr(&args.addr).map_err(before_edit)?,
            added_at: iso_from_epoch_ms(self.now_ms),
        };
        validate_alias(&entry.alias).map_err(before_edit)?;
        let body = encode(&entry, "remote.add")?.get().to_owned();
        let write = async move {
            files().add_bounded(entry, note).await.map_err(edit_error)?;
            Ok(Executed::Applied(body))
        };
        controls::settle_with_hint("remote.add", &self.cancelled, write).await
    }

    /// `remove` is the owner of peer custody. It alone decides whether the one
    /// registry edit runs, and `files` is opened only when it does.
    pub(in crate::ops::authorization) async fn run_remote_remove<F>(
        self,
        remove: impl FnOnce(Caller, String, bool, RegistryEdit) -> F,
        files: impl FnOnce() -> FileRemoteStore + Send + 'static,
    ) -> Result<Executed, ErrorBody>
    where
        F: Future<Output = Result<RemoveAnswer, NativeReadError>>,
    {
        let Request::RemoteRemove(args) = self.request.req else {
            return Err(refuse("this operation does not remove a remote"));
        };
        let alias = args.alias.into_inner();
        validate_alias(&alias).map_err(before_edit)?;
        let assume_stopped = args.assume_stopped;
        let caller = self.caller;
        let write = async move {
            let named = alias.clone();
            let edit: RegistryEdit = Box::new(move |still| {
                Box::pin(async move {
                    match files().remove_bounded(&named, still).await {
                        Ok(true) => Ok(()),
                        Ok(false) => Err(EditError::Replaced),
                        Err(RegistryEditError::NotExecuted(error)) => {
                            Err(EditError::NotExecuted(error))
                        }
                        Err(RegistryEditError::Unknown(error)) => Err(EditError::Unknown(error)),
                    }
                })
            });
            let answer = remove(caller, alias.clone(), assume_stopped, edit)
                .await
                .map_err(association_error)?;
            removal_reply(&alias, answer)
        };
        controls::settle_with_hint("remote.remove", &self.cancelled, write).await
    }
}

/// What the requesting client is told about the owner's answer.
fn removal_reply(alias: &str, answer: RemoveAnswer) -> Result<Executed, ErrorBody> {
    let refused = match answer {
        RemoveAnswer::Removed => return Ok(Executed::Applied("null".into())),
        RemoveAnswer::RemovedReplaced => {
            return Err(ErrorBody::new(
                ErrorCode::Conflict,
                "The earlier removal went through. There is now a different registration \
                 with this name. Repeat to remove that one.",
                Execution::Completed,
            ));
        }
        RemoveAnswer::Edit(EditError::NotExecuted(error)) => return Err(before_edit(error)),
        RemoveAnswer::Edit(EditError::Unknown(error)) => return Err(service_error(error)),
        RemoveAnswer::Unconfirmed(runs) => run_refusal(
            format!("Remote {alias} cannot be removed. The end of these runs is not confirmed: "),
            &runs,
            " orch could not check whether they ended. Cancel any that are open. If they have \
             ended, repeat with --assume-stopped.",
        ),
        RemoveAnswer::StillOpen(runs) => run_refusal(
            format!("Remote {alias} cannot be removed. These runs are still open: "),
            &runs,
            " Cancel them first, then repeat.",
        ),
        RemoveAnswer::Claiming => {
            format!("A run is being started on remote {alias}. Try again.")
        }
        RemoveAnswer::Removing => format!("Remote {alias} is already being removed. Try again."),
        RemoveAnswer::Replaced | RemoveAnswer::Edit(EditError::Replaced) => format!(
            "Remote {alias} is no longer the registration this removal selected. \
             Nothing was removed. Try again."
        ),
    };
    Err(ErrorBody::new(
        ErrorCode::Conflict,
        &refused,
        Execution::NotExecuted,
    ))
}

/// A refusal that names the runs blocking a removal after `text`, then says the
/// `next` step. The wire cuts an error message at [`MAX_ERROR_MESSAGE_BYTES`]
/// (64 KiB), so only whole names are written and those that do not fit are
/// counted. The refusal does not list the counted ones.
fn run_refusal(mut text: String, runs: &[String], next: &str) -> String {
    let limit = MAX_ERROR_MESSAGE_BYTES - next.len();
    let all = runs.iter().map(|run| run.len() + 2).sum::<usize>();
    // The last name takes a full stop where the others take ", ".
    if text.len() + all <= limit + 1 {
        text.push_str(&runs.join(", "));
    } else {
        let total = runs.len();
        // Room kept for the longest count that can follow the names.
        let mut used = text.len() + format!(", and {total} more ({total} in total).").len();
        let mut named = Vec::new();
        for run in runs {
            if used + run.len() + 2 <= limit {
                used += run.len() + 2;
                named.push(run.as_str());
            }
        }
        let omitted = total - named.len();
        if !named.is_empty() {
            text.push_str(&named.join(", "));
            text.push_str(", and ");
        }
        text.push_str(&format!("{omitted} more ({total} in total)"));
    }
    text.push('.');
    text.push_str(next);
    text
}

fn association_error(error: NativeReadError) -> ErrorBody {
    match error {
        NativeReadError::NotPermitted => refusal(),
        NativeReadError::Stopping => ErrorBody::new(
            ErrorCode::ShuttingDown,
            "daemon is stopping",
            Execution::NotExecuted,
        ),
        NativeReadError::Store(error) => {
            let mut error = read_error(&error);
            error.execution = Execution::NotExecuted;
            error
        }
    }
}

fn before_edit(error: orch_core::Error) -> ErrorBody {
    let mut error = service_error(error);
    error.execution = Execution::NotExecuted;
    error
}

fn edit_error(error: RegistryEditError) -> ErrorBody {
    match error {
        RegistryEditError::NotExecuted(error) => before_edit(error),
        RegistryEditError::Unknown(error) => service_error(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEAD: &str = "Remote w1 cannot be removed. The end of these runs is not confirmed: ";

    const TAIL: &str = " The next step.";

    /// What the requesting client receives.
    fn sent(runs: &[String]) -> String {
        let refused = run_refusal(HEAD.into(), runs, TAIL);
        let body = ErrorBody::new(ErrorCode::Conflict, &refused, Execution::NotExecuted);
        assert_eq!(body.message.as_str(), refused, "the wire cuts nothing");
        refused
    }

    #[test]
    fn an_observed_replacement_is_said_and_never_reported_as_a_bare_removal() {
        let error =
            removal_reply("w1", RemoveAnswer::RemovedReplaced).expect_err("not a bare removal");
        assert_eq!(error.code, ErrorCode::Conflict);
        assert_eq!(error.execution, Execution::Completed);
        assert_eq!(
            error.message.as_str(),
            "The earlier removal went through. There is now a different registration \
             with this name. Repeat to remove that one."
        );
    }

    #[test]
    fn a_refusal_says_orch_could_not_check_and_what_to_do() {
        let runs = vec!["run_a".to_owned()];
        let plain =
            removal_reply("w1", RemoveAnswer::Unconfirmed(runs.clone())).expect_err("a refusal");
        assert_eq!(
            plain.message.as_str(),
            "Remote w1 cannot be removed. The end of these runs is not confirmed: run_a. \
             orch could not check whether they ended. Cancel any that are open. If they have \
             ended, repeat with --assume-stopped."
        );
        let open = removal_reply("w1", RemoveAnswer::StillOpen(runs)).expect_err("a refusal");
        assert_eq!(open.code, ErrorCode::Conflict);
        assert_eq!(open.execution, Execution::NotExecuted);
        assert_eq!(
            open.message.as_str(),
            "Remote w1 cannot be removed. These runs are still open: run_a. \
             Cancel them first, then repeat."
        );
    }

    #[test]
    fn a_refusal_up_to_the_wire_bound_names_every_run() {
        assert_eq!(
            sent(&["run_a".into(), "run_b".into()]),
            format!("{HEAD}run_a, run_b.{TAIL}")
        );
        let fixed = HEAD.len() + TAIL.len() + "run_a, .".len();
        let last = "b".repeat(MAX_ERROR_MESSAGE_BYTES - fixed);
        let text = sent(&["run_a".into(), last.clone()]);
        assert_eq!(text.len(), MAX_ERROR_MESSAGE_BYTES);
        assert_eq!(text, format!("{HEAD}run_a, {last}.{TAIL}"));
    }

    #[test]
    fn a_longer_refusal_writes_whole_names_and_counts_the_rest() {
        let runs: Vec<String> = (0..10_000).map(|n| format!("run_{n:05}")).collect();
        let text = sent(&runs);
        let (names, count) = text
            .strip_prefix(HEAD)
            .expect("the one refusal text")
            .strip_suffix(TAIL)
            .expect("the next step")
            .rsplit_once(", and ")
            .expect("a count");
        let names: Vec<&str> = names.split(", ").collect();
        assert_eq!(names, runs[..names.len()], "whole names, in order");
        let omitted = runs.len() - names.len();
        assert_eq!(count, format!("{omitted} more (10000 in total)."));
        assert!(text.len() + runs[0].len() + 2 > MAX_ERROR_MESSAGE_BYTES - 16);
    }

    #[test]
    fn a_name_too_long_for_the_wire_is_counted_and_never_cut() {
        let long = "x".repeat(MAX_ERROR_MESSAGE_BYTES);
        assert_eq!(
            sent(&[long.clone(), "run_b".into()]),
            format!("{HEAD}run_b, and 1 more (2 in total).{TAIL}")
        );
        assert_eq!(sent(&[long]), format!("{HEAD}1 more (1 in total).{TAIL}"));
    }
}
