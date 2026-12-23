//! Inactive project-scoped intent reads (T18a, R52–R54).

use orch_core::store::Storage;
use orch_core::store::intents::Intent;
use orch_proto::error::ErrorBody;

use super::{Authority, DaemonOperation, Subject, authorize};
use crate::ops::protocol3::store_error;

pub(super) async fn read_intent(
    storage: &dyn Storage,
    authority: &Authority<'_>,
    id: u64,
) -> Result<Option<Intent>, ErrorBody> {
    authorize(authority, Subject::Daemon(DaemonOperation::ReadIntents))?;
    let snapshot = storage
        .read(authority.caller.clone())
        .await
        .map_err(|error| store_error(&error))?;
    snapshot
        .read_intent(id)
        .await
        .map_err(|error| store_error(&error))
}

pub(super) async fn read_pending_intents(
    storage: &dyn Storage,
    authority: &Authority<'_>,
    after: u64,
    limit: usize,
) -> Result<Vec<Intent>, ErrorBody> {
    authorize(authority, Subject::Daemon(DaemonOperation::ReadIntents))?;
    let snapshot = storage
        .read(authority.caller.clone())
        .await
        .map_err(|error| store_error(&error))?;
    snapshot
        .read_pending_intents(after, limit)
        .await
        .map_err(|error| store_error(&error))
}

#[cfg(test)]
mod tests {
    use orch_core::store::intents::IntentPayload;
    use orch_core::store::{Lane, StorageExt};
    use orch_proto::error::ErrorCode;
    use orch_proto::handshake::{CallerKind, SessionMode};

    use super::*;
    use crate::ops::authorization::tests::{
        PROJECT, Untouched, assert_refused, authority, owner, session, storages, task, worker,
    };

    #[tokio::test]
    async fn ineligible_intent_reads_open_no_snapshot() {
        let cli = session(CallerKind::Cli, SessionMode::Normal);
        let mcp = session(CallerKind::Mcp, SessionMode::AllowDestructive);
        let agent = session(CallerKind::Agent, SessionMode::Normal);
        for (caller, session) in [
            (worker(), &cli),
            (task(), &cli),
            (owner("other"), &cli),
            (owner(PROJECT), &mcp),
            (owner(PROJECT), &agent),
        ] {
            let authority = authority(&caller, session);
            assert_refused(read_intent(&Untouched, &authority, 1).await);
            assert_refused(read_pending_intents(&Untouched, &authority, 0, 1).await);
        }
    }

    #[tokio::test]
    async fn owner_reads_one_intent_and_pages_pending_intents_in_the_served_project() {
        let root = tempfile::tempdir().unwrap();
        let caller = owner(PROJECT);
        let cli = session(CallerKind::Cli, SessionMode::ReadOnly);
        let authority = authority(&caller, &cli);
        for storage in storages(&root) {
            let storage = storage.as_ref();
            let other_project = owner("other");
            storage
                .transaction(other_project, Lane::Entities, |unit| {
                    unit.add_intent(
                        &IntentPayload::WorkspaceRemove {
                            task: "other".into(),
                        },
                        1,
                    )
                })
                .await
                .unwrap();
            assert_eq!(read_intent(storage, &authority, 1).await.unwrap(), None);
            assert!(
                read_pending_intents(storage, &authority, 0, 10)
                    .await
                    .unwrap()
                    .is_empty()
            );

            let (finished, first, second) = storage
                .transaction(caller.clone(), Lane::Entities, |unit| {
                    let payload = IntentPayload::WorkspaceRemove {
                        task: "tsk_1".into(),
                    };
                    let done = unit.add_intent(&payload, 10)?;
                    unit.finish_intent(done.id, 11)?;
                    let finished = unit.get_intent(done.id)?.unwrap();
                    Ok((
                        finished,
                        unit.add_intent(&payload, 12)?,
                        unit.add_intent(&payload, 13)?,
                    ))
                })
                .await
                .unwrap();
            assert_eq!(
                read_intent(storage, &authority, finished.id).await.unwrap(),
                Some(finished)
            );
            assert_eq!(
                read_pending_intents(storage, &authority, 0, 1)
                    .await
                    .unwrap(),
                std::slice::from_ref(&first)
            );
            assert_eq!(
                read_pending_intents(storage, &authority, first.id, 10)
                    .await
                    .unwrap(),
                [second]
            );
            let error = read_pending_intents(storage, &authority, 0, 0)
                .await
                .unwrap_err();
            assert_eq!(error.code, ErrorCode::InvalidArguments);
        }
    }
}
