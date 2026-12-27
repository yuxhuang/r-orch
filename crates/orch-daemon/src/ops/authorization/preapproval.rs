//! Inactive project pre-approval (T18, R52–R54, R93, R133): the dispatcher
//! entries for `policy.get` and `policy.set`, which no route registers before
//! activation (T24).
//!
//! The stored row is the one the engine reads before an agent's `auto` approval
//! policy may complete a task, so the change is the owner's alone. Whatever calls
//! it prints the trust statement.

use orch_core::store::{
    ConfigEntry, Entity, EntityKind, Lane, Record, Revision, Storage, StorageExt,
};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};

use super::session::{Authenticated, Served, enter};
use super::{DaemonOperation, Subject};
use crate::ops::OpContext;
use crate::ops::protocol3::{read_error, store_error};

const KEY: &str = "preapproval";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Preapproval {
    pub(super) on: bool,
    /// `None` while the project stores no policy, which is off.
    pub(super) revision: Option<Revision>,
}

/// A stored value that is not a boolean is refused, never read as off or on.
fn decode(record: Record) -> Result<Preapproval, ErrorBody> {
    let on = match &record.entity {
        Entity::Config(entry) => serde_json::from_str::<bool>(&entry.value).ok(),
        _ => None,
    };
    on.map(|on| Preapproval {
        on,
        revision: Some(record.revision),
    })
    .ok_or_else(|| {
        ErrorBody::new(
            ErrorCode::General,
            "project preapproval is not a boolean",
            Execution::NotExecuted,
        )
    })
}

pub(super) async fn read_preapproval(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    storage: &dyn Storage,
) -> Result<Preapproval, ErrorBody> {
    let caller = enter(
        served,
        connection,
        authenticated,
        Subject::Daemon(DaemonOperation::ReadPolicy),
        |authority| authority.caller.clone(),
    )?;
    let snapshot = storage
        .read(caller)
        .await
        .map_err(|error| read_error(&error))?;
    let record = snapshot
        .get(EntityKind::Config, KEY)
        .await
        .map_err(|error| read_error(&error))?;
    match record {
        Some(record) => decode(record),
        None => Ok(Preapproval {
            on: false,
            revision: None,
        }),
    }
}

/// With `expected`, the change applies only to that revision of the stored row;
/// without it, to whatever is stored (R48).
pub(super) async fn set_preapproval(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    storage: &dyn Storage,
    on: bool,
    expected: Option<Revision>,
) -> Result<Preapproval, ErrorBody> {
    let caller = enter(
        served,
        connection,
        authenticated,
        Subject::Daemon(DaemonOperation::SetPolicy),
        |authority| authority.caller.clone(),
    )?;
    let record = storage
        .transaction(caller, Lane::Entities, move |unit| {
            let entity = Entity::Config(ConfigEntry {
                key: KEY.into(),
                value: on.to_string(),
            });
            let current = unit.get(EntityKind::Config, KEY)?;
            match expected.or(current.map(|record| record.revision)) {
                Some(revision) => unit.update(entity, revision),
                None => unit.create(entity),
            }
        })
        .await
        .map_err(|error| store_error(&error))?;
    decode(record)
}

#[cfg(test)]
mod tests {
    use orch_core::store::leases::{LEASE_MS, Lease};
    use orch_core::store::{Caller, Principal};
    use orch_proto::handshake::{CallerKind, SessionMode};

    use super::*;
    use crate::ops::authorization::tests::{
        PROJECT, Untouched, assert_refused, owner, session, storages, task, worker,
    };
    use crate::ops::authorization::{Authority, LeaseState, authorize};

    const NOW: i64 = 1_000;

    const KINDS: [CallerKind; 5] = [
        CallerKind::Cli,
        CallerKind::Tui,
        CallerKind::Web,
        CallerKind::Agent,
        CallerKind::Mcp,
    ];

    const MODES: [SessionMode; 3] = [
        SessionMode::Normal,
        SessionMode::ReadOnly,
        SessionMode::AllowDestructive,
    ];

    fn cli() -> OpContext {
        session(CallerKind::Cli, SessionMode::Normal)
    }

    fn authenticated(
        connection: &OpContext,
        caller: Caller,
        lease: Option<Lease>,
    ) -> Authenticated {
        Authenticated {
            session_id: connection.session_id,
            caller,
            lease,
        }
    }

    fn served(lease: Option<&Lease>) -> Served<'_> {
        Served {
            project: PROJECT,
            lease,
            now_ms: NOW,
        }
    }

    /// The lease [`task`] is the principal of.
    fn lease() -> Lease {
        Lease {
            task: "tsk_1".into(),
            agent: "agt_1".into(),
            run: "run_1".into(),
            lineage: "lineage".into(),
            epoch: 1,
            expires_at: NOW + LEASE_MS,
        }
    }

    /// The stored row, as the engine reads it: its text and revision.
    async fn stored(storage: &dyn Storage) -> Option<(String, Revision)> {
        let snapshot = storage.read(owner(PROJECT)).await.unwrap();
        let record = snapshot.get(EntityKind::Config, KEY).await.unwrap()?;
        let Entity::Config(entry) = record.entity else {
            panic!("the policy row is not a config entry");
        };
        Some((entry.value, record.revision))
    }

    /// The owner's own record, through the entry.
    async fn read(storage: &dyn Storage, connection: &OpContext) -> Result<Preapproval, ErrorBody> {
        let record = authenticated(connection, owner(PROJECT), None);
        read_preapproval(&served(None), connection, Some(&record), storage).await
    }

    async fn set(
        storage: &dyn Storage,
        connection: &OpContext,
        on: bool,
        expected: Option<Revision>,
    ) -> Result<Preapproval, ErrorBody> {
        let record = authenticated(connection, owner(PROJECT), None);
        set_preapproval(
            &served(None),
            connection,
            Some(&record),
            storage,
            on,
            expected,
        )
        .await
    }

    /// The read and both changes refuse without touching the port.
    async fn assert_no_access(
        served: &Served<'_>,
        connection: &OpContext,
        authenticated: Option<&Authenticated>,
    ) {
        assert_refused(read_preapproval(served, connection, authenticated, &Untouched).await);
        for on in [true, false] {
            assert_refused(
                set_preapproval(served, connection, authenticated, &Untouched, on, None).await,
            );
        }
    }

    #[test]
    fn the_matrix_gives_the_policy_to_the_owners_command_line_alone() {
        let current = lease();
        let held = LeaseState {
            current: &current,
            lineage: &current.lineage,
            epoch: current.epoch,
            held_by_caller: true,
        };
        for (operation, reads) in [
            (DaemonOperation::ReadPolicy, true),
            (DaemonOperation::SetPolicy, false),
        ] {
            let subject = Subject::Daemon(operation);
            for caller in [owner(PROJECT), owner("other"), worker(), task()] {
                let local = caller.project == PROJECT
                    && matches!(caller.principal, Principal::Owner { .. });
                for kind in KINDS {
                    for mode in MODES {
                        let connection = session(kind, mode);
                        let result = authorize(
                            &Authority {
                                project: PROJECT,
                                caller: &caller,
                                session: Some(&connection),
                                lease: Some(held),
                            },
                            subject,
                        );
                        if local
                            && kind == CallerKind::Cli
                            && (reads || mode != SessionMode::ReadOnly)
                        {
                            result.unwrap();
                        } else {
                            assert_refused(result);
                        }
                    }
                }
            }
            // The daemon's own work may read it, and is no owner session to set it.
            let caller = owner(PROJECT);
            let result = authorize(
                &Authority {
                    project: PROJECT,
                    caller: &caller,
                    session: None,
                    lease: None,
                },
                subject,
            );
            if reads {
                result.unwrap();
            } else {
                assert_refused(result);
            }
        }
    }

    #[tokio::test]
    async fn the_owners_command_line_turns_the_stored_policy_on_and_off() {
        let root = tempfile::tempdir().unwrap();
        for storage in storages(&root) {
            let storage = storage.as_ref();
            let connection = cli();
            let unset = read(storage, &connection).await.unwrap();
            assert_eq!((unset.on, unset.revision), (false, None));
            assert_eq!(stored(storage).await, None);

            let first = set(storage, &connection, true, None).await.unwrap();
            assert!(first.on);
            let revision = first.revision.unwrap();
            // The engine lets an `auto` agent's work complete on this exact text.
            assert_eq!(stored(storage).await, Some(("true".into(), revision)));
            assert_eq!(read(storage, &connection).await.unwrap(), first);

            let destructive = session(CallerKind::Cli, SessionMode::AllowDestructive);
            let second = set(storage, &destructive, false, first.revision)
                .await
                .unwrap();
            assert!(!second.on);
            let next = second.revision.unwrap();
            assert!(next.get() > revision.get());
            assert_eq!(stored(storage).await, Some(("false".into(), next)));
            let read_only = session(CallerKind::Cli, SessionMode::ReadOnly);
            assert_eq!(read(storage, &read_only).await.unwrap(), second);
        }
    }

    #[tokio::test]
    async fn a_refused_principal_session_or_binding_never_reaches_the_policy() {
        let current = lease();
        let held = served(Some(&current));
        let connection = cli();

        // No record, and the record of another connection.
        assert_no_access(&held, &connection, None).await;
        let elsewhere = authenticated(&cli(), owner(PROJECT), None);
        assert_no_access(&held, &connection, Some(&elsewhere)).await;

        // Other principals and another project, with or without the current lease.
        for caller in [worker(), task(), owner("other")] {
            for bound in [None, Some(current.clone())] {
                let record = authenticated(&connection, caller.clone(), bound);
                assert_no_access(&held, &connection, Some(&record)).await;
            }
        }

        // The owner's record on a lease that is no longer held as it was bound.
        let record = authenticated(&connection, owner(PROJECT), Some(current.clone()));
        let replaced = Lease {
            epoch: 2,
            ..current.clone()
        };
        let past = Lease {
            expires_at: NOW - 1,
            ..current.clone()
        };
        for stale in [&replaced, &past] {
            assert_no_access(&served(Some(stale)), &connection, Some(&record)).await;
        }

        // Not the dashboard, web, an agent or MCP, and no change in a read-only session.
        for kind in KINDS.into_iter().filter(|kind| *kind != CallerKind::Cli) {
            for mode in MODES {
                let connection = session(kind, mode);
                let record = authenticated(&connection, owner(PROJECT), None);
                assert_no_access(&served(None), &connection, Some(&record)).await;
            }
        }
        let read_only = session(CallerKind::Cli, SessionMode::ReadOnly);
        assert_refused(set(&Untouched, &read_only, true, None).await);
    }

    /// A connection bound to a lease that was released is not an unbound one.
    #[tokio::test]
    async fn an_owner_bound_to_a_released_lease_never_reaches_the_policy() {
        let current = lease();
        let connection = cli();
        let bound = authenticated(&connection, owner(PROJECT), Some(current.clone()));
        assert_no_access(&served(None), &connection, Some(&bound)).await;

        // The same record while its lease is held, and an owner bound to no
        // lease whether or not one is held, do reach it.
        let unbound = authenticated(&connection, owner(PROJECT), None);
        let root = tempfile::tempdir().unwrap();
        for storage in storages(&root) {
            let storage = storage.as_ref();
            for (facts, record, on) in [
                (served(Some(&current)), &bound, true),
                (served(None), &unbound, false),
                (served(Some(&current)), &unbound, true),
            ] {
                let record = Some(record);
                let set = set_preapproval(&facts, &connection, record, storage, on, None)
                    .await
                    .unwrap();
                assert_eq!(set.on, on);
                let read = read_preapproval(&facts, &connection, record, storage).await;
                assert_eq!(read.unwrap(), set);
            }
        }
    }

    #[tokio::test]
    async fn a_change_that_names_a_stale_revision_leaves_the_policy() {
        let root = tempfile::tempdir().unwrap();
        for storage in storages(&root) {
            let storage = storage.as_ref();
            let connection = cli();
            let stale = |error: ErrorBody| {
                assert_eq!(error.code, ErrorCode::StaleRevision);
                assert_eq!(error.execution, Execution::NotExecuted);
            };

            // A revision of a row that does not exist creates none.
            let missing = set(storage, &connection, true, Some(Revision::ONE)).await;
            stale(missing.unwrap_err());
            assert_eq!(stored(storage).await, None);

            let first = set(storage, &connection, true, None).await.unwrap();
            let second = set(storage, &connection, false, first.revision)
                .await
                .unwrap();
            let replay = set(storage, &connection, true, first.revision).await;
            stale(replay.unwrap_err());
            assert_eq!(
                stored(storage).await,
                Some(("false".into(), second.revision.unwrap()))
            );
        }
    }

    #[tokio::test]
    async fn an_unreadable_stored_policy_is_an_error_until_the_owner_sets_it() {
        let root = tempfile::tempdir().unwrap();
        for storage in storages(&root) {
            let storage = storage.as_ref();
            storage
                .transaction(owner(PROJECT), Lane::Entities, |unit| {
                    unit.create(Entity::Config(ConfigEntry {
                        key: KEY.into(),
                        value: "maybe".into(),
                    }))
                })
                .await
                .unwrap();
            let connection = cli();
            let error = read(storage, &connection).await.unwrap_err();
            assert_eq!(error.code, ErrorCode::General);
            assert_eq!(error.execution, Execution::NotExecuted);

            set(storage, &connection, false, None).await.unwrap();
            assert!(!read(storage, &connection).await.unwrap().on);
        }
    }
}
