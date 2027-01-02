//! Inactive project pre-approval (T18, R52–R54, R93, R133): the dispatcher
//! entries for `policy.get` and `policy.set`, which no route registers before
//! activation (T24). Each decides first and only then asks whoever owns the
//! storage, by closure, for a snapshot or a write.
//!
//! The stored row is the one the engine reads before an agent's `auto` approval
//! policy may complete a task, so the change is the owner's alone. Whatever calls
//! it prints the trust statement.

use std::future::Future;
use std::sync::Arc;

use orch_core::store::{
    self, Caller, ConfigEntry, Entity, EntityKind, ReadSnapshot, Record, StoreError, UnitOfWork,
    WriteWork,
};
use orch_engine::{NativeReadError, SnapshotWork};
use orch_infra::sqlite::WriteAttempt;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::v3::policy::{self, PolicyResult, PolicySetArgs};
use orch_proto::v3::revision::Revision;

use super::joined_changes::run_unnamed;
use super::joined_reads::native_error;
use super::session::{Authenticated, Served, enter};
use super::{DaemonOperation, Subject};
use crate::ops::OpContext;
use crate::ops::protocol3::{Executed, read_error, update_entity};

const KEY: &str = "preapproval";

/// The work of one admitted `policy.get`, for whoever can open its snapshot.
pub(super) type PolicyRead = Box<
    dyn for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, Result<PolicyResult, ErrorBody>>
        + Send,
>;

/// The policy a stored row holds, or off for no row. A stored value that is not
/// a boolean is refused, never read as off or on.
fn decode(record: Option<&Record>) -> Result<PolicyResult, ErrorBody> {
    let Some(record) = record else {
        return Ok(PolicyResult {
            preapproval: false,
            revision: None,
        });
    };
    let on = match &record.entity {
        Entity::Config(entry) => serde_json::from_str::<bool>(&entry.value).ok(),
        _ => None,
    };
    on.map(|preapproval| PolicyResult {
        preapproval,
        revision: Revision::new(record.revision.get()),
    })
    .ok_or_else(|| {
        ErrorBody::new(
            ErrorCode::General,
            "project preapproval is not a boolean",
            Execution::NotExecuted,
        )
    })
}

pub(super) async fn read_preapproval<F>(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    read: impl FnOnce(Caller, PolicyRead) -> F,
) -> Result<PolicyResult, ErrorBody>
where
    F: Future<Output = Result<Result<PolicyResult, ErrorBody>, NativeReadError>>,
{
    let caller = enter(
        served,
        connection,
        authenticated,
        Subject::Daemon(DaemonOperation::ReadPolicy),
        |authority| authority.caller.clone(),
    )?;
    let work: PolicyRead = Box::new(|snapshot| {
        Box::pin(async move {
            let record = snapshot
                .get(EntityKind::Config, KEY)
                .await
                .map_err(|error| read_error(&error))?;
            decode(record.as_ref())
        })
    });
    read(caller, work).await.map_err(native_error)?
}

/// With an expected revision, the change applies only to that revision of the
/// stored row; without one, to whatever is stored (R48). The reply is the
/// policy as it is stored.
pub(super) async fn set_preapproval<F>(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    args: PolicySetArgs,
    write: impl FnOnce(Caller, WriteWork) -> F,
) -> Result<Executed, ErrorBody>
where
    F: Future<Output = Result<WriteAttempt, NativeReadError>>,
{
    let (caller, cancelled) = enter(
        served,
        connection,
        authenticated,
        Subject::Daemon(DaemonOperation::SetPolicy),
        |authority| (authority.caller.clone(), Arc::clone(&connection.cancelled)),
    )?;
    run_unnamed(policy::SET, &cancelled, caller, write, move |unit| {
        store_policy(unit, args)
    })
    .await
}

/// The one unit of `policy.set`. A row that already holds the asked boolean is
/// not written again, unless the request names another revision, which is stale
/// whatever the value. Any other row is replaced, one that is not a boolean too.
fn store_policy(unit: &mut dyn UnitOfWork, args: PolicySetArgs) -> store::Result<String> {
    let entity = Entity::Config(ConfigEntry {
        key: KEY.into(),
        value: args.on.to_string(),
    });
    let record = match unit.get(EntityKind::Config, KEY)? {
        None if args.expected_revision.is_none() => unit.create(entity)?,
        Some(record)
            if args
                .expected_revision
                .is_none_or(|expected| expected.get() == record.revision.get())
                && decode(Some(&record)).is_ok_and(|stored| stored.preapproval == args.on) =>
        {
            record
        }
        _ => update_entity(unit, entity, args.expected_revision)?,
    };
    serde_json::to_string(&PolicyResult {
        preapproval: args.on,
        revision: Revision::new(record.revision.get()),
    })
    .map_err(|_| StoreError::Unrepresentable)
}

#[cfg(test)]
mod tests {
    use orch_core::store::leases::{LEASE_MS, Lease};
    use orch_core::store::{Caller, Lane, Principal, Storage, StorageExt};
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{SqliteStorage, StorageOptions};
    use orch_infra::storage::v2::FileStorage;
    use orch_proto::handshake::{CallerKind, SessionMode};
    use serde_json::json;

    use super::*;
    use crate::ops::authorization::tests::{
        PROJECT, assert_refused, owner, session, storages, task, worker,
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

    /// The product backend in an invented directory: the writes need its receipts.
    fn open(root: &tempfile::TempDir) -> SqliteStorage {
        let data = DataDir::acquire(
            &root.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .expect("the invented directory is free");
        SqliteStorage::open(Arc::new(data), StorageOptions::default())
            .expect("the invented database opens")
    }

    /// The stored row, as the engine reads it: its text and revision.
    async fn stored(storage: &dyn Storage) -> Option<(String, u64)> {
        let snapshot = storage.read(owner(PROJECT)).await.expect("open a snapshot");
        let record = snapshot
            .get(EntityKind::Config, KEY)
            .await
            .expect("read the row")?;
        let Entity::Config(entry) = record.entity else {
            panic!("the policy row is not a config entry");
        };
        Some((entry.value, record.revision.get()))
    }

    /// The entry, with `storage` lending the snapshot.
    async fn read_as(
        storage: &dyn Storage,
        served: &Served<'_>,
        connection: &OpContext,
        authenticated: Option<&Authenticated>,
    ) -> Result<PolicyResult, ErrorBody> {
        read_preapproval(
            served,
            connection,
            authenticated,
            |caller, work| async move {
                let snapshot = storage.read(caller).await.map_err(NativeReadError::Store)?;
                Ok(work(snapshot.as_ref()).await)
            },
        )
        .await
    }

    /// The entry, with `storage` running the write and keeping its receipt.
    async fn set_as(
        storage: &SqliteStorage,
        served: &Served<'_>,
        connection: &OpContext,
        authenticated: Option<&Authenticated>,
        on: bool,
        expected: Option<Revision>,
    ) -> Result<PolicyResult, ErrorBody> {
        let args = PolicySetArgs {
            on,
            expected_revision: expected,
        };
        let executed = set_preapproval(
            served,
            connection,
            authenticated,
            args,
            |caller, work| async move {
                storage
                    .retained_write(caller, Lane::Entities, None)
                    .attempt(work)
                    .await
                    .map_err(NativeReadError::Store)
            },
        )
        .await?;
        let Executed::Applied(reply) = executed else {
            panic!("a change with no key is newly applied");
        };
        Ok(serde_json::from_str(&reply).expect("the reply is the policy"))
    }

    /// The owner's own record, through the entry.
    async fn read(
        storage: &dyn Storage,
        connection: &OpContext,
    ) -> Result<PolicyResult, ErrorBody> {
        let record = authenticated(connection, owner(PROJECT), None);
        read_as(storage, &served(None), connection, Some(&record)).await
    }

    async fn set(
        storage: &SqliteStorage,
        connection: &OpContext,
        on: bool,
        expected: Option<Revision>,
    ) -> Result<PolicyResult, ErrorBody> {
        let record = authenticated(connection, owner(PROJECT), None);
        set_as(
            storage,
            &served(None),
            connection,
            Some(&record),
            on,
            expected,
        )
        .await
    }

    /// The read and both changes refuse without asking for the storage.
    async fn assert_no_access(
        served: &Served<'_>,
        connection: &OpContext,
        authenticated: Option<&Authenticated>,
    ) {
        assert_refused(
            read_preapproval(served, connection, authenticated, |_, _| async {
                panic!("a refused read asked for a snapshot")
            })
            .await,
        );
        for on in [true, false] {
            let args = PolicySetArgs {
                on,
                expected_revision: None,
            };
            assert_refused(
                set_preapproval(served, connection, authenticated, args, |_, _| async {
                    panic!("a refused change asked for the writer")
                })
                .await,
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
                            result.expect("an allowed request answers");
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
                result.expect("an allowed request answers");
            } else {
                assert_refused(result);
            }
        }
    }

    #[tokio::test]
    async fn the_owners_command_line_turns_the_stored_policy_on_and_off() {
        let root = tempfile::tempdir().expect("an invented directory");
        let storage = open(&root);
        let connection = cli();
        let unset = read(&storage, &connection)
            .await
            .expect("the policy is readable");
        assert_eq!((unset.preapproval, unset.revision), (false, None));
        assert_eq!(stored(&storage).await, None);

        let first = set(&storage, &connection, true, None)
            .await
            .expect("the owner sets the policy");
        assert!(first.preapproval);
        let revision = first
            .revision
            .expect("a stored policy has a revision")
            .get();
        // The engine lets an `auto` agent's work complete on this exact text.
        assert_eq!(stored(&storage).await, Some(("true".into(), revision)));
        // The stored value again writes nothing, with its revision or with none.
        for expected in [None, first.revision] {
            let again = set(&storage, &connection, true, expected)
                .await
                .expect("the owner repeats the policy");
            assert_eq!(again, first, "{expected:?}");
        }
        assert_eq!(stored(&storage).await, Some(("true".into(), revision)));
        assert_eq!(
            read(&storage, &connection)
                .await
                .expect("the policy is readable"),
            first
        );

        let destructive = session(CallerKind::Cli, SessionMode::AllowDestructive);
        let second = set(&storage, &destructive, false, first.revision)
            .await
            .expect("the owner sets the policy");
        assert!(!second.preapproval);
        let next = second
            .revision
            .expect("a stored policy has a revision")
            .get();
        assert!(next > revision);
        assert_eq!(stored(&storage).await, Some(("false".into(), next)));
        let read_only = session(CallerKind::Cli, SessionMode::ReadOnly);
        assert_eq!(
            read(&storage, &read_only)
                .await
                .expect("the policy is readable"),
            second
        );
        storage.close().await.expect("the database closes");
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
        // A read-only session is refused the change alone.
        let read_only = session(CallerKind::Cli, SessionMode::ReadOnly);
        let record = authenticated(&read_only, owner(PROJECT), None);
        let args = PolicySetArgs {
            on: true,
            expected_revision: None,
        };
        assert_refused(
            set_preapproval(
                &served(None),
                &read_only,
                Some(&record),
                args,
                |_, _| async { panic!("a refused change asked for the writer") },
            )
            .await,
        );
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
        let root = tempfile::tempdir().expect("an invented directory");
        let storage = open(&root);
        for (facts, record, on) in [
            (served(Some(&current)), &bound, true),
            (served(None), &unbound, false),
            (served(Some(&current)), &unbound, true),
        ] {
            let record = Some(record);
            let set = set_as(&storage, &facts, &connection, record, on, None)
                .await
                .expect("the owner sets the policy");
            assert_eq!(set.preapproval, on);
            let read = read_as(&storage, &facts, &connection, record).await;
            assert_eq!(read.expect("the policy is readable"), set);
        }
        storage.close().await.expect("the database closes");
    }

    #[tokio::test]
    async fn a_change_that_names_a_stale_revision_leaves_the_policy() {
        let root = tempfile::tempdir().expect("an invented directory");
        let storage = open(&root);
        let connection = cli();
        let stale = |error: ErrorBody| {
            assert_eq!(error.code, ErrorCode::StaleRevision);
            assert_eq!(error.execution, Execution::NotExecuted);
        };

        // A revision of a row that does not exist creates none.
        let missing = set(&storage, &connection, true, Revision::new(1)).await;
        stale(missing.expect_err("the request is refused"));
        assert_eq!(stored(&storage).await, None);

        let first = set(&storage, &connection, true, None)
            .await
            .expect("the owner sets the policy");
        let second = set(&storage, &connection, false, first.revision)
            .await
            .expect("the owner sets the policy");
        // A revision the row has left is stale, for the stored value too.
        for on in [true, false] {
            let replay = set(&storage, &connection, on, first.revision).await;
            stale(replay.expect_err("the request is refused"));
        }
        assert_eq!(
            stored(&storage).await,
            Some((
                "false".into(),
                second
                    .revision
                    .expect("a stored policy has a revision")
                    .get()
            ))
        );
        storage.close().await.expect("the database closes");
    }

    #[tokio::test]
    async fn an_unreadable_stored_policy_is_an_error_until_the_owner_sets_it() {
        let root = tempfile::tempdir().expect("an invented directory");
        let storage = open(&root);
        storage
            .transaction(owner(PROJECT), Lane::Entities, |unit| {
                unit.create(Entity::Config(ConfigEntry {
                    key: KEY.into(),
                    value: "maybe".into(),
                }))
            })
            .await
            .expect("the invented row commits");
        let connection = cli();
        let error = read(&storage, &connection)
            .await
            .expect_err("a value that is not a boolean is refused");
        assert_eq!(error.code, ErrorCode::General);
        assert_eq!(error.execution, Execution::NotExecuted);

        set(&storage, &connection, false, None)
            .await
            .expect("the owner sets the policy");
        assert!(
            !read(&storage, &connection)
                .await
                .expect("the policy is readable")
                .preapproval
        );
        storage.close().await.expect("the database closes");
    }

    async fn assert_missing_and_stored_policy_revisions(storage: &dyn Storage) {
        let connection = cli();
        let decoy_revision = storage
            .transaction(owner(PROJECT), Lane::Entities, |unit| {
                unit.create(Entity::Config(ConfigEntry {
                    key: "unrelated.policy".into(),
                    value: "false".into(),
                }))
                .map(|row| row.revision.get())
            })
            .await
            .expect("the unrelated config row commits");
        assert_eq!(decoy_revision, 1);

        assert_eq!(stored(storage).await, None);
        let missing = read(storage, &connection)
            .await
            .expect("read missing policy");
        assert_eq!(
            serde_json::to_value(missing).expect("serialize missing policy"),
            json!({"preapproval": false, "revision": null})
        );

        storage
            .transaction(owner(PROJECT), Lane::Entities, |unit| {
                let policy = |value: &str| {
                    Entity::Config(ConfigEntry {
                        key: KEY.into(),
                        value: value.into(),
                    })
                };
                let created = unit.create(policy("true"))?;
                unit.update(policy("false"), created.revision)
            })
            .await
            .expect("the stored policy commits at a later revision");
        let (value, policy_revision) = stored(storage).await.expect("read the committed row");
        assert_eq!((value.as_str(), policy_revision), ("false", 2));

        let result = read(storage, &connection)
            .await
            .expect("read stored policy");
        assert_eq!(
            serde_json::to_value(result).expect("serialize stored policy"),
            json!({"preapproval": false, "revision": policy_revision})
        );
    }

    #[tokio::test]
    async fn policy_get_distinguishes_a_missing_revision_from_a_stored_file_revision() {
        let root = tempfile::tempdir().expect("an invented directory");
        let storage = FileStorage::new(root.path().join("files"));
        assert_missing_and_stored_policy_revisions(&storage).await;
    }

    #[tokio::test]
    async fn policy_get_distinguishes_a_missing_revision_from_a_stored_sqlite_revision() {
        let root = tempfile::tempdir().expect("an invented directory");
        let storage = open(&root);
        assert_missing_and_stored_policy_revisions(&storage).await;
        storage.close().await.expect("the database closes");
    }

    /// The one unit answers alike on the file reference and the product.
    #[tokio::test]
    async fn the_unit_creates_updates_and_refuses_a_stale_revision_on_both_backends() {
        let root = tempfile::tempdir().expect("an invented directory");
        for storage in storages(&root) {
            let change = async |on, expected_revision| {
                storage
                    .transaction(owner(PROJECT), Lane::Entities, move |unit| {
                        store_policy(
                            unit,
                            PolicySetArgs {
                                on,
                                expected_revision,
                            },
                        )
                    })
                    .await
            };
            assert!(change(true, Revision::new(1)).await.is_err());
            assert_eq!(stored(storage.as_ref()).await, None);
            assert_eq!(
                change(true, None).await.expect("the owner sets the policy"),
                r#"{"preapproval":true,"revision":1}"#
            );
            assert_eq!(
                change(false, Revision::new(1))
                    .await
                    .expect("the owner sets the policy"),
                r#"{"preapproval":false,"revision":2}"#
            );
            for expected in [Revision::new(2), None] {
                assert_eq!(
                    change(false, expected)
                        .await
                        .expect("the owner repeats the policy"),
                    r#"{"preapproval":false,"revision":2}"#
                );
            }
            for on in [true, false] {
                assert!(matches!(
                    change(on, Revision::new(1)).await,
                    Err(StoreError::StaleRevision { .. })
                ));
            }
            assert_eq!(stored(storage.as_ref()).await, Some(("false".into(), 2)));
        }
    }
}
