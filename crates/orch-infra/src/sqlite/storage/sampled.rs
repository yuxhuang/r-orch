//! Reads which need more of one snapshot than it lends: a time for the inactive
//! protocol 3 `run.timings` reply, and the live claims for the inactive state
//! view.

use super::super::leases::{self, reservation};
use super::*;
use orch_core::store::Principal;
use rusqlite::OptionalExtension;

/// Where a live claim was sent. For display only: it names no controller,
/// session, lineage, epoch or expiry, and permits no Submit, cancel or close.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerRoute {
    pub alias: String,
    pub execution_key: String,
    /// The worker's acknowledgement is bound to this claim.
    pub acknowledged: bool,
}

/// One lease of the caller's project, as a state view needs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveClaim {
    pub task: String,
    pub agent: String,
    pub run: String,
    /// `at` of the last stored event in UTC milliseconds. `None`: no event.
    pub last_event_at: Option<i64>,
    /// `None`: a local run.
    pub peer: Option<PeerRoute>,
}

impl SqliteStorage {
    /// A read snapshot in the caller's project and one reading of the storage
    /// clock, taken after the snapshot is pinned. A row the snapshot holds was
    /// committed before the pin, so a time this clock stamped on it is not later
    /// than the reading, unless the wall clock stepped back. This checks no
    /// authority: the dispatcher has to have done that.
    pub async fn read_sampled(
        &self,
        caller: Caller,
    ) -> store::Result<(Box<dyn ReadSnapshot>, i64)> {
        let snapshot = self.snapshot(caller).await?;
        // A snapshot takes calls only once its view is pinned.
        let sampled_at_ms = snapshot.call(|view| Ok(view.shared.clock.now_ms())).await?;
        Ok((Box::new(snapshot), sampled_at_ms))
    }

    /// A read snapshot in the caller's project and every claim it holds, by task
    /// id. Both are of the one commit the snapshot pins, and the list is whole or
    /// the call fails.
    ///
    /// An owner is admitted. A task is admitted only while the snapshot holds the
    /// lease of its own run and token, whatever the deadline, which the
    /// dispatcher judged at admission. A worker is refused.
    pub async fn read_with_activity(
        &self,
        caller: Caller,
    ) -> store::Result<(Box<dyn ReadSnapshot>, Vec<ActiveClaim>)> {
        self.read_with_activity_at_pin(caller, std::future::ready(Ok(())))
            .await
    }

    /// Like [Self::read_with_activity], with a handoff before scanning claims.
    pub async fn read_with_activity_at_pin(
        &self,
        caller: Caller,
        after_pin: impl std::future::Future<Output = store::Result<()>>,
    ) -> store::Result<(Box<dyn ReadSnapshot>, Vec<ActiveClaim>)> {
        let snapshot = self.snapshot_then(caller, after_pin).await?;
        let claims = snapshot.call(active_claims).await?;
        Ok((Box::new(snapshot), claims))
    }
}

/// Every payload stays unread: a time does not depend on one.
fn active_claims(view: &view::ReadView<'_, '_>) -> Result<Vec<ActiveClaim>> {
    let (tx, caller) = (view.tx, view.caller);
    let held = leases::list_leases(tx, caller)?;
    // Before anything of another claim is read for a task.
    match &caller.principal {
        Principal::Owner { .. } => {}
        Principal::Task { task, .. } => {
            let own = held
                .iter()
                .find(|lease| lease.task == *task)
                .ok_or(StoreError::StaleEpoch)?;
            leases::check(tx, caller, own, &own.lineage, own.epoch)?;
        }
        Principal::Worker { .. } => return Err(StoreError::StaleEpoch.into()),
    }
    let mut last_event = tx.prepare(
        "SELECT at FROM run_events WHERE project_id=?1 AND run_id=?2 ORDER BY seq DESC LIMIT 1",
    )?;
    held.into_iter()
        .map(|lease| {
            let last_event_at = last_event
                .query_row([&caller.project, &lease.run], |row| row.get(0))
                .optional()?;
            let peer = reservation::displayed(tx, caller, &lease)?;
            Ok(ActiveClaim {
                task: lease.task,
                agent: lease.agent,
                run: lease.run,
                last_event_at,
                peer,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_core::store::{Principal, Sort, StorageExt};
    use serde_json::json;

    struct At(i64);

    impl Clock for At {
        fn now_ms(&self) -> i64 {
            self.0
        }

        fn now_iso(&self) -> String {
            orch_core::clock::iso_from_epoch_ms(self.0)
        }
    }

    fn owner() -> Caller {
        Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    #[tokio::test]
    async fn a_sampled_snapshot_names_run_damage_after_its_other_lists() {
        let (_temp, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let options = StorageOptions {
            clock: Arc::new(At(5_000)),
            snapshot_idle: Duration::from_secs(60),
            ..StorageOptions::default()
        };
        let storage = SqliteStorage::open(data.clone(), options).unwrap();
        storage
            .transaction(owner(), store::Lane::Entities, |unit| {
                unit.create(Entity::Task(Box::new(
                    serde_json::from_value(json!({
                        "id": "task", "title": "synthetic", "description": "",
                        "status": "todo", "priority": 2, "created_at": "2026-01-01T00:00:00.000Z",
                        "updated_at": "2026-01-01T00:00:00.000Z", "attempts": 0, "max_attempts": 3,
                    }))
                    .unwrap(),
                )))?;
                unit.create(Entity::Goal(Box::new(
                    serde_json::from_value(json!({
                        "id": "goal", "title": "synthetic", "description": "",
                        "status": "active", "created_at": "2026-01-01T00:00:00.000Z",
                    }))
                    .unwrap(),
                )))?;
                unit.create(Entity::Run(Box::new(
                    serde_json::from_value(json!({
                        "id": "run", "task_id": "task", "agent_id": "agent",
                        "attempt": 1, "status": "succeeded", "started_at": "2026-01-01T00:00:00.000Z",
                        "workspace_path": "workspace", "prompt": "synthetic",
                    }))
                    .unwrap(),
                )))
            })
            .await
            .unwrap();
        let removed = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .unwrap()
            .execute(
                "DELETE FROM entity_details WHERE project_id='p' AND family='run'",
                [],
            )
            .unwrap();
        assert_eq!(removed, 1);

        let (snapshot, sampled_at_ms) = storage.read_sampled(owner()).await.unwrap();
        assert_eq!(sampled_at_ms, 5_000);
        let page = PageRequest {
            limit: 10,
            cursor: None,
            sort: Sort::Default,
            with_count: false,
        };
        let tasks = Filter::Tasks {
            status: None,
            goal: None,
        };
        assert_eq!(snapshot.list(&tasks, &page).await.unwrap().items.len(), 1);
        let goals = Filter::Goals { status: None };
        assert_eq!(snapshot.list(&goals, &page).await.unwrap().items.len(), 1);
        let runs = Filter::Runs {
            task: None,
            agent: None,
            finished_since: None,
        };
        let error = snapshot.list(&runs, &page).await.unwrap_err();
        assert!(error.to_string().contains("storage_unavailable"), "{error}");
        storage.close().await.unwrap();
    }

    use orch_core::store::leases::restart::{PeerReservation, PeerReservationState};
    use orch_core::store::leases::{ClaimOutcome, Lease, NewLease};
    use rusqlite::Transaction;

    use super::super::super::leases::restart::{ExecutionIdentity, Session};

    const GRANTED: i64 = 1_800_000_000_000;

    /// One invented project's database in its own temporary folder.
    struct Seeded {
        _temp: tempfile::TempDir,
        data: Arc<DataDir>,
        storage: SqliteStorage,
    }

    fn seeded() -> Seeded {
        let (temp, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let options = StorageOptions {
            clock: Arc::new(At(GRANTED)),
            snapshot_idle: Duration::from_secs(60),
            ..StorageOptions::default()
        };
        let storage = SqliteStorage::open(data.clone(), options).expect("synthetic storage opens");
        Seeded {
            _temp: temp,
            data,
            storage,
        }
    }

    impl Seeded {
        /// One commit of a second writer connection.
        fn write<T>(&self, work: impl FnOnce(&Transaction<'_>) -> T) -> T {
            let mut connection =
                open_connection(&self.data, ConnectionRole::Writer, Synchronous::Normal)
                    .expect("a second writer opens");
            let tx = connection.transaction().expect("a transaction begins");
            let value = work(&tx);
            tx.commit().expect("the synthetic rows commit");
            value
        }

        async fn claims(&self, caller: Caller) -> store::Result<Vec<ActiveClaim>> {
            let (_snapshot, claims) = self.storage.read_with_activity(caller).await?;
            Ok(claims)
        }
    }

    fn claim(tx: &Transaction<'_>, task: &str, agent: &str, run: &str) -> Lease {
        let new = NewLease {
            task: task.into(),
            agent: agent.into(),
            run: run.into(),
        };
        match leases::claim_lease(tx, &owner(), &new, GRANTED).expect("a synthetic claim") {
            ClaimOutcome::Granted(lease) => lease,
            ClaimOutcome::Held(held) => panic!("the claim is new: {held:?}"),
        }
    }

    fn session(tx: &Transaction<'_>) -> Session {
        leases::restart::begin_session(tx, None).expect("the first session")
    }

    /// Records the unanswered association of `lease` with the peer `peer`.
    fn send(tx: &Transaction<'_>, at: &Session, lease: &Lease, key: &str) -> PeerReservation {
        let sent = PeerReservation {
            lease: lease.clone(),
            session: at.sequence,
            controller_id: "controller".into(),
            alias: "peer".into(),
            execution_key: key.into(),
        };
        reservation::reserve(tx, &owner(), at, &sent).expect("a synthetic reservation");
        sent
    }

    fn bind(tx: &Transaction<'_>, at: &Session, lease: &Lease, evidence: &ExecutionIdentity) {
        leases::restart::reserve_binding(tx, &owner(), at, lease, evidence)
            .expect("a synthetic binding");
    }

    fn retire(tx: &Transaction<'_>, sent: &PeerReservation, state: &str) {
        reservation::retire(tx, &owner(), sent, state).expect("the reservation changes state");
    }

    /// Sends and records the worker's acknowledgement, as a launch does.
    fn send_acknowledged(
        tx: &Transaction<'_>,
        at: &Session,
        lease: &Lease,
        key: &str,
    ) -> PeerReservation {
        let sent = send(tx, at, lease, key);
        bind(tx, at, lease, &acknowledgement(key));
        retire(tx, &sent, "bound");
        sent
    }

    fn acknowledgement(key: &str) -> ExecutionIdentity {
        ExecutionIdentity::PeerV2 {
            controller_id: "controller".into(),
            alias: "peer".into(),
            execution_key: key.into(),
            worker_task_id: "mirror".into(),
            session: "worker:0123456789abcdef0123456789abcdef".into(),
        }
    }

    fn local() -> ExecutionIdentity {
        ExecutionIdentity::Local {
            boot_id: "synthetic-boot".into(),
            pid: 42,
            start_ticks: 100,
        }
    }

    fn holder_of(lease: &Lease) -> Caller {
        Caller {
            project: "p".into(),
            principal: Principal::Task {
                identity: "synthetic".into(),
                task: lease.task.clone(),
                run: lease.run.clone(),
                lineage: lease.lineage.clone(),
                epoch: lease.epoch,
            },
        }
    }

    fn shown(lease: &Lease, route: Option<(&str, bool)>) -> ActiveClaim {
        ActiveClaim {
            task: lease.task.clone(),
            agent: lease.agent.clone(),
            run: lease.run.clone(),
            last_event_at: None,
            peer: route.map(|(key, acknowledged)| PeerRoute {
                alias: "peer".into(),
                execution_key: key.into(),
                acknowledged,
            }),
        }
    }

    #[tokio::test]
    async fn activity_shows_owner_and_leased_task_the_same_claims() {
        let project = seeded();
        let [bound, here, sent] = project.write(|tx| {
            let at = session(tx);
            let here = claim(tx, "task-b-local", "agent-local", "run-local");
            let sent = claim(tx, "task-c-sent", "agent-sent@peer", "run-sent");
            let bound = claim(tx, "task-a-bound", "agent-bound@peer", "run-bound");
            bind(tx, &at, &here, &local());
            send(tx, &at, &sent, "key-sent");
            send_acknowledged(tx, &at, &bound, "key-bound");
            [bound, here, sent]
        });
        let expected = vec![
            shown(&bound, Some(("key-bound", true))),
            shown(&here, None),
            shown(&sent, Some(("key-sent", false))),
        ];
        assert_eq!(project.claims(owner()).await.expect("owner"), expected);
        for lease in [&bound, &here, &sent] {
            assert_eq!(
                project.claims(holder_of(lease)).await.expect("holder"),
                expected,
                "{}",
                lease.task
            );
        }
        // The lookup by key stays the owner's alone.
        let (snapshot, _) = project
            .storage
            .read_with_activity(holder_of(&here))
            .await
            .expect("holder");
        let refused = snapshot.read_peer_reservation("peer", "key-sent").await;
        assert!(
            matches!(refused, Err(StoreError::StaleEpoch)),
            "{refused:?}"
        );
        drop(snapshot);
        let (snapshot, _) = project
            .storage
            .read_with_activity(owner())
            .await
            .expect("owner");
        let found = snapshot
            .read_peer_reservation("peer", "key-sent")
            .await
            .expect("lookup")
            .expect("the row the holder was refused exists");
        assert_eq!(found.state, PeerReservationState::Uncertain);
        drop(snapshot);
        project.storage.close().await.expect("close");
    }

    #[tokio::test]
    async fn activity_refuses_a_worker_and_a_task_without_its_live_lease() {
        let project = seeded();
        let held = project.write(|tx| claim(tx, "task", "agent", "run"));
        assert_eq!(
            project.claims(holder_of(&held)).await.expect("held").len(),
            1
        );

        let mut wrong = vec![Caller {
            project: "p".into(),
            principal: Principal::Worker {
                identity: "synthetic".into(),
            },
        }];
        for change in 0..4 {
            let mut lease = held.clone();
            match change {
                0 => lease.task = "another-task".into(),
                1 => lease.run = "another-run".into(),
                2 => lease.lineage = "another-lineage".into(),
                _ => lease.epoch += 1,
            }
            wrong.push(holder_of(&lease));
        }
        for caller in wrong {
            let refused = project.claims(caller.clone()).await;
            assert!(
                matches!(refused, Err(StoreError::StaleEpoch)),
                "{caller:?}: {refused:?}"
            );
        }

        project.write(|tx| {
            leases::release_lease(tx, &owner(), "task", &held.lineage, held.epoch).expect("release")
        });
        let refused = project.claims(holder_of(&held)).await;
        assert!(
            matches!(refused, Err(StoreError::StaleEpoch)),
            "{refused:?}"
        );
        assert!(project.claims(owner()).await.expect("owner").is_empty());
        project.storage.close().await.expect("close");
    }

    #[tokio::test]
    async fn activity_keeps_the_route_after_renewal() {
        let project = seeded();
        let (unanswered, answered) = project.write(|tx| {
            let at = session(tx);
            let unanswered = claim(tx, "task-a", "agent-a@peer", "run-a");
            let answered = claim(tx, "task-b", "agent-b@peer", "run-b");
            send(tx, &at, &unanswered, "key-a");
            send_acknowledged(tx, &at, &answered, "key-b");
            (unanswered, answered)
        });
        project.write(|tx| {
            for lease in [&unanswered, &answered] {
                let renewed = leases::renew_lease(
                    tx,
                    &owner(),
                    &lease.task,
                    &lease.lineage,
                    lease.epoch,
                    GRANTED + 60_000,
                )
                .expect("renewal");
                // The stored associations still hold the first deadline.
                assert_ne!(renewed.expires_at, lease.expires_at);
            }
        });
        assert_eq!(
            project.claims(owner()).await.expect("owner"),
            vec![
                shown(&unanswered, Some(("key-a", false))),
                shown(&answered, Some(("key-b", true))),
            ]
        );
        project.storage.close().await.expect("close");
    }

    #[tokio::test]
    async fn activity_does_not_give_a_replacement_claim_the_old_route() {
        for old in ["uncertain", "bound", "closed"] {
            let project = seeded();
            let next = project.write(|tx| {
                let at = session(tx);
                let first = claim(tx, "task", "agent@peer", "run-first");
                match old {
                    "uncertain" => {
                        send(tx, &at, &first, "key-first");
                    }
                    "bound" => {
                        send_acknowledged(tx, &at, &first, "key-first");
                    }
                    _ => {
                        let sent = send(tx, &at, &first, "key-first");
                        retire(tx, &sent, "closed");
                    }
                }
                leases::release_lease(tx, &owner(), "task", &first.lineage, first.epoch)
                    .expect("release");
                claim(tx, "task", "agent@peer", "run-next")
            });
            assert_eq!(
                project.claims(owner()).await.expect("owner"),
                vec![shown(&next, None)],
                "{old}"
            );
            assert_eq!(
                project.claims(holder_of(&next)).await.expect("holder"),
                vec![shown(&next, None)],
                "{old}"
            );
            project.storage.close().await.expect("close");
        }
    }

    /// One way the rows of a live claim can contradict each other.
    #[derive(Debug, Clone, Copy)]
    enum Damage {
        Agent,
        Run,
        Epoch,
        Closed,
        UnknownState,
        SessionLineage,
        BoundWithoutBinding,
        BindingBeforeBound,
        OtherController,
    }

    impl Damage {
        const ALL: [Self; 9] = [
            Self::Agent,
            Self::Run,
            Self::Epoch,
            Self::Closed,
            Self::UnknownState,
            Self::SessionLineage,
            Self::BoundWithoutBinding,
            Self::BindingBeforeBound,
            Self::OtherController,
        ];

        /// Seeds a sound claim of the kind this damage needs.
        fn seed(self, tx: &Transaction<'_>) -> Lease {
            let at = session(tx);
            let lease = claim(tx, "task", "agent@peer", "run");
            match self {
                Self::BoundWithoutBinding | Self::OtherController => {
                    send_acknowledged(tx, &at, &lease, "key");
                }
                _ => {
                    send(tx, &at, &lease, "key");
                }
            }
            lease
        }

        fn apply(self, tx: &Transaction<'_>, lease: &Lease) {
            let changed = match self {
                Self::Agent => tx.execute("UPDATE peer_reservations SET agent_id='other'", []),
                Self::Run => tx.execute("UPDATE peer_reservations SET run_id='other'", []),
                Self::Epoch => tx.execute("UPDATE peer_reservations SET epoch=epoch+1", []),
                Self::Closed => tx.execute("UPDATE peer_reservations SET state='closed'", []),
                Self::UnknownState => {
                    tx.execute_batch("PRAGMA ignore_check_constraints=ON")
                        .expect("the check is switched off on this connection");
                    tx.execute("UPDATE peer_reservations SET state='lost'", [])
                }
                Self::SessionLineage => {
                    tx.execute("UPDATE restart_sessions SET lineage='other'", [])
                }
                Self::BoundWithoutBinding => tx.execute("DELETE FROM restart_bindings", []),
                Self::BindingBeforeBound => {
                    let at = leases::restart::current_session(tx)
                        .expect("session read")
                        .expect("the seeded session");
                    bind(tx, &at, lease, &local());
                    Ok(1)
                }
                Self::OtherController => {
                    tx.execute("UPDATE peer_reservations SET controller_id='changed'", [])
                }
            };
            assert_eq!(changed.expect("the damage is written"), 1, "{self:?}");
        }
    }

    #[tokio::test]
    async fn activity_refuses_a_contradictory_association() {
        for damage in Damage::ALL {
            let project = seeded();
            let lease = project.write(|tx| damage.seed(tx));
            assert_eq!(
                project.claims(owner()).await.expect("sound before").len(),
                1,
                "{damage:?}"
            );
            project.write(|tx| damage.apply(tx, &lease));

            let cause = project.write(|tx| reservation::displayed(tx, &owner(), &lease));
            assert!(
                matches!(&cause, Err(leases::LeaseError::Corrupt(detail)) if detail.contains("reservation")),
                "{damage:?}: {cause:?}"
            );
            for caller in [owner(), holder_of(&lease)] {
                let refused = project.claims(caller).await;
                assert!(
                    matches!(refused, Err(StoreError::Backend(_))),
                    "{damage:?}: {refused:?}"
                );
            }
            // A contradictory row does not latch the storage.
            let other = Caller {
                project: "q".into(),
                principal: owner().principal,
            };
            assert!(
                project
                    .claims(other)
                    .await
                    .expect("another project")
                    .is_empty(),
                "{damage:?}"
            );
            project.storage.close().await.expect("close");
        }
    }

    #[tokio::test]
    async fn activity_reads_a_local_agent_whose_suffix_is_no_alias() {
        let project = seeded();
        let lease = project.write(|tx| claim(tx, "task", "me@Home", "run"));
        for caller in [owner(), holder_of(&lease)] {
            assert_eq!(
                project.claims(caller).await.expect("admitted"),
                vec![shown(&lease, None)]
            );
        }
        project.storage.close().await.expect("close");
    }

    #[tokio::test]
    async fn activity_finds_an_association_the_agent_id_does_not_name() {
        let project = seeded();
        let lease = project.write(|tx| {
            let at = session(tx);
            let lease = claim(tx, "task", "plain-agent", "run");
            send(tx, &at, &lease, "key");
            lease
        });
        assert_eq!(
            project.claims(owner()).await.expect("owner"),
            vec![shown(&lease, Some(("key", false)))]
        );
        project.storage.close().await.expect("close");
    }

    /// Claims from before the reservation table hold a binding only.
    #[tokio::test]
    async fn activity_reads_a_peer_binding_without_a_reservation() {
        let project = seeded();
        let (current, legacy) = project.write(|tx| {
            let at = session(tx);
            let current = claim(tx, "task-a", "agent-a@peer", "run-a");
            let legacy = claim(tx, "task-b", "agent-b@peer", "run-b");
            bind(tx, &at, &current, &acknowledgement("key-a"));
            bind(
                tx,
                &at,
                &legacy,
                &ExecutionIdentity::Peer {
                    alias: "peer".into(),
                    execution_key: "key-b".into(),
                    session: "old-session".into(),
                },
            );
            (current, legacy)
        });
        assert_eq!(
            project.claims(owner()).await.expect("owner"),
            vec![
                shown(&current, Some(("key-a", true))),
                shown(&legacy, Some(("key-b", true))),
            ]
        );
        project.storage.close().await.expect("close");
    }

    #[tokio::test]
    async fn activity_takes_the_last_event_by_sequence_without_its_payload() {
        let project = seeded();
        let [several, none, zero] = project.write(|tx| {
            let several = claim(tx, "task-a", "agent-a", "run-a");
            let none = claim(tx, "task-b", "agent-b", "run-b");
            let zero = claim(tx, "task-c", "agent-c", "run-c");
            // Payloads that no reader of events would accept.
            tx.execute(
                "INSERT INTO run_events(project_id,run_id,seq,at,type,payload) VALUES\
                 ('p','run-a',1,9000,'synthetic','not json'),\
                 ('p','run-a',2,5000,'synthetic','not json'),\
                 ('p','run-c',1,0,'synthetic','not json'),\
                 ('q','run-b',1,7000,'synthetic','not json')",
                [],
            )
            .expect("synthetic events");
            [several, none, zero]
        });
        let at = |lease: &Lease, last_event_at| ActiveClaim {
            last_event_at,
            ..shown(lease, None)
        };
        assert_eq!(
            project.claims(owner()).await.expect("owner"),
            vec![
                at(&several, Some(5000)),
                at(&none, None),
                at(&zero, Some(0))
            ]
        );
        project.storage.close().await.expect("close");
    }

    #[tokio::test]
    async fn activity_and_its_snapshot_are_one_commit() {
        let project = seeded();
        let lease = project.write(|tx| claim(tx, "task", "agent", "run"));
        let (snapshot, claims) = project
            .storage
            .read_with_activity(owner())
            .await
            .expect("owner");
        project.write(|tx| {
            leases::release_lease(tx, &owner(), "task", &lease.lineage, lease.epoch)
                .expect("release")
        });
        assert_eq!(claims, vec![shown(&lease, None)]);
        assert_eq!(
            snapshot.read_leases().await.expect("the pinned view"),
            vec![lease]
        );
        drop(snapshot);
        assert!(project.claims(owner()).await.expect("later").is_empty());
        project.storage.close().await.expect("close");
    }
}
