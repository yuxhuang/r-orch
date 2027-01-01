use super::*;
use crate::orchestrator::claim_v2::{ClaimResult, RemoteClaimRequest, reserve_remote};
use orch_core::store::leases::restart::{
    ExecutionIdentity, PeerAction, PeerAuthority, PeerTransition, ReservationOutcome,
};

const ALIAS: &str = "worker";
const REMOTE: &str = "agt_executor@worker";
const CONTROLLER: &str = "synthetic-controller";

struct Peer {
    fixture: Fixture,
    link_authority: Box<dyn PeerAuthority>,
    reservation: PeerReservation,
}

impl Peer {
    async fn reserved() -> (Self, impl Future<Output = ()>) {
        Self::open(tempfile::tempdir().expect("private project"), None).await
    }

    async fn open(
        root: tempfile::TempDir,
        reservation: Option<PeerReservation>,
    ) -> (Self, impl Future<Output = ()>) {
        let data = recovery_fixture::data(&root.path().join("data"));
        let (sqlite, fault) = recovery_fixture::sqlite(&data);
        let authority = Authority::begin(sqlite.clone(), caller())
            .await
            .expect("start authority");
        let storage = authority.storage(&caller()).expect("owner storage");
        let link_authority = sqlite
            .install_peer_authority(&data)
            .expect("peer authority");
        let reservation = match reservation {
            Some(reservation) => reservation,
            None => Self::claim(storage.as_ref(), &authority).await,
        };
        let peer = Self {
            fixture: Fixture {
                cancel: Transaction::new(
                    Arc::new(authority),
                    caller(),
                    Arc::new(FixedClock::at(NOW)),
                ),
                storage,
                fault: Some(fault),
                _root: root,
            },
            link_authority,
            reservation,
        };
        (peer, async move {
            sqlite.close().await.expect("close the old storage")
        })
    }

    async fn claim(storage: &dyn Storage, authority: &Authority) -> PeerReservation {
        let session = authority.session.clone();
        storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let mut task = orch_core::test_support::make_task();
                task.id = TASK.into();
                task.assignee = Some(REMOTE.into());
                let task = unit.create(Entity::Task(Box::new(task)))?;
                let mut agent = orch_core::test_support::make_agent();
                agent.id = REMOTE.into();
                agent.adapter = "remote".into();
                agent.remote = Some(orch_domain::RemoteRef {
                    alias: ALIAS.into(),
                    online: true,
                });
                let ClaimResult::Reserved { lease, .. } = reserve_remote(
                    unit,
                    RemoteClaimRequest {
                        task_id: TASK.into(),
                        task_revision: task.revision,
                        agent_id: REMOTE.into(),
                        run_id: RUN.into(),
                        now_ms: NOW,
                        prompt: "synthetic prompt".into(),
                        workspace_path: "remote:worker".into(),
                    },
                    &agent,
                    false,
                )?
                else {
                    panic!("the synthetic run should be claimed");
                };
                let reservation = PeerReservation {
                    lease,
                    session: session.sequence,
                    controller_id: CONTROLLER.into(),
                    alias: ALIAS.into(),
                    execution_key: RUN.into(),
                };
                assert_eq!(
                    unit.reserve_peer(&session, &reservation)?,
                    ReservationOutcome::Created
                );
                Ok(reservation)
            })
            .await
            .expect("claim and reserve the synthetic peer")
    }

    async fn running(&self) {
        let session = self.fixture.cancel.authority.session.clone();
        let reservation = self.reservation.clone();
        let evidence = ExecutionIdentity::PeerV2 {
            controller_id: CONTROLLER.into(),
            alias: ALIAS.into(),
            execution_key: RUN.into(),
            worker_task_id: "tsk_mirror".into(),
            session: format!("synthetic-worker:{}", "n".repeat(32)),
        };
        let link = self.link_authority.link(ALIAS).expect("synthetic link");
        link.challenge(PeerTransition {
            project: caller().project,
            current: session.clone(),
            prior: None,
            lease: reservation.lease.clone(),
            evidence: evidence.clone(),
            action: PeerAction::Reserve,
        })
        .expect("reserve challenge")
        .confirm()
        .expect("confirm exact binding");
        self.fixture
            .write(move |unit| {
                unit.bind_peer(&session, &reservation, &evidence)?;
                break_run(unit, |run| run.status = RunStatus::Running)
            })
            .await;
    }

    async fn restart(self, close: impl Future<Output = ()>) -> (Self, impl Future<Output = ()>) {
        let Self {
            fixture:
                Fixture {
                    cancel,
                    storage,
                    fault: _,
                    _root: root,
                },
            link_authority,
            reservation,
        } = self;
        let previous = cancel.authority.session.clone();
        drop(link_authority);
        close.await;
        drop(cancel);
        drop(storage);
        let (peer, close) = Self::open(root, Some(reservation)).await;
        let current = &peer.fixture.cancel.authority.session;
        assert_eq!(current.previous, Some(previous.sequence));
        assert_eq!(current.lineage, previous.lineage);
        (peer, close)
    }

    async fn state(&self) -> State {
        self.fixture.state_of(TASK, REMOTE, RUN).await
    }

    async fn reservation_state(&self) -> PeerReservationState {
        let record = self
            .fixture
            .view()
            .await
            .read_peer_reservation(ALIAS, RUN)
            .await
            .expect("read reservation")
            .expect("retained reservation");
        assert_eq!(record.reservation, self.reservation);
        record.state
    }

    async fn assert_closed(&self) {
        let after = self.state().await;
        assert!(matches!(&after.task.entity, Entity::Task(task)
            if task.status == TaskStatus::Cancelled && task.attempts == 1));
        let run = after.run.as_ref().expect("one attempt");
        assert!(matches!(&run.entity, Entity::Run(run)
            if run.status == RunStatus::Cancelled
                && run.attempt == 1
                && run.finished_at.is_some()
                && run.error.as_deref().is_some_and(|error| error.contains("outcome unknown"))));
        assert!(after.agent.is_none());
        assert!(after.retry.is_none());
        assert!(after.leases.is_empty());
        assert!(after.intents.is_empty());
        assert_eq!(self.reservation_state().await, PeerReservationState::Closed);
        let view = self.fixture.view().await;
        assert!(
            view.read_run_result(RUN)
                .await
                .expect("read run result")
                .is_none()
        );
        assert!(
            view.read_peer_discovery()
                .await
                .expect("read discovery")
                .is_empty()
        );
    }
}

#[tokio::test]
async fn owner_cancel_closes_the_pidless_bound_peer_across_restart() {
    let (peer, close) = Peer::reserved().await;
    peer.running().await;
    let request = peer.fixture.current().await;
    let before = peer.state().await;
    let (mut peer, close) = peer.restart(close).await;
    let current = Arc::get_mut(&mut peer.fixture.cancel.authority).expect("sole authority owner");
    let next_session = current.session.clone();
    current.session.sequence = peer.reservation.session;
    assert!(matches!(
        peer.fixture.cancel.apply(request.clone()).await,
        Err(StoreError::StaleEpoch)
    ));
    Arc::get_mut(&mut peer.fixture.cancel.authority)
        .expect("sole authority owner")
        .session = next_session;
    assert_eq!(peer.state().await, before);
    assert_eq!(peer.reservation_state().await, PeerReservationState::Bound);

    assert_eq!(
        peer.fixture
            .cancel
            .apply(request.clone())
            .await
            .expect("cancel the peer"),
        Outcome::Cancelled
    );
    peer.assert_closed().await;
    let closed = peer.state().await;
    let (peer, _close) = peer.restart(close).await;
    assert_eq!(
        peer.fixture
            .cancel
            .apply(request)
            .await
            .expect("replay cancellation"),
        Outcome::Replay
    );
    assert_eq!(peer.state().await, closed);
    peer.assert_closed().await;
}

#[tokio::test]
async fn peer_cancel_rollback_keeps_the_reservation_lease_and_request_key() {
    let (peer, _close) = Peer::reserved().await;
    let before = peer.state().await;
    let request = peer.fixture.current().await;
    recovery_fixture::roll_back_next_commit(peer.fixture.fault.as_ref().expect("commit control"));
    assert!(peer.fixture.cancel.apply(request.clone()).await.is_err());
    assert_eq!(peer.state().await, before);
    assert_eq!(
        peer.reservation_state().await,
        PeerReservationState::Uncertain
    );
    assert_eq!(peer.fixture.key(&request).await, KeyCheck::New);
    assert_eq!(
        peer.fixture
            .cancel
            .apply(request)
            .await
            .expect("cancel the same claim"),
        Outcome::Cancelled
    );
    peer.assert_closed().await;
}

#[tokio::test]
async fn pidless_peer_cancel_refuses_an_attempt_that_disagrees_with_its_task() {
    let (peer, _close) = Peer::reserved().await;
    peer.running().await;
    peer.fixture
        .write(|unit| {
            let row = unit.get(EntityKind::Task, TASK)?.expect("claimed task");
            let Entity::Task(mut task) = row.entity else {
                panic!("expected task");
            };
            task.attempts += 1;
            unit.update(Entity::Task(task), row.revision)?;
            Ok(())
        })
        .await;
    let before = peer.state().await;
    let request = peer.fixture.current().await;
    assert_eq!(
        peer.fixture
            .cancel
            .apply(request.clone())
            .await
            .expect("refuse mismatched custody"),
        Outcome::ActiveExecution
    );
    assert_eq!(peer.state().await, before);
    assert_eq!(peer.reservation_state().await, PeerReservationState::Bound);
    assert_eq!(peer.fixture.key(&request).await, KeyCheck::New);
}
