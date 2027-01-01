//! Reservation mutations share the existing writer, finish path and authority.
use super::super::leases::{reservation as sql, restart as bindings};
use super::*;
use orch_core::store::UnitOfWork;
use orch_core::store::finish::{FinishOutcome, FinishWrite, RunFinish};
use orch_core::store::leases::LeaseWrite;
use orch_core::store::leases::restart::*;

impl SqliteStorage {
    /// Every run the store ties to this registry alias in the caller's
    /// project, open or closed, from one snapshot. See [`sql::alias_runs`].
    pub async fn peer_alias_runs(
        &self,
        caller: Caller,
        alias: String,
    ) -> store::Result<Vec<AliasRun>> {
        if !matches!(caller.principal, store::Principal::Owner { .. }) {
            return Err(StoreError::Unrepresentable);
        }
        self.snapshot(caller)
            .await?
            .call(move |view| {
                let result = sql::alias_runs(view.tx, view.caller, &alias).map_err(Into::into);
                view.observed(result)
            })
            .await
    }
}

fn live(unit: &Unit<'_, '_>, r: &PeerReservation) -> store::Result<()> {
    let Some(Record {
        entity: Entity::Task(task),
        ..
    }) = unit.get(EntityKind::Task, &r.lease.task)?
    else {
        return Err(StoreError::StaleEpoch);
    };
    let Some(Record {
        entity: Entity::Run(run),
        ..
    }) = unit.get(EntityKind::Run, &r.lease.run)?
    else {
        return Err(StoreError::StaleEpoch);
    };
    if task.status != orch_domain::TaskStatus::InProgress
        || task.awaits_approval()
        || !matches!(
            run.status,
            orch_domain::RunStatus::Preparing | orch_domain::RunStatus::Running
        )
        || run.task_id != r.lease.task
        || run.agent_id != r.lease.agent
    {
        return Err(StoreError::StaleEpoch);
    }
    Ok(())
}

impl Unit<'_, '_> {
    fn reservation_atomic<T>(
        &mut self,
        operation: impl FnOnce(&mut Self) -> Result<T>,
    ) -> store::Result<T> {
        port(self.ensure_committable())?;
        let result = (|| {
            self.tx.execute_batch("SAVEPOINT orch_peer_reservation")?;
            let result = operation(self).and_then(|value| {
                self.tx.execute_batch("RELEASE orch_peer_reservation")?;
                Ok(value)
            });
            match result {
                Ok(value) => Ok(value),
                Err(error) => {
                    if let Err(cleanup) = self.tx.execute_batch(
                        "ROLLBACK TO orch_peer_reservation; RELEASE orch_peer_reservation",
                    ) {
                        super::super::writer::contain::cleanup_failed(error, cleanup);
                    }
                    Err(error)
                }
            }
        })();
        self.observed(result)
    }
}

pub(super) fn reserve(
    unit: &mut Unit<'_, '_>,
    current: &RestartSession,
    r: &PeerReservation,
) -> store::Result<ReservationOutcome> {
    super::restart::active(unit, current)?;
    if !r.valid() || r.session != current.sequence {
        return Err(StoreError::StaleEpoch);
    }
    if unit
        .observed(sql::rows(unit.tx, unit.caller).map_err(Into::into))?
        .iter()
        .any(|(old, _)| old == r)
    {
        return Ok(ReservationOutcome::Existing);
    }
    live(unit, r)?;
    unit.reservation_atomic(|u| sql::reserve(u.tx, u.caller, current, r).map_err(Into::into))
}

pub(super) fn bind(
    unit: &mut Unit<'_, '_>,
    current: &RestartSession,
    r: &PeerReservation,
    evidence: &ExecutionIdentity,
) -> store::Result<()> {
    super::restart::active(unit, current)?;
    live(unit, r)?;
    if !sql::correlated(r, evidence) {
        return Err(StoreError::StaleEpoch);
    }
    let state = unit.observed(sql::stored(unit.tx, unit.caller, r).map_err(Into::into))?;
    if state == "bound" {
        let b = unit.observed(
            bindings::read_binding(unit.tx, unit.caller, &r.lease.task).map_err(Into::into),
        )?;
        // Exact duplicate is inert; it cannot renew or replace custody.
        if b.is_some_and(|b| {
            b.session == current.sequence
                && sql::same_attempt(&b.lease, &r.lease)
                && b.evidence == *evidence
        }) && unit
            .observed(bindings::current_session(unit.tx).map_err(Into::into))?
            .as_ref()
            == Some(current)
        {
            return Ok(());
        }
        return Err(StoreError::StaleEpoch);
    }
    if state != "uncertain" {
        return Err(StoreError::StaleEpoch);
    }
    unit.observed(sql::exact(unit.tx, unit.caller, current, r).map_err(Into::into))?;
    unit.reservation_atomic(|u| {
        super::restart::verified(
            &*u,
            current,
            None,
            &r.lease,
            evidence,
            super::restart::Proof::Live(PeerAction::Reserve),
            |u, _| {
                u.observed(
                    bindings::reserve_binding(u.tx, u.caller, current, &r.lease, evidence)
                        .map_err(Into::into),
                )?;
                u.observed(sql::retire(u.tx, u.caller, r, "bound").map_err(Into::into))
            },
        )
        .map_err(Into::into)
    })
}

/// Settle a reservation left by any session of the current lineage: a result
/// or a cancel may arrive after any number of restarts. Age is all that is
/// relaxed. Bind, renew and reattach keep their own session rules, and every
/// identity below is compared inside the closing transaction.
pub(super) fn close(
    unit: &mut Unit<'_, '_>,
    current: &RestartSession,
    r: &PeerReservation,
    finish: &RunFinish,
    now: i64,
) -> store::Result<ReservationClose> {
    super::restart::active(unit, current)?;
    if !r.valid()
        || r.lease.lineage != current.lineage
        || finish.run != r.lease.run
        || finish.lineage != r.lease.lineage
        || finish.epoch != r.lease.epoch
    {
        return Err(StoreError::StaleEpoch);
    }
    let state = unit.observed(sql::stored(unit.tx, unit.caller, r).map_err(Into::into))?;
    if state == "closed" {
        return Ok(ReservationClose::AlreadyClosed);
    }
    let binding = unit
        .observed(bindings::read_binding(unit.tx, unit.caller, &r.lease.task).map_err(Into::into))?
        .filter(|b| sql::same_attempt(&b.lease, &r.lease));
    // `bound` needs its own correlated binding. `uncertain` with a binding for
    // this attempt is a contradiction, not custody.
    match (state.as_str(), binding) {
        ("bound", Some(b)) if sql::correlated(r, &b.evidence) => {}
        ("uncertain", None) => {}
        _ => return Err(StoreError::StaleEpoch),
    }
    let lease = unit
        .get_lease(&r.lease.task)?
        .ok_or(StoreError::StaleEpoch)?;
    if !sql::same_attempt(&lease, &r.lease) {
        return Err(StoreError::StaleEpoch);
    }
    // Caller is the existing trusted supervisor, which classifies timeout,
    // cancellation or peer outcome. Discovery is never outcome evidence. A
    // cancelled Task may precede its run settlement; preserve FinishWrite's
    // revision-checked TaskFinish rather than requiring Task to remain active.
    let Some(Record {
        entity: Entity::Task(task),
        ..
    }) = unit.get(EntityKind::Task, &r.lease.task)?
    else {
        return Err(StoreError::StaleEpoch);
    };
    let Some(Record {
        entity: Entity::Run(run),
        ..
    }) = unit.get(EntityKind::Run, &r.lease.run)?
    else {
        return Err(StoreError::StaleEpoch);
    };
    if run.task_id != r.lease.task
        || run.agent_id != r.lease.agent
        || run.attempt != task.attempts
        || !matches!(
            run.status,
            orch_domain::RunStatus::Preparing | orch_domain::RunStatus::Running
        )
    {
        return Err(StoreError::StaleEpoch);
    }
    unit.reservation_atomic(|u| {
        let outcome = u.finish_run(finish, now)?;
        if !matches!(
            outcome,
            FinishOutcome::Finished(_) | FinishOutcome::ReleasedOnly { .. }
        ) {
            return Err(StoreError::StaleEpoch.into());
        }
        sql::retire(u.tx, u.caller, r, "closed").map_err(SqliteError::from)?;
        Ok(ReservationClose::Settled(Box::new(outcome)))
    })
}

pub(super) fn close_terminal(
    unit: &mut Unit<'_, '_>,
    current: &RestartSession,
    r: &PeerReservation,
    evidence: &ExecutionIdentity,
    proof: &Arc<orch_core::remote::RemoteOutcome>,
    finish: &RunFinish,
    now: i64,
) -> store::Result<ReservationClose> {
    super::restart::verified_origin(
        unit,
        current,
        None,
        &r.lease,
        evidence,
        super::restart::Proof::Terminal(proof),
        |unit, task_status, original_submission| {
            if !sql::correlated(r, evidence) {
                return Err(StoreError::StaleEpoch);
            }
            let row = unit.observed(sql::stored(unit.tx, unit.caller, r).map_err(Into::into))?;
            // For a first terminal observation the proof itself must tie the
            // result to this process's own original Submit. A challenge from
            // a rehydrated binding may close only the already-bound attempt.
            if row == "uncertain" && (!original_submission || r.session != current.sequence) {
                return Err(StoreError::StaleEpoch);
            }
            if row == "bound" {
                let binding = unit.observed(
                    bindings::read_binding(unit.tx, unit.caller, &r.lease.task).map_err(Into::into),
                )?;
                // `close` checks the attempt and correlation of this binding.
                if !binding.is_some_and(|b| b.evidence == *evidence) {
                    return Err(StoreError::StaleEpoch);
                }
            }
            if proof.finish_fields(finish.outcome.finished_at.clone())
                != (finish.outcome.clone(), finish.result.clone())
            {
                return Err(StoreError::StaleEpoch);
            }
            if proof.requires_review() {
                use orch_domain::TaskStatus;
                let expected = if task_status == TaskStatus::InProgress {
                    TaskStatus::Review
                } else {
                    task_status
                };
                if finish.remove_workspace
                    || !finish
                        .task
                        .as_ref()
                        .is_some_and(|task| task.next.status == expected)
                {
                    return Err(StoreError::StaleEpoch);
                }
            }
            close(unit, current, r, finish, now)
        },
    )
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::data_dir::{DataDir, Holder, LockKind};
    use orch_core::remote::RemoteOutcome;
    use orch_core::store::finish::{TaskFinish, TotalsDelta};
    use orch_core::store::leases::ClaimedRunOutcome;
    use orch_core::store::{Lane, Principal, StorageExt};

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Route {
        /// The worker's terminal answer.
        Result,
        /// An owner cancel or the unsent job.
        Cancel,
    }
    const ROUTES: [Route; 2] = [Route::Result, Route::Cancel];

    fn owner() -> Caller {
        Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    fn evidence() -> ExecutionIdentity {
        ExecutionIdentity::PeerV2 {
            controller_id: "controller-original".into(),
            alias: "worker-alias".into(),
            execution_key: "original/key".into(),
            worker_task_id: "tsk_mirror".into(),
            session: format!("worker-original:{}", "n".repeat(32)),
        }
    }

    fn outcome() -> RemoteOutcome {
        RemoteOutcome::Cancelled {
            reason: "synthetic end".into(),
        }
    }

    fn transition(
        session: &RestartSession,
        r: &PeerReservation,
        action: PeerAction,
    ) -> PeerTransition {
        PeerTransition {
            project: "p".into(),
            current: session.clone(),
            prior: None,
            lease: r.lease.clone(),
            evidence: evidence(),
            action,
        }
    }

    const STORED_CASES: [&str; 13] = [
        "binding missing",
        "binding of another attempt",
        "foreign binding",
        "uncertain with a binding",
        "controller",
        "alias",
        "key",
        "lease run",
        "lease agent",
        "lease epoch",
        "lease lineage",
        "run agent",
        "lease absent",
    ];

    /// Change the one stored field a V22 case names.
    fn change(db: &rusqlite::Connection, case: &str) -> usize {
        match case {
            "binding missing" => db.execute(
                "UPDATE restart_bindings SET task_id='gone'",
                [],
            ),
            "binding of another attempt" => db.execute(
                "UPDATE restart_bindings SET epoch=epoch+1",
                [],
            ),
            "foreign binding" => db.execute(
                "UPDATE restart_bindings SET evidence=replace(evidence,'original/key','another/key')",
                [],
            ),
            "uncertain with a binding" => db.execute(
                "UPDATE peer_reservations SET state='uncertain'",
                [],
            ),
            "controller" => db.execute(
                "UPDATE peer_reservations SET controller_id='another'",
                [],
            ),
            "alias" => db.execute(
                "UPDATE peer_reservations SET alias='another'",
                [],
            ),
            "key" => db.execute(
                "UPDATE peer_reservations SET execution_key='another/key'",
                [],
            ),
            "lease run" => db.execute(
                "UPDATE leases SET run_id='another'",
                [],
            ),
            "lease agent" => db.execute(
                "UPDATE leases SET agent_id='another'",
                [],
            ),
            "lease epoch" => db.execute(
                "UPDATE leases SET epoch=epoch+1",
                [],
            ),
            "lease lineage" => db.execute(
                "UPDATE leases SET lineage=lineage||'x'",
                [],
            ),
            "run agent" => db.execute(
                "UPDATE runs SET agent_id='another'",
                [],
            ),
            "lease absent" => db.execute(
                "UPDATE leases SET task_id='gone'",
                [],
            ),
            _ => panic!("unknown case {case}"),
        }
        .expect(case)
    }

    fn open(data: DataDir) -> SqliteStorage {
        SqliteStorage::open(
            Arc::new(data),
            super::super::tests::without_admission_expiry(),
        )
        .expect("open synthetic storage")
    }

    async fn begin(storage: &SqliteStorage) -> RestartSession {
        storage
            .transaction(owner(), Lane::Entities, |u| u.begin_restart_session())
            .await
            .expect("begin a controller session")
    }

    struct Peer {
        authority: Box<dyn PeerAuthority>,
        link: Box<dyn PeerLink>,
    }

    fn peer(storage: &SqliteStorage) -> Peer {
        let data = storage.synthetic_data().expect("held synthetic data");
        let authority = storage
            .install_peer_authority(&data)
            .expect("install authority once");
        let link = authority.link("worker-alias").expect("link the alias");
        Peer { authority, link }
    }

    struct Fixture {
        temp: tempfile::TempDir,
        storage: SqliteStorage,
        /// The session that claimed the run.
        first: RestartSession,
        session: RestartSession,
        r: PeerReservation,
        finish: RunFinish,
    }

    impl Fixture {
        /// A claimed run with its `uncertain` reservation, in the first session.
        async fn reserved() -> Self {
            let (temp, data) = crate::sqlite::test_data();
            let storage = open(data);
            let session = begin(&storage).await;
            let (lease, task) = storage
                .transaction(owner(), Lane::Entities, |u| {
                    let mut task = orch_core::test_support::make_task();
                    task.id = "t".into();
                    task.status = orch_domain::TaskStatus::InProgress;
                    task.attempts = 1;
                    let task = u.create(Entity::Task(Box::new(task)))?;
                    let mut run = orch_core::test_support::make_run();
                    run.id = "r".into();
                    run.task_id = "t".into();
                    run.agent_id = "a".into();
                    let ClaimedRunOutcome::Granted { lease, .. } =
                        u.allocate_claimed_run(run, 0)?
                    else {
                        panic!("synthetic claim is held")
                    };
                    Ok((lease, task))
                })
                .await
                .expect("claim the synthetic run");
            let r = PeerReservation {
                lease: lease.clone(),
                session: session.sequence,
                controller_id: "controller-original".into(),
                alias: "worker-alias".into(),
                execution_key: "original/key".into(),
            };
            let (s, copy) = (session.clone(), r.clone());
            storage
                .transaction(owner(), Lane::Entities, move |u| u.reserve_peer(&s, &copy))
                .await
                .expect("reserve the synthetic peer");
            let Entity::Task(mut next) = task.entity else {
                panic!("synthetic task")
            };
            next.status = orch_domain::TaskStatus::Cancelled;
            let (outcome, result) = outcome().finish_fields("2026-11-30T00:00:00Z".into());
            let finish = RunFinish {
                run: lease.run,
                lineage: lease.lineage,
                epoch: lease.epoch,
                outcome,
                usage: Default::default(),
                result,
                task: Some(TaskFinish {
                    next: *next,
                    expected: task.revision,
                }),
                agent: None,
                retry: None,
                totals: TotalsDelta {
                    runs: 1,
                    ..Default::default()
                },
                remove_workspace: true,
            };
            Self {
                temp,
                storage,
                first: session.clone(),
                session,
                r,
                finish,
            }
        }

        async fn bound() -> (Self, Peer) {
            let f = Self::reserved().await;
            let peer = peer(&f.storage);
            f.confirm_reserve(&peer);
            f.bind().await.expect("bind the synthetic peer");
            (f, peer)
        }

        /// A bound run one controller replacement later, linked again.
        async fn restarted() -> (Self, Peer) {
            let (f, first) = Self::bound().await;
            drop(first);
            let f = f.restart().await;
            let peer = peer(&f.storage);
            (f, peer)
        }

        fn confirm_reserve(&self, peer: &Peer) {
            peer.link
                .challenge(transition(&self.session, &self.r, PeerAction::Reserve))
                .expect("challenge")
                .confirm()
                .expect("confirm");
        }

        async fn bind(&self) -> store::Result<()> {
            let (s, r) = (self.session.clone(), self.r.clone());
            self.storage
                .transaction(owner(), Lane::Entities, move |u| {
                    u.bind_peer(&s, &r, &evidence())
                })
                .await
        }

        /// Replace the controller process: same data, one session later.
        async fn restart(mut self) -> Self {
            self.storage.close().await.expect("close");
            drop(self.storage);
            let data = DataDir::acquire(
                &self.temp.path().join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "synthetic".into(),
                },
            )
            .expect("reacquire synthetic data");
            self.storage = open(data);
            self.session = begin(&self.storage).await;
            self
        }

        /// One closing transaction. The result route confirms a new Terminal
        /// proof for the authentic tuple; what it presents may differ.
        async fn close(
            &self,
            peer: &Peer,
            route: Route,
            caller: Caller,
            session: RestartSession,
            r: PeerReservation,
        ) -> store::Result<ReservationClose> {
            let finish = self.finish.clone();
            let proof = (route == Route::Result).then(|| {
                peer.link
                    .challenge(transition(&self.session, &self.r, PeerAction::Terminal))
                    .expect("challenge")
                    .confirm_terminal(outcome())
                    .expect("confirm")
            });
            self.storage
                .transaction(caller, Lane::Entities, move |u| match &proof {
                    Some(proof) => {
                        u.close_peer_terminal(&session, &r, &evidence(), proof, &finish, 1)
                    }
                    None => u.close_peer(&session, &r, &finish, 1),
                })
                .await
        }

        async fn close_exact(&self, peer: &Peer, route: Route) -> store::Result<ReservationClose> {
            self.close(peer, route, owner(), self.session.clone(), self.r.clone())
                .await
        }

        /// Move the task to another attempt through the storage, and revise the
        /// finish to match, so that only the attempt comparison can refuse it.
        async fn set_attempts(&mut self, attempts: u32) {
            let task = self
                .storage
                .transaction(owner(), Lane::Entities, move |u| {
                    let old = u
                        .get(EntityKind::Task, "t")?
                        .ok_or(StoreError::StaleEpoch)?;
                    let Entity::Task(mut task) = old.entity else {
                        panic!("synthetic task")
                    };
                    task.attempts = attempts;
                    u.update(Entity::Task(task), old.revision)
                })
                .await
                .expect("write the changed attempt");
            let Entity::Task(mut next) = task.entity else {
                panic!("synthetic task")
            };
            next.status = orch_domain::TaskStatus::Cancelled;
            self.finish.task = Some(TaskFinish {
                next: *next,
                expected: task.revision,
            });
        }

        fn db(&self) -> rusqlite::Connection {
            let data = self.storage.synthetic_data().expect("held synthetic data");
            rusqlite::Connection::open(data.database_path()).expect("open the database")
        }

        fn dump(&self) -> Vec<(String, Vec<String>)> {
            let conn = self.db();
            let names = conn
                .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
                .and_then(|mut q| {
                    q.query_map([], |r| r.get::<_, String>(0))?
                        .collect::<rusqlite::Result<Vec<_>>>()
                })
                .expect("list tables");
            names
                .into_iter()
                .map(|name| {
                    let sql = format!("SELECT * FROM \"{name}\"");
                    let mut q = conn.prepare(&sql).expect("read a table");
                    let n = q.column_count();
                    let mut rows = q
                        .query_map([], |r| {
                            (0..n)
                                .map(|i| r.get::<_, rusqlite::types::Value>(i))
                                .collect::<rusqlite::Result<Vec<_>>>()
                                .map(|row| format!("{row:?}"))
                        })
                        .and_then(|rows| rows.collect::<rusqlite::Result<Vec<_>>>())
                        .expect("read rows");
                    rows.sort();
                    (name, rows)
                })
                .collect()
        }
    }

    #[tokio::test]
    async fn v21_bound_rows_close_once_after_one_two_and_three_restarts() {
        for restarts in 1..=3 {
            for route in ROUTES {
                let (mut f, first) = Fixture::bound().await;
                drop(first);
                for _ in 0..restarts {
                    f = f.restart().await;
                }
                let peer = peer(&f.storage);
                let before = f.dump();
                assert!(
                    matches!(
                        f.close_exact(&peer, route).await,
                        Ok(ReservationClose::Settled(_))
                    ),
                    "{route:?} after {restarts} restarts"
                );
                let closed = f.dump();
                assert_ne!(closed, before);
                // A closed row has no unfinished run for a second Terminal proof.
                match f.close_exact(&peer, route).await {
                    Ok(ReservationClose::AlreadyClosed) if route == Route::Cancel => {}
                    Err(StoreError::StaleEpoch) if route == Route::Result => {}
                    other => panic!("{route:?} closed twice: {other:?}"),
                }
                assert_eq!(f.dump(), closed);
                assert!(peer.authority.link("worker-alias").is_ok());
            }
        }
    }

    #[tokio::test]
    async fn v22_each_changed_field_refuses_without_effects_on_both_routes() {
        // One stored field changed per case, each on its own claim: a row the
        // storage itself cannot read latches it.
        for route in ROUTES {
            for name in STORED_CASES {
                let (f, peer) = Fixture::restarted().await;
                assert_eq!(change(&f.db(), name), 1, "{name}");
                let changed = f.dump();
                let answer = f.close_exact(&peer, route).await;
                match answer {
                    Err(StoreError::StaleEpoch) if name != "run agent" => {}
                    // A run under another agent than its claim is damage: the
                    // storage refuses to read it and stops writing.
                    Err(StoreError::Backend(_)) if name == "run agent" => {}
                    other => panic!("{route:?} {name}: {other:?}"),
                }
                assert_eq!(f.dump(), changed, "{route:?} wrote despite {name}");
            }
            let (mut f, peer) = Fixture::restarted().await;
            let old = f.first.clone();
            f.set_attempts(2).await;
            let changed = f.dump();
            assert!(
                matches!(
                    f.close_exact(&peer, route).await,
                    Err(StoreError::StaleEpoch)
                ),
                "{route:?} accepted another attempt"
            );
            assert_eq!(f.dump(), changed, "{route:?} wrote despite the attempt");
            f.set_attempts(1).await;
            let before = f.dump();
            for field in 0..8 {
                let mut r = f.r.clone();
                match field {
                    0 => r.controller_id.push('x'),
                    1 => r.alias.push('x'),
                    2 => r.execution_key.push('x'),
                    3 => r.lease.run.push('x'),
                    4 => r.lease.agent.push('x'),
                    5 => r.lease.epoch += 1,
                    6 => r.lease.lineage.push('x'),
                    _ => r.session += 1,
                }
                assert!(
                    matches!(
                        f.close(&peer, route, owner(), f.session.clone(), r).await,
                        Err(StoreError::StaleEpoch)
                    ),
                    "{route:?} presented field {field}"
                );
                assert_eq!(f.dump(), before);
            }
            let mut worker = owner();
            worker.principal = Principal::Worker {
                identity: "synthetic".into(),
            };
            assert!(
                f.close(&peer, route, worker, f.session.clone(), f.r.clone())
                    .await
                    .is_err()
            );
            assert_eq!(f.dump(), before, "{route:?} caller");
            assert!(
                matches!(
                    f.close(&peer, route, owner(), old, f.r.clone()).await,
                    Err(StoreError::StaleEpoch)
                ),
                "{route:?} session"
            );
            assert_eq!(f.dump(), before, "{route:?} session");
            // Control: the unchanged tuple closes, and the dump sees the write.
            assert!(matches!(
                f.close_exact(&peer, route).await,
                Ok(ReservationClose::Settled(_))
            ));
            assert_ne!(f.dump(), before);
        }
    }

    #[tokio::test]
    async fn v22_uncertain_rows_have_a_cancel_route_and_no_result_route() {
        let f = Fixture::reserved().await;
        let f = f.restart().await.restart().await;
        let peer = peer(&f.storage);
        let before = f.dump();
        assert!(matches!(
            f.close_exact(&peer, Route::Result).await,
            Err(StoreError::StaleEpoch)
        ));
        assert_eq!(f.dump(), before);
        assert!(matches!(
            f.close_exact(&peer, Route::Cancel).await,
            Ok(ReservationClose::Settled(_))
        ));
        assert_ne!(f.dump(), before);
    }

    #[tokio::test]
    async fn original_terminal_refuses_changed_attempt_lease_or_controller_session() {
        for mismatch in ["attempt", "lease epoch", "controller session"] {
            let mut f = Fixture::reserved().await;
            if mismatch == "attempt" {
                f.set_attempts(2).await;
            } else if mismatch == "lease epoch" {
                assert_eq!(change(&f.db(), "lease epoch"), 1);
            } else {
                f = f.restart().await;
            }
            let peer = peer(&f.storage);
            let proof = peer
                .link
                .challenge_original_terminal(transition(&f.session, &f.r, PeerAction::Terminal))
                .expect("original terminal challenge")
                .confirm_terminal(outcome())
                .expect("confirmed terminal");
            let before = f.dump();
            let (session, reservation, finish) = (f.session.clone(), f.r.clone(), f.finish.clone());
            let answer = f
                .storage
                .transaction(owner(), Lane::Entities, move |unit| {
                    unit.close_peer_terminal(
                        &session,
                        &reservation,
                        &evidence(),
                        &proof,
                        &finish,
                        1,
                    )
                })
                .await;
            assert!(
                matches!(answer, Err(StoreError::StaleEpoch)),
                "{mismatch}: {answer:?}"
            );
            assert_eq!(f.dump(), before, "{mismatch}");
        }
    }

    #[tokio::test]
    async fn v17_a_committed_cancel_leaves_no_row_to_bind() {
        let f = Fixture::reserved().await;
        let peer = peer(&f.storage);
        f.confirm_reserve(&peer);
        f.close_exact(&peer, Route::Cancel)
            .await
            .expect("cancel commits first");
        let before = f.dump();
        assert!(matches!(f.bind().await, Err(StoreError::StaleEpoch)));
        assert_eq!(f.dump(), before);
    }
}
