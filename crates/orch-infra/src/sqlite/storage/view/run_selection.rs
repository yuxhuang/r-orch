use super::*;
use crate::sqlite::agent_team_run::{
    NativeError, NativeSql,
    run_selection::{self, FinishedRuns},
};

impl SqliteStorage {
    /// Internal T17 history selection. The caller supplies its deadline and
    /// must already have authorized the read for this project.
    #[allow(
        dead_code,
        reason = "T17 history is inactive until first-use admission"
    )]
    pub(in crate::sqlite) async fn select_finished_runs(
        &self,
        caller: Caller,
        deadline: Instant,
    ) -> store::Result<FinishedRuns> {
        self.select_finished_runs_with_budget(caller, deadline, REPLY_BYTES.clone())
            .await
    }

    async fn select_finished_runs_with_budget(
        &self,
        caller: Caller,
        deadline: Instant,
        budget: Arc<Semaphore>,
    ) -> store::Result<FinishedRuns> {
        let until = tokio::time::Instant::from_std(deadline);
        let timed_out = || backend("run selection timed out");
        if tokio::time::Instant::now() >= until {
            return Err(timed_out());
        }
        let shared = &self.owner.shared;
        let observed = shared.state.fatal_observations();
        let abandoned = CancellationToken::new();
        let _abandon_on_drop = abandoned.clone().drop_guard();
        let result = tokio::time::timeout_at(until, async {
            let snapshot = self.snapshot(caller).await?;
            let expired = snapshot.expired.clone();
            snapshot
                .call(move |view| {
                    let mut watch = EventReadWatch {
                        expired: &expired,
                        stopping: &view.shared.stopping,
                        abandoned: &abandoned,
                    };
                    view.select_finished_runs(&budget, || {
                        if !array::Watch::keep_going(&mut watch) {
                            Err(backend("run selection stopped").into())
                        } else if Instant::now() >= deadline {
                            Err(backend("run selection timed out").into())
                        } else {
                            Ok(())
                        }
                    })
                })
                .await
        })
        .await;
        // The caller can time out or resume after the worker posted its answer.
        // Keep the admission baseline until this last delivery check.
        let result = result.map_err(|_| timed_out()).and_then(|result| {
            let runs = result?;
            if tokio::time::Instant::now() >= until {
                return Err(timed_out());
            }
            Ok(runs)
        });
        port(shared.refuse_fresh_fatal(observed))?;
        result
    }
}

impl ReadView<'_, '_> {
    fn select_finished_runs(
        &self,
        budget: &Arc<Semaphore>,
        mut check: impl FnMut() -> std::result::Result<(), NativeError>,
    ) -> Result<FinishedRuns> {
        check().map_err(crate::sqlite::entity_router::native)?;
        let project = &self.caller.project;
        TaskSql {
            tx: self.tx,
            project,
            state: self.shared.state.clone(),
            source: FailureSource::Reader,
            disk: &self.shared.disk,
        }
        .ensure_visible()?;
        let sql = NativeSql::new(self.tx, &self.shared.disk, project, 0);
        run_selection::finished(&sql, budget, check).map_err(crate::sqlite::entity_router::native)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_domain::Run;

    #[tokio::test]
    async fn run_selection_times_out_after_pin_and_recovers_reader_and_budget() {
        use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

        let (_temp, data) = crate::sqlite::test_data();
        let (entered, scanning) = oneshot::channel();
        let entered = Arc::new(Mutex::new(Some(entered)));
        let (release, released) = mpsc::sync_channel(1);
        let released = Arc::new(Mutex::new(released));
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                read_connections: 1,
                unbounded_read_admission: true,
                reader_setup: Some(Box::new(move |connection| {
                    let entered = entered.clone();
                    let released = released.clone();
                    connection
                        .authorizer(Some(move |ctx: AuthContext<'_>| {
                            if matches!(
                                ctx.action,
                                AuthAction::Read {
                                    table_name: "runs",
                                    ..
                                }
                            ) && let Some(entered) = entered.lock().unwrap().take()
                            {
                                let _ = entered.send(());
                                // Liveness bound only. Keep the reader in SQLite until released.
                                let _ = released.lock().unwrap().recv_timeout(TEST_WAIT);
                            }
                            Authorization::Allow
                        }))
                        .unwrap();
                })),
                ..StorageOptions::default()
            },
        )
        .unwrap();
        let caller = Caller {
            project: "p".into(),
            principal: store::Principal::Owner {
                identity: "synthetic".into(),
            },
        };
        let capacity = REPLY_WORKSPACE as usize + 16_384;
        let budget = Arc::new(Semaphore::new(capacity));
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut selection = Box::pin(storage.select_finished_runs_with_budget(
            caller.clone(),
            deadline,
            budget.clone(),
        ));
        // Drive admission and queue the real selection on the pinned reader.
        await_test_result(&storage, "Run scan to enter SQLite", async {
            tokio::select! {
                entered = scanning => entered.unwrap(),
                result = &mut selection => panic!("selection finished before the stall: {result:?}"),
            }
        })
        .await;
        assert!(budget.available_permits() <= capacity - REPLY_WORKSPACE as usize);

        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(61)).await;
        let outcome = futures::poll!(selection.as_mut());
        drop(selection);
        tokio::time::resume();
        let permits_while_stalled = budget.available_permits();
        release.send(()).unwrap();
        assert!(matches!(
            outcome,
            std::task::Poll::Ready(Err(error)) if error.to_string().contains("run selection timed out")
        ));
        assert!(permits_while_stalled <= capacity - REPLY_WORKSPACE as usize);

        // Resuming Tokio's clock retains the elapsed virtual time.
        let recovery_deadline = tokio::time::Instant::now().into_std() + TEST_WAIT;
        let recovered = await_test_result(
            &storage,
            "selection on the recovered reader",
            storage.select_finished_runs_with_budget(caller, recovery_deadline, budget.clone()),
        )
        .await
        .unwrap();
        assert!(recovered.runs().is_empty());
        assert_eq!(
            budget.available_permits(),
            capacity - REPLY_WORKSPACE as usize
        );
        drop(recovered);
        assert_eq!(budget.available_permits(), capacity);
        assert!(storage.failure_state().failure().is_none());
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn run_selection_pins_one_view_releases_the_reader_and_latches_late_damage() {
        let (_temp, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let options = StorageOptions {
            read_connections: 1,
            unbounded_read_admission: true,
            ..StorageOptions::default()
        };
        let storage = SqliteStorage::open(data.clone(), options).unwrap();
        let caller = Caller {
            project: "p".into(),
            principal: store::Principal::Owner {
                identity: "synthetic".into(),
            },
        };
        let deadline = || Instant::now() + Duration::from_secs(30);
        let writer = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        let write = |writer: &rusqlite::Connection, id: &str| {
            let row: Run = serde_json::from_value(serde_json::json!({
                "id": id, "task_id": "t", "agent_id": "a", "status": "succeeded",
                "started_at": "opaque", "attempt": 1, "workspace_path": "/synthetic", "prompt": ""
            }))
            .unwrap();
            let tx = writer.unchecked_transaction().unwrap();
            NativeSql::new(&tx, &storage.owner.shared.disk, "p", 0)
                .create(Entity::Run(Box::new(row)))
                .unwrap();
            tx.commit().unwrap();
        };

        write(&writer, "a");
        let snapshot = storage.snapshot(caller.clone()).await.unwrap();
        write(&writer, "z");
        let pinned = snapshot
            .call(|view| view.select_finished_runs(&REPLY_BYTES, || Ok(())))
            .await
            .unwrap();
        assert_eq!(pinned.runs().len(), 1);
        assert_eq!(pinned.runs()[0].fields().0, "a");
        drop(snapshot);
        let fresh = storage
            .select_finished_runs(caller.clone(), deadline())
            .await
            .unwrap();
        assert_eq!(fresh.runs().len(), 2);
        assert_eq!(fresh.runs()[1].fields().0, "z");

        let error = storage
            .select_finished_runs(caller.clone(), Instant::now())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("run selection timed out"));
        assert!(storage.failure_state().failure().is_none());

        writer
            .execute(
                "UPDATE runs SET started_at_text='drift' WHERE project_id='p' AND id='z'",
                [],
            )
            .unwrap();
        let error = storage
            .select_finished_runs(caller, deadline())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("storage_unavailable"));
        assert!(storage.failure_state().failure().is_some());

        storage.close().await.unwrap();
        assert_eq!(fresh.runs().len(), 2);
        assert_eq!(pinned.runs()[0].fields().0, "a");
    }
}
