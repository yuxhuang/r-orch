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
        if Instant::now() >= deadline {
            return Err(backend("run selection timed out"));
        }
        let abandoned = CancellationToken::new();
        let _abandon_on_drop = abandoned.clone().drop_guard();
        let snapshot = tokio::time::timeout_at(
            tokio::time::Instant::from_std(deadline),
            self.snapshot(caller),
        )
        .await
        .map_err(|_| backend("run selection timed out"))??;
        let expired = snapshot.expired.clone();
        snapshot
            .call(move |view| {
                let mut watch = EventReadWatch {
                    expired: &expired,
                    stopping: &view.shared.stopping,
                    abandoned: &abandoned,
                };
                view.select_finished_runs(|| {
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
    }
}

impl ReadView<'_, '_> {
    fn select_finished_runs(
        &self,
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
        run_selection::finished(&sql, &REPLY_BYTES, check)
            .map_err(crate::sqlite::entity_router::native)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_domain::Run;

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
            .call(|view| view.select_finished_runs(|| Ok(())))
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
