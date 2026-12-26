//! The one read the inactive protocol 3 `run.timings` reply uses.

use super::*;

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
}
