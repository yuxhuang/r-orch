use super::{Fixture, copied_database, same_database};
use crate::sqlite::{SqliteStorage, StorageOptions};
use orch_core::{
    RunUsage,
    clock::iso_from_epoch_ms,
    store::{
        Caller, Lane, Principal, StorageExt,
        events::SequencedEvent,
        finish::{FinishOutcome, RunFinish, RunOutcome, RunResult},
        leases::ClaimedRunOutcome,
    },
    test_support::{FIXED_NOW_MS, FixedClock, make_run},
};
use orch_domain::{RunEvent, RunEventType, RunStatus};
use rusqlite::Connection;
use std::{sync::Arc, time::Duration};

struct FinishedRun {
    id: &'static str,
    status: RunStatus,
    model: &'static str,
    version: &'static str,
    tokens: [Option<i64>; 5],
    summary: &'static str,
}

impl FinishedRun {
    async fn seed(&self, storage: &SqliteStorage) {
        let finished_at = iso_from_epoch_ms(FIXED_NOW_MS - 400 * 86_400_000);
        let mut run = make_run();
        run.id = self.id.into();
        run.task_id = format!("task-{}", self.id);
        run.status = RunStatus::Running;
        run.started_at.clone_from(&finished_at);
        let [input, output, reasoning, cache_read, cache_write] = self.tokens;
        let usage = RunUsage {
            tokens_input: input,
            tokens_output: output,
            tokens_reasoning: reasoning,
            tokens_cache_read: cache_read,
            tokens_cache_write: cache_write,
            model: Some(self.model.into()),
            adapter_version: Some(self.version.into()),
        };
        let outcome = RunOutcome {
            status: self.status,
            finished_at: finished_at.clone(),
            error: None,
            error_kind: None,
            tokens: None,
        };
        let result = RunResult {
            summary: self.summary.into(),
        };
        let event = SequencedEvent {
            seq: 1,
            event: RunEvent {
                timestamp: finished_at,
                event_type: RunEventType::AgentOutput,
                data: serde_json::json!({"text": "synthetic output"}),
            },
        };
        let finish = storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let ClaimedRunOutcome::Granted { lease, .. } =
                    unit.allocate_claimed_run(run, FIXED_NOW_MS)?
                else {
                    panic!("synthetic claim was held");
                };
                unit.append_events(&lease.run, &lease.lineage, lease.epoch, &[event])?;
                unit.finish_run(
                    &RunFinish {
                        run: lease.run,
                        lineage: lease.lineage,
                        epoch: lease.epoch,
                        outcome,
                        usage,
                        result: Some(result),
                        task: None,
                        agent: None,
                        retry: None,
                        totals: Default::default(),
                        remove_workspace: false,
                    },
                    FIXED_NOW_MS,
                )
            })
            .await
            .unwrap();
        assert!(matches!(finish, FinishOutcome::Finished(_)), "{}", self.id);
    }

    fn assert_exported(&self, db: &Connection) {
        let (outcome, model, version, tokens, summary) = db
            .query_row(
                "SELECT r.status,r.model,r.adapter_version,r.tokens_input,r.tokens_output,
                        r.tokens_reasoning,r.tokens_cache_read,r.tokens_cache_write,s.summary
                 FROM runs r JOIN results s ON s.project_id=r.project_id AND s.run_id=r.id
                 WHERE r.project_id='p' AND r.id_form=0 AND r.id=?1",
                [self.id],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, Option<String>>(1)?,
                        r.get::<_, Option<String>>(2)?,
                        [
                            r.get::<_, Option<i64>>(3)?,
                            r.get(4)?,
                            r.get(5)?,
                            r.get(6)?,
                            r.get(7)?,
                        ],
                        r.get::<_, String>(8)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(
            (
                outcome.as_str(),
                model.as_deref(),
                version.as_deref(),
                tokens,
                summary.as_str()
            ),
            (
                self.status.as_str(),
                Some(self.model),
                Some(self.version),
                self.tokens,
                self.summary
            ),
            "{}",
            self.id
        );
    }
}

fn caller() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic-owner".into(),
        },
    }
}

fn event_count(db: &Connection, id: &str) -> i64 {
    db.query_row(
        "SELECT count(*) FROM run_events WHERE project_id='p' AND run_id=?1",
        [id],
        |row| row.get(0),
    )
    .unwrap()
}

#[tokio::test]
async fn export_retains_finished_run_usage_and_results_after_event_pruning() {
    let f = Fixture::new();
    let runs = [
        FinishedRun {
            id: "run-success",
            status: RunStatus::Succeeded,
            model: "synthetic-model-success",
            version: "1.2.3",
            tokens: [Some(11), Some(0), None, Some(14), Some(0)],
            summary: "synthetic success result",
        },
        FinishedRun {
            id: "run-failure",
            status: RunStatus::Failed,
            model: "synthetic-model-failure",
            version: "2.3.4",
            tokens: [Some(0), None, Some(23), Some(0), None],
            summary: "synthetic failure result",
        },
        FinishedRun {
            id: "run-cancelled",
            status: RunStatus::Cancelled,
            model: "synthetic-model-cancelled",
            version: "3.4.5",
            tokens: [None, Some(32), Some(0), None, Some(35)],
            summary: "synthetic cancelled result",
        },
    ];

    tokio::time::timeout(Duration::from_secs(30), async {
        let storage = SqliteStorage::open(
            Arc::clone(&f.data),
            StorageOptions {
                clock: Arc::new(FixedClock::at(FIXED_NOW_MS)),
                ..Default::default()
            },
        )
        .unwrap();
        for run in &runs {
            run.seed(&storage).await;
        }
        {
            let source = f.writer();
            for run in &runs {
                assert_eq!(event_count(&source, run.id), 1, "{}", run.id);
            }
        }
        assert_eq!(
            storage
                .prune_retained_run_events(caller(), Some(90), Some(365))
                .await
                .unwrap(),
            (3, 3)
        );
        storage.close().await.unwrap();
    })
    .await
    .expect("synthetic storage did not finish in time");

    let reopened = copied_database(&f, true, &["orch.db".into()]);
    for run in &runs {
        assert_eq!(event_count(&reopened, run.id), 0, "{}", run.id);
        run.assert_exported(&reopened);
    }
    let source = f.writer();
    same_database(&source, &reopened).unwrap();

    // A wrong version is still valid SQLite data. The parity check must catch it.
    assert_eq!(
        reopened
            .execute(
                "UPDATE runs SET adapter_version=?1 WHERE project_id='p' AND id_form=0 AND id=?2",
                (runs[0].version, runs[1].id),
            )
            .unwrap(),
        1
    );
    assert_eq!(
        same_database(&source, &reopened),
        Err("rows of runs".into())
    );
}
