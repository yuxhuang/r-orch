//! Inactive owner attention reads over the joined runtime and its restart debt.

use orch_core::store::attention::{AttentionFacts, ResolutionReason};
use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
use orch_infra::storage::v2::FileStorage;
use orch_proto::frame::RequestId;
use orch_proto::v3::attention::{
    AttentionFrame, AttentionGetArgs, AttentionId, AttentionListArgs, AttentionRequest, Filter,
};

use super::{
    COMMIT, CallerKind, Cell, DataDir, ErrorCode, Fixture, Lane, NOW, SessionMode, assert_refused,
    fixture, holder, json, open_storage, owner, result, session, start, stop_and_reopen, within,
};
use crate::ops::authorization::attention::AttentionBinding;
use orch_core::store::StorageExt;

const OTHER: &str = "synthetic-other";
const PRIOR_TASK: &str = "tsk_prior_attention";

fn stranded(suffix: &str) -> AttentionFacts {
    AttentionFacts::StrandedLease {
        run: format!("run_{suffix}"),
        task: format!("tsk_{suffix}"),
        lineage: "0123456789abcdef0123456789abcdef".into(),
        epoch: 1,
        task_in_progress: true,
        agent_busy: false,
    }
}

async fn seed(fixture: &Fixture) -> String {
    let storage = open_storage(&fixture.data);
    storage
        .transaction(owner(&fixture.served.key), Lane::Entities, |unit| {
            assert_eq!(unit.open_attention(&stranded("served"), NOW)?.id, 1);
            let middle = unit.open_attention(
                &AttentionFacts::DispatchOffWithWork {
                    waiting_tasks: 1,
                    oldest_waiting_at: NOW - 1,
                },
                NOW,
            )?;
            let resolved = unit.resolve_attention(
                middle.id,
                middle.revision,
                ResolutionReason::DispatchEnabled,
                NOW + 1,
            )?;
            assert_eq!((resolved.id, resolved.revision.get()), (2, 2));
            assert_eq!(unit.open_attention(&stranded("last"), NOW)?.id, 3);
            Ok(())
        })
        .await
        .expect("the served project's attention rows are stored");
    storage
        .transaction(owner(OTHER), Lane::Entities, |unit| {
            for suffix in ["foreign", "foreign_2", "foreign_3", "foreign_only"] {
                unit.open_attention(&stranded(suffix), NOW)?;
            }
            Ok(())
        })
        .await
        .expect("the other project has overlapping ids and one foreign-only id");
    storage.close().await.expect("the seeding storage closes");

    FileStorage::new(fixture.root.path().join(".orchestry"))
        .transaction(owner(&fixture.served.key), Lane::Entities, |unit| {
            assert_eq!(unit.open_attention(&stranded("file_decoy"), NOW)?.id, 1);
            Ok(())
        })
        .await
        .expect("the file store has a different row at the same id");

    // Write a single prior lease in storage. There is no claim or dispatch.
    let directory = DataDir::acquire(&fixture.data, &holder()).expect("the fixture writer closed");
    let mut writer = open_connection(&directory, ConnectionRole::Writer, Synchronous::Normal)
        .expect("the offline fixture writer opens");
    let tx = writer.transaction().expect("lease seeding begins");
    let lineage: String = tx
        .query_row(
            "SELECT value FROM daemon_config WHERE key = 'lineage'",
            [],
            |row| row.get(0),
        )
        .expect("the fixture database has its lineage");
    let project = &fixture.served.key;
    tx.execute(
        "INSERT INTO task_epochs (project_id, task_id, next_epoch) VALUES (?1, ?2, 2)",
        (project, PRIOR_TASK),
    )
    .expect("the fixture's next epoch is stored");
    tx.execute(
        "INSERT INTO leases (project_id, task_id, run_id, agent_id, worker_id, epoch,
                             lineage, state, granted_at, renewed_at, expires_at)
         VALUES (?1, ?2, 'run_prior_attention', 'agt_prior', 'local_worker', 1,
                 ?3, 'active', 0, 0, 1)",
        (project, PRIOR_TASK, &lineage),
    )
    .expect("the one prior lease is stored");
    tx.commit().expect("the prior lease seed commits");
    lineage
}

fn work_counts(fixture: &Fixture) -> [(i64, i64, i64); 2] {
    let directory =
        DataDir::acquire(&fixture.data, &holder()).expect("the runtime has released data");
    let reader = open_connection(&directory, ConnectionRole::Reader, Synchronous::Normal)
        .expect("the fixture database opens read-only");
    [&fixture.served.key[..], OTHER].map(|project| {
        reader
            .query_row(
                "SELECT (SELECT COUNT(*) FROM runs WHERE project_id = ?1),
                        (SELECT COUNT(*) FROM leases WHERE project_id = ?1),
                        (SELECT COUNT(*) FROM intents WHERE project_id = ?1)",
                [project],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .expect("the runs, leases and all intents are counted")
    })
}

fn frame(req: AttentionRequest) -> AttentionFrame {
    AttentionFrame {
        id: RequestId(7.try_into().expect("the request id is nonzero")),
        req,
    }
}

fn get(id: u64) -> AttentionRequest {
    AttentionRequest::Get(AttentionGetArgs {
        id: AttentionId::try_from(id).expect("the fixture id is valid"),
    })
}

async fn exercise() {
    let fixture = fixture().await;
    let lineage = seed(&fixture).await;
    assert_eq!(work_counts(&fixture), [(0, 1, 0), (0, 0, 0)]);

    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.as_str();
    let cli = session(CallerKind::Cli, SessionMode::ReadOnly);
    let mut binding = AttentionBinding::local_owner(&cli, project);
    let stage = Cell::new(0);
    let first = AttentionListArgs {
        filter: Filter::Open,
        limit: Some(1),
        cursor: None,
        sort: None,
        with_count: true,
    };
    let list = AttentionRequest::List(first.clone());
    let page = result(
        binding
            .reply(
                project,
                &cli,
                frame(list.clone()),
                |caller, work| {
                    assert_eq!(stage.replace(3), 2);
                    runtime.read(caller, work)
                },
                || {
                    assert_eq!(stage.replace(1), 0);
                    COMMIT
                },
                |caller| async {
                    assert_eq!(stage.replace(2), 1);
                    runtime.restart_debt(caller).await
                },
            )
            .await,
    );
    assert_eq!(stage.get(), 3);
    assert_eq!(page["items"][0]["id"], 1);
    assert_eq!(page["items"][0]["facts"]["task"], "tsk_served");
    assert_eq!(page["items"][0]["revision"], 1);
    assert_eq!(page["total"], 2);
    assert_eq!(
        page["admission"],
        json!({"reason": "restart_recovery", "unresolved": 1})
    );

    let cursor = page["next_cursor"]
        .as_str()
        .expect("the first page has a cursor");
    let resumed = AttentionRequest::List(AttentionListArgs {
        cursor: Some(orch_proto::v3::page::Cursor::new(cursor).expect("the issued cursor fits")),
        ..first
    });
    runtime
        .write(
            owner(project),
            Box::new(move |unit| {
                unit.release_lease(PRIOR_TASK, &lineage, 1)?;
                Ok(())
            }),
        )
        .await
        .expect("the fixture's storage release is admitted")
        .result
        .expect("the seeded lease is removed");
    let page = result(
        binding
            .reply(
                project,
                &cli,
                frame(resumed),
                |c, w| runtime.read(c, w),
                || COMMIT,
                |c| runtime.restart_debt(c),
            )
            .await,
    );
    assert_eq!(page["items"][0]["id"], 3);
    assert_eq!(page["total"], 2);
    assert!(page.get("next_cursor").is_none());
    assert!(page.get("admission").is_none());

    let shown = result(
        binding
            .reply(
                project,
                &cli,
                frame(get(2)),
                |c, w| runtime.read(c, w),
                || COMMIT,
                |_| -> std::future::Ready<_> { panic!("get must not observe debt") },
            )
            .await,
    );
    assert_eq!(shown["revision"], 2);
    assert_eq!(shown["resolution"]["at"], NOW + 1);
    assert_refused(
        binding
            .reply(
                project,
                &cli,
                frame(get(4)),
                |c, w| runtime.read(c, w),
                || COMMIT,
                |_| -> std::future::Ready<_> { panic!("get must not observe debt") },
            )
            .await,
        ErrorCode::NotFound,
        "the foreign-only id is absent from the served project",
    );

    // Keep the original connection alive so the refusal comes from the runtime.
    assert!(runtime.shutdown().await.workspace_outstanding.is_empty());
    assert_refused(
        binding
            .reply(
                project,
                &cli,
                frame(list.clone()),
                |_, _| -> std::future::Ready<_> {
                    panic!("unknown debt must stop before the page")
                },
                || COMMIT,
                |c| runtime.restart_debt(c),
            )
            .await,
        ErrorCode::General,
        "a stopping runtime has unknown debt",
    );
    assert_refused(
        binding
            .reply(
                project,
                &cli,
                frame(get(1)),
                |c, w| runtime.read(c, w),
                || COMMIT,
                |_| -> std::future::Ready<_> { panic!("get must not observe debt") },
            )
            .await,
        ErrorCode::ShuttingDown,
        "the sealed owner refuses a snapshot",
    );
    binding.retire();
    for req in [list, get(1)] {
        assert_refused(
            binding
                .reply(
                    project,
                    &cli,
                    frame(req),
                    |_, _| -> std::future::Ready<_> {
                        panic!("retirement must prevent a snapshot")
                    },
                    || panic!("retirement must prevent taking an ordinal"),
                    |_| -> std::future::Ready<_> { panic!("retirement must prevent a debt read") },
                )
                .await,
            ErrorCode::NotPermitted,
            "the retired connection reaches no supplier",
        );
    }
    stop_and_reopen(runtime, &fixture.data).await;
    assert_eq!(work_counts(&fixture), [(0, 0, 0), (0, 0, 0)]);
}

#[test]
fn joined_attention_reads_observe_restart_debt_before_the_page_and_stop_cleanly() {
    within(exercise);
}
