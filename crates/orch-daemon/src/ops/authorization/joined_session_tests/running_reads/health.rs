//! The three storage health routes over the running owner (contract 4A).
//!
//! The project is invented. Its storage is latched as lost through the hook of
//! one admitted backup, as a fatal observation latches it. Nothing is
//! dispatched, and dispatch stays saved off.

use std::cell::Cell;
use std::future::ready;
use std::os::unix::net::UnixListener;

use orch_core::store::{ConfigEntry, Entity, EntityKind, Lane, Storage, StorageExt};
use orch_engine::joined_controls::Sample;
use orch_infra::blob::{BlobHash, INLINE_TEXT_MAX_BYTES};
use orch_infra::sqlite::test_support::hook_next_export;
use orch_proto::ops::results::{DaemonStatus, DispatchState, DoctorReport, OwnershipStatus};
use orch_proto::path::WirePath;

use super::{
    Caller, CallerKind, ErrorBody, ErrorCode, Execution, NOW, NativeReadError, ReadReply,
    RequestFrame3, SessionMode, Value, fixture, frame, iso_from_epoch_ms, json, open_storage,
    owner, record, result, served_facts, session, start, stop_and_reopen, within,
};
use crate::ops::authorization::joined_changes::context::change_context;
use crate::ops::authorization::joined_reads::daemon_status::AdmittedDaemonStatus;
use crate::ops::authorization::joined_reads::diagnostics::AdmittedDoctor;
use crate::ops::authorization::joined_reads::status::AdmittedStatus;
use crate::ops::protocol3::{read_error, settle_change_attempt, store_error_with_execution};
use crate::ops::state_projection::DaemonProcess;

const ROUTES: [&str; 3] = ["status.get", "daemon.status", "doctor.run"];

fn memory() -> DaemonStatus {
    let path = |text: &str| WirePath::new(text).expect("an invented path");
    DaemonStatus {
        pid: 4242,
        project_root: path("/invented"),
        socket: path("/invented/orch.sock"),
        protocol: 3,
        binary: "test".into(),
        instance: "daemon_1".into(),
        executable: path("/invented/orch"),
        started_at: iso_from_epoch_ms(NOW),
        dispatch: DispatchState {
            dispatch_on: false,
            batch_active: false,
        },
        running_tasks: Vec::new(),
        sessions: 1,
        session_cap: 64,
        busy_rejections: 0,
        ownership: OwnershipStatus::Held,
        removed_env: Vec::new(),
    }
}

fn process() -> DaemonProcess {
    DaemonProcess {
        pid: 4242,
        started_at: iso_from_epoch_ms(NOW),
    }
}

async fn exercise_health_routes() {
    let fixture = fixture().await;
    let runtime = Box::pin(start(fixture.root.path(), &fixture.data, &fixture.served)).await;
    let project = &fixture.served.key;
    let probes = Cell::new(0);
    let samples = Cell::new(0);
    let runtime = &runtime;
    let call = async |route: &str, kind| -> Result<ReadReply, ErrorBody> {
        let connection = session(kind, SessionMode::Normal);
        let authenticated = record(&connection, owner(project), None);
        let attached = Some(&authenticated);
        let served = served_facts(project, None, NOW);
        let request: RequestFrame3 = frame(route, json!({}));
        let health = |caller: Caller| {
            samples.set(samples.get() + 1);
            async move { runtime.health_report(&caller).await }
        };
        match route {
            "status.get" => {
                AdmittedStatus::admit(&served, &connection, attached, &request, super::COMMIT)?
                    .run_with_health(
                        process(),
                        |caller, work| runtime.read_active(caller, work),
                        health,
                    )
                    .await
            }
            "daemon.status" => {
                AdmittedDaemonStatus::admit(
                    &served,
                    &connection,
                    attached,
                    &request,
                    super::COMMIT,
                )?
                .run(
                    memory(),
                    process(),
                    |caller, work| runtime.read_active(caller, work),
                    |caller| runtime.saved_dispatch(&caller),
                    || Sample {
                        dispatch_on: false,
                        batch_active: false,
                    },
                    health,
                )
                .await
            }
            "doctor.run" => {
                AdmittedDoctor::admit(&served, &connection, attached, &request, super::COMMIT)?
                    .run(
                        |caller| runtime.admit_health_read(caller),
                        || {
                            probes.set(probes.get() + 1);
                            ready(Ok(DoctorReport {
                                checks: Vec::new(),
                                adapters_ready: 0,
                                adapters_total: 0,
                            }))
                        },
                        health,
                    )
                    .await
            }
            _ => unreachable!("the fixture selects a health route"),
        }
    };
    let told = async |expected: &Value| {
        for route in ROUTES {
            let ok = result(call(route, CallerKind::Cli).await);
            assert_eq!(ok.get("health"), Some(expected), "{route}");
            for kind in [CallerKind::Web, CallerKind::Tui, CallerKind::Agent] {
                let ok = result(call(route, kind).await);
                assert_eq!(ok.get("health"), None, "{route} {kind:?}");
            }
        }
    };
    let healthy = json!({
        "writer": null, "pooled_read_failures": null, "checkpoint": null,
        "finishes": {"unspooled": 0, "counter_exhausted": false},
        "last_tool_failure": {"backup": null, "export": null, "query": null},
    });
    told(&healthy).await;
    assert!(matches!(
        runtime.health_report(&owner("synthetic-other")).await,
        Err(NativeReadError::NotPermitted)
    ));

    hook_next_export(&fixture.data, |seen| {
        if seen.at == "admitted" {
            seen.lose_storage();
        }
        Ok(())
    })
    .expect("the next backup is hooked");
    let refused = runtime
        .back_up(owner(project))
        .await
        .expect("the backup is admitted");
    assert!(refused.is_err(), "a lost storage is not backed up");

    let lost = runtime
        .health_report(&owner(project))
        .await
        .expect("health answers from memory");
    assert_eq!(
        lost["writer"],
        json!({
            "connection": "tool",
            "causes": [{"side": "operation", "cause": "sqlite_corrupt"}],
        })
    );
    assert_eq!(lost["last_tool_failure"]["backup"]["code"], "unavailable");
    told(&lost).await;
    assert_eq!((probes.get(), samples.get()), (8, 6));

    // Seal after the readable-latch cases, before checking either audience.
    let _report = runtime.shutdown().await;
    for kind in [CallerKind::Cli, CallerKind::Web] {
        for route in ROUTES {
            let error = call(route, kind)
                .await
                .expect_err("a stopped owner answers no route");
            assert_eq!(
                (error.code, error.execution),
                (ErrorCode::ShuttingDown, Execution::NotExecuted),
                "{route} {kind:?}"
            );
        }
    }
    assert_eq!(
        (probes.get(), samples.get()),
        (8, 6),
        "seal refuses before work"
    );
}

#[test]
fn the_health_routes_tell_the_owners_cli_session_of_a_lost_storage() {
    within(exercise_health_routes);
}

async fn exercise_unread_snapshot_and_read_streak() {
    const SETTING: &str = "onboarding_completed";
    const STREAK: &str = "pooled_read_failures";
    let fixture = fixture().await;
    let project = &fixture.served.key;
    // Both routes read this setting. JSON whitespace keeps it valid while
    // placing its value in the object store.
    let value = format!("true{}", " ".repeat(INLINE_TEXT_MAX_BYTES));
    let hash = BlobHash::of(value.as_bytes()).to_string();
    let storage = open_storage(&fixture.data);
    let setting = Entity::Config(ConfigEntry {
        key: SETTING.into(),
        value,
    });
    let seeded = setting.clone();
    storage
        .transaction(owner(project), Lane::Entities, move |unit| {
            unit.create(seeded)
        })
        .await
        .expect("the fixture stores the blob-backed setting");
    storage.close().await.expect("close the seeding store");
    let runtime = Box::pin(start(fixture.root.path(), &fixture.data, &fixture.served)).await;

    let blob = fixture
        .data
        .join("blobs/sha256")
        .join(&hash[..2])
        .join(&hash[2..4])
        .join(&hash);
    let saved_blob = fixture.root.path().join("saved-blob");
    let obstruction = fixture.root.path().join("object.sock");
    let listener = UnixListener::bind(&obstruction).expect("bind a private fixture socket");
    std::fs::rename(&blob, &saved_blob).expect("preserve the original fixture object");
    // Opening a socket as an object fails with an access error, even as root.
    std::fs::hard_link(&obstruction, &blob).expect("obstruct the fixture object");
    drop(listener);

    let read_setting = || {
        runtime.read_active(owner(project), |snapshot, _| {
            snapshot.get(EntityKind::Config, SETTING)
        })
    };
    let sample = || async { runtime.health_report(&owner(project)).await };
    let rejected = read_setting()
        .await
        .expect("the activity snapshot opens")
        .expect_err("the real snapshot cannot read the fixture object");
    let expected = read_error(&rejected);
    assert_eq!(
        (expected.code, expected.execution),
        (ErrorCode::General, Execution::Unknown)
    );

    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let attached = record(&connection, owner(project), None);
    let served = served_facts(project, None, NOW);
    let status = frame("status.get", json!({}));
    let status = AdmittedStatus::admit(
        &served,
        &connection,
        Some(&attached),
        &status,
        super::COMMIT,
    )
    .expect("the owner is admitted")
    .run_with_health(
        process(),
        |caller, work| runtime.read_active(caller, work),
        |_| async { panic!("a failed status read asks for no health") },
    )
    .await;
    assert_eq!(
        status.expect_err("status preserves the read error"),
        expected
    );

    let request = frame("daemon.status", json!({}));
    let daemon = AdmittedDaemonStatus::admit(
        &served,
        &connection,
        Some(&attached),
        &request,
        super::COMMIT,
    )
    .expect("the owner is admitted");
    assert_eq!(
        sample()
            .await
            .expect("memory after two failed reads")
            .get(STREAK),
        Some(&Value::Null)
    );
    let answer = result(
        daemon
            .run(
                memory(),
                process(),
                |caller, work| runtime.read_active(caller, work),
                |_| async { panic!("an unread snapshot cannot supply stored dispatch") },
                || panic!("an unread snapshot cannot supply live dispatch"),
                |caller| {
                    let runtime = &runtime;
                    async move { runtime.health_report(&caller).await }
                },
            )
            .await,
    );
    assert_eq!(answer.get("running_tasks"), Some(&Value::Null));
    assert_eq!(answer["dispatch"], "unreadable");
    let after_three = sample().await.expect("memory after three failed reads");
    assert_eq!(after_three[STREAK], 3);
    assert_eq!(after_three["writer"], Value::Null);
    assert_eq!(answer["health"], after_three);

    std::fs::rename(&blob, fixture.root.path().join("obstructed-blob"))
        .expect("move the obstruction aside");
    std::fs::rename(&saved_blob, &blob).expect("restore the same fixture object");
    let restored = read_setting()
        .await
        .expect("the recovery snapshot opens")
        .expect("the recovery snapshot reads")
        .expect("the setting is still stored");
    assert_eq!(restored.entity, setting);

    // The successful command replies before the pool settles the dropped
    // snapshot. Observe that settlement without issuing another storage read.
    loop {
        let health = sample().await.expect("memory after the recovery read");
        if health.get(STREAK) == Some(&Value::Null) {
            break;
        }
        assert_eq!(health[STREAK], 3);
        tokio::task::yield_now().await;
    }
    stop_and_reopen(runtime, &fixture.data).await;
}

#[test]
fn daemon_health_reports_an_unread_view_and_a_three_read_streak_until_recovery() {
    within(exercise_unread_snapshot_and_read_streak);
}

async fn exercise_post_latch_mutation() {
    let fixture = fixture().await;
    let project = &fixture.served.key;
    let runtime = Box::pin(start(fixture.root.path(), &fixture.data, &fixture.served)).await;
    hook_next_export(&fixture.data, |seen| {
        if seen.at == "admitted" {
            seen.lose_storage();
        }
        Ok(())
    })
    .expect("the next backup is hooked");
    assert!(
        runtime
            .back_up(owner(project))
            .await
            .expect("admitted backup")
            .is_err()
    );

    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let attached = record(&connection, owner(project), None);
    let served = served_facts(project, None, NOW);
    let request = frame("context.set", json!({"key": "k1", "value": "after latch"}));
    let forbidden = Box::new(|_: &mut dyn orch_core::store::UnitOfWork| {
        panic!("the standalone write must refuse before entering the unit")
    });
    let expected = match runtime.write(owner(project), forbidden).await {
        Ok(attempt) => settle_change_attempt(attempt).expect_err("the standalone write refuses"),
        Err(NativeReadError::Store(error)) => {
            store_error_with_execution(&error, Execution::NotExecuted)
        }
        Err(error) => panic!("unexpected standalone refusal: {error:?}"),
    };
    let reply = change_context(
        &served,
        &connection,
        Some(&attached),
        &request,
        |caller, work| runtime.write(caller, work),
    )
    .await;
    let Err(refused) = reply else {
        panic!("the post-latch mutation must be refused");
    };
    assert_eq!(refused, expected);
    assert_eq!(
        (refused.code, refused.execution),
        (ErrorCode::StorageUnavailable, Execution::NotExecuted)
    );
    stop_and_reopen(runtime, &fixture.data).await;

    let storage = open_storage(&fixture.data);
    let snapshot = storage
        .read(owner(project))
        .await
        .expect("reopened durable snapshot");
    let row = snapshot
        .get(EntityKind::Context, "k1")
        .await
        .expect("read k1")
        .expect("k1 was seeded");
    assert_eq!(row.revision.get(), 2);
    let orch_core::store::Entity::Context(entry) = row.entity else {
        panic!("the unchanged row is a context entry");
    };
    assert_eq!(entry.value, "one");
    drop(snapshot);
    storage.close().await.expect("close the reopened store");
}

#[test]
fn the_writer_latch_refuses_an_authorized_mutation_without_changing_the_row() {
    within(exercise_post_latch_mutation);
}
