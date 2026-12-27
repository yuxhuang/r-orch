//! Inactive acknowledgement through the running owner. Hosted Linux only.

use orch_core::store::attention::AttentionFacts;
use orch_infra::storage::v2::FileStorage;
use orch_proto::v3::attention::{AttentionAckFrame, AttentionFrame};
use orch_proto::v3::response::OkFrame3;

use super::{
    CallerKind, Lane, NOW, OTHER, ServedProject, SessionMode, Storage, StorageExt,
    assert_no_intents, assert_no_work, open_storage, owner, session, start, stop_and_reopen,
    within,
};
use crate::ops::authorization::attention::AttentionBinding;

fn fact(waiting_tasks: u64) -> AttentionFacts {
    AttentionFacts::DispatchOffWithWork {
        waiting_tasks,
        oldest_waiting_at: NOW - 1,
    }
}

async fn exercise() {
    let root = tempfile::tempdir().expect("the invented project has a private folder");
    let legacy = root.path().join(".orchestry");
    std::fs::create_dir(&legacy).expect("the invented project marker");
    let served = ServedProject::from_root(root.path());
    let project = served.key.as_str();
    let data = root.path().join("data");

    let storage = open_storage(&data);
    for (project, count) in [(project, 2), (OTHER, 3)] {
        storage
            .transaction(owner(project), Lane::Entities, move |unit| {
                assert_eq!(unit.open_attention(&fact(count), NOW)?.id, 1);
                Ok(())
            })
            .await
            .expect("each project has its own item at id 1");
    }
    storage.close().await.expect("the seed writer closes");
    let decoy = FileStorage::new(legacy);
    decoy
        .transaction(owner(project), Lane::Entities, |unit| {
            assert_eq!(unit.open_attention(&fact(99), NOW)?.id, 1);
            Ok(())
        })
        .await
        .expect("the legacy file has a different fact");

    let runtime = start(root.path(), &data, &served).await;
    let cli = session(CallerKind::Cli, SessionMode::Normal);
    let binding = AttentionBinding::local_owner(&cli, project);
    let request = AttentionAckFrame::decode(
        br#"{"id":7,"key":"synthetic-joined-ack","req":{"op":"attention.ack","args":{"id":1,"expected_revision":1}}}"#,
    ).expect("the joined acknowledgement fixture is valid");
    let ack = Box::pin(
        binding.ack(project, &cli, request.clone(), NOW, |caller, work| {
            runtime.write(caller, work)
        }),
    )
    .await
    .expect("the running owner acknowledges its item")
    .into_ok_for_id(request.id, 12)
    .expect("the acknowledgement has a valid reply");
    assert!(!ack.replayed);
    let get =
        AttentionFrame::decode_get(br#"{"id":8,"req":{"op":"attention.get","args":{"id":1}}}"#)
            .expect("the companion point read is valid");
    let read = Box::pin(binding.reply(
        project,
        &cli,
        get,
        |caller, work| runtime.read(caller, work),
        || 12,
        |caller| runtime.restart_debt(caller),
    ))
    .await
    .expect("the inactive point read answers");
    let get =
        serde_json::from_slice::<OkFrame3>(&read.lines().next().expect("one point-read frame"))
            .expect("a successful get reply");
    assert_eq!(ack.ok.get(), get.ok.get());
    assert!(ack.ok.get().contains(r#""waiting_tasks":2"#));

    let replay = Box::pin(
        binding.ack(project, &cli, request.clone(), NOW + 1, |caller, work| {
            runtime.write(caller, work)
        }),
    )
    .await
    .expect("the changed revision does not prevent replay")
    .into_ok_for_id(request.id, 13)
    .expect("a valid replay");
    assert!(replay.replayed);
    assert_eq!(replay.ok.get(), ack.ok.get());

    stop_and_reopen(runtime, &data).await;
    let storage = open_storage(&data);
    for (scope, count, revision) in [(project, 2, 2), (OTHER, 3, 1)] {
        let view = storage
            .read(owner(scope))
            .await
            .expect("the saved project can be read");
        let row = view
            .read_attention(1)
            .await
            .expect("the saved item is readable")
            .expect("the saved item exists");
        assert_eq!(row.facts, fact(count));
        assert_eq!(row.revision.get(), revision);
        assert_eq!(row.acknowledgement.is_some(), scope == project);
        assert!(row.resolution.is_none());
        assert_no_work(view.as_ref()).await;
    }
    storage.close().await.expect("the reopened writer closes");
    assert_no_intents(&data, project).await;

    let legacy = decoy
        .read(owner(project))
        .await
        .expect("the decoy remains readable");
    let item = legacy
        .read_attention(1)
        .await
        .expect("the decoy is readable")
        .expect("the decoy exists");
    assert_eq!(item.facts, fact(99));
    assert_eq!(item.revision.get(), 1);
    assert!(item.acknowledgement.is_none());
}

#[test]
fn joined_attention_ack_replays_get_bytes_and_survives_stop() {
    within(exercise);
}
