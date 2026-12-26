use orch_core::store::intents::IntentPayload;
use orch_core::store::{Caller, Lane, StorageExt};
use orch_proto::handshake::{CallerKind, SessionMode};

use super::{Authenticated, OpContext, ReadBinding, Served};
use crate::ops::authorization::tests::{
    PROJECT, Untouched, assert_refused, owner, session, storages, task, worker,
};

const SERVED: Served<'static> = Served {
    project: PROJECT,
    lease: None,
    now_ms: 10,
};

fn cli() -> OpContext {
    session(CallerKind::Cli, SessionMode::ReadOnly)
}

fn record(connection: &OpContext, caller: Caller) -> Authenticated {
    Authenticated {
        session_id: connection.session_id,
        caller,
        lease: None,
    }
}

async fn assert_no_snapshot(binding: &ReadBinding, connection: &OpContext, id: u64) {
    assert_refused(
        binding
            .read_intent(&SERVED, connection, &Untouched, id)
            .await,
    );
    assert_refused(
        binding
            .read_pending_intents(&SERVED, connection, &Untouched, 0, 10)
            .await,
    );
}

#[tokio::test]
async fn worker_and_task_reads_refuse_before_opening_a_snapshot() {
    let connection = cli();
    for caller in [worker(), task()] {
        let mut binding = ReadBinding::new(&connection);
        binding.bind(record(&connection, caller)).unwrap();
        assert_no_snapshot(&binding, &connection, 1).await;
    }
}

#[tokio::test]
async fn only_the_current_owner_connection_can_read_intents_after_retirement() {
    let root = tempfile::tempdir().unwrap();
    for storage in storages(&root) {
        let intent = storage
            .transaction(owner(PROJECT), Lane::Entities, |unit| {
                unit.add_intent(
                    &IntentPayload::WorkspaceRemove {
                        task: "tsk_retirement".into(),
                    },
                    10,
                )
            })
            .await
            .unwrap();
        let original = cli();
        let replacement = cli();
        let original_record = record(&original, owner(PROJECT));
        let mut old = ReadBinding::new(&original);
        old.bind(original_record.clone()).unwrap();

        assert_eq!(
            old.read_intent(&SERVED, &original, storage.as_ref(), intent.id)
                .await
                .unwrap(),
            Some(intent.clone())
        );

        old.retire();
        let mut current = ReadBinding::new(&replacement);
        current.bind(record(&replacement, owner(PROJECT))).unwrap();

        assert_refused(old.bind(original_record));
        assert_no_snapshot(&old, &original, intent.id).await;
        assert_no_snapshot(&old, &replacement, intent.id).await;
        assert_no_snapshot(&current, &original, intent.id).await;

        assert_eq!(
            current
                .read_pending_intents(&SERVED, &replacement, storage.as_ref(), 0, 10)
                .await
                .unwrap(),
            [intent]
        );
    }
}
