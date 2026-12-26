//! A retained SQLite claim and the output that follows its failed release.

use super::*;

/// Give R37 a running lease and recorded process identity through storage.
/// The fixture never starts a child or runs its eventual stop intent.
async fn seed_claim(
    storage: &dyn Storage,
    run: &'static str,
    task: &'static str,
) -> (Lease, cancel::Request) {
    disposal_record_for(storage, &caller().project, run, task, task).await;
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let row = unit.get(EntityKind::Run, run)?.expect("seeded run");
            let Entity::Run(mut run) = row.entity else {
                panic!("expected run");
            };
            run.pid = Some(1234);
            run.process_start = Some("synthetic-start".into());
            unit.update(Entity::Run(run), row.revision)?;
            Ok(())
        })
        .await
        .expect("record synthetic process identity");
    let view = storage.read(caller()).await.expect("read the claim");
    let lease = view
        .read_lease(task)
        .await
        .expect("read the lease")
        .expect("standing lease");
    let revision = view
        .get(EntityKind::Task, task)
        .await
        .expect("read the task")
        .expect("seeded task")
        .revision;
    (
        lease,
        cancel::Request {
            task: task.into(),
            revision,
            key: format!("synthetic-claim-cancel-{task}"),
        },
    )
}

#[tokio::test]
async fn t16_claim_cut_counts_output_once_after_a_failed_release() {
    let root = tempfile::tempdir().expect("a fixture directory");
    orch_core::test_support::assert_hermetic(root.path());
    let data = recovery_fixture::data(&root.path().join("data"));
    let (sqlite, _) = recovery_fixture::sqlite(&data);
    let authority = Arc::new(
        Authority::begin(sqlite.clone(), caller())
            .await
            .expect("begin restart authority"),
    );
    let storage = authority.storage(&caller()).expect("fenced storage");
    let (lease, request) = seed_claim(storage.as_ref(), "r1", "t1").await;
    let mut collector = assembly::retainer(sqlite.as_ref().clone())(&caller(), &lease, 0)
        .expect("take retained custody for the first claim");
    let transaction = cancel::Transaction::new(authority, caller(), Arc::new(FixedClock::at(100)));
    // A payload above the 4 MiB custody batch cap still gets a number.
    collector
        .push(RunEvent {
            timestamp: "2025-01-01T00:00:00.000Z".into(),
            event_type: RunEventType::AgentOutput,
            data: serde_json::Value::String("x".repeat(4 * 1024 * 1024)),
        })
        .expect("count the oversized line");
    push(&mut collector, 2..=2);
    assert!(
        collector.owes_settlement(),
        "the initial gap and row belong to the SQLite claim"
    );

    collector.on_sample(Box::new(|collector, sampled| {
        let line = if sampled { 4 } else { 3 };
        push(&mut collector.share(), line..=line);
        if sampled {
            return Err(StoreError::Backend(orch_core::Error::other(
                "synthetic refused release",
            )));
        }
        Ok(())
    }));
    let error = within(
        "the release rolls back after sampling its gap",
        transaction.apply_retained(request.clone(), Some((lease.clone(), collector.share()))),
    )
    .await
    .expect_err("the sampled release fails");
    assert!(
        matches!(&error, StoreError::Backend(cause) if cause.to_string() == "synthetic refused release"),
        "{error:?}"
    );
    let before_retry = read_run(storage.as_ref(), "r1").await;
    assert_eq!(
        (before_retry.status, before_retry.leases),
        (RunStatus::Running, 1)
    );
    assert_lines(&before_retry, 2, 2);
    let view = storage
        .read(caller())
        .await
        .expect("read the surviving claim");
    assert_eq!(
        view.read_lease("t1").await.expect("read the lease"),
        Some(lease.clone())
    );
    drop(view);
    assert!(
        !collector.owes_settlement(),
        "the claim's row was confirmed"
    );
    assert_eq!(
        collector.last_sequence(),
        4,
        "both cut lines keep their numbers"
    );

    // The claim writer is sealed. Output after the failure goes to the port tail.
    push(&mut collector, 5..=5);
    assert_eq!(collector.last_sequence(), 5);
    for expected in [cancel::Outcome::Cancelled, cancel::Outcome::Replay] {
        let outcome = within(
            "retry the same cancellation key",
            transaction.apply_retained(request.clone(), Some((lease.clone(), collector.share()))),
        )
        .await
        .expect("resolve the cancellation");
        assert_eq!(outcome, expected);
    }
    assert!(collector.released());

    let (other_lease, other_request) = seed_claim(storage.as_ref(), "r2", "t2").await;
    let stale = within(
        "try the retired claim against the independent cancellation",
        transaction.apply_retained(other_request.clone(), Some((lease, collector))),
    )
    .await;
    assert!(matches!(stale, Err(StoreError::StaleEpoch)), "{stale:?}");
    let untouched = read_run(storage.as_ref(), "r2").await;
    assert_eq!(
        (untouched.status, untouched.leases),
        (RunStatus::Running, 1)
    );
    assert_eq!(numbers(&untouched), (vec![], vec![]));
    let mut other = assembly::retainer(sqlite.as_ref().clone())(&caller(), &other_lease, 0)
        .expect("take retained custody for the independent claim");
    push(&mut other, 90..=90);
    assert_eq!(
        within(
            "cancel the independent claim",
            transaction.apply_retained(other_request, Some((other_lease, other)))
        )
        .await
        .expect("release the independent lease"),
        cancel::Outcome::Cancelled
    );

    drop(transaction);
    drop(storage);
    within("close the original store", sqlite.close())
        .await
        .expect("close SQLite");
    drop(sqlite);
    let first = within(
        "read the first run after reopen",
        read_sqlite(data.clone(), "r1"),
    )
    .await;
    assert_eq!((first.status, first.leases), (RunStatus::Cancelled, 0));
    assert_eq!(numbers(&first), (vec![2, 5], vec![(0, 1), (2, 2)]));
    assert_eq!(first.events[0], before_retry.events[0]);
    assert_eq!(first.events[1].event.data, serde_json::json!(mark(5)));

    let second = within(
        "read the independent run after reopen",
        read_sqlite(data, "r2"),
    )
    .await;
    assert_eq!((second.status, second.leases), (RunStatus::Cancelled, 0));
    assert_eq!(numbers(&second), (vec![1], vec![]));
    assert_eq!(second.events[0].event.data, serde_json::json!(mark(90)));
}
