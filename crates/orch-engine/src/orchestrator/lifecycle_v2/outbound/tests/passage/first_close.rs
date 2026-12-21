use super::*;
#[tokio::test]
async fn cancelling_the_observer_leaves_the_only_first_close_driver_to_join_the_writer() {
    let root = tempfile::tempdir().unwrap();
    let data = acquire(root.path());
    let storage = Arc::new(SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap());

    let (stage, staged) = oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let (exit, exited) = oneshot::channel();
    let writer = tokio::spawn({
        let storage = storage.clone();
        async move {
            storage
                .transaction(caller(), Lane::Entities, move |unit| {
                    let mut marker = orch_core::test_support::make_task();
                    marker.id = "tsk_marker".into();
                    let record = unit.create(Entity::Task(Box::new(marker)))?;
                    stage.send(record).unwrap();
                    released
                        .recv_timeout(BOUND)
                        .map_err(|_| StoreError::Unrepresentable)?;
                    exit.send(()).unwrap();
                    Ok(())
                })
                .await
        }
    });
    let marker = within(staged).await.unwrap();
    writer.abort();
    assert!(within(writer).await.unwrap_err().is_cancelled());

    let (pending, wait_pending) = oneshot::channel();
    let (done, watch) = tokio::sync::watch::channel(false);
    let driver = tokio::spawn({
        let storage = storage.clone();
        async move {
            let mut closing = std::pin::pin!(storage.close());
            assert!(
                poll_fn(|cx| Poll::Ready(closing.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
            pending.send(()).unwrap();
            let result = closing.await;
            done.send_replace(true);
            result
        }
    });
    within(wait_pending).await.unwrap();
    let (subscribed, wait_subscribed) = oneshot::channel();
    let observer = tokio::spawn(async move {
        let mut watch = watch;
        let mut change = std::pin::pin!(watch.changed());
        assert!(
            poll_fn(|cx| Poll::Ready(change.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        subscribed.send(()).unwrap();
        change.await
    });
    within(wait_subscribed).await.unwrap();
    observer.abort();
    assert!(within(observer).await.unwrap_err().is_cancelled());
    assert!(!driver.is_finished());
    release.send(()).unwrap();
    within(exited).await.unwrap();
    within(driver).await.unwrap().unwrap();
    drop(storage);
    assert!(
        matches!(DataDir::acquire(&root.path().join("data"), &holder()),
        Err(DataDirError::Held(found)) if found.contains("synthetic"))
    );
    drop(data);

    let reopened = SqliteStorage::open(acquire(root.path()), StorageOptions::default()).unwrap();
    let view = reopened.read(caller()).await.unwrap();
    assert_eq!(
        view.get(EntityKind::Task, "tsk_marker").await.unwrap(),
        Some(marker)
    );
    drop(view);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn dropping_close_before_first_poll_leaves_writes_open() {
    let root = tempfile::tempdir().unwrap();
    let storage = SqliteStorage::open(acquire(root.path()), StorageOptions::default()).unwrap();
    let unpolled = storage.close();
    drop(unpolled);
    let canary = seed(&storage, "tsk_canary").await;
    let view = storage.read(caller()).await.unwrap();
    assert_eq!(
        view.get(EntityKind::Task, "tsk_canary").await.unwrap(),
        Some(canary)
    );
    drop(view);
    storage.close().await.unwrap();
}
