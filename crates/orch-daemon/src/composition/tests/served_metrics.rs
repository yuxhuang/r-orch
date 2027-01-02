//! R57.b through a real owner session and SQLite scheduler. Hosted only: the
//! explicit ticks ask the joined daemon for work, with no agent registered.

use super::*;
use orch_domain::{Task, TaskStatus};
use orch_proto::v3::metrics_get::{MetricsGetResult, OpenTasks, TickSample};
use orch_proto::v3::revision::Versioned;

async fn metrics(client: &mut Client, id: u64) -> Option<TickSample> {
    let reply = ask(client, id, "metrics.get", json!({})).await;
    let sample = reply
        .get("ok")
        .unwrap_or_else(|| panic!("metrics.get must return the owner's tick sample: {reply}"));
    serde_json::from_str::<MetricsGetResult>(&sample.to_string())
        .expect("a metrics result with the required last_tick field")
        .last_tick
}

async fn tick(client: &mut Client, id: u64) -> Duration {
    let start = Instant::now();
    let reply = ask(client, id, "dispatch.tick", json!({})).await;
    let elapsed = start.elapsed();
    assert_eq!(reply["ok"], json!({"launched": []}), "{reply}");
    elapsed
}

#[tokio::test]
async fn tick_duration_and_open_tasks_are_reported() {
    let fixture = Fixture::new();
    let launched = fixture.mark_launches();
    // The saved switch stays off, which leaves sampling under the control of
    // the explicit owner requests. There is no automatic loop in this fixture.
    let (mut startup, _) = start(
        &fixture,
        Arc::new(StopControl::new()),
        Some(false),
        fixture.config().euid,
    )
    .await;
    let mut client = session(&fixture).await;
    assert_eq!(metrics(&mut client, 1).await, None, "before the first tick");

    let empty = OpenTasks {
        todo: 0,
        in_progress: 0,
        retrying: 0,
        review: 0,
    };
    let elapsed = tick(&mut client, 2).await;
    let first = metrics(&mut client, 3)
        .await
        .expect("the empty tick sample");
    assert_eq!(first.scheduler_open_tasks, empty);
    assert!(first.scheduler_tick_seconds.get() <= elapsed.as_secs_f64());

    let created = ask(
        &mut client,
        4,
        "task.create",
        json!({"title": "Invented metric work"}),
    )
    .await;
    let task: Versioned<Task> =
        serde_json::from_value(created["ok"].clone()).expect("the created task is versioned");
    assert_eq!(task.entity.status, TaskStatus::Todo);
    assert_eq!(
        metrics(&mut client, 5).await,
        Some(first),
        "a committed task must not change the saved sample between ticks"
    );

    let elapsed = tick(&mut client, 6).await;
    let current = metrics(&mut client, 7).await.expect("the next tick sample");
    assert_eq!(current.scheduler_open_tasks, OpenTasks { todo: 1, ..empty });
    assert!(current.scheduler_tick_seconds.get() <= elapsed.as_secs_f64());
    assert!(
        !launched
            .try_exists()
            .expect("read the invented launch marker")
    );

    drop(client);
    startup.request_stop(Instant::now());
    assert_clean(within(startup.wait_stopped()).await);
    fixture.released().await;
}
