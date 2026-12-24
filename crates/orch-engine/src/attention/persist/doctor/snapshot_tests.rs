//! [`read_open`] over SQLite while the queue changes under its snapshot (R25,
//! R84). The writer is the storage's own write task, on its own connection.

use std::future::Future;

use orch_core::store::attention::{DiskSubject, ResolutionReason};
use orch_core::store::{Caller, Lane, Principal, StorageExt};

use super::*;
use crate::container::diagnostic_fixture::Fixture;

/// The daemon-wide queue.
const DAEMON: &str = "";
const PROJECT: &str = "p1";
const PAGE: u64 = MAX_ATTENTION_PAGE as u64;

/// A queue over SQLite, built by the composition root's fixture.
struct Store(Fixture);

impl Store {
    async fn new() -> Self {
        Self(Fixture::new("sqlite").await)
    }

    async fn view(&self, project: &str) -> Box<dyn ReadSnapshot> {
        self.0.storage.read(caller(project)).await.unwrap()
    }

    /// Commit one new item per fact, so ids count up from the scope's next.
    async fn open(&self, project: &str, facts: Vec<AttentionFacts>) {
        self.0
            .storage
            .transaction(caller(project), Lane::Entities, move |unit| {
                for fact in &facts {
                    unit.open_attention(fact, 0)?;
                }
                Ok(())
            })
            .await
            .unwrap();
    }

    /// Commit the resolution of these daemon-wide items together.
    async fn resolve(&self, ids: impl IntoIterator<Item = u64> + Send + 'static) {
        self.0
            .storage
            .transaction(caller(DAEMON), Lane::Entities, move |unit| {
                for id in ids {
                    let row = unit.get_attention(id)?.expect("seeded row");
                    let reason = ResolutionReason::DiskSpaceRecovered;
                    unit.resolve_attention(id, row.revision, reason, 1)?;
                }
                Ok(())
            })
            .await
            .unwrap();
    }
}

fn caller(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

fn disk_floor(subject: DiskSubject) -> AttentionFacts {
    AttentionFacts::DiskFloor {
        subject,
        free_bytes: 1,
        floor_bytes: 2,
    }
}

/// A blocking item of the daemon-wide queue, one subject per `n`.
fn blocking(n: u64) -> AttentionFacts {
    disk_floor(DiskSubject::ProjectWorkspaces {
        project: format!("p{n}"),
    })
}

/// A warning of a project's queue, one subject per `n`.
fn warning(n: u64) -> AttentionFacts {
    AttentionFacts::StrandedLease {
        run: format!("run_{n}"),
        task: "tsk_1".into(),
        lineage: "0123456789abcdef0123456789abcdef".into(),
        epoch: 1,
        task_in_progress: true,
        agent_busy: false,
    }
}

/// Everything one completed reading answered.
#[derive(Debug, PartialEq, Eq)]
struct Reading {
    open: u64,
    blocking: u64,
    blocked: bool,
    ids: Vec<u64>,
}

fn answer(open: u64, blocking: u64, blocked: bool, ids: impl IntoIterator<Item = u64>) -> Reading {
    Reading {
        open,
        blocking,
        blocked,
        ids: ids.into_iter().collect(),
    }
}

fn clean() -> Reading {
    answer(0, 0, false, [])
}

async fn reading(view: &dyn ReadSnapshot) -> Reading {
    reading_with(view, |_| {}).await
}

/// `delivered` runs inside the walk, on each item's id as the walk delivers it.
async fn reading_with(view: &dyn ReadSnapshot, mut delivered: impl FnMut(u64)) -> Reading {
    let mut ids = Vec::new();
    let found = read_open(view, |id, _| {
        ids.push(id);
        delivered(id);
    })
    .await
    .unwrap();
    Reading {
        open: found.open,
        blocking: found.blocking,
        blocked: found.blocked(),
        ids,
    }
}

/// Run `change` to its end before returning, from the walk's synchronous
/// callback. The walk cannot ask for its next page until this returns.
fn commit_now(change: impl Future<Output = ()> + Send) {
    std::thread::scope(|scope| {
        scope.spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(change);
        });
    });
}

#[tokio::test]
async fn a_held_snapshot_stays_clean_after_a_blocking_item_commits() {
    let store = Store::new().await;
    let held = store.view(DAEMON).await;
    assert_eq!(reading(held.as_ref()).await, clean());

    store
        .open(DAEMON, vec![disk_floor(DiskSubject::DataDirectory)])
        .await;

    assert_eq!(reading(held.as_ref()).await, clean());
    let fresh = store.view(DAEMON).await;
    assert_eq!(reading(fresh.as_ref()).await, answer(1, 1, true, [1]));
}

#[tokio::test]
async fn a_held_snapshot_stays_blocked_after_its_blocking_items_resolve() {
    let store = Store::new().await;
    store.open(DAEMON, vec![blocking(1), blocking(2)]).await;
    let held = store.view(DAEMON).await;
    let old = || answer(2, 2, true, [1, 2]);
    assert_eq!(reading(held.as_ref()).await, old());

    store.resolve([1, 2]).await;

    assert_eq!(reading(held.as_ref()).await, old());
    let fresh = store.view(DAEMON).await;
    assert_eq!(reading(fresh.as_ref()).await, clean());
}

#[tokio::test]
async fn resolving_an_unread_item_between_two_pages_does_not_change_the_walk() {
    let total = PAGE + 1;
    let store = Store::new().await;
    store
        .open(DAEMON, (1..=total).map(blocking).collect())
        .await;
    let held = store.view(DAEMON).await;

    // The only item of the second page leaves the queue before it is asked for.
    let walked = reading_with(held.as_ref(), |id| {
        if id == PAGE {
            commit_now(store.resolve([total]));
        }
    })
    .await;

    assert_eq!(walked, answer(total, total, true, 1..=total));
    let fresh = store.view(DAEMON).await;
    assert_eq!(
        reading(fresh.as_ref()).await,
        answer(PAGE, PAGE, true, 1..=PAGE)
    );
}

#[tokio::test]
async fn an_item_opened_between_two_pages_joins_only_the_next_reading() {
    let total = PAGE + 1;
    for (scope, item, blocks) in [
        (DAEMON, blocking as fn(u64) -> AttentionFacts, true),
        (PROJECT, warning, false),
    ] {
        let store = Store::new().await;
        store.open(scope, (1..=total).map(item).collect()).await;
        let held = store.view(scope).await;
        let expected = |open: u64| answer(open, if blocks { open } else { 0 }, blocks, 1..=open);

        let walked = reading_with(held.as_ref(), |id| {
            if id == PAGE {
                commit_now(store.open(scope, vec![item(total + 1)]));
            }
        })
        .await;

        assert_eq!(walked, expected(total), "scope {scope:?}");
        let fresh = store.view(scope).await;
        assert_eq!(
            reading(fresh.as_ref()).await,
            expected(total + 1),
            "scope {scope:?}"
        );
    }
}

#[tokio::test]
async fn daemon_and_project_snapshots_each_keep_their_own_scope() {
    let store = Store::new().await;
    store.open(PROJECT, vec![warning(1)]).await;
    let held_daemon = store.view(DAEMON).await;
    let held_project = store.view(PROJECT).await;
    let old_project = || answer(1, 0, false, [1]);
    assert_eq!(reading(held_daemon.as_ref()).await, clean());
    assert_eq!(reading(held_project.as_ref()).await, old_project());

    store.open(DAEMON, vec![blocking(1)]).await;
    store.open(PROJECT, vec![warning(2)]).await;

    assert_eq!(reading(held_daemon.as_ref()).await, clean());
    assert_eq!(reading(held_project.as_ref()).await, old_project());
    let daemon = store.view(DAEMON).await;
    assert_eq!(reading(daemon.as_ref()).await, answer(1, 1, true, [1]));
    let project = store.view(PROJECT).await;
    assert_eq!(reading(project.as_ref()).await, answer(2, 0, false, [1, 2]));
}
