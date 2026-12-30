//! Shared attention contract scenarios; registered on both references.
#![allow(clippy::unwrap_used, reason = "contract assertion helpers")]

use std::path::Path;
use std::sync::Arc;

use crate::v2_operations::Fixture;
use orch_core::store::{attention::*, *};
use orch_core::test_support::assert_hermetic;
use orch_infra::{
    data_dir::{DataDir, Holder, LockKind},
    sqlite::{SqliteStorage, StorageOptions},
    storage::v2::FileStorage,
};

fn caller(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "owner_1".into(),
        },
    }
}
fn dispatch() -> AttentionFacts {
    AttentionFacts::DispatchOffWithWork {
        waiting_tasks: 2,
        oldest_waiting_at: 10,
    }
}

pub async fn duplicate_open_ack_and_resolve_are_revisioned(fixture: Fixture) {
    let s = fixture.storage.clone();
    s.transaction(caller("p1"), Lane::Maintenance, |u| {
        let first = u.open_attention(&dispatch(), 20)?;
        assert_eq!(first.revision, Revision::ONE);
        assert_eq!(u.open_attention(&dispatch(), 30)?, first);
        let ack = u.ack_attention(first.id, first.revision, 40)?;
        assert_eq!(ack.acknowledgement.as_ref().unwrap().identity, "owner_1");
        assert_eq!(ack.resolution, None);
        assert!(
            u.resolve_attention(
                first.id,
                first.revision,
                ResolutionReason::DispatchEnabled,
                50
            )
            .is_err()
        );
        let done = u.resolve_attention(
            first.id,
            ack.revision,
            ResolutionReason::DispatchEnabled,
            50,
        )?;
        assert!(done.resolution.is_some());
        let next = u.open_attention(&dispatch(), 60)?;
        assert!(next.id > first.id);
        Ok(())
    })
    .await
    .unwrap();
}

async fn open(s: &dyn Storage, project: &str, facts: AttentionFacts, at: i64) -> Attention {
    s.transaction(caller(project), Lane::Maintenance, move |u| {
        u.open_attention(&facts, at)
    })
    .await
    .unwrap()
}
async fn get(s: &dyn Storage, project: &str, id: u64) -> Option<Attention> {
    s.read(caller(project))
        .await
        .unwrap()
        .read_attention(id)
        .await
        .unwrap()
}
fn disk() -> AttentionFacts {
    AttentionFacts::DiskFloor {
        subject: DiskSubject::DataDirectory,
        free_bytes: 1,
        floor_bytes: 100,
    }
}

pub async fn daemon_disk_and_project_dispatch_are_separate_scopes(f: Fixture) {
    let s = f.storage;
    let global = open(s.as_ref(), "", disk(), 20).await;
    assert_eq!(get(s.as_ref(), "p1", global.id).await, None);
    let local = open(s.as_ref(), "p1", dispatch(), 20).await;
    assert_eq!(get(s.as_ref(), "p2", local.id).await, None);
    assert_eq!(get(s.as_ref(), "", global.id).await, Some(global.clone()));
    s.transaction(caller("p2"), Lane::Maintenance, move |u| {
        assert!(matches!(
            u.ack_attention(local.id, local.revision, 30),
            Err(StoreError::StaleAttentionRevision { actual: None, .. })
        ));
        assert!(u.open_attention(&disk(), 30).is_err());
        assert_eq!(u.expire_attention(100, 1000)?, 0);
        Ok(())
    })
    .await
    .unwrap();
    s.transaction(caller(""), Lane::Maintenance, |u| {
        assert!(u.open_attention(&dispatch(), 30).is_err());
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(get(s.as_ref(), "", global.id).await, Some(global));
}

pub async fn caught_stale_or_invalid_transitions_change_nothing(f: Fixture) {
    let s = f.storage;
    let row = open(s.as_ref(), "p1", dispatch(), 20).await;
    let check = row.clone();
    s.transaction(caller("p1"), Lane::Maintenance, move |u| {
        assert!(u.ack_attention(row.id, row.revision.next()?, 30).is_err());
        assert!(
            u.resolve_attention(
                row.id,
                row.revision,
                ResolutionReason::DiskSpaceRecovered,
                30
            )
            .is_err()
        );
        assert!(u.ack_attention(row.id, row.revision, 19).is_err());
        assert!(
            u.open_attention(
                &AttentionFacts::DispatchOffWithWork {
                    waiting_tasks: 1,
                    oldest_waiting_at: 31,
                },
                30
            )
            .is_err()
        );
        assert!(
            u.open_attention(
                &AttentionFacts::DispatchOffWithWork {
                    waiting_tasks: 0,
                    oldest_waiting_at: 10
                },
                30
            )
            .is_err()
        );
        assert_eq!(u.get_attention(row.id)?, Some(row));
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(get(s.as_ref(), "p1", check.id).await, Some(check));
}

pub async fn first_ack_and_first_resolution_keep_their_provenance(f: Fixture) {
    let s = f.storage;
    s.transaction(caller("p1"), Lane::Maintenance, |u| {
        let row = u.open_attention(&dispatch(), 20)?;
        let ack = u.ack_attention(row.id, row.revision, 30)?;
        assert_eq!(ack.revision.get(), 2);
        assert_eq!(u.ack_attention(ack.id, ack.revision, 40)?, ack);
        let done =
            u.resolve_attention(ack.id, ack.revision, ResolutionReason::DispatchEnabled, 50)?;
        assert_eq!(done.revision.get(), 3);
        assert_eq!(
            u.resolve_attention(
                done.id,
                done.revision,
                ResolutionReason::NoDispatchableWork,
                60
            )?,
            done
        );
        assert_eq!(u.ack_attention(done.id, done.revision, 60)?, done);
        assert_eq!(u.open_attention(&dispatch(), 60)?.revision, Revision::ONE);
        Ok(())
    })
    .await
    .unwrap();
}

pub async fn attention_and_entities_roll_back_together(f: Fixture) {
    let s = f.storage;
    let result = s
        .transaction(caller("p1"), Lane::Maintenance, |u| {
            let row = u.open_attention(&dispatch(), 20)?;
            u.ack_attention(row.id, row.revision, 30)?;
            u.create(Entity::Config(ConfigEntry {
                key: "synthetic".into(),
                value: "value".into(),
            }))?;
            Err::<(), _>(StoreError::InvalidAttention("synthetic rollback".into()))
        })
        .await;
    assert!(result.is_err());
    let snap = s.read(caller("p1")).await.unwrap();
    assert_eq!(
        snap.get(EntityKind::Config, "synthetic").await.unwrap(),
        None
    );
    assert_eq!(snap.read_attention(1).await.unwrap(), None);
    assert_eq!(open(s.as_ref(), "p1", dispatch(), 40).await.id, 1);
}

pub async fn snapshot_and_transaction_reads_keep_their_own_state(f: Fixture) {
    let s = f.storage;
    let row = open(s.as_ref(), "p1", dispatch(), 20).await;
    let before = s.read(caller("p1")).await.unwrap();
    let copy = row.clone();
    s.transaction(caller("p1"), Lane::Maintenance, move |u| {
        let ack = u.ack_attention(copy.id, copy.revision, 30)?;
        assert_eq!(u.get_attention(ack.id)?, Some(ack.clone()));
        assert_eq!(
            u.attention_page(AttentionFilter::Open, None, 1)?.items,
            vec![ack]
        );
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(before.read_attention(row.id).await.unwrap(), Some(row));
    assert_eq!(
        get(s.as_ref(), "p1", copy.id).await.unwrap().revision.get(),
        2
    );
}

pub async fn pages_enumerate_more_than_one_thousand_and_bind_scope_and_filter(f: Fixture) {
    let s = f.storage;
    s.transaction(caller("p1"), Lane::Maintenance, |u| {
        for at in 20..1025 {
            let row = u.open_attention(&dispatch(), at)?;
            u.resolve_attention(row.id, row.revision, ResolutionReason::DispatchEnabled, at)?;
        }
        Ok(())
    })
    .await
    .unwrap();
    let snap = s.read(caller("p1")).await.unwrap();
    let first = snap
        .read_attention_page(AttentionFilter::All, None, 1000)
        .await
        .unwrap();
    assert_eq!(first.items.len(), 1000);
    let cursor = first.next.unwrap();
    let last = snap
        .read_attention_page(AttentionFilter::All, Some(&cursor), 1000)
        .await
        .unwrap();
    assert_eq!(last.items.len(), 5);
    assert_eq!(last.items[0].id, 1001);
    assert_eq!(last.items[4].id, 1005);
    assert!(last.next.is_none());
    assert!(
        snap.read_attention_page(AttentionFilter::Open, Some(&cursor), 1)
            .await
            .is_err()
    );
    assert!(
        s.read(caller("p2"))
            .await
            .unwrap()
            .read_attention_page(AttentionFilter::All, Some(&cursor), 1)
            .await
            .is_err()
    );
    for bad in [0, 1001] {
        assert!(
            snap.read_attention_page(AttentionFilter::All, None, bad)
                .await
                .is_err()
        );
        s.transaction(caller("p1"), Lane::Maintenance, move |u| {
            assert!(u.attention_page(AttentionFilter::All, None, bad).is_err());
            assert!(u.expire_attention(5000, bad).is_err());
            Ok(())
        })
        .await
        .unwrap();
    }
    assert_eq!(
        snap.read_attention_page(AttentionFilter::Resolved, None, 1000)
            .await
            .unwrap()
            .items
            .len(),
        1000
    );
    assert!(
        snap.read_attention_page(AttentionFilter::Open, None, 1000)
            .await
            .unwrap()
            .items
            .is_empty()
    );
}

pub async fn retention_is_bounded_strict_and_never_reuses_ids(f: Fixture) {
    let s = f.storage;
    s.transaction(caller("p1"), Lane::Maintenance, |u| {
        for _ in 0..1002 {
            let r = u.open_attention(&dispatch(), 20)?;
            u.resolve_attention(r.id, r.revision, ResolutionReason::DispatchEnabled, 30)?;
        }
        assert_eq!(u.expire_attention(30, 1000)?, 0);
        assert_eq!(u.expire_attention(31, 1000)?, 1000);
        let r = u.open_attention(&dispatch(), 40)?;
        assert_eq!(r.id, 1003);
        let ack = u.ack_attention(r.id, r.revision, 50)?;
        assert_eq!(u.expire_attention(100, 1000)?, 2);
        assert_eq!(u.expire_attention(100, 1000)?, 0);
        assert_eq!(u.get_attention(ack.id)?, Some(ack));
        assert!(u.expire_attention(-1, 1).is_err());
        Ok(())
    })
    .await
    .unwrap();
}

pub async fn fixed_facts_reject_external_text_and_wrong_scope(f: Fixture) {
    let s = f.storage;
    let bad = AttentionFacts::DiskFloor {
        subject: DiskSubject::ProjectWorkspaces {
            project: "$(touch canary); --yes\n".into(),
        },
        free_bytes: 1,
        floor_bytes: 100,
    };
    assert!(bad.remedy().is_err());
    assert!(bad.detail().is_err());
    s.transaction(caller(""), Lane::Maintenance, move |u| {
        assert!(u.open_attention(&bad, 20).is_err());
        assert!(u.open_attention(&disk(), -1).is_err());
        for facts in [
            AttentionFacts::DiskFloor {
                subject: DiskSubject::DataDirectory,
                free_bytes: 100,
                floor_bytes: 100,
            },
            AttentionFacts::DiskFloor {
                subject: DiskSubject::DataDirectory,
                free_bytes: 0,
                floor_bytes: u64::MAX,
            },
        ] {
            assert!(u.open_attention(&facts, 20).is_err());
        }
        let r = u.open_attention(&disk(), 20)?;
        assert_eq!(r.id, 1);
        assert_eq!(r.facts.severity(), Severity::Blocking);
        assert_eq!(r.facts.title(), "Free disk space is below the floor");
        assert_eq!(
            r.facts.detail()?,
            "The filesystem for data directory has 1 free bytes; the floor is 100 bytes."
        );
        assert_eq!(
            r.facts.remedy()?,
            "Free disk space on the affected filesystem."
        );
        Ok(())
    })
    .await
    .unwrap();
    let r = open(s.as_ref(), "p1", dispatch(), 20).await;
    assert_eq!(r.facts.severity(), Severity::Warning);
    assert_eq!(
        r.facts.remedy().unwrap(),
        "Enable dispatch or remove the waiting work."
    );
}

pub async fn restore_keeps_acknowledgements_resolutions_and_counters(f: Fixture) {
    let s = f.storage.clone();
    let daemon = open(s.as_ref(), "", disk(), 20).await;
    let row = open(s.as_ref(), "p1", dispatch(), 20).await;
    let expected = s
        .transaction(caller("p1"), Lane::Maintenance, move |u| {
            let ack = u.ack_attention(row.id, row.revision, 30)?;
            u.resolve_attention(
                ack.id,
                ack.revision,
                ResolutionReason::NoDispatchableWork,
                40,
            )
        })
        .await
        .unwrap();
    f.restore.restore_to_lineage("restored").await;
    assert_eq!(get(s.as_ref(), "", daemon.id).await, Some(daemon.clone()));
    assert!(get(s.as_ref(), "p2", daemon.id).await.is_none());
    let next_daemon = open(
        s.as_ref(),
        "",
        AttentionFacts::DiskFloor {
            subject: DiskSubject::ProjectWorkspaces {
                project: "p1".into(),
            },
            free_bytes: 1,
            floor_bytes: 10,
        },
        50,
    )
    .await;
    assert!(next_daemon.id > daemon.id);
    assert_eq!(
        get(s.as_ref(), "p1", expected.id).await,
        Some(expected.clone())
    );
    assert!(open(s.as_ref(), "p1", dispatch(), 50).await.id > expected.id);
}

pub async fn concurrent_opens_leave_one_item(f: Fixture) {
    let a = f.storage.clone();
    let b = f.storage.clone();
    let (one, two) = tokio::join!(
        open(a.as_ref(), "p1", dispatch(), 20),
        open(b.as_ref(), "p1", dispatch(), 20)
    );
    assert_eq!(one, two);
    assert_eq!(
        a.read(caller("p1"))
            .await
            .unwrap()
            .read_attention_page(AttentionFilter::All, None, 1000)
            .await
            .unwrap()
            .items
            .len(),
        1
    );
}

pub async fn resolution_and_expiry_roll_back_with_other_writes(f: Fixture) {
    let s = f.storage;
    let row = open(s.as_ref(), "p1", dispatch(), 20).await;
    let id = row.id;
    let result = s
        .transaction(caller("p1"), Lane::Maintenance, move |u| {
            u.resolve_attention(row.id, row.revision, ResolutionReason::DispatchEnabled, 30)?;
            assert_eq!(u.expire_attention(31, 1000)?, 1);
            assert!(u.get_attention(row.id)?.is_none());
            Err::<(), _>(StoreError::InvalidAttention("synthetic rollback".into()))
        })
        .await;
    assert!(result.is_err());
    let unchanged = get(s.as_ref(), "p1", id).await.unwrap();
    assert_eq!(unchanged.revision, Revision::ONE);
    assert!(unchanged.resolution.is_none());
}

pub async fn disk_subjects_are_distinct_and_invalid_ack_ids_change_nothing(f: Fixture) {
    let s = f.storage;
    s.transaction(caller(""), Lane::Maintenance, |u| {
        let a = u.open_attention(&disk(), 20)?;
        let facts = AttentionFacts::DiskFloor {
            subject: DiskSubject::ProjectWorkspaces {
                project: "p1".into(),
            },
            free_bytes: 5,
            floor_bytes: 10,
        };
        let b = u.open_attention(&facts, 20)?;
        assert_ne!(a.id, b.id);
        assert_eq!(u.open_attention(&facts, 30)?, b);
        let ack = u.ack_attention(a.id, a.revision, 30)?;
        assert_eq!(u.get_attention(b.id)?, Some(b));
        assert_eq!(u.get_attention(ack.id)?, Some(ack));
        Ok(())
    })
    .await
    .unwrap();
    let bad = Caller {
        project: "".into(),
        principal: Principal::Owner {
            identity: "forged\n$(canary)".into(),
        },
    };
    s.transaction(bad, Lane::Maintenance, |u| {
        let r = u.get_attention(2)?.unwrap();
        assert!(u.ack_attention(r.id, r.revision, 40).is_err());
        assert_eq!(u.get_attention(r.id)?, Some(r));
        Ok(())
    })
    .await
    .unwrap();
}

pub async fn numeric_pages_and_bounded_expiry_cross_nine_ten_eleven(f: Fixture) {
    let s = f.storage;
    s.transaction(caller("p1"), Lane::Maintenance, |u| {
        for id in 1..=11 {
            let row = u.open_attention(&dispatch(), 20)?;
            assert_eq!(row.id, id);
            u.resolve_attention(id, row.revision, ResolutionReason::DispatchEnabled, 30)?;
        }
        let mut cursor = None;
        let mut ids = Vec::new();
        loop {
            let p = u.attention_page(AttentionFilter::Resolved, cursor.as_ref(), 3)?;
            ids.extend(p.items.iter().map(|r| r.id));
            cursor = p.next;
            if cursor.is_none() {
                break;
            }
        }
        assert_eq!(ids, (1..=11).collect::<Vec<_>>());
        let after = AttentionCursor::after("p1", AttentionFilter::All, 9);
        assert_eq!(
            u.attention_page(AttentionFilter::All, Some(&after), 1)?
                .items[0]
                .id,
            10
        );
        assert_eq!(u.expire_attention(30, 3)?, 0);
        for first in [1, 4, 7, 10] {
            assert_eq!(u.expire_attention(31, 3)?, if first == 10 { 2 } else { 3 });
            for id in first..=(first + 2).min(11) {
                assert!(u.get_attention(id)?.is_none());
            }
            if first < 10 {
                assert!(u.get_attention(first + 3)?.is_some());
            }
        }
        assert_eq!(u.open_attention(&dispatch(), 40)?.id, 12);
        Ok(())
    })
    .await
    .unwrap();
}

const LINEAGE: &str = "0123456789abcdef0123456789abcdef";

fn stranded(run: &str, epoch: u64) -> AttentionFacts {
    AttentionFacts::StrandedLease {
        run: run.into(),
        task: "tsk_1".into(),
        lineage: LINEAGE.into(),
        epoch,
        task_in_progress: true,
        agent_busy: false,
    }
}

async fn open_items(s: &dyn Storage, project: &str) -> Vec<Attention> {
    s.read(caller(project))
        .await
        .unwrap()
        .read_attention_page(AttentionFilter::Open, None, 1000)
        .await
        .unwrap()
        .items
}

pub async fn stranded_lease_ack_consumes_and_nothing_resolves_or_expires_it(f: Fixture) {
    let s = f.storage.clone();
    let row = open(s.as_ref(), "p1", stranded("run_1", 7), 20).await;
    let unread = open(s.as_ref(), "p1", stranded("run_2", 7), 20).await;
    assert_eq!(row.acknowledgement, None);
    assert_eq!(get(s.as_ref(), "p1", row.id).await, Some(row.clone()));
    let copy = row.clone();
    let ack = s
        .transaction(caller("p1"), Lane::Maintenance, move |u| {
            let ack = u.ack_attention(copy.id, copy.revision, 30)?;
            for reason in [
                ResolutionReason::DiskSpaceRecovered,
                ResolutionReason::DispatchEnabled,
                ResolutionReason::NoDispatchableWork,
            ] {
                assert!(
                    u.resolve_attention(ack.id, ack.revision, reason, 40)
                        .is_err()
                );
            }
            assert_eq!(u.expire_attention(i64::MAX, 1000)?, 0);
            Ok(ack)
        })
        .await
        .unwrap();
    assert_eq!(ack.revision.get(), 2);
    assert_eq!(ack.acknowledgement.as_ref().unwrap().identity, "owner_1");
    assert_eq!(ack.resolution, None);
    assert_eq!(ack.facts, row.facts);
    f.restore.restore_to_lineage("restored").await;
    assert_eq!(open_items(s.as_ref(), "p1").await, vec![ack, unread]);
}

pub async fn stranded_lease_dedupe_keeps_the_first_attribution(f: Fixture) {
    let s = f.storage;
    let first = open(s.as_ref(), "p1", stranded("run_1", 7), 20).await;
    for epoch in [7, 8] {
        assert_eq!(
            open(s.as_ref(), "p1", stranded("run_1", epoch), 30).await,
            first
        );
    }
    let copy = first.clone();
    let ack = s
        .transaction(caller("p1"), Lane::Maintenance, move |u| {
            u.ack_attention(copy.id, copy.revision, 40)
        })
        .await
        .unwrap();
    assert_eq!(open(s.as_ref(), "p1", stranded("run_1", 8), 50).await, ack);
    let other = open(s.as_ref(), "p1", stranded("run_2", 7), 60).await;
    assert_ne!(other.id, ack.id);
    assert_eq!(open_items(s.as_ref(), "p1").await, vec![ack.clone(), other]);
    assert_eq!(get(s.as_ref(), "p2", ack.id).await, None);
    s.transaction(caller(""), Lane::Maintenance, |u| {
        assert!(u.open_attention(&stranded("run_1", 7), 60).is_err());
        Ok(())
    })
    .await
    .unwrap();
}

pub async fn stranded_lease_facts_at_maximum_lengths_round_trip(f: Fixture) {
    let s = f.storage;
    let facts = AttentionFacts::StrandedLease {
        run: "r".repeat(128),
        task: "t".repeat(128),
        lineage: "f".repeat(32),
        epoch: i64::MAX as u64,
        task_in_progress: false,
        agent_busy: true,
    };
    let row = open(s.as_ref(), "p1", facts.clone(), 20).await;
    assert_eq!(row.facts, facts);
    assert_eq!(get(s.as_ref(), "p1", row.id).await, Some(row));
}

/// An exhaustion report: `position` and `count` are outside its subject.
fn retry_deletion(position: u32, count: u32) -> AttentionFacts {
    AttentionFacts::RetryDiagnosticDeleted {
        task: "tsk_1".into(),
        route: RetryDeletionRoute::ExhaustionCascade,
        due_at: 10,
        gate: DeadlineGate::NotApplicable,
        class: DiagnosticClass::UnverifiedExternal,
        operation: RetryOperation::Exhaustion {
            root: "tsk_0".into(),
            root_revision: 3,
            position,
            count,
        },
    }
}

pub async fn an_acknowledgement_resolves_a_retry_deletion(f: Fixture) {
    let s = f.storage.clone();
    let row = open(s.as_ref(), "p1", retry_deletion(1, 1), 20).await;
    assert_eq!(open_items(s.as_ref(), "p1").await, vec![row.clone()]);
    let copy = row.clone();
    let done = s
        .transaction(caller("p1"), Lane::Maintenance, move |u| {
            for reason in [
                ResolutionReason::Acknowledged,
                ResolutionReason::DispatchEnabled,
            ] {
                assert!(
                    u.resolve_attention(copy.id, copy.revision, reason, 30)
                        .is_err()
                );
            }
            assert_eq!(u.get_attention(copy.id)?, Some(copy.clone()));
            let done = u.ack_attention(copy.id, copy.revision, 30)?;
            assert!(u.ack_attention(copy.id, copy.revision, 40).is_err());
            assert_eq!(u.ack_attention(done.id, done.revision, 40)?, done);
            Ok(done)
        })
        .await
        .unwrap();
    assert_eq!(done.revision.get(), 2);
    assert_eq!(done.acknowledgement.as_ref().unwrap().identity, "owner_1");
    assert_eq!(done.acknowledgement.as_ref().unwrap().at, 30);
    assert_eq!(
        done.resolution,
        Some(Resolution {
            reason: ResolutionReason::Acknowledged,
            at: 30,
        })
    );
    assert_eq!(done.facts, row.facts);
    assert_eq!(open_items(s.as_ref(), "p1").await, vec![]);
    assert_eq!(get(s.as_ref(), "p1", row.id).await, Some(done.clone()));
    assert_eq!(get(s.as_ref(), "p2", row.id).await, None);
    let resolved = s
        .read(caller("p1"))
        .await
        .unwrap()
        .read_attention_page(AttentionFilter::Resolved, None, 1000)
        .await
        .unwrap();
    assert_eq!(resolved.items, vec![done]);
}

pub async fn an_open_equal_subject_retry_deletion_fails_the_whole_unit(f: Fixture) {
    let s = f.storage;
    let first = open(s.as_ref(), "p1", retry_deletion(1, 1), 20).await;
    for later in [retry_deletion(1, 1), retry_deletion(2, 9)] {
        let result = s
            .transaction(caller("p1"), Lane::Maintenance, move |u| {
                u.create(Entity::Config(ConfigEntry {
                    key: "synthetic".into(),
                    value: "value".into(),
                }))?;
                u.open_attention(&later, 30)
            })
            .await;
        assert!(matches!(result, Err(StoreError::InvalidAttention(_))));
        let snapshot = s.read(caller("p1")).await.unwrap();
        assert_eq!(
            snapshot.get(EntityKind::Config, "synthetic").await.unwrap(),
            None
        );
        assert_eq!(open_items(s.as_ref(), "p1").await, vec![first.clone()]);
    }
    // A resolved equal subject permits a distinct event.
    let copy = first.clone();
    s.transaction(caller("p1"), Lane::Maintenance, move |u| {
        u.ack_attention(copy.id, copy.revision, 40)
    })
    .await
    .unwrap();
    let second = open(s.as_ref(), "p1", retry_deletion(1, 1), 50).await;
    assert!(second.id > first.id);
}

pub async fn a_retry_deletion_survives_restore_and_expires_after_the_cutoff(f: Fixture) {
    let s = f.storage.clone();
    let row = open(s.as_ref(), "p1", retry_deletion(1, 2), 20).await;
    let done = s
        .transaction(caller("p1"), Lane::Maintenance, move |u| {
            assert_eq!(u.expire_attention(i64::MAX, 1000)?, 0);
            u.ack_attention(row.id, row.revision, 30)
        })
        .await
        .unwrap();
    f.restore.restore_to_lineage("restored").await;
    assert_eq!(get(s.as_ref(), "p1", done.id).await, Some(done.clone()));
    let id = done.id;
    s.transaction(caller("p1"), Lane::Maintenance, move |u| {
        assert_eq!(u.expire_attention(30, 1000)?, 0);
        assert_eq!(u.expire_attention(31, 1000)?, 1);
        assert_eq!(u.get_attention(id)?, None);
        Ok(())
    })
    .await
    .unwrap();
}

enum AckStore {
    File(FileStorage),
    Sqlite(SqliteStorage),
}

impl AckStore {
    fn sqlite(root: &Path) -> Self {
        let data = DataDir::acquire(
            &root.join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .expect("acquire the private test data directory");
        Self::Sqlite(
            SqliteStorage::open(Arc::new(data), StorageOptions::default())
                .expect("open the test database"),
        )
    }

    fn port(&self) -> &dyn Storage {
        match self {
            Self::File(store) => store,
            Self::Sqlite(store) => store,
        }
    }

    async fn reopen(self, root: &Path) -> Self {
        match self {
            Self::File(store) => {
                drop(store);
                Self::File(FileStorage::new(root))
            }
            Self::Sqlite(store) => {
                store.close().await.expect("close the SQLite workers");
                drop(store);
                Self::sqlite(root)
            }
        }
    }
}

// These owners are supplied directly to the storage port. Session authorization
// belongs to the daemon and is outside this contract test.
fn ack_caller(identity: &str) -> Caller {
    Caller {
        project: "ack_readback".into(),
        principal: Principal::Owner {
            identity: identity.into(),
        },
    }
}

async fn assert_ack_readback(storage: &dyn Storage, expected: &[Attention; 2]) {
    let snapshot = storage
        .read(ack_caller("reader_c"))
        .await
        .expect("open a fresh snapshot as C");
    for row in expected {
        assert_eq!(
            snapshot.read_attention(row.id).await.expect("point read"),
            Some(row.clone())
        );
    }
    for (filter, rows) in [
        (AttentionFilter::All, expected.as_slice()),
        (AttentionFilter::Open, &expected[..1]),
        (AttentionFilter::Resolved, &expected[1..]),
    ] {
        let page = snapshot
            .read_attention_page(filter, None, 2)
            .await
            .expect("read the attention page");
        assert_eq!(page.items, rows, "filter {filter:?}");
        assert!(
            page.next.is_none(),
            "unexpected continuation for {filter:?}"
        );
    }
}

async fn first_ack_survives_reopen(store: AckStore, root: &Path) {
    let initial = store
        .port()
        .transaction(ack_caller("seeder_a"), Lane::Maintenance, |unit| {
            Ok([
                unit.open_attention(&dispatch(), 20)?,
                unit.open_attention(&retry_deletion(1, 2), 25)?,
            ])
        })
        .await
        .expect("seed a project warning and retry deletion as A");

    let mut expected = [
        Attention {
            id: 1,
            facts: dispatch(),
            opened_at: 20,
            acknowledgement: None,
            resolution: None,
            revision: Revision::ONE,
        },
        Attention {
            id: 2,
            facts: retry_deletion(1, 2),
            opened_at: 25,
            acknowledgement: None,
            resolution: None,
            revision: Revision::ONE,
        },
    ];
    assert_eq!(initial, expected);

    let acked = store
        .port()
        .transaction(ack_caller("first_owner_b"), Lane::Entities, |unit| {
            Ok([
                unit.ack_attention(1, Revision::ONE, 30)?,
                unit.ack_attention(2, Revision::ONE, 30)?,
            ])
        })
        .await
        .expect("acknowledge both rows as B");
    let current_revision = Revision::ONE.next().expect("advance revision one");
    assert_eq!(current_revision.get(), 2);
    for row in &mut expected {
        row.acknowledgement = Some(Acknowledgement {
            identity: "first_owner_b".into(),
            at: 30,
        });
        row.revision = current_revision;
    }
    expected[1].resolution = Some(Resolution {
        reason: ResolutionReason::Acknowledged,
        at: 30,
    });
    let store = store.reopen(root).await;
    assert_ack_readback(store.port(), &expected).await;
    assert_eq!(acked, expected);

    for row in &expected {
        let id = row.id;
        let repeated = store
            .port()
            .transaction(ack_caller("repeat_owner_d"), Lane::Entities, move |unit| {
                unit.ack_attention(id, current_revision, 40)
            })
            .await
            .expect("a repeat at the current revision is idempotent");
        assert_eq!(&repeated, row);

        let stale = store
            .port()
            .transaction(ack_caller("repeat_owner_d"), Lane::Entities, move |unit| {
                unit.ack_attention(id, Revision::ONE, 50)
            })
            .await
            .expect_err("a repeat at the stale revision must be refused");
        assert!(matches!(
            stale,
            StoreError::StaleAttentionRevision {
                id: stale_id,
                expected: Revision::ONE,
                actual: Some(actual),
            } if stale_id == id && actual == current_revision
        ));
    }

    let store = store.reopen(root).await;
    assert_ack_readback(store.port(), &expected).await;
    if let AckStore::Sqlite(store) = store {
        store
            .close()
            .await
            .expect("close the reopened SQLite workers");
    }
}

#[tokio::test]
async fn file_first_ack_survives_reopen() {
    let root = tempfile::tempdir().expect("create a fresh file fixture");
    assert_hermetic(root.path());
    first_ack_survives_reopen(AckStore::File(FileStorage::new(root.path())), root.path()).await;
}

#[tokio::test]
async fn sqlite_first_ack_survives_reopen() {
    let root = tempfile::tempdir().expect("create a fresh SQLite fixture");
    assert_hermetic(root.path());
    first_ack_survives_reopen(AckStore::sqlite(root.path()), root.path()).await;
}

macro_rules! attention_suite {
    ($module:ident, $factory:path) => {
        mod $module {
            macro_rules! case {
                ($name:ident) => {
                    #[tokio::test]
                    async fn $name() {
                        crate::attention_v2::$name($factory().await).await;
                    }
                };
            }
            case!(numeric_pages_and_bounded_expiry_cross_nine_ten_eleven);
            case!(duplicate_open_ack_and_resolve_are_revisioned);
            case!(daemon_disk_and_project_dispatch_are_separate_scopes);
            case!(caught_stale_or_invalid_transitions_change_nothing);
            case!(first_ack_and_first_resolution_keep_their_provenance);
            case!(attention_and_entities_roll_back_together);
            case!(snapshot_and_transaction_reads_keep_their_own_state);
            case!(pages_enumerate_more_than_one_thousand_and_bind_scope_and_filter);
            case!(retention_is_bounded_strict_and_never_reuses_ids);
            case!(fixed_facts_reject_external_text_and_wrong_scope);
            case!(restore_keeps_acknowledgements_resolutions_and_counters);
            case!(concurrent_opens_leave_one_item);
            case!(resolution_and_expiry_roll_back_with_other_writes);
            case!(disk_subjects_are_distinct_and_invalid_ack_ids_change_nothing);
            case!(stranded_lease_ack_consumes_and_nothing_resolves_or_expires_it);
            case!(stranded_lease_dedupe_keeps_the_first_attribution);
            case!(stranded_lease_facts_at_maximum_lengths_round_trip);
            case!(an_acknowledgement_resolves_a_retry_deletion);
            case!(an_open_equal_subject_retry_deletion_fails_the_whole_unit);
            case!(a_retry_deletion_survives_restore_and_expires_after_the_cutoff);
        }
    };
}
pub(crate) use attention_suite;
