//! One inactive `context.expire` step.

#![allow(dead_code, reason = "inactive: no maintenance job calls this yet")]

use orch_core::store::{
    Caller, Entity, Filter, Lane, PageRequest, Result, Sort, Storage, StorageExt,
};

const BATCH_SIZE: usize = 100;

/// Delete at most one batch in the caller's project. Expiry is compared as
/// text, as in 1.0. A missing expiry or one equal to `now` is kept.
pub(crate) async fn expire(storage: &dyn Storage, caller: Caller, now: &str) -> Result<usize> {
    delete_expired(
        storage,
        caller,
        Filter::Context { live_at: None },
        |entity| {
            matches!(entity, Entity::Context(entry)
            if entry.expires_at.as_deref().is_some_and(|expiry| expiry < now))
        },
    )
    .await
}

/// Shared scan and write for context and message expiry. Keep the opaque cursor
/// on the original snapshot, where its anchor cannot be removed by a writer.
/// Only the bounded set of candidate keys crosses into the write transaction.
pub(super) async fn delete_expired(
    storage: &dyn Storage,
    caller: Caller,
    filter: Filter,
    is_expired: impl Fn(&Entity) -> bool + Send,
) -> Result<usize> {
    let kind = filter.kind();
    let snapshot = storage.read(caller.clone()).await?;
    let mut request = PageRequest {
        limit: BATCH_SIZE,
        sort: Sort::Id,
        ..PageRequest::default()
    };
    let mut candidates = Vec::new();
    while candidates.len() < BATCH_SIZE {
        let page = snapshot.list(&filter, &request).await?;
        let remaining = BATCH_SIZE - candidates.len();
        candidates.extend(
            page.items
                .into_iter()
                .filter(|row| is_expired(&row.entity))
                .take(remaining)
                .map(|row| (row.entity.id().to_owned(), row.revision, row.position)),
        );
        let Some(next) = page.next_cursor else {
            break;
        };
        request.cursor = Some(next);
    }
    drop(snapshot);
    if candidates.is_empty() {
        return Ok(0);
    }

    storage
        .transaction(caller, Lane::Maintenance, move |unit| {
            let mut deleted = 0;
            for (id, revision, position) in candidates {
                // A recreate can reuse revision one, but cannot reuse position.
                if unit
                    .get(kind, &id)?
                    .is_some_and(|row| row.revision == revision && row.position == position)
                {
                    unit.delete(kind, &id, revision)?;
                    deleted += 1;
                }
            }
            Ok(deleted)
        })
        .await
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use std::sync::Arc;

    use async_trait::async_trait;
    use orch_core::storage::ContextEntry;
    use orch_core::store::fake::FakeStorage;
    use orch_core::store::{
        CommitEvidence, EntityKind, Principal, ReadSnapshot, Record, WriteWork,
    };

    pub(crate) const NOW: &str = "2026-01-02T01:00:00.000Z";
    pub(crate) const OLD: &str = "2000-not-a-date";
    pub(crate) const FUTURE: &str = "2026-01-02T01:00:00.001Z";

    pub(crate) fn caller(project: &str) -> Caller {
        Caller {
            project: project.into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    pub(crate) async fn seed(storage: &FakeStorage, project: &str, entities: Vec<Entity>) {
        storage
            .transaction(caller(project), Lane::Entities, move |unit| {
                for entity in entities {
                    unit.create(entity)?;
                }
                Ok(())
            })
            .await
            .unwrap();
    }

    pub(crate) async fn rows(storage: &FakeStorage, project: &str, filter: &Filter) -> Vec<Record> {
        storage
            .read(caller(project))
            .await
            .unwrap()
            .list(
                filter,
                &PageRequest {
                    limit: 1_000,
                    sort: Sort::Id,
                    ..PageRequest::default()
                },
            )
            .await
            .unwrap()
            .items
    }

    pub(crate) enum Intervention {
        RollBack(EntityKind),
        Replace(Box<(Entity, Entity)>),
        NoWrite,
    }

    /// Intervene after the scan, between reading candidates and applying the batch.
    pub(crate) struct Interposed<'a>(pub(crate) &'a FakeStorage, pub(crate) Intervention);

    #[async_trait]
    impl Storage for Interposed<'_> {
        async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>> {
            self.0.read(caller).await
        }

        async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> Result<()> {
            assert_eq!(lane, Lane::Maintenance);
            match &self.1 {
                Intervention::RollBack(kind) => {
                    let kind = *kind;
                    self.0
                        .write(
                            caller,
                            lane,
                            Box::new(move |unit| {
                                work(unit)?;
                                for id in ["first", "second"] {
                                    assert!(unit.get(kind, id)?.is_none());
                                }
                                Err(orch_core::Error::other("injected after both deletes").into())
                            }),
                        )
                        .await
                }
                Intervention::Replace(rows) => {
                    let (update, recreate) = rows.as_ref().clone();
                    self.0
                        .transaction(caller.clone(), Lane::Entities, move |unit| {
                            let old = unit.get(update.kind(), update.id())?.unwrap();
                            unit.update(update, old.revision)?;
                            let old = unit.get(recreate.kind(), recreate.id())?.unwrap();
                            unit.delete(recreate.kind(), recreate.id(), old.revision)?;
                            let new = unit.create(recreate)?;
                            assert_eq!(new.revision, old.revision);
                            assert_ne!(new.position, old.position);
                            Ok(())
                        })
                        .await?;
                    self.0.write(caller, lane, work).await
                }
                Intervention::NoWrite => panic!("a no-op scan should not submit a write"),
            }
        }

        async fn write_daemon_owned(
            &self,
            _: Caller,
            _: Lane,
            _: WriteWork,
            _: Arc<dyn CommitEvidence>,
        ) -> Result<()> {
            panic!("the expiry step uses a single maintenance transaction");
        }
    }

    const FILTER: Filter = Filter::Context { live_at: None };

    fn context(id: &str, expires: Option<&str>) -> Entity {
        Entity::Context(ContextEntry {
            key: id.into(),
            value: "synthetic".into(),
            created_at: NOW.into(),
            updated_at: NOW.into(),
            ttl_ms: None,
            expires_at: expires.map(Into::into),
        })
    }

    #[tokio::test]
    async fn context_pages_past_kept_rows_and_makes_bounded_progress() {
        let storage = FakeStorage::default();
        let kept = (0..=BATCH_SIZE).map(|n| context(&format!("a{n:03}"), None));
        let due = (0..=BATCH_SIZE).map(|n| context(&format!("z{n:03}"), Some(OLD)));
        let boundary = [context("equal", Some(NOW)), context("future", Some(FUTURE))];
        seed(&storage, "other", vec![context("z000", Some(OLD))]).await;
        let foreign = rows(&storage, "other", &FILTER).await;
        seed(
            &storage,
            "project",
            kept.chain(boundary).chain(due).collect(),
        )
        .await;
        let before = rows(&storage, "project", &FILTER).await;
        let remaining = before.len() - BATCH_SIZE - 1;

        for (deleted, left) in [(BATCH_SIZE, remaining + 1), (1, remaining)] {
            assert_eq!(
                expire(&storage, caller("project"), NOW).await.unwrap(),
                deleted
            );
            let mut expected = before[..remaining].to_vec();
            if left > remaining {
                expected.push(before.last().unwrap().clone());
            }
            assert_eq!(rows(&storage, "project", &FILTER).await, expected);
        }
        let replay = Interposed(&storage, Intervention::NoWrite);
        assert_eq!(expire(&replay, caller("project"), NOW).await.unwrap(), 0);
        assert_eq!(
            rows(&storage, "project", &FILTER).await,
            before[..remaining]
        );
        assert_eq!(rows(&storage, "other", &FILTER).await, foreign);
    }

    #[tokio::test]
    async fn context_rolls_back_the_batch_and_keeps_changed_rows() {
        let storage = FakeStorage::default();
        seed(
            &storage,
            "project",
            ["first", "second", "third"]
                .map(|id| context(id, Some(OLD)))
                .to_vec(),
        )
        .await;
        let before = rows(&storage, "project", &FILTER).await;
        let rolled_back = Interposed(&storage, Intervention::RollBack(EntityKind::Context));
        let error = expire(&rolled_back, caller("project"), NOW)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("injected after both deletes"));
        assert_eq!(rows(&storage, "project", &FILTER).await, before);

        let updated = context("first", Some(FUTURE));
        // Even an eligible replacement with revision one belongs to a later pass.
        let recreated = context("second", Some(OLD));
        let replaced = Interposed(
            &storage,
            Intervention::Replace(Box::new((updated.clone(), recreated.clone()))),
        );
        assert_eq!(expire(&replaced, caller("project"), NOW).await.unwrap(), 1);
        let left = rows(&storage, "project", &FILTER).await;
        assert_eq!(
            left.iter().map(|row| &row.entity).collect::<Vec<_>>(),
            [&updated, &recreated]
        );
        assert_eq!(expire(&storage, caller("project"), NOW).await.unwrap(), 1);
    }
}
