use super::*;
use crate::container::diagnostic_fixture::Fixture;
use orch_core::store::{
    Caller, CommitEvidence, Entity, EntityKind, Filter, Lane, PageRequest, Principal, ReadSnapshot,
    Record, Storage, StorageExt, StoreError, WriteWork,
};
use orch_domain::{OrchestratorEvent, TaskStatus};
fn caller() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "daemon".into(),
        },
    }
}
struct LateFailure(Arc<dyn Storage>);
#[async_trait::async_trait]
impl Storage for LateFailure {
    async fn read(&self, c: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.0.read(c).await
    }
    async fn write(&self, c: Caller, l: Lane, w: WriteWork) -> orch_core::store::Result<()> {
        self.0.write(c, l, w).await
    }
    async fn write_daemon_owned(
        &self,
        c: Caller,
        l: Lane,
        w: WriteWork,
        e: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        self.0
            .write_daemon_owned(
                c,
                l,
                Box::new(move |u| {
                    w(u)?;
                    Err(StoreError::Backend(orch_core::Error::other(
                        "injected after final intent",
                    )))
                }),
                e,
            )
            .await
    }
}
async fn fingerprint(storage: &dyn Storage) -> String {
    let view = storage.read(caller()).await.unwrap();
    let mut page = PageRequest::default();
    let mut rows = Vec::new();
    loop {
        let next = view
            .list(
                &Filter::Tasks {
                    status: None,
                    goal: None,
                },
                &page,
            )
            .await
            .unwrap();
        rows.extend(next.items);
        let Some(cursor) = next.next_cursor else {
            break;
        };
        page.cursor = Some(cursor);
    }
    format!(
        "{:?}",
        (
            rows,
            view.get(EntityKind::Goal, "goal").await.unwrap(),
            view.read_leases().await.unwrap(),
            view.read_pending_intents(0, 1000).await.unwrap(),
            view.read_retry("root").await.unwrap()
        )
    )
}
pub(super) async fn exhaustion_cascade_proof() {
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let root = f
            .storage
            .transaction(caller(), Lane::Entities, |u| {
                let goal = orch_domain::Goal {
                    id: "goal".into(),
                    title: "synthetic".into(),
                    description: String::new(),
                    status: orch_domain::GoalStatus::Active,
                    assignee: None,
                    created_at: "synthetic".into(),
                    updated_at: None,
                };
                u.create(Entity::Goal(Box::new(goal)))?;
                let mut root = orch_core::test_support::make_task();
                root.id = "root".into();
                root.status = TaskStatus::Retrying;
                root.assignee = None;
                root.attempts = 3;
                root.max_attempts = 3;
                root.goal_id = Some("goal".into());
                let row = u.create(Entity::Task(Box::new(root.clone())))?;
                u.put_retry(&orch_core::store::retries::Retry {
                    task: "root".into(),
                    attempt: 4,
                    due_at: 1000,
                    error: "original scheduling error".into(),
                })?;
                for n in 0..1001 {
                    let mut task = root.clone();
                    task.id = format!("dep{n:04}");
                    task.status = TaskStatus::Todo;
                    task.attempts = 0;
                    task.depends_on = vec![
                        "root".into(),
                        "root".into(),
                        format!("dep{:04}", if n == 0 { 1000 } else { n - 1 }),
                    ];
                    u.create(Entity::Task(Box::new(task)))?;
                }
                let mut sibling = root.clone();
                sibling.id = "sibling".into();
                sibling.status = TaskStatus::Todo;
                sibling.attempts = 0;
                u.create(Entity::Task(Box::new(sibling)))?;
                let mut terminal = root;
                terminal.id = "terminal".into();
                terminal.status = TaskStatus::Done;
                terminal.depends_on = vec!["root".into()];
                u.create(Entity::Task(Box::new(terminal)))?;
                Ok(row)
            })
            .await
            .unwrap();
        let before = fingerprint(f.storage.as_ref()).await;
        assert!(
            super::permanent_failure::exhausted(
                &LateFailure(f.storage.clone()),
                caller(),
                root.clone(),
                "budget exhausted".into(),
                2000
            )
            .await
            .is_err()
        );
        assert_eq!(
            fingerprint(f.storage.as_ref()).await,
            before,
            "late intent failure must roll back >1000 rows"
        );
        let events = super::permanent_failure::exhausted(
            f.storage.as_ref(),
            caller(),
            root.clone(),
            "budget exhausted".into(),
            2000,
        )
        .await
        .unwrap();
        assert_eq!(events.len(), 2003);
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, OrchestratorEvent::TaskCascadeFailed { .. }))
                .count(),
            1001
        );
        let view = f.storage.read(caller()).await.unwrap();
        assert!(view.read_retry("root").await.unwrap().is_none());
        for id in ["root", "dep0000", "dep1000"] {
            assert!(
                matches!(view.get(EntityKind::Task,id).await.unwrap().unwrap().entity,Entity::Task(t) if t.status==TaskStatus::Failed)
            );
        }
        assert!(
            matches!(view.get(EntityKind::Task,"sibling").await.unwrap().unwrap().entity,Entity::Task(t) if t.status==TaskStatus::Todo)
        );
        assert!(
            matches!(view.get(EntityKind::Task,"terminal").await.unwrap().unwrap().entity,Entity::Task(t) if t.status==TaskStatus::Done)
        );
        assert!(view.read_leases().await.unwrap().is_empty());
        assert!(matches!(view.get(EntityKind::Goal, "goal").await.unwrap(),
            Some(Record { entity: Entity::Goal(goal), .. }) if goal.status == orch_domain::GoalStatus::Active));
        drop(view);
        let after = fingerprint(f.storage.as_ref()).await;
        assert!(
            super::permanent_failure::exhausted(
                f.storage.as_ref(),
                caller(),
                root,
                "budget exhausted".into(),
                2000
            )
            .await
            .is_err()
        );
        assert_eq!(
            fingerprint(f.storage.as_ref()).await,
            after,
            "stale duplicate must not publish more effects"
        );
        if let Some(sql) = &f.sqlite {
            sql.close().await.unwrap();
        }
        eprintln!(
            "R39_EXHAUSTION kind={kind} dependents=1001 duplicate_safe=true late_rollback=true no_spawn=true"
        );
    }
}
