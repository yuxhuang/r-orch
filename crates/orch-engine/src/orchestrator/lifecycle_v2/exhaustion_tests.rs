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

// ── R39 cascade indexing: rows are borrowed once, never copied per edge ──

const LARGE_TEXT: usize = 32 * 1024;

fn dense_task(id: &str, status: TaskStatus, depends_on: Vec<String>) -> orch_domain::Task {
    let mut task = orch_core::test_support::make_task();
    task.id = id.into();
    task.status = status;
    task.assignee = None;
    task.attempts = 0;
    task.max_attempts = 3;
    task.goal_id = Some("goal".into());
    task.description = format!("{id}:{}", "x".repeat(LARGE_TEXT));
    task.depends_on = depends_on;
    task
}

fn names(prefix: &str, range: impl Iterator<Item = usize>) -> Vec<String> {
    range.map(|n| format!("{prefix}{n:02}")).collect()
}

/// Rows in creation (list) order and the order the cascade must discover them.
///
/// Even `d` positions depend on `root` and every earlier `d`; odd ones on
/// every earlier `d` but not `root`. `d02` and `d00` trade IDs so that
/// sorting these tied siblings by ID would change discovery order.
/// `u` rows are unrelated and dense among themselves.
/// `shared` lists its parents in reverse; `g1` is created before
/// the `d` rows it hangs from and `g2` reaches it by a duplicate edge.
/// `done_mid` is a terminal barrier: `behind` is reachable only through it.
fn dense_graph() -> (Vec<orch_domain::Task>, Vec<String>) {
    let mut rows = vec![dense_task("root", TaskStatus::Retrying, vec![])];
    rows[0].attempts = 3;
    for n in 0..20 {
        rows.push(dense_task(
            &format!("u{n:02}"),
            TaskStatus::Todo,
            names("u", 0..n),
        ));
    }
    rows.push(dense_task("g1", TaskStatus::Todo, vec!["d29".into()]));
    let mut d_ids = names("d", 0..30);
    d_ids.swap(0, 2);
    for (n, id) in d_ids.iter().enumerate() {
        let mut deps = d_ids[..n].to_vec();
        if n % 2 == 0 {
            deps.insert(0, "root".into());
        }
        rows.push(dense_task(id, TaskStatus::Todo, deps));
    }
    rows.push(dense_task(
        "shared",
        TaskStatus::Todo,
        vec!["d07".into(), "d03".into()],
    ));
    rows.push(dense_task(
        "g2",
        TaskStatus::Todo,
        vec!["g1".into(), "g1".into()],
    ));
    rows.push(dense_task("done_mid", TaskStatus::Done, vec!["d01".into()]));
    rows.push(dense_task(
        "behind",
        TaskStatus::Todo,
        vec!["done_mid".into()],
    ));
    rows.push(dense_task(
        "terminal",
        TaskStatus::Done,
        vec!["root".into()],
    ));
    rows.push(dense_task("sibling", TaskStatus::Todo, vec![]));
    let mut order = vec!["root".into(), "d02".into(), "d00".into()];
    order.extend(names("d", (4..30).step_by(2)));
    order.extend(names("d", (1..30).step_by(2)));
    order.extend(["shared".into(), "g1".into(), "g2".into()]);
    (rows, order)
}

fn ids(rows: &[&Record]) -> Vec<String> {
    rows.iter().map(|row| row.entity.id().to_owned()).collect()
}

/// The clone-per-edge algorithm this change replaced, kept as the reference.
fn clone_per_edge_cascade(root: &Record, rows: &[Record]) -> Vec<String> {
    let mut reverse: std::collections::BTreeMap<String, Vec<Record>> = Default::default();
    for row in rows {
        if let Entity::Task(task) = &row.entity {
            for dependency in &task.depends_on {
                reverse
                    .entry(dependency.clone())
                    .or_default()
                    .push(row.clone());
            }
        }
    }
    let mut changed = vec![root.clone()];
    let mut queue = vec![root.entity.id().to_owned()];
    let mut visited = std::collections::BTreeSet::from([root.entity.id().to_owned()]);
    let mut head = 0;
    while head < queue.len() {
        let parent = queue[head].clone();
        head += 1;
        for row in reverse.get(&parent).into_iter().flatten() {
            let Entity::Task(task) = &row.entity else {
                unreachable!()
            };
            if orch_domain::is_terminal(task.status) || !visited.insert(task.id.clone()) {
                continue;
            }
            queue.push(task.id.clone());
            changed.push(row.clone());
        }
    }
    changed.iter().map(|r| r.entity.id().to_owned()).collect()
}

fn records(tasks: Vec<orch_domain::Task>) -> Vec<Record> {
    tasks
        .into_iter()
        .enumerate()
        .map(|(n, task)| Record {
            entity: Entity::Task(Box::new(task)),
            revision: orch_core::store::Revision::ONE,
            position: n as u64 + 1,
        })
        .collect()
}

#[test]
fn the_cascade_borrows_each_row_once_in_default_breadth_first_order() {
    let (tasks, expected) = dense_graph();
    let rows = records(tasks);
    let edges: usize = rows
        .iter()
        .map(|row| match &row.entity {
            Entity::Task(task) => task.depends_on.len(),
            _ => 0,
        })
        .sum();
    assert!(edges > 600, "the graph must stay dense: {edges} edges");
    let root = rows[0].clone();
    let changed = super::permanent_failure::cascade(&root, &rows);
    assert_eq!(ids(&changed), expected);
    // Each result is the root or a row of the listing itself: a per-edge copy
    // would sit at an address no listing row has.
    assert!(std::ptr::eq(changed[0], &root));
    for row in &changed[1..] {
        assert!(
            rows.iter().any(|listed| std::ptr::eq(*row, listed)),
            "{} is a copy, not a listed row",
            row.entity.id()
        );
    }
    assert_eq!(ids(&changed), clone_per_edge_cascade(&root, &rows));
}

#[test]
fn the_cascade_matches_the_clone_per_edge_reference_on_pseudo_random_graphs() {
    let statuses = TaskStatus::ALL;
    let mut seed = 0x2545_f491_4f6c_dd1d_u64;
    let mut next = move |bound: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed % bound as u64) as usize
    };
    for _ in 0..200 {
        let size = 2 + next(40);
        let tasks: Vec<_> = (0..size)
            .map(|n| {
                let deps = (0..next(6))
                    .map(|_| format!("t{:02}", next(size)))
                    .collect();
                let mut task = orch_core::test_support::make_task();
                task.id = format!("t{n:02}");
                task.status = statuses[next(statuses.len())];
                task.depends_on = deps;
                task
            })
            .collect();
        let rows = records(tasks);
        let root = rows[next(size)].clone();
        assert_eq!(
            ids(&super::permanent_failure::cascade(&root, &rows)),
            clone_per_edge_cascade(&root, &rows)
        );
    }
}

#[test]
fn the_cascade_source_holds_no_row_copy_per_edge() {
    let source = include_str!("permanent_failure.rs");
    let start = source.find("pub(super) fn cascade").unwrap();
    let end = source.find("pub(super) async fn exhausted").unwrap();
    let helper = &source[start..end];
    let from = source
        .find("let mut page = PageRequest::default()")
        .unwrap();
    let to = source.find("let changed = cascade(&root, &rows);").unwrap();
    let listing = &source[from..to];
    for (what, text) in [("cascade", helper), ("row listing", listing)] {
        // Match direct copy spellings in these slices, including whitespace
        // variants. Comments and strings can match, and copies through aliases,
        // macros or other helpers can escape this lexical check.
        let compact: String = text.chars().filter(|c| !c.is_whitespace()).collect();
        for copy in [
            ".clone()",
            "::clone(",
            ".cloned()",
            ".to_owned()",
            ".to_vec()",
            ".to_string()",
            "Vec<Record>>",
            "BTreeMap<String",
        ] {
            assert!(
                !compact.contains(copy),
                "{what} copies a row or key: {copy}"
            );
        }
    }
    assert!(helper.contains("BTreeMap<&str, Vec<&Record>>"));
}

async fn seed_dense(storage: &dyn Storage) -> (Record, Vec<Record>) {
    let (tasks, _) = dense_graph();
    storage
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
            let mut created = Vec::new();
            for task in tasks {
                created.push(u.create(Entity::Task(Box::new(task)))?);
            }
            u.put_retry(&orch_core::store::retries::Retry {
                task: "root".into(),
                attempt: 4,
                due_at: 1000,
                error: "original scheduling error".into(),
            })?;
            Ok((created[0].clone(), created))
        })
        .await
        .unwrap()
}

async fn task_rows(storage: &dyn Storage) -> Vec<Record> {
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
    rows
}

#[tokio::test]
async fn a_dense_large_text_cascade_keeps_order_revisions_and_rollback_on_every_store() {
    let (_, expected) = dense_graph();
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let (root, _) = seed_dense(f.storage.as_ref()).await;
        let before_rows = task_rows(f.storage.as_ref()).await;
        let inverted_siblings: Vec<_> = before_rows
            .iter()
            .filter(|row| matches!(row.entity.id(), "d02" | "d00"))
            .collect();
        let [first, second] = inverted_siblings.as_slice() else {
            panic!("{kind}: expected both inverted siblings");
        };
        let (Entity::Task(first_task), Entity::Task(second_task)) = (&first.entity, &second.entity)
        else {
            panic!("{kind}: expected task rows");
        };
        assert_eq!(
            (first_task.id.as_str(), second_task.id.as_str()),
            ("d02", "d00")
        );
        assert!(
            first.position < second.position,
            "{kind}: sibling positions"
        );
        assert_eq!(
            first_task.status, second_task.status,
            "{kind}: sibling status"
        );
        assert_eq!(
            first_task.updated_at, second_task.updated_at,
            "{kind}: sibling time"
        );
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
            "{kind}: a late failure must roll back the whole cascade"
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
        let mut want = Vec::new();
        for id in &expected {
            want.push(OrchestratorEvent::TaskStatusChanged {
                task_id: id.clone(),
                from: if id == "root" {
                    TaskStatus::Retrying
                } else {
                    TaskStatus::Todo
                },
                to: TaskStatus::Failed,
            });
            if id != "root" {
                want.push(OrchestratorEvent::TaskCascadeFailed {
                    task_id: id.clone(),
                    failed_dependency_id: "root".into(),
                    reason: "budget exhausted".into(),
                });
            }
        }
        assert_eq!(events, want, "{kind}: ordered events");
        let view = f.storage.read(caller()).await.unwrap();
        let removed: Vec<String> = view
            .read_pending_intents(0, 1000)
            .await
            .unwrap()
            .into_iter()
            .map(|intent| match intent.payload {
                orch_core::store::intents::IntentPayload::WorkspaceRemove { task } => task,
                other => panic!("{kind}: unexpected intent {other:?}"),
            })
            .collect();
        assert_eq!(removed, expected, "{kind}: ordered intents");
        assert!(view.read_retry("root").await.unwrap().is_none());
        drop(view);
        let after_rows = task_rows(f.storage.as_ref()).await;
        assert_eq!(after_rows.len(), before_rows.len());
        for old in &before_rows {
            let id = old.entity.id();
            let new = after_rows
                .iter()
                .find(|row| row.entity.id() == id)
                .unwrap_or_else(|| panic!("{kind}: {id} vanished"));
            if expected.iter().any(|e| e == id) {
                let (Entity::Task(old_task), Entity::Task(new_task)) = (&old.entity, &new.entity)
                else {
                    panic!("task rows")
                };
                assert_eq!(new_task.status, TaskStatus::Failed, "{kind}: {id}");
                assert_eq!(new.revision, old.revision.next().unwrap(), "{kind}: {id}");
                assert_eq!(new_task.description, old_task.description);
                assert_eq!(new_task.depends_on, old_task.depends_on);
            } else {
                assert_eq!(new, old, "{kind}: {id} must be untouched");
            }
        }
        if let Some(sql) = &f.sqlite {
            sql.close().await.unwrap();
        }
    }
}
