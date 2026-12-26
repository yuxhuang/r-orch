use super::*;
use crate::container::diagnostic_fixture::Fixture;
use orch_core::store::attention::{
    Attention, AttentionFacts, AttentionFilter, DeadlineGate, DiagnosticClass, RetryDeletionRoute,
    RetryOperation,
};
use orch_core::store::{
    Caller, CommitEvidence, Entity, EntityKind, Filter, Lane, PageRequest, Principal, ReadSnapshot,
    Record, Storage, StorageExt, StoreError, WriteWork,
};
use orch_domain::{OrchestratorEvent, TaskStatus};
use sha2::Digest;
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
                        "injected after the last write",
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
            "late failure must roll back >1000 rows"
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
    let end = source.find("fn tasks(").unwrap();
    let from = source
        .find("let mut page = PageRequest::default()")
        .unwrap();
    let to = source.find("struct Fallen").unwrap();
    let helper = &source[start..end];
    let listing = &source[from..to];
    assert!(listing.contains("unit.list("), "the row listing moved");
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
            // A removal left from before this exhaustion.
            u.add_intent(
                &orch_core::store::intents::IntentPayload::WorkspaceRemove {
                    task: "sibling".into(),
                },
                0,
            )?;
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
        let earlier = f
            .storage
            .read(caller())
            .await
            .unwrap()
            .read_pending_intents(0, 1000)
            .await
            .unwrap();
        assert_eq!(earlier.len(), 1, "{kind}");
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
        // No removal is asked for, and the earlier one is kept (E464).
        assert_eq!(
            view.read_pending_intents(0, 1000).await.unwrap(),
            earlier,
            "{kind}: intents"
        );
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

// ── R39 permanent failure of a running run: the finish of the last attempt ──

/// Every row the finish of `run` can publish, read on a fresh snapshot.
async fn finish_fingerprint(storage: &dyn Storage) -> String {
    let shared = fingerprint(storage).await;
    let view = storage.read(caller()).await.unwrap();
    format!(
        "{shared}{:?}",
        (
            view.get(EntityKind::Run, "run").await.unwrap(),
            view.get(EntityKind::Agent, "agent").await.unwrap(),
            view.read_run_usage("run").await.unwrap(),
            view.read_run_result("run").await.unwrap(),
            view.read_totals().await.unwrap(),
            view.read_event_gaps("run").await.unwrap(),
            view.read_retry("task").await.unwrap(),
        )
    )
}

/// Refuses the first daemon-owned write after its whole callback ran, and reads
/// the store before it lets any later one through.
struct RefuseFirstFinish {
    inner: Arc<dyn Storage>,
    intents: usize,
    writes: std::sync::atomic::AtomicUsize,
    staged_whole: Arc<std::sync::atomic::AtomicBool>,
    before_retry: std::sync::Mutex<Vec<String>>,
}
#[async_trait::async_trait]
impl Storage for RefuseFirstFinish {
    async fn read(&self, c: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(c).await
    }
    async fn write(&self, c: Caller, l: Lane, w: WriteWork) -> orch_core::store::Result<()> {
        self.inner.write(c, l, w).await
    }
    async fn write_daemon_owned(
        &self,
        c: Caller,
        l: Lane,
        w: WriteWork,
        e: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        if self
            .writes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            > 0
        {
            let state = finish_fingerprint(self.inner.as_ref()).await;
            self.before_retry.lock().unwrap().push(state);
            return self.inner.write_daemon_owned(c, l, w, e).await;
        }
        let (staged_whole, intents) = (self.staged_whole.clone(), self.intents);
        self.inner
            .write_daemon_owned(
                c,
                l,
                Box::new(move |u| {
                    w(u)?;
                    let failed_run = matches!(u.get(EntityKind::Run, "run")?,
                        Some(Record { entity: Entity::Run(run), .. })
                            if run.status == orch_domain::RunStatus::Failed);
                    let failed_task = matches!(u.get(EntityKind::Task, "task")?,
                        Some(Record { entity: Entity::Task(task), .. })
                            if task.status == TaskStatus::Failed);
                    staged_whole.store(
                        failed_run
                            && failed_task
                            && u.get_lease("task")?.is_none()
                            && u.list_pending_intents(0, 2)?.len() == intents,
                        std::sync::atomic::Ordering::SeqCst,
                    );
                    Err(StoreError::Backend(orch_core::Error::other(
                        "injected after the finish was staged",
                    )))
                }),
                e,
            )
            .await
    }
}

#[tokio::test]
async fn a_last_attempt_finish_refused_late_publishes_nothing_and_its_retry_applies_once() {
    use super::finish::owner::{Disposition, FinishEvent, Owner};
    use crate::container::finish_spool::port::DecisionContext;
    use orch_core::store::intents::IntentPayload;
    use orch_domain::{AgentStatus, RunStatus};
    // The ordinary shape asks for no workspace removal. An explicit `failed`
    // decision may ask for it, so that shape also carries a workspace intent.
    for (kind, removes) in [
        ("file", false),
        ("file", true),
        ("sqlite", false),
        ("sqlite", true),
    ] {
        let case = format!("{kind} removes={removes}");
        let f = Fixture::new(kind).await;
        let mut record = super::finish::disposal_test_record(f.storage.as_ref()).await;
        record.policy.max_attempts = 1;
        record.policy.retry = None;
        if removes {
            record.policy.decision = Some(DecisionContext::ExplicitOverride);
            record.policy.completion_override = Some(TaskStatus::Failed);
            record.policy.remove_workspace = true;
        }
        record.last_event_number = Some(5);
        record.event_gaps = vec![(0, 5)];
        f.storage
            .transaction(caller(), Lane::Entities, |u| {
                u.create(Entity::Goal(Box::new(orch_domain::Goal {
                    id: "goal".into(),
                    title: "synthetic".into(),
                    description: String::new(),
                    status: orch_domain::GoalStatus::Active,
                    assignee: None,
                    created_at: "synthetic".into(),
                    updated_at: None,
                })))?;
                let row = u.get(EntityKind::Task, "task")?.unwrap();
                let Entity::Task(mut task) = row.entity else {
                    unreachable!()
                };
                task.max_attempts = 1;
                task.goal_id = Some("goal".into());
                u.update(Entity::Task(task), row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
        let view = f.storage.read(caller()).await.unwrap();
        let get = |kind, id| view.get(kind, id);
        let run_before = get(EntityKind::Run, "run").await.unwrap().unwrap();
        let task_before = get(EntityKind::Task, "task").await.unwrap().unwrap();
        let goal_before = get(EntityKind::Goal, "goal").await.unwrap().unwrap();
        assert!(view.read_lease("task").await.unwrap().is_some(), "{case}");
        drop(view);
        let before = finish_fingerprint(f.storage.as_ref()).await;

        let storage = Arc::new(RefuseFirstFinish {
            inner: f.storage.clone(),
            intents: usize::from(removes),
            writes: Default::default(),
            staged_whole: Default::default(),
            before_retry: Default::default(),
        });
        let spool = super::finish::disposal_test_spool(&f).await;
        let owner = Owner::new(
            storage.clone(),
            spool.clone(),
            caller(),
            record.lineage.clone(),
        );
        let settled = Arc::new(std::sync::Mutex::new(Vec::new()));
        *owner.finish_observer.lock().unwrap() = Some(Box::new({
            let (settled, storage) = (settled.clone(), storage.clone());
            move |event| {
                let step = match event {
                    FinishEvent::SettlementConsumed(_) => "consumed",
                    FinishEvent::Ack(..) => "acknowledged",
                    _ => return,
                };
                let writes = storage.writes.load(std::sync::atomic::Ordering::SeqCst);
                settled.lock().unwrap().push((step, writes));
            }
        }));

        assert_eq!(
            owner.submit(record.clone()).await,
            Ok(Disposition::Committed),
            "{case}"
        );
        assert!(
            storage
                .staged_whole
                .load(std::sync::atomic::Ordering::SeqCst),
            "{case}: the refusal must come after the whole finish was staged"
        );
        assert_eq!(
            *storage.before_retry.lock().unwrap(),
            vec![before],
            "{case}: a late refusal leaves every row as it was"
        );
        // Settlement is announced only after the second write, the retry.
        assert_eq!(
            *settled.lock().unwrap(),
            vec![("consumed", 2), ("acknowledged", 2)],
            "{case}"
        );

        let view = f.storage.read(caller()).await.unwrap();
        let run = view.get(EntityKind::Run, "run").await.unwrap().unwrap();
        assert_eq!(run.revision, run_before.revision.next().unwrap(), "{case}");
        let Entity::Run(run) = run.entity else {
            unreachable!()
        };
        assert_eq!(run.status, RunStatus::Failed, "{case}");
        assert_eq!(run.error, record.outcome.error, "{case}");
        let task = view.get(EntityKind::Task, "task").await.unwrap().unwrap();
        assert_eq!(
            task.revision,
            task_before.revision.next().unwrap(),
            "{case}"
        );
        assert!(
            matches!(task.entity, Entity::Task(t) if t.status == TaskStatus::Failed && t.attempts == 1),
            "{case}"
        );
        assert!(
            matches!(view.get(EntityKind::Agent, "agent").await.unwrap(),
                Some(Record { entity: Entity::Agent(agent), .. })
                    if agent.status == AgentStatus::Idle
                        && agent.current_task.is_none()
                        && agent.stats.total_runs == 1
                        && agent.stats.tasks_failed == 1),
            "{case}"
        );
        assert_eq!(
            view.get(EntityKind::Goal, "goal").await.unwrap(),
            Some(goal_before),
            "{case}: the goal is left as it was"
        );
        assert!(view.read_leases().await.unwrap().is_empty(), "{case}");
        assert!(view.read_retry("task").await.unwrap().is_none(), "{case}");
        let intents: Vec<_> = view
            .read_pending_intents(0, 2)
            .await
            .unwrap()
            .into_iter()
            .map(|intent| intent.payload)
            .collect();
        let removal = IntentPayload::WorkspaceRemove {
            task: "task".into(),
        };
        assert_eq!(
            intents,
            Vec::from_iter(removes.then_some(removal)),
            "{case}"
        );
        assert_eq!(
            view.read_run_usage("run").await.unwrap().as_ref(),
            Some(&record.usage),
            "{case}"
        );
        assert_eq!(
            view.read_run_result("run")
                .await
                .unwrap()
                .map(|r| r.summary),
            record.result,
            "{case}"
        );
        let totals = view.read_totals().await.unwrap();
        assert_eq!((totals.runs, totals.tasks_failed), (1, 1), "{case}");
        let gaps = view.read_event_gaps("run").await.unwrap();
        assert!(
            matches!(gaps.as_slice(), [gap] if gap.after_seq == 0 && gap.dropped == 5),
            "{case}: {gaps:?}"
        );
        drop(view);

        let after = finish_fingerprint(f.storage.as_ref()).await;
        owner.submit(record).await.unwrap();
        assert_eq!(
            finish_fingerprint(f.storage.as_ref()).await,
            after,
            "{case}: a replayed finish publishes nothing more"
        );
        owner.shutdown().await.unwrap();
        if let Some(sql) = &f.sqlite {
            sql.close().await.unwrap();
        }
    }
}

// ── Retry deletion reports ──

async fn attention(storage: &dyn Storage) -> Vec<Attention> {
    storage
        .read(caller())
        .await
        .unwrap()
        .read_attention_page(AttentionFilter::All, None, 1000)
        .await
        .unwrap()
        .items
}

#[tokio::test]
async fn an_exhaustion_reports_each_unproved_retry_it_deletes_on_every_store() {
    for (kind, class) in [
        // The plain fake keeps every text inline, so length alone decides.
        ("memory", DiagnosticClass::UnverifiedBudget),
        ("file", DiagnosticClass::UnverifiedExternal),
        ("sqlite", DiagnosticClass::UnverifiedExternal),
    ] {
        let f = Fixture::new(kind).await;
        let root = f
            .storage
            .transaction(caller(), Lane::Entities, |u| {
                let mut root = orch_core::test_support::make_task();
                root.id = "root".into();
                root.status = TaskStatus::Retrying;
                root.assignee = None;
                root.attempts = 3;
                root.max_attempts = 3;
                let row = u.create(Entity::Task(Box::new(root.clone())))?;
                for id in ["long", "short", "none"] {
                    let mut task = root.clone();
                    task.id = id.into();
                    task.status = TaskStatus::Todo;
                    task.attempts = 0;
                    task.depends_on = vec!["root".into()];
                    u.create(Entity::Task(Box::new(task)))?;
                }
                let long = "x".repeat(65_537);
                for (task, error) in [("root", &long), ("long", &long), ("short", &"ok".into())] {
                    u.put_retry(&orch_core::store::retries::Retry {
                        task: task.into(),
                        attempt: 4,
                        due_at: 1000,
                        error: error.clone(),
                    })?;
                }
                Ok(row)
            })
            .await
            .unwrap();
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
        assert_eq!(attention(f.storage.as_ref()).await, vec![], "{kind}");

        super::permanent_failure::exhausted(
            f.storage.as_ref(),
            caller(),
            root.clone(),
            "budget exhausted".into(),
            2000,
        )
        .await
        .unwrap();
        let report = |task: &str, route, position| AttentionFacts::RetryDiagnosticDeleted {
            task: task.into(),
            route,
            due_at: 1000,
            gate: DeadlineGate::NotApplicable,
            class,
            operation: RetryOperation::Exhaustion {
                root: "root".into(),
                root_revision: root.revision.get(),
                position,
                count: 2,
            },
        };
        let rows = attention(f.storage.as_ref()).await;
        assert_eq!(
            rows.iter().map(|r| r.facts.clone()).collect::<Vec<_>>(),
            [
                report("root", RetryDeletionRoute::ExhaustionRoot, 1),
                report("long", RetryDeletionRoute::ExhaustionCascade, 2),
            ],
            "{kind}"
        );
        assert!(rows.iter().all(|r| r.opened_at == 2000), "{kind}");
        let view = f.storage.read(caller()).await.unwrap();
        for id in ["root", "long", "short"] {
            assert_eq!(view.read_retry(id).await.unwrap(), None, "{kind}: {id}");
        }
        drop(view);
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
        assert_eq!(attention(f.storage.as_ref()).await, rows, "{kind}");
        if let Some(sql) = &f.sqlite {
            sql.close().await.unwrap();
        }
    }
}

/// Asks the unit's own commit evidence over a fresh snapshot, as a writer does
/// after an unknown commit. `refuse` fails the unit after its last write.
struct AskEvidence {
    inner: Arc<dyn Storage>,
    refuse: bool,
    answers: std::sync::Mutex<Vec<orch_core::store::Result<bool>>>,
}
#[async_trait::async_trait]
impl Storage for AskEvidence {
    async fn read(&self, c: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(c).await
    }
    async fn write(&self, c: Caller, l: Lane, w: WriteWork) -> orch_core::store::Result<()> {
        self.inner.write(c, l, w).await
    }
    async fn write_daemon_owned(
        &self,
        c: Caller,
        l: Lane,
        w: WriteWork,
        e: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        let refuse = self.refuse;
        let result = self
            .inner
            .write_daemon_owned(
                c.clone(),
                l,
                Box::new(move |u| {
                    w(u)?;
                    if refuse {
                        return Err(StoreError::Backend(orch_core::Error::other(
                            "injected after the last write",
                        )));
                    }
                    Ok(())
                }),
                e.clone(),
            )
            .await;
        let view = self.inner.read(c).await?;
        let answer = e.committed(view.as_ref()).await;
        self.answers.lock().unwrap().push(answer);
        result
    }
}

/// The settlement answers for a rollback and for a commit although the
/// diagnostic cannot be read: it never opens one.
#[tokio::test]
async fn an_exhaustion_settles_without_opening_a_damaged_diagnostic_on_every_store() {
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let text = "x".repeat(65_537);
        let error = text.clone();
        let root = f
            .storage
            .transaction(caller(), Lane::Entities, move |u| {
                let mut root = orch_core::test_support::make_task();
                root.id = "root".into();
                root.status = TaskStatus::Retrying;
                root.assignee = None;
                root.attempts = 3;
                root.max_attempts = 3;
                let row = u.create(Entity::Task(Box::new(root)))?;
                u.put_retry(&orch_core::store::retries::Retry {
                    task: "root".into(),
                    attempt: 4,
                    due_at: 1000,
                    error,
                })?;
                Ok(row)
            })
            .await
            .unwrap();
        // The plain fake holds the text inline: it has no object to lose.
        if kind != "memory" {
            let name = format!("{:x}", sha2::Sha256::digest(text.as_bytes()));
            let mut dirs = vec![f.root.path().to_path_buf()];
            let mut removed = 0;
            while let Some(dir) = dirs.pop() {
                for entry in std::fs::read_dir(dir).unwrap() {
                    let entry = entry.unwrap();
                    if entry.file_type().unwrap().is_dir() {
                        dirs.push(entry.path());
                    } else if entry.file_name() == name.as_str() {
                        std::fs::remove_file(entry.path()).unwrap();
                        removed += 1;
                    }
                }
            }
            assert_eq!(removed, 1, "{kind}");
            let view = f.storage.read(caller()).await.unwrap();
            assert!(view.read_retry("root").await.is_err(), "{kind}");
        }
        for refuse in [true, false] {
            let storage = AskEvidence {
                inner: f.storage.clone(),
                refuse,
                answers: Default::default(),
            };
            let result = super::permanent_failure::exhausted(
                &storage,
                caller(),
                root.clone(),
                "budget exhausted".into(),
                2000,
            )
            .await;
            assert_eq!(result.is_err(), refuse, "{kind}");
            let answers = storage.answers.into_inner().unwrap();
            assert!(
                matches!(answers.as_slice(), [Ok(committed)] if *committed != refuse),
                "{kind} {refuse}: {answers:?}"
            );
            let held = f
                .storage
                .transaction(caller(), Lane::Entities, |u| {
                    Ok(u.retry_point("root")?.is_some())
                })
                .await
                .unwrap();
            assert_eq!(held, refuse, "{kind}");
            assert_eq!(
                attention(f.storage.as_ref()).await.len(),
                usize::from(!refuse),
                "{kind} {refuse}"
            );
        }
        if let Some(sql) = &f.sqlite {
            sql.close().await.unwrap();
        }
    }
}
