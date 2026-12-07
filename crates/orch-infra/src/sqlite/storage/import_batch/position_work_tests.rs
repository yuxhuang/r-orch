//! Position allocation on the real import path, for every native family that
//! allocates one. The work of importing a single new row must not depend on how
//! many rows the project already retains, on a fresh import and on a resume in a
//! new process. Work is counted in SQLite virtual-machine instructions inside
//! the real writer transaction, not in time: wall-clock time is dominated by
//! commits and says nothing about whether a statement visits the retained rows.
use super::*;
use crate::data_dir::{DataDir, Holder, LockKind};
use crate::import::ImportRow;
use crate::sqlite::{agent_team_run, cctg};
use orch_core::storage::ContextEntry;
use orch_core::store::{ConfigEntry, Lane, TemplateEntry};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

const PROJECT: &str = "synthetic";
const SOURCE: &str = "/synthetic/source";

#[derive(Clone, Copy, Debug)]
enum Kind {
    Agent,
    Team,
    Context,
    Config,
    Template,
    Goal,
}
const KINDS: [Kind; 6] = [
    Kind::Agent,
    Kind::Team,
    Kind::Context,
    Kind::Config,
    Kind::Template,
    Kind::Goal,
];

impl Kind {
    fn table(self) -> &'static str {
        match self {
            Kind::Agent => "agents",
            Kind::Team => "teams",
            Kind::Context => "context_entries",
            Kind::Config => "project_config",
            Kind::Template => "templates",
            Kind::Goal => "goals",
        }
    }
    fn counter(self) -> &'static str {
        match self {
            Kind::Agent => "position:agent",
            Kind::Team => "position:team",
            Kind::Context => "position:context",
            Kind::Config => "position:config",
            Kind::Template => "position:template",
            Kind::Goal => "position:goal",
        }
    }
    /// The production statements that read the two ends of this family's
    /// positions, built by the allocator's own constructors.
    fn endpoints(self) -> [String; 2] {
        use agent_team_run::{Family as A, PositionEndpoint as AE};
        use cctg::{Family as C, PositionEndpoint as CE};
        match self {
            Kind::Agent => [AE::Min, AE::Max].map(|e| A::Agent.position_endpoint_sql(e)),
            Kind::Team => [AE::Min, AE::Max].map(|e| A::Team.position_endpoint_sql(e)),
            Kind::Context => [CE::Min, CE::Max].map(|e| C::Context.position_endpoint_sql(e)),
            Kind::Config => [CE::Min, CE::Max].map(|e| C::Config.position_endpoint_sql(e)),
            Kind::Template => [CE::Min, CE::Max].map(|e| C::Template.position_endpoint_sql(e)),
            Kind::Goal => [CE::Min, CE::Max].map(|e| C::Goal.position_endpoint_sql(e)),
        }
    }
    fn entity(self, n: u64) -> Entity {
        let id = format!("row{n:06}");
        match self {
            Kind::Agent => {
                let mut agent = orch_core::test_support::make_agent();
                agent.id = id;
                agent.config.approval_policy = None;
                Entity::Agent(Box::new(agent))
            }
            Kind::Team => Entity::Team(Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id, "name": "synthetic", "status": "active", "members": [],
                    "task_pool": [], "lead_agent_id": "absent", "created_at": "opaque",
                    "updated_at": "opaque", "config": {"auto_claim": false}
                }))
                .unwrap(),
            )),
            Kind::Context => Entity::Context(ContextEntry {
                key: id,
                value: "synthetic".into(),
                created_at: "2026-11-22T00:00:00.123Z".into(),
                updated_at: "2026-11-22T00:00:01.000Z".into(),
                ttl_ms: None,
                expires_at: None,
            }),
            Kind::Config => Entity::Config(ConfigEntry {
                key: id,
                value: "synthetic".into(),
            }),
            Kind::Template => Entity::Template(TemplateEntry {
                name: id,
                body: "synthetic".into(),
            }),
            Kind::Goal => Entity::Goal(Box::new(orch_domain::Goal {
                id: id.clone(),
                title: id,
                description: "synthetic".into(),
                status: orch_domain::GoalStatus::Active,
                assignee: None,
                created_at: "2026-11-22T00:00:00.123Z".into(),
                updated_at: None,
            })),
        }
    }
    fn row(self, n: u64) -> ImportRow {
        ImportRow {
            _custody: None,
            entity: self.entity(n),
            source_sha256: format!("{n:064x}"),
            run: None,
            task_source: None,
        }
    }
}

fn caller() -> Caller {
    Caller {
        project: PROJECT.into(),
        principal: Principal::Owner {
            identity: "local_owner".into(),
        },
    }
}

/// A storage whose writer counts the virtual-machine instructions it runs while
/// `armed` is set.
struct Rig {
    storage: SqliteStorage,
    ops: Arc<AtomicU64>,
    armed: Arc<AtomicBool>,
}
fn open(data: &Arc<DataDir>) -> Rig {
    let ops = Arc::new(AtomicU64::new(0));
    let armed = Arc::new(AtomicBool::new(false));
    let (counted, watching) = (ops.clone(), armed.clone());
    let storage = SqliteStorage::open(
        data.clone(),
        StorageOptions {
            writer_setup: Some(Box::new(move |connection| {
                connection
                    .progress_handler(
                        1,
                        Some(move || {
                            if watching.load(Ordering::Relaxed) {
                                counted.fetch_add(1, Ordering::Relaxed);
                            }
                            false
                        }),
                    )
                    .unwrap();
            })),
            ..Default::default()
        },
    )
    .unwrap();
    Rig {
        storage,
        ops,
        armed,
    }
}

/// Run one import batch in its own writer transaction and report how many
/// virtual-machine instructions it executed. When `fail` is set the transaction
/// is abandoned after the batch, as any failure before commit would.
async fn import(
    rig: &Rig,
    kind: Kind,
    rows: std::ops::RangeInclusive<u64>,
    fail: bool,
) -> (bool, u64) {
    let (ops, armed) = (rig.ops.clone(), rig.armed.clone());
    let batch = ImportBatch {
        source: SOURCE.into(),
        rows: rows.map(|n| kind.row(n)).collect(),
    };
    ops.store(0, Ordering::Relaxed);
    let attempt = rig
        .storage
        .retained_write(caller(), Lane::Entities, None)
        .attempt_unit(Box::new(move |unit| {
            armed.store(true, Ordering::Relaxed);
            let result = unit.apply_import_batch(batch, false);
            armed.store(false, Ordering::Relaxed);
            result?;
            if fail {
                return Err(backend("injected failure before commit"));
            }
            Ok(())
        }))
        .await
        .unwrap();
    (attempt.result.is_ok(), rig.ops.load(Ordering::Relaxed))
}

/// The virtual-machine steps of each production endpoint statement for one
/// project, read on the writer's own connection.
async fn endpoint_steps(rig: &Rig, kind: Kind) -> Vec<i32> {
    let steps = Arc::new(Mutex::new(Vec::new()));
    let out = steps.clone();
    rig.storage
        .retained_write(caller(), Lane::Entities, None)
        .attempt_unit(Box::new(move |unit| {
            for sql in kind.endpoints() {
                let mut statement = unit.tx.prepare(&sql).unwrap();
                statement.query_row([PROJECT], |_| Ok(())).unwrap();
                out.lock()
                    .unwrap()
                    .push(statement.get_status(rusqlite::StatementStatus::VmStep));
            }
            Ok(())
        }))
        .await
        .unwrap()
        .result
        .unwrap();
    steps.lock().unwrap().clone()
}

/// `(rows, max position, counter)` as the writer sees them.
async fn state(rig: &Rig, kind: Kind) -> (i64, Option<i64>, Option<i64>) {
    let seen = Arc::new(Mutex::new(None));
    let out = seen.clone();
    rig.storage
        .retained_write(caller(), Lane::Entities, None)
        .attempt_unit(Box::new(move |unit| {
            let table = kind.table();
            let (rows, max) = unit
                .tx
                .query_row(
                    &format!("SELECT count(*),max(position) FROM {table} WHERE project_id=?1"),
                    [PROJECT],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            let counter = unit
                .tx
                .query_row(
                    "SELECT value FROM counters WHERE project_id=?1 AND name=?2",
                    rusqlite::params![PROJECT, kind.counter()],
                    |r| r.get(0),
                )
                .optional()
                .unwrap();
            *out.lock().unwrap() = Some((rows, max, counter));
            Ok(())
        }))
        .await
        .unwrap()
        .result
        .unwrap();
    seen.lock().unwrap().take().unwrap()
}

fn destination(root: &tempfile::TempDir) -> Arc<DataDir> {
    Arc::new(
        DataDir::acquire(
            &root.path().join("destination"),
            &Holder {
                kind: LockKind::Import,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "test".into(),
            },
        )
        .unwrap(),
    )
}

/// One new row costs the same at 256, 512 and 1,024 retained rows. A fresh
/// import adds it to the open writer's project; a resume reopens the destination
/// as a new process would, re-sends the last retained row (already imported, so
/// skipped) and adds the new one. The endpoint statements are measured apart from
/// the whole batch.
#[tokio::test(flavor = "multi_thread")]
async fn importing_one_row_costs_the_same_at_every_retained_size_on_every_family() {
    for kind in KINDS {
        let root = tempfile::tempdir().unwrap();
        let data = destination(&root);
        let mut rig = open(&data);
        let mut retained = 0_u64;
        let (mut fresh, mut resumed) = (Vec::new(), Vec::new());
        let mut endpoints = Vec::new();
        for size in [256_u64, 512, 1024] {
            while retained < size {
                let last = (retained + 256).min(size);
                let (ok, _) = import(&rig, kind, retained + 1..=last, false).await;
                assert!(ok, "{kind:?}");
                retained = last;
            }
            assert_eq!(
                state(&rig, kind).await,
                (size as i64, Some(size as i64), Some(size as i64)),
                "{kind:?}"
            );
            // Fresh: the next row in the same writer.
            let (ok, work) = import(&rig, kind, retained + 1..=retained + 1, false).await;
            assert!(ok, "{kind:?}");
            retained += 1;
            fresh.push(work);
            endpoints.push(endpoint_steps(&rig, kind).await);
            // Resume: a new process, the last retained row again, then one new row.
            rig.storage.close().await.unwrap();
            rig = open(&data);
            let (ok, work) = import(&rig, kind, retained..=retained + 1, false).await;
            assert!(ok, "{kind:?}");
            retained += 1;
            resumed.push(work);
            assert_eq!(
                state(&rig, kind).await,
                (
                    retained as i64,
                    Some(retained as i64),
                    Some(retained as i64)
                ),
                "{kind:?}"
            );
        }
        eprintln!(
            "{kind:?} VM instructions for one imported row at 256/512/1024 retained: \
             fresh={fresh:?} resume={resumed:?} endpoint steps (min,max)={endpoints:?}"
        );
        assert!(fresh[0] > 0 && resumed[0] > 0, "{kind:?}: nothing observed");
        for (path, work) in [("fresh", &fresh), ("resume", &resumed)] {
            assert_eq!(
                work[0], work[1],
                "{kind:?} {path} work grew 1x to 2x: {work:?}"
            );
            assert_eq!(
                work[1], work[2],
                "{kind:?} {path} work grew 2x to 4x: {work:?}"
            );
        }
        for steps in &endpoints {
            assert!(steps.iter().all(|s| *s < 40), "{kind:?}: {endpoints:?}");
        }
        assert!(
            endpoints.windows(2).all(|w| w[0] == w[1]),
            "{kind:?}: {endpoints:?}"
        );
        rig.storage.close().await.unwrap();
    }
}

/// A batch abandoned before commit takes no position: neither the rows nor the
/// counter survive, and the next batch is numbered as if it never ran.
#[tokio::test(flavor = "multi_thread")]
async fn an_abandoned_batch_leaves_no_row_or_counter_on_any_family() {
    for kind in KINDS {
        let root = tempfile::tempdir().unwrap();
        let data = destination(&root);
        let rig = open(&data);
        assert!(import(&rig, kind, 1..=3, false).await.0);
        assert_eq!(state(&rig, kind).await, (3, Some(3), Some(3)), "{kind:?}");
        let (committed, work) = import(&rig, kind, 4..=9, true).await;
        assert!(!committed && work > 0, "{kind:?}");
        assert_eq!(state(&rig, kind).await, (3, Some(3), Some(3)), "{kind:?}");
        assert!(import(&rig, kind, 4..=5, false).await.0);
        assert_eq!(state(&rig, kind).await, (5, Some(5), Some(5)), "{kind:?}");
        rig.storage.close().await.unwrap();
    }
}
