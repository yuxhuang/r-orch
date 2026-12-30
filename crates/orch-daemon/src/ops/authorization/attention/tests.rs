use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use orch_core::store::attention::{
    Attention, AttentionFacts, DeadlineGate, DiagnosticClass, ResolutionReason, RetryDeletionRoute,
    RetryOperation,
};
use orch_core::store::retries::{MAX_RETRY_ERROR_BYTES, Retry};
use orch_core::store::{self, Lane, Storage, StorageExt, StoreError};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::test_support::{CommitControl, CommitFault};
use orch_infra::sqlite::{
    ConnectionRole, SqliteStorage, StorageOptions, Synchronous, WriteOutcome, open_connection,
    test_support,
};
use orch_infra::storage::v2::FileStorage;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::RequestId;
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::v3::attention::{
    AttentionFrame, AttentionGetArgs, AttentionId, AttentionListArgs, AttentionRequest, Filter,
    continuation,
};
use orch_proto::v3::page::{Cursor, is_invalid_cursor};
use serde_json::{Value, json};

use super::*;
use crate::ops::authorization::tests::{PROJECT, assert_refused, owner, session, task, worker};

const MODES: [SessionMode; 3] = [
    SessionMode::Normal,
    SessionMode::ReadOnly,
    SessionMode::AllowDestructive,
];

fn cli() -> OpContext {
    session(CallerKind::Cli, SessionMode::Normal)
}

fn frame(request: AttentionRequest) -> AttentionFrame {
    AttentionFrame {
        id: RequestId(7.try_into().expect("the request id is nonzero")),
        req: request,
    }
}

fn list_args(filter: Filter) -> AttentionListArgs {
    AttentionListArgs {
        filter,
        limit: None,
        cursor: None,
        sort: None,
        with_count: true,
    }
}

fn item(id: u64) -> AttentionRequest {
    AttentionRequest::Get(AttentionGetArgs {
        id: AttentionId::try_from(id).expect("the attention id is valid"),
    })
}

fn body(reply: ReadReply) -> Value {
    let mut lines: Vec<_> = reply.lines().collect();
    assert_eq!(lines.len(), 1);
    let frame: Value = serde_json::from_slice(&lines.remove(0)).expect("the reply is JSON");
    assert_eq!(frame["id"], 7);
    assert_eq!(frame["commit_seq"], 41);
    frame["ok"].clone()
}

/// One admitted request whose restart debt is `debt`, or unknown for `None`.
/// Returns the reply body and how often the debt was observed.
async fn ask(
    storage: &dyn Storage,
    request: AttentionRequest,
    debt: Option<u64>,
) -> (Result<Value, ErrorBody>, usize) {
    let connection = cli();
    let binding = AttentionBinding::local_owner(&connection, PROJECT);
    let observed = AtomicUsize::new(0);
    let reply = binding
        .reply(
            PROJECT,
            &connection,
            frame(request),
            |caller, work| async move {
                let view = storage.read(caller).await.map_err(NativeReadError::Store)?;
                Ok(work(view.as_ref()).await)
            },
            || 41,
            |caller| {
                observed.fetch_add(1, Ordering::Relaxed);
                assert_eq!(caller.project, PROJECT);
                assert_eq!(
                    caller.principal,
                    Principal::Owner {
                        identity: "local_owner".into()
                    }
                );
                async move {
                    debt.ok_or_else(|| {
                        StoreError::Backend(orch_core::Error::other("restart debt is unknown"))
                    })
                }
            },
        )
        .await;
    (reply.map(body), observed.load(Ordering::Relaxed))
}

async fn list(storage: &dyn Storage, args: AttentionListArgs, debt: u64) -> Value {
    let (result, observed) = ask(storage, AttentionRequest::List(args), Some(debt)).await;
    assert_eq!(observed, 1);
    result.expect("the list is answered")
}

fn ids(page: &Value) -> Vec<u64> {
    page["items"]
        .as_array()
        .expect("the page has an items array")
        .iter()
        .map(|row| row["id"].as_u64().expect("the row has a numeric id"))
        .collect()
}

fn holder() -> Holder {
    Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    }
}

/// Both stores, each empty, with what the tests need to damage a record.
struct Stores {
    file: FileStorage,
    sqlite: SqliteStorage,
    data: Arc<DataDir>,
    root: tempfile::TempDir,
}

impl Stores {
    fn new() -> Self {
        Self::open(tempfile::tempdir().expect("a private store root"))
    }

    fn open(root: tempfile::TempDir) -> Self {
        let data = Self::lock(root.path());
        let sqlite = SqliteStorage::open(data.clone(), StorageOptions::default())
            .expect("the fixture database opens");
        Self::from_parts(root, data, sqlite)
    }

    fn with_sqlite_commit_control() -> (Self, CommitControl) {
        let root = tempfile::tempdir().expect("a private store root");
        let data = Self::lock(root.path());
        let (sqlite, control) = test_support::open(data.clone(), StorageOptions::default())
            .expect("the fixture database opens with synthetic commit control");
        (Self::from_parts(root, data, sqlite), control)
    }

    fn lock(root: &Path) -> Arc<DataDir> {
        Arc::new(DataDir::acquire(&root.join("sqlite"), &holder()).expect("the fixture data lock"))
    }

    fn from_parts(root: tempfile::TempDir, data: Arc<DataDir>, sqlite: SqliteStorage) -> Self {
        Self {
            file: FileStorage::new(root.path().join("files")),
            sqlite,
            data,
            root,
        }
    }

    async fn reopen(self) -> Self {
        let Self {
            file,
            sqlite,
            data,
            root,
        } = self;
        sqlite.close().await.expect("the fixture workers stop");
        drop(sqlite);
        drop(data);
        drop(file);
        Self::open(root)
    }

    async fn close(self) {
        self.sqlite.close().await.expect("the fixture workers stop");
    }

    fn both(&self) -> [&dyn Storage; 2] {
        [&self.file, &self.sqlite]
    }
}

fn stranded(run: usize) -> AttentionFacts {
    AttentionFacts::StrandedLease {
        run: format!("run_{run}"),
        task: format!("tsk_{run}"),
        lineage: "0123456789abcdef0123456789abcdef".into(),
        epoch: 3,
        task_in_progress: true,
        agent_busy: false,
    }
}

fn deleted_retry() -> AttentionFacts {
    AttentionFacts::RetryDiagnosticDeleted {
        task: RETRY_TASK.into(),
        route: RetryDeletionRoute::LocalClaim,
        due_at: RETRY_DUE,
        gate: DeadlineGate::Elapsed,
        class: DiagnosticClass::UnverifiedExternal,
        operation: RetryOperation::Claim {
            run: "run_2".into(),
            attempt: 2,
            epoch: 4,
        },
    }
}

async fn open(storage: &dyn Storage, project: &str, facts: Vec<AttentionFacts>) -> Vec<Attention> {
    storage
        .transaction(owner(project), Lane::Entities, move |unit| {
            facts
                .iter()
                .map(|facts| unit.open_attention(facts, 10))
                .collect()
        })
        .await
        .expect("the attention rows are opened")
}

async fn resolve(storage: &dyn Storage, row: Attention) {
    storage
        .transaction(owner(PROJECT), Lane::Entities, move |unit| {
            unit.resolve_attention(row.id, row.revision, ResolutionReason::DispatchEnabled, 11)
        })
        .await
        .expect("the fixture row is resolved");
}

#[tokio::test]
async fn an_empty_list_still_carries_the_observed_restart_debt_on_both_stores() {
    let stores = Stores::new();
    for storage in stores.both() {
        let page = list(storage, list_args(Filter::Open), 3).await;
        assert_eq!(
            page,
            json!({"items": [], "total": 0,
                   "admission": {"reason": "restart_recovery", "unresolved": 3}})
        );
        // Settled debt, read and found so, leaves the header out.
        let settled = list(storage, list_args(Filter::Open), 0).await;
        assert_eq!(settled, json!({"items": [], "total": 0}));
    }
}

#[tokio::test]
async fn pages_resume_in_numeric_order_with_the_filtered_total_on_both_stores() {
    let stores = Stores::new();
    for storage in stores.both() {
        let mut facts: Vec<_> = (1..=11).map(stranded).collect();
        facts.push(AttentionFacts::DispatchOffWithWork {
            waiting_tasks: 2,
            oldest_waiting_at: 1,
        });
        let mut rows = open(storage, PROJECT, facts).await;
        open(storage, "other", (20..40).map(stranded).collect()).await;
        // The dispatch record is resolved: id 12.
        resolve(storage, rows.pop().expect("the dispatch row is last")).await;

        let mut args = list_args(Filter::Open);
        args.limit = Some(5);
        let mut seen = Vec::new();
        let mut pages = 0;
        loop {
            let page = list(storage, args.clone(), 1).await;
            pages += 1;
            assert_eq!(page["total"], 11);
            assert_eq!(page["admission"]["unresolved"], 1);
            seen.extend(ids(&page));
            match page.get("next_cursor") {
                Some(next) => args.cursor = Cursor::new(next.as_str().expect("the cursor is text")),
                None => break,
            }
        }
        assert_eq!(pages, 3);
        assert_eq!(seen, (1..=11).collect::<Vec<_>>());

        // A resumed page with nothing left: no rows, the whole total, the header.
        let last = AttentionId::try_from(11).expect("the last id is valid");
        args.cursor = Some(continuation(PROJECT, Filter::Open, last).expect("the cursor is valid"));
        assert_eq!(
            list(storage, args, 2).await,
            json!({"items": [], "total": 11,
                   "admission": {"reason": "restart_recovery", "unresolved": 2}})
        );

        let resolved = list(storage, list_args(Filter::Resolved), 0).await;
        assert_eq!((ids(&resolved), &resolved["total"]), (vec![12], &json!(1)));
        assert_eq!(resolved["items"][0]["resolution"]["at"], 11);
        let all = list(storage, list_args(Filter::All), 0).await;
        assert_eq!(ids(&all), (1..=12).collect::<Vec<_>>());

        let mut uncounted = list_args(Filter::All);
        uncounted.with_count = false;
        uncounted.limit = Some(1);
        let page = list(storage, uncounted, 0).await;
        assert_eq!(ids(&page), [1]);
        assert!(page.get("total").is_none());

        // Id 20 exists only in the other project's records.
        for missing in [20, i64::MAX as u64] {
            let (result, observed) = ask(storage, item(missing), None).await;
            let error = result.unwrap_err();
            assert_eq!(
                (error.code, error.execution, observed),
                (ErrorCode::NotFound, Execution::NotExecuted, 0)
            );
        }
    }
}

#[tokio::test]
async fn a_cursor_outlives_the_row_it_stopped_at_on_both_stores() {
    let stores = Stores::new();
    for storage in stores.both() {
        let mut facts = vec![AttentionFacts::DispatchOffWithWork {
            waiting_tasks: 2,
            oldest_waiting_at: 1,
        }];
        facts.extend((2..=3).map(stranded));
        let mut rows = open(storage, PROJECT, facts).await;
        let mut args = list_args(Filter::Open);
        args.limit = Some(1);
        let first = list(storage, args.clone(), 0).await;
        assert_eq!((ids(&first), &first["total"]), (vec![1], &json!(3)));
        args.cursor = Cursor::new(
            first["next_cursor"]
                .as_str()
                .expect("the page has a cursor"),
        );

        // Row 1 leaves the filter between the two requests. The position holds,
        // and the total is that of the second request's own read.
        resolve(storage, rows.remove(0)).await;
        let second = list(storage, args, 0).await;
        assert_eq!((ids(&second), &second["total"]), (vec![2], &json!(2)));
    }
}

fn default_list_request() -> AttentionRequest {
    AttentionFrame::decode_list(br#"{"id":1,"req":{"op":"attention.list","args":{}}}"#)
        .expect("the default list request decodes")
        .req
}

const RETRY_TASK: &str = "tsk_1";
const RETRY_DUE: i64 = 5;
const RETRY_POINT: Option<(i64, Option<DiagnosticClass>)> =
    Some((RETRY_DUE, Some(DiagnosticClass::UnverifiedExternal)));
const ROLLBACK_CUT: &str = "synthetic cut after staging retry deletion and attention";

async fn seed_external_retry(storage: &dyn Storage) {
    storage
        .transaction(owner(PROJECT), Lane::Maintenance, |unit| {
            unit.put_retry(&Retry {
                task: RETRY_TASK.into(),
                attempt: 1,
                due_at: RETRY_DUE,
                error: "x".repeat(MAX_RETRY_ERROR_BYTES + 1),
            })
        })
        .await
        .expect("the external retry is seeded");
}

/// Stage only the storage effects. No claim or reply delivery runs here.
fn stage_retry_deletion(unit: &mut dyn store::UnitOfWork) -> store::Result<()> {
    assert_eq!(unit.retry_point(RETRY_TASK)?, RETRY_POINT);
    assert!(unit.delete_retry(RETRY_TASK)?);
    let staged = unit.open_attention(&deleted_retry(), 10)?;
    assert_eq!(unit.get_attention(staged.id)?, Some(staged));
    assert_eq!(unit.retry_point(RETRY_TASK)?, None);
    Ok(())
}

async fn sqlite_cut(stores: &Stores, control: &CommitControl, fault: CommitFault) {
    control
        .arm(fault)
        .expect("exactly one commit fault is armed");
    let receipt = stores
        .sqlite
        .retained_write(owner(PROJECT), Lane::Maintenance, None)
        .attempt(Box::new(stage_retry_deletion))
        .await
        .expect("the SQLite writer returns a settlement receipt");
    assert_eq!(receipt.outcome, WriteOutcome::Unknown);
    receipt
        .result
        .expect_err("the synthetic cut hides the transaction result");
}

async fn retry_point(storage: &dyn Storage) -> Option<(i64, Option<DiagnosticClass>)> {
    storage
        .transaction(owner(PROJECT), Lane::Maintenance, |unit| {
            unit.retry_point(RETRY_TASK)
        })
        .await
        .expect("the reopened store answers without reading the diagnostic")
}

#[tokio::test]
async fn a_rolled_back_retry_deletion_leaves_the_retry_and_no_fact_after_reopen() {
    let (stores, control) = Stores::with_sqlite_commit_control();
    for storage in stores.both() {
        seed_external_retry(storage).await;
    }
    let result = stores
        .file
        .transaction(owner(PROJECT), Lane::Maintenance, |unit| {
            stage_retry_deletion(unit)?;
            Err::<(), _>(StoreError::InvalidRetry(ROLLBACK_CUT.into()))
        })
        .await;
    assert!(matches!(result, Err(StoreError::InvalidRetry(reason)) if reason == ROLLBACK_CUT));
    sqlite_cut(&stores, &control, CommitFault::RolledBackUnknown).await;

    let reopened = stores.reopen().await;
    for storage in reopened.both() {
        assert_eq!(retry_point(storage).await, RETRY_POINT);
        assert_eq!(
            list(storage, list_args(Filter::All), 0).await,
            json!({"items": [], "total": 0}),
        );
    }
    reopened.close().await;
}

#[tokio::test]
async fn a_committed_retry_deletion_without_delivery_is_listed_and_shown_after_reopen() {
    let (stores, control) = Stores::with_sqlite_commit_control();
    for storage in stores.both() {
        seed_external_retry(storage).await;
    }
    stores
        .file
        .transaction(owner(PROJECT), Lane::Maintenance, stage_retry_deletion)
        .await
        .expect("both file effects commit before any reply is built");
    sqlite_cut(&stores, &control, CommitFault::CommittedUnknown).await;

    let reopened = stores.reopen().await;
    for storage in reopened.both() {
        assert_eq!(retry_point(storage).await, None);
        let (listed, observed) = ask(storage, default_list_request(), Some(0)).await;
        assert_eq!(observed, 1);
        let listed = listed.expect("a new owner session lists the fact");
        let found = ids(&listed);
        assert_eq!(found.len(), 1);
        let id = found[0];
        let expected = json!({
            "id": id,
            "facts": {
                "kind": "retry_diagnostic_deleted",
                "task": RETRY_TASK,
                "route": "local_claim",
                "due_at": RETRY_DUE,
                "gate": "elapsed",
                "class": "unverified_external",
                "operation": {"kind": "claim", "run": "run_2", "attempt": 2, "epoch": 4},
            },
            "opened_at": 10,
            "acknowledgement": null,
            "resolution": null,
            "revision": 1,
        });
        assert_eq!(listed, json!({"items": [expected.clone()]}));
        let (shown, observed) = ask(storage, item(id), None).await;
        assert_eq!(observed, 0);
        assert_eq!(shown.expect("a new owner session shows the fact"), expected);
    }
    reopened.close().await;
}

#[tokio::test]
async fn the_default_list_and_show_carry_the_retry_deletion_facts_on_both_stores() {
    let facts = json!({
        "kind": "retry_diagnostic_deleted",
        "task": "tsk_1",
        "route": "local_claim",
        "due_at": 5,
        "gate": "elapsed",
        "class": "unverified_external",
        "operation": {"kind": "claim", "run": "run_2", "attempt": 2, "epoch": 4},
    });
    let stores = Stores::new();
    for storage in stores.both() {
        open(storage, PROJECT, vec![deleted_retry()]).await;
        let (page, _) = ask(storage, default_list_request(), Some(0)).await;
        let page = page.expect("the default list is answered");
        assert_eq!(page["items"][0]["facts"], facts);

        // Show observes no restart debt, so an unknown one does not fail it.
        let (shown, observed) = ask(storage, item(1), None).await;
        assert_eq!(observed, 0);
        assert_eq!(
            shown.expect("the item is answered without debt"),
            json!({"id": 1, "facts": facts, "opened_at": 10,
                   "acknowledgement": null, "resolution": null, "revision": 1})
        );
    }
}

#[tokio::test]
async fn an_unknown_debt_fails_the_list_after_a_good_answer_on_both_stores() {
    let stores = Stores::new();
    for storage in stores.both() {
        open(storage, PROJECT, vec![stranded(1)]).await;
        let good = list(storage, list_args(Filter::Open), 4).await;
        assert_eq!(good["admission"]["unresolved"], 4);
        let (result, observed) = ask(
            storage,
            AttentionRequest::List(list_args(Filter::Open)),
            None,
        )
        .await;
        let error = result.unwrap_err();
        assert_eq!(observed, 1);
        assert_eq!(error.code, ErrorCode::General);
        assert_eq!(error.message.as_str(), "storage operation failed");
    }
}

/// The one file of the file store that holds the attention records.
fn attention_document(dir: &Path) -> Option<PathBuf> {
    std::fs::read_dir(dir)
        .expect("the fixture directory is readable")
        .find_map(|entry| {
            let path = entry.expect("the fixture entry is readable").path();
            if path.is_dir() {
                attention_document(&path)
            } else {
                std::fs::read_to_string(&path)
                    .is_ok_and(|text| text.contains("stranded_lease"))
                    .then_some(path)
            }
        })
}

/// A damaged record fails the list and its own show; it is never left out.
async fn assert_damage_fails(storage: &dyn Storage) {
    for request in [AttentionRequest::List(list_args(Filter::Open)), item(1)] {
        let (result, _) = ask(storage, request, Some(0)).await;
        let error = result.unwrap_err();
        assert!(
            matches!(error.code, ErrorCode::General | ErrorCode::InvalidArguments),
            "{error:?}"
        );
    }
}

#[tokio::test]
async fn a_damaged_record_is_an_error_and_not_a_shorter_list_on_both_stores() {
    let stores = Stores::new();
    for storage in stores.both() {
        open(storage, PROJECT, vec![stranded(1), stranded(2)]).await;
    }

    let writer = open_connection(&stores.data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("the fixture writer opens");
    writer
        .execute(
            "UPDATE attention SET facts_json = '{\"kind\":\"stranded_lease\"}' WHERE id = '1'",
            [],
        )
        .expect("the SQLite fixture record is damaged");
    assert_damage_fails(&stores.sqlite).await;

    let document = attention_document(&stores.root.path().join("files"))
        .expect("the fixture's attention document exists");
    let text = std::fs::read_to_string(&document).expect("the fixture document is readable");
    let damaged = text.replacen("0123456789abcdef0123456789abcdef", "damaged", 1);
    assert_ne!(damaged, text);
    std::fs::write(&document, damaged).expect("the file fixture record is damaged");
    assert_damage_fails(&stores.file).await;
}

#[tokio::test]
async fn a_bad_cursor_or_limit_is_refused_before_the_debt_is_observed() {
    let stores = Stores::new();
    let five = AttentionId::try_from(5).expect("the fixture id is valid");
    let cursors = [
        Cursor::new("attention:open:project:0").expect("the invalid cursor still fits"),
        Cursor::new("not a cursor").expect("the malformed cursor still fits"),
        continuation(PROJECT, Filter::All, five).expect("the other-filter cursor is valid"),
        continuation("other", Filter::Open, five).expect("the other-project cursor is valid"),
    ];
    for storage in stores.both() {
        for cursor in &cursors {
            let mut args = list_args(Filter::Open);
            args.cursor = Some(cursor.clone());
            let (result, observed) = ask(storage, AttentionRequest::List(args), Some(1)).await;
            assert!(
                is_invalid_cursor(&result.unwrap_err()),
                "{}",
                cursor.as_str()
            );
            assert_eq!(observed, 0);
        }
        for limit in [0, 1_001] {
            let mut args = list_args(Filter::Open);
            args.limit = Some(limit);
            let (result, observed) = ask(storage, AttentionRequest::List(args), Some(1)).await;
            assert_eq!(result.unwrap_err().code, ErrorCode::InvalidArguments);
            assert_eq!(observed, 0);
        }
    }
}

/// Both operations are refused, and take no ordinal, debt or storage.
async fn assert_shut(
    binding: &AttentionBinding,
    project: &str,
    connection: &OpContext,
    what: &str,
) {
    for request in [AttentionRequest::List(list_args(Filter::Open)), item(1)] {
        // Printed for the case that fails.
        println!("{what}");
        let result = binding
            .reply(
                project,
                connection,
                frame(request),
                |_, _| -> std::future::Ready<_> { panic!("a refused call asked for a snapshot") },
                || panic!("a refused call took a commit ordinal"),
                |_| -> std::future::Ready<store::Result<u64>> {
                    panic!("a refused call observed the restart debt")
                },
            )
            .await;
        assert_refused(result.map(body));
    }
}

#[tokio::test]
async fn a_refused_call_reaches_nothing_and_carries_no_header() {
    for kind in [
        CallerKind::Tui,
        CallerKind::Web,
        CallerKind::Agent,
        CallerKind::Mcp,
    ] {
        for mode in MODES {
            let connection = session(kind, mode);
            let binding = AttentionBinding::local_owner(&connection, PROJECT);
            assert_shut(
                &binding,
                PROJECT,
                &connection,
                &format!("{kind:?}, {mode:?}"),
            )
            .await;
        }
    }
    let connection = cli();
    for (what, caller) in [
        ("a worker", worker()),
        ("a task", task()),
        ("an owner of another project", owner("other")),
    ] {
        let binding = AttentionBinding {
            authenticated: Some(Authenticated {
                session_id: connection.session_id,
                caller,
                lease: None,
            }),
        };
        assert_shut(&binding, PROJECT, &connection, what).await;
    }
    let mut binding = AttentionBinding::local_owner(&connection, PROJECT);
    assert_shut(&binding, "other", &connection, "another served project").await;
    assert_shut(&binding, PROJECT, &cli(), "another connection").await;
    binding.retire();
    assert_shut(&binding, PROJECT, &connection, "retired").await;
}
