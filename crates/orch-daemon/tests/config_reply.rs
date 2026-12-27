//! Protocol 3 replies for the project's settings at the dispatcher (issue 1091;
//! spec R49, R70, R97, T21-O1), inactive: `config.prompt_mode.get`, `config.get`
//! and `config.definition.get`.

mod protocol3_support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use orch_core::store::leases::Lease;
use orch_core::store::{
    Caller, CommitEvidence, ConfigEntry, Entity, EntityKind, Lane, Principal, ReadSnapshot,
    Result as StoreResult, Storage, StorageExt, WriteWork,
};
use orch_daemon::ops::OpContext;
use orch_daemon::ops::authorization::{Authority, LeaseState};
use orch_daemon::ops::protocol3::{ReadReply, dispatch_get_reply};
use orch_domain::{OrchestratorConfig, get_by_path};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_infra::storage::config::validate_raw_config;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::{MAX_FRAME_BYTES, limits};
use orch_proto::handshake::{Caller as SessionCaller, CallerKind, Session, SessionMode};
use protocol3_support::*;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const AT: &str = "2026-01-10T00:00:00.000Z";
const SEQ: u64 = 9;
const PROMPT_MODE: &str = "defaults.agent.prompt_mode";

fn open(root: &std::path::Path) -> SqliteStorage {
    let data = DataDir::acquire(
        &root.join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: AT.into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap()
}

fn me() -> Caller {
    owner("me", "p")
}

/// Store the prompt mode row of `caller`'s project.
async fn set(storage: &SqliteStorage, caller: Caller, value: &str) {
    set_key(storage, caller, PROMPT_MODE, value).await;
}

/// Store the config row `key` of `caller`'s project.
async fn set_key(storage: &SqliteStorage, caller: Caller, key: &str, value: &str) {
    let row = Entity::Config(ConfigEntry {
        key: key.into(),
        value: value.into(),
    });
    storage
        .transaction(caller, Lane::Entities, move |unit| {
            unit.create(row).map(|_| ())
        })
        .await
        .unwrap();
}

async fn db(stored: Option<&str>) -> (tempfile::TempDir, SqliteStorage) {
    let root = tempfile::tempdir().unwrap();
    let storage = open(root.path());
    if let Some(value) = stored {
        set(&storage, me(), value).await;
    }
    (root, storage)
}

/// The reply to `op`, or the refusal, for `caller` in project `p`.
async fn read_as<S: Storage + ?Sized>(
    storage: &S,
    caller: &Caller,
    lease: Option<LeaseState<'_>>,
    op: &str,
    args: Value,
) -> Result<ReadReply, ErrorBody> {
    let session = OpContext::new(Session {
        caller: SessionCaller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: None,
        },
        mode: SessionMode::Normal,
    });
    let authority = Authority {
        project: "p",
        caller,
        session: Some(&session),
        lease,
    };
    let request = frame(&json!({"op": op, "args": args}).to_string());
    dispatch_get_reply(storage, &authority, &request, SEQ).await
}

/// The one line of the prompt mode reply, or the refusal.
async fn get_as<S: Storage + ?Sized>(
    storage: &S,
    caller: &Caller,
    lease: Option<LeaseState<'_>>,
) -> Result<Value, ErrorBody> {
    let reply = read_as(storage, caller, lease, "config.prompt_mode.get", json!({})).await?;
    let lines: Vec<Vec<u8>> = reply.lines().collect();
    assert_eq!(lines.len(), 1, "a mode is one frame");
    Ok(serde_json::from_slice(&lines[0]).unwrap())
}

fn answered(mode: &str) -> Value {
    json!({"id": 7, "ok": mode, "commit_seq": SEQ})
}

/// A storage that must not be read.
struct Unread;

#[async_trait::async_trait]
impl Storage for Unread {
    async fn read(&self, _: Caller) -> StoreResult<Box<dyn ReadSnapshot>> {
        panic!("a refused request reaches no storage")
    }
    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> StoreResult<()> {
        panic!("a read writes nothing")
    }
    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> StoreResult<()> {
        panic!("a read writes nothing")
    }
}

#[tokio::test]
async fn prompt_mode_get_answers_the_default_when_no_row_is_stored() {
    let (_root, storage) = db(None).await;
    assert_eq!(
        get_as(&storage, &me(), None).await.unwrap(),
        answered("normal")
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn prompt_mode_get_answers_each_stored_mode() {
    for mode in ["normal", "eco"] {
        let (_root, storage) = db(Some(&format!(r#""{mode}""#))).await;
        assert_eq!(get_as(&storage, &me(), None).await.unwrap(), answered(mode));
        storage.close().await.unwrap();
    }
}

/// A damaged row is not read as the default, and nothing of it is repeated, so
/// the refusal is bounded however long the stored text is.
#[tokio::test]
async fn prompt_mode_get_refuses_a_damaged_row_by_a_fixed_message() {
    let long = format!(r#""{}""#, "x".repeat(60_000));
    for stored in [r#""loud""#, "null", "eco", "", "7", long.as_str()] {
        let (_root, storage) = db(Some(stored)).await;
        let error = get_as(&storage, &me(), None).await.unwrap_err();
        assert_eq!(
            (error.code, error.execution, error.message.as_str()),
            (
                ErrorCode::General,
                Execution::NotExecuted,
                "the stored project prompt mode is not valid"
            )
        );
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn prompt_mode_get_sees_only_the_row_of_the_callers_project() {
    let (_root, storage) = db(None).await;
    set(&storage, owner("me", "q"), r#""eco""#).await;
    assert_eq!(
        get_as(&storage, &me(), None).await.unwrap(),
        answered("normal")
    );
    storage.close().await.unwrap();

    let (_root, storage) = db(Some(r#""eco""#)).await;
    set(&storage, owner("me", "q"), r#""loud""#).await;
    assert_eq!(
        get_as(&storage, &me(), None).await.unwrap(),
        answered("eco")
    );
    storage.close().await.unwrap();
}

/// Protocol 2 validates the whole configuration. This read takes one row, so
/// damage under another key of the same project does not refuse it, while the
/// same text under its own key does.
#[tokio::test]
async fn prompt_mode_get_is_refused_for_damage_of_its_own_row_only() {
    // Not JSON, so damaged under any key.
    const DAMAGED: &str = "eco";
    // One key that sorts before the prompt mode row and one that sorts after.
    const OTHERS: [&str; 2] = [
        "defaults.agent.approval_policy",
        "scheduling.poll_interval_ms",
    ];
    for (own, expected) in [
        (None, Ok(answered("normal"))),
        (Some(r#""eco""#), Ok(answered("eco"))),
        (
            Some(DAMAGED),
            Err("the stored project prompt mode is not valid"),
        ),
    ] {
        let (_root, storage) = db(own).await;
        for key in OTHERS {
            set_key(&storage, me(), key, DAMAGED).await;
        }
        let reply = get_as(&storage, &me(), None).await;
        assert_eq!(
            reply.as_ref().map_err(|error| error.message.as_str()),
            expected.as_ref().map_err(|message| *message),
            "{own:?}"
        );
        storage.close().await.unwrap();
    }
}

/// Permission is decided before storage is read. The task that holds its lease
/// is admitted, so each refusal below is one of the principal or the lease.
#[tokio::test]
async fn prompt_mode_get_authorizes_before_it_reads() {
    let current = Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lin".into(),
        epoch: 2,
        expires_at: T0 + 120_000,
    };
    let held = LeaseState {
        current: &current,
        lineage: &current.lineage,
        epoch: current.epoch,
        held_by_caller: true,
    };
    let task = task_principal("me", "p", "run_1", 2);
    let worker = Caller {
        principal: Principal::Worker {
            identity: "w".into(),
        },
        project: "p".into(),
    };
    let superseded = LeaseState { epoch: 1, ..held };
    for (caller, lease) in [
        (owner("me", "other"), None),
        (worker, Some(held)),
        (task.clone(), None),
        (task.clone(), Some(superseded)),
        (me(), Some(superseded)),
    ] {
        let error = get_as(&Unread, &caller, lease).await.unwrap_err();
        assert_eq!(
            (error.code, error.execution),
            (ErrorCode::NotPermitted, Execution::NotExecuted),
            "{caller:?}"
        );
    }

    let (_root, storage) = db(Some(r#""eco""#)).await;
    assert_eq!(
        get_as(&storage, &task, Some(held)).await.unwrap(),
        answered("eco")
    );
    storage.close().await.unwrap();
}

// -- config.get and config.definition.get -----------------------------------

const GET: &str = "config.get";
const DEFINITION: &str = "config.definition.get";
const LIMIT: &str = "scheduling.max_concurrent_agents";
const CEILING: usize = 96 * 1024 * 1024;

/// Every known setting and what a project with no rows has for it.
fn defaults() -> Vec<(&'static str, Option<Value>)> {
    vec![
        ("project.name", Some(json!("my-project"))),
        ("project.description", None),
        ("defaults.agent.adapter", Some(json!("claude"))),
        ("defaults.agent.approval_policy", Some(json!("auto"))),
        ("defaults.agent.max_turns", Some(json!(50))),
        ("defaults.agent.timeout_ms", Some(json!(3_600_000))),
        ("defaults.agent.stall_timeout_ms", Some(json!(600_000))),
        ("defaults.agent.workspace_mode", Some(json!("worktree"))),
        ("defaults.agent.prompt_mode", Some(json!("normal"))),
        ("defaults.task.max_attempts", Some(json!(3))),
        ("defaults.task.priority", Some(json!(3))),
        ("scheduling.poll_interval_ms", Some(json!(10_000))),
        (LIMIT, Some(json!(6))),
        ("scheduling.retry_base_delay_ms", Some(json!(10_000))),
        ("scheduling.retry_max_delay_ms", Some(json!(300_000))),
        ("prompt.template", None),
        ("prompt.system_template", None),
        ("prompt.user_template", None),
        ("peer.name", None),
        ("peer.listen", None),
        ("retention.events.success_days", Some(json!(90))),
        ("retention.events.failed_days", Some(json!(365))),
    ]
}

/// A row for every setting, none of them the default.
const STORED: [(&str, &str); 22] = [
    ("project.name", r#""p""#),
    ("project.description", r#""d""#),
    ("defaults.agent.adapter", r#""codex""#),
    ("defaults.agent.approval_policy", r#""manual""#),
    ("defaults.agent.max_turns", "7"),
    ("defaults.agent.timeout_ms", "8"),
    ("defaults.agent.stall_timeout_ms", "9"),
    ("defaults.agent.workspace_mode", r#""isolated""#),
    ("defaults.agent.prompt_mode", r#""eco""#),
    ("defaults.task.max_attempts", "4"),
    ("defaults.task.priority", "1"),
    ("scheduling.poll_interval_ms", "11"),
    ("run_cap", "12"),
    ("scheduling.retry_base_delay_ms", "13"),
    ("scheduling.retry_max_delay_ms", "14"),
    ("prompt.template", r#""t""#),
    ("prompt.system_template", r#""s""#),
    ("prompt.user_template", r#""u""#),
    ("peer.name", r#""n""#),
    ("peer.listen", r#""127.0.0.1:1""#),
    ("retention.events.success_days", "7"),
    ("retention.events.failed_days", r#""never""#),
];

const DEFAULT_DOCUMENT: &str = concat!(
    r#"{"project":{"name":"my-project"},"#,
    r#""defaults":{"agent":{"adapter":"claude","approval_policy":"auto","max_turns":50,"#,
    r#""timeout_ms":3600000,"stall_timeout_ms":600000,"workspace_mode":"worktree","#,
    r#""prompt_mode":"normal"},"task":{"max_attempts":3,"priority":3}},"#,
    r#""scheduling":{"poll_interval_ms":10000,"max_concurrent_agents":6,"#,
    r#""retry_base_delay_ms":10000,"retry_max_delay_ms":300000},"#,
    r#""retention":{"events":{"success_days":90,"failed_days":365}}}"#,
);

const STORED_DOCUMENT: &str = concat!(
    r#"{"project":{"name":"p","description":"d"},"#,
    r#""defaults":{"agent":{"adapter":"codex","approval_policy":"manual","max_turns":7,"#,
    r#""timeout_ms":8,"stall_timeout_ms":9,"workspace_mode":"isolated","#,
    r#""prompt_mode":"eco"},"task":{"max_attempts":4,"priority":1}},"#,
    r#""scheduling":{"poll_interval_ms":11,"max_concurrent_agents":12,"#,
    r#""retry_base_delay_ms":13,"retry_max_delay_ms":14},"#,
    r#""prompt":{"template":"t","system_template":"s","user_template":"u"},"#,
    r#""peer":{"name":"n","listen":"127.0.0.1:1"},"#,
    r#""retention":{"events":{"success_days":7,"failed_days":"never"}}}"#,
);

const PARENTS: [&str; 9] = [
    "project",
    "defaults",
    "defaults.agent",
    "defaults.task",
    "scheduling",
    "prompt",
    "peer",
    "retention",
    "retention.events",
];

async fn db_with(rows: &[(&str, &str)]) -> (tempfile::TempDir, SqliteStorage) {
    let (root, storage) = db(None).await;
    for (key, value) in rows {
        set_key(&storage, me(), key, value).await;
    }
    (root, storage)
}

/// What the lines of a reply carry.
struct Answer {
    parts: usize,
    /// The bytes of the terminal line, without its LF.
    terminal: usize,
    /// The bytes of the whole result.
    bytes: usize,
    result: Value,
}

/// Read a reply as a client does, checking the framing on the way.
fn answer(reply: &ReadReply) -> Answer {
    let mut lines: Vec<Vec<u8>> = reply.lines().collect();
    let last = lines.pop().expect("a terminal line");
    let mut raw = Vec::new();
    for (n, line) in lines.iter().enumerate() {
        assert!(line.len() - 1 <= MAX_FRAME_BYTES);
        let line: Value = serde_json::from_slice(line).unwrap();
        assert_eq!(line["part"]["n"], n);
        assert_eq!(line["part"]["kind"], "result_chunk");
        let span = STANDARD
            .decode(line["part"]["data"].as_str().unwrap())
            .unwrap();
        assert!(span.len() <= limits::MAX_CHUNK_BYTES);
        raw.extend(span);
    }
    let terminal = last.len() - 1;
    assert!(terminal <= MAX_FRAME_BYTES, "an oversized terminal line");
    let frame: Value = serde_json::from_slice(&last).unwrap();
    assert_eq!(frame["commit_seq"], SEQ);
    let (result, bytes) = if lines.is_empty() {
        let result = frame["ok"].clone();
        let bytes = serde_json::to_vec(&result).unwrap().len();
        (result, bytes)
    } else {
        let digest = sha256(&raw);
        assert_eq!(
            frame["ok"],
            json!({"streamed": true, "encoding": "json_utf8", "bytes": raw.len(), "sha256": digest})
        );
        (serde_json::from_slice(&raw).unwrap(), raw.len())
    };
    Answer {
        parts: lines.len(),
        terminal,
        bytes,
        result,
    }
}

fn sha256(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// The whole `config.get` result for `key`.
async fn get<S: Storage + ?Sized>(storage: &S, key: &str) -> Result<Value, ErrorBody> {
    let reply = read_as(storage, &me(), None, GET, json!({"key": key})).await?;
    Ok(answer(&reply).result)
}

/// The expected result: an unset setting has no `value` member at all.
fn config_value(key: &str, value: Option<Value>) -> Value {
    match value {
        Some(value) => json!({"key": key, "value": value}),
        None => json!({"key": key}),
    }
}

/// [`config_value`] of a setting read from a row written once.
fn stored_value(key: &str, value: Option<Value>) -> Value {
    let mut result = config_value(key, value);
    result["revision"] = json!(1);
    result
}

/// The document of `config.definition.get`, its digest checked over exactly the
/// returned bytes.
async fn document<S: Storage + ?Sized>(storage: &S) -> Result<String, ErrorBody> {
    let reply = read_as(storage, &me(), None, DEFINITION, json!({})).await?;
    Ok(checked_document(&answer(&reply).result))
}

fn checked_document(result: &Value) -> String {
    let document = result["document"].as_str().unwrap().to_owned();
    assert_eq!(result["digest"], sha256(document.as_bytes()));
    assert!(matches!(
        result["agent_limit_source"].as_str(),
        Some("default" | "stored")
    ));
    assert_eq!(
        result.as_object().expect("the result is an object").len(),
        3
    );
    document
}

#[tokio::test]
async fn config_reads_answer_a_project_without_rows_as_1_0_defaults() {
    let (_root, storage) = db_with(&[]).await;
    for (key, value) in defaults() {
        assert_eq!(
            get(&storage, key).await.unwrap(),
            config_value(key, value),
            "{key}"
        );
    }
    for parent in ["prompt", "peer"] {
        assert_eq!(get(&storage, parent).await.unwrap(), json!({"key": parent}));
    }
    assert_eq!(document(&storage).await.unwrap(), DEFAULT_DOCUMENT);
    storage.close().await.unwrap();
}

/// Every setting is read from its own row with its JSON type, and the document
/// does not depend on the order in which the rows were written.
#[tokio::test]
async fn config_reads_answer_every_stored_setting() {
    let expected: Value = serde_json::from_str(STORED_DOCUMENT).unwrap();
    let mut reversed = STORED;
    reversed.reverse();
    for rows in [STORED, reversed] {
        let (_root, storage) = db_with(&rows).await;
        assert_eq!(document(&storage).await.unwrap(), STORED_DOCUMENT);
        for (key, _) in defaults() {
            let value = get_by_path(&expected, key).cloned();
            assert!(value.is_some(), "{key}");
            assert_eq!(
                get(&storage, key).await.unwrap(),
                stored_value(key, value),
                "{key}"
            );
        }
        for parent in PARENTS {
            assert_eq!(
                get(&storage, parent).await.unwrap(),
                config_value(parent, get_by_path(&expected, parent).cloned()),
                "{parent}"
            );
        }
        storage.close().await.unwrap();
    }
}

/// The document is one that the 1.0 reader of a complete definition accepts.
#[test]
fn the_expected_documents_are_complete_definitions() {
    for document in [DEFAULT_DOCUMENT, STORED_DOCUMENT] {
        let value: Value = serde_json::from_str(document).unwrap();
        validate_raw_config(&value, true).unwrap();
        serde_json::from_value::<OrchestratorConfig>(value).unwrap();
    }
}

#[tokio::test]
async fn a_null_row_gives_no_value() {
    let (_root, storage) = db_with(&[
        ("project.description", "null"),
        ("prompt", "null"),
        ("prompt.system_template", "null"),
        ("peer.name", "null"),
        ("peer.listen", "null"),
    ])
    .await;
    for key in ["prompt", "prompt.template", "peer"] {
        assert_eq!(
            get(&storage, key).await.unwrap(),
            json!({"key": key}),
            "{key}"
        );
    }
    // An unset leaf with a row has no value and keeps the row's revision.
    for key in [
        "project.description",
        "prompt.system_template",
        "peer.name",
        "peer.listen",
    ] {
        assert_eq!(
            get(&storage, key).await.unwrap(),
            stored_value(key, None),
            "{key}"
        );
    }
    assert_eq!(
        get(&storage, "project").await.unwrap(),
        json!({"key": "project", "value": {"name": "my-project"}})
    );
    assert_eq!(document(&storage).await.unwrap(), DEFAULT_DOCUMENT);
    // A leaf row gives its value whatever the parent row says.
    set_key(&storage, me(), "prompt.template", r#""custom""#).await;
    assert_eq!(
        get(&storage, "prompt").await.unwrap(),
        json!({"key": "prompt", "value": {"template": "custom"}})
    );
    storage.close().await.unwrap();
}

/// T21-O1: a stored limit is shown as it is, six included, one over six is not
/// cut down, and a stored `null` is shown as `null`.
#[tokio::test]
async fn the_agent_limit_is_the_one_admission_applies() {
    for (row, expected) in [
        (None, json!(6)),
        (Some("0"), json!(0)),
        (Some("2"), json!(2)),
        (Some("6"), json!(6)),
        (Some("12"), json!(12)),
        (Some("null"), Value::Null),
    ] {
        let rows: Vec<(&str, &str)> = row.map(|value| ("run_cap", value)).into_iter().collect();
        let (_root, storage) = db_with(&rows).await;
        let reply = match row {
            None => json!({"key": LIMIT, "value": expected}),
            Some(_) => json!({"key": LIMIT, "value": expected, "revision": 1}),
        };
        assert_eq!(get(&storage, LIMIT).await.unwrap(), reply, "{row:?}");
        let scheduling = get(&storage, "scheduling").await.unwrap();
        assert_eq!(
            scheduling["value"]["max_concurrent_agents"], expected,
            "{row:?}"
        );
        let document: Value = serde_json::from_str(&document(&storage).await.unwrap()).unwrap();
        assert_eq!(
            document["scheduling"].get("max_concurrent_agents"),
            Some(&expected),
            "{row:?}"
        );
        // The source is the stored row's presence, not the value: a stored six
        // is not the default.
        let reply = read_as(&storage, &me(), None, DEFINITION, json!({}))
            .await
            .expect("the definition is readable");
        assert_eq!(
            answer(&reply).result["agent_limit_source"],
            if row.is_some() { "stored" } else { "default" },
            "{row:?}"
        );
        storage.close().await.unwrap();
    }
}

/// The inert object of a 1.0 file and the daemon's own rows are not settings,
/// whether they are asked for by name or read along with a parent.
#[tokio::test]
async fn config_reads_show_nothing_of_legacy_or_native_rows() {
    let (_root, storage) = db_with(&[
        (
            "legacy.config",
            r#"{"custom":{"thing":"sentinel"},"run_cap":999,"prompt":{"extension":"sentinel"}}"#,
        ),
        ("preapproval", "true"),
        ("onboarding_completed", "true"),
        ("run_cap", "2"),
    ])
    .await;
    for key in [
        "",
        "nope",
        "custom",
        "custom.thing",
        "run_cap",
        "legacy",
        "legacy.config",
        "preapproval",
        "onboarding_completed",
        "project.name.x",
        "project.",
        ".project",
        "Project.name",
        "prompt.extension",
        "scheduling.max_concurrent_agents.x",
    ] {
        let error = get(&storage, key).await.unwrap_err();
        assert_eq!(
            (error.code, error.execution, error.message.as_str()),
            (
                ErrorCode::InvalidArguments,
                Execution::NotExecuted,
                format!("config key {key}: not a setting known to 1.1").as_str()
            )
        );
    }
    assert_eq!(
        get(&storage, LIMIT).await.unwrap(),
        stored_value(LIMIT, Some(json!(2)))
    );
    assert_eq!(
        get(&storage, "prompt").await.unwrap(),
        json!({"key": "prompt"})
    );
    let document = document(&storage).await.unwrap();
    assert_eq!(
        document,
        DEFAULT_DOCUMENT.replace(
            r#""max_concurrent_agents":6"#,
            r#""max_concurrent_agents":2"#
        )
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_refused_key_is_escaped_and_bounded() {
    let (_root, storage) = db_with(&[]).await;
    let error = get(&storage, "a\u{1}\nb").await.unwrap_err();
    assert_eq!(
        error.message.as_str(),
        r"config key a\u{1}\u{a}b: not a setting known to 1.1"
    );
    let error = get(&storage, &"k".repeat(200)).await.unwrap_err();
    assert_eq!(
        error.message.as_str(),
        format!(
            "config key {}…: not a setting known to 1.1",
            "k".repeat(128)
        )
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn config_reads_return_text_that_needs_escaping_unchanged() {
    let text = "q\"uote b\\ack / \n\t\r\u{1}\u{7f} é 𝄞 </x>";
    let (_root, storage) = db_with(&[("prompt.template", &json!(text).to_string())]).await;
    assert_eq!(
        get(&storage, "prompt.template").await.unwrap()["value"],
        text
    );
    let document: Value = serde_json::from_str(&document(&storage).await.unwrap()).unwrap();
    assert_eq!(document["prompt"]["template"], text);
    storage.close().await.unwrap();
}

/// A damaged row is neither a default nor missing: the read that needs it, its
/// parent and the document refuse by the setting's name and repeat nothing of
/// the row. A read that does not need it answers.
#[tokio::test]
async fn config_reads_refuse_a_damaged_row_by_the_setting_name() {
    for (row, stored, key) in [
        ("project.name", "eco", "project.name"),
        ("project.name", "null", "project.name"),
        ("project.description", "7", "project.description"),
        (
            "defaults.agent.approval_policy",
            r#""loud""#,
            "defaults.agent.approval_policy",
        ),
        (
            "defaults.agent.max_turns",
            r#""7""#,
            "defaults.agent.max_turns",
        ),
        ("defaults.agent.max_turns", "-1", "defaults.agent.max_turns"),
        (
            "defaults.agent.workspace_mode",
            r#""nowhere""#,
            "defaults.agent.workspace_mode",
        ),
        ("defaults.task.priority", "3.5", "defaults.task.priority"),
        (
            "scheduling.poll_interval_ms",
            "null",
            "scheduling.poll_interval_ms",
        ),
        ("run_cap", r#""6""#, LIMIT),
        (
            "retention.events.success_days",
            r#""soon""#,
            "retention.events.success_days",
        ),
        (
            "retention.events.failed_days",
            "-1",
            "retention.events.failed_days",
        ),
        ("prompt.template", "{}", "prompt.template"),
        ("peer.listen", r#"["x"]"#, "peer.listen"),
    ] {
        let (_root, storage) = db_with(&[(row, stored)]).await;
        let message = format!("the stored setting {key} is not valid");
        let parent = key.rsplit_once('.').unwrap().0;
        for error in [
            get(&storage, key).await.unwrap_err(),
            get(&storage, parent).await.unwrap_err(),
            document(&storage).await.unwrap_err(),
        ] {
            assert_eq!(
                (error.code, error.execution, error.message.as_str()),
                (ErrorCode::General, Execution::NotExecuted, message.as_str()),
                "{row} {stored}"
            );
        }
        assert_eq!(
            get(&storage, "defaults.task.max_attempts").await.unwrap()["value"],
            3
        );
        storage.close().await.unwrap();
    }
}

/// Permission is decided before storage is read, for a key that is not known too.
#[tokio::test]
async fn config_reads_authorize_before_they_read() {
    let current = Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lin".into(),
        epoch: 2,
        expires_at: T0 + 120_000,
    };
    let held = LeaseState {
        current: &current,
        lineage: &current.lineage,
        epoch: current.epoch,
        held_by_caller: true,
    };
    let task = task_principal("me", "p", "run_1", 2);
    let worker = Caller {
        principal: Principal::Worker {
            identity: "w".into(),
        },
        project: "p".into(),
    };
    let superseded = LeaseState { epoch: 1, ..held };
    let reads = [
        (GET, json!({"key": "project.name"})),
        (GET, json!({"key": "legacy.config"})),
        (DEFINITION, json!({})),
    ];
    for (op, args) in &reads {
        for (caller, lease) in [
            (owner("me", "other"), None),
            (worker.clone(), Some(held)),
            (task.clone(), None),
            (task.clone(), Some(superseded)),
            (me(), Some(superseded)),
        ] {
            let error = read_as(&Unread, &caller, lease, op, args.clone())
                .await
                .unwrap_err();
            assert_eq!(
                (error.code, error.execution),
                (ErrorCode::NotPermitted, Execution::NotExecuted),
                "{op} {caller:?}"
            );
        }
    }

    let (_root, storage) = db_with(&[]).await;
    for (op, args) in [&reads[0], &reads[2]] {
        read_as(&storage, &task, Some(held), op, args.clone())
            .await
            .unwrap();
    }
    storage.close().await.unwrap();
}

#[tokio::test]
async fn config_reads_see_only_the_rows_of_the_callers_project() {
    let (_root, storage) = db_with(&[]).await;
    for (key, value) in STORED {
        set_key(&storage, owner("me", "q"), key, value).await;
    }
    assert_eq!(document(&storage).await.unwrap(), DEFAULT_DOCUMENT);
    assert_eq!(get(&storage, LIMIT).await.unwrap()["value"], 6);
    storage.close().await.unwrap();
}

/// Rows of several settings, changed as soon as a snapshot has been taken.
const CHANGED: [(&str, &str); 3] = [
    ("project.name", r#""later""#),
    ("run_cap", "3"),
    ("prompt.user_template", r#""later""#),
];

struct ChangedAfterRead<'a> {
    inner: &'a SqliteStorage,
    reads: AtomicUsize,
}

#[async_trait::async_trait]
impl Storage for ChangedAfterRead<'_> {
    async fn read(&self, caller: Caller) -> StoreResult<Box<dyn ReadSnapshot>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        let snapshot = self.inner.read(caller).await?;
        self.inner
            .transaction(me(), Lane::Entities, |unit| {
                for (key, value) in CHANGED {
                    let row = unit.get(EntityKind::Config, key)?.expect("a row to change");
                    let changed = Entity::Config(ConfigEntry {
                        key: key.into(),
                        value: value.into(),
                    });
                    unit.update(changed, row.revision)?;
                }
                Ok(())
            })
            .await?;
        Ok(snapshot)
    }
    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> StoreResult<()> {
        panic!("a read writes nothing")
    }
    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> StoreResult<()> {
        panic!("a read writes nothing")
    }
}

/// One reply is one committed state: a change made after its snapshot was taken
/// is not in it, and it takes no second snapshot.
#[tokio::test]
async fn config_reads_answer_from_one_snapshot() {
    let (_root, storage) = db_with(&STORED).await;
    let changing = ChangedAfterRead {
        inner: &storage,
        reads: AtomicUsize::new(0),
    };
    assert_eq!(document(&changing).await.unwrap(), STORED_DOCUMENT);
    assert_eq!(changing.reads.load(Ordering::SeqCst), 1);
    assert_eq!(
        get(&storage, "project.name").await.unwrap()["value"],
        "later"
    );
    storage.close().await.unwrap();

    let (_root, storage) = db_with(&STORED).await;
    let changing = ChangedAfterRead {
        inner: &storage,
        reads: AtomicUsize::new(0),
    };
    assert_eq!(
        get(&changing, "project").await.unwrap()["value"],
        json!({"name": "p", "description": "d"})
    );
    assert_eq!(changing.reads.load(Ordering::SeqCst), 1);
    assert_eq!(get(&storage, LIMIT).await.unwrap()["value"], 3);
    storage.close().await.unwrap();
}

/// One frame below and at the bound, and the same result in parts above it.
#[tokio::test]
async fn config_reads_are_one_frame_up_to_the_bound_and_whole_in_parts_above_it() {
    const PROBE: usize = 70_000;
    for (op, args) in [
        (GET, json!({"key": "prompt.template"})),
        (DEFINITION, json!({})),
    ] {
        let read = async |len: usize| {
            let text = "a".repeat(len);
            let (_root, storage) = db_with(&[("prompt.template", &json!(text).to_string())]).await;
            let got = answer(
                &read_as(&storage, &me(), None, op, args.clone())
                    .await
                    .unwrap(),
            );
            let returned = if op == GET {
                got.result["value"].as_str().unwrap().to_owned()
            } else {
                let document: Value = serde_json::from_str(&checked_document(&got.result)).unwrap();
                document["prompt"]["template"].as_str().unwrap().to_owned()
            };
            assert!(returned == text, "{op} {len}: the text is not whole");
            storage.close().await.unwrap();
            got
        };
        let edge = PROBE + MAX_FRAME_BYTES - read(PROBE).await.terminal;
        for len in [edge - 1, edge] {
            let got = read(len).await;
            assert_eq!(
                (got.parts, got.terminal),
                (0, MAX_FRAME_BYTES - (edge - len)),
                "{op}"
            );
        }
        assert!(read(edge + 1).await.parts > 0, "{op} above the bound");
    }
}

/// No stored value alone passes the ceiling, but two settings of one parent do.
/// A body at the ceiling is whole, and one byte more is refused by `name`.
async fn check_config_ceiling(op: &str, args: Value, name: &str) {
    const PROBE: usize = 70_000;
    const FIRST: usize = 48 * 1024 * 1024;
    let read = async |first: usize, second: usize| {
        let (_root, storage) = db_with(&[
            ("prompt.template", &json!("a".repeat(first)).to_string()),
            (
                "prompt.system_template",
                &json!("a".repeat(second)).to_string(),
            ),
        ])
        .await;
        let reply = read_as(&storage, &me(), None, op, args.clone()).await;
        storage.close().await.unwrap();
        reply
    };
    // Each further `a` is one further byte of the body.
    let fixed = answer(&read(PROBE, PROBE).await.unwrap()).bytes - 2 * PROBE;
    let second = CEILING - fixed - FIRST;
    let got = answer(&read(FIRST, second).await.unwrap());
    assert!(got.parts > 0, "{op}");
    assert_eq!(got.bytes, CEILING, "{op}");
    let Err(error) = read(FIRST, second + 1).await else {
        panic!("{op} was answered over the ceiling");
    };
    let message =
        format!("{name}: the result is more than the {CEILING}-byte local transport bound");
    assert_eq!(
        (error.code, error.execution, error.message.as_str()),
        (ErrorCode::General, Execution::NotExecuted, message.as_str())
    );
}

#[tokio::test]
async fn config_get_over_the_ceiling_is_refused_by_the_key() {
    check_config_ceiling(GET, json!({"key": "prompt"}), "config prompt").await;
}

#[tokio::test]
async fn config_definition_over_the_ceiling_is_refused_by_name() {
    check_config_ceiling(DEFINITION, json!({}), "project config definition").await;
}
