//! `config.definition.apply` through its admitted entry, over an invented
//! SQLite directory that keeps the writer's receipts. No joined owner runs.

use std::sync::Arc;

use orch_core::store::{Caller, ConfigEntry, Entity, EntityKind, Lane, Storage, StorageExt};
use orch_domain::{Agent, AgentConfig, AgentStatus, PromptMode};
use orch_engine::NativeReadError;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{
    ConnectionRole, SqliteStorage, StorageOptions, Synchronous, open_connection,
};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::v3::config_definition::{AgentLimitSource, DefinitionDocument3};
use orch_proto::v3::request::RequestFrame3;
use serde_json::{Value, json};

use super::super::change_settings;
use crate::ops::OpContext;
use crate::ops::authorization::session::{Authenticated, Served};
use crate::ops::authorization::tests::{PROJECT, assert_refused, owner, session, task, worker};
use crate::ops::get_reply::config;
use crate::ops::protocol3::Executed;

const OTHER: &str = "synthetic-other";
const CAP: &str = "scheduling.max_concurrent_agents";
const CAP_ROW: &str = "run_cap";
const MODE: &str = "defaults.agent.prompt_mode";
const CHANGED: &str = "authored definition changed; fetch it again before applying";

/// Each known setting beside the limit: a value that is not its default, and
/// values that are not of its type.
const LEAVES: &[(&str, &str, &[&str])] = &[
    ("project.name", r#""fern""#, &["42", "[]"]),
    ("project.description", r#""invented""#, &["true"]),
    ("defaults.agent.adapter", r#""codex""#, &["1"]),
    (
        "defaults.agent.approval_policy",
        r#""suggest""#,
        &[r#""never-heard-of""#],
    ),
    ("defaults.agent.max_turns", "7", &[r#""7""#, "-1", "1.5"]),
    ("defaults.agent.timeout_ms", "1000", &[r#""many""#]),
    ("defaults.agent.stall_timeout_ms", "2000", &["-2"]),
    (
        "defaults.agent.workspace_mode",
        r#""shared""#,
        &[r#""elsewhere""#],
    ),
    (MODE, r#""eco""#, &[r#""loud""#]),
    ("defaults.task.max_attempts", "9", &[r#""nine""#]),
    ("defaults.task.priority", "1", &["1.5"]),
    ("scheduling.poll_interval_ms", "500", &[r#""500""#]),
    ("scheduling.retry_base_delay_ms", "3", &["false"]),
    ("scheduling.retry_max_delay_ms", "4", &["{}"]),
    ("prompt.template", "null", &["3"]),
    ("prompt.system_template", "null", &["3"]),
    ("prompt.user_template", "null", &["3"]),
    ("peer.name", r#""invented-peer""#, &["3"]),
    ("peer.listen", r#""127.0.0.1:1""#, &["3"]),
    (
        "retention.events.success_days",
        r#""never""#,
        &[r#""sometimes""#, "-1"],
    ),
    ("retention.events.failed_days", "12", &[r#""12""#]),
];

struct Fixture {
    root: tempfile::TempDir,
    data: Arc<DataDir>,
    storage: SqliteStorage,
    connection: OpContext,
    record: Authenticated,
}

/// The stored rows of the known settings and of the daemon's own keys, as
/// `(row, text, revision)`.
type Rows = Vec<(String, String, u64)>;

fn holder() -> Holder {
    Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    }
}

fn record(connection: &OpContext, caller: Caller) -> Authenticated {
    Authenticated {
        session_id: connection.session_id,
        caller,
        lease: None,
    }
}

impl Fixture {
    async fn new(rows: &[(&str, &str)]) -> Self {
        let root = tempfile::tempdir().expect("an invented directory");
        let data = Arc::new(
            DataDir::acquire(&root.path().join("data"), &holder())
                .expect("the invented directory is free"),
        );
        let storage = SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
            .expect("the invented database opens");
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let record = record(&connection, owner(PROJECT));
        let fixture = Self {
            root,
            data,
            storage,
            connection,
            record,
        };
        for &(key, value) in rows {
            fixture.put(key, value).await;
        }
        // The same names in another project of the same database.
        fixture
            .storage
            .transaction(owner(OTHER), Lane::Entities, |unit| {
                for (key, value) in [("project.name", r#""other""#), (CAP_ROW, "2")] {
                    unit.create(Entity::Config(ConfigEntry {
                        key: key.into(),
                        value: value.into(),
                    }))?;
                }
                Ok(())
            })
            .await
            .expect("the other project's rows commit");
        fixture
    }

    /// One write through the port, as another writer would make it.
    async fn put(&self, key: &str, value: &str) {
        let (key, value) = (key.to_owned(), value.to_owned());
        self.storage
            .transaction(owner(PROJECT), Lane::Entities, move |unit| {
                let entity = Entity::Config(ConfigEntry {
                    key: key.clone(),
                    value,
                });
                match unit.get(EntityKind::Config, &key)? {
                    Some(row) => unit.update(entity, row.revision)?,
                    None => unit.create(entity)?,
                };
                Ok(())
            })
            .await
            .expect("the seeded row commits");
    }

    async fn add_agents(&self, agents: Vec<Agent>) {
        self.storage
            .transaction(owner(PROJECT), Lane::Entities, move |unit| {
                for agent in agents {
                    unit.create(Entity::Agent(Box::new(agent)))?;
                }
                Ok(())
            })
            .await
            .expect("the invented agents commit");
    }

    async fn change_as(
        &self,
        connection: &OpContext,
        record: &Authenticated,
        request: &RequestFrame3,
    ) -> Result<Executed, ErrorBody> {
        let served = Served {
            project: PROJECT,
            lease: None,
            now_ms: 1_000,
        };
        change_settings(
            &served,
            connection,
            Some(record),
            request,
            |caller, work| async move {
                self.storage
                    .retained_write(caller, Lane::Entities, None)
                    .attempt(work)
                    .await
                    .map_err(NativeReadError::Store)
            },
        )
        .await
    }

    async fn apply(&self, request: &RequestFrame3) -> Result<DefinitionDocument3, ErrorBody> {
        let executed = self
            .change_as(&self.connection, &self.record, request)
            .await?;
        let Executed::Applied(reply) = executed else {
            panic!("an apply takes no key and is newly applied");
        };
        Ok(serde_json::from_str(&reply).expect("the reply is a definition document"))
    }

    /// An apply that commits: its reply is what a read answers afterwards.
    async fn applied(&self, request: &RequestFrame3) -> DefinitionDocument3 {
        let reply = self.apply(request).await.expect("the apply commits");
        assert_eq!(reply, self.get().await);
        reply
    }

    /// A refusal that leaves every row as it was. The message comes back.
    async fn refused(&self, request: &RequestFrame3, code: ErrorCode) -> String {
        let before = self.rows().await;
        let error = self
            .apply(request)
            .await
            .expect_err("the apply must be refused");
        assert_eq!(error.code, code, "{}", error.message.as_str());
        assert_eq!(error.execution, Execution::NotExecuted);
        assert_eq!(self.rows().await, before);
        error.message.to_string()
    }

    async fn get(&self) -> DefinitionDocument3 {
        let snapshot = self
            .storage
            .read(owner(PROJECT))
            .await
            .expect("open a snapshot");
        config::definition(snapshot.as_ref())
            .await
            .expect("the definition is readable")
    }

    async fn rows(&self) -> Rows {
        let snapshot = self
            .storage
            .read(owner(PROJECT))
            .await
            .expect("open a snapshot");
        let mut keys: Vec<&str> = config::settings()
            .map(|(name, setting)| setting.row_key(name))
            .collect();
        keys.extend(["legacy.config", "preapproval", "onboarding_completed"]);
        let mut rows = Rows::new();
        for key in keys {
            let row = snapshot.get(EntityKind::Config, key).await;
            if let Some(row) = row.expect("read a row") {
                let Entity::Config(entry) = row.entity else {
                    panic!("expected a setting");
                };
                rows.push((key.to_owned(), entry.value, row.revision.get()));
            }
        }
        rows
    }

    /// The text and revision of one row.
    async fn row(&self, key: &str) -> Option<(String, u64)> {
        self.rows()
            .await
            .into_iter()
            .find(|(name, ..)| name == key)
            .map(|(_, value, revision)| (value, revision))
    }

    /// The other project still holds its two rows as they were written.
    async fn close(self) {
        let snapshot = self
            .storage
            .read(owner(OTHER))
            .await
            .expect("open the other project");
        for (key, value) in [("project.name", r#""other""#), (CAP_ROW, "2")] {
            let row = snapshot
                .get(EntityKind::Config, key)
                .await
                .expect("read the other project's row")
                .expect("it is stored");
            assert_eq!(row.revision.get(), 1, "{key}");
            let Entity::Config(entry) = row.entity else {
                panic!("expected a setting");
            };
            assert_eq!(entry.value, value, "{key}");
        }
        drop(snapshot);
        self.storage.close().await.expect("the database closes");
        drop(self.root);
    }
}

fn stored(value: &str, revision: u64) -> Option<(String, u64)> {
    Some((value.to_owned(), revision))
}

fn frame(args: Value) -> RequestFrame3 {
    RequestFrame3::parse(
        &json!({"id": 3, "req": {"op": "config.definition.apply", "args": args}}).to_string(),
    )
    .expect("the fixture request decodes")
}

/// An inline JSON apply of `kind`, with the members of `extra` beside it.
fn request(kind: &str, text: &str, base: Option<&str>, extra: Value) -> RequestFrame3 {
    let mut args = json!({
        "definition": {
            "input": {"document": text, "format": "json"},
            "kind": kind,
        }
    });
    if let Some(base) = base {
        args["definition"]["base_digest"] = json!(base);
    }
    for (name, value) in extra.as_object().expect("extra members are an object") {
        args[name] = value.clone();
    }
    frame(args)
}

fn patch(document: Value) -> RequestFrame3 {
    request("patch", &document.to_string(), None, json!({}))
}

fn update(document: &Value) -> RequestFrame3 {
    request("update", &document.to_string(), None, json!({}))
}

fn wish(kind: &str, document: Value, wish: &str, seen: &str) -> RequestFrame3 {
    request(
        kind,
        &document.to_string(),
        None,
        json!({"agent_limit": wish, "base_agent_limit_source": seen}),
    )
}

fn parsed(document: &DefinitionDocument3) -> Value {
    serde_json::from_str(&document.document).expect("the document is JSON")
}

/// `value` at the dotted `name`, as a document that names nothing else.
fn nested(name: &str, value: Value) -> Value {
    let mut document = json!({});
    orch_domain::set_by_path(&mut document, name, value);
    document
}

fn without(mut document: Value, name: &str) -> Value {
    let (parent, leaf) = name.rsplit_once('.').expect("a nested name");
    let pointer = format!("/{}", parent.replace('.', "/"));
    document
        .pointer_mut(&pointer)
        .and_then(Value::as_object_mut)
        .expect("the parent is in the document")
        .remove(leaf)
        .expect("the member was there");
    document
}

fn with(mut document: Value, name: &str, value: Value) -> Value {
    orch_domain::set_by_path(&mut document, name, value);
    document
}

fn agent(id: &str, mode: Option<PromptMode>) -> Agent {
    Agent {
        id: id.into(),
        name: "Invented agent".into(),
        adapter: "codex".into(),
        status: AgentStatus::Idle,
        role: None,
        config: AgentConfig {
            prompt_mode: mode,
            ..AgentConfig::default()
        },
        current_task: None,
        autonomous: Some(false),
        stats: Default::default(),
        last_error: None,
        capabilities: Vec::new(),
        remote: None,
    }
}

#[tokio::test]
async fn an_unchanged_document_and_an_unrelated_edit_leave_the_limit_as_it_is() {
    for limit in [None, Some("6")] {
        let rows: Vec<(&str, &str)> = limit.iter().map(|value| (CAP_ROW, *value)).collect();
        let fixture = Fixture::new(&rows).await;
        let seeded = fixture.rows().await;
        let before = fixture.get().await;

        let same = request(
            "update",
            &before.document,
            Some(before.digest.as_str()),
            json!({}),
        );
        assert_eq!(fixture.applied(&same).await, before);
        assert_eq!(fixture.rows().await, seeded);

        let after = fixture
            .applied(&patch(json!({"project": {"name": "fern"}})))
            .await;
        assert_eq!(after.agent_limit_source, before.agent_limit_source);
        assert_eq!(parsed(&after)["project"]["name"], "fern");
        assert_eq!(
            fixture.row("project.name").await,
            stored(r#""fern""#, 1),
            "one row is made"
        );
        assert_eq!(
            fixture.rows().await.len(),
            seeded.len() + 1,
            "no default is written out"
        );
        assert_eq!(fixture.row(CAP_ROW).await, limit.and_then(|v| stored(v, 1)));
        fixture.close().await;
    }
}

#[tokio::test]
async fn a_wish_changes_the_row_where_the_digest_cannot() {
    let fixture = Fixture::new(&[]).await;
    let absent = fixture.get().await;
    assert_eq!(absent.agent_limit_source, AgentLimitSource::Default);
    let six = json!({"scheduling": {"max_concurrent_agents": 6}});

    let explicit = fixture
        .applied(&wish("patch", six.clone(), "explicit", "default"))
        .await;
    assert_eq!(fixture.row(CAP_ROW).await, stored("6", 1));
    assert_eq!(explicit.document, absent.document);
    assert_eq!(explicit.digest, absent.digest);
    assert_eq!(explicit.agent_limit_source, AgentLimitSource::Stored);

    // The digest still matches; only the source says that it is stale.
    let stale = request(
        "patch",
        "{}",
        Some(absent.digest.as_str()),
        json!({"agent_limit": "default", "base_agent_limit_source": "default"}),
    );
    assert_eq!(fixture.refused(&stale, ErrorCode::Conflict).await, CHANGED);
    // A source sent with no wish is compared too.
    let seen = request(
        "patch",
        "{}",
        None,
        json!({"base_agent_limit_source": "default"}),
    );
    assert_eq!(fixture.refused(&seen, ErrorCode::Conflict).await, CHANGED);

    fixture
        .applied(&wish("patch", six.clone(), "explicit", "stored"))
        .await;
    assert_eq!(fixture.row(CAP_ROW).await, stored("6", 1), "no rewrite");

    let back = fixture
        .applied(&wish("patch", json!({}), "default", "stored"))
        .await;
    assert_eq!(fixture.row(CAP_ROW).await, None);
    assert_eq!(back.digest, absent.digest);
    assert_eq!(back.agent_limit_source, AgentLimitSource::Default);

    // A patch that leaves the limit out stores the one that is shown.
    fixture
        .applied(&wish("patch", json!({}), "explicit", "default"))
        .await;
    assert_eq!(fixture.row(CAP_ROW).await, stored("6", 1));
    fixture.close().await;
}

#[tokio::test]
async fn returning_to_the_default_removes_any_stored_limit() {
    for value in ["9", "0", "null"] {
        let fixture = Fixture::new(&[(CAP_ROW, value)]).await;
        let other = json!({"scheduling": {"max_concurrent_agents": 7}});
        let message = fixture
            .refused(
                &wish("patch", other, "default", "stored"),
                ErrorCode::InvalidArguments,
            )
            .await;
        assert!(message.contains("agent_limit \"default\""), "{message}");
        // The stored value is not what was submitted, so it does not count.
        let back = fixture
            .applied(&wish("patch", json!({}), "default", "stored"))
            .await;
        assert_eq!(fixture.row(CAP_ROW).await, None, "{value}");
        assert_eq!(
            parsed(&back)["scheduling"]["max_concurrent_agents"],
            6,
            "{value}"
        );
        fixture.close().await;
    }

    // An update may show six, or leave the limit out, with the same wish.
    let fixture = Fixture::new(&[(CAP_ROW, "9")]).await;
    let document = parsed(&fixture.get().await);
    for (submitted, seeded) in [
        (with(document.clone(), CAP, json!(6)), false),
        (without(document.clone(), CAP), true),
    ] {
        if seeded {
            fixture.put(CAP_ROW, "9").await;
        }
        fixture
            .applied(&wish("update", submitted, "default", "stored"))
            .await;
        assert_eq!(fixture.row(CAP_ROW).await, None);
    }
    fixture.close().await;
}

#[tokio::test]
async fn a_null_limit_is_kept_and_only_a_whole_definition_states_one() {
    for seeded in [Some("null"), None] {
        let rows: Vec<(&str, &str)> = seeded.iter().map(|value| (CAP_ROW, *value)).collect();
        let fixture = Fixture::new(&rows).await;
        if seeded.is_some() {
            let before = fixture.get().await;
            fixture.applied(&update(&parsed(&before))).await;
            fixture
                .applied(&patch(json!({"project": {"name": "fern"}})))
                .await;
            assert_eq!(fixture.row(CAP_ROW).await, stored("null", 1));
        }

        let null = json!({"scheduling": {"max_concurrent_agents": null}});
        let source = if seeded.is_some() {
            "stored"
        } else {
            "default"
        };
        let message = fixture
            .refused(
                &wish("patch", null.clone(), "explicit", source),
                ErrorCode::InvalidArguments,
            )
            .await;
        assert!(message.contains("config.set"), "{message}");
        assert!(message.contains("agent_limit \"explicit\""), "{message}");
        let document = parsed(&fixture.get().await);
        for request in [
            update(&without(document.clone(), CAP)),
            request(
                "update",
                &without(document.clone(), CAP).to_string(),
                None,
                json!({"agent_limit": "explicit", "base_agent_limit_source": "default"}),
            ),
        ] {
            let message = fixture.refused(&request, ErrorCode::InvalidArguments).await;
            assert!(message.contains("agent_limit \"default\""), "{message}");
        }

        let reply = fixture
            .applied(&update(&with(document, CAP, Value::Null)))
            .await;
        assert_eq!(fixture.row(CAP_ROW).await, stored("null", 1), "{seeded:?}");
        assert_eq!(reply.agent_limit_source, AgentLimitSource::Stored);
        assert_eq!(
            parsed(&reply)["scheduling"].get("max_concurrent_agents"),
            Some(&Value::Null)
        );
        let reply = fixture.applied(&patch(null)).await;
        assert_eq!(fixture.row(CAP_ROW).await, None);
        assert_eq!(reply.agent_limit_source, AgentLimitSource::Default);
        assert_eq!(parsed(&reply)["scheduling"]["max_concurrent_agents"], 6);
        fixture.close().await;
    }
}

#[tokio::test]
async fn an_update_is_the_whole_document_and_a_patch_null_removes() {
    let fixture = Fixture::new(&[
        ("project.name", r#""seed""#),
        ("project.description", r#""old""#),
        ("defaults.task.priority", "8"),
        ("retention.events.success_days", "55"),
        ("peer.name", "null"),
        ("legacy.config", r#"{"kept":1}"#),
        ("preapproval", "false"),
    ])
    .await;
    let document = parsed(&fixture.get().await);
    let submitted = with(document, "project.name", json!("fern"));
    let submitted = with(submitted, "retention.events.success_days", json!("never"));
    let submitted = without(submitted, "project.description");
    let submitted = without(submitted, "defaults.task.priority");
    let reply = parsed(&fixture.applied(&update(&submitted)).await);

    assert_eq!(reply["project"], json!({"name": "fern"}));
    assert_eq!(reply["defaults"]["task"]["priority"], 3);
    assert_eq!(fixture.row("project.description").await, None);
    assert_eq!(fixture.row("defaults.task.priority").await, None);
    assert_eq!(fixture.row("project.name").await, stored(r#""fern""#, 2));
    assert_eq!(
        fixture.row("retention.events.success_days").await,
        stored(r#""never""#, 2)
    );
    // A stored null already reads as unset.
    assert_eq!(fixture.row("peer.name").await, stored("null", 1));
    assert_eq!(
        fixture.row("legacy.config").await,
        stored(r#"{"kept":1}"#, 1)
    );
    assert_eq!(fixture.row("preapproval").await, stored("false", 1));

    // In a patch, null goes back to the default or unsets.
    fixture.put("defaults.task.max_attempts", "3").await;
    fixture.put("defaults.task.priority", "8").await;
    fixture
        .applied(&patch(json!({
            "project": {"name": null},
            "defaults": {"task": {"priority": null, "max_attempts": null}},
            "retention": {"events": {"success_days": null}},
        })))
        .await;
    assert_eq!(fixture.row("project.name").await, None);
    assert_eq!(fixture.row("defaults.task.priority").await, None);
    assert_eq!(fixture.row("retention.events.success_days").await, None);
    // Already the default: the row stays.
    assert_eq!(
        fixture.row("defaults.task.max_attempts").await,
        stored("3", 1)
    );
    fixture.close().await;
}

#[test]
fn every_known_setting_but_the_limit_has_its_vector() {
    let mut listed: Vec<&str> = LEAVES.iter().map(|(name, ..)| *name).collect();
    listed.push(CAP);
    listed.sort();
    let mut known: Vec<&str> = config::settings().map(|(name, _)| name).collect();
    known.sort();
    assert_eq!(listed, known);
}

#[tokio::test]
async fn every_setting_takes_its_own_type_and_a_round_trip_writes_nothing() {
    let fixture = Fixture::new(&[("project.name", r#""seed""#)]).await;
    for &(name, _, wrong) in LEAVES {
        for wrong in wrong {
            let value: Value = serde_json::from_str(wrong).expect("the vector is JSON");
            let both = with(
                nested("project.description", json!("kept out")),
                name,
                value,
            );
            let message = fixture
                .refused(&patch(both), ErrorCode::InvalidArguments)
                .await;
            assert!(message.contains(name), "{name} {wrong}: {message}");
        }
    }
    for wrong in [json!(-1), json!("six"), json!(6.5), json!("6")] {
        let message = fixture
            .refused(&patch(nested(CAP, wrong)), ErrorCode::InvalidArguments)
            .await;
        assert!(message.contains(CAP), "{message}");
    }

    let mut all = nested(CAP, json!(2));
    for &(name, good, _) in LEAVES {
        // A null removes in a patch, so these are unset already.
        if good != "null" {
            let value = serde_json::from_str(good).expect("the vector is JSON");
            orch_domain::set_by_path(&mut all, name, value);
        }
    }
    let reply = fixture.applied(&patch(all)).await;
    for &(name, good, _) in LEAVES {
        if good != "null" {
            assert_eq!(
                fixture.row(name).await.map(|(value, _)| value),
                Some(good.to_owned()),
                "{name}"
            );
        }
    }
    let rows = fixture.rows().await;
    fixture.applied(&update(&parsed(&reply))).await;
    assert_eq!(fixture.rows().await, rows);
    fixture.close().await;
}

#[tokio::test]
async fn only_known_settings_are_accepted_and_refusals_name_the_member() {
    let fixture = Fixture::new(&[("project.name", r#""seed""#)]).await;
    let name = json!("fern");
    for (document, named) in [
        (
            json!({"project": {"name": name, "extra": null}}),
            "project.extra",
        ),
        (json!({"project": 4}), "project"),
        (
            json!({"project": null}),
            "project: a parent is not assigned itself",
        ),
        (json!({"retention": {"events": []}}), "retention.events"),
        (json!({"defaults.agent": {}}), "defaults.agent"),
        (json!({"project.name": "fern"}), "project.name"),
        (json!({"project": {"name": {"x": 1}}}), "project.name.x"),
        (json!({"legacy": {"config": 1}}), "legacy"),
        (json!({"legacy.config": 1}), "legacy.config"),
        (json!({"run_cap": 2}), "run_cap"),
        (json!({"preapproval": true}), "preapproval"),
        (
            json!({"onboarding_completed": true}),
            "onboarding_completed",
        ),
    ] {
        for request in [patch(document.clone()), update(&document)] {
            let message = fixture.refused(&request, ErrorCode::InvalidArguments).await;
            assert!(message.contains(named), "{named}: {message}");
        }
    }
    fixture.close().await;
}

#[tokio::test]
async fn the_whole_definition_is_checked_against_every_agent() {
    let fixture = Fixture::new(&[(MODE, r#""normal""#), ("prompt.template", r#""custom""#)]).await;
    // More than one page of agents that no mode switch offends, then one that
    // inherits the project's mode.
    let mut agents: Vec<Agent> = (0..101)
        .map(|n| agent(&format!("agt_normal{n}"), Some(PromptMode::Normal)))
        .collect();
    agents.push(agent("agt_inherits", None));
    fixture.add_agents(agents).await;

    let eco = json!({"defaults": {"agent": {"prompt_mode": "eco"}}, "project": {"name": "fern"}});
    let message = fixture
        .refused(&patch(eco.clone()), ErrorCode::InvalidArguments)
        .await;
    assert!(message.contains("agt_inherits"), "{message}");

    // The pair is judged as a whole, not one leaf after the other.
    let both = with(eco, "prompt.template", Value::Null);
    fixture.applied(&patch(both)).await;
    assert_eq!(fixture.row(MODE).await, stored(r#""eco""#, 2));
    assert_eq!(fixture.row("prompt.template").await, None);
    fixture.close().await;
}

#[tokio::test]
async fn a_stale_digest_or_a_damaged_row_writes_nothing() {
    let fixture = Fixture::new(&[("project.name", r#""seed""#)]).await;
    let seen = fixture.get().await;
    fixture.put("project.name", r#""racer""#).await;
    let late = request(
        "patch",
        r#"{"defaults":{"task":{"priority":1}}}"#,
        Some(seen.digest.as_str()),
        json!({}),
    );
    assert_eq!(fixture.refused(&late, ErrorCode::Conflict).await, CHANGED);

    fixture.put("defaults.agent.max_turns", r#""bad""#).await;
    let message = fixture
        .refused(
            &patch(json!({"project": {"name": "fern"}})),
            ErrorCode::General,
        )
        .await;
    assert_eq!(
        message,
        "the stored setting defaults.agent.max_turns is not valid"
    );
    fixture.close().await;
}

#[tokio::test]
async fn a_failure_after_the_first_write_rolls_back_every_row() {
    let fixture = Fixture::new(&[("project.name", r#""seed""#), (CAP_ROW, "9")]).await;
    let before = fixture.rows().await;
    {
        let writer = open_connection(&fixture.data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open the invented database");
        // It fires only once the name has been written, so a success would mean
        // that the order below did not happen.
        writer
            .execute_batch(
                "CREATE TRIGGER invented_fault BEFORE DELETE ON project_config
                 WHEN OLD.key = 'run_cap' AND EXISTS (
                     SELECT 1 FROM project_config
                     WHERE project_id = OLD.project_id AND key = 'project.name'
                       AND value = '\"fern\"')
                 BEGIN SELECT RAISE(ABORT, 'invented fault'); END",
            )
            .expect("install the invented fault");
    }
    let request = wish(
        "patch",
        json!({"project": {"name": "fern"}}),
        "default",
        "stored",
    );
    let error = fixture
        .apply(&request)
        .await
        .expect_err("the second write fails");
    assert_eq!(error.execution, Execution::NotExecuted);
    assert_eq!(fixture.rows().await, before);
    fixture.close().await;
}

#[tokio::test]
async fn only_an_admitted_owner_reaches_the_writer() {
    let fixture = Fixture::new(&[]).await;
    let request = patch(json!({"project": {"name": "fern"}}));
    let served = Served {
        project: PROJECT,
        lease: None,
        now_ms: 1_000,
    };
    let cli = session(CallerKind::Cli, SessionMode::Normal);
    let read_only = session(CallerKind::Cli, SessionMode::ReadOnly);
    for (connection, record) in [
        (&cli, record(&cli, owner(OTHER))),
        (&cli, record(&cli, worker())),
        (&cli, record(&cli, task())),
        (&read_only, record(&read_only, owner(PROJECT))),
        // The record of another connection.
        (&cli, record(&read_only, owner(PROJECT))),
    ] {
        let refused = change_settings(&served, connection, Some(&record), &request, |_, _| async {
            panic!("a refused apply asked for the writer")
        })
        .await;
        assert_refused(refused);
    }
    assert_eq!(fixture.rows().await, Rows::new());

    // MCP keeps the operation, as in 1.0.
    let mcp = session(CallerKind::Mcp, SessionMode::Normal);
    let allowed = record(&mcp, owner(PROJECT));
    fixture
        .change_as(&mcp, &allowed, &request)
        .await
        .expect("an MCP session applies a definition");
    assert_eq!(fixture.row("project.name").await, stored(r#""fern""#, 1));
    fixture.close().await;
}

#[tokio::test]
async fn a_bad_input_is_refused_before_the_writer_is_asked() {
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let authenticated = record(&connection, owner(PROJECT));
    let served = Served {
        project: PROJECT,
        lease: None,
        now_ms: 1_000,
    };
    let deep = format!("{}1{}", r#"{"a":"#.repeat(66), "}".repeat(66));
    let inline = |text: &str| request("patch", text, None, json!({}));
    let input = |input: Value| frame(json!({"definition": {"input": input, "kind": "patch"}}));
    for request in [
        inline("7"),
        inline(&deep),
        inline(r#"{"project":{"name":"a","name":"b"}}"#),
        inline(r#"{"project":{}} {}"#),
        input(json!({"format": "json"})),
        input(json!({"format": "json", "document": "{}", "input_transfer": "invented"})),
        input(json!({"format": "json", "input_transfer": "invented"})),
        // A wish that does not say what it saw.
        request("patch", "{}", None, json!({"agent_limit": "explicit"})),
    ] {
        let error = change_settings(
            &served,
            &connection,
            Some(&authenticated),
            &request,
            |_, _| async { panic!("a bad input asked for the writer") },
        )
        .await
        .expect_err("the input is refused");
        assert_eq!(error.code, ErrorCode::InvalidArguments, "{request:?}");
        assert_eq!(error.execution, Execution::NotExecuted);
    }

    let fixture = Fixture::new(&[]).await;
    let yaml = input(json!({"format": "yaml", "document": "project:\n  name: fern\n"}));
    let reply = fixture.applied(&yaml).await;
    assert_eq!(parsed(&reply)["project"]["name"], "fern");
    fixture.close().await;
}

#[tokio::test]
async fn a_row_that_lost_its_detail_is_refused_and_never_written_over() {
    for (key, request) in [
        ("project.name", patch(json!({"project": {"name": "fern"}}))),
        (CAP_ROW, wish("patch", json!({}), "default", "stored")),
    ] {
        let fixture = Fixture::new(&[("project.name", r#""seed""#), (CAP_ROW, "9")]).await;
        let writer = open_connection(&fixture.data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open the invented database");
        let removed = writer
            .execute(
                "DELETE FROM entity_details
                 WHERE project_id = ?1 AND family = 'config' AND entity_key = ?2",
                [PROJECT, key],
            )
            .expect("remove the detail of the row");
        assert_eq!(removed, 1, "{key}");
        // The stored text, its revision and the number of details.
        let left = || -> (String, i64, i64) {
            writer
                .query_row(
                    "SELECT value, revision,
                         (SELECT count(*) FROM entity_details
                          WHERE project_id = ?1 AND family = 'config' AND entity_key = ?2)
                     FROM project_config WHERE project_id = ?1 AND key = ?2",
                    [PROJECT, key],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .expect("the damaged row is still stored")
        };
        let before = left();
        assert_eq!(before.2, 0, "{key}");

        let error = fixture
            .apply(&request)
            .await
            .expect_err("a damaged row is refused");
        assert_eq!(error.execution, Execution::NotExecuted, "{key}");
        let snapshot = fixture
            .storage
            .read(owner(PROJECT))
            .await
            .expect("open a snapshot");
        assert!(
            config::definition(snapshot.as_ref()).await.is_err(),
            "{key}"
        );
        drop(snapshot);
        assert_eq!(left(), before, "{key}");
        drop(writer);
        fixture.close().await;
    }
}
