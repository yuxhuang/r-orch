//! Hosted evidence for the inactive settings writes and the store-backed
//! settings source. Every project is invented and nothing is given out.

use std::sync::Arc;

use orch_core::storage::ConfigStore;
use orch_core::store::{ConfigEntry, Record};
use orch_domain::{Agent, AgentConfig, AgentStatus, default_config, get_by_path};
use orch_engine::NativeRuntime;
use orch_proto::v3::config_definition::{AgentLimitSource, DefinitionDocument3};
use orch_proto::v3::policy::{PolicyResult, PolicySetArgs};
use orch_proto::v3::revision::ConfigValue3;

use super::*;
use crate::ops::authored::check_digest;
use crate::ops::authorization::joined_changes::settings::change_settings;
use crate::ops::authorization::preapproval::{read_preapproval, set_preapproval};
use crate::ops::authorization::tests::worker;
use crate::ops::get_reply::config;
use crate::ops::state_projection::{DaemonProcess, state};

const ONBOARDING: &str = "onboarding_completed";
const CAP: &str = "scheduling.max_concurrent_agents";
const MODE: &str = "defaults.agent.prompt_mode";
const AGENT: &str = "agt_inherits";
const SUCCESS_DAYS: &str = "retention.events.success_days";
const FAILED_DAYS: &str = "retention.events.failed_days";
/// A stored value that no row the candidate check skips can hold, and that no
/// reply may repeat.
const BROKEN: &str = r#""sentinel-value""#;

/// A 1.0 file whose values are no default and are set by no test.
const DECOY: &[u8] = br#"{"project":{"name":"file decoy"},"defaults":{"agent":{"max_turns":90}},"scheduling":{"max_concurrent_agents":9},"peer":{"name":"file decoy"}}"#;

/// Every known setting but the agent limit: what is typed, a value of the wrong
/// type where the setting has one, and the JSON its row then holds. The order
/// keeps the eco check satisfied: the mode stays `normal`.
const LEAVES: &[(&str, &str, Option<&str>, &str)] = &[
    ("project.name", "renamed", Some("null"), r#""renamed""#),
    ("project.description", "42", None, r#""42""#),
    (
        "defaults.agent.adapter",
        "codex",
        Some("null"),
        r#""codex""#,
    ),
    (
        "defaults.agent.approval_policy",
        "manual",
        Some("sometimes"),
        r#""manual""#,
    ),
    ("defaults.agent.max_turns", "12", Some("1.5"), "12"),
    ("defaults.agent.timeout_ms", "5000", Some("-1"), "5000"),
    (
        "defaults.agent.stall_timeout_ms",
        "6000",
        Some("soon"),
        "6000",
    ),
    (
        "defaults.agent.workspace_mode",
        "shared",
        Some("elsewhere"),
        r#""shared""#,
    ),
    (MODE, "normal", Some("loud"), r#""normal""#),
    ("defaults.task.max_attempts", "4", Some("4294967296"), "4"),
    ("defaults.task.priority", "1", Some(r#""high""#), "1"),
    ("scheduling.poll_interval_ms", "2000", Some("true"), "2000"),
    ("scheduling.retry_base_delay_ms", "11", Some("{}"), "11"),
    ("scheduling.retry_max_delay_ms", "12", Some("[1]"), "12"),
    ("prompt.template", "one", None, r#""one""#),
    ("prompt.system_template", r#""two""#, None, r#""two""#),
    ("prompt.user_template", "true", None, r#""true""#),
    ("peer.name", "here", None, r#""here""#),
    ("peer.listen", "invented:0", None, r#""invented:0""#),
    ("retention.events.success_days", "30", Some("null"), "30"),
    (
        "retention.events.failed_days",
        "never",
        Some("forever"),
        r#""never""#,
    ),
];

struct Fixture {
    root: tempfile::TempDir,
    served: ServedProject,
    connection: OpContext,
    owner: Authenticated,
}

impl Fixture {
    /// An invented project with a 1.0 file beside it, `rows` in its own store
    /// and other rows under the same names in a second project.
    async fn start(rows: &[(&str, &str)], agents: &[&str]) -> (Self, NativeRuntime) {
        Self::start_beside(rows, agents, &[]).await
    }

    /// [`Self::start`], where the second project also has a policy row: each of
    /// `policy` is written over the one before, so the last is stored and their
    /// number is its revision.
    async fn start_beside(
        rows: &[(&str, &str)],
        agents: &[&str],
        policy: &'static [&'static str],
    ) -> (Self, NativeRuntime) {
        let root = tempfile::tempdir().expect("an invented project");
        std::fs::create_dir(root.path().join(".orchestry")).expect("the fixture marker");
        std::fs::write(Paths::new(root.path()).config_path(), DECOY).expect("the file decoy");
        let served = ServedProject::from_root(root.path());
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let record = Authenticated {
            session_id: connection.session_id,
            caller: owner(&served.key),
            lease: None,
        };
        let data = root.path().join("data");
        let storage = open_storage(&data);
        let rows: Vec<(String, String)> = rows
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        let agents: Vec<String> = agents.iter().map(|id| id.to_string()).collect();
        storage
            .transaction(owner(&served.key), Lane::Entities, move |unit| {
                for (key, value) in rows {
                    unit.create(Entity::Config(ConfigEntry { key, value }))?;
                }
                for id in agents {
                    unit.create(Entity::Agent(Box::new(agent(&id))))?;
                }
                Ok(())
            })
            .await
            .expect("the served fixture rows commit");
        storage
            .transaction(owner(OTHER), Lane::Entities, move |unit| {
                for (key, value) in other_rows() {
                    unit.create(Entity::Config(ConfigEntry {
                        key: key.into(),
                        value: value.into(),
                    }))?;
                }
                let mut revision = None;
                for &value in policy {
                    let row = Entity::Config(ConfigEntry {
                        key: "preapproval".into(),
                        value: value.into(),
                    });
                    let record = match revision {
                        None => unit.create(row)?,
                        Some(revision) => unit.update(row, revision)?,
                    };
                    revision = Some(record.revision);
                }
                Ok(())
            })
            .await
            .expect("the other project's rows commit");
        storage.close().await.expect("the seeding writer closes");
        drop(storage);
        let runtime = start(root.path(), &data, &served).await;
        let fixture = Self {
            root,
            served,
            connection,
            owner: record,
        };
        (fixture, runtime)
    }

    fn facts(&self) -> Served<'_> {
        Served {
            project: &self.served.key,
            lease: None,
            now_ms: NOW,
        }
    }

    async fn change(
        &self,
        runtime: &NativeRuntime,
        request: &RequestFrame3,
    ) -> Result<Executed, ErrorBody> {
        change_settings(
            &self.facts(),
            &self.connection,
            Some(&self.owner),
            request,
            |caller, work| runtime.write(caller, work),
        )
        .await
    }

    async fn applied(&self, runtime: &NativeRuntime, request: &RequestFrame3) -> Value {
        let Executed::Applied(text) = self
            .change(runtime, request)
            .await
            .expect("the setting change commits")
        else {
            panic!("the change must be newly applied");
        };
        serde_json::from_str(&text).expect("the committed reply is JSON")
    }

    async fn refused(
        &self,
        runtime: &NativeRuntime,
        request: &RequestFrame3,
        code: ErrorCode,
    ) -> String {
        let error = self
            .change(runtime, request)
            .await
            .expect_err("the change must be refused");
        assert_eq!(error.code, code, "{}", error.message.as_str());
        assert_eq!(error.execution, Execution::NotExecuted);
        error.message.to_string()
    }

    async fn get(&self, runtime: &NativeRuntime, key: &str) -> ConfigValue3 {
        self.standalone(runtime, key)
            .await
            .expect("the setting is readable")
    }

    /// What the standalone `config.get` read answers.
    async fn standalone(
        &self,
        runtime: &NativeRuntime,
        key: &str,
    ) -> Result<ConfigValue3, ErrorBody> {
        let key = key.to_owned();
        runtime
            .read(owner(&self.served.key), |snapshot| {
                Box::pin(async move { config::value(snapshot, &key).await })
            })
            .await
            .expect("the snapshot read runs")
    }

    /// What the standalone `config.definition.get` read answers.
    async fn definition(&self, runtime: &NativeRuntime) -> DefinitionDocument3 {
        runtime
            .read(owner(&self.served.key), |snapshot| {
                Box::pin(async move { config::definition(snapshot).await })
            })
            .await
            .expect("the snapshot read runs")
            .expect("the definition is readable")
    }

    async fn policy(&self, runtime: &NativeRuntime) -> PolicyResult {
        read_preapproval(
            &self.facts(),
            &self.connection,
            Some(&self.owner),
            |caller, work| runtime.read(caller, work),
        )
        .await
        .expect("the policy is readable")
    }

    async fn set_policy(
        &self,
        runtime: &NativeRuntime,
        on: bool,
        expected: Option<u64>,
    ) -> Result<Executed, ErrorBody> {
        let args = PolicySetArgs {
            on,
            expected_revision: expected.and_then(Revision::new),
        };
        set_preapproval(
            &self.facts(),
            &self.connection,
            Some(&self.owner),
            args,
            |caller, work| runtime.write(caller, work),
        )
        .await
    }

    /// The served rows of `keys` as they are stored now.
    async fn rows(&self, runtime: &NativeRuntime, keys: &[&'static str]) -> Vec<Option<Record>> {
        let keys = keys.to_vec();
        runtime
            .read(owner(&self.served.key), |snapshot| {
                Box::pin(async move {
                    let mut rows = Vec::new();
                    for key in keys {
                        let row = snapshot.get(EntityKind::Config, key).await;
                        rows.push(row.expect("read a served row"));
                    }
                    rows
                })
            })
            .await
            .expect("the snapshot read runs")
    }

    /// Stop, then check through storage what is left: the 1.0 file as it was,
    /// no work given out, and the other project untouched. The served project's
    /// rows of `keys` come back.
    async fn stopped(&self, runtime: NativeRuntime, keys: &[&str]) -> Vec<Option<Record>> {
        let data = self.root.path().join("data");
        assert!(runtime.shutdown().await.workspace_outstanding.is_empty());
        self.refused(
            &runtime,
            &set("project.name", "late"),
            ErrorCode::ShuttingDown,
        )
        .await;
        stop_and_reopen(runtime, &data).await;
        assert_eq!(
            std::fs::read(Paths::new(self.root.path()).config_path()).expect("the file decoy"),
            DECOY
        );
        let storage = open_storage(&data);
        let other = storage.read(owner(OTHER)).await.expect("the other project");
        for (key, value) in other_rows() {
            let row = other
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
        assert_no_work(other.as_ref()).await;
        drop(other);
        let view = storage
            .read(owner(&self.served.key))
            .await
            .expect("the served project");
        assert_no_work(view.as_ref()).await;
        let mut rows = Vec::new();
        for key in keys {
            rows.push(
                view.get(EntityKind::Config, key)
                    .await
                    .expect("read a served row"),
            );
        }
        drop(view);
        storage.close().await.expect("the reopened fixture closes");
        assert_no_intents(&data, &self.served.key).await;
        rows
    }
}

fn other_rows() -> [(&'static str, &'static str); 4] {
    [
        ("project.name", r#""other""#),
        ("run_cap", "2"),
        (MODE, r#""normal""#),
        (ONBOARDING, "false"),
    ]
}

fn agent(id: &str) -> Agent {
    Agent {
        id: id.into(),
        name: "Inheriting agent".into(),
        adapter: "codex".into(),
        status: AgentStatus::Disabled,
        role: None,
        config: AgentConfig::default(),
        current_task: None,
        autonomous: Some(false),
        stats: Default::default(),
        last_error: None,
        capabilities: Vec::new(),
        remote: None,
    }
}

/// A request with no key, so each one runs whatever the retry table says.
fn frame(op: &str, args: Value) -> RequestFrame3 {
    RequestFrame3::parse(&json!({"id": 3, "req": {"op": op, "args": args}}).to_string())
        .expect("the fixture request decodes")
}

fn set(key: &str, value: &str) -> RequestFrame3 {
    frame("config.set", json!({"key": key, "value": value}))
}

fn set_at(key: &str, value: &str, revision: u64) -> RequestFrame3 {
    frame(
        "config.set",
        json!({"key": key, "value": value, "expected_revision": revision}),
    )
}

fn keyed(id: &str, key: &str, value: &str) -> RequestFrame3 {
    RequestFrame3::parse(
        &json!({
            "id": 3, "key": format!("settings-joined-fixture-{id}"),
            "req": {"op": "config.set", "args": {"key": key, "value": value}}
        })
        .to_string(),
    )
    .expect("the fixture request decodes")
}

fn row_of(row: &Option<Record>) -> (&str, u64) {
    let row = row.as_ref().expect("the row is stored");
    let Entity::Config(entry) = &row.entity else {
        panic!("expected a setting");
    };
    (&entry.value, row.revision.get())
}

/// The table above and the agent limit are every setting there is.
#[test]
fn every_known_setting_has_its_vector() {
    let mut listed: Vec<&str> = LEAVES.iter().map(|(name, ..)| *name).collect();
    listed.push(CAP);
    listed.sort();
    let mut known: Vec<&str> = config::settings().map(|(name, _)| name).collect();
    known.sort();
    assert_eq!(listed, known);
    assert_eq!(known.len(), 22);
}

async fn typed_values() {
    let (fixture, runtime) = Fixture::start(&[("legacy.config", r#"{"kept":1}"#)], &[]).await;
    for &(name, typed, wrong, stored) in LEAVES {
        let before = fixture.get(&runtime, name).await;
        assert_eq!(before.revision, None, "{name}");
        if let Some(wrong) = wrong {
            let message = fixture
                .refused(&runtime, &set(name, wrong), ErrorCode::InvalidArguments)
                .await;
            assert!(message.contains(name), "{message}");
            assert_eq!(fixture.get(&runtime, name).await, before, "{name}");
        }
        let expected: Value = serde_json::from_str(stored).expect("the expected value is JSON");
        let reply = json!({"key": name, "value": expected, "revision": 1});
        assert_eq!(fixture.applied(&runtime, &set(name, typed)).await, reply);
        // The same value again writes nothing.
        assert_eq!(fixture.applied(&runtime, &set(name, typed)).await, reply);
        let read = fixture.get(&runtime, name).await;
        assert_eq!(serde_json::to_value(&read).expect("encode"), reply);
    }

    // The agent limit: an explicit six is stored, `0` and `null` are choices.
    assert_eq!(fixture.get(&runtime, CAP).await.revision, None);
    for (typed, value, revision) in [
        ("6", json!(6), 1),
        ("0", json!(0), 2),
        ("null", json!(null), 3),
    ] {
        let reply = json!({"key": CAP, "value": value, "revision": revision});
        assert_eq!(fixture.applied(&runtime, &set(CAP, typed)).await, reply);
        assert_eq!(fixture.applied(&runtime, &set(CAP, typed)).await, reply);
        let read = fixture.get(&runtime, CAP).await;
        assert_eq!(read.value, Some(value));
        assert_eq!(read.revision.map(|r| r.get()), Some(revision));
    }
    for wrong in ["-1", r#""six""#, "six", "6.5"] {
        fixture
            .refused(&runtime, &set(CAP, wrong), ErrorCode::InvalidArguments)
            .await;
    }

    // `null` unsets an optional text and keeps its row.
    let unset = fixture
        .applied(&runtime, &set("project.description", "null"))
        .await;
    assert_eq!(
        unset,
        json!({"key": "project.description", "value": null, "revision": 2})
    );
    assert_eq!(
        fixture.get(&runtime, "project.description").await.value,
        None
    );
    assert_eq!(fixture.get(&runtime, "retention").await.revision, None);

    for name in [
        "nope",
        "project",
        "prompt",
        "retention.events",
        "legacy.config",
        "run_cap",
        "preapproval",
        "onboarding_completed",
    ] {
        let message = fixture
            .refused(&runtime, &set(name, "1"), ErrorCode::InvalidArguments)
            .await;
        assert!(message.contains("not a setting known to 1.1"), "{message}");
    }

    let rows = fixture
        .stopped(
            runtime,
            &["legacy.config", "run_cap", "preapproval", "project.name"],
        )
        .await;
    assert_eq!(row_of(&rows[0]), (r#"{"kept":1}"#, 1));
    assert_eq!(row_of(&rows[1]), ("null", 3));
    assert!(rows[2].is_none());
    assert_eq!(row_of(&rows[3]), (r#""renamed""#, 1));
}

#[test]
fn joined_settings_writes_are_typed_and_keep_what_is_not_theirs() {
    within(typed_values);
}

/// The call is refused and the writer is never asked for.
async fn never_written(
    facts: &Served<'_>,
    connection: &OpContext,
    record: &Authenticated,
    request: &RequestFrame3,
) {
    let error = change_settings(facts, connection, Some(record), request, |_, _| async {
        panic!("a refusal must come before the writer is asked")
    })
    .await
    .expect_err("the caller is refused");
    assert_eq!(error.code, ErrorCode::NotPermitted);
    assert_eq!(error.execution, Execution::NotExecuted);
}

async fn revisions_and_keys() {
    let (fixture, runtime) = Fixture::start(&[("project.name", r#""seeded""#)], &[]).await;
    let name = "project.name";
    // A setting with no row has no revision, so any one named is stale.
    fixture
        .refused(
            &runtime,
            &set_at("peer.name", "x", 1),
            ErrorCode::StaleRevision,
        )
        .await;
    fixture
        .refused(&runtime, &set_at(CAP, "1", 1), ErrorCode::StaleRevision)
        .await;
    fixture
        .refused(&runtime, &set_at(name, "x", 2), ErrorCode::StaleRevision)
        .await;
    assert_eq!(
        fixture.applied(&runtime, &set_at(name, "second", 1)).await["revision"],
        2
    );
    fixture
        .refused(&runtime, &set_at(name, "x", 1), ErrorCode::StaleRevision)
        .await;

    // A refused change stores no key, so the key is still free.
    fixture
        .refused(
            &runtime,
            &keyed("a", name, "null"),
            ErrorCode::InvalidArguments,
        )
        .await;
    let first = keyed("a", name, "third");
    let Executed::Applied(result) = fixture.change(&runtime, &first).await.expect("applies") else {
        panic!("a fresh key applies");
    };
    fixture.applied(&runtime, &set(name, "fourth")).await;
    // The reply that was lost is answered again and nothing is written.
    assert_eq!(
        fixture.change(&runtime, &first).await.expect("replays"),
        Executed::Replayed(Some(result))
    );
    // Another body under the key is refused, a value of the wrong type too:
    // the key is looked up before the value is judged.
    for other in ["fifth", "null"] {
        fixture
            .refused(&runtime, &keyed("a", name, other), ErrorCode::Conflict)
            .await;
    }

    let facts = fixture.facts();
    for caller in [
        owner(OTHER),
        Caller {
            project: fixture.served.key.clone(),
            ..worker()
        },
        Caller {
            project: fixture.served.key.clone(),
            ..task()
        },
    ] {
        for request in [
            set(name, "refused"),
            frame("config.prompt_mode.toggle", json!({})),
        ] {
            let record = Authenticated {
                caller: caller.clone(),
                ..fixture.owner.clone()
            };
            never_written(&facts, &fixture.connection, &record, &request).await;
        }
    }
    // MCP keeps `config.set` and has no prompt mode, as in 1.0.
    let mcp = session(CallerKind::Mcp, SessionMode::Normal);
    let mcp_owner = Authenticated {
        session_id: mcp.session_id,
        ..fixture.owner.clone()
    };
    for request in [
        frame("config.prompt_mode.set", json!({"mode": "eco"})),
        frame("config.prompt_mode.toggle", json!({})),
    ] {
        never_written(&facts, &mcp, &mcp_owner, &request).await;
    }
    change_settings(
        &facts,
        &mcp,
        Some(&mcp_owner),
        &set("peer.name", "from mcp"),
        |caller, work| runtime.write(caller, work),
    )
    .await
    .expect("MCP may set a setting");

    let rows = fixture.stopped(runtime, &[name, MODE, "run_cap"]).await;
    assert_eq!(row_of(&rows[0]), (r#""fourth""#, 4));
    assert!(rows[1].is_none());
    assert!(rows[2].is_none());
}

#[test]
fn joined_settings_writes_are_revision_checked_keyed_and_refused_to_others() {
    within(revisions_and_keys);
}

async fn modes_and_templates() {
    let (fixture, runtime) = Fixture::start(&[], &[AGENT]).await;
    let eco = || frame("config.prompt_mode.set", json!({"mode": "eco"}));
    let toggle = || frame("config.prompt_mode.toggle", json!({}));
    let refusal = "eco prompt mode is incompatible with custom templates";

    // A template first: no way to eco is open.
    fixture
        .applied(&runtime, &set("prompt.template", "custom"))
        .await;
    for request in [eco(), toggle(), set(MODE, "eco")] {
        let message = fixture
            .refused(&runtime, &request, ErrorCode::InvalidArguments)
            .await;
        assert!(message.contains(refusal), "{message}");
        assert!(message.contains(AGENT), "{message}");
    }
    assert_eq!(fixture.get(&runtime, MODE).await.revision, None);

    // Eco first: no template can follow.
    fixture
        .applied(&runtime, &set("prompt.template", "null"))
        .await;
    assert_eq!(fixture.applied(&runtime, &eco()).await, json!("eco"));
    let message = fixture
        .refused(
            &runtime,
            &set("prompt.system_template", "custom"),
            ErrorCode::InvalidArguments,
        )
        .await;
    assert!(message.contains(refusal), "{message}");
    assert_eq!(
        fixture
            .get(&runtime, "prompt.system_template")
            .await
            .revision,
        None
    );

    assert_eq!(fixture.applied(&runtime, &eco()).await, json!("eco"));
    assert_eq!(fixture.applied(&runtime, &toggle()).await, json!("normal"));
    assert_eq!(fixture.applied(&runtime, &toggle()).await, json!("eco"));

    let rows = fixture
        .stopped(runtime, &[MODE, "prompt.system_template"])
        .await;
    // Created by the first set, unchanged by the second, flipped twice.
    assert_eq!(row_of(&rows[0]), (r#""eco""#, 3));
    assert!(rows[1].is_none());
}

#[test]
fn joined_prompt_mode_and_templates_refuse_each_other_in_either_order() {
    within(modes_and_templates);
}

async fn damaged_rows() {
    let priority = "defaults.task.priority";
    let (fixture, runtime) =
        Fixture::start(&[(priority, r#""high""#), (MODE, r#""loud""#)], &[]).await;
    let source = runtime.settings_source();
    // Another setting is not written over settings that cannot be checked.
    let message = fixture
        .refused(&runtime, &set("peer.name", "x"), ErrorCode::General)
        .await;
    assert!(
        message.contains(MODE) && !message.contains("loud"),
        "{message}"
    );
    let message = fixture
        .refused(
            &runtime,
            &frame("config.prompt_mode.toggle", json!({})),
            ErrorCode::General,
        )
        .await;
    assert!(message.contains(MODE), "{message}");
    let error = source
        .read()
        .await
        .expect_err("damaged settings")
        .to_string();
    assert!(error.contains(MODE) && !error.contains("loud"), "{error}");

    // With two damaged rows neither write can check the other one.
    fixture
        .refused(&runtime, &set(priority, "2"), ErrorCode::General)
        .await;
    let request = frame("config.prompt_mode.set", json!({"mode": "normal"}));
    fixture
        .refused(&runtime, &request, ErrorCode::General)
        .await;
    let rows = fixture
        .stopped(runtime, &[priority, MODE, "peer.name"])
        .await;
    assert_eq!(row_of(&rows[0]), (r#""high""#, 1));
    assert_eq!(row_of(&rows[1]), (r#""loud""#, 1));
    assert!(rows[2].is_none());
}

#[test]
fn joined_settings_writes_refuse_damaged_rows_by_name() {
    within(damaged_rows);
}

async fn one_damaged_row_is_repaired() {
    let priority = "defaults.task.priority";
    let (fixture, runtime) = Fixture::start(&[(priority, r#""high""#)], &[]).await;
    let source = runtime.settings_source();
    let error = source
        .read()
        .await
        .expect_err("damaged setting")
        .to_string();
    assert!(error.contains(priority), "{error}");
    fixture.applied(&runtime, &set(priority, "2")).await;
    assert_eq!(
        source
            .read()
            .await
            .expect("repaired")
            .defaults
            .task
            .priority,
        2
    );
    fixture.stopped(runtime, &[]).await;
}

#[test]
fn joined_settings_write_repairs_the_damaged_row_it_replaces() {
    within(one_damaged_row_is_repaired);
}

fn row_key(name: &str) -> &'static str {
    let (name, setting) = config::known(name).expect("a known setting");
    setting.row_key(name)
}

/// `broken` and `second` are rows that the candidate check makes no use of.
/// While one is damaged, no write that would keep it commits, and each answers
/// as the standalone read of that setting does.
async fn skipped_row(broken: &'static str, second: &'static str) {
    let keys = [row_key(broken), "peer.name", "peer.listen", MODE];
    let seeded = [
        (row_key(broken), BROKEN),
        ("peer.name", r#""seeded""#),
        (MODE, r#""normal""#),
    ];
    let toggle = || frame("config.prompt_mode.toggle", json!({}));
    let (fixture, runtime) = Fixture::start(&seeded, &[]).await;
    let expected = fixture
        .standalone(&runtime, broken)
        .await
        .expect_err("the standalone read refuses the row");
    assert_eq!(expected.code, ErrorCode::General);
    assert_eq!(expected.execution, Execution::NotExecuted);
    let message = expected.message.to_string();
    assert!(
        message.contains(broken) && !message.contains("sentinel"),
        "{message}"
    );

    let before = fixture.rows(&runtime, &keys).await;
    for request in [
        set("peer.listen", "invented:0"),
        set("peer.name", "seeded"),
        frame("config.prompt_mode.set", json!({"mode": "eco"})),
        frame("config.prompt_mode.set", json!({"mode": "normal"})),
        toggle(),
    ] {
        let error = fixture
            .change(&runtime, &request)
            .await
            .expect_err("the damaged row refuses the write");
        assert_eq!(error, expected);
    }
    assert_eq!(fixture.rows(&runtime, &keys).await, before);

    // The only damaged row can be replaced, and then the rest writes again.
    assert_eq!(
        fixture.applied(&runtime, &set(broken, "7")).await,
        json!({"key": broken, "value": 7, "revision": 2})
    );
    assert_eq!(fixture.applied(&runtime, &toggle()).await, json!("eco"));
    let rows = fixture.stopped(runtime, &keys).await;
    assert_eq!(row_of(&rows[0]), ("7", 2));
    assert_eq!(rows[1], before[1]);
    assert!(rows[2].is_none());
    assert_eq!(row_of(&rows[3]), (r#""eco""#, 2));

    // With a second damaged row, neither can be replaced past the other.
    let keys = [row_key(broken), row_key(second)];
    let seeded = keys.map(|key| (key, BROKEN));
    let (fixture, runtime) = Fixture::start(&seeded, &[]).await;
    for (replaced, other) in [(broken, second), (second, broken)] {
        let expected = fixture
            .standalone(&runtime, other)
            .await
            .expect_err("the standalone read refuses the row");
        let error = fixture
            .change(&runtime, &set(replaced, "7"))
            .await
            .expect_err("the other damaged row refuses the write");
        assert_eq!(error, expected);
    }
    for row in fixture.stopped(runtime, &keys).await {
        assert_eq!(row_of(&row), (BROKEN, 1));
    }
}

#[test]
fn joined_settings_writes_refuse_a_damaged_run_cap() {
    within(|| skipped_row(CAP, SUCCESS_DAYS));
}

#[test]
fn joined_settings_writes_refuse_a_damaged_success_retention() {
    within(|| skipped_row(SUCCESS_DAYS, FAILED_DAYS));
}

#[test]
fn joined_settings_writes_refuse_a_damaged_failed_retention() {
    within(|| skipped_row(FAILED_DAYS, CAP));
}

/// An absent row, no cap, `"never"` and numbers, in each row the candidate
/// check makes no use of, let other writes through and stay as they are.
async fn readable_skipped_rows() {
    let keys = [row_key(CAP), SUCCESS_DAYS, FAILED_DAYS];
    for values in [
        [None, None, None],
        [Some("null"), Some(r#""never""#), Some(r#""never""#)],
        [Some("0"), Some("0"), Some("365")],
        [Some("4"), Some("30"), Some("7")],
    ] {
        let seeded: Vec<(&str, &str)> = keys
            .iter()
            .zip(values)
            .filter_map(|(&key, value)| Some((key, value?)))
            .collect();
        let (fixture, runtime) = Fixture::start(&seeded, &[]).await;
        let before = fixture.rows(&runtime, &keys).await;
        fixture
            .applied(&runtime, &set("peer.listen", "invented:0"))
            .await;
        fixture
            .applied(&runtime, &set("peer.listen", "invented:0"))
            .await;
        let eco = frame("config.prompt_mode.set", json!({"mode": "eco"}));
        assert_eq!(fixture.applied(&runtime, &eco).await, json!("eco"));
        let toggle = frame("config.prompt_mode.toggle", json!({}));
        assert_eq!(fixture.applied(&runtime, &toggle).await, json!("normal"));
        assert_eq!(fixture.stopped(runtime, &keys).await, before, "{values:?}");
    }
}

#[test]
fn joined_settings_writes_pass_readable_rows_they_do_not_check() {
    within(readable_skipped_rows);
}

async fn fresh_source() {
    let (fixture, runtime) = Fixture::start(&[], &[]).await;
    let source: Arc<dyn ConfigStore> = runtime.settings_source();
    let read = || async {
        serde_json::to_value(source.read().await.expect("the stored settings"))
            .expect("the config encodes")
    };
    // No row yet: the defaults, and nothing of the 1.0 file beside the store.
    assert_eq!(
        source.read().await.expect("an empty store"),
        default_config()
    );

    for &(name, typed, _, stored) in LEAVES {
        fixture.applied(&runtime, &set(name, typed)).await;
        let expected: Value = serde_json::from_str(stored).expect("the expected value is JSON");
        if name.starts_with("retention.") {
            // Not part of the runtime config: the prune job reads its own.
            assert_eq!(get_by_path(&read().await, name), None, "{name}");
        } else {
            assert_eq!(get_by_path(&read().await, name), Some(&expected), "{name}");
            assert_eq!(source.get(name).await.expect("a key"), Some(expected));
        }
    }
    for (typed, limit) in [("3", 3), ("null", 6), ("0", 0)] {
        fixture.applied(&runtime, &set(CAP, typed)).await;
        assert_eq!(
            source
                .read()
                .await
                .expect("the cap")
                .scheduling
                .max_concurrent_agents,
            limit,
            "{typed}"
        );
    }
    fixture
        .applied(&runtime, &set("prompt.template", "null"))
        .await;
    assert_eq!(get_by_path(&read().await, "prompt.template"), None);

    let current = source.read().await.expect("the stored settings");
    std::fs::write(Paths::new(fixture.root.path()).config_path(), b"{}").expect("change the file");
    assert_eq!(source.read().await.expect("unchanged"), current);
    std::fs::write(Paths::new(fixture.root.path()).config_path(), DECOY).expect("restore it");
    assert!(source.write(&current).await.is_err());
    assert!(source.set("project.name", json!("x")).await.is_err());
    assert_eq!(source.read().await.expect("unchanged"), current);

    // The source is still held: it must not keep the data directory.
    fixture.stopped(runtime, &[]).await;
    assert!(source.read().await.is_err());
}

#[test]
fn joined_settings_source_reads_each_update_and_no_file() {
    within(fresh_source);
}

async fn projected_onboarding(view: &dyn ReadSnapshot) -> Result<bool, ErrorBody> {
    state(
        view,
        &[],
        &DaemonProcess {
            pid: 1,
            started_at: orch_core::clock::iso_from_epoch_ms(NOW),
        },
    )
    .await
    .map(|state| {
        state
            .onboarding_completed
            .expect("state.get projects onboarding")
    })
}

/// One apply through the runtime's writer: the rows that differ and no others,
/// and a reply that a read after it gives back.
async fn definition_applies() {
    let seeded = [("run_cap", "9"), ("legacy.config", r#"{"kept":1}"#)];
    let (fixture, runtime) = Fixture::start(&seeded, &[]).await;
    let before = fixture.definition(&runtime).await;
    assert_eq!(before.agent_limit_source, AgentLimitSource::Stored);
    let request = frame(
        "config.definition.apply",
        json!({
            "definition": {
                "input": {"format": "json", "document": r#"{"project":{"name":"fern"}}"#},
                "kind": "patch",
                "base_digest": before.digest.as_str(),
            },
            "agent_limit": "default",
            "base_agent_limit_source": "stored",
        }),
    );
    let reply = fixture.applied(&runtime, &request).await;
    let after = fixture.definition(&runtime).await;
    assert_eq!(
        reply,
        serde_json::to_value(&after).expect("the definition is JSON")
    );
    assert_eq!(after.agent_limit_source, AgentLimitSource::Default);
    // The same request again is stale and writes nothing. It is refused as the
    // standalone apply refuses a digest that is not that of what is stored.
    let stored = serde_json::from_str(&after.document).expect("the document is JSON");
    let expected = check_digest(&stored, Some(&before.digest))
        .expect_err("the standalone check refuses the old digest");
    let error = fixture
        .change(&runtime, &request)
        .await
        .expect_err("the stale request is refused");
    assert_eq!(error, expected);
    let rows = fixture
        .stopped(runtime, &["project.name", "run_cap", "legacy.config"])
        .await;
    assert_eq!(row_of(&rows[0]), (r#""fern""#, 1));
    assert!(rows[1].is_none());
    assert_eq!(row_of(&rows[2]), (r#"{"kept":1}"#, 1));
}

#[test]
fn joined_definition_apply_writes_the_rows_that_differ_in_one_unit() {
    within(|| async { Box::pin(definition_applies()).await });
}

/// `policy.get` and `policy.set` through the runtime's reader and writer. The
/// second project's policy is on at revision 3, which the served one, absent at
/// first and off at revision 2 in the end, is at no time.
async fn policy_round_trip() {
    let (fixture, runtime) = Fixture::start_beside(&[], &[], &["false", "false", "true"]).await;
    let unset = fixture.policy(&runtime).await;
    assert!(!unset.preapproval);
    assert_eq!(unset.revision, None);
    fixture
        .set_policy(&runtime, true, None)
        .await
        .expect("the policy is set");
    let on = fixture.policy(&runtime).await;
    assert!(on.preapproval);
    assert_eq!(on.revision, Revision::new(1));
    let stale = fixture
        .set_policy(&runtime, false, Some(2))
        .await
        .expect_err("the row is not at that revision");
    assert_eq!(stale.code, ErrorCode::StaleRevision);
    assert_eq!(stale.execution, Execution::NotExecuted);
    fixture
        .set_policy(&runtime, false, Some(1))
        .await
        .expect("the policy is changed");
    let rows = fixture.stopped(runtime, &["preapproval"]).await;
    assert_eq!(row_of(&rows[0]), ("false", 2));
    let storage = open_storage(&fixture.root.path().join("data"));
    let other = storage.read(owner(OTHER)).await.expect("the other project");
    let row = other
        .get(EntityKind::Config, "preapproval")
        .await
        .expect("read the other project's policy");
    assert_eq!(row_of(&row), ("true", 3));
    drop(other);
    storage.close().await.expect("the reopened fixture closes");
}

#[test]
fn joined_policy_get_and_set_keep_a_revisioned_boolean() {
    within(|| async { Box::pin(policy_round_trip()).await });
}

async fn onboarding_case(
    seed: Option<&'static str>,
    expected: Result<(&'static str, u64), ErrorCode>,
) {
    let rows: Vec<_> = [
        ("legacy.config", r#"{"sentinel":1}"#),
        ("preapproval", "false"),
    ]
    .into_iter()
    .chain(seed.map(|value| (ONBOARDING, value)))
    .collect();
    let (fixture, runtime) = Fixture::start(&rows, &[]).await;
    let paths = Paths::new(fixture.root.path());
    let legacy_state = br#"{"onboarding_completed":false}"#;
    std::fs::write(paths.state_path(), legacy_state).expect("write the invented 1.0 state");
    let request = frame("state.complete_onboarding", json!({}));
    let admit = || {
        AdmittedChange::admit(
            &fixture.facts(),
            &fixture.connection,
            Some(&fixture.owner),
            &request,
        )
        .expect("the owner can complete onboarding")
    };
    let projection = || {
        runtime.read(owner(&fixture.served.key), |snapshot| {
            Box::pin(projected_onboarding(snapshot))
        })
    };
    let before = projection()
        .await
        .expect("read state.get before completing");
    let served_row = || async { fixture.rows(&runtime, &[ONBOARDING]).await };
    let old = served_row().await;
    let decoys = fixture
        .rows(&runtime, &["legacy.config", "preapproval"])
        .await;
    let stored = match expected {
        Ok((value, revision)) => {
            assert_eq!(before.expect("valid prior state"), seed == Some("true"));
            if seed == Some("false") {
                let discarded = admit()
                    .run_complete_onboarding(|caller, work| {
                        runtime.write(
                            caller,
                            Box::new(move |unit| {
                                work(unit)?;
                                let row = unit.get(EntityKind::Config, ONBOARDING)?;
                                assert_eq!(row_of(&row), ("true", revision));
                                Err(store::StoreError::Unrepresentable)
                            }),
                        )
                    })
                    .await;
                assert_error(discarded, ErrorCode::InvalidArguments);
                assert_eq!(served_row().await, old, "the rolled back row is unchanged");
            }
            assert_eq!(
                admit()
                    .run_complete_onboarding(|caller, work| runtime.write(caller, work))
                    .await
                    .expect("complete onboarding"),
                Executed::Applied("null".into())
            );
            assert!(
                projection()
                    .await
                    .expect("read state.get")
                    .expect("valid state.get")
            );
            let committed = served_row().await;
            assert_eq!(row_of(&committed[0]), (value, revision));
            if seed == Some("true") {
                assert_eq!(committed, old);
            }
            assert_eq!(
                admit()
                    .run_complete_onboarding(|caller, work| runtime.write(caller, work))
                    .await
                    .expect("complete onboarding again"),
                Executed::Applied("null".into())
            );
            assert_eq!(served_row().await, committed);
            committed
        }
        Err(code) => {
            let expected = before.expect_err("state.get refuses the equivalent damaged row");
            assert_eq!(expected.code, code);
            let error = admit()
                .run_complete_onboarding(|caller, work| runtime.write(caller, work))
                .await
                .expect_err("completing onboarding refuses damaged state");
            assert_eq!(error, expected);
            assert_eq!(served_row().await, old);
            old
        }
    };
    let rows = fixture
        .stopped(runtime, &[ONBOARDING, "legacy.config", "preapproval"])
        .await;
    assert_eq!(&rows[..1], stored.as_slice());
    assert_eq!(&rows[1..], decoys.as_slice());
    let data = fixture.root.path().join("data");
    let storage = open_storage(&data);
    let view = storage
        .read(owner(&fixture.served.key))
        .await
        .expect("reopen state.get");
    let reopened = projected_onboarding(view.as_ref()).await;
    match expected {
        Ok(_) => assert!(reopened.expect("onboarding remains complete")),
        Err(code) => assert_error(reopened, code),
    }
    drop(view);
    storage
        .close()
        .await
        .expect("close the reopened state view");
    assert_eq!(
        std::fs::read(paths.state_path()).expect("read the 1.0 state"),
        legacy_state
    );
    super::registry::assert_registry_history(&data, [(&fixture.served.key, 0), (OTHER, 0)]);
    super::registry::assert_config_detail(&data, &fixture.served.key, ONBOARDING, true);
    super::registry::assert_config_detail(&data, OTHER, ONBOARDING, true);
}

#[test]
fn joined_onboarding_creates_updates_and_preserves_true() {
    within(|| async {
        for (seed, revision) in [(None, 1), (Some("false"), 2), (Some("true"), 1)] {
            Box::pin(onboarding_case(seed, Ok(("true", revision)))).await;
        }
    });
}

#[test]
fn joined_onboarding_refuses_non_boolean_state() {
    within(|| async {
        for seed in [r#""yes""#, "null"] {
            Box::pin(onboarding_case(Some(seed), Err(ErrorCode::General))).await;
        }
    });
}
