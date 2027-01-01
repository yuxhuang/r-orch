use super::*;
use crate::ops::OpContext;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use orch_core::store::{Caller, Principal};
use orch_infra::models::CommandOutput;
use orch_proto::error::{ErrorCode, Execution};
use orch_proto::frame::MAX_FRAME_BYTES;
use orch_proto::handshake::{self, CallerKind, Session, SessionMode};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

const PROJECT: &str = "synthetic-project";
const SEQ: u64 = 37;

#[derive(Default)]
struct Discovery {
    cache_reads: AtomicUsize,
}

#[async_trait::async_trait]
impl DiscoveryRuntime for Discovery {
    async fn run_command(&self, _: &str, _: &[&str]) -> orch_core::Result<CommandOutput> {
        panic!("these fixtures must never invoke a command");
    }

    async fn read_text_file(&self, path: &Path) -> orch_core::Result<String> {
        assert_eq!(path, Path::new("/synthetic/codex/models_cache.json"));
        self.cache_reads.fetch_add(1, Ordering::Relaxed);
        Err(orch_core::Error::other("synthetic unavailable cache"))
    }

    fn codex_home(&self) -> PathBuf {
        "/synthetic/codex".into()
    }
}

fn request(op: &str, args: Value) -> RequestFrame3 {
    RequestFrame3::parse(&json!({"id": 17, "req": {"op": op, "args": args}}).to_string()).unwrap()
}

fn caller(project: &str, principal: Principal) -> Caller {
    Caller {
        project: project.into(),
        principal,
    }
}

fn owner(project: &str) -> Caller {
    caller(
        project,
        Principal::Owner {
            identity: "synthetic-owner".into(),
        },
    )
}

fn session() -> OpContext {
    OpContext::new(Session {
        caller: handshake::Caller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: None,
        },
        mode: SessionMode::ReadOnly,
    })
}

fn authority<'a>(caller: &'a Caller, session: &'a OpContext) -> Authority<'a> {
    Authority {
        project: PROJECT,
        caller,
        session: Some(session),
        lease: None,
    }
}

fn answer(reply: &ReadReply) -> Value {
    let mut payload = Vec::new();
    let mut parts = 0;
    let mut answer = None;
    for line in reply.lines() {
        assert!(answer.is_none());
        assert_eq!(line.last(), Some(&b'\n'));
        assert!(line.len() - 1 <= MAX_FRAME_BYTES);
        let frame: Value = serde_json::from_slice(&line).unwrap();
        assert_eq!(frame["id"], 17);
        if let Some(part) = frame.get("part") {
            assert_eq!(part["kind"], "result_chunk");
            assert_eq!(part["n"], parts);
            payload.extend(STANDARD.decode(part["data"].as_str().unwrap()).unwrap());
            parts += 1;
        } else {
            assert_eq!(frame["commit_seq"], SEQ);
            if parts == 0 {
                answer = Some(frame["ok"].clone());
            } else {
                assert_eq!(
                    frame["ok"],
                    json!({
                        "streamed": true,
                        "encoding": "json_utf8",
                        "bytes": payload.len(),
                        "sha256": format!("{:x}", Sha256::digest(&payload)),
                    })
                );
                answer = Some(serde_json::from_slice(&payload).unwrap());
            }
        }
    }
    answer.unwrap()
}

fn fixture(root: &Path, name: &str, rules: &[&str]) -> PathBuf {
    let dir = root.join(name);
    std::fs::create_dir_all(dir.join("agents")).unwrap();
    std::fs::write(
        dir.join("org.yml"),
        format!(
            "schema_version: 1\nname: {name}\ndescription: Synthetic template\nlead: lead\nrules: {}\n",
            serde_json::to_string(rules).unwrap()
        ),
    ).unwrap();
    std::fs::write(
        dir.join("agents/lead.yml"),
        "name: lead\nrole: Coordinate synthetic work.\n",
    )
    .unwrap();
    dir
}

fn unexpected_config() -> std::future::Ready<OpResult<OrchestratorConfig>> {
    panic!("configuration is only needed for an admitted resolved show");
}

#[tokio::test]
async fn model_catalog_keeps_requested_order_and_discovery_fallback() {
    let runtime = Arc::new(Discovery::default());
    let owner = owner(PROJECT);
    let session = session();
    let auth = authority(&owner, &session);
    let frame = request("models.catalog", json!({"adapters": ["shell", "codex"]}));
    let models = reply(&auth, &frame, || SEQ, runtime.clone(), unexpected_config)
        .await
        .unwrap();
    assert_eq!(
        answer(&models),
        json!([
            {"adapter":"shell","models":[{"value":"","label":"Default","hint":"model is not used by the shell adapter"}]},
            {"adapter":"codex","models":[{"value":"","label":"Default","hint":"use Codex configured default"}]}
        ])
    );
    assert_eq!(runtime.cache_reads.load(Ordering::Relaxed), 1);
    let frame = request("models.catalog", json!({"adapters": []}));
    let empty = reply(&auth, &frame, || SEQ, runtime.clone(), unexpected_config)
        .await
        .unwrap();
    assert_eq!(answer(&empty), json!([]));
    assert_eq!(runtime.cache_reads.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn template_reads_keep_shapes_and_stay_within_the_selected_fixture() {
    let root = tempfile::tempdir().unwrap();
    let dir = fixture(root.path(), "sample", &[]);
    fixture(root.path(), "other", &[]);
    let owner = owner(PROJECT);
    let session = session();
    let auth = authority(&owner, &session);
    let runtime = Arc::new(Discovery::default());
    let read = async |op, args| {
        let request = request(op, args);
        let reply = reply(&auth, &request, || SEQ, runtime.clone(), unexpected_config)
            .await
            .unwrap();
        answer(&reply)
    };
    let selector = json!({"template_dir": {"utf8":dir}});
    let list = read(
        "org.template.list",
        json!({"template_dir": {"utf8":root.path()}}),
    )
    .await;
    assert_eq!(
        list,
        json!([
            {"name":"other","source":{"kind":"user","path":{"utf8":root.path().join("other")}},"shadowed":false},
            {"name":"sample","source":{"kind":"user","path":{"utf8":dir}},"shadowed":false},
        ])
    );

    let show = read("org.template.show", json!({"selector": selector})).await;
    assert_eq!(
        show["source"],
        json!({"kind":"directory","path":{"utf8":dir.canonicalize().unwrap()}})
    );
    assert_eq!(show["bundle"]["org"]["name"], "sample");
    assert!(show.get("resolved_agents").is_none());
    let agents = read("org.template.agent.list", json!({"selector": selector})).await;
    assert_eq!(agents.as_array().unwrap().len(), 1);
    assert_eq!(agents[0]["name"], "lead");
    assert_eq!(agents[0]["role"], "Coordinate synthetic work.");

    for (op, args, expected_name) in [
        (
            "org.template.definition.get",
            json!({"selector":selector}),
            "sample",
        ),
        (
            "org.template.agent.definition.get",
            json!({"selector":selector,"agent":"lead"}),
            "lead",
        ),
    ] {
        let value = read(op, args).await;
        let document = value["document"].as_str().unwrap();
        let decoded: Value = serde_json::from_str(document).unwrap();
        assert_eq!(decoded["name"], expected_name);
        assert_eq!(value["digest"], format!("{:x}", Sha256::digest(document)));
    }
    assert!(!root.path().join("other/.template.lock").exists());
    assert_eq!(runtime.cache_reads.load(Ordering::Relaxed), 0);

    let frame = request(
        "org.template.show",
        json!({"selector":selector,"resolved":true}),
    );
    let mut config = orch_domain::default_config();
    config.defaults.agent.adapter = "codex".into();
    let resolved = reply(
        &auth,
        &frame,
        || SEQ,
        runtime,
        || std::future::ready(Ok(config)),
    )
    .await
    .unwrap();
    assert_eq!(answer(&resolved)["resolved_agents"][0]["adapter"], "codex");
}

#[tokio::test]
async fn authority_refuses_every_row_before_host_work() {
    let root = tempfile::tempdir().unwrap();
    let dir = fixture(root.path(), "sample", &[]);
    let runtime = Arc::new(Discovery::default());
    let session = session();
    let selector = json!({"template_dir": {"utf8":dir}});
    for who in [
        owner("another-project"),
        caller(
            PROJECT,
            Principal::Worker {
                identity: "synthetic-worker".into(),
            },
        ),
    ] {
        let auth = authority(&who, &session);
        for (op, args) in [
            ("models.catalog", json!({"adapters":["codex"]})),
            ("org.template.list", json!({"template_dir":{"utf8":dir}})),
            (
                "org.template.show",
                json!({"selector":selector,"resolved":true}),
            ),
            ("org.template.definition.get", json!({"selector":selector})),
            ("org.template.agent.list", json!({"selector":selector})),
            (
                "org.template.agent.definition.get",
                json!({"selector":selector,"agent":"lead"}),
            ),
        ] {
            let frame = request(op, args);
            let denied = reply(&auth, &frame, || SEQ, runtime.clone(), unexpected_config)
                .await
                .unwrap_err();
            assert_eq!(denied.code, ErrorCode::NotPermitted, "{op}");
            assert_eq!(denied.execution, Execution::NotExecuted, "{op}");
        }
    }
    assert_eq!(runtime.cache_reads.load(Ordering::Relaxed), 0);
    assert!(!dir.join(".template.lock").exists());
}

#[tokio::test]
async fn template_show_streams_the_complete_escaped_result() {
    let root = tempfile::tempdir().unwrap();
    let dir = fixture(root.path(), "large", &["long"]);
    std::fs::create_dir(dir.join("rules")).unwrap();
    let rule = "\"\"\n".repeat(320_000);
    std::fs::write(dir.join("rules/long.md"), &rule).unwrap();
    let owner = owner(PROJECT);
    let session = session();
    let auth = authority(&owner, &session);
    let frame = request(
        "org.template.show",
        json!({"selector":{"template_dir":{"utf8":dir}}}),
    );
    let result = reply(
        &auth,
        &frame,
        || SEQ,
        Arc::new(Discovery::default()),
        unexpected_config,
    )
    .await
    .unwrap();
    assert!(result.lines().count() > 1);
    assert_eq!(answer(&result)["bundle"]["rules"]["long"], rule);
}

#[tokio::test]
async fn a_missing_template_fails_the_whole_reply_before_config() {
    let root = tempfile::tempdir().unwrap();
    let owner = owner(PROJECT);
    let session = session();
    let auth = authority(&owner, &session);
    let frame = request(
        "org.template.show",
        json!({
            "selector":{"template_dir":{"utf8":root.path().join("missing")}},
            "resolved":true,
        }),
    );
    let error = reply(
        &auth,
        &frame,
        || SEQ,
        Arc::new(Discovery::default()),
        unexpected_config,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::General);
}
