use super::*;
use crate::call::hex_sha256;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use orch_domain::{
    AdapterKind, Agent, AgentConfig, AgentStats, AgentStatus, ApprovalPolicy, Goal, GoalStatus,
    Message, MessageChannel, MessageStatus, ModelTier, PromptMode, PromptModeSource, RemoteConfig,
    Run, RunEvent, RunEventType, RunStatus, Task, TaskStatus, TuiPaletteName, default_state,
    org_templates::AgentDefinition,
};
use orch_proto::bounded::{BoundedString, Id, ShortText, Text};
use orch_proto::error::{ErrorBody, ErrorCode, Execution, NoDaemonDetail};
use orch_proto::frame::{
    MAX_DEPTH, MAX_FRAME_BYTES, Part, PartFrame, PartKind, RequestId, StreamEncoding,
    StreamedResult,
};
use orch_proto::handshake::{
    self, Caller, CallerKind, HandshakeReply, HelloFrame, MAX_HANDSHAKE_BYTES, Reject, RejectCode,
    SessionMode, Welcome,
};
use orch_proto::ndjson::{FrameReader, write_frame};
use orch_proto::ops::results::{
    AdapterModels, AgentShopTemplate, CheckStatus, ContextEntry, DispatchState, DoctorCheck,
    DoctorReport, EffectiveConfig, ModelOption, OrgAgentEntry, OrgTemplate, OwnershipStatus,
    TemplateListEntry, TemplateSource,
};
use orch_proto::ops::{CATALOGUE, OpClass, Request, args};
use orch_proto::v3::PROTOCOL;
use orch_proto::v3::bootstrap::LaunchContext3;
use orch_proto::v3::config_definition::{AgentLimitSource, DefinitionDocument3};
use orch_proto::v3::daemon_status::{Dispatch3, Unreadable};
use orch_proto::v3::doctor_run::DoctorReport3;
use orch_proto::v3::key::{KeyRule, RequestKey, key_rule};
use orch_proto::v3::page::PAGED_OPS;
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::response::{ErrFrame3, OkFrame3};
use orch_proto::v3::revision::{ConfigValue3, Revision, Versioned, accepts_expected_revision};
use orch_proto::v3::storage_health::{StorageHealth, ToolFailures};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::os::unix::fs::DirBuilderExt;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::io::{AsyncWriteExt as _, BufReader, DuplexStream, ReadHalf, WriteHalf};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

type ServerRead = FrameReader<BufReader<ReadHalf<DuplexStream>>>;
type ServerWrite = WriteHalf<DuplexStream>;

const AT: &str = "2026-01-01T00:00:00.000Z";

fn fixture_project() -> (tempfile::TempDir, Project) {
    let dir = tempfile::tempdir().expect("create private temp dir");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(dir.path().join(".orchestry"))
        .expect("create private .orchestry dir");
    let project = Project::discover(dir.path(), None).expect("discover temp project");
    (dir, project)
}

fn fixture_caller() -> Caller {
    Caller {
        kind: CallerKind::Cli,
        agent_id: None,
        pid: None,
    }
}

fn fixture_key(tag: &str) -> RequestKey {
    RequestKey::new(format!("fixture-ordinary-key-{tag}")).expect("valid request key")
}

fn rev(n: u64) -> Revision {
    Revision::new(n).expect("positive revision")
}

fn id(s: &str) -> Id {
    Id::new(s).expect("valid bounded id")
}

fn welcome_v3(hello: &HelloFrame) -> Welcome {
    Welcome {
        protocol: PROTOCOL,
        binary: BoundedString::new(orch_proto::BINARY_VERSION).expect("binary version fits"),
        project_id: hello.hello.project_id,
        project_root: hello.hello.project_root.clone(),
        instance: id("fixture-v3-instance"),
        pid: 42,
        compatible: true,
        stop_state: None,
    }
}

async fn open_session<F, Fut>(script: F) -> (tempfile::TempDir, OrdinarySession, JoinHandle<()>)
where
    F: FnOnce(ServerRead, ServerWrite) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let (dir, project) = fixture_project();
    let (client, server) = tokio::io::duplex(4 * 1024 * 1024);
    let task = tokio::spawn(async move {
        let (read, mut write) = tokio::io::split(server);
        let mut read = FrameReader::new(BufReader::new(read));
        let hello: HelloFrame = read
            .read(MAX_HANDSHAKE_BYTES)
            .await
            .expect("read hello")
            .expect("hello frame present");
        assert_eq!(hello.hello.protocol, PROTOCOL);
        write_frame(
            &mut write,
            &HandshakeReply::welcome(welcome_v3(&hello)),
            MAX_HANDSHAKE_BYTES,
        )
        .await
        .expect("write welcome");
        script(read, write).await;
    });
    let session =
        OrdinarySession::from_stream(project, client, fixture_caller(), SessionMode::Normal)
            .await
            .expect("open protocol-3 ordinary session");
    (dir, session, task)
}

async fn recv_v3(read: &mut ServerRead) -> RequestFrame3 {
    let line = read
        .read_line(MAX_FRAME_BYTES)
        .await
        .expect("read request line")
        .expect("request line present");
    RequestFrame3::decode(&line).expect("decode protocol-3 request frame")
}

async fn send_frame<T: Serialize>(write: &mut ServerWrite, frame: &T) {
    write_frame(write, frame, MAX_FRAME_BYTES)
        .await
        .expect("write frame");
}

async fn send_raw_ok(write: &mut ServerWrite, id: RequestId, ok_raw: &str, commit_seq: u64) {
    let line = format!(
        "{{\"id\":{},\"ok\":{},\"commit_seq\":{}}}\n",
        id.0.get(),
        ok_raw,
        commit_seq
    );
    write
        .write_all(line.as_bytes())
        .await
        .expect("write raw ok line");
    write.flush().await.expect("flush raw ok line");
}

fn ok_applied<T: Serialize>(id: RequestId, value: &T, commit_seq: u64) -> OkFrame3 {
    OkFrame3::applied(
        id,
        serde_json::value::to_raw_value(value).expect("serialize ok body"),
        commit_seq,
    )
}

fn ok_replay<T: Serialize>(id: RequestId, value: &T, commit_seq: u64) -> OkFrame3 {
    OkFrame3::replay(
        id,
        serde_json::value::to_raw_value(value).expect("serialize replay body"),
        commit_seq,
    )
}

fn assert_unknown(error: &ClientError) {
    assert!(
        matches!(
            error,
            ClientError::Connection(NoDaemon::NoDaemon {
                detail: NoDaemonDetail::RequestOutcomeUnknown,
                ..
            })
        ),
        "expected RequestOutcomeUnknown, got {error:?}"
    );
    assert_eq!(error.exit_code(), 7);
}

fn assert_invalid_args(error: &ClientError, needle: &str) {
    assert!(
        matches!(error, ClientError::InvalidArguments(msg) if msg.contains(needle)),
        "expected InvalidArguments containing {needle:?}, got {error:?}"
    );
    assert_eq!(error.exit_code(), 2);
}

fn sample_task(task_id: &str) -> Task {
    Task {
        id: task_id.into(),
        title: "fixture task".into(),
        description: "synthetic task description".into(),
        status: TaskStatus::Todo,
        priority: 2,
        assignee: None,
        depends_on: Vec::new(),
        labels: Vec::new(),
        created_at: AT.into(),
        updated_at: AT.into(),
        attempts: 0,
        max_attempts: 3,
        workspace_mode: None,
        workspace: None,
        proof: None,
        review_criteria: None,
        review_results: None,
        scope: None,
        feedback: None,
        goal_id: None,
        attachments: None,
    }
}

fn sample_agent(agent_id: &str) -> Agent {
    Agent {
        id: agent_id.into(),
        name: "fixture-agent".into(),
        adapter: "shell".into(),
        role: None,
        config: AgentConfig::default(),
        status: AgentStatus::Idle,
        current_task: None,
        autonomous: None,
        stats: AgentStats::default(),
        last_error: None,
        capabilities: Vec::new(),
        remote: None,
    }
}

fn sample_goal(goal_id: &str) -> Goal {
    Goal {
        id: goal_id.into(),
        title: "fixture goal".into(),
        description: String::new(),
        status: GoalStatus::Active,
        assignee: None,
        created_at: AT.into(),
        updated_at: None,
    }
}

fn sample_run(run_id: &str) -> Run {
    Run {
        id: run_id.into(),
        task_id: "tsk_fixture".into(),
        agent_id: "agt_fixture".into(),
        attempt: 1,
        status: RunStatus::Running,
        started_at: AT.into(),
        finished_at: None,
        workspace_path: "/synthetic/workspace".into(),
        prompt: "synthetic prompt".into(),
        pid: None,
        process_start: None,
        error: None,
        error_kind: None,
        tokens: None,
    }
}

fn sample_context(key: &str) -> ContextEntry {
    ContextEntry {
        key: key.into(),
        value: "synthetic value".into(),
        created_at: AT.into(),
        updated_at: AT.into(),
        ttl_ms: None,
        expires_at: None,
    }
}

fn sample_health() -> StorageHealth {
    StorageHealth {
        writer: None,
        pooled_read_failures: None,
        checkpoint: None,
        finishes: None,
        last_tool_failure: ToolFailures {
            backup: None,
            export: None,
            query: None,
        },
    }
}

fn sample_daemon_status_json(with_health: bool, readable: bool) -> Value {
    let path = json!({"utf8": "/synthetic/project"});
    let mut obj = json!({
        "pid": 1234,
        "project_root": path,
        "socket": json!({"utf8": "/synthetic/project/daemon.sock"}),
        "protocol": PROTOCOL,
        "binary": orch_proto::BINARY_VERSION,
        "instance": "fixture-v3-instance",
        "executable": json!({"utf8": "/synthetic/bin/orch"}),
        "started_at": AT,
        "dispatch": if readable {
            json!({"dispatch_on": true, "batch_active": false})
        } else {
            json!("unreadable")
        },
        "running_tasks": if readable {
            json!(["tsk_1"])
        } else {
            Value::Null
        },
        "sessions": 1,
        "session_cap": 64,
        "busy_rejections": 2,
        "ownership": "held",
        "removed_env": ["SYNTHETIC_VAR"]
    });
    if with_health {
        obj["health"] = serde_json::to_value(sample_health()).expect("serialize health");
    }
    obj
}

// ── 1. Exhaustive catalogue partition and pre-send validation ──────────────

#[test]
fn local_protocol_stays_two_while_ordinary_adapter_is_inactive() {
    assert_eq!(orch_proto::LOCAL_PROTOCOL, 2);
}

#[test]
fn catalogue_is_partitioned_between_included_ordinary_and_excluded_ops() {
    let mut excluded_names = Vec::new();
    let mut excluded_map = BTreeMap::new();
    for &(name, reason) in EXCLUDED_OPS {
        excluded_names.push(name);
        let prev = excluded_map.insert(name, reason);
        assert!(prev.is_none(), "duplicate excluded op: {name}");
    }
    assert_eq!(excluded_names.len(), 29);

    // Every catalogue op appears in exactly one of: included OrdinaryOp or EXCLUDED_OPS.
    macro_rules! collect_included {
        ($( ($variant:ident, $method:ident, $name:literal, $args:ty, $out:ty, $class:ident) ),* $(,)?) => {{
            let mut included: BTreeMap<&'static str, (OpClass, OrdinaryKind)> = BTreeMap::new();
            $(
                collect_if_included!(included, $variant, $name, $args, OpClass::$class);
            )*
            included
        }};
    }

    macro_rules! collect_if_included {
        ($map:ident, TaskList, $($rest:tt)*) => {};
        ($map:ident, GoalList, $($rest:tt)*) => {};
        ($map:ident, GoalTasks, $($rest:tt)*) => {};
        ($map:ident, AgentList, $($rest:tt)*) => {};
        ($map:ident, TeamList, $($rest:tt)*) => {};
        ($map:ident, RunList, $($rest:tt)*) => {};
        ($map:ident, MessageList, $($rest:tt)*) => {};
        ($map:ident, MessageInbox, $($rest:tt)*) => {};
        ($map:ident, ContextList, $($rest:tt)*) => {};
        ($map:ident, Subscribe, $($rest:tt)*) => {};
        ($map:ident, Unsubscribe, $($rest:tt)*) => {};
        ($map:ident, TransferBegin, $($rest:tt)*) => {};
        ($map:ident, TransferChunk, $($rest:tt)*) => {};
        ($map:ident, TransferFinish, $($rest:tt)*) => {};
        ($map:ident, AttachmentStageImage, $($rest:tt)*) => {};
        ($map:ident, TaskDefinitionApply, $($rest:tt)*) => {};
        ($map:ident, AgentDefinitionApply, $($rest:tt)*) => {};
        ($map:ident, ConfigDefinitionApply, $($rest:tt)*) => {};
        ($map:ident, OrgTemplateDefinitionApply, $($rest:tt)*) => {};
        ($map:ident, OrgTemplateAgentAdd, $($rest:tt)*) => {};
        ($map:ident, OrgTemplateAgentDefinitionApply, $($rest:tt)*) => {};
        ($map:ident, LogsFollow, $($rest:tt)*) => {};
        ($map:ident, DispatchSet, $($rest:tt)*) => {};
        ($map:ident, DispatchTick, $($rest:tt)*) => {};
        ($map:ident, DispatchRunTask, $($rest:tt)*) => {};
        ($map:ident, DispatchRunAll, $($rest:tt)*) => {};
        ($map:ident, DispatchUntilTerminal, $($rest:tt)*) => {};
        ($map:ident, RequestCancel, $($rest:tt)*) => {};
        ($map:ident, DaemonStop, $($rest:tt)*) => {};
        ($map:ident, $variant:ident, $name:literal, $args:ty, $class:expr) => {{
            let prev = $map.insert($name, ($class, <$args as OrdinaryOp>::KIND));
            assert!(prev.is_none(), "duplicate included op: {}", $name);
        }};
    }

    let included = orch_proto::for_each_op!(collect_included);
    assert_eq!(included.len(), 82);
    assert_eq!(included.len() + excluded_map.len(), CATALOGUE.len());

    let catalogue_names: BTreeSet<&str> = CATALOGUE.iter().map(|(name, _)| *name).collect();
    for (&name, &reason) in &excluded_map {
        assert!(
            catalogue_names.contains(name),
            "excluded op {name} not in CATALOGUE"
        );
        assert!(
            !included.contains_key(name),
            "op {name} is both included and excluded"
        );
        if PAGED_OPS.contains(&name) {
            assert_eq!(reason, ExclusionReason::Paging, "{name}");
        }
    }

    // Every paged op in CATALOGUE must be excluded as Paging.
    for &paged in PAGED_OPS {
        if catalogue_names.contains(paged) {
            assert_eq!(
                exclusion_reason(paged),
                Some(ExclusionReason::Paging),
                "{paged} must be excluded as Paging"
            );
        }
    }

    // Every included op's OrdinaryKind must match key_rule and accepts_expected_revision.
    for (&name, &(class, kind)) in &included {
        let rule = key_rule(name, class);
        let rev_ok = accepts_expected_revision(name);
        let expected_kind = if name == "daemon.status" {
            OrdinaryKind::DaemonStatus
        } else if rule == KeyRule::Applies {
            OrdinaryKind::KeyedMutation {
                accepts_expected_revision: rev_ok,
            }
        } else if class == OpClass::Read {
            assert!(!rev_ok, "read {name} must not accept expected_revision");
            OrdinaryKind::Read
        } else {
            assert!(
                !rev_ok,
                "unkeyed mutation {name} must not accept expected_revision"
            );
            OrdinaryKind::UnkeyedMutation
        };
        assert_eq!(kind, expected_kind, "mismatch for {name}");
    }
}

#[test]
fn validation_enforces_exclusions_required_key_disallowed_key_and_expected_revision() {
    let key = fixture_key("validate");

    // Excluded ops are refused before wire encoding.
    let excluded_requests = [
        (
            Request::TaskList(args::TaskListArgs {
                status: None,
                goal_id: None,
            }),
            "paged list",
        ),
        (
            Request::Subscribe(args::SubscribeArgs {
                stores: orch_proto::bounded::BoundedVec::new(Vec::new()).expect("empty stores"),
                filter: None,
                bus: true,
            }),
            "subscription",
        ),
        (
            Request::Unsubscribe(args::UnsubscribeArgs { subscription: 1 }),
            "subscription",
        ),
        (
            Request::TransferBegin(args::TransferBeginArgs {
                purpose: args::TransferPurpose::Document,
                total_bytes: 16,
            }),
            "upload",
        ),
        (
            Request::AttachmentStageImage(args::AttachmentStageImageArgs {
                input_transfer: args::TransferToken(id("tok_1")),
                format: args::ImageFormat::Png,
            }),
            "upload",
        ),
        (
            Request::TaskDefinitionApply(args::TaskDefinitionApplyArgs {
                id: id("tsk_1"),
                definition: args::DefinitionInput {
                    input: args::DocumentInput {
                        document: Some(
                            args::DocumentText::new("title: test").expect("valid document"),
                        ),
                        input_transfer: None,
                        format: args::DocumentFormat::Yaml,
                    },
                    kind: args::MutationKind::Patch,
                    base_digest: None,
                },
            }),
            "transfer-capable apply",
        ),
        (
            Request::LogsFollow(args::LogsFollowArgs {
                run_id: None,
                task_id: None,
                agent_id: None,
            }),
            "dispatch and event-stream",
        ),
        (
            Request::DispatchSet(args::DispatchSetArgs {
                dispatch: args::DispatchSwitch::Off,
            }),
            "dispatch and event-stream",
        ),
        (
            Request::DispatchTick(args::DispatchTickArgs {}),
            "dispatch and event-stream",
        ),
        (
            Request::RequestCancel(args::RequestCancelArgs {
                id: RequestId(std::num::NonZeroU64::MIN),
            }),
            "Call::cancel",
        ),
        (
            Request::DaemonStop(args::DaemonStopArgs {}),
            "daemon.stop is excluded",
        ),
    ];
    for (req, needle) in excluded_requests {
        let err = validate_request(&req, &OrdinaryOptions::default())
            .expect_err("excluded op must fail validation");
        assert_invalid_args(&err, needle);
    }

    // Required key on keyed mutations.
    let assign_req = Request::TaskAssign(args::TaskAssignArgs {
        id: id("tsk_1"),
        agent_id: id("agt_1"),
    });
    let err = validate_request(&assign_req, &OrdinaryOptions::default())
        .expect_err("keyed op without key must fail");
    assert_invalid_args(&err, "requires a request key");

    assert_eq!(
        validate_request(
            &assign_req,
            &OrdinaryOptions {
                key: Some(key.clone()),
                expected_revision: None,
            },
        )
        .expect("keyed op without revision is valid"),
        OrdinaryKind::KeyedMutation {
            accepts_expected_revision: true,
        }
    );
    assert_eq!(
        validate_request(
            &assign_req,
            &OrdinaryOptions {
                key: Some(key.clone()),
                expected_revision: Some(rev(3)),
            },
        )
        .expect("keyed op with revision is valid"),
        OrdinaryKind::KeyedMutation {
            accepts_expected_revision: true,
        }
    );

    // Keyed op that does NOT accept expected_revision (task.create).
    let create_req = Request::TaskCreate(args::TaskCreateArgs {
        title: ShortText::new("fixture").expect("valid title"),
        description: None,
        priority: None,
        assignee: None,
        labels: None,
        depends_on: None,
        max_attempts: None,
        workspace_mode: None,
        review_criteria: None,
        scope: None,
        goal_id: None,
        attachments: None,
    });
    let err = validate_request(
        &create_req,
        &OrdinaryOptions {
            key: Some(key.clone()),
            expected_revision: Some(rev(1)),
        },
    )
    .expect_err("task.create must reject expected_revision");
    assert_invalid_args(&err, "does not accept expected_revision");

    // Reads and unkeyed mutations reject both key and expected_revision.
    for req in [
        Request::TaskGet(args::TaskGetArgs { id: id("tsk_1") }),
        Request::DaemonStatus(args::DaemonStatusArgs {}),
        Request::AgentStop(args::AgentStopArgs { id: id("agt_1") }),
    ] {
        let err = validate_request(
            &req,
            &OrdinaryOptions {
                key: Some(key.clone()),
                expected_revision: None,
            },
        )
        .expect_err("non-keyed op must reject key");
        assert_invalid_args(&err, "does not accept a request key");

        let err = validate_request(
            &req,
            &OrdinaryOptions {
                key: None,
                expected_revision: Some(rev(1)),
            },
        )
        .expect_err("non-revision op must reject expected_revision");
        assert_invalid_args(&err, "does not accept expected_revision");
    }

    // R134 credential-operation key refusal (synthetic credential list).
    let err = validate_request_with_credentials(
        &["config.set"],
        &Request::ConfigSet(args::ConfigSetArgs {
            key: id("project.name"),
            value: Text::new("demo").expect("valid value"),
        }),
        &OrdinaryOptions {
            key: Some(key),
            expected_revision: None,
        },
    )
    .expect_err("credential op must refuse key");
    assert_invalid_args(&err, "a request key cannot be used with this operation");
}

#[tokio::test]
async fn local_validation_failure_writes_zero_bytes_and_preserves_healthy_session() {
    let (_dir, mut session, peer) = open_session(async |mut read, mut write| {
        // Only the valid follow-up request must arrive, with id == 1.
        let req = recv_v3(&mut read).await;
        assert_eq!(req.id.0.get(), 1);
        assert_eq!(req.req.name(), "task.get");
        let reply = Versioned {
            entity: sample_task("tsk_ok"),
            revision: rev(4),
        };
        send_frame(&mut write, &ok_applied(req.id, &reply, 11)).await;
    })
    .await;

    // Missing key on keyed mutation.
    let err = session
        .request(
            args::TaskAssignArgs {
                id: id("tsk_1"),
                agent_id: id("agt_1"),
            },
            OrdinaryOptions::default(),
        )
        .await
        .expect_err("missing key must fail locally");
    assert_invalid_args(&err, "requires a request key");
    assert!(!session.is_poisoned());

    // Disallowed key on read.
    let err = session
        .request(
            args::TaskGetArgs { id: id("tsk_1") },
            OrdinaryOptions {
                key: Some(fixture_key("bad-read")),
                expected_revision: None,
            },
        )
        .await
        .expect_err("key on read must fail locally");
    assert_invalid_args(&err, "does not accept a request key");
    assert!(!session.is_poisoned());

    // Disallowed expected_revision on task.create.
    let err = session
        .request(
            args::TaskCreateArgs {
                title: ShortText::new("fixture").expect("valid title"),
                description: None,
                priority: None,
                assignee: None,
                labels: None,
                depends_on: None,
                max_attempts: None,
                workspace_mode: None,
                review_criteria: None,
                scope: None,
                goal_id: None,
                attachments: None,
            },
            OrdinaryOptions {
                key: Some(fixture_key("bad-rev")),
                expected_revision: Some(rev(2)),
            },
        )
        .await
        .expect_err("expected_revision on task.create must fail locally");
    assert_invalid_args(&err, "does not accept expected_revision");
    assert!(!session.is_poisoned());

    // Session is still healthy and issues request id 1.
    let task = session
        .task_get(args::TaskGetArgs { id: id("tsk_ok") })
        .await
        .expect("healthy session completes follow-up read");
    assert_eq!(task.entity.id, "tsk_ok");
    assert_eq!(task.revision, rev(4));
    assert_eq!(session.last_commit_seq(), Some(11));
    assert!(!session.is_poisoned());
    peer.await.expect("peer finishes cleanly");
}

// ── 2. Representative reads (inline, chunked, v3 shapes, NotExecuted) ──────

#[tokio::test]
async fn representative_reads_decode_v3_replies_including_chunked_reassembly() {
    let (_dir, mut session, peer) = open_session(async |mut read, mut write| {
        // 1. task.get streamed across two result_chunk parts (R97).
        let req1 = recv_v3(&mut read).await;
        assert_eq!(req1.id.0.get(), 1);
        assert_eq!(req1.key, None);
        assert_eq!(req1.expected_revision, None);
        let task_body = serde_json::to_vec(&Versioned {
            entity: sample_task("tsk_chunked"),
            revision: rev(9),
        })
        .expect("encode versioned task");
        let mid = task_body.len() / 2;
        for (n, slice) in [&task_body[..mid], &task_body[mid..]]
            .into_iter()
            .enumerate()
        {
            let chunk = PartFrame {
                id: req1.id,
                part: Part {
                    n: n as u64,
                    kind: PartKind::ResultChunk,
                    data: serde_json::value::to_raw_value(&STANDARD.encode(slice))
                        .expect("encode base64 chunk"),
                },
            };
            send_frame(&mut write, &chunk).await;
        }
        let summary = StreamedResult {
            streamed: true,
            encoding: StreamEncoding::JsonUtf8,
            bytes: task_body.len() as u64,
            sha256: id(&hex_sha256(&task_body)),
        };
        send_frame(&mut write, &ok_applied(req1.id, &summary, 20)).await;

        // 2. status.get with versioned task/agent, open_attention, and health.
        let req2 = recv_v3(&mut read).await;
        assert_eq!(req2.id.0.get(), 2);
        let status = StatusSummary3 {
            project_name: "synthetic".into(),
            tasks: vec![Versioned {
                entity: sample_task("tsk_s"),
                revision: rev(2),
            }],
            agents: vec![Versioned {
                entity: sample_agent("agt_s"),
                revision: rev(3),
            }],
            state: default_state(),
            open_attention: Some(1),
            health: Some(sample_health()),
        };
        send_frame(&mut write, &ok_applied(req2.id, &status, 21)).await;

        // 3. agent.get with effective_config.
        let req3 = recv_v3(&mut read).await;
        assert_eq!(req3.id.0.get(), 3);
        let agent_view = AgentView3 {
            agent: Versioned {
                entity: sample_agent("agt_1"),
                revision: rev(5),
            },
            effective_config: Some(EffectiveConfig {
                prompt_mode: PromptMode::Eco,
                prompt_mode_source: PromptModeSource::Project,
            }),
        };
        send_frame(&mut write, &ok_applied(req3.id, &agent_view, 22)).await;

        // 4. goal.get with versioned goal + versioned tasks + progress.
        let req4 = recv_v3(&mut read).await;
        assert_eq!(req4.id.0.get(), 4);
        let goal_view = GoalView3 {
            goal: Versioned {
                entity: sample_goal("goal_1"),
                revision: rev(7),
            },
            tasks: vec![Versioned {
                entity: sample_task("tsk_g"),
                revision: rev(8),
            }],
            progress: Some("halfway".into()),
        };
        send_frame(&mut write, &ok_applied(req4.id, &goal_view, 23)).await;

        // 5. config.get (ConfigValue3 with revision).
        let req5 = recv_v3(&mut read).await;
        assert_eq!(req5.id.0.get(), 5);
        let cfg = ConfigValue3 {
            key: "project.name".into(),
            value: Some(json!("synthetic")),
            revision: Some(rev(6)),
        };
        send_frame(&mut write, &ok_applied(req5.id, &cfg, 24)).await;

        // 6. config.definition.get (DefinitionDocument3).
        let req6 = recv_v3(&mut read).await;
        assert_eq!(req6.id.0.get(), 6);
        let def = DefinitionDocument3 {
            document: "{\"project\":{\"name\":\"synthetic\"}}".into(),
            digest: id("sha256-fixture"),
            agent_limit_source: AgentLimitSource::Default,
        };
        send_frame(&mut write, &ok_applied(req6.id, &def, 25)).await;

        // 7. ui.bootstrap (LaunchContext3 with max_concurrent: null).
        let req7 = recv_v3(&mut read).await;
        assert_eq!(req7.id.0.get(), 7);
        let launch = LaunchContext3 {
            project_name: "synthetic".into(),
            version: orch_proto::BINARY_VERSION.into(),
            default_adapter: "shell".into(),
            palette: TuiPaletteName::Amber,
            activity_filter: "all".into(),
            notifications: orch_domain::NotificationPreferences {
                toast: true,
                bell: false,
            },
            max_concurrent: None,
            max_concurrent_default: true,
            dispatch_on: false,
            prompt_mode: PromptMode::Eco,
            startup_warnings: Vec::new(),
        };
        send_frame(&mut write, &ok_applied(req7.id, &launch, 26)).await;

        // 8. doctor.run (DoctorReport3 with health).
        let req8 = recv_v3(&mut read).await;
        assert_eq!(req8.id.0.get(), 8);
        let doctor = DoctorReport3 {
            report: DoctorReport {
                checks: vec![DoctorCheck {
                    name: "storage".into(),
                    status: CheckStatus::Ok,
                    detail: None,
                }],
                adapters_ready: 1,
                adapters_total: 1,
            },
            health: Some(sample_health()),
        };
        send_frame(&mut write, &ok_applied(req8.id, &doctor, 27)).await;

        // 9. run.get absent (null) and present (Versioned<Run>).
        let req9 = recv_v3(&mut read).await;
        send_raw_ok(&mut write, req9.id, "null", 28).await;
        let req10 = recv_v3(&mut read).await;
        let run = Versioned {
            entity: sample_run("run_1"),
            revision: rev(10),
        };
        send_frame(&mut write, &ok_applied(req10.id, &run, 29)).await;

        // 10. config.prompt_mode.get (string enum).
        let req11 = recv_v3(&mut read).await;
        send_frame(&mut write, &ok_applied(req11.id, &PromptMode::Eco, 30)).await;
    })
    .await;

    let task = session
        .task_get(args::TaskGetArgs {
            id: id("tsk_chunked"),
        })
        .await
        .expect("chunked task.get succeeds");
    assert_eq!(task.entity.id, "tsk_chunked");
    assert_eq!(task.revision, rev(9));
    assert_eq!(session.last_commit_seq(), Some(20));

    let status = session
        .status_get(args::StatusGetArgs {})
        .await
        .expect("status.get succeeds");
    assert_eq!(status.project_name, "synthetic");
    assert_eq!(status.tasks[0].revision, rev(2));
    assert_eq!(status.agents[0].revision, rev(3));
    assert_eq!(status.open_attention, Some(1));
    assert_eq!(status.health, Some(sample_health()));

    let agent = session
        .agent_get(args::AgentGetArgs {
            id: id("agt_1"),
            effective: true,
        })
        .await
        .expect("agent.get succeeds");
    assert_eq!(agent.agent.revision, rev(5));
    assert_eq!(
        agent
            .effective_config
            .expect("effective config")
            .prompt_mode,
        PromptMode::Eco
    );

    let goal = session
        .goal_get(args::GoalGetArgs { id: id("goal_1") })
        .await
        .expect("goal.get succeeds");
    assert_eq!(goal.goal.revision, rev(7));
    assert_eq!(goal.tasks[0].revision, rev(8));
    assert_eq!(goal.progress.as_deref(), Some("halfway"));

    let cfg = session
        .config_get(args::ConfigGetArgs {
            key: id("project.name"),
        })
        .await
        .expect("config.get succeeds");
    assert_eq!(cfg.revision, Some(rev(6)));

    let def = session
        .config_definition_get(args::ConfigDefinitionGetArgs {})
        .await
        .expect("config.definition.get succeeds");
    assert_eq!(def.agent_limit_source, AgentLimitSource::Default);

    let launch = session
        .ui_bootstrap(args::UiBootstrapArgs {})
        .await
        .expect("ui.bootstrap succeeds");
    assert_eq!(launch.max_concurrent, None);
    assert!(launch.max_concurrent_default);

    let doctor = session
        .doctor_run(args::DoctorRunArgs {})
        .await
        .expect("doctor.run succeeds");
    assert_eq!(doctor.report.checks.len(), 1);
    assert_eq!(doctor.health, Some(sample_health()));

    let absent_run = session
        .run_get(args::RunGetArgs {
            id: id("run_missing"),
        })
        .await
        .expect("absent run.get returns None");
    assert!(absent_run.is_none());

    let present_run = session
        .run_get(args::RunGetArgs { id: id("run_1") })
        .await
        .expect("present run.get returns Some");
    assert_eq!(present_run.expect("run present").revision, rev(10));

    let mode = session
        .config_prompt_mode_get(args::ConfigPromptModeGetArgs {})
        .await
        .expect("config.prompt_mode.get succeeds");
    assert_eq!(mode, PromptMode::Eco);
    assert_eq!(session.last_commit_seq(), Some(30));
    assert!(!session.is_poisoned());

    peer.await.expect("peer finishes cleanly");
}

#[tokio::test]
async fn read_remote_refusals_preserve_not_executed_and_keep_session_healthy() {
    let codes = [
        ErrorCode::NotFound,
        ErrorCode::NotPermitted,
        ErrorCode::SnapshotExpired,
        ErrorCode::StorageUnavailable,
        ErrorCode::Overloaded,
        ErrorCode::ShuttingDown,
    ];
    let (_dir, mut session, peer) = open_session(async move |mut read, mut write| {
        for code in codes {
            let req = recv_v3(&mut read).await;
            let frame = ErrFrame3 {
                id: req.id,
                err: ErrorBody::new(code, "read failed cleanly", Execution::NotExecuted),
            };
            send_frame(&mut write, &frame).await;
        }
        // Final daemon.status refusal also preserves NotExecuted.
        let req = recv_v3(&mut read).await;
        assert_eq!(req.req.name(), "daemon.status");
        send_frame(
            &mut write,
            &ErrFrame3 {
                id: req.id,
                err: ErrorBody::new(
                    ErrorCode::ShuttingDown,
                    "daemon stopping",
                    Execution::NotExecuted,
                ),
            },
        )
        .await;
    })
    .await;

    for code in codes {
        let err = session
            .task_get(args::TaskGetArgs { id: id("tsk_1") })
            .await
            .expect_err("read refusal must propagate");
        let ClientError::Remote(body) = err else {
            panic!("expected Remote error, got {err:?}");
        };
        assert_eq!(body.code, code);
        assert_eq!(body.execution, Execution::NotExecuted);
        assert!(!session.is_poisoned());
    }

    let err = session
        .daemon_status()
        .await
        .expect_err("daemon.status refusal must propagate");
    let ClientError::Remote(body) = err else {
        panic!("expected Remote error, got {err:?}");
    };
    assert_eq!(body.code, ErrorCode::ShuttingDown);
    assert_eq!(body.execution, Execution::NotExecuted);
    assert!(!session.is_poisoned());

    peer.await.expect("peer finishes cleanly");
}

// ── 3. Keyed mutations, unkeyed mutations, write certainty, no resend ──────

#[tokio::test]
async fn keyed_mutations_send_key_and_revision_and_distinguish_applied_replayed_and_truncated() {
    let (_dir, mut session, peer) = open_session(async |mut read, mut write| {
        // 1. task.create -> Applied
        let req1 = recv_v3(&mut read).await;
        assert_eq!(req1.req.name(), "task.create");
        assert_eq!(req1.key, Some(fixture_key("create-1")));
        assert_eq!(req1.expected_revision, None);
        let created = Versioned {
            entity: sample_task("tsk_created"),
            revision: rev(1),
        };
        send_frame(&mut write, &ok_applied(req1.id, &created, 40)).await;

        // 2. task.assign with expected_revision -> Replayed
        let req2 = recv_v3(&mut read).await;
        assert_eq!(req2.req.name(), "task.assign");
        assert_eq!(req2.key, Some(fixture_key("assign-1")));
        assert_eq!(req2.expected_revision, Some(rev(5)));
        let assigned = Versioned {
            entity: sample_task("tsk_assigned"),
            revision: rev(6),
        };
        send_frame(&mut write, &ok_replay(req2.id, &assigned, 41)).await;

        // 3. task.assign without expected_revision -> ReplayedTruncated
        let req3 = recv_v3(&mut read).await;
        assert_eq!(req3.req.name(), "task.assign");
        assert_eq!(req3.key, Some(fixture_key("assign-2")));
        assert_eq!(req3.expected_revision, None);
        send_frame(&mut write, &OkFrame3::replay_without_result(req3.id, 42)).await;

        // 4. context.set -> ReplayedTruncated must NOT be confused with Applied(None)
        let req4 = recv_v3(&mut read).await;
        assert_eq!(req4.req.name(), "context.set");
        assert_eq!(req4.key, Some(fixture_key("ctx-1")));
        assert_eq!(req4.expected_revision, Some(rev(2)));
        send_frame(&mut write, &OkFrame3::replay_without_result(req4.id, 43)).await;

        // 5. context.set -> Applied(Some(Versioned<ContextEntry>))
        let req5 = recv_v3(&mut read).await;
        let ctx = Versioned {
            entity: sample_context("ctx_key"),
            revision: rev(3),
        };
        send_frame(&mut write, &ok_applied(req5.id, &ctx, 44)).await;

        // 6. task.delete -> Applied(())
        let req6 = recv_v3(&mut read).await;
        assert_eq!(req6.req.name(), "task.delete");
        assert_eq!(req6.key, Some(fixture_key("del-1")));
        assert_eq!(req6.expected_revision, Some(rev(9)));
        send_raw_ok(&mut write, req6.id, "null", 45).await;

        // 7. agent.stop (unkeyed destructive) -> no key, no expected_revision
        let req7 = recv_v3(&mut read).await;
        assert_eq!(req7.req.name(), "agent.stop");
        assert_eq!(req7.key, None);
        assert_eq!(req7.expected_revision, None);
        send_raw_ok(&mut write, req7.id, "null", 46).await;
    })
    .await;

    let r1 = session
        .task_create(
            args::TaskCreateArgs {
                title: ShortText::new("fixture").expect("valid title"),
                description: None,
                priority: None,
                assignee: None,
                labels: None,
                depends_on: None,
                max_attempts: None,
                workspace_mode: None,
                review_criteria: None,
                scope: None,
                goal_id: None,
                attachments: None,
            },
            fixture_key("create-1"),
        )
        .await
        .expect("task.create applied");
    assert!(!r1.is_replayed());
    assert!(!r1.is_truncated());
    assert_eq!(r1.into_value().expect("value present").revision, rev(1));

    let r2 = session
        .task_assign(
            args::TaskAssignArgs {
                id: id("tsk_assigned"),
                agent_id: id("agt_1"),
            },
            fixture_key("assign-1"),
            Some(rev(5)),
        )
        .await
        .expect("task.assign replayed");
    assert!(r2.is_replayed());
    assert!(!r2.is_truncated());
    assert_eq!(r2.into_value().expect("value present").revision, rev(6));

    let r3 = session
        .task_assign(
            args::TaskAssignArgs {
                id: id("tsk_assigned"),
                agent_id: id("agt_1"),
            },
            fixture_key("assign-2"),
            None,
        )
        .await
        .expect("task.assign truncated replay");
    assert_eq!(r3, KeyedReply::ReplayedTruncated);
    assert!(r3.is_replayed());
    assert!(r3.is_truncated());

    let r4 = session
        .context_set(
            args::ContextSetArgs {
                key: id("ctx_key"),
                value: Text::new("v").expect("valid text"),
                ttl_ms: None,
            },
            fixture_key("ctx-1"),
            Some(rev(2)),
        )
        .await
        .expect("context.set truncated replay");
    assert_eq!(r4, KeyedReply::ReplayedTruncated);

    let r5 = session
        .context_set(
            args::ContextSetArgs {
                key: id("ctx_key"),
                value: Text::new("v2").expect("valid text"),
                ttl_ms: None,
            },
            fixture_key("ctx-2"),
            Some(rev(2)),
        )
        .await
        .expect("context.set applied");
    let KeyedReply::Applied(Some(ctx)) = r5 else {
        panic!("expected Applied(Some(_)), got {r5:?}");
    };
    assert_eq!(ctx.revision, rev(3));

    let r6 = session
        .task_delete(
            args::TaskDeleteArgs { id: id("tsk_del") },
            fixture_key("del-1"),
            Some(rev(9)),
        )
        .await
        .expect("task.delete applied");
    assert_eq!(r6, KeyedReply::Applied(()));

    session
        .agent_stop(args::AgentStopArgs { id: id("agt_1") })
        .await
        .expect("agent.stop unkeyed succeeds");
    assert_eq!(session.last_commit_seq(), Some(46));
    assert!(!session.is_poisoned());

    peer.await.expect("peer finishes cleanly");
}

#[tokio::test]
async fn write_remote_refusals_preserve_execution_certainty_with_zero_resend() {
    let cases = [
        (ErrorCode::StaleRevision, Execution::NotExecuted),
        (ErrorCode::Conflict, Execution::NotExecuted),
        (ErrorCode::QuotaExceeded, Execution::NotExecuted),
        (ErrorCode::Overloaded, Execution::Unknown),
        (ErrorCode::StorageUnavailable, Execution::Unknown),
        (ErrorCode::General, Execution::Completed),
    ];
    let seen = Arc::new(AtomicUsize::new(0));
    let seen_peer = Arc::clone(&seen);
    let (_dir, mut session, peer) = open_session(async move |mut read, mut write| {
        for (code, execution) in cases {
            let req = recv_v3(&mut read).await;
            seen_peer.fetch_add(1, Ordering::SeqCst);
            send_frame(
                &mut write,
                &ErrFrame3 {
                    id: req.id,
                    err: ErrorBody::new(code, "write refusal", execution),
                },
            )
            .await;
        }
        // Unkeyed agent.stop unknown refusal also stays exact with zero resend.
        let req = recv_v3(&mut read).await;
        seen_peer.fetch_add(1, Ordering::SeqCst);
        send_frame(
            &mut write,
            &ErrFrame3 {
                id: req.id,
                err: ErrorBody::new(
                    ErrorCode::General,
                    "agent stop unverified",
                    Execution::Unknown,
                ),
            },
        )
        .await;
    })
    .await;

    for (idx, (code, execution)) in cases.into_iter().enumerate() {
        let err = session
            .task_assign(
                args::TaskAssignArgs {
                    id: id("tsk_1"),
                    agent_id: id("agt_1"),
                },
                fixture_key(&format!("cert-{idx}")),
                Some(rev(1)),
            )
            .await
            .expect_err("write refusal must propagate");
        let ClientError::Remote(body) = err else {
            panic!("expected Remote error, got {err:?}");
        };
        assert_eq!(body.code, code);
        assert_eq!(body.execution, execution);
        assert!(!session.is_poisoned());
    }

    let err = session
        .agent_stop(args::AgentStopArgs { id: id("agt_1") })
        .await
        .expect_err("agent.stop refusal must propagate");
    let ClientError::Remote(body) = err else {
        panic!("expected Remote error, got {err:?}");
    };
    assert_eq!(body.execution, Execution::Unknown);
    assert!(!session.is_poisoned());

    peer.await.expect("peer finishes cleanly");
    assert_eq!(seen.load(Ordering::SeqCst), cases.len() + 1);
}

#[tokio::test]
async fn uncertain_write_transport_drop_poisons_session_and_never_resends() {
    let dials = Arc::new(AtomicUsize::new(0));
    let frames_seen = Arc::new(AtomicUsize::new(0));
    let (dir, project) = fixture_project();
    let root_path = dir.path().to_path_buf();
    let (client, server) = tokio::io::duplex(64 * 1024);
    let frames_peer = Arc::clone(&frames_seen);
    let peer = tokio::spawn(async move {
        let (read, mut write) = tokio::io::split(server);
        let mut read = FrameReader::new(BufReader::new(read));
        let hello: HelloFrame = read
            .read(MAX_HANDSHAKE_BYTES)
            .await
            .expect("read hello")
            .expect("hello present");
        write_frame(
            &mut write,
            &HandshakeReply::welcome(welcome_v3(&hello)),
            MAX_HANDSHAKE_BYTES,
        )
        .await
        .expect("write welcome");
        let req = recv_v3(&mut read).await;
        assert_eq!(req.req.name(), "task.assign");
        frames_peer.fetch_add(1, Ordering::SeqCst);
        // Drop stream before replying: uncertain write outcome!
        drop(write);
        drop(read);
    });

    let mut queue = VecDeque::from([(project, client)]);
    let dials_ref = Arc::clone(&dials);
    let mut session =
        OrdinarySession::connect_with_transport(fixture_caller(), SessionMode::Normal, move || {
            dials_ref.fetch_add(1, Ordering::SeqCst);
            let next = queue.pop_front();
            let _ = &root_path;
            async move {
                next.ok_or_else(|| {
                    ClientError::InvalidArguments(
                        "unexpected second dial (resend forbidden)".into(),
                    )
                })
            }
        })
        .await
        .expect("session connects once");

    let err = session
        .task_assign(
            args::TaskAssignArgs {
                id: id("tsk_uncertain"),
                agent_id: id("agt_1"),
            },
            fixture_key("drop-no-resend"),
            Some(rev(1)),
        )
        .await
        .expect_err("dropped write must fail closed");
    assert_unknown(&err);
    assert!(session.is_poisoned());
    assert_eq!(session.last_commit_seq(), None);

    // Follow-up calls on the poisoned session (even invalid args) fail closed with RequestOutcomeUnknown.
    let err2 = session
        .task_get(args::TaskGetArgs {
            id: id("tsk_after"),
        })
        .await
        .expect_err("poisoned session must refuse follow-up");
    assert_unknown(&err2);
    let err3 = session
        .request(
            args::TaskAssignArgs {
                id: id("tsk_after"),
                agent_id: id("agt_1"),
            },
            OrdinaryOptions::default(),
        )
        .await
        .expect_err("poisoned session fails closed before arg validation");
    assert_unknown(&err3);

    peer.await.expect("peer finishes cleanly");
    assert_eq!(dials.load(Ordering::SeqCst), 1);
    assert_eq!(frames_seen.load(Ordering::SeqCst), 1);
    drop(dir);
}

// ── 4. Daemon status & bounded control timeout ─────────────────────────────

#[tokio::test]
async fn daemon_status_decodes_readable_unreadable_and_health_shapes() {
    let (_dir, mut session, peer) = open_session(async |mut read, mut write| {
        let req1 = recv_v3(&mut read).await;
        assert_eq!(req1.req.name(), "daemon.status");
        assert_eq!(req1.key, None);
        let body1 = sample_daemon_status_json(true, true);
        send_frame(&mut write, &ok_applied(req1.id, &body1, 50)).await;

        let req2 = recv_v3(&mut read).await;
        assert_eq!(req2.req.name(), "daemon.status");
        let body2 = sample_daemon_status_json(false, false);
        send_frame(&mut write, &ok_applied(req2.id, &body2, 51)).await;
    })
    .await;

    let status1 = session
        .daemon_status()
        .await
        .expect("readable daemon.status decodes");
    assert_eq!(status1.pid, 1234);
    assert_eq!(status1.protocol, PROTOCOL);
    assert_eq!(
        status1.dispatch,
        Dispatch3::Read(DispatchState {
            dispatch_on: true,
            batch_active: false,
        })
    );
    assert_eq!(status1.running_tasks, Some(vec!["tsk_1".into()]));
    assert_eq!(status1.ownership, OwnershipStatus::Held);
    assert_eq!(status1.health, Some(sample_health()));
    assert_eq!(session.last_commit_seq(), Some(50));

    let status2 = session
        .daemon_status()
        .await
        .expect("unreadable daemon.status decodes");
    assert_eq!(status2.dispatch, Dispatch3::Unread(Unreadable::Unreadable));
    assert_eq!(status2.running_tasks, None);
    assert_eq!(status2.health, None);
    assert_eq!(session.last_commit_seq(), Some(51));
    assert!(!session.is_poisoned());

    peer.await.expect("peer finishes cleanly");
}

#[tokio::test(start_paused = true)]
async fn daemon_status_times_out_at_stop_completion_timeout_and_poisons_session() {
    let (saw_request_tx, saw_request_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let extra_frames = Arc::new(AtomicUsize::new(0));
    let extra_peer = Arc::clone(&extra_frames);

    let (_dir, mut session, peer) = open_session(async move |mut read, _write| {
        let req = recv_v3(&mut read).await;
        assert_eq!(req.req.name(), "daemon.status");
        let _ = saw_request_tx.send(());
        // Hold reply past STOP_COMPLETION_TIMEOUT; check no second frame ever arrives.
        let _ = release_rx.await;
        if let Ok(Some(_)) = read.read_line(MAX_FRAME_BYTES).await {
            extra_peer.fetch_add(1, Ordering::SeqCst);
        }
    })
    .await;

    let started = tokio::time::Instant::now();
    {
        let mut call = std::pin::pin!(session.daemon_status());
        tokio::select! {
            _ = &mut call => panic!("daemon_status must not complete before peer replies or timeout"),
            _ = saw_request_rx => {}
        }

        // Just before STOP_COMPLETION_TIMEOUT, still pending.
        tokio::time::advance(handshake::STOP_COMPLETION_TIMEOUT - Duration::from_millis(50)).await;
        tokio::task::yield_now().await;
        tokio::select! {
            biased;
            _ = &mut call => panic!("daemon_status timed out early"),
            _ = tokio::time::sleep(Duration::from_millis(10)) => {}
        }

        // Past STOP_COMPLETION_TIMEOUT, returns RequestOutcomeUnknown and poisons lane.
        tokio::time::advance(Duration::from_millis(100)).await;
        let err = call.await.expect_err("daemon_status must time out");
        assert_unknown(&err);
    }
    assert!(started.elapsed() >= handshake::STOP_COMPLETION_TIMEOUT);
    assert!(session.is_poisoned());
    assert_eq!(session.last_commit_seq(), None);

    // Follow-up call fails closed with zero wire writes.
    let err2 = session
        .daemon_status()
        .await
        .expect_err("poisoned session must fail closed");
    assert_unknown(&err2);

    drop(session);
    let _ = release_tx.send(());
    peer.await.expect("peer finishes cleanly");
    assert_eq!(extra_frames.load(Ordering::SeqCst), 0);
}

// ── 5. Malformed replies (strict decoding + session poisoning) ─────────────

const RUN_CAP_KEY: &str = "scheduling.max_concurrent_agents";

#[tokio::test]
async fn invalid_applied_run_cap_acknowledgements_poison_the_session() {
    let mut accepted = Vec::new();
    for (requested, defect, ack) in [
        (
            "4",
            "wrong key",
            json!({"key": "scheduling.other", "value": 4, "revision": 2}),
        ),
        (
            "4",
            "wrong cap",
            json!({"key": RUN_CAP_KEY, "value": 5, "revision": 2}),
        ),
        (
            "4",
            "missing value",
            json!({"key": RUN_CAP_KEY, "revision": 2}),
        ),
        (
            "4",
            "missing revision",
            json!({"key": RUN_CAP_KEY, "value": 4}),
        ),
        (
            "4",
            "string value",
            json!({"key": RUN_CAP_KEY, "value": "4", "revision": 2}),
        ),
        (
            "4",
            "fractional number",
            json!({"key": RUN_CAP_KEY, "value": 4.0, "revision": 2}),
        ),
        (
            "4",
            "null value",
            json!({"key": RUN_CAP_KEY, "value": null, "revision": 2}),
        ),
        (
            "4",
            "zero revision",
            json!({"key": RUN_CAP_KEY, "value": 4, "revision": 0}),
        ),
        (
            "null",
            "wrong key for null",
            json!({"key": "scheduling.other", "value": null, "revision": 2}),
        ),
        (
            "null",
            "number for null",
            json!({"key": RUN_CAP_KEY, "value": 4, "revision": 2}),
        ),
        (
            "null",
            "zero cap for null",
            json!({"key": RUN_CAP_KEY, "value": 0, "revision": 2}),
        ),
        (
            "null",
            "string for null",
            json!({"key": RUN_CAP_KEY, "value": "null", "revision": 2}),
        ),
        (
            "null",
            "missing value for null",
            json!({"key": RUN_CAP_KEY, "revision": 2}),
        ),
        (
            "null",
            "missing revision for null",
            json!({"key": RUN_CAP_KEY, "value": null}),
        ),
        (
            "null",
            "zero revision for null",
            json!({"key": RUN_CAP_KEY, "value": null, "revision": 0}),
        ),
        (
            "null",
            "null revision for null",
            json!({"key": RUN_CAP_KEY, "value": null, "revision": null}),
        ),
        (
            "null",
            "unknown member for null",
            json!({"key": RUN_CAP_KEY, "value": null, "revision": 2, "x": 1}),
        ),
        ("null", "null body for null", Value::Null),
    ] {
        let (_dir, mut session, peer) = open_session(async move |mut read, mut write| {
            let read_cap = recv_v3(&mut read).await;
            assert_eq!(read_cap.req.name(), "config.get");
            send_frame(
                &mut write,
                &ok_applied(read_cap.id, &json!({"key": RUN_CAP_KEY}), 41),
            )
            .await;

            let save = recv_v3(&mut read).await;
            let Request::ConfigSet(args) = save.req else {
                panic!("expected config.set");
            };
            assert_eq!(args.key.as_str(), RUN_CAP_KEY);
            assert_eq!(args.value.as_str(), requested);
            assert_eq!(save.key, Some(fixture_key("cap-save")));
            send_frame(&mut write, &ok_applied(save.id, &ack, 42)).await;

            let next = read.read_line(MAX_FRAME_BYTES).await.expect("read eof");
            assert!(next.is_none(), "{defect}: unexpected follow-up frame");
        })
        .await;
        let get = || args::ConfigGetArgs {
            key: id(RUN_CAP_KEY),
        };
        let read_cap = session.config_get(get()).await.expect("read absent cap");
        assert_eq!((read_cap.value, read_cap.revision), (None, None));
        assert_eq!(session.last_commit_seq(), Some(41));

        let save = args::ConfigSetArgs {
            key: id(RUN_CAP_KEY),
            value: Text::new(requested).expect("valid value"),
        };
        let key = fixture_key("cap-save");
        let result = if defect.starts_with("wrong key") {
            session
                .request(
                    save,
                    OrdinaryOptions {
                        key: Some(key),
                        expected_revision: None,
                    },
                )
                .await
                .map(|_| ())
        } else {
            session.config_set(save, key, None).await.map(|_| ())
        };
        match result {
            Ok(()) => accepted.push(defect),
            Err(error) => {
                assert_unknown(&error);
                assert!(session.is_poisoned(), "{defect}: must poison session");
                assert_eq!(session.last_commit_seq(), Some(41), "{defect}");
                let follow_up = session
                    .config_get(get())
                    .await
                    .expect_err("session unusable");
                assert_unknown(&follow_up);
            }
        }
        drop(session);
        peer.await.expect("peer finishes");
    }
    assert!(
        accepted.is_empty(),
        "accepted invalid replies: {accepted:?}"
    );
}

#[tokio::test]
async fn matching_applied_run_cap_acknowledgements_are_saves() {
    for (requested, stored) in [("4", json!(4)), ("null", Value::Null)] {
        for generic in [false, true] {
            let ack = json!({"key": RUN_CAP_KEY, "value": stored.clone(), "revision": 2});
            let (_dir, mut session, peer) = open_session(async move |mut read, mut write| {
                let save = recv_v3(&mut read).await;
                let Request::ConfigSet(args) = save.req else {
                    panic!("expected config.set");
                };
                assert_eq!(args.value.as_str(), requested);
                send_frame(&mut write, &ok_applied(save.id, &ack, 42)).await;

                let read_cap = recv_v3(&mut read).await;
                assert_eq!(read_cap.req.name(), "config.get");
                send_frame(&mut write, &ok_applied(read_cap.id, &ack, 42)).await;
            })
            .await;
            let save = args::ConfigSetArgs {
                key: id(RUN_CAP_KEY),
                value: Text::new(requested).expect("valid value"),
            };
            let key = fixture_key("cap-save");
            let reply = if generic {
                let options = OrdinaryOptions {
                    key: Some(key),
                    expected_revision: None,
                };
                match session.request(save, options).await {
                    Ok(OrdinaryReply::Keyed(reply)) => Ok(reply),
                    Ok(OrdinaryReply::Plain(_)) => panic!("config.set is keyed"),
                    Err(error) => Err(error),
                }
            } else {
                session.config_set(save, key, None).await
            };
            let KeyedReply::Applied(saved) = reply.expect(requested) else {
                panic!("{requested}: expected an applied reply");
            };
            assert_eq!(saved.value, Some(stored.clone()));
            assert_eq!(saved.revision, Some(rev(2)));
            assert_eq!(session.last_commit_seq(), Some(42));
            assert!(!session.is_poisoned());
            session
                .config_get(args::ConfigGetArgs {
                    key: id(RUN_CAP_KEY),
                })
                .await
                .expect("the session stays usable");
            peer.await.expect("peer finishes");
        }
    }
}

#[tokio::test]
async fn refused_and_replayed_run_cap_saves_keep_their_certainty() {
    for (requested, stored) in [("4", json!(4)), ("null", Value::Null)] {
        let ack = json!({"key": RUN_CAP_KEY, "value": stored.clone(), "revision": 2});
        let (_dir, mut session, peer) = open_session(async move |mut read, mut write| {
            let refused = recv_v3(&mut read).await;
            let frame = ErrFrame3 {
                id: refused.id,
                err: ErrorBody::new(
                    ErrorCode::StorageUnavailable,
                    "the invented refusal",
                    Execution::NotExecuted,
                ),
            };
            send_frame(&mut write, &frame).await;

            let replayed = recv_v3(&mut read).await;
            send_frame(&mut write, &ok_replay(replayed.id, &ack, 42)).await;

            let truncated = recv_v3(&mut read).await;
            send_frame(
                &mut write,
                &OkFrame3::replay_without_result(truncated.id, 43),
            )
            .await;
        })
        .await;
        let save = || args::ConfigSetArgs {
            key: id(RUN_CAP_KEY),
            value: Text::new(requested).expect("valid value"),
        };
        let key = || fixture_key("cap-save");

        let error = session
            .config_set(save(), key(), None)
            .await
            .expect_err("refused");
        let ClientError::Remote(body) = error else {
            panic!("{requested}: expected the refusal, got {error:?}");
        };
        assert_eq!(body.execution, Execution::NotExecuted);
        assert_eq!(session.last_commit_seq(), None);
        assert!(!session.is_poisoned());

        let reply = session.config_set(save(), key(), None).await;
        let KeyedReply::Replayed(saved) = reply.expect("replayed") else {
            panic!("{requested}: expected a replayed reply");
        };
        assert_eq!(saved.value, Some(stored));

        let reply = session.config_set(save(), key(), None).await;
        assert!(
            matches!(reply, Ok(KeyedReply::ReplayedTruncated)),
            "{requested}: {reply:?}"
        );
        assert!(!session.is_poisoned());
        peer.await.expect("peer finishes");
    }
}

#[tokio::test]
async fn malformed_replies_are_refused_poison_session_and_do_not_advance_commit_seq() {
    let valid_status = sample_daemon_status_json(false, true);
    let valid_task = serde_json::to_string(&Versioned {
        entity: sample_task("tsk_1"),
        revision: rev(2),
    })
    .expect("serialize task");

    let mut status_extra = valid_status.clone();
    status_extra["extra"] = json!(1);
    let mut status_null_health = valid_status.clone();
    status_null_health["health"] = Value::Null;
    let mut status_missing_running = valid_status.clone();
    status_missing_running
        .as_object_mut()
        .expect("object")
        .remove("running_tasks");
    let mut status_bad_dispatch = valid_status.clone();
    status_bad_dispatch["dispatch"] = json!("off");
    let mut status_array_dispatch = valid_status.clone();
    status_array_dispatch["dispatch"] = json!([true, false]);
    let mut status_obj_ownership = valid_status.clone();
    status_obj_ownership["ownership"] = json!({"held": null});
    let status_dup_pid =
        valid_status
            .to_string()
            .replacen(r#""pid":1234,"#, r#""pid":1234,"pid":9999,"#, 1);

    let daemon_status_bad: Vec<(&str, String)> = vec![
        (
            "positional array",
            r#"[1,{"utf8":"/a"},{"utf8":"/b"},3,"1","i",{"utf8":"/c"},"t","unreadable",null,1,2,0,"held",[]]"#.into(),
        ),
        ("unknown field", status_extra.to_string()),
        ("null health", status_null_health.to_string()),
        ("missing running_tasks", status_missing_running.to_string()),
        ("invalid dispatch string", status_bad_dispatch.to_string()),
        ("positional dispatch array", status_array_dispatch.to_string()),
        ("object-form ownership enum", status_obj_ownership.to_string()),
        ("duplicate pid key", status_dup_pid),
    ];

    for (label, bad_ok) in daemon_status_bad {
        let (_dir, mut session, peer) = open_session(async move |mut read, mut write| {
            let req = recv_v3(&mut read).await;
            send_raw_ok(&mut write, req.id, &bad_ok, 99).await;
            // Ensure zero second frame is written after poison.
            let next = read.read_line(MAX_FRAME_BYTES).await.expect("read eof");
            assert!(next.is_none(), "{label}: unexpected follow-up frame");
        })
        .await;

        let Err(err) = session.daemon_status().await else {
            panic!("daemon.status must reject {label}");
        };
        assert_unknown(&err);
        assert!(session.is_poisoned(), "{label}: must poison session");
        assert_eq!(
            session.last_commit_seq(),
            None,
            "{label}: must not advance commit_seq"
        );
        let err2 = session
            .daemon_status()
            .await
            .expect_err("follow-up must fail closed");
        assert_unknown(&err2);
        drop(session);
        peer.await.expect("peer finishes");
    }

    // Malformed Versioned<Task> on task.get: duplicate revision, unicode-escaped duplicate,
    // missing revision, zero revision, positional array, excessive depth, orphaned summary,
    // replayed flag on read.
    let task_dup_rev = valid_task.replacen(r#""revision":2"#, r#""revision":2,"revision":99"#, 1);
    let task_unicode_dup_rev =
        valid_task.replacen(r#""revision":2"#, r#""revision":2,"\u0072evision":99"#, 1);
    let task_zero_rev = valid_task.replacen(r#""revision":2"#, r#""revision":0"#, 1);
    let task_missing_rev = valid_task.replacen(r#","revision":2"#, "", 1);
    let too_deep = format!(
        "{}{}{}",
        r#"{"a":"#.repeat(MAX_DEPTH + 1),
        "1",
        "}".repeat(MAX_DEPTH + 1)
    );
    let orphaned_summary = r#"{"streamed":true,"encoding":"json_utf8","bytes":2,"sha256":"44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"}"#;

    let task_get_bad: Vec<(&str, String, bool)> = vec![
        ("duplicate revision", task_dup_rev, false),
        (
            "unicode-escaped duplicate revision",
            task_unicode_dup_rev,
            false,
        ),
        ("zero revision", task_zero_rev, false),
        ("missing revision", task_missing_rev, false),
        ("positional array", r#"["tsk_1","t","",0]"#.into(), false),
        ("excessive depth", too_deep, false),
        ("orphaned summary", orphaned_summary.into(), false),
        ("replayed flag on read", valid_task.clone(), true),
    ];

    for (label, bad_ok, replayed) in task_get_bad {
        let (_dir, mut session, peer) = open_session(async move |mut read, mut write| {
            let req = recv_v3(&mut read).await;
            let line = if replayed {
                format!(
                    "{{\"id\":{},\"ok\":{},\"commit_seq\":88,\"replayed\":true}}\n",
                    req.id.0.get(),
                    bad_ok
                )
            } else {
                format!(
                    "{{\"id\":{},\"ok\":{},\"commit_seq\":88}}\n",
                    req.id.0.get(),
                    bad_ok
                )
            };
            write
                .write_all(line.as_bytes())
                .await
                .expect("write raw ok");
            write.flush().await.expect("flush raw ok");
            let next = read.read_line(MAX_FRAME_BYTES).await.expect("read eof");
            assert!(next.is_none(), "{label}: unexpected follow-up frame");
        })
        .await;

        let Err(err) = session
            .task_get(args::TaskGetArgs { id: id("tsk_1") })
            .await
        else {
            panic!("task.get must reject {label}");
        };
        assert_unknown(&err);
        assert!(session.is_poisoned(), "{label}: must poison session");
        assert_eq!(session.last_commit_seq(), None);
        drop(session);
        peer.await.expect("peer finishes");
    }

    // Non-null body on `()` output (task.delete), object-form PromptMode, and null open_attention / health on status.get.
    for (label, bad_ok) in [
        ("non-null on unit output", "{}"),
        ("bool on unit output", "true"),
    ] {
        let (_dir, mut session, peer) = open_session(async move |mut read, mut write| {
            let req = recv_v3(&mut read).await;
            send_raw_ok(&mut write, req.id, bad_ok, 77).await;
        })
        .await;
        let Err(err) = session
            .task_delete(
                args::TaskDeleteArgs { id: id("tsk_1") },
                fixture_key("bad-unit"),
                None,
            )
            .await
        else {
            panic!("task.delete must reject {label}");
        };
        assert_unknown(&err);
        assert!(session.is_poisoned());
        assert_eq!(session.last_commit_seq(), None);
        drop(session);
        peer.await.expect("peer finishes");
    }

    // Object-form enum on config.prompt_mode.get.
    let (_dir, mut session, peer) = open_session(async |mut read, mut write| {
        let req = recv_v3(&mut read).await;
        send_raw_ok(&mut write, req.id, r#"{"eco":null}"#, 78).await;
    })
    .await;
    let err = session
        .config_prompt_mode_get(args::ConfigPromptModeGetArgs {})
        .await
        .expect_err("object-form PromptMode must be rejected");
    assert_unknown(&err);
    assert!(session.is_poisoned());
    drop(session);
    peer.await.expect("peer finishes");

    // status.get with open_attention: null or health: null.
    for (label, field) in [
        ("null open_attention", "open_attention"),
        ("null health", "health"),
    ] {
        let mut status_json = serde_json::to_value(&StatusSummary3 {
            project_name: "p".into(),
            tasks: Vec::new(),
            agents: Vec::new(),
            state: default_state(),
            open_attention: None,
            health: None,
        })
        .expect("serialize status");
        status_json[field] = Value::Null;
        let raw = status_json.to_string();

        let (_dir, mut session, peer) = open_session(async move |mut read, mut write| {
            let req = recv_v3(&mut read).await;
            send_raw_ok(&mut write, req.id, &raw, 79).await;
        })
        .await;
        let Err(err) = session.status_get(args::StatusGetArgs {}).await else {
            panic!("status.get must reject {label}");
        };
        assert_unknown(&err);
        assert!(session.is_poisoned());
        drop(session);
        peer.await.expect("peer finishes");
    }
}

// ── SR3/L1: an unrecognized summary array stops at the typed boundary ──────

/// Shaped like a positional streamed summary, but with an unknown encoding and
/// a short digest, so the untyped summary screen does not recognize it.
const UNRECOGNIZED_SUMMARY_ARRAY: &str = r#"[true,"bogus",14,"short"]"#;

#[tokio::test]
async fn zero_part_unrecognized_summary_array_is_refused_before_success_and_poisons_the_lane() {
    // Premise: the untyped screen lets the array through, so the refusal below
    // comes from the typed decoder alone.
    let raw = serde_json::value::RawValue::from_string(UNRECOGNIZED_SUMMARY_ARRAY.into())
        .expect("raw fixture");
    assert!(
        super::super::read_reply::reject_orphaned_summary(&raw).is_ok(),
        "premise: the untyped screen must not recognize the array"
    );

    let events = vec![RunEvent {
        timestamp: AT.into(),
        event_type: RunEventType::Done,
        data: json!("synthetic"),
    }];
    let served = events.clone();
    let (_dir, mut session, peer) = open_session(async move |mut read, mut write| {
        let control = recv_v3(&mut read).await;
        assert_eq!(control.req.name(), "run.events");
        send_frame(&mut write, &ok_applied(control.id, &served, 41)).await;

        let refused = recv_v3(&mut read).await;
        assert_eq!(refused.req.name(), "run.events");
        send_raw_ok(&mut write, refused.id, UNRECOGNIZED_SUMMARY_ARRAY, 99).await;

        let next = read.read_line(MAX_FRAME_BYTES).await.expect("read eof");
        assert!(next.is_none(), "no follow-up frame may be written");
    })
    .await;
    let run_events = || args::RunEventsArgs {
        run_id: id("run_1"),
    };

    let decoded = session
        .run_events(run_events())
        .await
        .expect("valid typed vector decodes");
    assert_eq!(decoded, events);
    assert_eq!(session.last_commit_seq(), Some(41));

    let err = session
        .run_events(run_events())
        .await
        .expect_err("the array must not decode as run events");
    assert_unknown(&err);
    assert!(
        session.is_poisoned(),
        "a refused reply must poison the lane"
    );
    assert_eq!(
        session.last_commit_seq(),
        Some(41),
        "a refused reply must not advance commit_seq"
    );

    let follow_up = session
        .run_events(run_events())
        .await
        .expect_err("a poisoned lane must fail closed");
    assert_unknown(&follow_up);
    drop(session);
    peer.await.expect("peer finishes");
}

#[test]
fn every_typed_vector_reply_refuses_the_unrecognized_summary_array() {
    macro_rules! assert_refused_by_vector_of {
        ($($element:ty),* $(,)?) => {$(
            assert!(
                <Vec<$element>>::decode_strict("[]").is_ok(),
                "control: a vector of {} accepts an empty array",
                stringify!($element)
            );
            assert!(
                <Vec<$element>>::decode_strict(UNRECOGNIZED_SUMMARY_ARRAY).is_err(),
                "a vector of {} must refuse the array",
                stringify!($element)
            );
        )*};
    }

    assert_refused_by_vector_of!(
        Versioned<Message>,
        RunEvent,
        RemoteConfig,
        AdapterModels,
        AgentShopTemplate,
        OrgTemplate,
        TemplateListEntry,
        AgentDefinition,
    );
}

#[tokio::test]
async fn typed_vector_replies_reject_positional_struct_elements_and_poison_session() {
    let mut violations = Vec::new();

    fn check_typed_vector<T>(
        label: &str,
        valid_a: T,
        valid_b: T,
        positional_elem: &str,
        dup_key_obj: &str,
        violations: &mut Vec<String>,
    ) where
        Vec<T>: StrictReply,
        T: Serialize + PartialEq + std::fmt::Debug,
    {
        // Empty array control.
        assert_eq!(
            <Vec<T>>::decode_strict("[]").expect("empty array must decode"),
            Vec::<T>::new(),
            "{label}: empty array control"
        );

        // Valid single-object and two-object controls.
        let obj_a = serde_json::to_string(&valid_a).expect("serialize valid control A");
        let obj_b = serde_json::to_string(&valid_b).expect("serialize valid control B");
        assert_eq!(
            <Vec<T>>::decode_strict(&format!("[{obj_a}]"))
                .expect("single valid object must decode"),
            vec![valid_a],
            "{label}: single valid object control"
        );
        let two_expected = <Vec<T>>::decode_strict(&format!("[{obj_a},{obj_b}]"))
            .expect("two valid objects must decode");
        assert_eq!(two_expected.len(), 2, "{label}: two valid objects control");
        assert_eq!(two_expected[1], valid_b, "{label}: second valid object");

        // Positional element alone, mixed valid-then-positional, and positional-then-valid.
        let pure_pos = format!("[{positional_elem}]");
        if <Vec<T>>::decode_strict(&pure_pos).is_ok() {
            violations.push(format!(
                "{label}: accepted pure positional element {pure_pos}"
            ));
        }
        let valid_then_pos = format!("[{obj_a},{positional_elem}]");
        if <Vec<T>>::decode_strict(&valid_then_pos).is_ok() {
            violations.push(format!(
                "{label}: accepted mixed valid-then-positional {valid_then_pos}"
            ));
        }
        let pos_then_valid = format!("[{positional_elem},{obj_a}]");
        if <Vec<T>>::decode_strict(&pos_then_valid).is_ok() {
            violations.push(format!(
                "{label}: accepted mixed positional-then-valid {pos_then_valid}"
            ));
        }

        // Preserve root-shape and duplicate-key strictness.
        assert!(
            <Vec<T>>::decode_strict(&obj_a).is_err(),
            "{label}: non-array root object must be refused"
        );
        assert!(
            <Vec<T>>::decode_strict("null").is_err(),
            "{label}: null root must be refused"
        );
        assert!(
            <Vec<T>>::decode_strict(&format!("[{dup_key_obj}]")).is_err(),
            "{label}: duplicate object key inside element must be refused"
        );
    }

    // 1. Versioned<Message>
    let msg_a = Versioned {
        entity: Message {
            id: "msg_1".into(),
            channel: MessageChannel::Direct,
            from_agent_id: "agt_a".into(),
            to_agent_id: Some("agt_b".into()),
            subject: "sub1".into(),
            body: "body1".into(),
            created_at: AT.into(),
            expires_at: None,
            status: MessageStatus::Pending,
            delivered_at: None,
            team_id: None,
            reply_to: None,
        },
        revision: rev(1),
    };
    let msg_b = Versioned {
        entity: Message {
            id: "msg_2".into(),
            channel: MessageChannel::Broadcast,
            from_agent_id: "agt_b".into(),
            to_agent_id: None,
            subject: "sub2".into(),
            body: "body2".into(),
            created_at: AT.into(),
            expires_at: None,
            status: MessageStatus::Delivered,
            delivered_at: Some(AT.into()),
            team_id: None,
            reply_to: None,
        },
        revision: rev(2),
    };
    let msg_dup = serde_json::to_string(&msg_a)
        .expect("serialize msg_a")
        .replacen(r#""revision":1"#, r#""revision":1,"revision":9"#, 1);
    check_typed_vector(
        "Versioned<Message>",
        msg_a,
        msg_b,
        r#"["msg_1","direct","agt_a","agt_b","sub1","body1","2026-01-01T00:00:00.000Z",null,"pending",null,null,null,1]"#,
        &msg_dup,
        &mut violations,
    );

    // 2. RunEvent
    let ev_a = RunEvent {
        timestamp: AT.into(),
        event_type: RunEventType::Done,
        data: json!("ok"),
    };
    let ev_b = RunEvent {
        timestamp: AT.into(),
        event_type: RunEventType::AgentOutput,
        data: json!({"line": "hello"}),
    };
    check_typed_vector(
        "RunEvent",
        ev_a,
        ev_b,
        r#"["2026-01-01T00:00:00.000Z","done","ok"]"#,
        r#"{"timestamp":"2026-01-01T00:00:00.000Z","timestamp":"2026-01-01T00:00:00.000Z","type":"done","data":"ok"}"#,
        &mut violations,
    );

    // 3. RemoteConfig
    let rem_a = RemoteConfig {
        alias: "alias".into(),
        addr: "addr".into(),
        added_at: "added".into(),
    };
    let rem_b = RemoteConfig {
        alias: "peer-b".into(),
        addr: "127.0.0.1:9001".into(),
        added_at: AT.into(),
    };
    check_typed_vector(
        "RemoteConfig",
        rem_a.clone(),
        rem_b,
        r#"["alias","addr","added"]"#,
        r#"{"alias":"alias","alias":"dup","addr":"addr","added_at":"added"}"#,
        &mut violations,
    );

    // 4. AdapterModels (including nested positional ModelOption elements)
    let am_a = AdapterModels {
        adapter: AdapterKind::Shell,
        models: vec![ModelOption {
            value: "sh-1".into(),
            label: "Shell 1".into(),
            hint: Some("local".into()),
        }],
    };
    let am_b = AdapterModels {
        adapter: AdapterKind::Codex,
        models: Vec::new(),
    };
    check_typed_vector(
        "AdapterModels",
        am_a,
        am_b,
        r#"["shell",[{"value":"sh-1","label":"Shell 1","hint":"local"}]]"#,
        r#"{"adapter":"shell","adapter":"codex","models":[]}"#,
        &mut violations,
    );
    for (nested_label, nested_raw) in [
        (
            "AdapterModels nested positional ModelOption",
            r#"[{"adapter":"shell","models":[["sh-1","Shell 1","local"]]}]"#,
        ),
        (
            "AdapterModels nested mixed valid-then-positional ModelOption",
            r#"[{"adapter":"shell","models":[{"value":"sh-1","label":"Shell 1","hint":"local"},["sh-2","Shell 2",null]]}]"#,
        ),
    ] {
        if <Vec<AdapterModels>>::decode_strict(nested_raw).is_ok() {
            violations.push(format!("{nested_label}: accepted {nested_raw}"));
        }
    }

    // 5. AgentShopTemplate
    let shop_a = AgentShopTemplate {
        key: "builder".into(),
        name: "Builder".into(),
        description: "Builds code".into(),
        tier: ModelTier::Capable,
        approval_policy: ApprovalPolicy::Auto,
        skills: vec!["rust".into()],
        role: "Build carefully.".into(),
    };
    let shop_b = AgentShopTemplate {
        key: "reviewer".into(),
        name: "Reviewer".into(),
        description: "Reviews code".into(),
        tier: ModelTier::Balanced,
        approval_policy: ApprovalPolicy::Suggest,
        skills: Vec::new(),
        role: "Review carefully.".into(),
    };
    check_typed_vector(
        "AgentShopTemplate",
        shop_a,
        shop_b,
        r#"["builder","Builder","Builds code","capable","auto",["rust"],"Build carefully."]"#,
        r#"{"key":"builder","key":"dup","name":"Builder","description":"Builds code","tier":"capable","approval_policy":"auto","skills":[],"role":"Build carefully."}"#,
        &mut violations,
    );

    // 6. OrgTemplate (including nested positional OrgAgentEntry elements)
    let org_a = OrgTemplate {
        key: "core".into(),
        name: "Core".into(),
        description: "Core team".into(),
        agents: vec![OrgAgentEntry {
            shop_key: "builder".into(),
            name: "eng".into(),
        }],
        lead_index: 0,
    };
    let org_b = OrgTemplate {
        key: "small".into(),
        name: "Small".into(),
        description: "Small team".into(),
        agents: Vec::new(),
        lead_index: 0,
    };
    check_typed_vector(
        "OrgTemplate",
        org_a,
        org_b,
        r#"["core","Core","Core team",[{"shop_key":"builder","name":"eng"}],0]"#,
        r#"{"key":"core","key":"dup","name":"Core","description":"Core team","agents":[],"lead_index":0}"#,
        &mut violations,
    );
    for (nested_label, nested_raw) in [
        (
            "OrgTemplate nested positional OrgAgentEntry",
            r#"[{"key":"core","name":"Core","description":"Core team","agents":[["builder","eng"]],"lead_index":0}]"#,
        ),
        (
            "OrgTemplate nested mixed valid-then-positional OrgAgentEntry",
            r#"[{"key":"core","name":"Core","description":"Core team","agents":[{"shop_key":"builder","name":"eng"},["reviewer","rev"]],"lead_index":0}]"#,
        ),
    ] {
        if <Vec<OrgTemplate>>::decode_strict(nested_raw).is_ok() {
            violations.push(format!("{nested_label}: accepted {nested_raw}"));
        }
    }

    // 7. TemplateListEntry
    let tle_a = TemplateListEntry {
        name: "starter".into(),
        source: TemplateSource::Builtin,
        shadowed: false,
        error: None,
    };
    let tle_b = TemplateListEntry {
        name: "custom".into(),
        source: TemplateSource::Legacy,
        shadowed: true,
        error: Some("shadowed".into()),
    };
    check_typed_vector(
        "TemplateListEntry",
        tle_a,
        tle_b,
        r#"["starter",{"kind":"builtin"},false,null]"#,
        r#"{"name":"starter","name":"dup","source":{"kind":"builtin"},"shadowed":false}"#,
        &mut violations,
    );

    // 8. AgentDefinition
    let def_a = AgentDefinition {
        name: "eng".into(),
        role: "Build code.".into(),
        description: "Engineer".into(),
        rules: vec!["strict".into()],
        adapter: None,
        model: None,
        command: None,
        effort: None,
        approval_policy: None,
        max_turns: None,
        timeout_ms: None,
        stall_timeout_ms: None,
        env: None,
        system_prompt: None,
        workspace_mode: None,
        skills: None,
    };
    let def_b = AgentDefinition {
        name: "rev".into(),
        role: "Review code.".into(),
        description: String::new(),
        rules: Vec::new(),
        adapter: Some("shell".into()),
        model: None,
        command: None,
        effort: None,
        approval_policy: None,
        max_turns: None,
        timeout_ms: None,
        stall_timeout_ms: None,
        env: None,
        system_prompt: None,
        workspace_mode: None,
        skills: None,
    };
    check_typed_vector(
        "AgentDefinition",
        def_a,
        def_b,
        r#"["eng","Build code.","Engineer",["strict"]]"#,
        r#"{"name":"eng","name":"dup","role":"Build code."}"#,
        &mut violations,
    );

    // Session-level proof on remote.list (Vec<RemoteConfig>): valid control sets
    // commit_seq = 51, then mixed valid-then-positional reply must return
    // RequestOutcomeUnknown (exit 7), poison the lane, preserve commit_seq = 51,
    // and write zero follow-up frames.
    let valid_remotes = vec![rem_a];
    let mixed_remote_reply = format!(
        "[{},{}]",
        serde_json::to_string(&valid_remotes[0]).expect("serialize valid remote"),
        r#"["alias-2","addr-2","added-2"]"#
    );
    let served_valid = valid_remotes.clone();
    let served_mixed = mixed_remote_reply.clone();
    let (_dir, mut session, peer) = open_session(async move |mut read, mut write| {
        let req1 = recv_v3(&mut read).await;
        assert_eq!(req1.req.name(), "remote.list");
        send_frame(&mut write, &ok_applied(req1.id, &served_valid, 51)).await;

        let req2 = recv_v3(&mut read).await;
        assert_eq!(req2.req.name(), "remote.list");
        send_raw_ok(&mut write, req2.id, &served_mixed, 99).await;

        let next = read.read_line(MAX_FRAME_BYTES).await.expect("read eof");
        assert!(
            next.is_none(),
            "no follow-up frame may be written after poison"
        );
    })
    .await;

    let decoded = session
        .remote_list(args::RemoteListArgs {})
        .await
        .expect("valid remote.list object array must decode");
    assert_eq!(decoded, valid_remotes);
    assert_eq!(session.last_commit_seq(), Some(51));
    assert!(!session.is_poisoned());

    match session.remote_list(args::RemoteListArgs {}).await {
        Ok(bad) => {
            violations.push(format!(
                "session remote.list accepted mixed valid-then-positional reply: {bad:?} (commit_seq={:?}, poisoned={})",
                session.last_commit_seq(),
                session.is_poisoned()
            ));
        }
        Err(err) => {
            assert_unknown(&err);
            assert!(
                session.is_poisoned(),
                "mixed positional vector reply must poison session"
            );
            assert_eq!(
                session.last_commit_seq(),
                Some(51),
                "refused positional vector reply must not advance commit_seq"
            );
            let follow_up = session
                .remote_list(args::RemoteListArgs {})
                .await
                .expect_err("poisoned session must fail closed");
            assert_unknown(&follow_up);
        }
    }
    drop(session);
    peer.await.expect("peer finishes cleanly");

    // Session-level proof on remote.list for pure positional [["alias","addr","added"]].
    let (_dir2, mut session2, peer2) = open_session(async move |mut read, mut write| {
        let req = recv_v3(&mut read).await;
        assert_eq!(req.req.name(), "remote.list");
        send_raw_ok(&mut write, req.id, r#"[["alias","addr","added"]]"#, 77).await;

        let next = read.read_line(MAX_FRAME_BYTES).await.expect("read eof");
        assert!(
            next.is_none(),
            "no follow-up frame may be written after poison"
        );
    })
    .await;

    match session2.remote_list(args::RemoteListArgs {}).await {
        Ok(bad) => {
            violations.push(format!(
                "session remote.list accepted pure positional reply: {bad:?} (commit_seq={:?}, poisoned={})",
                session2.last_commit_seq(),
                session2.is_poisoned()
            ));
        }
        Err(err) => {
            assert_unknown(&err);
            assert!(
                session2.is_poisoned(),
                "pure positional vector reply must poison session"
            );
            assert_eq!(
                session2.last_commit_seq(),
                None,
                "refused positional vector reply must keep commit_seq None"
            );
            let follow_up = session2
                .remote_list(args::RemoteListArgs {})
                .await
                .expect_err("poisoned session must fail closed");
            assert_unknown(&follow_up);
        }
    }
    drop(session2);
    peer2.await.expect("peer2 finishes cleanly");

    assert!(
        violations.is_empty(),
        "positional struct elements in typed vector replies must be refused:\n{}",
        violations.join("\n")
    );
}

// ── 6. BUSY_WAIT only before submission ────────────────────────────────────

enum HandshakeAction {
    BusyReject { sessions: u32, delay: Duration },
    CloseBeforeReply,
    VersionSkew,
    WelcomeThenReadTask { delay: Duration },
}

fn spawn_handshake_peer(action: HandshakeAction) -> (DuplexStream, JoinHandle<()>) {
    let (client, server) = tokio::io::duplex(64 * 1024);
    let task = tokio::spawn(async move {
        let (read, mut write) = tokio::io::split(server);
        let mut read = FrameReader::new(BufReader::new(read));
        let hello: HelloFrame = read
            .read(MAX_HANDSHAKE_BYTES)
            .await
            .expect("read hello")
            .expect("hello present");
        match action {
            HandshakeAction::BusyReject { sessions, delay } => {
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                let reject = Reject {
                    code: RejectCode::Busy,
                    message: BoundedString::new("busy").expect("valid msg"),
                    project_root: None,
                    sessions: Some(sessions),
                    cap: Some(64),
                };
                write_frame(
                    &mut write,
                    &HandshakeReply::reject(reject),
                    MAX_HANDSHAKE_BYTES,
                )
                .await
                .expect("write busy reject");
            }
            HandshakeAction::CloseBeforeReply => {
                drop(write);
                drop(read);
            }
            HandshakeAction::VersionSkew => {
                let mut w = welcome_v3(&hello);
                w.protocol = 99;
                write_frame(&mut write, &HandshakeReply::welcome(w), MAX_HANDSHAKE_BYTES)
                    .await
                    .expect("write skew welcome");
            }
            HandshakeAction::WelcomeThenReadTask { delay } => {
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                write_frame(
                    &mut write,
                    &HandshakeReply::welcome(welcome_v3(&hello)),
                    MAX_HANDSHAKE_BYTES,
                )
                .await
                .expect("write welcome");
                let req = recv_v3(&mut read).await;
                assert_eq!(req.req.name(), "task.get");
                let body = Versioned {
                    entity: sample_task("tsk_after_busy"),
                    revision: rev(1),
                };
                send_frame(&mut write, &ok_applied(req.id, &body, 60)).await;
            }
        }
    });
    (client, task)
}

#[tokio::test(start_paused = true)]
async fn busy_wait_retries_only_before_submission_and_respects_budget() {
    // A. Busy reject x2 + closed_before_reply x1 -> succeeds on attempt 4 inside BUSY_WAIT.
    {
        let (dir, _project) = fixture_project();
        let root_path = dir.path().to_path_buf();
        let (s1, p1) = spawn_handshake_peer(HandshakeAction::BusyReject {
            sessions: 64,
            delay: Duration::ZERO,
        });
        let (s2, p2) = spawn_handshake_peer(HandshakeAction::CloseBeforeReply);
        let (s3, p3) = spawn_handshake_peer(HandshakeAction::BusyReject {
            sessions: 64,
            delay: Duration::ZERO,
        });
        let (s4, p4) = spawn_handshake_peer(HandshakeAction::WelcomeThenReadTask {
            delay: Duration::ZERO,
        });
        let mut streams = VecDeque::from([s1, s2, s3, s4]);
        let dials = Arc::new(AtomicUsize::new(0));
        let dials_ref = Arc::clone(&dials);

        let mut session = OrdinarySession::connect_with_transport(
            fixture_caller(),
            SessionMode::Normal,
            move || {
                dials_ref.fetch_add(1, Ordering::SeqCst);
                let next = streams.pop_front();
                let root = root_path.clone();
                async move {
                    let stream = next.ok_or_else(|| {
                        ClientError::InvalidArguments("ran out of streams".into())
                    })?;
                    let project = Project::discover(&root, None)?;
                    Ok((project, stream))
                }
            },
        )
        .await
        .expect("connect succeeds after transient busy");
        assert_eq!(dials.load(Ordering::SeqCst), 4);

        let task = session
            .task_get(args::TaskGetArgs {
                id: id("tsk_after_busy"),
            })
            .await
            .expect("read succeeds after busy retry");
        assert_eq!(task.entity.id, "tsk_after_busy");
        assert_eq!(dials.load(Ordering::SeqCst), 4);
        for p in [p1, p2, p3, p4] {
            p.await.expect("peer finishes");
        }
        drop(dir);
    }

    // B. Perpetual Busy stops once BUSY_WAIT elapses, starts no retry at or after
    // the deadline, and returns the last NoDaemon::Busy (exit 7).
    {
        let (dir, _project) = fixture_project();
        let root_path = dir.path().to_path_buf();
        let started = tokio::time::Instant::now();
        let dials = Arc::new(AtomicUsize::new(0));
        let dials_ref = Arc::clone(&dials);
        let starts = Arc::new(std::sync::Mutex::new(Vec::<Duration>::new()));
        let starts_ref = Arc::clone(&starts);
        let handles_ref = Arc::new(std::sync::Mutex::new(Vec::<JoinHandle<()>>::new()));
        let handles_clone = Arc::clone(&handles_ref);

        let err = OrdinarySession::connect_with_transport(
            fixture_caller(),
            SessionMode::Normal,
            move || {
                let attempt = dials_ref.fetch_add(1, Ordering::SeqCst) + 1;
                starts_ref
                    .lock()
                    .expect("lock starts")
                    .push(started.elapsed());
                let (stream, handle) = spawn_handshake_peer(HandshakeAction::BusyReject {
                    sessions: u32::try_from(attempt).expect("attempt fits u32"),
                    delay: Duration::ZERO,
                });
                handles_clone.lock().expect("lock handles").push(handle);
                let root = root_path.clone();
                async move {
                    let project = Project::discover(&root, None)?;
                    Ok((project, stream))
                }
            },
        )
        .await
        .err()
        .expect("perpetual busy must exhaust BUSY_WAIT");

        let total_dials = dials.load(Ordering::SeqCst);
        let recorded_starts = starts.lock().expect("lock starts").clone();
        assert_eq!(recorded_starts.len(), total_dials);
        assert!(total_dials >= 2, "expected retries before cutoff");
        assert_eq!(recorded_starts[0], Duration::ZERO);
        for (idx, &at) in recorded_starts.iter().enumerate() {
            assert!(
                at < BUSY_WAIT,
                "dial {} started at {at:?}, which is at or past BUSY_WAIT ({BUSY_WAIT:?})",
                idx + 1
            );
        }
        assert!(
            recorded_starts.windows(2).all(|pair| pair[0] < pair[1]),
            "dial start times must strictly advance: {recorded_starts:?}"
        );
        assert!(
            matches!(
                err,
                ClientError::Connection(NoDaemon::Busy { sessions, .. })
                    if usize::try_from(sessions).expect("sessions fits usize") == total_dials
            ),
            "expected last NoDaemon::Busy (sessions={total_dials}), got {err:?}"
        );
        assert_eq!(err.exit_code(), 7);
        assert_eq!(started.elapsed(), BUSY_WAIT);
        let handles = std::mem::take(&mut *handles_ref.lock().expect("lock handles"));
        for h in handles {
            h.await.expect("peer finishes");
        }
        drop(dir);
    }

    // C. Non-Busy failures (VersionSkew from handshake, NoSocket from dial) return immediately on attempt 1.
    {
        let (dir, project) = fixture_project();
        let (s1, p1) = spawn_handshake_peer(HandshakeAction::VersionSkew);
        let mut streams = VecDeque::from([(project, s1)]);
        let dials = Arc::new(AtomicUsize::new(0));
        let dials_ref = Arc::clone(&dials);

        let err = OrdinarySession::connect_with_transport(
            fixture_caller(),
            SessionMode::Normal,
            move || {
                dials_ref.fetch_add(1, Ordering::SeqCst);
                let next = streams.pop_front();
                async move {
                    next.ok_or_else(|| {
                        ClientError::InvalidArguments("non-busy must not retry".into())
                    })
                }
            },
        )
        .await
        .err()
        .expect("version skew must fail immediately");

        assert!(
            matches!(err, ClientError::Connection(NoDaemon::VersionSkew { .. })),
            "expected VersionSkew, got {err:?}"
        );
        assert_eq!(dials.load(Ordering::SeqCst), 1);
        p1.await.expect("peer finishes");
        drop(dir);
    }

    {
        let (dir, project) = fixture_project();
        let err_template = project.failure(NoDaemonDetail::NoSocket);
        let dials = Arc::new(AtomicUsize::new(0));
        let dials_ref = Arc::clone(&dials);
        let err = OrdinarySession::connect_with_transport::<DuplexStream, _, _>(
            fixture_caller(),
            SessionMode::Normal,
            move || {
                dials_ref.fetch_add(1, Ordering::SeqCst);
                let failure = err_template.clone();
                async move { Err(ClientError::from(failure)) }
            },
        )
        .await
        .err()
        .expect("no socket must fail immediately");
        assert!(matches!(
            err,
            ClientError::Connection(NoDaemon::NoDaemon {
                detail: NoDaemonDetail::NoSocket,
                ..
            })
        ));
        assert_eq!(dials.load(Ordering::SeqCst), 1);
        drop(dir);
    }
}

#[tokio::test(start_paused = true)]
async fn busy_wait_cutoff_blocks_retry_at_exact_deadline_equality() {
    // A. Attempt 1 returns Busy with 10ms remaining (< BUSY_BACKOFF_FIRST / 2 = 12.5ms),
    // so backoff deterministically clamps to exact equality (t == BUSY_WAIT).
    // Attempt 2 would send Welcome, so any retry at equality falsely succeeds.
    {
        let (dir, _project) = fixture_project();
        let root_path = dir.path().to_path_buf();
        let started = tokio::time::Instant::now();
        let starts = Arc::new(std::sync::Mutex::new(Vec::<Duration>::new()));
        let starts_ref = Arc::clone(&starts);
        let handles_ref = Arc::new(std::sync::Mutex::new(Vec::<JoinHandle<()>>::new()));
        let handles_clone = Arc::clone(&handles_ref);

        let err = OrdinarySession::connect_with_transport(
            fixture_caller(),
            SessionMode::Normal,
            move || {
                let mut guard = starts_ref.lock().expect("lock starts");
                let attempt = guard.len() + 1;
                guard.push(started.elapsed());
                drop(guard);
                let root = root_path.clone();
                let handles_inner = Arc::clone(&handles_clone);
                async move {
                    if attempt == 1 {
                        tokio::time::sleep(BUSY_WAIT - Duration::from_millis(10)).await;
                        let (stream, handle) = spawn_handshake_peer(HandshakeAction::BusyReject {
                            sessions: 11,
                            delay: Duration::ZERO,
                        });
                        handles_inner.lock().expect("lock handles").push(handle);
                        let project = Project::discover(&root, None)?;
                        Ok((project, stream))
                    } else {
                        let (stream, handle) =
                            spawn_handshake_peer(HandshakeAction::WelcomeThenReadTask {
                                delay: Duration::ZERO,
                            });
                        handles_inner.lock().expect("lock handles").push(handle);
                        let project = Project::discover(&root, None)?;
                        Ok((project, stream))
                    }
                }
            },
        )
        .await
        .err()
        .expect("backoff landing at exact BUSY_WAIT must return last Busy, not dial again");

        let recorded_starts = starts.lock().expect("lock starts").clone();
        assert_eq!(recorded_starts, vec![Duration::ZERO]);
        assert!(
            matches!(
                err,
                ClientError::Connection(NoDaemon::Busy { sessions: 11, .. })
            ),
            "expected attempt 1's Busy (sessions=11), got {err:?}"
        );
        assert_eq!(err.exit_code(), 7);
        assert_eq!(started.elapsed(), BUSY_WAIT);
        let handles = std::mem::take(&mut *handles_ref.lock().expect("lock handles"));
        for h in handles {
            h.await.expect("peer finishes");
        }
        drop(dir);
    }

    // B. Retry 2 starts strictly before BUSY_WAIT, returns Busy(22) at BUSY_WAIT - 10ms,
    // and its clamped backoff lands at exact equality. No attempt 3 may start, and the
    // last Busy (22, not 11) is returned.
    {
        let (dir, _project) = fixture_project();
        let root_path = dir.path().to_path_buf();
        let started = tokio::time::Instant::now();
        let starts = Arc::new(std::sync::Mutex::new(Vec::<Duration>::new()));
        let starts_ref = Arc::clone(&starts);
        let handles_ref = Arc::new(std::sync::Mutex::new(Vec::<JoinHandle<()>>::new()));
        let handles_clone = Arc::clone(&handles_ref);

        let err = OrdinarySession::connect_with_transport(
            fixture_caller(),
            SessionMode::Normal,
            move || {
                let mut guard = starts_ref.lock().expect("lock starts");
                let attempt = guard.len() + 1;
                let now = started.elapsed();
                guard.push(now);
                drop(guard);
                let root = root_path.clone();
                let handles_inner = Arc::clone(&handles_clone);
                async move {
                    let action = match attempt {
                        1 => HandshakeAction::BusyReject {
                            sessions: 11,
                            delay: Duration::ZERO,
                        },
                        2 => {
                            let target = BUSY_WAIT - Duration::from_millis(10);
                            let wait = target.saturating_sub(started.elapsed());
                            tokio::time::sleep(wait).await;
                            HandshakeAction::BusyReject {
                                sessions: 22,
                                delay: Duration::ZERO,
                            }
                        }
                        _ => HandshakeAction::WelcomeThenReadTask {
                            delay: Duration::ZERO,
                        },
                    };
                    let (stream, handle) = spawn_handshake_peer(action);
                    handles_inner.lock().expect("lock handles").push(handle);
                    let project = Project::discover(&root, None)?;
                    Ok((project, stream))
                }
            },
        )
        .await
        .err()
        .expect("second backoff hitting exact BUSY_WAIT must stop and return last Busy");

        let recorded_starts = starts.lock().expect("lock starts").clone();
        assert_eq!(recorded_starts.len(), 2);
        assert_eq!(recorded_starts[0], Duration::ZERO);
        assert!(
            recorded_starts[1] > Duration::ZERO && recorded_starts[1] < BUSY_WAIT,
            "attempt 2 must start strictly inside budget: {recorded_starts:?}"
        );
        assert!(
            matches!(
                err,
                ClientError::Connection(NoDaemon::Busy { sessions: 22, .. })
            ),
            "expected attempt 2's Busy (sessions=22), got {err:?}"
        );
        assert_eq!(err.exit_code(), 7);
        assert_eq!(started.elapsed(), BUSY_WAIT);
        let handles = std::mem::take(&mut *handles_ref.lock().expect("lock handles"));
        for h in handles {
            h.await.expect("peer finishes");
        }
        drop(dir);
    }

    // C. Attempt 1 itself finishes at exact deadline equality (t == BUSY_WAIT):
    // no backoff sleep and no retry.
    {
        let (dir, _project) = fixture_project();
        let root_path = dir.path().to_path_buf();
        let started = tokio::time::Instant::now();
        let starts = Arc::new(std::sync::Mutex::new(Vec::<Duration>::new()));
        let starts_ref = Arc::clone(&starts);
        let handles_ref = Arc::new(std::sync::Mutex::new(Vec::<JoinHandle<()>>::new()));
        let handles_clone = Arc::clone(&handles_ref);

        let err = OrdinarySession::connect_with_transport(
            fixture_caller(),
            SessionMode::Normal,
            move || {
                let mut guard = starts_ref.lock().expect("lock starts");
                let attempt = guard.len() + 1;
                guard.push(started.elapsed());
                drop(guard);
                let root = root_path.clone();
                let handles_inner = Arc::clone(&handles_clone);
                async move {
                    let action = if attempt == 1 {
                        tokio::time::sleep(BUSY_WAIT).await;
                        HandshakeAction::BusyReject {
                            sessions: 33,
                            delay: Duration::ZERO,
                        }
                    } else {
                        HandshakeAction::WelcomeThenReadTask {
                            delay: Duration::ZERO,
                        }
                    };
                    let (stream, handle) = spawn_handshake_peer(action);
                    handles_inner.lock().expect("lock handles").push(handle);
                    let project = Project::discover(&root, None)?;
                    Ok((project, stream))
                }
            },
        )
        .await
        .err()
        .expect("Busy finishing at exact BUSY_WAIT must not retry");

        let recorded_starts = starts.lock().expect("lock starts").clone();
        assert_eq!(recorded_starts, vec![Duration::ZERO]);
        assert!(
            matches!(
                err,
                ClientError::Connection(NoDaemon::Busy { sessions: 33, .. })
            ),
            "expected attempt 1's Busy (sessions=33), got {err:?}"
        );
        assert_eq!(err.exit_code(), 7);
        assert_eq!(started.elapsed(), BUSY_WAIT);
        let handles = std::mem::take(&mut *handles_ref.lock().expect("lock handles"));
        for h in handles {
            h.await.expect("peer finishes");
        }
        drop(dir);
    }
}

#[tokio::test(start_paused = true)]
async fn busy_wait_allows_in_flight_handshake_past_expiry_without_extra_retry() {
    // A. A retry started strictly before BUSY_WAIT completes its handshake with
    // Welcome past BUSY_WAIT (well within HANDSHAKE_TIMEOUT) and succeeds without
    // any new timeout or post-submit retries.
    {
        let (dir, _project) = fixture_project();
        let root_path = dir.path().to_path_buf();
        let started = tokio::time::Instant::now();
        let starts = Arc::new(std::sync::Mutex::new(Vec::<Duration>::new()));
        let starts_ref = Arc::clone(&starts);
        let handles_ref = Arc::new(std::sync::Mutex::new(Vec::<JoinHandle<()>>::new()));
        let handles_clone = Arc::clone(&handles_ref);

        let mut session = OrdinarySession::connect_with_transport(
            fixture_caller(),
            SessionMode::Normal,
            move || {
                let mut guard = starts_ref.lock().expect("lock starts");
                let attempt = guard.len() + 1;
                guard.push(started.elapsed());
                drop(guard);
                let root = root_path.clone();
                let handles_inner = Arc::clone(&handles_clone);
                async move {
                    let action = match attempt {
                        1 => {
                            tokio::time::sleep(BUSY_WAIT - Duration::from_millis(100)).await;
                            HandshakeAction::BusyReject {
                                sessions: 11,
                                delay: Duration::ZERO,
                            }
                        }
                        2 => HandshakeAction::WelcomeThenReadTask {
                            delay: Duration::from_millis(500),
                        },
                        _ => {
                            return Err(ClientError::InvalidArguments(
                                "unexpected third dial".into(),
                            ));
                        }
                    };
                    let (stream, handle) = spawn_handshake_peer(action);
                    handles_inner.lock().expect("lock handles").push(handle);
                    let project = Project::discover(&root, None)?;
                    Ok((project, stream))
                }
            },
        )
        .await
        .expect("already-started handshake must complete past BUSY_WAIT");

        let recorded_starts = starts.lock().expect("lock starts").clone();
        assert_eq!(recorded_starts.len(), 2);
        assert_eq!(recorded_starts[0], Duration::ZERO);
        assert!(
            recorded_starts[1] < BUSY_WAIT,
            "attempt 2 must start before BUSY_WAIT: {recorded_starts:?}"
        );
        assert!(
            started.elapsed() > BUSY_WAIT,
            "in-flight handshake must finish past BUSY_WAIT, got {:?}",
            started.elapsed()
        );

        let task = session
            .task_get(args::TaskGetArgs {
                id: id("tsk_after_busy"),
            })
            .await
            .expect("call succeeds on session established past BUSY_WAIT");
        assert_eq!(task.entity.id, "tsk_after_busy");
        let handles = std::mem::take(&mut *handles_ref.lock().expect("lock handles"));
        for h in handles {
            h.await.expect("peer finishes");
        }
        let after_close = session
            .task_get(args::TaskGetArgs {
                id: id("tsk_after_close"),
            })
            .await
            .expect_err("post-submit transport close must fail without redialing");
        assert_unknown(&after_close);
        assert!(session.is_poisoned());
        assert_eq!(starts.lock().expect("lock starts").len(), 2);
        drop(dir);
    }

    // B. A retry started strictly before BUSY_WAIT that finishes past BUSY_WAIT
    // with Busy returns that last Busy immediately without another dial.
    {
        let (dir, _project) = fixture_project();
        let root_path = dir.path().to_path_buf();
        let started = tokio::time::Instant::now();
        let starts = Arc::new(std::sync::Mutex::new(Vec::<Duration>::new()));
        let starts_ref = Arc::clone(&starts);
        let handles_ref = Arc::new(std::sync::Mutex::new(Vec::<JoinHandle<()>>::new()));
        let handles_clone = Arc::clone(&handles_ref);

        let err = OrdinarySession::connect_with_transport(
            fixture_caller(),
            SessionMode::Normal,
            move || {
                let mut guard = starts_ref.lock().expect("lock starts");
                let attempt = guard.len() + 1;
                guard.push(started.elapsed());
                drop(guard);
                let root = root_path.clone();
                let handles_inner = Arc::clone(&handles_clone);
                async move {
                    let action = match attempt {
                        1 => {
                            tokio::time::sleep(BUSY_WAIT - Duration::from_millis(100)).await;
                            HandshakeAction::BusyReject {
                                sessions: 11,
                                delay: Duration::ZERO,
                            }
                        }
                        2 => HandshakeAction::BusyReject {
                            sessions: 22,
                            delay: Duration::from_millis(500),
                        },
                        _ => HandshakeAction::WelcomeThenReadTask {
                            delay: Duration::ZERO,
                        },
                    };
                    let (stream, handle) = spawn_handshake_peer(action);
                    handles_inner.lock().expect("lock handles").push(handle);
                    let project = Project::discover(&root, None)?;
                    Ok((project, stream))
                }
            },
        )
        .await
        .err()
        .expect("in-flight Busy finishing past BUSY_WAIT must stop without retrying");

        let recorded_starts = starts.lock().expect("lock starts").clone();
        assert_eq!(recorded_starts.len(), 2);
        assert_eq!(recorded_starts[0], Duration::ZERO);
        assert!(
            recorded_starts[1] < BUSY_WAIT,
            "attempt 2 must start before BUSY_WAIT: {recorded_starts:?}"
        );
        assert!(
            started.elapsed() > BUSY_WAIT,
            "in-flight Busy must finish past BUSY_WAIT, got {:?}",
            started.elapsed()
        );
        assert!(
            matches!(
                err,
                ClientError::Connection(NoDaemon::Busy { sessions: 22, .. })
            ),
            "expected attempt 2's Busy (sessions=22), got {err:?}"
        );
        assert_eq!(err.exit_code(), 7);
        let handles = std::mem::take(&mut *handles_ref.lock().expect("lock handles"));
        for h in handles {
            h.await.expect("peer finishes");
        }
        drop(dir);
    }
}

#[tokio::test(start_paused = true)]
async fn connect_socket_path_respects_busy_wait_cutoff_and_in_flight_success() {
    use std::os::unix::fs::PermissionsExt;
    use tokio::net::UnixListener;

    enum SocketMode {
        PerpetualBusy,
        WelcomeAtEquality,
        InFlightSuccessPastExpiry,
        InFlightBusyPastExpiry,
    }

    async fn run_socket_case(
        mode: SocketMode,
    ) -> (
        Result<OrdinarySession, ClientError>,
        Vec<Duration>,
        Duration,
        tempfile::TempDir,
        JoinHandle<()>,
    ) {
        let (dir, _project) = fixture_project();
        std::fs::write(dir.path().join(".orch-project"), "proj_busy_fixture\n")
            .expect("write private temp project pointer");
        let socket = dir.path().join("s");
        let listener = UnixListener::bind(&socket).expect("bind private temp socket");
        std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600))
            .expect("chmod private temp socket");
        let config = ClientConfig {
            cwd: dir.path().to_path_buf(),
            project_root: Some(dir.path().to_path_buf()),
            socket: Some(socket),
            test_socket_root: Some(dir.path().to_path_buf()),
            caller: fixture_caller(),
            mode: SessionMode::Normal,
            agent_context: false,
        };
        let started = tokio::time::Instant::now();
        let starts = Arc::new(std::sync::Mutex::new(Vec::<Duration>::new()));
        let starts_ref = Arc::clone(&starts);

        let server = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let (attempt, at) = {
                    let mut guard = starts_ref.lock().expect("lock socket starts");
                    let at = started.elapsed();
                    guard.push(at);
                    (guard.len(), at)
                };
                let (read, mut write) = stream.into_split();
                let mut read = FrameReader::new(BufReader::new(read));
                let Ok(Some(hello)) = read.read::<HelloFrame>(MAX_HANDSHAKE_BYTES).await else {
                    continue;
                };
                let left = BUSY_WAIT.saturating_sub(at);
                let mut serve_one_task = false;
                let reply = match mode {
                    SocketMode::PerpetualBusy => HandshakeReply::reject(Reject {
                        code: RejectCode::Busy,
                        message: BoundedString::new("busy").expect("valid msg"),
                        project_root: None,
                        sessions: Some(u32::try_from(attempt).expect("attempt fits u32")),
                        cap: Some(64),
                    }),
                    SocketMode::WelcomeAtEquality => {
                        if left > Duration::from_millis(1900) {
                            tokio::time::sleep(Duration::from_millis(1200)).await;
                            HandshakeReply::reject(Reject {
                                code: RejectCode::Busy,
                                message: BoundedString::new("busy").expect("valid msg"),
                                project_root: None,
                                sessions: Some(u32::try_from(attempt).expect("attempt fits u32")),
                                cap: Some(64),
                            })
                        } else if left > Duration::from_millis(10) {
                            tokio::time::sleep(left - Duration::from_millis(10)).await;
                            HandshakeReply::reject(Reject {
                                code: RejectCode::Busy,
                                message: BoundedString::new("busy").expect("valid msg"),
                                project_root: None,
                                sessions: Some(u32::try_from(attempt).expect("attempt fits u32")),
                                cap: Some(64),
                            })
                        } else {
                            HandshakeReply::welcome(welcome_v3(&hello))
                        }
                    }
                    SocketMode::InFlightSuccessPastExpiry => {
                        if left > Duration::from_millis(2100) {
                            tokio::time::sleep(Duration::from_millis(1400)).await;
                            HandshakeReply::reject(Reject {
                                code: RejectCode::Busy,
                                message: BoundedString::new("busy").expect("valid msg"),
                                project_root: None,
                                sessions: Some(u32::try_from(attempt).expect("attempt fits u32")),
                                cap: Some(64),
                            })
                        } else if left > Duration::from_millis(600) {
                            tokio::time::sleep(left - Duration::from_millis(600)).await;
                            HandshakeReply::reject(Reject {
                                code: RejectCode::Busy,
                                message: BoundedString::new("busy").expect("valid msg"),
                                project_root: None,
                                sessions: Some(u32::try_from(attempt).expect("attempt fits u32")),
                                cap: Some(64),
                            })
                        } else {
                            tokio::time::sleep(Duration::from_millis(1000)).await;
                            serve_one_task = true;
                            HandshakeReply::welcome(welcome_v3(&hello))
                        }
                    }
                    SocketMode::InFlightBusyPastExpiry => {
                        if left > Duration::from_millis(2100) {
                            tokio::time::sleep(Duration::from_millis(1400)).await;
                            HandshakeReply::reject(Reject {
                                code: RejectCode::Busy,
                                message: BoundedString::new("busy").expect("valid msg"),
                                project_root: None,
                                sessions: Some(u32::try_from(attempt).expect("attempt fits u32")),
                                cap: Some(64),
                            })
                        } else if left > Duration::from_millis(600) {
                            tokio::time::sleep(left - Duration::from_millis(600)).await;
                            HandshakeReply::reject(Reject {
                                code: RejectCode::Busy,
                                message: BoundedString::new("busy").expect("valid msg"),
                                project_root: None,
                                sessions: Some(u32::try_from(attempt).expect("attempt fits u32")),
                                cap: Some(64),
                            })
                        } else if left > Duration::ZERO {
                            tokio::time::sleep(Duration::from_millis(1000)).await;
                            HandshakeReply::reject(Reject {
                                code: RejectCode::Busy,
                                message: BoundedString::new("busy").expect("valid msg"),
                                project_root: None,
                                sessions: Some(u32::try_from(attempt).expect("attempt fits u32")),
                                cap: Some(64),
                            })
                        } else {
                            HandshakeReply::welcome(welcome_v3(&hello))
                        }
                    }
                };
                let _ = write_frame(&mut write, &reply, MAX_HANDSHAKE_BYTES).await;
                if serve_one_task {
                    if let Ok(Some(line)) = read.read_line(MAX_FRAME_BYTES).await {
                        let req = RequestFrame3::decode(&line).expect("decode socket request");
                        assert_eq!(req.req.name(), "task.get");
                        let body = Versioned {
                            entity: sample_task("tsk_after_busy_socket"),
                            revision: rev(1),
                        };
                        let _ = write_frame(
                            &mut write,
                            &ok_applied(req.id, &body, 61),
                            MAX_FRAME_BYTES,
                        )
                        .await;
                    }
                    break;
                }
            }
        });

        let result = OrdinarySession::connect(&config).await;
        let elapsed = started.elapsed();
        let recorded_starts = starts.lock().expect("lock socket starts").clone();
        (result, recorded_starts, elapsed, dir, server)
    }

    // A. Perpetual Busy through OrdinarySession::connect: every dial < BUSY_WAIT, returns last Busy.
    {
        let (result, starts, elapsed, dir, server) =
            run_socket_case(SocketMode::PerpetualBusy).await;
        server.abort();
        let _ = server.await;
        let err = result.err().expect("perpetual busy on connect must fail");
        assert!(
            starts.len() >= 2,
            "expected retries before cutoff: {starts:?} (err={err:?})"
        );
        assert_eq!(starts[0], Duration::ZERO);
        for (idx, &at) in starts.iter().enumerate() {
            assert!(
                at < BUSY_WAIT,
                "connect dial {} started at {at:?} >= BUSY_WAIT ({BUSY_WAIT:?})",
                idx + 1
            );
        }
        assert!(
            matches!(
                err,
                ClientError::Connection(NoDaemon::Busy { sessions, .. })
                    if usize::try_from(sessions).expect("sessions fits usize") == starts.len()
            ),
            "expected last Busy (sessions={}), got {err:?}",
            starts.len()
        );
        assert_eq!(err.exit_code(), 7);
        assert_eq!(elapsed, BUSY_WAIT);
        drop(dir);
    }

    // B. Backoff landing at exact BUSY_WAIT through OrdinarySession::connect must not dial Welcome.
    {
        let (result, starts, elapsed, dir, server) =
            run_socket_case(SocketMode::WelcomeAtEquality).await;
        server.abort();
        let _ = server.await;
        let err = result
            .err()
            .expect("connect must not dial a late Welcome at exact BUSY_WAIT");
        assert!(
            starts.len() >= 2,
            "expected prior dials before equality: {starts:?}"
        );
        assert_eq!(starts[0], Duration::ZERO);
        for (idx, &at) in starts.iter().enumerate() {
            assert!(
                at < BUSY_WAIT,
                "connect dial {} started at {at:?} >= BUSY_WAIT ({BUSY_WAIT:?})",
                idx + 1
            );
        }
        assert!(
            matches!(
                err,
                ClientError::Connection(NoDaemon::Busy { sessions, .. })
                    if usize::try_from(sessions).expect("sessions fits usize") == starts.len()
            ),
            "expected last Busy (sessions={}), got {err:?}",
            starts.len()
        );
        assert_eq!(err.exit_code(), 7);
        assert_eq!(elapsed, BUSY_WAIT);
        drop(dir);
    }

    // C. Retry started strictly before BUSY_WAIT through OrdinarySession::connect completes
    // its in-flight handshake past expiry and serves a normal call without post-submit retries.
    {
        let (result, starts, elapsed, dir, server) =
            run_socket_case(SocketMode::InFlightSuccessPastExpiry).await;
        let mut session =
            result.expect("in-flight handshake on connect must succeed past BUSY_WAIT");
        assert!(
            starts.len() >= 2,
            "expected retries before success: {starts:?}"
        );
        assert_eq!(starts[0], Duration::ZERO);
        for (idx, &at) in starts.iter().enumerate() {
            assert!(
                at < BUSY_WAIT,
                "connect dial {} started at {at:?} >= BUSY_WAIT ({BUSY_WAIT:?})",
                idx + 1
            );
        }
        assert!(
            elapsed > BUSY_WAIT,
            "in-flight connect handshake must finish past BUSY_WAIT, got {elapsed:?}"
        );
        let task = session
            .task_get(args::TaskGetArgs {
                id: id("tsk_after_busy_socket"),
            })
            .await
            .expect("call succeeds on socket session established past BUSY_WAIT");
        assert_eq!(task.entity.id, "tsk_after_busy_socket");
        drop(session);
        server.await.expect("socket server finishes");
        drop(dir);
    }

    // D. Retry started strictly before BUSY_WAIT through OrdinarySession::connect that finishes
    // past expiry with Busy returns that last Busy without dialing again.
    {
        let (result, starts, elapsed, dir, server) =
            run_socket_case(SocketMode::InFlightBusyPastExpiry).await;
        server.abort();
        let _ = server.await;
        let err = result
            .err()
            .expect("in-flight Busy finishing past expiry on connect must fail without retrying");
        assert!(
            starts.len() >= 2,
            "expected retries before in-flight expiry: {starts:?}"
        );
        assert_eq!(starts[0], Duration::ZERO);
        for (idx, &at) in starts.iter().enumerate() {
            assert!(
                at < BUSY_WAIT,
                "connect dial {} started at {at:?} >= BUSY_WAIT ({BUSY_WAIT:?})",
                idx + 1
            );
        }
        assert!(
            elapsed > BUSY_WAIT,
            "in-flight Busy on connect must finish past BUSY_WAIT, got {elapsed:?}"
        );
        assert!(
            matches!(
                err,
                ClientError::Connection(NoDaemon::Busy { sessions, .. })
                    if usize::try_from(sessions).expect("sessions fits usize") == starts.len()
            ),
            "expected last Busy (sessions={}), got {err:?}",
            starts.len()
        );
        assert_eq!(err.exit_code(), 7);
        drop(dir);
    }
}

#[test]
fn config_value_preserves_null_and_distinguishes_an_absent_member() {
    for (raw, expected_value, expected_revision) in [
        (
            r#"{"key":"agents.max_concurrent","value":null,"revision":2}"#,
            Some(Value::Null),
            Some(rev(2)),
        ),
        (r#"{"key":"agents.max_concurrent"}"#, None, None),
        (
            r#"{"key":"agents.max_concurrent","value":6,"revision":3}"#,
            Some(json!(6)),
            Some(rev(3)),
        ),
        (
            r#"{"key":"agents.max_concurrent","value":{"nested":[null,false]}}"#,
            Some(json!({"nested": [null, false]})),
            None,
        ),
    ] {
        let reply = ConfigValue3::decode_strict(raw).expect("decode config reply");
        assert_eq!(reply.key, "agents.max_concurrent");
        assert_eq!(reply.value, expected_value, "{raw}");
        assert_eq!(reply.revision, expected_revision, "{raw}");
    }
}

#[test]
fn strict_reply_rejects_malformed_shapes_across_all_v3_response_types() {
    // AgentView3: unknown field, null effective_config, positional array, missing agent revision.
    let agent_json = serde_json::to_string(&Versioned {
        entity: sample_agent("agt_1"),
        revision: rev(2),
    })
    .expect("serialize agent");
    for bad in [
        format!(r#"{{"agent":{agent_json},"extra":1}}"#),
        format!(r#"{{"agent":{agent_json},"effective_config":null}}"#),
        format!(r#"{{"agent":{agent_json},"effective_config":["eco","project"]}}"#),
        format!(r#"[{agent_json},null]"#),
    ] {
        assert!(
            AgentView3::decode_strict(&bad).is_err(),
            "AgentView3 must reject {bad}"
        );
    }

    // AuthoredAgent3: unknown field, positional diagnostic array, positional root array.
    for bad in [
        format!(r#"{{"agent":{agent_json},"diagnostics":[],"extra":true}}"#),
        format!(r#"{{"agent":{agent_json},"diagnostics":[["a","n","m"]]}}"#),
        format!(r#"[{agent_json},[]]"#),
    ] {
        assert!(
            AuthoredAgent3::decode_strict(&bad).is_err(),
            "AuthoredAgent3 must reject {bad}"
        );
    }

    // GoalView3: unknown field, positional array, unversioned task in tasks.
    let goal_json = serde_json::to_string(&Versioned {
        entity: sample_goal("goal_1"),
        revision: rev(1),
    })
    .expect("serialize goal");
    let plain_task = serde_json::to_string(&sample_task("tsk_1")).expect("serialize task");
    for bad in [
        format!(r#"{{"goal":{goal_json},"tasks":[],"extra":1}}"#),
        format!(r#"{{"goal":{goal_json},"tasks":[{plain_task}]}}"#),
        format!(r#"[{goal_json},[],null]"#),
    ] {
        assert!(
            GoalView3::decode_strict(&bad).is_err(),
            "GoalView3 must reject {bad}"
        );
    }

    // ConfigValue3: unknown field, null revision, zero revision, positional array, duplicate key.
    for bad in [
        r#"{"key":"project.name","extra":1}"#,
        r#"{"key":"project.name","revision":null}"#,
        r#"{"key":"project.name","revision":0}"#,
        r#"["project.name","x",1]"#,
        r#"{"key":"a","key":"b"}"#,
        r#"{"key":"a","value":null,"value":6}"#,
        r#"{"key":"a","value":{"nested":null,"nested":6}}"#,
    ] {
        assert!(
            ConfigValue3::decode_strict(bad).is_err(),
            "ConfigValue3 must reject {bad}"
        );
    }

    // DefinitionDocument3: unknown field, object-form enum, positional array.
    for bad in [
        r#"{"document":"{}","digest":"d","agent_limit_source":"default","extra":1}"#,
        r#"{"document":"{}","digest":"d","agent_limit_source":{"default":null}}"#,
        r#"["{}","d","default"]"#,
    ] {
        assert!(
            DefinitionDocument3::decode_strict(bad).is_err(),
            "DefinitionDocument3 must reject {bad}"
        );
    }

    // LaunchContext3: missing max_concurrent, unknown field, positional notifications, object-form palette.
    let valid_launch = json!({
        "project_name": "p",
        "version": "1.0.0",
        "default_adapter": "shell",
        "palette": "amber",
        "activity_filter": "all",
        "notifications": {"toast": true, "bell": false},
        "max_concurrent": null,
        "max_concurrent_default": true,
        "dispatch_on": false,
        "prompt_mode": "eco",
        "startup_warnings": []
    });
    assert!(LaunchContext3::decode_strict(&valid_launch.to_string()).is_ok());
    let mut missing_cap = valid_launch.clone();
    missing_cap
        .as_object_mut()
        .expect("object")
        .remove("max_concurrent");
    let mut extra_launch = valid_launch.clone();
    extra_launch["extra"] = json!(1);
    let mut array_notif = valid_launch.clone();
    array_notif["notifications"] = json!([true, false]);
    let mut obj_palette = valid_launch;
    obj_palette["palette"] = json!({"amber": null});
    for bad in [
        missing_cap.to_string(),
        extra_launch.to_string(),
        array_notif.to_string(),
        obj_palette.to_string(),
        r#"["p","1","shell","amber","all",[true,false],null,true,false,"eco",[]]"#.into(),
    ] {
        assert!(
            LaunchContext3::decode_strict(&bad).is_err(),
            "LaunchContext3 must reject {bad}"
        );
    }

    // DoctorReport3: null health, unknown field, object-form check status, positional check.
    for bad in [
        r#"{"checks":[],"adapters_ready":0,"adapters_total":0,"health":null}"#,
        r#"{"checks":[],"adapters_ready":0,"adapters_total":0,"extra":1}"#,
        r#"{"checks":[{"name":"a","status":{"ok":null}}],"adapters_ready":0,"adapters_total":0}"#,
        r#"{"checks":[["a","ok",null]],"adapters_ready":0,"adapters_total":0}"#,
        r#"[[],0,0]"#,
    ] {
        assert!(
            DoctorReport3::decode_strict(bad).is_err(),
            "DoctorReport3 must reject {bad}"
        );
    }

    // Option<String> and Option<Versioned<Run>> reject non-matching shapes.
    assert!(Option::<String>::decode_strict("123").is_err());
    assert!(Option::<String>::decode_strict("{}").is_err());
    assert!(Option::<Versioned<Run>>::decode_strict("[]").is_err());
    assert!(Option::<Versioned<Run>>::decode_strict("\"run_1\"").is_err());
}

#[tokio::test]
async fn unkeyed_mutation_rejects_replayed_flag_and_poisons_session() {
    let (_dir, mut session, peer) = open_session(async |mut read, mut write| {
        let req = recv_v3(&mut read).await;
        assert_eq!(req.req.name(), "agent.stop");
        let line = format!(
            "{{\"id\":{},\"ok\":null,\"commit_seq\":91,\"replayed\":true}}\n",
            req.id.0.get()
        );
        write.write_all(line.as_bytes()).await.expect("write line");
        write.flush().await.expect("flush line");
        let next = read.read_line(MAX_FRAME_BYTES).await.expect("read eof");
        assert!(next.is_none(), "no follow-up frame may be written");
    })
    .await;

    let err = session
        .agent_stop(args::AgentStopArgs { id: id("agt_1") })
        .await
        .expect_err("replayed flag on unkeyed mutation must fail closed");
    assert_unknown(&err);
    assert!(session.is_poisoned());
    assert_eq!(session.last_commit_seq(), None);
    drop(session);
    peer.await.expect("peer finishes");
}

// ── 7. Lost caller (dropped in-flight future) poisons session ──────────────

#[tokio::test]
async fn dropped_in_flight_call_poisons_session_and_prevents_follow_up() {
    for kind in ["read", "keyed_mutation", "daemon_status"] {
        let (saw_req_tx, saw_req_rx) = oneshot::channel();
        let (send_late_tx, send_late_rx) = oneshot::channel();
        let extra_frames = Arc::new(AtomicUsize::new(0));
        let extra_peer = Arc::clone(&extra_frames);

        let (_dir, mut session, peer) = open_session(async move |mut read, mut write| {
            let req = recv_v3(&mut read).await;
            let _ = saw_req_tx.send(());
            let _ = send_late_rx.await;
            // Deliver a valid late reply after the caller dropped its future.
            match kind {
                "read" | "keyed_mutation" => {
                    let body = Versioned {
                        entity: sample_task("tsk_late"),
                        revision: rev(3),
                    };
                    let _ =
                        write_frame(&mut write, &ok_applied(req.id, &body, 70), MAX_FRAME_BYTES)
                            .await;
                }
                _ => {
                    let body = sample_daemon_status_json(false, true);
                    let _ =
                        write_frame(&mut write, &ok_applied(req.id, &body, 70), MAX_FRAME_BYTES)
                            .await;
                }
            }
            if let Ok(Some(_)) = read.read_line(MAX_FRAME_BYTES).await {
                extra_peer.fetch_add(1, Ordering::SeqCst);
            }
        })
        .await;

        // Cancel the in-flight call as soon as the peer has received the request frame.
        match kind {
            "read" => {
                let mut fut =
                    std::pin::pin!(session.task_get(args::TaskGetArgs { id: id("tsk_late") }));
                tokio::select! {
                    _ = &mut fut => panic!("read completed before cancel"),
                    _ = saw_req_rx => {}
                }
            }
            "keyed_mutation" => {
                let mut fut = std::pin::pin!(session.task_assign(
                    args::TaskAssignArgs {
                        id: id("tsk_late"),
                        agent_id: id("agt_1"),
                    },
                    fixture_key("lost-caller"),
                    Some(rev(2)),
                ));
                tokio::select! {
                    _ = &mut fut => panic!("mutation completed before cancel"),
                    _ = saw_req_rx => {}
                }
            }
            _ => {
                let mut fut = std::pin::pin!(session.daemon_status());
                tokio::select! {
                    _ = &mut fut => panic!("status completed before cancel"),
                    _ = saw_req_rx => {}
                }
            }
        }

        // Release the late valid reply from the peer.
        let _ = send_late_tx.send(());
        tokio::task::yield_now().await;

        assert!(session.is_poisoned(), "{kind}: dropped call must poison");
        assert_eq!(session.last_commit_seq(), None);

        // Any follow-up call fails closed with zero wire writes.
        let err = session
            .task_get(args::TaskGetArgs {
                id: id("tsk_after_drop"),
            })
            .await
            .expect_err("poisoned session must fail closed");
        assert_unknown(&err);

        drop(session);
        peer.await.expect("peer finishes");
        assert_eq!(
            extra_frames.load(Ordering::SeqCst),
            0,
            "{kind}: no follow-up frame may be written"
        );
    }
}

// ── 8. Send-ability for spawned frontend tasks ─────────────────────────────

#[test]
fn ordinary_session_futures_are_send() {
    fn assert_send<F: Future + Send>(future: F) -> F {
        future
    }

    async fn check(config: &ClientConfig, session: &mut OrdinarySession) {
        let _ = assert_send(OrdinarySession::connect(config)).await;
        let _ = assert_send(session.daemon_status()).await;
        let _ = assert_send(session.task_get(args::TaskGetArgs { id: id("tsk_1") })).await;
        let _ = assert_send(session.task_assign(
            args::TaskAssignArgs {
                id: id("tsk_1"),
                agent_id: id("agt_1"),
            },
            fixture_key("send-check"),
            Some(rev(1)),
        ))
        .await;
        let _ = assert_send(session.agent_stop(args::AgentStopArgs { id: id("agt_1") })).await;
    }

    let _ = check;
}
