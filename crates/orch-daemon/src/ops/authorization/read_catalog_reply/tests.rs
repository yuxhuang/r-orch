use super::*;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use orch_core::store::{Caller, Principal, leases::Lease};
use orch_proto::error::{ErrorCode, Execution};
use orch_proto::frame::MAX_FRAME_BYTES;
use orch_proto::handshake::{Caller as SessionCaller, CallerKind, Session, SessionMode};
use orch_proto::ops::results::{AgentShopTemplate, OrgTemplate, UpdateInfo};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const OPERATIONS: [&str; 4] = [
    "catalog.agents",
    "catalog.templates",
    "org.list",
    "update.check",
];
const ID: u64 = u64::MAX;
const SEQ: u64 = u64::MAX - 1;

fn request(op: &str) -> RequestFrame3 {
    RequestFrame3::parse(&json!({"id": ID, "req": {"op": op, "args": {}}}).to_string()).unwrap()
}

fn connection(kind: CallerKind) -> OpContext {
    OpContext::new(Session {
        caller: SessionCaller {
            kind,
            agent_id: None,
            pid: None,
        },
        mode: SessionMode::ReadOnly,
    })
}

fn binding(connection: &OpContext, principal: Principal, lease: Option<Lease>) -> Authenticated {
    Authenticated {
        session_id: connection.session_id,
        caller: Caller {
            project: "invented-project".into(),
            principal,
        },
        lease,
    }
}

fn owner() -> Principal {
    Principal::Owner {
        identity: "invented-owner".into(),
    }
}

fn one_frame(reply: &ReadReply) -> Value {
    let lines: Vec<_> = reply.lines().collect();
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].last(), Some(&b'\n'));
    assert!(lines[0].len() - 1 <= MAX_FRAME_BYTES);
    let frame: Value = serde_json::from_slice(&lines[0]).unwrap();
    assert_eq!(frame["id"], ID);
    assert_eq!(frame["commit_seq"], SEQ);
    frame["ok"].clone()
}

#[tokio::test]
async fn each_build_embedded_read_preserves_the_legacy_shape_in_one_frame() {
    let connection = connection(CallerKind::Cli);
    let authenticated = binding(&connection, owner(), None);
    let served = Served {
        project: &authenticated.caller.project,
        lease: None,
        now_ms: 1,
    };
    let mut results = Vec::new();
    for op in OPERATIONS {
        let frame = request(op);
        let first = read(&served, &connection, Some(&authenticated), &frame, SEQ)
            .await
            .unwrap();
        let later = Served {
            now_ms: 1000,
            ..served
        };
        let second = read(&later, &connection, Some(&authenticated), &frame, SEQ)
            .await
            .unwrap();
        assert_eq!(one_frame(&first), one_frame(&second));
        results.push(one_frame(&first));
    }

    let agents: Vec<AgentShopTemplate> = serde_json::from_value(results[0].clone()).unwrap();
    assert_eq!(agents, agent_catalog());
    assert_eq!(agents.len(), orch_domain::AGENT_SHOP_TEMPLATES.len());
    assert_eq!(results[1], results[2]);
    let orgs: Vec<OrgTemplate> = serde_json::from_value(results[2].clone()).unwrap();
    assert_eq!(orgs, org_catalog().await.unwrap());
    assert_eq!(orgs.len(), orch_domain::ORG_TEMPLATES.len() + 1);
    let builtin = orgs.last().unwrap();
    assert_eq!(builtin.key, "a-team");
    assert!(builtin.lead_index < builtin.agents.len() as u64);
    let update: UpdateInfo = serde_json::from_value(results[3].clone()).unwrap();
    assert_eq!(update, update_info());
    assert_eq!(update.current_version, orch_proto::BINARY_VERSION);
}

#[tokio::test]
async fn all_embedded_reads_refuse_workers_wrong_projects_and_mcp_sessions() {
    let cli = connection(CallerKind::Cli);
    let mcp = connection(CallerKind::Mcp);
    let worker = binding(
        &cli,
        Principal::Worker {
            identity: "invented-worker".into(),
        },
        None,
    );
    let cli_owner = binding(&cli, owner(), None);
    let mcp_owner = binding(&mcp, owner(), None);
    let served = Served {
        project: &cli_owner.caller.project,
        lease: None,
        now_ms: 1,
    };
    let other_project = Served {
        project: "other-project",
        ..served
    };
    for op in OPERATIONS {
        for (facts, conn, auth) in [
            (&served, &cli, Some(&worker)),
            (&other_project, &cli, Some(&cli_owner)),
            (&served, &mcp, Some(&mcp_owner)),
            (&served, &mcp, Some(&cli_owner)),
            (&served, &cli, None),
        ] {
            let error = read(facts, conn, auth, &request(op), SEQ)
                .await
                .unwrap_err();
            assert_eq!(error.code, ErrorCode::NotPermitted);
            assert_eq!(error.execution, Execution::NotExecuted);
        }
    }
}

#[tokio::test]
async fn a_task_can_read_through_lease_expiry_equality_and_is_refused_after_it() {
    let connection = connection(CallerKind::Agent);
    let lease = Lease {
        task: "invented-task".into(),
        agent: "invented-agent".into(),
        run: "invented-run".into(),
        lineage: "invented-lineage".into(),
        epoch: 2,
        expires_at: 100,
    };
    let task = Principal::Task {
        identity: "invented-task-owner".into(),
        task: lease.task.clone(),
        run: lease.run.clone(),
        lineage: lease.lineage.clone(),
        epoch: lease.epoch,
    };
    let authenticated = binding(&connection, task, Some(lease.clone()));
    let superseding = Lease {
        epoch: lease.epoch + 1,
        ..lease.clone()
    };
    for op in OPERATIONS {
        let frame = request(op);
        for (current, now_ms, allowed) in [
            (Some(&lease), lease.expires_at - 1, true),
            (Some(&lease), lease.expires_at, true),
            (Some(&lease), lease.expires_at + 1, false),
            (Some(&superseding), lease.expires_at - 1, false),
            (None, lease.expires_at - 1, false),
        ] {
            let served = Served {
                project: &authenticated.caller.project,
                lease: current,
                now_ms,
            };
            let result = read(&served, &connection, Some(&authenticated), &frame, SEQ).await;
            if allowed {
                one_frame(&result.unwrap());
            } else {
                let error = result.unwrap_err();
                assert_eq!(error.code, ErrorCode::NotPermitted);
                assert_eq!(error.execution, Execution::NotExecuted);
            }
        }
    }
}

#[test]
fn embedded_reply_framing_counts_the_encoded_result_and_envelope_at_the_edge() {
    let frame = request("update.check");
    let mut result = UpdateInfo {
        current_version: "test".into(),
        instructions: "\n\"é".into(),
    };
    let empty_padding = reply(&frame, SEQ, &result)
        .unwrap()
        .lines()
        .next()
        .unwrap()
        .len()
        - 1;
    let padding = MAX_FRAME_BYTES - empty_padding;

    for len in [padding - 1, padding, padding + 1] {
        result.instructions = format!("\n\"é{}", "a".repeat(len));
        let reply = reply(&frame, SEQ, &result).unwrap();
        if len <= padding {
            assert_eq!(reply.lines().next().unwrap().len() - 1, empty_padding + len);
            assert_eq!(one_frame(&reply), json!(&result));
            continue;
        }

        let mut lines = reply.lines().peekable();
        let mut bytes = Vec::new();
        let mut part_index = 0;
        while let Some(line) = lines.next() {
            assert_eq!(line.last(), Some(&b'\n'));
            assert!(line.len() - 1 <= MAX_FRAME_BYTES);
            let value: Value = serde_json::from_slice(&line).unwrap();
            assert_eq!(value["id"], ID);
            if lines.peek().is_some() {
                assert_eq!(value["part"]["n"], part_index);
                assert_eq!(value["part"]["kind"], "result_chunk");
                bytes.extend(
                    STANDARD
                        .decode(value["part"]["data"].as_str().unwrap())
                        .unwrap(),
                );
                part_index += 1;
            } else {
                assert!(part_index > 0);
                assert_eq!(value["commit_seq"], SEQ);
                assert_eq!(
                    value["ok"],
                    json!({
                        "streamed": true,
                        "encoding": "json_utf8",
                        "bytes": bytes.len(),
                        "sha256": format!("{:x}", Sha256::digest(&bytes)),
                    })
                );
            }
        }
        assert_eq!(bytes, serde_json::to_vec(&result).unwrap());
    }
}
