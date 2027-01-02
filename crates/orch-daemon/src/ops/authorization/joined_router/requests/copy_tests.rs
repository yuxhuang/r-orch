use super::super::tests::{Refusing, daemon_over, owner_of, terminal};
use super::*;
use crate::ops::authorization::tests::{session, task, worker};
use crate::session::joined::Requests as _;
use orch_core::store::StoreError;
use orch_infra::sqlite::{ExportBackup, ExportReport};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::v3::db_export::{BackupState, DbExportResult, Publication};

const PROJECT: &str = "invented-copy-project";
const BACKUP: &[u8] = br#"{"id":41,"req":{"op":"db.backup","args":{}}}"#;
const EXPORT: &[u8] =
    br#"{"id":42,"req":{"op":"db.export","args":{"to":"/invented/archive.tar"}}}"#;

fn typed(line: &[u8]) -> DbFrame {
    DbFrame::decode(line)
        .expect("fixture names a database operation")
        .expect("typed copy frame")
}

fn connection(kind: CallerKind, mode: SessionMode) -> OpContext {
    joined::open(
        session(kind, mode).session,
        Peer {
            uid: None,
            pid: None,
        },
    )
    .0
}

#[tokio::test]
async fn copy_routes_refuse_other_sessions_before_the_supplier() {
    let runtime = Arc::new(Refusing::default());
    let owner = owner_of(PROJECT);
    for (kind, mode, caller) in [
        (CallerKind::Agent, SessionMode::Normal, owner.clone()),
        (CallerKind::Web, SessionMode::Normal, owner.clone()),
        (
            CallerKind::Mcp,
            SessionMode::AllowDestructive,
            owner.clone(),
        ),
        (CallerKind::Tui, SessionMode::Normal, owner.clone()),
        (CallerKind::Cli, SessionMode::ReadOnly, owner.clone()),
        (CallerKind::Cli, SessionMode::Normal, worker()),
        (CallerKind::Cli, SessionMode::Normal, task()),
        (CallerKind::Cli, SessionMode::Normal, owner_of("elsewhere")),
    ] {
        // Keep peer/worker and task denials independent of the project check.
        let caller = match caller.principal {
            orch_core::store::Principal::Owner { .. } => caller,
            _ => Caller {
                project: PROJECT.into(),
                ..caller
            },
        };
        let daemon = daemon_over(PROJECT, caller, &runtime);
        let base = connection(kind, mode);
        let mut requests = bind(&base, &daemon).expect("bind the connection record");
        for line in [BACKUP, EXPORT] {
            let answer = terminal(requests.accept_db(typed(line)).await);
            assert_eq!(answer["err"]["code"], "not_permitted", "{answer}");
            assert_eq!(answer["err"]["execution"], "not_executed", "{answer}");
        }
    }
    assert!(runtime.calls().is_empty());
}

#[tokio::test]
async fn copy_routes_distinguish_a_lost_reply_from_a_sealed_runtime() {
    for (runtime, code, execution) in [
        (Refusing::default(), "shutting_down", "not_executed"),
        (
            Refusing::failing(|| NativeReadError::Store(StoreError::Unrepresentable)),
            "general",
            "unknown",
        ),
    ] {
        let runtime = Arc::new(runtime);
        let daemon = daemon_over(PROJECT, owner_of(PROJECT), &runtime);
        let base = connection(CallerKind::Cli, SessionMode::Normal);
        let mut requests = bind(&base, &daemon).expect("bind the connection record");
        for line in [BACKUP, EXPORT] {
            let frame = typed(line);
            let id = frame.id();
            let answer = requests.accept_db(frame).await;
            assert!(matches!(answer, Answer::Change(_)));
            let answer = terminal(answer);
            assert_eq!(answer["id"], id.0.get(), "{answer}");
            assert_eq!(answer["err"]["code"], code, "{answer}");
            assert_eq!(answer["err"]["execution"], execution, "{answer}");
        }
        assert_eq!(runtime.calls(), ["back_up", "export_archive"]);
    }
}

#[tokio::test]
async fn export_route_preserves_all_three_publication_and_backup_pairs() {
    let runtime = Arc::new(Refusing::default());
    let daemon = daemon_over(PROJECT, owner_of(PROJECT), &runtime);
    let base = connection(CallerKind::Cli, SessionMode::AllowDestructive);
    let mut requests = bind(&base, &daemon).expect("bind the connection record");
    for (backup, publication, state) in [
        (
            ExportBackup::Removed,
            Publication::Durable,
            BackupState::Removed { name: () },
        ),
        (
            ExportBackup::CleanupFailed {
                name: "left-export".into(),
            },
            Publication::Durable,
            BackupState::CleanupFailed {
                name: "left-export".to_owned().try_into().expect("safe name"),
            },
        ),
        (
            ExportBackup::PublicationUnconfirmed {
                name: "kept-export".into(),
            },
            Publication::Unconfirmed,
            BackupState::Retained {
                name: "kept-export".to_owned().try_into().expect("safe name"),
            },
        ),
    ] {
        let digest = "12".repeat(32);
        *runtime.export_report.lock().expect("the fixture reply") = Some(ExportReport {
            bytes: 512,
            manifest_sha256: digest.parse().expect("synthetic digest"),
            backup,
        });
        let answer = requests.accept_db(typed(EXPORT)).await;
        assert!(matches!(answer, Answer::Change(_)));
        let answer = terminal(answer);
        assert_eq!(answer["id"], 42);
        assert!(answer.get("replayed").is_none());
        assert!(answer.get("result_truncated").is_none());
        let result: DbExportResult =
            serde_json::from_value(answer["ok"].clone()).expect("an exact export result");
        assert_eq!(
            (result.publication, result.backup, result.bytes),
            (publication, state, 512)
        );
        assert_eq!(
            serde_json::to_value(result.manifest_sha256).expect("digest encodes"),
            digest
        );
    }
    assert_eq!(runtime.calls(), ["export_archive"; 3]);
}
