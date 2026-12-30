//! The order of one attached change's refusals against its durable request key.
use orch_core::store::{Lane, Principal, WriteWork};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::ids::NanoIdGenerator;
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_proto::handshake::CallerKind;
use orch_proto::path::WirePath;
use orch_proto::v3::request::RequestFrame3;
use serde_json::json;

use super::*;

const PROJECT: &str = "synthetic";
const ROOMY: FilesystemSpace = FilesystemSpace {
    available_bytes: 1 << 40,
    total_bytes: 1 << 40,
};

fn owner() -> Caller {
    Caller {
        project: PROJECT.into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

fn create(key: &str, paths: &[PathBuf]) -> RequestFrame3 {
    let attachments: Vec<_> = paths
        .iter()
        .map(|path| WirePath::new(path).expect("a path the wire accepts"))
        .collect();
    let frame = json!({
        "id": 1, "key": format!("synthetic-{key}"),
        "req": {"op": "task.create", "args": {"title": "invented", "attachments": attachments}},
    });
    RequestFrame3::parse(&frame.to_string()).expect("wire-valid attachment request")
}

fn admitted(request: &RequestFrame3) -> AdmittedChange {
    AdmittedChange {
        peer_paths: None,
        caller: owner(),
        request: request.clone(),
        now_ms: 0,
        cancelled: Arc::default(),
        session: 1,
        client: CallerKind::Cli,
    }
}

async fn write(
    storage: &SqliteStorage,
    caller: Caller,
    work: WriteWork,
) -> Result<WriteAttempt, NativeReadError> {
    let mut retained = storage.retained_write(caller, Lane::Entities, None);
    retained.attempt(work).await.map_err(NativeReadError::Store)
}

/// Run the handler with every seam that would touch a source made to panic.
async fn attach(
    storage: &SqliteStorage,
    scratch: &Staging,
    request: &RequestFrame3,
) -> Result<Option<Executed>, ErrorBody> {
    admitted(request)
        .run_attached_task(
            &Arc::new(StagingChanges::default()),
            scratch,
            Arc::new(NanoIdGenerator),
            async |_| Ok(ROOMY),
            |caller, names, work| {
                let mut retained = storage.retained_write(caller, Lane::Entities, None);
                async move {
                    retained
                        .check_attachment_names(names, work)
                        .await
                        .map_err(NativeReadError::Store)
                }
            },
            |_, _| async { unreachable!("no staged ticket is published") },
            |_, _, _| async { unreachable!("no ordinary source is opened") },
            |_, _, _, _| async { unreachable!("nothing is written") },
        )
        .await
}

#[tokio::test]
async fn a_recorded_key_is_decided_before_the_sources_are_classified() {
    let temp = tempfile::tempdir().expect("a new invented project");
    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    };
    let data =
        Arc::new(DataDir::acquire(&temp.path().join("data"), &holder).expect("hold invented data"));
    let scratch = Staging::recover(&data).expect("prepare invented scratch");
    let (ticket_root, transfer_root) = scratch.namespaces().expect("scratch namespaces");
    let storage = SqliteStorage::open(data, StorageOptions::default()).expect("open storage");

    let ordinary = temp.path().join("invented.txt");
    let invalid = [
        ("relative", vec![PathBuf::from("invented.txt")]),
        (
            "mixed",
            vec![ordinary.clone(), ticket_root.join("invented.png")],
        ),
        ("transfer", vec![transfer_root.join("invented.png")]),
    ];
    for (case, attachments) in invalid {
        // Record the key for a valid body.
        let key = format!("recorded-{case}");
        let original = create(&key, std::slice::from_ref(&ordinary));
        let recorded = admitted(&original)
            .run(
                |caller, work| write(&storage, caller, work),
                |_| Ok("null".to_owned()),
            )
            .await;
        assert!(matches!(recorded, Ok(Executed::Applied(_))), "{case}");

        let changed = attach(&storage, &scratch, &create(&key, &attachments))
            .await
            .expect_err("a changed body under a recorded key is refused");
        assert_eq!(changed.code, ErrorCode::Conflict, "{case}: {changed:?}");
        assert_eq!(changed.execution, Execution::NotExecuted, "{case}");

        let fresh = attach(
            &storage,
            &scratch,
            &create(&format!("fresh-{case}"), &attachments),
        )
        .await
        .expect_err("new work with these sources is refused");
        assert_eq!(fresh.code, ErrorCode::InvalidArguments, "{case}: {fresh:?}");
        assert_eq!(fresh.execution, Execution::NotExecuted, "{case}");

        // A recorded result answers even where its sources would no longer pass.
        let kept = create(&format!("kept-{case}"), &attachments);
        let recorded = admitted(&kept)
            .run(
                |caller, work| write(&storage, caller, work),
                |_| Ok("null".to_owned()),
            )
            .await;
        assert!(matches!(recorded, Ok(Executed::Applied(_))), "{case}");
        let replayed = attach(&storage, &scratch, &kept).await;
        assert!(
            matches!(replayed, Ok(Some(Executed::Replayed(_)))),
            "{case}: {replayed:?}"
        );
    }
    storage.close().await.expect("close invented storage");
}
