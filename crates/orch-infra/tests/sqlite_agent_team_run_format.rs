//! R142 named public-port cases on the real SQLite adapter.
//! The vectors are shared with the reference backends in storage_conformance.
use orch_infra::{
    data_dir::{DataDir, Holder, LockKind},
    sqlite::{SqliteStorage, StorageOptions},
};
use std::sync::Arc;

#[path = "../../orch-engine/tests/storage_contract/v2_r142_public.rs"]
mod r142_public;

// Retain the directory lock and its synthetic files until the storage workers close.
struct Fixture {
    storage: SqliteStorage,
    _data: Arc<DataDir>,
    _root: tempfile::TempDir,
}
impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        orch_core::test_support::assert_hermetic(root.path());
        let data = Arc::new(
            DataDir::acquire(
                &root.path().join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .unwrap(),
        );
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        Self {
            storage,
            _data: data,
            _root: root,
        }
    }
}

#[tokio::test]
async fn runs_of_one_task_with_attempts_2_10_10_list_numerically_descending_with_binary_id_ties() {
    let fixture = Fixture::new();
    r142_public::runs_of_one_task_with_attempts_2_10_10_list_numerically_descending_with_binary_id_ties(
        &fixture.storage,
    ).await;
    fixture.storage.close().await.unwrap();
}

#[tokio::test]
async fn filters_pages_and_cursors_agree_with_the_reference_for_all_three_families() {
    let fixture = Fixture::new();
    r142_public::filters_pages_and_cursors_agree_with_the_reference_for_all_three_families(
        &fixture.storage,
    )
    .await;
    fixture.storage.close().await.unwrap();
}

#[tokio::test]
async fn source_run_file_and_native_codec_round_trip_identity_and_unsigned_tokens_after_reopen() {
    use orch_core::{storage::RunStore, store::*};
    use orch_infra::storage::{FileRunStore, Paths};
    use serde_json::{Value, json};
    let fixture = Fixture::new();
    let caller = || Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "owner".into(),
        },
    };
    let files = FileRunStore::new(Paths::new(fixture._root.path().join("source")));
    let mut originals = Vec::new();
    for (i, tokens) in [json!(null), json!({"input":0,"output":0,"reasoning":0,"cache_read":0,"cache_write":0,"total":0}),
        json!({"input":u64::MAX,"output":u64::MAX,"reasoning":u64::MAX,"cache_read":u64::MAX,"cache_write":u64::MAX,"total":u64::MAX})].into_iter().enumerate() {
        for identity in [None, Some(" Boot-é:東京 😀 \u{a0} ")] {
            let mut raw = json!({"id":format!("r{i}{}",identity.is_some() as u8),"task_id":"t","agent_id":"a","attempt":0,
                "status":"succeeded","started_at":"opaque","workspace_path":"synthetic","prompt":"p","pid":42});
            if !tokens.is_null() { raw["tokens"]=tokens.clone(); }
            if let Some(text)=identity { raw["process_start"]=json!(text); }
            let original: orch_domain::Run = serde_json::from_value(raw).unwrap();
            files.save(&original).await.unwrap();
            let from_file = files.get(&original.id).await.unwrap().unwrap();
            assert_eq!(from_file, original);
            fixture.storage.transaction(caller(), Lane::Entities, move |u| u.create(Entity::Run(Box::new(from_file)))).await.unwrap();
            originals.push(original);
        }
    }
    fixture.storage.close().await.unwrap();
    let reopened = SqliteStorage::open(fixture._data.clone(), StorageOptions::default()).unwrap();
    let conn = rusqlite::Connection::open_with_flags(
        fixture._root.path().join("data/orch.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    assert_eq!(
        conn.query_row("SELECT count(*) FROM runs", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        6
    );
    for original in originals {
        let snapshot = reopened.read(caller()).await.unwrap();
        let saved = snapshot
            .get(EntityKind::Run, &original.id)
            .await
            .unwrap()
            .unwrap();
        let Entity::Run(native) = saved.entity else {
            panic!("Run expected")
        };
        assert_eq!(*native, original);
        // The real file reader parses the native reader's typed output too.
        files.save(&native).await.unwrap();
        assert_eq!(
            files.get(&original.id).await.unwrap(),
            Some(original.clone())
        );
        let (local,total,unknown): (String,Option<i64>,bool) = conn.query_row(
            "SELECT local,tokens_total,tokens_input IS NULL AND tokens_output IS NULL AND tokens_reasoning IS NULL AND tokens_cache_read IS NULL AND tokens_cache_write IS NULL AND model IS NULL AND adapter_version IS NULL FROM runs WHERE id=?1",
            [&original.id],|r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
        assert!(unknown);
        assert_eq!(
            total,
            original.tokens.and_then(|v| i64::try_from(v.total).ok())
        );
        let local: Value = serde_json::from_str(&local).unwrap();
        assert_eq!(local["pid"], 42);
        assert_eq!(
            local.get("process_start").and_then(Value::as_str),
            original.process_start.as_deref()
        );
        let expected = native.as_ref().clone();
        let mut changed = expected.clone();
        changed.workspace_path = "updated".into();
        reopened
            .transaction(caller(), Lane::Entities, move |u| {
                u.update(Entity::Run(Box::new(changed)), saved.revision)
            })
            .await
            .unwrap();
    }
    reopened.close().await.unwrap();
}
