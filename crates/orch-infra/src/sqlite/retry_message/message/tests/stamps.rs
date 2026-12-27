use std::{fs, io, path::Path, sync::Arc};

use orch_core::store::{
    Caller, Entity, EntityKind, Lane, Principal, Revision, Storage, StorageExt,
    request_keys::{KeyCheck, RequestScope},
};
use orch_domain::{Message, MessageChannel, MessageStatus};
use rusqlite::{Connection, OpenFlags, params};
use serde_json::{Value, json};

use super::{Rig, caller, damage, message, rig};
use crate::blob::{BlobHash, DiskBlobStore, INLINE_TEXT_MAX_BYTES};
use crate::data_dir::confined::ConfinedDir;
use crate::sqlite::{
    ConnectionRole, DeletionExclusion, SqliteError, SqliteStorage, StorageOptions, Synchronous,
    migrations, open_connection, test_data,
};

type RawDetail = (String, i64, String);

fn raw(conn: &Connection, project: &str, id: &str) -> RawDetail {
    conn.query_row(
        "SELECT detail,detail_bytes,detail_sha256 FROM entity_details
         WHERE project_id=?1 AND family='message' AND key_form=0 AND entity_key=?2 AND format=1",
        params![project, id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )
    .expect("the synthetic message's inline detail is stored")
}

fn read_stamps(conn: &Connection, project: &str, id: &str) -> (Option<String>, Option<String>) {
    let (detail, bytes, hash) = raw(conn, project, id);
    assert_eq!(detail.len() as i64, bytes);
    assert_eq!(BlobHash::of(detail.as_bytes()).to_string(), hash);
    let json: Value = serde_json::from_str(&detail).expect("the detail is an object");
    let stamp = |name| {
        json.get(name)
            .map(|value| value.as_str().expect("a present stamp is text").to_owned())
    };
    (stamp("sent_by_run"), stamp("delivered_by_run"))
}

fn task(project: &str, run: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Task {
            identity: "synthetic-task".into(),
            task: "tsk_synthetic".into(),
            run: run.into(),
            epoch: 1,
            lineage: "synthetic".into(),
        },
    }
}

fn seed_run(conn: &Connection, project: &str, run: &str) {
    conn.execute(
        "INSERT INTO runs(project_id,id,task_id,agent_id,status,revision)
         VALUES(?1,?2,'tsk_synthetic','agt_runner','succeeded',1)",
        params![project, run],
    )
    .expect("seed a synthetic run in the named project");
}

fn create_from_task(rig: &mut Rig, who: &Caller, message: &Message) {
    let tx = rig.conn.transaction().expect("begin the send");
    super::Messages::new(&tx, who, &rig.blobs)
        .create(message, 7)
        .expect("the authenticated send succeeds");
    tx.commit().expect("commit the send");
}

#[test]
fn unstamped_message_v1_keeps_the_existing_bytes() {
    let mut rig = rig();
    let input = message("legacy");
    let expected = r#"{"id":"legacy","channel":"direct","from_agent_id":"agt_1","to_agent_id":"agt_2","subject":"subject","body":"body","created_at":"2026-11-20T10:00:00.000Z","status":"pending"}"#;
    let expected = (
        expected.to_owned(),
        expected.len() as i64,
        BlobHash::of(expected.as_bytes()).to_string(),
    );
    let original = rig.create("p", &input);
    assert_eq!(raw(&rig.conn, "p", "legacy"), expected);
    rig.conn
        .execute(
            "UPDATE entity_details SET detail=?1,detail_bytes=?2,detail_sha256=?3
         WHERE project_id='p' AND family='message' AND key_form=0 AND entity_key='legacy'",
            params![expected.0, expected.1, expected.2],
        )
        .expect("install the pre-stamp fixture bytes");
    assert_eq!(
        rig.get("p", "legacy").expect("read the old detail").entity,
        original.entity
    );
    rig.commit("p", |messages| {
        messages.update(&input, original.revision, 8)
    })
    .expect("re-encode the old detail");
    assert_eq!(raw(&rig.conn, "p", "legacy"), expected);
    assert_eq!(read_stamps(&rig.conn, "p", "legacy"), (None, None));
}

#[test]
fn task_stamps_follow_the_writer_and_owner_delivery_keeps_the_sender() {
    let mut rig = rig();
    for run in ["run_send", "run_read", "run_read_again"] {
        seed_run(&rig.conn, "p", run);
    }
    let mut input = message("same");
    rig.create("other", &input);
    let foreign = raw(&rig.conn, "other", &input.id);
    create_from_task(&mut rig, &task("p", "run_send"), &input);
    assert_eq!(
        rig.get("p", &input.id).expect("read the sent row").entity,
        Entity::Message(Box::new(input.clone()))
    );
    assert_eq!(
        read_stamps(&rig.conn, "p", &input.id),
        (Some("run_send".into()), None)
    );

    let mut revision = Revision::ONE;
    for (run, stamp, time) in [
        ("run_read", Some("run_read"), "2026-11-20T10:10:00Z"),
        (
            "run_read_again",
            Some("run_read_again"),
            "2026-11-20T10:20:00Z",
        ),
        ("", None, "2026-11-20T10:30:00Z"),
    ] {
        let who = if run.is_empty() {
            caller("p")
        } else {
            task("p", run)
        };
        input.status = MessageStatus::Delivered;
        input.delivered_at = Some(time.into());
        let tx = rig.conn.transaction().expect("begin delivery");
        let record = super::Messages::new(&tx, &who, &rig.blobs)
            .update(&input, revision, 8)
            .expect("record delivery");
        tx.commit().expect("commit delivery");
        revision = record.revision;
        assert_eq!(record.entity, Entity::Message(Box::new(input.clone())));
        assert_eq!(
            read_stamps(&rig.conn, "p", &input.id),
            (Some("run_send".into()), stamp.map(str::to_owned))
        );
    }
    assert_eq!(raw(&rig.conn, "other", &input.id), foreign);
}

#[test]
fn message_run_stamps_refuse_damage_and_ids_from_another_project() {
    let mut rig = rig();
    let input = message("stamped");
    seed_run(&rig.conn, "p", "run_send");
    seed_run(&rig.conn, "other", "run_foreign");
    create_from_task(&mut rig, &task("p", "run_send"), &input);
    let (original, _, _) = raw(&rig.conn, "p", &input.id);
    for stamp in [
        json!(null),
        json!(7),
        json!({"sha256": "tag"}),
        json!(""),
        json!("run_foreign"),
        json!("run_missing"),
    ] {
        let mut obj: Value = serde_json::from_str(&original).expect("the original detail is valid");
        obj["sent_by_run"] = stamp;
        let detail = obj.to_string();
        rig.conn
            .execute(
                "UPDATE entity_details SET detail=?1,detail_bytes=?2,detail_sha256=?3
             WHERE project_id='p' AND family='message' AND key_form=0 AND entity_key='stamped'",
                params![
                    detail,
                    detail.len() as i64,
                    BlobHash::of(detail.as_bytes()).to_string()
                ],
            )
            .expect("plant malformed attribution with a correct detail hash");
        damage(rig.reader("p").get(&input.id));
    }

    let oversized = "x".repeat(INLINE_TEXT_MAX_BYTES + 1);
    let mut obj: Value = serde_json::from_str(&original).expect("the original detail is valid");
    obj["delivered_by_run"] = json!(oversized);
    let detail = obj.to_string();
    let (reference, chunks) =
        crate::sqlite::task_format::text::publish(&rig.blobs, detail.as_bytes())
            .expect("publish a valid object containing an oversized stamp");
    let mut refs = std::collections::BTreeMap::new();
    refs.insert(String::new(), chunks);
    let stored = crate::sqlite::task_format::codec::Detail {
        inline: None,
        bytes: reference.bytes,
        sha256: reference.sha256,
        refs,
    };
    assert!(matches!(
        super::super::format::decode(&rig.blobs, &stored),
        Err(super::super::format::FormatError::Invalid {
            locator: "/delivered_by_run",
            ..
        })
    ));

    let tx = rig.conn.transaction().expect("begin the oversized send");
    assert!(matches!(
        super::Messages::new(&tx, &task("p", &oversized), &rig.blobs)
            .create(&message("oversized"), 8),
        Err(SqliteError::Unrepresentable(_))
    ));
    tx.commit().expect("commit the otherwise empty transaction");
    assert!(rig.get("p", "oversized").is_none());
    assert_eq!(rig.counter("p"), Some(1));
}

fn readonly(path: &Path) -> Connection {
    Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .expect("open a synthetic database image read-only")
}

#[tokio::test]
async fn stamped_message_units_roll_back_and_replay_and_the_archive_keeps_exact_bytes() {
    const GENERATION: &str = "Ab_-0Ab_-0Ab_-0Ab_-0z";
    const OP: &str = "message.broadcast";
    const HASH: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const CHANGED: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let (temp, data) = test_data();
    let data = Arc::new(data);
    {
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open the synthetic database");
        migrations::migrate(&data, &mut conn).expect("initialize the synthetic schema");
        conn.execute(
            "INSERT INTO projects VALUES ('p','p','synthetic','active',0,1)",
            [],
        )
        .expect("seed the synthetic project");
    }
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
        .expect("open the writer for the synthetic project");
    let sender = task("p", "run_send");
    let seed: orch_domain::Run = serde_json::from_value(json!({
        "id": "run_send", "task_id": "tsk_synthetic", "agent_id": "agt_runner",
        "attempt": 1, "status": "succeeded", "started_at": "2026-11-20T10:00:00Z",
        "finished_at": "2026-11-20T10:00:01Z",
        "workspace_path": ".", "prompt": "synthetic"
    }))
    .expect("an invented run");
    storage
        .transaction(caller("p"), Lane::Entities, |unit| {
            unit.create(Entity::Run(Box::new(seed)))?;
            unit.create(Entity::Message(Box::new(message("third"))))?;
            Ok(())
        })
        .await
        .expect("seed the task run and the colliding third message");

    let scope = RequestScope::of(&sender, "synthetic-broadcast-key").expect("a valid key");
    let rollback_scope = scope.clone();
    let refused = storage
        .transaction(sender.clone(), Lane::Entities, move |unit| {
            assert_eq!(
                unit.check_request_key(&rollback_scope, OP, HASH, 7)?,
                KeyCheck::New
            );
            for id in ["first", "second", "third"] {
                unit.create(Entity::Message(Box::new(message(id))))?;
            }
            unit.store_request_key(&rollback_scope, OP, HASH, "three copies", 7)
        })
        .await;
    assert!(matches!(
        refused,
        Err(orch_core::store::StoreError::AlreadyExists { .. })
    ));
    {
        let conn = readonly(&data.database_path());
        for sql in [
            "SELECT count(*) FROM messages WHERE project_id='p' AND id IN ('first','second')",
            "SELECT count(*) FROM entity_details WHERE project_id='p' AND family='message' AND entity_key IN ('first','second')",
            "SELECT count(*) FROM request_keys WHERE project_id='p'",
        ] {
            let count: i64 = conn
                .query_row(sql, [], |row| row.get(0))
                .expect("read rollback counts");
            assert_eq!(count, 0, "{sql}");
        }
    }
    let committed_scope = scope.clone();
    storage
        .transaction(sender.clone(), Lane::Entities, move |unit| {
            assert_eq!(
                unit.check_request_key(&committed_scope, OP, HASH, 8)?,
                KeyCheck::New
            );
            for (id, recipient) in [
                ("first", "agt_one"),
                ("second", "agt_two"),
                ("fourth", "agt_three"),
            ] {
                let mut copy = message(id);
                copy.channel = MessageChannel::Broadcast;
                copy.to_agent_id = Some(recipient.into());
                unit.create(Entity::Message(Box::new(copy)))?;
            }
            unit.store_request_key(&committed_scope, OP, HASH, "three copies", 8)
        })
        .await
        .expect("commit all three copies and the key together");
    let originals = {
        let conn = readonly(&data.database_path());
        ["first", "second", "fourth"].map(|id| {
            assert_eq!(read_stamps(&conn, "p", id), (Some("run_send".into()), None));
            raw(&conn, "p", id)
        })
    };
    storage
        .transaction(sender, Lane::Entities, move |unit| {
            assert_eq!(
                unit.check_request_key(&scope, OP, HASH, 9)?,
                KeyCheck::Replay("three copies".into())
            );
            assert_eq!(
                unit.check_request_key(&scope, OP, CHANGED, 9)?,
                KeyCheck::Mismatch
            );
            Ok(())
        })
        .await
        .expect("the replay and mismatch are read-only");
    assert_eq!(
        ["first", "second", "fourth"].map(|id| raw(&readonly(&data.database_path()), "p", id)),
        originals
    );
    storage
        .close()
        .await
        .expect("close the writer before reopening");
    drop(storage);

    let reopened = SqliteStorage::open(data.clone(), StorageOptions::default())
        .expect("reopen the synthetic database");
    let view = reopened
        .read(caller("p"))
        .await
        .expect("open the reopened project");
    assert!(
        view.get(EntityKind::Message, "first")
            .await
            .expect("read the reopened stamped message")
            .is_some()
    );
    drop(view);
    let outbound = reopened.clone();
    let backup_dir = data.database_path().with_file_name("backups");
    let workspace_path = temp.path().join("workspaces");
    let archive_path = temp.path().join("export.tar");
    let (backup, archive) = tokio::task::spawn_blocking(move || {
        let exclusion = DeletionExclusion::default();
        let name = outbound
            .backup(caller("p"), &exclusion, GENERATION)
            .expect("back up the stamped messages");
        let backup = backup_dir.join(name).join("orch.db");
        fs::create_dir(&workspace_path).expect("create an invented workspace directory");
        let workspaces =
            ConfinedDir::open(&workspace_path).expect("confine the workspace directory");
        outbound
            .export_to(
                caller("p"),
                &exclusion,
                GENERATION,
                &workspaces,
                &archive_path,
                |_| Ok(()),
            )
            .expect("export the stamped messages");
        (backup, archive_path)
    })
    .await
    .expect("the backup and export settle");
    reopened.close().await.expect("close the reopened database");

    // The archive contains a real SQLite image. Open it with the same message
    // reader and compare payload bytes, byte counts and hashes from both copies.
    let mut tar = tar::Archive::new(fs::File::open(archive).expect("open the export archive"));
    let exported = temp.path().join("exported.db");
    let mut member = tar
        .entries()
        .expect("list the archive")
        .map(|entry| entry.expect("read the archive header"))
        .find(|entry| entry.path().expect("read the archive path").as_ref() == Path::new("orch.db"))
        .expect("the archive contains the database image");
    io::copy(
        &mut member,
        &mut fs::File::create(&exported).expect("create a synthetic extracted image"),
    )
    .expect("extract the database image");
    let blobs = DiskBlobStore::open(data.root()).expect("open the synthetic blob directory");
    for path in [backup, exported] {
        let conn = readonly(&path);
        let reader = super::super::MessageReader::new(&conn, "p", &blobs);
        for (id, expected) in ["first", "second", "fourth"].into_iter().zip(&originals) {
            assert_eq!(&raw(&conn, "p", id), expected);
            let item = reader
                .get(id)
                .expect("the real reader accepts the stamped image")
                .expect("the stamped copy survives");
            assert_eq!(item.revision, Revision::ONE);
        }
    }
}
