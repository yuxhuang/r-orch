//! Joined reads of the public project settings. The caller and snapshot have
//! already been checked by the joined read entry.

use orch_core::store::ReadSnapshot;
use orch_proto::error::ErrorBody;
use orch_proto::ops::Request;
use orch_proto::v3::{request::RequestFrame3, response::OkFrame3};

use crate::ops::get_reply::{config, encode, entity_reply, project_prompt_mode};
use crate::ops::protocol3::refuse;
use crate::ops::read_reply::ReadReply;

pub(super) async fn reply(
    snapshot: &dyn ReadSnapshot,
    request: &RequestFrame3,
    commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    let (body, label) = match &request.req {
        Request::ConfigGet(args) => {
            let body = encode(&config::value(snapshot, &args.key).await?)?;
            return entity_reply(request.id, body, commit_seq, "config", &args.key);
        }
        Request::ConfigDefinitionGet(_) => {
            let view = config::definition(snapshot).await?;
            (encode(&view)?, "project config definition")
        }
        Request::ConfigPromptModeGet(_) => {
            let mode = project_prompt_mode(snapshot).await?;
            (encode(&mode)?, "project prompt mode")
        }
        _ => return Err(refuse("this operation does not read project settings")),
    };
    ReadReply::new(OkFrame3::applied(request.id, body, commit_seq), || {
        label.into()
    })
}

#[cfg(test)]
mod tests {
    //! The revision each joined settings read shows (R48). The rows are left at
    //! different revisions, so no reply can pass by borrowing another's.

    use orch_core::store::{ConfigEntry, Entity, EntityKind, Lane, Storage, StorageExt};
    use orch_engine::NativeReadError;
    use orch_proto::handshake::{CallerKind, SessionMode};
    use orch_proto::v3::request::RequestFrame3;
    use serde_json::{Value, json};

    use crate::ops::authorization::joined_reads::AdmittedRead;
    use crate::ops::authorization::session::{Authenticated, Served};
    use crate::ops::authorization::tests::{PROJECT, owner, session, storages};

    fn setting(key: &str, value: &str) -> Entity {
        Entity::Config(ConfigEntry {
            key: key.into(),
            value: value.into(),
        })
    }

    /// Create the row `key` and change it until it holds the last of `history`,
    /// which leaves it at the revision `history.len()`.
    async fn seed(storage: &dyn Storage, key: &'static str, history: &'static [&'static str]) {
        storage
            .transaction(owner(PROJECT), Lane::Entities, move |unit| {
                let mut row = unit.create(setting(key, history[0]))?;
                for value in &history[1..] {
                    row = unit.update(setting(key, value), row.revision)?;
                }
                Ok(())
            })
            .await
            .expect("store an invented setting");
    }

    /// The result of one read, admitted for the owner's command line and
    /// answered from a snapshot that `storage` lends.
    async fn answer(storage: &dyn Storage, op: &str, args: Value) -> Value {
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let record = Authenticated {
            session_id: connection.session_id,
            caller: owner(PROJECT),
            lease: None,
        };
        let served = Served {
            project: PROJECT,
            lease: None,
            now_ms: 1_000,
        };
        let request =
            RequestFrame3::parse(&json!({"id": 1, "req": {"op": op, "args": args}}).to_string())
                .expect("the invented request decodes");
        let reply = AdmittedRead::admit(&served, &connection, Some(&record), &request, 1)
            .expect("the owner's read is admitted")
            .run(|caller, work| async move {
                let snapshot = storage.read(caller).await.map_err(NativeReadError::Store)?;
                Ok(work(snapshot.as_ref()).await)
            })
            .await
            .expect("the admitted read is answered");
        let line = reply.lines().next().expect("a reply has a frame");
        let mut frame: Value = serde_json::from_slice(&line).expect("the frame is JSON");
        frame["ok"].take()
    }

    async fn get(storage: &dyn Storage, key: &str) -> Value {
        answer(storage, "config.get", json!({"key": key})).await
    }

    async fn assert_revision_projections(storage: &dyn Storage) {
        seed(
            storage,
            "project.name",
            &[r#""first""#, r#""second""#, r#""invented""#],
        )
        .await;
        seed(storage, "project.description", &[r#""draft""#, "null"]).await;
        seed(storage, "run_cap", &["7", "8", "9", "null"]).await;
        seed(storage, "defaults.agent.prompt_mode", &[r#""eco""#]).await;

        let mut replies = Vec::new();
        for key in [
            "project.name",
            "project.description",
            "scheduling.max_concurrent_agents",
            "peer.name",
            "defaults.task.priority",
            "project",
            "scheduling",
        ] {
            replies.push(get(storage, key).await);
        }
        assert_eq!(
            replies,
            [
                json!({"key": "project.name", "value": "invented", "revision": 3}),
                json!({"key": "project.description", "revision": 2}),
                json!({"key": "scheduling.max_concurrent_agents", "value": null, "revision": 4}),
                json!({"key": "peer.name"}),
                json!({"key": "defaults.task.priority", "value": 3}),
                json!({"key": "project", "value": {"name": "invented"}}),
                json!({"key": "scheduling", "value": {
                    "poll_interval_ms": 10_000,
                    "max_concurrent_agents": null,
                    "retry_base_delay_ms": 10_000,
                    "retry_max_delay_ms": 300_000,
                }}),
            ]
        );

        let definition = answer(storage, "config.definition.get", json!({})).await;
        let mut members: Vec<&str> = definition
            .as_object()
            .expect("the definition is an object")
            .keys()
            .map(String::as_str)
            .collect();
        members.sort();
        assert_eq!(members, ["agent_limit_source", "digest", "document"]);
        assert_eq!(definition["agent_limit_source"], "stored");
        assert_eq!(
            answer(storage, "config.prompt_mode.get", json!({})).await,
            json!("eco")
        );

        storage
            .transaction(owner(PROJECT), Lane::Entities, |unit| {
                let row = unit
                    .get(EntityKind::Config, "run_cap")?
                    .expect("the cap has a row");
                unit.update(setting("run_cap", "12"), row.revision)?;
                Ok(())
            })
            .await
            .expect("change the cap alone");
        assert_eq!(
            [
                get(storage, "scheduling.max_concurrent_agents").await,
                get(storage, "project.name").await,
            ],
            [
                json!({"key": "scheduling.max_concurrent_agents", "value": 12, "revision": 5}),
                json!({"key": "project.name", "value": "invented", "revision": 3}),
            ]
        );
    }

    #[tokio::test]
    async fn joined_settings_replies_carry_only_their_own_rows_revision_on_the_file_reference() {
        let root = tempfile::tempdir().expect("an invented directory");
        let [files, _] = storages(&root);
        assert_revision_projections(files.as_ref()).await;
    }

    #[tokio::test]
    async fn joined_settings_replies_carry_only_their_own_rows_revision_on_sqlite() {
        let root = tempfile::tempdir().expect("an invented directory");
        let [_, sqlite] = storages(&root);
        assert_revision_projections(sqlite.as_ref()).await;
    }
}
