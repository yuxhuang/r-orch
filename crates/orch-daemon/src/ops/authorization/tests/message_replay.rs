//! Replay, revision and cursor mismatch proofs for both message readers
//! (issue 1091; spec R10, R48 and "Cursors of the eight families other than
//! Task"). A resent read is not a resent change: nothing is stored for it, so it
//! answers from the rows as they are now.

use super::super::read_message_inbox::read_message_inbox;
use super::super::read_message_list::read_message_list;
use super::*;
use orch_core::clock::iso_from_epoch_ms;
use orch_core::storage::ContextEntry;
use orch_core::store::{EntityKind, Filter, PageRequest, Sort};
use orch_domain::message::{Message, MessageChannel, MessageStatus};
use orch_proto::v3::page::{MAX_LIMIT, invalid_cursor_error};
use orch_proto::v3::time;

const KEY: &str = "replayed-read-key-0001";
const COMMIT_SEQ: u64 = 9;
/// Past the expiry of every seeded row.
const LATER: i64 = NOW + 100;
/// Each sort with the order it gives the seeded rows.
const ORDERS: [(&str, [&str; 3]); 2] = [
    ("default", ["msg_2", "msg_3", "msg_1"]),
    ("id", ["msg_1", "msg_2", "msg_3"]),
];

#[derive(Debug, Clone, Copy)]
enum Reader {
    List,
    Inbox,
}

const READERS: [Reader; 2] = [Reader::List, Reader::Inbox];

/// The same query of `agt_1`'s messages for either reader.
fn ask(
    reader: Reader,
    sort: &str,
    cursor: Option<&Cursor>,
    limit: u32,
    with_count: bool,
    key: Option<&str>,
) -> RequestFrame3 {
    let op = match reader {
        Reader::List => "message.list",
        Reader::Inbox => "message.inbox",
    };
    let mut args =
        json!({"agent_id": "agt_1", "sort": sort, "limit": limit, "with_count": with_count});
    if let Some(cursor) = cursor {
        args["cursor"] = json!(cursor.as_str());
    }
    let mut frame = json!({"id": 45, "req": {"op": op, "args": args}});
    if let Some(key) = key {
        frame["key"] = json!(key);
    }
    RequestFrame3::parse(&frame.to_string()).unwrap()
}

/// One row, counted.
fn one(reader: Reader, sort: &str, cursor: Option<&Cursor>) -> RequestFrame3 {
    ask(reader, sort, cursor, 1, true, None)
}

/// Every remaining row, counted.
fn rest(reader: Reader, sort: &str, cursor: &Cursor) -> RequestFrame3 {
    ask(reader, sort, Some(cursor), MAX_LIMIT, true, None)
}

/// One client connection of the project's owner.
struct Client {
    connection: OpContext,
    record: Authenticated,
}

impl Client {
    fn connect() -> Self {
        let connection = cli();
        let record = authenticated(&connection, owner(PROJECT), None);
        Self { connection, record }
    }

    async fn read(
        &self,
        reader: Reader,
        storage: &dyn Storage,
        now_ms: i64,
        request: &RequestFrame3,
    ) -> Result<Page<Versioned<Value>>, ErrorBody> {
        let served = Served {
            now_ms,
            ..served(None)
        };
        let (connection, record) = (&self.connection, Some(&self.record));
        let reply = match reader {
            Reader::List => {
                read_message_list(&served, connection, record, storage, request, COMMIT_SEQ).await
            }
            Reader::Inbox => {
                read_message_inbox(&served, connection, record, storage, request, COMMIT_SEQ).await
            }
        }?;
        let mut lines = reply.lines();
        let mut frame: Value = serde_json::from_slice(&lines.next().unwrap()).unwrap();
        assert!(lines.next().is_none());
        assert_eq!(frame["id"], 45);
        assert_eq!(frame["commit_seq"], COMMIT_SEQ);
        Ok(serde_json::from_value(frame["ok"].take()).unwrap())
    }

    /// The cursor after the first row of a walk.
    async fn first_cursor(&self, reader: Reader, storage: &dyn Storage, sort: &str) -> Cursor {
        let request = one(reader, sort, None);
        let first = self.read(reader, storage, NOW, &request).await;
        first.unwrap().next_cursor.unwrap()
    }
}

/// A row as a reply carries it: the message with its position, and its revision.
type Row = (Value, u64);

fn rows(page: &Page<Versioned<Value>>) -> Vec<Row> {
    page.items
        .iter()
        .map(|item| (item.entity.clone(), item.revision.get()))
        .collect()
}

/// The rows `ids` as storage holds them now.
async fn stored(storage: &dyn Storage, ids: &[&str]) -> Vec<Row> {
    let snapshot = storage.read(owner(PROJECT)).await.unwrap();
    let mut found = Vec::new();
    for id in ids {
        let record = snapshot
            .get(EntityKind::Message, id)
            .await
            .unwrap()
            .unwrap();
        let Entity::Message(message) = &record.entity else {
            panic!("expected a message record");
        };
        let mut value = serde_json::to_value(message).unwrap();
        value["position"] = json!(record.position);
        found.push((value, record.revision.get()));
    }
    found
}

/// Three pending messages to `agt_1` that expire at `NOW + 50`. Creation time
/// order is 2, 3, 1.
async fn seed(storage: &dyn Storage) {
    storage
        .transaction(owner(PROJECT), Lane::Entities, |unit| {
            for (id, created_ms) in [("msg_1", 30), ("msg_2", 10), ("msg_3", 20)] {
                unit.create(Entity::Message(Box::new(Message {
                    id: id.into(),
                    channel: MessageChannel::Direct,
                    from_agent_id: "agt_2".into(),
                    to_agent_id: Some("agt_1".into()),
                    subject: "synthetic".into(),
                    body: "synthetic".into(),
                    created_at: iso_from_epoch_ms(created_ms),
                    expires_at: Some(iso_from_epoch_ms(NOW + 50)),
                    status: MessageStatus::Pending,
                    delivered_at: None,
                    team_id: None,
                    reply_to: None,
                })))?;
            }
            Ok(())
        })
        .await
        .unwrap();
}

/// Apply `edit` to the stored message `id`.
async fn change(
    storage: &dyn Storage,
    id: &'static str,
    edit: impl FnOnce(&mut Message) + Send + 'static,
) {
    storage
        .transaction(owner(PROJECT), Lane::Entities, move |unit| {
            let record = unit.get(EntityKind::Message, id)?.unwrap();
            let Entity::Message(mut message) = record.entity else {
                panic!("expected a message record");
            };
            edit(&mut message);
            unit.update(Entity::Message(message), record.revision)?;
            Ok(())
        })
        .await
        .unwrap();
}

async fn revise(storage: &dyn Storage, id: &'static str) {
    change(storage, id, |message| message.subject.push_str(" revised")).await;
}

async fn deliver(storage: &dyn Storage, id: &'static str) {
    change(storage, id, |message| {
        message.status = MessageStatus::Delivered;
        message.delivered_at = Some(iso_from_epoch_ms(NOW));
    })
    .await;
}

// -- replay ------------------------------------------------------------------

#[tokio::test]
async fn a_continuation_resent_after_a_reconnect_returns_the_same_page_and_walk() {
    let root = tempfile::tempdir().unwrap();
    for storage in storages(&root) {
        seed(storage.as_ref()).await;
        let port = Counted::new(storage.as_ref());
        for reader in READERS {
            for (sort, ids) in ORDERS {
                let client = Client::connect();
                let cursor = client.first_cursor(reader, &port, sort).await;
                let resent = one(reader, sort, Some(&cursor));
                let second = client.read(reader, &port, NOW, &resent).await.unwrap();
                let onward = one(reader, sort, second.next_cursor.as_ref());
                let third = client.read(reader, &port, NOW, &onward).await.unwrap();
                assert_eq!(rows(&second), stored(storage.as_ref(), &ids[1..2]).await);
                assert_eq!(rows(&third), stored(storage.as_ref(), &ids[2..]).await);

                // The reply was lost with its connection, and the retry arrives
                // after every row has expired.
                let client = Client::connect();
                let replay = client.read(reader, &port, LATER, &resent).await.unwrap();
                assert_eq!(rows(&replay), rows(&second), "{reader:?} {sort}");
                assert_eq!(replay.total, second.total, "{reader:?} {sort}");
                let onward = one(reader, sort, replay.next_cursor.as_ref());
                let after = client.read(reader, &port, LATER, &onward).await.unwrap();
                assert_eq!(rows(&after), rows(&third), "{reader:?} {sort}");
                assert_eq!(after.total, Some(3), "{reader:?} {sort}");
                assert!(after.next_cursor.is_none());
                assert!(port.opens().1.is_empty(), "a read wrote");
            }
        }
    }
}

#[tokio::test]
async fn a_keyed_read_resent_after_an_update_returns_the_current_revision_not_a_stored_reply() {
    let root = tempfile::tempdir().unwrap();
    for storage in storages(&root) {
        seed(storage.as_ref()).await;
        let port = Counted::new(storage.as_ref());
        for reader in READERS {
            let client = Client::connect();
            let cursor = client.first_cursor(reader, &port, "id").await;
            let resent = ask(reader, "id", Some(&cursor), 1, true, Some(KEY));
            let before = client.read(reader, &port, NOW, &resent).await.unwrap();

            revise(storage.as_ref(), "msg_2").await;
            let after = client.read(reader, &port, NOW, &resent).await.unwrap();

            assert_eq!(rows(&after), stored(storage.as_ref(), &["msg_2"]).await);
            assert_eq!(
                after.items[0].revision.get(),
                before.items[0].revision.get() + 1,
                "{reader:?}"
            );
            assert!(port.opens().1.is_empty(), "a read stored its key");
        }
    }
}

#[tokio::test]
async fn a_cursor_resent_with_another_limit_count_or_key_continues_from_the_same_boundary() {
    let root = tempfile::tempdir().unwrap();
    for storage in storages(&root) {
        seed(storage.as_ref()).await;
        for reader in READERS {
            for (sort, ids) in ORDERS {
                let client = Client::connect();
                let first = ask(reader, sort, None, 1, true, Some(KEY));
                let first = client.read(reader, storage.as_ref(), NOW, &first).await;
                let cursor = first.unwrap().next_cursor.unwrap();

                // The same key with another body is no conflict for a read.
                let changed = ask(reader, sort, Some(&cursor), MAX_LIMIT, false, Some(KEY));
                let page = client.read(reader, storage.as_ref(), NOW, &changed).await;
                let page = page.unwrap();

                assert_eq!(rows(&page), stored(storage.as_ref(), &ids[1..]).await);
                assert_eq!(page.total, None);
                assert!(page.next_cursor.is_none());
            }
        }
    }
}

// -- revisions and stale continuations ---------------------------------------

#[tokio::test]
async fn rows_updated_between_pages_are_returned_once_at_their_new_revision() {
    let root = tempfile::tempdir().unwrap();
    for storage in storages(&root) {
        seed(storage.as_ref()).await;
        for reader in READERS {
            for (sort, ids) in ORDERS {
                let client = Client::connect();
                let cursor = client.first_cursor(reader, storage.as_ref(), sort).await;
                let before = stored(storage.as_ref(), &ids[1..]).await;

                // The row that ended the first page, and one not yet returned.
                revise(storage.as_ref(), ids[0]).await;
                revise(storage.as_ref(), ids[1]).await;
                let request = rest(reader, sort, &cursor);
                let page = client.read(reader, storage.as_ref(), NOW, &request).await;
                let page = page.unwrap();

                let now = stored(storage.as_ref(), &ids[1..]).await;
                assert_eq!(rows(&page), now, "{reader:?} {sort}");
                assert_eq!(now[0].1, before[0].1 + 1);
                assert_eq!(now[1].1, before[1].1);
                assert_eq!(page.total, Some(3));
                assert!(page.next_cursor.is_none());
            }
        }
    }
}

#[tokio::test]
async fn rows_delivered_between_pages_leave_the_inbox_walk_and_stay_in_the_list_walk() {
    for reader in READERS {
        for (sort, ids) in ORDERS {
            let root = tempfile::tempdir().unwrap();
            for storage in storages(&root) {
                seed(storage.as_ref()).await;
                let client = Client::connect();
                let cursor = client.first_cursor(reader, storage.as_ref(), sort).await;

                // The first is the row the cursor was issued from.
                deliver(storage.as_ref(), ids[0]).await;
                deliver(storage.as_ref(), ids[1]).await;
                let request = rest(reader, sort, &cursor);
                let page = client.read(reader, storage.as_ref(), NOW, &request).await;
                let page = page.unwrap();

                let (shown, total) = match reader {
                    Reader::List => (&ids[1..], 3),
                    Reader::Inbox => (&ids[2..], 1),
                };
                assert_eq!(rows(&page), stored(storage.as_ref(), shown).await);
                assert_eq!(page.total, Some(total), "{reader:?} {sort}");
                assert!(page.next_cursor.is_none());
            }
        }
    }
}

#[tokio::test]
async fn deleting_the_row_a_cursor_was_issued_from_does_not_refuse_the_continuation() {
    for reader in READERS {
        for (sort, ids) in ORDERS {
            let root = tempfile::tempdir().unwrap();
            for storage in storages(&root) {
                seed(storage.as_ref()).await;
                let client = Client::connect();
                let cursor = client.first_cursor(reader, storage.as_ref(), sort).await;

                let anchor = ids[0];
                storage
                    .transaction(owner(PROJECT), Lane::Entities, move |unit| {
                        let record = unit.get(EntityKind::Message, anchor)?.unwrap();
                        unit.delete(EntityKind::Message, anchor, record.revision)
                    })
                    .await
                    .unwrap();
                let request = rest(reader, sort, &cursor);
                let page = client.read(reader, storage.as_ref(), NOW, &request).await;
                let page = page.unwrap();

                assert_eq!(rows(&page), stored(storage.as_ref(), &ids[1..]).await);
                assert_eq!(page.total, Some(2), "{reader:?} {sort}");
                assert!(page.next_cursor.is_none());
            }
        }
    }
}

// -- cursor mismatch ---------------------------------------------------------

/// `cursor` is refused by `reader` as the walker's restart signal, and the
/// refused call writes nothing.
async fn assert_invalid(
    client: &Client,
    reader: Reader,
    storage: &dyn Storage,
    sort: &str,
    cursor: &Cursor,
) {
    let port = Counted::new(storage);
    let request = one(reader, sort, Some(cursor));
    let result = client.read(reader, &port, NOW, &request).await;
    assert_eq!(
        result.map(|page| rows(&page)),
        Err(invalid_cursor_error()),
        "{reader:?} {sort} accepted {}",
        cursor.as_str()
    );
    assert!(port.opens().1.is_empty(), "a refused read wrote");
}

/// `cursor` still continues the walk of `reader` with its second row.
async fn assert_resumes(
    client: &Client,
    reader: Reader,
    storage: &dyn Storage,
    sort: &str,
    cursor: &Cursor,
    second: &str,
) {
    let request = one(reader, sort, Some(cursor));
    let page = client.read(reader, storage, NOW, &request).await.unwrap();
    assert_eq!(rows(&page), stored(storage, &[second]).await);
}

#[tokio::test]
async fn each_message_reader_refuses_the_others_cursor_even_when_rewrapped() {
    let root = tempfile::tempdir().unwrap();
    for storage in storages(&root) {
        let storage = storage.as_ref();
        seed(storage).await;
        for (sort, ids) in ORDERS {
            let client = Client::connect();
            let listed = client.first_cursor(Reader::List, storage, sort).await;
            let inboxed = client.first_cursor(Reader::Inbox, storage, sort).await;
            // The inbox cursor carries its cutoff around the storage's token.
            // Moving that envelope must not move the token to the other query.
            let (cutoff, token) = time::open(&inboxed).unwrap();
            let unwrapped = Cursor::new(token).unwrap();
            let wrapped = time::seal(cutoff, listed.as_str()).unwrap();

            for foreign in [&listed, &wrapped] {
                assert_invalid(&client, Reader::Inbox, storage, sort, foreign).await;
            }
            for foreign in [&inboxed, &unwrapped] {
                assert_invalid(&client, Reader::List, storage, sort, foreign).await;
            }
            assert_resumes(&client, Reader::List, storage, sort, &listed, ids[1]).await;
            assert_resumes(&client, Reader::Inbox, storage, sort, &inboxed, ids[1]).await;
        }
    }
}

#[tokio::test]
async fn both_message_readers_refuse_the_cursor_of_another_list_family() {
    let root = tempfile::tempdir().unwrap();
    for storage in storages(&root) {
        let storage = storage.as_ref();
        seed(storage).await;
        storage
            .transaction(owner(PROJECT), Lane::Entities, |unit| {
                for key in ["a", "b"] {
                    unit.create(Entity::Context(ContextEntry {
                        key: key.into(),
                        value: "synthetic".into(),
                        created_at: iso_from_epoch_ms(0),
                        updated_at: iso_from_epoch_ms(0),
                        ttl_ms: None,
                        expires_at: None,
                    }))?;
                }
                Ok(())
            })
            .await
            .unwrap();
        let filter = Filter::Context {
            live_at: Some(iso_from_epoch_ms(NOW)),
        };
        let mut query = PageRequest {
            limit: 1,
            cursor: None,
            sort: Sort::Id,
            with_count: false,
        };
        let snapshot = storage.read(owner(PROJECT)).await.unwrap();
        query.cursor = snapshot.list(&filter, &query).await.unwrap().next_cursor;
        let token = query.cursor.as_ref().unwrap().as_str().to_owned();
        // The token is good for the list that issued it.
        let own = snapshot.list(&filter, &query).await.unwrap();
        assert_eq!(own.items[0].entity.id(), "b");
        drop(snapshot);

        let client = Client::connect();
        let bare = Cursor::new(token.clone()).unwrap();
        assert_invalid(&client, Reader::List, storage, "id", &bare).await;
        let timed = time::seal(NOW, &token).unwrap();
        assert_invalid(&client, Reader::Inbox, storage, "id", &timed).await;
    }
}

#[tokio::test]
async fn an_inbox_cursor_with_an_edited_cutoff_is_refused() {
    let root = tempfile::tempdir().unwrap();
    for storage in storages(&root) {
        let storage = storage.as_ref();
        seed(storage).await;
        for (sort, ids) in ORDERS {
            let client = Client::connect();
            let issued = client.first_cursor(Reader::Inbox, storage, sort).await;
            let (cutoff, token) = time::open(&issued).unwrap();
            assert_eq!(cutoff, NOW);

            // An earlier cutoff would bring expired rows back; a later one
            // would drop rows of the walk.
            for edited in [cutoff - 1, cutoff + 1] {
                let edited = time::seal(edited, token).unwrap();
                assert_invalid(&client, Reader::Inbox, storage, sort, &edited).await;
            }
            assert_resumes(&client, Reader::Inbox, storage, sort, &issued, ids[1]).await;
        }
    }
}

#[tokio::test]
async fn a_damaged_cursor_is_refused_and_the_issued_one_still_resumes() {
    let root = tempfile::tempdir().unwrap();
    for storage in storages(&root) {
        let storage = storage.as_ref();
        seed(storage).await;
        for reader in READERS {
            for (sort, ids) in ORDERS {
                let client = Client::connect();
                let issued = client.first_cursor(reader, storage, sort).await;
                let text = issued.as_str();

                for damaged in [
                    "no-such-cursor".to_owned(),
                    text[..5].to_owned(),
                    format!("{text}g"),
                    format!("z{text}"),
                ] {
                    let damaged = Cursor::new(damaged).unwrap();
                    assert_invalid(&client, reader, storage, sort, &damaged).await;
                }
                assert_resumes(&client, reader, storage, sort, &issued, ids[1]).await;
            }
        }
    }
}

/// The first cursor of each reader and sort.
async fn issue_cursors(storage: &dyn Storage) -> Vec<(Reader, &'static str, Cursor)> {
    let client = Client::connect();
    let mut issued = Vec::new();
    for reader in READERS {
        for (sort, _) in ORDERS {
            let cursor = client.first_cursor(reader, storage, sort).await;
            issued.push((reader, sort, cursor));
        }
    }
    issued
}

/// Every cursor of before is refused, and a new walk returns every row.
async fn assert_restarted(storage: &dyn Storage, issued: &[(Reader, &str, Cursor)]) {
    let client = Client::connect();
    for (reader, sort, cursor) in issued {
        assert_invalid(&client, *reader, storage, sort, cursor).await;
    }
    for reader in READERS {
        for (sort, ids) in ORDERS {
            let request = ask(reader, sort, None, MAX_LIMIT, true, None);
            let page = client.read(reader, storage, NOW, &request).await.unwrap();
            assert_eq!(rows(&page), stored(storage, &ids).await);
        }
    }
}

#[tokio::test]
async fn a_cursor_from_before_the_store_was_reopened_is_refused_and_a_new_walk_is_complete() {
    let root = tempfile::tempdir().unwrap();

    let files = FileStorage::new(root.path().join("files"));
    seed(&files).await;
    let issued = issue_cursors(&files).await;
    drop(files);
    assert_restarted(&FileStorage::new(root.path().join("files")), &issued).await;

    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    };
    let data = Arc::new(DataDir::acquire(&root.path().join("sqlite"), &holder).unwrap());
    let sqlite = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
    seed(&sqlite).await;
    let issued = issue_cursors(&sqlite).await;
    sqlite.close().await.unwrap();
    drop(sqlite);
    let reopened = SqliteStorage::open(data, StorageOptions::default()).unwrap();
    assert_restarted(&reopened, &issued).await;
}
