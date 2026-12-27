//! Message list and inbox reads answered while the joined owner runs.
//!
//! The messages of two projects, a 1.0 message file and one task lease are
//! invented and written before the owner starts. No socket is served, no work
//! is claimed and dispatch stays saved off.

use std::collections::BTreeMap;

use orch_core::store::Record;
use orch_core::store::intents::IntentPayload;
use orch_core::store::leases::LEASE_MS;
use orch_domain::message::{Message, MessageChannel, MessageStatus};
use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};

use super::{
    Authenticated, Caller, CallerKind, Cell, Cursor, DataDir, Entity, ErrorCode, Filter, Fixture,
    Lane, Lease, NOW, OpContext, PageRequest, Path, PathBuf, Paths, Principal, RequestFrame3,
    SEEDED_TASK, SessionMode, Storage, StorageExt, Value, answer, assert_refused, fixture, frame,
    holder, invalid_cursor_error, iso_from_epoch_ms, json, open_storage, owner, record, result,
    served_facts, session, start, stop_and_reopen, time, within, work_state, worker,
};

/// The second project of the parent fixture.
const OTHER: &str = "synthetic-other";
/// The task the invented lease is on.
const HELD_TASK: &str = "tsk_held";
const EPOCH: u32 = 2;
const EXPIRES: i64 = NOW + LEASE_MS;

/// A pending message, created `created` milliseconds after the oldest one and
/// expiring `expires` milliseconds after the served instant.
fn message(id: &str, from: &str, to: Option<&str>, created: i64, expires: Option<i64>) -> Message {
    Message {
        id: id.into(),
        channel: if to.is_some() {
            MessageChannel::Direct
        } else {
            MessageChannel::Broadcast
        },
        from_agent_id: from.into(),
        to_agent_id: to.map(str::to_owned),
        subject: "Invented subject".into(),
        body: format!("Invented body of {id}"),
        created_at: iso_from_epoch_ms(NOW - 1_000 + created),
        expires_at: expires.map(|after| iso_from_epoch_ms(NOW + after)),
        status: MessageStatus::Pending,
        delivered_at: None,
        team_id: None,
        reply_to: None,
    }
}

fn row_of(message: Message) -> Entity {
    Entity::Message(Box::new(message))
}

/// The served project's messages, in the order they are created. Creation,
/// `created_at` and id order all differ.
async fn seed_messages(fixture: &Fixture) -> BTreeMap<String, Record> {
    let task = serde_json::from_value(json!({
        "id": HELD_TASK, "title": "Invented held task", "description": "",
        "status": "todo", "priority": 2,
        "created_at": iso_from_epoch_ms(NOW), "updated_at": iso_from_epoch_ms(NOW),
        "attempts": 0, "max_attempts": 3
    }))
    .expect("the literal fixture row is a valid task");
    let storage = open_storage(&fixture.data);
    let records = storage
        .transaction(owner(&fixture.served.key), Lane::Entities, move |unit| {
            unit.create(Entity::Task(Box::new(task)))?;
            // Due exactly at the served instant, and updated once.
            let due = message("msg_f", "agt_2", Some("agt_1"), 30, Some(0));
            let created = unit.create(row_of(Message {
                subject: "Before update".into(),
                ..due.clone()
            }))?;
            let due = unit.update(row_of(due), created.revision)?;
            let to_self = unit.create(row_of(message(
                "msg_e",
                "agt_1",
                Some("agt_1"),
                10,
                Some(50),
            )))?;
            let fanned = unit.create(row_of(Message {
                channel: MessageChannel::Broadcast,
                ..message("msg_d", "agt_2", Some("agt_1"), 20, None)
            }))?;
            let read = message("msg_c", "agt_2", Some("agt_1"), 5, None);
            let created = unit.create(row_of(read.clone()))?;
            let read = unit.update(
                row_of(Message {
                    status: MessageStatus::Delivered,
                    delivered_at: Some(iso_from_epoch_ms(NOW)),
                    ..read
                }),
                created.revision,
            )?;
            let mut records = vec![due, to_self, fanned, read];
            for other in [
                // Past its deadline at the served instant.
                message("msg_b", "agt_2", Some("agt_1"), 0, Some(-1)),
                message("msg_a", "agt_1", Some("agt_2"), 40, None),
                // No recipient.
                message("msg_g", "agt_2", None, 1, None),
                // Nothing to do with `agt_1`.
                message("msg_h", "agt_3", Some("agt_4"), 2, None),
            ] {
                records.push(unit.create(row_of(other))?);
            }
            Ok(records)
        })
        .await
        .expect("the served messages are stored");
    storage
        .transaction(owner(OTHER), Lane::Entities, |unit| {
            // The same id as a served row, and one only this project has.
            for id in ["msg_a", "msg_x"] {
                unit.create(row_of(message(id, "agt_9", Some("agt_1"), 50, None)))?;
            }
            Ok(())
        })
        .await
        .expect("the second project's messages are stored");
    storage.close().await.expect("the seeding storage closes");
    records
        .into_iter()
        .map(|record| (record.entity.id().to_owned(), record))
        .collect()
}

/// Seed a held fence while the database is offline and read it back through the
/// storage port. No work is claimed and no run is created.
async fn seed_lease(data: &Path, project: &str) -> Lease {
    let seeded = {
        let directory = DataDir::acquire(data, &holder()).expect("the fixture writer is closed");
        let mut writer = open_connection(&directory, ConnectionRole::Writer, Synchronous::Normal)
            .expect("the offline fixture writer opens");
        let tx = writer.transaction().expect("lease seeding begins");
        let lineage: String = tx
            .query_row(
                "SELECT value FROM daemon_config WHERE key = 'lineage'",
                [],
                |row| row.get(0),
            )
            .expect("the database has its current lineage");
        assert_eq!(
            tx.execute(
                "INSERT INTO task_epochs (project_id, task_id, next_epoch) VALUES (?1, ?2, ?3)",
                (project, HELD_TASK, EPOCH + 1),
            )
            .expect("the next epoch is seeded"),
            1
        );
        assert_eq!(
            tx.execute(
                "INSERT INTO leases (project_id, task_id, run_id, agent_id, worker_id, epoch,
                                     lineage, state, granted_at, renewed_at, expires_at)
                 VALUES (?1, ?2, 'run_messages', 'agt_1', 'local_worker', ?3, ?4, 'active',
                         ?5, ?5, ?6)",
                (project, HELD_TASK, EPOCH, &lineage, NOW, EXPIRES),
            )
            .expect("the active lease is seeded"),
            1
        );
        tx.commit()
            .expect("the lease and next epoch commit together");
        Lease {
            task: HELD_TASK.into(),
            agent: "agt_1".into(),
            run: "run_messages".into(),
            lineage,
            epoch: u64::from(EPOCH),
            expires_at: EXPIRES,
        }
    };
    let storage = open_storage(data);
    let view = storage
        .read(owner(project))
        .await
        .expect("the seeded snapshot opens");
    let held = view
        .read_lease(HELD_TASK)
        .await
        .expect("the lease read succeeds")
        .expect("the seeded lease is present");
    drop(view);
    storage.close().await.expect("the seed inspection closes");
    assert_eq!(held, seeded);
    held
}

/// Everything a delivery mark or a claim would change, for both projects.
#[derive(Debug, PartialEq)]
struct Stored {
    messages: Vec<Record>,
    leases: Vec<Lease>,
    /// Runs, leases and intents of each project. Completed intents count too.
    counts: [(i64, i64, i64); 2],
}

async fn stored(data: &Path, project: &str) -> Stored {
    let (messages, leases) = {
        let storage = open_storage(data);
        let mut messages = Vec::new();
        for name in [project, OTHER] {
            let view = storage
                .read(owner(name))
                .await
                .expect("the released database is read");
            let page = view
                .list(
                    &Filter::Messages {
                        recipient: None,
                        participant: None,
                    },
                    &PageRequest::default(),
                )
                .await
                .expect("the messages are listed");
            assert!(page.next_cursor.is_none(), "one page holds every message");
            messages.extend(page.items);
        }
        let view = storage
            .read(owner(project))
            .await
            .expect("the released database is read");
        let leases = view.read_leases().await.expect("the leases are read");
        drop(view);
        storage
            .close()
            .await
            .expect("the inspection storage closes");
        (messages, leases)
    };
    let directory = DataDir::acquire(data, &holder()).expect("the inspection released the data");
    let reader = open_connection(&directory, ConnectionRole::Reader, Synchronous::Normal)
        .expect("the fixture database opens read-only");
    let counts: [(i64, i64, i64); 2] = [project, OTHER].map(|name| {
        reader
            .query_row(
                "SELECT (SELECT COUNT(*) FROM runs WHERE project_id = ?1),
                        (SELECT COUNT(*) FROM leases WHERE project_id = ?1),
                        (SELECT COUNT(*) FROM intents WHERE project_id = ?1)",
                [name],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .expect("the stored work rows are counted")
    });
    Stored {
        messages,
        leases,
        counts,
    }
}

/// One invented project, ready for the joined owner to start over it.
struct Seeded {
    fixture: Fixture,
    lease: Lease,
    rows: BTreeMap<String, Record>,
    file: PathBuf,
    file_bytes: Vec<u8>,
    before: Stored,
}

impl Seeded {
    async fn new() -> Self {
        let fixture = fixture().await;
        let rows = seed_messages(&fixture).await;
        // A 1.0 message no joined read may answer from. It is addressed to the
        // agent whose list and inbox are empty in SQLite, so a reader that
        // falls back to files on an empty result is caught too.
        let file = Paths::new(fixture.root.path())
            .message_path("msg_file")
            .expect("the invented id makes a file path");
        std::fs::create_dir_all(file.parent().expect("a message file has a directory"))
            .expect("the 1.0 message directory is created");
        let file_bytes = serde_json::to_vec(&message("msg_file", "agt_2", Some("agt_5"), 60, None))
            .expect("the decoy message serializes");
        std::fs::write(&file, &file_bytes).expect("the decoy message is written");
        let lease = seed_lease(&fixture.data, &fixture.served.key).await;
        let before = stored(&fixture.data, &fixture.served.key).await;
        assert_eq!(before.messages.len(), 10);
        assert_eq!(before.leases, std::slice::from_ref(&lease));
        assert_eq!(before.counts, [(0, 1, 0), (0, 0, 0)]);
        Self {
            fixture,
            lease,
            rows,
            file,
            file_bytes,
            before,
        }
    }

    /// The listed rows, each as the reply carries it.
    fn items(&self, ids: &[&str]) -> Value {
        ids.iter()
            .map(|id| {
                let record = &self.rows[*id];
                let Entity::Message(message) = &record.entity else {
                    unreachable!("only message rows are kept");
                };
                let mut item = serde_json::to_value(message).expect("a stored message serializes");
                item["revision"] = json!(record.revision.get());
                item["position"] = json!(record.position);
                item
            })
            .collect()
    }

    /// Every session that could read messages before: each kind of owner
    /// session, and a task under its stored lease.
    fn clients(&self) -> Vec<Client> {
        let project = &self.fixture.served.key;
        let mut clients: Vec<Client> = [
            (CallerKind::Cli, SessionMode::Normal),
            (CallerKind::Web, SessionMode::Normal),
            (CallerKind::Tui, SessionMode::Normal),
            (CallerKind::Agent, SessionMode::Normal),
            (CallerKind::Mcp, SessionMode::ReadOnly),
        ]
        .into_iter()
        .map(|(kind, mode)| Client::new(session(kind, mode), owner(project), None))
        .collect();
        clients.push(Client::new(
            session(CallerKind::Cli, SessionMode::Normal),
            task_caller(project, &self.lease),
            Some(self.lease.clone()),
        ));
        clients
    }

    /// Call after the owner has stopped.
    async fn assert_unchanged(&self) {
        let data = &self.fixture.data;
        let project = &self.fixture.served.key;
        assert_eq!(stored(data, project).await, self.before);
        let (mut tasks, runs, leases, saved) = work_state(data, &owner(project)).await;
        tasks.sort();
        let untouched = vec![(HELD_TASK.to_owned(), 1), (SEEDED_TASK.to_owned(), 1)];
        assert_eq!((tasks, runs, leases, saved), (untouched, 0, 1, Some(false)));
        assert_eq!(
            std::fs::read(&self.file).expect("the decoy message is still there"),
            self.file_bytes
        );
    }
}

struct Client {
    connection: OpContext,
    record: Authenticated,
    lease: Option<Lease>,
}

impl Client {
    fn new(connection: OpContext, caller: Caller, lease: Option<Lease>) -> Self {
        let record = record(&connection, caller, lease.clone());
        Self {
            connection,
            record,
            lease,
        }
    }
}

fn task_caller(project: &str, lease: &Lease) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Task {
            identity: "task".into(),
            task: lease.task.clone(),
            run: lease.run.clone(),
            lineage: lease.lineage.clone(),
            epoch: lease.epoch,
        },
    }
}

fn paged(
    op: &str,
    mut args: Value,
    sort: &str,
    limit: u32,
    cursor: Option<&Cursor>,
) -> RequestFrame3 {
    args["sort"] = json!(sort);
    args["limit"] = json!(limit);
    args["with_count"] = json!(true);
    if let Some(cursor) = cursor {
        args["cursor"] = json!(cursor.as_str());
    }
    frame(op, args)
}

fn message_list(
    participant: Option<&str>,
    sort: &str,
    limit: u32,
    cursor: Option<&Cursor>,
) -> RequestFrame3 {
    let args = participant.map_or_else(|| json!({}), |id| json!({"agent_id": id}));
    paged("message.list", args, sort, limit, cursor)
}

fn message_inbox(
    recipient: &str,
    sort: &str,
    limit: u32,
    cursor: Option<&Cursor>,
) -> RequestFrame3 {
    paged(
        "message.inbox",
        json!({"agent_id": recipient}),
        sort,
        limit,
        cursor,
    )
}

fn next_cursor(page: &Value) -> Option<Cursor> {
    page.get("next_cursor")
        .and_then(Value::as_str)
        .map(|text| Cursor::new(text).expect("the served cursor is in bounds"))
}

async fn exercise_list_rows() {
    let seeded = Seeded::new().await;
    let fixture = &seeded.fixture;
    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.as_str();
    let asked = Cell::new(0);

    for client in seeded.clients() {
        let read = async |request: RequestFrame3| {
            result(
                answer(
                    &served_facts(project, client.lease.as_ref(), NOW),
                    &client.connection,
                    Some(&client.record),
                    &request,
                    &asked,
                    |caller, work| runtime.read(caller, work),
                )
                .await,
            )
        };
        // Sent or received by `agt_1`, delivered and expired rows included.
        for (sort, order) in [
            (
                "default",
                ["msg_b", "msg_c", "msg_e", "msg_d", "msg_f", "msg_a"],
            ),
            ("id", ["msg_a", "msg_b", "msg_c", "msg_d", "msg_e", "msg_f"]),
        ] {
            let mut cursor = None;
            for (index, id) in order.iter().enumerate() {
                let page = read(message_list(Some("agt_1"), sort, 1, cursor.as_ref())).await;
                assert_eq!(page["total"], 6);
                assert_eq!(page["items"], seeded.items(&[*id]));
                cursor = next_cursor(&page);
                assert_eq!(cursor.is_some(), index + 1 < order.len());
            }
        }

        let all = read(message_list(None, "default", 100, None)).await;
        assert_eq!(all["total"], 8);
        assert_eq!(
            all["items"],
            seeded.items(&[
                "msg_b", "msg_g", "msg_h", "msg_c", "msg_e", "msg_d", "msg_f", "msg_a"
            ])
        );
        assert_eq!(next_cursor(&all), None);

        let none = read(message_list(Some("agt_5"), "default", 100, None)).await;
        assert_eq!(none["total"], 0);
        assert_eq!(none["items"], json!([]));
        assert_eq!(next_cursor(&none), None);
    }
    // Six clients, each with two walks of six pages and two whole pages.
    assert_eq!(asked.get(), 6 * (6 + 6 + 2));
    stop_and_reopen(runtime, &fixture.data).await;
    seeded.assert_unchanged().await;
}

#[test]
fn joined_message_list_answers_every_admitted_reader_from_the_served_projects_rows() {
    within(exercise_list_rows);
}

async fn exercise_inbox_rows() {
    let seeded = Seeded::new().await;
    let fixture = &seeded.fixture;
    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.as_str();
    let asked = Cell::new(0);

    for client in seeded.clients() {
        let read = async |request: RequestFrame3, now_ms: i64| {
            result(
                answer(
                    &served_facts(project, client.lease.as_ref(), now_ms),
                    &client.connection,
                    Some(&client.record),
                    &request,
                    &asked,
                    |caller, work| runtime.read(caller, work),
                )
                .await,
            )
        };
        for (sort, order) in [
            ("default", ["msg_e", "msg_d", "msg_f"]),
            ("id", ["msg_d", "msg_e", "msg_f"]),
        ] {
            let mut cursor: Option<Cursor> = None;
            for (index, id) in order.iter().enumerate() {
                // Later pages are served after `msg_e` and `msg_f` fell due.
                let now_ms = if index == 0 { NOW } else { NOW + 1_000 };
                let page = read(message_inbox("agt_1", sort, 1, cursor.as_ref()), now_ms).await;
                assert_eq!(page["total"], 3);
                assert_eq!(page["items"], seeded.items(&[*id]));
                cursor = next_cursor(&page);
                assert_eq!(cursor.is_some(), index + 1 < order.len());
                if let Some(cursor) = &cursor {
                    assert_eq!(time::open(cursor).expect("a timed cursor").0, NOW);
                }
            }
        }

        // A new walk takes a new cutoff, one instant after `msg_f` fell due.
        let later = read(message_inbox("agt_1", "default", 100, None), NOW + 1).await;
        assert_eq!(later["total"], 2);
        assert_eq!(later["items"], seeded.items(&["msg_e", "msg_d"]));

        let other = read(message_inbox("agt_2", "default", 100, None), NOW).await;
        assert_eq!(other["total"], 1);
        assert_eq!(other["items"], seeded.items(&["msg_a"]));

        let none = read(message_inbox("agt_5", "default", 100, None), NOW).await;
        assert_eq!(none["total"], 0);
        assert_eq!(none["items"], json!([]));
        assert_eq!(next_cursor(&none), None);
    }
    // Six clients, each with two walks of three pages and three whole pages.
    assert_eq!(asked.get(), 6 * (3 + 3 + 3));
    stop_and_reopen(runtime, &fixture.data).await;
    seeded.assert_unchanged().await;

    // The same observation sees a completed intent, then a delivery mark, each
    // written through storage.
    let storage = open_storage(&fixture.data);
    storage
        .transaction(owner(project), Lane::Entities, |unit| {
            let intent = unit.add_intent(
                &IntentPayload::BlobDelete {
                    hash: "0".repeat(64),
                },
                NOW,
            )?;
            unit.finish_intent(intent.id, NOW)?;
            Ok(())
        })
        .await
        .expect("the control intent is stored");
    storage.close().await.expect("the control storage closes");
    drop(storage);
    let with_intent = stored(&fixture.data, project).await;
    assert_eq!(with_intent.counts, [(0, 1, 1), (0, 0, 0)]);

    let storage = open_storage(&fixture.data);
    let pending = seeded.rows["msg_e"].clone();
    storage
        .transaction(owner(project), Lane::Entities, move |unit| {
            let Entity::Message(message) = pending.entity else {
                unreachable!("only message rows are kept");
            };
            let marked = Message {
                status: MessageStatus::Delivered,
                delivered_at: Some(iso_from_epoch_ms(NOW)),
                ..*message
            };
            unit.update(row_of(marked), pending.revision)
        })
        .await
        .expect("the control mark is stored");
    storage.close().await.expect("the control storage closes");
    drop(storage);
    assert_ne!(
        stored(&fixture.data, project).await.messages,
        seeded.before.messages
    );
}

#[test]
fn joined_message_inbox_keeps_the_first_pages_cutoff_and_marks_nothing_delivered() {
    within(exercise_inbox_rows);
}

async fn exercise_message_refusals() {
    let seeded = Seeded::new().await;
    let fixture = &seeded.fixture;
    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.as_str();
    let held = &seeded.lease;
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let owner_record = record(&connection, owner(project), None);
    let asked = Cell::new(0);

    let first_list = message_list(Some("agt_1"), "id", 1, None);
    let first_inbox = message_inbox("agt_1", "id", 1, None);
    let mut cursors = Vec::new();
    for request in [&first_list, &first_inbox] {
        let page = result(
            answer(
                &served_facts(project, None, NOW),
                &connection,
                Some(&owner_record),
                request,
                &asked,
                |caller, work| runtime.read(caller, work),
            )
            .await,
        );
        cursors.push(next_cursor(&page).expect("more rows remain"));
    }
    let requests = [
        first_list,
        first_inbox,
        message_list(Some("agt_1"), "id", 1, Some(&cursors[0])),
        message_inbox("agt_1", "id", 1, Some(&cursors[1])),
    ];

    let other_connection = session(CallerKind::Cli, SessionMode::Normal);
    let mut older = held.clone();
    older.epoch -= 1;
    let worker_record = record(
        &connection,
        Caller {
            project: project.into(),
            ..worker()
        },
        None,
    );
    let foreign_record = record(&connection, owner(OTHER), None);
    let unbound_task = record(&connection, task_caller(project, held), None);
    let bound_task = record(&connection, task_caller(project, held), Some(held.clone()));
    let older_task = record(&connection, task_caller(project, &older), Some(older));
    let others_record = record(&other_connection, owner(project), None);

    for request in &requests {
        for (what, served_project, lease, now_ms, authenticated) in [
            ("a worker", project, None, NOW, Some(&worker_record)),
            (
                "another project's owner",
                project,
                None,
                NOW,
                Some(&foreign_record),
            ),
            (
                "another served project",
                OTHER,
                None,
                NOW,
                Some(&owner_record),
            ),
            (
                "a task with no bound lease",
                project,
                Some(held),
                NOW,
                Some(&unbound_task),
            ),
            (
                "a task at an older epoch",
                project,
                Some(held),
                NOW,
                Some(&older_task),
            ),
            (
                "a task whose lease is gone",
                project,
                None,
                NOW,
                Some(&bound_task),
            ),
            (
                "a task past its lease",
                project,
                Some(held),
                EXPIRES + 1,
                Some(&bound_task),
            ),
            (
                "another connection's record",
                project,
                None,
                NOW,
                Some(&others_record),
            ),
            ("no record", project, None, NOW, None),
        ] {
            let reply = answer(
                &served_facts(served_project, lease, now_ms),
                &connection,
                authenticated,
                request,
                &asked,
                |caller, work| runtime.read(caller, work),
            )
            .await;
            assert_refused(reply, ErrorCode::NotPermitted, what);
        }
    }

    // The writes beside these reads have no entry here.
    for request in [
        frame(
            "message.send",
            json!({"from_agent_id": "agt_1", "to_agent_id": "agt_2", "body": "Invented"}),
        ),
        frame(
            "message.broadcast",
            json!({"from_agent_id": "agt_1", "body": "Invented"}),
        ),
        frame(
            "message.mark_read",
            json!({"agent_id": "agt_1", "ids": ["msg_e"]}),
        ),
    ] {
        let reply = answer(
            &served_facts(project, None, NOW),
            &connection,
            Some(&owner_record),
            &request,
            &asked,
            |caller, work| runtime.read(caller, work),
        )
        .await;
        assert_refused(reply, ErrorCode::InvalidArguments, request.req.name());
    }
    assert_eq!(asked.get(), 2, "a refused call asks for no snapshot");

    // The supplier opens the snapshot for another caller of the same project.
    let stranger = Caller {
        principal: Principal::Owner {
            identity: "another-owner".into(),
        },
        project: project.into(),
    };
    for request in &requests {
        let reply = answer(
            &served_facts(project, None, NOW),
            &connection,
            Some(&owner_record),
            request,
            &asked,
            |_, work| runtime.read(stranger.clone(), work),
        )
        .await;
        assert_refused(reply, ErrorCode::NotPermitted, "another caller's snapshot");
    }
    stop_and_reopen(runtime, &fixture.data).await;
    seeded.assert_unchanged().await;
}

#[test]
fn a_running_joined_owner_gives_no_message_to_an_unadmitted_caller() {
    within(exercise_message_refusals);
}

async fn exercise_message_cursors() {
    let seeded = Seeded::new().await;
    let fixture = &seeded.fixture;
    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.as_str();
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let owner_record = record(&connection, owner(project), None);
    let served = served_facts(project, None, NOW);
    let asked = Cell::new(0);
    let read = async |request: RequestFrame3| {
        answer(
            &served,
            &connection,
            Some(&owner_record),
            &request,
            &asked,
            |caller, work| runtime.read(caller, work),
        )
        .await
    };

    let list_page = result(read(message_list(Some("agt_1"), "id", 1, None)).await);
    let listed = next_cursor(&list_page).expect("more listed rows remain");
    let inbox_page = result(read(message_inbox("agt_1", "id", 1, None)).await);
    let pending = next_cursor(&inbox_page).expect("more inbox rows remain");
    let garbled = Cursor::new("not-sealed").expect("the literal cursor is in bounds");

    // The stored walk judges these, so each asks for a snapshot.
    for (what, request) in [
        (
            "another recipient's inbox",
            message_inbox("agt_2", "id", 1, Some(&pending)),
        ),
        (
            "another inbox sort",
            message_inbox("agt_1", "default", 1, Some(&pending)),
        ),
        (
            "an inbox cursor on the list",
            message_list(Some("agt_1"), "id", 1, Some(&pending)),
        ),
        (
            "another participant",
            message_list(Some("agt_2"), "id", 1, Some(&listed)),
        ),
        ("no participant", message_list(None, "id", 1, Some(&listed))),
        (
            "another list sort",
            message_list(Some("agt_1"), "default", 1, Some(&listed)),
        ),
        (
            "a garbled list cursor",
            message_list(Some("agt_1"), "id", 1, Some(&garbled)),
        ),
    ] {
        let before = asked.get();
        let error = read(request).await.expect_err(what);
        assert_eq!(error, invalid_cursor_error(), "{what}");
        assert_eq!(asked.get(), before + 1, "{what}");
    }

    // The inbox walk is timed, so a cursor with no instant stops at admission.
    for (what, cursor) in [
        ("a list cursor on the inbox", &listed),
        ("a garbled inbox cursor", &garbled),
    ] {
        let before = asked.get();
        let error = read(message_inbox("agt_1", "id", 1, Some(cursor)))
            .await
            .expect_err(what);
        assert_eq!(error, invalid_cursor_error(), "{what}");
        assert_eq!(asked.get(), before, "{what}");
    }

    // The refusals leave both issued cursors usable.
    let second = result(read(message_list(Some("agt_1"), "id", 1, Some(&listed))).await);
    assert_eq!(second["items"], seeded.items(&["msg_b"]));
    let second = result(read(message_inbox("agt_1", "id", 1, Some(&pending))).await);
    assert_eq!(second["items"], seeded.items(&["msg_e"]));
    stop_and_reopen(runtime, &fixture.data).await;
    seeded.assert_unchanged().await;
}

#[test]
fn joined_message_cursors_resume_only_the_walk_that_issued_them() {
    within(exercise_message_cursors);
}

async fn exercise_sealed_message_reads() {
    let seeded = Seeded::new().await;
    let fixture = &seeded.fixture;
    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.as_str();
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let owner_record = record(&connection, owner(project), None);
    let served = served_facts(project, None, NOW);
    let asked = Cell::new(0);

    assert!(runtime.shutdown().await.workspace_outstanding.is_empty());
    for request in [
        message_list(None, "default", 100, None),
        message_inbox("agt_1", "default", 100, None),
    ] {
        let reply = answer(
            &served,
            &connection,
            Some(&owner_record),
            &request,
            &asked,
            |caller, work| runtime.read(caller, work),
        )
        .await;
        assert_refused(reply, ErrorCode::ShuttingDown, request.req.name());
    }
    assert_eq!(asked.get(), 2);
    stop_and_reopen(runtime, &fixture.data).await;
    seeded.assert_unchanged().await;
}

#[test]
fn a_sealed_joined_owner_answers_message_reads_as_shutting_down() {
    within(exercise_sealed_message_reads);
}
