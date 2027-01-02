use super::tests::{NOW, at, cli, context, list_authority, owner, reply_body, request, sqlite};
use super::*;
use orch_core::store::StorageExt;
use orch_domain::{Message, MessageChannel, MessageStatus, RemoteRef};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::StorageOptions;
use orch_infra::storage::agent::host_capability;
use orch_infra::storage::v2::FileStorage;
use orch_proto::frame::RequestId;
use serde_json::json;
use std::sync::Arc;

fn task(id: &str, status: &str, goal: &str) -> Entity {
    Entity::Task(Box::new(
        serde_json::from_value(json!({
            "id": id, "title": id, "description": "", "status": status,
            "goalId": goal, "priority": 2, "created_at": at(0), "updated_at": at(0),
            "attempts": 0, "max_attempts": 1,
        }))
        .unwrap(),
    ))
}

fn goal(id: &str, status: &str) -> Entity {
    Entity::Goal(Box::new(
        serde_json::from_value(json!({
            "id": id, "title": id, "description": "", "status": status, "created_at": at(0),
        }))
        .unwrap(),
    ))
}

fn agent(id: &str) -> Entity {
    Entity::Agent(Box::new(
        serde_json::from_value(json!({
            "id": id, "name": id, "adapter": "shell", "config": {}, "status": "idle",
            "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0, "total_runtime_ms": 0},
        }))
        .unwrap(),
    ))
}

fn team(id: &str) -> Entity {
    Entity::Team(Box::new(
        serde_json::from_value(json!({
            "id": id, "name": id, "status": "active", "members": [], "task_pool": [],
            "lead_agent_id": "agt_a", "created_at": at(0), "updated_at": at(0),
            "config": orch_domain::TeamConfig::default(),
        }))
        .unwrap(),
    ))
}

async fn read_reply<S: Storage>(
    storage: &S,
    mut request: RequestFrame3,
    id: u64,
    commit_seq: u64,
) -> Value {
    request.id = RequestId(id.try_into().unwrap());
    reply_body(
        dispatch_list_reply(
            storage,
            &list_authority(&owner(), &cli()),
            &request,
            commit_seq,
        )
        .await
        .unwrap(),
        id,
        commit_seq,
    )
}

/// The one row of `body`. `position` is what it must carry: the record's on a
/// positioned list, none on any other.
fn assert_item(body: &Value, expected: &Entity, revision: u64, position: Option<u64>) {
    let page: Page<Versioned<Positioned<Value>>> = serde_json::from_value(body.clone()).unwrap();
    assert_eq!(page.items.len(), 1);
    let mut entity = serde_json::to_value(expected).unwrap()["value"].take();
    // A local agent is listed with the host's capability; its row is not (#1228).
    if matches!(expected, Entity::Agent(row) if row.remote.is_none()) {
        entity["capabilities"] = json!([host_capability()]);
    }
    assert_eq!(page.items[0].entity.entity, entity);
    assert_eq!(page.items[0].entity.position.map(Position::get), position);
    assert_eq!(page.items[0].revision.get(), revision);
}

async fn records<S: Storage>(storage: &S, rows: &[Entity]) -> Vec<Record> {
    let snapshot = storage.read(owner()).await.unwrap();
    let mut records = Vec::new();
    for row in rows {
        records.push(snapshot.get(row.kind(), row.id()).await.unwrap().unwrap());
    }
    records
}

#[tokio::test]
async fn entity_list_replies_preserve_filtered_order_versions_and_optional_counts() {
    let rows = vec![
        task("tsk_c", "todo", "goal_a"),
        task("tsk_b", "todo", "goal_b"),
        task("tsk_d", "done", "goal_a"),
        task("tsk_a", "todo", "goal_a"),
        goal("goal_c", "active"),
        goal("goal_b", "paused"),
        goal("goal_a", "active"),
        agent("agt_z"),
        agent("agt_a"),
        team("team_z"),
        team("team_a"),
    ];
    let (storage, _root) = sqlite(rows.clone()).await;
    for row in [&rows[0], &rows[2], &rows[4], &rows[7], &rows[9]] {
        let row = row.clone();
        storage
            .transaction(owner(), Lane::Entities, move |unit| {
                let old = unit.get(row.kind(), row.id())?.unwrap();
                unit.update(row, old.revision).map(|_| ())
            })
            .await
            .unwrap();
    }
    let before = records(&storage, &rows).await;
    assert!(before[0].revision.get() > 1);

    for (op, args, changed_args, expected) in [
        (
            "task.list",
            r#""status":"todo","goal_id":"goal_a","#,
            r#""status":"todo","goal_id":"goal_b","#,
            &[3, 0][..],
        ),
        (
            "goal.tasks",
            r#""id":"goal_a","#,
            r#""id":"goal_b","#,
            &[3, 0, 2],
        ),
        (
            "goal.list",
            r#""status":"active","#,
            r#""status":"paused","#,
            &[6, 4],
        ),
        ("agent.list", "", "", &[8, 7]),
        ("team.list", "", "", &[10, 9]),
    ] {
        let mut cursor = None;
        for (page_index, &row_index) in expected.iter().enumerate() {
            let mut req = request(op, args, cursor.as_ref());
            req.page.as_mut().unwrap().with_count = page_index == 0;
            let id = 11 + page_index as u64;
            let body = read_reply(&storage, req, id, 50 + id).await;
            let position = POSITIONED_OPS
                .contains(&op)
                .then_some(before[row_index].position);
            assert_item(
                &body,
                &rows[row_index],
                before[row_index].revision.get(),
                position,
            );
            if page_index == 0 {
                assert_eq!(body["total"], expected.len(), "{op}");
            } else {
                assert!(body.get("total").is_none(), "{op}");
            }
            let page: Page<Versioned<Value>> = serde_json::from_value(body).unwrap();
            cursor = page.next_cursor;
            assert_eq!(cursor.is_some(), page_index + 1 < expected.len(), "{op}");

            if page_index == 0 {
                let mut wrong = request(op, changed_args, cursor.as_ref());
                if args == changed_args {
                    wrong.page.as_mut().unwrap().sort = Sort::Name;
                }
                assert_eq!(
                    dispatch_list_reply(&storage, &list_authority(&owner(), &cli()), &wrong, 0)
                        .await
                        .unwrap_err(),
                    invalid_cursor_error(),
                    "{op}"
                );
            }
        }
    }
    assert_eq!(records(&storage, &rows).await, before);
}

#[tokio::test]
async fn context_list_reply_preserves_live_at_across_resume_and_refuses_a_changed_instant() {
    let now = SystemClock.now_ms();
    let expires_at = now + 3_600_000;
    let rows = vec![
        context("k3", None),
        context("k2", Some(iso_from_epoch_ms(expires_at))),
        context("k0", Some(iso_from_epoch_ms(now - 3_600_000))),
        context("k1", None),
    ];
    let (storage, _root) = sqlite(rows.clone()).await;
    let before = records(&storage, &rows).await;

    let first = read_reply(&storage, request("context.list", "", None), 17, 51).await;
    assert_item(&first, &rows[3], 1, None);
    assert_eq!(first["total"], 3);
    let first: Page<Versioned<Value>> = serde_json::from_value(first).unwrap();
    let cursor = first.next_cursor.unwrap();
    let (as_of, token) = time::open(&cursor).unwrap();
    assert!((now..expires_at).contains(&as_of));

    let mut resumed = request("context.list", "", Some(&cursor));
    resumed.page.as_mut().unwrap().with_count = false;
    let second = read_reply(&storage, resumed.clone(), 18, 52).await;
    assert_item(&second, &rows[1], 1, None);
    assert!(second.get("total").is_none());
    let second: Page<Versioned<Value>> = serde_json::from_value(second).unwrap();
    let next = second.next_cursor.unwrap();
    assert_eq!(time::open(&next).unwrap().0, as_of);

    // A continuation after expiration still uses the cutoff of page one.
    let later = list_page_at(&storage, owner(), &resumed, expires_at + 1)
        .await
        .unwrap();
    assert_eq!(later.items[0].entity["key"], "k2");

    let last = read_reply(&storage, request("context.list", "", Some(&next)), 19, 53).await;
    assert_item(&last, &rows[0], 1, None);
    assert_eq!(last["total"], 3);
    assert!(last.get("next_cursor").is_none());

    let moved = time::seal(as_of + 1, token).unwrap();
    let wrong = request("context.list", "", Some(&moved));
    assert_eq!(
        dispatch_list_reply(&storage, &list_authority(&owner(), &cli()), &wrong, 54)
            .await
            .unwrap_err(),
        invalid_cursor_error()
    );
    assert_eq!(records(&storage, &rows).await, before);
}

fn mail(id: &str, to: Option<&str>, created_ms: i64, expires_at: Option<String>) -> Entity {
    Entity::Message(Box::new(Message {
        id: id.into(),
        channel: MessageChannel::Direct,
        from_agent_id: "agt_s".into(),
        to_agent_id: to.map(str::to_owned),
        subject: id.into(),
        body: "synthetic".into(),
        created_at: at(created_ms),
        expires_at,
        status: MessageStatus::Pending,
        delivered_at: None,
        team_id: None,
        reply_to: None,
    }))
}

fn delivered(mut row: Entity) -> Entity {
    let Entity::Message(message) = &mut row else {
        unreachable!("a message row")
    };
    message.status = MessageStatus::Delivered;
    row
}

/// The file reference holding `rows`.
async fn file(rows: Vec<Entity>) -> (FileStorage, tempfile::TempDir) {
    let root = tempfile::tempdir().unwrap();
    let storage = FileStorage::new(root.path());
    for row in rows {
        storage
            .transaction(owner(), Lane::Entities, move |unit| {
                unit.create(row).map(|_| ())
            })
            .await
            .unwrap();
    }
    (storage, root)
}

fn inbox(agent: &str, sort: Sort, cursor: Option<&Cursor>) -> RequestFrame3 {
    let args = format!(r#""agent_id":"{agent}","#);
    let mut frame = request("message.inbox", &args, cursor);
    frame.page.as_mut().unwrap().sort = sort;
    frame
}

/// Every id from `cursor` on, with the count each page reported. The walk is
/// held to the `pages` it should take, so that a page served again ends it.
async fn inbox_walk<S: Storage>(
    storage: &S,
    sort: Sort,
    mut cursor: Option<Cursor>,
    now_ms: i64,
    pages: usize,
) -> (Vec<String>, Vec<u64>) {
    let (mut ids, mut totals) = (Vec::new(), Vec::new());
    for _ in 0..pages {
        let frame = inbox("agt_1", sort, cursor.as_ref());
        let found = list_page_at(storage, owner(), &frame, now_ms)
            .await
            .unwrap();
        assert_eq!(found.items.len(), 1, "a full page of matches");
        totals.push(found.total.unwrap());
        ids.push(found.items[0].entity["id"].as_str().unwrap().to_owned());
        cursor = found.next_cursor;
        if cursor.is_none() {
            return (ids, totals);
        }
    }
    panic!("the walk did not end within {pages} pages: {ids:?}");
}

/// Rows that are not in the inbox of `agt_1` come first in both orders. The
/// three that are run `msg_d`, `msg_c`, `msg_b` by default and the other way
/// round by id.
fn inbox_rows() -> Vec<Entity> {
    let to = Some("agt_1");
    vec![
        mail("msg_a", to, -90_000, Some(at(-1))),
        mail("msg_aa", Some("agt_2"), -80_000, None),
        mail("msg_ab", None, -70_000, None),
        delivered(mail("msg_ac", to, -60_000, None)),
        mail("msg_d", to, -50_000, Some(at(0))),
        mail("msg_c", to, -40_000, Some(at(5_000))),
        mail("msg_b", to, -30_000, None),
    ]
}

async fn inbox_walk_holds_its_instant<S: Storage>(storage: &S) {
    let later = NOW + 10_000;
    for (sort, expected) in [
        (Sort::Default, ["msg_d", "msg_c", "msg_b"]),
        (Sort::Id, ["msg_b", "msg_c", "msg_d"]),
    ] {
        // An expiry equal to the instant of the first page is still pending.
        let (ids, totals) = inbox_walk(storage, sort, None, NOW, 3).await;
        assert_eq!(ids, expected, "{sort:?}");
        assert_eq!(totals, [3, 3, 3], "{sort:?}");

        // Later pages keep that instant after two of the three have expired.
        let first = list_page_at(storage, owner(), &inbox("agt_1", sort, None), NOW)
            .await
            .unwrap();
        let cursor = first.next_cursor.unwrap();
        assert_eq!(time::open(&cursor).unwrap().0, NOW);
        let (ids, totals) = inbox_walk(storage, sort, Some(cursor), later, 2).await;
        assert_eq!(ids, expected[1..], "{sort:?}");
        assert_eq!(totals, [3, 3], "{sort:?}");
    }
    let (ids, _) = inbox_walk(storage, Sort::Default, None, NOW + 1, 2).await;
    assert_eq!(ids, ["msg_c", "msg_b"]);
    let (ids, totals) = inbox_walk(storage, Sort::Default, None, later, 1).await;
    assert_eq!((ids, totals), (vec!["msg_b".to_owned()], vec![1]));

    let first = list_page_at(storage, owner(), &inbox("agt_1", Sort::Id, None), NOW)
        .await
        .unwrap();
    let cursor = first.next_cursor.unwrap();
    let (_, token) = time::open(&cursor).unwrap();
    let moved = time::seal(NOW + 1, token).unwrap();
    let unsealed = Cursor::new(token.to_owned()).unwrap();
    for (frame, what) in [
        (inbox("agt_2", Sort::Id, Some(&cursor)), "another recipient"),
        (inbox("agt_1", Sort::Default, Some(&cursor)), "another sort"),
        (inbox("agt_1", Sort::Id, Some(&moved)), "another instant"),
        (inbox("agt_1", Sort::Id, Some(&unsealed)), "no instant"),
        (request("message.list", "", Some(&cursor)), "another list"),
    ] {
        let error = list_page_at(storage, owner(), &frame, NOW)
            .await
            .expect_err(what);
        assert_eq!(error, invalid_cursor_error(), "{what}");
    }
}

#[tokio::test]
async fn an_inbox_walk_filters_before_it_counts_and_keeps_the_instant_of_its_first_page() {
    let rows = inbox_rows();
    let (storage, _root) = sqlite(rows.clone()).await;
    inbox_walk_holds_its_instant(&storage).await;
    let (storage, _root) = file(rows).await;
    inbox_walk_holds_its_instant(&storage).await;
}

/// Two messages in the inbox of `agt_1`. The first by id, whose id of `bytes`
/// bytes anchors the cursor of the first page, and one after it.
fn anchored_rows(bytes: usize) -> (String, Vec<Entity>) {
    let anchor = format!("msg_{}", "a".repeat(bytes - 4));
    let rows = vec![
        mail(&anchor, Some("agt_1"), -50_000, None),
        mail("msg_z", Some("agt_1"), -40_000, None),
    ];
    (anchor, rows)
}

/// A SQLite cursor carries its anchor's id, and an inbox adds the instant to
/// it: 221 bytes of id are the most that leave the wire limit room for both.
#[tokio::test]
async fn an_inbox_walk_continues_after_the_longest_anchor_its_cursor_can_carry() {
    let (anchor, rows) = anchored_rows(221);
    let (storage, _root) = sqlite(rows).await;
    let (ids, totals) = inbox_walk(&storage, Sort::Id, None, NOW, 2).await;
    assert_eq!(
        (ids, totals),
        (vec![anchor, "msg_z".to_owned()], vec![2, 2])
    );
}

#[tokio::test]
async fn an_inbox_page_whose_anchor_is_one_byte_longer_is_refused_whole() {
    let (_, rows) = anchored_rows(222);
    let (storage, _root) = sqlite(rows).await;
    let refused = list_page_at(&storage, owner(), &inbox("agt_1", Sort::Id, None), NOW)
        .await
        .expect_err("the next cursor does not fit");
    assert_eq!(refused, refuse("the next cursor would exceed 512 bytes"));
}

async fn inbox_reply_resumes<S: Storage>(storage: &S, rows: &[Entity], expires_at: i64) {
    let before = records(storage, rows).await;
    let started = SystemClock.now_ms();
    let first = read_reply(storage, inbox("agt_1", Sort::Default, None), 23, 61).await;
    assert_item(
        &first,
        &rows[1],
        before[1].revision.get(),
        Some(before[1].position),
    );
    assert_eq!(first["total"], 2);
    let first: Page<Versioned<Value>> = serde_json::from_value(first).unwrap();
    let cursor = first.next_cursor.unwrap();
    let as_of = time::open(&cursor).unwrap().0;
    assert!((started..expires_at).contains(&as_of));

    let mut resumed = inbox("agt_1", Sort::Default, Some(&cursor));
    resumed.page.as_mut().unwrap().with_count = false;
    let second = read_reply(storage, resumed.clone(), 24, 62).await;
    assert_item(
        &second,
        &rows[2],
        before[2].revision.get(),
        Some(before[2].position),
    );
    assert!(second.get("total").is_none());
    assert!(second.get("next_cursor").is_none());
    let later = list_page_at(storage, owner(), &resumed, expires_at + 1)
        .await
        .unwrap();
    assert_eq!(later.items[0].entity["id"], "msg_2");
    // Reading an inbox delivers nothing.
    assert_eq!(records(storage, rows).await, before);
}

#[tokio::test]
async fn inbox_list_reply_resumes_the_walk_and_leaves_messages_pending() {
    let now = SystemClock.now_ms();
    let expires_at = now + 3_600_000;
    let to = Some("agt_1");
    let rows = vec![
        mail("msg_0", to, -60_000, Some(iso_from_epoch_ms(now - 1))),
        mail("msg_1", to, -50_000, None),
        mail("msg_2", to, -40_000, Some(iso_from_epoch_ms(expires_at))),
    ];
    let (storage, _root) = sqlite(rows.clone()).await;
    inbox_reply_resumes(&storage, &rows, expires_at).await;
    let (storage, _root) = file(rows.clone()).await;
    inbox_reply_resumes(&storage, &rows, expires_at).await;
}

/// Two rows of each family, the one created first having the later id, so that a
/// position cannot be mistaken for the order of the ids.
fn positioned_rows() -> Vec<Entity> {
    let to = Some("agt_1");
    vec![
        task("tsk_b", "todo", "goal_a"),
        task("tsk_a", "todo", "goal_a"),
        goal("goal_b", "active"),
        goal("goal_a", "active"),
        agent("agt_b"),
        agent("agt_a"),
        mail("msg_b", to, -20_000, None),
        mail("msg_a", to, -10_000, None),
    ]
}

/// The six operations, each with the indices of its rows in the order of their
/// ids.
const POSITIONED_LISTS: [(&str, &str, [usize; 2]); 6] = [
    ("task.list", "", [1, 0]),
    ("goal.tasks", r#""id":"goal_a","#, [1, 0]),
    ("goal.list", "", [3, 2]),
    ("agent.list", "", [5, 4]),
    ("message.list", "", [7, 6]),
    ("message.inbox", r#""agent_id":"agt_1","#, [7, 6]),
];

/// Each of the six lists carries the stored position of each of its rows. The
/// positions of `rows` are returned.
async fn assert_record_positions<S: Storage>(storage: &S, rows: &[Entity]) -> Vec<u64> {
    let records = records(storage, rows).await;
    for (op, args, order) in POSITIONED_LISTS {
        let mut frame = request(op, args, None);
        frame.page.as_mut().unwrap().limit = 100;
        let body = read_reply(storage, frame, 31, 81).await;
        let page: Page<Versioned<Positioned<Value>>> = serde_json::from_value(body).unwrap();
        let listed: Vec<_> = page
            .items
            .iter()
            .map(|row| {
                let id = row.entity.entity["id"].as_str().unwrap().to_owned();
                (id, row.entity.position.map(Position::get))
            })
            .collect();
        let stored: Vec<_> = order
            .iter()
            .map(|&i| (rows[i].id().to_owned(), Some(records[i].position)))
            .collect();
        assert_eq!(listed, stored, "{op}");
    }
    records.iter().map(|record| record.position).collect()
}

async fn lists_carry_the_stored_position<S: Storage>(storage: &S, rows: &[Entity]) {
    let created = assert_record_positions(storage, rows).await;

    for row in rows.iter().cloned() {
        storage
            .transaction(owner(), Lane::Entities, move |unit| {
                let old = unit.get(row.kind(), row.id())?.unwrap();
                unit.update(row, old.revision).map(|_| ())
            })
            .await
            .unwrap();
    }
    assert_eq!(assert_record_positions(storage, rows).await, created);

    // The first row of each family moves behind the second.
    for row in rows.iter().step_by(2) {
        // The unit of work outlives this borrow, so it takes its own copy.
        let row = row.clone();
        storage
            .transaction(owner(), Lane::Entities, move |unit| {
                let old = unit.get(row.kind(), row.id())?.unwrap();
                unit.move_to_end(row.kind(), row.id(), old.revision)
                    .map(|_| ())
            })
            .await
            .unwrap();
    }
    let moved = assert_record_positions(storage, rows).await;
    for (index, (before, after)) in created.iter().zip(&moved).enumerate() {
        assert_eq!(after != before, index % 2 == 0, "{}", rows[index].id());
    }
}

#[tokio::test]
async fn the_six_lists_carry_the_stored_position_on_both_stores() {
    assert_eq!(POSITIONED_LISTS.map(|(op, _, _)| op), POSITIONED_OPS);
    let rows = positioned_rows();
    let (storage, _root) = sqlite(rows.clone()).await;
    lists_carry_the_stored_position(&storage, &rows).await;
    let (storage, _root) = file(rows.clone()).await;
    lists_carry_the_stored_position(&storage, &rows).await;
}

#[test]
fn a_zero_stored_position_is_refused() {
    let record = Record {
        entity: agent("agt_a"),
        revision: store::Revision::ONE,
        position: 0,
    };
    let error = versioned_with_position(&record, &owner().principal).unwrap_err();
    assert_eq!(
        (error.code, error.execution),
        (ErrorCode::General, Execution::NotExecuted)
    );
}

#[tokio::test]
async fn no_other_read_carries_a_position() {
    let run = Entity::Run(Box::new(
        serde_json::from_value(json!({
            "id": "run_a", "task_id": "tsk_a", "agent_id": "agt_a", "attempt": 1,
            "status": "preparing", "started_at": at(0), "workspace_path": "workspace",
            "prompt": "synthetic",
        }))
        .unwrap(),
    ));
    let (storage, _root) = sqlite(vec![
        task("tsk_a", "todo", "goal_a"),
        goal("goal_a", "active"),
        agent("agt_a"),
        team("team_a"),
        run,
        context("k1", None),
    ])
    .await;

    for op in ["team.list", "run.list", "context.list"] {
        let body = read_reply(&storage, request(op, "", None), 41, 91).await;
        let items = body["items"].as_array().unwrap();
        assert_eq!(items.len(), 1, "{op}");
        assert!(items[0].get("position").is_none(), "{op}");
    }
    for (op, args) in [
        ("task.get", r#""id":"tsk_a""#),
        ("goal.get", r#""id":"goal_a""#),
        ("agent.get", r#""id":"agt_a""#),
        ("team.get", r#""id":"team_a""#),
        ("run.get", r#""id":"run_a""#),
        ("context.get", r#""key":"k1""#),
    ] {
        let frame = RequestFrame3::parse(&format!(
            r#"{{"id":1,"req":{{"op":"{op}","args":{{{args}}}}}}}"#
        ))
        .unwrap();
        let reply = dispatch_get_reply(&storage, &list_authority(&owner(), &cli()), &frame, 0)
            .await
            .unwrap();
        let body = reply_body(reply, 1, 0);
        if op == "goal.get" {
            assert_eq!(body["tasks"].as_array().unwrap().len(), 1);
        }
        assert!(!body.to_string().contains("\"position\""), "{op}: {body}");
    }
}

#[tokio::test]
async fn a_page_shortened_by_the_byte_bound_still_carries_positions() {
    let wide = |id: &str| {
        let Entity::Task(mut row) = task(id, "todo", "goal_a") else {
            unreachable!("a task row")
        };
        row.description = "a".repeat(600_000);
        Entity::Task(row)
    };
    let rows = vec![wide("tsk_a"), wide("tsk_b")];
    let (storage, _root) = sqlite(rows.clone()).await;
    let stored = records(&storage, &rows).await;

    let mut cursor = None;
    for record in &stored {
        let mut frame = request("task.list", "", cursor.as_ref());
        frame.page.as_mut().unwrap().limit = 100;
        let reply = dispatch_list_reply(&storage, &list_authority(&owner(), &cli()), &frame, 0)
            .await
            .unwrap();
        let lines: Vec<_> = reply.lines().collect();
        assert_eq!(lines.len(), 1);
        assert!(lines[0].len() <= MAX_FRAME_BYTES + 1);
        let wire: Value = serde_json::from_slice(&lines[0]).unwrap();
        let page: Page<Versioned<Positioned<Value>>> =
            serde_json::from_value(wire["ok"].clone()).unwrap();
        assert_eq!(page.items.len(), 1, "two rows do not fit one frame");
        assert_eq!(
            page.items[0].entity.position.map(Position::get),
            Some(record.position)
        );
        cursor = page.next_cursor;
    }
    assert!(cursor.is_none());
}

/// `agent.list` and `agent.get` give a local agent the host's capability in
/// place of its stored list. A peer's agent keeps what it advertised, and each
/// row stays as it was stored (R142, #1228).
async fn assert_local_capability_is_a_read_property<S: Storage>(storage: &S, rows: &[Entity]) {
    let expected = [
        ("agt_local", json!([host_capability()])),
        ("agt_peer", json!(["synthetic-peer-cap"])),
    ];

    let mut frame = request("agent.list", "", None);
    frame.page.as_mut().unwrap().limit = 100;
    let body = read_reply(storage, frame, 61, 71).await;
    let listed: Vec<_> = body["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (row["id"].as_str().unwrap(), row["capabilities"].clone()))
        .collect();
    assert_eq!(listed, expected, "agent.list");

    for (id, capabilities) in &expected {
        let frame = RequestFrame3::parse(&format!(
            r#"{{"id":1,"req":{{"op":"agent.get","args":{{"id":"{id}"}}}}}}"#
        ))
        .unwrap();
        let reply = dispatch_get_reply(storage, &list_authority(&owner(), &cli()), &frame, 0)
            .await
            .unwrap();
        assert_eq!(
            &reply_body(reply, 1, 0)["agent"]["capabilities"],
            capabilities,
            "agent.get reply of {id}"
        );
        let got = dispatch_get(storage, &list_authority(&owner(), &cli()), &frame)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            &got.entity["capabilities"], capabilities,
            "agent.get of {id}"
        );
    }

    let stored: Vec<_> = records(storage, rows)
        .await
        .into_iter()
        .map(|record| record.entity)
        .collect();
    assert_eq!(stored, rows, "the reads rewrite nothing");
}

#[tokio::test]
async fn agent_reads_project_the_local_capability_after_a_reopen_on_both_stores() {
    let capable = |id: &str, capability: &str, remote: Option<RemoteRef>| {
        let Entity::Agent(mut row) = agent(id) else {
            unreachable!("an agent row")
        };
        row.capabilities = vec![capability.into()];
        row.remote = remote;
        Entity::Agent(row)
    };
    let peer = RemoteRef {
        alias: "synthetic-peer".into(),
        online: true,
    };
    let rows = vec![
        capable("agt_local", "synthetic-stored", None),
        capable("agt_peer", "synthetic-peer-cap", Some(peer)),
    ];

    let (storage, root) = sqlite(rows.clone()).await;
    storage.close().await.unwrap();
    // The handle holds the data directory's lock until it is dropped.
    drop(storage);
    let data = DataDir::acquire(
        &root.path().join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    assert_local_capability_is_a_read_property(&storage, &rows).await;
    storage.close().await.unwrap();

    let (storage, root) = file(rows.clone()).await;
    drop(storage);
    assert_local_capability_is_a_read_property(&FileStorage::new(root.path()), &rows).await;
}
