//! The walker half of P-E4 and the CLI list flags (spec R49, R10; plan T17),
//! inactive: the walk against a pager that can refuse its cursors, and against
//! the timed list executor over SQLite.

use std::cell::{Cell, RefCell};
use std::sync::Arc;

use orch_cli::list_paging::{
    ListFlagError, ListFlags, Listing, MAX_RESTARTS, WALK_PAGE_LIMIT, WalkError, walk_all,
};
use orch_core::store::{Caller, Entity, Lane, Principal, StorageExt};
use orch_core::test_support::make_run;
use orch_daemon::ops::protocol3::list_page_at;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::v3::page::{Cursor, Page, invalid_cursor_error};
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::revision::Versioned;
use orch_proto::v3::time;
use serde_json::Value;

/// A list the daemon pages by `id`, with hooks between the pages. A cursor is the
/// last id handed out, as the real one is opaque and resumes after its anchor.
struct Pager {
    rows: RefCell<Vec<String>>,
    page: usize,
    /// How many requests have been made.
    calls: Cell<usize>,
}

impl Pager {
    fn new(rows: &[&str], page: usize) -> Self {
        Self {
            rows: RefCell::new(rows.iter().map(|s| (*s).to_owned()).collect()),
            page,
            calls: Cell::new(0),
        }
    }

    fn fetch(&self, cursor: Option<Cursor>) -> Page<String> {
        self.calls.set(self.calls.get() + 1);
        let rows = self.rows.borrow();
        let after = cursor.as_ref().map(|c| c.as_str().to_owned());
        let mut rest: Vec<&String> = rows
            .iter()
            .filter(|r| after.as_deref().is_none_or(|a| r.as_str() > a))
            .collect();
        rest.sort();
        let more = rest.len() > self.page;
        let items: Vec<String> = rest.into_iter().take(self.page).cloned().collect();
        let next_cursor = more.then(|| Cursor::new(items.last().unwrap().clone()).unwrap());
        Page {
            items,
            next_cursor,
            total: None,
        }
    }
}

fn id(row: &String) -> &str {
    row
}

#[tokio::test]
async fn default_output_is_unchanged() {
    // No flag: every row, whatever the page size, not a page.
    let pager = Pager::new(&["a", "b", "c", "d", "e", "f", "g"], 3);
    let rows = walk_all(async |c| Ok(pager.fetch(c)), id).await.unwrap();
    assert_eq!(rows, ["a", "b", "c", "d", "e", "f", "g"]);
    assert_eq!(pager.calls.get(), 3, "7 rows at 3 a page");
    // An empty list is an empty walk, and a list of exactly one page is one request.
    let empty = Pager::new(&[], 3);
    assert!(
        walk_all(async |c| Ok(empty.fetch(c)), id)
            .await
            .unwrap()
            .is_empty()
    );
    let exact = Pager::new(&["a", "b", "c"], 3);
    assert_eq!(
        walk_all(async |c| Ok(exact.fetch(c)), id)
            .await
            .unwrap()
            .len(),
        3
    );
    assert_eq!(exact.calls.get(), 1);
    assert_eq!(ListFlags::default().plan(), Ok(Listing::Walk));
}

#[tokio::test]
async fn a_row_changed_during_the_walk_is_returned_once() {
    // Rows are removed behind and ahead of the walk and added both sides of it.
    let pager = Pager::new(&["b", "d", "f", "h", "j"], 2);
    let step = Cell::new(0);
    let rows = walk_all(
        async |c| {
            let page = pager.fetch(c);
            if step.get() == 0 {
                let mut rows = pager.rows.borrow_mut();
                rows.retain(|r| r != "f" && r != "b"); // one already read, one ahead
                rows.extend(["a".to_owned(), "i".to_owned()]); // one behind the cursor, one ahead
            }
            step.set(step.get() + 1);
            Ok(page)
        },
        id,
    )
    .await
    .unwrap();
    // Present throughout: d, h, j. `b` was read before it left, `a` is behind the walk,
    // `i` arrived ahead of it: each at most once, and no row twice.
    let mut sorted = rows.clone();
    sorted.dedup();
    assert_eq!(sorted, rows, "no row twice");
    for always in ["d", "h", "j"] {
        assert_eq!(rows.iter().filter(|r| *r == always).count(), 1, "{always}");
    }
    assert!(rows.windows(2).all(|w| w[0] < w[1]), "by id: {rows:?}");
}

#[tokio::test]
async fn an_invalid_cursor_starts_the_walk_again_from_the_first_page() {
    let pager = Pager::new(&["a", "b", "c", "d", "e"], 2);
    let refused = Cell::new(false);
    let firsts = Cell::new(0);
    let rows = walk_all(
        async |c| {
            if c.is_none() {
                firsts.set(firsts.get() + 1);
            }
            // The second page is evicted once.
            if c.is_some() && !refused.replace(true) {
                return Err(invalid_cursor_error());
            }
            Ok(pager.fetch(c))
        },
        id,
    )
    .await
    .unwrap();
    assert_eq!(
        rows,
        ["a", "b", "c", "d", "e"],
        "the output equals the full list after the restart"
    );
    assert_eq!(firsts.get(), 2, "it started again at the first page");
}

#[tokio::test]
async fn a_partial_list_is_never_returned_when_the_walk_cannot_finish() {
    let pager = Pager::new(&["a", "b", "c", "d", "e"], 2);
    let firsts = Cell::new(0);
    let result = walk_all(
        async |c| {
            if c.is_none() {
                firsts.set(firsts.get() + 1);
            }
            // Every resume is refused: an eviction, an expiry, or a stop, again and again.
            if c.is_some() {
                return Err(invalid_cursor_error());
            }
            Ok(pager.fetch(c))
        },
        id,
    )
    .await;
    assert_eq!(
        result,
        Err(WalkError::RestartsExhausted {
            attempts: MAX_RESTARTS + 1
        })
    );
    assert_eq!(firsts.get(), MAX_RESTARTS + 1);
    assert_eq!(MAX_RESTARTS, 3);
}

#[tokio::test]
async fn a_refused_first_page_is_not_a_restart() {
    // D-3: only a failed resume restarts. The exact pair on the very first
    // request is the daemon's answer, shown as it is, after one request.
    let calls = Cell::new(0);
    let result = walk_all(
        async |_| {
            calls.set(calls.get() + 1);
            Err::<Page<String>, _>(invalid_cursor_error())
        },
        id,
    )
    .await;
    assert_eq!(result, Err(WalkError::Daemon(invalid_cursor_error())));
    assert_eq!(calls.get(), 1, "no restart budget is spent on a first page");
    // The same refusal on a resume is still restarted and the original error is
    // not lost when the first page then answers something else.
    let calls = Cell::new(0);
    let other = ErrorBody::new(ErrorCode::General, "later", Execution::Unknown);
    let result = walk_all(
        async |c| {
            calls.set(calls.get() + 1);
            match (calls.get(), c) {
                (1, None) => Ok(Page {
                    items: vec!["a".to_owned()],
                    next_cursor: Cursor::new("a"),
                    total: None,
                }),
                (2, Some(_)) => Err(invalid_cursor_error()),
                _ => Err(other.clone()),
            }
        },
        id,
    )
    .await;
    assert_eq!(result, Err(WalkError::Daemon(other)));
    assert_eq!(calls.get(), 3);
}

#[tokio::test]
async fn an_empty_page_that_names_a_continuation_ends_the_walk() {
    // A page with no rows has nothing after it: a daemon that still hands out a
    // cursor would keep a walker reading for ever without adding a row.
    let calls = Cell::new(0);
    let result = walk_all(
        async |_| {
            calls.set(calls.get() + 1);
            assert!(calls.get() < 20, "the walk does not stop");
            Ok(Page::<String> {
                items: Vec::new(),
                next_cursor: Cursor::new(format!("c{}", calls.get())),
                total: None,
            })
        },
        id,
    )
    .await;
    assert_eq!(result, Err(WalkError::NoProgress));
    assert_eq!(calls.get(), 1, "stopped at the first empty continuation");
    // The same after some rows: nothing is shown.
    let calls = Cell::new(0);
    let result = walk_all(
        async |c| {
            calls.set(calls.get() + 1);
            Ok(match c {
                None => Page {
                    items: vec!["a".to_owned()],
                    next_cursor: Cursor::new("a"),
                    total: None,
                },
                Some(_) => Page {
                    items: Vec::new(),
                    next_cursor: Cursor::new("b"),
                    total: None,
                },
            })
        },
        id,
    )
    .await;
    assert_eq!(result, Err(WalkError::NoProgress));
    assert_eq!(calls.get(), 2);
    // An empty last page, and an empty list, are still the end and not a fault.
    let empty = Pager::new(&[], 3);
    assert!(
        walk_all(async |c| Ok(empty.fetch(c)), id)
            .await
            .unwrap()
            .is_empty()
    );
}

#[test]
fn a_continuation_that_is_not_a_cursor_cannot_be_a_page() {
    // The walker is handed decoded pages. A `next_cursor` outside 1 to 512 bytes
    // never becomes one, so the walk cannot be given it.
    for bad in [
        r#"{"items":[],"next_cursor":""}"#.to_owned(),
        format!(r#"{{"items":[],"next_cursor":"{}"}}"#, "c".repeat(513)),
        r#"{"items":[],"next_cursor":7}"#.to_owned(),
        r#"{"items":[],"next_cursor":["x"]}"#.to_owned(),
    ] {
        assert!(serde_json::from_str::<Page<String>>(&bad).is_err(), "{bad}");
    }
}

#[test]
fn a_refusal_is_shown_with_its_controls_escaped() {
    // E1: the message and the hint are the daemon's text. The walker shows them the
    // way the client does, so a control character or an escape sequence cannot
    // reach the terminal.
    let hostile = "bad\u{1b}[31m red\r\nnext\u{7}\u{9b}line";
    let error = WalkError::Daemon(
        ErrorBody::new(ErrorCode::General, hostile, Execution::Unknown).with_hint(hostile),
    );
    for shown in [error.to_string(), error.render()] {
        // The block is two lines at most: the message, and the hint under it.
        assert!(
            shown.chars().all(|c| !c.is_control() || c == '\n'),
            "control character in {shown:?}"
        );
        assert!(shown.lines().count() <= 2, "{shown:?}");
        assert!(shown.contains("bad\\u{1b}[31m red"), "{shown:?}");
    }
    assert!(
        error.render().contains("next\\u{7}\\u{9b}line"),
        "{}",
        error.render()
    );
    // The exit status is the daemon's, as the client gives it.
    assert_eq!(error.exit_code(), 1);
    // The refusals the walker makes itself render too.
    for own in [
        WalkError::OutOfOrder,
        WalkError::NoProgress,
        WalkError::RestartsExhausted { attempts: 4 },
    ] {
        assert!(own.render().starts_with("  ✕ "), "{own}");
    }
}

#[tokio::test]
async fn any_other_refusal_ends_the_walk_at_once_and_unchanged() {
    let pager = Pager::new(&["a", "b", "c", "d"], 2);
    let other = ErrorBody::new(
        ErrorCode::SnapshotExpired,
        "expired",
        Execution::NotExecuted,
    );
    let calls = Cell::new(0);
    let result = walk_all(
        async |c| {
            calls.set(calls.get() + 1);
            if c.is_some() {
                Err(other.clone())
            } else {
                Ok(pager.fetch(c))
            }
        },
        id,
    )
    .await;
    assert_eq!(result, Err(WalkError::Daemon(other.clone())));
    assert_eq!(calls.get(), 2, "no restart");
    // An `invalid_arguments` that is not the cursor refusal is not a restart either.
    let limit = ErrorBody::new(
        ErrorCode::InvalidArguments,
        "limit must be 1 to 1000",
        Execution::NotExecuted,
    );
    let result = walk_all(async |_| Err::<Page<String>, _>(limit.clone()), id).await;
    assert_eq!(result, Err(WalkError::Daemon(limit)));
}

#[tokio::test]
async fn pages_that_do_not_continue_each_other_are_not_shown() {
    // A daemon that repeats a row.
    let result = walk_all(
        async |c| {
            Ok(match c {
                None => Page {
                    items: vec!["a".to_owned(), "b".to_owned()],
                    next_cursor: Cursor::new("b"),
                    total: None,
                },
                Some(_) => Page {
                    items: vec!["b".to_owned(), "c".to_owned()],
                    next_cursor: None,
                    total: None,
                },
            })
        },
        id,
    )
    .await;
    assert_eq!(result, Err(WalkError::OutOfOrder));
    // A daemon that goes back.
    let result = walk_all(
        async |c| {
            Ok(match c {
                None => Page {
                    items: vec!["m".to_owned()],
                    next_cursor: Cursor::new("m"),
                    total: None,
                },
                Some(_) => Page {
                    items: vec!["a".to_owned()],
                    next_cursor: None,
                    total: None,
                },
            })
        },
        id,
    )
    .await;
    assert_eq!(result, Err(WalkError::OutOfOrder));
    // A daemon that issues the same cursor again, which would loop for ever.
    let calls = Cell::new(0);
    let result = walk_all(
        async |_| {
            calls.set(calls.get() + 1);
            Ok(Page {
                items: vec![format!("r{}", calls.get())],
                next_cursor: Cursor::new("same"),
                total: None,
            })
        },
        id,
    )
    .await;
    assert_eq!(result, Err(WalkError::OutOfOrder));
    assert_eq!(calls.get(), 2);
}

#[test]
fn limit_returns_one_page_and_a_cursor() {
    let plan = |limit, cursor: Option<&str>| {
        ListFlags {
            limit,
            cursor: cursor.map(str::to_owned),
        }
        .plan()
    };
    assert!(matches!(
        plan(Some(5), None),
        Ok(Listing::Page {
            limit: 5,
            cursor: None
        })
    ));
    // A cursor alone is a page of the default size.
    let Ok(Listing::Page { limit, cursor }) = plan(None, Some("tok")) else {
        panic!()
    };
    assert_eq!(
        (limit, cursor.map(|c| c.as_str().to_owned())),
        (100, Some("tok".to_owned()))
    );
    assert!(matches!(
        plan(Some(1000), None),
        Ok(Listing::Page { limit: 1000, .. })
    ));
    assert_eq!(plan(Some(0), None), Err(ListFlagError::Limit));
    assert_eq!(plan(Some(1001), None), Err(ListFlagError::Limit));
    assert_eq!(plan(None, Some("")), Err(ListFlagError::Cursor));
    assert_eq!(
        plan(None, Some(&"c".repeat(513))),
        Err(ListFlagError::Cursor)
    );
    assert_eq!(WALK_PAGE_LIMIT, 1000);
}

// -- the walker over the timed executor ------------------------------------

// 2026-01-10T00:00:00.000Z
const NOW: i64 = 1_768_003_200_000;

fn owner() -> Caller {
    Caller {
        principal: Principal::Owner {
            identity: "owner".into(),
        },
        project: "p".into(),
    }
}

/// A SQLite store holding one unfinished run of each identity.
async fn sqlite_runs(ids: &[&str]) -> (SqliteStorage, tempfile::TempDir) {
    let root = tempfile::tempdir().unwrap();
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
    for id in ids {
        let mut run = make_run();
        run.id = (*id).into();
        storage
            .transaction(owner(), Lane::Entities, move |unit| {
                unit.create(Entity::Run(Box::new(run))).map(drop)
            })
            .await
            .unwrap();
    }
    (storage, root)
}

/// `run.list --since` by the sort `id`, one row a page so that a page ends on
/// each identity.
async fn timed_page(
    storage: &SqliteStorage,
    cursor: Option<&Cursor>,
) -> Result<Page<Versioned<Value>>, ErrorBody> {
    let cursor = cursor.map_or_else(String::new, |c| format!(r#","cursor":"{}""#, c.as_str()));
    let request = RequestFrame3::parse(&format!(
        r#"{{"id":1,"req":{{"op":"run.list","args":{{"since_ms":1000,"limit":1,"sort":"id"{cursor}}}}}}}"#
    ))
    .expect("a valid frame");
    list_page_at(storage, owner(), &request, NOW).await
}

/// One request the walker made and the answer it got.
type Exchange = (Option<Cursor>, Result<Page<Versioned<Value>>, ErrorBody>);

/// Walk the timed list, keeping every exchange.
async fn timed_walk(storage: &SqliteStorage) -> (Result<Vec<String>, WalkError>, Vec<Exchange>) {
    let log = RefCell::new(Vec::new());
    let walked = walk_all(
        async |cursor| {
            let answer = timed_page(storage, cursor.as_ref()).await;
            log.borrow_mut().push((cursor, answer.clone()));
            answer
        },
        |row: &Versioned<Value>| row.entity["id"].as_str().expect("a run has an id"),
    )
    .await
    .map(|rows| {
        rows.iter()
            .map(|row| row.entity["id"].as_str().unwrap().to_owned())
            .collect()
    });
    (walked, log.into_inner())
}

fn row_ids(page: &Page<Versioned<Value>>) -> Vec<&str> {
    page.items
        .iter()
        .map(|row| row.entity["id"].as_str().unwrap())
        .collect()
}

// By the sort `id` a storage cursor holds its identity inline as two characters
// a byte: a 221-byte identity seals to a 511-byte timed cursor, and a 222-byte
// one would need 513.
#[tokio::test]
async fn a_timed_walk_whose_cursors_fit_returns_every_row() {
    let fits = "b".repeat(221);
    let (storage, _root) = sqlite_runs(&["a", &fits, "d"]).await;
    let (walked, log) = timed_walk(&storage).await;
    assert_eq!(walked.unwrap(), ["a", fits.as_str(), "d"]);
    assert_eq!(log.len(), 3);
    let longest = log[2].0.as_ref().expect("a resume");
    assert_eq!(longest.as_str().len(), 511);
}

#[tokio::test]
async fn a_timed_walk_ends_on_an_oversize_cursor_without_a_restart_or_any_row() {
    let fits = "b".repeat(221);
    let over = "c".repeat(222);
    let (storage, _root) = sqlite_runs(&["a", &fits, &over, "d"]).await;
    let (walked, log) = timed_walk(&storage).await;

    // Three requests: two pages, then the refusal. A restart would ask again
    // without a cursor.
    assert_eq!(log.len(), 3);
    assert_eq!(log[0].0, None);
    let mut resumed = None;
    for (number, rows) in [(0, ["a"]), (1, [fits.as_str()])] {
        assert_eq!(log[number].0, resumed, "request {number}");
        let page = log[number].1.as_ref().expect("an earlier page succeeded");
        assert_eq!(row_ids(page), rows);
        resumed = page.next_cursor.clone();
    }
    assert_eq!(log[2].0, resumed);
    let cursor = resumed.expect("the second page continues");
    assert_eq!(cursor.as_str().len(), 511);
    assert_eq!(time::open(&cursor).expect("a timed cursor").0, NOW);

    let refusal = ErrorBody::new(
        ErrorCode::InvalidArguments,
        "the next cursor would exceed 512 bytes",
        Execution::NotExecuted,
    );
    assert_eq!(log[2].1, Err(refusal.clone()));
    // The executor's refusal, unchanged, and none of the rows already read.
    assert_eq!(walked, Err(WalkError::Daemon(refusal)));
}

/// Issue 1091, P13: a disabled harness for what a command would receive. The
/// authorized dispatcher reads SQLite, the protocol 3 client reassembles the
/// reply over an in-memory stream, and the walker collects the pages. The
/// decoded values are the types 1.0 renders as text and `--json`. No command
/// speaks protocol 3 yet, so rendering and a live socket are not covered.
mod bounded_replies {
    use std::cell::RefCell;
    use std::sync::Arc;

    use orch_cli::list_paging::agent::{AgentList, list_agents};
    use orch_cli::list_paging::order::Row;
    use orch_cli::list_paging::team::{TeamList, list_teams};
    use orch_cli::list_paging::{ListFlags, WALK_PAGE_LIMIT, WalkError, walk_all};
    use orch_client::{ClientError, Project, protocol3::invoke_with_transport};
    use orch_core::storage::ContextEntry;
    use orch_core::store::{Caller, Entity, EntityKind, Lane, StorageExt};
    use orch_core::test_support::make_agent;
    use orch_daemon::ops::OpContext;
    use orch_daemon::ops::authorization::Authority;
    use orch_daemon::ops::protocol3::{dispatch_get_reply, dispatch_list_reply};
    use orch_domain::remote::RemoteRef;
    use orch_domain::{Agent, Goal, Task, Team, TeamStatus};
    use orch_infra::sqlite::SqliteStorage;
    use orch_infra::storage::agent::host_capability;
    use orch_proto::bounded::{BoundedString, Id};
    use orch_proto::error::{ErrorBody, ErrorCode, Execution};
    use orch_proto::frame::MAX_FRAME_BYTES;
    use orch_proto::handshake::{
        self, CallerKind, HandshakeReply, HelloFrame, Session, SessionMode, Welcome,
    };
    use orch_proto::ndjson::{self, FrameReader};
    use orch_proto::ops::results::GoalView;
    use orch_proto::v3::page::{Cursor, Page, PageArgs, Position, Sort};
    use orch_proto::v3::response::ErrFrame3;
    use orch_proto::v3::revision::Versioned;
    use orch_proto::v3::{PROTOCOL, request::RequestFrame3, time};
    use serde_json::{Value, json};
    use tokio::io::{AsyncWriteExt as _, BufReader, DuplexStream};

    fn caller_of_the_session() -> handshake::Caller {
        handshake::Caller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: None,
        }
    }

    /// One connection: the handshake, one read request and its dispatched reply.
    fn daemon(storage: Arc<SqliteStorage>, owner: Caller) -> DuplexStream {
        let (client, server) = tokio::io::duplex(64 * 1024);
        tokio::spawn(async move {
            let (reader, mut writer) = tokio::io::split(server);
            let mut reader = FrameReader::new(BufReader::new(reader));
            let hello: HelloFrame = reader
                .read(handshake::MAX_HANDSHAKE_BYTES)
                .await
                .unwrap()
                .unwrap();
            let welcome = Welcome {
                protocol: PROTOCOL,
                binary: BoundedString::new(orch_proto::BINARY_VERSION).unwrap(),
                project_id: hello.hello.project_id,
                project_root: hello.hello.project_root,
                instance: Id::new("test-instance").unwrap(),
                pid: 1,
                compatible: true,
                stop_state: None,
            };
            ndjson::write_frame(
                &mut writer,
                &HandshakeReply::welcome(welcome),
                handshake::MAX_HANDSHAKE_BYTES,
            )
            .await
            .unwrap();
            let line = reader.read_line(MAX_FRAME_BYTES).await.unwrap().unwrap();
            let request = RequestFrame3::parse(std::str::from_utf8(&line).unwrap()).unwrap();
            let session = OpContext::new(Session {
                caller: caller_of_the_session(),
                mode: SessionMode::Normal,
            });
            let authority = Authority {
                project: "p",
                caller: &owner,
                session: Some(&session),
                lease: None,
            };
            let reply = if request.page.is_some() {
                dispatch_list_reply(&*storage, &authority, &request, 5).await
            } else {
                dispatch_get_reply(&*storage, &authority, &request, 5).await
            };
            let lines: Vec<Vec<u8>> = match &reply {
                Ok(reply) => reply.lines().collect(),
                Err(err) => {
                    let frame = ErrFrame3 {
                        id: request.id,
                        err: err.clone(),
                    };
                    vec![ndjson::encode(&frame, MAX_FRAME_BYTES).unwrap()]
                }
            };
            for line in lines {
                writer.write_all(&line).await.unwrap();
            }
        });
        client
    }

    struct Harness {
        storage: Arc<SqliteStorage>,
        project: Project,
        _root: tempfile::TempDir,
        _project_root: tempfile::TempDir,
    }

    impl Harness {
        async fn new(rows: Vec<Entity>) -> Self {
            let (storage, root) = super::sqlite_runs(&[]).await;
            storage
                .transaction(super::owner(), Lane::Entities, move |unit| {
                    for row in rows {
                        unit.create(row)?;
                    }
                    Ok(())
                })
                .await
                .unwrap();
            let project_root = tempfile::tempdir().unwrap();
            std::fs::create_dir(project_root.path().join(".orchestry")).unwrap();
            let project = Project::discover(project_root.path(), None).unwrap();
            Self {
                storage: Arc::new(storage),
                project,
                _root: root,
                _project_root: project_root,
            }
        }

        /// The `ok` of one read, or the daemon's refusal.
        async fn read(&self, request: Value) -> Result<String, ErrorBody> {
            let frame = RequestFrame3::parse(&request.to_string()).unwrap();
            let mut wire = Some(daemon(self.storage.clone(), super::owner()));
            let reply = invoke_with_transport(
                &self.project,
                &caller_of_the_session(),
                SessionMode::Normal,
                frame,
                async || Ok(wire.take().expect("one dial")),
            )
            .await;
            match reply {
                Ok(ok) => Ok(ok.ok.get().to_owned()),
                Err(ClientError::Remote(error)) => Err(error),
                Err(other) => panic!("the reply was not usable: {other}"),
            }
        }

        async fn walk_tasks(&self) -> Result<Vec<Task>, WalkError> {
            let rows = walk_all(
                async |cursor: Option<Cursor>| {
                    let mut args = json!({"limit": 1000, "sort": "id"});
                    if let Some(cursor) = cursor {
                        args["cursor"] = json!(cursor.as_str());
                    }
                    let ok = self
                        .read(json!({"id": 1, "req": {"op": "task.list", "args": args}}))
                        .await?;
                    Ok(serde_json::from_str::<Page<Versioned<Value>>>(&ok).unwrap())
                },
                |row| row.entity["id"].as_str().unwrap(),
            )
            .await?;
            Ok(rows
                .into_iter()
                .map(|row| serde_json::from_value(row.entity).unwrap())
                .collect())
        }
    }

    fn task(id: &str, text_bytes: usize) -> Task {
        serde_json::from_value(json!({
            "id": id, "title": "t \"quoted\" é", "description": "d\n".repeat(text_bytes / 2),
            "status": "todo", "priority": 2, "goalId": "goal_1",
            "created_at": "2026-01-10T00:00:00.000Z", "updated_at": "2026-01-10T00:00:00.000Z",
            "attempts": 0, "max_attempts": 3, "labels": ["a"],
        }))
        .unwrap()
    }

    fn goal() -> Goal {
        serde_json::from_value(json!({
            "id": "goal_1", "title": "g", "description": "", "status": "active",
            "created_at": "2026-01-10T00:00:00.000Z",
        }))
        .unwrap()
    }

    fn entities(tasks: &[Task]) -> Vec<Entity> {
        tasks
            .iter()
            .map(|task| Entity::Task(Box::new(task.clone())))
            .chain([Entity::Goal(Box::new(goal()))])
            .collect()
    }

    #[tokio::test]
    async fn a_walk_and_goal_get_return_the_values_1_0_renders() {
        let tasks = [
            task("tsk_1", 100),
            task("tsk_2", 500_000),
            task("tsk_3", 3 * MAX_FRAME_BYTES),
            task("tsk_4", 500_000),
            task("tsk_5", 500_000),
        ];
        let harness = Harness::new(entities(&tasks)).await;
        assert_eq!(harness.walk_tasks().await.unwrap(), tasks);

        let ok = harness
            .read(json!({"id": 1, "req": {"op": "goal.get", "args": {"id": "goal_1"}}}))
            .await
            .unwrap();
        assert!(ok.len() > MAX_FRAME_BYTES, "one answer, in parts");
        let view: GoalView = serde_json::from_str(&ok).unwrap();
        let expected = GoalView {
            goal: goal(),
            tasks: tasks.to_vec(),
            progress: None,
        };
        assert_eq!(
            serde_json::to_value(view).unwrap(),
            serde_json::to_value(expected).unwrap()
        );
    }

    #[tokio::test]
    async fn sqlite_team_walk_resumes_at_the_row_limit_and_restores_creation_order() {
        let limit = WALK_PAGE_LIMIT as usize;
        let by_id: Vec<_> = (0..=limit)
            .map(|index| {
                let id = format!("team_{index:04}");
                Team {
                    name: id.clone(),
                    id,
                    description: None,
                    status: TeamStatus::Active,
                    members: Vec::new(),
                    task_pool: Vec::new(),
                    lead_agent_id: "agt_lead".into(),
                    // The two tied rows straddle the ID page boundary. They
                    // sort first by stored text, even though their instant is later.
                    created_at: if index >= limit - 1 {
                        "2026-01-01T00:00:00Z"
                    } else {
                        "2026-01-01T00:30:00+02:00"
                    }
                    .into(),
                    updated_at: "2026-01-02T00:00:00Z".into(),
                    config: Default::default(),
                }
            })
            .collect();
        let harness = Harness::new(
            by_id
                .iter()
                .rev()
                .map(|team| Entity::Team(Box::new(team.clone())))
                .collect(),
        )
        .await;

        let expected_pages = [&by_id[..limit], &by_id[limit..]];
        let mut fetches = 0;
        let mut continuation = None;
        let listed = list_teams(ListFlags::default(), async |args| {
            let expected = expected_pages[fetches];
            assert_eq!(args.limit, WALK_PAGE_LIMIT);
            assert_eq!(args.sort, Sort::Id);
            assert!(!args.with_count);
            assert_eq!(args.cursor, continuation);
            let mut wire = json!({
                "limit": args.limit,
                "sort": args.sort,
                "with_count": args.with_count,
            });
            if let Some(cursor) = &args.cursor {
                wire["cursor"] = json!(cursor.as_str());
            }
            let body = harness
                .read(json!({"id": 1, "req": {"op": "team.list", "args": wire}}))
                .await?;
            let page: Page<Versioned<Team>> = serde_json::from_str(&body).unwrap();
            assert_eq!(page.items.len(), expected.len(), "page {fetches}");
            for (row, team) in page.items.iter().zip(expected) {
                assert_eq!(&row.entity, team, "page {fetches}");
                assert_eq!(row.revision.get(), 1);
            }
            assert_eq!(page.total, None);
            fetches += 1;
            assert_eq!(page.next_cursor.is_some(), fetches < expected_pages.len());
            continuation.clone_from(&page.next_cursor);
            Ok(page)
        })
        .await
        .unwrap();
        assert_eq!(fetches, expected_pages.len());

        let TeamList::All(teams) = listed else {
            panic!("the default list must return plain teams");
        };
        let (other_teams, tied_teams) = by_id.split_at(limit - 1);
        assert!(
            teams.iter().eq(tied_teams.iter().chain(other_teams)),
            "the complete list must contain each stored team once in creation-text and ID order"
        );
    }

    async fn typed_agent_page(
        harness: &Harness,
        page: PageArgs,
    ) -> Result<Page<Row<Agent>>, ErrorBody> {
        let mut args = json!({"limit": page.limit, "with_count": page.with_count});
        if page.sort != Sort::Default {
            args["sort"] = json!(page.sort);
        }
        if let Some(cursor) = page.cursor {
            args["cursor"] = json!(cursor.as_str());
        }
        let ok = harness
            .read(json!({"id": 1, "req": {"op": "agent.list", "args": args}}))
            .await?;
        Ok(serde_json::from_str(&ok).unwrap())
    }

    #[tokio::test]
    async fn shortened_sqlite_agent_pages_resume_and_restore_save_order() {
        // Each escaped role fits one frame, while two cannot. The unescaped
        // text of all three roles would fit, and both limits exceed one row.
        let role = "\n\"\\é".repeat(67_000);
        assert!(3 * role.len() < MAX_FRAME_BYTES);
        let encoded_role = serde_json::to_vec(&role).unwrap().len();
        assert!(encoded_role < MAX_FRAME_BYTES && 2 * encoded_role > MAX_FRAME_BYTES);

        let [a, b, c] = ["agt_a", "agt_b", "agt_c"].map(|id| Agent {
            id: id.into(),
            name: id.into(),
            role: Some(role.clone()),
            capabilities: vec!["synthetic-stored-cap".into()],
            ..make_agent()
        });
        let mut c = c;
        c.remote = Some(RemoteRef {
            alias: "synthetic-peer".into(),
            online: true,
        });
        c.capabilities = vec!["synthetic-peer-cap".into()];
        let harness = Harness::new(
            [&b, &c, &a]
                .into_iter()
                .map(|agent| Entity::Agent(Box::new(agent.clone())))
                .collect(),
        )
        .await;
        let save_metadata = harness
            .storage
            .transaction(super::owner(), Lane::Entities, |unit| {
                let b = unit.get(EntityKind::Agent, "agt_b")?.unwrap();
                let b = unit.move_to_end(EntityKind::Agent, "agt_b", b.revision)?;
                let c = unit.get(EntityKind::Agent, "agt_c")?.unwrap();
                let a = unit.get(EntityKind::Agent, "agt_a")?.unwrap();
                Ok([c, a, b].map(|row| (row.position, row.revision.get())))
            })
            .await
            .unwrap();

        let [a, b] = [a, b].map(|mut agent| {
            agent.capabilities = vec![host_capability()];
            agent
        });
        let mut fetches = 0;
        let mut continuation = None;
        let listed = list_agents(ListFlags::default(), async |args| {
            assert_eq!(args.sort, Sort::Id);
            assert_eq!(args.limit, WALK_PAGE_LIMIT);
            assert_eq!(args.cursor, continuation);
            let expected = [&a, &b, &c][fetches];
            let page = typed_agent_page(&harness, args).await?;
            assert_eq!(
                page.items.len(),
                1,
                "the encoded byte limit shortens the page"
            );
            assert_eq!(page.items[0].entity.entity.id, expected.id);
            fetches += 1;
            assert_eq!(page.next_cursor.is_some(), fetches < 3);
            continuation.clone_from(&page.next_cursor);
            Ok(page)
        })
        .await
        .unwrap();
        assert_eq!(fetches, 3);
        let AgentList::All(agents) = listed else {
            panic!("the default list must return plain agents");
        };
        let save_order = [c, a, b];
        assert!(
            agents == save_order,
            "the complete list must preserve every field and capability in save order"
        );

        let mut resume = None;
        for (index, (expected, (position, revision))) in
            save_order.iter().zip(save_metadata).enumerate()
        {
            let mut calls = 0;
            let flags = ListFlags {
                limit: Some(3),
                cursor: resume
                    .as_ref()
                    .map(|cursor: &Cursor| cursor.as_str().to_owned()),
            };
            let listed = list_agents(flags, async |args| {
                calls += 1;
                assert_eq!(args.sort, Sort::Default);
                assert_eq!(args.limit, 3);
                assert_eq!(args.cursor, resume);
                typed_agent_page(&harness, args).await
            })
            .await
            .unwrap();
            assert_eq!(calls, 1, "one fetch per explicit page");
            let AgentList::Page(page) = listed else {
                panic!("an explicit page must keep its metadata");
            };
            assert_eq!(page.items.len(), 1, "explicit pages share the byte limit");
            let item = &page.items[0];
            assert!(
                item.entity.entity == *expected,
                "unexpected agent on page {index}"
            );
            assert_eq!(item.entity.position.map(Position::get), Some(position));
            assert_eq!(item.revision.get(), revision);
            assert_eq!(page.total, None);
            assert_eq!(page.next_cursor.is_some(), index < 2);
            resume = page.next_cursor;
        }
    }

    async fn typed_context_page(
        harness: &Harness,
        limit: u32,
        cursor: Option<&Cursor>,
    ) -> Result<Page<Versioned<ContextEntry>>, ErrorBody> {
        let mut args = json!({"limit": limit, "sort": "id"});
        if let Some(cursor) = cursor {
            args["cursor"] = json!(cursor.as_str());
        }
        let ok = harness
            .read(json!({"id": 1, "req": {"op": "context.list", "args": args}}))
            .await?;
        Ok(serde_json::from_str(&ok).unwrap())
    }

    #[tokio::test]
    async fn shortened_context_walk_restarts_after_real_cursor_eviction() {
        let entry = |key, value| ContextEntry {
            key,
            value,
            created_at: "2026-01-10T00:00:00.000Z".into(),
            updated_at: "2026-01-10T00:00:00.000Z".into(),
            ttl_ms: None,
            expires_at: None,
        };
        // A and B exceed one frame together. A and the terminal B,Z suffix
        // each fit. Z makes the first limit-two page issue a B cursor.
        let rows = [
            entry("a".repeat(65_536), "a".into()),
            entry("b".repeat(65_536), "b".repeat(950_000)),
            entry("z".into(), "z".into()),
        ];
        let harness = Harness::new(rows.iter().cloned().map(Entity::Context).collect()).await;
        let check_rows = |actual: &[Versioned<ContextEntry>], expected: &[ContextEntry]| {
            assert_eq!(actual.len(), expected.len());
            for (actual, expected) in actual.iter().zip(expected) {
                assert!(actual.entity == *expected, "Context row changed");
            }
        };
        let first_cursor = |page: &Page<Versioned<ContextEntry>>| {
            check_rows(&page.items, &rows[..1]);
            let cursor = page.next_cursor.as_ref().expect("A has a successor");
            let (_, native) = time::open(cursor).expect("a timed Context cursor");
            assert!(native.starts_with("02"), "a retained native cursor");
            cursor.clone()
        };
        let check_suffix = |page: &Page<Versioned<ContextEntry>>| {
            check_rows(&page.items, &rows[1..]);
            assert!(page.next_cursor.is_none(), "B,Z is terminal");
        };
        let check_refusal = |error: &ErrorBody| {
            assert_eq!(error.code, ErrorCode::InvalidArguments);
            assert_eq!(error.message.as_str(), "invalid cursor");
            assert_eq!(error.execution, Execution::NotExecuted);
        };

        let control = first_cursor(&typed_context_page(&harness, 1, None).await.unwrap());
        let mut victim = None;
        let mut restarted = None;
        let mut fetches = 0;
        let walked = walk_all(
            async |cursor: Option<Cursor>| {
                fetches += 1;
                match fetches {
                    1 => {
                        assert!(cursor.is_none());
                        let page = typed_context_page(&harness, 2, None).await.unwrap();
                        victim = Some(first_cursor(&page));
                        Ok(page)
                    }
                    2 => {
                        let cursor = cursor.as_ref().expect("resume the shortened page");
                        assert_eq!(Some(cursor), victim.as_ref());

                        // C, hidden B, V, then 125 fillers use all 8 MiB.
                        let first_filler =
                            first_cursor(&typed_context_page(&harness, 1, None).await.unwrap());
                        for _ in 1..125 {
                            first_cursor(&typed_context_page(&harness, 1, None).await.unwrap());
                        }
                        check_suffix(
                            &typed_context_page(&harness, 2, Some(&control))
                                .await
                                .unwrap(),
                        );

                        // One admission evicts C while V still resumes.
                        first_cursor(&typed_context_page(&harness, 1, None).await.unwrap());
                        check_refusal(
                            &typed_context_page(&harness, 2, Some(&control))
                                .await
                                .unwrap_err(),
                        );
                        check_suffix(&typed_context_page(&harness, 2, Some(cursor)).await.unwrap());

                        // Shortening admits B and A, evicting hidden B and V.
                        // F is next in issue order and must still resume.
                        first_cursor(&typed_context_page(&harness, 2, None).await.unwrap());
                        check_suffix(
                            &typed_context_page(&harness, 2, Some(&first_filler))
                                .await
                                .unwrap(),
                        );
                        let error = typed_context_page(&harness, 2, Some(cursor))
                            .await
                            .unwrap_err();
                        check_refusal(&error);
                        Err(error)
                    }
                    3 => {
                        assert!(cursor.is_none(), "restart from the first page");
                        let page = typed_context_page(&harness, 2, None).await.unwrap();
                        restarted = Some(first_cursor(&page));
                        Ok(page)
                    }
                    4 => {
                        let cursor = cursor.as_ref().expect("resume the restarted walk");
                        assert_eq!(Some(cursor), restarted.as_ref());
                        let page = typed_context_page(&harness, 2, Some(cursor)).await.unwrap();
                        check_suffix(&page);
                        Ok(page)
                    }
                    _ => panic!("expected exactly four walker fetches"),
                }
            },
            |row| &row.entity.key,
        )
        .await
        .unwrap();
        assert_eq!(fetches, 4);
        check_rows(&walked, &rows);
    }

    /// A walk that meets a row over the reply ceiling at `position` shows the
    /// daemon's refusal and no row.
    async fn over_the_ceiling(position: usize) {
        let ids = ["tsk_1", "tsk_2", "tsk_3"];
        let mut tasks = ids.map(|id| task(id, 10));
        // Escaped, this stored text is over the 96 MiB reply ceiling.
        tasks[position].description = "\u{1}".repeat(16 * 1024 * 1024 + 1);
        let harness = Harness::new(entities(&tasks)).await;
        let error = harness.walk_tasks().await.unwrap_err();
        assert_eq!(error.exit_code(), 1);
        let WalkError::Daemon(error) = error else {
            panic!("expected the daemon's refusal: {error}");
        };
        assert_eq!(
            error.message.as_str(),
            format!(
                "task {}: the result is more than the 100663296-byte local transport bound",
                ids[position]
            )
        );
    }

    #[tokio::test]
    async fn an_over_ceiling_first_row_ends_the_walk_with_exit_1_and_no_rows() {
        over_the_ceiling(0).await;
    }

    #[tokio::test]
    async fn an_over_ceiling_middle_row_ends_the_walk_with_exit_1_and_no_rows() {
        over_the_ceiling(1).await;
    }

    #[tokio::test]
    async fn an_over_ceiling_last_row_ends_the_walk_with_exit_1_and_no_rows() {
        over_the_ceiling(2).await;
    }

    /// Issue 1091, T17: `message.list` and `message.inbox` pages that the byte
    /// bound cuts below the row limit. Two encoded bodies fit one frame and
    /// three do not, although three unencoded bodies would.
    mod shortened_messages {
        use super::super::{NOW, owner};
        use super::Harness;
        use orch_cli::list_paging::message::{MessageList, list_inbox, list_messages};
        use orch_cli::list_paging::order::Row;
        use orch_cli::list_paging::{ListFlags, WALK_PAGE_LIMIT};
        use orch_core::clock::{Clock, iso_from_epoch_ms};
        use orch_core::store::{Entity, EntityKind, Lane, StorageExt};
        use orch_daemon::ops::protocol3::list_page_at;
        use orch_domain::{Message, MessageChannel, MessageStatus};
        use orch_infra::clock::SystemClock;
        use orch_proto::bounded::Id;
        use orch_proto::error::ErrorBody;
        use orch_proto::frame::MAX_FRAME_BYTES;
        use orch_proto::ops::args::{MessageInboxArgs, MessageListArgs};
        use orch_proto::v3::page::{Cursor, Page, PageArgs, Position, Sort};
        use orch_proto::v3::request::RequestFrame3;
        use orch_proto::v3::time;
        use serde_json::{Value, json};

        const ME: &str = "agt_me";

        fn me() -> Id {
            Id::new(ME).unwrap()
        }

        /// A pending message without an expiry.
        fn message(id: &str, from: &str, to: &str, age_ms: i64) -> Message {
            let body = "\n\"\\é".repeat(50_000);
            let encoded = serde_json::to_vec(&body).unwrap().len();
            assert!(3 * body.len() < MAX_FRAME_BYTES);
            assert!(2 * encoded < MAX_FRAME_BYTES && 3 * encoded > MAX_FRAME_BYTES);
            Message {
                id: id.into(),
                channel: MessageChannel::Direct,
                from_agent_id: from.into(),
                to_agent_id: Some(to.into()),
                subject: "synthetic \"é\"\n\\".into(),
                body,
                created_at: iso_from_epoch_ms(NOW - age_ms),
                expires_at: None,
                status: MessageStatus::Pending,
                delivered_at: None,
                team_id: None,
                reply_to: None,
            }
        }

        #[derive(PartialEq)]
        struct Stored {
            message: Message,
            position: u64,
            revision: u64,
        }

        struct Fixture {
            harness: Harness,
            ids: Vec<String>,
            rows: Vec<Stored>,
        }

        impl Fixture {
            /// Saves `messages` in the order given, then moves `msg_a` to the
            /// end of the save order.
            async fn new(messages: Vec<Message>) -> Self {
                let ids = messages.iter().map(|m| m.id.clone()).collect();
                let harness = Harness::new(
                    messages
                        .into_iter()
                        .map(|m| Entity::Message(Box::new(m)))
                        .collect(),
                )
                .await;
                harness
                    .storage
                    .transaction(owner(), Lane::Entities, |unit| {
                        let a = unit.get(EntityKind::Message, "msg_a")?.unwrap();
                        unit.move_to_end(EntityKind::Message, "msg_a", a.revision)
                            .map(drop)
                    })
                    .await
                    .unwrap();
                let mut fixture = Self {
                    harness,
                    ids,
                    rows: Vec::new(),
                };
                fixture.rows = fixture.stored().await;
                fixture
            }

            /// Messages that `agt_me` sent or received, and one it did not.
            async fn participant() -> Self {
                let mut rows = vec![
                    message("msg_a", ME, "agt_other", 200_000),
                    message("msg_b", "agt_other", ME, 100_000),
                    message("msg_c", "agt_other", "agt_third", 250_000),
                    message("msg_d", "agt_other", ME, 200_000),
                    message("msg_e", ME, "agt_other", 100_000),
                    message("msg_f", "agt_other", ME, 300_000),
                ];
                rows[1].status = MessageStatus::Delivered;
                rows[1].delivered_at = Some(iso_from_epoch_ms(NOW - 1));
                // `message.list` keeps an expired message.
                rows[3].expires_at = Some(iso_from_epoch_ms(NOW - 1));
                Self::new(rows).await
            }

            /// For `agt_me` at [`NOW`], `msg_b`, `msg_d`, `msg_f` and `msg_g`
            /// are not in the inbox. Since then `msg_c` and `msg_e` expired.
            async fn inbox() -> Self {
                let to_me = |id, age_ms| message(id, "agt_other", ME, age_ms);
                let mut rows = vec![
                    to_me("msg_a", 60_000),
                    to_me("msg_b", 60_000),
                    to_me("msg_c", 60_000),
                    message("msg_d", "agt_other", "agt_third", 60_000),
                    to_me("msg_e", 60_000),
                    message("msg_f", ME, "agt_other", 60_000),
                    to_me("msg_g", 60_000),
                    to_me("msg_h", 60_000),
                    to_me("msg_i", 200_000),
                    to_me("msg_j", 60_000),
                    to_me("msg_k", 300_000),
                ];
                rows[1].status = MessageStatus::Delivered;
                rows[1].delivered_at = Some(iso_from_epoch_ms(NOW - 1));
                rows[2].expires_at = Some(iso_from_epoch_ms(NOW));
                rows[4].expires_at = Some(iso_from_epoch_ms(NOW + 5_000));
                rows[6].expires_at = Some(iso_from_epoch_ms(NOW - 1));
                // About a century ahead.
                rows[7].expires_at = Some(iso_from_epoch_ms(NOW + 3_200_000_000_000));
                Self::new(rows).await
            }

            async fn stored(&self) -> Vec<Stored> {
                let ids = self.ids.clone();
                self.harness
                    .storage
                    .transaction(owner(), Lane::Entities, move |unit| {
                        ids.iter()
                            .map(|id| {
                                let record = unit.get(EntityKind::Message, id)?.unwrap();
                                let Entity::Message(message) = record.entity else {
                                    panic!("{id} is not a message");
                                };
                                Ok(Stored {
                                    message: *message,
                                    position: record.position,
                                    revision: record.revision.get(),
                                })
                            })
                            .collect()
                    })
                    .await
                    .unwrap()
            }

            fn row(&self, id: &str) -> &Stored {
                self.rows.iter().find(|row| row.message.id == id).unwrap()
            }

            fn messages(&self, ids: &[&str]) -> Vec<Message> {
                ids.iter().map(|id| self.row(id).message.clone()).collect()
            }

            /// One read through the bounded dispatcher and the protocol client.
            async fn page(
                &self,
                op: &str,
                agent: Option<&Id>,
                page: PageArgs,
            ) -> Result<Page<Row<Message>>, ErrorBody> {
                let ok = self.harness.read(request(op, agent, page)).await?;
                Ok(serde_json::from_str(&ok).unwrap())
            }

            fn check_page(&self, page: &Page<Row<Message>>, ids: &[&str], has_next: bool) {
                let found: Vec<_> = page
                    .items
                    .iter()
                    .map(|row| row.entity.entity.id.as_str())
                    .collect();
                assert_eq!(found, ids, "the rows of one page");
                for (row, id) in page.items.iter().zip(ids) {
                    let stored = self.row(id);
                    assert!(row.entity.entity == stored.message, "whole message {id}");
                    assert_eq!(
                        row.entity.position.map(Position::get),
                        Some(stored.position),
                        "position of {id}"
                    );
                    assert_eq!(row.revision.get(), stored.revision, "revision of {id}");
                }
                assert_eq!(page.total, None);
                assert_eq!(page.next_cursor.is_some(), has_next);
            }
        }

        fn request(op: &str, agent: Option<&Id>, page: PageArgs) -> Value {
            let mut args = json!({"limit": page.limit, "with_count": page.with_count});
            if let Some(agent) = agent {
                args["agent_id"] = json!(agent);
            }
            if page.sort != Sort::Default {
                args["sort"] = json!(page.sort);
            }
            if let Some(cursor) = page.cursor {
                args["cursor"] = json!(cursor.as_str());
            }
            json!({"id": 1, "req": {"op": op, "args": args}})
        }

        /// The instant that a timed cursor carries.
        fn instant(cursor: &Cursor) -> i64 {
            time::open(cursor).expect("a timed cursor").0
        }

        /// The default `list_messages` walk. Each fetch must resume the walk by
        /// ID and receive the next of `pages`.
        async fn walk_messages(fixture: &Fixture, pages: &[&[&str]]) -> MessageList {
            let mut fetches = 0;
            let mut resume = None;
            let listed = list_messages(
                MessageListArgs {
                    agent_id: Some(me()),
                },
                ListFlags::default(),
                async |args, page| {
                    assert_eq!(args.agent_id, Some(me()));
                    assert_eq!(page.sort, Sort::Id);
                    assert_eq!(page.limit, WALK_PAGE_LIMIT);
                    assert_eq!(page.cursor, resume);
                    let answer = fixture
                        .page("message.list", args.agent_id.as_ref(), page)
                        .await?;
                    fixture.check_page(&answer, pages[fetches], fetches + 1 < pages.len());
                    fetches += 1;
                    resume.clone_from(&answer.next_cursor);
                    Ok(answer)
                },
            )
            .await
            .unwrap();
            assert_eq!(fetches, pages.len());
            listed
        }

        /// The default `list_inbox` walk, and the instant of each continuation.
        ///
        /// The bounded dispatcher reads the system clock. With `first_at`, the
        /// first page is instead listed at that instant with the row count the
        /// byte bound allows, and the dispatcher serves every later page.
        async fn walk_inbox(
            fixture: &Fixture,
            pages: &[&[&str]],
            first_at: Option<i64>,
        ) -> (MessageList, Vec<i64>) {
            let mut fetches = 0;
            let mut resume = None;
            let mut instants = Vec::new();
            let listed = list_inbox(
                MessageInboxArgs { agent_id: me() },
                ListFlags::default(),
                async |args: MessageInboxArgs, mut page: PageArgs| {
                    assert_eq!(args.agent_id, me());
                    assert_eq!(page.sort, Sort::Id);
                    assert_eq!(page.limit, WALK_PAGE_LIMIT);
                    assert_eq!(page.cursor, resume);
                    let answer = match first_at {
                        Some(at) if fetches == 0 => {
                            page.limit = u32::try_from(pages[0].len()).unwrap();
                            let wire = request("message.inbox", Some(&args.agent_id), page);
                            let frame = RequestFrame3::parse(&wire.to_string()).unwrap();
                            let rows = list_page_at(&*fixture.harness.storage, owner(), &frame, at)
                                .await?;
                            serde_json::from_value(serde_json::to_value(rows).unwrap()).unwrap()
                        }
                        _ => {
                            fixture
                                .page("message.inbox", Some(&args.agent_id), page)
                                .await?
                        }
                    };
                    fixture.check_page(&answer, pages[fetches], fetches + 1 < pages.len());
                    fetches += 1;
                    resume.clone_from(&answer.next_cursor);
                    instants.extend(answer.next_cursor.as_ref().map(instant));
                    Ok(answer)
                },
            )
            .await
            .unwrap();
            assert_eq!(fetches, pages.len());
            (listed, instants)
        }

        #[tokio::test]
        async fn shortened_message_walk_resumes_id_pages_and_restores_save_order() {
            let fixture = Fixture::participant().await;

            let listed = walk_messages(
                &fixture,
                &[&["msg_a", "msg_b"], &["msg_d", "msg_e"], &["msg_f"]],
            )
            .await;

            let save_order = fixture.messages(&["msg_f", "msg_d", "msg_a", "msg_b", "msg_e"]);
            assert!(
                listed == MessageList::All(save_order),
                "every message of the participant once, in save order"
            );
        }

        #[tokio::test]
        async fn shortened_explicit_message_pages_keep_position_revision_and_cursor() {
            let fixture = Fixture::participant().await;
            let pages: [&[&str]; 3] = [&["msg_f", "msg_d"], &["msg_a", "msg_b"], &["msg_e"]];
            let mut resume: Option<Cursor> = None;

            for (index, ids) in pages.into_iter().enumerate() {
                let mut calls = 0;
                let listed = list_messages(
                    MessageListArgs {
                        agent_id: Some(me()),
                    },
                    ListFlags {
                        limit: Some(3),
                        cursor: resume.as_ref().map(|c| c.as_str().to_owned()),
                    },
                    async |args, page| {
                        calls += 1;
                        assert_eq!(page.sort, Sort::Default);
                        assert_eq!(page.limit, 3);
                        assert_eq!(page.cursor, resume);
                        fixture
                            .page("message.list", args.agent_id.as_ref(), page)
                            .await
                    },
                )
                .await
                .unwrap();

                assert_eq!(calls, 1, "one fetch for an explicit page");
                let MessageList::Page(page) = listed else {
                    panic!("an explicit page keeps its metadata");
                };
                fixture.check_page(&page, ids, index < 2);
                resume = page.next_cursor;
            }
        }

        #[tokio::test]
        async fn shortened_inbox_walk_returns_the_recipients_pending_messages_in_save_order() {
            let fixture = Fixture::inbox().await;

            let before = SystemClock.now_ms();
            let (listed, instants) = walk_inbox(
                &fixture,
                &[&["msg_a", "msg_h"], &["msg_i", "msg_j"], &["msg_k"]],
                None,
            )
            .await;
            let after = SystemClock.now_ms();

            let save_order = fixture.messages(&["msg_k", "msg_i", "msg_h", "msg_j", "msg_a"]);
            assert!(
                listed == MessageList::All(save_order),
                "every pending unexpired message of the recipient once, in save order"
            );
            assert!((before..=after).contains(&instants[0]));
            assert_eq!(instants, [instants[0]; 2], "one instant for the walk");
        }

        #[tokio::test]
        async fn shortened_inbox_walk_keeps_rows_that_expired_after_its_first_page() {
            let fixture = Fixture::inbox().await;

            let (listed, instants) = walk_inbox(
                &fixture,
                &[
                    &["msg_a", "msg_c"],
                    &["msg_e", "msg_h"],
                    &["msg_i", "msg_j"],
                    &["msg_k"],
                ],
                Some(NOW),
            )
            .await;

            assert_eq!(instants, [NOW; 3], "every cursor keeps the first instant");
            let save_order = fixture.messages(&[
                "msg_k", "msg_i", "msg_c", "msg_e", "msg_h", "msg_j", "msg_a",
            ]);
            assert!(
                listed == MessageList::All(save_order),
                "the walk evaluates expiry at its first instant"
            );
        }

        #[tokio::test]
        async fn shortened_explicit_inbox_pages_keep_position_revision_and_first_instant() {
            let fixture = Fixture::inbox().await;
            let pages: [&[&str]; 3] = [&["msg_k", "msg_i"], &["msg_h", "msg_j"], &["msg_a"]];
            let mut resume: Option<Cursor> = None;
            let mut instants = Vec::new();

            for (index, ids) in pages.into_iter().enumerate() {
                let mut calls = 0;
                let listed = list_inbox(
                    MessageInboxArgs { agent_id: me() },
                    ListFlags {
                        limit: Some(3),
                        cursor: resume.as_ref().map(|c| c.as_str().to_owned()),
                    },
                    async |args, page| {
                        calls += 1;
                        assert_eq!(page.sort, Sort::Default);
                        assert_eq!(page.limit, 3);
                        assert_eq!(page.cursor, resume);
                        fixture
                            .page("message.inbox", Some(&args.agent_id), page)
                            .await
                    },
                )
                .await
                .unwrap();

                assert_eq!(calls, 1, "one fetch for an explicit page");
                let MessageList::Page(page) = listed else {
                    panic!("an explicit page keeps its metadata");
                };
                fixture.check_page(&page, ids, index < 2);
                instants.extend(page.next_cursor.as_ref().map(instant));
                resume = page.next_cursor;
            }

            assert_eq!(instants, [instants[0]; 2], "one instant for all pages");
        }

        #[tokio::test]
        async fn shortened_message_and_inbox_reads_write_no_delivery() {
            let fixture = Fixture::inbox().await;

            walk_messages(
                &fixture,
                &[
                    &["msg_a", "msg_b"],
                    &["msg_c", "msg_e"],
                    &["msg_f", "msg_g"],
                    &["msg_h", "msg_i"],
                    &["msg_j", "msg_k"],
                ],
            )
            .await;
            // Last, so that no later read sees what this walk might write.
            walk_inbox(
                &fixture,
                &[&["msg_a", "msg_h"], &["msg_i", "msg_j"], &["msg_k"]],
                None,
            )
            .await;

            assert!(
                fixture.stored().await == fixture.rows,
                "a read changed a stored message, its revision or its position"
            );
        }
    }

    fn context_row(key: &str, value: &str) -> Entity {
        Entity::Context(ContextEntry {
            key: key.into(),
            value: value.into(),
            created_at: "2026-01-10T00:00:00.000Z".into(),
            updated_at: "2026-01-10T00:00:00.000Z".into(),
            ttl_ms: None,
            expires_at: None,
        })
    }

    /// `context.list` by the sort `id`, asking for two rows.
    async fn context_page(
        harness: &Harness,
        cursor: Option<&Cursor>,
    ) -> Result<Page<Versioned<Value>>, ErrorBody> {
        let mut args = json!({"limit": 2, "sort": "id"});
        if let Some(cursor) = cursor {
            args["cursor"] = json!(cursor.as_str());
        }
        let ok = harness
            .read(json!({"id": 1, "req": {"op": "context.list", "args": args}}))
            .await?;
        Ok(serde_json::from_str(&ok).unwrap())
    }

    /// The daemon cuts each first page to one row and holds its position. Every
    /// resume goes to a second store with the same rows that never held it, which
    /// stands for an adapter that lost the cursor. It is not a restart or an
    /// eviction of a running daemon.
    #[tokio::test]
    async fn shortened_context_walk_exhausts_on_lost_held_cursors() {
        let long = "a".repeat(2_000);
        let value = "a".repeat(600_000);
        // Both rows do not fit one frame, so a page of two is cut to one.
        assert!(2 * value.len() > MAX_FRAME_BYTES);
        let rows = || vec![context_row(&long, &value), context_row("z", &value)];
        let issuer = Harness::new(rows()).await;
        let other = Harness::new(rows()).await;

        let log = RefCell::new(Vec::new());
        let walked = walk_all(
            async |cursor: Option<Cursor>| {
                assert!(log.borrow().len() < 8, "a ninth request");
                let harness = if cursor.is_none() { &issuer } else { &other };
                let answer = context_page(harness, cursor.as_ref()).await;
                log.borrow_mut().push((cursor, answer.clone()));
                answer
            },
            |row: &Versioned<Value>| row.entity["key"].as_str().expect("a row has a key"),
        )
        .await;

        assert_eq!(
            walked.map(|rows| rows.len()),
            Err(WalkError::RestartsExhausted { attempts: 4 })
        );
        let log = log.into_inner();
        assert_eq!(log.len(), 8);
        for (attempt, pair) in log.as_chunks::<2>().0.iter().enumerate() {
            let (first, resume) = (&pair[0], &pair[1]);
            assert_eq!(first.0, None, "attempt {attempt}");
            let page = first.1.as_ref().expect("a first page");
            assert_eq!(page.items.len(), 1, "attempt {attempt}");
            assert!(page.items[0].entity["key"] == long, "attempt {attempt}");
            assert!(page.items[0].entity["value"] == value, "attempt {attempt}");
            let next = page.next_cursor.as_ref().expect("the page continues");
            let (_, held) = time::open(next).expect("a timed cursor");
            assert_eq!(held.get(..2), Some("02"), "attempt {attempt}");

            assert_eq!(resume.0.as_ref(), Some(next), "attempt {attempt}");
            let refusal = resume.1.as_ref().expect_err("the other store refuses");
            assert_eq!(refusal.code, ErrorCode::InvalidArguments);
            assert_eq!(refusal.message.as_str(), "invalid cursor");

            // The same request succeeds where the cursor was issued.
            let rest = context_page(&issuer, Some(next))
                .await
                .expect("the issuing store still holds it");
            assert_eq!(rest.items.len(), 1, "attempt {attempt}");
            assert_eq!(rest.items[0].entity["key"], "z", "attempt {attempt}");
            assert!(rest.items[0].entity["value"] == value, "attempt {attempt}");
            assert_eq!(rest.next_cursor, None, "attempt {attempt}");
        }
    }

    mod shortened_goals {
        use super::{Harness, caller_of_the_session};
        use orch_cli::list_paging::goal::{GoalList, list_goals};
        use orch_cli::list_paging::order::{Restored, Row};
        use orch_cli::list_paging::{ListFlags, WALK_PAGE_LIMIT};
        use orch_core::store::{Entity, EntityKind, Lane, StorageExt};
        use orch_daemon::ops::OpContext;
        use orch_daemon::ops::authorization::Authority;
        use orch_daemon::ops::protocol3::dispatch_list_reply;
        use orch_domain::{Goal, GoalStatus};
        use orch_proto::error::ErrorBody;
        use orch_proto::frame::MAX_FRAME_BYTES;
        use orch_proto::handshake::{Session, SessionMode};
        use orch_proto::ops::args::GoalListArgs;
        use orch_proto::v3::page::{Page, PageArgs, Position, Sort};
        use orch_proto::v3::request::RequestFrame3;
        use orch_proto::v3::response::OkFrame3;
        use serde_json::json;

        const FILTER: GoalListArgs = GoalListArgs {
            status: Some(GoalStatus::Paused),
        };

        struct Fixture {
            harness: Harness,
            // Indexed by ID order (a, b, c). Save order after the move is c, a, b.
            goals: [Goal; 3],
            positions: [u64; 3],
        }

        impl Fixture {
            async fn new() -> Self {
                let description = "\n\"\\é".repeat(67_000);
                // Unescaped text for all three fits. Each JSON row fits by
                // itself, and two escaped descriptions alone exceed the frame.
                assert!(3 * description.len() < MAX_FRAME_BYTES);
                let encoded = serde_json::to_vec(&description).unwrap().len();
                assert!(2 * encoded > MAX_FRAME_BYTES);
                let make_goal = |id: &str, status, description: String| Goal {
                    id: id.into(),
                    title: id.into(),
                    description,
                    status,
                    ..super::goal()
                };
                let goals = ["goal_a", "goal_b", "goal_c"]
                    .map(|id| make_goal(id, GoalStatus::Paused, description.clone()));
                assert!(serde_json::to_vec(&goals[0]).unwrap().len() < MAX_FRAME_BYTES);
                let [a, b, c] = &goals;
                let active = make_goal("goal_0", GoalStatus::Active, String::new());
                let achieved = make_goal("goal_bb", GoalStatus::Achieved, String::new());
                let harness = Harness::new(
                    [b, &active, c, &achieved, a]
                        .into_iter()
                        .map(|goal| Entity::Goal(Box::new(goal.clone())))
                        .collect(),
                )
                .await;
                let positions = harness
                    .storage
                    .transaction(super::super::owner(), Lane::Entities, |unit| {
                        let a = unit.get(EntityKind::Goal, "goal_a")?.unwrap();
                        let b = unit.get(EntityKind::Goal, "goal_b")?.unwrap();
                        let c = unit.get(EntityKind::Goal, "goal_c")?.unwrap();
                        let b = unit.move_to_end(EntityKind::Goal, "goal_b", b.revision)?;
                        Ok([a.position, b.position, c.position])
                    })
                    .await
                    .unwrap();
                assert!(positions[2] < positions[0] && positions[0] < positions[1]);
                Self {
                    harness,
                    goals,
                    positions,
                }
            }

            async fn page(
                &self,
                filters: GoalListArgs,
                args: PageArgs,
            ) -> Result<Page<Row<Goal>>, ErrorBody> {
                assert_eq!(filters.status, FILTER.status, "status on every fetch");
                assert!(!args.with_count);
                let mut wire = json!({
                    "status": filters.status,
                    "limit": args.limit,
                    "with_count": args.with_count,
                });
                if args.sort != Sort::Default {
                    wire["sort"] = json!(args.sort);
                }
                if let Some(cursor) = args.cursor {
                    wire["cursor"] = json!(cursor.as_str());
                }
                let request = RequestFrame3::parse(
                    &json!({"id": 1, "req": {"op": "goal.list", "args": wire}}).to_string(),
                )
                .unwrap();
                let owner = super::super::owner();
                let session = OpContext::new(Session {
                    caller: caller_of_the_session(),
                    mode: SessionMode::Normal,
                });
                let authority = Authority {
                    project: "p",
                    caller: &owner,
                    session: Some(&session),
                    lease: None,
                };
                let reply =
                    dispatch_list_reply(&*self.harness.storage, &authority, &request, 5).await?;
                let mut lines = reply.lines();
                let line = lines.next().expect("one bounded reply");
                assert!(lines.next().is_none(), "one goal fits without reply parts");
                let frame: OkFrame3 = serde_json::from_slice(&line).unwrap();
                Ok(serde_json::from_str(frame.ok.get()).unwrap())
            }

            fn check_page(&self, page: &Page<Row<Goal>>, goal_index: usize, has_next: bool) {
                assert_eq!(page.items.len(), 1, "the byte bound cuts the row limit");
                let row = &page.items[0];
                assert_eq!(row.entity.entity.id, self.goals[goal_index].id);
                assert!(
                    row.entity.entity == self.goals[goal_index],
                    "whole goal on the shortened page"
                );
                assert_eq!(
                    row.entity.position.map(Position::get),
                    Some(self.positions[goal_index])
                );
                assert_eq!(row.revision.get(), if goal_index == 1 { 2 } else { 1 });
                assert_eq!(page.total, None);
                assert_eq!(page.next_cursor.is_some(), has_next);
            }
        }

        #[tokio::test]
        async fn filtered_goal_walk_resumes_short_pages_and_restores_save_order() {
            let fixture = Fixture::new().await;
            let mut fetched = 0;
            let mut resume = None;
            let listed = list_goals(FILTER, ListFlags::default(), async |filters, args| {
                assert!(fetched < 3, "unexpected extra fetch");
                assert_eq!(args.limit, WALK_PAGE_LIMIT);
                assert_eq!(args.sort, Sort::Id);
                assert_eq!(args.cursor, resume);
                let page = fixture.page(filters, args).await?;
                fixture.check_page(&page, fetched, fetched < 2);
                fetched += 1;
                resume.clone_from(&page.next_cursor);
                Ok(page)
            })
            .await
            .unwrap();

            assert_eq!(fetched, 3);
            let GoalList::All(Restored::Legacy(goals)) = listed else {
                panic!("expected a complete list in save order");
            };
            let [a, b, c] = fixture.goals;
            assert!(goals == [c, a, b], "every matching goal once in save order");
        }

        #[tokio::test]
        async fn filtered_explicit_goal_pages_keep_the_shortened_cursor_and_revision() {
            let fixture = Fixture::new().await;
            let mut resume = None;
            for (index, goal_index) in [2, 0, 1].into_iter().enumerate() {
                let flags = ListFlags {
                    limit: Some(3),
                    cursor: resume
                        .as_ref()
                        .map(|cursor: &orch_proto::v3::page::Cursor| cursor.as_str().to_owned()),
                };
                let mut calls = 0;
                let listed = list_goals(FILTER, flags, async |filters, args| {
                    calls += 1;
                    assert_eq!(args.limit, 3);
                    assert_eq!(args.sort, Sort::Default);
                    assert_eq!(args.cursor, resume);
                    let page = fixture.page(filters, args).await?;
                    fixture.check_page(&page, goal_index, index < 2);
                    resume.clone_from(&page.next_cursor);
                    Ok(page)
                })
                .await
                .unwrap();

                assert_eq!(calls, 1, "one fetch per explicit page");
                let GoalList::Page(page) = listed else {
                    panic!("expected one page with metadata");
                };
                assert_eq!(page.items.len(), 1);
                assert!(page.items[0].entity == fixture.goals[goal_index]);
                assert_eq!(
                    page.items[0].revision.get(),
                    if goal_index == 1 { 2 } else { 1 }
                );
                assert_eq!(page.total, None);
                assert_eq!(page.next_cursor, resume);
            }
        }
    }

    mod shortened_runs {
        use super::{Harness, MAX_FRAME_BYTES};
        use crate::{NOW, make_run, owner};
        use orch_cli::list_paging::run::{RunFilters, RunList, list_runs};
        use orch_cli::list_paging::{ListFlags, WALK_PAGE_LIMIT};
        use orch_core::clock::Clock as _;
        use orch_core::store::{Entity, EntityKind, Lane, StorageExt};
        use orch_daemon::ops::protocol3::list_page_at;
        use orch_domain::Run;
        use orch_infra::clock::SystemClock;
        use orch_proto::bounded::Id;
        use orch_proto::error::{ErrorBody, ErrorCode, Execution};
        use orch_proto::frame::RequestId;
        use orch_proto::ops::{Request, args::RunListArgs};
        use orch_proto::v3::page::{Cursor, MAX_CURSOR_BYTES, Page, PageArgs, Sort};
        use orch_proto::v3::request::RequestFrame3;
        use orch_proto::v3::response::OkFrame3;
        use orch_proto::v3::revision::{Revision, Versioned};
        use orch_proto::v3::time;
        use std::num::NonZeroU64;

        const HOUR: u64 = 3_600_000;
        const ME_TASK: &str = "tsk_me";
        const ME_AGENT: &str = "agt_me";
        const OTHER_TASK: &str = "tsk_other";
        const OTHER_AGENT: &str = "agt_other";

        fn filters(since_ms: Option<u64>) -> RunFilters {
            RunFilters {
                task_id: Some(Id::new(ME_TASK).unwrap()),
                agent_id: Some(Id::new(ME_AGENT).unwrap()),
                since_ms,
            }
        }

        fn make_row(id: &str, task: &str, agent: &str, attempt: u32, start: &str) -> Run {
            Run {
                id: id.into(),
                task_id: task.into(),
                agent_id: agent.into(),
                attempt,
                started_at: format!("2026-01-{start}"),
                ..make_run()
            }
        }

        struct Fixture {
            harness: Harness,
            runs: Vec<Run>,
            updated_a: bool,
        }

        impl Fixture {
            async fn new(mut runs: Vec<Run>, small: &[&str], updated_a: bool) -> Self {
                let prompt = "\n\"\\é".repeat(50_000);
                assert!(3 * prompt.len() < MAX_FRAME_BYTES);
                assert!(3 * serde_json::to_vec(&prompt).unwrap().len() > MAX_FRAME_BYTES);
                for run in &mut runs {
                    run.prompt = if small.contains(&run.id.as_str()) {
                        "x".into()
                    } else {
                        prompt.clone()
                    };
                }
                // Check even the two largest rows with a maximum-width cursor.
                let mut by_size: Vec<_> = runs
                    .iter()
                    .map(|run| Versioned {
                        entity: run,
                        revision: Revision::new(2).unwrap(),
                    })
                    .collect();
                by_size.sort_by_cached_key(|row| {
                    std::cmp::Reverse(serde_json::to_vec(row).unwrap().len())
                });
                by_size.truncate(2);
                let body = serde_json::value::to_raw_value(&Page {
                    items: by_size,
                    next_cursor: Cursor::new("x".repeat(MAX_CURSOR_BYTES)),
                    total: None,
                })
                .unwrap();
                let frame = OkFrame3::applied(RequestId(NonZeroU64::MIN), body, 5);
                assert!(serde_json::to_vec(&frame).unwrap().len() <= MAX_FRAME_BYTES);

                let harness = Harness::new(
                    runs.iter()
                        .map(|run| Entity::Run(Box::new(run.clone())))
                        .collect(),
                )
                .await;
                if updated_a {
                    let a = runs[0].clone();
                    harness
                        .storage
                        .transaction(owner(), Lane::Entities, move |unit| {
                            let before = unit.get(EntityKind::Run, &a.id)?.unwrap();
                            unit.update(Entity::Run(Box::new(a)), before.revision)
                                .map(drop)
                        })
                        .await
                        .unwrap();
                }
                Self {
                    harness,
                    runs,
                    updated_a,
                }
            }

            async fn ordered() -> Self {
                Self::new(
                    vec![
                        make_row("run_a", ME_TASK, ME_AGENT, 5, "09T23:00:00.000Z"),
                        make_row("run_b", ME_TASK, OTHER_AGENT, 9, "10T01:00:00.000Z"),
                        make_row("run_c", ME_TASK, ME_AGENT, 1, "09T23:00:00.000Z"),
                        make_row("run_d", OTHER_TASK, ME_AGENT, 7, "09T20:00:00.000Z"),
                        make_row("run_e", ME_TASK, ME_AGENT, 2, "09T22:00:00.000Z"),
                        make_row("run_f", ME_TASK, ME_AGENT, 4, "09T21:00:00.000Z"),
                        make_row("run_g", ME_TASK, ME_AGENT, 4, "10T00:30:00.000+02:00"),
                    ],
                    &["run_b", "run_d"],
                    true,
                )
                .await
            }

            async fn timed() -> Self {
                let runs = [
                    (
                        "run_a",
                        ME_TASK,
                        ME_AGENT,
                        "09T20:00:00.000Z",
                        Some("09T23:59:59.000Z"),
                    ),
                    (
                        "run_b",
                        ME_TASK,
                        ME_AGENT,
                        "09T18:00:00.000Z",
                        Some("09T22:59:59.999Z"),
                    ),
                    (
                        "run_c",
                        ME_TASK,
                        ME_AGENT,
                        "09T21:00:00.000Z",
                        Some("09T23:50:00.000Z"),
                    ),
                    ("run_d", ME_TASK, OTHER_AGENT, "09T21:00:00.000Z", None),
                    ("run_e", ME_TASK, ME_AGENT, "09T22:00:00.000Z", None),
                    (
                        "run_f",
                        ME_TASK,
                        ME_AGENT,
                        "09T21:00:00.000Z",
                        Some("09T21:50:00.000-02:00"),
                    ),
                    (
                        "run_g",
                        ME_TASK,
                        ME_AGENT,
                        "09T18:00:00.000Z",
                        Some("10T00:30:00.000+02:00"),
                    ),
                    (
                        "run_h",
                        ME_TASK,
                        ME_AGENT,
                        "09T19:00:00.000Z",
                        Some("09T23:00:00.000Z"),
                    ),
                    ("run_j", OTHER_TASK, ME_AGENT, "09T21:00:00.000Z", None),
                    ("run_k", ME_TASK, ME_AGENT, "09T22:30:00.000Z", None),
                ]
                .into_iter()
                .map(|(id, task, agent, start, finish)| Run {
                    finished_at: finish.map(|finish| format!("2026-01-{finish}")),
                    ..make_row(id, task, agent, 1, start)
                })
                .collect();
                Self::new(runs, &[], false).await
            }

            async fn read(
                &self,
                args: RunListArgs,
                page: PageArgs,
            ) -> Result<Page<Versioned<Run>>, ErrorBody> {
                let wire = serde_json::to_value(request(args, page)).unwrap();
                let ok = self.harness.read(wire).await?;
                Ok(serde_json::from_str(&ok).unwrap())
            }

            // The dispatcher uses the system clock. Only this first page uses
            // the fixed instant, with the same row limit as the byte cut.
            async fn first_at_now(
                &self,
                args: RunListArgs,
                mut page: PageArgs,
            ) -> Result<Page<Versioned<Run>>, ErrorBody> {
                page.limit = 2;
                let wire = serde_json::to_string(&request(args, page)).unwrap();
                let frame = RequestFrame3::parse(&wire).unwrap();
                let rows = list_page_at(&*self.harness.storage, owner(), &frame, NOW).await?;
                Ok(serde_json::from_value(serde_json::to_value(rows).unwrap()).unwrap())
            }

            fn row(&self, id: &str) -> &Run {
                self.runs.iter().find(|run| run.id == id).unwrap()
            }

            fn check_page(&self, page: &Page<Versioned<Run>>, ids: &[&str], has_next: bool) {
                let found: Vec<_> = page
                    .items
                    .iter()
                    .map(|row| row.entity.id.as_str())
                    .collect();
                assert_eq!(found, ids, "rows of one page");
                for (row, id) in page.items.iter().zip(ids) {
                    assert!(&row.entity == self.row(id), "whole run {id}");
                    assert_eq!(
                        row.revision.get(),
                        if self.updated_a && *id == "run_a" {
                            2
                        } else {
                            1
                        }
                    );
                }
                assert_eq!(page.total, None);
                assert_eq!(page.next_cursor.is_some(), has_next);
            }

            fn check_walk(&self, listed: RunList, ids: &[&str]) {
                let RunList::All(runs) = listed else {
                    panic!("expected a complete run list")
                };
                assert_eq!(
                    runs.iter().map(|run| run.id.as_str()).collect::<Vec<_>>(),
                    ids
                );
                for (run, id) in runs.iter().zip(ids) {
                    assert!(run == self.row(id), "whole run {id}");
                }
            }
        }

        fn request(args: RunListArgs, page: PageArgs) -> RequestFrame3 {
            RequestFrame3 {
                id: RequestId(NonZeroU64::MIN),
                key: None,
                req: Request::RunList(args),
                expected_revision: None,
                page: Some(page),
                agent_limit: Default::default(),
            }
        }

        fn check_request(
            args: &RunListArgs,
            filter: &RunFilters,
            page: &PageArgs,
            limit: u32,
            sort: Sort,
            resume: &Option<Cursor>,
        ) {
            assert_eq!(
                args,
                &RunListArgs {
                    task_id: filter.task_id.clone(),
                    agent_id: filter.agent_id.clone(),
                    since_ms: filter.since_ms,
                    limit: None,
                }
            );
            assert_eq!(page.limit, limit);
            assert_eq!(page.sort, sort);
            assert!(!page.with_count);
            assert_eq!(&page.cursor, resume);
        }

        async fn walk(
            fixture: &Fixture,
            filter: RunFilters,
            first_at_now: bool,
            pages: &[&[&str]],
        ) -> (RunList, Vec<Cursor>) {
            let mut fetched = 0;
            let mut resume = None;
            let mut cursors = Vec::new();
            let listed = list_runs(filter.clone(), ListFlags::default(), async |args, page| {
                assert!(fetched < pages.len(), "unexpected fetch");
                check_request(&args, &filter, &page, WALK_PAGE_LIMIT, Sort::Id, &resume);
                let answer = if first_at_now && fetched == 0 {
                    fixture.first_at_now(args, page).await?
                } else {
                    fixture.read(args, page).await?
                };
                fixture.check_page(&answer, pages[fetched], fetched + 1 < pages.len());
                fetched += 1;
                resume.clone_from(&answer.next_cursor);
                cursors.extend(resume.clone());
                Ok(answer)
            })
            .await
            .unwrap();
            assert_eq!(fetched, pages.len());
            (listed, cursors)
        }

        fn instants(cursors: &[Cursor]) -> Vec<i64> {
            cursors
                .iter()
                .map(|cursor| time::open(cursor).unwrap().0)
                .collect()
        }

        #[tokio::test]
        async fn shortened_run_walk_resumes_id_pages_and_restores_start_order() {
            let fixture = Fixture::ordered().await;
            let (listed, cursors) = walk(
                &fixture,
                filters(None),
                false,
                &[&["run_a", "run_c"], &["run_e", "run_f"], &["run_g"]],
            )
            .await;
            assert_eq!(cursors.len(), 2);
            assert!(cursors.iter().all(|cursor| time::open(cursor).is_err()));
            fixture.check_walk(listed, &["run_g", "run_a", "run_c", "run_e", "run_f"]);
        }

        #[tokio::test]
        async fn shortened_explicit_run_pages_keep_the_daemon_order_and_cursor() {
            let fixture = Fixture::ordered().await;
            let task_and_agent = filters(None);
            let agent_only = RunFilters {
                task_id: None,
                ..task_and_agent.clone()
            };
            let task_pages: [&[&str]; 3] = [&["run_a", "run_f"], &["run_g", "run_e"], &["run_c"]];
            let agent_pages: [&[&str]; 3] = [
                &["run_g", "run_a"],
                &["run_c", "run_e"],
                &["run_f", "run_d"],
            ];
            for (filter, pages) in [(task_and_agent, task_pages), (agent_only, agent_pages)] {
                let mut resume: Option<Cursor> = None;
                for (index, ids) in pages.iter().enumerate() {
                    let flags = ListFlags {
                        limit: Some(3),
                        cursor: resume.as_ref().map(|c| c.as_str().to_owned()),
                    };
                    let mut fetched = None;
                    let listed = list_runs(filter.clone(), flags, async |args, page| {
                        assert!(fetched.is_none(), "one fetch per explicit page");
                        check_request(&args, &filter, &page, 3, Sort::Default, &resume);
                        let answer = fixture.read(args, page).await?;
                        fetched = Some(answer.clone());
                        Ok(answer)
                    })
                    .await
                    .unwrap();
                    let answer = fetched.expect("one explicit fetch");
                    fixture.check_page(&answer, ids, index + 1 < pages.len());
                    resume.clone_from(&answer.next_cursor);
                    assert!(
                        listed == RunList::Page(answer),
                        "explicit output keeps every row and the cursor"
                    );
                }
            }
        }

        #[tokio::test]
        async fn shortened_since_walk_keeps_the_instant_the_dispatcher_took() {
            let fixture = Fixture::timed().await;
            let before = SystemClock.now_ms();
            assert!(before > NOW + i64::try_from(HOUR).unwrap());
            let since = u64::try_from(before - (NOW - 1_800_000)).unwrap();
            let (listed, cursors) = walk(
                &fixture,
                filters(Some(since)),
                false,
                &[&["run_a", "run_c"], &["run_e", "run_f"], &["run_k"]],
            )
            .await;
            let after = SystemClock.now_ms();
            let captured = instants(&cursors);
            assert_eq!(captured.len(), 2);
            assert!((before..=after).contains(&captured[0]));
            assert_eq!(captured, [captured[0]; 2]);
            fixture.check_walk(listed, &["run_k", "run_e", "run_c", "run_f", "run_a"]);
        }

        #[tokio::test]
        async fn shortened_since_walk_keeps_runs_that_left_the_interval_after_its_first_page() {
            let fixture = Fixture::timed().await;
            assert!(SystemClock.now_ms() > NOW + i64::try_from(HOUR).unwrap());
            let (listed, cursors) = walk(
                &fixture,
                filters(Some(HOUR)),
                true,
                &[
                    &["run_a", "run_c"],
                    &["run_e", "run_f"],
                    &["run_h", "run_k"],
                ],
            )
            .await;
            assert_eq!(instants(&cursors), [NOW; 2]);
            fixture.check_walk(
                listed,
                &["run_k", "run_e", "run_c", "run_f", "run_a", "run_h"],
            );
        }

        #[tokio::test]
        async fn a_refused_run_resume_starts_again_with_a_new_instant_and_no_earlier_row() {
            let fixture = Fixture::timed().await;
            assert!(SystemClock.now_ms() > NOW + i64::try_from(HOUR).unwrap());
            let filter = filters(Some(HOUR));
            let mut fetched = 0;
            let mut resume = None;
            let listed = list_runs(
                filter.clone(),
                ListFlags::default(),
                async |mut args, page| {
                    let number = fetched;
                    fetched += 1;
                    check_request(&args, &filter, &page, WALK_PAGE_LIMIT, Sort::Id, &resume);
                    match number {
                        0 => {
                            let answer = fixture.first_at_now(args, page).await?;
                            fixture.check_page(&answer, &["run_a", "run_c"], true);
                            assert_eq!(
                                time::open(answer.next_cursor.as_ref().unwrap()).unwrap().0,
                                NOW
                            );
                            resume.clone_from(&answer.next_cursor);
                            Ok(answer)
                        }
                        1 => {
                            args.since_ms = Some(HOUR + 1);
                            let answer = fixture.read(args, page).await;
                            assert_eq!(
                                answer,
                                Err(ErrorBody::new(
                                    ErrorCode::InvalidArguments,
                                    "invalid cursor",
                                    Execution::NotExecuted,
                                )
                                .with_hint("the list changed under the walk; start again from the first page"))
                            );
                            resume = None;
                            answer
                        }
                        2 => {
                            let answer = fixture.read(args, page).await?;
                            fixture.check_page(&answer, &["run_e", "run_k"], false);
                            Ok(answer)
                        }
                        _ => panic!("unexpected fetch after restart"),
                    }
                },
            )
            .await
            .unwrap();
            assert_eq!(fetched, 3);
            fixture.check_walk(listed, &["run_k", "run_e"]);
        }
    }

    mod shortened_tasks {
        use std::num::NonZeroU64;

        use super::{
            Authority, Cursor, Entity, EntityKind, ErrorBody, Harness, Id, Lane, ListFlags,
            MAX_FRAME_BYTES, OpContext, Page, PageArgs, Position, RequestFrame3, Row, Session,
            SessionMode, Sort, StorageExt, Task, Versioned, WALK_PAGE_LIMIT, caller_of_the_session,
            dispatch_list_reply, ndjson, time,
        };
        use crate::owner;
        use orch_cli::list_paging::order::Restored;
        use orch_cli::list_paging::task::{TaskList, list_goal_tasks, list_tasks};
        use orch_core::test_support::make_task;
        use orch_domain::TaskStatus::{Done, InProgress, Todo};
        use orch_proto::frame::RequestId;
        use orch_proto::ops::Request;
        use orch_proto::ops::args::{GoalTasksArgs, TaskListArgs};
        use orch_proto::v3::page::{MAX_CURSOR_BYTES, Positioned};
        use orch_proto::v3::response::OkFrame3;
        use orch_proto::v3::revision::Revision;

        struct Fixture {
            harness: Harness,
            rows: Vec<Row<Task>>,
        }

        impl Fixture {
            async fn new() -> Self {
                const D1: &str = "2026-01-01T00:00:00.000Z";
                const D2: &str = "2026-01-02T00:00:00.000Z";
                const D3: &str = "2026-01-03T00:00:00.000Z";
                let description = "\n\"\\é".repeat(50_000);
                assert!(3 * description.len() < MAX_FRAME_BYTES);
                let tasks: Vec<_> = [
                    ("tsk_g", Todo, D3, "goal_a"),
                    ("tsk_c", Todo, D2, "goal_a"),
                    ("tsk_f", Todo, D2, "goal_b"),
                    ("tsk_e", Todo, D2, "goal_a"),
                    ("tsk_b", Done, D3, "goal_a"),
                    ("tsk_d", InProgress, D1, "goal_b"),
                    ("tsk_a", Todo, D1, "goal_a"),
                ]
                .into_iter()
                .enumerate()
                .map(|(index, (id, status, updated_at, goal))| Task {
                    id: id.into(),
                    status,
                    created_at: format!("2025-12-31T00:00:00.{index:03}Z"),
                    updated_at: updated_at.into(),
                    goal_id: Some(goal.into()),
                    description: description.clone(),
                    ..make_task()
                })
                .collect();
                let harness = Harness::new(
                    tasks
                        .iter()
                        .map(|task| Entity::Task(Box::new(task.clone())))
                        .collect(),
                )
                .await;
                let rows = harness
                    .storage
                    .transaction(owner(), Lane::Entities, move |unit| {
                        let before = unit.get(EntityKind::Task, "tsk_c")?.unwrap();
                        let moved = unit.move_to_end(EntityKind::Task, "tsk_c", before.revision)?;
                        assert_eq!(moved.revision.get(), before.revision.get() + 1);
                        tasks
                            .into_iter()
                            .map(|task| {
                                let record = unit.get(EntityKind::Task, &task.id)?.unwrap();
                                Ok(Versioned {
                                    entity: Positioned {
                                        entity: task,
                                        position: Some(Position::new(record.position).unwrap()),
                                    },
                                    revision: Revision::new(record.revision.get()).unwrap(),
                                })
                            })
                            .collect::<Result<Vec<_>, _>>()
                    })
                    .await
                    .unwrap();
                let fixture = Self { harness, rows };
                assert!(
                    fixture.row("tsk_f").entity.position < fixture.row("tsk_e").entity.position
                        && fixture.row("tsk_e").entity.position
                            < fixture.row("tsk_c").entity.position
                );
                fixture.check_frame_sizes();
                fixture
            }

            fn row(&self, id: &str) -> &Row<Task> {
                self.rows
                    .iter()
                    .find(|row| row.entity.entity.id == id)
                    .unwrap()
            }

            fn check_frame_sizes(&self) {
                let mut by_size: Vec<_> = self.rows.iter().collect();
                by_size.sort_by_cached_key(|row| serde_json::to_vec(row).unwrap().len());
                let frame_bytes = |rows: &[&Row<Task>], next_cursor| {
                    let body = serde_json::value::to_raw_value(&Page {
                        items: rows.to_vec(),
                        next_cursor,
                        total: None,
                    })
                    .unwrap();
                    let frame = OkFrame3::applied(RequestId(NonZeroU64::MIN), body, 5);
                    serde_json::to_vec(&frame).unwrap().len()
                };
                let reserve = Cursor::new("x".repeat(MAX_CURSOR_BYTES)).unwrap();
                assert!(
                    frame_bytes(&by_size[by_size.len() - 2..], Some(reserve)) <= MAX_FRAME_BYTES
                );
                assert!(frame_bytes(&by_size[..3], None) > MAX_FRAME_BYTES);
            }

            async fn read(
                &self,
                req: Request,
                page: PageArgs,
            ) -> Result<Page<Row<Task>>, ErrorBody> {
                let frame = RequestFrame3 {
                    id: RequestId(NonZeroU64::MIN),
                    key: None,
                    req,
                    expected_revision: None,
                    page: Some(page),
                    agent_limit: Default::default(),
                };
                let wire = serde_json::to_value(frame).unwrap();

                // The transport reassembles parts transparently. Check the
                // dispatcher's framing on the same unchanged fixture as well.
                let request = RequestFrame3::parse(&wire.to_string()).unwrap();
                let session = OpContext::new(Session {
                    caller: caller_of_the_session(),
                    mode: SessionMode::Normal,
                });
                let authority = Authority {
                    project: "p",
                    caller: &owner(),
                    session: Some(&session),
                    lease: None,
                };
                let reply =
                    dispatch_list_reply(&*self.harness.storage, &authority, &request, 5).await?;
                let mut lines = reply.lines();
                let line = lines.next().expect("one reply frame");
                assert!(lines.next().is_none(), "no result parts");
                let ok: OkFrame3 = ndjson::decode(&line).expect("single terminal success frame");
                assert_eq!(ok.id, request.id);

                let body = self.harness.read(wire).await?;
                let received: Page<Row<Task>> = serde_json::from_str(&body).unwrap();
                let framed: Page<Row<Task>> = serde_json::from_str(ok.ok.get()).unwrap();
                // Each dispatch can issue the cursor at a different instant.
                assert!(received.items == framed.items, "same page rows");
                assert_eq!(received.total, framed.total);
                assert_eq!(received.next_cursor.is_some(), framed.next_cursor.is_some());
                Ok(received)
            }

            fn check_page(&self, page: &Page<Row<Task>>, ids: &[&str], has_next: bool) {
                let found: Vec<_> = page
                    .items
                    .iter()
                    .map(|row| row.entity.entity.id.as_str())
                    .collect();
                assert_eq!(found, ids, "rows of one page");
                for (row, id) in page.items.iter().zip(ids) {
                    let expected = self.row(id);
                    assert!(
                        row.entity.entity == expected.entity.entity,
                        "whole task {id}"
                    );
                    assert_eq!(
                        row.entity.position, expected.entity.position,
                        "position of {id}"
                    );
                    assert_eq!(row.revision, expected.revision, "revision of {id}");
                }
                assert_eq!(page.total, None);
                assert_eq!(page.next_cursor.is_some(), has_next);
                if let Some(cursor) = &page.next_cursor {
                    assert!(cursor.as_str().starts_with("01"), "storage cursor");
                    assert!(time::open(cursor).is_err(), "untimed cursor");
                }
            }

            fn check_walk(&self, listed: TaskList, ids: &[&str]) {
                let TaskList::All(Restored::Legacy(tasks)) = listed else {
                    panic!("expected the complete list in legacy order")
                };
                assert_eq!(
                    tasks
                        .iter()
                        .map(|task| task.id.as_str())
                        .collect::<Vec<_>>(),
                    ids
                );
                for (task, id) in tasks.iter().zip(ids) {
                    assert!(task == &self.row(id).entity.entity, "whole task {id}");
                }
            }
        }

        fn check_request(page: &PageArgs, limit: u32, sort: Sort, resume: &Option<Cursor>) {
            assert_eq!(page.limit, limit);
            assert_eq!(page.sort, sort);
            assert!(!page.with_count);
            assert_eq!(&page.cursor, resume);
        }

        struct Walk<'a> {
            fixture: &'a Fixture,
            pages: &'a [&'a [&'a str]],
            fetched: usize,
            resume: Option<Cursor>,
        }

        impl<'a> Walk<'a> {
            fn new(fixture: &'a Fixture, pages: &'a [&'a [&'a str]]) -> Self {
                Self {
                    fixture,
                    pages,
                    fetched: 0,
                    resume: None,
                }
            }

            async fn fetch(
                &mut self,
                req: Request,
                page: PageArgs,
            ) -> Result<Page<Row<Task>>, ErrorBody> {
                let ids = self.pages.get(self.fetched).expect("unexpected fetch");
                check_request(&page, WALK_PAGE_LIMIT, Sort::Id, &self.resume);
                let answer = self.fixture.read(req, page).await?;
                self.fetched += 1;
                self.fixture
                    .check_page(&answer, ids, self.fetched < self.pages.len());
                self.resume.clone_from(&answer.next_cursor);
                Ok(answer)
            }

            fn check_result(self, listed: TaskList, ids: &[&str]) {
                assert_eq!(self.fetched, self.pages.len());
                self.fixture.check_walk(listed, ids);
            }
        }

        #[tokio::test]
        async fn shortened_task_walk_resumes_id_pages_and_restores_legacy_order() {
            let fixture = Fixture::new().await;
            let mut walk = Walk::new(
                &fixture,
                &[
                    &["tsk_a", "tsk_b"],
                    &["tsk_c", "tsk_d"],
                    &["tsk_e", "tsk_f"],
                    &["tsk_g"],
                ],
            );
            let filter = TaskListArgs {
                status: None,
                goal_id: None,
            };
            let listed = list_tasks(filter.clone(), ListFlags::default(), async |sent, page| {
                assert_eq!(sent, filter);
                walk.fetch(Request::TaskList(sent), page).await
            })
            .await
            .unwrap();
            walk.check_result(
                listed,
                &[
                    "tsk_d", "tsk_g", "tsk_f", "tsk_e", "tsk_c", "tsk_a", "tsk_b",
                ],
            );
        }

        #[tokio::test]
        async fn shortened_task_walk_keeps_the_status_filter_on_every_page() {
            let fixture = Fixture::new().await;
            let mut walk = Walk::new(
                &fixture,
                &[&["tsk_a", "tsk_c"], &["tsk_e", "tsk_f"], &["tsk_g"]],
            );
            let filter = TaskListArgs {
                status: Some(Todo),
                goal_id: None,
            };
            let listed = list_tasks(filter.clone(), ListFlags::default(), async |sent, page| {
                assert_eq!(sent, filter);
                walk.fetch(Request::TaskList(sent), page).await
            })
            .await
            .unwrap();
            walk.check_result(listed, &["tsk_g", "tsk_f", "tsk_e", "tsk_c", "tsk_a"]);
        }

        async fn explicit_pages(fixture: &Fixture, filter: TaskListArgs, pages: &[&[&str]]) {
            let mut resume: Option<Cursor> = None;
            for (index, ids) in pages.iter().enumerate() {
                let flags = ListFlags {
                    limit: Some(3),
                    cursor: resume.as_ref().map(|cursor| cursor.as_str().to_owned()),
                };
                let mut fetched = None;
                let listed = list_tasks(filter.clone(), flags, async |sent, page| {
                    assert!(fetched.is_none(), "one fetch per explicit page");
                    assert_eq!(sent, filter);
                    check_request(&page, 3, Sort::Default, &resume);
                    let answer = fixture.read(Request::TaskList(sent), page).await?;
                    fixture.check_page(&answer, ids, index + 1 < pages.len());
                    fetched = Some(Page {
                        items: ids
                            .iter()
                            .map(|id| {
                                let row = fixture.row(id);
                                Versioned {
                                    entity: row.entity.entity.clone(),
                                    revision: row.revision,
                                }
                            })
                            .collect(),
                        next_cursor: answer.next_cursor.clone(),
                        total: None,
                    });
                    Ok(answer)
                })
                .await
                .unwrap();
                let expected = fetched.expect("one explicit fetch");
                resume.clone_from(&expected.next_cursor);
                assert!(
                    listed == TaskList::Page(expected),
                    "explicit output keeps tasks, revisions and cursor"
                );
            }
        }

        #[tokio::test]
        async fn shortened_explicit_task_pages_resume_inside_the_default_order_tie() {
            let fixture = Fixture::new().await;
            explicit_pages(
                &fixture,
                TaskListArgs {
                    status: None,
                    goal_id: None,
                },
                &[
                    &["tsk_d", "tsk_g"],
                    &["tsk_f", "tsk_e"],
                    &["tsk_c", "tsk_a"],
                    &["tsk_b"],
                ],
            )
            .await;
        }

        #[tokio::test]
        async fn shortened_explicit_task_pages_keep_the_status_filter_and_cursor() {
            let fixture = Fixture::new().await;
            explicit_pages(
                &fixture,
                TaskListArgs {
                    status: Some(Todo),
                    goal_id: None,
                },
                &[&["tsk_g", "tsk_f"], &["tsk_e", "tsk_c"], &["tsk_a"]],
            )
            .await;
        }

        #[tokio::test]
        async fn shortened_goal_task_walk_keeps_the_goal_filter_and_restores_legacy_order() {
            let fixture = Fixture::new().await;
            let mut walk = Walk::new(
                &fixture,
                &[&["tsk_a", "tsk_b"], &["tsk_c", "tsk_e"], &["tsk_g"]],
            );
            let filter = GoalTasksArgs {
                id: Id::new("goal_a").unwrap(),
            };
            let listed =
                list_goal_tasks(filter.clone(), ListFlags::default(), async |sent, page| {
                    assert_eq!(sent, filter);
                    walk.fetch(Request::GoalTasks(sent), page).await
                })
                .await
                .unwrap();
            walk.check_result(listed, &["tsk_g", "tsk_e", "tsk_c", "tsk_a", "tsk_b"]);
        }
    }

    mod shortened_teams {
        use std::num::NonZeroU64;

        use super::{
            Cursor, Entity, EntityKind, ErrorBody, ErrorCode, Execution, Harness, Lane, ListFlags,
            MAX_FRAME_BYTES, Page, PageArgs, RequestFrame3, Sort, StorageExt, Team, TeamList,
            TeamStatus, Versioned, WALK_PAGE_LIMIT, WalkError, list_teams, time,
        };
        use crate::owner;
        use orch_cli::list_paging::team::TeamListError;
        use orch_domain::{TeamMember, TeamMemberRole};
        use orch_proto::frame::RequestId;
        use orch_proto::ops::Request;
        use orch_proto::ops::args::TeamListArgs;
        use orch_proto::v3::page::{MAX_CURSOR_BYTES, is_invalid_cursor};
        use orch_proto::v3::response::OkFrame3;
        use orch_proto::v3::revision::Revision;

        const TIED: &str = "2026-01-01T00:30:00+02:00";
        const EARLY_TEXT: &str = "2026-01-01T00:00:00Z";
        const LATE_TEXT: &str = "2026-01-02T00:00:00Z";

        fn team(id: &str, name: &str, created_at: &str, description: String) -> Team {
            Team {
                id: id.into(),
                name: name.into(),
                description: Some(description),
                status: TeamStatus::Active,
                members: vec![TeamMember {
                    agent_id: "agt_lead".into(),
                    role: TeamMemberRole::Lead,
                    joined_at: created_at.into(),
                }],
                task_pool: ["tsk_2", "tsk_1", "tsk_2"].map(String::from).to_vec(),
                lead_agent_id: "agt_lead".into(),
                created_at: created_at.into(),
                updated_at: LATE_TEXT.into(),
                config: Default::default(),
            }
        }

        async fn seed(teams: &[Team]) -> Harness {
            Harness::new(
                teams
                    .iter()
                    .map(|team| Entity::Team(Box::new(team.clone())))
                    .collect(),
            )
            .await
        }

        struct Fixture {
            harness: Harness,
            teams: [Team; 5],
        }

        impl Fixture {
            async fn new() -> Self {
                let description = "\n\"\\é".repeat(50_000);
                assert_eq!(description.len(), 250_000);
                assert_eq!(serde_json::to_vec(&description).unwrap().len(), 400_002);
                let teams = [
                    ("team_e", "v", TIED),
                    ("team_c", "x", TIED),
                    ("team_a", "z", LATE_TEXT),
                    ("team_d", "w", EARLY_TEXT),
                    ("team_b", "y", TIED),
                ]
                .map(|(id, name, created_at)| team(id, name, created_at, description.clone()));
                let harness = seed(&teams).await;
                let updated = Entity::Team(Box::new(teams[1].clone()));
                harness
                    .storage
                    .transaction(owner(), Lane::Entities, move |unit| {
                        let before = unit.get(EntityKind::Team, "team_c")?.unwrap();
                        unit.update(updated, before.revision)
                    })
                    .await
                    .unwrap();
                let fixture = Self { harness, teams };
                fixture.check_frame_sizes();
                fixture
            }

            fn team(&self, id: &str) -> &Team {
                self.teams.iter().find(|team| team.id == id).unwrap()
            }

            fn row(&self, id: &str) -> Versioned<Team> {
                Versioned {
                    entity: self.team(id).clone(),
                    revision: Revision::new(if id == "team_c" { 2 } else { 1 }).unwrap(),
                }
            }

            fn check_frame_sizes(&self) {
                let mut rows: Vec<_> = self.teams.iter().map(|team| self.row(&team.id)).collect();
                rows.sort_by_cached_key(|row| serde_json::to_vec(row).unwrap().len());
                let reserve = Cursor::new("x".repeat(MAX_CURSOR_BYTES)).unwrap();
                assert!(frame_bytes(&rows[3..], Some(reserve.clone())) <= MAX_FRAME_BYTES);
                assert!(frame_bytes(&rows[..3], None) > MAX_FRAME_BYTES);
                for row in &mut rows {
                    // This keeps the raw text length while removing JSON expansion.
                    row.entity.description = Some("x".repeat(250_000));
                }
                assert!(frame_bytes(&rows[2..], Some(reserve)) <= MAX_FRAME_BYTES);
            }

            fn check_page(&self, page: &Page<Versioned<Team>>, ids: &[&str], has_next: bool) {
                assert_eq!(
                    page.items
                        .iter()
                        .map(|row| row.entity.id.as_str())
                        .collect::<Vec<_>>(),
                    ids,
                );
                for (row, id) in page.items.iter().zip(ids) {
                    assert!(*row == self.row(id), "whole team and revision for {id}");
                }
                check_page_metadata(page, has_next);
            }
        }

        fn frame_bytes(rows: &[Versioned<Team>], next_cursor: Option<Cursor>) -> usize {
            let body = serde_json::value::to_raw_value(&Page {
                items: rows.iter().collect(),
                next_cursor,
                total: None,
            })
            .unwrap();
            serde_json::to_vec(&OkFrame3::applied(RequestId(NonZeroU64::MIN), body, 5))
                .unwrap()
                .len()
        }

        fn check_page_metadata(page: &Page<Versioned<Team>>, has_next: bool) {
            assert_eq!(page.total, None);
            assert_eq!(page.next_cursor.is_some(), has_next);
            if let Some(cursor) = &page.next_cursor {
                assert!(time::open(cursor).is_err(), "team.list cursor is untimed");
            }
        }

        fn check_request(page: &PageArgs, limit: u32, sort: Sort, resume: &Option<Cursor>) {
            assert_eq!(page.limit, limit);
            assert_eq!(page.sort, sort);
            assert!(!page.with_count);
            assert_eq!(&page.cursor, resume);
        }

        async fn read(
            harness: &Harness,
            page: PageArgs,
        ) -> Result<Page<Versioned<Team>>, ErrorBody> {
            let request = RequestFrame3 {
                id: RequestId(NonZeroU64::MIN),
                key: None,
                req: Request::TeamList(TeamListArgs {}),
                expected_revision: None,
                page: Some(page),
                agent_limit: Default::default(),
            };
            let body = harness.read(serde_json::to_value(request).unwrap()).await?;
            assert!(body.len() < MAX_FRAME_BYTES, "one team page body");
            Ok(serde_json::from_str(&body).unwrap())
        }

        #[tokio::test]
        async fn shortened_team_walk_resumes_id_pages_and_restores_creation_order() {
            let fixture = Fixture::new().await;
            let pages: [&[&str]; 3] = [&["team_a", "team_b"], &["team_c", "team_d"], &["team_e"]];
            let mut fetched = 0;
            let mut resume = None;
            let listed = list_teams(ListFlags::default(), async |page| {
                assert!(fetched < pages.len(), "unexpected walk fetch");
                check_request(&page, WALK_PAGE_LIMIT, Sort::Id, &resume);
                let answer = read(&fixture.harness, page).await?;
                fixture.check_page(&answer, pages[fetched], fetched + 1 < pages.len());
                fetched += 1;
                resume.clone_from(&answer.next_cursor);
                Ok(answer)
            })
            .await
            .unwrap();
            assert_eq!(fetched, pages.len());
            let expected = ["team_d", "team_b", "team_c", "team_e", "team_a"]
                .map(|id| fixture.team(id).clone());
            assert!(
                listed == TeamList::All(expected.to_vec()),
                "complete creation order"
            );
        }

        #[tokio::test]
        async fn shortened_explicit_team_pages_resume_inside_a_creation_tie() {
            let fixture = Fixture::new().await;
            let pages: [&[&str]; 3] = [&["team_d", "team_b"], &["team_c", "team_e"], &["team_a"]];
            let mut resume: Option<Cursor> = None;
            for (index, ids) in pages.iter().enumerate() {
                let flags = ListFlags {
                    limit: Some(3),
                    cursor: resume.as_ref().map(|cursor| cursor.as_str().to_owned()),
                };
                let mut fetched = None;
                let listed = list_teams(flags, async |page| {
                    assert!(fetched.is_none(), "one fetch per explicit page");
                    check_request(&page, 3, Sort::Default, &resume);
                    let answer = read(&fixture.harness, page).await?;
                    fixture.check_page(&answer, ids, index + 1 < pages.len());
                    fetched = Some(answer.clone());
                    Ok(answer)
                })
                .await
                .unwrap();
                let answer = fetched.expect("one explicit fetch");
                resume.clone_from(&answer.next_cursor);
                assert!(listed == TeamList::Page(answer), "explicit page and cursor");
            }
        }

        #[tokio::test]
        async fn an_over_ceiling_team_ends_the_walk_by_name_and_returns_no_team() {
            let small = team("team_a", "a", EARLY_TEXT, "small".into());
            let harness = seed(&[
                small.clone(),
                team("team_b", "b", TIED, "\u{1}".repeat(16_777_217)),
                team("team_c", "c", LATE_TEXT, "small".into()),
            ])
            .await;
            let mut fetched = 0;
            let mut resume = None;
            let error = list_teams(ListFlags::default(), async |page| {
                check_request(&page, WALK_PAGE_LIMIT, Sort::Id, &resume);
                fetched += 1;
                assert!(fetched <= 2, "unexpected fetch after refusal");
                let answer = read(&harness, page).await;
                if fetched == 1 {
                    let answer = answer.as_ref().expect("page before the oversized team");
                    assert_eq!(
                        answer.items,
                        [Versioned {
                            entity: small.clone(),
                            revision: Revision::new(1).unwrap(),
                        }]
                    );
                    check_page_metadata(answer, true);
                    resume.clone_from(&answer.next_cursor);
                } else {
                    assert!(answer.is_err(), "resume reaches the oversized team");
                }
                answer
            })
            .await
            .expect_err("refusal discards the entire buffered walk");
            assert_eq!(fetched, 2);
            let TeamListError::List(walk @ WalkError::Daemon(daemon)) = &error else {
                panic!("expected a daemon refusal, got {error:?}");
            };
            assert_eq!(walk.exit_code(), 1);
            assert_eq!(daemon.exit_code, 1);
            assert!(!is_invalid_cursor(daemon));
            assert_eq!(
                *daemon,
                ErrorBody::new(
                    ErrorCode::General,
                    "team team_b: the result is more than the 100663296-byte local transport bound",
                    Execution::NotExecuted,
                )
            );
        }
    }
}
