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
