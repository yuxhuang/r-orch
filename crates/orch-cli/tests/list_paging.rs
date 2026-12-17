//! The walker half of P-E4 and the CLI list flags (spec R49, R10; plan T17),
//! inactive: the walk against a pager that can refuse its cursors.

use std::cell::{Cell, RefCell};

use orch_cli::list_paging::{
    ListFlagError, ListFlags, Listing, MAX_RESTARTS, WALK_PAGE_LIMIT, WalkError, walk_all,
};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::v3::page::{Cursor, Page, invalid_cursor_error};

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
