//! How a CLI, TUI or web list asks a protocol-3 daemon for rows (spec R49, R10;
//! plan T17, vector P-E4 walker half). **Inactive**: nothing calls it until the
//! commands speak protocol 3 (plan T24).
//!
//! By default a list command returns every row, as in 1.0 (AP4). `--limit` or
//! `--cursor` asks for one page instead. A full list is a *walk*: the client reads
//! page after page by the sort `id`, whose values never change, so that every row
//! present throughout the walk is returned exactly once whatever is added or
//! removed meanwhile, and buffers them. It shows nothing until the walk is
//! complete.
//!
//! A resume that the daemon refuses as an invalid cursor (the adapter evicted it, it
//! expired, or the daemon restarted) drops the partial result and starts again at
//! the first page, [`MAX_RESTARTS`] times, and then ends with
//! [`WalkError::RestartsExhausted`]. It never returns a partial or a repeated list.

use orch_proto::error::ErrorBody;
use orch_proto::v3::page::{Cursor, MAX_LIMIT, Page, is_invalid_cursor};

/// How many times a walk starts again after an invalid cursor, beyond its first
/// attempt. The number is T17's (spec "Walkers (R49)"): a walk that is evicted four
/// times in a row is not being unlucky, so it ends and says so.
pub const MAX_RESTARTS: usize = 3;

/// The rows a walk asks for per page: the most the daemon gives.
pub const WALK_PAGE_LIMIT: u32 = MAX_LIMIT;

/// `--limit` and `--cursor` of a list command.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ListFlags {
    pub limit: Option<u32>,
    pub cursor: Option<String>,
}

/// What a list command does.
#[derive(Debug, Clone, PartialEq)]
pub enum Listing {
    /// Neither flag: every row, in the 1.0 shape and order.
    Walk,
    /// One page. `limit` is 100 when only a cursor was given.
    Page { limit: u32, cursor: Option<Cursor> },
}

/// A flag the daemon would refuse, refused before the request is made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListFlagError {
    Limit,
    Cursor,
}

impl std::fmt::Display for ListFlagError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ListFlagError::Limit => write!(f, "--limit must be 1 to {MAX_LIMIT}"),
            ListFlagError::Cursor => {
                f.write_str("--cursor is a token a previous page printed: 1 to 512 bytes")
            }
        }
    }
}

impl std::error::Error for ListFlagError {}

impl ListFlags {
    pub fn plan(self) -> Result<Listing, ListFlagError> {
        if self.limit.is_none() && self.cursor.is_none() {
            return Ok(Listing::Walk);
        }
        let limit = match self.limit {
            None => orch_proto::v3::page::DEFAULT_LIMIT,
            Some(n) if (1..=MAX_LIMIT).contains(&n) => n,
            Some(_) => return Err(ListFlagError::Limit),
        };
        let cursor = self
            .cursor
            .map(|c| Cursor::new(c).ok_or(ListFlagError::Cursor))
            .transpose()?;
        Ok(Listing::Page { limit, cursor })
    }
}

/// Why a walk gave no list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalkError {
    /// The daemon refused a cursor on every one of the attempts.
    RestartsExhausted { attempts: usize },
    /// A page did not continue the walk: a cursor that did not advance, or a row
    /// that was not after the last one. The daemon is at fault, and the rows are
    /// not shown.
    OutOfOrder,
    /// Any other refusal ends the walk at once, unchanged.
    Daemon(ErrorBody),
}

impl std::fmt::Display for WalkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WalkError::RestartsExhausted { attempts } => write!(
                f,
                "the list changed under {attempts} attempts to read it; try again"
            ),
            WalkError::OutOfOrder => {
                f.write_str("the daemon returned pages that do not continue each other")
            }
            WalkError::Daemon(error) => f.write_str(&error.message),
        }
    }
}

impl std::error::Error for WalkError {}

/// Read every row of a list.
///
/// `fetch` asks for one page after the given cursor (none for the first), by the
/// sort `id` and [`WALK_PAGE_LIMIT`]. `id_of` is a row's identity, which must
/// strictly increase by bytes across the whole walk; a page that goes back or
/// repeats a row is [`WalkError::OutOfOrder`], not silently deduplicated. Putting
/// the rows into the order of the list's 1.0 shape is the caller's last step.
pub async fn walk_all<T>(
    mut fetch: impl AsyncFnMut(Option<Cursor>) -> Result<Page<T>, ErrorBody>,
    id_of: impl Fn(&T) -> &str,
) -> Result<Vec<T>, WalkError> {
    let attempts = MAX_RESTARTS + 1;
    'attempt: for _ in 0..attempts {
        let mut rows: Vec<T> = Vec::new();
        let mut cursor: Option<Cursor> = None;
        loop {
            let page = match fetch(cursor.clone()).await {
                Ok(page) => page,
                Err(error) if is_invalid_cursor(&error) => continue 'attempt,
                Err(error) => return Err(WalkError::Daemon(error)),
            };
            for row in page.items {
                if rows
                    .last()
                    .is_some_and(|last| id_of(last).as_bytes() >= id_of(&row).as_bytes())
                {
                    return Err(WalkError::OutOfOrder);
                }
                rows.push(row);
            }
            match page.next_cursor {
                None => return Ok(rows),
                Some(next) if cursor.as_ref() == Some(&next) => return Err(WalkError::OutOfOrder),
                Some(next) => cursor = Some(next),
            }
        }
    }
    Err(WalkError::RestartsExhausted { attempts })
}
