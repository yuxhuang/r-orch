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
//! [`WalkError::RestartsExhausted`]. Only a resume restarts: the same refusal of
//! the first request, which has no cursor to lose, is the daemon's answer and ends
//! the walk. It never returns a partial or a repeated list.

pub mod agent;
pub mod context;
pub mod goal;
pub mod message;
pub mod order;
pub mod run;
pub mod task;
pub mod team;

use orch_client::ClientError;
use orch_proto::error::ErrorBody;
use orch_proto::v3::page::{Cursor, MAX_LIMIT, Page, is_invalid_cursor};
use orch_proto::v3::revision::Versioned;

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
    /// A page with no rows named a continuation. Nothing follows an empty page, so
    /// the daemon is at fault, and a walk that went on would read for ever without
    /// adding a row.
    NoProgress,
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
            WalkError::NoProgress => {
                f.write_str("the daemon returned an empty page that is not the last")
            }
            // The daemon's text, shown the way every client shows it: the
            // controls escaped, so that it cannot drive the terminal.
            WalkError::Daemon(error) => write!(f, "{}", ClientError::Remote(error.clone())),
        }
    }
}

impl std::error::Error for WalkError {}

impl WalkError {
    /// The error block a frontend prints: the message and, for a refusal of the
    /// daemon, its hint under it, both escaped by the client's own rendering.
    pub fn render(&self) -> String {
        match self {
            WalkError::Daemon(error) => ClientError::Remote(error.clone()).render(false),
            other => format!("  ✕ {other}"),
        }
    }

    /// The exit status: the daemon's for its refusal as the client gives it, and 1
    /// for a walk that failed here.
    pub fn exit_code(&self) -> i32 {
        match self {
            WalkError::Daemon(error) => ClientError::Remote(error.clone()).exit_code(),
            _ => 1,
        }
    }
}

/// One page of a positioned list as a caller gets it: `position` only places the
/// rows of a completed walk ([`order`]) and is no part of what a list shows.
fn without_position<T>(page: Page<order::Row<T>>) -> Page<Versioned<T>> {
    Page {
        items: page
            .items
            .into_iter()
            .map(|row| Versioned {
                entity: row.entity.entity,
                revision: row.revision,
            })
            .collect(),
        next_cursor: page.next_cursor,
        total: page.total,
    }
}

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
                // Only a resume has a cursor to lose.
                Err(error) if cursor.is_some() && is_invalid_cursor(&error) => continue 'attempt,
                Err(error) => return Err(WalkError::Daemon(error)),
            };
            if page.items.is_empty() && page.next_cursor.is_some() {
                return Err(WalkError::NoProgress);
            }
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
