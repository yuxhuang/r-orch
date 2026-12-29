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
//! The walk itself, its restarts after a refused cursor and the 1.0 order of its
//! rows are [`orch_client::protocol3::paging`]'s, which the client shares.

pub mod agent;
pub mod context;
pub mod goal;
pub mod message;
pub mod order;
pub mod run;
pub mod task;
pub mod team;

pub use orch_client::protocol3::paging::{MAX_RESTARTS, WALK_PAGE_LIMIT, WalkError, walk_all};
use orch_proto::v3::page::{Cursor, MAX_LIMIT, Page};
use orch_proto::v3::revision::Versioned;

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
