//! Reading a paged list of protocol 3 (spec R49, R10): the walk over its pages,
//! the strict reading of one page, and the 1.0 order of the rows.
//!
//! A full list is a *walk*: the client reads page after page by the sort `id`,
//! whose values never change, so that every row present throughout the walk is
//! returned exactly once whatever is added or removed meanwhile, and buffers
//! them. It shows nothing until the walk is complete. The pages may come from
//! different states of the database.
//!
//! A resume that the daemon refuses as an invalid cursor (the adapter evicted it,
//! it expired, or the daemon restarted) drops the partial result and starts again
//! at the first page, [`MAX_RESTARTS`] times, and then ends with
//! [`WalkError::RestartsExhausted`]. Only a resume restarts: the same refusal of
//! the first request, which has no cursor to lose, is the daemon's answer and
//! ends the walk. It never returns a partial or a repeated list.

pub mod order;

use crate::ClientError;
use orch_proto::error::ErrorBody;
use orch_proto::frame::MAX_DEPTH;
use orch_proto::ndjson;
use orch_proto::v3::page::{Cursor, MAX_LIMIT, Page, is_invalid_cursor};
use orch_proto::v3::response::OkFrame3;
use serde::de::{self, DeserializeOwned, Deserializer, MapAccess, SeqAccess, Visitor};
use std::collections::HashSet;
use std::fmt;

/// How many times a walk starts again after an invalid cursor, beyond its first
/// attempt. The number is T17's (spec "Walkers (R49)"): a walk that is evicted four
/// times in a row is not being unlucky, so it ends and says so.
pub const MAX_RESTARTS: usize = 3;

/// The rows a walk asks for per page: the most the daemon gives.
pub const WALK_PAGE_LIMIT: u32 = MAX_LIMIT;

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

impl fmt::Display for WalkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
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

/// The state of one walk: the rows so far, where to resume and how often it has
/// started again. It does no I/O, so a caller may drive it from any future.
#[derive(Debug)]
pub struct Walk<T> {
    rows: Vec<T>,
    cursor: Option<Cursor>,
    restarts: usize,
}

impl<T> Default for Walk<T> {
    fn default() -> Self {
        Self {
            rows: Vec::new(),
            cursor: None,
            restarts: 0,
        }
    }
}

impl<T> Walk<T> {
    /// The cursor to ask the next page after: none for a first page.
    pub fn cursor(&self) -> Option<Cursor> {
        self.cursor.clone()
    }

    /// Take the answer to the request for [`Walk::cursor`]. `Ok(None)` asks for
    /// another page; `Ok(Some(rows))` is the whole list, and ends the walk.
    ///
    /// `id_of` is a row's identity, which must strictly increase by bytes across
    /// the whole walk; a page that goes back or repeats a row is
    /// [`WalkError::OutOfOrder`], not silently deduplicated.
    pub fn accept(
        &mut self,
        answer: Result<Page<T>, ErrorBody>,
        id_of: impl Fn(&T) -> &str,
    ) -> Result<Option<Vec<T>>, WalkError> {
        let page = match answer {
            Ok(page) => page,
            // Only a resume has a cursor to lose.
            Err(error) if self.cursor.is_some() && is_invalid_cursor(&error) => {
                if self.restarts == MAX_RESTARTS {
                    return Err(WalkError::RestartsExhausted {
                        attempts: MAX_RESTARTS + 1,
                    });
                }
                self.restarts += 1;
                self.rows.clear();
                self.cursor = None;
                return Ok(None);
            }
            Err(error) => return Err(WalkError::Daemon(error)),
        };
        if page.items.is_empty() && page.next_cursor.is_some() {
            return Err(WalkError::NoProgress);
        }
        for row in page.items {
            if self
                .rows
                .last()
                .is_some_and(|last| id_of(last).as_bytes() >= id_of(&row).as_bytes())
            {
                return Err(WalkError::OutOfOrder);
            }
            self.rows.push(row);
        }
        match page.next_cursor {
            None => Ok(Some(std::mem::take(&mut self.rows))),
            Some(next) if self.cursor.as_ref() == Some(&next) => Err(WalkError::OutOfOrder),
            Some(next) => {
                self.cursor = Some(next);
                Ok(None)
            }
        }
    }
}

/// Read every row of a list: a [`Walk`] over `fetch`, which asks for one page
/// after the given cursor (none for the first), by the sort `id` and
/// [`WALK_PAGE_LIMIT`]. Putting the rows into the order of the list's 1.0 shape
/// ([`order`]) is the caller's last step.
pub async fn walk_all<T>(
    mut fetch: impl AsyncFnMut(Option<Cursor>) -> Result<Page<T>, ErrorBody>,
    id_of: impl Fn(&T) -> &str,
) -> Result<Vec<T>, WalkError> {
    let mut walk = Walk::default();
    loop {
        let answer = fetch(walk.cursor()).await;
        if let Some(rows) = walk.accept(answer, &id_of)? {
            return Ok(rows);
        }
    }
}

/// Strictly decode the reply to one page request. `max_items` is the limit that
/// was asked for.
///
/// Rejects replayed and truncated flags (not valid on reads), a body that is not
/// a JSON object, nesting past [`MAX_DEPTH`], duplicate object keys anywhere,
/// unknown page members, a cursor over its bound, a row that does not decode as
/// `T`, and more rows than were asked for. The error says which, without
/// repeating any of the reply.
pub fn decode_page<T: DeserializeOwned>(
    ok: &OkFrame3,
    max_items: u32,
) -> Result<Page<T>, &'static str> {
    if ok.replayed || ok.result_truncated {
        return Err("a paged read cannot be replayed or truncated");
    }
    let raw = ok.ok.get();
    if !raw.trim_ascii_start().starts_with('{') {
        return Err("reply body is not a JSON object");
    }
    ndjson::check_depth(raw.as_bytes(), MAX_DEPTH).map_err(|_| "reply body nests too deeply")?;
    reject_duplicate_keys(raw)?;
    let page: Page<T> =
        serde_json::from_str(raw).map_err(|_| "reply body is not a valid list page")?;
    if page.items.len() > max_items as usize {
        return Err("page returned more items than requested");
    }
    Ok(page)
}

/// Verify that no JSON object anywhere in `raw` repeats a key. `Versioned` and
/// `Positioned` deserialize via `serde_json::Map`, which otherwise lets a later
/// duplicate key overwrite an earlier one. Depth is bounded before this call.
fn reject_duplicate_keys(raw: &str) -> Result<(), &'static str> {
    struct NoDuplicates;

    impl<'de> serde::Deserialize<'de> for NoDuplicates {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct V;

            impl<'de> Visitor<'de> for V {
                type Value = NoDuplicates;

                fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.write_str("a JSON value without duplicate object keys")
                }

                fn visit_bool<E>(self, _: bool) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_i64<E>(self, _: i64) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_u64<E>(self, _: u64) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_f64<E>(self, _: f64) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_str<E>(self, _: &str) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_unit<E>(self) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_seq<A: SeqAccess<'de>>(
                    self,
                    mut seq: A,
                ) -> Result<NoDuplicates, A::Error> {
                    while seq.next_element::<NoDuplicates>()?.is_some() {}
                    Ok(NoDuplicates)
                }

                fn visit_map<A: MapAccess<'de>>(
                    self,
                    mut map: A,
                ) -> Result<NoDuplicates, A::Error> {
                    let mut seen = HashSet::new();
                    while let Some(key) = map.next_key::<String>()? {
                        if !seen.insert(key) {
                            return Err(de::Error::custom("duplicate object key"));
                        }
                        let _ = map.next_value::<NoDuplicates>()?;
                    }
                    Ok(NoDuplicates)
                }
            }

            deserializer.deserialize_any(V)
        }
    }

    serde_json::from_str::<NoDuplicates>(raw)
        .map(|_| ())
        .map_err(|_| "reply body is malformed or contains duplicate keys")
}

#[cfg(test)]
mod tests;
