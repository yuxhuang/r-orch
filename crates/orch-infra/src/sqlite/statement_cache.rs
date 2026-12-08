//! Reuse compiled scalar queries without retaining decoded rows.
use super::{Result, SqliteMemory};
use crate::import::memory::{Mechanism, Reservation};
use rusqlite::{Connection, Params, Row};
use std::{
    cell::Cell,
    mem::size_of,
    ops::{Deref, DerefMut},
    sync::Arc,
};

const CAPACITY: usize = 64;
const MAX_SQL: usize = 4096;
const MAX_ACTIVE: usize = 8;
// The pre-existing event/retry/migration paths have thirteen prepare_cached
// sites, without recursive statement acquisition. Include every one as live.
const OTHER_ACTIVE: usize = 13;
// rusqlite 0.41: RawStatement is contained in Statement; its parameter-index
// cache stays empty for these positional bindings. Column metadata and the
// sqlite3_stmt are SQLite-owned under the shared hard heap limit.
// hashlink 0.12: a node holds (Arc<str>, RawStatement) and two links, plus one
// sentinel. Insert-before-evict permits CAPACITY+1 nodes. hashbrown grows to
// 128 buckets for 65 entries; 256 covers simultaneous old/new bucket arrays,
// with one pointer and control byte per bucket plus group/alignment padding.
const NODE: usize = size_of::<(Arc<str>, rusqlite::Statement<'static>)>() + 2 * size_of::<usize>();
const KEYS: usize = CAPACITY + MAX_ACTIVE + OTHER_ACTIVE + 1;
pub(crate) const BYTES: u64 = ((CAPACITY + 2) * NODE
    + 256 * (size_of::<usize>() + 1)
    + 64
    + KEYS * (MAX_SQL + 2 * size_of::<usize>() + size_of::<usize>() - 1)
    + (MAX_ACTIVE + OTHER_ACTIVE) * size_of::<rusqlite::CachedStatement<'static>>())
    as u64;

pub(crate) fn reserve(memory: &SqliteMemory) -> Result<Reservation> {
    Ok(memory.budget().reserve(Mechanism::Orch, BYTES)?)
}
pub(crate) fn enable(connection: &Connection) {
    connection.set_prepared_statement_cache_capacity(CAPACITY);
}

thread_local! { static ACTIVE: Cell<usize> = const { Cell::new(0) }; }
struct Active;
impl Drop for Active {
    fn drop(&mut self) {
        ACTIVE.with(|active| active.set(active.get() - 1));
    }
}

/// Only compiled SQL enters this cache. Large shapes or deeper nested row
/// callbacks use ordinary preparation, preserving results without new retained
/// keys. The guard also unwinds on a failing or panicking row callback.
pub(super) fn query_row<T, P, F>(
    connection: &Connection,
    sql: &'static str,
    params: P,
    f: F,
) -> rusqlite::Result<T>
where
    P: Params,
    F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
{
    if sql.len() > MAX_SQL || ACTIVE.with(|active| active.get() >= MAX_ACTIVE) {
        return connection.query_row(sql, params, f);
    }
    ACTIVE.with(|active| active.set(active.get() + 1));
    let _active = Active;
    connection.prepare_cached(sql)?.query_row(params, f)
}

/// Scalar-query convenience on the same selecting connection/transaction.
pub(super) trait CompiledQuery {
    fn compiled_prepare(&self, sql: &str) -> rusqlite::Result<Prepared<'_>>;
    fn compiled_row<T, P, F>(&self, sql: &'static str, params: P, f: F) -> rusqlite::Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>;
}
pub(super) enum PreparedKind<'a> {
    Cached(rusqlite::CachedStatement<'a>),
    Ordinary(rusqlite::Statement<'a>),
}
pub(super) struct Prepared<'a> {
    statement: PreparedKind<'a>,
    _active: Option<Active>,
}
impl<'a> Deref for Prepared<'a> {
    type Target = rusqlite::Statement<'a>;
    fn deref(&self) -> &Self::Target {
        match &self.statement {
            PreparedKind::Cached(stmt) => stmt,
            PreparedKind::Ordinary(stmt) => stmt,
        }
    }
}
impl DerefMut for Prepared<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match &mut self.statement {
            PreparedKind::Cached(stmt) => stmt,
            PreparedKind::Ordinary(stmt) => stmt,
        }
    }
}
impl CompiledQuery for Connection {
    fn compiled_prepare(&self, sql: &str) -> rusqlite::Result<Prepared<'_>> {
        if sql.len() > MAX_SQL || ACTIVE.with(|active| active.get() >= MAX_ACTIVE) {
            return Ok(Prepared {
                statement: PreparedKind::Ordinary(self.prepare(sql)?),
                _active: None,
            });
        }
        ACTIVE.with(|active| active.set(active.get() + 1));
        let active = Active;
        Ok(Prepared {
            statement: PreparedKind::Cached(self.prepare_cached(sql)?),
            _active: Some(active),
        })
    }

    fn compiled_row<T, P, F>(&self, sql: &'static str, params: P, f: F) -> rusqlite::Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    {
        query_row(self, sql, params, f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::StatementStatus;

    #[test]
    fn scalar_query_reuses_statement_and_clears_bindings_after_error() {
        let connection = Connection::open_in_memory().unwrap();
        enable(&connection);
        for expected_runs in 1..=3 {
            let (value, runs) = connection
                .compiled_row("SELECT ?1", [expected_runs], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.as_ref().get_status(StatementStatus::Run),
                    ))
                })
                .unwrap();
            assert_eq!(value, i64::from(expected_runs));
            assert_eq!(runs, expected_runs);
        }
        let failure = connection.compiled_row("SELECT ?1", [99], |_| {
            Err::<(), _>(rusqlite::Error::InvalidQuery)
        });
        assert!(failure.is_err());
        let mut statement = connection.compiled_prepare("SELECT ?1").unwrap();
        let mut rows = statement.raw_query();
        assert!(
            rows.next()
                .unwrap()
                .unwrap()
                .get::<_, Option<i64>>(0)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn nested_and_panicking_callbacks_restore_depth_and_results() {
        fn nested(connection: &Connection, left: usize) -> rusqlite::Result<i64> {
            connection.compiled_row("SELECT ?1", [left as i64], |r| {
                let value: i64 = r.get(0)?;
                Ok(value
                    + if left == 0 {
                        0
                    } else {
                        nested(connection, left - 1)?
                    })
            })
        }
        let connection = Connection::open_in_memory().unwrap();
        enable(&connection);
        assert_eq!(nested(&connection, MAX_ACTIVE + 2).unwrap(), 55);
        assert_eq!(ACTIVE.with(Cell::get), 0);
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _: rusqlite::Result<()> =
                connection.compiled_row("SELECT 1", [], |_| panic!("synthetic"));
        }));
        assert!(panic.is_err());
        assert_eq!(ACTIVE.with(Cell::get), 0);
        assert_eq!(
            connection
                .compiled_row("SELECT 1", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            1
        );
    }
    #[test]
    fn large_compiled_shape_uses_uncached_preparation_without_retained_key() {
        let connection = Connection::open_in_memory().unwrap();
        enable(&connection);
        let sql = format!("SELECT 1 --{}", "x".repeat(MAX_SQL));
        for _ in 0..3 {
            let mut statement = connection.compiled_prepare(&sql).unwrap();
            let runs = statement
                .query_row([], |r| Ok(r.as_ref().get_status(StatementStatus::Run)))
                .unwrap();
            assert_eq!(runs, 1);
            assert_eq!(ACTIVE.with(Cell::get), 0);
        }
    }
}
