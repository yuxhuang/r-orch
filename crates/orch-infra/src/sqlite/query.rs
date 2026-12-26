//! The one statement of `orch db query` (R74, R130): a read of the diagnostic
//! views on a connection of its own. Inactive: nothing in the product calls it.
//!
//! SQLite asks the authorizer about each thing a statement does and names with it
//! the innermost view or common table expression that does it. A statement may
//! give an expression any name, so a public view reads no table itself: it reads
//! an inner view whose name is new for each connection, and only that name may
//! read the view's table. The inner view tests two columns of the table, so
//! SQLite never asks to read the table without a column, which is all it would ask
//! for a direct `count(*)`.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use orch_core::store::StoreError;
use rusqlite::{
    Connection,
    hooks::{AuthAction, AuthContext, Authorization},
    limits::Limit,
    types::ValueRef,
};

#[cfg(test)]
mod tests;
mod views;

use views::View;

/// R130: the bytes of one statement.
pub const MAX_STATEMENT_BYTES: usize = 16 * 1024;
/// R130: the rows of a result whose caller asks for no number.
pub const DEFAULT_ROWS: u32 = 1_000;
/// R130: the most rows a caller may ask for.
pub const MAX_ROWS: u32 = 100_000;
/// R130: the longest one statement runs.
pub const MAX_RUN: Duration = Duration::from_secs(5);

/// The functions R130 names. SQLite spells `LIKE` and `GLOB` as two of them.
const FUNCTIONS: &[&str] = &[
    "count",
    "sum",
    "total",
    "avg",
    "min",
    "max",
    "group_concat",
    "length",
    "substr",
    "instr",
    "lower",
    "upper",
    "trim",
    "ltrim",
    "rtrim",
    "replace",
    "coalesce",
    "ifnull",
    "nullif",
    "abs",
    "round",
    "typeof",
    "hex",
    "quote",
    "like",
    "glob",
    "date",
    "time",
    "datetime",
    "julianday",
    "strftime",
    "unixepoch",
    "json_extract",
    "json_type",
    "json_array_length",
    "json_valid",
    "row_number",
    "rank",
    "lag",
    "lead",
];

/// The run-time limits of R130.
const LIMITS: [(Limit, i32); 7] = [
    (Limit::SQLITE_LIMIT_LENGTH, 1 << 20),
    (Limit::SQLITE_LIMIT_SQL_LENGTH, MAX_STATEMENT_BYTES as i32),
    (Limit::SQLITE_LIMIT_EXPR_DEPTH, 64),
    (Limit::SQLITE_LIMIT_COMPOUND_SELECT, 8),
    (Limit::SQLITE_LIMIT_FUNCTION_ARG, 8),
    (Limit::SQLITE_LIMIT_LIKE_PATTERN_LENGTH, 1_000),
    (Limit::SQLITE_LIMIT_ATTACHED, 0),
];

/// One cell as SQLite has it.
#[derive(Debug, Clone, Copy)]
pub enum QueryCell<'a> {
    Integer(i64),
    Real(f64),
    /// The bytes as stored, which need not be UTF-8.
    Text(&'a [u8]),
    Null,
    /// The bytes are not handed over: no result carries them.
    Blob,
}

impl<'a> From<ValueRef<'a>> for QueryCell<'a> {
    fn from(value: ValueRef<'a>) -> Self {
        match value {
            ValueRef::Integer(value) => Self::Integer(value),
            ValueRef::Real(value) => Self::Real(value),
            ValueRef::Text(value) => Self::Text(value),
            ValueRef::Null => Self::Null,
            ValueRef::Blob(_) => Self::Blob,
        }
    }
}

/// What takes the result, row by row, under its own budget.
pub trait QuerySink: Send + 'static {
    type Error: Send + 'static;

    /// Called once, before any row.
    fn columns(&mut self, names: &[&str]) -> Result<(), Self::Error>;

    /// Called once for each row; `values` has one cell for each column.
    fn row(&mut self, values: &[QueryCell<'_>]) -> Result<(), Self::Error>;
}

/// Why a statement gave no result. Each reads as its fixed name, which holds no
/// part of the statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum StatementRefusal {
    #[error("statement_too_long")]
    StatementTooLong,
    #[error("not_one_statement")]
    NotOneStatement,
    #[error("not_permitted")]
    NotPermitted,
    #[error("invalid_statement")]
    InvalidStatement,
    #[error("invalid_limit")]
    InvalidLimit,
    #[error("row_limit")]
    RowLimit,
    #[error("value_too_large")]
    ValueTooLarge,
    #[error("timeout")]
    Timeout,
}

#[derive(Debug, thiserror::Error)]
pub enum QueryError<E> {
    #[error(transparent)]
    Refused(#[from] StatementRefusal),
    #[error("the result could not be taken")]
    Sink(E),
    #[error(transparent)]
    Storage(#[from] StoreError),
}

/// How one run ended short, before storage judges an error of SQLite.
pub(super) enum RunError<E> {
    Refused(StatementRefusal),
    Sink(E),
    Sqlite(rusqlite::Error),
}

impl<E> From<rusqlite::Error> for RunError<E> {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sqlite(error)
    }
}

/// Set once the authorizer of a connection has denied anything. SQLite reports a
/// denied function as it reports any faulty statement, so the error does not say.
pub(super) struct Denial(Arc<AtomicBool>);

/// Leaves `connection` able to do nothing but read the diagnostic views. The
/// connection is for one statement and is closed after it.
pub(super) fn confine(connection: &mut Connection) -> rusqlite::Result<Denial> {
    let tables: Vec<String> = connection
        .prepare("SELECT name FROM main.sqlite_schema WHERE type = 'table'")?
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    let nonce = nanoid::nanoid!();
    let mut shown = Vec::new();
    // A table that a later migration adds has its view once it is there.
    for view in views::VIEWS {
        if !tables.iter().any(|table| table == view.table) {
            continue;
        }
        let inner = format!("{}__{nonce}", view.name);
        connection.execute_batch(&definition(view, &inner))?;
        shown.push((view, inner));
    }
    for (limit, value) in LIMITS {
        connection.set_limit(limit, value)?;
    }
    connection.pragma_update(None, "query_only", true)?;
    let denied = Arc::new(AtomicBool::new(false));
    let deny = denied.clone();
    connection.authorizer(Some(move |context: AuthContext<'_>| {
        if permits(&shown, &context) {
            Authorization::Allow
        } else {
            deny.store(true, Ordering::Relaxed);
            Authorization::Deny
        }
    }))?;
    Ok(Denial(denied))
}

/// The public view over its inner view, both temporary.
fn definition(view: &View, inner: &str) -> String {
    let table = view.table;
    let columns: Vec<String> = view
        .columns
        .iter()
        .map(|column| match &view.redaction {
            Some(redaction) if redaction.columns.contains(column) => format!(
                "CASE WHEN {} THEN NULL ELSE \"{column}\" END AS \"{column}\"",
                redaction.rows
            ),
            _ => format!("\"{column}\""),
        })
        .collect();
    let columns = columns.join(", ");
    // Always true, and two, because SQLite counts no use of a column that is the
    // row id and at most one column is.
    let tested: Vec<String> = view
        .columns
        .iter()
        .take(2)
        .map(|column| format!("\"{table}\".\"{column}\" IS \"{table}\".\"{column}\""))
        .collect();
    let tested = tested.join(" AND ");
    format!(
        "CREATE TEMP VIEW \"{inner}\" AS SELECT {columns} FROM main.\"{table}\" WHERE {tested};
         CREATE TEMP VIEW \"{name}\" AS SELECT * FROM \"{inner}\";",
        name = view.name
    )
}

/// Everything that is not named here is denied: a write, a change of the schema,
/// `ATTACH`, a pragma, a transaction, recursion and any other function.
fn permits(shown: &[(&View, String)], context: &AuthContext<'_>) -> bool {
    match context.action {
        AuthAction::Select => true,
        AuthAction::Function { function_name } => FUNCTIONS
            .iter()
            .any(|listed| listed.eq_ignore_ascii_case(function_name)),
        AuthAction::Read {
            table_name,
            column_name,
        } => shown.iter().any(|(view, inner)| {
            // An empty name is a use of the source that takes no column.
            let listed = column_name.is_empty() || view.columns.contains(&column_name);
            let temporary = context.database_name != Some("main");
            // A use that takes no column names the source as the statement
            // typed it, and SQLite matches a name whatever its case.
            listed
                && ((table_name.eq_ignore_ascii_case(view.name) && temporary)
                    || (table_name == inner && temporary)
                    || (table_name == view.table
                        && context.database_name == Some("main")
                        && context.accessor == Some(inner)))
        }),
        _ => false,
    }
}

/// Runs `statement` on a confined connection and hands at most `limit` rows to
/// `sink`. A result that holds more is refused whole. `stop` says that the time
/// is up.
pub(super) fn run<S: QuerySink>(
    connection: &mut Connection,
    denial: &Denial,
    statement: &str,
    limit: u32,
    stop: impl Fn() -> bool + Clone + Send + 'static,
    sink: &mut S,
) -> Result<(), RunError<S::Error>> {
    use StatementRefusal as Refusal;
    if statement.len() > MAX_STATEMENT_BYTES {
        return Err(RunError::Refused(Refusal::StatementTooLong));
    }
    // SQLite would take the text to end at its first NUL.
    if statement.contains('\0') {
        return Err(RunError::Refused(Refusal::InvalidStatement));
    }
    connection.progress_handler(1_000, Some(stop.clone()))?;
    let mut prepared = connection.prepare(statement).map_err(|error| {
        if denial.0.load(Ordering::Relaxed) {
            RunError::Refused(Refusal::NotPermitted)
        } else {
            RunError::Sqlite(error)
        }
    })?;
    // No column: an empty statement, or one that answers nothing.
    if prepared.is_explain() != 0 || !prepared.readonly() || prepared.column_count() == 0 {
        return Err(RunError::Refused(Refusal::NotPermitted));
    }
    let width = prepared.column_count();
    sink.columns(&prepared.column_names().collect::<Vec<_>>())
        .map_err(RunError::Sink)?;
    let mut rows = prepared.query([])?;
    let mut taken = 0;
    while let Some(row) = rows.next()? {
        if stop() {
            return Err(RunError::Refused(Refusal::Timeout));
        }
        if taken == limit {
            return Err(RunError::Refused(Refusal::RowLimit));
        }
        let values = (0..width)
            .map(|column| row.get_ref(column).map(QueryCell::from))
            .collect::<rusqlite::Result<Vec<_>>>()?;
        sink.row(&values).map_err(RunError::Sink)?;
        taken += 1;
    }
    Ok(())
}

/// The refusal that an error of one run stands for. `None` is a failure of the
/// database, which storage has to judge.
pub(super) fn refusal_of(error: &rusqlite::Error, deadline: Instant) -> Option<StatementRefusal> {
    use StatementRefusal as Refusal;
    use rusqlite::{Error, ErrorCode, ffi};
    let failure = match error {
        Error::MultipleStatement => return Some(Refusal::NotOneStatement),
        Error::InvalidParameterCount(..) => return Some(Refusal::InvalidStatement),
        Error::SqliteFailure(failure, _) | Error::SqlInputError { error: failure, .. } => failure,
        _ => return None,
    };
    match failure.code {
        ErrorCode::AuthorizationForStatementDenied => Some(Refusal::NotPermitted),
        ErrorCode::TooBig => Some(Refusal::ValueTooLarge),
        ErrorCode::OperationInterrupted if Instant::now() >= deadline => Some(Refusal::Timeout),
        ErrorCode::TypeMismatch | ErrorCode::ParameterOutOfRange => Some(Refusal::InvalidStatement),
        _ if failure.extended_code & 0xff == ffi::SQLITE_ERROR => Some(Refusal::InvalidStatement),
        _ => None,
    }
}
