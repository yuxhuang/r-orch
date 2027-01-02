//! The **inactive** `orch db` command front ends (SQLite storage spec R72–74,
//! R79, R130; plan T22 and T23).
//!
//! Online commands map invocations to protocol 3 requests and render their
//! successful replies. Restore and vacuum use offline front ends.
//! [`crate::tree::Cli`] has no `db` command and nothing here connects to a
//! daemon. The transport owns the frames of the reply, and an `err` frame is
//! reported as every other one is.

use crate::output::{StructuredFormat, Styles};
use clap::Subcommand;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::RequestId;
use orch_proto::v3::db_prune::{self, DbPruneArgs, DbPruneFrame, DbPruneRequest, DbPruneResult};
use orch_proto::v3::db_query::{
    self, Cell, DbQueryArgs, DbQueryFrame, DbQueryRequest, DbQueryResult, MAX_ROWS,
    MAX_STATEMENT_BYTES, RowLimit, Statement,
};
use orch_proto::v3::db_status::{DbStatusArgs, DbStatusFrame, DbStatusRequest};
use orch_proto::v3::db_verify::{DbVerifyArgs, DbVerifyFrame, DbVerifyRequest};
use serde::Serialize;
use serde_json::value::RawValue;

mod diagnostics;

#[allow(
    dead_code,
    reason = "T23 restore stays offline and unregistered until first use"
)]
pub(super) mod restore;
pub use restore::RestoreArgs;

#[allow(
    dead_code,
    reason = "T23 vacuum stays offline and unregistered until first use"
)]
mod vacuum;

#[cfg(test)]
mod tests;

/// The widest a column is padded to. A wider value overflows its own row, so
/// one long value does not repeat its width in every row.
const MAX_PADDED_WIDTH: usize = 64;

#[derive(Debug, Subcommand)]
pub enum DbSub {
    /// Report the database facts available for this project.
    Status,
    /// Check database integrity, foreign keys and storage invariants.
    Verify {
        /// Run SQLite's quick check in place of its full integrity check.
        #[arg(long)]
        quick: bool,
        /// Also verify the size and hash of registered blob files.
        #[arg(long)]
        blobs: bool,
    },
    /// Restore a verified backup while the daemon is stopped.
    Restore(RestoreArgs),
    /// Rebuild the database while the daemon is stopped.
    Vacuum,
    /// Run one statement over the database's diagnostic views.
    Query {
        /// One statement of at most 16 KiB that reads the diag_ views.
        statement: String,
        /// The most rows to return, from 1 to 100000 [default: 1000].
        #[arg(long, value_name = "N")]
        limit: Option<u32>,
    },
    /// Delete the run events that retention no longer keeps.
    Prune {
        /// Keep events for at least this many whole days, 0 to 4294967295. It
        /// can only lengthen a configured age, and a class set to never stays.
        /// To prune sooner, change retention.events.
        #[arg(long, value_name = "DAYS")]
        older_than: Option<u32>,
        /// Report what would be deleted. It deletes nothing.
        #[arg(long)]
        dry_run: bool,
    },
}

/// One request frame of the group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum DbRequest {
    Status(DbStatusFrame),
    Verify(DbVerifyFrame),
    Query(DbQueryFrame),
    Prune(DbPruneFrame),
}

/// Output and process status for an `ok` reply. Verification can return a
/// report with findings or incomplete coverage and still require exit 1.
#[derive(Debug, PartialEq, Eq)]
pub struct DbOutput {
    pub stdout: String,
    pub exit_code: u8,
}

impl DbSub {
    /// The typed request, or a refusal that names the bound and never the input.
    pub fn request(&self, id: RequestId) -> Result<DbRequest, ErrorBody> {
        match self {
            DbSub::Status => Ok(DbRequest::Status(DbStatusFrame {
                id,
                req: DbStatusRequest::Status(DbStatusArgs {}),
            })),
            &DbSub::Verify { quick, blobs } => Ok(DbRequest::Verify(DbVerifyFrame {
                id,
                req: DbVerifyRequest::Verify(DbVerifyArgs { quick, blobs }),
            })),
            DbSub::Restore(_) => Err(refused("db restore requires the offline restore command")),
            DbSub::Vacuum => Err(refused("db vacuum requires the offline vacuum command")),
            DbSub::Query { statement, limit } => {
                let statement = Statement::new(statement.as_str()).map_err(|_| {
                    refused(&format!(
                        "the statement is over {MAX_STATEMENT_BYTES} bytes"
                    ))
                })?;
                let limit = limit
                    .map(RowLimit::try_from)
                    .transpose()
                    .map_err(|_| refused(&format!("--limit is 1 to {MAX_ROWS} rows")))?;
                Ok(DbRequest::Query(DbQueryFrame {
                    id,
                    req: DbQueryRequest::Query(DbQueryArgs { statement, limit }),
                }))
            }
            &DbSub::Prune {
                older_than,
                dry_run,
            } => Ok(DbRequest::Prune(DbPruneFrame {
                id,
                req: DbPruneRequest::Prune(DbPruneArgs {
                    dry_run,
                    older_than,
                }),
            })),
        }
    }

    /// The output of this invocation for the result member of its `ok` reply.
    pub fn render(
        &self,
        result: &RawValue,
        styles: &Styles,
        format: Option<StructuredFormat>,
    ) -> Result<DbOutput, ErrorBody> {
        let stdout = match self {
            DbSub::Status => diagnostics::status(result, format),
            &DbSub::Verify { quick, blobs } => {
                return diagnostics::verify(DbVerifyArgs { quick, blobs }, result, format);
            }
            DbSub::Restore(_) => Err(refused("db restore has no daemon reply")),
            DbSub::Vacuum => Err(refused("db vacuum has no daemon reply")),
            DbSub::Query { .. } => {
                let result = DbQueryResult::decode(result).map_err(|_| unreadable(db_query::OP))?;
                match format {
                    Some(format) => structured(format, &result),
                    None => Ok(table(styles, &result)),
                }
            }
            DbSub::Prune { dry_run, .. } => {
                let result = DbPruneResult::decode(result).map_err(|_| unreadable(db_prune::OP))?;
                match format {
                    Some(format) => structured(format, &result),
                    None => Ok(summary(*dry_run, &result)),
                }
            }
        }?;
        Ok(DbOutput {
            stdout,
            exit_code: 0,
        })
    }
}

fn refused(message: &str) -> ErrorBody {
    ErrorBody::new(ErrorCode::InvalidArguments, message, Execution::NotExecuted)
}

fn unreadable(op: &str) -> ErrorBody {
    ErrorBody::new(
        ErrorCode::General,
        &format!("cannot read the daemon's {op} result"),
        Execution::Completed,
    )
}

fn structured(format: StructuredFormat, result: &impl Serialize) -> Result<String, ErrorBody> {
    let encoded = format.render(result).map_err(|_| unencodable())?;
    Ok(escaped_in_strings(&encoded))
}

fn unencodable() -> ErrorBody {
    ErrorBody::new(
        ErrorCode::General,
        "cannot encode the output",
        Execution::Completed,
    )
}

/// Each encoder leaves some of these raw, always inside a quoted string, where
/// `\uXXXX` reads back as the same character. A newline is the layout's own.
fn escaped_in_strings(encoded: &str) -> String {
    let mut out = String::with_capacity(encoded.len());
    for c in encoded.chars() {
        if c != '\n' && drives_the_terminal(c) {
            // Every one of them is below U+10000, so four digits hold it.
            out.push_str(&format!("\\u{:04x}", u32::from(c)));
        } else {
            out.push(c);
        }
    }
    out
}

/// A control character, or one with the Unicode `Bidi_Control` property: a
/// terminal acts on it instead of showing it.
fn drives_the_terminal(c: char) -> bool {
    c.is_control()
        || matches!(
            c,
            '\u{061c}'
                | '\u{200e}'
                | '\u{200f}'
                | '\u{202a}'..='\u{202e}'
                | '\u{2066}'..='\u{2069}'
        )
}

/// Names and values are stored text from outside: nothing in them may drive the
/// terminal or reorder what it shows.
fn escaped(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        if drives_the_terminal(c) {
            out.extend(c.escape_unicode());
        } else {
            out.push(c);
        }
    }
    out
}

fn shown(cell: &Cell) -> String {
    match cell {
        Cell::Integer(integer) => integer.to_string(),
        Cell::Real(real) => format!("{real:?}"),
        Cell::Text(text) => escaped(text),
        Cell::Null => "NULL".to_owned(),
    }
}

fn width(text: &str) -> usize {
    text.encode_utf16().count()
}

/// The layout of [`crate::output::render_table`], with its padding capped.
fn table(styles: &Styles, result: &DbQueryResult) -> String {
    let header: Vec<String> = result.columns().iter().map(|name| escaped(name)).collect();
    let rows: Vec<Vec<String>> = result
        .rows()
        .iter()
        .map(|row| row.iter().map(shown).collect())
        .collect();
    let widths: Vec<usize> = header
        .iter()
        .enumerate()
        .map(|(column, name)| {
            rows.iter()
                .map(|row| width(&row[column]))
                .fold(width(name), usize::max)
                .min(MAX_PADDED_WIDTH)
        })
        .collect();
    let line = |cells: &[String]| {
        cells
            .iter()
            .zip(&widths)
            .map(|(cell, padded)| {
                let pad = (padded + 2).saturating_sub(width(cell)).max(2);
                format!("{cell}{}", " ".repeat(pad))
            })
            .collect::<String>()
    };
    let mut output = format!("  {}\n", styles.dim(&line(&header)));
    for row in &rows {
        output.push_str("  ");
        output.push_str(&line(row));
        output.push('\n');
    }
    output
}

fn summary(dry_run: bool, result: &DbPruneResult) -> String {
    let DbPruneResult {
        runs,
        events,
        explanations,
    } = result;
    let mut output = if dry_run {
        format!("  Dry run: would delete {events} events from {runs} runs.\n")
    } else {
        format!("  Deleted {events} events from {runs} runs.\n")
    };
    for explanation in explanations.iter() {
        output.push_str(&format!("  {}\n", escaped(explanation)));
    }
    output
}
