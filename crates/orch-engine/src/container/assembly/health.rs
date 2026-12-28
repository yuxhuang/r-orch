//! Memory-only storage health (4A). No member contains diagnostic text,
//! identities or paths.

use std::{future::Future, time::Duration};

use serde_json::{Value, json};

use super::BackupFailureCode;

const FINISH_WAIT: Duration = Duration::from_millis(250);
const POOL_FAILURES_REPORTED: u32 = 3;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StorageHealth {
    /// The latched storage failure, which clears on restart.
    pub(crate) writer: Option<LatchedFailure>,
    pub(crate) pooled_read_failures: Option<u32>,
    /// Absent while no checkpoint job runs.
    pub(crate) checkpoint: Option<NoCheckpoint>,
    /// Absent when the owner could not report its counts in time.
    pub(crate) finishes: Option<FinishCounts>,
    pub(crate) last_tool_failure: ToolFailures,
}

/// No runtime keeps a handle on a checkpoint job, so there is no report to
/// hold. Giving it one replaces this type, and `report` then stops compiling
/// until it says what the reply carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NoCheckpoint {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LatchedFailure {
    pub(crate) connection: FailureConnection,
    pub(crate) causes: Vec<FailureCause>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FailureCause {
    pub(crate) side: FailureSide,
    pub(crate) cause: FatalKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailureConnection {
    Writer,
    Reader,
    Checkpoint,
    Tool,
    Artifact,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailureSide {
    Operation,
    Rollback,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FatalKind {
    SqliteCorrupt,
    SqliteNotADatabase,
    ConsecutiveIoErrors,
    RetryWithoutCommit,
    SettlementFailed,
    LogicalCorruption,
    RollbackLeftTransactionOpen,
    SynchronousNotRestored,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FinishCounts {
    pub(crate) unspooled: usize,
    pub(crate) counter_exhausted: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ToolFailures {
    pub(crate) backup: Option<ToolFailure>,
    pub(crate) export: Option<ToolFailure>,
    pub(crate) query: Option<ToolFailure>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ToolFailure {
    pub(crate) at_ms: i64,
    pub(crate) code: ToolCode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ToolCode {
    Backup(BackupFailureCode),
}

impl StorageHealth {
    /// The wire object. The engine does not depend on the protocol crate, whose
    /// closed decoder refuses any name or key it does not know.
    pub(super) fn report(&self) -> Value {
        let writer = self.writer.as_ref().map(|failure| {
            let connection = match failure.connection {
                FailureConnection::Writer => "writer",
                FailureConnection::Reader => "reader",
                FailureConnection::Checkpoint => "checkpoint",
                FailureConnection::Tool => "tool",
                FailureConnection::Artifact => "artifact",
            };
            let causes: Vec<Value> = failure
                .causes
                .iter()
                .map(|pair| {
                    let side = match pair.side {
                        FailureSide::Operation => "operation",
                        FailureSide::Rollback => "rollback",
                    };
                    let cause = match pair.cause {
                        FatalKind::SqliteCorrupt => "sqlite_corrupt",
                        FatalKind::SqliteNotADatabase => "sqlite_not_a_database",
                        FatalKind::ConsecutiveIoErrors => "consecutive_io_errors",
                        FatalKind::RetryWithoutCommit => "retry_without_commit",
                        FatalKind::SettlementFailed => "settlement_failed",
                        FatalKind::LogicalCorruption => "logical_corruption",
                        FatalKind::RollbackLeftTransactionOpen => "rollback_left_transaction_open",
                        FatalKind::SynchronousNotRestored => "synchronous_not_restored",
                    };
                    json!({"side": side, "cause": cause})
                })
                .collect();
            json!({"connection": connection, "causes": causes})
        });
        let checkpoint: Option<Value> = self.checkpoint.map(|never| match never {});
        let finishes = self.finishes.map(|counts| {
            json!({
                "unspooled": counts.unspooled,
                "counter_exhausted": counts.counter_exhausted,
            })
        });
        let tool = |failure: Option<ToolFailure>| {
            failure.map(|failure| {
                let ToolCode::Backup(code) = failure.code;
                let code = match code {
                    BackupFailureCode::Unavailable => "unavailable",
                    BackupFailureCode::Generation => "generation",
                    BackupFailureCode::Project => "project",
                    BackupFailureCode::Naming => "naming",
                    BackupFailureCode::Space => "space",
                    BackupFailureCode::Measurement => "measurement",
                    BackupFailureCode::Calculation => "calculation",
                    BackupFailureCode::Parent => "parent",
                    BackupFailureCode::Failed => "failed",
                };
                json!({"at": failure.at_ms, "code": code})
            })
        };
        json!({
            "writer": writer,
            "pooled_read_failures": self.pooled_read_failures,
            "checkpoint": checkpoint,
            "finishes": finishes,
            "last_tool_failure": {
                "backup": tool(self.last_tool_failure.backup),
                "export": tool(self.last_tool_failure.export),
                "query": tool(self.last_tool_failure.query),
            },
        })
    }
}

pub(super) fn reported_streak(streak: u32) -> Option<u32> {
    (streak >= POOL_FAILURES_REPORTED).then_some(streak)
}

pub(super) async fn bounded_finishes(
    report: impl Future<Output = (usize, bool)>,
) -> Option<FinishCounts> {
    let (unspooled, counter_exhausted) = tokio::time::timeout(FINISH_WAIT, report).await.ok()?;
    Some(FinishCounts {
        unspooled,
        counter_exhausted,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn health_reports_streak_from_the_third_and_clears_on_reset() {
        assert_eq!(
            [0, 1, 2, 3, 4, 0].map(reported_streak),
            [None, None, None, Some(3), Some(4), None]
        );
    }

    /// The daemon's `joined_reads` tests decode these same texts with the closed
    /// protocol type.
    #[test]
    fn health_report_writes_every_member_under_its_wire_name() {
        let clear = StorageHealth {
            writer: None,
            pooled_read_failures: None,
            checkpoint: None,
            finishes: None,
            last_tool_failure: ToolFailures::default(),
        };
        let absent = concat!(
            r#"{"writer":null,"pooled_read_failures":null,"checkpoint":null,"finishes":null,"#,
            r#""last_tool_failure":{"backup":null,"export":null,"query":null}}"#,
        );
        assert_eq!(clear.report(), wire(absent));

        let failed = StorageHealth {
            writer: Some(LatchedFailure {
                connection: FailureConnection::Tool,
                causes: vec![FailureCause {
                    side: FailureSide::Rollback,
                    cause: FatalKind::RollbackLeftTransactionOpen,
                }],
            }),
            pooled_read_failures: Some(3),
            finishes: Some(FinishCounts {
                unspooled: 2,
                counter_exhausted: true,
            }),
            last_tool_failure: ToolFailures {
                backup: Some(ToolFailure {
                    at_ms: 1000,
                    code: ToolCode::Backup(BackupFailureCode::Space),
                }),
                export: None,
                query: None,
            },
            ..clear
        };
        let present = concat!(
            r#"{"writer":{"connection":"tool","causes":["#,
            r#"{"side":"rollback","cause":"rollback_left_transaction_open"}]},"#,
            r#""pooled_read_failures":3,"checkpoint":null,"#,
            r#""finishes":{"unspooled":2,"counter_exhausted":true},"#,
            r#""last_tool_failure":{"backup":{"at":1000,"code":"space"},"#,
            r#""export":null,"query":null}}"#,
        );
        assert_eq!(failed.report(), wire(present));

        let mut named = failed.clone();
        for (connection, name) in [
            (FailureConnection::Writer, "writer"),
            (FailureConnection::Reader, "reader"),
            (FailureConnection::Checkpoint, "checkpoint"),
            (FailureConnection::Tool, "tool"),
            (FailureConnection::Artifact, "artifact"),
        ] {
            named.writer = Some(LatchedFailure {
                connection,
                causes: Vec::new(),
            });
            assert_eq!(named.report()["writer"]["connection"], name);
        }
        for (side, side_name) in [
            (FailureSide::Operation, "operation"),
            (FailureSide::Rollback, "rollback"),
        ] {
            for (cause, name) in [
                (FatalKind::SqliteCorrupt, "sqlite_corrupt"),
                (FatalKind::SqliteNotADatabase, "sqlite_not_a_database"),
                (FatalKind::ConsecutiveIoErrors, "consecutive_io_errors"),
                (FatalKind::RetryWithoutCommit, "retry_without_commit"),
                (FatalKind::SettlementFailed, "settlement_failed"),
                (FatalKind::LogicalCorruption, "logical_corruption"),
                (
                    FatalKind::RollbackLeftTransactionOpen,
                    "rollback_left_transaction_open",
                ),
                (
                    FatalKind::SynchronousNotRestored,
                    "synchronous_not_restored",
                ),
            ] {
                named.writer = Some(LatchedFailure {
                    connection: FailureConnection::Writer,
                    causes: vec![FailureCause { side, cause }],
                });
                assert_eq!(
                    named.report()["writer"]["causes"],
                    serde_json::json!([{"side": side_name, "cause": name}])
                );
            }
        }
        for (code, name) in [
            (BackupFailureCode::Unavailable, "unavailable"),
            (BackupFailureCode::Generation, "generation"),
            (BackupFailureCode::Project, "project"),
            (BackupFailureCode::Naming, "naming"),
            (BackupFailureCode::Space, "space"),
            (BackupFailureCode::Measurement, "measurement"),
            (BackupFailureCode::Calculation, "calculation"),
            (BackupFailureCode::Parent, "parent"),
            (BackupFailureCode::Failed, "failed"),
        ] {
            named.last_tool_failure.backup = Some(ToolFailure {
                at_ms: 1000,
                code: ToolCode::Backup(code),
            });
            assert_eq!(named.report()["last_tool_failure"]["backup"]["code"], name);
        }
    }

    fn wire(text: &str) -> Value {
        serde_json::from_str(text).expect("the literal is JSON")
    }
}
