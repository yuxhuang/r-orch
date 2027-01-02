//! `metrics.get` answered from the joined owner's memory. Only the inactive
//! joined session front routes here. No snapshot is opened.
//!
//! `commit_seq` is the daemon's ordinal at admission, as for every joined read.
//! The sample may come from an older tick: the reply does not claim the two
//! match.

use orch_core::store::Caller;
use orch_engine::NativeReadError;
use orch_engine::scheduler::metrics::TickSample;
use orch_infra::sqlite::WalFigures;
use orch_proto::error::{ErrorBody, Execution};
use orch_proto::v3::metrics_get::MetricsGetFrame;

use super::{Authenticated, OpContext, Served, Subject, enter, native_error};
use crate::ops::authorization::DaemonOperation;
use crate::ops::metrics::metrics_reply;
use crate::ops::read_reply::ReadReply;

/// The reply to an admitted `metrics.get`. `last` and then `figures` are each
/// asked once, for the admitted caller, and never for a refused one. A failure of
/// either is an error, never `null`: `null` says only that there is no value.
pub(in crate::ops::authorization) fn last_tick_reply(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    request: &MetricsGetFrame,
    commit_seq: u64,
    last: impl FnOnce(&Caller) -> Result<Option<TickSample>, NativeReadError>,
    figures: impl FnOnce(&Caller) -> Result<WalFigures, NativeReadError>,
) -> Result<ReadReply, ErrorBody> {
    let (sample, figures) = enter(
        served,
        connection,
        authenticated,
        Subject::Daemon(DaemonOperation::ReadMetrics),
        |authority| {
            let sample = last(authority.caller)?;
            Ok((sample, figures(authority.caller)?))
        },
    )?
    .map_err(|failure| {
        let mut error = native_error(failure);
        error.execution = Execution::NotExecuted;
        error
    })?;
    metrics_reply(request, commit_seq, sample.as_ref(), figures)
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::time::Duration;

    use orch_core::scheduler::SchedTask;
    use orch_core::store::StoreError;
    use orch_core::store::leases::Lease;
    use orch_engine::scheduler::metrics::OpenTasks;
    use orch_proto::error::ErrorCode;
    use orch_proto::handshake::{CallerKind, SessionMode};
    use serde_json::json;

    use super::*;
    use crate::ops::authorization::tests::{PROJECT, assert_refused, owner, session, task, worker};

    const NOW: i64 = 1_000;
    const COMMIT: u64 = 41;
    const NONE: &str = r#""writer_commit_seconds":null,"wal_bytes":null,"wal_file_bytes":null"#;

    fn request(id: u64) -> MetricsGetFrame {
        let line = format!(r#"{{"id":{id},"req":{{"op":"metrics.get","args":{{}}}}}}"#);
        MetricsGetFrame::decode(line.as_bytes()).expect("a metrics.get request")
    }

    fn record(connection: &OpContext, caller: Caller, lease: Option<Lease>) -> Authenticated {
        Authenticated {
            session_id: connection.session_id,
            caller,
            lease,
        }
    }

    fn cli() -> OpContext {
        session(CallerKind::Cli, SessionMode::Normal)
    }

    fn served(lease: Option<&Lease>) -> Served<'_> {
        Served {
            project: PROJECT,
            lease,
            now_ms: NOW,
        }
    }

    /// A 25 ms tick that found `counts` tasks in each status.
    fn sample(counts: &[(&str, u32)]) -> TickSample {
        let tasks: Vec<SchedTask> = counts
            .iter()
            .flat_map(|&(status, count)| (0..count).map(move |n| (status, n)))
            .zip(0..)
            .map(|((status, n), ordinal)| SchedTask {
                ordinal,
                task: serde_json::from_value(json!({
                    "id": format!("tsk_{status}_{n}"),
                    "title": "Synthetic metrics task",
                    "description": "",
                    "status": status,
                    "priority": 3,
                    "created_at": "2026-01-01T00:00:00.000Z",
                    "updated_at": "2026-01-01T00:00:00.000Z",
                    "attempts": 0,
                    "max_attempts": 3
                }))
                .expect("the literal fixture row is a valid task"),
            })
            .collect();
        TickSample {
            duration: Duration::from_millis(25),
            open_tasks: OpenTasks::count(&tasks),
        }
    }

    /// The reply to request `id` on the owner's own connection, and how often
    /// the sample was asked for.
    fn ask(
        mode: SessionMode,
        id: u64,
        commit_seq: u64,
        last: Result<Option<TickSample>, NativeReadError>,
    ) -> (Result<ReadReply, ErrorBody>, u32) {
        let connection = session(CallerKind::Cli, mode);
        let authenticated = record(&connection, owner(PROJECT), None);
        let asked = Cell::new(0);
        let reply = last_tick_reply(
            &served(None),
            &connection,
            Some(&authenticated),
            &request(id),
            commit_seq,
            |caller| {
                assert_eq!(*caller, owner(PROJECT));
                asked.set(asked.get() + 1);
                last
            },
            |caller| {
                assert_eq!(*caller, owner(PROJECT));
                Ok(WalFigures::default())
            },
        );
        (reply, asked.get())
    }

    /// The reply's only line: this result never needs parts.
    fn only_line(reply: Result<ReadReply, ErrorBody>) -> String {
        let mut lines: Vec<_> = reply.expect("an admitted read").lines().collect();
        assert_eq!(lines.len(), 1, "one frame");
        String::from_utf8(lines.remove(0)).expect("a frame is UTF-8")
    }

    #[test]
    fn no_tick_is_null_and_a_read_only_session_may_ask() {
        for mode in [SessionMode::Normal, SessionMode::ReadOnly] {
            let (reply, asked) = ask(mode, 7, COMMIT, Ok(None));
            assert_eq!(
                only_line(reply),
                format!(r#"{{"id":7,"ok":{{"last_tick":null,{NONE}}},"commit_seq":41}}"#) + "\n"
            );
            assert_eq!(asked, 1);
        }
    }

    #[test]
    fn a_recorded_tick_is_sent_with_its_duration_and_counts() {
        let recorded = sample(&[
            ("todo", 4),
            ("in_progress", 1),
            ("retrying", 2),
            ("review", 3),
            ("done", 1),
        ]);
        let (reply, asked) = ask(SessionMode::Normal, 8, 42, Ok(Some(recorded)));
        assert_eq!(
            only_line(reply),
            concat!(
                r#"{"id":8,"ok":{"last_tick":{"scheduler_tick_seconds":0.025,"#,
                r#""scheduler_open_tasks":{"todo":4,"in_progress":1,"retrying":2,"review":3}},"#,
                r#""writer_commit_seconds":null,"wal_bytes":null,"wal_file_bytes":null},"#,
                r#""commit_seq":42}"#,
                "\n"
            )
        );
        assert_eq!(asked, 1);
    }

    #[test]
    fn a_tick_that_found_nothing_is_a_sample_of_zeros_and_not_null() {
        let empty = TickSample {
            duration: Duration::ZERO,
            open_tasks: OpenTasks::count(&[]),
        };
        let (reply, _) = ask(SessionMode::Normal, 7, COMMIT, Ok(Some(empty)));
        assert_eq!(
            only_line(reply),
            concat!(
                r#"{"id":7,"ok":{"last_tick":{"scheduler_tick_seconds":0.0,"#,
                r#""scheduler_open_tasks":{"todo":0,"in_progress":0,"retrying":0,"review":0}},"#,
                r#""writer_commit_seconds":null,"wal_bytes":null,"wal_file_bytes":null},"#,
                r#""commit_seq":41}"#,
                "\n"
            )
        );
    }

    #[test]
    fn an_owner_that_cannot_answer_is_an_error_and_never_null() {
        for (failure, code) in [
            (NativeReadError::Stopping, ErrorCode::ShuttingDown),
            (NativeReadError::NotPermitted, ErrorCode::NotPermitted),
        ] {
            let (reply, asked) = ask(SessionMode::Normal, 7, COMMIT, Err(failure));
            let error = reply.expect_err("a failed read has no reply");
            assert_eq!(
                (error.code, error.execution),
                (code, Execution::NotExecuted)
            );
            assert_eq!(asked, 1);
        }
    }

    #[test]
    fn figures_that_cannot_be_read_are_an_error_and_never_null() {
        for (failure, code) in [
            (NativeReadError::Stopping, ErrorCode::ShuttingDown),
            (NativeReadError::NotPermitted, ErrorCode::NotPermitted),
            (
                NativeReadError::Store(StoreError::Backend(orch_core::Error::other(
                    "SQLite writer is closed",
                ))),
                ErrorCode::General,
            ),
        ] {
            let connection = cli();
            let authenticated = record(&connection, owner(PROJECT), None);
            let error = last_tick_reply(
                &served(None),
                &connection,
                Some(&authenticated),
                &request(7),
                COMMIT,
                |_| Ok(None),
                |_| Err(failure),
            )
            .expect_err("a failed read has no reply");
            assert_eq!(
                (error.code, error.execution),
                (code, Execution::NotExecuted)
            );
        }
    }

    #[test]
    fn a_refused_call_never_asks_for_the_sample() {
        let current = Lease {
            task: "tsk_1".into(),
            agent: "agt_1".into(),
            run: "run_1".into(),
            lineage: "lineage".into(),
            epoch: 1,
            expires_at: NOW + 100,
        };
        let newer = Lease {
            epoch: 2,
            ..current.clone()
        };
        let lapsed = Lease {
            expires_at: NOW - 1,
            ..current.clone()
        };
        let here = served(Some(&current));
        let elsewhere = Served {
            project: "other",
            ..here
        };
        let replaced = served(Some(&newer));
        let expired = served(Some(&lapsed));
        let cli = cli();
        let other_connection = session(CallerKind::Cli, SessionMode::Normal);
        let mcp = session(CallerKind::Mcp, SessionMode::Normal);
        let agent = session(CallerKind::Agent, SessionMode::Normal);
        let tui = session(CallerKind::Tui, SessionMode::Normal);
        let web = session(CallerKind::Web, SessionMode::Normal);
        let asked = Cell::new(0);
        let refused = |served: &Served<'_>, connection: &OpContext, record: Option<&_>| {
            assert_refused(last_tick_reply(
                served,
                connection,
                record,
                &request(7),
                COMMIT,
                |_| {
                    asked.set(asked.get() + 1);
                    Ok(None)
                },
                |_| {
                    asked.set(asked.get() + 1);
                    Ok(WalFigures::default())
                },
            ));
        };

        for (what, served, connection, caller) in [
            ("a worker", &here, &cli, worker()),
            ("a task with its current lease", &here, &cli, task()),
            ("the owner of another project", &here, &cli, owner("other")),
            ("another served project", &elsewhere, &cli, owner(PROJECT)),
            ("an MCP session", &here, &mcp, owner(PROJECT)),
            ("agent context", &here, &agent, owner(PROJECT)),
            ("the dashboard", &here, &tui, owner(PROJECT)),
            ("the web page", &here, &web, owner(PROJECT)),
            ("a replaced lease", &replaced, &cli, owner(PROJECT)),
            ("an expired lease", &expired, &cli, owner(PROJECT)),
        ] {
            // Printed for the case that fails.
            println!("{what}");
            let authenticated = record(connection, caller, Some(current.clone()));
            refused(served, connection, Some(&authenticated));
            assert_eq!(asked.get(), 0, "{what}");
        }
        let theirs = record(&other_connection, owner(PROJECT), Some(current.clone()));
        refused(&here, &cli, Some(&theirs));
        refused(&here, &cli, None);
        assert_eq!(asked.get(), 0, "another connection's record and none");

        // The same lease and counter see an admitted call.
        let mine = record(&cli, owner(PROJECT), Some(current.clone()));
        last_tick_reply(
            &here,
            &cli,
            Some(&mine),
            &request(7),
            COMMIT,
            |_| {
                asked.set(asked.get() + 1);
                Ok(None)
            },
            |_| {
                asked.set(asked.get() + 1);
                Ok(WalFigures::default())
            },
        )
        .expect("the owner holding the lease is admitted");
        assert_eq!(asked.get(), 2);
    }
}
