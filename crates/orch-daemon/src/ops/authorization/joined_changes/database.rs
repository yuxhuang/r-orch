//! Inactive joined database operations. The typed prune request has no key.

use std::future::Future;

use orch_core::store::{Caller, Record};
use orch_engine::{NativeReadError, maintenance::prune::Retention};
use orch_infra::sqlite::{
    EventPruneAdmission, EventPrunePass, FAILED_RETENTION_KEY, SUCCESS_RETENTION_KEY,
};
use orch_proto::{
    bounded::{BoundedString, BoundedVec},
    error::{ErrorBody, ErrorCode, Execution},
    v3::db_prune::{DbPruneFrame, DbPruneRequest, DbPruneResult},
};

use super::OpContext;
use crate::ops::authorization::db_prune::{
    DbPruneBinding,
    reply::{PruneArgs, prune, prune_execution},
};
use crate::ops::get_reply::config::damaged;
use crate::ops::protocol3::read_error;

pub(in crate::ops::authorization) async fn prune_events(
    binding: &DbPruneBinding,
    project: &str,
    connection: &OpContext,
    frame: &DbPruneFrame,
    cancelled: impl Future<Output = ()>,
    open: impl FnOnce(Caller) -> Result<EventPrunePass, NativeReadError>,
) -> Result<DbPruneResult, ErrorBody> {
    let DbPruneRequest::Prune(args) = frame.req;
    let reply = binding
        .admit(project, connection, |authority| {
            prune(
                authority.caller.clone(),
                PruneArgs {
                    dry_run: args.dry_run,
                    older_than: args.older_than,
                },
                cancelled,
                open,
                async |pass| retention(pass).await,
            )
        })?
        .await?;
    let encoding_error = || {
        ErrorBody::new(
            ErrorCode::General,
            "could not encode event prune reply",
            prune_execution(args.dry_run),
        )
    };
    let explanations = reply
        .explanations
        .into_iter()
        .map(BoundedString::new)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| encoding_error())?;
    Ok(DbPruneResult {
        runs: reply.pruned.runs,
        events: reply.pruned.events,
        explanations: BoundedVec::new(explanations).map_err(|_| encoding_error())?,
    })
}

async fn retention(pass: &EventPrunePass) -> Result<Retention, ErrorBody> {
    let (success, failed) = pass.retention_rows().await.map_err(|error| {
        if EventPruneAdmission::is_interruption(&error) {
            ErrorBody::new(
                ErrorCode::General,
                "event prune interrupted",
                Execution::NotExecuted,
            )
        } else {
            read_error(&error)
        }
    })?;
    let defaults = Retention::default();
    Ok(Retention {
        success_days: days(
            SUCCESS_RETENTION_KEY,
            success.as_ref(),
            defaults.success_days,
        )?,
        failed_days: days(FAILED_RETENTION_KEY, failed.as_ref(), defaults.failed_days)?,
    })
}

fn days(key: &str, row: Option<&Record>, default: Option<u32>) -> Result<Option<u32>, ErrorBody> {
    Retention::decode_row(row, default).ok_or_else(|| damaged(key))
}

#[cfg(test)]
mod tests {
    use orch_core::store::{ConfigEntry, Entity, Revision};
    use serde_json::{Value, json};

    use super::*;
    use crate::ops::get_reply::config;

    #[test]
    fn stored_event_retention_matches_config_and_scheduled_values() {
        let Retention {
            success_days,
            failed_days,
        } = Retention::default();
        for (key, default, expected_default) in [
            (SUCCESS_RETENTION_KEY, success_days, 90),
            (FAILED_RETENTION_KEY, failed_days, 365),
        ] {
            let (name, setting) = config::known(key).expect("retention is a known setting");
            let cases = [
                (None, Some(Some(expected_default))),
                (Some(r#""never""#), Some(None)),
                (Some("0"), Some(Some(0))),
                (Some(" 42 "), Some(Some(42))),
                (Some("4294967295"), Some(Some(u32::MAX))),
                (Some("4294967296"), None),
                (Some("-1"), None),
                (Some("1.0"), None),
                (Some("1e0"), None),
                (Some("null"), None),
                (Some("true"), None),
                (Some(r#""42""#), None),
                (Some("never"), None),
            ];
            for (text, expected) in cases {
                let row = text.map(|text| Record {
                    entity: Entity::Config(ConfigEntry {
                        key: key.into(),
                        value: text.into(),
                    }),
                    revision: Revision::ONE,
                    position: 0,
                });
                let row = row.as_ref();
                assert_eq!(
                    Retention::decode_row(row, default),
                    expected,
                    "{key} {text:?}"
                );
                let shown = config::decode(name, setting, row);
                let prune = days(key, row, default);
                match expected {
                    Some(expected) => {
                        assert_eq!(prune.expect("valid prune retention"), expected);
                        let value = expected.map_or_else(|| json!("never"), Value::from);
                        assert_eq!(shown.expect("valid config retention"), Some(value));
                    }
                    None => {
                        for error in [
                            prune.expect_err("invalid prune retention"),
                            shown.expect_err("invalid config retention"),
                        ] {
                            assert_eq!(error.code, ErrorCode::General);
                            assert_eq!(error.execution, Execution::NotExecuted);
                        }
                    }
                }
            }
        }
    }
}
