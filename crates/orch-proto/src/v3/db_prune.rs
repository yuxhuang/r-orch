//! Inactive `db.prune` request (R79, plan T22).
//! Only [`DbPruneFrame::decode`] reads it. The caller owns authorization, the
//! project and the configured retention.

use super::{decode_standalone, request::RequestError};
use crate::frame::RequestId;
use serde::{Deserialize, Serialize};

pub const OP: &str = "db.prune";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DbPruneArgs {
    /// `--dry-run`. Required: a request that leaves it out deletes nothing.
    pub dry_run: bool,
    /// `--older-than`, in days. It can only lengthen a configured age, so every
    /// whole number is one; `null` or absent keeps the configured ages.
    pub older_than: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "op", content = "args")]
pub enum DbPruneRequest {
    #[serde(rename = "db.prune")]
    Prune(DbPruneArgs),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct DbPruneFrame {
    pub id: RequestId,
    pub req: DbPruneRequest,
}

impl DbPruneFrame {
    /// Decode one line without its LF. Errors describe the rule, not the input.
    pub fn decode(line: &[u8]) -> Result<Self, RequestError> {
        let (id, args) = decode_standalone(line, OP)?;
        Ok(Self {
            id,
            req: DbPruneRequest::Prune(args),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame::RequestFrame;
    use crate::ops::{CATALOGUE, OpClass};
    use crate::v3::class_of;
    use crate::v3::key::{KeyRule, key_rule};
    use crate::v3::request::RequestFrame3;

    const FRAME: &str =
        r#"{"id":7,"req":{"op":"db.prune","args":{"dry_run":true,"older_than":180}}}"#;

    fn decode_args(args: &str) -> Result<DbPruneFrame, RequestError> {
        let line = format!(r#"{{"id":7,"req":{{"op":"db.prune","args":{args}}}}}"#);
        DbPruneFrame::decode(line.as_bytes())
    }

    fn args_of(frame: &DbPruneFrame) -> DbPruneArgs {
        let DbPruneRequest::Prune(args) = frame.req;
        args
    }

    #[test]
    fn request_round_trips_and_stays_dormant() {
        let frame = DbPruneFrame::decode(FRAME.as_bytes()).unwrap();
        assert_eq!(
            args_of(&frame),
            DbPruneArgs {
                dry_run: true,
                older_than: Some(180)
            }
        );
        assert_eq!(serde_json::to_string(&frame).unwrap(), FRAME);

        // An omitted age and a null one are the same request.
        let omitted = decode_args(r#"{"dry_run":false}"#).unwrap();
        assert_eq!(args_of(&omitted).older_than, None);
        let line = serde_json::to_string(&omitted).unwrap();
        assert_eq!(DbPruneFrame::decode(line.as_bytes()), Ok(omitted));

        assert_eq!(crate::LOCAL_PROTOCOL, 2);
        assert_eq!(class_of(OP), Some(OpClass::Destructive));
        assert_eq!(key_rule(OP, OpClass::Destructive), KeyRule::Ignored);
        assert!(!CATALOGUE.iter().any(|(op, _)| *op == OP));
        assert!(serde_json::from_str::<RequestFrame>(FRAME).is_err());
        assert!(RequestFrame3::decode(FRAME.as_bytes()).is_err());
    }

    #[test]
    fn request_takes_any_whole_number_of_days() {
        for days in [0, u32::MAX] {
            let frame = decode_args(&format!(r#"{{"dry_run":true,"older_than":{days}}}"#)).unwrap();
            assert_eq!(args_of(&frame).older_than, Some(days));
        }
        for days in ["-1", "4294967296", "1.5", r#""30""#] {
            assert_eq!(
                decode_args(&format!(r#"{{"dry_run":true,"older_than":{days}}}"#)),
                Err(RequestError::Arguments),
                "{days}"
            );
        }
    }

    #[test]
    fn request_binds_its_operation_and_refuses_every_other_shape() {
        // A request that does not say `dry_run` is never read as a real prune.
        for args in [
            "{}",
            "null",
            "[true,30]",
            r#"{"older_than":30}"#,
            r#"{"dry_run":null}"#,
            r#"{"dry_run":0}"#,
            r#"{"dry_run":"false"}"#,
            r#"{"dryRun":false}"#,
            r#"{"dry_run":true,"dry_run":false}"#,
            r#"{"dry_run":true,"older_than":1,"older_than":1}"#,
            r#"{"dry_run":true,"older-than":30}"#,
        ] {
            assert_eq!(decode_args(args), Err(RequestError::Arguments), "{args}");
        }
        for op in ["db.query", "db.verify", "DB.PRUNE", ""] {
            let line = FRAME.replace("db.prune", op);
            assert_eq!(
                DbPruneFrame::decode(line.as_bytes()),
                Err(RequestError::Arguments),
                "{op}"
            );
        }
        for line in [
            r#"[7,{"op":"db.prune","args":{"dry_run":true}}]"#,
            r#"{"id":7,"key":"0123456789abcdef","req":{"op":"db.prune","args":{"dry_run":true}}}"#,
            r#"{"id":7,"req":{"op":"db.prune","args":{"dry_run":true}}}{}"#,
        ] {
            assert_eq!(
                DbPruneFrame::decode(line.as_bytes()),
                Err(RequestError::Shape),
                "{line}"
            );
        }
    }
}
