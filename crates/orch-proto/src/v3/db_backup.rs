//! Inactive protocol 3 request and result for `db.backup` (R75).

use super::db_export::BackupName;
use super::request::RequestError;
use crate::frame::{MAX_DEPTH, MAX_FRAME_BYTES, RequestId};
use crate::ndjson::check_depth;
use serde::de::{MapAccess, Visitor, value::MapAccessDeserializer};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::value::RawValue;
use std::borrow::Cow;
use std::fmt;

pub const OP: &str = "db.backup";

/// The session supplies the project. The request has no destination or key.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DbBackupArgs {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "op", content = "args")]
pub enum DbBackupRequest {
    #[serde(rename = "db.backup")]
    Backup(DbBackupArgs),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct DbBackupFrame {
    pub id: RequestId,
    pub req: DbBackupRequest,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FrameWire<'a> {
    id: RequestId,
    #[serde(borrow)]
    req: &'a RawValue,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestWire<'a> {
    #[serde(borrow)]
    op: Cow<'a, str>,
    #[serde(borrow)]
    args: &'a RawValue,
}

fn object<'a, T: Deserialize<'a>>(text: &'a [u8]) -> Option<T> {
    if text.trim_ascii_start().first() != Some(&b'{') {
        return None;
    }
    serde_json::from_slice(text).ok()
}

impl DbBackupFrame {
    /// Decode a line without its LF. Errors describe the violated rule.
    pub fn decode(line: &[u8]) -> Result<Self, RequestError> {
        if line.len() > MAX_FRAME_BYTES {
            return Err(RequestError::TooLarge);
        }
        check_depth(line, MAX_DEPTH).map_err(|_| RequestError::TooDeep)?;
        let frame: FrameWire = object(line).ok_or(RequestError::Shape)?;
        let request: RequestWire = object(frame.req.get().as_bytes()).ok_or(RequestError::Shape)?;
        if request.op != OP {
            return Err(RequestError::Arguments);
        }
        let args = object(request.args.get().as_bytes()).ok_or(RequestError::Arguments)?;
        Ok(Self {
            id: frame.id,
            req: DbBackupRequest::Backup(args),
        })
    }
}

/// One directory name under the daemon's backups directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DbBackupResult {
    pub name: BackupName,
}

impl<'de> Deserialize<'de> for DbBackupResult {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Fields {
            name: BackupName,
        }

        struct Object;

        impl<'de> Visitor<'de> for Object {
            type Value = DbBackupResult;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a backup result object")
            }

            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
                let Fields { name } = Fields::deserialize(MapAccessDeserializer::new(map))?;
                Ok(DbBackupResult { name })
            }
        }

        deserializer.deserialize_map(Object)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backup_request_round_trips_as_a_closed_keyless_object() {
        let line = br#"{"id":1,"req":{"op":"db.backup","args":{}}}"#;
        let frame = DbBackupFrame::decode(line).expect("empty backup request");
        assert_eq!(
            serde_json::to_vec(&frame).expect("the backup frame serializes"),
            line.as_slice()
        );
        for req in [
            r#"{"op":"db.backup","args":[]}"#,
            r#"{"op":"db.backup","args":null}"#,
            r#"{"op":"db.backup","args":{"to":"backup"}}"#,
            r#"{"op":"db.backup","args":{},"key":"duplicate"}"#,
            r#"{"op":"db.backup","args":{},"args":{}}"#,
            r#"{"op":"db.backup"}"#,
            r#"{"op":"db.export","args":{}}"#,
        ] {
            let line = format!(r#"{{"id":1,"req":{req}}}"#);
            assert!(DbBackupFrame::decode(line.as_bytes()).is_err(), "{req}");
        }
    }

    #[test]
    fn backup_result_requires_one_safe_directory_name() {
        let json = r#"{"name":"synthetic-backup"}"#;
        let result: DbBackupResult = serde_json::from_str(json).expect("safe backup name");
        assert_eq!(
            serde_json::to_string(&result).expect("the backup result serializes"),
            json
        );
        for invalid in [
            r#"["synthetic-backup"]"#,
            r#"{}"#,
            r#"{"name":"../elsewhere"}"#,
            r#"{"name":"backup","name":"another"}"#,
            r#"{"name":"backup","path":"/tmp/backup"}"#,
        ] {
            assert!(
                serde_json::from_str::<DbBackupResult>(invalid).is_err(),
                "{invalid}"
            );
        }
    }
}
