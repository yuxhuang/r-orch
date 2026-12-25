//! `db.export` on protocol 3, **inactive** (SQLite storage spec R80; plan T23).
//!
//! The closed types of one change. Only [`DbExportFrame::decode`] reads its
//! request. It has no request key, and replies use [`super::response`].
//! The live protocol is still [`crate::LOCAL_PROTOCOL`].

use super::request::RequestError;
use crate::frame::{MAX_DEPTH, MAX_FRAME_BYTES, RequestId};
use crate::ndjson::check_depth;
use crate::path::WirePath;
use serde::de::{self, MapAccess, Visitor, value::MapAccessDeserializer};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::value::RawValue;
use std::borrow::Cow;
use std::fmt;
use std::marker::PhantomData;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

/// The name of the operation in [`super::FUTURE_OPERATIONS`].
pub const OP: &str = "db.export";

/// The one-line privacy notice shown before sending the request.
pub const NOTICE: &str = "note: the export holds private project data, including historical \
machine details (paths, process ids, boot ids); anyone who can read the file can read them";

/// An absolute path with a final file name, kept as raw Unix bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportPath(WirePath);

/// The path is relative or ends without a normal name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("export destination must be absolute and end in a file name")]
pub struct InvalidExportPath;

impl TryFrom<WirePath> for ExportPath {
    type Error = InvalidExportPath;

    fn try_from(path: WirePath) -> Result<Self, Self::Error> {
        let bytes = path.as_path().as_os_str().as_bytes();
        // Path::components hides a trailing slash or dot. The parent spelling,
        // including any internal "..", belongs to the destination opener.
        let name = bytes.rsplit(|&byte| byte == b'/').next();
        if !path.as_path().is_absolute() || matches!(name, None | Some(b"" | b"." | b"..")) {
            return Err(InvalidExportPath);
        }
        Ok(Self(path))
    }
}

impl ExportPath {
    /// The destination exactly as supplied, without normalization.
    pub fn as_path(&self) -> &Path {
        self.0.as_path()
    }
}

impl Serialize for ExportPath {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.as_path().to_str() {
            Some(text) => serializer.serialize_str(text),
            None => self.0.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for ExportPath {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Wire {
            Text(String),
            Raw(WirePath),
        }

        let path = match Wire::deserialize(deserializer)? {
            Wire::Text(text) => WirePath::new(text).map_err(de::Error::custom)?,
            Wire::Raw(path) if path.as_path().to_str().is_none() => path,
            Wire::Raw(_) => return Err(de::Error::custom("UTF-8 export paths must be strings")),
        };
        Self::try_from(path).map_err(de::Error::custom)
    }
}

/// The exclusive export's destination.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DbExportArgs {
    pub to: ExportPath,
}

impl<'de> Deserialize<'de> for DbExportArgs {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Args {
            to: ExportPath,
        }
        let Args { to } = deserialize_object(deserializer)?;
        Ok(Self { to })
    }
}

/// The sole operation carried by an export frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "op", content = "args")]
pub enum DbExportRequest {
    #[serde(rename = "db.export")]
    Export(DbExportArgs),
}

/// One request frame, decoded by [`Self::decode`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DbExportFrame {
    pub id: RequestId,
    pub req: DbExportRequest,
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
struct ReqWire<'a> {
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

impl DbExportFrame {
    /// Decode one line without its LF. Errors name the rule, never the input.
    pub fn decode(line: &[u8]) -> Result<Self, RequestError> {
        if line.len() > MAX_FRAME_BYTES {
            return Err(RequestError::TooLarge);
        }
        check_depth(line, MAX_DEPTH).map_err(|_| RequestError::TooDeep)?;
        let frame: FrameWire = object(line).ok_or(RequestError::Shape)?;
        let req: ReqWire = object(frame.req.get().as_bytes()).ok_or(RequestError::Shape)?;
        if req.op != OP {
            return Err(RequestError::Arguments);
        }
        let args = serde_json::from_str(req.args.get()).map_err(|_| RequestError::Arguments)?;
        Ok(Self {
            id: frame.id,
            req: DbExportRequest::Export(args),
        })
    }
}

/// Whether publication is confirmed durable. A retained backup accompanies
/// unconfirmed publication, including on a filesystem without that guarantee.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Publication {
    Durable,
    Unconfirmed,
}

/// Exactly 64 lowercase hexadecimal digits of the manifest digest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct Sha256Hex(String);

impl TryFrom<String> for Sha256Hex {
    type Error = &'static str;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        if text.len() == 64 && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
            Ok(Self(text))
        } else {
            Err("manifest digest must be 64 lowercase hexadecimal digits")
        }
    }
}

/// One safe backup directory name, including its stored generation and suffix.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct BackupName(String);

impl TryFrom<String> for BackupName {
    type Error = &'static str;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        if !name.is_empty()
            && name.len() <= 96
            && !name.starts_with('.')
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            Ok(Self(name))
        } else {
            Err("invalid export backup name")
        }
    }
}

/// What happened to the temporary backup. The `name` member is always present.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum BackupState {
    Removed { name: () },
    CleanupFailed { name: BackupName },
    Retained { name: BackupName },
}

/// The export's settlement, archive length and manifest digest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DbExportResult {
    pub publication: Publication,
    pub bytes: u64,
    pub manifest_sha256: Sha256Hex,
    pub backup: BackupState,
}

impl<'de> Deserialize<'de> for DbExportResult {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct ResultWire {
            publication: Publication,
            bytes: u64,
            manifest_sha256: Sha256Hex,
            #[serde(deserialize_with = "deserialize_object")]
            backup: BackupState,
        }

        let ResultWire {
            publication,
            bytes,
            manifest_sha256,
            backup,
        } = deserialize_object(deserializer)?;
        match (publication, &backup) {
            (
                Publication::Durable,
                BackupState::Removed { .. } | BackupState::CleanupFailed { .. },
            )
            | (Publication::Unconfirmed, BackupState::Retained { .. }) => Ok(Self {
                publication,
                bytes,
                manifest_sha256,
                backup,
            }),
            _ => Err(de::Error::custom(
                "export publication and backup states disagree",
            )),
        }
    }
}

// Derived structs accept an array in field order. These wire members are
// closed JSON objects even when decoded outside the frame decoder.
fn deserialize_object<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<T, D::Error> {
    struct Object<T>(PhantomData<T>);

    impl<'de, T: Deserialize<'de>> Visitor<'de> for Object<T> {
        type Value = T;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("an export object")
        }

        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
            T::deserialize(MapAccessDeserializer::new(map))
        }
    }

    deserializer.deserialize_map(Object(PhantomData))
}
