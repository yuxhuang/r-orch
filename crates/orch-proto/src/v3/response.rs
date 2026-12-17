//! The terminal `ok` frame of protocol 3 (spec R47).
//!
//! `{"id":1,"ok":<result>,"commit_seq":42}` as in protocol 2, plus, for a
//! request whose key had already been stored, `"replayed":true`, and when that
//! result was over 64 KiB and so was not kept, `"result_truncated":true` with
//! `ok` null. A frame that is not a replay carries neither field.

use crate::error::ErrorBody;
use crate::frame::RequestId;
use serde::ser;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::value::RawValue;

/// `ok`, the first result again (a replay), and whether it was kept.
///
/// The flags and the body are public, so a caller can build a state that the
/// decoder refuses. The three constructors only build consistent ones, and
/// encoding checks the rest: [`OkFrame3::check`] runs before the first byte is
/// written, so a frame no client can read is an error and not a frame.
#[derive(Debug, Clone, Deserialize)]
#[serde(try_from = "OkWire3")]
pub struct OkFrame3 {
    pub id: RequestId,
    pub ok: Box<RawValue>,
    /// The daemon's commit ordinal as the frame of protocol 2 gives it. On a
    /// replay it is the one observed when the replay was answered; it is not
    /// stored with the key.
    pub commit_seq: u64,
    /// The key was stored: this is the first result, and nothing was changed.
    pub replayed: bool,
    /// A replay whose result was over 64 KiB: `ok` is null.
    pub result_truncated: bool,
}

/// A frame whose flags and body do not agree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum InconsistentOk {
    #[error("result_truncated is only for a replay")]
    TruncatedWithoutReplay,
    #[error("a result that was not kept is null")]
    TruncatedWithBody,
}

impl OkFrame3 {
    /// The rules the decoder holds the flags to: a result that was not kept is a
    /// replay, and its body is null.
    pub fn check(&self) -> Result<(), InconsistentOk> {
        if self.result_truncated && !self.replayed {
            return Err(InconsistentOk::TruncatedWithoutReplay);
        }
        if self.result_truncated && self.ok.get() != "null" {
            return Err(InconsistentOk::TruncatedWithBody);
        }
        Ok(())
    }

    /// A first execution, or an operation that takes no key.
    pub fn applied(id: RequestId, ok: Box<RawValue>, commit_seq: u64) -> Self {
        Self {
            id,
            ok,
            commit_seq,
            replayed: false,
            result_truncated: false,
        }
    }

    /// The stored result of an earlier execution.
    pub fn replay(id: RequestId, ok: Box<RawValue>, commit_seq: u64) -> Self {
        Self {
            id,
            ok,
            commit_seq,
            replayed: true,
            result_truncated: false,
        }
    }

    /// An earlier execution whose result was over 64 KiB and was not kept.
    pub fn replay_without_result(id: RequestId, commit_seq: u64) -> Self {
        Self {
            id,
            ok: RawValue::from_string("null".to_owned()).expect("null is JSON"),
            commit_seq,
            replayed: true,
            result_truncated: true,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OkWire3 {
    id: RequestId,
    ok: Box<RawValue>,
    commit_seq: u64,
    #[serde(default)]
    replayed: bool,
    #[serde(default)]
    result_truncated: bool,
}

impl TryFrom<OkWire3> for OkFrame3 {
    type Error = InconsistentOk;
    fn try_from(w: OkWire3) -> Result<Self, Self::Error> {
        let frame = OkFrame3 {
            id: w.id,
            ok: w.ok,
            commit_seq: w.commit_seq,
            replayed: w.replayed,
            result_truncated: w.result_truncated,
        };
        frame.check()?;
        Ok(frame)
    }
}

impl Serialize for OkFrame3 {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        /// The same members as [`OkWire3`], borrowing the body.
        #[derive(Serialize)]
        struct OkWire3Ref<'a> {
            id: RequestId,
            ok: &'a RawValue,
            commit_seq: u64,
            #[serde(skip_serializing_if = "std::ops::Not::not")]
            replayed: bool,
            #[serde(skip_serializing_if = "std::ops::Not::not")]
            result_truncated: bool,
        }
        self.check().map_err(ser::Error::custom)?;
        OkWire3Ref {
            id: self.id,
            ok: &self.ok,
            commit_seq: self.commit_seq,
            replayed: self.replayed,
            result_truncated: self.result_truncated,
        }
        .serialize(serializer)
    }
}

/// `{"id":1,"err":{...}}` of protocol 3: the frame of protocol 2 with all sixteen
/// error codes (spec R51). Protocol 2's [`crate::frame::ErrFrame`] reads only the
/// twelve it had, as the daemons that predate this one do.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ErrFrame3 {
    pub id: RequestId,
    pub err: ErrorBody,
}
