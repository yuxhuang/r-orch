//! The terminal `ok` frame of protocol 3 (spec R47).
//!
//! `{"id":1,"ok":<result>,"commit_seq":42}` as in protocol 2, plus, for a
//! request whose key had already been stored, `"replayed":true`, and when that
//! result was over 64 KiB and so was not kept, `"result_truncated":true` with
//! `ok` null. A frame that is not a replay carries neither field.

use crate::frame::RequestId;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

/// `ok`, the first result again (a replay), and whether it was kept.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(try_from = "OkWire3", into = "OkWire3")]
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

impl OkFrame3 {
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

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OkWire3 {
    id: RequestId,
    ok: Box<RawValue>,
    commit_seq: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    replayed: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    result_truncated: bool,
}

impl TryFrom<OkWire3> for OkFrame3 {
    type Error = &'static str;
    fn try_from(w: OkWire3) -> Result<Self, Self::Error> {
        if w.result_truncated && !w.replayed {
            return Err("result_truncated is only for a replay");
        }
        if w.result_truncated && w.ok.get() != "null" {
            return Err("a result that was not kept is null");
        }
        Ok(OkFrame3 {
            id: w.id,
            ok: w.ok,
            commit_seq: w.commit_seq,
            replayed: w.replayed,
            result_truncated: w.result_truncated,
        })
    }
}

impl From<OkFrame3> for OkWire3 {
    fn from(f: OkFrame3) -> Self {
        OkWire3 {
            id: f.id,
            ok: f.ok,
            commit_seq: f.commit_seq,
            replayed: f.replayed,
            result_truncated: f.result_truncated,
        }
    }
}
