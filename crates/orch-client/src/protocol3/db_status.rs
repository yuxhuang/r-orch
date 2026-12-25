//! `db.status` on protocol 3, **inactive** (SQLite storage spec R72): no
//! frontend calls it and no daemon answers it.
//!
//! One connection sends one request and takes one reply line. There is no key
//! and no resend, and the result is one frame, so a part of a stream is
//! refused. A status is returned only when the whole reply holds: it answers
//! this request, it has no replay member, its result is the closed
//! [`DbStatusResult`] and its journal mode is one SQLite names. A `null` stays
//! apart from zero, and the unreported fields stay listed. A refusal that
//! answers this request is the daemon's error. Anything else is an unknown
//! outcome, as for every other read of protocol 3.

use super::{Connect, Dialer, Supplied, send_frame};
use crate::{Client, ClientConfig, ClientError, Project, Transport};
use orch_proto::error::{ErrorBody, NoDaemonDetail};
use orch_proto::frame::{MAX_FRAME_BYTES, RequestId};
use orch_proto::handshake::{Caller, Intent, STOP_COMPLETION_TIMEOUT, SessionMode};
use orch_proto::ndjson;
use orch_proto::v3::PROTOCOL;
use orch_proto::v3::db_status::{DbStatusArgs, DbStatusFrame, DbStatusRequest, DbStatusResult};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::value::RawValue;
use std::num::NonZeroU64;

/// The connection carries one request, so it has one id.
const ID: RequestId = RequestId(NonZeroU64::MIN);

/// What `PRAGMA journal_mode` can answer. The wire type bounds only the length,
/// which leaves room for a control sequence in a value meant for a terminal.
const JOURNAL_MODES: [&str; 6] = ["delete", "truncate", "persist", "memory", "wal", "off"];

/// The `ok` frame of this read. The request carries no key, so a replay member
/// is refused whatever it says, as is any other member.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Answer {
    id: RequestId,
    ok: Box<RawValue>,
    #[serde(rename = "commit_seq")]
    _commit_seq: u64,
}

/// The `err` frame. The body stays unread here so that it can be held to the
/// object rule too, which the shared [`orch_proto::v3::response::ErrFrame3`]
/// does not do.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Refusal {
    id: RequestId,
    err: Box<RawValue>,
}

/// Read the database status of the configured project's daemon.
pub async fn invoke(config: &ClientConfig) -> Result<DbStatusResult, ClientError> {
    let project = config.project()?;
    let dialer = Dialer {
        config,
        project: &project,
    };
    read(&project, &config.caller, config.mode, dialer).await
}

/// Harness seam, as [`super::invoke_with_transport`]: the connector
/// authenticates the private stream it supplies.
pub async fn invoke_with_transport<T: Transport + 'static>(
    project: &Project,
    caller: &Caller,
    mode: SessionMode,
    connect: impl AsyncFnMut() -> Result<T, ClientError>,
) -> Result<DbStatusResult, ClientError> {
    read(project, caller, mode, Supplied(connect)).await
}

async fn read(
    project: &Project,
    caller: &Caller,
    mode: SessionMode,
    mut connect: impl Connect,
) -> Result<DbStatusResult, ClientError> {
    let frame = DbStatusFrame {
        id: ID,
        req: DbStatusRequest::Status(DbStatusArgs {}),
    };
    let bytes = ndjson::encode(&frame, MAX_FRAME_BYTES)
        .map_err(|_| ClientError::InvalidArguments("invalid protocol 3 request frame".into()))?;
    let (stream, pid) = connect.connect().await?;
    let (mut io, mut writer, _) = Client::handshake_io(
        project,
        stream,
        pid,
        caller,
        mode,
        Intent::Session,
        PROTOCOL,
    )
    .await?;
    let unknown = || ClientError::from(project.failure(NoDaemonDetail::RequestOutcomeUnknown));
    send_frame(&mut writer, &bytes, None)
        .await
        .map_err(|_| unknown())?;
    // Bounded as the daemon's own status is (`Client::status`).
    let Ok(Ok(Some(reply))) =
        tokio::time::timeout(STOP_COMPLETION_TIMEOUT, io.read_line(MAX_FRAME_BYTES)).await
    else {
        return Err(unknown());
    };
    classify(&reply)
        .ok_or_else(unknown)?
        .map_err(ClientError::Remote)
}

/// The status or the refusal that one reply line holds for this request, or
/// `None` when nothing in it may be used.
fn classify(line: &[u8]) -> Option<Result<DbStatusResult, ErrorBody>> {
    if let Some(answer) = object::<Answer>(line) {
        let status: DbStatusResult = object(answer.ok.get().as_bytes())?;
        let named = JOURNAL_MODES.contains(&status.journal_mode.as_str());
        return (answer.id == ID && named).then_some(Ok(status));
    }
    let refusal: Refusal = object(line)?;
    let body: ErrorBody = object(refusal.err.get().as_bytes())?;
    (refusal.id == ID).then_some(Err(body))
}

/// `text` as a JSON object within the transport's depth, and nothing else:
/// serde's derived struct would also read an array in field order.
fn object<T: DeserializeOwned>(text: &[u8]) -> Option<T> {
    if text.trim_ascii_start().first() != Some(&b'{') {
        return None;
    }
    ndjson::decode(text).ok()
}
