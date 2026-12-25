//! `db.export` on protocol 3, **inactive** (SQLite storage spec R80; plan T23):
//! no frontend calls it and no daemon answers it.
//!
//! One connection sends one request and takes one reply line. There is no key
//! and no resend. After the handshake, and before the first byte of the
//! request, `before_send` runs once: the caller shows
//! [`NOTICE`](orch_proto::v3::db_export::NOTICE) there. If it fails, nothing is
//! sent. A connection that fails earlier never runs it.
//!
//! The wait for the reply has no deadline, as for a change: an export of many
//! gigabytes is ordinary work, and ending the wait does not end the export. A
//! result is returned only when the whole reply holds: it answers this request,
//! it has no replay member and its result is the closed [`DbExportResult`]. A
//! refusal that answers this request is the daemon's error. Anything else, and
//! any failure once the request may have left, is an unknown outcome.

use std::io;

use super::{Connect, Dialer, Supplied, send_frame};
use crate::{Client, ClientConfig, ClientError, Project, Transport};
use orch_proto::error::{ErrorBody, NoDaemonDetail};
use orch_proto::frame::{MAX_FRAME_BYTES, RequestId};
use orch_proto::handshake::{Caller, Intent, SessionMode};
use orch_proto::ndjson;
use orch_proto::v3::PROTOCOL;
use orch_proto::v3::db_export::{DbExportArgs, DbExportFrame, DbExportRequest, DbExportResult};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::value::RawValue;
use std::num::NonZeroU64;

/// The connection carries one request, so it has one id.
const ID: RequestId = RequestId(NonZeroU64::MIN);

/// Why an export call returned no result.
#[derive(Debug, thiserror::Error)]
pub enum ExportError {
    /// `before_send` failed, so no byte of the request was sent.
    #[error("the export notice could not be shown; nothing was sent")]
    Notice(#[source] io::Error),
    #[error(transparent)]
    Client(#[from] ClientError),
}

impl ExportError {
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::Notice(_) => 1,
            Self::Client(error) => error.exit_code(),
        }
    }
}

/// The `ok` frame of this change. The request carries no key, so a replay member
/// is refused whatever it says, as is any other member.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Answer {
    id: RequestId,
    ok: Box<RawValue>,
    #[serde(rename = "commit_seq")]
    _commit_seq: u64,
}

/// The `err` frame, with its body unread so that it can be held to the object
/// rule too.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Refusal {
    id: RequestId,
    err: Box<RawValue>,
}

/// Export the database of the configured project's daemon.
pub async fn invoke(
    config: &ClientConfig,
    args: DbExportArgs,
    before_send: impl FnOnce() -> io::Result<()>,
) -> Result<DbExportResult, ExportError> {
    let project = config.project()?;
    let dialer = Dialer {
        config,
        project: &project,
    };
    export(
        &project,
        &config.caller,
        config.mode,
        args,
        dialer,
        before_send,
    )
    .await
}

/// Harness seam, as [`super::invoke_with_transport`]: the connector
/// authenticates the private stream it supplies.
pub async fn invoke_with_transport<T: Transport + 'static>(
    project: &Project,
    caller: &Caller,
    mode: SessionMode,
    args: DbExportArgs,
    connect: impl AsyncFnMut() -> Result<T, ClientError>,
    before_send: impl FnOnce() -> io::Result<()>,
) -> Result<DbExportResult, ExportError> {
    export(project, caller, mode, args, Supplied(connect), before_send).await
}

async fn export(
    project: &Project,
    caller: &Caller,
    mode: SessionMode,
    args: DbExportArgs,
    mut connect: impl Connect,
    before_send: impl FnOnce() -> io::Result<()>,
) -> Result<DbExportResult, ExportError> {
    let frame = DbExportFrame {
        id: ID,
        req: DbExportRequest::Export(args),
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
    before_send().map_err(ExportError::Notice)?;
    let unknown = || ClientError::from(project.failure(NoDaemonDetail::RequestOutcomeUnknown));
    send_frame(&mut writer, &bytes, None)
        .await
        .map_err(|_| unknown())?;
    let Ok(Some(reply)) = io.read_line(MAX_FRAME_BYTES).await else {
        return Err(unknown().into());
    };
    classify(&reply)
        .ok_or_else(unknown)?
        .map_err(|body| ClientError::Remote(body).into())
}

/// The result or the refusal that one reply line holds for this request, or
/// `None` when nothing in it may be used.
fn classify(line: &[u8]) -> Option<Result<DbExportResult, ErrorBody>> {
    if let Some(answer) = object::<Answer>(line) {
        let result = object(answer.ok.get().as_bytes())?;
        return (answer.id == ID).then_some(Ok(result));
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
