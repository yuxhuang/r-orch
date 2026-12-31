//! Uploads and the operations that consume them on the same session.

use super::{Connection, IntoV2, Lane, Output, unavailable};
use crate::ClientError;
use crate::call::hex_sha256;
use crate::protocol3::call::CallRequest;
use crate::protocol3::new_key;
use crate::protocol3::ordinary::{
    AuthoredAgent3, InvalidReply, OrdinarySession, StrictReply, decode_object,
};
use base64::Engine as _;
use orch_proto::bounded::{BoundedString, Id};
use orch_proto::error::{Execution, NoDaemonDetail};
use orch_proto::frame::limits;
use orch_proto::ops::args::{self, TransferPurpose, TransferToken};
use orch_proto::ops::results;
use orch_proto::ops::{Op, Request};
use orch_proto::orch_domain::Task;
use orch_proto::orch_domain::org_templates::{AgentDefinition, OrgDefinition};
use orch_proto::path::WirePath;
use orch_proto::v3::config_definition::DefinitionDocument3;
use orch_proto::v3::revision::Versioned;
use serde::Deserialize;

impl Connection {
    /// Upload bytes for one consuming operation on this connection. Keep the
    /// connection open between this call and the request carrying the token.
    pub async fn upload(
        &mut self,
        purpose: TransferPurpose,
        bytes: &[u8],
    ) -> Result<TransferToken, ClientError> {
        match &mut self.0 {
            Lane::V2(client) => client.upload(purpose, bytes).await,
            Lane::V3(lane) => {
                let token = upload(&mut lane.ordinary, purpose, bytes).await?;
                lane.last_commit_seq = lane.ordinary.last_commit_seq();
                Ok(token)
            }
        }
    }
}

/// An unfinished upload or an uncertain clipboard stage has no abort
/// operation. Disconnect to release the session's staging reservations,
/// including when the future is cancelled.
struct RetireStaging<'a> {
    session: &'a mut OrdinarySession,
    retire_on_drop: bool,
}

impl Drop for RetireStaging<'_> {
    fn drop(&mut self) {
        if self.retire_on_drop {
            self.session.retire_upload();
        }
    }
}

async fn upload(
    session: &mut OrdinarySession,
    purpose: TransferPurpose,
    bytes: &[u8],
) -> Result<TransferToken, ClientError> {
    if bytes.is_empty() || bytes.len() > limits::MAX_TRANSFER_BYTES {
        return Err(ClientError::InvalidArguments(format!(
            "transfer must be 1 to {} bytes",
            limits::MAX_TRANSFER_BYTES
        )));
    }
    let sha256 = Id::new(hex_sha256(bytes))
        .map_err(|_| ClientError::InvalidArguments("transfer digest is invalid".into()))?;
    let mut upload = RetireStaging {
        session,
        retire_on_drop: true,
    };
    let begin = args::TransferBeginArgs {
        purpose,
        total_bytes: bytes.len() as u64,
    };
    let token = match upload
        .session
        .upload_exchange(CallRequest::new(begin.into_request()), |raw| {
            let handle = TransferHandleWire::decode_strict(raw)?;
            if handle.sealed {
                return Err(InvalidReply);
            }
            Ok(handle.token)
        })
        .await
    {
        Ok(token) => token,
        Err(error) => {
            if matches!(&error, ClientError::Remote(body) if body.execution == Execution::NotExecuted)
            {
                // A refused begin acquired no reservation on this connection.
                upload.retire_on_drop = false;
            }
            return Err(error);
        }
    };

    for (n, chunk) in (0u64..).zip(bytes.chunks(limits::MAX_CHUNK_BYTES)) {
        let data = base64::engine::general_purpose::STANDARD.encode(chunk);
        let data_base64 = BoundedString::new(&data).map_err(|_| {
            ClientError::InvalidArguments("transfer chunk exceeds its bound".into())
        })?;
        let request = args::TransferChunkArgs {
            token: token.clone(),
            n,
            data_base64,
        };
        upload
            .session
            .upload_exchange(
                CallRequest::new(request.into_request()),
                <()>::decode_strict,
            )
            .await?;
    }
    let finish = args::TransferFinishArgs {
        token: token.clone(),
        sha256,
    };
    upload
        .session
        .upload_exchange(CallRequest::new(finish.into_request()), |raw| {
            let handle = TransferHandleWire::decode_strict(raw)?;
            if !handle.sealed || handle.token != token {
                return Err(InvalidReply);
            }
            Ok(())
        })
        .await?;
    upload.retire_on_drop = false;
    Ok(token)
}

pub(super) async fn consume(
    session: &mut OrdinarySession,
    request: Request,
) -> Result<Output, ClientError> {
    // Only inline task/agent definitions are eligible for a fresh key. A
    // transfer is single-use and tied to this connection.
    let keyed = match &request {
        Request::TaskDefinitionApply(args) => args.definition.input.input_transfer.is_none(),
        Request::AgentDefinitionApply(args) => args.definition.input.input_transfer.is_none(),
        _ => false,
    };
    let call = CallRequest {
        key: keyed.then(new_key).transpose()?,
        ..CallRequest::new(request)
    };
    Ok(match &call.req {
        Request::TaskDefinitionApply(_) => reply::<Versioned<Task>, Task>(session, call).await?,
        Request::AgentDefinitionApply(_) => {
            reply::<AuthoredAgent3, results::AuthoredAgent>(session, call).await?
        }
        Request::ConfigDefinitionApply(_) => {
            reply::<DefinitionDocument3, results::DefinitionDocument>(session, call).await?
        }
        Request::OrgTemplateDefinitionApply(_) => {
            reply::<OrgDefinition, OrgDefinition>(session, call).await?
        }
        Request::OrgTemplateAgentAdd(_) | Request::OrgTemplateAgentDefinitionApply(_) => {
            reply::<AgentDefinition, AgentDefinition>(session, call).await?
        }
        Request::AttachmentStageImage(_) => stage_image(session, call).await?,
        _ => return Err(unavailable(call.req.name())),
    })
}

async fn stage_image(
    session: &mut OrdinarySession,
    call: CallRequest,
) -> Result<Output, ClientError> {
    let mut staging = RetireStaging {
        session,
        retire_on_drop: true,
    };
    let result =
        reply::<StagedAttachmentWire, results::StagedAttachment>(staging.session, call).await;
    match &result {
        Err(ClientError::Remote(body)) if body.execution == Execution::Unknown => {
            return Err(staging
                .session
                .project()
                .failure(NoDaemonDetail::RequestOutcomeUnknown)
                .into());
        }
        Err(ClientError::Remote(body)) if body.execution == Execution::NotExecuted => {
            staging.retire_on_drop = false;
        }
        Ok(_) | Err(ClientError::InvalidArguments(_)) => {
            // A usable result keeps the image available to later requests.
            staging.retire_on_drop = false;
        }
        Err(_) => {}
    }
    result
}

async fn reply<T: StrictReply + IntoV2<U>, U: Send + 'static>(
    session: &mut OrdinarySession,
    call: CallRequest,
) -> Result<Output, ClientError> {
    let reply = session.upload_exchange(call, T::decode_strict).await?;
    Ok(Box::new(reply.into_v2()?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TransferHandleWire {
    token: TransferToken,
    sealed: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StagedAttachmentWire {
    path: WirePath,
    bytes: u64,
}

impl IntoV2<results::StagedAttachment> for StagedAttachmentWire {
    fn into_v2(self) -> Result<results::StagedAttachment, ClientError> {
        Ok(results::StagedAttachment {
            path: self.path,
            bytes: self.bytes,
        })
    }
}

impl StrictReply for StagedAttachmentWire {
    fn decode_strict(raw: &str) -> Result<Self, InvalidReply> {
        let wire: Self = decode_object(raw)?;
        if wire.bytes > limits::MAX_TRANSFER_BYTES as u64 {
            return Err(InvalidReply);
        }
        Ok(wire)
    }
}

macro_rules! object_replies {
    ($($ty:ty),+ $(,)?) => {
        $(impl StrictReply for $ty {
            fn decode_strict(raw: &str) -> Result<Self, InvalidReply> {
                decode_object(raw)
            }
        })+
    };
}

object_replies!(TransferHandleWire, OrgDefinition, AgentDefinition);

#[cfg(test)]
mod tests;
