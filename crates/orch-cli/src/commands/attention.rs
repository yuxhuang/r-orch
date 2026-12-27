//! Inactive CLI front end for the owner's attention acknowledgement.
//!
//! Registration and local transport are part of first use. The transport
//! supplies the request id, the validated invocation key and the served scope.

use clap::Subcommand;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::RequestId;
use orch_proto::v3::attention::{
    AttentionAckArgs, AttentionAckFrame, AttentionGetArgs, AttentionId, AttentionItem,
};
use orch_proto::v3::key::RequestKey;
use orch_proto::v3::revision::Revision;
use serde_json::value::RawValue;

use crate::output::StructuredFormat;

#[cfg(test)]
mod tests;

#[derive(Debug, Subcommand)]
pub enum AttentionSub {
    /// Acknowledge one attention item.
    Ack {
        /// The numeric attention item id.
        id: u64,
        /// Require the item to have this revision.
        #[arg(long)]
        expected_revision: Option<u64>,
    },
}

impl AttentionSub {
    pub fn request(
        &self,
        id: RequestId,
        key: Option<RequestKey>,
    ) -> Result<AttentionAckFrame, ErrorBody> {
        let args = self.args()?;
        Ok(AttentionAckFrame { id, key, args })
    }

    pub fn render(
        &self,
        project: &str,
        result: &RawValue,
        format: Option<StructuredFormat>,
    ) -> Result<String, ErrorBody> {
        let args = self.args()?;
        let unreadable = || {
            ErrorBody::new(
                ErrorCode::General,
                "cannot read the daemon's attention.ack result",
                Execution::Completed,
            )
        };
        let item = AttentionItem::decode(
            result.get().as_bytes(),
            project,
            AttentionGetArgs { id: args.id },
        )
        .map_err(|_| unreadable())?;
        if item.acknowledgement.is_none() {
            return Err(unreadable());
        }
        match format {
            Some(format) => format.render(&item).map_err(|_| unreadable()),
            None => Ok(format!(
                "Acknowledged attention item {} (revision {}).\n",
                item.id.get(),
                item.revision.get(),
            )),
        }
    }

    fn args(&self) -> Result<AttentionAckArgs, ErrorBody> {
        let Self::Ack {
            id,
            expected_revision,
        } = *self;
        let id = AttentionId::try_from(id).map_err(refused)?;
        let expected_revision = expected_revision
            .map(|revision| {
                Revision::new(revision)
                    .ok_or_else(|| refused("expected_revision is a positive integer"))
            })
            .transpose()?;
        Ok(AttentionAckArgs {
            id,
            expected_revision,
        })
    }
}

fn refused(message: &str) -> ErrorBody {
    ErrorBody::new(ErrorCode::InvalidArguments, message, Execution::NotExecuted)
}
