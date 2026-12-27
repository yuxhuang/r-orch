//! `task.attachment.read` through the running owner, **inactive** (T24). A lent
//! snapshot does not carry attachments, so the owner of the storage reads one
//! itself and gives back the bytes with their charge. No snapshot is held while
//! they are encoded or delivered.

use std::future::Future;

use orch_core::store::Caller;
use orch_engine::NativeReadError;
use orch_infra::sqlite::AttachmentRead;
use orch_proto::error::ErrorBody;
use tokio::sync::OwnedSemaphorePermit;

use super::{AdmittedRead, native_error};
use crate::ops::authored::attachment_reply::{attachment_answer, attachment_asked};
use crate::ops::read_reply::ReadReply;

impl AdmittedRead {
    /// [`AdmittedRead::run`] for `task.attachment.read`. A name that is not one
    /// file is refused before `read` is called with the task and the name. The
    /// attachment is read for the admitted caller, whom the supplier must pass
    /// on unchanged, and the reply keeps the charge it came with.
    pub(in crate::ops::authorization) async fn run_attachment<F>(
        self,
        read: impl FnOnce(Caller, String, String) -> F,
    ) -> Result<ReadReply, ErrorBody>
    where
        F: Future<Output = Result<(AttachmentRead, Option<OwnedSemaphorePermit>), NativeReadError>>,
    {
        let args = attachment_asked(&self.request)?;
        let found = read(
            self.caller,
            args.task_id.to_string(),
            args.filename.to_string(),
        )
        .await
        .map_err(native_error)?;
        attachment_answer(self.request.id, args, found, self.commit_seq)
    }
}
