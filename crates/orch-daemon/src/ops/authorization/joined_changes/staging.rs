//! Session custody for the inactive transfer and clipboard operations.
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use orch_core::ids::IdGenerator;
use orch_core::store::{Caller, StoreError, attention::DiskSubject};
use orch_engine::{NativeReadError, disk_floor::FilesystemSpace};
use orch_infra::data_dir::staging::Staging;
use orch_infra::ids::NanoIdGenerator;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::{
    Request,
    args::{TransferPurpose, TransferToken},
    results::{StagedAttachment, TransferHandle},
};

use crate::ops::{
    OpContext,
    protocol3::refuse,
    transport::{TransferRoot, Transfers},
    write_evidence::Witness,
};

use super::super::{
    Subject,
    joined_reads::native_error,
    session::{Authenticated, Served, enter, enter_staging},
};

use super::attachments::ordinary::AttachmentKeys;

#[derive(Default)]
pub(in crate::ops::authorization) struct StagingChanges {
    transfers: Mutex<Transfers>,
    pub(super) attachment_keys: AttachmentKeys,
}

pub(in crate::ops::authorization) enum StagingReply {
    Transfer(TransferHandle),
    Image(StagedAttachment),
    Chunk,
}

impl StagingChanges {
    pub(in crate::ops::authorization) async fn apply(
        &self,
        served: &Served<'_>,
        connection: &OpContext,
        authenticated: Option<&Authenticated>,
        request: &Request,
        sample: impl AsyncFnMut(DiskSubject) -> Result<FilesystemSpace, StoreError>,
        open: impl FnOnce(&Caller) -> Result<Staging, NativeReadError>,
    ) -> Result<StagingReply, ErrorBody> {
        let session = connection.session_id;
        let caller = match request {
            Request::AttachmentStageImage(_) => {
                enter_staging(served, connection, authenticated, request, sample, |a| {
                    a.caller
                })
                .await?
            }
            Request::TransferBegin(_) | Request::TransferChunk(_) | Request::TransferFinish(_) => {
                enter(
                    served,
                    connection,
                    authenticated,
                    Subject::Request(request),
                    |a| a.caller,
                )?
            }
            _ => return Err(refuse("this operation does not stage input")),
        };
        // Even chunk and finish must pass the runtime's project and seal checks.
        let root = open(caller).map_err(native_error)?;
        let mut table = self.transfers.lock().expect("native session transfers");
        // Looked at under the lock that retirement takes: a connection marks
        // its requests before it removes its entries, so none is added after.
        if connection.is_cancelled() {
            return Err(ErrorBody::new(
                ErrorCode::Conflict,
                "request cancelled before execution",
                Execution::NotExecuted,
            ));
        }
        match request {
            Request::TransferBegin(args) => table
                .begin(session, args.clone(), TransferRoot::Native(&root))
                .map(StagingReply::Transfer),
            Request::TransferChunk(args) => {
                table.chunk(session, args.clone())?;
                Ok(StagingReply::Chunk)
            }
            Request::TransferFinish(args) => table
                .finish(session, args.clone())
                .map(StagingReply::Transfer),
            Request::AttachmentStageImage(args) => table
                .stage_image(
                    session,
                    &args.input_transfer,
                    TransferRoot::Native(&root),
                    || NanoIdGenerator.generate("img"),
                )
                .map(StagingReply::Image),
            _ => unreachable!("request was admitted for staging"),
        }
    }

    /// Whether the session can reserve this ticket now, for tests outside this
    /// module. A reservation made here is given straight back.
    #[cfg(test)]
    pub(in crate::ops::authorization) fn probe_ticket(
        self: &Arc<Self>,
        session: u64,
        path: &std::path::Path,
    ) -> Result<(), String> {
        self.reserve_images(session, &[path.to_path_buf()], vec!["probe".into()])
            .map(drop)
            .map_err(|error| error.message.to_string())
    }

    /// Consume the session's tickets for one write, with a copy of their
    /// bytes. They stay consumed until the returned [`Tickets`] say otherwise.
    pub(super) fn reserve_images(
        self: &Arc<Self>,
        session: u64,
        paths: &[PathBuf],
        names: Vec<String>,
    ) -> Result<Reserved, ErrorBody> {
        let images = self
            .transfers
            .lock()
            .expect("native session transfers")
            .reserve_images(session, paths, names)?;
        let tickets = Tickets {
            staging: Arc::clone(self),
            session,
            paths: paths.to_vec(),
            applied: Arc::default(),
            attempt: None,
            settled: false,
        };
        Ok((tickets, images))
    }

    pub(in crate::ops::authorization) fn take_document(
        &self,
        session: u64,
        token: &TransferToken,
    ) -> Result<Vec<u8>, ErrorBody> {
        self.transfers
            .lock()
            .expect("native session transfers")
            .take_transfer_for(session, token, TransferPurpose::Document)
    }

    /// Check cancellation under the same lock that protects session retirement.
    pub(super) fn take_live_document(
        &self,
        session: u64,
        token: &TransferToken,
        cancelled: &AtomicBool,
    ) -> Result<Vec<u8>, ErrorBody> {
        let mut table = self.transfers.lock().expect("native session transfers");
        if cancelled.load(Ordering::SeqCst) {
            return Err(ErrorBody::new(
                ErrorCode::Conflict,
                "request cancelled before execution",
                Execution::NotExecuted,
            ));
        }
        table.take_transfer_for(session, token, TransferPurpose::Document)
    }

    /// Called by the connection owner at retirement.
    pub(in crate::ops::authorization) fn remove_session(&self, session: u64) {
        self.transfers
            .lock()
            .expect("native session transfers")
            .remove_session(session);
    }

    /// Called by the transport maintenance tick.
    pub(in crate::ops::authorization) fn expire(&self) {
        self.transfers
            .lock()
            .expect("native session transfers")
            .expire();
    }
}

/// The consumed tickets with a copy of their named bytes.
pub(super) type Reserved = (Tickets, Vec<(String, Vec<u8>)>);

/// The staged tickets one write consumes. A known outcome settles them,
/// whether or not the request still waits for it. Without one they go back to
/// the session only on proof that the change never ran; otherwise they stay
/// consumed until the session is retired.
pub(super) struct Tickets {
    staging: Arc<StagingChanges>,
    session: u64,
    paths: Vec<PathBuf>,
    /// Set by the change that used them, inside its unit of work.
    applied: Arc<AtomicBool>,
    /// The callback of the write that was submitted, once there is one.
    attempt: Option<Witness>,
    settled: bool,
}

impl Tickets {
    /// The change marks this when it has applied.
    pub(super) fn applied(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.applied)
    }

    pub(super) fn submit(&mut self, attempt: Witness) {
        self.attempt = Some(attempt);
    }

    /// A commit that applied the change retires them. A rollback, and a commit
    /// that only replayed an earlier result, give them back.
    pub(super) fn settle(mut self, committed: bool) {
        self.settled = true;
        let mut table = self
            .staging
            .transfers
            .lock()
            .expect("native session transfers");
        if committed && self.applied.load(Ordering::SeqCst) {
            table.retire_images(self.session, &self.paths);
        } else {
            table.release_images(self.session, &self.paths);
        }
    }
}

impl Drop for Tickets {
    fn drop(&mut self) {
        let never_ran = self
            .attempt
            .as_ref()
            .is_none_or(|attempt| attempt.without_receipt() == Execution::NotExecuted);
        if !self.settled && never_ran {
            self.staging
                .transfers
                .lock()
                .expect("native session transfers")
                .release_images(self.session, &self.paths);
        }
    }
}

#[cfg(test)]
mod tests;
