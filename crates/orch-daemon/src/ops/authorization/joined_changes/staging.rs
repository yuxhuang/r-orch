//! Session custody for the inactive transfer and clipboard operations.
use std::path::PathBuf;
use std::sync::Mutex;

use orch_core::ids::IdGenerator;
use orch_core::store::{Caller, StoreError, attention::DiskSubject};
use orch_engine::{NativeReadError, disk_floor::FilesystemSpace};
use orch_infra::data_dir::staging::Staging;
use orch_infra::ids::NanoIdGenerator;
use orch_proto::error::ErrorBody;
use orch_proto::ops::{
    Request,
    args::{TransferPurpose, TransferToken},
    results::{StagedAttachment, TransferHandle},
};

use crate::ops::{
    OpContext,
    protocol3::refuse,
    transport::{TransferRoot, Transfers},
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

    pub(super) fn reserve_images(
        &self,
        session: u64,
        paths: &[PathBuf],
        names: Vec<String>,
    ) -> Result<Vec<(String, Vec<u8>)>, ErrorBody> {
        self.transfers
            .lock()
            .expect("native session transfers")
            .reserve_images(session, paths, names)
    }

    pub(super) fn release_images(&self, session: u64, paths: &[PathBuf]) {
        self.transfers
            .lock()
            .expect("native session transfers")
            .release_images(session, paths);
    }

    pub(super) fn retire_images(&self, session: u64, paths: &[PathBuf]) {
        self.transfers
            .lock()
            .expect("native session transfers")
            .retire_images(session, paths);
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
