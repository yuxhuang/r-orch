//! Attachment paths come only from the whole-source listing. Task members are
//! used for exact name matching, never for opening a path.
use super::*;
use crate::data_dir::confined::FileAccess;
use sha2::{Digest, Sha256};
use std::sync::atomic::Ordering;

impl PreparedImport {
    pub fn attachment_inventory(&self) -> crate::import::AttachmentInventory {
        self.attachments
            .iter()
            .map(|input| {
                (
                    (
                        input.task.to_string_lossy().into_owned(),
                        input.name.to_string_lossy().into_owned(),
                    ),
                    input.hash.clone(),
                )
            })
            .collect()
    }

    pub fn attachment_count(&self) -> usize {
        self.attachments.len()
    }

    /// One attachment is retained at a time (at most 64 MiB), including binary
    /// bytes and its original name. Publication begins only after this hash check.
    pub fn load_attachment(
        &self,
        index: usize,
    ) -> Result<crate::import::ImportAttachment, PreflightError> {
        if self.cancel.load(Ordering::Relaxed) {
            return Err(PreflightError::Cancelled);
        }
        self.verify_source()?;
        let input = self
            .attachments
            .get(index)
            .ok_or_else(|| PreflightError::Source("attachment index out of range".into()))?;
        let dir = self
            .orch
            .open_dir("attachments")
            .and_then(|dir| dir.open_dir(&input.task))
            .map_err(|_| PreflightError::Source("attachment directory changed".into()))?;
        let file = dir
            .open_file(&input.name, FileAccess::Untrusted)
            .map_err(|_| PreflightError::Source("attachment file changed".into()))?;
        if TaskFile::capture(&dir, &file)? != input.pin {
            return Err(PreflightError::Source(
                "attachment identity or size changed".into(),
            ));
        }
        let bytes = crate::import::document::read_bounded(
            CancelableRead {
                inner: file,
                cancel: &self.cancel,
            },
            67_108_864,
        )
        .map_err(|_| PreflightError::Source("attachment load failed".into()))?;
        if format!("{:x}", Sha256::digest(&bytes)) != input.hash {
            return Err(PreflightError::Source("attachment bytes changed".into()));
        }
        if self.cancel.load(Ordering::Relaxed) {
            return Err(PreflightError::Cancelled);
        }
        Ok(crate::import::ImportAttachment {
            source: self.project.to_string_lossy().into_owned(),
            task: input
                .task
                .to_str()
                .ok_or_else(|| PreflightError::Source("attachment task is not UTF-8".into()))?
                .into(),
            name: input
                .name
                .to_str()
                .ok_or_else(|| PreflightError::Source("attachment name is not UTF-8".into()))?
                .into(),
            sha256: input.hash.clone(),
            declaration: input.declaration,
            bytes,
        })
    }
}
