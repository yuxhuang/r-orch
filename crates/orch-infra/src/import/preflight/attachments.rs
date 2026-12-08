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

    /// Matching names are borrowed as exact UTF-8 bytes, never lossy catalogue
    /// keys. Unmatched filesystem names do not enter the attachment inventory.
    pub fn attachment_inventory_with_budget(
        &self,
        budget: &crate::import::memory::Budget,
    ) -> Result<crate::import::AdmittedAttachmentInventory, crate::import::memory::CatalogueError>
    {
        use crate::import::memory::CatalogueError;
        if self
            .attachments
            .iter()
            .any(|input| input.task.to_str().is_none() || input.name.to_str().is_none())
        {
            return Err(CatalogueError::InvalidKey);
        }
        crate::import::AdmittedAttachmentInventory::build_projected(
            budget,
            self.attachments.iter().map(|input| {
                (
                    (
                        input.task.to_str().expect("checked attachment task UTF-8"),
                        input.name.to_str().expect("checked attachment name UTF-8"),
                    ),
                    input.hash.as_str(),
                )
            }),
        )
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
        // The block the file is read into, and the names and hash the attachment keeps, are
        // admitted before the first byte is read, and held until the attachment drops. The
        // read may take no more than was admitted, whatever the file has grown to since it
        // was measured.
        const LIMIT: u64 = 67_108_864;
        let size = file.metadata()?.len();
        let admitted = size.min(LIMIT);
        let need = super::admission::attachment_row(
            admitted,
            input.task.len() + input.name.len(),
            self.project.as_os_str().len(),
            input.hash.len(),
        )
        .ok_or_else(|| PreflightError::Source("attachment size overflow".into()))?;
        let custody = self
            .budget
            .reserve(crate::import::memory::Mechanism::Orch, need)
            .map_err(PreflightError::Memory)?;
        let ceiling = usize::try_from(admitted)
            .map_err(|_| PreflightError::Source("attachment size overflow".into()))?;
        let bytes = crate::import::document::read_admitted(
            CancelableRead {
                inner: file,
                cancel: &self.cancel,
            },
            ceiling,
        )
        .map_err(|refusal| {
            if refusal.rule == "bytes" && size <= LIMIT {
                PreflightError::Source("attachment bytes changed".into())
            } else {
                PreflightError::Source("attachment load failed".into())
            }
        })?;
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
            _custody: Some(custody),
        })
    }
}
