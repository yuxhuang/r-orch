use super::*;
use crate::blob::{BlobError, MAX_BLOB_BYTES};
use crate::data_dir::confined::ConfinedError;
use rusqlite::params;
use serde::Deserialize;
use serde_json::value::RawValue;
use std::borrow::Cow;

use super::super::Tag;

/// Borrow just the required JSON slots. Serde skips all other values without
/// building an object tree, including the prompt tag and its references.
#[derive(Deserialize)]
struct Slots<'a> {
    #[serde(borrow)]
    id: &'a RawValue,
    #[serde(borrow)]
    task_id: &'a RawValue,
    #[serde(borrow)]
    started_at: &'a RawValue,
    #[serde(borrow)]
    status: &'a RawValue,
}

impl<F: FnMut() -> NativeResult<()>> Scan<'_, '_, '_, F> {
    pub(super) fn project(
        &mut self,
        form: i64,
        id: Field<'_>,
        task: Field<'_>,
        start: Field<'_>,
        status: RunStatus,
        instant: Option<i64>,
    ) -> NativeResult<RunProjection> {
        let mut stmt = self.sql.tx.compiled_prepare(
            "SELECT format,detail_bytes,detail_sha256,detail FROM entity_details
             WHERE project_id=?1 AND family='run' AND key_form=?2 AND entity_key=?3",
        )?;
        let mut rows = stmt.query(params![self.sql.project, form, id.stored])?;
        let row = rows
            .next()?
            .ok_or_else(|| damaged(form, "detail missing", ""))?;
        let (Some(1), Some(extent), Ok(ValueRef::Text(hash))) =
            (integer(row, 0), integer(row, 1), row.get_ref(2))
        else {
            return Err(damaged(form, "detail metadata", ""));
        };
        let hash = parse_hash(hash).ok_or_else(|| damaged(form, "detail hash", ""))?;
        let extent = u64::try_from(extent).map_err(|_| damaged(form, "detail extent", ""))?;
        let inline = match row.get_ref(3)? {
            ValueRef::Text(bytes)
                if extent == bytes.len() as u64 && bytes.len() <= INLINE_TEXT_MAX_BYTES =>
            {
                if self.has_ref(form, id.stored, "")? {
                    return Err(damaged(form, "unexpected inline reference", ""));
                }
                Some(bytes)
            }
            ValueRef::Null if extent > INLINE_TEXT_MAX_BYTES as u64 => None,
            _ => return Err(damaged(form, "detail extent", "")),
        };
        self.work.merge(reserve(self.budget, extent)?);
        // Match Team's byte factor for overlapping decoder buffers. Here
        // Serde only owns scratch, one decoded slot or tag, and diagnostics
        // on failure. The other fields stay borrowed or are skipped.
        let _root_scratch = reserve(self.budget, extent.checked_mul(16).ok_or_else(overloaded)?)?;
        let root = match inline {
            Some(bytes) => {
                if BlobHash::of(bytes) != hash {
                    return Err(damaged(form, "detail hash", ""));
                }
                Cow::Borrowed(bytes)
            }
            None => Cow::Owned(self.read_slot(form, id.stored, "", extent, hash)?),
        };
        let root = std::str::from_utf8(&root).map_err(|_| damaged(form, "detail UTF-8", ""))?;
        let slots: Slots<'_> = serde_json::from_str(root)
            .map_err(|_| damaged(form, "projected detail encoding", ""))?;
        let detail_status: String = serde_json::from_str(slots.status.get())
            .map_err(|_| damaged(form, "status encoding", "/status"))?;
        if detail_status != status.as_str() {
            return Err(damaged(form, "status projection", "/status"));
        }
        drop(detail_status);
        (self.check)()?;

        let bytes = id
            .bytes
            .checked_add(task.bytes)
            .and_then(|bytes| bytes.checked_add(start.bytes))
            .ok_or_else(overloaded)?;
        let charge = reserve(self.budget, bytes)?;
        let original_id = self.field(form, id.stored, id, slots.id)?;
        let task_id = self.field(form, id.stored, task, slots.task_id)?;
        let started_at = self.field(form, id.stored, start, slots.started_at)?;
        if crate::sqlite::time_projection::rfc3339_millis(&started_at) != instant {
            return Err(damaged(form, "instant projection", "/started_at"));
        }
        (self.check)()?;
        Ok(RunProjection {
            id: original_id,
            task_id,
            started_at,
            status,
            _charge: charge,
        })
    }

    fn field(
        &mut self,
        form: i64,
        id: &str,
        field: Field<'_>,
        raw: &RawValue,
    ) -> NativeResult<String> {
        let locator = field.locator;
        let value = match field.hash {
            None => {
                let value: String = serde_json::from_str(raw.get())
                    .map_err(|_| damaged(form, "inline field encoding", locator))?;
                if value != field.stored || self.has_ref(form, id, locator)? {
                    return Err(damaged(form, "inline field projection", locator));
                }
                value
            }
            Some(hash) => {
                let Tag { reference } = serde_json::from_str(raw.get())
                    .map_err(|_| damaged(form, "reference tag", locator))?;
                if parse_hash(reference.sha256.as_bytes()) != Some(hash)
                    || reference.bytes != field.bytes
                    || reference.chunks != field.bytes.div_ceil(MAX_BLOB_BYTES)
                {
                    return Err(damaged(form, "reference projection", locator));
                }
                self.work.merge(reserve(self.budget, field.bytes)?);
                let bytes = self.read_slot(form, id, locator, field.bytes, hash)?;
                String::from_utf8(bytes).map_err(|_| damaged(form, "field UTF-8", locator))?
            }
        };
        (self.check)()?;
        Ok(value)
    }

    fn has_ref(&self, form: i64, id: &str, locator: &str) -> NativeResult<bool> {
        Ok(self.sql.tx.compiled_row(
            "SELECT EXISTS (SELECT 1 FROM entity_blob_refs
             WHERE project_id=?1 AND family='run' AND key_form=?2 AND entity_key=?3 AND locator=?4)",
            params![self.sql.project, form, id, locator], |row| row.get(0),
        )?)
    }

    /// Read only one exact locator, including the root's empty locator. The
    /// caller has already charged its destination and total read extent.
    fn read_slot(
        &mut self,
        form: i64,
        id: &str,
        locator: &'static str,
        extent: u64,
        whole: BlobHash,
    ) -> NativeResult<Vec<u8>> {
        let mut stmt = self.sql.tx.compiled_prepare(
            "SELECT r.ordinal,r.size,r.sha256,b.size,b.storage_location
               FROM entity_blob_refs r LEFT JOIN blobs b
                 ON b.project_id=r.project_id AND b.sha256=r.sha256
              WHERE r.project_id=?1 AND r.family='run' AND r.key_form=?2
                AND r.entity_key=?3 AND r.locator=?4 ORDER BY r.ordinal",
        )?;
        let mut rows = stmt.query(params![self.sql.project, form, id, locator])?;
        let size = usize::try_from(extent).map_err(|_| overloaded())?;
        let mut bytes = vec![0; size];
        for (ordinal, window) in bytes.chunks_mut(MAX_BLOB_BYTES as usize).enumerate() {
            (self.check)()?;
            let row = rows
                .next()?
                .ok_or_else(|| damaged(form, "missing chunk", locator))?;
            let size = window.len() as i64;
            if integer(row, 0) != Some(ordinal as i64)
                || integer(row, 1) != Some(size)
                || integer(row, 3) != Some(size)
                || raw_text(row, 4) != Some(b"disk")
            {
                return Err(damaged(form, "chunk registration", locator));
            }
            let hash = raw_text(row, 2)
                .and_then(parse_hash)
                .ok_or_else(|| damaged(form, "chunk hash syntax", locator))?;
            let _chunk_scratch = reserve(self.budget, size as u64)?;
            let mut stopped = None;
            let part = self
                .sql
                .disk
                .read_registered(&hash, size as u64, &mut || {
                    stopped = (self.check)().err();
                    stopped.is_none()
                })
                .map_err(|error| match error {
                    BlobError::Io(error) | BlobError::Confined(ConfinedError::Io(error)) => {
                        NativeError::Access(error.kind())
                    }
                    _ => damaged(form, "chunk object", locator),
                })?;
            let part = part
                .ok_or_else(|| stopped.unwrap_or_else(|| damaged(form, "chunk extent", locator)))?;
            window.copy_from_slice(&part);
        }
        if rows.next()?.is_some() || BlobHash::of(&bytes) != whole {
            return Err(damaged(form, "whole object extent or hash", locator));
        }
        (self.check)()?;
        Ok(bytes)
    }
}
