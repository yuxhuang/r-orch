//! Allocation admission for the inactive SQLite Team reply.
use super::{Family, NativeError, NativeResult, NativeSql, Record, SqlValue, StoreError};
use crate::blob::MAX_BLOB_BYTES;
use crate::sqlite::{import_integrity::EncodingSize, statement_cache::CompiledQuery as _};
use rusqlite::{OptionalExtension as _, params, types::ValueRef};
use std::io::Write as _;
use std::sync::{Arc, LazyLock};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

// One process-wide budget for inactive Team pages and attachment replies.
// Covers owned buffers, not SQLite's page cache or allocator bookkeeping.
pub(in crate::sqlite) static REPLY_BYTES: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(1024 * 1024 * 1024)));

// Cursor copies, page slots, reply envelope and one frame being encoded.
// Queued frame bytes have their own per-session budget.
pub(in crate::sqlite) const REPLY_WORKSPACE: u64 = 8 * 1024 * 1024;

pub(in crate::sqlite) fn overloaded() -> StoreError {
    StoreError::Backend(orch_core::Error::other("overloaded"))
}

pub(in crate::sqlite) fn reserve(
    budget: &Arc<Semaphore>,
    bytes: u64,
) -> Result<OwnedSemaphorePermit, StoreError> {
    let count = u32::try_from(bytes).map_err(|_| overloaded())?;
    Arc::clone(budget)
        .try_acquire_many_owned(count)
        .map_err(|_| overloaded())
}

impl NativeSql<'_, '_> {
    pub(in crate::sqlite) fn charge_team(
        &self,
        budget: &Arc<Semaphore>,
        form: i64,
        stored: &str,
    ) -> NativeResult<OwnedSemaphorePermit> {
        let (root, inline_units) = self
            .tx
            .compiled_row(
                "SELECT detail,detail_bytes FROM entity_details
                 WHERE project_id=?1 AND key_form=?2 AND entity_key=?3 AND family='team'",
                params![self.project, form, stored],
                |row| {
                    let inline = row.get_ref(0)?;
                    let declared: i64 = row.get(1)?;
                    match inline {
                        ValueRef::Text(text) | ValueRef::Blob(text) => {
                            let mut census = EncodingSize::default();
                            census.write_all(text).map_err(|error| {
                                rusqlite::Error::ToSqlConversionFailure(Box::new(error))
                            })?;
                            Ok((census.bytes(), Some(census.structure())))
                        }
                        ValueRef::Null => Ok((declared.max(0) as u64, None)),
                        _ => Ok((0, Some(0))),
                    }
                },
            )
            .optional()?
            .unwrap_or((0, Some(0)));

        // Count the bytes of the *actual* SQL cells before copying them. Also
        // count registered chunks, including repeated references to one hash.
        let (slots, cells, rows, objects): (u64, u64, u64, bool) = self.tx.compiled_row(
            "WITH
             refs AS (
                 SELECT COUNT(*) AS n,
                        COALESCE(SUM(MAX(r.size,0)),0) AS slots,
                        COALESCE(SUM(octet_length(r.locator)+octet_length(r.sha256)
                            +COALESCE(octet_length(b.storage_location),0)),0) AS bytes
                   FROM entity_blob_refs r
                   LEFT JOIN blobs b ON b.project_id=r.project_id AND b.sha256=r.sha256
                  WHERE r.project_id=?1 AND r.key_form=?2 AND r.entity_key=?3 AND r.family='team'
             ),
             members AS (
                 SELECT COUNT(*) AS n, COALESCE(SUM(octet_length(team_id)
                        +COALESCE(octet_length(team_id_sha256),0)
                        +COALESCE(octet_length(agent_id),0)+octet_length(role)
                        +COALESCE(octet_length(role_sha256),0)+octet_length(joined_at_text)
                        +COALESCE(octet_length(joined_at_text_sha256),0)),0) AS bytes
                   FROM team_members WHERE project_id=?1 AND team_id_form=?2 AND team_id=?3
             ),
             tasks AS (
                 SELECT COUNT(*) AS n, COALESCE(SUM(octet_length(team_id)
                        +COALESCE(octet_length(team_id_sha256),0)+octet_length(task_id)),0) AS bytes
                   FROM team_tasks WHERE project_id=?1 AND team_id_form=?2 AND team_id=?3
             )
             SELECT refs.slots, refs.bytes+members.bytes+tasks.bytes+COALESCE((
                       SELECT octet_length(id)+COALESCE(octet_length(id_sha256),0)
                              +octet_length(name)+COALESCE(octet_length(name_sha256),0)
                              +COALESCE(octet_length(description),0)
                              +COALESCE(octet_length(description_sha256),0)
                              +octet_length(lead_agent_id)+COALESCE(octet_length(lead_agent_id_sha256),0)
                              +octet_length(created_at_text)+COALESCE(octet_length(created_at_text_sha256),0)
                              +octet_length(status)+octet_length(config)
                         FROM teams WHERE project_id=?1 AND id_form=?2 AND id=?3
                    ),0)+COALESCE((
                       SELECT octet_length(detail_sha256) FROM entity_details
                        WHERE project_id=?1 AND key_form=?2 AND entity_key=?3 AND family='team'
                    ),0),
                    2+2*refs.n+members.n+tasks.n, refs.n>0
               FROM refs,members,tasks",
            params![self.project, form, stored],
            |row| {
                let count = |column| {
                    let value: i64 = row.get(column)?;
                    u64::try_from(value)
                        .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(column, value))
                };
                Ok((count(0)?, count(1)?, count(2)?, row.get(3)?))
            },
        )?;

        // The existing decoder can have two typed records, JSON copies,
        // reconstructing buffers, original projections and SQL cells live.
        // Expected membership rows repeat the key even when actual rows are
        // missing. Their count is bounded by the root's structural units.
        // The shared whole-object reader can grow on a mismatched file, so
        // reserve its moving allocation independently of registered lengths.
        let object_window = if objects { 4 * (MAX_BLOB_BYTES + 1) } else { 0 };
        let base = || {
            root.checked_add(slots)?
                .checked_add(cells)?
                .checked_mul(16)?
                .checked_add(rows.checked_mul(1024)?)?
                .checked_add(object_window)?
                .checked_add(65_536)
        };
        let mut scratch = reserve(budget, base().ok_or_else(overloaded)?)?;
        let units = match inline_units {
            Some(units) => units,
            None => self
                .indirect_team_units(form, stored)
                .map_err(|error| super::stored_error(Family::Team, form, error))?,
        };
        // Parsing the root and building typed projections can only begin
        // once the structural charge has also been acquired.
        let structure = units
            .checked_mul(2048 + stored.len() as u64)
            .ok_or_else(overloaded)?;
        scratch.merge(reserve(budget, structure)?);
        Ok(scratch)
    }

    fn indirect_team_units(&self, form: i64, stored: &str) -> NativeResult<u64> {
        // The scalar, SQL cell and object windows are already held. Reuse
        // the codec's registration and reconstruction checks before counting
        // the root, then drop its bytes before the caller starts hydration.
        let detail = self.detail_key(
            Family::Team,
            "",
            vec![
                SqlValue::Text(self.project.into()),
                SqlValue::Integer(form),
                SqlValue::Text(stored.into()),
            ],
        )?;
        let bytes = super::read_detail_root(self.disk, &detail)
            .map_err(|error| super::format_error(Family::Team, "", error, false))?;
        let mut census = EncodingSize::default();
        census.write_all(&bytes).map_err(|_| overloaded())?;
        Ok(census.structure())
    }
}

// Includes the retained typed row, its wire Value, JSON buffer growth and
// temporary copies for a shortened page. Measure escaping before any of those
// allocations. Fixed wrappers and in-flight framing use REPLY_WORKSPACE.
pub(super) fn retained_bytes(record: &Record) -> NativeResult<u64> {
    let size = EncodingSize::of(&record.entity).ok_or(NativeError::Encoding)?;
    size.bytes()
        .checked_add(256)
        .and_then(|n| n.checked_mul(8))
        .and_then(|n| n.checked_add(size.structure().checked_mul(1024)?))
        .ok_or_else(|| NativeError::Store(overloaded()))
}
