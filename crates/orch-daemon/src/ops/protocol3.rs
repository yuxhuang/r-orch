//! Protocol 3 on the daemon's side, **inactive** (spec R45 to R51, R134; plan T17).
//!
//! Nothing here is reachable from a session yet: the daemon decodes
//! [`orch_proto::frame::RequestFrame`] and runs on the 1.0 file engine, and this
//! module is not called by [`ServiceHandler`](super::ServiceHandler). It is the
//! part of the protocol-3 dispatcher that uses the storage port and SQLite
//! write receipts:
//!
//! - [`request_hash`] and [`canonical_json`]: what a request key is bound to;
//! - [`execute_change`]: authorize, look the key up, run the change and store the
//!   key in one unit of work, and replay a stored result (R45 to R47, R134);
//! - [`dispatch_admitted_change`]: the same, refusing new work under the disk
//!   floor (R85);
//! - [`store_error`]: how a port error is worded on the wire (R51);
//! - [`change_reply`]: the terminal line of a change, within the frame bound;
//! - [`get_versioned`], [`update_entity`], [`ack_attention`]: `revision` and
//!   `expected_revision` (R48);
//! - [`list_page`] and [`list_page_at`]: the cursor-paged lists (R49);
//! - [`dispatch_list_reply`], [`dispatch_get_reply`] and
//!   [`dispatch_events_reply`]: a read's answer as [`ReadReply`] bounds it to the
//!   frame (issue 1091).
//! - SQLite Team and attachment replies admit before hydration and carry the
//!   charge through delivery.
//!
//! A dispatcher reaches storage through [`dispatch_admitted_change`],
//! [`dispatch_get`] and [`dispatch_list`], which ask the authorization matrix
//! ([`super::authorization`], T18) first. The functions they wrap take their
//! caller as already authorized. [`dispatch_change`], under the first, asks the
//! matrix but not the disk floor.
//!
//! What activation (plan T24) still has to do is in the receipt of the task that
//! built this: decode a [`RequestFrame3`], build the principal and the lease scope
//! from the authenticated connection, call those entries, send a read's answer
//! through the session's `read_reply`, and choose the clock.

pub use super::authored::attachment_reply::attachment_reply;
pub use super::event_reply::events_reply as dispatch_events_reply;
pub use super::get_reply::get_reply as dispatch_get_reply;
pub use super::read_reply::ReadReply;

#[cfg(test)]
pub(crate) fn available_query_bytes() -> usize {
    super::read_reply::QueryBytes::of_daemon().available()
}

use super::authorization::{Authority, Subject, authorize, same_lease_holder, work_admission};
use super::read_reply;
use super::write_evidence;
use std::future::Future;
use std::ops::ControlFlow;
use std::time::{Duration, Instant};

use orch_core::clock::{Clock, iso_from_epoch_ms};
use orch_core::store::attention::{Attention, DiskSubject};
use orch_core::store::leases::Lease;
use orch_core::store::request_keys::{KeyCheck, RequestScope};
use orch_core::store::{
    self, Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, ReadSnapshot, Record,
    Storage, StoreError, UnitOfWork, WriteWork,
};
use orch_domain::{Agent, DomainError};
use orch_engine::agent_service::project_local_capability;
use orch_engine::disk_floor::FilesystemSpace;
use orch_infra::clock::SystemClock;
use orch_infra::sqlite::{SqliteStorage, WriteAttempt, WriteOutcome};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::{MAX_FRAME_BYTES, RequestId};
use orch_proto::ndjson;
use orch_proto::ops::Request;
use orch_proto::v3::page::{
    Cursor, MAX_CURSOR_BYTES, POSITIONED_OPS, Page, Position, Positioned, Sort,
    invalid_cursor_error,
};
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::response::{ErrFrame3, OkFrame3};
use orch_proto::v3::revision::{Revision, Versioned};
use orch_proto::v3::time;
use serde_json::value::RawValue;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

// -- the request hash ------------------------------------------------------

/// `value` as JSON with every object's keys sorted by byte order and no
/// insignificant space, which is the form the request hash is taken over. The
/// workspace's `serde_json` keeps insertion order, so the sort is done here.
pub fn canonical_json(value: &Value) -> String {
    fn sorted(value: &Value) -> Value {
        match value {
            Value::Object(map) => {
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort();
                Value::Object(
                    keys.into_iter()
                        .map(|k| (k.clone(), sorted(&map[k])))
                        .collect(),
                )
            }
            Value::Array(items) => Value::Array(items.iter().map(sorted).collect()),
            other => other.clone(),
        }
    }
    sorted(value).to_string()
}

/// SHA-256, lower-case hex, over the operation name and its arguments in
/// canonical JSON (spec "Request keys").
///
/// The arguments are the typed arguments, serialized again, so a different order
/// of fields, a different spacing and an explicit `null` for an absent optional
/// are the same body. `expected_revision` and the agent limit members of
/// `config.definition.apply` are arguments, so a repeat that changes one is a
/// different body. The key, the paging fields and the request id are not.
pub fn request_hash(frame: &RequestFrame3) -> Result<String, ErrorBody> {
    let internal = || {
        ErrorBody::new(
            ErrorCode::General,
            "request could not be hashed",
            Execution::NotExecuted,
        )
    };
    let Value::Object(mut request) = serde_json::to_value(&frame.req).map_err(|_| internal())?
    else {
        return Err(internal());
    };
    let mut args = request.remove("args").unwrap_or(Value::Null);
    if let (Some(revision), Value::Object(map)) = (frame.expected_revision, &mut args) {
        map.insert("expected_revision".into(), Value::from(revision.get()));
    }
    if let Value::Object(map) = &mut args {
        if let Some(wish) = frame.agent_limit.wish {
            let wish = serde_json::to_value(wish).map_err(|_| internal())?;
            map.insert("agent_limit".into(), wish);
        }
        if let Some(source) = frame.agent_limit.base_source {
            let source = serde_json::to_value(source).map_err(|_| internal())?;
            map.insert("base_agent_limit_source".into(), source);
        }
    }
    Ok(hash_body(frame.req.name(), args))
}

pub(super) fn hash_body(op: &str, args: Value) -> String {
    let mut body = Map::new();
    body.insert("op".into(), Value::from(op));
    body.insert("args".into(), args);
    let digest = Sha256::digest(canonical_json(&Value::Object(body)).as_bytes());
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

// -- errors ----------------------------------------------------------------

fn kind_name(kind: EntityKind) -> String {
    serde_json::to_value(kind)
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_else(|| "entity".into())
}

fn stored(actual: Option<store::Revision>) -> String {
    actual.map_or_else(
        || "none (it does not exist)".into(),
        |r| r.get().to_string(),
    )
}

pub(super) fn display_entity_id(id: &str) -> String {
    // Leave room for both revisions even if every identifier character escapes.
    let mut chars = id.chars();
    let prefix: String = chars.by_ref().take(128).collect();
    let mut escaped = orch_proto::path::escape_controls(&prefix);
    if chars.next().is_some() {
        escaped.push('…');
    }
    escaped
}

/// Only the adapter's token carrier may select a public backend category.
/// A suffix after an ASCII space or colon is diagnostic input, never public text.
fn backend_category(error: &StoreError) -> Option<(ErrorCode, &'static str)> {
    let StoreError::Backend(orch_core::Error::Domain(DomainError::Other(text))) = error else {
        return None;
    };
    match text.split([':', ' ']).next()? {
        "storage_unavailable" => Some((ErrorCode::StorageUnavailable, "storage unavailable")),
        "snapshot_expired" => Some((ErrorCode::SnapshotExpired, "snapshot expired")),
        "overloaded" => Some((ErrorCode::Overloaded, "storage overloaded")),
        "quota_exceeded" => Some((ErrorCode::QuotaExceeded, "storage quota exceeded")),
        _ => None,
    }
}

fn domain_category(domain: &DomainError) -> (ErrorCode, &'static str) {
    use ErrorCode::*;
    match domain {
        DomainError::InvalidArguments(_) => (InvalidArguments, "invalid storage arguments"),
        DomainError::NotInitialized => (NotInitialized, "storage is not initialized"),
        DomainError::LockConflict(_) => (LockConflict, "storage lock conflict"),
        DomainError::AgentAdapter { .. } => (AgentAdapter, "agent adapter unavailable"),
        DomainError::Workspace { .. } => (Workspace, "workspace operation failed"),
        DomainError::TaskNotFound(_)
        | DomainError::AgentNotFound(_)
        | DomainError::GoalNotFound(_)
        | DomainError::TeamNotFound(_)
        | DomainError::MessageNotFound(_) => (NotFound, "entity not found"),
        DomainError::TaskAlreadyRunning { .. }
        | DomainError::InvalidTransition { .. }
        | DomainError::GoalHasPendingTasks { .. } => {
            (Conflict, "storage operation conflicts with current state")
        }
        DomainError::NoAgents => (General, "no agents configured"),
        DomainError::Other(_) => (General, "storage operation failed"),
    }
}

/// Public storage diagnostics (R51). Backend tokens identify the category only.
pub fn store_error(error: &StoreError) -> ErrorBody {
    let execution = match error {
        StoreError::Backend(_) => Execution::Unknown,
        _ => Execution::NotExecuted,
    };
    store_error_with_execution(error, execution)
}

pub(super) fn store_error_with_execution(error: &StoreError, execution: Execution) -> ErrorBody {
    use ErrorCode::{Conflict, General, InvalidArguments, StaleRevision};
    let (code, message) = match error {
        StoreError::StaleRevision {
            kind,
            id,
            expected,
            actual,
        } => {
            return ErrorBody::new(
                StaleRevision,
                &format!(
                    "stale revision for {} {}: expected revision {}, stored revision {}",
                    kind_name(*kind),
                    display_entity_id(id),
                    expected.get(),
                    stored(*actual),
                ),
                execution,
            );
        }
        StoreError::StaleAttentionRevision {
            id,
            expected,
            actual,
        } => {
            return ErrorBody::new(
                StaleRevision,
                &format!(
                    "stale revision for attention {id}: expected revision {}, stored revision {}",
                    expected.get(),
                    stored(*actual),
                ),
                execution,
            );
        }
        StoreError::InvalidCursor => {
            let mut body = invalid_cursor_error();
            body.execution = execution;
            return body;
        }
        StoreError::AlreadyExists { .. } => (Conflict, "entity already exists"),
        StoreError::IdAlias { .. } => (
            Conflict,
            "task identifier conflicts with an existing identifier",
        ),
        StoreError::StaleEpoch => (Conflict, "stale lease lineage or epoch"),
        StoreError::LeaseIdTooLong { .. } => {
            return ErrorBody::new(InvalidArguments, &error.to_string(), execution);
        }
        StoreError::InvalidPage(_) => (InvalidArguments, "invalid page"),
        StoreError::InvalidFinish(_) => (InvalidArguments, "invalid finish"),
        StoreError::InvalidEvents(_) => (InvalidArguments, "invalid events"),
        StoreError::InvalidIntent(_) => (InvalidArguments, "invalid intent"),
        StoreError::InvalidRetry(_) => (InvalidArguments, "invalid retry"),
        StoreError::InvalidRequestKey(_) => (InvalidArguments, "invalid request key"),
        StoreError::InvalidAttention(_) => (InvalidArguments, "invalid attention"),
        StoreError::Unrepresentable => (InvalidArguments, "input cannot be represented by storage"),
        StoreError::StaleExpiryStep => (General, "storage operation failed"),
        StoreError::CounterExhausted => (General, "storage counter exhausted"),
        StoreError::Backend(backend) => backend_category(error).unwrap_or_else(|| match backend {
            orch_core::Error::Domain(domain) => domain_category(domain),
            _ => (General, "storage operation failed"),
        }),
    };
    let body = ErrorBody::new(code, message, execution);
    match code {
        ErrorCode::StorageUnavailable => body.with_hint("restart the daemon"),
        ErrorCode::SnapshotExpired => body.with_hint("run the read again on a new snapshot"),
        _ => body,
    }
}

pub(super) fn read_error(error: &StoreError) -> ErrorBody {
    if backend_category(error).is_some() {
        return store_error_with_execution(error, Execution::NotExecuted);
    }
    store_error(error)
}

// -- revisions -------------------------------------------------------------

fn wire_revision(revision: store::Revision) -> Result<Revision, ErrorBody> {
    Revision::new(revision.get()).ok_or_else(|| {
        ErrorBody::new(
            ErrorCode::General,
            "a stored revision is zero",
            Execution::NotExecuted,
        )
    })
}

fn port_revision(revision: Revision) -> Result<store::Revision, StoreError> {
    serde_json::from_value(Value::from(revision.get()))
        .map_err(|_| StoreError::InvalidPage("revision is out of range".into()))
}

/// The bare domain object of an entity, without the port's `kind` tag.
pub fn entity_value(entity: &Entity) -> Result<Value, ErrorBody> {
    let value = match entity {
        Entity::Task(v) => serde_json::to_value(v),
        Entity::Goal(v) => serde_json::to_value(v),
        Entity::Agent(v) => serde_json::to_value(v),
        Entity::Team(v) => serde_json::to_value(v),
        Entity::Run(v) if v.pending_workspace_merge().is_some() => {
            let mut visible = (**v).clone();
            visible.error = None;
            serde_json::to_value(visible)
        }
        Entity::Run(v) => serde_json::to_value(v),
        Entity::Message(v) => serde_json::to_value(v),
        Entity::Context(v) => serde_json::to_value(v),
        Entity::Config(v) => serde_json::to_value(v),
        Entity::Template(v) => serde_json::to_value(v),
    };
    value.map_err(|_| {
        ErrorBody::new(
            ErrorCode::General,
            "entity could not be encoded",
            Execution::NotExecuted,
        )
    })
}

/// A stored agent as `reader` may read it (E591). The configured `env` is for
/// the owner alone; for any other reader the record has no such field. Every
/// protocol 3 read that returns an agent's configuration goes through here, and
/// `reader` is the principal of this call, never of the one that issued a cursor.
/// A local agent carries the host capability in the read view (R142).
pub(super) fn readable_agent(stored: &Agent, reader: &Principal) -> Agent {
    let mut read = stored.clone();
    match reader {
        Principal::Owner { .. } => {}
        Principal::Task { .. } | Principal::Worker { .. } => read.config.env = None,
    }
    project_local_capability(&mut read);
    read
}

/// An entity as a read returns it to `reader`, with the `revision` of its row
/// (R48). An agent is projected through [`readable_agent`].
pub fn versioned(record: &Record, reader: &Principal) -> Result<Versioned<Value>, ErrorBody> {
    let entity = match &record.entity {
        Entity::Agent(stored) => {
            entity_value(&Entity::Agent(Box::new(readable_agent(stored, reader))))?
        }
        entity => entity_value(entity)?,
    };
    Ok(Versioned {
        entity,
        revision: wire_revision(record.revision)?,
    })
}

/// [`versioned`] with the record's `position`, for a row of a positioned list.
/// All three come from the one record, so they agree.
fn versioned_with_position(
    record: &Record,
    reader: &Principal,
) -> Result<Versioned<Value>, ErrorBody> {
    let row = versioned(record, reader)?;
    let position = Position::new(record.position).ok_or_else(|| {
        ErrorBody::new(
            ErrorCode::General,
            "a stored position is zero",
            Execution::NotExecuted,
        )
    })?;
    let entity = serde_json::to_value(Positioned {
        entity: row.entity,
        position: Some(position),
    })
    .map_err(|_| encoding_refusal())?;
    Ok(Versioned {
        entity,
        revision: row.revision,
    })
}

/// One entity as a read returns it, or `None`.
pub async fn get_versioned<S: Storage + ?Sized>(
    storage: &S,
    caller: Caller,
    kind: EntityKind,
    id: &str,
) -> Result<Option<Versioned<Value>>, ErrorBody> {
    let reader = caller.principal.clone();
    let snapshot = storage.read(caller).await.map_err(|e| read_error(&e))?;
    let record = snapshot.get(kind, id).await.map_err(|e| read_error(&e))?;
    record
        .as_ref()
        .map(|record| versioned(record, &reader))
        .transpose()
}

/// Replace `entity`. With `expected` the port refuses a revision that is not the
/// stored one; without it the change applies to whatever is stored, as in 1.0,
/// reading that revision inside the same unit of work so that the check and the
/// write cannot be separated by another writer (R48). Changing something that
/// does not exist, with no revision named, is an error without a code of its own
/// (`general`, execution `unknown`): the handler of each operation checks that its
/// entity exists first, as the 1.0 services do, and answers `not_found` itself.
pub fn update_entity(
    unit: &mut dyn UnitOfWork,
    entity: Entity,
    expected: Option<Revision>,
) -> store::Result<Record> {
    let expected = match expected {
        Some(revision) => port_revision(revision)?,
        None => unit
            .get(entity.kind(), entity.id())?
            .map(|record| record.revision)
            .ok_or_else(|| {
                StoreError::Backend(orch_core::Error::Domain(orch_domain::DomainError::Other(
                    "entity does not exist".into(),
                )))
            })?,
    };
    unit.update(entity, expected)
}

/// `attention.ack` (R48): an explicit `expected_revision` that is stale is
/// `stale_revision` and is not retried; an absent one is the current revision,
/// read inside the write unit. A current-revision repeat is the port's no-op.
pub fn ack_attention(
    unit: &mut dyn UnitOfWork,
    id: u64,
    expected: Option<Revision>,
    at: i64,
) -> store::Result<Attention> {
    let expected = match expected {
        Some(revision) => port_revision(revision)?,
        None => unit
            .get_attention(id)?
            .map(|row| row.revision)
            .ok_or_else(|| StoreError::InvalidAttention("attention does not exist".into()))?,
    };
    unit.ack_attention(id, expected, at)
}

// -- request keys ----------------------------------------------------------

/// What a keyed change did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Executed {
    /// The change ran now. Its result is JSON text, whole.
    Applied(String),
    /// The key was stored: no change was made. `None` is a result that was over
    /// 64 KiB and was not kept (R47).
    Replayed(Option<String>),
}

impl Executed {
    /// The terminal frame. A result is stored as JSON text and read back as such.
    pub fn into_ok(self, request: &RequestFrame3, commit_seq: u64) -> Result<OkFrame3, ErrorBody> {
        self.into_ok_for_id(request.id, commit_seq)
    }

    pub(crate) fn into_ok_for_id(
        self,
        id: RequestId,
        commit_seq: u64,
    ) -> Result<OkFrame3, ErrorBody> {
        let bad = |_| {
            ErrorBody::new(
                ErrorCode::General,
                "stored result is not JSON",
                Execution::Completed,
            )
        };
        Ok(match self {
            Executed::Applied(text) => {
                OkFrame3::applied(id, RawValue::from_string(text).map_err(bad)?, commit_seq)
            }
            Executed::Replayed(Some(text)) => {
                OkFrame3::replay(id, RawValue::from_string(text).map_err(bad)?, commit_seq)
            }
            Executed::Replayed(None) => OkFrame3::replay_without_result(id, commit_seq),
        })
    }
}

/// The terminal line of one change, LF included and at most [`MAX_FRAME_BYTES`]
/// before it, under the id of `request` (R47, R51).
///
/// `outcome` is what [`dispatch_change`] answered. [`Executed`] is proof of the
/// commit, so a result that does not fit one frame becomes a short error with
/// execution `completed` that carries none of it. The frame bound is not the
/// retention limit: a repeat of the key is still answered as a replay. An error
/// keeps the execution its own evidence gave it, so size never turns `unknown`
/// into `completed`.
///
/// A result is written as the change gave it, so formatted JSON brings newlines
/// of its own. The reply sends each as a space; the result that is kept, and the
/// length of the reply, are not changed.
pub fn change_reply(
    request: &RequestFrame3,
    outcome: Result<Executed, ErrorBody>,
    commit_seq: u64,
) -> Vec<u8> {
    let err = match outcome.and_then(|done| done.into_ok(request, commit_seq)) {
        Ok(ok) => match ndjson::encode(&ok, MAX_FRAME_BYTES) {
            Ok(mut line) => {
                // The result parsed as JSON, so a raw newline in the frame can
                // only be between tokens: inside a string it is escaped.
                let end = line.len() - 1;
                for byte in &mut line[..end] {
                    if *byte == b'\n' {
                        *byte = b' ';
                    }
                }
                return line;
            }
            // The constructors built the frame, so only its size can fail it.
            Err(_) => ErrorBody::new(
                ErrorCode::General,
                "the change was made, but its result is too large for one reply frame",
                Execution::Completed,
            ),
        },
        Err(err) => err,
    };
    let frame = ErrFrame3 {
        id: request.id,
        err,
    };
    ndjson::encode(&frame, MAX_FRAME_BYTES).expect("an error's bounded text fits one frame")
}

enum Outcome {
    Applied(String),
    Replayed(Option<String>),
    Conflict,
    Refused,
}

/// Run one change of a mutate or destructive operation.
///
/// In this order (R134): `authorize` first, so that a principal that is refused
/// gets no stored result and the storage is not touched; then, in one unit of
/// work, the key's lookup, the change and the key's storage. A key that is
/// already stored with the same request hash is a replay and makes no change, and
/// a replay never fails with `stale_revision`; with another hash it is `conflict`
/// (R46). A change that fails stores no key. A request whose key does not apply
/// to its operation runs as if it had none, except that a keyed definition
/// apply with a transfer is refused before writer admission (E394).
///
/// `change` returns the result as JSON text. The caller is the authenticated
/// principal of the connection: its run and epoch, for a task, are the lease's and
/// never the request's. An unknown receipt ends this invocation without
/// resubmitting it. Reconciliation after reconnect uses the original caller
/// and key so that a committed change returns its original result.
pub async fn execute_change(
    storage: &SqliteStorage,
    caller: Caller,
    authorize: impl FnOnce(&Caller) -> Result<(), ErrorBody>,
    request: &RequestFrame3,
    now_ms: i64,
    change: impl FnOnce(&mut dyn UnitOfWork) -> store::Result<String> + Send + 'static,
) -> Result<Executed, ErrorBody> {
    execute_change_with(
        |caller, work| sqlite_change_write(storage, caller, work),
        caller,
        authorize,
        request,
        now_ms,
        change,
    )
    .await
}

async fn sqlite_change_write(
    storage: &SqliteStorage,
    caller: Caller,
    work: WriteWork,
) -> Result<(), ErrorBody> {
    // Match SQLite Storage::write's interactive Entities admission deadline.
    let deadline = Instant::now() + Duration::from_millis(200);
    let mut write = storage.retained_write(caller, Lane::Entities, Some(deadline));
    settle_sqlite_change(work, |work| async move { write.attempt(work).await }).await
}

async fn settle_sqlite_change<Attempt: Future<Output = store::Result<WriteAttempt>>>(
    work: WriteWork,
    attempt: impl FnOnce(WriteWork) -> Attempt,
) -> Result<(), ErrorBody> {
    let (work, witness) = write_evidence::witnessed(work);
    let attempt = attempt(work)
        .await
        .map_err(|error| store_error_with_execution(&error, witness.without_receipt()))?;
    settle_change_attempt(attempt)
}

pub(super) fn settle_change_attempt(attempt: WriteAttempt) -> Result<(), ErrorBody> {
    attempt.result.map_err(|error| {
        if attempt.outcome == WriteOutcome::RolledBack
            && let Some(shortage) = work_admission::Shortage::from_store_error(&error)
        {
            return shortage.error();
        }
        store_error_with_execution(&error, write_evidence::settled(attempt.outcome))
    })
}

/// Exercise the shared executor against the port's reference implementation.
/// The SQLite entry uses retained receipts to classify the write disposition.
#[doc(hidden)]
pub async fn execute_reference_change<S: Storage + ?Sized>(
    storage: &S,
    caller: Caller,
    authorize: impl FnOnce(&Caller) -> Result<(), ErrorBody>,
    request: &RequestFrame3,
    now_ms: i64,
    change: impl FnOnce(&mut dyn UnitOfWork) -> store::Result<String> + Send + 'static,
) -> Result<Executed, ErrorBody> {
    execute_change_with(
        |caller, work| async move {
            let (work, witness) = write_evidence::witnessed(work);
            storage
                .write(caller, Lane::Entities, work)
                .await
                .map_err(|e| store_error_with_execution(&e, witness.after_port_error(&e)))
        },
        caller,
        authorize,
        request,
        now_ms,
        change,
    )
    .await
}

pub(super) async fn execute_change_with<F>(
    write: impl FnOnce(Caller, WriteWork) -> F,
    caller: Caller,
    authorize: impl FnOnce(&Caller) -> Result<(), ErrorBody>,
    request: &RequestFrame3,
    now_ms: i64,
    change: impl FnOnce(&mut dyn UnitOfWork) -> store::Result<String> + Send + 'static,
) -> Result<Executed, ErrorBody>
where
    F: Future<Output = Result<(), ErrorBody>>,
{
    authorize(&caller)?;
    let keyed = change_key(&caller, request)?;
    execute_scoped_change(write, caller, keyed, now_ms, None, change).await
}

pub(super) async fn execute_scoped_change<F>(
    write: impl FnOnce(Caller, WriteWork) -> F,
    caller: Caller,
    keyed: Option<(RequestScope, String, String)>,
    now_ms: i64,
    bound_lease: Option<Lease>,
    change: impl FnOnce(&mut dyn UnitOfWork) -> store::Result<String> + Send + 'static,
) -> Result<Executed, ErrorBody>
where
    F: Future<Output = Result<(), ErrorBody>>,
{
    let admitted = caller.clone();
    let (reply, outcome) = tokio::sync::oneshot::channel();
    write(
        caller,
        Box::new(move |unit| {
            if unit.caller() != &admitted {
                let _ = reply.send(Outcome::Refused);
                return Ok(());
            }
            // Recheck the holder inside the same write transaction as key
            // lookup and apply. A renewal preserves the holder; replacement
            // and release cannot expose results belonging to the old one.
            if let Some(bound) = bound_lease
                && !unit
                    .get_lease(&bound.task)?
                    .is_some_and(|current| same_lease_holder(&bound, &current))
            {
                let _ = reply.send(Outcome::Refused);
                return Ok(());
            }
            let outcome = match keyed {
                Some((scope, op, hash)) => {
                    match unit.check_request_key(&scope, &op, &hash, now_ms)? {
                        KeyCheck::New => {
                            let result = change(unit)?;
                            unit.store_request_key(&scope, &op, &hash, &result, now_ms)?;
                            Outcome::Applied(result)
                        }
                        KeyCheck::Replay(result) => Outcome::Replayed(Some(result)),
                        KeyCheck::ReplayWithoutResult => Outcome::Replayed(None),
                        KeyCheck::Mismatch => Outcome::Conflict,
                    }
                }
                None => Outcome::Applied(change(unit)?),
            };
            let _ = reply.send(outcome);
            Ok(())
        }),
    )
    .await?;
    let outcome = outcome.await.map_err(|_| {
        ErrorBody::new(
            ErrorCode::General,
            "write completed without its result",
            Execution::Unknown,
        )
    })?;
    match outcome {
        Outcome::Applied(result) => Ok(Executed::Applied(result)),
        Outcome::Replayed(result) => Ok(Executed::Replayed(result)),
        Outcome::Refused => Err(ErrorBody::new(
            ErrorCode::NotPermitted,
            "operation is not permitted for this session",
            Execution::NotExecuted,
        )),
        Outcome::Conflict => Err(key_conflict()),
    }
}

pub(super) fn change_key(
    caller: &Caller,
    request: &RequestFrame3,
) -> Result<Option<(RequestScope, String, String)>, ErrorBody> {
    if request.key.is_some()
        && match &request.req {
            Request::TaskDefinitionApply(args) => args.definition.input.input_transfer.is_some(),
            Request::AgentDefinitionApply(args) => args.definition.input.input_transfer.is_some(),
            _ => false,
        }
    {
        return Err(refuse(
            "a request key cannot be used with a definition input transfer",
        ));
    }
    Ok(match request.effective_key() {
        None => None,
        Some(key) => {
            let scope = RequestScope::of(caller, key.as_str()).map_err(|e| store_error(&e))?;
            Some((scope, request.req.name().to_owned(), request_hash(request)?))
        }
    })
}

pub(super) fn key_conflict() -> ErrorBody {
    ErrorBody::new(
        ErrorCode::Conflict,
        "this request key was used with a different request",
        Execution::NotExecuted,
    )
}

// -- paged lists -----------------------------------------------------------

pub(super) fn refuse(message: &str) -> ErrorBody {
    ErrorBody::new(ErrorCode::InvalidArguments, message, Execution::NotExecuted)
}

fn port_sort(sort: Sort) -> store::Sort {
    match sort {
        Sort::Default => store::Sort::Default,
        Sort::Id => store::Sort::Id,
        Sort::Position => store::Sort::Position,
        Sort::Name => store::Sort::Name,
        Sort::Priority => store::Sort::Priority,
        Sort::CreatedAt => store::Sort::CreatedAt,
        Sort::UpdatedAt => store::Sort::UpdatedAt,
        Sort::Attempt => store::Sort::Attempt,
    }
}

/// Whether a list is a timed walk: its filter holds the instant captured on the
/// first page, which the cursor carries to the later ones.
fn is_timed(req: &Request) -> bool {
    match req {
        Request::ContextList(_) | Request::MessageInbox(_) => true,
        Request::RunList(a) => a.since_ms.is_some(),
        _ => false,
    }
}

/// The port's filter for a list request. `as_of` is the walk's captured instant
/// in UTC milliseconds, read only by a timed walk.
fn filter_for(req: &Request, as_of: i64) -> Result<Filter, ErrorBody> {
    Ok(match req {
        Request::TaskList(a) => Filter::Tasks {
            status: a.status,
            goal: a.goal_id.as_ref().map(|g| g.as_str().to_owned()),
        },
        Request::GoalTasks(a) => Filter::Tasks {
            status: None,
            goal: Some(a.id.as_str().to_owned()),
        },
        Request::GoalList(a) => Filter::Goals { status: a.status },
        Request::AgentList(_) => Filter::Agents,
        Request::TeamList(_) => Filter::Teams,
        Request::ContextList(_) => Filter::Context {
            live_at: Some(iso_from_epoch_ms(as_of)),
        },
        Request::RunList(a) => Filter::Runs {
            task: a.task_id.as_ref().map(|t| t.as_str().to_owned()),
            agent: a.agent_id.as_ref().map(|t| t.as_str().to_owned()),
            finished_since: a.since_ms.map(|since| (as_of, since)),
        },
        Request::MessageList(a) => Filter::Messages {
            recipient: None,
            participant: a.agent_id.as_ref().map(|a| a.as_str().to_owned()),
        },
        Request::MessageInbox(a) => Filter::PendingMessages {
            recipient: a.agent_id.as_str().to_owned(),
            now: iso_from_epoch_ms(as_of),
        },
        _ => return Err(refuse("this operation is not a paged list")),
    })
}

/// One page of a list (R49), from one committed snapshot: the rows with their
/// revisions, a cursor while more remain, and the count when it was asked for.
/// Rows of the [`POSITIONED_OPS`] lists also carry `position`. A cursor of
/// another filter or sort, or one the adapter no longer holds, is the refusal a
/// walker restarts on ([`orch_proto::v3::page::is_invalid_cursor`]).
///
/// A timed walk takes its instant from the system clock on the first page.
pub async fn list_page<S: Storage + ?Sized>(
    storage: &S,
    caller: Caller,
    request: &RequestFrame3,
) -> Result<Page<Versioned<Value>>, ErrorBody> {
    list_page_at(storage, caller, request, SystemClock.now_ms()).await
}

/// [`list_page`] with the time of the request. A first page captures `now_ms`;
/// a later page of a timed walk takes the instant its cursor carries instead. A
/// next cursor that cannot carry the instant within the wire limit refuses the
/// whole page, so the walk ends there.
pub async fn list_page_at<S: Storage + ?Sized>(
    storage: &S,
    caller: Caller,
    request: &RequestFrame3,
    now_ms: i64,
) -> Result<Page<Versioned<Value>>, ErrorBody> {
    let query = list_query(request, now_ms)?;
    let reader = caller.principal.clone();
    let snapshot = storage.read(caller).await.map_err(|e| read_error(&e))?;
    query.page_of(snapshot.as_ref(), &reader).await
}

/// What one list request asks a snapshot for.
pub(super) struct ListQuery {
    filter: Filter,
    pub(super) page: PageRequest,
    /// The walk's captured instant; only a timed walk seals it in its cursor.
    as_of: i64,
    timed: bool,
    /// Whether the rows carry `position`.
    positioned: bool,
}

/// Read the paging fields and the cursor of a list request. It reads no storage.
pub(super) fn list_query(request: &RequestFrame3, now_ms: i64) -> Result<ListQuery, ErrorBody> {
    let args = request.page.clone().unwrap_or_default();
    let timed = is_timed(&request.req);
    let (as_of, token) = match &args.cursor {
        Some(c) if timed => {
            let (as_of, token) = time::open(c).map_err(|_| invalid_cursor_error())?;
            (as_of, Some(token))
        }
        c => (now_ms, c.as_ref().map(Cursor::as_str)),
    };
    let filter = filter_for(&request.req, as_of)?;
    let cursor = token
        .map(|c| store::Cursor::new(c.to_owned()).map_err(|e| store_error(&e)))
        .transpose()?;
    let page = PageRequest {
        limit: args.limit as usize,
        cursor,
        sort: port_sort(args.sort),
        with_count: args.with_count,
    };
    Ok(ListQuery {
        filter,
        page,
        as_of,
        timed,
        positioned: POSITIONED_OPS.contains(&request.req.name()),
    })
}

impl ListQuery {
    /// The page `snapshot` holds for this query, as `reader` may read it.
    async fn page_of(
        &self,
        snapshot: &dyn ReadSnapshot,
        reader: &Principal,
    ) -> Result<Page<Versioned<Value>>, ErrorBody> {
        let found = snapshot
            .list(&self.filter, &self.page)
            .await
            .map_err(|e| read_error(&e))?;
        self.project_page(&found, reader)
    }

    fn project_page(
        &self,
        found: &store::Page<Record>,
        reader: &Principal,
    ) -> Result<Page<Versioned<Value>>, ErrorBody> {
        let row = if self.positioned {
            versioned_with_position
        } else {
            versioned
        };
        let items = found
            .items
            .iter()
            .map(|record| row(record, reader))
            .collect::<Result<Vec<_>, _>>()?;
        let next_cursor = found
            .next_cursor
            .as_ref()
            .map(|c| {
                if self.timed {
                    time::seal(self.as_of, c.as_str()).map_err(|e| refuse(&e.to_string()))
                } else {
                    Cursor::new(c.as_str().to_owned())
                        .ok_or_else(|| refuse("the adapter issued a cursor over 512 bytes"))
                }
            })
            .transpose()?;
        Ok(Page {
            items,
            next_cursor,
            total: found.total,
        })
    }
}

fn encoding_refusal() -> ErrorBody {
    ErrorBody::new(
        ErrorCode::General,
        "list page could not be encoded",
        Execution::NotExecuted,
    )
}

/// How many rows of `page`, which is over the frame bound, one frame holds: at
/// least one and fewer than all. The envelope is measured with the longest
/// cursor a shorter page could carry.
fn rows_that_fit(
    page: &Page<Versioned<Value>>,
    id: RequestId,
    commit_seq: u64,
) -> Result<usize, ErrorBody> {
    let empty = Page::<Versioned<Value>> {
        items: Vec::new(),
        next_cursor: Cursor::new("x".repeat(MAX_CURSOR_BYTES)),
        total: page.total,
    };
    let body = serde_json::value::to_raw_value(&empty).map_err(|_| encoding_refusal())?;
    let mut size = serde_json::to_vec(&OkFrame3::applied(id, body, commit_seq))
        .map_err(|_| encoding_refusal())?
        .len();
    let mut rows = 0;
    for item in page.items.iter().take(page.items.len().saturating_sub(1)) {
        let item = serde_json::to_vec(item).map_err(|_| encoding_refusal())?;
        size += item.len() + usize::from(rows > 0);
        if size > MAX_FRAME_BYTES {
            break;
        }
        rows += 1;
    }
    Ok(rows.max(1))
}

/// The row a one-row page is too large for, as a refusal names it.
fn row_name(req: &Request, row: Option<&Versioned<Value>>) -> String {
    let family = match req {
        Request::TaskList(_) | Request::GoalTasks(_) => "task",
        Request::GoalList(_) => "goal",
        Request::AgentList(_) => "agent",
        Request::TeamList(_) => "team",
        Request::ContextList(_) => "context",
        Request::RunList(_) => "run",
        _ => "message",
    };
    let key = if family == "context" { "key" } else { "id" };
    let id = row
        .and_then(|row| row.entity.get(key))
        .and_then(Value::as_str)
        .unwrap_or_default();
    format!("{family} {}", display_entity_id(id))
}

// -- dispatch --------------------------------------------------------------

pub(super) fn permit(authority: &Authority<'_>, request: &RequestFrame3) -> Result<(), ErrorBody> {
    authorize(authority, Subject::Request(&request.req))
}

/// [`execute_change`] behind the authorization matrix (R52, R134): a refused
/// caller causes no hash, admission, key lookup or write.
pub async fn dispatch_change(
    storage: &SqliteStorage,
    authority: &Authority<'_>,
    request: &RequestFrame3,
    now_ms: i64,
    change: impl FnOnce(&mut dyn UnitOfWork) -> store::Result<String> + Send + 'static,
) -> Result<Executed, ErrorBody> {
    execute_change(
        storage,
        authority.caller.clone(),
        |_| permit(authority, request),
        request,
        now_ms,
        change,
    )
    .await
}

/// [`dispatch_change`] with R85's admission: a new change of an operation that
/// adds work ([`work_admission::adds_work`]) is refused before any effect when a
/// filesystem is under its floor or cannot be measured. Every other operation
/// passes unmeasured. `sample` is the daemon's trusted measurement of the
/// subject it is given.
///
/// The refusal takes the change's place inside its unit of work, after the
/// key's lookup: a stored key is still answered, as a replay or a conflict, and
/// a refused change stores none.
pub async fn dispatch_admitted_change(
    storage: &SqliteStorage,
    authority: &Authority<'_>,
    request: &RequestFrame3,
    now_ms: i64,
    sample: impl AsyncFnMut(DiskSubject) -> Result<FilesystemSpace, StoreError>,
    change: impl FnOnce(&mut dyn UnitOfWork) -> store::Result<String> + Send + 'static,
) -> Result<Executed, ErrorBody> {
    permit(authority, request)?;
    let shortage = if work_admission::adds_work(&request.req) {
        work_admission::measure(authority.project, sample)
            .await
            .err()
    } else {
        None
    };
    dispatch_change(storage, authority, request, now_ms, move |unit| {
        if let Some(shortage) = shortage {
            return Err(shortage.into_store_error());
        }
        change(unit)
    })
    .await
}

/// [`dispatch_change`] on the port's reference implementation.
#[doc(hidden)]
pub async fn dispatch_reference_change<S: Storage + ?Sized>(
    storage: &S,
    authority: &Authority<'_>,
    request: &RequestFrame3,
    now_ms: i64,
    change: impl FnOnce(&mut dyn UnitOfWork) -> store::Result<String> + Send + 'static,
) -> Result<Executed, ErrorBody> {
    execute_reference_change(
        storage,
        authority.caller.clone(),
        |_| permit(authority, request),
        request,
        now_ms,
        change,
    )
    .await
}

/// [`list_page`] behind the authorization matrix.
pub async fn dispatch_list<S: Storage + ?Sized>(
    storage: &S,
    authority: &Authority<'_>,
    request: &RequestFrame3,
) -> Result<Page<Versioned<Value>>, ErrorBody> {
    permit(authority, request)?;
    list_page(storage, authority.caller.clone(), request).await
}

/// The inactive reply for a supported entity list. The caller supplies the
/// trusted authority and the daemon's observed commit ordinal.
///
/// A page over the frame bound is listed again, from the same snapshot, with
/// only the rows that fit, so that its cursor is the one of its own last row.
/// A single row over the bound is sent in parts.
pub async fn dispatch_list_reply<S: Storage + ?Sized>(
    storage: &S,
    authority: &Authority<'_>,
    request: &RequestFrame3,
    commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    if !matches!(
        request.req,
        Request::TaskList(_)
            | Request::GoalTasks(_)
            | Request::GoalList(_)
            | Request::AgentList(_)
            | Request::TeamList(_)
            | Request::ContextList(_)
            | Request::RunList(_)
            | Request::MessageList(_)
            | Request::MessageInbox(_)
    ) {
        return Err(refuse("this operation has no entity list reply"));
    }
    permit(authority, request)?;
    admitted_list_reply_at(
        storage,
        authority,
        request,
        commit_seq,
        SystemClock.now_ms(),
    )
    .await
}

/// Build the bounded reply after the entry has authorized the list request.
pub(super) async fn admitted_list_reply_at<S: Storage + ?Sized>(
    storage: &S,
    authority: &Authority<'_>,
    request: &RequestFrame3,
    commit_seq: u64,
    now_ms: i64,
) -> Result<ReadReply, ErrorBody> {
    let query = list_query(request, now_ms)?;
    let snapshot = storage
        .read(authority.caller.clone())
        .await
        .map_err(|e| read_error(&e))?;
    let reader = &authority.caller.principal;
    list_reply_in(snapshot.as_ref(), reader, request, query, commit_seq).await
}

/// The bounded reply to `query`, every page of it from the one `snapshot`, as
/// `reader` may read it. The caller has authorized `request`.
pub(super) async fn list_reply_in(
    snapshot: &dyn ReadSnapshot,
    reader: &Principal,
    request: &RequestFrame3,
    mut query: ListQuery,
    commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    loop {
        let page = query.page_of(snapshot, reader).await?;
        let body = serde_json::value::to_raw_value(&page).map_err(|_| encoding_refusal())?;
        let frame = OkFrame3::applied(request.id, body, commit_seq);
        if page.items.len() <= 1 || read_reply::fits(&frame) {
            return ReadReply::new(frame, || row_name(&request.req, page.items.first()));
        }
        query.page.limit = rows_that_fit(&page, request.id, commit_seq)?;
    }
}

/// The inactive SQLite Team list entry with admission before hydration.
pub async fn team_list_reply(
    storage: &SqliteStorage,
    authority: &Authority<'_>,
    request: &RequestFrame3,
    commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    if !matches!(request.req, Request::TeamList(_)) {
        return Err(refuse("this operation does not list teams"));
    }
    permit(authority, request)?;
    let query = list_query(request, SystemClock.now_ms())?;
    let (reply, charge) = storage
        .read_team_page_with(authority.caller.clone(), query.page.clone(), |found| {
            let reader = &authority.caller.principal;
            match prepare_team_list_page(&query, request, commit_seq, found, reader) {
                Ok(flow) => flow,
                Err(error) => ControlFlow::Break(Err(error)),
            }
        })
        .await
        .map_err(|error| read_error(&error))?;
    reply.map(|reply| reply.with_charge(Some(charge)))
}

pub(super) type TeamPageReply = ControlFlow<Result<ReadReply, ErrorBody>, usize>;

pub(super) fn prepare_team_list_page(
    query: &ListQuery,
    request: &RequestFrame3,
    commit_seq: u64,
    found: &store::Page<Record>,
    reader: &Principal,
) -> Result<TeamPageReply, ErrorBody> {
    let page = query.project_page(found, reader)?;
    let body = serde_json::value::to_raw_value(&page).map_err(|_| encoding_refusal())?;
    let frame = OkFrame3::applied(request.id, body, commit_seq);
    if page.items.len() <= 1 || read_reply::fits(&frame) {
        return Ok(ControlFlow::Break(ReadReply::new(frame, || {
            row_name(&request.req, page.items.first())
        })));
    }
    Ok(ControlFlow::Continue(rows_that_fit(
        &page, request.id, commit_seq,
    )?))
}

/// [`get_versioned`] behind the authorization matrix. The entity is the one the
/// authorized request names, so the two cannot differ.
pub async fn dispatch_get<S: Storage + ?Sized>(
    storage: &S,
    authority: &Authority<'_>,
    request: &RequestFrame3,
) -> Result<Option<Versioned<Value>>, ErrorBody> {
    dispatch_get_with_clock(storage, authority, request, &SystemClock).await
}

async fn dispatch_get_with_clock<S: Storage + ?Sized>(
    storage: &S,
    authority: &Authority<'_>,
    request: &RequestFrame3,
    clock: &dyn Clock,
) -> Result<Option<Versioned<Value>>, ErrorBody> {
    permit(authority, request)?;
    let (kind, id) = match &request.req {
        Request::TaskGet(args) => (EntityKind::Task, &args.id),
        Request::GoalGet(args) => (EntityKind::Goal, &args.id),
        Request::AgentGet(args) => (EntityKind::Agent, &args.id),
        Request::TeamGet(args) => (EntityKind::Team, &args.id),
        Request::RunGet(args) => (EntityKind::Run, &args.id),
        Request::ContextGet(args) => (EntityKind::Context, &args.key),
        _ => return Err(refuse("this operation does not read one entity")),
    };
    let mut result = get_versioned(storage, authority.caller.clone(), kind, id).await?;
    if kind == EntityKind::Context {
        // Use the same lexical, inclusive cutoff as the framed point read.
        let now = clock.now_iso();
        if result
            .as_ref()
            .and_then(|row| row.entity.get("expires_at"))
            .and_then(Value::as_str)
            .is_some_and(|expiry| expiry < now.as_str())
        {
            result = None;
        }
    }
    Ok(result)
}

#[cfg(test)]
mod commit_outcome_tests;
#[cfg(test)]
mod list_tests;
#[cfg(test)]
mod reply_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use orch_core::storage::ContextEntry;
    use orch_core::store::{CommitEvidence, Principal, ReadSnapshot, StorageExt};
    use orch_domain::{Message, MessageChannel, MessageStatus, Run, RunStatus};
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::StorageOptions;
    use orch_proto::frame::RequestId;
    use orch_proto::handshake::{Caller as SessionCaller, CallerKind, Session, SessionMode};
    use orch_proto::v3::page::is_invalid_cursor;
    use std::sync::Arc;

    use super::super::OpContext;

    // 2026-01-10T00:00:00.000Z
    pub(super) const NOW: i64 = 1_768_003_200_000;

    pub(super) fn owner() -> Caller {
        Caller {
            principal: Principal::Owner {
                identity: "owner".into(),
            },
            project: "p".into(),
        }
    }

    pub(super) async fn sqlite(rows: Vec<Entity>) -> (SqliteStorage, tempfile::TempDir) {
        let root = tempfile::tempdir().unwrap();
        let data = DataDir::acquire(
            &root.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .unwrap();
        let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
        for row in rows {
            storage
                .transaction(owner(), Lane::Entities, move |unit| {
                    unit.create(row).map(|_| ())
                })
                .await
                .unwrap();
        }
        (storage, root)
    }

    #[tokio::test]
    async fn disk_refusal_requires_a_confirmed_rollback_of_the_refusal() {
        use work_admission::Shortage;

        let (storage, _root) = sqlite(vec![]).await;
        let request = RequestFrame3::parse(
            r#"{"id":1,"key":"synthetic-disk-refusal-key","req":{"op":"task.create","args":{"title":"synthetic"}}}"#,
        )
        .unwrap();

        // The real writer runs and rolls back the refusal. Substitute receipt
        // outcomes at the daemon boundary, where terminal evidence is mapped.
        for (failure, expected) in [
            (None, Shortage::BelowFloor.error()),
            (
                Some((
                    WriteOutcome::Unknown,
                    orch_core::Error::other("storage_unavailable").into(),
                )),
                ErrorBody::new(
                    ErrorCode::StorageUnavailable,
                    "storage unavailable",
                    Execution::Unknown,
                )
                .with_hint("restart the daemon"),
            ),
            (
                Some((
                    WriteOutcome::RolledBack,
                    orch_core::Error::other("storage_unavailable").into(),
                )),
                ErrorBody::new(
                    ErrorCode::StorageUnavailable,
                    "storage unavailable",
                    Execution::NotExecuted,
                )
                .with_hint("restart the daemon"),
            ),
            (
                Some((
                    WriteOutcome::Unknown,
                    Shortage::BelowFloor.into_store_error(),
                )),
                ErrorBody::new(
                    ErrorCode::General,
                    "storage operation failed",
                    Execution::Unknown,
                ),
            ),
        ] {
            let outcome = execute_change_with(
                |caller, work| {
                    let mut retained = storage.retained_write(caller, Lane::Entities, None);
                    settle_sqlite_change(work, |work| async move {
                        let mut receipt = retained.attempt(work).await.unwrap();
                        assert_eq!(receipt.outcome, WriteOutcome::RolledBack);
                        assert_eq!(
                            Shortage::from_store_error(receipt.result.as_ref().unwrap_err()),
                            Some(Shortage::BelowFloor)
                        );
                        if let Some((outcome, error)) = failure {
                            receipt.outcome = outcome;
                            receipt.result = Err(error);
                        }
                        Ok(receipt)
                    })
                },
                owner(),
                |_| Ok(()),
                &request,
                NOW,
                |_| Err(Shortage::BelowFloor.into_store_error()),
            )
            .await;
            assert_eq!(outcome, Err(expected));
        }

        let outcome = execute_change_with(
            |caller, work| {
                let mut retained = storage.retained_write(caller, Lane::Entities, None);
                settle_sqlite_change(work, |work| async move {
                    let receipt = retained.attempt(work).await.unwrap();
                    assert_eq!(receipt.outcome, WriteOutcome::RolledBack);
                    assert_eq!(
                        Shortage::from_store_error(receipt.result.as_ref().unwrap_err()),
                        Some(Shortage::BelowFloor)
                    );
                    Err(orch_core::Error::other("SQLite receipt worker failed").into())
                })
            },
            owner(),
            |_| Ok(()),
            &request,
            NOW,
            |_| Err(Shortage::BelowFloor.into_store_error()),
        )
        .await;
        assert_eq!(
            outcome,
            Err(ErrorBody::new(
                ErrorCode::General,
                "storage operation failed",
                Execution::Unknown,
            ))
        );
    }

    pub(super) fn at(offset_ms: i64) -> String {
        iso_from_epoch_ms(NOW + offset_ms)
    }

    fn run(id: &str, finished_at: Option<String>) -> Entity {
        Entity::Run(Box::new(Run {
            id: id.into(),
            task_id: "tsk_1".into(),
            agent_id: "agt_1".into(),
            attempt: 1,
            status: RunStatus::Preparing,
            started_at: at(-60_000),
            finished_at,
            workspace_path: "workspace".into(),
            prompt: "synthetic".into(),
            pid: None,
            process_start: None,
            error: None,
            error_kind: None,
            tokens: None,
        }))
    }

    /// #1591: every way a stored run leaves the daemon, and what keeps a
    /// Running run's merge warning from it. Backup and `db export` are exempt:
    /// they copy the stored bytes.
    ///
    /// - typed get and list: [`entity_value`], asserted below and by
    ///   `served_run_get_and_list_hide_the_running_merge_warning`;
    /// - `db.query`: the `diag_runs` view, guarded for every diagnostic view by
    ///   `diag_runs_filters_the_running_warning_before_query_operators`;
    /// - controller sync: `a_controller_is_not_told_the_warning_of_a_running_run`
    ///   and `a_cancelled_task_without_a_lease_hides_the_running_merge_warning`;
    /// - subscription frames: [`frame_text`]. A change names a row and never
    ///   its contents, a resync carries no row, and a bus event is one of
    ///   those classed here.
    ///
    /// A new event variant or field does not compile until it is classed.
    fn event_text(event: &orch_domain::OrchestratorEvent) -> &'static str {
        use orch_domain::OrchestratorEvent as Event;
        match event {
            // Words of the adapter or the daemon, never read from a stored run.
            Event::AgentError {
                run_id: _,
                agent_id: _,
                error: _,
                error_kind: _,
            }
            | Event::AgentOutput {
                run_id: _,
                agent_id: _,
                data: _,
            }
            | Event::OrchestratorError {
                error: _,
                context: _,
                fatal: _,
            }
            | Event::OrchestratorShutdown { reason: _ }
            | Event::TaskCascadeFailed {
                task_id: _,
                failed_dependency_id: _,
                reason: _,
            }
            | Event::WorkspaceMergeConflict {
                task_id: _,
                branch: _,
                conflict_info: _,
            } => "live text",
            // A task, its review results or another entity, and no run.
            Event::TaskCreated { task: _ }
            | Event::TaskAutoReviewed {
                task_id: _,
                passed: _,
                results: _,
            }
            | Event::TaskScopeOverlap {
                task_id: _,
                overlapping_task_id: _,
                patterns: _,
            }
            | Event::TeamCreated {
                team_id: _,
                name: _,
                lead_agent_id: _,
            }
            | Event::GoalCreated {
                goal_id: _,
                title: _,
            } => "another entity",
            // Identifiers, statuses and counts.
            Event::TaskAssigned {
                task_id: _,
                agent_id: _,
            }
            | Event::TaskStatusChanged {
                task_id: _,
                from: _,
                to: _,
            }
            | Event::AgentStarted {
                agent_id: _,
                task_id: _,
                run_id: _,
            }
            | Event::AgentFileChanged {
                run_id: _,
                agent_id: _,
                path: _,
            }
            | Event::AgentCompleted {
                run_id: _,
                agent_id: _,
                success: _,
            }
            | Event::RunRetry {
                run_id: _,
                attempt: _,
                delay_ms: _,
            }
            | Event::OrchestratorTick {
                running: _,
                queued: _,
            }
            | Event::OrchestratorStallDetected { run_id: _ }
            | Event::WorkspaceMergeSucceeded {
                task_id: _,
                branch: _,
            }
            | Event::TaskOrphaned { task_id: _ }
            | Event::MessageSent {
                message_id: _,
                from_agent_id: _,
                to_agent_id: _,
                channel: _,
            }
            | Event::MessageDelivered {
                message_id: _,
                to_agent_id: _,
                task_id: _,
            }
            | Event::TeamMemberJoined {
                team_id: _,
                agent_id: _,
            }
            | Event::TeamMemberLeft {
                team_id: _,
                agent_id: _,
            }
            | Event::TeamTaskClaimed {
                team_id: _,
                task_id: _,
                agent_id: _,
            }
            | Event::TeamDisbanded { team_id: _ }
            | Event::TeamTaskAdded {
                team_id: _,
                task_id: _,
            }
            | Event::AgentAutonomousToggled {
                agent_id: _,
                autonomous: _,
            }
            | Event::GoalStatusChanged {
                goal_id: _,
                from: _,
                to: _,
            }
            | Event::GoalUpdated { goal_id: _ }
            | Event::GoalDeleted { goal_id: _ } => "no text",
        }
    }

    /// What a subscription push carries of a stored run. A new frame body or
    /// field does not compile until it is classed.
    fn frame_text(frame: &orch_proto::frame::Event) -> &'static str {
        use orch_proto::frame::EventBody;
        let orch_proto::frame::Event {
            subscription: _,
            instance: _,
            seq: _,
            body,
        } = frame;
        match body {
            EventBody::Change {
                store: _,
                id: _,
                kind: _,
                commit_seq: _,
            } => "a row's identity",
            EventBody::Resync { reason: _ } => "no row",
            EventBody::Bus(event) => event_text(event),
        }
    }

    #[tokio::test]
    async fn served_run_get_and_list_hide_the_running_merge_warning() {
        let warning = format!("{}branch synthetic", orch_domain::Run::MERGE_STARTED_PREFIX);
        for (status, error, visible) in [
            (RunStatus::Running, warning.as_str(), None),
            (RunStatus::Running, "ordinary error", Some("ordinary error")),
            (
                RunStatus::Cancelled,
                warning.as_str(),
                Some(warning.as_str()),
            ),
        ] {
            let Entity::Run(mut row) = run("run_marked", None) else {
                panic!("fixture must be a run");
            };
            row.status = status;
            row.error = Some(error.to_owned());
            let (storage, _root) = sqlite(vec![Entity::Run(row)]).await;
            let (caller, cli) = (owner(), cli());
            let get = RequestFrame3::parse(
                r#"{"id":1,"req":{"op":"run.get","args":{"id":"run_marked"}}}"#,
            )
            .expect("a valid frame");
            let got = dispatch_get(&storage, &list_authority(&caller, &cli), &get)
                .await
                .expect("the step succeeds")
                .expect("the run");
            let listed = page(&storage, "run.list", "", None, NOW)
                .await
                .expect("the served page");
            let [listed] = listed.items.as_slice() else {
                panic!("one run: {listed:?}");
            };
            for served in [&got.entity, &listed.entity] {
                assert_eq!(served.get("error").and_then(Value::as_str), visible);
            }
        }
    }

    #[test]
    fn typed_run_projection_hides_only_the_running_merge_warning() {
        let Entity::Run(mut row) = run("synthetic-merge-warning", None) else {
            panic!("fixture must be a run");
        };
        let warning = format!("{}branch synthetic", orch_domain::Run::MERGE_STARTED_PREFIX);
        for (status, error, visible) in [
            (RunStatus::Running, warning.as_str(), None),
            (RunStatus::Running, "ordinary error", Some("ordinary error")),
            (
                RunStatus::Cancelled,
                warning.as_str(),
                Some(warning.as_str()),
            ),
        ] {
            row.status = status;
            row.error = Some(error.to_owned());
            let raw = Entity::Run(row.clone());
            let projected = entity_value(&raw).expect("project stored run");
            assert_eq!(projected.get("error").and_then(Value::as_str), visible);
            let Entity::Run(raw) = raw else {
                panic!("projection must leave the original run");
            };
            assert_eq!(raw.error.as_deref(), Some(error));
        }
        // The bus is the one subscription exit with text of its own.
        let retry = orch_domain::OrchestratorEvent::RunRetry {
            run_id: "run_marked".into(),
            attempt: 1,
            delay_ms: 0,
        };
        let frame = orch_proto::frame::Event {
            subscription: 1,
            instance: "synthetic".try_into().expect("a short id"),
            seq: 1,
            body: orch_proto::frame::EventBody::Bus(Box::new(retry)),
        };
        assert_eq!(frame_text(&frame), "no text");
    }

    pub(super) fn context(key: &str, expires_at: Option<String>) -> Entity {
        Entity::Context(ContextEntry {
            key: key.into(),
            value: key.into(),
            created_at: at(-60_000),
            updated_at: at(-60_000),
            ttl_ms: None,
            expires_at,
        })
    }

    fn message(id: &str, from: &str, to: Option<&str>) -> Entity {
        Entity::Message(Box::new(Message {
            id: id.into(),
            channel: MessageChannel::Direct,
            from_agent_id: from.into(),
            to_agent_id: to.map(str::to_owned),
            subject: id.into(),
            body: "synthetic".into(),
            created_at: at(-60_000),
            expires_at: None,
            status: MessageStatus::Pending,
            delivered_at: None,
            team_id: None,
            reply_to: None,
        }))
    }

    /// A list by the sort `id`, one row a page, with the count.
    pub(super) fn request(op: &str, args: &str, cursor: Option<&Cursor>) -> RequestFrame3 {
        let cursor = cursor.map_or_else(String::new, |c| format!(r#","cursor":"{}""#, c.as_str()));
        RequestFrame3::parse(&format!(
            r#"{{"id":1,"req":{{"op":"{op}","args":{{{args}"limit":1,"sort":"id","with_count":true{cursor}}}}}}}"#
        ))
        .expect("a valid frame")
    }

    async fn page(
        storage: &SqliteStorage,
        op: &str,
        args: &str,
        cursor: Option<&Cursor>,
        now_ms: i64,
    ) -> Result<Page<Versioned<Value>>, ErrorBody> {
        list_page_at(storage, owner(), &request(op, args, cursor), now_ms).await
    }

    /// Every row from `cursor` on, and the count each page reported.
    async fn rest(
        storage: &SqliteStorage,
        op: &str,
        args: &str,
        mut cursor: Option<Cursor>,
        now_ms: i64,
    ) -> (Vec<String>, Vec<u64>) {
        let (mut ids, mut totals) = (Vec::new(), Vec::new());
        loop {
            let found = page(storage, op, args, cursor.as_ref(), now_ms)
                .await
                .unwrap();
            totals.push(found.total.unwrap());
            for item in &found.items {
                let id = item.entity.get("id").or_else(|| item.entity.get("key"));
                ids.push(id.and_then(Value::as_str).unwrap().to_owned());
            }
            cursor = found.next_cursor;
            if cursor.is_none() {
                return (ids, totals);
            }
        }
    }

    fn assert_invalid(result: Result<Page<Versioned<Value>>, ErrorBody>, what: &str) {
        let error = result.expect_err(what);
        assert!(is_invalid_cursor(&error), "{what}: {error:?}");
        assert_eq!(error.execution, Execution::NotExecuted, "{what}");
    }

    #[tokio::test]
    async fn a_since_walk_keeps_the_instant_of_its_first_page() {
        let (storage, _root) = sqlite(vec![
            run("run_1", Some(at(-3_600_000))),
            run("run_2", Some(at(-500))),
            run("run_3", None),
            run("run_4", Some(at(-999))),
        ])
        .await;
        let args = r#""since_ms":1000,"#;
        let first = page(&storage, "run.list", args, None, NOW).await.unwrap();
        let cursor = first.next_cursor.unwrap();
        let (instant, _) = time::open(&cursor).expect("a timed cursor");
        assert_eq!(instant, NOW);
        assert_eq!(first.total, Some(3));

        // Ten seconds later a new cut would drop run_2 and run_4.
        let later = NOW + 10_000;
        let (ids, totals) = rest(&storage, "run.list", args, Some(cursor.clone()), later).await;
        assert_eq!(ids, ["run_3", "run_4"]);
        assert_eq!(totals, [3, 3]);
        let (fresh, _) = rest(&storage, "run.list", args, None, later).await;
        assert_eq!(fresh, ["run_3"]);

        for (changed, what) in [
            (r#""since_ms":1001,"#, "another interval"),
            ("", "no interval"),
            (r#""since_ms":1000,"task_id":"tsk_1","#, "an added task"),
        ] {
            let resumed = page(&storage, "run.list", changed, Some(&cursor), NOW).await;
            assert_invalid(resumed, what);
        }
        // The same storage position under another instant is another query.
        let (_, token) = time::open(&cursor).unwrap();
        let moved = time::seal(NOW + 1, token).unwrap();
        assert_invalid(
            page(&storage, "run.list", args, Some(&moved), NOW).await,
            "another instant",
        );

        // Without an interval the cursor is the storage's own.
        let untimed = page(&storage, "run.list", "", None, NOW).await.unwrap();
        let untimed = untimed.next_cursor.unwrap();
        assert!(time::open(&untimed).is_err());
        let (ids, _) = rest(&storage, "run.list", "", Some(untimed.clone()), later).await;
        assert_eq!(ids, ["run_2", "run_3", "run_4"]);
        assert_invalid(
            page(&storage, "run.list", args, Some(&untimed), NOW).await,
            "an added interval",
        );
    }

    #[tokio::test]
    async fn a_context_walk_judges_expiry_at_the_instant_of_its_first_page() {
        let (storage, _root) = sqlite(vec![
            context("k1", None),
            context("k2", Some(at(5_000))),
            context("k3", Some(at(0))),
            context("k4", Some(at(-1))),
        ])
        .await;
        let first = page(&storage, "context.list", "", None, NOW).await.unwrap();
        assert_eq!(first.total, Some(3));
        let later = NOW + 10_000;
        let (ids, totals) = rest(&storage, "context.list", "", first.next_cursor, later).await;
        assert_eq!(ids, ["k2", "k3"]);
        assert_eq!(totals, [3, 3]);
        let (fresh, _) = rest(&storage, "context.list", "", None, later).await;
        assert_eq!(fresh, ["k1"]);
    }

    #[tokio::test]
    async fn a_message_list_of_an_agent_pages_what_it_sent_or_received() {
        let (storage, _root) = sqlite(vec![
            message("msg_1", "agt_1", Some("agt_2")),
            message("msg_2", "agt_2", Some("agt_3")),
            message("msg_3", "agt_2", Some("agt_1")),
            message("msg_4", "agt_1", Some("agt_1")),
        ])
        .await;
        let args = r#""agent_id":"agt_1","#;
        let first = page(&storage, "message.list", args, None, NOW)
            .await
            .unwrap();
        let cursor = first.next_cursor.unwrap();
        assert!(time::open(&cursor).is_err(), "not a timed walk");
        let (ids, totals) = rest(&storage, "message.list", args, None, NOW).await;
        assert_eq!(ids, ["msg_1", "msg_3", "msg_4"]);
        assert_eq!(totals, [3, 3, 3]);
        for changed in [r#""agent_id":"agt_2","#, ""] {
            let resumed = page(&storage, "message.list", changed, Some(&cursor), NOW).await;
            assert_invalid(resumed, changed);
        }
    }

    pub(super) fn cli() -> OpContext {
        OpContext::new(Session {
            caller: SessionCaller {
                kind: CallerKind::Cli,
                agent_id: None,
                pid: None,
            },
            mode: SessionMode::Normal,
        })
    }

    pub(super) fn list_authority<'a>(caller: &'a Caller, cli: &'a OpContext) -> Authority<'a> {
        Authority {
            project: "p",
            caller,
            session: Some(cli),
            lease: None,
        }
    }

    #[tokio::test]
    async fn context_point_reads_agree_at_expiry_and_preserve_the_row() {
        use orch_core::test_support::FixedClock;

        let key = "synthetic";
        let (storage, _root) = sqlite(vec![context(key, Some(at(0)))]).await;
        let (caller, cli) = (owner(), cli());
        let authority = list_authority(&caller, &cli);
        let request = RequestFrame3::parse(
            r#"{"id":1,"req":{"op":"context.get","args":{"key":"synthetic"}}}"#,
        )
        .expect("parse the synthetic ContextGet request");
        let snapshot = storage.read(caller.clone()).await.expect("open a snapshot");
        let before = snapshot
            .get(EntityKind::Context, key)
            .await
            .expect("read the original Context row")
            .expect("the fixture stores the Context row");
        let versioned = versioned(&before, &caller.principal).expect("encode the original row");

        for offset in [-1, 0, 1] {
            let result = dispatch_get_with_clock(
                &storage,
                &authority,
                &request,
                &FixedClock::at(NOW + offset),
            )
            .await
            .expect("read Context through dispatch_get");
            let expected = (offset <= 0).then_some(&versioned);
            assert_eq!(result.as_ref(), expected, "offset {offset}");

            let framed = super::super::get_reply::point_reply(
                snapshot.as_ref(),
                &caller.principal,
                &request,
                0,
                &at(offset),
            )
            .await
            .expect("build the framed Context reply");
            let frame = framed
                .lines()
                .next()
                .expect("the Context reply has a frame");
            let body: Value = serde_json::from_slice(&frame).expect("decode the Context frame");
            assert_eq!(
                body["ok"],
                serde_json::to_value(expected).expect("encode the expected row or null"),
                "framed reply at offset {offset}",
            );
        }
        drop(snapshot);
        let after = storage
            .read(caller)
            .await
            .expect("open a new snapshot after the reads")
            .get(EntityKind::Context, key)
            .await
            .expect("read the retained Context row");
        assert_eq!(after, Some(before));
    }

    pub(super) fn reply_body(reply: ReadReply, request_id: u64, commit_seq: u64) -> Value {
        let lines: Vec<_> = reply.lines().collect();
        assert_eq!(lines.len(), 1, "a small reply is one frame");
        let wire: Value = serde_json::from_slice(&lines[0]).unwrap();
        assert_eq!(wire["id"], request_id);
        assert_eq!(wire["commit_seq"], commit_seq);
        assert!(wire.get("replayed").is_none());
        assert!(wire.get("result_truncated").is_none());
        wire["ok"].clone()
    }

    #[tokio::test]
    async fn run_list_reply_resumes_the_filtered_timed_page() {
        // 2026-01-09T23:59:59.500Z in a native offset spelling.
        let offset_finish = "2026-01-10T00:59:59.500+01:00";
        let (storage, _root) = sqlite(vec![
            run("run_0", Some(at(-3_600_000))),
            run("run_1", Some(at(-5_000))),
            run("run_2", Some(offset_finish.into())),
            run("run_3", None),
        ])
        .await;
        let (caller, cli) = (owner(), cli());
        let authority = list_authority(&caller, &cli);
        // Place the cutoff near the fixture times while using the real first
        // request clock. The decoy and included rows are well apart.
        let since = SystemClock.now_ms().abs_diff(NOW - 60_000);
        let args = |since| format!(r#""since_ms":{since},"task_id":"tsk_1","agent_id":"agt_1","#);
        let mut first = request("run.list", &args(since), None);
        first.id = RequestId(19.try_into().unwrap());
        let body = reply_body(
            dispatch_list_reply(&storage, &authority, &first, 41)
                .await
                .unwrap(),
            19,
            41,
        );
        let page: Page<Versioned<Value>> = serde_json::from_value(body).unwrap();
        assert_eq!(page.total, Some(3));
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].entity["id"], "run_1");
        let cursor = page.next_cursor.unwrap();
        let (as_of, _) = time::open(&cursor).unwrap();

        let mut second = request("run.list", &args(since), Some(&cursor));
        second.id = RequestId(53.try_into().unwrap());
        let body = reply_body(
            dispatch_list_reply(&storage, &authority, &second, 67)
                .await
                .unwrap(),
            53,
            67,
        );
        let page: Page<Versioned<Value>> = serde_json::from_value(body).unwrap();
        assert_eq!(page.total, Some(3));
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].entity["id"], "run_2");
        assert_eq!(page.items[0].entity["finished_at"], offset_finish);
        assert_eq!(page.items[0].revision.get(), 1);
        let (resumed_as_of, _) = time::open(&page.next_cursor.unwrap()).unwrap();
        assert_eq!(resumed_as_of, as_of);

        let wrong = request("run.list", &args(since + 1), Some(&cursor));
        assert_eq!(
            dispatch_list_reply(&storage, &authority, &wrong, 67)
                .await
                .unwrap_err(),
            invalid_cursor_error()
        );
    }

    #[tokio::test]
    async fn message_list_reply_pages_both_participant_directions_and_counts_on_request() {
        let (storage, _root) = sqlite(vec![
            message("msg_1", "agt_1", Some("agt_2")),
            message("msg_2", "agt_2", Some("agt_3")),
            message("msg_3", "agt_2", Some("agt_1")),
        ])
        .await;
        let revision = storage
            .transaction(owner(), Lane::Entities, |unit| {
                let before = unit.get(EntityKind::Message, "msg_3")?.unwrap();
                let updated =
                    unit.update(message("msg_3", "agt_2", Some("agt_1")), before.revision)?;
                Ok(updated.revision.get())
            })
            .await
            .unwrap();
        assert!(revision > 1);
        let (caller, cli) = (owner(), cli());
        let authority = list_authority(&caller, &cli);
        let args = r#""agent_id":"agt_1","#;
        let first = request("message.list", args, None);
        let body = reply_body(
            dispatch_list_reply(&storage, &authority, &first, 71)
                .await
                .unwrap(),
            1,
            71,
        );
        let page: Page<Versioned<Value>> = serde_json::from_value(body).unwrap();
        assert_eq!(page.total, Some(2));
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].entity["id"], "msg_1");
        let cursor = page.next_cursor.unwrap();

        let mut second = request("message.list", args, Some(&cursor));
        second.page.as_mut().unwrap().with_count = false;
        let body = reply_body(
            dispatch_list_reply(&storage, &authority, &second, 72)
                .await
                .unwrap(),
            1,
            72,
        );
        assert!(body.get("total").is_none());
        assert!(body.get("next_cursor").is_none());
        let page: Page<Versioned<Value>> = serde_json::from_value(body).unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].entity["id"], "msg_3");
        assert_eq!(page.items[0].revision.get(), revision);

        let wrong = request("message.list", r#""agent_id":"agt_2","#, Some(&cursor));
        assert_eq!(
            dispatch_list_reply(&storage, &authority, &wrong, 72)
                .await
                .unwrap_err(),
            invalid_cursor_error()
        );
    }

    #[tokio::test]
    async fn list_reply_refuses_unauthorized_and_out_of_scope_requests_before_reads() {
        let (caller, cli) = (owner(), cli());
        let authority = list_authority(&caller, &cli);
        let worker = Caller {
            principal: Principal::Worker {
                identity: "worker".into(),
            },
            ..owner()
        };
        let foreign = Caller {
            project: "other".into(),
            ..owner()
        };
        for (op, args) in [
            ("task.list", ""),
            ("goal.tasks", r#""id":"goal_1","#),
            ("goal.list", ""),
            ("agent.list", ""),
            ("team.list", ""),
            ("context.list", ""),
            ("run.list", ""),
            ("message.list", ""),
            ("message.inbox", r#""agent_id":"agt_1","#),
        ] {
            let read = request(op, args, None);
            for denied in [&worker, &foreign] {
                let error = dispatch_list_reply(&Unread, &list_authority(denied, &cli), &read, 0)
                    .await
                    .unwrap_err();
                assert_eq!(
                    (error.code, error.execution),
                    (ErrorCode::NotPermitted, Execution::NotExecuted)
                );
            }
        }
        let outside =
            RequestFrame3::parse(r#"{"id":1,"req":{"op":"task.get","args":{"id":"tsk_1"}}}"#)
                .unwrap();
        let error = dispatch_list_reply(&Unread, &authority, &outside, 0)
            .await
            .unwrap_err();
        assert_eq!(
            (error.code, error.execution),
            (ErrorCode::InvalidArguments, Execution::NotExecuted)
        );
        assert!(!is_invalid_cursor(&error));

        let malformed = Cursor::new("file-1").unwrap();
        for (op, args) in [
            ("context.list", ""),
            ("run.list", r#""since_ms":1,"#),
            ("message.inbox", r#""agent_id":"agt_1","#),
        ] {
            let timed = request(op, args, Some(&malformed));
            let error = dispatch_list_reply(&Unread, &list_authority(&worker, &cli), &timed, 0)
                .await
                .unwrap_err();
            assert_eq!(
                (error.code, error.execution),
                (ErrorCode::NotPermitted, Execution::NotExecuted)
            );
            assert_eq!(
                dispatch_list_reply(&Unread, &authority, &timed, 0)
                    .await
                    .unwrap_err(),
                invalid_cursor_error()
            );
        }
    }

    /// A storage that must not be reached.
    struct Unread;

    #[async_trait::async_trait]
    impl Storage for Unread {
        async fn read(&self, _: Caller) -> store::Result<Box<dyn ReadSnapshot>> {
            unreachable!("a refused list reads nothing")
        }
        async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> store::Result<()> {
            unreachable!("a list writes nothing")
        }
        async fn write_daemon_owned(
            &self,
            _: Caller,
            _: Lane,
            _: WriteWork,
            _: Arc<dyn CommitEvidence>,
        ) -> store::Result<()> {
            unreachable!("a list writes nothing")
        }
    }

    #[tokio::test]
    async fn a_malformed_timed_cursor_is_refused_before_the_storage_is_read() {
        for text in [
            "file-1",
            "a",
            "a0000000000002710",
            "a000000000000271-1",
            "b0000000000002710file-1",
            "a000000000000271Afile-1",
        ] {
            let cursor = Cursor::new(text).unwrap();
            for (op, args) in [
                ("context.list", ""),
                ("run.list", r#""since_ms":1,"#),
                ("message.inbox", r#""agent_id":"agt_1","#),
            ] {
                let request = request(op, args, Some(&cursor));
                assert_invalid(list_page_at(&Unread, owner(), &request, NOW).await, text);
            }
        }
    }

    #[tokio::test]
    async fn timed_next_cursor_over_wire_limit_is_refused() {
        // By the sort `id` a storage token holds its identity inline as two
        // characters a byte: 221 bytes seal to 511 and 222 to 513.
        let fits = "b".repeat(221);
        let over = "c".repeat(222);
        let (storage, _root) = sqlite(vec![
            run("a", None),
            run(&fits, None),
            run(&over, None),
            run("d", None),
        ])
        .await;
        let args = r#""since_ms":1000,"#;
        let first = page(&storage, "run.list", args, None, NOW).await.unwrap();
        let second = page(&storage, "run.list", args, first.next_cursor.as_ref(), NOW)
            .await
            .unwrap();
        let cursor = second.next_cursor.unwrap();
        assert_eq!(cursor.as_str().len(), 511);

        let error = page(&storage, "run.list", args, Some(&cursor), NOW)
            .await
            .expect_err("no page, so no rows");
        assert_eq!(
            (error.code, error.execution),
            (ErrorCode::InvalidArguments, Execution::NotExecuted)
        );
        assert_eq!(
            error.message.as_str(),
            "the next cursor would exceed 512 bytes"
        );
        // A walker restarts only on the invalid cursor, so this ends the walk.
        assert!(!is_invalid_cursor(&error));

        // The storage's own cursor is within its limit: untimed, the walk ends.
        let (ids, _) = rest(&storage, "run.list", "", None, NOW).await;
        assert_eq!(ids, ["a", fits.as_str(), over.as_str(), "d"]);
    }
}
