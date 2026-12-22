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
//! - [`store_error`]: how a port error is worded on the wire (R51);
//! - [`get_versioned`], [`update_entity`], [`ack_attention`]: `revision` and
//!   `expected_revision` (R48);
//! - [`list_page`]: the cursor-paged lists (R49).
//!
//! A dispatcher reaches storage through [`dispatch_change`], [`dispatch_get`]
//! and [`dispatch_list`], which ask the authorization matrix
//! ([`super::authorization`], T18) first. The functions they wrap take their
//! caller as already authorized.
//!
//! What activation (plan T24) still has to do is in the receipt of the task that
//! built this: decode a [`RequestFrame3`], build the principal and the lease scope
//! from the authenticated connection, call those entries, and choose the clock.

use super::authorization::{Authority, Subject, authorize};
use std::future::Future;
use std::time::{Duration, Instant};

use orch_core::store::attention::Attention;
use orch_core::store::request_keys::{KeyCheck, RequestScope};
use orch_core::store::{
    self, Caller, Entity, EntityKind, Filter, Lane, PageRequest, Record, Storage, StoreError,
    UnitOfWork, WriteWork,
};
use orch_domain::DomainError;
use orch_infra::sqlite::{SqliteStorage, WriteOutcome};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;
use orch_proto::v3::page::{Cursor, Page, Sort, invalid_cursor_error};
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::response::OkFrame3;
use orch_proto::v3::revision::{Revision, Versioned};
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
/// are the same body. `expected_revision` is an argument, so a repeat that
/// changes it is a different body. The key, the paging fields and the request id
/// are not.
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
    let mut body = Map::new();
    body.insert("op".into(), Value::from(frame.req.name()));
    body.insert("args".into(), args);
    let digest = Sha256::digest(canonical_json(&Value::Object(body)).as_bytes());
    Ok(digest.iter().map(|b| format!("{b:02x}")).collect())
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

fn display_entity_id(id: &str) -> String {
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

fn store_error_with_execution(error: &StoreError, execution: Execution) -> ErrorBody {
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

fn read_error(error: &StoreError) -> ErrorBody {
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

/// An entity with the `revision` of its row (R48).
pub fn versioned(record: &Record) -> Result<Versioned<Value>, ErrorBody> {
    Ok(Versioned {
        entity: entity_value(&record.entity)?,
        revision: wire_revision(record.revision)?,
    })
}

/// One entity as a read returns it, or `None`.
pub async fn get_versioned<S: Storage + ?Sized>(
    storage: &S,
    caller: Caller,
    kind: EntityKind,
    id: &str,
) -> Result<Option<Versioned<Value>>, ErrorBody> {
    let snapshot = storage.read(caller).await.map_err(|e| read_error(&e))?;
    let record = snapshot.get(kind, id).await.map_err(|e| read_error(&e))?;
    record.as_ref().map(versioned).transpose()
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
        let bad = |_| {
            ErrorBody::new(
                ErrorCode::General,
                "stored result is not JSON",
                Execution::Completed,
            )
        };
        Ok(match self {
            Executed::Applied(text) => OkFrame3::applied(
                request.id,
                RawValue::from_string(text).map_err(bad)?,
                commit_seq,
            ),
            Executed::Replayed(Some(text)) => OkFrame3::replay(
                request.id,
                RawValue::from_string(text).map_err(bad)?,
                commit_seq,
            ),
            Executed::Replayed(None) => OkFrame3::replay_without_result(request.id, commit_seq),
        })
    }
}

enum Outcome {
    Applied(String),
    Replayed(Option<String>),
    Conflict,
}

/// Run one change of a mutate or destructive operation.
///
/// In this order (R134): `authorize` first, so that a principal that is refused
/// gets no stored result and the storage is not touched; then, in one unit of
/// work, the key's lookup, the change and the key's storage. A key that is
/// already stored with the same request hash is a replay and makes no change, and
/// a replay never fails with `stale_revision`; with another hash it is `conflict`
/// (R46). A change that fails stores no key. A request whose key does not apply
/// to its operation runs as if it had none.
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
    let attempt = write.attempt(work).await.map_err(|error| {
        // These bare errors can leave the retained API without a receipt only
        // during availability/admission checks. A lost receipt uses a different
        // error and cannot establish nonexecution.
        let execution = match &error {
            StoreError::Backend(orch_core::Error::Domain(DomainError::Other(token)))
                if matches!(token.as_str(), "storage_unavailable" | "overloaded") =>
            {
                Execution::NotExecuted
            }
            _ => Execution::Unknown,
        };
        store_error_with_execution(&error, execution)
    })?;
    attempt.result.map_err(|error| {
        let execution = match attempt.outcome {
            WriteOutcome::NotStarted | WriteOutcome::RolledBack => Execution::NotExecuted,
            WriteOutcome::Unknown => Execution::Unknown,
            WriteOutcome::Committed => Execution::Completed,
        };
        store_error_with_execution(&error, execution)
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
            storage
                .write(caller, Lane::Entities, work)
                .await
                .map_err(|e| store_error(&e))
        },
        caller,
        authorize,
        request,
        now_ms,
        change,
    )
    .await
}

async fn execute_change_with<F>(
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
    let keyed = match request.effective_key() {
        None => None,
        Some(key) => {
            let scope = RequestScope::of(&caller, key.as_str()).map_err(|e| store_error(&e))?;
            Some((scope, request.req.name().to_owned(), request_hash(request)?))
        }
    };
    let (reply, outcome) = tokio::sync::oneshot::channel();
    write(
        caller,
        Box::new(move |unit| {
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
        Outcome::Conflict => Err(ErrorBody::new(
            ErrorCode::Conflict,
            "this request key was used with a different request",
            Execution::NotExecuted,
        )),
    }
}

// -- paged lists -----------------------------------------------------------

fn refuse(message: &str) -> ErrorBody {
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

/// The port's filter for a list request, or why it cannot page yet.
///
/// `run.list`'s `since_ms` and `message.list`'s `agent_id` (sent *or* received)
/// have no port filter, so a paged request that names one is refused rather than
/// answered with rows that the filter would have dropped after the page was cut.
fn filter_for(req: &Request) -> Result<Filter, ErrorBody> {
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
        Request::ContextList(_) => Filter::Context,
        Request::RunList(a) => {
            if a.since_ms.is_some() {
                return Err(refuse("run.list cannot combine since_ms with a page"));
            }
            Filter::Runs {
                task: a.task_id.as_ref().map(|t| t.as_str().to_owned()),
                agent: a.agent_id.as_ref().map(|t| t.as_str().to_owned()),
            }
        }
        Request::MessageList(a) => {
            if a.agent_id.is_some() {
                return Err(refuse("message.list cannot combine agent_id with a page"));
            }
            Filter::Messages { recipient: None }
        }
        _ => return Err(refuse("this operation is not a paged list")),
    })
}

/// One page of a list (R49), from one committed snapshot: the rows with their
/// revisions, a cursor while more remain, and the count when it was asked for. A
/// cursor of another filter or sort, or one the adapter no longer holds, is the
/// refusal a walker restarts on ([`orch_proto::v3::page::is_invalid_cursor`]).
pub async fn list_page<S: Storage + ?Sized>(
    storage: &S,
    caller: Caller,
    request: &RequestFrame3,
) -> Result<Page<Versioned<Value>>, ErrorBody> {
    let filter = filter_for(&request.req)?;
    let args = request.page.clone().unwrap_or_default();
    let cursor = match &args.cursor {
        None => None,
        Some(c) => Some(store::Cursor::new(c.as_str().to_owned()).map_err(|e| store_error(&e))?),
    };
    let page = PageRequest {
        limit: args.limit as usize,
        cursor,
        sort: port_sort(args.sort),
        with_count: args.with_count,
    };
    let snapshot = storage.read(caller).await.map_err(|e| read_error(&e))?;
    let found = snapshot
        .list(&filter, &page)
        .await
        .map_err(|e| read_error(&e))?;
    let items = found
        .items
        .iter()
        .map(versioned)
        .collect::<Result<Vec<_>, _>>()?;
    let next_cursor = found
        .next_cursor
        .map(|c| {
            Cursor::new(c.as_str().to_owned())
                .ok_or_else(|| refuse("the adapter issued a cursor over 512 bytes"))
        })
        .transpose()?;
    Ok(Page {
        items,
        next_cursor,
        total: found.total,
    })
}

// -- dispatch --------------------------------------------------------------

fn permit(authority: &Authority<'_>, request: &RequestFrame3) -> Result<(), ErrorBody> {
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

/// [`get_versioned`] behind the authorization matrix. The entity is the one the
/// authorized request names, so the two cannot differ.
pub async fn dispatch_get<S: Storage + ?Sized>(
    storage: &S,
    authority: &Authority<'_>,
    request: &RequestFrame3,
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
    get_versioned(storage, authority.caller.clone(), kind, id).await
}
