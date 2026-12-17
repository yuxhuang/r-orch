//! Protocol 3 on the daemon's side, **inactive** (spec R45 to R51, R134; plan T17).
//!
//! Nothing here is reachable from a session yet: the daemon decodes
//! [`orch_proto::frame::RequestFrame`] and runs on the 1.0 file engine, and this
//! module is not called by [`ServiceHandler`](super::ServiceHandler). It is the
//! part of the protocol-3 dispatcher that needs only the storage port, and it is
//! tested against the port's reference implementation:
//!
//! - [`request_hash`] and [`canonical_json`]: what a request key is bound to;
//! - [`execute_change`]: authorize, look the key up, run the change and store the
//!   key in one unit of work, and replay a stored result (R45 to R47, R134);
//! - [`store_error`]: how a port error is worded on the wire (R51);
//! - [`get_versioned`], [`update_entity`], [`ack_attention`]: `revision` and
//!   `expected_revision` (R48);
//! - [`list_page`]: the cursor-paged lists (R49).
//!
//! What activation (plan T24) still has to do is in the receipt of the task that
//! built this: decode a [`RequestFrame3`], build the principal and the lease scope
//! from the authenticated connection, call the authorization matrix (T18) before
//! [`execute_change`], and choose the clock.

use orch_core::store::attention::Attention;
use orch_core::store::request_keys::{KeyCheck, RequestScope};
use orch_core::store::{
    self, Caller, Entity, EntityKind, Filter, Lane, PageRequest, Record, Storage, StorageExt,
    StoreError, UnitOfWork,
};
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

/// The leading word of a backend failure that the storage adapters spell as a
/// fixed token, or `None`. `storage_unavailable` may continue after a colon with
/// the connection and the cause (spec "Protocol 3 and errors").
fn backend_token(message: &str) -> Option<&'static str> {
    const TOKENS: [&str; 4] = [
        "storage_unavailable",
        "snapshot_expired",
        "overloaded",
        "quota_exceeded",
    ];
    let head = message.split([':', ' ']).next().unwrap_or("");
    TOKENS.into_iter().find(|token| *token == head)
}

/// How an error of the storage port is worded on the wire (spec R51).
///
/// The port carries the writer and reader failures as `Backend` errors whose text
/// starts with a fixed token (`orch-infra`'s `sqlite::storage`: `backend("snapshot_expired")`,
/// `overloaded`, `storage_unavailable: …`); they are told apart by that token,
/// which is the representation plan "Reader snapshots on SQLite", step 4, leaves
/// to this contract. A failure the port does not name is `Execution::Unknown`:
/// the daemon never implies a rollback it cannot prove.
///
/// `InvalidCursor` is `invalid_arguments` with the one message a walker restarts
/// on (R49); protocol 3 adds no fifth code for it.
pub fn store_error(error: &StoreError) -> ErrorBody {
    use ErrorCode::{Conflict, General, InvalidArguments};
    let not_executed = Execution::NotExecuted;
    match error {
        StoreError::StaleRevision {
            kind,
            id,
            expected,
            actual,
        } => ErrorBody::new(
            ErrorCode::StaleRevision,
            &format!(
                "stale revision for {} {id}: expected revision {}, stored revision {}",
                kind_name(*kind),
                expected.get(),
                stored(*actual)
            ),
            not_executed,
        ),
        StoreError::StaleAttentionRevision {
            id,
            expected,
            actual,
        } => ErrorBody::new(
            ErrorCode::StaleRevision,
            &format!(
                "stale revision for attention {id}: expected revision {}, stored revision {}",
                expected.get(),
                stored(*actual)
            ),
            not_executed,
        ),
        StoreError::InvalidCursor => invalid_cursor_error(),
        StoreError::AlreadyExists { .. } | StoreError::IdAlias { .. } | StoreError::StaleEpoch => {
            ErrorBody::new(Conflict, &error.to_string(), not_executed)
        }
        StoreError::InvalidPage(_)
        | StoreError::InvalidFinish(_)
        | StoreError::InvalidEvents(_)
        | StoreError::InvalidIntent(_)
        | StoreError::InvalidRetry(_)
        | StoreError::InvalidRequestKey(_)
        | StoreError::InvalidAttention(_)
        | StoreError::Unrepresentable => {
            ErrorBody::new(InvalidArguments, &error.to_string(), not_executed)
        }
        StoreError::CounterExhausted => ErrorBody::new(General, &error.to_string(), not_executed),
        // `orch_core::Error::other` is `DomainError::Other`, which is how the adapters
        // spell their fixed tokens, so only the other domain errors keep their own mapping.
        StoreError::Backend(orch_core::Error::Domain(domain))
            if !matches!(domain, orch_domain::DomainError::Other(_)) =>
        {
            ErrorBody::from_domain(domain, Execution::Unknown)
        }
        StoreError::Backend(backend) => {
            let text = backend.to_string();
            let code = match backend_token(&text) {
                Some("storage_unavailable") => ErrorCode::StorageUnavailable,
                Some("snapshot_expired") => ErrorCode::SnapshotExpired,
                Some("quota_exceeded") => ErrorCode::QuotaExceeded,
                Some("overloaded") => ErrorCode::Overloaded,
                _ => return ErrorBody::new(General, &text, Execution::Unknown),
            };
            let body = ErrorBody::new(code, &text, not_executed);
            match code {
                ErrorCode::StorageUnavailable => body.with_hint("restart the daemon"),
                ErrorCode::SnapshotExpired => {
                    body.with_hint("run the read again on a new snapshot")
                }
                _ => body,
            }
        }
    }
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
    let snapshot = storage.read(caller).await.map_err(|e| store_error(&e))?;
    let record = snapshot.get(kind, id).await.map_err(|e| store_error(&e))?;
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
                    format!(
                        "{} {} does not exist",
                        kind_name(entity.kind()),
                        entity.id()
                    ),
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
            .ok_or_else(|| {
                StoreError::InvalidAttention(format!("attention {id} does not exist"))
            })?,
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
/// never the request's.
pub async fn execute_change<S: Storage + ?Sized>(
    storage: &S,
    caller: Caller,
    authorize: impl FnOnce(&Caller) -> Result<(), ErrorBody>,
    request: &RequestFrame3,
    now_ms: i64,
    change: impl FnOnce(&mut dyn UnitOfWork) -> store::Result<String> + Send + 'static,
) -> Result<Executed, ErrorBody> {
    authorize(&caller)?;
    let keyed = match request.effective_key() {
        None => None,
        Some(key) => {
            let scope = RequestScope::of(&caller, key.as_str()).map_err(|e| store_error(&e))?;
            Some((scope, request.req.name().to_owned(), request_hash(request)?))
        }
    };
    let outcome = storage
        .transaction(caller, Lane::Entities, move |unit| {
            let Some((scope, op, hash)) = keyed else {
                return change(unit).map(Outcome::Applied);
            };
            match unit.check_request_key(&scope, &op, &hash, now_ms)? {
                KeyCheck::New => {
                    let result = change(unit)?;
                    unit.store_request_key(&scope, &op, &hash, &result, now_ms)?;
                    Ok(Outcome::Applied(result))
                }
                KeyCheck::Replay(result) => Ok(Outcome::Replayed(Some(result))),
                KeyCheck::ReplayWithoutResult => Ok(Outcome::Replayed(None)),
                KeyCheck::Mismatch => Ok(Outcome::Conflict),
            }
        })
        .await
        .map_err(|e| store_error(&e))?;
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
    let snapshot = storage.read(caller).await.map_err(|e| store_error(&e))?;
    let found = snapshot
        .list(&filter, &page)
        .await
        .map_err(|e| store_error(&e))?;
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
