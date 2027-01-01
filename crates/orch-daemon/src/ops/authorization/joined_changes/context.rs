//! Inactive context writes. Resolve revisions against the stored row, even if
//! expiry has hidden it from context reads.

use std::future::Future;

use orch_core::clock::iso_from_epoch_ms;
use orch_core::storage::ContextEntry;
use orch_core::store::{
    self, Caller, Entity, EntityKind, Record, StoreError, UnitOfWork, WriteWork,
};
use orch_domain::DomainError;
use orch_engine::NativeReadError;
use orch_infra::sqlite::WriteAttempt;
use orch_infra::storage::{context::MAX_TTL_MS, paths::sanitize_id};
use orch_proto::error::ErrorBody;
use orch_proto::ops::{Request, args::ContextSetArgs};
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::revision::Revision;

use super::{AdmittedChange, Authenticated, OpContext, Served, controls, settled_write};
use crate::ops::protocol3::{Executed, change_key, execute_scoped_change, refuse, versioned};

type ContextChange = Box<dyn FnOnce(&mut dyn UnitOfWork) -> store::Result<String> + Send>;

pub(in crate::ops::authorization) async fn change_context<F>(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    request: &RequestFrame3,
    write: impl FnOnce(Caller, WriteWork) -> F,
) -> Result<Executed, ErrorBody>
where
    F: Future<Output = Result<WriteAttempt, NativeReadError>>,
{
    let admitted = AdmittedChange::admit(served, connection, authenticated, request)?;
    let now_ms = admitted.now_ms;
    let expected = admitted.request.expected_revision;
    let operation = admitted.request.req.name();
    let change: ContextChange = match &admitted.request.req {
        Request::ContextSet(args) => {
            let args = args.clone();
            Box::new(move |unit| set(unit, args, expected, now_ms))
        }
        Request::ContextDelete(args) => {
            let key = args.key.clone();
            Box::new(move |unit| delete(unit, &key, expected))
        }
        _ => return Err(refuse("this operation does not change context")),
    };
    let keyed = change_key(&admitted.caller, &admitted.request)?;
    let bound_lease = authenticated.and_then(|record| record.lease.clone());
    let write = execute_scoped_change(
        |caller, work| settled_write(write, caller, work),
        admitted.caller,
        keyed,
        now_ms,
        bound_lease,
        change,
    );
    controls::settle_with_hint(operation, &admitted.cancelled, write).await
}

fn invalid_argument(message: &str) -> StoreError {
    StoreError::Backend(orch_core::Error::Domain(DomainError::InvalidArguments(
        message.into(),
    )))
}

fn current(
    unit: &dyn UnitOfWork,
    key: &str,
    expected: Option<Revision>,
) -> store::Result<Option<Record>> {
    sanitize_id(key).map_err(|_| invalid_argument("invalid context key"))?;
    let row = unit.get(EntityKind::Context, key)?;
    if let Some(expected) = expected {
        let actual = row.as_ref().map(|row| row.revision);
        if actual.map(store::Revision::get) != Some(expected.get()) {
            // Both revision types encode a positive u64.
            let expected = serde_json::from_value(expected.get().into())
                .map_err(|_| invalid_argument("invalid expected revision"))?;
            return Err(StoreError::StaleRevision {
                kind: EntityKind::Context,
                id: key.into(),
                expected,
                actual,
            });
        }
    }
    Ok(row)
}

fn set(
    unit: &mut dyn UnitOfWork,
    args: ContextSetArgs,
    expected: Option<Revision>,
    now_ms: i64,
) -> store::Result<String> {
    let expires_at = match args.ttl_ms {
        None => None,
        Some(ttl) if (1..=MAX_TTL_MS).contains(&ttl) => Some(iso_from_epoch_ms(
            now_ms
                .checked_add(ttl as i64)
                .ok_or_else(|| invalid_argument("context expiry is out of range"))?,
        )),
        Some(_) => return Err(invalid_argument("TTL must be between 1ms and 2592000000ms")),
    };
    let old = current(unit, &args.key, expected)?;
    let now = iso_from_epoch_ms(now_ms);
    let mut entry = ContextEntry {
        key: args.key.into_inner(),
        value: args.value.into_inner(),
        created_at: now.clone(),
        updated_at: now,
        ttl_ms: args.ttl_ms,
        expires_at,
    };
    let record = if let Some(Record {
        entity: Entity::Context(old),
        revision,
        ..
    }) = old
    {
        // Updating even a hidden row preserves creation time and storage provenance.
        entry.created_at = old.created_at;
        unit.update(Entity::Context(entry), revision)?
    } else {
        unit.create(Entity::Context(entry))?
    };
    let encoding_failed = || {
        StoreError::Backend(orch_core::Error::Domain(DomainError::Other(
            "could not encode context reply".into(),
        )))
    };
    let result = versioned(&record, &unit.caller().principal).map_err(|_| encoding_failed())?;
    serde_json::to_string(&result).map_err(|_| encoding_failed())
}

fn delete(
    unit: &mut dyn UnitOfWork,
    key: &str,
    expected: Option<Revision>,
) -> store::Result<String> {
    if let Some(row) = current(unit, key, expected)? {
        unit.delete(EntityKind::Context, key, row.revision)?;
    }
    Ok("null".into())
}
