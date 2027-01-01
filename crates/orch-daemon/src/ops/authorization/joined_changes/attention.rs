//! Inactive owner acknowledgement of a project attention record.

use std::future::Future;

use orch_core::store::request_keys::RequestScope;
use orch_core::store::{Caller, UnitOfWork, WriteWork};
use orch_engine::NativeReadError;
use orch_infra::sqlite::WriteAttempt;
use orch_proto::error::ErrorBody;
use orch_proto::v3::attention::{ACK_OP, AttentionAckArgs, AttentionAckFrame, AttentionGetArgs};
use orch_proto::v3::revision::Revision;

use super::{
    Authenticated, OpContext, Served, Subject, controls, diagnosed, enter, reported, settled_write,
};
use crate::ops::attention::{encode_item, not_found, unreportable};
use crate::ops::authorization::DaemonOperation;
use crate::ops::protocol3::{
    Executed, ack_attention, execute_scoped_change, hash_body, store_error,
};
use crate::ops::task_changes::EditError;

#[cfg(test)]
mod tests;

pub(in crate::ops::authorization) async fn acknowledge<F>(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    frame: AttentionAckFrame,
    write: impl FnOnce(Caller, WriteWork) -> F,
) -> Result<Executed, ErrorBody>
where
    F: Future<Output = Result<WriteAttempt, NativeReadError>>,
{
    let caller = enter(
        served,
        connection,
        authenticated,
        Subject::Daemon(DaemonOperation::AckAttention),
        |authority| authority.caller.clone(),
    )?;
    let keyed = if let Some(key) = frame.key {
        let scope = RequestScope::of(&caller, key.as_str()).map_err(|error| store_error(&error))?;
        let args = serde_json::to_value(frame.args).map_err(|_| unreportable())?;
        Some((scope, ACK_OP.to_owned(), hash_body(ACK_OP, args)))
    } else {
        None
    };

    let now_ms = served.now_ms;
    let (refused, mut detail) = tokio::sync::oneshot::channel();
    let work = execute_scoped_change(
        |caller, work| settled_write(write, caller, work),
        caller,
        keyed,
        now_ms,
        None,
        move |unit| reported(apply(unit, frame.args, now_ms), refused),
    );
    let outcome = controls::settle_with_hint(ACK_OP, &connection.cancelled, work).await;
    diagnosed(outcome, detail.try_recv().ok())
}

fn apply(
    unit: &mut dyn UnitOfWork,
    args: AttentionAckArgs,
    now_ms: i64,
) -> Result<String, EditError> {
    let id = args.id.get();
    let current = unit.get_attention(id)?.ok_or_else(not_found)?;
    let expected = args
        .expected_revision
        .or_else(|| Revision::new(current.revision.get()))
        .ok_or_else(unreportable)?;
    let at = now_ms
        .max(current.opened_at)
        .max(current.acknowledgement.as_ref().map_or(0, |ack| ack.at))
        .max(
            current
                .resolution
                .as_ref()
                .map_or(0, |resolution| resolution.at),
        );
    let row = ack_attention(unit, id, Some(expected), at)?;
    let body = encode_item(
        row,
        &unit.caller().project,
        AttentionGetArgs { id: args.id },
    )?;
    String::from_utf8(body).map_err(|_| unreportable().into())
}
