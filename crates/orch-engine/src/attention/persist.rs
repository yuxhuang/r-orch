//! The disk-floor and dispatch-off decisions applied to the stored queue (R82,
//! R83).
//!
//! Inactive: nothing calls them. The caller owns authorization, the probe, the
//! eligibility rule, the clock and the next evaluation.
//!
//! Each call reads the open item and writes it in one transaction, so it acts on
//! the revision that is there when it writes, not when it was asked. Its
//! `observed_at` is when the caller took the observation, in UTC milliseconds.
//! Storage refuses to resolve an item that was opened or acknowledged after
//! that, and this module passes the refusal on without adjusting the time: the
//! row stays as it is, and a later observation resolves it (#206).

use orch_core::store::attention::{
    Attention, AttentionFacts, AttentionFilter, DiskSubject, MAX_ATTENTION_PAGE,
};
use orch_core::store::{Caller, Lane, Principal, Result, Storage, StorageExt, UnitOfWork};

use super::{AttentionStep, WaitingWork, dispatch_off_step};
use crate::disk_floor::{FilesystemSpace, disk_floor_step};

/// Evaluate one disk subject against the daemon-wide queue.
///
/// Returns the row this call opened or resolved.
pub async fn disk_floor(
    storage: &dyn Storage,
    principal: Principal,
    subject: DiskSubject,
    space: FilesystemSpace,
    observed_at: i64,
) -> Result<Option<Attention>> {
    let daemon = Caller {
        project: String::new(),
        principal,
    };
    let wanted = subject.clone();
    apply(
        storage,
        daemon,
        observed_at,
        move |facts| matches!(facts, AttentionFacts::DiskFloor { subject, .. } if *subject == wanted),
        move |item_open| disk_floor_step(&subject, space, item_open),
    )
    .await
}

/// Evaluate dispatch-off-with-work for the caller's project.
///
/// Returns the row this call opened or resolved.
pub async fn dispatch_off(
    storage: &dyn Storage,
    caller: Caller,
    dispatch_enabled: bool,
    waiting: Option<WaitingWork>,
    observed_at: i64,
) -> Result<Option<Attention>> {
    apply(
        storage,
        caller,
        observed_at,
        |facts| matches!(facts, AttentionFacts::DispatchOffWithWork { .. }),
        move |item_open| dispatch_off_step(dispatch_enabled, waiting, item_open, observed_at),
    )
    .await
}

async fn apply(
    storage: &dyn Storage,
    caller: Caller,
    at: i64,
    is_subject: impl Fn(&AttentionFacts) -> bool + Send + 'static,
    step: impl FnOnce(bool) -> AttentionStep + Send + 'static,
) -> Result<Option<Attention>> {
    storage
        .transaction(caller, Lane::Maintenance, move |unit| {
            let open = find_open(unit, is_subject)?;
            match (step(open.is_some()), open) {
                (AttentionStep::Open(facts), _) => unit.open_attention(&facts, at).map(Some),
                (AttentionStep::Resolve(reason), Some(row)) => unit
                    .resolve_attention(row.id, row.revision, reason, at)
                    .map(Some),
                _ => Ok(None),
            }
        })
        .await
}

/// The open item of one subject. Stranded leases share the project queue, so it
/// may be past the first page.
fn find_open(
    unit: &dyn UnitOfWork,
    is_subject: impl Fn(&AttentionFacts) -> bool,
) -> Result<Option<Attention>> {
    let mut after = None;
    loop {
        let page =
            unit.attention_page(AttentionFilter::Open, after.as_ref(), MAX_ATTENTION_PAGE)?;
        if let Some(row) = page.items.into_iter().find(|row| is_subject(&row.facts)) {
            return Ok(Some(row));
        }
        if page.next.is_none() {
            return Ok(None);
        }
        after = page.next;
    }
}
