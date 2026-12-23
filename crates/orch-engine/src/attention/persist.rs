//! The disk-floor and dispatch-off decisions applied to the stored queue (R82,
//! R83).
//!
//! Inactive: nothing calls them. The caller owns authorization, the probe, the
//! eligibility rule, the clock and the next evaluation.
//!
//! An evaluation is a sighting, then the observation of the condition, then the
//! write, in that order. The sighting is the subject's newest item, read from a
//! snapshot, and the write is judged against it, not against whatever is there
//! by then:
//!
//! - a resolution names the sighted id and revision, so storage refuses it if
//!   that item has since been resolved, replaced or acknowledged;
//! - an open is refused if another item of the subject has opened and closed
//!   since. Ids tell that, whatever the clock did.
//!
//! A refusal writes nothing; the next evaluation sights again. An observation
//! whose sighting found no open item cannot be told from a current one if
//! nothing was stored in between, for example when a later observation found
//! the condition gone.
//!
//! `observed_at` is when the caller took the observation, in UTC milliseconds.
//! Storage also refuses to resolve an item that was opened or acknowledged after
//! that, and this module passes the refusal on without adjusting the time: the
//! row stays as it is, and a later observation resolves it (#206).

use orch_core::store::attention::{
    Attention, AttentionFacts, AttentionFilter, DiskSubject, MAX_ATTENTION_PAGE,
};
use orch_core::store::{Caller, Lane, Principal, Result, Storage, StorageExt, StoreError};

use super::{AttentionStep, WaitingWork, dispatch_off_step};
use crate::disk_floor::{FilesystemSpace, disk_floor_step};

/// What one disk evaluation saw stored before it probed the filesystem.
pub struct DiskSighting {
    principal: Principal,
    subject: DiskSubject,
    newest: Option<Attention>,
}

/// What one dispatch evaluation saw stored before it looked at dispatch.
pub struct DispatchSighting {
    caller: Caller,
    newest: Option<Attention>,
}

/// Sight one disk subject in the daemon-wide queue.
pub async fn sight_disk_floor(
    storage: &dyn Storage,
    principal: Principal,
    subject: DiskSubject,
) -> Result<DiskSighting> {
    let newest = sight(storage, daemon(principal.clone()), of_disk(subject.clone())).await?;
    Ok(DiskSighting {
        principal,
        subject,
        newest,
    })
}

/// Sight dispatch-off-with-work for the caller's project.
pub async fn sight_dispatch_off(storage: &dyn Storage, caller: Caller) -> Result<DispatchSighting> {
    let newest = sight(storage, caller.clone(), of_dispatch).await?;
    Ok(DispatchSighting { caller, newest })
}

/// Evaluate the sighted disk subject.
///
/// Returns the row this call opened or resolved.
pub async fn disk_floor(
    storage: &dyn Storage,
    seen: DiskSighting,
    space: FilesystemSpace,
    observed_at: i64,
) -> Result<Option<Attention>> {
    let DiskSighting {
        principal,
        subject,
        newest,
    } = seen;
    let step = disk_floor_step(&subject, space, is_open(newest.as_ref()));
    let is_subject = of_disk(subject);
    apply(
        storage,
        daemon(principal),
        newest,
        is_subject,
        step,
        observed_at,
    )
    .await
}

/// Evaluate dispatch-off-with-work for the sighted project.
///
/// Returns the row this call opened or resolved.
pub async fn dispatch_off(
    storage: &dyn Storage,
    seen: DispatchSighting,
    dispatch_enabled: bool,
    waiting: Option<WaitingWork>,
    observed_at: i64,
) -> Result<Option<Attention>> {
    let DispatchSighting { caller, newest } = seen;
    let item_open = is_open(newest.as_ref());
    let step = dispatch_off_step(dispatch_enabled, waiting, item_open, observed_at);
    apply(storage, caller, newest, of_dispatch, step, observed_at).await
}

fn daemon(principal: Principal) -> Caller {
    Caller {
        project: String::new(),
        principal,
    }
}

fn of_disk(wanted: DiskSubject) -> impl Fn(&AttentionFacts) -> bool + Send + 'static {
    move |facts| matches!(facts, AttentionFacts::DiskFloor { subject, .. } if *subject == wanted)
}

fn of_dispatch(facts: &AttentionFacts) -> bool {
    matches!(facts, AttentionFacts::DispatchOffWithWork { .. })
}

fn is_open(item: Option<&Attention>) -> bool {
    item.is_some_and(|row| row.resolution.is_none())
}

/// The newest item of one subject, open or resolved, in one snapshot.
async fn sight(
    storage: &dyn Storage,
    caller: Caller,
    is_subject: impl Fn(&AttentionFacts) -> bool,
) -> Result<Option<Attention>> {
    let snapshot = storage.read(caller).await?;
    let (mut newest, mut after) = (None, None);
    loop {
        let page = snapshot
            .read_attention_page(AttentionFilter::All, after.as_ref(), MAX_ATTENTION_PAGE)
            .await?;
        // Pages ascend by id, so the last match is the newest.
        newest = page
            .items
            .into_iter()
            .rfind(|row| is_subject(&row.facts))
            .or(newest);
        if page.next.is_none() {
            return Ok(newest);
        }
        after = page.next;
    }
}

async fn apply(
    storage: &dyn Storage,
    caller: Caller,
    seen: Option<Attention>,
    is_subject: impl Fn(&AttentionFacts) -> bool + Send + 'static,
    step: AttentionStep,
    at: i64,
) -> Result<Option<Attention>> {
    if step == AttentionStep::Retain {
        return Ok(None);
    }
    storage
        .transaction(caller, Lane::Maintenance, move |unit| match step {
            AttentionStep::Open(facts) => {
                let (mut newest, mut after) = (None, None);
                loop {
                    let page = unit.attention_page(
                        AttentionFilter::All,
                        after.as_ref(),
                        MAX_ATTENTION_PAGE,
                    )?;
                    newest = page
                        .items
                        .into_iter()
                        .rfind(|row| is_subject(&row.facts))
                        .or(newest);
                    if page.next.is_none() {
                        break;
                    }
                    after = page.next;
                }
                // By id only: acknowledging a resolved item is not news.
                if newest.as_ref().map(|row| row.id) == seen.map(|row| row.id) {
                    unit.open_attention(&facts, at).map(Some)
                } else if is_open(newest.as_ref()) {
                    // Another evaluation of this condition got there first.
                    Ok(None)
                } else {
                    Err(StoreError::InvalidAttention(
                        "observation is out of date".into(),
                    ))
                }
            }
            AttentionStep::Resolve(reason) => seen
                .map(|row| unit.resolve_attention(row.id, row.revision, reason, at))
                .transpose(),
            AttentionStep::Retain => Ok(None),
        })
        .await
}
