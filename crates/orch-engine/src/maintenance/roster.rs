//! The lease-expiry roster (OD-1): the leases one pass nominates, all from one
//! read snapshot. Capture only reads, so a refused or failed one leaves the
//! job's stored due time as it was.

use orch_core::store::leases::{Lease, MAX_EXPIRY_ROSTER, MAX_LEASE_PAGE};
use orch_core::store::{Caller, Storage, StoreError};

/// Why a pass has no roster. Either way the pass is incomplete.
#[derive(Debug, thiserror::Error)]
pub enum RosterError {
    /// The project holds more than [`MAX_EXPIRY_ROSTER`] leases. Expiry stalls
    /// for as long as it does.
    #[error("expiry roster over cap")]
    OverCap,
    /// The snapshot could not be opened or read, or the backend does not page
    /// leases.
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// Every lease of the caller's project in task order, or an error and no part of
/// them. The snapshot handle is dropped before this returns. Leases that are not
/// yet due are included: each member's deadline is judged when its turn comes.
pub async fn capture(storage: &dyn Storage, caller: Caller) -> Result<Vec<Lease>, RosterError> {
    let snapshot = storage.read(caller).await?;
    let mut roster: Vec<Lease> = Vec::new();
    loop {
        let after = roster.last().map(|lease| lease.task.as_str());
        let page = snapshot.read_lease_page(after, MAX_LEASE_PAGE).await?;
        // A roster of exactly the cap ends on a full page, so one more read
        // tells its end from overflow.
        if page.len() > MAX_EXPIRY_ROSTER - roster.len() {
            let refused = RosterError::OverCap;
            tracing::warn!("{refused}");
            return Err(refused);
        }
        let last = page.len() < MAX_LEASE_PAGE;
        roster.extend(page);
        if last {
            return Ok(roster);
        }
    }
}
