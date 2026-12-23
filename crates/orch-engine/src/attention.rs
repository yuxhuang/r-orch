//! Attention decisions over caller-supplied observations (R82).
//!
//! Inactive: nothing calls them. No probe, timer, clock read or attention write.

use orch_core::store::attention::{AttentionFacts, ResolutionReason};

/// What the caller owes one attention item, given whether it is open now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttentionStep {
    /// Open an item with these facts.
    Open(AttentionFacts),
    /// Leave the item as it is, open or absent.
    Retain,
    /// Resolve the open item.
    Resolve(ResolutionReason),
}
