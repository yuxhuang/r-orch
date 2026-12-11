//! Durable, storage-private identity of a logical outbound message.
//! See docs/specs/2026-12-10-outbound-rejection-identity.md for the version-1 commitment.

/// Identity evidence is independent of delivery state. Match alone cannot prove
/// a particular acknowledgement or terminal transition committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboundIdentityMatch {
    /// No message exists in this project.
    Missing,
    /// A durable original commitment matches all logical input fields.
    Match,
    /// A durable original commitment exists for different logical inputs.
    Conflict,
    /// A message exists without authoritative original provenance. Refuse retry
    /// unchanged, even when its visible text happens to match the request.
    LegacyAmbiguous,
}
