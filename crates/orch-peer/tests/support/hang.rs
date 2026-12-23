// Only stops a hung test: every wait under this limit ends at its event, however busy the host is.
pub(crate) const HANG_LIMIT: std::time::Duration = std::time::Duration::from_secs(60);
// An expected close must beat the product's 15 s silent-peer drop, or that drop would satisfy it.
pub(crate) const CLOSE_LIMIT: std::time::Duration = std::time::Duration::from_secs(10);
