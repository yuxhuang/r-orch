// Only stops a hung test: every wait under this limit ends at its event, however busy the host is.
pub const HANG_LIMIT: std::time::Duration = std::time::Duration::from_secs(60);
