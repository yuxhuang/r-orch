//! Daemon maintenance jobs. Inactive: nothing in the daemon calls them.

pub mod dispatch;
pub mod finished_intents;
pub mod jobs;
pub mod prune;
pub mod roster;
pub mod timer;

#[cfg(target_os = "linux")]
pub(crate) mod expiry;
