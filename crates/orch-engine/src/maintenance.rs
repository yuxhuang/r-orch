//! Daemon maintenance jobs. Inactive: nothing in the daemon calls them.

pub(crate) mod attention_expiry;
pub(crate) mod context_expiry;
pub mod dispatch;
pub mod driver;
pub mod finished_intents;
pub mod handlers;
pub mod jobs;
pub(crate) mod message_expiry;
pub mod optimize;
pub mod pending_blobs;
pub mod prune;
pub mod request_keys;
pub mod roster;
pub mod timer;

#[cfg(target_os = "linux")]
pub(crate) mod expiry;
