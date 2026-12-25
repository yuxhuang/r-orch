//! The capability a local agent is read with.
//!
//! As in 1.0 it belongs to the read, not to the record: the file store derives
//! it when it reads an agent, and a stored row keeps what was saved (R142). So a
//! reader that acts on capabilities, or shows them, projects its own copy.

use orch_domain::Agent;

/// Give a local agent the host's capability in place of its stored list. A
/// peer's agent keeps what it advertised.
pub fn project_local_capability(agent: &mut Agent) {
    if agent.remote.is_none() {
        agent.capabilities = vec![host_capability()];
    }
}

/// The same lookup as the file store's `host_capability`, repeated here because
/// a service takes nothing from the concrete storage crate (ARCHITECTURE §3.1).
/// `tests/scheduler_stored.rs` holds the two together.
fn host_capability() -> String {
    std::env::var("ORCH_TEST_OS_CAP").unwrap_or_else(|_| std::env::consts::OS.to_owned())
}
