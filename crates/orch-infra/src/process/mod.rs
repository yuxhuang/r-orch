//! WP-2 — process spawning, the line readers, and the shared adapter spawn
//! path.

pub mod gate;
pub mod line_reader;
pub mod manager;
pub mod spawn;

pub use line_reader::{
    FrameTooLong, MAX_LINE_LEN, is_frame_too_long, read_bounded_lines, read_lines, read_pi_lines,
};
pub use manager::{EnvSnapshot, GroupKillGuard, SnapshotEnvProcessManager, SystemProcessManager};
pub use spawn::{ChildIo, ChildReader, ChildWriter, StderrPolicy, StderrTail, spawn_child};

#[cfg(target_os = "linux")]
pub mod held;
