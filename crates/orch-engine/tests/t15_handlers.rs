//! The maintenance driver and its handlers over the real SQLite adapter: real
//! deletes, a real logical backlog and real checkpoint calls, on a clock that
//! runs. Due times are kept in memory, through the seam the handlers have for
//! them. Lease expiry is not scheduled here.

#[path = "t15_handlers/batches.rs"]
mod batches;
#[path = "t15_handlers/dispatch.rs"]
mod dispatch;
#[path = "t15_handlers/optimize.rs"]
mod optimize;
#[path = "t15_handlers/reports.rs"]
mod reports;
#[path = "t15_handlers/restart.rs"]
mod restart;
#[path = "t15_handlers/support.rs"]
mod support;
#[path = "t15_handlers/wal.rs"]
mod wal;
