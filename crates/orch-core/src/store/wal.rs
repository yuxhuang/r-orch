//! The write-ahead log: its logical backlog and one passive checkpoint (R126, R127, R137).
//!
//! The port reports facts. When to call, how a call's outcome is named, what moves a
//! timer and what is reported belong to the maintenance job that holds it.
//!
//! The log belongs to the whole database, not to a project: the caller's project selects
//! nothing here. Only an `Owner` principal is served. A backend that does not implement a
//! method refuses it with `Unrepresentable`.

use std::time::Duration;

use async_trait::async_trait;

use super::{Caller, Result, StoreError};

/// Frame counts of one generation of the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalFrames {
    /// Frames in the log.
    pub log: u64,
    /// Frames of the log already copied into the database.
    pub copied: u64,
}

/// What can be read about the log without running a checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalBacklog {
    /// Frames not yet copied, times the page size. It is never the length of a file.
    /// Where the backend cannot tell whether the log has started again, this is the
    /// larger count. `None`: neither a commit nor a checkpoint has reported since open.
    pub bytes: Option<u64>,
    /// Age of the oldest read that is open now.
    pub oldest_read: Option<Duration>,
}

/// What a successful call left to copy, settled when its result was captured and counting
/// the commits published by then (R137).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointExtent {
    /// No frame of the log was left to copy.
    Complete,
    /// Frames were left: held back by a read, or committed while the call ran.
    Remaining,
    /// It cannot be told: the writer was writing, or the log may have started again while
    /// the call ran. It is never to be read as complete, `before` is `None` and the call
    /// interrupts no read.
    Uncertain,
}

/// One successful passive checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointFacts {
    /// The counts before the call, present only when they are of the same generation of
    /// the log as `after`, so that `after.copied - before.copied` is what was copied
    /// since. `None`: that cannot be told, and no copy may be credited. It is always
    /// `None` when `extent` is `Uncertain`.
    pub before: Option<WalFrames>,
    /// The counts that this call returned. Commits made while it ran may be absent, so
    /// equal counts here do not say that nothing was left: `extent` does.
    pub after: WalFrames,
    pub extent: CheckpointExtent,
    /// Age of the oldest read that was open when the call returned.
    pub oldest_read: Option<Duration>,
    /// Reads that this call interrupted (R127).
    pub interrupted_reads: usize,
}

/// The result of one checkpoint call that was made.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointCall {
    Succeeded(CheckpointFacts),
    /// `SQLITE_BUSY` or `SQLITE_LOCKED`.
    Busy,
    /// Any other failed result, one met while the call was being set up (opening its
    /// connection) included: R137 counts that as a failed call too.
    Failed,
}

#[async_trait]
pub trait WalStore: Send + Sync {
    /// Runs no checkpoint and reads no file. It still answers after storage has failed.
    fn wal_backlog(&self, _caller: Caller) -> Result<WalBacklog> {
        Err(StoreError::Unrepresentable)
    }

    /// One passive checkpoint on a connection of its own, never on the writer's and in no
    /// lane, followed by the R127 interruption of long reads. `Err` means that no call
    /// was made: unsupported, a refused caller, or closed or failed storage.
    async fn checkpoint_wal(&self, _caller: Caller) -> Result<CheckpointCall> {
        Err(StoreError::Unrepresentable)
    }
}
