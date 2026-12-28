//! Active-reader retirement from an actual passive-checkpoint observation (R127).
use super::*;
use crate::sqlite::writer::wal::{Counted, Slot, WalLog};
use orch_core::store::wal::CheckpointExtent;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

pub(super) const MAX_AGE: Duration = Duration::from_secs(30);
pub(super) const MAX_BACKLOG: u64 = 256 * 1024 * 1024;

/// A passive checkpoint's exact frame counts, and the reader action they caused.
/// The WAL file may remain large even when `backlog_bytes` is zero.
#[derive(Debug, Clone)]
pub struct CheckpointObservation {
    pub log_frames: i32,
    pub checkpointed_frames: i32,
    pub backlog_bytes: u64,
    pub oldest_read: Option<Duration>,
    pub interrupted: usize,
}

struct Active {
    started: Mutex<Instant>,
    expired: Arc<AtomicBool>,
    interrupt: rusqlite::InterruptHandle,
}

#[derive(Default)]
pub(in crate::sqlite) struct ActiveReads {
    reads: Mutex<Vec<Arc<Active>>>,
    #[cfg(test)]
    after_checkpoint_setup: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// The one armed pause of a pinned reader, pooled or live verify (issue 135).
    #[cfg(test)]
    pinned: Mutex<Option<PinnedPause>>,
}

#[cfg(test)]
type PinnedPause = (std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>);

impl ActiveReads {
    /// The next reader to reach [`Self::pause_pinned_reader`] reports on the receiver and stays
    /// there until the sender is used or dropped. It has pinned its snapshot and opened no
    /// object yet.
    #[cfg(test)]
    pub(in crate::sqlite) fn pause_next_reader(
        &self,
    ) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (entered, at_pause) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        *self.pinned.lock().expect("pause lock") = Some((entered, released));
        (at_pause, release)
    }

    /// Does nothing to a reader for which no pause is armed.
    #[cfg(test)]
    pub(in crate::sqlite) fn pause_pinned_reader(
        &self,
        reader: &rusqlite::Connection,
    ) -> rusqlite::Result<()> {
        let armed = self.pinned.lock().expect("pause lock").take();
        if let Some((entered, released)) = armed {
            // BEGIN is deferred: a read is what pins the snapshot.
            reader.pragma_query_value(None, "user_version", |_| Ok(()))?;
            let _ = entered.send(());
            let _ = released.recv_timeout(Duration::from_secs(60));
        }
        Ok(())
    }

    /// Track `tx` until the registration ends, so that a checkpoint over both
    /// R127 limits can expire it. A pinned read outside the pool registers too.
    pub(in crate::sqlite) fn register(
        &self,
        tx: &Transaction<'_>,
        expired: Arc<AtomicBool>,
    ) -> Registration<'_> {
        let active = Arc::new(Active {
            started: Mutex::new(Instant::now()),
            expired,
            interrupt: tx.get_interrupt_handle(),
        });
        self.reads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(active.clone());
        Registration {
            reads: self,
            active,
        }
    }

    pub(in crate::sqlite) fn oldest(&self) -> Option<Duration> {
        let now = Instant::now();
        self.reads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|read| {
                now.saturating_duration_since(
                    *read
                        .started
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner),
                )
            })
            .max()
    }

    /// With `counted`, holds the log's checkpoint slot and uses the supplied admission
    /// check after waiting and after setup. Returns call-scoped facts (R137).
    pub(in crate::sqlite) fn checkpoint_with_memory(
        &self,
        data: &DataDir,
        sync: Synchronous,
        state: &FailureState,
        memory: &crate::sqlite::SqliteMemory,
        counted: Option<(&WalLog, &dyn Fn() -> Result<()>)>,
    ) -> Result<(CheckpointObservation, Option<Counted>)> {
        state.ensure_available()?;
        // Held until any failure is observed, so that the next caller sees it. Storage
        // may have failed or closed while this call waited, so it is admitted again.
        let slot = counted
            .map(|(wal, admit)| {
                let slot = wal.slot();
                admit().map(|()| slot)
            })
            .transpose()?;
        let result = (|| {
            // A checkpoint never runs on the writer or a connection held by a read.
            let conn = crate::sqlite::open_connection_with_memory(
                data,
                ConnectionRole::Checkpoint,
                sync,
                memory,
            )?;
            let page_size: i64 = conn.pragma_query_value(None, "page_size", |r| r.get(0))?;
            #[cfg(test)]
            {
                let hook = self.after_checkpoint_setup.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
            // Setup can overlap shutdown or a fatal observation. This is the last
            // admission check before starting PASSIVE. Once admitted, the call
            // may finish with its directory guard even if storage stops.
            match counted {
                Some((_, admit)) => admit()?,
                None => state.ensure_available()?,
            }
            let call = slot.as_ref().map(Slot::begin);
            #[cfg(test)]
            if let Some((wal, _)) = counted
                && let Some(error) = wal.seams.injected_failure()
            {
                return Err(error.into());
            }
            let (log, copied) =
                conn.wal_checkpoint_v2(Some("main"), rusqlite::wal::CheckpointMode::PASSIVE)?;
            let told = match (call, u64::try_from(log), u64::try_from(copied)) {
                (Some(call), Ok(log), Ok(copied)) => Some(call.finish(log, copied)),
                _ => None,
            };
            // SQLite returns -1 for a non-WAL database. No backlog is inferred from it.
            let backlog = if log >= 0 && copied >= 0 {
                (log.saturating_sub(copied) as u64).saturating_mul(page_size.max(0) as u64)
            } else {
                0
            };
            // No read is interrupted on counts that may belong to an earlier log.
            let retire = told.is_none_or(|told| told.extent != CheckpointExtent::Uncertain);
            let observation = self.apply(log, copied, backlog, Instant::now(), retire);
            Ok((observation, told))
        })();
        if let Err(error) = &result {
            memory.observe(error);
            state.observe(FailureSource::Checkpoint, error);
        }
        result
    }

    fn apply(
        &self,
        log_frames: i32,
        checkpointed_frames: i32,
        backlog_bytes: u64,
        now: Instant,
        retire: bool,
    ) -> CheckpointObservation {
        let reads = self
            .reads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut observation = CheckpointObservation {
            log_frames,
            checkpointed_frames,
            backlog_bytes,
            oldest_read: None,
            interrupted: 0,
        };
        for read in reads.iter() {
            let age = now.saturating_duration_since(
                *read
                    .started
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            );
            observation.oldest_read = Some(observation.oldest_read.map_or(age, |old| old.max(age)));
            if retire
                && backlog_bytes > MAX_BACKLOG
                && age > MAX_AGE
                && !read.expired.swap(true, Ordering::SeqCst)
            {
                read.interrupt.interrupt();
                observation.interrupted += 1;
            }
        }
        observation
    }

    #[cfg(test)]
    pub(in crate::sqlite) fn after_next_checkpoint_setup(
        &self,
        hook: impl FnOnce() + Send + 'static,
    ) {
        *self.after_checkpoint_setup.lock().unwrap() = Some(Box::new(hook));
    }

    #[cfg(test)]
    pub(in crate::sqlite) fn age_for_test(&self, age: Duration) {
        for read in self.reads.lock().unwrap().iter() {
            *read.started.lock().unwrap() = Instant::now() - age;
        }
    }
}

pub(in crate::sqlite) struct Registration<'a> {
    reads: &'a ActiveReads,
    active: Arc<Active>,
}
impl Registration<'_> {
    /// Ends the registration and answers whether a checkpoint expired it.
    pub(in crate::sqlite) fn finish(self) -> bool {
        let mut reads = self
            .reads
            .reads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        reads.retain(|read| !Arc::ptr_eq(&read.expired, &self.active.expired));
        self.active.expired.load(Ordering::SeqCst)
    }
}
impl Drop for Registration<'_> {
    fn drop(&mut self) {
        // Removal and interruption share a lock, so an expired registration can
        // never interrupt a later transaction on a reused connection.
        self.reads
            .reads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|read| !Arc::ptr_eq(&read.expired, &self.active.expired));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_limits_do_not_expire_and_interruption_counts_once() {
        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        let tx = conn.transaction().unwrap();
        let reads = ActiveReads::default();
        let expired = Arc::new(AtomicBool::new(false));
        let registration = reads.register(&tx, expired.clone());
        let started = *registration.active.started.lock().unwrap();
        assert_eq!(
            reads
                .apply(1, 0, MAX_BACKLOG + 1, started + MAX_AGE, true)
                .interrupted,
            0
        );
        assert_eq!(
            reads
                .apply(
                    1,
                    0,
                    MAX_BACKLOG,
                    started + MAX_AGE + Duration::from_nanos(1),
                    true
                )
                .interrupted,
            0
        );
        assert_eq!(
            reads
                .apply(
                    1,
                    0,
                    MAX_BACKLOG + 1,
                    started + MAX_AGE + Duration::from_nanos(1),
                    true
                )
                .interrupted,
            1
        );
        assert!(expired.load(Ordering::SeqCst));
        assert_eq!(
            reads
                .apply(
                    1,
                    0,
                    MAX_BACKLOG + 1,
                    started + MAX_AGE + Duration::from_secs(1),
                    true
                )
                .interrupted,
            0
        );
        assert!(registration.finish());
        assert!(reads.reads.lock().unwrap().is_empty());
    }
}
