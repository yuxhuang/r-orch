//! When the checkpoint job starts counting a log that stays over the ceiling,
//! driven by the real driver and handlers (R127, #997). The log's port is
//! scripted and the clock is paused: no frame is written, no call reaches
//! SQLite and no time here is a measurement.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::FutureExt;
use orch_core::store::wal::{
    CheckpointCall, CheckpointExtent, CheckpointFacts, WalBacklog, WalFrames, WalStore,
};
use orch_core::store::{self, Caller};
use orch_engine::maintenance::jobs::wal::{CEILING_BYTES, WalCheckpoint};
use orch_engine::maintenance::timer::Job;
use tokio::time::{Instant, advance, sleep, sleep_until};

use super::support::*;

/// How long a backlog stays over the ceiling before the job reports it.
const CEILING_GRACE: Duration = Duration::from_secs(5 * 60);
const CALL: Duration = Duration::from_secs(2);
const READ: Duration = Duration::from_secs(1);
const HALF: Duration = Duration::from_millis(500);
const OVER: u64 = CEILING_BYTES + 1;

#[derive(Default)]
struct Script {
    bytes: u64,
    /// The next call copies everything, and the log is over the ceiling again
    /// by the time the read after it returns.
    completes: bool,
    regrows_on_read: bool,
    /// When that slow read returned.
    observed: Option<Instant>,
    last_read: Option<Instant>,
}

#[derive(Default)]
struct Regrows(Mutex<Script>);

#[async_trait]
impl WalStore for Regrows {
    fn wal_backlog(&self, _: Caller) -> store::Result<WalBacklog> {
        let mut script = lock(&self.0);
        if std::mem::take(&mut script.regrows_on_read) {
            // The paused clock moves on the first poll, so this is a read that
            // takes this long without yielding.
            let _ = advance(READ).now_or_never();
            script.bytes = OVER;
            script.observed = Some(Instant::now());
        }
        script.last_read = Some(Instant::now());
        Ok(WalBacklog {
            bytes: Some(script.bytes),
            oldest_read: None,
        })
    }

    async fn checkpoint_wal(&self, _: Caller) -> store::Result<CheckpointCall> {
        if !std::mem::take(&mut lock(&self.0).completes) {
            return Ok(CheckpointCall::Busy);
        }
        sleep(CALL).await;
        let mut script = lock(&self.0);
        script.bytes = 0;
        script.regrows_on_read = true;
        Ok(CheckpointCall::Succeeded(CheckpointFacts {
            before: Some(WalFrames { log: 9, copied: 4 }),
            after: WalFrames { log: 9, copied: 9 },
            extent: CheckpointExtent::Complete,
            oldest_read: None,
            interrupted_reads: 0,
        }))
    }
}

#[tokio::test(start_paused = true)]
async fn the_driver_counts_a_regrown_log_from_when_it_was_read() {
    let real = Real::new();
    let mut wired = Wired::new(&real, BTreeMap::new());
    let log = Arc::new(Regrows::default());
    lock(&log.0).bytes = OVER;
    wired.handlers.wal = WalCheckpoint::new(
        log.clone(),
        owner(),
        real.clock.clone(),
        wired.stop.clone(),
        i64::MAX,
    );
    let stays = || wired.handlers.wal.reports().backlog_stays;

    wired
        .drive([(Job::CheckpointWal, T0 + DAY)], async {
            // A backlog that is already reported.
            sleep(CEILING_GRACE + READ + HALF).await;
            assert!(stays().is_some());
            // A complete call ends it, and the read after it is slow.
            lock(&log.0).completes = true;
            sleep(CALL + READ + HALF).await;
            let observed = lock(&log.0).observed.expect("the slow read");
            assert_eq!(stays(), None);

            sleep_until(observed + CEILING_GRACE + HALF).await;
            assert_eq!(stays(), None, "over the ceiling for the grace only");
            sleep_until(observed + CEILING_GRACE + READ + HALF).await;
            let report = stays().expect("over the ceiling past the grace");
            let last_read = lock(&log.0).last_read.expect("a look");
            assert_eq!(report.bytes, OVER);
            assert_eq!(report.over_for, last_read.duration_since(observed));
        })
        .await;
}
