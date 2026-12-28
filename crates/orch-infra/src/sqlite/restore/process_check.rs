//! Switched-off T23 restore: R100's classification of the processes that the
//! replaced state and the backup record as a run's. Nothing calls this.
//!
//! It opens no database, observes only through what the caller hands it and
//! signals nothing. It trusts the rows it is given, so the reader that will
//! feed it owes all of this:
//!
//! - the backup's rows come from the database bytes that were verified against
//!   its manifest, and those bytes stay unchanged while they are read;
//! - the replaced state's rows come from a snapshot of the stopped database
//!   that writes nothing and holds what its `-wal` committed;
//! - every run record of each, history and runs without a lease included;
//! - a field that a record does not hold is `None`; one that is there and
//!   cannot be decoded is a failed read, never `None`;
//! - [`Scan::read_whole`] only after the last record of a state was read and
//!   decoded. A destination with no database holds none.
//!
//! A replaced database that cannot be read therefore keeps the restore refused.
//! It is not an empty record set, and R78's unknown marks say nothing about its
//! processes.

use orch_core::process::ProcessStart;

/// Which of the two states holds a record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RecordedBy {
    Replaced,
    Backup,
}

/// The process that one run record names, as the reader decoded it.
#[derive(Debug, Clone, Copy)]
pub(super) struct RecordedRun<'a> {
    pub source: RecordedBy,
    pub run: &'a str,
    pub pid: Option<u32>,
    pub start: Option<&'a str>,
}

/// One record whose process is alive: what R100's refusal names. The start
/// identity is not for display.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Alive<'a> {
    pub source: RecordedBy,
    pub run: &'a str,
    pub pid: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(super) enum ProcessRefusal {
    #[error("a process that a run records is alive")]
    Alive,
    #[error("cannot prove that every recorded process has stopped")]
    Unproven,
}

/// What the records of both states have shown so far.
#[derive(Debug, Default)]
pub(super) struct Scan {
    replaced_read: bool,
    backup_read: bool,
    alive: bool,
    unproven: bool,
}

impl Scan {
    /// Classify one record; a returned process is named to the owner. An error
    /// also stands in the verdict, whatever follows it.
    pub(super) fn record<'a>(
        &mut self,
        record: &RecordedRun<'a>,
        observe: &mut impl FnMut(u32) -> orch_core::Result<Option<ProcessStart>>,
    ) -> orch_core::Result<Option<Alive<'a>>> {
        let found = live(record, observe);
        match &found {
            Ok(found) => self.alive |= found.is_some(),
            Err(_) => self.unproven = true,
        }
        found
    }

    /// Every record of `source` was read and decoded.
    pub(super) fn read_whole(&mut self, source: RecordedBy) {
        match source {
            RecordedBy::Replaced => self.replaced_read = true,
            RecordedBy::Backup => self.backup_read = true,
        }
    }

    pub(super) fn finish(self) -> Result<(), ProcessRefusal> {
        if self.alive {
            Err(ProcessRefusal::Alive)
        } else if self.unproven || !(self.replaced_read && self.backup_read) {
            Err(ProcessRefusal::Unproven)
        } else {
            Ok(())
        }
    }
}

/// A record with no start identity cannot be matched: it is not counted alive
/// and its pid is never observed. A pid counts only under that identity, since
/// another process may hold the number now.
fn live<'a>(
    record: &RecordedRun<'a>,
    observe: &mut impl FnMut(u32) -> orch_core::Result<Option<ProcessStart>>,
) -> orch_core::Result<Option<Alive<'a>>> {
    let (pid, start) = match (record.pid, record.start) {
        (_, None) => return Ok(None),
        (Some(pid), Some(start)) if (1..=i32::MAX as u32).contains(&pid) => (pid, start),
        _ => {
            return Err(orch_core::Error::invalid_arguments(
                "invalid recorded process identity",
            ));
        }
    };
    let recorded = ProcessStart::from_recorded(start)?;
    Ok((observe(pid)? == Some(recorded)).then_some(Alive {
        source: record.source,
        run: record.run,
        pid,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    const RECORDED: &str = "linux:boot:42";

    fn run(source: RecordedBy, pid: Option<u32>, start: Option<&str>) -> RecordedRun<'_> {
        RecordedRun {
            source,
            run: "run_invented",
            pid,
            start,
        }
    }

    fn token(text: &str) -> ProcessStart {
        ProcessStart::from_recorded(text).expect("a valid invented token")
    }

    fn whole() -> Scan {
        let mut scan = Scan::default();
        scan.read_whole(RecordedBy::Replaced);
        scan.read_whole(RecordedBy::Backup);
        scan
    }

    #[test]
    fn a_pid_counts_alive_only_under_its_recorded_start_identity() {
        for (observed, alive) in [
            (Some(token(RECORDED)), true),
            (Some(token("linux:boot:43")), false),
            (None, false),
        ] {
            let mut scan = whole();
            let mut asked = Vec::new();
            let found = scan
                .record(
                    &run(RecordedBy::Backup, Some(7), Some(RECORDED)),
                    &mut |pid| {
                        asked.push(pid);
                        Ok(observed.clone())
                    },
                )
                .expect("a sound record");
            assert_eq!(asked, [7]);
            assert_eq!(
                found,
                alive.then_some(Alive {
                    source: RecordedBy::Backup,
                    run: "run_invented",
                    pid: 7,
                })
            );
            assert_eq!(
                scan.finish(),
                if alive {
                    Err(ProcessRefusal::Alive)
                } else {
                    Ok(())
                }
            );
        }
    }

    #[test]
    fn each_state_that_records_a_live_process_is_named() {
        let mut scan = whole();
        let mut observe = |_| Ok(Some(token(RECORDED)));
        for source in [RecordedBy::Replaced, RecordedBy::Backup] {
            let found = scan
                .record(&run(source, Some(7), Some(RECORDED)), &mut observe)
                .expect("a sound record");
            assert_eq!(found.map(|alive| alive.source), Some(source));
        }
        assert_eq!(scan.finish(), Err(ProcessRefusal::Alive));
    }

    #[test]
    fn a_record_without_a_start_identity_never_reaches_the_observer() {
        let mut scan = whole();
        for pid in [None, Some(7), Some(0)] {
            let found = scan
                .record(&run(RecordedBy::Replaced, pid, None), &mut |_| {
                    panic!("observed a record that holds no start identity")
                })
                .expect("absent, not malformed");
            assert_eq!(found, None);
        }
        assert_eq!(scan.finish(), Ok(()));
    }

    #[test]
    fn malformed_evidence_refuses_without_an_observation() {
        let long = "x".repeat(257);
        for (pid, start) in [
            (None, RECORDED),
            (Some(0), RECORDED),
            (Some(i32::MAX as u32 + 1), RECORDED),
            (Some(7), ""),
            (Some(7), "linux:boot\n42"),
            (Some(7), long.as_str()),
        ] {
            let mut scan = whole();
            let found = scan.record(&run(RecordedBy::Backup, pid, Some(start)), &mut |_| {
                panic!("observed malformed evidence")
            });
            assert!(found.is_err(), "{pid:?} {start:?}: {found:?}");
            assert_eq!(scan.finish(), Err(ProcessRefusal::Unproven));
        }
        let mut scan = whole();
        let largest = i32::MAX as u32;
        scan.record(
            &run(RecordedBy::Backup, Some(largest), Some(RECORDED)),
            &mut |_| Ok(None),
        )
        .expect("the largest pid");
        assert_eq!(scan.finish(), Ok(()));
    }

    #[test]
    fn a_failed_observation_refuses_whatever_follows_it() {
        let mut scan = whole();
        let record = run(RecordedBy::Replaced, Some(7), Some(RECORDED));
        let failed = scan.record(&record, &mut |_| Err(orch_core::Error::other("no answer")));
        assert!(failed.is_err(), "{failed:?}");
        scan.record(&record, &mut |_| Ok(None))
            .expect("a later sound row");
        assert_eq!(scan.finish(), Err(ProcessRefusal::Unproven));
    }

    #[test]
    fn a_state_that_was_not_read_whole_refuses() {
        for read in [
            &[][..],
            &[RecordedBy::Replaced],
            &[RecordedBy::Backup],
            &[RecordedBy::Backup, RecordedBy::Backup],
        ] {
            let mut scan = Scan::default();
            for source in read {
                scan.read_whole(*source);
            }
            assert_eq!(scan.finish(), Err(ProcessRefusal::Unproven), "{read:?}");
        }
        assert_eq!(whole().finish(), Ok(()));
    }
}
