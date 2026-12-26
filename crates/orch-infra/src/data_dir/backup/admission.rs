//! R75 and R85: the space admission of a standalone backup. It writes only
//! below `backups/`, which shares the data directory's mount, so that one
//! filesystem is measured, before the first byte and again before the manifest.
//! Workspaces are not charged, and export keeps its own checks.
//!
//! The standalone SQLite copy uses the size and admission checks here. Before
//! serving the operation, its caller still owes:
//!
//! - The public answer: `quota_exceeded` for [`Refusal::Space`] alone, and
//!   `not_executed` only where nothing was written or [`Failed::cleanup`] is
//!   `None`.
use super::restore::manifest::admission::floor;
use crate::{
    blob::MAX_BLOB_BYTES,
    data_dir::{DataDir, confined::ConfinedError},
    sqlite::migrations::DiskSpace,
};
use std::io;

// The manifest allowance export makes: 192 bytes a row, 512 around them.
const MANIFEST_ROW: u64 = 192;

#[derive(Debug, thiserror::Error)]
pub(crate) enum Refusal {
    /// The one measured shortage.
    #[error(
        "quota_exceeded: the backup needs {needed} bytes free on the data directory's \
         filesystem, which has {free}"
    )]
    Space { needed: u64, free: u64 },
    #[error("backup space measurement unavailable")]
    Measurement(#[source] io::Error),
    #[error("backup size calculation failed")]
    Calculation,
}

/// The attempt's directory, where its removal or the sync after it is
/// unconfirmed.
#[derive(Debug, thiserror::Error)]
#[error("removal of the backup directory {directory} is unconfirmed: {error}")]
pub(crate) struct LeftBehind {
    pub directory: String,
    #[source]
    pub error: ConfinedError,
}

/// Why no backup was made. A cleanup that failed too stands beside the cause
/// and never replaces it.
#[derive(Debug)]
pub(crate) struct Failed<E> {
    pub cause: E,
    pub cleanup: Option<LeftBehind>,
}

/// The standalone copy, cut where space is checked.
pub(crate) trait Steps {
    type Published;
    type Error: From<Refusal>;

    /// Check the pinned source snapshot (integrity, retry completeness), then
    /// give its [`backup_bytes`]. No backup byte is written here.
    fn size(&mut self) -> Result<u64, Self::Error>;
    /// Write every file but the manifest, from that snapshot, and give the
    /// manifest's encoded bytes.
    fn copy(&mut self) -> Result<Vec<u8>, Self::Error>;
    /// Publish exactly these bytes as the manifest.
    fn publish(&mut self, manifest: &[u8]) -> Result<Self::Published, Self::Error>;
    /// Remove the attempt's own entries and sync their parent.
    fn discard(&mut self) -> Result<(), LeftBehind>;
}

/// What a backup writes before its manifest is encoded: the database, each
/// distinct registered blob once, and an allowance for the manifest. Each
/// stored size is checked before it is added, so that none can cancel another.
pub(crate) fn backup_bytes(
    pages: i64,
    page_size: i64,
    blob_sizes: impl IntoIterator<Item = i64>,
) -> Result<u64, Refusal> {
    let unsigned = |value: i64| u64::try_from(value).map_err(|_| Refusal::Calculation);
    // The database, its row and the text around the rows.
    let mut bytes = unsigned(pages)?
        .checked_mul(unsigned(page_size)?)
        .and_then(|database| database.checked_add(MANIFEST_ROW + 512))
        .ok_or(Refusal::Calculation)?;
    for size in blob_sizes {
        bytes = add_blob_bytes(bytes, size)?;
    }
    Ok(bytes)
}

pub(crate) fn add_blob_bytes(bytes: u64, size: i64) -> Result<u64, Refusal> {
    let size = u64::try_from(size).map_err(|_| Refusal::Calculation)?;
    if size > MAX_BLOB_BYTES {
        return Err(Refusal::Calculation);
    }
    bytes
        .checked_add(size + MANIFEST_ROW)
        .ok_or(Refusal::Calculation)
}

/// Make the backup if the data directory's filesystem keeps R85's floor free
/// beyond what is still to be written. A check reserves nothing.
pub(crate) fn run<S: Steps>(
    data: &DataDir,
    steps: &mut S,
) -> Result<S::Published, Failed<S::Error>> {
    run_with(steps, || DiskSpace::read(data).map_err(io::Error::other))
}

/// `space` is the measurement seam.
fn run_with<S: Steps>(
    steps: &mut S,
    space: impl FnMut() -> io::Result<DiskSpace>,
) -> Result<S::Published, Failed<S::Error>> {
    admitted(steps, space).map_err(|cause| Failed {
        cleanup: steps.discard().err(),
        cause,
    })
}

fn admitted<S: Steps>(
    steps: &mut S,
    mut space: impl FnMut() -> io::Result<DiskSpace>,
) -> Result<S::Published, S::Error> {
    let size = steps.size()?;
    require(space(), size)?;
    let manifest = steps.copy()?;
    let length = u64::try_from(manifest.len()).map_err(|_| Refusal::Calculation)?;
    require(space(), length)?;
    steps.publish(&manifest)
}

/// Equality passes. `remaining` is what the backup has still to write.
pub(crate) fn require(space: io::Result<DiskSpace>, remaining: u64) -> Result<(), Refusal> {
    let space = space.map_err(Refusal::Measurement)?;
    if space.total == 0 {
        let none = io::Error::other("the filesystem states no capacity");
        return Err(Refusal::Measurement(none));
    }
    if space.available > space.total {
        let invalid = io::Error::other("available space exceeds filesystem capacity");
        return Err(Refusal::Measurement(invalid));
    }
    let needed = floor(space.total)
        .checked_add(remaining)
        .ok_or(Refusal::Calculation)?;
    if space.available < needed {
        return Err(Refusal::Space {
            needed,
            free: space.available,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_dir::{Holder, LockKind};
    use std::{cell::RefCell, collections::VecDeque};

    const FLOOR: u64 = 5 << 30;
    /// A capacity whose floor is [`FLOOR`].
    const TOTAL: u64 = 100 << 30;
    /// One capacity for each of R85's two floor rules, the second rounded up.
    const FLOORS: [(u64, u64); 2] = [(TOTAL, FLOOR), (1_000_000_000_001, 50_000_000_001)];

    #[derive(Debug)]
    enum TestError {
        Refused(Refusal),
        Operation(&'static str),
    }

    impl From<Refusal> for TestError {
        fn from(refusal: Refusal) -> Self {
            Self::Refused(refusal)
        }
    }

    type Log = RefCell<Vec<&'static str>>;

    /// Records what ran, in order, among the measurements.
    struct Attempt<'a> {
        log: &'a Log,
        size: u64,
        manifest: usize,
        fails_at: Option<&'static str>,
        left: bool,
    }

    impl<'a> Attempt<'a> {
        fn new(log: &'a Log, size: u64, manifest: usize) -> Self {
            Self {
                log,
                size,
                manifest,
                fails_at: None,
                left: false,
            }
        }

        fn step(&self, name: &'static str) -> Result<(), TestError> {
            self.log.borrow_mut().push(name);
            if self.fails_at == Some(name) {
                return Err(TestError::Operation(name));
            }
            Ok(())
        }
    }

    impl Steps for Attempt<'_> {
        /// The length of the published manifest.
        type Published = usize;
        type Error = TestError;

        fn size(&mut self) -> Result<u64, TestError> {
            self.step("size")?;
            Ok(self.size)
        }

        fn copy(&mut self) -> Result<Vec<u8>, TestError> {
            self.step("copy")?;
            Ok(vec![b'm'; self.manifest])
        }

        fn publish(&mut self, manifest: &[u8]) -> Result<usize, TestError> {
            self.step("publish")?;
            Ok(manifest.len())
        }

        fn discard(&mut self) -> Result<(), LeftBehind> {
            self.log.borrow_mut().push("discard");
            if self.left {
                return Err(LeftBehind {
                    directory: "synthetic-attempt".into(),
                    error: io::Error::other("synthetic cleanup").into(),
                });
            }
            Ok(())
        }
    }

    /// Run with one scripted answer for each measurement.
    fn scripted(
        mut attempt: Attempt<'_>,
        answers: impl IntoIterator<Item = io::Result<DiskSpace>>,
    ) -> Result<usize, Failed<TestError>> {
        let log = attempt.log;
        let mut answers: VecDeque<_> = answers.into_iter().collect();
        let result = run_with(&mut attempt, || {
            log.borrow_mut().push("measure");
            answers.pop_front().expect("one measurement a checkpoint")
        });
        assert!(answers.is_empty(), "a checkpoint was not measured");
        result
    }

    fn free(available: u64) -> io::Result<DiskSpace> {
        Ok(DiskSpace {
            available,
            total: TOTAL,
        })
    }

    #[test]
    fn equality_passes_on_one_fresh_measurement_at_each_checkpoint() {
        for (total, floor) in FLOORS {
            let log = Log::default();
            let measured = |available| Ok(DiskSpace { available, total });
            // The second answer is too small for the first checkpoint.
            let published = scripted(
                Attempt::new(&log, 1_000, 10),
                [measured(floor + 1_000), measured(floor + 10)],
            );
            assert_eq!(published.unwrap(), 10);
            assert_eq!(
                *log.borrow(),
                ["size", "measure", "copy", "measure", "publish"]
            );
        }
    }

    #[test]
    fn one_byte_short_before_the_first_byte_is_quota_exceeded_and_copies_nothing() {
        for (total, floor) in FLOORS {
            let log = Log::default();
            let short = Ok(DiskSpace {
                available: floor + 999,
                total,
            });
            let failed = scripted(Attempt::new(&log, 1_000, 10), [short]).unwrap_err();
            let TestError::Refused(refusal) = failed.cause else {
                panic!("{:?}", failed.cause);
            };
            assert!(refusal.to_string().starts_with("quota_exceeded: "));
            assert!(matches!(
                refusal,
                Refusal::Space { needed, free }
                    if needed == floor + 1_000 && free == floor + 999
            ));
            assert!(failed.cleanup.is_none());
            assert_eq!(*log.borrow(), ["size", "measure", "discard"]);
        }
    }

    #[test]
    fn one_byte_short_before_the_manifest_publishes_nothing() {
        let log = Log::default();
        let answers = [free(FLOOR + 1_000), free(FLOOR + 9)];
        let failed = scripted(Attempt::new(&log, 1_000, 10), answers).unwrap_err();
        assert!(matches!(
            failed.cause,
            TestError::Refused(Refusal::Space { needed, free })
                if needed == FLOOR + 10 && free == FLOOR + 9
        ));
        assert!(failed.cleanup.is_none());
        assert_eq!(
            *log.borrow(),
            ["size", "measure", "copy", "measure", "discard"]
        );
    }

    #[test]
    fn a_missing_or_empty_measurement_is_not_a_shortage() {
        let unread = || Err(io::Error::other("synthetic"));
        let empty = || {
            Ok(DiskSpace {
                available: u64::MAX,
                total: 0,
            })
        };
        let first: &[&str] = &["size", "measure", "discard"];
        let second: &[&str] = &["size", "measure", "copy", "measure", "discard"];
        for (answers, steps) in [
            (vec![unread()], first),
            (vec![empty()], first),
            (vec![free(TOTAL + 1)], first),
            (vec![free(TOTAL), unread()], second),
            (vec![free(TOTAL), empty()], second),
        ] {
            let log = Log::default();
            let failed = scripted(Attempt::new(&log, 1_000, 10), answers).unwrap_err();
            let TestError::Refused(refusal) = failed.cause else {
                panic!("{:?}", failed.cause);
            };
            assert!(matches!(refusal, Refusal::Measurement(_)), "{refusal:?}");
            assert_eq!(refusal.to_string(), "backup space measurement unavailable");
            assert_eq!(*log.borrow(), steps);
        }
    }

    #[test]
    fn a_need_that_overflows_is_a_calculation_failure() {
        let full = || {
            Ok(DiskSpace {
                available: u64::MAX,
                total: u64::MAX,
            })
        };
        let largest = u64::MAX - floor(u64::MAX);
        let log = Log::default();
        let answers = [full(), full()];
        scripted(Attempt::new(&log, largest, 10), answers).unwrap();

        let log = Log::default();
        let attempt = Attempt::new(&log, largest + 1, 10);
        let failed = scripted(attempt, [full()]).unwrap_err();
        let TestError::Refused(refusal) = failed.cause else {
            panic!("{:?}", failed.cause);
        };
        assert!(matches!(refusal, Refusal::Calculation), "{refusal:?}");
        assert_eq!(refusal.to_string(), "backup size calculation failed");
        assert_eq!(*log.borrow(), ["size", "measure", "discard"]);
    }

    #[test]
    fn a_failed_cleanup_stands_beside_the_cause() {
        let log = Log::default();
        let mut attempt = Attempt::new(&log, 1_000, 10);
        attempt.left = true;
        let failed = scripted(attempt, [free(FLOOR)]).unwrap_err();
        assert!(matches!(
            failed.cause,
            TestError::Refused(Refusal::Space { .. })
        ));
        assert_eq!(failed.cleanup.unwrap().directory, "synthetic-attempt");

        for (step, measurements) in [("size", 0), ("copy", 1), ("publish", 2)] {
            for left in [false, true] {
                let log = Log::default();
                let mut attempt = Attempt::new(&log, 1_000, 10);
                attempt.fails_at = Some(step);
                attempt.left = left;
                let answers = (0..measurements).map(|_| free(TOTAL));
                let failed = scripted(attempt, answers).unwrap_err();
                assert!(
                    matches!(failed.cause, TestError::Operation(at) if at == step),
                    "{:?}",
                    failed.cause
                );
                assert_eq!(failed.cleanup.is_some(), left, "{step}");
                assert_eq!(log.borrow().last(), Some(&"discard"), "{step}");
            }
        }
    }

    #[test]
    fn the_backup_size_counts_the_database_each_blob_and_the_manifest() {
        let largest = MAX_BLOB_BYTES as i64;
        assert_eq!(backup_bytes(3, 4096, []).unwrap(), 12_288 + 192 + 512);
        assert_eq!(
            backup_bytes(3, 4096, [0, largest]).unwrap(),
            12_288 + MAX_BLOB_BYTES + 3 * 192 + 512
        );
    }

    #[test]
    fn a_size_no_file_can_have_or_an_overflow_is_a_calculation_failure() {
        let over = MAX_BLOB_BYTES as i64 + 1;
        // A database so large that one blob no longer fits beside it.
        let nearly = i64::MAX - 500;
        assert!(backup_bytes(nearly, 2, []).is_ok());
        let cases: [(i64, i64, &[i64]); 8] = [
            (-1, 4096, &[]),
            (1, -1, &[]),
            (1, 4096, &[-1]),
            (1, 4096, &[over]),
            // A sum alone would accept this one.
            (1, 4096, &[10, -10]),
            // The product, then the manifest, then a blob overflows.
            (i64::MAX, 3, &[]),
            (i64::MAX, 2, &[]),
            (nearly, 2, &[1_000]),
        ];
        for (pages, page_size, blobs) in cases {
            let size = backup_bytes(pages, page_size, blobs.iter().copied());
            assert!(
                matches!(size, Err(Refusal::Calculation)),
                "{pages} {page_size} {blobs:?}: {size:?}"
            );
        }
    }

    #[test]
    fn the_data_directory_filesystem_is_what_is_measured() {
        let temp = tempfile::tempdir().unwrap();
        let holder = Holder {
            kind: LockKind::Daemon,
            pid: 1,
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "test".into(),
        };
        let data = DataDir::acquire(&temp.path().join("data"), &holder).unwrap();
        let log = Log::default();
        // No filesystem has 2^62 bytes free, so a real measurement refuses.
        let failed = run(&data, &mut Attempt::new(&log, 1 << 62, 0)).unwrap_err();
        assert!(
            matches!(
                failed.cause,
                TestError::Refused(Refusal::Space { needed, .. })
                    if needed >= (1 << 62) + FLOOR
            ),
            "{:?}",
            failed.cause
        );
        assert_eq!(*log.borrow(), ["size", "discard"]);
    }
}
