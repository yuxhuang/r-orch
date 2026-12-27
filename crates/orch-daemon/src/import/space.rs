//! R68/R85 admission: free space on the data and project workspaces filesystems,
//! measured before the import creates or changes anything.
//!
//! Each filesystem is reached through a directory that already exists and is only
//! read. A path that cannot be opened or measured is never guessed at.
//!
//! R85 governs the work a daemon admits. An offline import writes data and starts
//! no work in a workspace, so both floors are asked here, once; during the writes
//! the data filesystem alone is asked again, and nothing follows the workspaces
//! filesystem after this. The project record under the data home is not measured
//! where the destination is on another filesystem.
use orch_engine::disk_floor::{FilesystemSpace, floor_bytes};
use orch_infra::data_dir::confined::{ConfinedDir, ConfinedError};
use std::io::ErrorKind::NotFound;
use std::path::Path;

// The offline writer's physical WAL allowance (orch-infra's sqlite/growth.rs).
pub(super) const WAL_LIMIT_BYTES: u64 = 192 * 1024 * 1024;
pub(super) const MARGIN: u64 = 2;

// Provisional as of 2026-12-27. Budget two source bytes per input byte and
// 64 MiB for fixed growth, add the WAL allowance, then double the sum.
// Hosted calibration checks the smallest import, 5,000 tiny records, a few
// large records and events, 64 MiB of attachments, and a resume.
const SOURCE_FACTOR: u64 = 2;
const FIXED_BYTES: u64 = 64 * 1024 * 1024;
const UNCOUNTABLE: &str = "a requirement (the disk floor plus an estimate for this import) \
     that does not fit in 64 bits";

/// What an import may add to the data filesystem for `source_bytes` of 1.0 records
/// and attachments. `None` when it does not fit in 64 bits.
pub(super) fn estimate(source_bytes: u64) -> Option<u64> {
    source_bytes
        .checked_mul(SOURCE_FACTOR)?
        .checked_add(FIXED_BYTES)?
        .checked_add(WAL_LIMIT_BYTES)?
        .checked_mul(MARGIN)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Subject {
    Data,
    Workspaces,
}

/// The requirement a filesystem did not meet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Need {
    Floor(u64),
    /// The floor plus the estimate.
    Estimated {
        required: u64,
        estimate: u64,
    },
    /// The floor plus the estimate does not fit in 64 bits.
    Uncountable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Refusal {
    /// A measurement proves the shortage.
    Short {
        subject: Subject,
        available: u64,
        need: Need,
    },
    /// No shortage is proven and this filesystem could not be measured.
    Unmeasured(Subject),
}

impl Refusal {
    /// `retained` names a refusal over an unfinished destination, which the two
    /// locked reads of it may have touched (escalation 18).
    pub(super) fn detail(self, retained: bool) -> String {
        let unchanged = if retained {
            "no source file and no stored row was changed (the locked reads of the retained \
             destination may have maintained its SQLite log files)"
        } else {
            "nothing was changed"
        };
        let name = |subject| match subject {
            Subject::Data => "data directory",
            Subject::Workspaces => "project workspaces",
        };
        match self {
            Self::Short {
                subject,
                available,
                need,
            } => {
                let under = match need {
                    Need::Floor(floor) => format!("the {floor} required by the disk floor"),
                    Need::Estimated { required, estimate } => format!(
                        "the {required} required: the disk floor plus an estimate of \
                         {estimate} bytes for this import"
                    ),
                    Need::Uncountable => UNCOUNTABLE.into(),
                };
                format!(
                    "quota_exceeded: the {} filesystem has {available} bytes free, under {under}; \
                     execution not_executed, {unchanged}",
                    name(subject)
                )
            }
            Self::Unmeasured(subject) => format!(
                "cannot measure free space on the {} filesystem; \
                 execution not_executed, {unchanged}",
                name(subject)
            ),
        }
    }
}

/// What an admitted import needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Needs {
    data_floor: u64,
    estimate: u64,
    /// The data floor plus the estimate.
    data_required: u64,
    workspaces_floor: u64,
}

impl Needs {
    /// Free space required for each filesystem, for the dry-run answer.
    pub(super) fn describe(&self) -> String {
        let Needs {
            data_floor,
            estimate,
            data_required,
            workspaces_floor,
        } = *self;
        format!(
            "space needed: {data_required} bytes free on the data directory filesystem (the disk \
             floor of {data_floor} plus an estimate of {estimate} bytes for this import) and \
             {workspaces_floor} on the project workspaces filesystem (its disk floor); a volume \
             both share needs only the first"
        )
    }
}

pub(super) fn measure(dir: &ConfinedDir, path: &Path) -> Option<FilesystemSpace> {
    #[cfg(test)]
    if let Some(answer) = seam::answer(path) {
        return answer;
    }
    #[cfg(not(test))]
    let _ = path;
    // fsblkcnt_t is 32 bits on macOS and 64 bits on Linux.
    fn bytes(blocks: impl Into<u64>, block: u64) -> Option<u64> {
        blocks.into().checked_mul(block)
    }
    let stat = nix::sys::statvfs::fstatvfs(dir).ok()?;
    let block = stat.fragment_size();
    Some(FilesystemSpace {
        available_bytes: bytes(stat.blocks_available(), block)?,
        total_bytes: bytes(stat.blocks(), block)?,
    })
}

/// Measure at the destination if it exists, or its nearest existing parent.
fn data_space(destination: &Path) -> Option<FilesystemSpace> {
    for path in destination.ancestors() {
        match ConfinedDir::open(path) {
            Ok(dir) => return measure(&dir, path),
            Err(ConfinedError::Io(e)) if e.kind() == NotFound => {}
            Err(_) => return None,
        }
    }
    None
}

/// The workspaces filesystem: `.orchestry/workspaces`, or `.orchestry` where there
/// is none yet. A link is not followed (R106).
fn workspaces_space(root: &ConfinedDir, source: &Path) -> Option<FilesystemSpace> {
    let orch = root.open_dir(".orchestry").ok()?;
    let path = source.join(".orchestry");
    match orch.open_dir("workspaces") {
        Ok(dir) => measure(&dir, &path.join("workspaces")),
        Err(ConfinedError::Io(e)) if e.kind() == NotFound => measure(&orch, &path),
        Err(_) => None,
    }
}

/// Measure both filesystems now and decide. `source` is the canonical project
/// directory that `root` holds open; `destination` is the resolved data directory,
/// which need not exist yet; `source_bytes` is the full source length, `None` when
/// that does not fit in 64 bits. A volume both share answers both probes with the
/// same numbers, so the floor and the estimate are each needed once.
pub(super) fn check(
    root: &ConfinedDir,
    source: &Path,
    destination: &Path,
    source_bytes: Option<u64>,
) -> Result<Needs, Refusal> {
    #[cfg(test)]
    seam::record(source_bytes);
    admit(
        data_space(destination),
        workspaces_space(root, source),
        source_bytes.and_then(estimate),
    )
}

/// The data filesystem needs its floor plus the estimate and the workspaces one its
/// floor. Equality is enough. A proven shortage outranks a failed measurement.
fn admit(
    data: Option<FilesystemSpace>,
    workspaces: Option<FilesystemSpace>,
    estimate: Option<u64>,
) -> Result<Needs, Refusal> {
    let mut data_needs = None;
    if let Some(space) = data {
        let floor = floor_bytes(space.total_bytes);
        let required = estimate.and_then(|e| floor.checked_add(e));
        let need = match required.zip(estimate) {
            Some((required, estimate)) if space.available_bytes >= required => {
                data_needs = Some((floor, estimate, required));
                None
            }
            Some((required, estimate)) => Some(Need::Estimated { required, estimate }),
            None => Some(Need::Uncountable),
        };
        if let Some(need) = need {
            return Err(Refusal::Short {
                subject: Subject::Data,
                available: space.available_bytes,
                need,
            });
        }
    }
    if let Some(space) = workspaces {
        let floor = floor_bytes(space.total_bytes);
        if space.available_bytes < floor {
            return Err(Refusal::Short {
                subject: Subject::Workspaces,
                available: space.available_bytes,
                need: Need::Floor(floor),
            });
        }
    }
    match (data_needs, workspaces) {
        (Some((data_floor, estimate, data_required)), Some(workspaces)) => Ok(Needs {
            data_floor,
            estimate,
            data_required,
            workspaces_floor: floor_bytes(workspaces.total_bytes),
        }),
        (None, _) => Err(Refusal::Unmeasured(Subject::Data)),
        (_, None) => Err(Refusal::Unmeasured(Subject::Workspaces)),
    }
}

/// Scripted measurements, so no test has to fill a disk. Thread-local: the tests
/// run on the current-thread runtime, and the check is made on that thread.
#[cfg(test)]
pub(super) mod seam {
    use super::{FilesystemSpace, Path};
    use std::cell::{Cell, RefCell};

    type Answer = Box<dyn Fn(&Path) -> Option<FilesystemSpace>>;
    thread_local! {
        static ANSWER: RefCell<Option<Answer>> = const { RefCell::new(None) };
        static COUNTED: Cell<Option<u64>> = const { Cell::new(None) };
    }

    /// Removes the script when the test ends, on a failed assertion too.
    pub(in super::super) struct Scripted;
    impl Drop for Scripted {
        fn drop(&mut self) {
            ANSWER.set(None);
        }
    }

    /// Answer every probe from `answer`, which sees the directory measured.
    pub(in super::super) fn script(
        answer: impl Fn(&Path) -> Option<FilesystemSpace> + 'static,
    ) -> Scripted {
        ANSWER.set(Some(Box::new(answer)));
        Scripted
    }

    pub(super) fn answer(path: &Path) -> Option<Option<FilesystemSpace>> {
        ANSWER.with_borrow(|slot| slot.as_ref().map(|f| f(path)))
    }

    pub(super) fn record(source_bytes: Option<u64>) {
        COUNTED.set(source_bytes);
    }

    /// The source bytes the last check on this thread counted; taking clears them.
    pub(in super::super) fn counted() -> Option<u64> {
        COUNTED.take()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    const GIB: u64 = 1024 * 1024 * 1024;
    const FLOOR: u64 = 5 * GIB;

    /// The decision alone, without the needs of an admitted import.
    fn decided(
        data: Option<FilesystemSpace>,
        workspaces: Option<FilesystemSpace>,
        estimate: Option<u64>,
    ) -> Result<(), Refusal> {
        admit(data, workspaces, estimate).map(drop)
    }

    /// A filesystem small enough that 5 GiB is its floor.
    fn space(available_bytes: u64) -> Option<FilesystemSpace> {
        Some(FilesystemSpace {
            available_bytes,
            total_bytes: 40 * GIB,
        })
    }

    fn short(subject: Subject, available: u64, need: Need) -> Result<(), Refusal> {
        Err(Refusal::Short {
            subject,
            available,
            need,
        })
    }

    #[test]
    fn data_needs_its_floor_plus_the_estimate_and_workspaces_its_floor() {
        for estimate in [0, 1, 3 * GIB] {
            let required = FLOOR + estimate;
            assert_eq!(
                decided(space(required), space(FLOOR), Some(estimate)),
                Ok(())
            );
            assert_eq!(
                decided(space(required - 1), space(FLOOR), Some(estimate)),
                short(
                    Subject::Data,
                    required - 1,
                    Need::Estimated { required, estimate }
                )
            );
            assert_eq!(
                decided(space(required), space(FLOOR - 1), Some(estimate)),
                short(Subject::Workspaces, FLOOR - 1, Need::Floor(FLOOR))
            );
        }
    }

    /// One volume answers both probes with the same numbers: the floor and the
    /// estimate are each needed once, not once for every subject.
    #[test]
    fn a_shared_volume_counts_the_estimate_and_the_floor_once() {
        let estimate = 2 * GIB;
        let required = FLOOR + estimate;
        assert_eq!(
            decided(space(required), space(required), Some(estimate)),
            Ok(())
        );
        let below = space(required - 1);
        assert_eq!(
            decided(below, below, Some(estimate)),
            short(
                Subject::Data,
                required - 1,
                Need::Estimated { required, estimate }
            )
        );
    }

    #[test]
    fn five_percent_rounded_up_is_the_floor_of_a_large_filesystem() {
        let total_bytes = 20 * FLOOR + 1;
        let at = |available_bytes| {
            Some(FilesystemSpace {
                available_bytes,
                total_bytes,
            })
        };
        assert_eq!(decided(at(FLOOR + 1), at(FLOOR + 1), Some(0)), Ok(()));
        assert_eq!(
            decided(at(FLOOR), at(FLOOR + 1), Some(0)),
            short(
                Subject::Data,
                FLOOR,
                Need::Estimated {
                    required: FLOOR + 1,
                    estimate: 0
                }
            )
        );
    }

    #[test]
    fn the_estimate_is_checked_and_an_overflow_refuses() {
        assert_eq!(estimate(0), Some(MARGIN * (FIXED_BYTES + WAL_LIMIT_BYTES)));
        assert_eq!(
            estimate(3),
            Some(MARGIN * (3 * SOURCE_FACTOR + FIXED_BYTES + WAL_LIMIT_BYTES))
        );
        assert_eq!(estimate(u64::MAX / SOURCE_FACTOR + 1), None);
        assert_eq!(estimate(u64::MAX / SOURCE_FACTOR), None);
        for past in [None, Some(u64::MAX)] {
            assert_eq!(
                decided(space(u64::MAX), space(u64::MAX), past),
                short(Subject::Data, u64::MAX, Need::Uncountable)
            );
        }
        assert_eq!(
            decided(None, space(FLOOR), None),
            Err(Refusal::Unmeasured(Subject::Data))
        );
    }

    #[test]
    fn a_proven_shortage_outranks_a_missing_measurement() {
        assert_eq!(
            decided(space(0), None, Some(0)),
            short(
                Subject::Data,
                0,
                Need::Estimated {
                    required: FLOOR,
                    estimate: 0
                }
            )
        );
        assert_eq!(
            decided(None, space(0), Some(0)),
            short(Subject::Workspaces, 0, Need::Floor(FLOOR))
        );
        for (data, workspaces, unmeasured) in [
            (None, space(FLOOR), Subject::Data),
            (space(FLOOR), None, Subject::Workspaces),
            (None, None, Subject::Data),
        ] {
            assert_eq!(
                decided(data, workspaces, Some(0)),
                Err(Refusal::Unmeasured(unmeasured))
            );
        }
    }

    #[test]
    fn an_admitted_import_reports_both_floors_and_the_estimate() {
        let needs = admit(space(FLOOR + 7), space(FLOOR), Some(7)).unwrap();
        assert_eq!(
            needs,
            Needs {
                data_floor: FLOOR,
                estimate: 7,
                data_required: FLOOR + 7,
                workspaces_floor: FLOOR,
            }
        );
    }

    #[test]
    fn a_shortage_is_quota_exceeded_and_a_failed_measurement_is_not() {
        let workspaces = Refusal::Short {
            subject: Subject::Workspaces,
            available: 7,
            need: Need::Floor(9),
        };
        assert_eq!(
            workspaces.detail(false),
            "quota_exceeded: the project workspaces filesystem has 7 bytes free, under the 9 \
             required by the disk floor; execution not_executed, nothing was changed"
        );
        let data = Refusal::Short {
            subject: Subject::Data,
            available: 7,
            need: Need::Estimated {
                required: 9,
                estimate: 4,
            },
        };
        assert_eq!(
            data.detail(false),
            "quota_exceeded: the data directory filesystem has 7 bytes free, under the 9 \
             required: the disk floor plus an estimate of 4 bytes for this import; \
             execution not_executed, nothing was changed"
        );
        let past = Refusal::Short {
            subject: Subject::Data,
            available: 7,
            need: Need::Uncountable,
        };
        assert!(past.detail(false).starts_with("quota_exceeded: "));
        assert!(past.detail(false).contains("estimate"));
        assert!(past.detail(true).contains("no stored row was changed"));
        assert!(!past.detail(true).contains("nothing was changed"));
        assert_eq!(
            Refusal::Unmeasured(Subject::Data).detail(false),
            "cannot measure free space on the data directory filesystem; \
             execution not_executed, nothing was changed"
        );
    }

    /// Run `check` on a synthetic project, recording which directories it measured.
    fn probed(source: &Path, destination: &Path) -> (Result<(), Refusal>, Vec<PathBuf>) {
        let seen = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let log = seen.clone();
        let _script = seam::script(move |path| {
            log.borrow_mut().push(path.to_owned());
            space(FLOOR + GIB)
        });
        let root = ConfinedDir::open(source).unwrap();
        let answer = check(&root, source, destination, Some(0)).map(drop);
        (answer, seen.take())
    }

    fn project(root: &Path) -> PathBuf {
        let source = root.join("source");
        std::fs::create_dir_all(source.join(".orchestry")).unwrap();
        source
    }

    #[test]
    fn a_missing_path_is_measured_at_its_deepest_existing_directory() {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().canonicalize().unwrap();
        let source = project(&base);
        let destination = base.join("missing/deeper/data");
        assert_eq!(
            probed(&source, &destination),
            (Ok(()), vec![base.clone(), source.join(".orchestry")])
        );
        assert!(!base.join("missing").exists());
        std::fs::create_dir_all(source.join(".orchestry/workspaces")).unwrap();
        std::fs::create_dir_all(&destination).unwrap();
        assert_eq!(
            probed(&source, &destination),
            (
                Ok(()),
                vec![destination.clone(), source.join(".orchestry/workspaces")]
            )
        );
        assert!(!destination.join("orch.lock").exists());
    }

    #[test]
    fn a_path_that_is_not_a_plain_directory_is_not_guessed_around() {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().canonicalize().unwrap();
        let source = project(&base);
        std::fs::write(base.join("file"), "synthetic").unwrap();
        assert_eq!(
            probed(&source, &base.join("file/data")).0,
            Err(Refusal::Unmeasured(Subject::Data))
        );
        std::fs::create_dir(base.join("elsewhere")).unwrap();
        std::os::unix::fs::symlink(base.join("elsewhere"), source.join(".orchestry/workspaces"))
            .unwrap();
        assert_eq!(
            probed(&source, &base.join("data")).0,
            Err(Refusal::Unmeasured(Subject::Workspaces))
        );
    }

    #[test]
    fn an_unreadable_directory_is_unmeasured() {
        if nix::unistd::geteuid().is_root() {
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().canonicalize().unwrap();
        let source = project(&base);
        let closed = base.join("closed");
        std::fs::create_dir(&closed).unwrap();
        std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o000)).unwrap();
        let answer = probed(&source, &closed).0;
        std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(answer, Err(Refusal::Unmeasured(Subject::Data)));
    }

    #[test]
    fn the_real_probe_measures_an_existing_filesystem() {
        let temp = tempfile::tempdir().unwrap();
        let dir = ConfinedDir::open(temp.path()).unwrap();
        let space = measure(&dir, temp.path()).expect("a temporary directory can be measured");
        assert!(space.total_bytes > 0 && space.available_bytes <= space.total_bytes);
    }
}
