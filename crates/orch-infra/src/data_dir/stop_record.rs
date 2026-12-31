//! The record of a stop, `spool/events-at-stop` (R61, R139): the numbers that were handed over and
//! are in no event row and no gap row when an ordered stop ends. Switched off: no daemon calls it.
//!
//! Stored form (escalation E490, decided 2026-12-24): compact UTF-8 JSON with no trailing newline,
//! `{"version":1,"stop":{"lineage":"..","ranges":[{"project":"..","run":"..","first":4,"last":9}]},"checksum":".."}`,
//! where the checksum is the SHA-256, in lower hex, of the `stop` object exactly as it is written
//! there. Ranges are inclusive, sorted by project, run and first number, and those of one run neither
//! overlap nor touch. A file that is not exactly what this code writes for its content fails its check.
//!
//! Calls are synchronous: run them off the async executor, under the data directory's lock.
use super::confined::{ConfinedDir, ConfinedError, FileAccess};
use super::paths::validate_project_id;
use orch_core::store::attention::check_id;
use serde::de::{Deserializer as _, IgnoredAny, MapAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{self, Read, Write};

/// The most bytes the file may hold.
pub const MAX_STOP_RECORD_BYTES: usize = 1024 * 1024;
const NAME: &str = "events-at-stop";
const SCRATCH: &str = "events-at-stop.tmp-";
const VERSION: u32 = 1;
/// The most characters of an unsupported version that a refusal repeats.
const SHOWN_VERSION: usize = 40;

/// One inclusive span of numbers of one run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StopRange {
    pub project: String,
    pub run: String,
    pub first: u64,
    pub last: u64,
}

/// A record that passed its check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StopRecord {
    lineage: String,
    ranges: Vec<StopRange>,
}

impl StopRecord {
    pub fn ranges(&self) -> &[StopRange] {
        &self.ranges
    }

    /// The highest number recorded for the run, or zero: what its counter resumes above (R61).
    pub fn recorded_high(&self, project: &str, run: &str) -> u64 {
        self.ranges
            .iter()
            .filter(|range| range.project == project && range.run == run)
            .map(|range| range.last)
            .max()
            .unwrap_or(0)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StopRecordError {
    #[error(
        "spool/events-at-stop is a version {0} record, which this orch does not read; \
         the orch version that wrote it can start and finish it. The file is unchanged"
    )]
    UnsupportedVersion(String),
    #[error("spool/events-at-stop could not be read; it is unchanged: {0}")]
    Read(#[source] ConfinedError),
    #[error("spool/events-at-stop could not be written: {0}")]
    Write(#[source] ConfinedError),
    #[error(
        "spool/events-at-stop was replaced but spool/ could not be synced, so the new record \
         may not survive a loss of power: {0}"
    )]
    Unsynced(#[source] ConfinedError),
    #[error("a range or the lineage of the stop record is not valid")]
    InvalidRange,
    #[error("the stop record would exceed 1048576 bytes; the earlier record is unchanged")]
    TooLarge,
}

/// What a start found.
#[derive(Debug, PartialEq, Eq)]
pub struct Loaded {
    pub record: Option<StopRecord>,
    /// Records removed because they failed their check or were of another lineage.
    pub removed: usize,
}

/// What a publication did beside publishing.
#[derive(Debug, PartialEq, Eq)]
pub struct Published {
    /// Records replaced because they failed their check or were of another lineage.
    pub replaced: usize,
}

/// Read the record at a start, before any number is given. The scratch of a publication that did
/// not finish is removed unread. A record that fails its check or is of another lineage is removed
/// and counted. An unsupported version or a failed read is an error and leaves the file.
pub fn load(root: &ConfinedDir, lineage: &str) -> Result<Loaded, StopRecordError> {
    let spool = root.open_dir("spool").map_err(StopRecordError::Read)?;
    for name in spool.list().map_err(StopRecordError::Read)? {
        if name.to_str().is_some_and(|name| name.starts_with(SCRATCH)) {
            // Nothing reads scratch, so one that cannot be removed does no harm.
            let _ = spool.remove_file(&name);
        }
    }
    let (record, removed) = match read(&spool, lineage)? {
        Stored::Absent => (None, 0),
        Stored::Record(record) => (Some(record), 0),
        Stored::Unusable => {
            remove(&spool)?;
            (None, 1)
        }
    };
    Ok(Loaded { record, removed })
}

/// Publish `ranges`, merged with the record of this lineage that is already there: written to a
/// scratch file created exclusively (0600) in `spool/`, synced, renamed onto the record, and
/// `spool/` synced. No ranges writes nothing. An earlier record of an unsupported version, or one
/// that cannot be read, is left as it is and nothing is published. A `Write` error leaves the
/// earlier record as it was; after `Unsynced` the merged record is visible and not yet durable.
pub fn publish(
    root: &ConfinedDir,
    lineage: &str,
    ranges: Vec<StopRange>,
) -> Result<Published, StopRecordError> {
    publish_with(root, lineage, ranges, &|_| Ok(()))
}

/// Remove the record, only if it still holds exactly `consumed`. The caller has made the gap rows
/// of those ranges durable against a loss of power (R139); `false` leaves a newer record.
pub(crate) fn retire(
    root: &ConfinedDir,
    consumed: &StopRecord,
    #[cfg(test)] before: &dyn Fn(RetireStep) -> io::Result<()>,
) -> Result<bool, RetireError> {
    let spool = root
        .open_dir("spool")
        .map_err(StopRecordError::Read)
        .map_err(RetireError::Check)?;
    #[cfg(test)]
    before(RetireStep::Read)
        .map_err(|error| RetireError::Check(StopRecordError::Read(error.into())))?;
    match read(&spool, &consumed.lineage).map_err(RetireError::Check)? {
        Stored::Record(current) if current == *consumed => {
            let unlink = || spool.remove_file(NAME);
            #[cfg(test)]
            let unlink = || {
                before(RetireStep::Unlink)?;
                unlink()
            };
            unlink().map_err(RetireError::Unlink)?;
        }
        Stored::Absent => {}
        _ => return Ok(false),
    }
    let sync = || spool.sync();
    #[cfg(test)]
    let sync = || {
        before(RetireStep::SyncDir)?;
        sync()
    };
    sync().map_err(RetireError::SyncDir)?;
    Ok(true)
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum RetireError {
    #[error("could not verify spool/events-at-stop for retirement: {0}")]
    Check(#[source] StopRecordError),
    #[error("could not unlink spool/events-at-stop after durable gap recovery: {0}")]
    Unlink(#[source] ConfinedError),
    #[error(
        "spool/events-at-stop is absent after durable gap recovery, but spool/ sync failed: {0}"
    )]
    SyncDir(#[source] ConfinedError),
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RetireStep {
    Read,
    Unlink,
    SyncDir,
}

fn remove(spool: &ConfinedDir) -> Result<(), StopRecordError> {
    spool.remove_file(NAME).map_err(StopRecordError::Write)?;
    spool.sync().map_err(StopRecordError::Write)
}

/// Where a test fails or kills a publication: before the operation each value names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    Write,
    SyncFile,
    Rename,
    SyncDir,
    Done,
}

pub(crate) fn publish_with(
    root: &ConfinedDir,
    lineage: &str,
    ranges: Vec<StopRange>,
    before: &dyn Fn(Step) -> io::Result<()>,
) -> Result<Published, StopRecordError> {
    if !valid_lineage(lineage) || !ranges.iter().all(StopRange::valid) {
        return Err(StopRecordError::InvalidRange);
    }
    if ranges.is_empty() {
        return Ok(Published { replaced: 0 });
    }
    let spool = root.open_dir("spool").map_err(StopRecordError::Write)?;
    let (mut all, replaced) = match read(&spool, lineage)? {
        Stored::Absent => (Vec::new(), 0),
        Stored::Record(record) => (record.ranges, 0),
        Stored::Unusable => (Vec::new(), 1),
    };
    all.extend(ranges);
    let bytes = encode(&StopRecord {
        lineage: lineage.to_owned(),
        ranges: union(all),
    })?;
    const HEX: [char; 16] = [
        '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'a', 'b', 'c', 'd', 'e', 'f',
    ];
    let scratch = format!("{SCRATCH}{}", nanoid::nanoid!(32, &HEX));
    let renamed = (|| -> Result<(), ConfinedError> {
        let mut file = spool.create_file(&scratch)?;
        before(Step::Write)?;
        file.write_all(&bytes)?;
        before(Step::SyncFile)?;
        file.sync_all()?;
        before(Step::Rename)?;
        spool.rename(&scratch, &spool, NAME)
    })();
    if let Err(error) = renamed {
        // Best effort: the next start removes what stays.
        let _ = spool.remove_file(&scratch);
        return Err(StopRecordError::Write(error));
    }
    (|| -> Result<(), ConfinedError> {
        before(Step::SyncDir)?;
        spool.sync()?;
        before(Step::Done)?;
        Ok(())
    })()
    .map_err(StopRecordError::Unsynced)?;
    Ok(Published { replaced })
}

enum Stored {
    Absent,
    Record(StopRecord),
    /// It fails its check, or it is of another lineage.
    Unusable,
}

fn read(spool: &ConfinedDir, lineage: &str) -> Result<Stored, StopRecordError> {
    let file = match spool.open_file(NAME, FileAccess::Untrusted) {
        Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {
            return Ok(Stored::Absent);
        }
        opened => opened.map_err(StopRecordError::Read)?,
    };
    let mut bytes = Vec::new();
    if !bounded(file, &mut bytes).map_err(|e| StopRecordError::Read(e.into()))? {
        return Ok(Stored::Unusable);
    }
    // The version first: a later one need not have any field of this one.
    match version(&bytes) {
        Some("1") => {}
        Some(other) => return Err(StopRecordError::UnsupportedVersion(shown(other))),
        None => return Ok(Stored::Unusable),
    }
    let Ok(Envelope { stop: record, .. }) = serde_json::from_slice::<Envelope<StopRecord>>(&bytes)
    else {
        return Ok(Stored::Unusable);
    };
    // Only the bytes that this code writes for this content pass. That is the check of the
    // checksum, and it refuses another order or form of the same fields.
    let checked = record.valid() && encode(&record).is_ok_and(|written| written == bytes);
    Ok(if checked && record.lineage == lineage {
        Stored::Record(record)
    } else {
        Stored::Unusable
    })
}

/// Reads the file into `bytes`; `false` for one over the bound. Its length is looked at before
/// anything is reserved, and the read stops one byte past the bound even if the file grows.
fn bounded(file: File, bytes: &mut Vec<u8>) -> io::Result<bool> {
    let length = file.metadata()?.len();
    if length > MAX_STOP_RECORD_BYTES as u64 {
        return Ok(false);
    }
    bytes
        .try_reserve_exact(length as usize)
        .map_err(|_| io::Error::from(io::ErrorKind::OutOfMemory))?;
    file.take(MAX_STOP_RECORD_BYTES as u64 + 1)
        .read_to_end(bytes)?;
    Ok(bytes.len() <= MAX_STOP_RECORD_BYTES)
}

/// The text of the one integer `version` of a complete JSON object, whatever else it holds. It is
/// taken as written, so an integer of any width is one. `None` for anything else, two versions
/// included.
fn version(bytes: &[u8]) -> Option<&str> {
    struct Probe;
    impl<'de> Visitor<'de> for Probe {
        type Value = Option<&'de str>;
        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("an object with one version")
        }
        fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
            let mut found = None;
            let mut count = 0;
            while let Some(key) = map.next_key::<String>()? {
                if key == "version" {
                    count += 1;
                    found = Some(map.next_value::<&'de RawValue>()?.get());
                } else {
                    map.next_value::<IgnoredAny>()?;
                }
            }
            Ok(found.filter(|_| count == 1))
        }
    }
    let mut decoder = serde_json::Deserializer::from_slice(bytes);
    let token = decoder.deserialize_map(Probe).ok()??;
    decoder.end().ok()?;
    let digits = token.strip_prefix('-').unwrap_or(token);
    (!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())).then_some(token)
}

/// An integer token, cut so that a refusal stays short.
fn shown(token: &str) -> String {
    match token.get(..SHOWN_VERSION) {
        Some(start) if token.len() > SHOWN_VERSION => {
            format!("{start}... ({} characters)", token.len())
        }
        _ => token.to_owned(),
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope<S> {
    version: u32,
    stop: S,
    checksum: String,
}

#[derive(Default)]
struct Bounded(Vec<u8>);

impl Write for Bounded {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_STOP_RECORD_BYTES - self.0.len() {
            return Err(io::Error::other("stop record size bound"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct Hashed(Sha256);

impl Write for Hashed {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The whole file for `record`. Neither writer can fail but at the bound.
fn encode(record: &StopRecord) -> Result<Vec<u8>, StopRecordError> {
    let mut hashed = Hashed(Sha256::new());
    serde_json::to_writer(&mut hashed, record).map_err(|_| StopRecordError::TooLarge)?;
    let mut file = Bounded::default();
    let envelope = Envelope {
        version: VERSION,
        stop: record,
        checksum: format!("{:x}", hashed.0.finalize()),
    };
    serde_json::to_writer(&mut file, &envelope).map_err(|_| StopRecordError::TooLarge)?;
    Ok(file.0)
}

fn valid_lineage(lineage: &str) -> bool {
    lineage.len() == 32
        && lineage
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

impl StopRange {
    /// The id rules of a project and of a run, and `1 <= first <= last <= i64::MAX`.
    pub(crate) fn valid(&self) -> bool {
        validate_project_id(&self.project).is_ok()
            && check_id(&self.run).is_ok()
            && (1..=self.last).contains(&self.first)
            && i64::try_from(self.last).is_ok()
    }
}

/// Sorted by project, run and first number, with the overlapping and touching ranges of one run
/// joined. A hole is never bridged. Every `last` is at most `i64::MAX`, so `last + 1` fits.
fn union(mut ranges: Vec<StopRange>) -> Vec<StopRange> {
    ranges.sort_by(|a, b| (&a.project, &a.run, a.first).cmp(&(&b.project, &b.run, b.first)));
    let mut joined: Vec<StopRange> = Vec::with_capacity(ranges.len());
    for range in ranges {
        match joined.last_mut() {
            Some(held)
                if held.project == range.project
                    && held.run == range.run
                    && range.first <= held.last + 1 =>
            {
                held.last = held.last.max(range.last);
            }
            _ => joined.push(range),
        }
    }
    joined
}

impl StopRecord {
    fn valid(&self) -> bool {
        valid_lineage(&self.lineage)
            && self.ranges.iter().all(StopRange::valid)
            && union(self.ranges.clone()) == self.ranges
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::process::ExitStatusExt;
    use std::path::{Path, PathBuf};
    use std::time::{Duration, Instant};

    const LINEAGE: &str = "0123456789abcdef0123456789abcdef";

    struct Fixture {
        temp: tempfile::TempDir,
        root: ConfinedDir,
    }

    impl Fixture {
        fn new() -> Self {
            let temp = tempfile::tempdir().unwrap();
            orch_core::test_support::assert_hermetic(temp.path());
            let root = ConfinedDir::open(temp.path()).unwrap();
            root.create_dir("spool").unwrap();
            Self { temp, root }
        }
        fn path(&self) -> PathBuf {
            self.temp.path().join("spool/events-at-stop")
        }
        fn bytes(&self) -> Vec<u8> {
            std::fs::read(self.path()).unwrap()
        }
        fn plant(&self, bytes: &[u8]) {
            std::fs::write(self.path(), bytes).unwrap();
        }
        fn names(&self) -> Vec<String> {
            let mut names: Vec<_> = std::fs::read_dir(self.temp.path().join("spool"))
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect();
            names.sort();
            names
        }
        fn record(&self) -> StopRecord {
            load(&self.root, LINEAGE).unwrap().record.unwrap()
        }
    }

    fn range(project: &str, run: &str, first: u64, last: u64) -> StopRange {
        StopRange {
            project: project.into(),
            run: run.into(),
            first,
            last,
        }
    }

    fn hex(bytes: &[u8]) -> String {
        format!("{:x}", Sha256::digest(bytes))
    }

    /// A version 1 file around `stop`, with the right checksum of exactly those bytes.
    fn envelope(stop: &str) -> String {
        format!(
            r#"{{"version":1,"stop":{stop},"checksum":"{}"}}"#,
            hex(stop.as_bytes())
        )
    }

    fn stop_of(ranges: &str) -> String {
        format!(r#"{{"lineage":"{LINEAGE}","ranges":[{ranges}]}}"#)
    }

    const ONE: &str = r#"{"project":"p","run":"run","first":4,"last":9}"#;

    #[test]
    fn a_record_is_written_in_the_decided_form() {
        let fx = Fixture::new();
        publish(&fx.root, LINEAGE, vec![range("p", "run", 4, 9)]).unwrap();
        assert_eq!(
            String::from_utf8(fx.bytes()).unwrap(),
            envelope(&stop_of(ONE))
        );
        assert_eq!(
            std::fs::metadata(fx.path()).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(fx.names(), ["events-at-stop"]);
        assert_eq!(fx.record().ranges(), [range("p", "run", 4, 9)]);
    }

    #[test]
    fn no_ranges_writes_no_record() {
        let fx = Fixture::new();
        publish(&fx.root, LINEAGE, Vec::new()).unwrap();
        assert!(fx.names().is_empty());
        assert_eq!(
            load(&fx.root, LINEAGE).unwrap(),
            Loaded {
                record: None,
                removed: 0
            }
        );
    }

    #[test]
    fn merging_unions_ranges_and_never_bridges_a_hole() {
        let fx = Fixture::new();
        publish(
            &fx.root,
            LINEAGE,
            vec![range("p", "run", 20, 25), range("p", "run", 4, 9)],
        )
        .unwrap();
        let second = vec![
            range("p", "run", 10, 12), // touches 4..9
            range("p", "run", 1, 2),   // number 3 stays a hole
            range("q", "run", 4, 9),   // the same run id of another project
            range("p", "run", 22, 30), // overlaps 20..25
            range("p", "run", 23, 24), // inside it
        ];
        publish(&fx.root, LINEAGE, second.clone()).unwrap();
        let expected = [
            range("p", "run", 1, 2),
            range("p", "run", 4, 12),
            range("p", "run", 20, 30),
            range("q", "run", 4, 9),
        ];
        assert_eq!(fx.record().ranges(), expected);
        let bytes = fx.bytes();
        publish(&fx.root, LINEAGE, second).unwrap();
        assert_eq!(fx.bytes(), bytes, "a repeated merge changes nothing");
        let record = fx.record();
        assert_eq!(record.recorded_high("p", "run"), 30);
        assert_eq!(record.recorded_high("q", "run"), 9);
        assert_eq!(record.recorded_high("p", "other"), 0);
    }

    #[test]
    fn the_last_number_merges_without_overflow() {
        let fx = Fixture::new();
        let max = i64::MAX as u64;
        publish(&fx.root, LINEAGE, vec![range("p", "run", max, max)]).unwrap();
        publish(&fx.root, LINEAGE, vec![range("p", "run", 1, max - 1)]).unwrap();
        assert_eq!(fx.record().ranges(), [range("p", "run", 1, max)]);
    }

    #[test]
    fn a_range_or_lineage_outside_the_rules_is_never_written() {
        let fx = Fixture::new();
        let long = "r".repeat(129);
        for bad in [
            range("p", "run", 0, 1),
            range("p", "run", 2, 1),
            range("p", "run", 1, i64::MAX as u64 + 1),
            range("p/q", "run", 1, 1),
            range("p", "", 1, 1),
            range("p", &long, 1, 1),
        ] {
            assert!(
                matches!(
                    publish(&fx.root, LINEAGE, vec![bad.clone()]),
                    Err(StopRecordError::InvalidRange)
                ),
                "{bad:?}"
            );
        }
        assert!(matches!(
            publish(&fx.root, "not-a-lineage", vec![range("p", "run", 1, 1)]),
            Err(StopRecordError::InvalidRange)
        ));
        assert!(fx.names().is_empty());
    }

    /// Ranges of distinct runs whose encoded record is exactly `size` bytes.
    fn ranges_encoding_to(size: usize) -> Vec<StopRange> {
        let item =
            |index: usize, run_length: usize| range("p", &format!("{index:0>run_length$}"), 1, 1);
        let encoded = |ranges: &[StopRange]| {
            envelope(
                &serde_json::to_string(&StopRecord {
                    lineage: LINEAGE.into(),
                    ranges: ranges.to_vec(),
                })
                .unwrap(),
            )
            .len()
        };
        let one = serde_json::to_string(&item(0, 100)).unwrap().len() + 1;
        let mut ranges: Vec<_> = (0..(size - 200) / one - 1).map(|i| item(i, 100)).collect();
        // One or two more runs, their names long enough to take exactly what is left.
        let mut left = size - encoded(&ranges);
        let bare = one - 100;
        let mut index = ranges.len();
        while left > 0 {
            let name = if left > bare + 128 { 100 } else { left - bare };
            ranges.push(item(index, name));
            index += 1;
            left = size - encoded(&ranges);
        }
        ranges
    }

    #[test]
    fn the_size_bound_is_exact_and_a_failed_replacement_keeps_the_record() {
        let fx = Fixture::new();
        let full = ranges_encoding_to(MAX_STOP_RECORD_BYTES);
        publish(&fx.root, LINEAGE, full.clone()).unwrap();
        let bytes = fx.bytes();
        assert_eq!(bytes.len(), MAX_STOP_RECORD_BYTES);
        assert_eq!(fx.record().ranges().len(), full.len());

        // A merge that passes the bound, and a record that alone passes it by one byte.
        assert!(matches!(
            publish(&fx.root, LINEAGE, vec![range("p", "extra", 1, 1)]),
            Err(StopRecordError::TooLarge)
        ));
        assert_eq!(fx.bytes(), bytes, "the earlier record is retained");
        assert_eq!(fx.names(), ["events-at-stop"]);
        let over = ranges_encoding_to(MAX_STOP_RECORD_BYTES + 1);
        let empty = Fixture::new();
        assert!(matches!(
            publish(&empty.root, LINEAGE, over.clone()),
            Err(StopRecordError::TooLarge)
        ));
        assert!(empty.names().is_empty());

        // The same content, one byte too long on disk, fails its check.
        let stop = serde_json::to_string(&StopRecord {
            lineage: LINEAGE.into(),
            ranges: union(over),
        })
        .unwrap();
        let planted = envelope(&stop);
        assert_eq!(planted.len(), MAX_STOP_RECORD_BYTES + 1);
        empty.plant(planted.as_bytes());
        assert_eq!(load(&empty.root, LINEAGE).unwrap().removed, 1);
        assert!(empty.names().is_empty());
    }

    #[test]
    fn an_oversize_file_fails_its_check_before_any_allocation() {
        let fx = Fixture::new();
        // Sparse, one byte over.
        let file = std::fs::File::create(fx.path()).unwrap();
        file.set_len(MAX_STOP_RECORD_BYTES as u64 + 1).unwrap();
        let mut bytes = Vec::new();
        assert!(!bounded(std::fs::File::open(fx.path()).unwrap(), &mut bytes).unwrap());
        assert_eq!(bytes.capacity(), 0, "nothing was reserved");
        assert_eq!(
            load(&fx.root, LINEAGE).unwrap(),
            Loaded {
                record: None,
                removed: 1
            }
        );
        assert!(fx.names().is_empty());
    }

    /// Load and publication both refuse `bytes` as a later version and leave them.
    fn refused_and_kept(bytes: &str, shown: &str) {
        let fx = Fixture::new();
        fx.plant(bytes.as_bytes());
        for error in [
            load(&fx.root, LINEAGE).unwrap_err(),
            publish(&fx.root, LINEAGE, vec![range("p", "run", 1, 1)]).unwrap_err(),
        ] {
            assert!(
                matches!(error, StopRecordError::UnsupportedVersion(..)),
                "{error:?}"
            );
            let text = error.to_string();
            for part in [
                "spool/events-at-stop",
                &format!("version {shown}"),
                "the orch version that wrote it can start and finish it",
            ] {
                assert!(text.contains(part), "{text}");
            }
            assert!(text.len() < 512, "the refusal is bounded: {}", text.len());
        }
        assert!(fx.bytes() == bytes.as_bytes(), "the file is unchanged");
        assert_eq!(fx.names(), ["events-at-stop"]);
    }

    #[test]
    fn an_unsupported_version_is_kept_and_names_the_file_and_the_version() {
        refused_and_kept(r#"{"version":2,"anything":[{"else":1}]}"#, "2");
        refused_and_kept(r#"{"stop":null,"version":0}"#, "0");
        // Every integer, whatever its width.
        for token in [
            "-1",
            "-9223372036854775808",
            "-9223372036854775809",
            "9223372036854775808",
            "18446744073709551615",
            "18446744073709551616",
            "170141183460469231731687303715884105728",
        ] {
            refused_and_kept(&format!(r#" {{"version":{token}}} "#), token);
        }
        // Too wide for any number type, and shown cut.
        let wide = "7".repeat(400);
        refused_and_kept(
            &format!(r#"{{"version":{wide},"stop":{{}}}}"#),
            &format!("{}... (400 characters)", &wide[..40]),
        );
    }

    #[test]
    fn the_widest_version_within_the_bound_is_kept() {
        let frame = r#"{"version":}"#.len();
        let digits = "7".repeat(MAX_STOP_RECORD_BYTES - frame);
        let bytes = format!(r#"{{"version":{digits}}}"#);
        assert_eq!(bytes.len(), MAX_STOP_RECORD_BYTES);
        refused_and_kept(&bytes, &digits[..40]);
        // One byte more and the file fails its check before its version is read.
        let fx = Fixture::new();
        fx.plant(format!(r#"{{"version":{digits}7}}"#).as_bytes());
        assert_eq!(load(&fx.root, LINEAGE).unwrap().removed, 1);
        assert!(fx.names().is_empty());
    }

    #[test]
    fn a_record_that_fails_its_check_is_removed_and_counted() {
        let good = envelope(&stop_of(ONE));
        let checksum = hex(stop_of(ONE).as_bytes());
        let mut bad: Vec<String> = vec![
            String::new(),
            "not json".into(),
            "[]".into(),
            good[..good.len() - 1].into(),
            good.replace(&checksum, &"0".repeat(64)),
            good.replace(&checksum, &checksum.to_uppercase()),
            format!("{good}\n"),
            format!("{good}{good}"),
            good.replacen(':', ": ", 1),
            good.replace(r#""version":1,"#, ""),
            good.replace(r#""version":1,"#, r#""version":"1","#),
            good.replace(r#""version":1,"#, r#""version":1.5,"#),
            good.replace(r#""version":1,"#, r#""version":1.0,"#),
            good.replace(r#""version":1,"#, r#""version":2e0,"#),
            good.replace(r#""version":1,"#, r#""version":1e400,"#),
            good.replace(r#""version":1,"#, r#""version":-,"#),
            good.replace(r#""version":1,"#, r#""version":02,"#),
            good.replace(r#""version":1,"#, r#""version":[2],"#),
            good.replace(r#""version":1,"#, r#""version":1,"version":1,"#),
            good.replace(r#""version":1,"#, r#""version":2,"version":1,"#),
            good.replace(r#""version":1,"#, r#""version":1,"version":2,"#),
            good.replace(r#""version":1,"#, r#""version":1,"more":0,"#),
            format!(r#"[1,{},"{checksum}"]"#, stop_of(ONE)),
        ];
        // Each of these carries the right checksum of what it holds.
        let max = i64::MAX as u64;
        for ranges in [
            r#"{"project":"p","run":"run","first":4,"last":9,"more":0}"#.to_owned(),
            r#"{"project":"p","run":"run","first":4,"first":4,"last":9}"#.to_owned(),
            r#"{"project":"p","run":"run","first":4}"#.to_owned(),
            r#"["p","run",4,9]"#.to_owned(),
            r#"{"project":"p","run":"run","first":0,"last":9}"#.to_owned(),
            r#"{"project":"p","run":"run","first":9,"last":4}"#.to_owned(),
            format!(
                r#"{{"project":"p","run":"run","first":1,"last":{}}}"#,
                max + 1
            ),
            r#"{"project":"p q","run":"run","first":4,"last":9}"#.to_owned(),
            r#"{"project":"p","run":"a/b","first":4,"last":9}"#.to_owned(),
            format!(r#"{ONE},{{"project":"p","run":"run","first":1,"last":2}}"#),
            format!(r#"{ONE},{{"project":"p","run":"run","first":9,"last":12}}"#),
            format!(r#"{ONE},{{"project":"p","run":"run","first":10,"last":12}}"#),
        ] {
            bad.push(envelope(&stop_of(&ranges)));
        }
        for stop in [
            format!(r#"{{"lineage":"{LINEAGE}"}}"#),
            format!(r#"{{"lineage":"{LINEAGE}","ranges":[],"more":0}}"#),
            r#"{"lineage":"short","ranges":[]}"#.to_owned(),
        ] {
            bad.push(envelope(&stop));
        }
        let fx = Fixture::new();
        for bytes in bad {
            fx.plant(bytes.as_bytes());
            assert_eq!(
                load(&fx.root, LINEAGE).unwrap(),
                Loaded {
                    record: None,
                    removed: 1
                },
                "{bytes}"
            );
            assert!(fx.names().is_empty(), "{bytes}");
        }
        // The control: the unaltered bytes pass.
        fx.plant(good.as_bytes());
        assert_eq!(fx.record().ranges(), [range("p", "run", 4, 9)]);
    }

    #[test]
    fn a_record_of_another_lineage_is_removed_and_counted() {
        let fx = Fixture::new();
        let other = "f".repeat(32);
        publish(&fx.root, &other, vec![range("p", "run", 1, 1)]).unwrap();
        assert_eq!(
            load(&fx.root, LINEAGE).unwrap(),
            Loaded {
                record: None,
                removed: 1
            }
        );
        assert!(fx.names().is_empty());
        // At a stop it is replaced, never merged.
        publish(&fx.root, &other, vec![range("p", "run", 1, 1)]).unwrap();
        assert_eq!(
            publish(&fx.root, LINEAGE, vec![range("p", "run", 5, 5)]).unwrap(),
            Published { replaced: 1 }
        );
        assert_eq!(fx.record().ranges(), [range("p", "run", 5, 5)]);
    }

    #[test]
    fn a_failed_read_refuses_and_keeps_the_entry() {
        let fx = Fixture::new();
        std::fs::create_dir(fx.path()).unwrap();
        assert!(matches!(
            load(&fx.root, LINEAGE),
            Err(StopRecordError::Read(_))
        ));
        assert!(matches!(
            publish(&fx.root, LINEAGE, vec![range("p", "run", 1, 1)]),
            Err(StopRecordError::Read(_))
        ));
        assert!(fx.path().is_dir());
        assert_eq!(fx.names(), ["events-at-stop"]);
    }

    #[test]
    fn scratch_left_by_a_publication_is_removed_by_the_next_load() {
        let fx = Fixture::new();
        publish(&fx.root, LINEAGE, vec![range("p", "run", 1, 1)]).unwrap();
        std::fs::write(fx.temp.path().join("spool/events-at-stop.tmp-0a1b"), "half").unwrap();
        std::fs::write(fx.temp.path().join("spool/unrelated"), "kept").unwrap();
        assert_eq!(fx.record().ranges(), [range("p", "run", 1, 1)]);
        assert_eq!(fx.names(), ["events-at-stop", "unrelated"]);
    }

    #[test]
    fn a_failed_step_of_publication_reports_it_and_keeps_a_whole_record() {
        for step in [Step::Write, Step::SyncFile, Step::Rename, Step::SyncDir] {
            let fx = Fixture::new();
            publish(&fx.root, LINEAGE, vec![range("p", "run", 1, 1)]).unwrap();
            let earlier = fx.bytes();
            let result = publish_with(&fx.root, LINEAGE, vec![range("p", "run", 3, 3)], &|at| {
                if at == step {
                    Err(io::Error::other("synthetic"))
                } else {
                    Ok(())
                }
            });
            assert_eq!(fx.names(), ["events-at-stop"], "{step:?}");
            // Only a failed directory sync comes after the rename: the union stands then.
            if step == Step::SyncDir {
                assert!(
                    matches!(result, Err(StopRecordError::Unsynced(_))),
                    "{result:?}"
                );
                assert_eq!(
                    fx.record().ranges(),
                    [range("p", "run", 1, 1), range("p", "run", 3, 3)]
                );
            } else {
                assert!(
                    matches!(result, Err(StopRecordError::Write(_))),
                    "{step:?} {result:?}"
                );
                assert_eq!(fx.bytes(), earlier, "{step:?}");
            }
            publish(&fx.root, LINEAGE, vec![range("p", "run", 5, 5)]).unwrap();
            let record = fx.record();
            assert_eq!(record.ranges().first(), Some(&range("p", "run", 1, 1)));
            assert_eq!(record.recorded_high("p", "run"), 5, "{step:?}");
        }
    }

    const CRASH_AT: &str = "STOP_RECORD_CRASH_AT";
    /// The child's witness: the step it had reached when it killed itself.
    const REACHED: &str = "reached-step";

    /// Ends a crash child as `kill -9` would. Unlike `abort`, it never leaves a core dump behind.
    fn kill_self() -> ! {
        nix::sys::signal::raise(nix::sys::signal::Signal::SIGKILL).unwrap();
        unreachable!("SIGKILL cannot be caught or ignored");
    }

    /// Waits for a crash child, killing and reaping it at `bound`. Passes only one that ended by
    /// its own `SIGKILL` and had written that it was at `step`.
    fn killed_itself_at(
        mut child: std::process::Child,
        root: &Path,
        step: Step,
        bound: Duration,
    ) -> Result<(), String> {
        let deadline = Instant::now() + bound;
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() >= deadline {
                child.kill().unwrap();
                child.wait().unwrap();
                return Err("still running at the bound; killed and reaped".into());
            }
            std::thread::sleep(Duration::from_millis(5));
        };
        if status.signal() != Some(nix::sys::signal::Signal::SIGKILL as i32) {
            return Err(format!("did not kill itself: {status}"));
        }
        match std::fs::read_to_string(root.join(REACHED)) {
            Ok(reached) if reached == format!("{step:?}") => Ok(()),
            reached => Err(format!("killed itself, but not at {step:?}: {reached:?}")),
        }
    }

    #[test]
    fn a_stop_record_is_whole_after_a_kill_at_each_step_of_its_publication() {
        const STEPS: [Step; 5] = [
            Step::Write,
            Step::SyncFile,
            Step::Rename,
            Step::SyncDir,
            Step::Done,
        ];
        if let Ok(at) = std::env::var(CRASH_AT) {
            let home = std::path::PathBuf::from(std::env::var("HOME").unwrap());
            let root = ConfinedDir::open(&home).unwrap();
            // The children that must not pass, then the steps. "99" panics before any.
            let at = match at.as_str() {
                "kill-early" => kill_self(),
                "return-early" => return,
                "hang" => loop {
                    std::thread::park();
                },
                index => STEPS[index.parse::<usize>().unwrap()],
            };
            let _ = publish_with(&root, LINEAGE, vec![range("p", "run", 3, 3)], &|step| {
                if step == at {
                    std::fs::write(home.join(REACHED), format!("{step:?}"))?;
                    kill_self();
                }
                Ok(())
            });
            return;
        }
        const AMPLE: Duration = Duration::from_secs(30);
        // Controls of the check itself: what the child is told, and why it is refused.
        let controls = [
            ("99", AMPLE, "did not kill itself"),
            ("return-early", AMPLE, "did not kill itself"),
            ("kill-early", AMPLE, "killed itself, but not at"),
            ("hang", Duration::from_millis(300), "killed and reaped"),
        ];
        let cases = controls
            .into_iter()
            .map(|(at, bound, refusal)| (at.to_owned(), Step::Rename, bound, Some(refusal)))
            .chain(
                STEPS
                    .into_iter()
                    .enumerate()
                    .map(|(index, step)| (index.to_string(), step, AMPLE, None)),
            );
        for (at, step, bound, refusal) in cases {
            let fx = Fixture::new();
            publish(&fx.root, LINEAGE, vec![range("p", "run", 1, 1)]).unwrap();
            let child = crate::data_dir::spool::tests::crash_command(fx.temp.path())
                .args([
                    "data_dir::stop_record::tests::a_stop_record_is_whole_after_a_kill_at_each_step_of_its_publication",
                    "--exact",
                    "--quiet",
                ])
                .env(CRASH_AT, &at)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .unwrap();
            let outcome = killed_itself_at(child, fx.temp.path(), step, bound);
            if let Some(refusal) = refusal {
                let refused = outcome.expect_err(&at);
                assert!(refused.contains(refusal), "{at}: {refused}");
                continue;
            }
            assert_eq!(outcome, Ok(()), "{step:?}");
            let renamed = matches!(step, Step::SyncDir | Step::Done);
            let mut expected = vec![range("p", "run", 1, 1)];
            if renamed {
                expected.push(range("p", "run", 3, 3));
            }
            assert_eq!(fx.record().ranges(), expected, "{step:?}");
            assert_eq!(fx.names(), ["events-at-stop"], "the scratch is removed");
        }
    }

    #[test]
    fn retirement_removes_only_the_record_that_was_consumed() {
        let fx = Fixture::new();
        publish(&fx.root, LINEAGE, vec![range("p", "run", 1, 1)]).unwrap();
        let first = fx.record();
        publish(&fx.root, LINEAGE, vec![range("p", "run", 3, 3)]).unwrap();
        let bytes = fx.bytes();
        assert!(
            !retire(&fx.root, &first, &|_| Ok(())).unwrap(),
            "a later stop merged"
        );
        assert_eq!(fx.bytes(), bytes);
        assert!(retire(&fx.root, &fx.record(), &|_| Ok(())).unwrap());
        assert!(fx.names().is_empty());
        assert!(
            retire(&fx.root, &first, &|_| Ok(())).unwrap(),
            "already retired"
        );
    }
}
