//! Q1 chronology is independent of source list position and millisecond projections.
//! Variable-length planning values live in one anonymous file, not in the inventory.
use super::memory::ByteRadix;
use super::{ImportRun, preflight::PreflightError};
use std::cmp::Ordering;
use std::fs::{File, Metadata};
use std::io::{self, Write};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Debug, Clone, Copy)]
pub(super) struct Span {
    offset: u64,
    len: usize,
}

struct Input {
    task: Span,
    key: Span,
    attempt: u32,
    position: u64,
}

#[derive(Clone)]
pub(super) struct Planned {
    pub metadata: ImportRun,
    pub branch: Option<Span>,
}

impl Planned {
    /// Exact byte length of the Task branch this Run will load, `Some(0)` for an
    /// empty branch and `None` when no branch is attached. It reads only the
    /// stored span: no allocation, no scratch read.
    pub(super) fn branch_len(&self) -> Option<usize> {
        self.branch.map(|span| span.len)
    }
}

pub(super) struct Planner {
    scratch: Option<Arc<File>>,
    len: u64,
    inputs: Vec<Input>,
    // Task IDs here have already matched their bounded filesystem stems. `finish`
    // puts them in ID byte order, the order the Runs' Task groups arrive in.
    branches: Vec<(String, Span)>,
    exclusions: Vec<PathBuf>,
    candidates: [PathBuf; 3],
}

// Open an unnamed inode with mode 0600 at creation. An anonymous handle
// needs no private directory and cannot leave an artifact on abrupt death.
#[cfg(target_os = "linux")]
fn open_anonymous(parent: &Path) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .mode(0o600)
        .custom_flags(nix::libc::O_TMPFILE | nix::libc::O_EXCL)
        .open(parent)
}

#[cfg(not(target_os = "linux"))]
fn open_anonymous(parent: &Path) -> io::Result<File> {
    use std::os::unix::fs::PermissionsExt;
    Ok(tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o600))
        .tempfile_in(parent)?
        .into_file())
}

impl Planner {
    pub(super) fn new(exclusions: Vec<PathBuf>, candidates: [PathBuf; 3]) -> Self {
        Self {
            scratch: None,
            len: 0,
            inputs: Vec::new(),
            branches: Vec::new(),
            exclusions,
            candidates,
        }
    }

    fn select_scratch(
        &self,
        open: impl Fn(&Path) -> io::Result<File>,
        metadata: impl Fn(&File) -> io::Result<Metadata>,
    ) -> Result<File, PreflightError> {
        // Report the first eligible I/O failure, if any. A later absent or
        // excluded fallback should not hide why the preferred location failed.
        let mut resolve_failure = None;
        let mut eligible_failure = None;
        for parent in &self.candidates {
            let parent = match parent.canonicalize() {
                Ok(path) => path,
                Err(error) => {
                    resolve_failure.get_or_insert(("cannot resolve directory", error.kind()));
                    continue;
                }
            };
            if self.exclusions.iter().any(|path| parent.starts_with(path)) {
                continue;
            }
            let file = match open(&parent) {
                Ok(file) => file,
                Err(error) => {
                    eligible_failure.get_or_insert(("cannot open an anonymous file", error.kind()));
                    continue;
                }
            };
            match metadata(&file) {
                Ok(meta) if meta.nlink() == 0 && meta.mode() & 0o777 == 0o600 => return Ok(file),
                Ok(_) => {
                    eligible_failure.get_or_insert((
                        "file is not anonymous with mode 0600",
                        io::ErrorKind::PermissionDenied,
                    ));
                }
                Err(error) => {
                    eligible_failure.get_or_insert(("cannot inspect anonymous file", error.kind()));
                }
            }
        }
        let (reason, kind) = eligible_failure.or(resolve_failure).unwrap_or((
            "all candidate directories are inside protected import roots",
            io::ErrorKind::PermissionDenied,
        ));
        Err(PreflightError::ScratchUnavailable { reason, kind })
    }

    fn append(&mut self, text: &str) -> Result<Span, PreflightError> {
        if self.scratch.is_none() {
            // Create an exclusive mode-0600 anonymous file. No sidecars or cleanup on
            // cancellation/SIGKILL are needed. Owner's dated R65/R112 exception
            // admits this derived scratch; it is never resumable provenance.
            self.scratch = Some(Arc::new(
                self.select_scratch(open_anonymous, File::metadata)?,
            ));
        }
        let span = Span {
            offset: self.len,
            len: text.len(),
        };
        let mut file = self.scratch.as_ref().expect("created").as_ref();
        file.write_all(text.as_bytes())?;
        self.len += text.len() as u64;
        Ok(span)
    }

    /// Allocate exactly for the branches of `tasks` more Tasks.
    pub(super) fn reserve_branches(&mut self, tasks: usize) {
        self.branches.reserve_exact(tasks);
    }

    pub(super) fn branch(&mut self, id: &str, branch: &str) -> Result<(), PreflightError> {
        let span = self.append(branch)?;
        self.branches.push((id.to_owned(), span));
        Ok(())
    }

    /// Encode a lexicographic field without aliasing embedded NUL. A field
    /// terminator is 00 00 and an original NUL is 00 01; other bytes are exact.
    fn field(&mut self, bytes: &[u8]) -> io::Result<()> {
        let mut buffer = [0; 16384];
        for chunk in bytes.chunks(buffer.len() / 2) {
            if !chunk.contains(&0) {
                self.bytes(chunk)?;
                continue;
            }
            let mut used = 0;
            for &byte in chunk {
                buffer[used] = byte;
                used += 1;
                if byte == 0 {
                    buffer[used] = 1;
                    used += 1;
                }
            }
            self.bytes(&buffer[..used])?;
        }
        self.bytes(&[0, 0])
    }

    fn bytes(&mut self, bytes: &[u8]) -> io::Result<()> {
        let mut file = self.scratch.as_ref().expect("created").as_ref();
        file.write_all(bytes)?;
        self.len += bytes.len() as u64;
        Ok(())
    }

    pub(super) fn run(&mut self, run: &orch_domain::Run) -> Result<(), PreflightError> {
        let task = self.append(&run.task_id)?;
        let offset = self.len;
        self.field(run.task_id.as_bytes())?;
        match instant(&run.started_at) {
            Some((seconds, fraction)) => {
                self.bytes(&[0])?;
                self.bytes(&((seconds.as_second() as u64) ^ (1 << 63)).to_be_bytes())?;
                self.field(fraction.as_bytes())?;
            }
            None => {
                self.bytes(&[1])?;
                self.field(run.started_at.as_bytes())?;
            }
        }
        self.field(run.id.as_bytes())?;
        self.inputs.push(Input {
            task,
            key: Span {
                offset,
                len: (self.len - offset) as usize,
            },
            attempt: run.attempt,
            position: self.inputs.len() as u64 + 1,
        });
        Ok(())
    }

    pub(super) fn file(&self) -> Option<Arc<File>> {
        self.scratch.clone()
    }

    pub(super) fn finish(&mut self) -> io::Result<Vec<Planned>> {
        let Some(file) = &self.scratch else {
            return Ok(Vec::new());
        };
        // Flush delayed allocation failures while check still owns the whole
        // operation, before any destination mutation is admitted.
        file.sync_data()?;
        // Stable and linear in the ID bytes; of a repeated ID the last one stays
        // last and wins below.
        ByteRadix::sort(&mut self.branches, |(id, _)| id.as_bytes());
        // Branches do not participate in the Run radix. Check every stored
        // span separately, including unmatched Tasks, before destination writes.
        // This adds one linear scratch pass with a fixed resident buffer.
        let mut buffer = [0; 16384];
        for (_, span) in &self.branches {
            let mut offset = 0;
            while offset < span.len {
                let n = buffer.len().min(span.len - offset);
                file.read_exact_at(&mut buffer[..n], span.offset + offset as u64)?;
                offset += n;
            }
        }
        let mut comparator = Comparator {
            file,
            left: [0; 16384],
            right: [0; 16384],
        };
        // No existing dependency sorts file spans while retaining arbitrary
        // decimal precision, opaque UTF-8, bounded resident keys and linear
        // work. These binding import compatibility/budget rules require the
        // small stable radix pass below, rather than comparison sorting.
        let order = radix_order(file, &self.inputs)?;
        let max_branch_id_bytes = self
            .branches
            .iter()
            .map(|(id, _)| id.len())
            .max()
            .unwrap_or(0);
        // Task groups arrive in ascending Task ID byte order (`field` keeps a
        // prefix before its extensions), so one forward cursor finds each
        // group's branch.
        let mut next_branch = 0;
        // Fill the final source-order buffer directly. Optional rows followed
        // by collect would rely on iterator specialization to reuse storage.
        let mut result = vec![
            Planned {
                metadata: ImportRun {
                    number: 0,
                    position: 0,
                    attempt: None,
                    branch: None,
                },
                branch: None,
            };
            self.inputs.len()
        ];
        let mut number = 0;
        for (index, &input_index) in order.iter().enumerate() {
            let run = &self.inputs[input_index];
            if index == 0
                || comparator.compare(self.inputs[order[index - 1]].task, run.task)?
                    != Ordering::Equal
            {
                number = 0;
            }
            number += 1;
            let last = match order.get(index + 1) {
                None => true,
                Some(&next) => {
                    comparator.compare(run.task, self.inputs[next].task)? != Ordering::Equal
                }
            };
            // An identity longer than every recorded Task ID cannot match a
            // branch. This is an exact length test, never identity truncation.
            let mut branch = None;
            if last && run.task.len <= max_branch_id_bytes {
                let task = read_text(file, run.task)?;
                while let Some((id, span)) = self.branches.get(next_branch)
                    && *id <= task
                {
                    if *id == task {
                        branch = Some(*span);
                    }
                    next_branch += 1;
                }
            }
            result[input_index] = Planned {
                metadata: ImportRun {
                    number,
                    position: run.position,
                    attempt: None,
                    branch: None,
                },
                branch,
            };
        }
        // An attempt counts once in a Task, on its first Run in chronological
        // order. A stable radix of that order by attempt keeps ranks ascending
        // within one attempt, so one Task's Runs of it are adjacent, the first
        // one first. `rank + 1 - number` is the rank that starts the Task.
        let attempts: Vec<_> = order
            .iter()
            .map(|&i| self.inputs[i].attempt.to_be_bytes())
            .collect();
        let mut previous = None;
        for rank in ByteRadix::order(&attempts, |attempt| attempt.as_slice()) {
            let input = order[rank];
            let task_start = rank + 1 - result[input].metadata.number as usize;
            let key = (attempts[rank], task_start);
            if previous.replace(key) != Some(key) {
                result[input].metadata.attempt = Some(self.inputs[input].attempt);
            }
        }
        // The returned rows no longer need the input spans. Release their
        // allocation rather than keeping a full-capacity empty inventory.
        self.inputs = Vec::new();
        self.branches = Vec::new();
        Ok(result)
    }
}

/// Stable MSD radix over anonymous-file keys. Every common-prefix byte is
/// scanned once per member of its group, then skipped permanently. A partial
/// comparison reads at most BLOCK bytes beyond the differing byte; distribution
/// consumes that byte. Thus total scratch work is O(BLOCK * (K + N)), including
/// all-equal and long common prefixes, not O(K log N). K is encoded key bytes,
/// at most a constant multiple of the checked source bytes. Auxiliary storage is
/// two N-element usize vectors plus an O(N) range stack; buffers are fixed size.
fn radix_order(file: &File, inputs: &[Input]) -> io::Result<Vec<usize>> {
    const BLOCK: usize = 4096;
    let mut order: Vec<usize> = (0..inputs.len()).collect();
    let mut output = vec![0; inputs.len()];
    let mut ranges = vec![(0, inputs.len(), 0)];
    let mut reference = [0; BLOCK];
    let mut candidate = [0; BLOCK];
    while let Some((start, end, mut depth)) = ranges.pop() {
        if end - start < 2 {
            continue;
        }
        let shortest = order[start..end]
            .iter()
            .map(|&i| inputs[i].key.len)
            .min()
            .expect("nonempty");
        // Skip a whole common prefix in blocks. The first block is cached once
        // for the group, rather than reread for every pair of members.
        while depth < shortest {
            let n = BLOCK.min(shortest - depth);
            file.read_exact_at(
                &mut reference[..n],
                inputs[order[start]].key.offset + depth as u64,
            )?;
            let mut common = n;
            for &i in &order[start + 1..end] {
                file.read_exact_at(
                    &mut candidate[..common],
                    inputs[i].key.offset + depth as u64,
                )?;
                if candidate[..common] != reference[..common] {
                    common = candidate[..common]
                        .iter()
                        .zip(&reference)
                        .position(|(a, b)| a != b)
                        .expect("different blocks");
                }
                if common == 0 {
                    break;
                }
            }
            depth += common;
            if common != n {
                break;
            }
        }
        let bucket = |i: usize| -> io::Result<usize> {
            let span = inputs[i].key;
            if depth == span.len {
                return Ok(0);
            }
            let mut byte = [0];
            file.read_exact_at(&mut byte, span.offset + depth as u64)?;
            Ok(byte[0] as usize + 1)
        };
        let mut counts = [0; 257];
        for &i in &order[start..end] {
            counts[bucket(i)?] += 1;
        }
        let mut offsets = [start; 257];
        for b in 1..257 {
            offsets[b] = offsets[b - 1] + counts[b - 1];
        }
        let mut next = offsets;
        for &i in &order[start..end] {
            let b = bucket(i)?;
            output[next[b]] = i;
            next[b] += 1;
        }
        order[start..end].copy_from_slice(&output[start..end]);
        for b in 1..257 {
            if counts[b] > 1 {
                ranges.push((offsets[b], offsets[b] + counts[b], depth + 1));
            }
        }
    }
    Ok(order)
}

struct Comparator<'a> {
    file: &'a File,
    left: [u8; 16384],
    right: [u8; 16384],
}
impl Comparator<'_> {
    fn compare(&mut self, a: Span, b: Span) -> io::Result<Ordering> {
        if a.offset == b.offset && a.len == b.len {
            return Ok(Ordering::Equal);
        }
        let mut offset = 0;
        while offset < a.len.min(b.len) {
            let n = self.left.len().min(a.len.min(b.len) - offset);
            self.file
                .read_exact_at(&mut self.left[..n], a.offset + offset as u64)?;
            self.file
                .read_exact_at(&mut self.right[..n], b.offset + offset as u64)?;
            let order = self.left[..n].cmp(&self.right[..n]);
            if order != Ordering::Equal {
                return Ok(order);
            }
            offset += n;
        }
        Ok(a.len.cmp(&b.len))
    }
}

pub(super) fn read_text(file: &File, span: Span) -> io::Result<String> {
    let mut bytes = vec![0; span.len];
    file.read_exact_at(&mut bytes, span.offset)?;
    String::from_utf8(bytes).map_err(|_| io::Error::other("invalid planner scratch"))
}

/// Validate RFC3339 shape, delegate calendar/offset arithmetic to jiff, and keep
/// the decimal fraction separately. RFC3339 permits more digits than a library's
/// nanosecond timestamp; trimming trailing zeros gives an exact lexical fraction.
fn instant(text: &str) -> Option<(jiff::Timestamp, &str)> {
    let b = text.as_bytes();
    if b.len() < 20
        || b[4] != b'-'
        || b[7] != b'-'
        || !matches!(b[10], b'T' | b't')
        || b[13] != b':'
        || b[16] != b':'
        || ![0..4, 5..7, 8..10, 11..13, 14..16, 17..19]
            .iter()
            .all(|r| b[r.clone()].iter().all(u8::is_ascii_digit))
    {
        return None;
    }
    // A leap-second spelling has no instant on the native UTC timeline.
    if b[17] >= b'6' {
        return None;
    }
    let mut end = 19;
    let fraction = if b[end] == b'.' {
        end += 1;
        let start = end;
        while end < b.len() && b[end].is_ascii_digit() {
            end += 1;
        }
        if start == end {
            return None;
        }
        &text[start..end]
    } else {
        ""
    };
    match &b[end..] {
        [b'Z' | b'z'] => (),
        [b'+' | b'-', a, c, b':', d, e] if [a, c, d, e].iter().all(|v| v.is_ascii_digit()) => {
            let hours = (a - b'0') * 10 + (c - b'0');
            let minutes = (d - b'0') * 10 + (e - b'0');
            if hours > 23 || minutes > 59 {
                return None;
            }
        }
        _ => return None,
    }
    // Parse a whole-second spelling, avoiding rounding or precision loss.
    let whole = format!("{}{}", &text[..19], &text[end..]);
    let time: jiff::Timestamp = whole.parse().ok()?;
    Some((time, fraction.trim_end_matches('0')))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, BTreeSet};

    fn planner() -> Planner {
        Planner::new(Vec::new(), std::array::from_fn(|_| std::env::temp_dir()))
    }

    fn run(id: &str, task: &str, started: &str, attempt: u32) -> orch_domain::Run {
        serde_json::from_value(serde_json::json!({
            "id":id,"task_id":task,"agent_id":"missing","attempt":attempt,
            "status":"succeeded","started_at":started,"workspace_path":"/never/open","prompt":"x"
        }))
        .unwrap()
    }

    #[test]
    fn finish_releases_input_storage_and_keeps_stable_ties_in_source_order() {
        let mut plan = planner();
        plan.branch("task", "last-branch").unwrap();
        // Equal complete keys must retain source order, including which
        // duplicate attempt counts and which row receives the final branch.
        for attempt in [7, 7, 9] {
            plan.run(&run("same", "task", "opaque", attempt)).unwrap();
        }
        let file = plan.file().unwrap();
        assert!(plan.inputs.capacity() >= 3);
        let rows = plan.finish().unwrap();
        assert_eq!(
            plan.inputs.capacity(),
            0,
            "finished planner retains its full input allocation"
        );
        assert_eq!(rows.len(), 3);
        for (row, (number, position, attempt)) in
            rows.iter()
                .zip([(1, 1, Some(7)), (2, 2, None), (3, 3, Some(9))])
        {
            assert_eq!(
                (
                    row.metadata.number,
                    row.metadata.position,
                    row.metadata.attempt
                ),
                (number, position, attempt)
            );
            assert!(row.metadata.branch.is_none());
        }
        assert!(rows[0].branch.is_none());
        assert!(rows[1].branch.is_none());
        assert_eq!(
            read_text(&file, rows[2].branch.unwrap()).unwrap(),
            "last-branch"
        );
        assert!(plan.finish().unwrap().is_empty());
    }

    #[test]
    fn task_branches_and_run_ordering_keys_share_scratch_without_resident_copies() {
        const TASKS: usize = 12;
        let text = "é".repeat(65_536);
        let opaque_first = format!("{text}a");
        let opaque_last = format!("{text}z");
        let long_task = format!("{text}missing");
        let mut plan = planner();
        for i in 0..TASKS {
            let id = format!("task_{i:02}");
            plan.branch(&id, &format!("{text}branch-{i:02}")).unwrap();
            // Source order intentionally disagrees with chronology. Reusing the
            // attempt also checks that only the chronologically first Run counts.
            plan.run(&run("run_a", &id, &opaque_last, 3)).unwrap();
            plan.run(&run("run_z", &id, &opaque_first, 3)).unwrap();
        }
        plan.run(&run("run_unmatched", &long_task, "opaque", 3))
            .unwrap();

        // Keep these patterns exhaustive. A new resident owner must be included
        // in the accounting. Candidate paths are fixed per invocation.
        // The only owned variable-length planning keys here are the bounded
        // Task file stems in the branch list, independent of value sizes.
        let Planner {
            scratch,
            len,
            inputs,
            branches,
            exclusions,
            candidates,
        } = &plan;
        let _: &Vec<Input> = inputs;
        let _: &Vec<(String, Span)> = branches;
        assert!(exclusions.is_empty());
        assert_eq!(
            candidates,
            &[
                std::env::temp_dir(),
                std::env::temp_dir(),
                std::env::temp_dir()
            ]
        );
        assert_eq!(
            branches.iter().map(|(id, _)| id.len()).sum::<usize>(),
            TASKS * 7
        );
        assert_eq!(
            branches.iter().map(|(_, span)| span.len).sum::<usize>(),
            TASKS * (text.len() + 9)
        );
        assert_eq!(inputs.len(), 2 * TASKS + 1);
        let mut key_bytes = 0;
        for (i, input) in inputs.iter().enumerate() {
            let Input {
                task,
                key,
                attempt,
                position,
            } = input;
            let Span {
                offset: task_offset,
                len: task_len,
            } = task;
            let Span {
                offset: key_offset,
                len: key_len,
            } = key;
            let expected_task_len = if i < 2 * TASKS { 7 } else { long_task.len() };
            assert_eq!(*task_len, expected_task_len);
            assert_eq!(*task_offset + *task_len as u64, *key_offset);
            assert_eq!(*attempt, 3);
            assert_eq!(*position, i as u64 + 1);
            key_bytes += key_len;
        }
        assert!(key_bytes > (2 * TASKS + 1) * text.len());
        let file = Arc::clone(scratch.as_ref().unwrap());
        assert_eq!(file.metadata().unwrap().len(), *len);

        let rows = plan.finish().unwrap();
        assert!(plan.branches.is_empty());
        assert_eq!(rows.len(), 2 * TASKS + 1);
        let (pairs, _) = rows.as_chunks::<2>();
        for (i, pair) in pairs.iter().enumerate() {
            let Planned { metadata, branch } = &pair[0];
            assert_eq!((metadata.number, metadata.attempt), (2, None));
            assert!(metadata.branch.is_none());
            assert_eq!(
                read_text(&file, branch.unwrap()).unwrap(),
                format!("{text}branch-{i:02}")
            );
            let Planned { metadata, branch } = &pair[1];
            assert_eq!((metadata.number, metadata.attempt), (1, Some(3)));
            assert!(metadata.branch.is_none() && branch.is_none());
        }
        assert_eq!(rows[2 * TASKS].metadata.number, 1);
        assert!(rows[2 * TASKS].branch.is_none());
    }

    #[test]
    fn long_prefixes_keep_full_task_fraction_and_opaque_order_with_lazy_branch() {
        let prefix = "é".repeat(40_000);
        let a = format!("{prefix}a");
        let b = format!("{prefix}b");
        let zeros = "0".repeat(80_000);
        let fraction_a = format!("2026-01-01T00:00:00.{zeros}1Z");
        let fraction_b = format!("2026-01-01T01:00:00.{zeros}10+01:00");
        let mut plan = planner();
        plan.branch(&a, &format!("{prefix}branch\n")).unwrap();
        for (id, task, started, attempt) in [
            ("run_z", a.as_str(), fraction_b.as_str(), 0),
            ("run_a", a.as_str(), fraction_a.as_str(), 0),
            ("run_c", a.as_str(), b.as_str(), 0),
            ("run_d", a.as_str(), a.as_str(), 7),
            ("run_b", b.as_str(), a.as_str(), 0),
        ] {
            plan.run(&run(id, task, started, attempt)).unwrap();
        }
        let file = plan.file().unwrap();
        let result: BTreeMap<_, _> = ["run_z", "run_a", "run_c", "run_d", "run_b"]
            .into_iter()
            .zip(plan.finish().unwrap())
            .collect();
        let expected = [
            ("run_z", 2, 1, None),
            ("run_a", 1, 2, Some(0)),
            ("run_c", 4, 3, None),
            ("run_d", 3, 4, Some(7)),
            ("run_b", 1, 5, Some(0)),
        ];
        for (id, number, position, attempt) in expected {
            let planned = &result[id];
            assert_eq!(planned.metadata.number, number);
            assert_eq!(planned.metadata.position, position);
            assert_eq!(planned.metadata.attempt, attempt);
            assert!(planned.metadata.branch.is_none());
            assert_eq!(planned.branch.is_some(), id == "run_c");
        }
        assert_eq!(
            read_text(&file, result["run_c"].branch.unwrap()).unwrap(),
            format!("{prefix}branch\n")
        );
    }

    #[test]
    fn radix_delimiters_preserve_embedded_nul_prefixes_and_full_id_ties() {
        let mut plan = planner();
        for (id, task, started) in [
            ("run_z", "task", "\0"),
            ("run_a", "task", "\0"),
            ("run_b", "task", "\0\0"),
            ("run_c", "task\0", "a"),
            ("run_d", "task\0b", "a"),
            ("run_e", "task\0", "a"),
        ] {
            plan.run(&run(id, task, started, 0)).unwrap();
        }
        let result: BTreeMap<_, _> = ["run_z", "run_a", "run_b", "run_c", "run_d", "run_e"]
            .into_iter()
            .zip(plan.finish().unwrap())
            .collect();
        for (id, number, counted) in [
            ("run_a", 1, true),
            ("run_z", 2, false),
            ("run_b", 3, false),
            ("run_c", 1, true),
            ("run_e", 2, false),
            ("run_d", 1, true),
        ] {
            assert_eq!(result[id].metadata.number, number, "{id}");
            assert_eq!(result[id].metadata.attempt.is_some(), counted, "{id}");
        }
    }

    #[test]
    fn branches_given_in_any_order_reach_only_the_last_run_of_their_exact_task() {
        // Byte-order neighbours: a prefix, an embedded NUL and an extension.
        let tasks = ["b", "a", "a\0", "a-b", "ab", "d"];
        let mut plan = planner();
        for (task, branch) in [
            ("zz", "unmatched-after"),
            ("ab", "of-ab"),
            ("a", "replaced"),
            ("c", "unmatched-between"),
            ("", "unmatched-before"),
            ("a\0", "of-a-nul"),
            ("b", "of-b"),
            ("a", "of-a"),
        ] {
            plan.branch(task, branch).unwrap();
        }
        for (i, task) in tasks.iter().enumerate() {
            plan.run(&run(&format!("run_{i}_z"), task, "2026-01-02T00:00:00Z", 0))
                .unwrap();
            plan.run(&run(&format!("run_{i}_a"), task, "2026-01-01T00:00:00Z", 1))
                .unwrap();
        }
        let file = plan.file().unwrap();
        let rows = plan.finish().unwrap();
        let branches: Vec<_> = rows
            .iter()
            .map(|row| row.branch.map(|span| read_text(&file, span).unwrap()))
            .collect();
        let expected = [
            Some("of-b"),
            Some("of-a"),
            Some("of-a-nul"),
            None,
            Some("of-ab"),
            None,
        ];
        for (i, expected) in expected.into_iter().enumerate() {
            assert_eq!(branches[2 * i].as_deref(), expected, "{:?}", tasks[i]);
            assert_eq!(branches[2 * i + 1], None, "{:?}", tasks[i]);
        }
    }

    #[test]
    fn attempts_and_numbers_match_a_set_per_task_in_chronological_order() {
        let tasks = ["t", "t\0", "ta", "u"];
        let attempts = [0, 1, 256, 1 << 24, u32::MAX];
        let mut plan = planner();
        // (task, second, source index, attempt): coprime strides scatter tasks,
        // times and attempts over the source order, with repeats of each.
        let mut source = Vec::new();
        for i in 0..240usize {
            let task = tasks[(i * 7 + i / 11) % tasks.len()];
            let second = (i * 37) % 53;
            let attempt = attempts[(i * 13 + i / 17) % attempts.len()];
            let started = format!("2026-01-01T00:00:{second:02}Z");
            plan.run(&run(&format!("run_{i:03}"), task, &started, attempt))
                .unwrap();
            source.push((task, second, i, attempt));
        }
        let rows = plan.finish().unwrap();
        let mut chronological = source.clone();
        chronological.sort();
        let mut numbers = BTreeMap::new();
        let mut seen = BTreeSet::new();
        for (task, _, index, attempt) in chronological {
            let number = numbers.entry(task).or_insert(0u64);
            *number += 1;
            let counted = seen.insert((task, attempt)).then_some(attempt);
            assert_eq!(rows[index].metadata.number, *number, "{index}");
            assert_eq!(rows[index].metadata.attempt, counted, "{index}");
        }
    }

    #[test]
    fn every_branch_is_checked_even_without_a_matching_run() {
        for with_run in [false, true] {
            let mut plan = planner();
            if with_run {
                plan.run(&run("run_a", "different_task", "opaque", 0))
                    .unwrap();
            }
            plan.branch("unmatched_task", &"é".repeat(40_000)).unwrap();
            let file = plan.file().unwrap();
            file.set_len(file.metadata().unwrap().len() - 1).unwrap();
            assert_eq!(
                plan.finish().err().unwrap().kind(),
                io::ErrorKind::UnexpectedEof
            );
        }
    }

    #[test]
    fn branch_len_is_the_exact_span_length_without_reading_scratch() {
        let mut plan = planner();
        // Distinct Tasks: a multi-byte branch (bytes, not chars), an empty
        // branch, and a Task whose Run has no recorded branch.
        plan.branch("task_utf8", "é\u{1F980}x").unwrap();
        plan.branch("task_empty", "").unwrap();
        let runs = [
            ("run_utf8", "task_utf8"),
            ("run_empty", "task_empty"),
            ("run_none", "task_without_branch"),
        ];
        for (id, task) in runs {
            plan.run(&run(id, task, "opaque", 0)).unwrap();
        }
        let file = plan.file().unwrap();
        let result: BTreeMap<_, _> = runs
            .into_iter()
            .map(|(id, _)| id)
            .zip(plan.finish().unwrap())
            .collect();
        assert_eq!(result["run_utf8"].branch_len(), Some(2 + 4 + 1));
        assert_eq!(result["run_empty"].branch_len(), Some(0));
        assert!(result["run_empty"].branch.is_some());
        assert_eq!(result["run_none"].branch_len(), None);
        // The accessor must agree with what a later load actually reads.
        let span = result["run_utf8"].branch.unwrap();
        assert_eq!(read_text(&file, span).unwrap().len(), 7);
        // Truncating the scratch cannot change the stored length: nothing is read.
        file.set_len(0).unwrap();
        assert_eq!(result["run_utf8"].branch_len(), Some(7));
        assert_eq!(result["run_none"].branch_len(), None);
    }

    #[test]
    fn branch_len_reports_a_branch_longer_than_the_scratch_chunk_exactly() {
        let long = "é".repeat(40_000) + "z";
        let mut plan = planner();
        plan.branch("task", &long).unwrap();
        plan.run(&run("run_a", "task", "opaque", 0)).unwrap();
        let rows = plan.finish().unwrap();
        assert_eq!(rows[0].branch_len(), Some(long.len()));
        assert_eq!(long.len(), 80_001);
    }

    #[test]
    fn scratch_falls_through_open_and_metadata_errors() {
        use std::cell::{Cell, RefCell};

        let root = tempfile::tempdir().unwrap();
        let candidates = ["not-a-directory", "metadata-unavailable", "usable"]
            .map(|name| root.path().join(name));
        std::fs::write(&candidates[0], "synthetic").unwrap();
        for directory in &candidates[1..] {
            std::fs::create_dir(directory).unwrap();
        }
        let attempts = RefCell::new(Vec::new());
        let first_metadata = Cell::new(true);
        let plan = Planner::new(Vec::new(), candidates.clone());
        let file = plan
            .select_scratch(
                |parent| {
                    attempts.borrow_mut().push(parent.to_owned());
                    open_anonymous(parent)
                },
                |file| {
                    if first_metadata.replace(false) {
                        return Err(io::Error::other("synthetic metadata failure"));
                    }
                    file.metadata()
                },
            )
            .unwrap();
        assert_eq!(
            attempts.into_inner(),
            candidates.map(|p| p.canonicalize().unwrap())
        );
        let metadata = file.metadata().unwrap();
        assert_eq!(metadata.nlink(), 0);
        assert_eq!(metadata.mode() & 0o777, 0o600);
        for directory in &plan.candidates[1..] {
            assert_eq!(std::fs::read_dir(directory).unwrap().count(), 0);
        }
    }

    #[test]
    fn scratch_skips_linked_metadata_and_returns_the_next_safe_inode() {
        use std::cell::{Cell, RefCell};
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir().unwrap();
        let candidates = ["linked", "usable", "unused"].map(|name| {
            let directory = root.path().join(name);
            std::fs::create_dir(&directory).unwrap();
            directory.canonicalize().unwrap()
        });
        let linked = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o600))
            .tempfile_in(&candidates[0])
            .unwrap();
        let linked_metadata = linked.as_file().metadata().unwrap();
        assert_eq!(
            (linked_metadata.nlink(), linked_metadata.mode() & 0o777),
            (1, 0o600)
        );

        let fallback = open_anonymous(&candidates[1]).unwrap();
        let fallback_metadata = fallback.metadata().unwrap();
        let attempts = RefCell::new(Vec::new());
        let first_metadata = Cell::new(true);
        let plan = Planner::new(Vec::new(), candidates.clone());
        let selected = plan
            .select_scratch(
                |parent| {
                    attempts.borrow_mut().push(parent.to_owned());
                    if parent == candidates[1].as_path() {
                        fallback.try_clone()
                    } else {
                        open_anonymous(parent)
                    }
                },
                |file| {
                    // Report successful metadata from a linked file on the first attempt.
                    if first_metadata.replace(false) {
                        linked.as_file().metadata()
                    } else {
                        file.metadata()
                    }
                },
            )
            .unwrap();

        assert_eq!(attempts.into_inner().as_slice(), &candidates[..2]);
        let actual = selected.metadata().unwrap();
        assert_eq!(
            (
                actual.dev(),
                actual.ino(),
                actual.nlink(),
                actual.mode() & 0o777
            ),
            (fallback_metadata.dev(), fallback_metadata.ino(), 0, 0o600)
        );
    }

    #[test]
    fn scratch_never_opens_candidates_aliasing_protected_roots() {
        let root = tempfile::tempdir().unwrap();
        let mut exclusions = Vec::new();
        let candidates = ["source", "destination", "data-home"].map(|name| {
            let protected = root.path().join(name);
            let child = protected.join("scratch");
            std::fs::create_dir_all(&child).unwrap();
            exclusions.push(protected.canonicalize().unwrap());
            let alias = root.path().join(format!("{name}-alias"));
            std::os::unix::fs::symlink(child, &alias).unwrap();
            alias
        });
        let plan = Planner::new(exclusions, candidates);
        let error = plan
            .select_scratch(|_| panic!("opened a protected directory"), File::metadata)
            .unwrap_err();
        assert!(matches!(
            error,
            PreflightError::ScratchUnavailable {
                reason: "all candidate directories are inside protected import roots",
                ..
            }
        ));
    }

    #[test]
    fn scratch_is_anonymous_mode_0600_and_short_reads_fail_planning() {
        let mut plan = planner();
        plan.run(&run("run_a", "task", "long-prefix-a", 0)).unwrap();
        plan.run(&run("run_b", "task", "long-prefix-b", 0)).unwrap();
        let file = plan.file().unwrap();
        let metadata = file.metadata().unwrap();
        assert_eq!(metadata.nlink(), 0);
        assert_eq!(metadata.mode() & 0o777, 0o600);
        file.set_len(0).unwrap();
        assert_eq!(
            plan.finish().err().unwrap().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }
}
