//! The invocation ledger on the event path (E38 G1): admission, release, the lent
//! batch, backpressure and the distinct refusal. Every source is a private temporary
//! directory of invented content.
use super::*;
use crate::import::event::{Decode, charge};
use crate::import::memory::{Budget, Mechanism, MemoryLimit, Phase};
use std::fs;

/// Event authentication keeps one record per 64 KiB block of an event file, for
/// as long as the prepared import; every file here is one block.
const AUTH: u64 = 40;

const LINE: &str = r#"{"timestamp":"t","type":"done","data":{"k":[1,2,3]}}"#;

fn budget(bytes: u64) -> Budget {
    Budget::new(bytes.to_string().parse::<MemoryLimit>().unwrap())
}
fn project(files: &[(&str, usize)]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let runs = dir.path().join(".orchestry/runs");
    fs::create_dir_all(&runs).unwrap();
    for (name, events) in files {
        fs::write(
            runs.join(format!("{name}.jsonl")),
            format!("{LINE}\n").repeat(*events),
        )
        .unwrap();
    }
    dir
}
async fn prepared(
    dir: &tempfile::TempDir,
    budget: &Budget,
) -> Result<PreparedImport, PreflightError> {
    prepare(
        dir.path().to_owned(),
        Options::new(budget.clone()),
        Arc::new(SystemProbe),
    )
    .await
}
/// What a prepared import keeps on the ledger for its state and native-row
/// catalogues until it drops (the finish step reads them again). Measured with
/// ample room, so the exact-fit tests do not depend on the trie's layout.
async fn kept(dir: &tempfile::TempDir) -> u64 {
    let ample = budget(1 << 30);
    let prepared = prepared(dir, &ample).await.unwrap();
    let kept = (1 << 30) - ample.remaining().unwrap() - AUTH;
    drop(prepared);
    assert_eq!(ample.remaining().unwrap(), 1 << 30);
    kept
}
/// What the listing of `project()` is charged: `704 + 6 x name bytes` for each entry of
/// `.orchestry` and of its directories. Preflight keeps it until the prepared value drops.
fn listing(dir: &tempfile::TempDir) -> u64 {
    fn level(path: &std::path::Path, depth: u32) -> u64 {
        fs::read_dir(path)
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                let name = entry.file_name().len();
                let own = source::Metadata::entry_charge(name).unwrap();
                let below = if depth > 0 && entry.file_type().unwrap().is_dir() {
                    level(&entry.path(), depth - 1)
                } else {
                    0
                };
                own + below
            })
            .sum()
    }
    level(&dir.path().join(".orchestry"), 1)
}
fn row() -> u64 {
    <orch_domain::RunEvent as Decode>::retained_bytes(LINE.len()).unwrap()
}
fn row_with_scratch() -> u64 {
    row() + <orch_domain::RunEvent as Decode>::transient_bytes(LINE.len()).unwrap()
}
fn line_working() -> u64 {
    charge::line_working(&crate::import::document::Limits::EVENT).unwrap()
}
fn slots() -> u64 {
    (std::mem::size_of::<crate::import::ImportEvent<orch_domain::RunEvent>>() * 64) as u64
}
fn headroom() -> u64 {
    events::event_worst().unwrap() + events::WRITER_STEP_BYTES
}

#[tokio::test]
async fn a_lent_batch_is_charged_until_the_next_call_and_everything_returns() {
    let dir = project(&[("run_a", 5)]);
    let b = budget(1 << 30);
    let kept = kept(&dir).await;
    assert!(
        kept >= listing(&dir),
        "the prepared import keeps the listing charge until it drops"
    );
    let prepared = prepared(&dir, &b).await.unwrap();
    let base = (1 << 30) - AUTH - kept;
    assert_eq!(
        b.remaining().unwrap(),
        base,
        "preflight released its own charges but the file's authentication records and the catalogues"
    );
    let mut stream = prepared.open_events(0).unwrap();
    assert_eq!(b.remaining().unwrap(), base - line_working());
    let batch = stream.next_batch().unwrap().unwrap();
    assert_eq!(batch.items.len(), 5);
    let held = slots() + 5 * row();
    assert_eq!(b.remaining().unwrap(), base - line_working() - held);
    // Consuming the batch does not release it: the stream keeps it until the next call.
    drop(batch);
    assert_eq!(b.remaining().unwrap(), base - line_working() - held);
    assert!(stream.next_batch().unwrap().is_none());
    assert_eq!(b.remaining().unwrap(), base - line_working());
    drop(stream);
    assert_eq!(b.remaining().unwrap(), base);
    drop(prepared);
    assert_eq!(b.remaining().unwrap(), 1 << 30);
}

#[tokio::test]
async fn batches_end_early_when_the_ledger_cannot_also_admit_the_next_event_and_the_writer() {
    const K: u64 = 9;
    let dir = project(&[("run_a", 200)]);
    // After the slots, remaining is `headroom + K rows`: the batch may take K + 1 rows.
    let kept = kept(&dir).await;
    let b = budget(AUTH + kept + line_working() + slots() + headroom() + K * row());
    let prepared = prepared(&dir, &b).await.unwrap();
    let mut stream = prepared.open_events(0).unwrap();
    let (mut sizes, mut lines, mut eofs) = (Vec::new(), Vec::new(), Vec::new());
    while let Some(batch) = stream.next_batch().unwrap() {
        assert_eq!(batch.offset, lines.len() as u64);
        sizes.push(batch.items.len());
        for item in &batch.items {
            if let crate::import::ImportEvent::Event { line, .. } = item {
                lines.push(*line);
            }
        }
        eofs.push(batch.eof);
    }
    // The end of the file is only seen by a pull, so the last batch may be empty.
    assert_eq!(eofs.iter().filter(|eof| **eof).count(), 1);
    assert_eq!(eofs.last(), Some(&true));
    assert!(sizes.iter().all(|n| *n <= 10), "{sizes:?}");
    assert_eq!(sizes[0], K as usize + 1);
    assert!(
        sizes.len() > 200 / 64 + 1,
        "smaller batches than a free ledger would make"
    );
    assert_eq!(
        lines,
        (1..=200).collect::<Vec<u64>>(),
        "every event, in order, once"
    );
}

#[tokio::test]
async fn an_empty_batch_that_cannot_admit_one_event_is_a_memory_refusal() {
    let dir = project(&[("run_a", 3)]);
    // Preflight needs only the row and its scratch; the import step also needs the slots.
    let need = AUTH + kept(&dir).await + line_working() + slots() + row_with_scratch();
    let b = budget(need - 1);
    let prepared = prepared(&dir, &b).await.unwrap();
    assert!(!prepared.report.refused(), "{:?}", prepared.report.refusals);
    let mut stream = prepared.open_events(0).unwrap();
    let Err(PreflightError::Memory(failure)) = stream.next_batch() else {
        panic!("expected a memory refusal");
    };
    assert_eq!(
        (failure.limit, failure.observed, failure.mechanism),
        (need - 1, Some(need), Mechanism::Orch)
    );
    assert_eq!(
        b.remaining().unwrap(),
        need - 1 - AUTH - kept(&dir).await - line_working(),
        "nothing leaked"
    );
    assert!(
        stream.next_batch().unwrap().is_none(),
        "the stream is finished"
    );

    // Exactly the need is admitted: the ledger holds one row at a time, so the three
    // events arrive in three batches of one, in order.
    let b = budget(need);
    let prepared = self::prepared(&dir, &b).await.unwrap();
    let mut stream = prepared.open_events(0).unwrap();
    let mut lines = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        assert!(batch.items.len() <= 1);
        for item in batch.items {
            if let crate::import::ImportEvent::Event { line, .. } = item {
                lines.push(line);
            }
        }
    }
    assert_eq!(lines, [1, 2, 3]);
}

/// The structural check's working set for a line of `len` bytes (`check_json` holds it
/// while it runs): what the stream reserves before the check, ahead of any row.
fn structural(len: usize) -> u64 {
    crate::import::document::check_json_working(len, crate::import::document::Limits::EVENT)
        .unwrap()
}

#[tokio::test]
async fn the_write_and_resume_stream_refuses_on_the_structural_reservation_before_any_row() {
    // Resume reads a file from its first line again, so it takes this path too.
    let dir = project(&[("run_a", 3)]);
    const LIMIT: u64 = 1 << 30;
    let b = budget(LIMIT);
    let prepared = prepared(&dir, &b).await.unwrap();
    assert!(!prepared.report.refused(), "{:?}", prepared.report.refusals);
    let mut stream = prepared.open_events(0).unwrap();
    // Leave the batch its slots and one byte less than the structural check needs. The
    // first item of a batch has no headroom test before it, so the structural
    // reservation is the first thing it asks for after the slots.
    let need = slots() + structural(LINE.len());
    let room = b.remaining().unwrap();
    let hog = b.reserve(Mechanism::Orch, room - need + 1).unwrap();
    let Err(PreflightError::Memory(failure)) = stream.next_batch() else {
        panic!("expected a memory refusal");
    };
    assert_eq!(
        (failure.limit, failure.observed, failure.mechanism),
        (LIMIT, Some(LIMIT + 1), Mechanism::Orch),
        "the refusal names the structural reservation, not the row's"
    );
    assert_eq!(b.remaining().unwrap(), need - 1, "nothing leaked");
    assert!(stream.next_batch().unwrap().is_none());
    drop(hog);

    // One byte more and the structural reservation is granted; it is the row that does not fit.
    let b = budget(LIMIT);
    let prepared = self::prepared(&dir, &b).await.unwrap();
    let mut stream = prepared.open_events(0).unwrap();
    let room = b.remaining().unwrap();
    let hog = b.reserve(Mechanism::Orch, room - need).unwrap();
    let Err(PreflightError::Memory(failure)) = stream.next_batch() else {
        panic!("expected a memory refusal");
    };
    assert_eq!(
        failure.observed,
        Some(LIMIT - need + slots() + row_with_scratch()),
        "the structural reservation was granted and released before the row's"
    );
    drop(hog);
}

#[tokio::test]
async fn preflight_refuses_on_the_structural_reservation_of_a_line_that_is_not_an_event() {
    let dir = tempfile::tempdir().unwrap();
    let runs = dir.path().join(".orchestry/runs");
    fs::create_dir_all(&runs).unwrap();
    // One damaged line, which is a gap on a ledger that can hold the check's working set.
    fs::write(runs.join("run_a.jsonl"), "not json\n").unwrap();
    // One byte below the stream's buffers and the check's working set. Every other
    // charge the preflight holds only adds to the need, so the refusal does not depend on them.
    let limit = line_working() + structural("not json".len()) - 1;
    let b = budget(limit);
    let report = preflight(
        dir.path().to_owned(),
        Options::new(b.clone()),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    let rules: Vec<_> = report
        .refusals
        .listed
        .iter()
        .map(|f| (f.path.as_str(), f.rule))
        .collect();
    assert_eq!(rules, [("runs/run_a.jsonl", "memory_budget")]);
    let finding = &report.refusals.listed[0];
    assert_eq!(finding.limit, Some(limit));
    assert_eq!(
        (finding.mechanism, finding.phase),
        (Some(Mechanism::Orch), Some(Phase::PreWrite))
    );
    assert_eq!(report.counts.run_event_files, 0, "the scan stopped there");
    assert_eq!(b.remaining().unwrap(), limit, "everything was released");

    // With room, the damaged line is the gap it always was.
    let report = preflight(
        dir.path().to_owned(),
        Options::new(budget(1 << 30)),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    assert!(!report.refused(), "{:?}", report.refusals);
    assert_eq!(
        (report.counts.run_events, report.counts.run_event_gaps),
        (0, 1)
    );
}

#[tokio::test]
async fn the_writer_step_is_reserved_exactly_and_released_by_drop() {
    let dir = project(&[("run_a", 1)]);
    let step = events::WRITER_STEP_BYTES;
    let kept = kept(&dir).await;
    let b = budget(AUTH + kept + line_working() + step);
    let prepared = prepared(&dir, &b).await.unwrap();
    let stream = prepared.open_events(0).unwrap();
    let held = stream.reserve_writer_step().unwrap();
    assert_eq!(held.bytes(), step);
    assert_eq!(b.remaining().unwrap(), 0);
    drop(held);
    assert_eq!(b.remaining().unwrap(), step);
    let held = stream.reserve_writer_step().unwrap();
    let error = stream.reserve_writer_step().unwrap_err();
    assert_eq!(
        (error.mechanism, error.observed),
        (
            Mechanism::Orch,
            Some(step * 2 + AUTH + kept + line_working())
        )
    );
    drop(held);
}

#[tokio::test]
async fn preflight_refuses_with_a_memory_finding_that_is_not_an_event_refusal() {
    let dir = project(&[("run_a", 2), ("run_b", 2)]);
    // The stream's buffers fit, the first row does not.
    let limit = listing(&dir) + line_working() + row_with_scratch() - 1;
    let b = budget(limit);
    let report = preflight(
        dir.path().to_owned(),
        Options::new(b.clone()),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    assert!(report.refused());
    let rules: Vec<_> = report
        .refusals
        .listed
        .iter()
        .map(|f| (f.path.as_str(), f.rule))
        .collect();
    assert_eq!(rules, [("runs/run_a.jsonl", "memory_budget")]);
    let finding = &report.refusals.listed[0];
    assert_eq!(finding.limit, Some(limit));
    assert_eq!(finding.observed, Some((limit + 1 + AUTH).to_string()));
    assert_eq!(
        (finding.mechanism, finding.phase),
        (Some(Mechanism::Orch), Some(Phase::PreWrite))
    );
    assert!(!finding.detail.contains("run_a"), "{}", finding.detail);
    // The scan stopped at the refusal: neither file was counted.
    assert_eq!(report.counts.run_event_files, 0);
    assert_eq!(b.remaining().unwrap(), limit, "everything was released");

    // The same files pass at exactly the need, and both are counted.
    let b = budget(limit + 1 + 2 * AUTH);
    let report = preflight(
        dir.path().to_owned(),
        Options::new(b),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    assert!(!report.refused(), "{:?}", report.refusals);
    assert_eq!(
        (report.counts.run_event_files, report.counts.run_events),
        (2, 4)
    );
}

/// E26: the terminal memory diagnostic survives a list that earlier findings filled.
/// The first 1,000 refusals are ordinary source refusals (stems outside the alphabet,
/// which cost no reads); the last file is a valid one the budget cannot admit.
#[tokio::test]
async fn a_memory_refusal_after_a_full_list_is_retained_and_counted_in_the_rest() {
    const ORDINARY: usize = REPORT_LIMIT + 7;
    let dir = project(&[("run_z", 2)]);
    let runs = dir.path().join(".orchestry/runs");
    for n in 0..ORDINARY {
        fs::write(runs.join(format!("run_ {n:04}.jsonl")), "").unwrap();
    }
    let limit = listing(&dir) + line_working() + row_with_scratch() - 1;
    let b = budget(limit);
    let report = preflight(
        dir.path().to_owned(),
        Options::new(b.clone()),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();

    // Ordering, the cap and the count of the rest are those of any finding: the
    // memory refusal was the 1,008th refusal and is counted in the remainder.
    assert!(report.refused());
    assert_eq!(report.refusals.listed.len(), REPORT_LIMIT);
    assert_eq!(
        report.refusals.more,
        ORDINARY as u64 + 1 - REPORT_LIMIT as u64
    );
    assert_eq!(report.refusals.total(), ORDINARY as u64 + 1);
    assert!(
        report.refusals.listed.iter().all(|f| f.rule == "id"),
        "the list holds the first 1,000 ordinary refusals, in order, and no memory finding"
    );
    assert_eq!(report.refusals.listed[0].path, "runs/run_ 0000.jsonl");
    assert_eq!(
        report.refusals.listed[REPORT_LIMIT - 1].path,
        "runs/run_ 0999.jsonl"
    );

    // The terminal failure is there all the same, with every E26 field.
    let finding = report
        .memory_refusal()
        .expect("the terminal failure is retained");
    assert_eq!(finding.rule, MEMORY_RULE);
    assert_eq!(finding.path, "runs/run_z.jsonl");
    assert_eq!(finding.limit, Some(limit));
    assert_eq!(finding.observed, Some((limit + 1 + AUTH).to_string()));
    assert_eq!(finding.mechanism, Some(Mechanism::Orch));
    assert_eq!(finding.phase, Some(Phase::PreWrite));
    assert!(!finding.detail.contains("run_z"), "{}", finding.detail);

    // The scan stopped there: nothing was counted from the refused file, nothing was
    // written (the check never writes) and every charge was released.
    assert_eq!(report.counts.run_event_files, 0);
    assert_eq!(b.remaining().unwrap(), limit, "everything was released");
    assert!(
        fs::read_dir(dir.path())
            .unwrap()
            .all(|e| e.unwrap().file_name() == ".orchestry"),
        "no destination or scratch file beside the source"
    );

    // Wire compatibility: the rendered report is the lists as before. The retained
    // finding adds no key and the list holds no 1,001st entry.
    let wire = serde_json::to_value(&report).unwrap();
    let keys: Vec<_> = wire.as_object().unwrap().keys().cloned().collect();
    assert_eq!(
        keys,
        [
            "counts",
            "order",
            "run_cap",
            "run_cap_default",
            "legacy_config_bytes",
            "preapproval_requires_confirmation",
            "refusals",
            "notes",
            "confirmations",
            "assumed_stopped"
        ]
    );
    assert_eq!(
        wire["refusals"]["listed"].as_array().unwrap().len(),
        REPORT_LIMIT
    );
    assert_eq!(wire["refusals"]["more"], 8);
}

/// With room in the list the finding is listed as before, in its place, and the
/// retained copy is the same finding.
#[tokio::test]
async fn a_memory_refusal_with_room_in_the_list_is_listed_in_order_and_retained() {
    let dir = project(&[("run_z", 2)]);
    let runs = dir.path().join(".orchestry/runs");
    for n in 0..3 {
        fs::write(runs.join(format!("run_ {n}.jsonl")), "").unwrap();
    }
    let limit = listing(&dir) + line_working() + row_with_scratch() - 1;
    let report = preflight(
        dir.path().to_owned(),
        Options::new(budget(limit)),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    let rules: Vec<_> = report.refusals.listed.iter().map(|f| f.rule).collect();
    assert_eq!(rules, ["id", "id", "id", "memory_budget"]);
    assert_eq!(report.refusals.more, 0);
    assert_eq!(report.memory_refusal(), report.refusals.listed.last());
}

#[test]
fn a_report_without_a_memory_refusal_has_none() {
    let mut report = Report::default();
    assert!(report.memory_refusal().is_none());
    report.refusals.push(Finding {
        path: "p".into(),
        rule: "io",
        limit: None,
        observed: None,
        detail: String::new(),
        mechanism: None,
        phase: None,
    });
    assert!(report.memory_refusal().is_none());
}

#[tokio::test]
async fn options_share_one_ledger_with_every_consumer() {
    let b = budget(1 << 30);
    let options = Options::new(b.clone());
    let held = options.budget.reserve(Mechanism::Orch, 7).unwrap();
    assert_eq!(
        b.remaining().unwrap(),
        (1 << 30) - 7,
        "the options hold the caller's ledger"
    );
    drop(held);
    let dir = project(&[("run_a", 1)]);
    let kept = kept(&dir).await;
    let prepared = prepare(dir.path().to_owned(), options, Arc::new(SystemProbe))
        .await
        .unwrap();
    let _stream = prepared.open_events(0).unwrap();
    assert_eq!(
        b.remaining().unwrap(),
        (1 << 30) - AUTH - kept - line_working(),
        "the stream reserved on it"
    );
}

#[tokio::test]
async fn an_authentication_record_the_ledger_refuses_is_a_memory_finding_not_an_io_refusal() {
    let dir = project(&[("run_a", 2)]);
    // The stream's buffers fit; the first block's authentication record does not.
    let limit = line_working() + AUTH - 1;
    let b = budget(limit);
    let report = preflight(
        dir.path().to_owned(),
        Options::new(b.clone()),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    let rules: Vec<_> = report
        .refusals
        .listed
        .iter()
        .map(|f| (f.path.as_str(), f.rule))
        .collect();
    assert_eq!(rules, [("runs/run_a.jsonl", "memory_budget")]);
    assert_eq!(report.counts.run_event_files, 0);
    assert_eq!(b.remaining().unwrap(), limit, "everything was released");
}

/// What a prepared import keeps for an event file's authentication records is the
/// allocation that holds them: one record for one block, and four (not three) for
/// three, because the capacity doubles. `kept` has one record taken out.
#[tokio::test]
async fn the_records_of_a_three_block_file_are_charged_at_their_capacity() {
    let one = project(&[("run_a", 1)]);
    let three = project(&[("run_a", 2600)]);
    let length = fs::metadata(three.path().join(".orchestry/runs/run_a.jsonl"))
        .unwrap()
        .len();
    assert!(
        (131_073..=196_608).contains(&length),
        "three blocks, got {length}"
    );
    assert_eq!(kept(&three).await - kept(&one).await, 3 * AUTH);
}

fn tasks(count: usize) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let directory = dir.path().join(".orchestry/tasks");
    fs::create_dir_all(&directory).unwrap();
    for i in 0..count {
        let mut task = orch_core::test_support::make_task();
        task.id = format!("task_{i:04}");
        task.created_at = "2025-01-01T00:00:00.000Z".into();
        task.updated_at = task.created_at.clone();
        fs::write(
            directory.join(format!("{}.yml", task.id)),
            serde_yaml_ng::to_string(&task).unwrap(),
        )
        .unwrap();
    }
    dir
}

#[tokio::test]
async fn the_task_digest_chain_is_admitted_before_its_exact_allocation() {
    const N: usize = 100;
    let dir = tasks(N);
    let b = budget(1 << 30);
    let prepared = prepared(&dir, &b).await.unwrap();
    let chain = 32 * (N as u64 + 1);
    // One 32-byte link per Task plus the root, with no amortised growth capacity.
    assert_eq!(
        prepared.task_inventory_accounting(),
        (chain, N + 1, N + 1),
        "admitted bytes, length and capacity"
    );
    // The listing and the chain are the exact admissions; the source catalogues the
    // prepared value keeps are the rest.
    let kept = (1 << 30) - b.remaining().unwrap();
    assert!(kept >= listing(&dir) + chain, "{kept}");
    drop(prepared);
    assert_eq!(b.remaining().unwrap(), 1 << 30, "the guard returns on drop");

    // The chain is admitted after the check, beside what the prepared import keeps. A
    // ledger that is one byte short of the whole is refused by the selected ledger, not by
    // a source finding, whichever owner it falls on, and keeps nothing.
    let (mut refused, mut admitted) = (0u64, kept + chain);
    while refused + 1 < admitted {
        let middle = refused + (admitted - refused) / 2;
        let b = budget(middle);
        let outcome = self::prepared(&dir, &b).await;
        if matches!(&outcome, Ok(p) if !p.report.refused()) {
            admitted = middle;
        } else {
            refused = middle;
        }
        drop(outcome);
        assert_eq!(b.remaining().unwrap(), middle, "nothing leaked");
    }
    let b = budget(admitted - 1);
    match self::prepared(&dir, &b).await {
        Err(PreflightError::Memory(failure)) => {
            assert_eq!(
                (failure.limit, failure.mechanism),
                (admitted - 1, Mechanism::Orch)
            );
        }
        Ok(prepared) => assert!(prepared.report.memory_refusal().is_some()),
        Err(other) => panic!("expected a memory refusal: {other:?}"),
    }
    assert_eq!(b.remaining().unwrap(), admitted - 1, "nothing leaked");
    assert!(
        admitted >= listing(&dir) + chain,
        "the chain is part of what is admitted"
    );
}

/// `load_row` blocks on a private runtime, so it runs off the test's runtime.
fn load(prepared: &PreparedImport) -> Result<crate::import::ImportRow, PreflightError> {
    std::thread::scope(|scope| scope.spawn(|| prepared.load_row(0)).join().unwrap())
}

/// U1: `load_row` admits the read buffer, the decode working set and the retained row
/// on the selected ledger before it reads the source, gives the working set back when
/// it returns, and every clone of the row shares the custody until the last drops.
#[tokio::test]
async fn a_native_row_is_admitted_before_its_source_is_read_and_its_custody_follows_every_clone() {
    let dir = tasks(1);
    let length = fs::metadata(dir.path().join(".orchestry/tasks/task_0000.yml"))
        .unwrap()
        .len();
    let (working, retained) = super::row_charges(length).unwrap();
    let ample = budget(1 << 30);
    let probe = prepared(&dir, &ample).await.unwrap();
    let held = (1 << 30) - ample.remaining().unwrap();
    drop(probe);

    // One byte short of the working set and the custody together: refused, with the
    // first failure latched, and nothing left charged.
    let limit = held + working + retained - 1;
    let b = budget(limit);
    let prepared_import = prepared(&dir, &b).await.unwrap();
    let Err(PreflightError::Memory(failure)) = load(&prepared_import) else {
        panic!("expected a memory refusal");
    };
    assert_eq!(
        (failure.limit, failure.observed, failure.mechanism),
        (limit, Some(limit + 1), Mechanism::Orch)
    );
    assert_eq!(b.failure().map(|f| f.limit), Some(limit));
    assert_eq!(b.remaining().unwrap(), limit - held, "nothing leaked");
    drop(prepared_import);

    // Exactly enough: the working set returns on exit, the custody stays with the row
    // and with each clone of it.
    let limit = held + working + retained;
    let b = budget(limit);
    let prepared_import = prepared(&dir, &b).await.unwrap();
    let row = load(&prepared_import).unwrap();
    assert_eq!(b.remaining().unwrap(), working, "only the custody is held");
    let copy = row.clone();
    drop(row);
    assert_eq!(b.remaining().unwrap(), working, "a clone keeps the custody");
    drop(copy);
    assert_eq!(
        b.remaining().unwrap(),
        limit - held,
        "the last copy releases it"
    );
    drop(prepared_import);
    assert_eq!(b.remaining().unwrap(), limit);
}

/// M4: the read may take only what was admitted. A source that grows after it was
/// measured is refused as changed, and no buffer or read request goes beyond the
/// admitted length (the content ceiling is 16 MiB, the file a few hundred bytes).
#[tokio::test]
async fn a_native_row_that_grows_after_it_was_admitted_is_not_read_beyond_the_admitted_bytes() {
    use super::allocation_tests::{grow_at_next_read, largest_read, reset_largest_read};
    let dir = tasks(1);
    let path = dir.path().join(".orchestry/tasks/task_0000.yml");
    let length = fs::metadata(&path).unwrap().len();
    let ample = budget(1 << 30);
    let probe = prepared(&dir, &ample).await.unwrap();
    let held = (1 << 30) - ample.remaining().unwrap();
    drop(probe);
    let b = budget(1 << 30);
    let prepared_import = prepared(&dir, &b).await.unwrap();
    assert_eq!(
        (1 << 30) - b.remaining().unwrap(),
        held,
        "the same preparation"
    );
    let (result, largest) = std::thread::scope(|scope| {
        scope
            .spawn(|| {
                reset_largest_read();
                // Three times the old first buffer, so a read toward the ceiling would show.
                grow_at_next_read(path.clone(), 3 * 8192);
                let result = prepared_import.load_row(0);
                (result, largest_read())
            })
            .join()
            .unwrap()
    });
    let Err(PreflightError::Source(detail)) = result else {
        panic!("expected a changed-source refusal");
    };
    assert_eq!(detail, "entity changed since preflight");
    assert!(
        largest as u64 <= length,
        "a read of {largest} bytes for an admitted {length}"
    );
    assert_eq!(b.remaining().unwrap(), (1 << 30) - held, "nothing leaked");
    assert!(
        b.failure().is_none(),
        "a changed source is not a memory refusal"
    );
}
