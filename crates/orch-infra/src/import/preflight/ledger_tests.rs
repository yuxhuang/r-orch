//! The invocation ledger on the event path (E38 G1): admission, release, the lent
//! batch, backpressure and the distinct refusal. Every source is a private temporary
//! directory of invented content.
use super::*;
use crate::import::event::{Decode, charge};
use crate::import::memory::{Budget, Mechanism, MemoryLimit, Phase};
use std::fs;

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
    let prepared = prepared(&dir, &b).await.unwrap();
    assert_eq!(
        b.remaining().unwrap(),
        1 << 30,
        "preflight released its own charges"
    );
    let mut stream = prepared.open_events(0).unwrap();
    assert_eq!(b.remaining().unwrap(), (1 << 30) - line_working());
    let batch = stream.next_batch().unwrap().unwrap();
    assert_eq!(batch.items.len(), 5);
    let held = slots() + 5 * row();
    assert_eq!(b.remaining().unwrap(), (1 << 30) - line_working() - held);
    // Consuming the batch does not release it: the stream keeps it until the next call.
    drop(batch);
    assert_eq!(b.remaining().unwrap(), (1 << 30) - line_working() - held);
    assert!(stream.next_batch().unwrap().is_none());
    assert_eq!(b.remaining().unwrap(), (1 << 30) - line_working());
    drop(stream);
    assert_eq!(b.remaining().unwrap(), 1 << 30);
}

#[tokio::test]
async fn batches_end_early_when_the_ledger_cannot_also_admit_the_next_event_and_the_writer() {
    const K: u64 = 9;
    let dir = project(&[("run_a", 200)]);
    // After the slots, remaining is `headroom + K rows`: the batch may take K + 1 rows.
    let b = budget(line_working() + slots() + headroom() + K * row());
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
    let need = line_working() + slots() + row_with_scratch();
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
        need - 1 - line_working(),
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

#[tokio::test]
async fn the_writer_step_is_reserved_exactly_and_released_by_drop() {
    let dir = project(&[("run_a", 1)]);
    let step = events::WRITER_STEP_BYTES;
    let b = budget(line_working() + step);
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
        (Mechanism::Orch, Some(step * 2 + line_working()))
    );
    drop(held);
}

#[tokio::test]
async fn preflight_refuses_with_a_memory_finding_that_is_not_an_event_refusal() {
    let dir = project(&[("run_a", 2), ("run_b", 2)]);
    // The stream's buffers fit, the first row does not.
    let limit = line_working() + row_with_scratch() - 1;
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
    assert_eq!(finding.observed, Some((limit + 1).to_string()));
    assert_eq!(
        (finding.mechanism, finding.phase),
        (Some(Mechanism::Orch), Some(Phase::PreWrite))
    );
    assert!(!finding.detail.contains("run_a"), "{}", finding.detail);
    // The scan stopped at the refusal: neither file was counted.
    assert_eq!(report.counts.run_event_files, 0);
    assert_eq!(b.remaining().unwrap(), limit, "everything was released");

    // The same files pass at exactly the need, and both are counted.
    let b = budget(limit + 1);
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
    let prepared = prepare(dir.path().to_owned(), options, Arc::new(SystemProbe))
        .await
        .unwrap();
    let _stream = prepared.open_events(0).unwrap();
    assert_eq!(
        b.remaining().unwrap(),
        (1 << 30) - line_working(),
        "the stream reserved on it"
    );
}
