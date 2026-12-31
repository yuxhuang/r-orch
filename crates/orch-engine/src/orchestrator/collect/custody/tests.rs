//! The disabled collector: its byte and interval bounds, the finish record it
//! leaves (no offset and count gaps), its diagnostics and the usage that
//! freezes at stream end. Nothing here is wired.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use orch_core::adapter::{AgentEvent, AgentEventKind};
use orch_core::store::events::SequencedEvent;
use orch_core::store::finish::RunOutcome;
use orch_core::store::leases::Lease;
use orch_core::store::{Caller, Principal, StoreError};
use orch_core::usage::{RunUsage, UsageFeed};
use orch_domain::{RunEvent, RunEventType, RunStatus};
use serde_json::{Value, json};

use super::super::UsageSeed;
use super::buffer::{
    AGGREGATE_BYTES, BATCH_BYTES, BATCH_ROWS, Batch, Budget, Claim, ClaimBuffer, Loss, MAX_RANGES,
    Offered, Piece,
};
use super::diagnostics::{Diagnostics, Reason};
use super::handle::{ClaimCustody, Handover, Refused};
use super::*;
use crate::container::finish_spool::port::{FinishPolicy, FinishRecord};
use crate::run_events::RunEventSequence;

const CEILING: u64 = i64::MAX as u64;

fn caller(project: &str) -> Caller {
    Caller {
        principal: Principal::Owner {
            identity: "owner".into(),
        },
        project: project.into(),
    }
}

fn claim(project: &str, run: &str) -> Claim {
    Claim::new(
        &caller(project),
        &Lease {
            task: "tsk_1".into(),
            agent: "agt_1".into(),
            run: run.into(),
            lineage: "lineage".into(),
            epoch: 1,
            expires_at: 0,
        },
    )
}

fn event(text: String) -> RunEvent {
    RunEvent {
        timestamp: "2026-01-01T00:00:00.000Z".into(),
        event_type: RunEventType::AgentOutput,
        data: Value::String(text),
    }
}

/// An event whose serialization is exactly `bytes` long.
fn sized(bytes: usize) -> RunEvent {
    let empty = serde_json::to_vec(&event(String::new())).unwrap().len();
    event("x".repeat(bytes - empty))
}

fn oversize() -> RunEvent {
    sized(BATCH_BYTES + 1)
}

/// The aggregate of the cases that only need lines to be lost.
const SMALL: usize = 64 * 1024;

/// An event that no eviction can fit under [`SMALL`]: it is lost alone and the
/// rows before it stay, so intervals form cheaply.
fn unfit() -> RunEvent {
    sized(SMALL + 1)
}

/// One claim's buffer beside the counter its owner keeps (R61).
struct Feed {
    numbers: RunEventSequence,
    buffer: ClaimBuffer,
    /// Every number that left the buffer in a batch or in a settled loss.
    accounted: Vec<(u64, u64)>,
    base: u64,
}

impl Feed {
    fn new(budget: &Arc<Budget>, run: &str, after: u64) -> Self {
        Self {
            numbers: RunEventSequence::resume(after, 0, 0),
            buffer: ClaimBuffer::new(claim("proj", run), Arc::clone(budget), after),
            accounted: Vec::new(),
            base: after,
        }
    }

    fn offer(&mut self, event: RunEvent) -> Offered {
        let numbered = self.numbers.handover(event);
        self.buffer.offer(numbered).unwrap()
    }

    fn small(&mut self) -> u64 {
        assert_eq!(self.offer(event("line".into())), Offered::Retained);
        self.buffer.last()
    }

    fn note(&mut self, batch: &Batch) {
        for row in batch.rows() {
            self.accounted.push((row.seq, row.seq));
        }
    }

    fn settle(&mut self) -> Vec<(u64, u64)> {
        let losses = self.buffer.take_losses();
        let ranges: Vec<_> = losses.iter().map(Loss::range).collect();
        self.accounted.extend(&ranges);
        ranges
    }

    /// The cut, then everything the owner drains for settlement. Each number
    /// above the base must come out exactly once.
    fn drain_and_check_partition(mut self) {
        self.buffer.seal();
        loop {
            let settled = self.settle();
            let batch = self.buffer.take_batch();
            if let Some(batch) = &batch {
                self.note(batch);
            }
            if settled.is_empty() && batch.is_none() {
                break;
            }
        }
        self.accounted.sort();
        let mut next = self.base + 1;
        for (first, last) in &self.accounted {
            assert_eq!(*first, next, "hole or overlap at {next}");
            assert!(last >= first);
            next = last + 1;
        }
        assert_eq!(next, self.numbers.last() + 1, "numbers left unaccounted");
    }
}

fn seqs(batch: &Batch) -> Vec<u64> {
    batch.rows().iter().map(|row| row.seq).collect()
}

/// Rows, bytes, intervals, the ceiling and the aggregate. Lost numbers are
/// never kept one by one.
#[test]
fn custody_bytes_stay_within_caps() {
    measured_bytes_are_reserved_before_retention_and_returned();
    a_full_buffer_drops_the_oldest_by_rows_and_by_bytes();
    an_event_over_the_batch_cap_drops_alone();
    the_sixty_fifth_range_never_appears();
    open_ranges_never_wedge_the_offer();
    settleable_ranges_pause_offers_until_one_settles();
    the_cut_lifts_the_pause();
    the_sequence_ceiling_is_counted();
    a_noisy_claim_stays_within_the_aggregate();
    lost_numbers_are_never_expanded();
    every_number_is_batched_or_lost_exactly_once();
}

fn measured_bytes_are_reserved_before_retention_and_returned() {
    let budget = Budget::new(AGGREGATE_BYTES);
    let mut feed = Feed::new(&budget, "run_1", 0);
    let events = [sized(100), sized(1_000), event("é\n\"".into())];
    let expected: usize = events
        .iter()
        .map(|event| serde_json::to_vec(event).unwrap().len())
        .sum();
    for event in events {
        feed.offer(event);
    }
    assert_eq!(budget.used(), expected);
    assert_eq!(feed.buffer.retained_bytes(), expected);

    // A structured value holds more than its text does.
    let mut structured = event(String::new());
    structured.data = json!([0, 0, 0, 0]);
    let text = serde_json::to_vec(&structured).unwrap().len();
    feed.offer(structured);
    assert_eq!(budget.used(), expected + text + 4 * size_of::<Value>());

    // The charge stays with a batch in flight and returns when its owner
    // releases it, not when the buffer hands it out.
    let held_before = budget.used();
    let (rows, held) = feed.buffer.take_batch().unwrap().into_parts();
    assert_eq!(rows.len(), 4);
    assert_eq!(feed.buffer.retained_bytes(), 0);
    assert_eq!(budget.used(), held_before);
    feed.small();
    assert!(feed.buffer.take_batch().is_none(), "two batches per claim");
    drop(held);
    let next = feed.buffer.take_batch().unwrap();
    assert_eq!(seqs(&next), [5]);
    drop(next);
    assert_eq!(budget.used(), 0);

    feed.small();
    drop(feed);
    assert_eq!(budget.used(), 0, "a dropped claim returns its bytes");
}

fn a_full_buffer_drops_the_oldest_by_rows_and_by_bytes() {
    let budget = Budget::new(AGGREGATE_BYTES);
    let mut feed = Feed::new(&budget, "run_1", 1_000);
    for _ in 0..300 {
        feed.small();
    }
    assert_eq!(feed.buffer.len(), BATCH_ROWS);
    assert_eq!(feed.settle(), [], "a range that can still grow is kept");
    let batch = feed.buffer.take_batch().unwrap();
    assert_eq!(seqs(&batch), (1_045..=1_300).collect::<Vec<_>>());
    feed.note(&batch);
    assert_eq!(feed.settle(), [(1_001, 1_044)]);
    drop(batch);

    let quarter = BATCH_BYTES / 4;
    for _ in 0..5 {
        feed.offer(sized(quarter));
    }
    assert_eq!(feed.buffer.len(), 4);
    assert_eq!(feed.buffer.retained_bytes(), BATCH_BYTES);
    let batch = feed.buffer.take_batch().unwrap();
    assert_eq!(seqs(&batch), [1_302, 1_303, 1_304, 1_305]);
    feed.note(&batch);
    assert_eq!(feed.settle(), [(1_301, 1_301)]);
    drop(batch);
    feed.drain_and_check_partition();
    assert_eq!(budget.used(), 0);
}

fn an_event_over_the_batch_cap_drops_alone() {
    let budget = Budget::new(AGGREGATE_BYTES);
    let mut feed = Feed::new(&budget, "run_1", 0);
    feed.small();
    assert_eq!(feed.offer(oversize()), Offered::Lost);
    feed.small();
    // Exactly the cap is retained, and displaces what was there.
    assert_eq!(feed.buffer.len(), 2);
    let batch = feed.buffer.take_batch().unwrap();
    assert_eq!(seqs(&batch), [1, 3]);
    feed.note(&batch);
    assert_eq!(feed.settle(), [(2, 2)]);
    drop(batch);
    assert_eq!(feed.offer(sized(BATCH_BYTES)), Offered::Retained);
    feed.drain_and_check_partition();
}

#[test]
fn handover_orders_sparse_rows_and_holds_the_batch_charge() {
    let budget = Budget::new(SMALL);
    for (after, sealed) in [(0, false), (40, true)] {
        let mut feed = Feed::new(&budget, "run_1", after);
        feed.small();
        assert_eq!(feed.offer(unfit()), Offered::Lost);
        feed.small();
        if sealed {
            feed.buffer.seal();
        }
        let charge = budget.used();
        let Some(Piece::Rows(batch)) = feed.buffer.take_handover() else {
            panic!("missing leading rows");
        };
        assert_eq!(batch.rows()[0].seq, after + 1);
        assert_eq!(feed.buffer.pending_losses(), 2);
        assert!(feed.buffer.take_handover().is_none());
        assert_eq!(budget.used(), charge);
        drop(batch);
        let Some(Piece::Loss(loss)) = feed.buffer.take_handover() else {
            panic!("missing interleaved loss");
        };
        assert_eq!(loss.range(), (after + 2, after + 2));
        assert_eq!(feed.buffer.pending_losses(), 1);
        assert!(feed.buffer.take_handover().is_none());
        drop(loss);
        let Some(Piece::Rows(batch)) = feed.buffer.take_handover() else {
            panic!("missing trailing rows");
        };
        assert_eq!(batch.rows()[0].seq, after + 3);
        assert_eq!(feed.buffer.pending_losses(), 1);
        assert!(budget.used() > 0);
        drop(batch);
        assert_eq!(budget.used(), 0);
        assert!(feed.buffer.take_handover().is_none());
    }
}

#[test]
fn handover_pauses_at_the_range_cap_while_the_leading_loss_is_held() {
    let budget = Budget::new(SMALL);
    let mut feed = Feed::new(&budget, "run_1", 0);
    interleaved(&mut feed, 1);
    feed.small();
    assert!(
        matches!(feed.buffer.take_handover(), Some(Piece::Rows(batch)) if batch.rows()[0].seq == 1)
    );
    let Some(Piece::Loss(loss)) = feed.buffer.take_handover() else {
        panic!("missing first loss");
    };
    assert_eq!(loss.range(), (2, 2));
    interleaved(&mut feed, MAX_RANGES - 1);
    assert_eq!(feed.buffer.pending_losses(), MAX_RANGES);
    assert!(feed.buffer.take_handover().is_none());
    assert_eq!(loss.range(), (2, 2));
}

/// Rows 1, 3, .. retained and 2, 4, .. lost: `ranges` separate open ranges.
fn interleaved(feed: &mut Feed, ranges: usize) {
    for _ in 0..ranges {
        feed.small();
        assert_eq!(feed.offer(unfit()), Offered::Lost);
    }
}

fn the_sixty_fifth_range_never_appears() {
    let budget = Budget::new(SMALL);
    let mut feed = Feed::new(&budget, "run_1", 0);
    interleaved(&mut feed, MAX_RANGES);
    assert_eq!(feed.buffer.pending_losses(), MAX_RANGES - 1);
    assert_eq!(feed.buffer.len(), MAX_RANGES - 1);
    // A loss next to the newest range extends it and costs no rows.
    feed.offer(unfit());
    assert_eq!(feed.buffer.len(), MAX_RANGES - 1);
    // The leading retained row needs an outcome slot. Another disjoint loss
    // widens the newest range over the rows that lie between.
    feed.small();
    feed.small();
    feed.offer(unfit());
    assert_eq!(feed.buffer.pending_losses(), MAX_RANGES - 1);
    assert_eq!(feed.buffer.len(), MAX_RANGES - 1);
    feed.drain_and_check_partition();
}

fn open_ranges_never_wedge_the_offer() {
    let budget = Budget::new(SMALL);
    let mut feed = Feed::new(&budget, "run_1", 0);
    interleaved(&mut feed, MAX_RANGES);
    // Nothing is settleable, so pausing would last to the cut. The offer goes.
    let batch = feed.buffer.take_batch().unwrap();
    feed.note(&batch);
    assert!(feed.buffer.pending_losses() < MAX_RANGES);
    drop(batch);
    // And the slot it leaves open still holds the cap.
    for _ in 0..4 {
        feed.small();
        feed.offer(unfit());
    }
    assert!(feed.buffer.pending_losses() <= MAX_RANGES);
    feed.drain_and_check_partition();
}

fn settleable_ranges_pause_offers_until_one_settles() {
    let budget = Budget::new(SMALL);
    let mut feed = Feed::new(&budget, "run_1", 0);
    interleaved(&mut feed, 1);
    feed.small();
    let batch = feed.buffer.take_batch().unwrap();
    feed.note(&batch);
    drop(batch);
    interleaved(&mut feed, MAX_RANGES - 1);
    assert_eq!(feed.buffer.pending_losses(), MAX_RANGES);
    assert!(
        feed.buffer.take_batch().is_none(),
        "offers pause at the cap"
    );
    // Handed to the owner is not yet settled.
    let losses = feed.buffer.take_losses();
    assert_eq!(losses.len(), 1);
    assert_eq!(feed.buffer.pending_losses(), MAX_RANGES);
    assert!(feed.buffer.take_batch().is_none());
    // Drops while paused join intervals; they never open one past the cap.
    for _ in 0..600 {
        feed.small();
        assert!(feed.buffer.pending_losses() <= MAX_RANGES);
    }
    feed.accounted.extend(losses.iter().map(Loss::range));
    drop(losses);
    let batch = feed.buffer.take_batch().unwrap();
    feed.note(&batch);
    drop(batch);
    feed.drain_and_check_partition();
}

/// The owner settles every number up to the cut in one go, the last batch
/// included, so that batch cannot wait for a settlement.
fn the_cut_lifts_the_pause() {
    let budget = Budget::new(SMALL);
    let mut feed = Feed::new(&budget, "run_1", 0);
    feed.small();
    let batch = feed.buffer.take_batch().unwrap();
    feed.note(&batch);
    drop(batch);
    interleaved(&mut feed, MAX_RANGES);
    let batch = feed.buffer.take_batch().unwrap();
    feed.note(&batch);
    drop(batch);
    interleaved(&mut feed, 1);
    assert_eq!(feed.buffer.pending_losses(), MAX_RANGES);
    assert!(feed.buffer.take_batch().is_none());
    feed.buffer.seal();
    let last = feed.buffer.take_batch().unwrap();
    feed.note(&last);
    drop(last);
    feed.drain_and_check_partition();
}

fn the_sequence_ceiling_is_counted() {
    let budget = Budget::new(AGGREGATE_BYTES);
    let mut feed = Feed::new(&budget, "run_1", CEILING - 2);
    feed.small();
    assert_eq!(feed.offer(oversize()), Offered::Lost);
    for _ in 0..3 {
        assert_eq!(feed.offer(event("late".into())), Offered::Unnumbered);
    }
    assert_eq!(feed.buffer.unnumbered(), 3);
    assert_eq!(feed.buffer.len(), 1);
    assert_eq!(feed.buffer.last(), CEILING);
    feed.drain_and_check_partition();
    assert_eq!(budget.used(), 0);
}

fn a_noisy_claim_stays_within_the_aggregate() {
    let budget = Budget::new(AGGREGATE_BYTES);
    let quiet_bytes = 1024;
    let mut quiet = Feed::new(&budget, "run_quiet", 0);
    quiet.offer(sized(quiet_bytes));
    let mut held = Vec::new();
    let mut noisy: Vec<Feed> = Vec::new();
    for n in 0..10 {
        let mut feed = Feed::new(&budget, &format!("run_{n}"), 0);
        for _ in 0..4 {
            feed.offer(sized(BATCH_BYTES / 4));
        }
        held.extend(feed.buffer.take_batch());
        for _ in 0..12 {
            feed.offer(sized(BATCH_BYTES / 4));
            assert!(budget.used() <= AGGREGATE_BYTES);
        }
        noisy.push(feed);
    }
    assert!(budget.used() > AGGREGATE_BYTES - BATCH_BYTES);
    assert_eq!(quiet.buffer.len(), 1, "a neighbour's row is never evicted");
    assert_eq!(quiet.buffer.retained_bytes(), quiet_bytes);
    // A claim that could not fit even by dropping its own rows keeps them.
    let mut small = Feed::new(&budget, "run_late", 0);
    small.small();
    assert_eq!(small.offer(sized(BATCH_BYTES)), Offered::Lost);
    assert_eq!(small.buffer.len(), 1);
    drop(held);
    drop((quiet, noisy, small));
    assert_eq!(budget.used(), 0);
}

fn lost_numbers_are_never_expanded() {
    let budget = Budget::new(0);
    let mut feed = Feed::new(&budget, "run_1", CEILING - 200_000);
    for _ in 0..100_000 {
        assert_eq!(feed.offer(event("x".into())), Offered::Lost);
    }
    assert_eq!(feed.buffer.pending_losses(), 1);
    feed.buffer.seal();
    assert_eq!(
        feed.settle(),
        [(CEILING - 199_999, CEILING - 100_000)],
        "one inclusive interval"
    );
}

fn every_number_is_batched_or_lost_exactly_once() {
    let budget = Budget::new(SMALL);
    let mut feed = Feed::new(&budget, "run_1", 7);
    let mut in_flight = None;
    let mut unsettled = Vec::new();
    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    let (mut capped, mut paused) = (0, 0);
    for step in 0..6_000 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        match state % 16 {
            0 | 1 => {
                feed.offer(unfit());
            }
            6 => {
                feed.offer(sized(SMALL / 3));
            }
            2 => {
                if let Some(batch) = feed.buffer.take_batch() {
                    let numbers = seqs(&batch);
                    assert!(numbers.len() <= BATCH_ROWS);
                    assert!(numbers.windows(2).all(|pair| pair[0] < pair[1]));
                    feed.note(&batch);
                    in_flight = Some(batch);
                } else if in_flight.is_none() && feed.buffer.len() > 0 {
                    paused += 1;
                }
            }
            3 => in_flight = None,
            // Settlement is rare enough that the range cap is reached.
            4 if step % 7 == 0 => unsettled.extend(feed.buffer.take_losses()),
            5 if step % 11 == 0 => {
                feed.accounted.extend(unsettled.iter().map(Loss::range));
                unsettled.clear();
            }
            _ => {
                feed.offer(event("y".into()));
            }
        }
        assert!(feed.buffer.pending_losses() <= MAX_RANGES, "step {step}");
        capped += u32::from(feed.buffer.pending_losses() == MAX_RANGES);
        assert!(feed.buffer.retained_bytes() <= SMALL);
    }
    assert!(capped > 0 && paused > 0, "cap {capped}, paused {paused}");
    feed.accounted.extend(unsettled.iter().map(Loss::range));
    drop((unsettled, in_flight));
    feed.drain_and_check_partition();
    assert_eq!(budget.used(), 0);
}

/// The seam's own refusals: order, and a reopen before settlement.
#[test]
fn custody_keeps_the_owners_order_across_a_cut() {
    let budget = Budget::new(AGGREGATE_BYTES);
    let mut buffer = ClaimBuffer::new(claim("proj", "run_1"), Arc::clone(&budget), 4);
    let row = |seq| {
        Ok(SequencedEvent {
            seq,
            event: event("z".into()),
        })
    };
    for wrong in [4, 6] {
        assert!(buffer.offer(row(wrong)).is_err());
    }
    assert_eq!(buffer.offer(row(5)).unwrap(), Offered::Retained);
    assert!(buffer.offer(row(5)).is_err());

    buffer.seal();
    let bytes = buffer.retained_bytes();
    assert_eq!(buffer.offer(row(6)).unwrap(), Offered::AfterCut);
    assert_eq!(buffer.retained_bytes(), bytes, "a late line keeps no bytes");
    assert_eq!(buffer.len(), 1);
    // The owner has not drained the sealed rows yet.
    assert!(buffer.reopen(6).is_err());
    let batch = buffer.take_batch().unwrap();
    assert!(buffer.reopen(6).is_err());
    drop(batch);
    assert!(buffer.reopen(5).is_err(), "numbers are never given again");
    // The owner records (5, 9] itself and resumes above it.
    buffer.reopen(9).unwrap();
    assert!(buffer.offer(row(7)).is_err());
    assert_eq!(buffer.offer(row(10)).unwrap(), Offered::Retained);
}

/// A range that reached the cut never grows past it, even after a reopen.
#[test]
fn custody_ranges_do_not_cross_the_cut() {
    let budget = Budget::new(AGGREGATE_BYTES);
    let mut feed = Feed::new(&budget, "run_1", 0);
    feed.offer(oversize());
    feed.buffer.seal();
    let at_cut = feed.buffer.take_losses();
    assert_eq!(at_cut[0].range(), (1, 1));
    assert_eq!(at_cut[0].gap().after_seq, 0);
    assert_eq!(at_cut[0].gap().dropped, 1);
    assert_eq!(at_cut[0].claim().lease().run, "run_1");
    drop(at_cut);
    feed.buffer.reopen(1).unwrap();
    feed.offer(oversize());
    feed.buffer.seal();
    assert_eq!(feed.settle(), [(2, 2)]);
}

fn record() -> FinishRecord {
    FinishRecord {
        project: "proj".into(),
        run: "run_1".into(),
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        outcome: RunOutcome {
            status: RunStatus::Failed,
            finished_at: "2026-01-01T00:00:00.000Z".into(),
            error: None,
            error_kind: None,
            tokens: None,
        },
        result: None,
        usage: RunUsage::default(),
        last_event_number: None,
        event_gaps: Vec::new(),
        policy: FinishPolicy {
            decision: None,
            attempt: 1,
            max_attempts: 1,
            task_autonomous: false,
            remote_controlled: false,
            approval_policy: None,
            completion_override: None,
            local_accounting: true,
            runtime_ms: 0,
            remove_workspace: false,
            now_ms: 0,
            retry: None,
        },
    }
}

fn seed() -> UsageSeed {
    UsageSeed {
        adapter: "claude",
        requested_model: None,
        feed: UsageFeed::new("claude"),
    }
}

fn line(text: &str) -> AgentEvent {
    AgentEvent::new(
        AgentEventKind::Output,
        "2026-01-01T00:00:00.000Z",
        json!(text),
    )
}

fn usage(input: u64, output: u64) -> AgentEvent {
    AgentEvent::new(
        AgentEventKind::Output,
        "2026-01-01T00:00:00.000Z",
        json!({
            "role": "assistant",
            "usage": {"input_tokens": input, "output_tokens": output},
        }),
    )
}

/// One collector of a run resumed at a nonzero high, driven into one loss exit.
struct Exit {
    name: &'static str,
    after: u64,
    budget: usize,
    drive: fn(&mut CustodyCollector, &mut RunEventSequence),
    high: u64,
}

fn put(collector: &mut CustodyCollector, numbers: &mut RunEventSequence, event: RunEvent) {
    collector
        .line(&line("raw"), numbers.handover(event))
        .unwrap();
}

/// Every way this collector loses output leaves the spool record with the
/// final high and no `(after, dropped)` tuple; the loss is an inclusive
/// interval for the owner's settlement, never the tuple that
/// `finish/collector.rs` pushes.
#[test]
fn no_offset_count_tuple_reaches_spool() {
    let exits = [
        Exit {
            name: "row cap",
            after: 1_000,
            budget: AGGREGATE_BYTES,
            drive: |c, n| (0..300).for_each(|_| put(c, n, event("a".into()))),
            high: 1_300,
        },
        Exit {
            name: "byte cap",
            after: 1_000,
            budget: AGGREGATE_BYTES,
            drive: |c, n| (0..5).for_each(|_| put(c, n, sized(BATCH_BYTES / 4))),
            high: 1_005,
        },
        Exit {
            name: "oversize",
            after: 1_000,
            budget: AGGREGATE_BYTES,
            drive: |c, n| put(c, n, oversize()),
            high: 1_001,
        },
        Exit {
            name: "aggregate",
            after: 1_000,
            budget: 0,
            drive: |c, n| put(c, n, event("a".into())),
            high: 1_001,
        },
        Exit {
            name: "range cap",
            after: 1_000,
            budget: SMALL,
            drive: |c, n| {
                for _ in 0..=MAX_RANGES {
                    put(c, n, unfit());
                    put(c, n, event("a".into()));
                }
            },
            high: 1_130,
        },
        Exit {
            name: "ceiling",
            after: CEILING - 1,
            budget: AGGREGATE_BYTES,
            drive: |c, n| (0..3).for_each(|_| put(c, n, event("a".into()))),
            high: CEILING,
        },
        Exit {
            name: "after the cut",
            after: 1_000,
            budget: AGGREGATE_BYTES,
            drive: |c, n| {
                put(c, n, event("a".into()));
                c.buffer_mut().seal();
                put(c, n, event("b".into()));
            },
            high: 1_002,
        },
    ];
    for exit in exits {
        let budget = Budget::new(exit.budget);
        let mut numbers = RunEventSequence::resume(exit.after, 0, 0);
        let buffer = ClaimBuffer::new(claim("proj", "run_1"), budget, exit.after);
        let mut collector = CustodyCollector::new(buffer, seed());
        (exit.drive)(&mut collector, &mut numbers);
        let mut record = record();
        collector.end_stream(&mut record);
        assert_eq!(record.last_event_number, Some(exit.high), "{}", exit.name);
        assert_eq!(record.event_gaps, [], "{}", exit.name);
        // The publication neither settles nor takes what the owner settles.
        let buffer = collector.buffer_mut();
        if exit.name != "after the cut" {
            assert!(
                buffer.pending_losses() > 0 || buffer.unnumbered() > 0,
                "{} lost nothing",
                exit.name
            );
        }
        buffer.seal();
        for loss in buffer.take_losses() {
            let (first, last) = loss.range();
            assert!(first > exit.after && last <= exit.high, "{}", exit.name);
        }
    }

    // A run that numbered nothing claims no high.
    let buffer = ClaimBuffer::new(claim("proj", "run_1"), Budget::new(0), 1_000);
    let mut record = record();
    CustodyCollector::new(buffer, seed()).end_stream(&mut record);
    assert_eq!(record.last_event_number, None);
}

/// The last valid usage freezes at stream end. Neither the cut nor a lost
/// row stops it, and an unreported count stays unknown beside a reported zero.
#[test]
fn custody_usage_freezes_at_stream_end() {
    let buffer = ClaimBuffer::new(claim("proj", "run_1"), Budget::new(0), 0);
    let mut numbers = RunEventSequence::resume(0, 0, 0);
    let mut collector = CustodyCollector::new(buffer, seed());
    collector
        .line(&usage(3, 4), numbers.handover(event("lost".into())))
        .unwrap();
    collector.buffer_mut().seal();
    collector
        .line(&usage(5, 0), numbers.handover(event("late".into())))
        .unwrap();
    let mut at_end = record();
    collector.end_stream(&mut at_end);
    assert_eq!(at_end.usage.tokens_input, Some(5));
    assert_eq!(at_end.usage.tokens_output, Some(0));
    assert_eq!(at_end.usage.tokens_cache_read, None);

    collector
        .line(&usage(9, 9), numbers.handover(event("after end".into())))
        .unwrap();
    let mut replay = record();
    collector.end_stream(&mut replay);
    assert_eq!(replay.usage, at_end.usage);
}

/// Closed reasons, bounded records, rates and authorization.
#[test]
fn custody_diagnostics_are_bounded() {
    secrets_do_not_reach_a_record();
    a_flood_is_limited_and_counted();
    authorization_precedes_every_run_id();
    a_stop_report_splits_and_names_every_run();
}

fn secrets_do_not_reach_a_record() {
    const SECRET: &str = "SECRET-token /synthetic/key backend text";
    let viewer = caller("proj");
    let errors = [
        StoreError::InvalidEvents(SECRET.into()),
        StoreError::Backend(orch_core::Error::Command {
            command: SECRET.into(),
            status: SECRET.into(),
            output: SECRET.into(),
        }),
        StoreError::InvalidFinish(SECRET.into()),
        StoreError::StaleEpoch,
    ];
    let mut sink = Diagnostics::new(viewer.clone());
    let start = Instant::now();
    for (n, error) in errors.iter().enumerate() {
        // The usage string and payload of the run are never an argument.
        let claim = claim("proj", &format!("run_{n}"));
        let record = sink
            .report(start, &viewer, &claim, Reason::of(error), 7, Some((2, 9)))
            .unwrap();
        assert!(!record.contains("SECRET"), "{record}");
        assert!(!record.contains("synthetic"), "{record}");
        assert!(!record.contains("lineage"), "{record}");
        assert!(record.contains(&format!("run=run_{n}")), "{record}");
        assert!(record.contains("count=7 first=2 last=9"), "{record}");
    }
    assert_eq!(Reason::of(&errors[0]).code(), "invalid_events");
    assert_eq!(Reason::of(&errors[1]).code(), "storage_failed");
    assert_eq!(Reason::of(&errors[3]).code(), "stale_claim");

    // A hostile id cannot forge a second record or field.
    let hostile = claim("proj", "run\nreason=none run=é%");
    let record = sink
        .report(start, &viewer, &hostile, Reason::OutputDropped, 1, None)
        .unwrap();
    assert!(!record.contains('\n'), "{record}");
    assert!(
        record.contains("run=run%0Areason%3Dnone%20run%3D%C3%A9%25 "),
        "{record}"
    );
    let long = claim("proj", &"é".repeat(4_096));
    let record = sink
        .report(start, &viewer, &long, Reason::OutputDropped, u64::MAX, None)
        .unwrap();
    assert!(record.len() <= 1024, "{}", record.len());
}

fn a_flood_is_limited_and_counted() {
    let viewer = caller("proj");
    let mut sink = Diagnostics::new(viewer.clone());
    let start = Instant::now();
    let at = |ms| start + Duration::from_millis(ms);
    let one = claim("proj", "run_1");
    let report = |sink: &mut Diagnostics, now, claim: &Claim, reason| {
        sink.report(now, &viewer, claim, reason, 1, None)
    };
    assert!(report(&mut sink, at(0), &one, Reason::OutputDropped).is_some());
    for ms in 1..1_000 {
        assert!(report(&mut sink, at(ms), &one, Reason::OutputDropped).is_none());
    }
    // Another reason of the same run has its own minute.
    let other = report(&mut sink, at(1_000), &one, Reason::EventTooLarge).unwrap();
    assert!(other.ends_with("suppressed=999"), "{other}");
    assert!(report(&mut sink, at(59_999), &one, Reason::OutputDropped).is_none());
    let next = report(&mut sink, at(60_000), &one, Reason::OutputDropped).unwrap();
    assert!(next.ends_with("suppressed=1"), "{next}");

    // Ten a second over all runs, whatever their number.
    let mut sink = Diagnostics::new(viewer.clone());
    let emitted = (0..1_000)
        .filter(|n| {
            let claim = claim("proj", &format!("run_{n}"));
            report(&mut sink, at(n / 10), &claim, Reason::OutputDropped).is_some()
        })
        .count();
    assert_eq!(emitted, 10);
    let later = claim("proj", "run_later");
    let record = report(&mut sink, at(1_100), &later, Reason::OutputDropped).unwrap();
    assert!(record.ends_with("suppressed=990"), "{record}");
    assert!(sink.remembered() <= 600);
    // Old keys are forgotten.
    let record = report(&mut sink, at(120_000), &one, Reason::OutputDropped);
    assert!(record.is_some());
    assert_eq!(sink.remembered(), 1);
}

#[test]
fn custody_diagnostics_reclaim_only_expired_slots_across_staggered_bursts() {
    let viewer = caller("proj");
    let mut sink = Diagnostics::new(viewer.clone());
    let start = Instant::now();
    let mut report = |ms, run, reason| {
        sink.report(
            start + Duration::from_millis(ms),
            &viewer,
            &claim("proj", &format!("run_{run}")),
            reason,
            1,
            None,
        )
    };

    for run in 0..4 {
        assert!(report(0, run, Reason::OutputDropped).is_some());
    }
    for run in 4..10 {
        assert!(report(400, run, Reason::EventTooLarge).is_some());
    }

    for run in 10..12 {
        assert!(
            report(999, run, Reason::StorageFailed).is_none(),
            "the first cohort is still in the window at 999 ms"
        );
    }

    // Only the four records from 0 ms expire. Retrying the refused
    // run/reason pairs also checks that refusals did not set their minute limit.
    for run in 10..14 {
        let record = report(1_000, run, Reason::StorageFailed).expect("first cohort expired");
        let suppressed = if run == 10 { 2 } else { 0 };
        assert!(
            record.ends_with(&format!("suppressed={suppressed}")),
            "{record}"
        );
    }
    assert!(
        report(1_000, 14, Reason::InvalidEvents).is_none(),
        "the second cohort still spends six slots at 1000 ms"
    );
    assert!(
        report(1_399, 14, Reason::InvalidEvents).is_none(),
        "the second cohort is still in the window at 1399 ms"
    );

    // The four replacements still spend their slots. The earlier refusals
    // are inside the rolling window but spend none of the six freed slots.
    for run in 14..20 {
        let record = report(1_400, run, Reason::InvalidEvents).expect("second cohort expired");
        let suppressed = if run == 14 { 2 } else { 0 };
        assert!(
            record.ends_with(&format!("suppressed={suppressed}")),
            "{record}"
        );
    }
    assert!(
        report(1_400, 20, Reason::InvalidEvents).is_none(),
        "the first cohort's replacements still spend four slots at 1400 ms"
    );
}

fn authorization_precedes_every_run_id() {
    let viewer = caller("proj");
    let mut sink = Diagnostics::new(viewer.clone());
    let start = Instant::now();
    let foreign = claim("other", "run_foreign");
    for _ in 0..100 {
        assert_eq!(
            sink.report(
                start,
                &caller("proj"),
                &foreign,
                Reason::OutputDropped,
                1,
                None
            ),
            None
        );
    }
    // A refused report spends no budget and is not counted to the viewer.
    let record = sink
        .report(
            start,
            &caller("proj"),
            &claim("proj", "run_1"),
            Reason::OutputDropped,
            1,
            None,
        )
        .unwrap();
    assert!(record.ends_with("suppressed=0"), "{record}");
}

fn a_stop_report_splits_and_names_every_run() {
    let viewer = caller("proj");
    for id_bytes in [8, 128] {
        let claims: Vec<_> = (0..40)
            .map(|n| claim("proj", &format!("{n:0>id_bytes$}")))
            .chain([claim("other", "run_foreign")])
            .collect();
        let records = Diagnostics::new(viewer.clone()).stop_report(&viewer, claims.iter());
        let mut named = BTreeSet::new();
        for record in &records {
            assert!(record.len() <= 1024, "{}", record.len());
            let ids = record
                .split_once("run=")
                .unwrap()
                .1
                .split_whitespace()
                .next()
                .unwrap();
            assert!(ids.split(',').count() <= 16);
            for id in ids.split(',') {
                assert!(named.insert(id.to_owned()), "named twice: {id}");
            }
        }
        assert_eq!(named.len(), 40, "{id_bytes}");
        assert!(!named.contains("run_foreign"));
    }
}

fn other_diagnostic_viewers() -> [Caller; 3] {
    [
        Caller {
            principal: Principal::Owner {
                identity: "other_owner".into(),
            },
            project: "proj".into(),
        },
        Caller {
            principal: Principal::Worker {
                identity: "owner".into(),
            },
            project: "proj".into(),
        },
        caller("other"),
    ]
}

#[test]
fn custody_diagnostics_refuse_other_viewers_without_spending_budget() {
    let viewer = caller("proj");
    let mut sink = Diagnostics::new(viewer.clone());
    let now = Instant::now();
    let first = claim("proj", "run_first");
    let report = |sink: &mut Diagnostics, now, viewer: &Caller, claim: &Claim| {
        sink.report(now, viewer, claim, Reason::OutputDropped, 1, None)
    };
    assert!(report(&mut sink, now, &viewer, &first).is_some());
    assert!(report(&mut sink, now, &viewer, &first).is_none());

    for other in other_diagnostic_viewers() {
        // Match the refused viewer's project to exercise the caller check.
        let matching = claim(&other.project, "run_other");
        assert!(report(&mut sink, now, &other, &matching).is_none());
        assert!(report(&mut sink, now, &other, &first).is_none());
        assert!(report(&mut sink, now + Duration::from_secs(60), &other, &matching).is_none());
        assert_eq!(sink.remembered(), 1);
    }

    for n in 1..10 {
        let next = claim("proj", &format!("run_{n}"));
        let record = report(&mut sink, now, &viewer, &next).unwrap();
        let suppressed = if n == 1 { 1 } else { 0 };
        assert!(
            record.ends_with(&format!("suppressed={suppressed}")),
            "{record}"
        );
    }
    let extra = claim("proj", "run_extra");
    assert!(report(&mut sink, now, &viewer, &extra).is_none());
    let record = report(&mut sink, now + Duration::from_secs(1), &viewer, &extra).unwrap();
    assert!(record.ends_with("suppressed=1"), "{record}");
}

#[test]
fn custody_stop_report_refuses_other_viewers_before_iteration() {
    let viewer = caller("proj");
    let mut sink = Diagnostics::new(viewer.clone());
    let now = Instant::now();
    for n in 0..10 {
        let claim = claim("proj", &format!("run_{n}"));
        assert!(
            sink.report(now, &viewer, &claim, Reason::OutputDropped, 1, None)
                .is_some()
        );
    }
    let claims = [
        claim("proj", "run_first"),
        claim("other", "run_foreign"),
        claim("proj", "run_last"),
    ];
    for other in other_diagnostic_viewers() {
        let mut iterated = 0;
        let records = sink.stop_report(&other, claims.iter().inspect(|_| iterated += 1));
        assert_eq!(iterated, 0, "{other:?}");
        assert!(records.is_empty(), "{other:?}");
    }
    assert_eq!(
        sink.stop_report(&viewer, claims.iter()),
        ["custody reason=unrecorded_at_stop run=run_first,run_last"]
    );
    assert!(
        sink.report(now, &viewer, &claims[0], Reason::OutputDropped, 1, None)
            .is_none()
    );
}

// The handle to the custody owner (T16): numbering and ordered handover against
// a scripted owner.

/// What the scripted owner was handed.
#[derive(Debug, PartialEq, Eq)]
enum Taken {
    Rows(Vec<u64>),
    Gap(u64, u64),
}

/// Keeps the counter and records each fragment. It refuses a second one while
/// one is outstanding, as the storage owner does.
#[derive(Default)]
struct Owner {
    high: u64,
    taken: Vec<Taken>,
    /// The rows of every accepted fragment, whole.
    rows: Vec<SequencedEvent>,
    outstanding: bool,
    /// The wait never ends while set.
    hold: bool,
    fail_settle: bool,
    refuse: bool,
    sealed: bool,
    settles: usize,
}

#[async_trait::async_trait]
impl ClaimCustody for Owner {
    fn number(&mut self) -> Option<u64> {
        if self.high == CEILING {
            return None;
        }
        self.high += 1;
        Some(self.high)
    }

    fn submit(&mut self, fragment: Handover) -> Result<(), Box<Refused>> {
        if self.refuse {
            return Err(Box::new(Refused {
                error: StoreError::InvalidEvents("refused".into()),
                fragment,
            }));
        }
        assert!(!self.outstanding, "a second fragment was handed over");
        self.outstanding = true;
        self.taken.push(match fragment {
            Handover::Rows(rows) => {
                let seqs = rows.iter().map(|row| row.seq).collect();
                self.rows.extend(rows);
                Taken::Rows(seqs)
            }
            Handover::Lost(gap) => Taken::Gap(gap.after_seq, gap.dropped),
        });
        Ok(())
    }

    fn seal(&mut self) -> Result<(), StoreError> {
        self.sealed = true;
        Ok(())
    }

    async fn settled(&mut self) -> Result<(), StoreError> {
        if self.hold {
            std::future::pending::<()>().await;
        }
        self.complete()
    }
}

impl Owner {
    fn complete(&mut self) -> Result<(), StoreError> {
        if std::mem::take(&mut self.fail_settle) {
            return Err(StoreError::StaleEpoch);
        }
        self.settles += 1;
        self.outstanding = false;
        Ok(())
    }
}

#[async_trait::async_trait]
impl ClaimCustody for Arc<std::sync::Mutex<Owner>> {
    fn number(&mut self) -> Option<u64> {
        self.lock().expect("scripted owner").number()
    }

    fn submit(&mut self, fragment: Handover) -> Result<(), Box<Refused>> {
        self.lock().expect("scripted owner").submit(fragment)
    }

    fn seal(&mut self) -> Result<(), StoreError> {
        self.lock().expect("scripted owner").seal()
    }

    async fn settled(&mut self) -> Result<(), StoreError> {
        let hold = self.lock().expect("scripted owner").hold;
        if hold {
            std::future::pending::<()>().await;
        }
        self.lock().expect("scripted owner").complete()
    }
}

#[tokio::test(start_paused = true)]
async fn open_handover_retries_without_losing_the_charge_or_blocking_intake() {
    let owner = Arc::new(std::sync::Mutex::new(Owner {
        hold: true,
        refuse: true,
        ..Owner::default()
    }));
    let budget = super::CustodyBudget::default();
    let lease = claim("proj", "run").lease().clone();
    let mut inventory =
        super::CustodyInventory::new(&caller("proj"), &lease, &budget, 0, Box::new(owner.clone()));
    for seq in 1..=256 {
        assert_eq!(
            inventory
                .keep(event("first batch".into()))
                .expect("number input"),
            seq
        );
    }
    assert!(inventory.outstanding.has_refusal());
    let first_charge = budget.0.used();
    assert!(first_charge > 0);
    assert_eq!(
        inventory
            .keep(event("next batch".into()))
            .expect("intake during refusal"),
        257
    );
    assert!(owner.lock().expect("scripted owner").taken.is_empty());
    owner.lock().expect("scripted owner").refuse = false;
    tokio::time::advance(std::time::Duration::from_millis(25)).await;
    inventory.submit_due();
    let cx = &mut std::task::Context::from_waker(std::task::Waker::noop());
    assert!(
        inventory.poll_receipt(cx).is_pending(),
        "drop the first receipt wait"
    );
    for seq in 258..=512 {
        assert_eq!(
            inventory
                .keep(event("next batch".into()))
                .expect("intake during wait"),
            seq
        );
    }
    assert_eq!(
        owner.lock().expect("scripted owner").taken,
        [Taken::Rows((1..=256).collect())]
    );

    {
        let mut owner = owner.lock().expect("scripted owner");
        owner.hold = false;
        owner.fail_settle = true;
    }
    let both_charges = budget.0.used();
    assert!(both_charges > first_charge);
    assert_eq!(inventory.poll_receipt(cx), std::task::Poll::Ready(None));
    assert_eq!(budget.0.used(), both_charges);
    tokio::time::advance(std::time::Duration::from_millis(25)).await;
    assert_eq!(
        inventory.poll_receipt(cx),
        std::task::Poll::Ready(Some(256))
    );
    inventory.submit_due();
    assert_eq!(
        inventory.poll_receipt(cx),
        std::task::Poll::Ready(Some(512))
    );
    let owner = owner.lock().expect("scripted owner");
    assert_eq!(
        owner.taken,
        [
            Taken::Rows((1..=256).collect()),
            Taken::Rows((257..=512).collect())
        ]
    );
    assert_eq!(owner.settles, 2);
    assert!(!owner.sealed);
    assert_eq!(budget.0.used(), 0);
}

/// A collector resumed at `after`, under an aggregate that [`unfit`] exceeds,
/// with rows 1 and 3 kept and row 2 lost.
fn joined(budget: &Arc<Budget>, owner: &mut Owner, after: u64) -> CustodyCollector {
    owner.high = after;
    let buffer = ClaimBuffer::new(claim("proj", "run"), Arc::clone(budget), after);
    let mut collector = CustodyCollector::new(buffer, seed());
    let adapter = line("x");
    for (event, offered) in [
        (event("first".into()), Offered::Retained),
        (unfit(), Offered::Lost),
        (event("third".into()), Offered::Retained),
    ] {
        assert_eq!(collector.receive(owner, &adapter, event), Ok(offered));
    }
    collector
}

fn three_fragments() -> Vec<Taken> {
    vec![
        Taken::Rows(vec![41]),
        Taken::Gap(41, 1),
        Taken::Rows(vec![43]),
    ]
}

#[tokio::test]
async fn the_handle_hands_over_original_numbers_in_order_one_at_a_time() {
    let budget = Budget::new(SMALL);
    let mut owner = Owner::default();
    let mut collector = joined(&budget, &mut owner, 40);

    collector.drain(&mut owner).await.unwrap();

    assert_eq!(owner.taken, three_fragments());
    assert_eq!(owner.settles, 3);
    assert_eq!(budget.used(), 0);
    assert_eq!(collector.buffer.pending_losses(), 0);
}

#[tokio::test]
async fn a_dropped_wait_keeps_the_fragment_and_never_hands_it_over_twice() {
    let budget = Budget::new(SMALL);
    let mut owner = Owner {
        hold: true,
        ..Owner::default()
    };
    let mut collector = joined(&budget, &mut owner, 40);
    let kept = budget.used();

    // One poll reaches the wait; dropping the drain is a caller that gave up.
    assert!(
        futures::poll!(std::pin::pin!(collector.drain(&mut owner))).is_pending(),
        "the drain did not wait for the first fragment"
    );
    assert_eq!(owner.taken, [Taken::Rows(vec![41])]);
    assert_eq!(budget.used(), kept, "the charge left with the waiter");

    owner.hold = false;
    collector.drain(&mut owner).await.unwrap();
    assert_eq!(owner.taken, three_fragments());
    assert_eq!(owner.settles, 3);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn a_failed_settlement_keeps_the_charge_until_a_later_wait_succeeds() {
    let budget = Budget::new(SMALL);
    let mut owner = Owner {
        fail_settle: true,
        ..Owner::default()
    };
    let mut collector = joined(&budget, &mut owner, 40);
    let kept = budget.used();

    assert!(matches!(
        collector.drain(&mut owner).await,
        Err(StoreError::StaleEpoch)
    ));
    assert_eq!(owner.taken, [Taken::Rows(vec![41])]);
    assert_eq!(budget.used(), kept);

    collector.drain(&mut owner).await.unwrap();
    assert_eq!(owner.taken, three_fragments());
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn a_refused_fragment_is_kept_with_its_charge_and_delivered_once() {
    // The first fragment of rows, then the gap that follows it.
    for accepted in [0, 1] {
        let budget = Budget::new(SMALL);
        let mut owner = Owner::default();
        let mut collector = joined(&budget, &mut owner, 40);
        let kept = budget.used();
        if accepted == 1 {
            // The first fragment is taken and its wait fails, so the refusal
            // meets the fragment after it.
            owner.fail_settle = true;
            assert!(collector.drain(&mut owner).await.is_err());
        }

        owner.refuse = true;
        for _ in 0..2 {
            assert!(matches!(
                collector.drain(&mut owner).await,
                Err(StoreError::InvalidEvents(_))
            ));
            assert_eq!(owner.taken, three_fragments()[..accepted]);
        }
        if accepted == 0 {
            assert_eq!(budget.used(), kept, "a refusal released the charge");
        } else {
            assert_eq!(collector.buffer.pending_losses(), 1);
        }

        owner.refuse = false;
        collector.drain(&mut owner).await.unwrap();
        assert_eq!(owner.taken, three_fragments());
        assert_eq!(owner.settles, 3);
        assert_eq!(budget.used(), 0);
        assert_eq!(collector.buffer.pending_losses(), 0);
    }
}

#[tokio::test]
async fn the_cut_seals_the_owner_and_the_buffer_together() {
    let budget = Budget::new(SMALL);
    let mut owner = Owner::default();
    let mut collector = joined(&budget, &mut owner, 40);

    collector.cut(&mut owner).unwrap();
    assert!(owner.sealed);
    assert_eq!(
        collector.receive(&mut owner, &line("late"), event("late".into())),
        Ok(Offered::AfterCut)
    );
    collector.drain(&mut owner).await.unwrap();
    assert_eq!(owner.taken, three_fragments());
}

#[test]
fn a_line_without_a_number_is_only_counted() {
    let budget = Budget::new(SMALL);
    let mut owner = Owner {
        high: CEILING,
        ..Owner::default()
    };
    let buffer = ClaimBuffer::new(claim("proj", "run"), Arc::clone(&budget), CEILING);
    let mut collector = CustodyCollector::new(buffer, seed());

    assert_eq!(
        collector.receive(&mut owner, &usage(3, 5), event("over".into())),
        Ok(Offered::Unnumbered)
    );
    assert_eq!(collector.buffer.unnumbered(), 1);
    assert_eq!(budget.used(), 0);
}

/// One claim's inventory below both batch bounds, on tokio's paused clock, for
/// the age rule of R63. These cases call `submit_due` themselves. What wakes a
/// collector at the deadline is `Collector::run_handovers`, which is not
/// visible from here and is not covered by them.
struct Aging {
    owner: Arc<std::sync::Mutex<Owner>>,
    inventory: super::CustodyInventory,
}

impl Aging {
    fn new() -> Self {
        let owner = Arc::new(std::sync::Mutex::new(Owner::default()));
        let lease = claim("proj", "run").lease().clone();
        let inventory = super::CustodyInventory::new(
            &caller("proj"),
            &lease,
            &super::CustodyBudget::default(),
            0,
            Box::new(owner.clone()),
        );
        Self { owner, inventory }
    }

    fn keep(&mut self, text: &str) {
        self.inventory
            .keep(event(text.into()))
            .expect("number the line");
    }

    /// Move the paused clock on, then make the direct call.
    async fn submit_after(&mut self, millis: u64) {
        tokio::time::advance(Duration::from_millis(millis)).await;
        self.inventory.submit_due();
    }

    /// The owner confirms the outstanding fragment.
    fn confirm(&mut self) {
        let cx = &mut std::task::Context::from_waker(std::task::Waker::noop());
        assert!(
            matches!(
                self.inventory.poll_receipt(cx),
                std::task::Poll::Ready(Some(_))
            ),
            "no fragment was outstanding"
        );
    }

    /// Every fragment the owner has accepted so far.
    fn fragments(&self) -> usize {
        self.owner.lock().expect("scripted owner").taken.len()
    }

    /// Every row the owner has accepted so far.
    fn rows(&self) -> Vec<SequencedEvent> {
        self.owner.lock().expect("scripted owner").rows.clone()
    }
}

fn numbered(seq: u64, text: &str) -> SequencedEvent {
    SequencedEvent {
        seq,
        event: event(text.into()),
    }
}

#[tokio::test(start_paused = true)]
async fn a_second_event_leaves_the_oldest_events_deadline_in_place() {
    let mut aging = Aging::new();
    let first_arrived = tokio::time::Instant::now();
    aging.keep("first");
    aging.submit_after(100).await;
    aging.keep("second");

    assert_eq!(
        aging.inventory.handover_at(),
        Some(first_arrived + Duration::from_millis(250))
    );
}

#[tokio::test(start_paused = true)]
async fn nothing_is_handed_over_while_the_oldest_event_is_249_ms_old() {
    let mut aging = Aging::new();
    aging.keep("first");
    aging.submit_after(100).await;
    aging.keep("second");
    aging.submit_after(149).await;

    assert_eq!(aging.fragments(), 0);
}

#[tokio::test(start_paused = true)]
async fn both_events_are_handed_over_once_when_the_oldest_is_250_ms_old() {
    let mut aging = Aging::new();
    aging.keep("first");
    aging.submit_after(100).await;
    aging.keep("second");
    aging.submit_after(149).await;
    aging.submit_after(1).await;
    // Neither a repeated call, nor the receipt, nor quiet time repeats it.
    aging.submit_after(0).await;
    aging.confirm();
    aging.submit_after(1_000).await;

    assert_eq!(
        (aging.fragments(), aging.rows()),
        (1, vec![numbered(1, "first"), numbered(2, "second")])
    );
}

#[tokio::test(start_paused = true)]
async fn a_confirmed_quiet_claim_has_no_deadline() {
    let mut aging = Aging::new();
    aging.keep("first");
    aging.submit_after(250).await;
    aging.confirm();

    assert_eq!(aging.inventory.handover_at(), None);
}

#[tokio::test(start_paused = true)]
async fn the_batch_after_a_quiet_span_waits_250_ms_from_its_own_first_event() {
    let mut aging = Aging::new();
    aging.keep("first");
    aging.submit_after(250).await;
    aging.confirm();
    aging.submit_after(1_000).await;

    aging.keep("second");
    aging.submit_after(249).await;
    let early = aging.fragments();
    aging.submit_after(1).await;

    assert_eq!(
        (early, aging.fragments(), aging.rows()),
        (1, 2, vec![numbered(1, "first"), numbered(2, "second")])
    );
}

#[tokio::test(start_paused = true)]
async fn an_event_kept_during_a_flight_ages_from_its_own_arrival() {
    let mut aging = Aging::new();
    aging.keep("first");
    aging.submit_after(250).await;
    aging.submit_after(30).await;
    let second_arrived = tokio::time::Instant::now();
    aging.keep("second");
    aging.submit_after(40).await;
    aging.confirm();

    assert_eq!(
        aging.inventory.handover_at(),
        Some(second_arrived + Duration::from_millis(250))
    );
}
