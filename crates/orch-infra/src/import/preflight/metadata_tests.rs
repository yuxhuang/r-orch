//! Listing metadata (escalation 19 and 26): `704 + 6 x name bytes` per listed entry,
//! summed over every listing, charged before the name is copied, on the selected ledger
//! and against its own maximum. Every source is a private temporary directory of
//! invented names; no document is ever opened by these tests.
use super::source::{Admission, Listing, METADATA_LIMIT, Metadata, list_bounded};
use super::*;
use crate::import::memory::{Budget, Mechanism, MemoryLimit, Phase};
use std::fs;

/// What a prepared import of `dir` keeps on the ledger until it drops: the listing, the
/// Task digest chain and the source catalogues, measured with ample room.
async fn prepared_hold(dir: &tempfile::TempDir) -> u64 {
    let b = budget(1 << 30);
    let prepared = prepare(
        dir.path().to_owned(),
        Options::new(b.clone()),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    let hold = (1 << 30) - b.remaining().unwrap();
    drop(prepared);
    assert_eq!(b.remaining().unwrap(), 1 << 30);
    hold
}

fn budget(bytes: u64) -> Budget {
    Budget::new(bytes.to_string().parse::<MemoryLimit>().unwrap())
}
fn charge(name: &str) -> u64 {
    Metadata::entry_charge(name.len()).unwrap()
}

/// `.orchestry` holds `tasks`; `tasks` holds two files that no reader may open
/// (a depth bomb: reading either would be a finding of its own).
fn project() -> (tempfile::TempDir, u64) {
    let dir = tempfile::tempdir().unwrap();
    let tasks = dir.path().join(".orchestry/tasks");
    fs::create_dir_all(&tasks).unwrap();
    let bomb = format!("{}0{}", "[".repeat(100), "]".repeat(100));
    for name in ["a.yml", "bb.yml"] {
        fs::write(tasks.join(name), &bomb).unwrap();
    }
    let total = charge("tasks") + charge("a.yml") + charge("bb.yml");
    (dir, total)
}
fn empty_project() -> (tempfile::TempDir, u64) {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir_all(dir.path().join(".orchestry/tasks")).unwrap();
    (dir, charge("tasks"))
}

#[test]
fn the_charge_is_704_plus_six_for_every_name_byte() {
    assert_eq!(Metadata::entry_charge(0), Some(704));
    assert_eq!(Metadata::entry_charge(1), Some(710));
    assert_eq!(Metadata::entry_charge(255), Some(704 + 6 * 255));
    assert_eq!(Metadata::entry_charge(usize::MAX), None, "checked product");
    assert_eq!(METADATA_LIMIT, 640 * 1024 * 1024);
}

#[test]
fn admission_takes_equality_and_refuses_one_byte_more_charging_nothing_for_it() {
    // Independent maximum, with a selected ledger far larger than it.
    let two = charge("a") + charge("bb");
    let mut meta = Metadata::new(budget(1 << 30), two);
    meta.admit(1).unwrap();
    meta.admit(2).unwrap();
    assert_eq!(meta.charged(), two, "equality fits");
    assert_eq!(
        meta.admit(0),
        Err(Admission::Maximum {
            observed: Some(two + 704)
        })
    );
    assert_eq!(meta.charged(), two, "a refused entry is not charged");

    // Overflow of the running sum is a refusal of the same kind, never a wrap.
    let mut meta = Metadata::new(budget(1 << 30), u64::MAX).with_charged(u64::MAX - 703);
    assert_eq!(meta.admit(0), Err(Admission::Maximum { observed: None }));
}

#[test]
fn the_selected_ledger_holds_the_sum_and_refuses_one_byte_more() {
    let two = charge("a") + charge("bb");
    let b = budget(two);
    let mut meta = Metadata::new(b.clone(), METADATA_LIMIT);
    meta.admit(1).unwrap();
    meta.admit(2).unwrap();
    assert_eq!(b.remaining().unwrap(), 0, "equality fits, all of it held");
    let Err(Admission::Memory(failure)) = meta.admit(0) else {
        panic!("one more entry must be refused by the ledger");
    };
    assert_eq!(
        (failure.limit, failure.observed, failure.mechanism),
        (two, Some(two + 704), Mechanism::Metadata)
    );
    assert_eq!(meta.charged(), two);
    assert_eq!(
        b.failure(),
        Some(failure),
        "the ledger kept the first failure"
    );
    // Handed over, the charge stays until the last owner drops it.
    let held = meta.into_reservation().unwrap();
    assert_eq!(held.bytes(), two);
    assert_eq!(b.remaining().unwrap(), 0);
    drop(held);
    assert_eq!(b.remaining().unwrap(), two);
}

#[test]
fn a_refused_entry_is_never_copied() {
    let dir = tempfile::tempdir().unwrap();
    for name in ["a", "b", "c", "d"] {
        fs::write(dir.path().join(name), b"").unwrap();
    }
    let confined = crate::data_dir::confined::ConfinedDir::open(dir.path()).unwrap();
    // Room for exactly two single-byte names: the third is refused before it is copied,
    // so no more than the two admitted names were ever allocated.
    let mut meta = Metadata::new(budget(2 * charge("a")), METADATA_LIMIT);
    let Listing {
        names,
        over,
        refused,
    } = list_bounded(&confined, 100, &mut meta).unwrap();
    assert_eq!(names.len(), 2);
    assert!(!over);
    assert!(matches!(refused, Some(Admission::Memory(_))), "{refused:?}");
    assert_eq!(meta.charged(), 2 * charge("a"));
}

#[tokio::test]
async fn a_selected_limit_one_short_of_the_listing_is_a_pre_write_metadata_refusal() {
    let (dir, total) = project();
    // Exactly the listing fits; it stays charged while the prepared value lives.
    let hold = prepared_hold(&dir).await;
    assert!(hold >= total, "the listing is part of what is held");
    // The two documents are read beside the listing, and refused for their depth; the
    // room one read takes (its bytes and the structural pass over them, 202 bytes each)
    // is the check's own, and is gone when the check ends.
    let room = super::admission::block(202) + super::admission::yaml_pass(202, 202, 0).unwrap();
    let b = budget(hold + room);
    let prepared = prepare(
        dir.path().to_owned(),
        Options::new(b.clone()),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    let rules: Vec<_> = prepared
        .report
        .refusals
        .listed
        .iter()
        .map(|f| f.rule)
        .collect();
    assert!(!rules.contains(&"memory_budget"), "{rules:?}");
    assert_eq!(b.remaining().unwrap(), room, "held through its last owner");
    drop(prepared);
    assert_eq!(b.remaining().unwrap(), hold + room, "released with it");

    // One byte less: the entry that does not fit is refused by the selected ledger.
    let b = budget(total - 1);
    let prepared = prepare(
        dir.path().to_owned(),
        Options::new(b.clone()),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    let listed = &prepared.report.refusals.listed;
    assert_eq!(listed.len(), 1, "{listed:?}");
    let finding = &listed[0];
    assert_eq!(
        (finding.path.as_str(), finding.rule),
        ("", "memory_budget"),
        "aggregate metadata exhaustion implicates no single item, not the directory being listed"
    );
    assert_eq!(
        (finding.limit, finding.observed.as_deref()),
        (Some(total - 1), Some(total.to_string().as_str()))
    );
    assert_eq!(
        (finding.mechanism, finding.phase),
        (Some(Mechanism::Metadata), Some(Phase::PreWrite))
    );
    assert_eq!(
        prepared.report.counts.tasks, 0,
        "no document was read after the refusal"
    );
    drop(prepared);
    assert_eq!(b.remaining().unwrap(), total - 1, "nothing leaked");
}

#[tokio::test]
async fn the_smallest_listing_is_one_entry_and_one_byte_short_refuses_at_the_root() {
    let (dir, total) = empty_project();
    let hold = prepared_hold(&dir).await;
    assert!(hold >= total, "the listing is part of what is held");
    let b = budget(hold);
    let prepared = prepare(
        dir.path().to_owned(),
        Options::new(b.clone()),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    assert!(!prepared.report.refused(), "{:?}", prepared.report.refusals);
    assert_eq!(b.remaining().unwrap(), 0);
    drop(prepared);

    let b = budget(total - 1);
    let report = preflight(
        dir.path().to_owned(),
        Options::new(b.clone()),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    let finding = &report.refusals.listed[0];
    assert_eq!(
        (finding.path.as_str(), finding.rule),
        ("", "memory_budget"),
        "the root listing is aggregate work too"
    );
    assert_eq!(finding.mechanism, Some(Mechanism::Metadata));
    assert_eq!(
        b.remaining().unwrap(),
        total - 1,
        "preflight alone keeps nothing"
    );
}

#[tokio::test]
async fn the_independent_maximum_holds_at_equality_and_refuses_one_byte_more_under_any_selection() {
    let (dir, total) = project();
    // A selection far above the maximum does not raise it.
    for selected in [1u64 << 30, 1 << 40] {
        let report = preflight(
            dir.path().to_owned(),
            Options {
                metadata_limit: total,
                ..Options::new(budget(selected))
            },
            Arc::new(SystemProbe),
        )
        .await
        .unwrap();
        let rules: Vec<_> = report.refusals.listed.iter().map(|f| f.rule).collect();
        assert!(!rules.contains(&"listing_metadata"), "{rules:?}");

        let report = preflight(
            dir.path().to_owned(),
            Options {
                metadata_limit: total - 1,
                ..Options::new(budget(selected))
            },
            Arc::new(SystemProbe),
        )
        .await
        .unwrap();
        let listed = &report.refusals.listed;
        assert_eq!(listed.len(), 1, "{listed:?}");
        let finding = &listed[0];
        assert_eq!(
            (finding.path.as_str(), finding.rule),
            ("tasks", "listing_metadata")
        );
        assert_eq!(
            (finding.limit, finding.observed.as_deref()),
            (Some(total - 1), Some(total.to_string().as_str()))
        );
        assert_eq!(
            (finding.mechanism, finding.phase),
            (None, None),
            "an independent limit, not a memory finding"
        );
        assert_eq!(report.counts.tasks, 0, "no document was read");
    }
}

#[tokio::test]
async fn ignored_and_unknown_names_are_charged_like_any_other() {
    let dir = tempfile::tempdir().unwrap();
    let orch = dir.path().join(".orchestry");
    fs::create_dir_all(&orch).unwrap();
    // Neither is a store: both are noted as not imported, and both were listed.
    fs::write(orch.join("zz.unknown"), b"").unwrap();
    fs::create_dir(orch.join("zz-dir")).unwrap();
    let total = charge("zz.unknown") + charge("zz-dir");
    let hold = prepared_hold(&dir).await;
    assert!(hold >= total, "the listing is part of what is held");
    let b = budget(hold);
    let prepared = prepare(
        dir.path().to_owned(),
        Options::new(b.clone()),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    assert!(!prepared.report.refused(), "{:?}", prepared.report.refusals);
    assert_eq!(b.remaining().unwrap(), 0);
    drop(prepared);
    let report = preflight(
        dir.path().to_owned(),
        Options::new(budget(total - 1)),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    assert_eq!(report.refusals.listed[0].rule, "memory_budget");
}
