//! What a page costs (#1091). Every candidate is read and checked, so the work
//! grows linearly with the inbox; what is kept does not: the page's rows and the
//! one candidate in hand.
use super::*;
use crate::sqlite::retry_message::message::{OrderKey, probe};
use std::borrow::Cow;

const NOW: &str = "2026-11-20T10:00:00Z";
/// Over the inline threshold, so each body is an object of its own.
const BODY: usize = 70_000;
/// The text bytes of one seeded row: every slot has a fixed width.
const ITEM: usize = BODY + "m000".len() + "agt_1".len() + "agt_2".len() + "subject".len() + 20 + 20;

fn body(n: usize) -> String {
    format!("{n:04}{}", "b".repeat(BODY - 4))
}

/// Candidate `n` of `count`. Ids and times are two different permutations of
/// `n`, so whatever order the scan takes, later candidates both displace held
/// rows and are turned away. Every fourth has expired: it is still a candidate.
fn candidate(n: usize, count: usize) -> Message {
    let mut m = message(&format!("m{:03}", n * 5 % count));
    let at = n * 3 % count;
    m.created_at = format!("2026-11-20T09:{:02}:{:02}Z", at / 60, at % 60);
    m.expires_at = Some(if n % 4 == 3 {
        "2000-01-01T00:00:00Z".into()
    } else {
        "2030-01-01T00:00:00Z".into()
    });
    m.body = body(n);
    m
}

/// `count` candidates and two rows the narrowing excludes. Returns the ids the
/// inbox selects, in the default order and in the id order.
fn seed(rig: &mut Rig, count: usize) -> (Vec<String>, Vec<String>) {
    let mut live = Vec::new();
    for n in 0..count {
        let m = candidate(n, count);
        rig.create("p", &m);
        if n % 4 != 3 {
            live.push((m.created_at, m.id));
        }
    }
    let mut elsewhere = message("elsewhere");
    elsewhere.to_agent_id = Some("other".into());
    rig.create("p", &elsewhere);
    let mut delivered = message("delivered");
    delivered.status = MessageStatus::Delivered;
    rig.create("p", &delivered);

    live.sort();
    let default: Vec<String> = live.iter().map(|(_, id)| id.clone()).collect();
    let mut by_id = default.clone();
    by_id.sort();
    (default, by_id)
}

fn tuple(sort: Sort, record: &Record) -> OrderKey<'static> {
    let filter = pending("agt_2", NOW);
    let selection = MessageSelection {
        filter: &filter,
        sort,
    };
    match selection.key_of(record).unwrap() {
        OrderKey::Id(id) => OrderKey::Id(Cow::Owned(id.into_owned())),
        OrderKey::Default {
            created_at,
            position,
            id,
        } => OrderKey::Default {
            created_at: Cow::Owned(created_at.into_owned()),
            position,
            id: Cow::Owned(id.into_owned()),
        },
    }
}

#[test]
fn a_page_keeps_its_rows_and_one_candidate_however_many_it_checks() {
    let filter = pending("agt_2", NOW);
    for count in [8, 64] {
        let mut rig = rig();
        let (default, by_id) = seed(&mut rig, count);
        for (sort, expected) in [(Sort::Default, default), (Sort::Id, by_id)] {
            for limit in [1, 3] {
                // Walk the whole inbox: every page has the same bound and cost.
                let mut seen = Vec::new();
                let mut after = None;
                loop {
                    probe::take();
                    rig.blobs.take_accesses();
                    let page = rig
                        .reader("p")
                        .select_after(
                            MessageSelection {
                                filter: &filter,
                                sort,
                            },
                            after.as_ref(),
                            limit,
                        )
                        .unwrap();
                    let scan = probe::take();
                    let label = format!("{count} candidates, {sort:?}, limit {limit}");
                    // Linear work: every candidate is checked, body object and all.
                    assert_eq!(scan.checked, count, "{label}");
                    let opened = rig
                        .blobs
                        .take_accesses()
                        .iter()
                        .filter(|access| access.op == "open")
                        .count();
                    assert_eq!(opened, count, "{label}");
                    // Bounded retention: the page and the candidate in hand.
                    assert!(scan.rows <= limit + 1, "{label}: {} rows", scan.rows);
                    assert!(
                        scan.bytes <= (limit + 1) * ITEM,
                        "{label}: {} bytes",
                        scan.bytes
                    );
                    if after.is_none() {
                        assert_eq!(scan.bytes, (limit + 1) * ITEM, "{label}");
                    }
                    assert_eq!(page.total, expected.len() as u64, "{label}");
                    seen.extend(page.items.iter().map(|r| id_of(r).to_owned()));
                    assert_eq!(page.has_more, seen.len() < expected.len(), "{label}");
                    if !page.has_more {
                        break;
                    }
                    assert_eq!(page.items.len(), limit, "{label}");
                    after = page.items.last().map(|r| tuple(sort, r));
                }
                assert_eq!(
                    seen, expected,
                    "{count} candidates, {sort:?}, limit {limit}"
                );
            }
        }
    }
}

#[test]
fn damage_outside_a_full_page_still_refuses_it() {
    let mut rig = rig();
    let (default, by_id) = seed(&mut rig, 8);
    let filter = pending("agt_2", NOW);
    for (sort, expected) in [(Sort::Default, default), (Sort::Id, by_id)] {
        // The page is the second live row. Damaged in turn: the row before the
        // cursor, the last row behind the page, and an expired one.
        let after = tuple(sort, &rig.get("p", &expected[0]).unwrap());
        let read = |rig: &Rig| {
            rig.reader("p").select_after(
                MessageSelection {
                    filter: &filter,
                    sort,
                },
                Some(&after),
                1,
            )
        };
        let healthy = read(&rig).unwrap();
        assert_eq!(
            healthy.items.iter().map(id_of).collect::<Vec<_>>(),
            [&expected[1]]
        );
        assert!(healthy.has_more);
        let expired = candidate(3, 8);
        for id in [&expected[0], expected.last().unwrap(), &expired.id] {
            let n = (0..8).find(|n| candidate(*n, 8).id == *id).unwrap();
            let path = rig.object_path(&BlobHash::of(body(n).as_bytes()).to_string());
            let original = std::fs::read(&path).unwrap();
            // Same length, so only reading the bytes can tell.
            std::fs::write(&path, vec![b'x'; original.len()]).unwrap();
            assert_eq!(
                damage(read(&rig).map(|_| ())),
                (0, "referenced bytes", "/body"),
                "{sort:?} {id}"
            );
            std::fs::write(&path, original).unwrap();
        }
        assert!(read(&rig).is_ok());
    }
}

#[test]
fn an_item_larger_than_a_reply_frame_is_returned_whole() {
    // As the other lists do: storage cuts a page by rows, never by bytes, and
    // the reply layer decides what fits its frame.
    let mut rig = rig();
    let mut large = message("a");
    large.body = text_of(2 * 1024 * 1024);
    rig.create("p", &large);
    rig.create("p", &message("b"));
    let filter = pending("agt_2", NOW);
    let page = rig
        .reader("p")
        .select_after(
            MessageSelection {
                filter: &filter,
                sort: Sort::Id,
            },
            None,
            1,
        )
        .unwrap();
    assert_eq!((page.items.len(), page.total, page.has_more), (1, 2, true));
    assert_eq!(body_of(&page.items[0]).len(), large.body.len());
}
