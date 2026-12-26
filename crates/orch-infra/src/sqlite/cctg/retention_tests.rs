//! What a page of Context, Config, Template and Goal keeps (#1091). Every
//! candidate is read and checked, so the work grows with the project; what is
//! held does not: the page's rows and the one candidate in hand. Synthetic data
//! only.

use super::*;
use orch_core::store::{Entity, Principal};
use rusqlite::Connection;
use std::cmp::Reverse;

const P: &str = "p";
const NOW: &str = "2026-01-01T00:00:00Z";
const COUNT: usize = 16;
const FAMILIES: [Family; 4] = [
    Family::Context,
    Family::Config,
    Family::Template,
    Family::Goal,
];

fn conn() -> Connection {
    let c = Connection::open_in_memory().unwrap();
    for step in [
        crate::sqlite::migrations::INITIAL_SCHEMA,
        crate::sqlite::migrations::ATTENTION_FACTS,
        crate::sqlite::migrations::TASK_FORMAT,
        crate::sqlite::migrations::AGENT_TEAM_RUN,
        crate::sqlite::migrations::CONTEXT_CONFIG_TEMPLATE_GOAL,
    ] {
        c.execute_batch(step).unwrap();
    }
    c
}
fn owner() -> Principal {
    Principal::Owner {
        identity: "owner".into(),
    }
}

/// Row `n` in creation order, which is also its position order. Identities and
/// goal times are permutations of `n`, so later candidates both displace held
/// rows and are turned away, whatever order the scan takes.
fn id(n: usize) -> String {
    format!("k{:02}", n * 5 % COUNT)
}
/// Every fourth context has expired at [`NOW`].
fn expired(n: usize) -> bool {
    n % 4 == 3
}
fn status(n: usize) -> GoalStatus {
    [GoalStatus::Active, GoalStatus::Paused, GoalStatus::Achieved][n % 3]
}
fn created_at(n: usize) -> String {
    // Ties, so that position decides.
    format!("c{}", n * 3 % 5)
}
fn updated_at(n: usize) -> Option<String> {
    (!n.is_multiple_of(5)).then(|| format!("u{}", n * 7 % 3))
}
fn entity(family: Family, n: usize) -> Entity {
    match family {
        Family::Context => Entity::Context(ContextEntry {
            key: id(n),
            value: "v".into(),
            created_at: NOW.into(),
            updated_at: NOW.into(),
            ttl_ms: None,
            expires_at: Some(if expired(n) {
                "2000-01-01T00:00:00Z".into()
            } else {
                "2030-01-01T00:00:00Z".into()
            }),
        }),
        Family::Config => Entity::Config(ConfigEntry {
            key: id(n),
            value: "v".into(),
        }),
        Family::Template => Entity::Template(TemplateEntry {
            name: id(n),
            body: "v".into(),
        }),
        Family::Goal => Entity::Goal(Box::new(Goal {
            id: id(n),
            title: "t".into(),
            description: String::new(),
            status: status(n),
            assignee: None,
            created_at: created_at(n),
            updated_at: updated_at(n),
        })),
    }
}
fn seed(db: &mut NativeSql<'_, '_>, family: Family) {
    for n in 0..COUNT {
        db.create(entity(family, n)).unwrap();
    }
}

/// The identities of the rows `keep` selects, ordered by `key` without any of
/// the driver's own comparison.
fn ordered<K: Ord>(keep: impl Fn(usize) -> bool, key: impl Fn(usize) -> K) -> Vec<String> {
    let mut rows: Vec<usize> = (0..COUNT).filter(|n| keep(*n)).collect();
    rows.sort_by_key(|n| key(*n));
    rows.into_iter().map(id).collect()
}

/// Each selection of a family with the identities it must list.
fn selections(family: Family) -> Vec<(Filter, Sort, Vec<String>)> {
    let by_id = |filter: Filter, keep: &dyn Fn(usize) -> bool| {
        [Sort::Default, Sort::Id].map(|sort| (filter.clone(), sort, ordered(keep, id)))
    };
    match family {
        Family::Context => [
            by_id(Filter::Context { live_at: None }, &|_| true),
            by_id(
                Filter::Context {
                    live_at: Some(NOW.into()),
                },
                &|n| !expired(n),
            ),
        ]
        .concat(),
        Family::Config => by_id(Filter::Config, &|_| true).into(),
        Family::Template => by_id(Filter::Templates, &|_| true).into(),
        Family::Goal => [None, Some(GoalStatus::Active)]
            .into_iter()
            .flat_map(|wanted| {
                let keep = move |n| wanted.is_none_or(|wanted| status(n) == wanted);
                let filter = Filter::Goals { status: wanted };
                let default = ordered(keep, |n| {
                    let updated = updated_at(n);
                    // Rank, present before absent, newest first, position.
                    (n % 3, updated.is_none(), Reverse(updated), n)
                });
                [
                    (filter.clone(), Sort::Default, default),
                    (
                        filter.clone(),
                        Sort::CreatedAt,
                        ordered(keep, |n| (created_at(n), n)),
                    ),
                    (filter, Sort::Id, ordered(keep, id)),
                ]
            })
            .collect(),
    }
}

#[test]
fn a_page_keeps_its_rows_and_one_candidate_however_many_it_checks() {
    for family in FAMILIES {
        let (_temp, data) = crate::sqlite::test_data();
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut conn = conn();
        let tx = conn.transaction().unwrap();
        let who = owner();
        let mut db = NativeSql::new(&tx, &disk, P, Some(&who), 1_000);
        seed(&mut db, family);
        for (filter, sort, expected) in selections(family) {
            for limit in [1, 3, 1000] {
                // Walk the whole list: every page has the same bound and cost.
                let mut seen: Vec<String> = Vec::new();
                let mut last: Option<Record> = None;
                loop {
                    let label = format!("{filter:?} {sort:?} limit {limit} after {}", seen.len());
                    let query = || NativeSelection {
                        filter: &filter,
                        sort,
                    };
                    let after = last.as_ref().map(|row| query().key_of(row).unwrap());
                    probe::take();
                    let page = db.select_after(query(), after.as_ref(), limit).unwrap();
                    let (checked, rows) = probe::take();
                    assert_eq!(checked, COUNT, "{label}");
                    assert!(rows <= limit + 1, "{label}: {rows} rows");
                    // The bound is reached, so the probe does see the page.
                    if seen.is_empty() && expected.len() > limit {
                        assert_eq!(rows, limit + 1, "{label}");
                    }
                    assert_eq!(page.total, expected.len() as u64, "{label}");
                    assert_eq!(
                        page.items.len(),
                        limit.min(expected.len() - seen.len()),
                        "{label}"
                    );
                    seen.extend(page.items.iter().map(|r| r.entity.id().to_owned()));
                    assert_eq!(page.has_more, seen.len() < expected.len(), "{label}");
                    if !page.has_more {
                        break;
                    }
                    last = page.items.last().cloned();
                }
                assert_eq!(seen, expected, "{filter:?} {sort:?} limit {limit}");
            }
        }
    }
}

/// Change one row's detail-backed text behind the driver's back.
fn drift(tx: &Transaction<'_>, family: Family, id: &str) {
    let changed = match family {
        Family::Context => tx.execute(
            "UPDATE context_entries SET value='drift' WHERE key=?1",
            [id],
        ),
        Family::Config => tx.execute("UPDATE project_config SET value='drift' WHERE key=?1", [id]),
        Family::Template => tx.execute("UPDATE templates SET body='drift' WHERE name=?1", [id]),
        Family::Goal => tx.execute("UPDATE goals SET title='drift' WHERE id=?1", [id]),
    };
    assert_eq!(changed.unwrap(), 1);
}
/// Make one stored key TEXT that is not UTF-8. `0xff` sorts after every key.
fn break_key(tx: &Transaction<'_>, family: Family, id: &str) {
    let changed = match family {
        Family::Context => tx.execute(
            "UPDATE context_entries SET key=CAST(x'ff' AS TEXT) WHERE key=?1",
            [id],
        ),
        Family::Config => tx.execute(
            "UPDATE project_config SET key=CAST(x'ff' AS TEXT) WHERE key=?1",
            [id],
        ),
        Family::Template => tx.execute(
            "UPDATE templates SET name=CAST(x'ff' AS TEXT) WHERE name=?1",
            [id],
        ),
        Family::Goal => tx.execute("UPDATE goals SET id=CAST(x'ff' AS TEXT) WHERE id=?1", [id]),
    };
    assert_eq!(changed.unwrap(), 1);
}

#[test]
fn damage_anywhere_refuses_a_page_that_is_already_full() {
    for family in FAMILIES {
        let (_temp, data) = crate::sqlite::test_data();
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut conn = conn();
        let tx = conn.transaction().unwrap();
        let who = owner();
        let mut db = NativeSql::new(&tx, &disk, P, Some(&who), 1_000);
        seed(&mut db, family);
        let filter = match family {
            Family::Context => Filter::Context {
                live_at: Some(NOW.into()),
            },
            Family::Config => Filter::Config,
            Family::Template => Filter::Templates,
            Family::Goal => Filter::Goals {
                status: Some(GoalStatus::Active),
            },
        };
        let query = || NativeSelection {
            filter: &filter,
            sort: Sort::Id,
        };
        let first = db.select_after(query(), None, 1).unwrap();
        let key = query().key_of(&first.items[0]).unwrap();
        let read = || db.select_after(query(), Some(&key), 1);
        let healthy = read().unwrap();
        assert_eq!((healthy.items.len(), healthy.has_more), (1, true));
        // Each row in turn: before the cursor, on the page, behind it, and left
        // out by the filter.
        for n in 0..COUNT {
            tx.execute_batch("SAVEPOINT damage").unwrap();
            drift(&tx, family, &id(n));
            assert!(
                matches!(
                    read(),
                    Err(NativeError::Corrupt {
                        check: "projection",
                        ..
                    })
                ),
                "{family:?} row {n}"
            );
            tx.execute_batch("ROLLBACK TO damage; RELEASE damage")
                .unwrap();
        }
        // A key that cannot be decoded, stepped after the page is full.
        break_key(&tx, family, &id(COUNT - 1));
        assert!(
            matches!(
                read(),
                Err(NativeError::Corrupt {
                    check: "text encoding",
                    ref locator,
                    ..
                }) if locator == "native/id"
            ),
            "{family:?}"
        );
    }
}
