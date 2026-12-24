//! `context list` over protocol 3 (spec R9, R10, R49; plan T17), **inactive**:
//! the command still asks protocol 2, and nothing calls this until plan T24.
//!
//! Which entries are live is the daemon's answer. It takes one instant on a first
//! page and carries it in the cursor, so this side passes the cursor back as it
//! came, reads no clock and filters nothing. A walk that starts again sends no
//! cursor and so is judged at a new instant.

use super::{ListFlagError, ListFlags, Listing, WALK_PAGE_LIMIT, WalkError, walk_all};
use orch_proto::error::ErrorBody;
use orch_proto::ops::results::ContextEntry;
use orch_proto::v3::page::{Page, PageArgs, Sort};
use orch_proto::v3::revision::Versioned;

/// What `context list` answers.
#[derive(Debug, Clone, PartialEq)]
pub enum ContextList {
    /// Neither flag: every entry in the 1.0 shape, by key, without revisions.
    All(Vec<ContextEntry>),
    /// `--limit` or `--cursor`: one page as the daemon gave it, with its
    /// revisions and its cursor.
    Page(Page<Versioned<ContextEntry>>),
}

/// Why `context list` gave no answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ContextListError {
    /// A flag was refused before any request.
    Flags(ListFlagError),
    /// The walk gave no list, or the daemon refused the one page asked for
    /// ([`WalkError::Daemon`]).
    List(WalkError),
}

impl std::fmt::Display for ContextListError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ContextListError::Flags(error) => error.fmt(f),
            ContextListError::List(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for ContextListError {}

fn key(row: &Versioned<ContextEntry>) -> &str {
    &row.entity.key
}

/// Answer `context list`. `fetch` asks the daemon for one page of `context.list`.
///
/// Without flags the pages are walked by the sort `id` (see [`walk_all`]), which
/// for context is the key, so the entries arrive in the 1.0 order. With a flag
/// there is one request in the list's default order, and a refusal of its cursor
/// is the answer: only a walk starts again.
pub async fn list_context(
    flags: ListFlags,
    mut fetch: impl AsyncFnMut(PageArgs) -> Result<Page<Versioned<ContextEntry>>, ErrorBody>,
) -> Result<ContextList, ContextListError> {
    match flags.plan().map_err(ContextListError::Flags)? {
        Listing::Walk => {
            let rows = walk_all(
                async |cursor| {
                    fetch(PageArgs {
                        limit: WALK_PAGE_LIMIT,
                        cursor,
                        sort: Sort::Id,
                        with_count: false,
                    })
                    .await
                },
                key,
            )
            .await
            .map_err(ContextListError::List)?;
            Ok(ContextList::All(
                rows.into_iter().map(|row| row.entity).collect(),
            ))
        }
        Listing::Page { limit, cursor } => fetch(PageArgs {
            limit,
            cursor,
            sort: Sort::Default,
            with_count: false,
        })
        .await
        .map(ContextList::Page)
        .map_err(|error| ContextListError::List(WalkError::Daemon(error))),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Arc;

    use super::*;
    use crate::list_paging::MAX_RESTARTS;
    use orch_core::clock::iso_from_epoch_ms;
    use orch_core::store::{Caller, Entity, Lane, Principal, StorageExt};
    use orch_daemon::ops::protocol3::list_page_at;
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{SqliteStorage, StorageOptions};
    use orch_proto::error::{ErrorCode, Execution};
    use orch_proto::v3::page::{Cursor, invalid_cursor_error};
    use orch_proto::v3::request::RequestFrame3;
    use orch_proto::v3::revision::Revision;
    use serde_json::{Value, json};

    type Answer = Result<Page<Versioned<ContextEntry>>, ErrorBody>;

    /// A daemon that answers from a script, in turn, and keeps what it was asked.
    struct Script {
        answers: VecDeque<Answer>,
        asked: Vec<PageArgs>,
    }

    impl Script {
        fn new(answers: impl IntoIterator<Item = Answer>) -> Self {
            Self {
                answers: answers.into_iter().collect(),
                asked: Vec::new(),
            }
        }

        async fn list(&mut self, flags: ListFlags) -> Result<ContextList, ContextListError> {
            list_context(flags, async |args| {
                self.asked.push(args);
                self.answers
                    .pop_front()
                    .expect("one request more than the script answers")
            })
            .await
        }
    }

    fn entry(key: &str) -> ContextEntry {
        ContextEntry {
            key: key.to_owned(),
            value: format!("value of {key}"),
            created_at: "2026-01-09T00:00:00.000Z".to_owned(),
            updated_at: "2026-01-09T00:00:01.000Z".to_owned(),
            ttl_ms: None,
            expires_at: None,
        }
    }

    fn versioned(entity: ContextEntry) -> Versioned<ContextEntry> {
        Versioned {
            entity,
            revision: Revision::new(7).unwrap(),
        }
    }

    fn page(keys: &[&str], next: Option<&str>) -> Page<Versioned<ContextEntry>> {
        Page {
            items: keys.iter().map(|key| versioned(entry(key))).collect(),
            next_cursor: next.map(|next| Cursor::new(next).unwrap()),
            total: None,
        }
    }

    fn flags(limit: Option<u32>, cursor: Option<&str>) -> ListFlags {
        ListFlags {
            limit,
            cursor: cursor.map(str::to_owned),
        }
    }

    /// The arguments of one request, checked against what `context.list` offers.
    fn args(limit: u32, cursor: Option<&str>, sort: Sort) -> PageArgs {
        PageArgs::check(
            "context.list",
            Some(u64::from(limit)),
            cursor.map(|c| Cursor::new(c).unwrap()),
            Some(sort),
            false,
        )
        .unwrap()
    }

    fn refusal() -> ErrorBody {
        ErrorBody::new(
            ErrorCode::StorageUnavailable,
            "storage unavailable",
            Execution::NotExecuted,
        )
    }

    #[tokio::test]
    async fn without_flags_every_page_is_walked_by_key_into_the_legacy_shape() {
        let mut timed = entry("b");
        timed.ttl_ms = Some(60_000);
        timed.expires_at = Some("2026-01-09T00:01:01.000Z".to_owned());
        let mut second = page(&[], Some("opaque two"));
        second.items.push(versioned(timed.clone()));
        let mut script = Script::new([
            Ok(page(&["B", "a"], Some("opaque one"))),
            Ok(second),
            Ok(page(&["c"], None)),
        ]);

        let listed = script.list(ListFlags::default()).await.unwrap();

        // By bytes, as 1.0 sorts: the capital first.
        let all = vec![entry("B"), entry("a"), timed, entry("c")];
        assert_eq!(listed, ContextList::All(all));
        assert_eq!(
            script.asked,
            [
                args(1000, None, Sort::Id),
                args(1000, Some("opaque one"), Sort::Id),
                args(1000, Some("opaque two"), Sort::Id),
            ]
        );
        let ContextList::All(entries) = listed else {
            unreachable!()
        };
        let printed = serde_json::to_value(entries).unwrap();
        assert_eq!(
            printed[0],
            json!({
                "key": "B",
                "value": "value of B",
                "created_at": "2026-01-09T00:00:00.000Z",
                "updated_at": "2026-01-09T00:00:01.000Z",
            }),
            "no revision and no absent time"
        );
        assert_eq!(printed[2]["ttl_ms"], 60_000);
        assert_eq!(printed[2]["expires_at"], "2026-01-09T00:01:01.000Z");

        let mut empty = Script::new([Ok(page(&[], None))]);
        assert_eq!(
            empty.list(ListFlags::default()).await,
            Ok(ContextList::All(Vec::new()))
        );
    }

    #[tokio::test]
    async fn a_restart_drops_the_entries_already_read() {
        let mut script = Script::new([
            Ok(page(&["a", "b"], Some("old"))),
            Err(invalid_cursor_error()),
            Ok(page(&["b"], Some("new"))),
            Ok(page(&["d"], None)),
        ]);
        assert_eq!(
            script.list(ListFlags::default()).await,
            Ok(ContextList::All(vec![entry("b"), entry("d")]))
        );
        assert_eq!(
            script.asked,
            [
                args(1000, None, Sort::Id),
                args(1000, Some("old"), Sort::Id),
                args(1000, None, Sort::Id),
                args(1000, Some("new"), Sort::Id),
            ]
        );
    }

    #[tokio::test]
    async fn a_limit_or_a_cursor_is_one_page_as_the_daemon_gave_it() {
        for (given, asked) in [
            (flags(Some(1), None), args(1, None, Sort::Default)),
            (flags(Some(1000), None), args(1000, None, Sort::Default)),
            (
                flags(None, Some("held")),
                args(100, Some("held"), Sort::Default),
            ),
            (
                flags(Some(2), Some("held")),
                args(2, Some("held"), Sort::Default),
            ),
        ] {
            // A page that continues, and the last one: neither is followed.
            for answer in [page(&["a"], Some("more")), page(&[], None)] {
                let mut script = Script::new([Ok(answer.clone())]);
                assert_eq!(
                    script.list(given.clone()).await,
                    Ok(ContextList::Page(answer))
                );
                assert_eq!(script.asked, std::slice::from_ref(&asked));
            }
        }
    }

    #[tokio::test]
    async fn a_flag_the_daemon_would_refuse_makes_no_request() {
        let long = "c".repeat(513);
        for (given, error) in [
            (flags(Some(0), None), ListFlagError::Limit),
            (flags(Some(1001), None), ListFlagError::Limit),
            (flags(None, Some("")), ListFlagError::Cursor),
            (flags(Some(5), Some(&long)), ListFlagError::Cursor),
        ] {
            let mut script = Script::new([]);
            let refused = script.list(given).await.unwrap_err();
            assert_eq!(refused.to_string(), error.to_string());
            assert_eq!(refused, ContextListError::Flags(error));
            assert!(script.asked.is_empty());
        }
    }

    #[tokio::test]
    async fn a_refused_page_is_the_answer_and_is_not_asked_again() {
        for error in [invalid_cursor_error(), refusal()] {
            let mut script = Script::new([Err(error.clone())]);
            assert_eq!(
                script.list(flags(None, Some("stale"))).await,
                Err(ContextListError::List(WalkError::Daemon(error)))
            );
            assert_eq!(script.asked.len(), 1);
        }
    }

    #[tokio::test]
    async fn a_walk_that_cannot_finish_gives_no_entries() {
        let first = || Ok(page(&["b"], Some("next")));
        let evicted = (0..=MAX_RESTARTS).flat_map(|_| [first(), Err(invalid_cursor_error())]);
        for (script, error) in [
            (Script::new([Err(refusal())]), WalkError::Daemon(refusal())),
            (
                Script::new([first(), Err(refusal())]),
                WalkError::Daemon(refusal()),
            ),
            (
                Script::new(evicted),
                WalkError::RestartsExhausted {
                    attempts: MAX_RESTARTS + 1,
                },
            ),
            // The key is the row's identity: repeated, or behind the last one.
            (
                Script::new([first(), Ok(page(&["b"], None))]),
                WalkError::OutOfOrder,
            ),
            (
                Script::new([first(), Ok(page(&["a"], None))]),
                WalkError::OutOfOrder,
            ),
            (
                Script::new([first(), Ok(page(&[], Some("further")))]),
                WalkError::NoProgress,
            ),
        ] {
            let mut script = script;
            let refused = script.list(ListFlags::default()).await.unwrap_err();
            assert_eq!(refused.to_string(), error.to_string());
            assert_eq!(refused, ContextListError::List(error));
            assert!(script.answers.is_empty(), "stopped early");
        }
    }

    // -- over the inactive dispatcher and SQLite -------------------------------

    // 2026-01-10T00:00:00.000Z
    const NOW: i64 = 1_768_003_200_000;

    fn owner() -> Caller {
        Caller {
            principal: Principal::Owner {
                identity: "owner".into(),
            },
            project: "p".into(),
        }
    }

    /// A store of these keys, each with its expiry as an offset from [`NOW`].
    async fn sqlite(rows: &[(&str, Option<i64>)]) -> (SqliteStorage, tempfile::TempDir) {
        let (storage, _data, root) = sqlite_at(rows).await;
        (storage, root)
    }

    /// [`sqlite`] that also hands back the data directory, to open it again.
    async fn sqlite_at(
        rows: &[(&str, Option<i64>)],
    ) -> (SqliteStorage, Arc<DataDir>, tempfile::TempDir) {
        let root = tempfile::tempdir().unwrap();
        let data = DataDir::acquire(
            &root.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .unwrap();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(Arc::clone(&data), StorageOptions::default()).unwrap();
        for (key, expires) in rows {
            let row = Entity::Context(orch_core::storage::ContextEntry {
                key: (*key).to_owned(),
                value: "synthetic".to_owned(),
                created_at: iso_from_epoch_ms(NOW - 60_000),
                updated_at: iso_from_epoch_ms(NOW - 60_000),
                ttl_ms: None,
                expires_at: expires.map(|offset| iso_from_epoch_ms(NOW + offset)),
            });
            storage
                .transaction(owner(), Lane::Entities, move |unit| {
                    unit.create(row).map(drop)
                })
                .await
                .unwrap();
        }
        (storage, data, root)
    }

    /// The dispatcher's answer at `now_ms`, decoded as a client decodes it, with
    /// at most `rows` to a page so that a few entries make several.
    async fn daemon(storage: &SqliteStorage, args: PageArgs, rows: u32, now_ms: i64) -> Answer {
        let mut wire = json!({"limit": args.limit.min(rows), "sort": args.sort});
        if let Some(cursor) = args.cursor {
            wire["cursor"] = json!(cursor);
        }
        let frame = json!({"id": 1, "req": {"op": "context.list", "args": wire}});
        let request = RequestFrame3::parse(&frame.to_string()).expect("a valid frame");
        let found = list_page_at(storage, owner(), &request, now_ms).await?;
        let found: Value = serde_json::to_value(found).unwrap();
        Ok(serde_json::from_value(found).unwrap())
    }

    fn keys<'a>(entries: impl IntoIterator<Item = &'a ContextEntry>) -> Vec<&'a str> {
        entries.into_iter().map(|e| e.key.as_str()).collect()
    }

    #[tokio::test]
    async fn expiry_is_judged_at_the_instant_the_cursor_carries() {
        let (storage, _root) = sqlite(&[
            ("c", Some(5_000)),
            ("a", None),
            ("b", Some(5_000)),
            ("d", Some(-1)),
        ])
        .await;

        // Each request is ten seconds after the last one.
        let mut now = NOW;
        let listed = list_context(ListFlags::default(), async |args| {
            let answer = daemon(&storage, args, 1, now).await;
            now += 10_000;
            answer
        })
        .await;
        let Ok(ContextList::All(entries)) = listed else {
            panic!("{listed:?}")
        };
        assert_eq!(keys(&entries), ["a", "b", "c"]);
        assert_eq!(now, NOW + 30_000, "three requests");

        // The printed cursor of one page keeps that instant in a later command.
        let one = list_context(flags(Some(1), None), async |args| {
            daemon(&storage, args, 1, NOW).await
        })
        .await;
        let Ok(ContextList::Page(one)) = one else {
            panic!("{one:?}")
        };
        assert_eq!(keys(one.items.iter().map(|row| &row.entity)), ["a"]);
        assert_eq!(one.items[0].revision, Revision::new(1).unwrap());
        let printed = one.next_cursor.expect("more remain");
        let rest = list_context(flags(None, Some(printed.as_str())), async |args| {
            daemon(&storage, args, 100, NOW + 10_000).await
        })
        .await;
        let Ok(ContextList::Page(rest)) = rest else {
            panic!("{rest:?}")
        };
        assert_eq!(keys(rest.items.iter().map(|row| &row.entity)), ["b", "c"]);
        assert_eq!(rest.next_cursor, None);
    }

    #[tokio::test]
    async fn a_walk_that_starts_again_is_judged_at_a_new_instant() {
        let (storage, _root) = sqlite(&[("a", Some(5_000)), ("b", None), ("c", Some(5_000))]).await;
        let mut calls = 0;
        let listed = list_context(ListFlags::default(), async |args| {
            calls += 1;
            match calls {
                1 => daemon(&storage, args, 1, NOW).await,
                // The first resume is refused, after `a` has been read.
                2 => Err(invalid_cursor_error()),
                _ => daemon(&storage, args, 1, NOW + 10_000).await,
            }
        })
        .await;
        let Ok(ContextList::All(entries)) = listed else {
            panic!("{listed:?}")
        };
        assert_eq!(keys(&entries), ["b"]);
    }

    /// Every open takes a new generation, so the cursor of a first page of 1000
    /// ends with the adapter that issued it, and the walk starts again.
    #[tokio::test]
    async fn a_real_reopen_between_pages_of_1000_restarts_and_returns_each_entry_once() {
        let names: Vec<String> = (0..=1000).map(|n| format!("k{n:04}")).collect();
        let rows: Vec<(&str, Option<i64>)> = names.iter().map(|k| (k.as_str(), None)).collect();
        let stored: Vec<ContextEntry> = names
            .iter()
            .map(|key| ContextEntry {
                key: key.clone(),
                value: "synthetic".to_owned(),
                created_at: iso_from_epoch_ms(NOW - 60_000),
                updated_at: iso_from_epoch_ms(NOW - 60_000),
                ttl_ms: None,
                expires_at: None,
            })
            .collect();
        let (storage, data, _root) = sqlite_at(&rows).await;

        // Control: with the adapter left open, the walk is two requests.
        let mut asked = Vec::new();
        let listed = list_context(ListFlags::default(), async |args| {
            asked.push(args.clone());
            daemon(&storage, args, WALK_PAGE_LIMIT, NOW).await
        })
        .await;
        assert_eq!(listed, Ok(ContextList::All(stored.clone())));
        assert_eq!(asked.len(), 2);

        // The same walk, with the database closed and opened before request 2.
        let mut storage = Some(storage);
        let mut asked = Vec::new();
        let mut answers: Vec<Answer> = Vec::new();
        let listed = list_context(ListFlags::default(), async |args| {
            asked.push(args.clone());
            if asked.len() == 2 {
                let old = storage.take().unwrap();
                old.close().await.unwrap();
                drop(old);
                let options = StorageOptions::default();
                storage = Some(SqliteStorage::open(Arc::clone(&data), options).unwrap());
            }
            let answer = daemon(storage.as_ref().unwrap(), args, WALK_PAGE_LIMIT, NOW).await;
            answers.push(answer.clone());
            answer
        })
        .await;

        assert_eq!(listed, Ok(ContextList::All(stored)));
        let [Ok(before), Err(refused), Ok(again), Ok(last)] = answers.as_slice() else {
            panic!(
                "page, refusal, page, page expected of {} answers",
                answers.len()
            )
        };
        assert_eq!(*refused, invalid_cursor_error());
        for first in [before, again] {
            assert_eq!(
                keys(first.items.iter().map(|row| &row.entity)),
                names[..1000]
            );
        }
        assert_eq!(keys(last.items.iter().map(|row| &row.entity)), ["k1000"]);
        assert_eq!(last.next_cursor, None);
        let cursor =
            |page: &Page<Versioned<ContextEntry>>| page.next_cursor.clone().expect("a row remains");
        let (ended, fresh) = (cursor(before), cursor(again));
        assert_ne!(ended, fresh);
        assert_eq!(
            asked,
            [
                args(1000, None, Sort::Id),
                args(1000, Some(ended.as_str()), Sort::Id),
                args(1000, None, Sort::Id),
                args(1000, Some(fresh.as_str()), Sort::Id),
            ]
        );
    }
}
