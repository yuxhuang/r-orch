//! The three optional list filters (ADR 0020, "Amendment for T17 optional
//! filters"), shared by every v2 registration: membership before the count and
//! the page cut, and cursors bound to every new field.

use super::*;

const NOW: &str = "2026-01-10T00:00:00.000Z";
const HOUR_MS: u64 = 3_600_000;

fn now_ms() -> i64 {
    orch_core::clock::epoch_ms_from_iso(NOW).unwrap()
}

fn runs(task: Option<&str>, agent: Option<&str>, finished_since: Option<(i64, u64)>) -> Filter {
    Filter::Runs {
        task: task.map(str::to_owned),
        agent: agent.map(str::to_owned),
        finished_since,
    }
}

fn messages(recipient: Option<&str>, participant: Option<&str>) -> Filter {
    Filter::Messages {
        recipient: recipient.map(str::to_owned),
        participant: participant.map(str::to_owned),
    }
}

fn context_at(live_at: Option<&str>) -> Filter {
    Filter::Context {
        live_at: live_at.map(str::to_owned),
    }
}

fn finished(id: &str, task_id: &str, agent_id: &str, finished_at: Option<&str>) -> Entity {
    Entity::Run(Box::new(Run {
        task_id: task_id.into(),
        agent_id: agent_id.into(),
        finished_at: finished_at.map(str::to_owned),
        ..run(id, STAMP)
    }))
}

fn sent(id: &str, from: &str, to: Option<&str>, expires_at: Option<&str>) -> Entity {
    Entity::Message(Box::new(Message {
        from_agent_id: from.into(),
        to_agent_id: to.map(str::to_owned),
        expires_at: expires_at.map(str::to_owned),
        ..message(id)
    }))
}

fn broadcast(id: &str, from: &str, to: Option<&str>) -> Entity {
    Entity::Message(Box::new(Message {
        channel: MessageChannel::Broadcast,
        from_agent_id: from.into(),
        to_agent_id: to.map(str::to_owned),
        ..message(id)
    }))
}

fn expiring(key: &str, expires_at: Option<&str>) -> Entity {
    let Entity::Context(mut entry) = context(key) else {
        unreachable!("context() builds a context entry");
    };
    entry.expires_at = expires_at.map(str::to_owned);
    Entity::Context(entry)
}

async fn create_all(s: &dyn Storage, values: Vec<Entity>) {
    for value in values {
        create(s, owner("p"), value).await;
    }
}

/// Every page of a walk of `limit` rows: the identities in order, with the count
/// of the whole filter on each page.
async fn walk(s: &dyn Storage, filter: &Filter, sort: Sort, limit: usize) -> Vec<String> {
    let mut cursor = None;
    let mut seen = Vec::new();
    let mut totals = Vec::new();
    loop {
        let request = PageRequest {
            limit,
            cursor,
            sort,
            with_count: true,
        };
        let page = list(s, owner("p"), filter, &request).await;
        totals.push(page.total.unwrap());
        assert!(page.next_cursor.is_none() || page.items.len() == limit);
        seen.extend(ids(&page).into_iter().map(str::to_owned));
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
        assert!(seen.len() < 1_000, "the walk does not end");
    }
    assert!(
        totals.iter().all(|total| *total == seen.len() as u64),
        "{totals:?} for {seen:?}"
    );
    seen
}

pub async fn optional_filters_omitted_preserve_encoding_and_results(b: Backend) {
    // The bytes of the forms that existed before the fields.
    for (filter, bytes) in [
        (
            runs(None, None, None),
            r#"{"kind":"runs","task":null,"agent":null}"#,
        ),
        (
            messages(None, None),
            r#"{"kind":"messages","recipient":null}"#,
        ),
        (context_at(None), r#"{"kind":"context"}"#),
    ] {
        assert_eq!(serde_json::to_string(&filter).unwrap(), bytes);
        assert_eq!(serde_json::from_str::<Filter>(bytes).unwrap(), filter);
    }
    for (filter, bytes) in [
        (
            runs(None, None, Some((-5, u64::MAX))),
            r#"{"kind":"runs","task":null,"agent":null,"finished_since":[-5,18446744073709551615]}"#,
        ),
        (
            messages(None, Some("a")),
            r#"{"kind":"messages","recipient":null,"participant":"a"}"#,
        ),
        (context_at(Some("t")), r#"{"kind":"context","live_at":"t"}"#),
    ] {
        assert_eq!(serde_json::to_string(&filter).unwrap(), bytes);
        assert_eq!(serde_json::from_str::<Filter>(bytes).unwrap(), filter);
    }

    let s = b.storage.as_ref();
    create_all(
        s,
        vec![
            finished("run_old", "t", "a", Some("2000-01-01T00:00:00.000Z")),
            finished("run_open", "t", "a", None),
            sent("msg_a", "p", Some("q"), None),
            sent("msg_b", "q", None, Some("2000-01-01T00:00:00.000Z")),
            expiring("ctx_old", Some("2000-01-01T00:00:00.000Z")),
            expiring("ctx_open", None),
        ],
    )
    .await;
    assert_eq!(
        walk(s, &runs(None, None, None), Sort::Id, 1).await,
        ["run_old", "run_open"]
    );
    assert_eq!(
        walk(s, &messages(None, None), Sort::Id, 1).await,
        ["msg_a", "msg_b"]
    );
    assert_eq!(
        walk(s, &context_at(None), Sort::Id, 1).await,
        ["ctx_old", "ctx_open"]
    );
}

pub async fn finished_since_uses_native_projection_before_paging(b: Backend) {
    let s = b.storage.as_ref();
    // The cut is one hour before NOW: 2026-01-09T23:00:00.000Z.
    let projected_before = [
        ("run_before", "2026-01-09T22:59:59.999Z"),
        // Lexically after the cut, an instant before it.
        ("run_offset_before", "2026-01-10T00:00:00.000+02:00"),
        ("run_lower_case", "2020-01-01t00:00:00z"),
        ("run_zeros", "2020-01-01T00:00:00.5000000Z"),
        ("run_leap_day", "2020-02-29T00:00:00-00:00"),
    ];
    let at_or_after = [
        ("run_at", "2026-01-09T23:00:00.000Z"),
        ("run_after", "2026-01-09T23:00:00.001Z"),
        // Lexically before the cut, the cut itself.
        ("run_offset_at", "2026-01-09T21:00:00-02:00"),
    ];
    // None of these names an instant to the storage projection, although the
    // 1.0 decoder reads several of them as long before the cut.
    let unprojectable = [
        ("run_bare", "2020-01-01"),
        ("run_space", "2020-01-01 00:00:00.000Z"),
        ("run_minute", "2020-01-01T00:00Z"),
        ("run_zoneless", "2020-01-01T00:00:00"),
        ("run_no_colon", "2020-01-01T00:00:00+0000"),
        ("run_hour_24", "2020-01-01T24:00:00.000Z"),
        ("run_leap_second", "2020-12-31T23:59:60Z"),
        ("run_rolled", "2020-02-30T00:00:00Z"),
        ("run_not_leap", "1900-02-29T00:00:00Z"),
        ("run_submilli", "2020-01-01T00:00:00.0005Z"),
        ("run_no_fraction", "2020-01-01T00:00:00.Z"),
        ("run_expanded", "+002020-01-01T00:00:00Z"),
        ("run_below_range", "0000-01-01T00:00:00+01:00"),
        ("run_offset_24", "2020-01-01T00:00:00+24:00"),
        ("run_trailing", "2020-01-01T00:00:00Z "),
        ("run_word", "never"),
        ("run_empty", ""),
    ];
    let mut rows: Vec<Entity> = projected_before
        .iter()
        .chain(&at_or_after)
        .chain(&unprojectable)
        .map(|(id, at)| finished(id, "tsk_1", "agt_1", Some(at)))
        .collect();
    rows.push(finished("run_open", "tsk_1", "agt_1", None));
    rows.push(finished("run_other_agent", "tsk_1", "agt_2", Some(NOW)));
    rows.push(finished("run_other_task", "tsk_2", "agt_1", Some(NOW)));
    create_all(s, rows).await;

    let mut kept: Vec<&str> = at_or_after
        .iter()
        .chain(&unprojectable)
        .map(|(id, _)| *id)
        .chain(["run_open", "run_other_agent", "run_other_task"])
        .collect();
    kept.sort();
    let since = Some((now_ms(), HOUR_MS));
    for limit in [1, 2, 1000] {
        assert_eq!(
            walk(s, &runs(None, None, since), Sort::Id, limit).await,
            kept
        );
    }

    // With task and agent, before the count and the cut.
    let conjunction: Vec<&str> = kept
        .iter()
        .copied()
        .filter(|id| !matches!(*id, "run_other_agent" | "run_other_task"))
        .collect();
    for sort in [Sort::Default, Sort::Attempt, Sort::Id] {
        assert_eq!(
            walk(s, &runs(Some("tsk_1"), Some("agt_1"), since), sort, 2).await,
            conjunction,
            "{sort:?}"
        );
    }
    assert_eq!(
        walk(s, &runs(None, Some("agt_2"), since), Sort::Default, 1).await,
        ["run_other_agent"]
    );
    assert_eq!(
        walk(s, &runs(Some("tsk_2"), None, since), Sort::Default, 1).await,
        ["run_other_task"]
    );

    // A zero interval cuts at the instant. An interval or instant beyond the
    // signed range saturates and keeps everything.
    let at_now = walk(s, &runs(None, None, Some((now_ms(), 0))), Sort::Id, 1000).await;
    assert!(at_now.contains(&"run_other_agent".to_owned()));
    assert!(!at_now.contains(&"run_after".to_owned()));
    let all = walk(s, &runs(None, None, None), Sort::Id, 1000).await;
    for saturated in [(now_ms(), u64::MAX), (i64::MIN, 1)] {
        assert_eq!(
            walk(s, &runs(None, None, Some(saturated)), Sort::Id, 1000).await,
            all,
            "{saturated:?}"
        );
    }
}

pub async fn message_participant_matches_once_before_paging(b: Backend) {
    let s = b.storage.as_ref();
    // Longer than the 64 KiB a column holds inline.
    let long = "p".repeat(65_537);
    create_all(
        s,
        vec![
            sent("msg_sent", "p", Some("q"), None),
            sent("msg_received", "q", Some("p"), None),
            sent("msg_self", "p", Some("p"), None),
            sent("msg_broadcast_own", "p", None, None),
            sent("msg_broadcast_other", "q", None, None),
            sent("msg_unrelated", "q", Some("r"), None),
            sent("msg_case", "P", Some("Q"), None),
            sent("msg_long_from", &long, Some("q"), None),
            sent("msg_long_to", "q", Some(&long), None),
        ],
    )
    .await;
    let own = ["msg_broadcast_own", "msg_received", "msg_self", "msg_sent"];
    for limit in [1, 3, 1000] {
        assert_eq!(
            walk(s, &messages(None, Some("p")), Sort::Id, limit).await,
            own
        );
    }
    // Creation times are equal, so the default order is that of creation.
    assert_eq!(
        walk(s, &messages(None, Some("p")), Sort::Default, 1).await,
        ["msg_sent", "msg_received", "msg_self", "msg_broadcast_own"]
    );
    assert_eq!(
        walk(s, &messages(None, Some(&long)), Sort::Id, 1).await,
        ["msg_long_from", "msg_long_to"]
    );
    assert!(
        walk(s, &messages(None, Some("nobody")), Sort::Id, 1)
            .await
            .is_empty()
    );

    // Both names at once are refused before any read: even a cursor that
    // would be refused is not looked at.
    let both = messages(Some("p"), Some("p"));
    for cursor in [None, Some(Cursor::new("not-a-cursor".into()).unwrap())] {
        let request = PageRequest {
            cursor: cursor.clone(),
            ..Default::default()
        };
        let snapshot = s.read(owner("p")).await.unwrap();
        assert!(matches!(
            snapshot.list(&both, &request).await,
            Err(StoreError::InvalidPage(_))
        ));
        let filter = both.clone();
        let refused = s
            .transaction(owner("p"), Lane::Entities, move |u| {
                Ok(matches!(
                    u.list(&filter, &request),
                    Err(StoreError::InvalidPage(_))
                ))
            })
            .await
            .unwrap();
        assert!(refused, "{cursor:?}");
    }
}

/// The `Broadcast` channel changes nothing: a fanout copy has a recipient and
/// matches either end of it, and a row without one matches only its sender.
pub async fn message_participant_matches_a_broadcast_by_sender_or_recipient(b: Backend) {
    let s = b.storage.as_ref();
    create_all(
        s,
        vec![
            broadcast("msg_to_p", "q", Some("p")),
            broadcast("msg_from_p", "p", Some("r")),
            broadcast("msg_between_others", "q", Some("r")),
            broadcast("msg_self", "p", Some("p")),
            broadcast("msg_open_from_p", "p", None),
            broadcast("msg_open_from_q", "q", None),
        ],
    )
    .await;

    for limit in [1, 1000] {
        assert_eq!(
            walk(s, &messages(None, Some("p")), Sort::Id, limit).await,
            ["msg_from_p", "msg_open_from_p", "msg_self", "msg_to_p"]
        );
    }
    // A recipient who sent nothing sees no row that lacks a recipient.
    assert_eq!(
        walk(s, &messages(None, Some("r")), Sort::Id, 1).await,
        ["msg_between_others", "msg_from_p"]
    );
    // Creation times are equal, so the default order is that of creation.
    assert_eq!(
        walk(s, &messages(None, Some("p")), Sort::Default, 1).await,
        ["msg_to_p", "msg_from_p", "msg_self", "msg_open_from_p"]
    );
    // The fixture is what it says after the round trip through the store.
    let all = list(
        s,
        owner("p"),
        &messages(None, None),
        &PageRequest::default(),
    )
    .await;
    assert_eq!(all.items.len(), 6);
    for record in &all.items {
        let Entity::Message(stored) = &record.entity else {
            unreachable!("a message list holds messages");
        };
        assert_eq!(stored.channel, MessageChannel::Broadcast, "{}", stored.id);
    }
}

pub async fn context_live_at_uses_inbox_lexical_expiry_before_paging(b: Backend) {
    let s = b.storage.as_ref();
    let at = "2026-01-01T00:00:00.000Z";
    let rows: [(&str, Option<&str>, bool); 11] = [
        ("a_absent", None, true),
        ("b_before", Some("2025-12-31T23:59:59.999Z"), false),
        ("c_equal", Some(at), true),
        ("d_after", Some("2026-01-01T00:00:00.001Z"), true),
        // Text order, not instants: each of the next three reads the other way
        // when parsed.
        ("e_bare_date", Some("2026-01-01"), false),
        ("f_offset", Some("2026-01-01T01:00:00.000+02:00"), true),
        ("g_space", Some("2026-01-01 23:00:00Z"), false),
        ("h_empty", Some(""), false),
        ("i_word", Some("never"), true),
        ("j_no_millis", Some("2026-01-01T00:00:00Z"), true),
        ("k_old", Some("1999-01-01T00:00:00.000Z"), false),
    ];
    let mut values = Vec::new();
    for (id, expires_at, _) in rows {
        values.push(expiring(id, expires_at));
        values.push(sent(id, "q", Some("p"), expires_at));
    }
    create_all(s, values).await;
    let live: Vec<&str> = rows
        .iter()
        .filter(|(_, _, live)| *live)
        .map(|(id, _, _)| *id)
        .collect();
    for limit in [1, 2, 1000] {
        assert_eq!(walk(s, &context_at(Some(at)), Sort::Id, limit).await, live);
    }
    assert_eq!(walk(s, &context_at(Some(at)), Sort::Default, 1).await, live);
    let inbox = Filter::PendingMessages {
        recipient: "p".into(),
        now: at.into(),
    };
    assert_eq!(walk(s, &inbox, Sort::Id, 1).await, live, "as the inbox");
}

pub async fn optional_filter_cursor_rejects_changed_query(b: Backend) {
    let s = b.storage.as_ref();
    let mut values = Vec::new();
    for n in ["1", "2", "3"] {
        values.push(finished(&format!("run_{n}"), "t", "a", None));
        values.push(sent(&format!("msg_{n}"), "p", Some("p"), None));
        values.push(expiring(&format!("ctx_{n}"), None));
    }
    create_all(s, values).await;
    let as_of = now_ms();
    // The first and the second pair derive one cutoff from other inputs, and
    // so do the two saturated intervals.
    let families: [(Vec<Filter>, &str); 4] = [
        (
            vec![
                runs(None, None, Some((as_of, HOUR_MS))),
                runs(None, None, Some((as_of + 1, HOUR_MS + 1))),
                runs(None, None, Some((as_of + 1, HOUR_MS))),
                runs(None, None, Some((as_of, HOUR_MS + 1))),
                runs(None, None, None),
                runs(Some("t"), None, Some((as_of, HOUR_MS))),
            ],
            "run_2",
        ),
        (
            vec![
                runs(None, None, Some((as_of, u64::MAX))),
                runs(None, None, Some((as_of, u64::MAX - 1))),
            ],
            "run_2",
        ),
        (
            vec![
                messages(None, Some("p")),
                messages(None, Some("q")),
                messages(Some("p"), None),
                messages(None, None),
            ],
            "msg_2",
        ),
        (
            vec![
                context_at(Some("2026-01-01T00:00:00.000Z")),
                context_at(Some("2026-01-01T00:00:00.001Z")),
                context_at(None),
            ],
            "ctx_2",
        ),
    ];
    for (filters, second) in families {
        for (issued, filter) in filters.iter().enumerate() {
            let mut request = PageRequest {
                limit: 1,
                sort: Sort::Id,
                ..Default::default()
            };
            let first = list(s, owner("p"), filter, &request).await;
            // A filter that matches no row issues no cursor to change.
            let Some(cursor) = first.next_cursor else {
                assert!(first.items.is_empty(), "{filter:?}");
                continue;
            };
            request.cursor = Some(cursor);
            let snapshot = s.read(owner("p")).await.unwrap();
            for (resumed, other) in filters.iter().enumerate() {
                let page = snapshot.list(other, &request).await;
                if resumed == issued {
                    assert_eq!(ids(&page.unwrap()), [second], "{filter:?}");
                } else {
                    assert!(
                        matches!(page, Err(StoreError::InvalidCursor)),
                        "{filter:?} resumed as {other:?}: {page:?}"
                    );
                }
            }
        }
    }
}
