//! R61 at the final collector: a number is given at handover by the run's one
//! counter, is the number that becomes durable, and is never given again.
use super::*;
use crate::container::diagnostic_fixture::Fixture;
use crate::container::finish_spool::port::FinishTraversal;
use crate::orchestrator::lifecycle_v2::assembly::recovery_fixture::OfflineDatabase;
use crate::orchestrator::lifecycle_v2::finish::{
    owner::{Disposition, Failure, Owner},
    owner_tests::{CommitFault, spool, synthetic_sqlite},
    tests::{seed, seed_for},
};
use orch_core::store::{StorageExt, events::EventGap};

const MAX: u64 = i64::MAX as u64;
/// The longest that one step of an unconfirmed drain or its finish may take, on
/// the real clock.
const WAIT: Duration = Duration::from_secs(10);
const BACKENDS: [&str; 3] = ["memory", "file", "sqlite"];

fn caller() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "daemon".into(),
        },
    }
}

fn output(text: &str) -> orch_domain::RunEvent {
    orch_domain::RunEvent {
        timestamp: "2026-01-01T00:00:00.000Z".into(),
        event_type: orch_domain::RunEventType::AgentOutput,
        data: serde_json::json!({ "text": text }),
    }
}

fn numbered(seq: u64) -> SequencedEvent {
    SequencedEvent {
        seq,
        event: output(&format!("event {seq}")),
    }
}

async fn resumed(storage: &dyn Storage, run: &str, stop_high: u64) -> Collector {
    let view = storage.read(caller()).await.unwrap();
    Collector::new(
        RunEventSequence::restart(view.as_ref(), run, stop_high)
            .await
            .unwrap(),
    )
}

async fn stored(
    storage: &dyn Storage,
    run: &str,
    after: u64,
) -> (Vec<SequencedEvent>, Vec<EventGap>) {
    let view = storage.read(caller()).await.unwrap();
    (
        view.read_events(run, after, 1_000).await.unwrap(),
        view.read_event_gaps(run).await.unwrap(),
    )
}

#[tokio::test]
async fn a_resumed_collector_numbers_above_the_stored_event_gap_and_stop_highs() {
    // The event tail, inclusive gap end, and stop record each win one case.
    let cases = [
        (&[1, 2, 9][..], (2, 3), 4, 10),
        (&[1, 2][..], (2, 10), 4, 13),
        (&[1, 2][..], (2, 3), 15, 16),
    ];
    for kind in BACKENDS {
        for (events, (after, dropped), stop_high, next) in cases {
            let context = format!("{kind} {events:?} gap {after}+{dropped} stop {stop_high}");
            let f = Fixture::new(kind).await;
            let storage = f.storage.as_ref();
            let mut record = seed(storage).await;
            let mut other = seed_for(storage, "p", "other-run", "other-task", "other-agent").await;
            let earlier: Vec<_> = events.iter().copied().map(numbered).collect();
            let (run, lineage, epoch) = (record.run.clone(), record.lineage.clone(), record.epoch);
            let (other_run, other_lineage, other_epoch) =
                (other.run.clone(), other.lineage.clone(), other.epoch);
            let rows = earlier.clone();
            storage
                .transaction(caller(), Lane::Events, move |u| {
                    u.append_events(&run, &lineage, epoch, &rows)?;
                    u.record_event_gap(&run, after, dropped)?;
                    u.append_events(&other_run, &other_lineage, other_epoch, &[numbered(1)])
                })
                .await
                .expect("commit both runs' histories");

            let mut collector = resumed(storage, &record.run, stop_high).await;
            let mut other_collector = resumed(storage, &other.run, 0).await;
            assert_eq!(
                collector
                    .keep(numbered(next).event)
                    .expect("hand over first line"),
                Some(next),
                "{context}"
            );
            assert_eq!(
                other_collector
                    .keep(numbered(2).event)
                    .expect("hand over other run's line"),
                Some(2),
                "{context}"
            );
            assert_eq!(
                collector
                    .keep(numbered(next + 1).event)
                    .expect("hand over second line"),
                Some(next + 1),
                "{context}"
            );
            let gap = EventGap {
                after_seq: after,
                dropped,
            };
            assert_eq!(
                stored(storage, &record.run, 0).await,
                (earlier.clone(), vec![gap]),
                "{context}: before drain"
            );
            assert_eq!(
                stored(storage, &other.run, 0).await,
                (vec![numbered(1)], vec![]),
                "{context}: other run before drain"
            );

            collector.drain(storage, caller(), &mut record).await;
            other_collector.drain(storage, caller(), &mut other).await;

            assert_eq!(record.last_event_number, Some(next + 1), "{context}");
            assert!(record.event_gaps.is_empty(), "{context}");
            let expected: Vec<_> = earlier
                .into_iter()
                .chain([next, next + 1].map(numbered))
                .collect();
            assert_eq!(
                stored(storage, &record.run, 0).await,
                (expected, vec![gap]),
                "{context}"
            );
            assert_eq!(other.last_event_number, Some(2), "{context}");
            assert_eq!(
                stored(storage, &other.run, 0).await,
                (vec![numbered(1), numbered(2)], vec![]),
                "{context}"
            );
            if let Some(sqlite) = &f.sqlite {
                sqlite.close().await.expect("close storage");
            }
        }
    }
}

#[tokio::test]
async fn a_resumed_collector_accounts_its_losses_above_the_resumed_high() {
    let mut record = seed(Fixture::new("memory").await.storage.as_ref()).await;
    let mut collector = Collector::new(RunEventSequence::resume(9, 0, 0));
    for seq in 10..=309 {
        collector.push(numbered(seq).event).unwrap();
    }
    // A refused finish queue keeps every number it was given as one loss.
    collector.capture_loss(&mut record);
    assert_eq!(record.last_event_number, Some(309));
    assert_eq!(record.event_gaps, [(9, 300)]);

    // A drain keeps the newest 256 and records what it dropped before them.
    let f = Fixture::new("sqlite").await;
    let storage = f.storage.as_ref();
    let mut record = seed(storage).await;
    let mut collector = Collector::new(RunEventSequence::resume(9, 0, 0));
    for seq in 10..=309 {
        collector.push(numbered(seq).event).unwrap();
    }
    collector.drain(storage, caller(), &mut record).await;
    assert_eq!(record.last_event_number, Some(309));
    assert_eq!(record.event_gaps, [(9, 44)]);
    assert_eq!(
        stored(storage, &record.run, 0).await,
        (
            (54..=309).map(numbered).collect(),
            vec![EventGap {
                after_seq: 9,
                dropped: 44
            }]
        )
    );
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn a_collector_refuses_past_the_largest_storable_number_and_keeps_what_it_numbered() {
    for kind in BACKENDS {
        let f = Fixture::new(kind).await;
        let storage = f.storage.as_ref();
        let mut record = seed(storage).await;
        let mut collector = Collector::after(MAX - 1);
        collector.push(numbered(MAX).event).unwrap();
        assert!(
            matches!(
                collector.push(output("refused")),
                Err(StoreError::CounterExhausted)
            ),
            "{kind}"
        );
        assert_eq!(collector.last_sequence(), MAX, "{kind}");
        collector.drain(storage, caller(), &mut record).await;
        assert_eq!(record.last_event_number, Some(MAX), "{kind}");
        assert!(record.event_gaps.is_empty(), "{kind}");
        assert_eq!(
            stored(storage, &record.run, MAX - 1).await,
            (vec![numbered(MAX)], vec![]),
            "{kind}"
        );
        if let Some(sqlite) = &f.sqlite {
            sqlite.close().await.unwrap();
        }
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_late_line_after_custody_stops_leaves_the_child_to_reap_normally() {
    use crate::orchestrator::collect::custody::{ClaimCustody, CustodyBudget, Handover, Refused};
    use crate::orchestrator::lifecycle_v2::coordinator::tests::gated_processes;
    use orch_core::process::{ExitState, SpawnOptions, StdioMode};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    // The ordered owner is a separate slice. Model its numbering cutoff
    // through the same port the collector uses.
    struct Numbering {
        stopped: Arc<AtomicBool>,
        high: u64,
    }

    #[async_trait::async_trait]
    impl ClaimCustody for Numbering {
        fn number(&mut self) -> Option<u64> {
            if self.stopped.load(Ordering::Relaxed) {
                return None;
            }
            self.high += 1;
            Some(self.high)
        }

        fn submit(&mut self, _: Handover) -> std::result::Result<(), Box<Refused>> {
            panic!("this test does not drive handover")
        }

        fn seal(&mut self) -> Result<()> {
            panic!("the fixture models the owner's cutoff, outside the collector")
        }

        async fn settled(&mut self) -> Result<()> {
            panic!("this test does not settle the inventory")
        }
    }

    let root = tempfile::tempdir().expect("synthetic project");
    orch_core::test_support::assert_hermetic(root.path());
    let stopped = Arc::new(AtomicBool::new(false));
    let lease = Lease {
        task: "task".into(),
        agent: "agent".into(),
        run: "run".into(),
        lineage: "synthetic".into(),
        epoch: 1,
        expires_at: 0,
    };
    let mut collector = Collector::retaining(
        CustodyInventory::new(
            &caller(),
            &lease,
            &CustodyBudget::default(),
            0,
            Box::new(Numbering {
                stopped: stopped.clone(),
                high: 0,
            }),
        ),
        0,
    );
    let child = gated_processes()
        .spawn(
            "/usr/bin/env",
            &[
                "-i".into(),
                "/bin/sh".into(),
                "-c".into(),
                "printf 'early\\n'; read -r release && printf 'late\\n'".into(),
            ],
            SpawnOptions {
                cwd: root.path().into(),
                stdin: StdioMode::Pipe,
                ..Default::default()
            },
        )
        .expect("start a synthetic output child");
    let mut stdin = child.stdin.expect("piped stdin");
    let mut output_lines = BufReader::new(child.stdout.expect("piped stdout")).lines();
    let collect_and_reap = async {
        let early = output_lines
            .next_line()
            .await
            .expect("read early output")
            .expect("child emits before waiting");
        assert_eq!(early, "early");
        // A scheduling stall between this line's timestamp and the due check
        // would hand it over, which the fixture does not drive.
        tokio::time::pause();
        let first = collector.keep(output(&early));
        tokio::time::resume();
        assert_eq!(first?, Some(1));
        assert_eq!(child.exit.state(), ExitState::Pending);

        stopped.store(true, Ordering::Relaxed);
        stdin
            .write_all(b"release\n")
            .await
            .expect("release the child");
        let late = output_lines
            .next_line()
            .await
            .expect("read late output")
            .expect("child emits after the seal");
        assert_eq!(late, "late");
        let number = collector.keep(output(&late))?;
        assert_eq!(output_lines.next_line().await.expect("read EOF"), None);
        Ok::<_, StoreError>((number, child.exit.wait().await))
    };
    let (number, exit) = tokio::time::timeout(WAIT, collect_and_reap)
        .await
        .expect("collect and reap within the fixture bound")
        .expect("stopped custody must let the collector reach the reap");
    assert_eq!(number, None);
    assert!(exit.success(), "original child exit: {exit:?}");
    assert_eq!(collector.last_sequence(), 1);
    assert_eq!(collector.inventory(), 1);
}

#[tokio::test]
async fn an_open_retained_claim_at_the_sequence_limit_still_reports_exhaustion() {
    let fixture = Fixture::new("sqlite").await;
    let mut record = seed(fixture.storage.as_ref()).await;
    let lease = fixture
        .storage
        .read(caller())
        .await
        .expect("open a snapshot")
        .read_lease(&record.task)
        .await
        .expect("read the run's lease")
        .expect("the seeded run owns its claim");
    let sqlite = fixture.sqlite.as_ref().expect("SQLite fixture");
    let retainer = super::super::super::assembly::retainer(sqlite.clone());
    let mut collector = retainer(&caller(), &lease, MAX - 1).expect("open event custody");
    assert_eq!(
        collector
            .keep(numbered(MAX).event)
            .expect("use the final number"),
        Some(MAX)
    );
    assert!(matches!(
        collector.keep(output("past the limit")),
        Err(StoreError::CounterExhausted)
    ));
    assert_eq!(collector.last_sequence(), MAX);
    collector
        .drain(fixture.storage.as_ref(), caller(), &mut record)
        .await;
    assert_eq!(record.last_event_number, Some(MAX));
    assert_eq!(
        stored(fixture.storage.as_ref(), &record.run, MAX - 1).await,
        (vec![numbered(MAX)], vec![])
    );
    sqlite.close().await.expect("close storage");
}

/// The drain's COMMIT answers unknown. The numbers given at handover are the
/// only ones used: stored once when it committed, one gap when it did not, and
/// a counter resumed afterwards continues above them.
#[tokio::test]
async fn an_unsettled_drain_keeps_its_numbers_and_a_resume_continues_above_them() {
    for fault in [
        CommitFault::CommittedUnknown,
        CommitFault::RolledBackUnknown,
    ] {
        let (_root, _data, sql, control) = synthetic_sqlite();
        let storage: Arc<dyn Storage> = Arc::new(sql.clone());
        let record = seed(storage.as_ref()).await;
        let f = Fixture::new("memory").await;
        let owner = Owner::new(
            storage.clone(),
            spool(&f).await,
            caller(),
            record.lineage.clone(),
        );
        let mut collector = Collector::default();
        for seq in 1..=3 {
            collector.push(numbered(seq).event).unwrap();
        }
        // The next COMMIT is the drain's own, ahead of the finish.
        control.arm(fault).unwrap();
        assert_eq!(
            owner.submit_collected(record.clone(), collector).await,
            Ok(Disposition::Committed),
            "{fault:?}"
        );
        let expected = match fault {
            CommitFault::CommittedUnknown => ((1..=3).map(numbered).collect(), vec![]),
            CommitFault::RolledBackUnknown => (
                vec![],
                vec![EventGap {
                    after_seq: 0,
                    dropped: 3,
                }],
            ),
        };
        assert_eq!(
            stored(storage.as_ref(), &record.run, 0).await,
            expected,
            "{fault:?}"
        );
        let mut next = resumed(storage.as_ref(), &record.run, 0).await;
        next.push(output("after")).unwrap();
        assert_eq!(next.last_sequence(), 4, "{fault:?}");
        owner.shutdown().await.unwrap();
        sql.close().await.unwrap();
    }
}

/// The drain's COMMIT answers unknown, its first readback is refused and storage
/// stops before the next, so the drain never learns which it was. Its finish
/// cannot settle on stopped storage and stays spooled. A later start replays it
/// over what the database holds: `rows` from the drain's COMMIT, then `gaps`
/// for what is missing.
async fn replay_an_unconfirmed_drain(
    fault: CommitFault,
    rows: Vec<SequencedEvent>,
    gaps: Vec<EventGap>,
) {
    let (_root, _data, sql, control) = synthetic_sqlite();
    let mut record = seed(&sql).await;
    let mut collector = Collector::default();
    for seq in 1..=3 {
        collector.push(numbered(seq).event).unwrap();
    }
    control.arm(fault).unwrap();
    sql.fail_next_read();

    // The next readback waits on this clock, which stands still while this task
    // keeps yielding.
    tokio::time::pause();
    let mut drain = Box::pin(collector.drain(&sql, caller(), &mut record));
    let limit = std::time::Instant::now() + WAIT;
    while sql.read_fault_pending() {
        assert!(std::time::Instant::now() < limit, "no readback was tried");
        tokio::select! {
            biased;
            _ = &mut drain => panic!("the drain ended without a readback"),
            () = tokio::task::yield_now() => {}
        }
    }
    // Armed again: any later readback would take it.
    sql.fail_next_read();
    // Closing stops storage on its first poll, before the drain's write can run.
    tokio::time::resume();
    let offline = tokio::time::timeout(WAIT, OfflineDatabase::close(sql.clone()))
        .await
        .expect("storage stops")
        .unwrap();
    assert!(
        tokio::time::timeout(WAIT, drain)
            .await
            .expect("the drain ends")
    );
    assert!(sql.read_fault_pending(), "storage was read back again");
    assert_eq!(record.last_event_number, Some(3));
    assert_eq!(record.event_gaps, [(0, 3)]);

    let f = Fixture::new("memory").await;
    let owner = Owner::new(
        Arc::new(sql.clone()),
        spool(&f).await,
        caller(),
        record.lineage.clone(),
    );
    let waiter = tokio::spawn({
        let (owner, record) = (owner.clone(), record.clone());
        async move { owner.submit_collected(record, Collector::default()).await }
    });
    tokio::time::timeout(WAIT, async {
        while !owner.holds_unconfirmed_finish(&record).await {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the finish is spooled");
    tokio::time::timeout(WAIT, owner.shutdown())
        .await
        .expect("the owner stops")
        .unwrap();
    assert_eq!(waiter.await.unwrap(), Err(Failure::Stopped));
    drop(owner);

    // Reopened and not yet replayed: only the drain's own COMMIT shows.
    let (sql, _) = offline.reopen(Default::default()).unwrap();
    assert_eq!(
        stored(&sql, &record.run, 0).await,
        (rows.clone(), Vec::new())
    );
    let view = sql.read(caller()).await.unwrap();
    assert!(view.read_run_result(&record.run).await.unwrap().is_none());
    drop(view);

    let spooled = spool(&f).await;
    let owner = Owner::new(
        Arc::new(sql.clone()),
        spooled.clone(),
        caller(),
        record.lineage.clone(),
    );
    // The first pass settles the record and changes the spool; the second
    // examines what it left.
    let report = tokio::time::timeout(WAIT, async {
        owner.recover().await.unwrap();
        owner.recover().await.unwrap()
    })
    .await
    .expect("the replay ends");
    assert!(report.claims_allowed(), "{report:?}");
    let left = spooled.traverse(&FinishTraversal::default()).await.unwrap();
    assert_eq!(left.pending, 0);
    tokio::time::timeout(WAIT, owner.shutdown())
        .await
        .expect("the owner stops")
        .unwrap();

    // Reopened again: what the replay made durable.
    let offline = OfflineDatabase::close(sql).await.unwrap();
    let (sql, _) = offline.reopen(Default::default()).unwrap();
    let view = sql.read(caller()).await.unwrap();
    assert!(view.read_run_result(&record.run).await.unwrap().is_some());
    drop(view);
    assert_eq!(stored(&sql, &record.run, 0).await, (rows, gaps));
    let mut next = resumed(&sql, &record.run, 0).await;
    next.push(output("after")).unwrap();
    assert_eq!(next.last_sequence(), 4);
    sql.close().await.unwrap();
}

#[tokio::test]
async fn a_committed_drain_never_confirmed_is_replayed_as_rows_without_a_gap() {
    replay_an_unconfirmed_drain(
        CommitFault::CommittedUnknown,
        (1..=3).map(numbered).collect(),
        Vec::new(),
    )
    .await;
}

#[tokio::test]
async fn a_rolled_back_drain_never_confirmed_is_replayed_as_one_gap_without_rows() {
    replay_an_unconfirmed_drain(
        CommitFault::RolledBackUnknown,
        Vec::new(),
        vec![EventGap {
            after_seq: 0,
            dropped: 3,
        }],
    )
    .await;
}
