//! Stopping while a remote claim is pending, against real SQLite and the
//! scripted link. The claim's claims transaction is held open by a body that
//! waits for the test, so the stop, the transport, the caller and the unwind
//! each arrive while a committed-or-committing phase is in flight. Every case
//! checks the durable rows and the link's calls, not only the return value.
use super::*;
use std::{sync::atomic::Ordering::Release, time::Duration};

type Joined = Vec<runtime::JoinedPhase>;

/// Admit a claim whose claims transaction blocks until `release` is sent. The
/// returned job is the caller's handle; dropping it is a lost caller.
async fn pending_claim(
    f: &Fixture,
    task: &Record,
    run: &str,
    key: &str,
) -> (runtime::Job, std::sync::mpsc::Sender<()>) {
    let input = f.input(task, run, key);
    let (entered, started) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let job = f
        .runs
        .claim(
            f.submit(run),
            0,
            INSTANCE.into(),
            Box::new(move |unit, session| {
                entered.send(()).unwrap();
                released.recv().unwrap();
                reserve_remote_start(unit, session, input)
            }),
        )
        .unwrap();
    tokio::task::spawn_blocking(move || started.recv_timeout(Duration::from_secs(10)))
        .await
        .unwrap()
        .expect("the claims transaction began");
    (job, release)
}

/// Whether `shutdown` is still waiting after a bounded look.
async fn still_waiting<T>(handle: &mut tokio::task::JoinHandle<T>) -> bool {
    tokio::time::timeout(Duration::from_millis(200), handle)
        .await
        .is_err()
}

/// One joined phase that completed with the claim created.
fn one_created(joined: &Joined) {
    match joined.as_slice() {
        [Ok(phase)] => assert!(
            matches!(phase.as_ref(), Ok(Phase::Claimed(Claimed::Created(_)))),
            "{phase:?}"
        ),
        other => panic!("not one created phase: {other:?}"),
    }
}

/// The task, Run and lease the committed claim holds, and its one reservation
/// left Uncertain (no worker evidence has bound it).
async fn assert_held(f: &Fixture, run: &str) {
    let durable = f.durable().await;
    assert_eq!(durable.runs.len(), 1);
    assert!(matches!(durable.leases.as_slice(), [lease] if lease.run == run));
    assert!(matches!(durable.reservations.as_slice(),
        [PeerDiscovery::Uncertain(held)] if held.execution_key == run));
    assert_eq!(durable.agents, 0, "no controller Agent row exists");
}

/// Shutdown joins a phase pending in its transaction before the runtime gives
/// up the transport (and with it the storage the transport's hub reaches). The
/// stop closes admission at once. The pending claim commits and enqueues its
/// one Submit, and the waiting caller and shutdown report the same phase.
#[tokio::test]
async fn shutdown_joins_a_claim_pending_in_its_transaction_before_the_transport_is_given_up() {
    let f = fixture().await;
    let task = f.seed("tsk_a", |_| {}).await;
    // The fixture and the installed bridge and authority each hold the link.
    assert_eq!(Arc::strong_count(&f.link), 3);
    let (job, release) = pending_claim(&f, &task, "run_a", "key-a").await;
    let runs = f.runs.clone();
    let mut stopping = tokio::spawn(async move { runs.shutdown().await });
    assert!(still_waiting(&mut stopping).await, "joined, not abandoned");
    assert_eq!(
        Arc::strong_count(&f.link),
        3,
        "the transport is retained until the last phase has joined"
    );
    // Admission closed at the stop: nothing else is admitted, and its key is free.
    let late = f.runs.claim(
        f.submit("run_b"),
        0,
        INSTANCE.into(),
        Box::new(|_, _| panic!("a stopping runtime admits no phase")),
    );
    assert!(matches!(late, Err(runtime::Error::Stopped)));
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_b"),
        (false, false, false)
    );
    release.send(()).unwrap();
    let joined = stopping.await.unwrap();
    one_created(&joined);
    let waited = job.wait().await.unwrap();
    assert!(matches!(joined.as_slice(), [Ok(phase)] if Arc::ptr_eq(phase, &waited)));
    assert_eq!(
        Arc::strong_count(&f.link),
        1,
        "the transport is released after the join"
    );
    assert_eq!(f.link.calls(), ["pin:run_a", "submit:run_a"]);
    assert_eq!(f.link.sent.lock().unwrap().len(), 1);
    assert_held(&f, "run_a").await;
}

/// The transport stops first: its enqueue is refused after the claim committed.
/// The claim is Unsent, typed, outward and in the shutdown's joined result. The
/// reservation stays held, nothing is sent, and the key is never claimed again
/// by this runtime, whether it is running or stopped.
#[tokio::test]
async fn a_transport_that_stops_first_leaves_the_committed_claim_held_and_typed_at_shutdown() {
    let f = fixture().await;
    let task = f.seed("tsk_a", |_| {}).await;
    let (job, release) = pending_claim(&f, &task, "run_a", "key-a").await;
    f.link.fail_submit.store(true, Release);
    release.send(()).unwrap();
    let phase = job.wait().await.unwrap();
    assert!(
        matches!(phase.as_ref(),
        Err(runtime::Error::Unsent { lease, reason })
            if lease.run == "run_a" && reason.contains("enqueue failed")),
        "{phase:?}"
    );
    // Still running: the attempted key refuses a second claim before any pin.
    let again = f.runs.claim(
        f.submit("run_a"),
        0,
        INSTANCE.into(),
        Box::new(|_, _| panic!("an attempted key reaches no claims transaction")),
    );
    assert!(matches!(again, Err(runtime::Error::Association)));
    let joined = f.runs.shutdown().await;
    assert!(matches!(joined.as_slice(), [Ok(p)] if Arc::ptr_eq(p, &phase)));
    let stopped = f.runs.claim(
        f.submit("run_a"),
        0,
        INSTANCE.into(),
        Box::new(|_, _| panic!("a stopped runtime admits no phase")),
    );
    // The attempted key is refused for what it is, before the stop is looked at.
    assert!(matches!(stopped, Err(runtime::Error::Association)));
    assert_eq!(f.link.calls(), ["pin:run_a", "submit:run_a"]);
    assert!(f.link.sent.lock().unwrap().is_empty(), "nothing was sent");
    assert_held(&f, "run_a").await;
    assert!(!matches!(f.key("key-a").await, KeyCheck::New));
}

/// The transport unwinds at the enqueue after the commit. The caller sees only
/// a stopped phase, shutdown retains the panic itself for every caller, and the
/// committed claim stays held with its key closed: no second Submit follows.
#[tokio::test]
async fn an_unwind_after_the_commit_is_retained_by_shutdown_and_the_claim_stays_held() {
    let f = fixture().await;
    let task = f.seed("tsk_a", |_| {}).await;
    f.link.panic_submit.store(true, Release);
    let (job, release) = pending_claim(&f, &task, "run_a", "key-a").await;
    release.send(()).unwrap();
    assert!(matches!(job.wait().await, Err(runtime::Error::Stopped)));
    for _ in 0..2 {
        let joined = f.runs.shutdown().await;
        assert!(
            matches!(joined.as_slice(), [Err(join)] if join.is_panic()),
            "{joined:?}"
        );
    }
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_a"),
        (false, true, false),
        "the attempt stays recorded and no stream was created"
    );
    assert_eq!(f.link.calls(), ["pin:run_a", "submit:run_a"]);
    assert!(f.link.sent.lock().unwrap().is_empty());
    assert_held(&f, "run_a").await;
}

/// A signal cancels the stopping caller and the original claim caller is
/// already gone. Neither takes the admitted phase with it: it commits and
/// enqueues exactly one Submit, and every later shutdown reports the same
/// retained result.
#[tokio::test]
async fn a_cancelled_shutdown_and_a_lost_caller_leave_the_pending_claim_joinable_once() {
    let f = fixture().await;
    let task = f.seed("tsk_a", |_| {}).await;
    let (job, release) = pending_claim(&f, &task, "run_a", "key-a").await;
    drop(job);
    let runs = f.runs.clone();
    let mut first = tokio::spawn(async move { runs.shutdown().await });
    assert!(still_waiting(&mut first).await);
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    release.send(()).unwrap();
    let second = f.runs.shutdown().await;
    one_created(&second);
    let third = f.runs.shutdown().await;
    one_created(&third);
    assert!(matches!((second.as_slice(), third.as_slice()),
        ([Ok(a)], [Ok(b)]) if Arc::ptr_eq(a, b)));
    assert_eq!(f.link.calls(), ["pin:run_a", "submit:run_a"]);
    assert_eq!(f.link.sent.lock().unwrap().len(), 1);
    assert_held(&f, "run_a").await;
}
