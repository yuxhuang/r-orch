//! Removing a peer (8c-3) on real SQLite. No transport is asked and no file is
//! edited: the single edit is a counted closure.
use super::*;
use crate::peer_facade::EditError;
use crate::peer_facade::{RegistryEdit, RemoveAnswer};
use futures::future::BoxFuture;
use orch_domain::{RemoteConfig, RemoteStatus};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use tokio::sync::Notify;

fn config() -> RemoteConfig {
    RemoteConfig {
        alias: ALIAS.into(),
        addr: "127.0.0.1:7690".into(),
        added_at: "2026-12-09T00:00:00Z".into(),
    }
}

/// A ready link of the registered alias, as the transport publishes it.
pub(super) fn online(runs: &PeerRuns) {
    let aliases = &runs.aliases;
    let numbers = aliases.numbers();
    aliases.observe(&numbers, &[config()]);
    let ticket = aliases
        .link_begin(&config(), aliases.number(ALIAS))
        .expect("the registered alias");
    let status = RemoteStatus {
        alias: ALIAS.into(),
        addr: config().addr,
        online: true,
        last_seen: None,
        last_error: None,
        peer_name: None,
        instance_id: Some(INSTANCE.into()),
        os: None,
        agents: vec![],
        peer_version: None,
        link_state: orch_domain::LinkState::Online,
        next_retry_at: None,
        attempts: 0,
    };
    aliases.link_ready(&ticket, &status);
}

/// An edit that counts its runs and ends as `result` says.
fn edit(
    ran: &Arc<AtomicUsize>,
    result: fn() -> std::result::Result<(), EditError>,
) -> RegistryEdit {
    let ran = ran.clone();
    Box::new(move || {
        ran.fetch_add(1, SeqCst);
        Box::pin(async move { result() })
    })
}

/// An edit that reports that it started and then waits to be released.
fn parked(
    ran: &Arc<AtomicUsize>,
) -> (
    RegistryEdit,
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let (started, at_edit) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let ran = ran.clone();
    let edit: RegistryEdit = Box::new(move || {
        Box::pin(async move {
            started.send(()).expect("the test waits for the edit");
            released.await.expect("the test releases the edit");
            ran.fetch_add(1, SeqCst);
            Ok(())
        })
    });
    (edit, at_edit, release)
}

/// A registry read that finds the alias still listed, counted.
fn reread(
    f: &Fixture,
    reads: &Arc<AtomicUsize>,
) -> Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync> {
    let (aliases, reads) = (f.runs.aliases.clone(), reads.clone());
    Arc::new(move || {
        let (aliases, reads) = (aliases.clone(), reads.clone());
        Box::pin(async move {
            reads.fetch_add(1, SeqCst);
            let numbers = aliases.numbers();
            aliases.observe(&numbers, &[config()]);
        })
    })
}

fn start(
    f: &Fixture,
    edit: RegistryEdit,
) -> tokio::sync::oneshot::Receiver<std::result::Result<RemoveAnswer, runtime::Error>> {
    f.runs
        .remove_remote(
            ALIAS.into(),
            f.storage.clone(),
            reread(f, &Arc::default()),
            edit,
        )
        .expect("admit the removal")
}

async fn remove(f: &Fixture, edit: RegistryEdit) -> RemoveAnswer {
    start(f, edit)
        .await
        .expect("the removal answers")
        .expect("the removal settles")
}

fn ok() -> std::result::Result<(), EditError> {
    Ok(())
}

fn assert_unconfirmed(answer: &RemoveAnswer, expected: &[&str]) {
    assert!(
        matches!(answer, RemoveAnswer::Unconfirmed(runs) if runs == expected),
        "{answer:?}"
    );
}

#[tokio::test]
async fn a_running_remote_run_refuses_removal_and_keeps_link_and_effect() {
    let f = fixture().await;
    online(&f.runs);
    let task = f.seed("tsk_a", |_| {}).await;
    created(&f.claim(f.input(&task, "run_a", "key-a")).await);
    let before = f.durable().await;
    let ran = Arc::new(AtomicUsize::new(0));

    assert_unconfirmed(&remove(&f, edit(&ran, ok)).await, &["run_a"]);

    assert_eq!(ran.load(SeqCst), 0, "no registry edit");
    assert!(f.runs.aliases.online(ALIAS), "the link stays up");
    assert_eq!(f.link.calls(), ["pin:run_a", "submit:run_a"], "one effect");
    assert_eq!(f.durable().await, before, "history is kept");
}

/// A stored success, with the binding that identified the worker unchanged,
/// says nothing about the process on the other machine.
#[tokio::test]
async fn a_closed_successful_run_refuses_removal_by_name() {
    let f = fixture().await;
    let task = f.seed("tsk_a", |_| {}).await;
    let phase = f.claim(f.input(&task, "run_a", "key-a")).await;
    let reservation = created(&phase).reservation.clone();
    bind(&f, &reservation).await;
    hint(&f, "run_a").await;
    f.link
        .terminal
        .lock()
        .expect("terminal slot")
        .replace(succeeded());
    let done = settle(&f, &reservation, &finish_record(&reservation, false)).await;
    assert!(matches!(done.as_ref(), Ok(Phase::Settled)), "{done:?}");
    let ran = Arc::new(AtomicUsize::new(0));

    assert_unconfirmed(&remove(&f, edit(&ran, ok)).await, &["run_a"]);
    assert_eq!(ran.load(SeqCst), 0);
}

#[tokio::test]
async fn a_claim_under_way_refuses_removal_before_any_edit() {
    let f = fixture().await;
    let task = f.seed("tsk_a", |_| {}).await;
    let input = f.input(&task, "run_a", "key-a");
    let (entered, in_writer) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let claim = f
        .runs
        .claim(
            f.submit("run_a"),
            0,
            INSTANCE.into(),
            Box::new(move |unit, session| {
                entered.send(()).expect("the test waits for the claim");
                released.recv().expect("the test releases the claim");
                reserve_remote_start(unit, session, input)
            }),
        )
        .expect("admit the claim");
    tokio::task::spawn_blocking(move || in_writer.recv())
        .await
        .expect("join the wait")
        .expect("the claim reaches the writer");
    let ran = Arc::new(AtomicUsize::new(0));

    let answer = remove(&f, edit(&ran, ok)).await;
    assert!(matches!(answer, RemoveAnswer::Claiming), "{answer:?}");
    assert_eq!(ran.load(SeqCst), 0);

    release.send(()).expect("the claim waits");
    created(&claim.wait().await.expect("join the claim"));
    assert_unconfirmed(&remove(&f, edit(&ran, ok)).await, &["run_a"]);
    assert_eq!(ran.load(SeqCst), 0);
}

#[tokio::test]
async fn one_removal_owns_the_alias_and_a_re_added_one_survives_it() {
    let f = fixture().await;
    online(&f.runs);
    let task = f.seed("tsk_a", |_| {}).await;
    let ran = Arc::new(AtomicUsize::new(0));
    let (first, at_edit, release) = parked(&ran);
    let first = start(&f, first);
    at_edit.await.expect("the first removal edits");

    let second = Arc::new(AtomicUsize::new(0));
    let answer = remove(&f, edit(&second, ok)).await;
    assert!(matches!(answer, RemoveAnswer::Removing), "{answer:?}");
    assert_eq!(second.load(SeqCst), 0, "the second edit never runs");
    let beside = f
        .runs
        .claim(
            f.submit("run_a"),
            0,
            INSTANCE.into(),
            Box::new(|_, _| panic!("no claim unit is queued beside a removal")),
        )
        .expect("admit the phase")
        .wait()
        .await
        .expect("join the phase");
    assert!(
        matches!(beside.as_ref(), Ok(Phase::Claimed(Claimed::LinkRefused(_)))),
        "{beside:?}"
    );

    release.send(()).expect("the first edit waits");
    let first = first.await.expect("answered").expect("settled");
    assert!(matches!(first, RemoveAnswer::Removed), "{first:?}");
    assert_eq!(ran.load(SeqCst), 1);
    assert!(!f.runs.aliases.online(ALIAS));

    online(&f.runs);
    created(&f.claim(f.input(&task, "run_a", "key-a")).await);
    assert!(
        f.runs.aliases.online(ALIAS),
        "the new registration survives"
    );
}

#[tokio::test]
async fn each_end_of_the_edit_settles_the_alias() {
    let f = fixture().await;
    online(&f.runs);
    let ran = Arc::new(AtomicUsize::new(0));

    let refused = remove(
        &f,
        edit(&ran, || {
            Err(EditError::NotExecuted(orch_core::Error::other("locked")))
        }),
    )
    .await;
    assert!(
        matches!(refused, RemoveAnswer::Edit(EditError::NotExecuted(_))),
        "{refused:?}"
    );
    assert_eq!(f.runs.aliases.number(ALIAS), 0, "nothing was superseded");
    assert!(f.runs.aliases.online(ALIAS));

    // Unknown and a panic: the number rises and a registry read settles it.
    let reads = Arc::new(AtomicUsize::new(0));
    for (number, result) in [
        (
            1,
            (|| Err(EditError::Unknown(orch_core::Error::other("torn"))))
                as fn() -> std::result::Result<(), EditError>,
        ),
        (2, || panic!("the edit panics")),
    ] {
        let answer = f
            .runs
            .remove_remote(
                ALIAS.into(),
                f.storage.clone(),
                reread(&f, &reads),
                edit(&ran, result),
            )
            .expect("admit the removal")
            .await
            .expect("answered")
            .expect("settled");
        assert!(
            matches!(answer, RemoveAnswer::Edit(EditError::Unknown(_))),
            "{answer:?}"
        );
        assert_eq!(f.runs.aliases.number(ALIAS), number);
        assert_eq!(reads.load(SeqCst), number as usize);
        assert!(f.runs.aliases.enter_claim(ALIAS, number), "settled");
        f.runs.aliases.leave_claim(ALIAS);
    }
    assert_eq!(ran.load(SeqCst), 3);
}

/// A removal the reply no longer waits for still runs, and a stop joins it.
#[tokio::test]
async fn a_lost_caller_changes_nothing_and_a_stop_joins_the_removal() {
    let f = fixture().await;
    let ran = Arc::new(AtomicUsize::new(0));
    let (parked, at_edit, release) = parked(&ran);
    drop(start(&f, parked));
    at_edit.await.expect("the removal edits");

    let runs = f.runs.clone();
    let stop = tokio::spawn(async move { runs.shutdown().await.len() });
    tokio::task::yield_now().await;
    assert!(!stop.is_finished(), "the stop waits for the edit");
    release.send(()).expect("the edit waits");
    assert_eq!(stop.await.expect("join the stop"), 1);
    assert_eq!(ran.load(SeqCst), 1);

    let late = f.runs.remove_remote(
        ALIAS.into(),
        f.storage.clone(),
        reread(&f, &Arc::default()),
        edit(&ran, ok),
    );
    assert!(matches!(late, Err(runtime::Error::Stopped)));
    assert_eq!(ran.load(SeqCst), 1);
}

type Reread = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

/// A registry read that reports that it began, then waits to be released
/// before it lists the alias.
fn held_reread(f: &Fixture) -> (Reread, Arc<Notify>, Arc<Notify>) {
    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let (aliases, at_read, gate) = (f.runs.aliases.clone(), entered.clone(), release.clone());
    let read: Reread = Arc::new(move || {
        let (aliases, at_read, gate) = (aliases.clone(), at_read.clone(), gate.clone());
        Box::pin(async move {
            let numbers = aliases.numbers();
            at_read.notify_one();
            gate.notified().await;
            aliases.observe(&numbers, &[config()]);
        })
    });
    (read, entered, release)
}

/// A registry read that fails: it records nothing.
fn failed_reread() -> Reread {
    Arc::new(|| Box::pin(async {}))
}

fn start_with(
    f: &Fixture,
    reread: Reread,
    edit: RegistryEdit,
) -> tokio::sync::oneshot::Receiver<std::result::Result<RemoveAnswer, runtime::Error>> {
    f.runs
        .remove_remote(ALIAS.into(), f.storage.clone(), reread, edit)
        .expect("admit the removal")
}

/// The second removal arrives while the first owns the alias, and the alias is
/// added again before the second could do anything more.
#[tokio::test]
async fn a_second_removal_never_reaches_a_re_added_alias() {
    let f = fixture().await;
    online(&f.runs);
    let ran = Arc::new(AtomicUsize::new(0));
    let (first, at_edit, release) = parked(&ran);
    let first = start(&f, first);
    at_edit.await.expect("the first removal edits");

    let (read, entered, release_read) = held_reread(&f);
    let second_ran = Arc::new(AtomicUsize::new(0));
    let mut second = start_with(&f, read, edit(&second_ran, ok));
    // It answers at once. One that meant to retry would be in its read now.
    let early = tokio::select! {
        answer = &mut second => Some(answer),
        () = entered.notified() => None,
    };

    release.send(()).expect("the first edit waits");
    let first = first.await.expect("answered").expect("settled");
    assert!(matches!(first, RemoveAnswer::Removed), "{first:?}");
    online(&f.runs);
    release_read.notify_one();

    let second = match early {
        Some(answer) => answer,
        None => second.await,
    }
    .expect("answered")
    .expect("settled");
    assert!(matches!(second, RemoveAnswer::Removing), "{second:?}");
    assert_eq!(second_ran.load(SeqCst), 0, "the second edit never runs");
    assert!(f.runs.aliases.online(ALIAS), "the replacement survives");
}

#[tokio::test]
async fn one_removal_reconciles_an_unknown_edit_and_no_other_follows_it() {
    let f = fixture().await;
    online(&f.runs);
    let ran = Arc::new(AtomicUsize::new(0));
    let torn = start_with(
        &f,
        failed_reread(),
        edit(&ran, || {
            Err(EditError::Unknown(orch_core::Error::other("torn")))
        }),
    )
    .await
    .expect("answered")
    .expect("settled");
    assert!(
        matches!(torn, RemoveAnswer::Edit(EditError::Unknown(_))),
        "{torn:?}"
    );
    let number = f.runs.aliases.number(ALIAS);

    // Without a registry read nothing is removed and nothing is settled.
    let blind = start_with(&f, failed_reread(), edit(&ran, ok))
        .await
        .expect("answered")
        .expect("settled");
    assert!(matches!(blind, RemoveAnswer::Removing), "{blind:?}");
    assert_eq!(ran.load(SeqCst), 1, "only the torn edit ran");
    assert_eq!(f.runs.aliases.number(ALIAS), number);

    let (read, entered, release_read) = held_reread(&f);
    let reconciling = start_with(&f, read, edit(&ran, ok));
    entered.notified().await;
    let reads = Arc::new(AtomicUsize::new(0));
    let beside = Arc::new(AtomicUsize::new(0));
    let answer = start_with(&f, reread(&f, &reads), edit(&beside, ok))
        .await
        .expect("answered")
        .expect("settled");
    assert!(matches!(answer, RemoveAnswer::Removing), "{answer:?}");
    assert_eq!(reads.load(SeqCst), 0, "one removal reconciles");
    assert_eq!(beside.load(SeqCst), 0);

    release_read.notify_one();
    let reconciled = reconciling.await.expect("answered").expect("settled");
    assert!(
        matches!(reconciled, RemoveAnswer::Removed),
        "{reconciled:?}"
    );
    assert_eq!(ran.load(SeqCst), 2);
}

/// Neither entry moves a selection made before a removal to the registration
/// added after it, even one equal in every byte on the same worker.
#[tokio::test]
async fn a_selection_made_before_a_removal_never_takes_the_re_added_registration() {
    let f = fixture().await;
    online(&f.runs);
    let selected = f.runs.aliases.number(ALIAS);
    let ran = Arc::new(AtomicUsize::new(0));
    let removed = remove(&f, edit(&ran, ok)).await;
    assert!(matches!(removed, RemoveAnswer::Removed), "{removed:?}");
    online(&f.runs);
    let task = f.seed("tsk_a", |_| {}).await;
    let before = f.durable().await;

    let stale = f
        .runs
        .claim(
            f.submit("run_a"),
            selected,
            INSTANCE.into(),
            Box::new(|_, _| panic!("a stale selection queues no claim unit")),
        )
        .expect("admit the phase")
        .wait()
        .await
        .expect("join the phase");
    assert!(
        matches!(stale.as_ref(), Ok(Phase::Claimed(Claimed::LinkRefused(_)))),
        "{stale:?}"
    );
    assert!(f.link.calls().is_empty(), "no pin");
    assert_eq!(f.durable().await, before, "no reservation");
    assert!(f.runs.aliases.online(ALIAS), "the new link stays");

    // The reservation-first entry, on a reservation that names a second key.
    let mut lease = created(&f.claim(f.input(&task, "run_a", "key-a")).await)
        .lease
        .clone();
    lease.run = "run_z".into();
    let reservation = f
        .runs
        .reservation(lease, &f.submit("run_z"), CONTROLLER)
        .expect("a well-formed reservation");
    let before = f.durable().await;
    let stale = f
        .runs
        .submit(reservation, selected, f.submit("run_z"))
        .expect("admit the phase")
        .wait()
        .await
        .expect("join the phase");
    assert!(
        matches!(stale.as_ref(), Err(runtime::Error::Association)),
        "{stale:?}"
    );
    assert_eq!(f.link.count("pin:run_z"), 0);
    assert_eq!(f.link.count("submit:run_z"), 0);
    assert_eq!(f.durable().await, before);
}

struct Unreadable;
#[async_trait]
impl runtime::Associations for Unreadable {
    async fn runs_of(
        &self,
        _: orch_core::store::Caller,
        _: String,
    ) -> orch_core::store::Result<Vec<String>> {
        Err(StoreError::Unrepresentable)
    }
}

#[tokio::test]
async fn an_unreadable_history_refuses_without_an_edit() {
    let f = fixture().await;
    let ran = Arc::new(AtomicUsize::new(0));
    let answer = f
        .runs
        .remove_remote(
            ALIAS.into(),
            Arc::new(Unreadable),
            reread(&f, &Arc::default()),
            edit(&ran, ok),
        )
        .expect("admit the removal")
        .await
        .expect("answered");
    assert!(
        matches!(answer, Err(runtime::Error::Store(_))),
        "{answer:?}"
    );
    assert_eq!(ran.load(SeqCst), 0);
    assert!(f.runs.aliases.begin_removal(ALIAS).is_ok(), "released");
}
