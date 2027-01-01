//! Removing a peer (8c-3) on real SQLite. No transport is asked. The single
//! edit is a counted closure, except where the registration's identity is the
//! subject: those use a real registry file in a new temporary folder.
use super::*;
use crate::peer_facade::EditError;
use crate::peer_facade::alias::AliasTable;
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
    Box::new(move |_| {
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
    let edit: RegistryEdit = Box::new(move |_| {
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

type Reply = BoxFuture<'static, std::result::Result<RemoveAnswer, runtime::Error>>;

fn start(f: &Fixture, edit: RegistryEdit) -> Reply {
    f.runs
        .remove_remote(
            ALIAS.into(),
            false,
            f.storage.clone(),
            reread(f, &Arc::default()),
            edit,
        )
        .expect("admit the removal")
}

async fn remove(f: &Fixture, edit: RegistryEdit) -> RemoveAnswer {
    start(f, edit).await.expect("the removal settles")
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
    let first = first.await.expect("settled");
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

    // Unknown and a panic: the number rises, and the read still lists the
    // selected registration, so nothing was removed.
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
                false,
                f.storage.clone(),
                reread(&f, &reads),
                edit(&ran, result),
            )
            .expect("admit the removal")
            .await
            .expect("settled");
        assert!(
            matches!(answer, RemoveAnswer::Edit(EditError::NotExecuted(_))),
            "{answer:?}"
        );
        assert_eq!(f.runs.aliases.number(ALIAS), number);
        // One read selects the registration, one follows the unknown edit.
        assert_eq!(reads.load(SeqCst), 2 * number as usize);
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
        false,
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

fn start_with(f: &Fixture, reread: Reread, edit: RegistryEdit) -> Reply {
    f.runs
        .remove_remote(ALIAS.into(), false, f.storage.clone(), reread, edit)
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
    let first = first.await.expect("settled");
    assert!(matches!(first, RemoveAnswer::Removed), "{first:?}");
    online(&f.runs);
    release_read.notify_one();

    let second = match early {
        Some(answer) => answer,
        None => second.await,
    }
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
    .expect("settled");
    assert!(
        matches!(torn, RemoveAnswer::Edit(EditError::Unknown(_))),
        "{torn:?}"
    );
    let number = f.runs.aliases.number(ALIAS);

    // Without a registry read nothing is removed and nothing is settled.
    let blind = start_with(&f, failed_reread(), edit(&ran, ok))
        .await
        .expect("settled");
    assert!(
        matches!(blind, RemoveAnswer::Edit(EditError::Unknown(_))),
        "{blind:?}"
    );
    assert_eq!(ran.load(SeqCst), 1, "only the torn edit ran");
    assert_eq!(f.runs.aliases.number(ALIAS), number);

    let (read, entered, release_read) = held_reread(&f);
    let reconciling = start_with(&f, read, edit(&ran, ok));
    entered.notified().await;
    let reads = Arc::new(AtomicUsize::new(0));
    let beside = Arc::new(AtomicUsize::new(0));
    let answer = start_with(&f, reread(&f, &reads), edit(&beside, ok))
        .await
        .expect("settled");
    assert!(matches!(answer, RemoveAnswer::Removing), "{answer:?}");
    assert_eq!(reads.load(SeqCst), 0, "one removal reconciles");
    assert_eq!(beside.load(SeqCst), 0);

    release_read.notify_one();
    let reconciled = reconciling.await.expect("settled");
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

/// One removal whose owner confirms that the closed runs have ended.
async fn remove_assumed(f: &Fixture, edit: RegistryEdit) -> RemoveAnswer {
    f.runs
        .remove_remote(
            ALIAS.into(),
            true,
            f.storage.clone(),
            reread(f, &Arc::default()),
            edit,
        )
        .expect("admit the removal")
        .await
        .expect("the removal settles")
}

/// Claim `run` on a new task and leave it open.
async fn open_run(f: &Fixture, task: &str, run: &str) -> PeerReservation {
    let task = f.seed(task, |_| {}).await;
    let phase = f.claim(f.input(&task, run, &format!("key-{run}"))).await;
    created(&phase).reservation.clone()
}

/// End an open run with the worker's success.
async fn close_run(f: &Fixture, reservation: &PeerReservation) {
    bind(f, reservation).await;
    hint(f, &reservation.lease.run).await;
    f.link
        .terminal
        .lock()
        .expect("terminal slot")
        .replace(succeeded());
    let done = settle(f, reservation, &finish_record(reservation, false)).await;
    assert!(matches!(done.as_ref(), Ok(Phase::Settled)), "{done:?}");
}

#[tokio::test]
async fn assumed_stopped_removes_closed_runs_and_a_re_added_alias_asks_again() {
    let f = fixture().await;
    let run = open_run(&f, "tsk_a", "run_a").await;
    close_run(&f, &run).await;
    let before = f.durable().await;
    let ran = Arc::new(AtomicUsize::new(0));
    assert_unconfirmed(&remove(&f, edit(&ran, ok)).await, &["run_a"]);
    assert_eq!(ran.load(SeqCst), 0);

    let answer = remove_assumed(&f, edit(&ran, ok)).await;
    assert!(matches!(answer, RemoveAnswer::Removed), "{answer:?}");
    assert_eq!(ran.load(SeqCst), 1);
    assert_eq!(f.durable().await, before, "nothing is stored");

    f.runs.aliases.added(&config());
    assert_unconfirmed(&remove(&f, edit(&ran, ok)).await, &["run_a"]);
    assert_eq!(ran.load(SeqCst), 1);
}

#[tokio::test]
async fn assumed_stopped_still_refuses_open_runs_and_rereads_the_set() {
    let f = fixture().await;
    online(&f.runs);
    let first = open_run(&f, "tsk_a", "run_a").await;
    close_run(&f, &first).await;
    let ran = Arc::new(AtomicUsize::new(0));
    assert_unconfirmed(&remove(&f, edit(&ran, ok)).await, &["run_a"]);

    // A run started after that answer is named, not swept up.
    let second = open_run(&f, "tsk_b", "run_b").await;
    assert_unconfirmed(&remove(&f, edit(&ran, ok)).await, &["run_a", "run_b"]);
    let answer = remove_assumed(&f, edit(&ran, ok)).await;
    assert!(
        matches!(&answer, RemoveAnswer::StillOpen(runs) if runs == &["run_b"]),
        "{answer:?}"
    );
    assert_eq!(ran.load(SeqCst), 0, "no registry edit");
    assert!(f.runs.aliases.online(ALIAS), "the link stays up");

    close_run(&f, &second).await;
    let answer = remove_assumed(&f, edit(&ran, ok)).await;
    assert!(matches!(answer, RemoveAnswer::Removed), "{answer:?}");
    assert_eq!(ran.load(SeqCst), 1);
}

struct Unreadable;
#[async_trait]
impl runtime::Associations for Unreadable {
    async fn runs_of(
        &self,
        _: orch_core::store::Caller,
        _: String,
    ) -> orch_core::store::Result<Vec<orch_core::store::leases::restart::AliasRun>> {
        Err(StoreError::Unrepresentable)
    }
}

#[tokio::test]
async fn an_unreadable_history_refuses_without_an_edit() {
    let f = fixture().await;
    let ran = Arc::new(AtomicUsize::new(0));
    // The owner's confirmation does not stand in for the history.
    for assume_stopped in [false, true] {
        let answer = f
            .runs
            .remove_remote(
                ALIAS.into(),
                assume_stopped,
                Arc::new(Unreadable),
                reread(&f, &Arc::default()),
                edit(&ran, ok),
            )
            .expect("admit the removal")
            .await;
        assert!(
            matches!(answer, Err(runtime::Error::Store(_))),
            "{assume_stopped}: {answer:?}"
        );
        assert_eq!(ran.load(SeqCst), 0, "{assume_stopped}");
    }
    assert!(f.runs.aliases.begin_removal(ALIAS).is_ok(), "released");
}

/// A registry file of an invented project, written as the daemon writes it:
/// each add is noted on the alias table. Every add is equal in every byte.
struct Registry {
    _root: tempfile::TempDir,
    files: FileRemoteStore,
    aliases: Arc<AliasTable>,
}

impl Registry {
    async fn new(f: &Fixture) -> Arc<Self> {
        let root = tempfile::tempdir().expect("a new project");
        let registry = Arc::new(Self {
            files: FileRemoteStore::new(Paths::new(root.path())),
            _root: root,
            aliases: f.runs.aliases.clone(),
        });
        registry.add().await;
        registry
    }

    async fn add(&self) {
        let aliases = self.aliases.clone();
        self.files
            .add_bounded(config(), move |added| aliases.added(added))
            .await
            .expect("add the registration");
    }

    async fn listed(&self) -> Vec<RemoteConfig> {
        self.files.list_bounded().await.expect("read the registry")
    }

    /// Delete the row as an edit would whose result was then lost.
    async fn delete(&self) {
        assert!(
            self.files
                .remove_bounded(ALIAS, |_| true)
                .await
                .expect("delete the row")
        );
    }

    fn reread(self: &Arc<Self>) -> Reread {
        let registry = self.clone();
        Arc::new(move || {
            let registry = registry.clone();
            Box::pin(async move {
                let numbers = registry.aliases.numbers();
                let listed = registry.listed().await;
                registry.aliases.observe(&numbers, &listed);
            })
        })
    }

    /// A read that waits to be released before it lists the registry. The
    /// first `pass` reads do not wait.
    fn held_reread(self: &Arc<Self>, pass: usize) -> (Reread, Arc<Notify>, Arc<Notify>) {
        let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let (read, at_read, gate) = (self.reread(), entered.clone(), release.clone());
        let reads = Arc::new(AtomicUsize::new(0));
        let held: Reread = Arc::new(move || {
            let (read, at_read, gate) = (read.clone(), at_read.clone(), gate.clone());
            let wait = reads.fetch_add(1, SeqCst) >= pass;
            Box::pin(async move {
                if wait {
                    at_read.notify_one();
                    gate.notified().await;
                }
                read().await;
            })
        });
        (held, entered, release)
    }

    /// The daemon's edit: one conditional delete under the registry lock.
    fn edit(self: &Arc<Self>, ran: &Arc<AtomicUsize>) -> RegistryEdit {
        let (registry, ran) = (self.clone(), ran.clone());
        Box::new(move |still| {
            ran.fetch_add(1, SeqCst);
            Box::pin(async move {
                match registry.files.remove_bounded(ALIAS, still).await {
                    Ok(true) => Ok(()),
                    Ok(false) => Err(EditError::Replaced),
                    Err(error) => panic!("the registry edit failed: {error}"),
                }
            })
        })
    }

    /// An edit with an unknown result, whose own read also fails. `deleted`
    /// says whether it had deleted the row.
    async fn torn(self: &Arc<Self>, f: &Fixture, deleted: bool) {
        let registry = self.clone();
        let edit: RegistryEdit = Box::new(move |_| {
            Box::pin(async move {
                if deleted {
                    registry.delete().await;
                }
                Err(EditError::Unknown(orch_core::Error::other("torn")))
            })
        });
        // The first read selects the registration, the second one fails.
        let first = self.reread();
        let reads = Arc::new(AtomicUsize::new(0));
        let read: Reread = Arc::new(move || {
            if reads.fetch_add(1, SeqCst) == 0 {
                first()
            } else {
                Box::pin(async {})
            }
        });
        let answer = start_with(f, read, edit).await.expect("settled");
        assert!(
            matches!(answer, RemoveAnswer::Edit(EditError::Unknown(_))),
            "{answer:?}"
        );
    }
}

async fn settled(f: &Fixture, reread: Reread, edit: RegistryEdit) -> RemoveAnswer {
    start_with(f, reread, edit).await.expect("settled")
}

#[tokio::test]
async fn an_unknown_edit_that_left_the_registration_removes_exactly_it() {
    let f = fixture().await;
    let registry = Registry::new(&f).await;
    registry.torn(&f, false).await;
    let ran = Arc::new(AtomicUsize::new(0));

    let answer = settled(&f, registry.reread(), registry.edit(&ran)).await;
    assert!(matches!(answer, RemoveAnswer::Removed), "{answer:?}");
    assert_eq!(ran.load(SeqCst), 1);
    assert!(registry.listed().await.is_empty());
}

#[tokio::test]
async fn an_unknown_edit_that_deleted_the_registration_is_done_without_an_edit() {
    let f = fixture().await;
    let registry = Registry::new(&f).await;
    registry.torn(&f, true).await;
    let ran = Arc::new(AtomicUsize::new(0));

    let answer = settled(&f, registry.reread(), registry.edit(&ran)).await;
    assert!(matches!(answer, RemoveAnswer::Removed), "{answer:?}");
    assert_eq!(ran.load(SeqCst), 0, "nothing is left to remove");
}

/// A retry of the unknown removal answers for the registration it selected,
/// although the replacement is equal in every byte. Only a removal asked after
/// that answer may take the replacement.
#[tokio::test]
async fn a_replacement_of_an_unknown_edit_is_removed_for_and_untouched() {
    let f = fixture().await;
    let registry = Registry::new(&f).await;
    registry.torn(&f, true).await;
    registry.add().await;
    let ran = Arc::new(AtomicUsize::new(0));

    let answer = settled(&f, registry.reread(), registry.edit(&ran)).await;
    assert!(
        matches!(answer, RemoveAnswer::RemovedReplaced),
        "{answer:?}"
    );
    assert_eq!(ran.load(SeqCst), 0);
    assert_eq!(registry.listed().await, [config()], "the replacement stays");

    let answer = settled(&f, registry.reread(), registry.edit(&ran)).await;
    assert!(matches!(answer, RemoveAnswer::Removed), "{answer:?}");
    assert!(registry.listed().await.is_empty());
}

#[tokio::test]
async fn a_replacement_between_the_read_and_the_transaction_survives() {
    let f = fixture().await;
    let registry = Registry::new(&f).await;
    let ran = Arc::new(AtomicUsize::new(0));
    let (inner, replace) = (registry.edit(&ran), registry.clone());
    let edit: RegistryEdit = Box::new(move |still| {
        Box::pin(async move {
            replace.delete().await;
            replace.add().await;
            inner(still).await
        })
    });

    let answer = settled(&f, registry.reread(), edit).await;
    assert!(matches!(answer, RemoveAnswer::Replaced), "{answer:?}");
    assert_eq!(ran.load(SeqCst), 1, "the transaction ran and refused");
    assert_eq!(registry.listed().await, [config()]);
}

/// The removal of an unknown edit keeps the alias through its own read.
#[tokio::test]
async fn no_removal_follows_an_unknown_edit_before_its_read_ends() {
    let f = fixture().await;
    let registry = Registry::new(&f).await;
    let delete = registry.clone();
    let torn: RegistryEdit = Box::new(move |_| {
        Box::pin(async move {
            delete.delete().await;
            Err(EditError::Unknown(orch_core::Error::other("torn")))
        })
    });
    let (read, entered, release) = registry.held_reread(1);
    let first = start_with(&f, read, torn);
    entered.notified().await;
    let ran = Arc::new(AtomicUsize::new(0));

    let beside = settled(&f, registry.reread(), registry.edit(&ran)).await;
    assert!(matches!(beside, RemoveAnswer::Removing), "{beside:?}");
    release.notify_one();
    first.await.expect("settled");
    registry.add().await;
    assert_eq!(ran.load(SeqCst), 0);
    assert_eq!(registry.listed().await, [config()]);
}

/// A reconciling removal outlives its caller, and an add arrives before its
/// read ends.
#[tokio::test]
async fn a_reconciliation_with_a_lost_caller_leaves_a_replacement() {
    let f = fixture().await;
    let registry = Registry::new(&f).await;
    registry.torn(&f, true).await;
    let (read, entered, release) = registry.held_reread(0);
    let ran = Arc::new(AtomicUsize::new(0));
    drop(start_with(&f, read, registry.edit(&ran)));
    entered.notified().await;
    registry.add().await;
    release.notify_one();
    assert_eq!(f.runs.shutdown().await.len(), 2, "both removals joined");

    assert_eq!(ran.load(SeqCst), 0);
    assert_eq!(registry.listed().await, [config()]);
}

/// What the edit of a table row does to the registry before it reports.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Did {
    Success,
    UnknownDeleted,
    UnknownReplaced,
    UnknownUntouched,
    Refused,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Said {
    Removed,
    /// Removed, and a different registration now has the name.
    Another,
    NotRemoved,
    Unknown,
}

fn said(answer: &RemoveAnswer) -> Said {
    match answer {
        RemoveAnswer::Removed => Said::Removed,
        RemoveAnswer::RemovedReplaced => Said::Another,
        RemoveAnswer::Edit(EditError::NotExecuted(_)) => Said::NotRemoved,
        RemoveAnswer::Edit(EditError::Unknown(_)) => Said::Unknown,
        other => panic!("no table answer: {other:?}"),
    }
}

impl Registry {
    fn edit_doing(self: &Arc<Self>, did: Did) -> RegistryEdit {
        let registry = self.clone();
        Box::new(move |still| {
            Box::pin(async move {
                let torn = || EditError::Unknown(orch_core::Error::other("torn"));
                match did {
                    Did::Success => {
                        let removed = registry.files.remove_bounded(ALIAS, still).await;
                        assert!(removed.expect("the edit"), "the selected row");
                        Ok(())
                    }
                    Did::UnknownDeleted => {
                        registry.delete().await;
                        Err(torn())
                    }
                    Did::UnknownReplaced => {
                        registry.delete().await;
                        registry.add().await;
                        Err(torn())
                    }
                    Did::UnknownUntouched => Err(torn()),
                    Did::Refused => Err(EditError::NotExecuted(orch_core::Error::other("locked"))),
                }
            })
        })
    }

    /// A read that selects, then fails after the edit.
    fn blind_after_selecting(self: &Arc<Self>) -> Reread {
        let (first, reads) = (self.reread(), AtomicUsize::new(0));
        Arc::new(move || {
            if reads.fetch_add(1, SeqCst) == 0 {
                first()
            } else {
                Box::pin(async {})
            }
        })
    }
}

/// A removal whose caller is gone before its job runs, so the reply cannot be
/// handed over. Returns once the job ended: it holds `reread` until then.
async fn abandoned(f: &Fixture, reread: Reread, edit: RegistryEdit) {
    let held = Arc::new(());
    let mark = held.clone();
    let reread: Reread = Arc::new(move || {
        let _ = &mark;
        reread()
    });
    drop(start_with(f, reread, edit));
    while Arc::strong_count(&held) > 1 {
        tokio::task::yield_now().await;
    }
}

/// The rows for a reply that reached nobody. Failures are collected so that one
/// run names every row.
async fn undelivered_rows() -> Vec<String> {
    use Did::*;
    use Said::*;
    let mut wrong = Vec::new();
    // (what the edit of the first removal did, callers gone after it, added
    // again before the next removal, that removal's answer, its edits, rows
    // left listed). An unknown first edit is reconciled by a caller that is
    // gone; a definite one is itself never handed over.
    for (did, gone, added, answer, edits, left) in [
        (UnknownDeleted, 1, false, Removed, 0, 0),
        (UnknownDeleted, 1, true, Another, 0, 1),
        (UnknownDeleted, 2, false, Removed, 0, 0),
        (UnknownDeleted, 2, true, Another, 0, 1),
        (UnknownReplaced, 1, false, Another, 0, 1),
        (Success, 1, false, Removed, 0, 0),
        (Success, 1, true, Another, 0, 1),
        (Refused, 1, false, Removed, 1, 0),
        (Refused, 2, false, Removed, 1, 0),
    ] {
        let row = format!("{did:?}, callers gone {gone}, added again {added}");
        let f = fixture().await;
        let registry = Registry::new(&f).await;
        let ran = Arc::new(AtomicUsize::new(0));
        let mut again = gone;
        if matches!(did, UnknownDeleted | UnknownReplaced) {
            let first = settled(
                &f,
                registry.blind_after_selecting(),
                registry.edit_doing(did),
            )
            .await;
            assert_eq!(said(&first), Unknown, "{row}");
        } else {
            abandoned(&f, registry.reread(), registry.edit_doing(did)).await;
            again -= 1;
        }
        for _ in 0..again {
            // A refused edit left the row: a gone caller that reaches it again
            // must not be the one that removes it.
            let edit = if did == Refused {
                registry.edit_doing(Refused)
            } else {
                registry.edit(&ran)
            };
            abandoned(&f, registry.reread(), edit).await;
        }
        if added {
            registry.add().await;
        }

        // A read that fails keeps the number and edits nothing.
        let listed = registry.listed().await;
        let blind = settled(&f, failed_reread(), registry.edit(&ran)).await;
        if said(&blind) != Unknown || registry.listed().await != listed {
            wrong.push(format!("{row}: a failed read answered {blind:?}"));
        }

        let before = ran.load(SeqCst);
        let next = settled(&f, registry.reread(), registry.edit(&ran)).await;
        let got = (
            said(&next),
            ran.load(SeqCst) - before,
            registry.listed().await.len(),
        );
        if got != (answer, edits, left) {
            wrong.push(format!(
                "{row}: got {got:?}, expected {:?}",
                (answer, edits, left)
            ));
            continue;
        }
        let removal = f.runs.aliases.begin_removal(ALIAS).expect("free");
        if removal.kept().is_some() {
            wrong.push(format!("{row}: kept after the reply was handed over"));
        }
        drop(removal);
        // Only a command asked after that answer takes the replacement.
        if answer == Another {
            let last = settled(&f, registry.reread(), registry.edit(&ran)).await;
            assert_eq!(said(&last), Removed, "{row}");
            assert!(registry.listed().await.is_empty(), "{row}");
        }
    }
    wrong
}

/// Every row of the signed removal table, and every retry of a kept number.
#[tokio::test]
async fn the_removal_table_answers_and_keeps_by_row() {
    use Did::*;
    use Said::*;
    let wrong = undelivered_rows().await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    // (edit, read after it, answer, rows left listed)
    for (did, read, answer, left) in [
        (Success, true, Removed, 0),
        (Success, false, Removed, 0),
        (UnknownDeleted, true, Removed, 0),
        (UnknownReplaced, true, Another, 1),
        (UnknownUntouched, true, NotRemoved, 1),
        (UnknownDeleted, false, Unknown, 0),
        (UnknownReplaced, false, Unknown, 1),
        (UnknownUntouched, false, Unknown, 1),
        (Refused, true, NotRemoved, 1),
        (Refused, false, NotRemoved, 1),
    ] {
        let row = format!("{did:?}, read {read}");
        let f = fixture().await;
        let registry = Registry::new(&f).await;
        let reread = if read {
            registry.reread()
        } else {
            registry.blind_after_selecting()
        };
        let first = settled(&f, reread, registry.edit_doing(did)).await;
        assert_eq!(said(&first), answer, "{row}");
        assert_eq!(registry.listed().await.len(), left, "{row}");
        let removal = f.runs.aliases.begin_removal(ALIAS).expect("free");
        assert_eq!(removal.kept().is_some(), answer == Unknown, "{row}");
    }

    // A retry of a kept number: (what the edit did, added again in between,
    // answer, edits the retry runs, rows left listed).
    for (did, replaced, answer, edits, left) in [
        (UnknownDeleted, false, Removed, 0, 0),
        (UnknownDeleted, true, Another, 0, 1),
        (UnknownReplaced, false, Another, 0, 1),
        (UnknownUntouched, false, Removed, 1, 0),
        (UnknownUntouched, true, Another, 0, 1),
    ] {
        let row = format!("retry after {did:?}, added again {replaced}");
        let f = fixture().await;
        let registry = Registry::new(&f).await;
        let first = settled(
            &f,
            registry.blind_after_selecting(),
            registry.edit_doing(did),
        )
        .await;
        assert_eq!(said(&first), Unknown, "{row}");
        if replaced {
            if did == UnknownUntouched {
                registry.delete().await;
            }
            registry.add().await;
        }
        let listed = registry.listed().await;
        let ran = Arc::new(AtomicUsize::new(0));
        // Failed reads, repeated: still Unknown, no edit, the number kept.
        for _ in 0..2 {
            let blind = settled(&f, failed_reread(), registry.edit(&ran)).await;
            assert_eq!(said(&blind), Unknown, "{row}");
        }
        assert_eq!(ran.load(SeqCst), 0, "{row}");
        assert_eq!(registry.listed().await, listed, "{row}");

        let retry = settled(&f, registry.reread(), registry.edit(&ran)).await;
        assert_eq!(said(&retry), answer, "{row}");
        assert_eq!(ran.load(SeqCst), edits, "{row}");
        assert_eq!(registry.listed().await.len(), left, "{row}");
        let removal = f.runs.aliases.begin_removal(ALIAS).expect("free");
        assert_eq!(removal.kept(), None, "{row}");
    }
}

/// A refusal before the edit that reaches nobody keeps the selected number and
/// leaves the link as it is.
#[tokio::test]
async fn an_undelivered_refusal_before_the_edit_keeps_the_number_and_the_link() {
    let f = fixture().await;
    online(&f.runs);
    let task = f.seed("tsk_a", |_| {}).await;
    created(&f.claim(f.input(&task, "run_a", "key-a")).await);
    let ran = Arc::new(AtomicUsize::new(0));

    abandoned(&f, reread(&f, &Arc::default()), edit(&ran, ok)).await;

    assert!(f.runs.aliases.online(ALIAS), "the link stays up");
    let removal = f.runs.aliases.begin_removal(ALIAS).expect("free");
    assert!(removal.kept().is_some(), "kept for the next removal");
    drop(removal);
    assert_unconfirmed(&remove(&f, edit(&ran, ok)).await, &["run_a"]);
    assert_eq!(ran.load(SeqCst), 0);
    let removal = f.runs.aliases.begin_removal(ALIAS).expect("free");
    assert_eq!(removal.kept(), None, "released once handed over");
}

/// A lost job answers Unknown only if its edit was reached, and then the
/// number is kept.
#[tokio::test]
async fn a_lost_job_answers_by_whether_its_edit_was_reached() {
    let f = fixture().await;
    let registry = Registry::new(&f).await;
    let ran = Arc::new(AtomicUsize::new(0));
    let panicking: Reread = Arc::new(|| Box::pin(async { panic!("the read is lost") }));

    let before = settled(&f, panicking, registry.edit(&ran)).await;
    assert_eq!(said(&before), Said::NotRemoved);
    assert_eq!(ran.load(SeqCst), 0);
    assert_eq!(registry.listed().await, [config()]);

    // The read before the edit lists the alias; the one after it panics.
    let (first, reads) = (registry.reread(), AtomicUsize::new(0));
    let after: Reread = Arc::new(move || {
        if reads.fetch_add(1, SeqCst) == 0 {
            first()
        } else {
            Box::pin(async { panic!("the read is lost") })
        }
    });
    let lost = settled(&f, after, registry.edit_doing(Did::UnknownDeleted)).await;
    assert_eq!(said(&lost), Said::Unknown);
    registry.add().await;
    let retry = settled(&f, registry.reread(), registry.edit(&ran)).await;
    assert_eq!(said(&retry), Said::Another);
    assert_eq!(ran.load(SeqCst), 0);
    assert_eq!(registry.listed().await, [config()]);
}
