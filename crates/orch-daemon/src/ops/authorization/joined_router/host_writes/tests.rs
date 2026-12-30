use std::future::Future;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use orch_core::storage::GlobalConfigStore;
use orch_core::store::{Caller, Entity, EntityKind, Principal, Storage};
use orch_domain::GlobalConfig;
use orch_engine::container::OperationBoundary;
use orch_engine::container::commit::{CommitRecord, CommitStore, Publication};
use orch_infra::process::gate::SpawnWork;
use orch_infra::storage::fs_utils;
use orch_infra::storage::global_config::FileGlobalConfigStore;
use orch_proto::error::{ErrorCode, Execution};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::v3::request::RequestFrame3;
use serde_json::{Value, json};
use tokio::sync::watch;

use super::super::super::joined_changes::{controls, host_settings};
use super::super::super::session::{Authenticated, Served};
use super::super::super::tests::session;
use super::super::requests;
use super::super::tests::{
    Refusing, SET, change_error, daemon_over, decoded, frame, joined_session, owner, owner_of,
    run_frame, run_frame_observed, run_frame_with_cancellation, with_database, with_scratch,
};
use super::super::{Connection, Reply, TestBarrier, TestSignal, change_reply};
use super::run_owned_task;
use crate::hub::Hub;
use crate::ops::protocol3::Executed;
use crate::ops::{Observations, OpContext};
use crate::session::joined::{self, Answer};

fn reply_json(reply: Reply) -> Value {
    match reply {
        Reply::Change(line) => serde_json::from_slice(&line).expect("change reply is JSON"),
        Reply::Read(read) => {
            let line = read
                .lines()
                .last()
                .expect("read reply has at least one line");
            serde_json::from_slice(&line).expect("read reply is JSON")
        }
    }
}

fn terminal(answer: Answer) -> Value {
    match answer {
        Answer::Change(line) => serde_json::from_slice(&line).expect("change reply is JSON"),
        Answer::Read(Ok(read)) => {
            let line = read
                .lines()
                .last()
                .expect("read reply has at least one line");
            serde_json::from_slice(&line).expect("read reply is JSON")
        }
        Answer::Read(Err(err)) => json!({"err": err}),
    }
}

fn lock_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(".lock");
    name.into()
}

fn assert_lock_held(path: &Path) {
    let probe = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("open lock file for contention check");
    assert!(
        matches!(probe.try_lock(), Err(std::fs::TryLockError::WouldBlock)),
        "expected lock {} to be held",
        path.display()
    );
}

fn assert_lock_free(path: &Path) {
    let probe = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("open lock file for release check");
    probe
        .try_lock()
        .expect("expected lock to be free after cancellation or stop");
}

fn assert_config_commit(records: &[CommitRecord]) {
    assert_eq!(
        records.len(),
        1,
        "expected one commit publication: {records:?}"
    );
    let stores: Vec<_> = records[0].changes.iter().map(|c| c.store).collect();
    assert_eq!(stores, vec![CommitStore::Config]);
}

fn fixture_with_global(root: &Path) -> (Refusing, PathBuf) {
    let mut host = with_scratch(root);
    let global_path = root.join("host/global.yml");
    host.global_config_file = Some(FileGlobalConfigStore::at(&global_path));
    (host, global_path)
}

#[tokio::test]
async fn host_writes_share_global_file_with_reads_keep_owner_mode_and_avoid_project_writer() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let (host, global_path) = fixture_with_global(root.path());

    let (set_reply, set_commits) = run_frame_observed(
        project,
        &host,
        frame("config.global.set", r#"{"key":"palette","value":"OCEAN"}"#),
    )
    .await;
    let set_body = reply_json(set_reply.expect("set palette succeeds"));
    assert_eq!(
        set_body["ok"],
        json!({"key": "palette", "value": "ocean"}),
        "{set_body}"
    );
    assert_config_commit(&set_commits);
    assert_eq!(
        set_body["commit_seq"].as_u64(),
        Some(set_commits[0].commit_seq)
    );

    let (patch_reply, patch_commits) = run_frame_observed(
        project,
        &host,
        frame(
            "ui.preferences.patch",
            r#"{"activity_filter":"errors","notifications":{"toast":false,"bell":true}}"#,
        ),
    )
    .await;
    let patch_body = reply_json(patch_reply.expect("patch preferences succeeds"));
    assert_eq!(
        patch_body["ok"],
        json!({
            "tui": {
                "palette": "ocean",
                "activity_filter": "errors",
                "notifications": {"toast": false, "bell": true}
            }
        }),
        "{patch_body}"
    );
    assert_config_commit(&patch_commits);

    // Host reads see the exact file that host writes updated.
    let get_reply = reply_json(
        run_frame(
            project,
            &host,
            frame("config.global.get", r#"{"key":"palette"}"#),
        )
        .await
        .expect("global read succeeds"),
    );
    assert_eq!(
        get_reply["ok"],
        json!({"key": "palette", "value": "ocean"}),
        "{get_reply}"
    );
    let show_reply = reply_json(
        run_frame(project, &host, frame("config.global.show", "{}"))
            .await
            .expect("global show succeeds"),
    );
    assert_eq!(show_reply["ok"], patch_body["ok"], "{show_reply}");

    // Both the written config and its sidecar lock are owner-only (0600).
    let file_mode = std::fs::metadata(&global_path)
        .expect("global.yml exists")
        .permissions()
        .mode()
        & 0o777;
    let lock_mode = std::fs::metadata(lock_path(&global_path))
        .expect("global.yml.lock exists")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(file_mode, 0o600);
    assert_eq!(lock_mode, 0o600);

    // Neither write ever touched the project writer.
    assert!(!host.calls().contains(&"write"));
}

#[tokio::test]
async fn host_writes_refuse_unauthorized_callers_without_touching_host_or_files() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let (host, global_path) = fixture_with_global(root.path());
    let facts = Served {
        project,
        lease: None,
        now_ms: 0,
    };

    let cases: [(&str, OpContext, Authenticated); 5] = [
        {
            let ctx = session(CallerKind::Cli, SessionMode::ReadOnly);
            let auth = owner(&ctx, project);
            ("readonly", ctx, auth)
        },
        {
            let ctx = session(CallerKind::Mcp, SessionMode::Normal);
            let auth = owner(&ctx, project);
            ("mcp", ctx, auth)
        },
        {
            let ctx = session(CallerKind::Cli, SessionMode::Normal);
            let auth = Authenticated {
                session_id: ctx.session_id,
                caller: Caller {
                    project: project.into(),
                    principal: Principal::Worker {
                        identity: "worker".into(),
                    },
                },
                lease: None,
            };
            ("worker", ctx, auth)
        },
        {
            let ctx = session(CallerKind::Cli, SessionMode::Normal);
            let auth = Authenticated {
                session_id: ctx.session_id,
                caller: Caller {
                    project: project.into(),
                    principal: Principal::Task {
                        identity: "task".into(),
                        task: "tsk_1".into(),
                        run: "run_1".into(),
                        lineage: "lin_1".into(),
                        epoch: 1,
                    },
                },
                lease: None,
            };
            ("task", ctx, auth)
        },
        {
            let ctx = session(CallerKind::Cli, SessionMode::Normal);
            let auth = owner(&ctx, "other-project");
            ("foreign_project", ctx, auth)
        },
    ];

    let hub = Hub::default();
    let observations = Mutex::new(Observations::new());
    let next = std::sync::atomic::AtomicU64::new(1);
    let boundary = Arc::new(OperationBoundary::new());

    for (label, mut base, auth) in cases {
        base.event_output = Some(crate::hub::EventOutput::new(Arc::new(
            tokio::sync::Semaphore::new(1),
        )));
        let connection = Connection::bind(&base, auth, &hub, &observations, &next, "invented")
            .expect("bind test connection");
        for (op, args) in [
            ("config.global.set", r#"{"key":"palette","value":"ocean"}"#),
            ("ui.preferences.patch", r#"{"palette":"ocean"}"#),
        ] {
            let call = connection.call(facts, &boundary, frame(op, args), None);
            let error = call
                .run(&host, &host)
                .await
                .expect_err("unauthorized caller must be refused");
            assert_eq!(error.code, ErrorCode::NotPermitted, "{label}:{op}");
            assert_eq!(error.execution, Execution::NotExecuted, "{label}:{op}");
        }
    }
    assert!(host.calls().is_empty());
    assert!(!global_path.exists());
    assert!(!lock_path(&global_path).exists());
    assert_eq!(boundary.current_commit_seq(), 0);
}

#[tokio::test]
async fn host_writes_ignore_request_keys_never_replay_and_write_no_database_rows() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let (host, global_path) = fixture_with_global(root.path());
    let store = FileGlobalConfigStore::at(&global_path);

    let set_keyed = decoded(
        &json!({
            "id": 1,
            "key": "host_set_key_0123456789",
            "req": {
                "op": "config.global.set",
                "args": {"key": "palette", "value": "ocean"}
            }
        })
        .to_string(),
    );
    assert!(set_keyed.effective_key().is_none());
    let first = reply_json(
        run_frame(project, &host, set_keyed.clone())
            .await
            .expect("first set succeeds"),
    );
    assert_eq!(first["ok"]["value"], "ocean", "{first}");
    assert_ne!(first["replayed"], true, "{first}");

    // Change the file externally, then resend the identical key and body:
    // because NoKey(Files) never replays, the second request executes again.
    let mut external = store.read().await.expect("read saved config");
    external.tui.palette = orch_domain::TuiPaletteName::Amber;
    store.write(&external).await.expect("seed external edit");

    let second = reply_json(
        run_frame(project, &host, set_keyed)
            .await
            .expect("repeat set executes again"),
    );
    assert_eq!(second["ok"]["value"], "ocean", "{second}");
    assert_ne!(second["replayed"], true, "{second}");
    assert_eq!(
        store.read().await.expect("read after repeat").tui.palette,
        orch_domain::TuiPaletteName::Ocean
    );

    let patch_keyed = decoded(
        &json!({
            "id": 2,
            "key": "host_patch_key_0123456789",
            "req": {
                "op": "ui.preferences.patch",
                "args": {"notifications": {"bell": true}}
            }
        })
        .to_string(),
    );
    assert!(patch_keyed.effective_key().is_none());
    let patch_reply = reply_json(
        run_frame(project, &host, patch_keyed)
            .await
            .expect("keyed patch executes"),
    );
    assert_eq!(patch_reply["ok"]["tui"]["notifications"]["bell"], true);
    assert_ne!(patch_reply["replayed"], true, "{patch_reply}");
    assert!(!host.calls().contains(&"write"));
}

#[tokio::test]
async fn host_write_lock_contention_merges_updates_and_never_stalls_the_project_gate() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let mut host = with_database(root.path());
    let global_path = root.path().join("host/global.yml");
    let sidecar = lock_path(&global_path);
    host.global_config_file = Some(FileGlobalConfigStore::at(&global_path));
    let would_block = TestSignal::new();
    *host
        .lock_would_block
        .lock()
        .expect("lock_would_block fixture mutex") = Some(Arc::clone(&would_block));
    let storage = Arc::clone(host.storage.as_ref().expect("invented database"));
    std::fs::create_dir_all(global_path.parent().expect("parent dir")).expect("create host dir");
    let store = FileGlobalConfigStore::at(&global_path);
    store
        .write(&GlobalConfig::default())
        .await
        .expect("seed global.yml");
    let held = fs_utils::mutation_lock(&sidecar)
        .await
        .expect("hold sidecar lock");

    let host = Arc::new(host);
    let daemon = daemon_over(project, owner_of(project), &host);
    let (base, _channel) = joined_session();
    let mut requests = requests::bind(&base, &daemon).expect("bind invented owner");

    let waiting = tokio::spawn(joined::Requests::accept(
        &mut requests,
        frame("ui.preferences.patch", r#"{"notifications":{"bell":true}}"#),
    ));
    let contended = tokio::time::timeout(Duration::from_secs(2), would_block.wait())
        .await
        .expect("host write reached contended lock WouldBlock");
    assert_eq!(contended, sidecar);
    assert!(
        !waiting.is_finished(),
        "host write stays contended on held sidecar lock"
    );

    // An unrelated project write succeeds and persists while the global file
    // lock is actively contended by the driven host-write task.
    let seq_before_project = daemon.boundary.current_commit_seq();
    let unrelated = terminal(
        tokio::time::timeout(
            Duration::from_secs(2),
            joined::Requests::accept(&mut requests, decoded(SET)),
        )
        .await
        .expect("unrelated project write passes while global lock is held"),
    );
    assert_eq!(unrelated["id"], 2, "{unrelated}");
    assert!(unrelated.get("err").is_none(), "{unrelated}");
    assert!(unrelated.get("ok").is_some(), "{unrelated}");
    assert!(
        daemon.boundary.current_commit_seq() > seq_before_project,
        "{unrelated}"
    );
    assert!(host.calls().contains(&"write"));

    // Read back the persisted value through both the joined router and SQLite
    // while the sidecar lock is still actively contended.
    let read_back = terminal(
        tokio::time::timeout(
            Duration::from_secs(2),
            joined::Requests::accept(
                &mut requests,
                decoded(r#"{"id":3,"req":{"op":"context.get","args":{"key":"invented"}}}"#),
            ),
        )
        .await
        .expect("context.get succeeds while global lock is held"),
    );
    assert!(read_back.get("err").is_none(), "{read_back}");
    assert_eq!(read_back["ok"]["value"], "example", "{read_back}");
    let snapshot = storage
        .read(owner_of(project))
        .await
        .expect("read SQLite snapshot while global lock is held");
    let row = snapshot
        .get(EntityKind::Context, "invented")
        .await
        .expect("query context row")
        .expect("context row persisted");
    let Entity::Context(entry) = row.entity else {
        panic!("expected context entity");
    };
    assert_eq!(entry.value, "example");
    drop(snapshot);

    // Driven host write is still blocked on the held sidecar lock.
    assert!(
        !waiting.is_finished(),
        "host write stays waiting until lock release"
    );

    // First writer commits toast=false under its lock, then releases the lock.
    let mut config = store.read().await.expect("read under first lock");
    config.tui.notifications.toast = false;
    store.write(&config).await.expect("commit first writer");
    let seq_before_host = daemon.boundary.current_commit_seq();
    drop(held);

    let reply = terminal(
        tokio::time::timeout(Duration::from_secs(10), waiting)
            .await
            .expect("waiting host write finishes after lock release")
            .expect("host write task did not panic"),
    );
    assert_eq!(
        reply["ok"]["tui"]["notifications"]["toast"], false,
        "{reply}"
    );
    assert_eq!(reply["ok"]["tui"]["notifications"]["bell"], true, "{reply}");
    assert!(
        daemon.boundary.current_commit_seq() > seq_before_host,
        "{reply}"
    );
    let saved = store.read().await.expect("read merged config");
    assert!(!saved.tui.notifications.toast);
    assert!(saved.tui.notifications.bell);
    drop(requests);
    drop(daemon);
    drop(host);
    storage.close().await.expect("close invented database");
}

#[tokio::test]
async fn host_writes_cancel_and_stop_under_competing_lock_leave_file_unchanged_without_hint() {
    let cases = [
        ("config.global.set", r#"{"key":"palette","value":"ocean"}"#),
        (
            "ui.preferences.patch",
            r#"{"palette":"ocean","notifications":{"bell":true}}"#,
        ),
    ];

    for (op, args) in cases {
        let root = tempfile::tempdir().expect("an invented project");
        let project = root.path().to_str().expect("UTF-8 fixture path");
        let global_path = root.path().join("host/global.yml");
        let sidecar = lock_path(&global_path);
        std::fs::create_dir_all(global_path.parent().expect("parent dir"))
            .expect("create host dir");
        let original = b"tui:\n  palette: amber\n  activity_filter: all\n  notifications:\n    toast: true\n    bell: false\n";
        std::fs::write(&global_path, original).expect("seed global.yml");

        // 1. Connection retirement while waiting on competing sidecar lock.
        let mut host = with_scratch(root.path());
        host.global_config_file = Some(FileGlobalConfigStore::at(&global_path));
        let host = Arc::new(host);
        let daemon = daemon_over(project, owner_of(project), &host);
        let commits = Arc::new(Mutex::new(Vec::<CommitRecord>::new()));
        let captured = Arc::clone(&commits);
        daemon.boundary.set_publisher(Some(Arc::new(move |pubn| {
            if let Publication::Commit(record) = pubn {
                captured.lock().expect("commits lock").push(record.clone());
            }
        })));
        let retire_signal = TestSignal::new();
        *host.lock_would_block.lock().expect("lock_would_block") = Some(Arc::clone(&retire_signal));
        let (base, _channel) = joined_session();
        let mut requests = requests::bind(&base, &daemon).expect("bind invented owner");
        let held = fs_utils::mutation_lock(&sidecar)
            .await
            .expect("hold competing sidecar lock");

        let waiting = tokio::spawn(joined::Requests::accept(&mut requests, frame(op, args)));
        let contended = tokio::time::timeout(Duration::from_secs(2), retire_signal.wait())
            .await
            .expect("retired host write reached WouldBlock");
        assert_eq!(contended, sidecar, "{op}");
        assert!(!waiting.is_finished(), "{op} waits on competing lock");
        joined::Requests::retire(&mut requests);

        let reply = terminal(
            tokio::time::timeout(Duration::from_secs(2), waiting)
                .await
                .expect("retired request cancels lock wait promptly")
                .expect("retired host write task did not panic"),
        );
        assert_eq!(reply["err"]["code"], "conflict", "{op} {reply}");
        assert_eq!(reply["err"]["execution"], "not_executed", "{op} {reply}");
        drop(held);
        assert_lock_free(&sidecar);
        assert_eq!(
            std::fs::read(&global_path).expect("read global.yml after retire"),
            original,
            "{op}"
        );
        assert_eq!(daemon.boundary.current_commit_seq(), 0, "{op}");
        assert!(commits.lock().expect("commits lock").is_empty(), "{op}");

        // 2. Explicit request.cancel while waiting on competing sidecar lock.
        let cancel_signal = TestSignal::new();
        *host.lock_would_block.lock().expect("lock_would_block") = Some(Arc::clone(&cancel_signal));
        let (base, _channel) = joined_session();
        let mut requests = requests::bind(&base, &daemon).expect("bind invented owner");
        let held = fs_utils::mutation_lock(&sidecar)
            .await
            .expect("hold competing sidecar lock");
        let waiting = tokio::spawn(joined::Requests::accept(&mut requests, frame(op, args)));
        let contended = tokio::time::timeout(Duration::from_secs(2), cancel_signal.wait())
            .await
            .expect("cancelled host write reached WouldBlock");
        assert_eq!(contended, sidecar, "{op}");
        assert!(!waiting.is_finished(), "{op} waits on competing lock");
        let cancel_reply = terminal(
            joined::Requests::accept(
                &mut requests,
                decoded(r#"{"id":2,"req":{"op":"request.cancel","args":{"id":1}}}"#),
            )
            .await,
        );
        assert!(cancel_reply.get("err").is_none(), "{op} {cancel_reply}");
        let reply = terminal(
            tokio::time::timeout(Duration::from_secs(2), waiting)
                .await
                .expect("cancelled request exits lock wait promptly")
                .expect("cancelled host write task did not panic"),
        );
        assert_eq!(reply["err"]["code"], "conflict", "{op} {reply}");
        assert_eq!(reply["err"]["execution"], "not_executed", "{op} {reply}");
        drop(held);
        assert_lock_free(&sidecar);
        assert_eq!(
            std::fs::read(&global_path).expect("read global.yml after cancel"),
            original,
            "{op}"
        );
        assert_eq!(daemon.boundary.current_commit_seq(), 0, "{op}");
        assert!(commits.lock().expect("commits lock").is_empty(), "{op}");

        // 3. Stop (sealed SpawnWork + drain) while waiting on competing sidecar lock.
        let work = Arc::new(SpawnWork::default());
        let stop_dir = root.path().join("stop-case");
        std::fs::create_dir_all(&stop_dir).expect("create stop data root");
        let mut stop_host = with_scratch(&stop_dir);
        stop_host.global_config_file = Some(FileGlobalConfigStore::at(&global_path));
        stop_host.discovery_work = Some(Arc::clone(&work));
        let stop_signal = TestSignal::new();
        *stop_host.lock_would_block.lock().expect("lock_would_block") =
            Some(Arc::clone(&stop_signal));
        let stop_host = Arc::new(stop_host);
        let stop_daemon = daemon_over(project, owner_of(project), &stop_host);
        let stop_commits = Arc::new(Mutex::new(Vec::<CommitRecord>::new()));
        let captured = Arc::clone(&stop_commits);
        stop_daemon
            .boundary
            .set_publisher(Some(Arc::new(move |pubn| {
                if let Publication::Commit(record) = pubn {
                    captured.lock().expect("commits lock").push(record.clone());
                }
            })));
        let (stop_tx, drain) = watch::channel(false);
        let (base, _channel) = joined_session();
        let mut requests =
            requests::bind_for_drain_test(&base, &stop_daemon, drain).expect("bind drain test");
        let held = fs_utils::mutation_lock(&sidecar)
            .await
            .expect("hold competing sidecar lock");

        let waiting = tokio::spawn(joined::Requests::accept(&mut requests, frame(op, args)));
        let contended = tokio::time::timeout(Duration::from_secs(2), stop_signal.wait())
            .await
            .expect("stopped host write reached WouldBlock");
        assert_eq!(contended, sidecar, "{op}");
        assert!(!waiting.is_finished(), "{op} waits on competing lock");
        work.seal();
        stop_tx.send_replace(true);

        let reply = terminal(
            tokio::time::timeout(Duration::from_secs(2), waiting)
                .await
                .expect("stopped request exits lock wait promptly")
                .expect("stopped host write task did not panic"),
        );
        assert_eq!(reply["err"]["code"], "shutting_down", "{op} {reply}");
        assert_eq!(reply["err"]["execution"], "not_executed", "{op} {reply}");
        drop(held);
        assert_lock_free(&sidecar);
        assert_eq!(
            std::fs::read(&global_path).expect("read global.yml after stop"),
            original,
            "{op}"
        );
        assert_eq!(stop_daemon.boundary.current_commit_seq(), 0, "{op}");
        assert!(
            stop_commits.lock().expect("commits lock").is_empty(),
            "{op}"
        );

        // 4. Distinct post-staging under-lock Stop recheck: after contention and
        // lock acquisition, staging finishes and pauses at the pre-handoff
        // barrier while holding `global.yml.lock`; Stop arrives there and the
        // final under-lock check refuses before publication handoff.
        let late_dir = root.path().join("late-case");
        std::fs::create_dir_all(&late_dir).expect("create late data root");
        let mut late_host = with_scratch(&late_dir);
        late_host.global_config_file = Some(FileGlobalConfigStore::at(&global_path));
        let late_signal = TestSignal::new();
        let pre_handoff = TestBarrier::new();
        *late_host.lock_would_block.lock().expect("lock_would_block") =
            Some(Arc::clone(&late_signal));
        *late_host
            .pre_handoff_barrier
            .lock()
            .expect("pre_handoff_barrier") = Some(Arc::clone(&pre_handoff));
        let late_host = Arc::new(late_host);
        let late_daemon = daemon_over(project, owner_of(project), &late_host);
        let late_commits = Arc::new(Mutex::new(Vec::<CommitRecord>::new()));
        let captured = Arc::clone(&late_commits);
        late_daemon
            .boundary
            .set_publisher(Some(Arc::new(move |pubn| {
                if let Publication::Commit(record) = pubn {
                    captured.lock().expect("commits lock").push(record.clone());
                }
            })));
        let (base, _channel) = joined_session();
        let mut requests = requests::bind(&base, &late_daemon).expect("bind invented owner");
        let held = fs_utils::mutation_lock(&sidecar)
            .await
            .expect("hold competing sidecar lock");

        let waiting = tokio::spawn(joined::Requests::accept(&mut requests, frame(op, args)));
        let contended = tokio::time::timeout(Duration::from_secs(2), late_signal.wait())
            .await
            .expect("late-stop host write reached WouldBlock");
        assert_eq!(contended, sidecar, "{op}");
        drop(held);

        tokio::time::timeout(Duration::from_secs(2), pre_handoff.wait_arrived())
            .await
            .expect("host write reached post-staging pre-handoff barrier under lock");
        assert!(
            !waiting.is_finished(),
            "{op} paused under lock before handoff"
        );
        assert_lock_held(&sidecar);
        assert_eq!(
            std::fs::read(&global_path).expect("global.yml unchanged before handoff"),
            original,
            "{op}"
        );
        late_host.sealed_staging.store(true, Ordering::SeqCst);
        pre_handoff.release();

        let reply = terminal(
            tokio::time::timeout(Duration::from_secs(2), waiting)
                .await
                .expect("under-lock stop recheck refuses before write")
                .expect("late-stop host write task did not panic"),
        );
        assert_eq!(reply["err"]["code"], "shutting_down", "{op} {reply}");
        assert_eq!(reply["err"]["execution"], "not_executed", "{op} {reply}");
        assert_lock_free(&sidecar);
        assert_eq!(
            std::fs::read(&global_path).expect("read global.yml after under-lock stop"),
            original,
            "{op}"
        );
        assert_eq!(late_daemon.boundary.current_commit_seq(), 0, "{op}");
        assert!(
            late_commits.lock().expect("commits lock").is_empty(),
            "{op}"
        );

        // 5. Dropping the caller future after real lock contention cancels
        // cleanly without writing after lock release.
        let drop_signal = TestSignal::new();
        *host.lock_would_block.lock().expect("lock_would_block") = Some(Arc::clone(&drop_signal));
        let held = fs_utils::mutation_lock(&sidecar)
            .await
            .expect("hold competing sidecar lock");
        let mut dropped = Box::pin(run_frame(project, &host, frame(op, args)));
        tokio::select! {
            _ = &mut dropped => panic!("{op} completed while competing lock was held"),
            contended = tokio::time::timeout(Duration::from_secs(2), drop_signal.wait()) => {
                assert_eq!(
                    contended.expect("dropped host write reached WouldBlock"),
                    sidecar,
                    "{op}"
                );
            }
        }
        drop(dropped);
        drop(held);
        assert_lock_free(&sidecar);
        assert_eq!(
            std::fs::read(&global_path).expect("read global.yml after caller drop"),
            original,
            "{op}"
        );

        // 6. Held under-lock preparation (reread + merge) interrupted by
        // cancellation without releasing the preparation barrier: target
        // unchanged, zero hints, and sidecar lock immediately free.
        let prep_dir = root.path().join("prep-cancel-case");
        std::fs::create_dir_all(&prep_dir).expect("create prep-cancel data root");
        let mut prep_host = with_scratch(&prep_dir);
        prep_host.global_config_file = Some(FileGlobalConfigStore::at(&global_path));
        let prep_barrier = TestBarrier::new();
        *prep_host.prepare_barrier.lock().expect("prepare_barrier") =
            Some(Arc::clone(&prep_barrier));
        let prep_host = Arc::new(prep_host);
        let prep_daemon = daemon_over(project, owner_of(project), &prep_host);
        let prep_commits = Arc::new(Mutex::new(Vec::<CommitRecord>::new()));
        let captured = Arc::clone(&prep_commits);
        prep_daemon
            .boundary
            .set_publisher(Some(Arc::new(move |pubn| {
                if let Publication::Commit(record) = pubn {
                    captured.lock().expect("commits lock").push(record.clone());
                }
            })));
        let (base, _channel) = joined_session();
        let mut requests = requests::bind(&base, &prep_daemon).expect("bind invented owner");
        let waiting = tokio::spawn(joined::Requests::accept(&mut requests, frame(op, args)));
        tokio::time::timeout(Duration::from_secs(2), prep_barrier.wait_arrived())
            .await
            .expect("host write reached under-lock preparation barrier");
        assert!(!waiting.is_finished(), "{op} held during preparation");
        assert_lock_held(&sidecar);

        let cancel_reply = terminal(
            joined::Requests::accept(
                &mut requests,
                decoded(r#"{"id":2,"req":{"op":"request.cancel","args":{"id":1}}}"#),
            )
            .await,
        );
        assert!(cancel_reply.get("err").is_none(), "{op} {cancel_reply}");
        let reply = terminal(
            tokio::time::timeout(Duration::from_secs(2), waiting)
                .await
                .expect("held preparation cancels promptly without barrier release")
                .expect("held preparation task did not panic"),
        );
        assert_eq!(reply["err"]["code"], "conflict", "{op} {reply}");
        assert_eq!(reply["err"]["execution"], "not_executed", "{op} {reply}");
        assert_lock_free(&sidecar);
        assert_eq!(
            std::fs::read(&global_path).expect("read global.yml after prep cancel"),
            original,
            "{op}"
        );
        assert_eq!(prep_daemon.boundary.current_commit_seq(), 0, "{op}");
        assert!(
            prep_commits.lock().expect("commits lock").is_empty(),
            "{op}"
        );

        // 7. Held under-lock preparation interrupted by Stop without releasing
        // the preparation barrier: target unchanged, zero hints, lock free.
        let prep_stop_dir = root.path().join("prep-stop-case");
        std::fs::create_dir_all(&prep_stop_dir).expect("create prep-stop data root");
        let prep_work = Arc::new(SpawnWork::default());
        let mut prep_stop_host = with_scratch(&prep_stop_dir);
        prep_stop_host.global_config_file = Some(FileGlobalConfigStore::at(&global_path));
        prep_stop_host.discovery_work = Some(Arc::clone(&prep_work));
        let prep_stop_barrier = TestBarrier::new();
        *prep_stop_host
            .prepare_barrier
            .lock()
            .expect("prepare_barrier") = Some(Arc::clone(&prep_stop_barrier));
        let prep_stop_host = Arc::new(prep_stop_host);
        let prep_stop_daemon = daemon_over(project, owner_of(project), &prep_stop_host);
        let prep_stop_commits = Arc::new(Mutex::new(Vec::<CommitRecord>::new()));
        let captured = Arc::clone(&prep_stop_commits);
        prep_stop_daemon
            .boundary
            .set_publisher(Some(Arc::new(move |pubn| {
                if let Publication::Commit(record) = pubn {
                    captured.lock().expect("commits lock").push(record.clone());
                }
            })));
        let (prep_stop_tx, prep_drain) = watch::channel(false);
        let (base, _channel) = joined_session();
        let mut requests = requests::bind_for_drain_test(&base, &prep_stop_daemon, prep_drain)
            .expect("bind prep stop drain test");
        let waiting = tokio::spawn(joined::Requests::accept(&mut requests, frame(op, args)));
        tokio::time::timeout(Duration::from_secs(2), prep_stop_barrier.wait_arrived())
            .await
            .expect("host write reached under-lock preparation barrier for Stop");
        assert!(!waiting.is_finished(), "{op} held during preparation");
        assert_lock_held(&sidecar);

        prep_work.seal();
        prep_stop_tx.send_replace(true);
        let reply = terminal(
            tokio::time::timeout(Duration::from_secs(2), waiting)
                .await
                .expect("held preparation stops promptly without barrier release")
                .expect("held preparation stop task did not panic"),
        );
        assert_eq!(reply["err"]["code"], "shutting_down", "{op} {reply}");
        assert_eq!(reply["err"]["execution"], "not_executed", "{op} {reply}");
        assert_lock_free(&sidecar);
        assert_eq!(
            std::fs::read(&global_path).expect("read global.yml after prep stop"),
            original,
            "{op}"
        );
        assert_eq!(prep_stop_daemon.boundary.current_commit_seq(), 0, "{op}");
        assert!(
            prep_stop_commits.lock().expect("commits lock").is_empty(),
            "{op}"
        );
    }
}

#[tokio::test]
async fn host_writes_report_not_executed_on_cancel_stop_or_prewrite_errors_and_unknown_on_write_failure()
 {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let (host, global_path) = fixture_with_global(root.path());

    // Pre-cancelled call runs nothing and leaves no file or commit.
    let cancelled = change_error(
        run_frame_with_cancellation(
            project,
            &host,
            frame("config.global.set", r#"{"key":"palette","value":"ocean"}"#),
            true,
        )
        .await
        .expect("change returns reply envelope"),
    );
    assert_eq!(cancelled.code, ErrorCode::Conflict);
    assert_eq!(cancelled.execution, Execution::NotExecuted);
    assert!(!global_path.exists());

    // Stopping runtime refuses before touching host store or files.
    let mut stopping = Refusing::default();
    stopping.global_config_file = Some(FileGlobalConfigStore::at(&global_path));
    let stopped = change_error(
        run_frame(
            project,
            &stopping,
            frame("ui.preferences.patch", r#"{"palette":"ocean"}"#),
        )
        .await
        .expect("change returns reply envelope"),
    );
    assert_eq!(stopped.code, ErrorCode::ShuttingDown);
    assert_eq!(stopped.execution, Execution::NotExecuted);
    assert_eq!(stopping.calls(), ["open_staging"]);
    assert!(!global_path.exists());

    // Pre-write validation failure -> InvalidArguments + NotExecuted + no commit hint.
    let (invalid_reply, invalid_commits) = run_frame_observed(
        project,
        &host,
        frame("config.global.set", r#"{"key":"unknown","value":"ocean"}"#),
    )
    .await;
    let invalid = change_error(invalid_reply.expect("change returns reply envelope"));
    assert_eq!(invalid.code, ErrorCode::InvalidArguments);
    assert_eq!(invalid.execution, Execution::NotExecuted);
    assert!(invalid_commits.is_empty());
    assert!(!global_path.exists());

    // Write failure (destination occupied by a directory) -> General + Unknown + commit hint.
    std::fs::create_dir_all(&global_path).expect("occupy global.yml with a directory");
    let (write_fail_reply, write_fail_commits) = run_frame_observed(
        project,
        &host,
        frame("ui.preferences.patch", r#"{"palette":"ocean"}"#),
    )
    .await;
    let failed = change_error(write_fail_reply.expect("change returns reply envelope"));
    assert_eq!(failed.code, ErrorCode::General);
    assert_eq!(failed.execution, Execution::Unknown);
    assert_config_commit(&write_fail_commits);
}

#[tokio::test]
async fn host_write_owned_task_outlives_dropped_caller_and_reports_unknown_when_lost() {
    let root = tempfile::tempdir().expect("an invented project");
    let global_path = root.path().join("host/global.yml");
    let store = FileGlobalConfigStore::at(&global_path);
    let (_key, edit) = host_settings::prepare_global_set(
        &store,
        serde_json::from_value(json!({"key": "palette", "value": "ocean"}))
            .expect("valid set args"),
    )
    .await
    .expect("prepare global set");
    let (path, sidecar) = host_settings::prepare_lock_path(&store)
        .await
        .expect("prepare lock path");
    let lock = fs_utils::mutation_lock(&sidecar)
        .await
        .expect("acquire sidecar lock");
    let locked = host_settings::stage_under_lock(path, lock, edit, None)
        .await
        .expect("stage under lock");

    // Once handed off to publication under the lock, dropping the caller
    // carries the atomic replacement to completion.
    let mut publishing = Box::pin(locked.publish());
    let pending =
        std::future::poll_fn(|cx| Poll::Ready(publishing.as_mut().poll(cx).is_pending())).await;
    assert!(pending, "owned publication task has been spawned");
    assert!(!global_path.exists());
    drop(publishing);

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if global_path.is_file()
                && store
                    .read()
                    .await
                    .is_ok_and(|cfg| cfg.tui.palette == orch_domain::TuiPaletteName::Ocean)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("owned publication task finishes settling after caller drop");

    // A lost (panicking) owned task reports Execution::Unknown and advances the boundary.
    let records = Arc::new(Mutex::new(Vec::<CommitRecord>::new()));
    let captured = Arc::clone(&records);
    let boundary = Arc::new(OperationBoundary::new());
    boundary.set_publisher(Some(Arc::new(move |publication| {
        if let Publication::Commit(record) = publication {
            captured.lock().expect("records lock").push(record.clone());
        }
    })));
    let cancelled = std::sync::atomic::AtomicBool::new(false);
    let settled = controls::with_write_hints(&boundary, async {
        controls::settle_external_with_hint("config.global.set", &cancelled, async {
            let lose = true;
            run_owned_task(async move {
                if lose {
                    panic!("simulated lost host settings task");
                }
                Ok(())
            })
            .await?;
            Ok(Executed::Applied("null".into()))
        })
        .await
    })
    .await;
    let error = settled.value.expect_err("lost task fails");
    assert_eq!(error.code, ErrorCode::General);
    assert_eq!(error.execution, Execution::Unknown);
    assert_eq!(error.message.as_str(), "host settings write task failed");
    let commits = records.lock().expect("records lock");
    assert_config_commit(&commits);
    let request: RequestFrame3 = frame("config.global.set", r#"{"key":"palette","value":"ocean"}"#);
    let wire: Value =
        serde_json::from_slice(&change_reply(&request, Err(error), settled.commit_seq))
            .expect("wire error encodes");
    assert_eq!(wire["err"]["code"], "general", "{wire}");
    assert_eq!(wire["err"]["execution"], "unknown", "{wire}");
}
