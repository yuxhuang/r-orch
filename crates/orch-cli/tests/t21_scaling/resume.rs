//! Cold resume, and no pointer while completion is persistently refused.
//!
//! The importer is stopped at its real final transaction with the technique the
//! full-family suite uses: a trigger on the destination refuses deletion of the
//! unfinished-import marker, so every group is committed and nothing else is.
use crate::fixture::{self, BASE_PAIRS, Measured, Project, Shape};
use crate::linearity::{self, Verdict};
use std::fs;

const HELD_DETAIL: &str = "completion transaction did not confirm success; retry with --resume";

/// Initialise the destination as the importer would, then forbid completion.
fn hold_completion(project: &Project) {
    let destination = project
        .data()
        .join(orch_infra::data_dir::paths::default_name(&project.source()).unwrap());
    std::thread::spawn(move || {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            use orch_infra::data_dir::{DataDir, Holder, LockKind};
            use orch_infra::sqlite::{SqliteStorage, StorageOptions};
            use std::os::unix::fs::PermissionsExt;
            let data_home = destination.parent().unwrap();
            fs::create_dir_all(data_home).unwrap();
            fs::set_permissions(data_home, fs::Permissions::from_mode(0o700)).unwrap();
            let data = std::sync::Arc::new(
                DataDir::acquire(
                    &destination,
                    &Holder {
                        kind: LockKind::Import,
                        pid: std::process::id(),
                        started_at: "synthetic".into(),
                        binary_version: "test".into(),
                        executable: "t21 scaling fixture".into(),
                    },
                )
                .unwrap(),
            );
            SqliteStorage::open(data, StorageOptions::default())
                .unwrap()
                .close()
                .await
                .unwrap();
        });
    })
    .join()
    .unwrap();
    fixture::sql_write(
        project,
        "CREATE TRIGGER hold_import_completion BEFORE DELETE ON daemon_config \
         WHEN OLD.key LIKE 'import:%' BEGIN \
         SELECT RAISE(ABORT,'synthetic completion interruption'); END",
    );
}

fn release_completion(project: &Project) {
    fixture::sql_write(project, "DROP TRIGGER hold_import_completion");
}

fn committed_state_rows(project: &Project) -> u64 {
    fixture::sql(
        project,
        "SELECT count(*) FROM import_manifest WHERE entity IN ('state_task','state_run','state_agent')",
    )[0][0]
        .as_u64()
        .unwrap()
}

fn interrupted(guard: &std::sync::MutexGuard<'static, ()>) -> (Project, Measured) {
    let project = fixture::project(Shape::StoppedRuns, BASE_PAIRS);
    hold_completion(&project);
    // The destination exists already, so the first real attempt is a resume.
    let held = fixture::import(&project, guard, &["--resume"]);
    assert_eq!((held.exit, held.unfinished), (1, true), "{}", held.detail);
    assert_eq!(
        held.detail, HELD_DETAIL,
        "fixture must reach the final transaction"
    );
    (project, held)
}

#[test]
fn resume_of_an_interrupted_import_revalidates_every_committed_row_cold() {
    let guard = fixture::exclusive();
    let (project, _held) = interrupted(&guard);
    let committed = committed_state_rows(&project);
    assert!(
        committed >= BASE_PAIRS as u64,
        "fixture committed {committed} rows"
    );
    release_completion(&project);
    let resumed = fixture::import(&project, &guard, &["--resume"]);
    assert_eq!(
        (resumed.exit, resumed.unfinished),
        (0, false),
        "{}",
        resumed.detail
    );
    eprintln!(
        "T21-EVIDENCE resume committed={committed} work={:?} elapsed_ms={}",
        resumed.work,
        resumed.elapsed.as_millis()
    );
    assert!(
        resumed.work.cold >= 1,
        "a resume is a new invocation and must observe the destination cold"
    );
    assert!(
        resumed.work.prefix_rows >= committed,
        "resume visited {} committed rows, fewer than the {committed} it must recheck from scratch",
        resumed.work.prefix_rows
    );
    assert_eq!(
        linearity::judge(&[(BASE_PAIRS, resumed.work.growing())]),
        Verdict::Linear,
        "resume work {:?}",
        resumed.work
    );
    assert!(
        linearity::cold_ok(&[(BASE_PAIRS, resumed.work.cold)]),
        "{:?}",
        resumed.work
    );
    assert!(project.pointer().exists());
}

#[test]
fn a_persistently_refused_completion_never_writes_the_project_pointer() {
    let guard = fixture::exclusive();
    let (project, _held) = interrupted(&guard);
    let before = committed_state_rows(&project);
    for attempt in 1..=2 {
        let again = fixture::import(&project, &guard, &["--resume"]);
        assert_eq!(
            (again.exit, again.unfinished),
            (1, true),
            "resume {attempt} must stay unfinished: {}",
            again.detail
        );
        assert_eq!(again.detail, HELD_DETAIL, "resume {attempt}");
        assert!(
            !project.pointer().exists(),
            "pointer published after refused completion {attempt}"
        );
        assert_eq!(
            committed_state_rows(&project),
            before,
            "prefix must stay durable"
        );
    }
    assert_eq!(
        fixture::sql(
            &project,
            "SELECT count(*) FROM daemon_config WHERE key LIKE 'import-complete:%'"
        ),
        serde_json::json!([[0]]),
        "no completion marker while completion is refused"
    );
    release_completion(&project);
    let done = fixture::import(&project, &guard, &["--resume"]);
    assert_eq!((done.exit, done.unfinished), (0, false), "{}", done.detail);
    assert!(
        project.pointer().exists(),
        "the pointer appears only after a verified completion"
    );
}

#[test]
fn persistent_damage_to_a_committed_row_blocks_completion_and_the_pointer() {
    let guard = fixture::exclusive();
    let (project, _held) = interrupted(&guard);
    release_completion(&project);
    // Persistent damage between invocations: a committed Task payload changes.
    fixture::sql_write(
        &project,
        "UPDATE tasks SET description='tampered after commit' \
         WHERE id=(SELECT min(id) FROM tasks)",
    );
    for attempt in 1..=2 {
        let resumed = fixture::import(&project, &guard, &["--resume"]);
        eprintln!(
            "T21-EVIDENCE damage attempt={attempt} detail={:?}",
            resumed.detail
        );
        assert_eq!(
            (resumed.exit, resumed.unfinished),
            (1, true),
            "attempt {attempt} must refuse damaged destination: {}",
            resumed.detail
        );
        assert!(
            !project.pointer().exists(),
            "pointer published over damage, attempt {attempt}"
        );
    }
    assert_eq!(
        fixture::sql(
            &project,
            "SELECT count(*) FROM daemon_config WHERE key LIKE 'import-complete:%'"
        ),
        serde_json::json!([[0]])
    );
}
