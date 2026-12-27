//! #1239: a confirmation reaches only the directory it was asked about. Each test
//! asks, as the CLI's first pass does, then changes what the source path names before
//! or during the confirmed pass.
use super::*;

const CHANGED: &str = "source project changed while awaiting confirmation";

/// One recorded local run whose process exists: this test's own.
fn live_source(root: &Path) -> PathBuf {
    let (source, state) = recoverable_source(root, 1);
    let text = std::fs::read_to_string(&state).unwrap();
    let live = text.replace("2147483647", &std::process::id().to_string());
    assert_ne!(live, text);
    std::fs::write(state, live).unwrap();
    source
}

/// The importer's two calls differ only in `confirm_preapproval`.
fn named(root: &Path, source: &Path, resume: bool, confirmed: bool) -> ImportRequest {
    ImportRequest {
        assume_stopped: vec!["run_0".into()],
        confirm_preapproval: confirmed,
        ..request(root, source, resume)
    }
}

/// The first pass: refused for the live run alone, with nothing made.
async fn ask(request: ImportRequest) -> Arc<AtomicBool> {
    let attempt = Arc::new(AtomicBool::new(false));
    let asked = import_offline(request, attempt.clone()).await;
    assert_eq!(
        (asked.exit_code, asked.detail.as_str()),
        (2, "source refused; no import batches admitted"),
        "{}",
        asked.report_json
    );
    let report: serde_json::Value = serde_json::from_str(&asked.report_json).unwrap();
    assert_eq!(report["confirmations"][0]["run_id"], "run_0", "{report}");
    attempt
}

async fn confirm(
    root: &Path,
    source: &Path,
    resume: bool,
    attempt: Arc<AtomicBool>,
) -> ImportOutcome {
    import_offline(named(root, source, resume, true), attempt).await
}

/// Move what `source` names to `aside`, then put `replacement` at `source`.
fn replace(source: &Path, aside: &Path, replacement: &Path) {
    std::fs::rename(source, aside).unwrap();
    std::fs::rename(replacement, source).unwrap();
}

/// A migrated, empty destination, so the confirmed pass has one to read.
async fn retain_destination(dest: &Path) {
    let holder = Holder {
        kind: LockKind::Import,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "orch import".into(),
    };
    let data = Arc::new(DataDir::acquire(dest, &holder).unwrap());
    let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
    storage.close().await.unwrap();
}

fn assert_refused(result: &ImportOutcome) {
    assert_eq!(
        (result.exit_code, result.imported, result.detail.as_str()),
        (2, 0, CHANGED)
    );
}

#[tokio::test]
async fn a_replaced_source_is_refused_with_nothing_written() {
    let _serial = SERIAL.lock().await;
    for linked in [false, true] {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path();
        let source = live_source(root);
        let other = live_source(&root.join("other"));
        let attempt = ask(named(root, &source, false, false)).await;

        let shown = root.join("shown");
        std::fs::rename(&source, &shown).unwrap();
        let replacement = if linked {
            std::os::unix::fs::symlink(&other, &source).unwrap();
            other.clone()
        } else {
            std::fs::rename(&other, &source).unwrap();
            source.clone()
        };
        let before = snapshot(&replacement);
        let refused = confirm(root, &source, false, attempt).await;
        assert_refused(&refused);
        assert!(!root.join("destination").exists(), "linked={linked}");
        assert!(!root.join("unused").exists(), "linked={linked}");
        assert_untouched(&snapshot(&replacement), &before, "replacement");

        // A fresh question about the original directory can still be answered.
        if linked {
            std::fs::remove_file(&source).unwrap();
        } else {
            std::fs::rename(&source, &other).unwrap();
        }
        std::fs::rename(&shown, &source).unwrap();
        let attempt = ask(named(root, &source, false, false)).await;
        let done = confirm(root, &source, false, attempt).await;
        assert_eq!(done.exit_code, 0, "{}", done.detail);
        assert!(done.imported > 0 && source.join(".orch-project").exists());
    }
}

#[tokio::test]
async fn a_replaced_source_is_refused_before_a_retained_destination_is_read() {
    let _serial = SERIAL.lock().await;
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path();
    let source = live_source(root);
    let other = live_source(&root.join("other"));
    let attempt = ask(named(root, &source, false, false)).await;
    let dest = root.join("destination");
    retain_destination(&dest).await;
    replace(&source, &root.join("shown"), &other);

    let reached = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = reached.clone();
    let _hook = staged(
        dest,
        Box::new(move |at, _| {
            seen.lock().unwrap().push(at.to_owned());
            Vec::new()
        }),
    );
    assert_refused(&confirm(root, &source, true, attempt).await);
    assert_eq!(*reached.lock().unwrap(), Vec::<String>::new());
}

/// The path is changed after the confirmed pass first looked at it, so only the check
/// on the directory it then opens can notice.
#[tokio::test]
async fn a_source_replaced_during_the_confirmed_pass_is_not_imported() {
    let _serial = SERIAL.lock().await;
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path();
    let source = live_source(root);
    let other = live_source(&root.join("other"));
    let attempt = ask(named(root, &source, false, false)).await;
    let dest = root.join("destination");
    retain_destination(&dest).await;

    let (from, aside) = (source.clone(), root.join("shown"));
    let _hook = staged(
        dest,
        Box::new(move |at, _| {
            if at == "replay" {
                replace(&from, &aside, &other);
            }
            Vec::new()
        }),
    );
    assert_refused(&confirm(root, &source, true, attempt).await);
    assert!(root.join("shown").is_dir(), "the source was replaced");
    assert!(!source.join(".orch-project").exists());
    assert!(!root.join("unused").exists());
}

/// A completed import only repairs its pointer, which is still a write into the source.
#[tokio::test]
async fn a_completed_import_publishes_no_pointer_into_a_replacement() {
    let _serial = SERIAL.lock().await;
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path();
    let source = live_source(root);
    let (other, _) = recoverable_source(&root.join("other"), 1);
    let attempt = ask(named(root, &source, false, false)).await;

    // The destination is completed from another directory at the same path, which
    // then lacks its pointer.
    let shown = root.join("shown");
    replace(&source, &shown, &other);
    let completed = run(request(root, &source, false)).await;
    assert_eq!(completed.exit_code, 0, "{}", completed.detail);
    std::fs::remove_file(source.join(".orch-project")).unwrap();
    replace(&source, &other, &shown);

    let (from, aside) = (source.clone(), shown.clone());
    let _hook = staged(
        root.join("destination"),
        Box::new(move |at, _| {
            if at == "replay" {
                replace(&from, &aside, &other);
            }
            Vec::new()
        }),
    );
    assert_refused(&confirm(root, &source, false, attempt).await);
    assert!(shown.is_dir(), "the source was replaced");
    assert!(!source.join(".orch-project").exists());
}

#[tokio::test]
async fn a_new_canonical_path_to_the_same_directory_is_refused() {
    let _serial = SERIAL.lock().await;
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path();
    let source = live_source(root);
    let alias = root.join("selected");
    std::os::unix::fs::symlink(&source, &alias).unwrap();
    let request = |confirmed| ImportRequest {
        data_dir: None,
        confirm_preapproval: confirmed,
        ..named(root, &alias, false, confirmed)
    };
    let attempt = ask(request(false)).await;

    let moved = root.join("moved");
    std::fs::rename(&source, &moved).unwrap();
    std::fs::remove_file(&alias).unwrap();
    std::os::unix::fs::symlink(&moved, &alias).unwrap();
    let before = snapshot(&moved);
    assert_refused(&import_offline(request(true), attempt).await);
    assert_untouched(&snapshot(&moved), &before, "moved source");
    assert!(!request(true).data_home.exists());
}

#[tokio::test]
async fn consent_through_an_alias_uses_the_canonical_default_destination() {
    let _serial = SERIAL.lock().await;
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path();
    let source = live_source(root);
    let alias = root.join("selected");
    std::os::unix::fs::symlink(&source, &alias).unwrap();
    let request = |confirmed| ImportRequest {
        data_dir: None,
        ..named(root, &alias, false, confirmed)
    };
    let home = request(false).data_home;
    let id = paths::default_name(&source).unwrap();
    let attempt = ask(request(false)).await;
    assert!(!home.exists());
    let done = import_offline(request(true), attempt).await;
    assert_eq!(done.exit_code, 0, "{}", done.detail);
    assert!(done.imported > 0);
    assert!(home.join(&id).join("orch.db").is_file());
    assert_eq!(
        paths::read_project_record(&home, &id).unwrap(),
        home.join(&id)
    );
    assert_eq!(
        std::fs::read_to_string(source.join(".orch-project"))
            .unwrap()
            .trim(),
        id
    );
}
