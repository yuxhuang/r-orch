//! Pin only the mixed live/legacy boundaries. The compiler and doctests prove
//! exclusion of the private helpers and public scheduler surface respectively.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    process::Command,
};

const RETRY: &str = r#"
        #[cfg(test)]
        if !self.is_daemon_mode() {
            self.process_retry_queue(state).await?;
        }
"#;
const SCHEDULE: &str = r#"
    pub(super) async fn schedule_dispatch_after_run(&self, task_id: &str) {
        #[cfg(test)]
        {
            let was_single = self.inner.single_task_runs.lock().await.remove(task_id);
            if !was_single {
                self.schedule_immediate_dispatch(0);
            }
        }
        #[cfg(not(test))]
        let _ = task_id;
    }
"#;
const SUCCESS: &str = r#"
    pub(super) async fn handle_run_success(
        &self,
        task_id: &str,
        run_id: &str,
        agent_id: &str,
        tokens: Option<TokenUsage>,
        result_text: Option<String>,
        files_changed: Vec<String>,
    ) -> Result<()> {
        #[cfg(test)]
        if !self.is_daemon_mode() {
            let mut slot = self.inner.state.lock().await;
            let Some(state) = slot.as_mut() else {
                return Ok(());
            };
            return self.handle_run_success_locked(
                state,
                task_id,
                run_id,
                agent_id,
                tokens,
                result_text,
                files_changed,
            )
            .await;
        }
        self.daemon_handle_success(
            task_id,
            run_id,
            agent_id,
            tokens,
            result_text,
            files_changed,
        )
        .await
    }
"#;
const MAILBOX: &str = r#"
                    #[cfg(test)]
                    (Some(messages), MailboxMode::Drain) => Ok(messages
                        .drain_mailbox(&agent.id, &task_id)
                        .await
                        .unwrap_or_default()),
"#;

// The peer native-transport integration test scopes this Linux-only API to one
// dispatch future. The crate-graph guard permits the feature on the peer dev
// edge only. The handshake parks that fixture's claim after commit and before
// Submit, so it can observe transport shutdown after the waiting caller drops.
const PEER_BARRIER_EXPORT: &[&str] = &[r#"
#[cfg(all(target_os = "linux", feature = "r39-test-barrier"))]
#[doc(hidden)]
pub use runtime::R39ClaimBarrier;
"#];

const PEER_BARRIER_RUNTIME: &[&str] = &[
    r#"
#[cfg(feature = "r39-test-barrier")]
tokio::task_local! {
    static R39_CLAIM: std::cell::Cell<Option<R39ClaimBarrier>>;
}
"#,
    r#"
#[cfg(feature = "r39-test-barrier")]
pub struct R39ClaimBarrier {
"#,
    r#"
#[cfg(feature = "r39-test-barrier")]
impl R39ClaimBarrier {
"#,
    r#"
#[cfg(feature = "r39-test-barrier")]
async fn park_r39_claim(
"#,
    r#"
        #[cfg(feature = "r39-test-barrier")]
        let barrier = R39_CLAIM.try_with(std::cell::Cell::take).ok().flatten();
"#,
    r#"
                #[cfg(feature = "r39-test-barrier")]
                let barrier = barrier.map(|barrier| {
                    barrier
                        .admitted
                        .send(())
                        .expect("R39 fixture awaits admission");
                    (barrier.caller_lost, barrier.committed, barrier.release)
                });
"#,
    r#"
                #[cfg(feature = "r39-test-barrier")]
                if let Some((caller_lost, committed, release)) = barrier {
                    park_r39_claim(
                        caller_lost,
                        committed,
                        release,
                        &created.lease,
                        &request.exec_key,
                    )
                    .await;
                }
"#,
];

// The three holds of #1591 for the joined daemon's tests (E925, E926): before
// the merge warning, before merge Git and before the cancel gate. Every
// attribute that builds them is pinned. The crate-graph guard permits the
// feature on the daemon dev edge only.
const JOINED_CUTS_FACADE: &[&str] = &[
    r#"
#[cfg(feature = "joined-cut-barrier")]
type JoinedCut = (
"#,
    r#"
    #[cfg(feature = "joined-cut-barrier")]
    #[doc(hidden)]
    pub fn arm_joined_cuts(
"#,
];
const JOINED_CUTS_LIFECYCLE: &[&str] = &[r#"
    #[cfg(feature = "joined-cut-barrier")]
    pub(crate) fn arm_joined_cuts(
"#];
const JOINED_CUTS_COMPLETION: &[&str] = &[
    r#"
        #[cfg(feature = "joined-cut-barrier")]
        control.hold_before_merge_warning().await;
"#,
    r#"
        #[cfg(feature = "joined-cut-barrier")]
        control.hold_before_merge_git().await;
"#,
];
const JOINED_CUTS_COORDINATOR: &[&str] = &[
    r#"
#[cfg(feature = "joined-cut-barrier")]
pub(super) type JoinedCut = (oneshot::Sender<()>, oneshot::Receiver<()>);
"#,
    r#"
#[cfg(feature = "joined-cut-barrier")]
#[derive(Default)]
struct JoinedCuts {
"#,
    r#"
#[cfg(feature = "joined-cut-barrier")]
async fn hold_at(cut: &std::sync::Mutex<Option<JoinedCut>>) {
"#,
    r#"
    #[cfg(feature = "joined-cut-barrier")]
    joined_cuts: std::sync::OnceLock<Arc<JoinedCuts>>,
"#,
    r#"
#[cfg(feature = "joined-cut-barrier")]
impl Control {
"#,
    r#"
            #[cfg(feature = "joined-cut-barrier")]
            joined_cuts: Default::default(),
"#,
    r#"
    #[cfg(feature = "joined-cut-barrier")]
    joined_cuts: Arc<JoinedCuts>,
"#,
    r#"
        #[cfg(feature = "joined-cut-barrier")]
        if cancel.is_some() {
"#,
    r#"
    #[cfg(feature = "joined-cut-barrier")]
    pub(super) fn arm_joined_cuts(
"#,
    r#"
                #[cfg(feature = "joined-cut-barrier")]
                let _ = control.joined_cuts.set(continuations.joined_cuts.clone());
"#,
];

fn compact(text: &str) -> String {
    text.split_whitespace().collect()
}

// Four fixed sites, not a Rust item parser. Missing/renamed anchors are errors;
// the exact function body prevents an extra unconditional scheduling call.
fn fixed_method<'a>(source: &'a str, signature: &str) -> Result<&'a str, String> {
    if source.matches(signature).count() != 1 {
        return Err(format!("missing or repeated boundary: {signature}"));
    }
    let start = source.find(signature).unwrap();
    let end = source[start..]
        .find("\n    }\n")
        .ok_or_else(|| format!("missing boundary end: {signature}"))?;
    Ok(&source[start..start + end + "\n    }".len()])
}

fn retry_boundary(source: &str) -> Result<(), String> {
    let reconcile = fixed_method(source, "pub(super) async fn reconcile(")?;
    if reconcile.matches("process_retry_queue").count() != 1
        || !compact(reconcile).contains(&compact(RETRY))
    {
        return Err("reconcile retry boundary must be test-only".into());
    }
    Ok(())
}

fn method_boundary(source: &str, name: &str, expected: &str) -> Result<(), String> {
    let signature = format!("pub(super) async fn {name}(");
    if compact(fixed_method(source, &signature)?) != compact(expected) {
        return Err(format!("{name} boundary changed"));
    }
    Ok(())
}

fn mailbox_boundary(source: &str) -> Result<(), String> {
    let source = compact(source);
    let arm = source
        .split_once("match(self.deps().message_service.as_ref(),mailbox){")
        .and_then(|(_, arms)| arms.split_once("(Some(messages),MailboxMode::Snapshot)"))
        .map(|(drain, _)| drain)
        .ok_or("missing mailbox preparation boundary")?;
    if arm != compact(MAILBOX) || !source.contains("enumMailboxMode{#[cfg(test)]Drain,Snapshot,}") {
        return Err("MailboxMode::Drain variant and arm must be test-only".into());
    }
    Ok(())
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn rust_files(dir: &Path, files: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            rust_files(&path, files);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            files.push(path);
        }
    }
}

fn feature_gates(source: &str, reviewed: &[&str]) -> Result<(), String> {
    let mut remaining = format!("\n{source}\n");
    for site in reviewed {
        if remaining.matches(site).count() != 1 {
            return Err(format!(
                "missing, changed, or repeated reviewed gate:{site}"
            ));
        }
        remaining = remaining.replacen(site, "\n", 1);
    }
    if compact(&remaining).contains("feature=") {
        return Err("unreviewed feature gate".into());
    }
    Ok(())
}

fn only_barrier_feature(features: &serde_json::Value) -> bool {
    *features == serde_json::json!({ "r39-test-barrier": [], "joined-cut-barrier": [] })
}

fn unused_allow_count(source: &str) -> usize {
    let source = compact(source);
    ["allow", "expect"]
        .into_iter()
        .map(|kind| {
            source
                .split(&format!("{kind}("))
                .skip(1)
                .filter(|attribute| {
                    attribute.split(')').next().unwrap().split(',').any(|lint| {
                        lint == "dead_code" || lint.starts_with("unused") || lint == "warnings"
                    })
                })
                .count()
        })
        .sum()
}

#[test]
fn mixed_boundaries_exclude_legacy_scheduling() {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/orchestrator");
    retry_boundary(&read(&src.join("tick.rs"))).unwrap();
    let collect = read(&src.join("collect.rs"));
    method_boundary(&collect, "schedule_dispatch_after_run", SCHEDULE).unwrap();
    method_boundary(&collect, "handle_run_success", SUCCESS).unwrap();
    mailbox_boundary(&read(&src.join("dispatch.rs"))).unwrap();
}

#[test]
fn boundary_checks_reject_missing_misplaced_and_unconditional_gates() {
    let retry = format!("pub(super) async fn reconcile() {{\n{RETRY}\n    }}\n");
    retry_boundary(&retry).unwrap();
    assert!(retry_boundary(&retry.replace("#[cfg(test)]", "")).is_err());
    assert!(
        retry_boundary(&retry.replace(
            "#[cfg(test)]",
            "let unrelated = (); #[cfg(test)] let other = ();"
        ))
        .is_err()
    );
    assert!(
        retry_boundary(&retry.replace(
            "if !self.is_daemon_mode()",
            "self.process_retry_queue(state).await?; if !self.is_daemon_mode()"
        ))
        .is_err()
    );
    for (name, fixture) in [
        ("schedule_dispatch_after_run", SCHEDULE),
        ("handle_run_success", SUCCESS),
    ] {
        method_boundary(fixture, name, fixture).unwrap();
        assert!(method_boundary(&fixture.replace("#[cfg(test)]", ""), name, fixture).is_err());
        assert!(
            method_boundary(
                &fixture.replace("#[cfg(test)]", "#[cfg(test)] let unrelated = ();"),
                name,
                fixture
            )
            .is_err()
        );
        assert!(
            method_boundary(
                &fixture.replace(
                    "#[cfg(test)]",
                    "self.schedule_immediate_dispatch(0); #[cfg(test)]"
                ),
                name,
                fixture
            )
            .is_err()
        );
        assert!(method_boundary(&fixture.replace(name, "renamed"), name, fixture).is_err());
    }
    let mailbox = format!(
        "enum MailboxMode {{ #[cfg(test)] Drain, Snapshot, }} match (self.deps().message_service.as_ref(), mailbox) {{ {MAILBOX} (Some(messages), MailboxMode::Snapshot) => {{}} }}"
    );
    mailbox_boundary(&mailbox).unwrap();
    assert!(mailbox_boundary(&mailbox.replacen("#[cfg(test)]", "", 1)).is_err());
    assert!(
        mailbox_boundary(&mailbox.replace(MAILBOX, &MAILBOX.replace("#[cfg(test)]", ""))).is_err()
    );
    assert!(
        mailbox_boundary(&mailbox.replace(MAILBOX, &format!("unconditional_call(); {MAILBOX}")))
            .is_err()
    );
    assert!(mailbox_boundary(&mailbox.replace("#[cfg(test)]", "")).is_err());
    assert!(
        mailbox_boundary(&mailbox.replace("#[cfg(test)] Drain", "Drain, #[cfg(test)] Other"))
            .is_err()
    );
    assert!(
        mailbox_boundary(&mailbox.replace("MailboxMode::Drain", "MailboxMode::Renamed")).is_err()
    );
}

#[test]
fn normal_library_has_no_feature_escape_or_unused_allowance() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    // Ask Cargo for the closed feature set, including defaults and forwarding.
    let output = Command::new(env!("CARGO"))
        .current_dir(root)
        .args(["metadata", "--format-version=1", "--no-deps", "--frozen"])
        .output()
        .expect("read Cargo feature declarations");
    assert!(
        output.status.success(),
        "cargo metadata: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let metadata: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let engine = metadata["packages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|package| package["name"] == "orch-engine")
        .expect("orch-engine package");
    assert!(
        only_barrier_feature(&engine["features"]),
        "unreviewed orch-engine feature declaration: {}",
        engine["features"]
    );

    let src = root.join("src");
    let mut files = Vec::new();
    rust_files(&src, &mut files);
    assert!(files.len() > 50, "empty or incomplete source scan");
    let mut reviewed_by_path = BTreeMap::from([
        (Path::new("peer_facade.rs"), PEER_BARRIER_EXPORT),
        (Path::new("peer_facade_runtime.rs"), PEER_BARRIER_RUNTIME),
        (Path::new("container/assembly.rs"), JOINED_CUTS_FACADE),
        (
            Path::new("orchestrator/lifecycle_v2/assembly.rs"),
            JOINED_CUTS_LIFECYCLE,
        ),
        (
            Path::new("orchestrator/lifecycle_v2/completion.rs"),
            JOINED_CUTS_COMPLETION,
        ),
        (
            Path::new("orchestrator/lifecycle_v2/coordinator.rs"),
            JOINED_CUTS_COORDINATOR,
        ),
    ]);
    for path in files {
        let relative = path.strip_prefix(&src).unwrap();
        let reviewed = reviewed_by_path.remove(relative).unwrap_or_default();
        feature_gates(&read(&path), reviewed)
            .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    }
    assert!(
        reviewed_by_path.is_empty(),
        "missing source for reviewed gates: {:?}",
        reviewed_by_path.keys().collect::<Vec<_>>()
    );
    // Pin per-file counts, so an allowance cannot move to hide another item.
    for file in [
        "orchestrator.rs",
        "lib.rs",
        "orchestrator/dispatch.rs",
        "orchestrator/tick.rs",
        "orchestrator/collect.rs",
        "orchestrator/recovery.rs",
    ] {
        assert_eq!(
            unused_allow_count(&read(&root.join("src").join(file))),
            0,
            "{file}"
        );
    }
}

#[test]
fn policy_checks_have_positive_controls() {
    assert!(feature_gates("#[cfg(test)] fn legacy() {}", &[]).is_ok());
    assert!(feature_gates(r#"#[cfg(feature = "legacy")] fn legacy() {}"#, &[]).is_err());
    assert!(feature_gates(PEER_BARRIER_EXPORT[0], PEER_BARRIER_EXPORT).is_ok());
    assert!(
        feature_gates(
            &format!(
                "{}#[cfg(feature = \"r39-test-barrier\")] fn legacy() {{}}",
                PEER_BARRIER_EXPORT[0]
            ),
            PEER_BARRIER_EXPORT
        )
        .is_err()
    );
    assert!(
        feature_gates(
            &PEER_BARRIER_EXPORT[0].replace("all(target_os = \"linux\", ", "all("),
            PEER_BARRIER_EXPORT
        )
        .is_err()
    );
    for reviewed in [
        JOINED_CUTS_FACADE,
        JOINED_CUTS_LIFECYCLE,
        JOINED_CUTS_COMPLETION,
        JOINED_CUTS_COORDINATOR,
    ] {
        let sites = reviewed.concat();
        assert!(feature_gates(&sites, reviewed).is_ok());
        // One gate more, and one reviewed gate fewer.
        let extra = format!("{sites}#[cfg(feature = \"joined-cut-barrier\")] fn legacy() {{}}");
        assert!(feature_gates(&extra, reviewed).is_err());
        assert!(feature_gates(&reviewed[1..].concat(), reviewed).is_err());
    }
    assert!(
        feature_gates(
            r#"#[cfg(feature = "joined-cut-barrier")] fn legacy() {}"#,
            &[]
        )
        .is_err()
    );
    assert!(only_barrier_feature(
        &serde_json::json!({ "r39-test-barrier": [], "joined-cut-barrier": [] })
    ));
    for unreviewed in [
        serde_json::json!({ "r39-test-barrier": [], "legacy": [] }),
        serde_json::json!({ "r39-test-barrier": [], "default": ["r39-test-barrier"] }),
        serde_json::json!({ "r39-test-barrier": ["orch-core/test-support"] }),
        serde_json::json!({ "r39-test-barrier": [], "joined-cut-barrier": [], "legacy": [] }),
        serde_json::json!({
            "r39-test-barrier": [], "joined-cut-barrier": [], "default": ["joined-cut-barrier"]
        }),
        serde_json::json!({
            "r39-test-barrier": [], "joined-cut-barrier": ["orch-core/test-support"]
        }),
        serde_json::json!({ "r39-test-barrier": ["joined-cut-barrier"], "joined-cut-barrier": [] }),
    ] {
        assert!(!only_barrier_feature(&unreviewed));
    }
    assert_eq!(unused_allow_count("#[cfg(test)] fn legacy() {}"), 0);
    for kind in ["allow", "expect"] {
        assert_eq!(
            unused_allow_count(&format!("#[{kind}(clippy::all, reason = \"fixture\")]")),
            0
        );
        for lint in ["dead_code", "unused", "unused_imports", "warnings"] {
            let attribute = format!("{kind}( {lint}, reason = \"fixture\" )");
            assert_eq!(
                unused_allow_count(&format!("#[{attribute}] fn legacy() {{}}")),
                1
            );
            assert_eq!(
                unused_allow_count(&format!(
                    "#[cfg_attr(not(test), {attribute})] fn legacy() {{}}"
                )),
                1
            );
        }
    }
}
