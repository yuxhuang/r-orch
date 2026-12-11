//! Completion commands use only the original run's retained workspace entry.
//! Missing capability means unexecuted, never a fabricated command failure.
use super::{
    coordinator::{Dependencies, Error},
    finish::collector::Collector,
};
use futures::StreamExt;
use orch_core::{
    adapter::{AgentEventKind, ExecuteParams},
    process::{EnvInheritance, HeldEntry},
    store::{Entity, Record, leases::Lease},
    workspace::LocalWorkspace,
};
use orch_domain::{ReviewCriterion, ReviewResult};
use std::{collections::BTreeMap, time::Duration};
use tokio_util::sync::CancellationToken;
type Result<T> = std::result::Result<T, Error>;
/// Count original bytes before the adapter's lossy line framing. Each pipe has
/// the existing maxBuffer bound; the shared flag survives decoder truncation.
struct BoundedOutput {
    reader: orch_core::process::ChildReader,
    bytes: usize,
    exceeded: std::sync::Arc<std::sync::atomic::AtomicBool>,
    cancel: CancellationToken,
}
impl tokio::io::AsyncRead for BoundedOutput {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buffer: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        use std::{sync::atomic::Ordering, task::Poll};
        let this = self.get_mut();
        if this.exceeded.load(Ordering::Acquire) {
            return Poll::Ready(Err(std::io::Error::other(
                "criterion output exceeded maxBuffer",
            )));
        }
        let before = buffer.filled().len();
        match std::pin::Pin::new(&mut this.reader).poll_read(cx, buffer) {
            Poll::Ready(Ok(())) => {
                this.bytes = this.bytes.saturating_add(buffer.filled().len() - before);
                if this.bytes > crate::review_runner::MAX_OUTPUT_BYTES {
                    this.exceeded.store(true, Ordering::Release);
                    this.cancel.cancel();
                    // AsyncRead errors must leave the caller's filled length unchanged.
                    buffer.set_filled(before);
                    Poll::Ready(Err(std::io::Error::other(
                        "criterion output exceeded maxBuffer",
                    )))
                } else {
                    Poll::Ready(Ok(()))
                }
            }
            other => other,
        }
    }
}
fn bound_output(
    child: &mut orch_core::process::SpawnedChild,
    cancel: &CancellationToken,
) -> std::sync::Arc<std::sync::atomic::AtomicBool> {
    let exceeded = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    for pipe in [&mut child.stdout, &mut child.stderr] {
        if let Some(reader) = pipe.take() {
            *pipe = Some(Box::new(BoundedOutput {
                reader,
                bytes: 0,
                exceeded: exceeded.clone(),
                cancel: cancel.clone(),
            }));
        }
    }
    exceeded
}

pub(super) struct Report {
    pub criteria: Vec<ReviewCriterion>,
    pub configured: bool,
    pub executed: bool,
    pub passed: bool,
    pub results: Vec<ReviewResult>,
    pub summary: String,
}
impl Report {
    pub(super) fn unexecuted(criteria: Vec<ReviewCriterion>, summary: &str) -> Self {
        Self {
            criteria,
            configured: true,
            executed: false,
            passed: false,
            results: vec![],
            summary: summary.into(),
        }
    }
    pub(super) fn none() -> Self {
        Self {
            criteria: vec![],
            configured: false,
            executed: false,
            passed: false,
            results: vec![],
            summary: String::new(),
        }
    }
}
fn entry(workspace: &LocalWorkspace) -> HeldEntry<'_> {
    match workspace {
        LocalWorkspace::TaskDirectory { directory, .. } => HeldEntry::Directory(directory),
        LocalWorkspace::SharedRoot { project_root } => HeldEntry::SharedRoot(project_root),
    }
}
fn display(workspace: &LocalWorkspace) -> String {
    match workspace {
        LocalWorkspace::TaskDirectory { display_path, .. } => display_path.clone(),
        LocalWorkspace::SharedRoot { project_root } => project_root.display().to_string(),
    }
}
pub(super) async fn run(
    deps: &Dependencies,
    run: &Record,
    lease: &Lease,
    workspace: Option<&LocalWorkspace>,
    token: CancellationToken,
    collector: &mut Collector,
    criteria: &[ReviewCriterion],
) -> Result<Report> {
    super::completion::authorized(deps, run, lease).await?;
    if criteria.is_empty() {
        return Ok(Report::none());
    }
    let Some(workspace) = workspace else {
        let mut report = Report {
            criteria: criteria.to_vec(),
            configured: true,
            executed: false,
            passed: false,
            results: vec![],
            summary: "Completion criteria not executed: original checked workspace unavailable."
                .into(),
        };
        collector.push(orch_domain::RunEvent{timestamp:deps.clock.now_iso(),event_type:orch_domain::RunEventType::Error,data:serde_json::json!({"stage":"completion_criteria","executed":false,"reason":"original_checked_workspace_unavailable"})})?;
        persist(deps, run, lease, &mut report).await?;
        return Ok(report);
    };
    let mut ordered = criteria.to_vec();
    ordered.sort_by_key(|criterion| match criterion {
        ReviewCriterion::Typecheck => 0,
        ReviewCriterion::Lint => 1,
        ReviewCriterion::TestPass => 2,
    });
    let expected_results = ordered.len();
    let mut results = Vec::new();
    for criterion in ordered {
        if token.is_cancelled() {
            break;
        }
        super::completion::authorized(deps, run, lease).await?;
        if token.is_cancelled() {
            break;
        }
        let command = match criterion {
            ReviewCriterion::Typecheck => "npx tsc --noEmit",
            ReviewCriterion::Lint => "npm run lint",
            ReviewCriterion::TestPass => "npm test",
        };
        let cancel = token.child_token();
        let params = ExecuteParams {
            prompt: String::new(),
            system_prompt: None,
            workspace: display(workspace).into(),
            env: BTreeMap::from([
                ("ORCH_TASK_ID".into(), lease.task.clone()),
                ("ORCH_AGENT_ID".into(), lease.agent.clone()),
            ]),
            inherit_env: EnvInheritance::Full,
            config: orch_domain::AgentConfig {
                command: Some(command.into()),
                ..Default::default()
            },
            cancel: cancel.clone(),
        };
        let prepared = deps
            .factory
            .start("shell", params, deps.admission.reserve().await)?
            .hold(entry(workspace))
            .await?;
        let (child, continuation) = prepared.into_parts()?;
        let identity = child.identity().clone();
        // This is a completion command, not another agent run. The current owner,
        // exact live lease/run and original directory authorize this single release.
        if let Err(primary) = super::completion::authorized(deps, run, lease).await {
            let cleanup = child.abort().await.err();
            let delivery = continuation.abort().await.err();
            return if let Some(cleanup) = cleanup.or(delivery) {
                Err(Error::Reap {
                    primary: Some(primary.to_string()),
                    cleanup,
                })
            } else {
                Err(primary)
            };
        }
        if token.is_cancelled() {
            child.abort().await?;
            continuation.abort().await?;
            break;
        }
        let mut child = match child.release() {
            Ok(child) => child,
            Err(primary) => {
                let cleanup = continuation.abort().await.err();
                return if let Some(cleanup) = cleanup {
                    Err(Error::Reap {
                        primary: Some(primary.to_string()),
                        cleanup,
                    })
                } else {
                    Err(primary.into())
                };
            }
        };
        let exceeded = bound_output(&mut child, &cancel);
        let delivered =
            continuation
                .deliver(child)
                .await
                .map_err(|failure| match failure.cleanup {
                    Some(cleanup) => Error::Reap {
                        primary: Some(failure.cause.to_string()),
                        cleanup,
                    },
                    None => Error::Process(failure.cause),
                })?;
        let mut supervised = delivered.supervise();
        let deadline = tokio::time::sleep(Duration::from_millis(
            crate::review_runner::DEFAULT_CRITERION_TIMEOUT_MS,
        ));
        tokio::pin!(deadline);
        let mut stdout = String::new();
        let mut stderr = String::new();
        let mut failed = false;
        loop {
            let item = tokio::select! {biased;_ = token.cancelled()=>{cancel.cancel();failed=true;stderr.push_str("criterion cancelled");break},_ = &mut deadline=>{cancel.cancel();failed=true;stderr.push_str("criterion timed out");break},item=supervised.handle.events.next()=>item};
            let Some(item) = item else { break };
            match item {
                Err(error) => {
                    failed = true;
                    stderr.push_str(&error.to_string());
                    break;
                }
                Ok(event) => {
                    let text = event
                        .data
                        .as_str()
                        .or_else(|| {
                            event
                                .data
                                .get("text")
                                .or_else(|| event.data.get("message"))
                                .and_then(serde_json::Value::as_str)
                        })
                        .unwrap_or_default();
                    let output = if event.kind == AgentEventKind::Error {
                        &mut stderr
                    } else {
                        &mut stdout
                    };
                    if text.len()
                        > crate::review_runner::MAX_OUTPUT_BYTES.saturating_sub(output.len())
                    {
                        failed = true;
                        cancel.cancel();
                        stderr.push_str("criterion output exceeded maxBuffer");
                        break;
                    }
                    output.push_str(text);
                    if !text.is_empty() {
                        output.push('\n');
                    }
                }
            }
        }
        if let Err(cleanup) = supervised.reap().await {
            return Err(Error::Reap {
                primary: failed.then(|| stderr.clone()),
                cleanup,
            });
        }
        if exceeded.load(std::sync::atomic::Ordering::Acquire) {
            failed = true;
            stderr.push_str("criterion output exceeded maxBuffer");
        }
        let combined = format!("{stdout}\n{stderr}");
        let output = combined
            .trim()
            .chars()
            .take(crate::review_runner::MAX_RESULT_OUTPUT_CHARS)
            .collect();
        collector.push(orch_domain::RunEvent{timestamp:deps.clock.now_iso(),event_type:orch_domain::RunEventType::CommandRun,data:serde_json::json!({"stage":"completion_criteria","criterion":criterion,"pid":identity.pid,"process_start":identity.start.as_str(),"passed":!failed})})?;
        results.push(ReviewResult {
            criterion,
            passed: !failed,
            output,
        });
        if failed {
            break;
        }
    }
    let executed = !results.is_empty();
    let summary = if executed {
        crate::review_runner::format_report(&results)
    } else {
        "Completion criteria not executed: cancelled before command entry.".into()
    };
    let mut report = Report {
        criteria: criteria.to_vec(),
        configured: true,
        executed,
        passed: results.len() == expected_results
            && !token.is_cancelled()
            && crate::review_runner::all_passed(&results),
        results,
        summary,
    };
    persist(deps, run, lease, &mut report).await?;
    Ok(report)
}
async fn persist(
    deps: &Dependencies,
    run: &Record,
    lease: &Lease,
    report: &mut Report,
) -> Result<()> {
    let before = super::completion::authorized(deps, run, lease).await?;
    let mut after = before.clone();
    let Entity::Task(task) = &mut after.entity else {
        unreachable!()
    };
    if task.review_criteria.as_deref().unwrap_or_default() != report.criteria {
        report.executed = false;
        report.passed = false;
        report.summary = format!(
            "Current completion criteria not executed: criterion set changed.\nObserved earlier set:\n{}",
            report.summary
        );
    }
    task.review_results = report.executed.then(|| report.results.clone());
    task.proof.get_or_insert_with(Default::default).test_results = Some(report.summary.clone());
    super::completion::save_task(deps, run, lease, before, after).await
}

pub(super) fn matches(task: &orch_domain::Task, report: &Report) -> bool {
    task.review_criteria.as_deref().unwrap_or_default() == report.criteria
        && (!report.executed || task.review_results.as_ref() == Some(&report.results))
}
pub(super) async fn invalidate(
    deps: &Dependencies,
    run: &Record,
    lease: &Lease,
    before: Record,
) -> Result<()> {
    let mut after = before.clone();
    let Entity::Task(task) = &mut after.entity else {
        unreachable!()
    };
    task.review_results = None;
    task.proof.get_or_insert_with(Default::default).test_results = Some(
        "Current completion criteria not executed: criterion set changed after observation.".into(),
    );
    super::completion::save_task(deps, run, lease, before, after).await
}

#[cfg(test)]
mod boundary_tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn raw_limit_preserves_read_contract_for_both_pipes_and_read_apis() {
        let limit = crate::review_runner::MAX_OUTPUT_BYTES;
        for pipe in ["stdout", "stderr"] {
            for byte in [b'\n', 0xff] {
                for length in [limit, limit + 1] {
                    for to_end in [false, true] {
                        let flag = Arc::new(AtomicBool::new(false));
                        let cancel = CancellationToken::new();
                        let mut reader = BoundedOutput {
                            reader: Box::new(std::io::Cursor::new(vec![byte; length])),
                            bytes: 0,
                            exceeded: flag.clone(),
                            cancel: cancel.clone(),
                        };
                        let mut seen = vec![42];
                        let result = if to_end {
                            reader.read_to_end(&mut seen).await.map(|_| ())
                        } else {
                            let mut buffer = [0; 8192];
                            loop {
                                match reader.read(&mut buffer).await {
                                    Ok(0) => break Ok(()),
                                    Ok(n) => seen.extend_from_slice(&buffer[..n]),
                                    Err(error) => break Err(error),
                                }
                            }
                        };
                        assert_eq!(
                            result.is_ok(),
                            length == limit,
                            "{pipe} {byte} {length} to_end={to_end}"
                        );
                        assert_eq!(seen[0], 42);
                        assert!(seen[1..].iter().all(|b| *b == byte));
                        assert!(seen.len() <= limit + 1);
                        assert_eq!(flag.load(Ordering::Acquire), length > limit);
                        assert_eq!(cancel.is_cancelled(), length > limit);
                        if length > limit {
                            let mut bytes = [0; 4];
                            assert!(reader.read(&mut bytes).await.is_err());
                            assert!(flag.load(Ordering::Acquire));
                        } else {
                            assert_eq!(seen.len(), limit + 1);
                        }
                    }
                }
            }
        }
    }
}
