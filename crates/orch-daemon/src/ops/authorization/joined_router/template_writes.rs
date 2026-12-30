//! Inactive joined-router handlers for `org.template.init` and
//! `org.template.agent.delete`.
//!
//! Both stay file operations with no database row and no request key. They run
//! outside the project gate while waiting for `.template-init.lock` or
//! `.template.lock`, keep preparation and lock waiting cancellable, recheck
//! retirement and Stop under the lock immediately before publication, and
//! retain started publication in an owned task through settlement.

use std::collections::BTreeMap;
use std::future::Future;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use orch_core::ids::IdGenerator;
use orch_domain::org_templates::{Bundle, validate_id};
use orch_infra::ids::NanoIdGenerator;
use orch_infra::storage::org_templates::{Mutation, RawSnapshot, Target};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;
use orch_proto::ops::results::TemplateAgentDeleted;
use serde::Serialize;

use super::super::joined_changes::{AdmittedChange, controls, documents};
use super::{Call, Host, Reply, Runtime, change_reply};
use crate::ops::peripheral::{open_writable, prepare_template_init, template_init_reply};
use crate::ops::protocol3::{Executed, refuse};
use crate::ops::service_error;

pub(super) async fn run(
    call: &Call<'_>,
    runtime: &impl Runtime,
    host: &impl Host,
) -> Result<Reply, ErrorBody> {
    let settled =
        controls::with_write_hints(call.boundary, Box::pin(change(call, runtime, host))).await;
    Ok(Reply::Change(change_reply(
        &call.request,
        settled.value,
        settled.commit_seq,
    )))
}

async fn change(
    call: &Call<'_>,
    runtime: &impl Runtime,
    host: &impl Host,
) -> Result<Executed, ErrorBody> {
    let _admitted = AdmittedChange::admit(
        &call.served,
        call.context(),
        Some(call.authenticated),
        &call.request,
    )?;
    call.check_file_publication(runtime, host)?;
    let cancelled = &call.context().cancelled;
    controls::settle_external_with_hint(call.request.req.name(), cancelled, async {
        match &call.request.req {
            Request::OrgTemplateInit(args) => {
                let (destination, bundle) = call
                    .await_cancellable(
                        async {
                            prepare_template_init(args)
                                .await
                                .map_err(documents::not_executed)
                        },
                        runtime,
                        host,
                    )
                    .await?;
                let files = call
                    .await_cancellable(
                        async {
                            prepare_init_files(&bundle)
                                .await
                                .map_err(documents::not_executed)
                        },
                        runtime,
                        host,
                    )
                    .await?;
                let parent = init_parent(&destination);
                call.await_cancellable(
                    async {
                        tokio::fs::create_dir_all(&parent).await.map_err(|error| {
                            documents::not_executed(service_error(orch_core::Error::io(
                                "create template parent directory",
                                &parent,
                                error,
                            )))
                        })
                    },
                    runtime,
                    host,
                )
                .await?;
                let lock = call
                    .acquire_template_init_lock(&parent.join(".template-init.lock"), runtime, host)
                    .await?;
                let staged = stage_template_init(
                    call,
                    runtime,
                    host,
                    parent,
                    destination.clone(),
                    files,
                    lock,
                )
                .await?;
                #[cfg(test)]
                if let Some(barrier) = host.pre_handoff_barrier() {
                    barrier.arrive_and_wait().await;
                }
                call.check_file_publication(runtime, host)?;
                staged.publish().await?;
                let reply =
                    template_init_reply(args.name.to_string(), destination).map_err(written)?;
                applied(&reply)
            }
            Request::OrgTemplateAgentDelete(args) => {
                validate_id(&args.agent).map_err(|error| refuse(&error))?;
                let name = args.agent.to_string();
                let locked = call
                    .await_cancellable(
                        open_writable_cancellable(
                            &args.selector,
                            #[cfg(test)]
                            host,
                        ),
                        runtime,
                        host,
                    )
                    .await?;
                #[cfg(test)]
                if let Some(barrier) = host.pre_handoff_barrier() {
                    barrier.arrive_and_wait().await;
                }
                call.check_file_publication(runtime, host)?;
                locked
                    .publish(Target::Agent(name.clone()), Mutation::Delete)
                    .await
                    .map_err(documents::publication_error)?;
                applied(&TemplateAgentDeleted { deleted: name })
            }
            _ => Err(refuse("this operation does not write a template")),
        }
    })
    .await
}

/// Validate and serialize the template bundle files before creating any
/// directory or acquiring `.template-init.lock`.
async fn prepare_init_files(bundle: &Bundle) -> Result<BTreeMap<String, Vec<u8>>, ErrorBody> {
    bundle
        .validate()
        .map_err(|error| service_error(orch_core::Error::invalid_arguments(error)))?;
    let mut files = BTreeMap::new();
    files.insert(
        "org.yml".into(),
        serde_json::to_vec_pretty(&bundle.org)
            .map_err(|error| service_error(orch_core::Error::other(error.to_string())))?,
    );
    for agent in &bundle.agents {
        files.insert(
            format!("agents/{}.yml", agent.name),
            serde_json::to_vec_pretty(agent)
                .map_err(|error| service_error(orch_core::Error::other(error.to_string())))?,
        );
    }
    for (id, text) in &bundle.rules {
        files.insert(format!("rules/{id}.md"), text.as_bytes().to_vec());
    }
    RawSnapshot {
        files: files.clone(),
    }
    .validate(None)
    .await
    .map_err(service_error)?;
    Ok(files)
}

fn init_parent(destination: &Path) -> PathBuf {
    destination
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .to_path_buf()
}

struct StagingDir {
    path: Option<PathBuf>,
}

impl StagingDir {
    fn create_in(parent: &Path) -> Result<Self, orch_core::Error> {
        let pid = std::process::id();
        let ids = NanoIdGenerator;
        for _ in 0..64 {
            let suffix = ids.generate("tmp");
            let candidate = parent.join(format!(".template-init-{pid}-{suffix}"));
            let mut builder = std::fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            match builder.create(&candidate) {
                Ok(()) => {
                    return Ok(Self {
                        path: Some(candidate),
                    });
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => {
                    return Err(orch_core::Error::io(
                        "create template staging directory",
                        &candidate,
                        error,
                    ));
                }
            }
        }
        Err(orch_core::Error::other(
            "could not allocate unique template staging directory",
        ))
    }

    fn path(&self) -> &Path {
        self.path
            .as_deref()
            .expect("staging directory path present before persist")
    }

    fn persist(&mut self) {
        self.path = None;
    }
}

impl Drop for StagingDir {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = std::fs::remove_dir_all(path);
        }
    }
}

/// Field declaration order guarantees `staging` is dropped (cleaning up
/// `.template-init-*`) before `lock` releases `.template-init.lock`.
struct StagedTemplateInit {
    parent: PathBuf,
    destination: PathBuf,
    staging: StagingDir,
    lock: std::fs::File,
}

impl StagedTemplateInit {
    /// Hand off the rename and parent sync to an owned task holding
    /// `.template-init.lock` so dropping the caller carries publication to
    /// completion.
    async fn publish(self) -> Result<(), ErrorBody> {
        run_owned_task(async move {
            tokio::task::spawn_blocking(move || self.publish_blocking())
                .await
                .map_err(|_| {
                    ErrorBody::new(
                        ErrorCode::General,
                        "template init task failed",
                        Execution::Unknown,
                    )
                })?
        })
        .await
    }

    fn publish_blocking(mut self) -> Result<(), ErrorBody> {
        let _lock = &self.lock;
        // All cooperating init writers hold the stable parent lock. Static
        // destinations (including empty directories/symlinks) are never replaced.
        if std::fs::symlink_metadata(&self.destination).is_ok() {
            return Err(documents::publication_error(
                orch_core::Error::invalid_arguments("Template init destination already exists"),
            ));
        }
        std::fs::rename(self.staging.path(), &self.destination).map_err(|error| {
            documents::publication_error(orch_core::Error::io(
                "publish template directory",
                &self.destination,
                error,
            ))
        })?;
        self.staging.persist();
        sync_directory(&self.parent).map_err(documents::publication_error)?;
        Ok(())
    }
}

async fn open_writable_cancellable(
    selector: &orch_proto::ops::args::TemplateSelector,
    #[cfg(test)] host: &impl Host,
) -> Result<orch_infra::storage::org_templates::LockedTemplate, ErrorBody> {
    let mut fut = std::pin::pin!(async {
        open_writable(selector)
            .await
            .map_err(documents::not_executed)
    });
    std::future::poll_fn(|cx| match fut.as_mut().poll(cx) {
        std::task::Poll::Ready(result) => std::task::Poll::Ready(result),
        std::task::Poll::Pending => {
            // `LockedTemplate::open` runs directory validation, canonicalization,
            // lock open, and its first `try_lock()` synchronously; the only
            // `.await` inside `open_writable` is the retry sleep after
            // `TryLockError::WouldBlock` on `.template.lock`.
            #[cfg(test)]
            host.on_lock_would_block(Path::new(".template.lock"));
            std::task::Poll::Pending
        }
    })
    .await
}

enum StageError {
    Aborted,
    Core(orch_core::Error),
}

struct StopOnDrop(Arc<AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

fn check_staging_stop(stop: &AtomicBool) -> Result<(), StageError> {
    if stop.load(Ordering::SeqCst) {
        Err(StageError::Aborted)
    } else {
        Ok(())
    }
}

async fn stage_template_init(
    call: &Call<'_>,
    runtime: &impl Runtime,
    host: &impl Host,
    parent: PathBuf,
    destination: PathBuf,
    files: BTreeMap<String, Vec<u8>>,
    lock: std::fs::File,
) -> Result<StagedTemplateInit, ErrorBody> {
    call.check_file_publication(runtime, host)?;
    let stop_flag = Arc::new(AtomicBool::new(false));
    let _stop_on_drop = StopOnDrop(Arc::clone(&stop_flag));
    let blocking_stop = Arc::clone(&stop_flag);
    #[cfg(test)]
    let prepare_barrier = host.prepare_barrier();
    let mut handle = tokio::task::spawn_blocking(move || {
        stage_template_init_blocking(
            parent,
            destination,
            files,
            lock,
            &blocking_stop,
            #[cfg(test)]
            prepare_barrier,
        )
    });

    let stop_error = tokio::select! {
        biased;
        error = call.wait_for_file_stop(host) => {
            stop_flag.store(true, Ordering::SeqCst);
            error
        }
        outcome = &mut handle => {
            return finish_staging_outcome(outcome, call, runtime, host);
        }
    };

    // Retain lock and staging-cleanup ownership until the blocking task
    // observes `stop_flag`, drops `StagingDir` before `lock`, and exits.
    if let Ok(Ok(staged)) = handle.await {
        drop(staged);
    }
    Err(stop_error)
}

fn finish_staging_outcome(
    outcome: Result<Result<StagedTemplateInit, StageError>, tokio::task::JoinError>,
    call: &Call<'_>,
    runtime: &impl Runtime,
    host: &impl Host,
) -> Result<StagedTemplateInit, ErrorBody> {
    let staged = match outcome {
        Ok(Ok(staged)) => staged,
        Ok(Err(StageError::Aborted)) => {
            call.check_file_publication(runtime, host)?;
            return Err(ErrorBody::new(
                ErrorCode::Conflict,
                "request cancelled before execution",
                Execution::NotExecuted,
            ));
        }
        Ok(Err(StageError::Core(error))) => {
            return Err(documents::not_executed(service_error(error)));
        }
        Err(_) => {
            return Err(ErrorBody::new(
                ErrorCode::General,
                "template init staging task failed",
                Execution::NotExecuted,
            ));
        }
    };
    call.check_file_publication(runtime, host)?;
    Ok(staged)
}

fn stage_template_init_blocking(
    parent: PathBuf,
    destination: PathBuf,
    files: BTreeMap<String, Vec<u8>>,
    lock: std::fs::File,
    stop: &AtomicBool,
    #[cfg(test)] prepare_barrier: Option<Arc<super::TestBarrier>>,
) -> Result<StagedTemplateInit, StageError> {
    // Parameter `lock` outlives local `staging`, so any early return or error
    // drops `StagingDir` (removing `.template-init-*`) before releasing
    // `.template-init.lock`.
    check_staging_stop(stop)?;
    if std::fs::symlink_metadata(&destination).is_ok() {
        return Err(StageError::Core(orch_core::Error::invalid_arguments(
            "Template init destination already exists",
        )));
    }
    check_staging_stop(stop)?;
    let staging = StagingDir::create_in(&parent).map_err(StageError::Core)?;
    for dir in ["agents", "rules"] {
        check_staging_stop(stop)?;
        std::fs::create_dir(staging.path().join(dir)).map_err(|error| {
            StageError::Core(orch_core::Error::io(
                "create template staging subdirectory",
                &parent,
                error,
            ))
        })?;
    }
    #[cfg(test)]
    let mut barrier = prepare_barrier;
    for (relative, bytes) in files {
        check_staging_stop(stop)?;
        let file = staging.path().join(relative);
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut handle = options.open(&file).map_err(|error| {
            StageError::Core(orch_core::Error::io(
                "create staged template file",
                &file,
                error,
            ))
        })?;
        check_staging_stop(stop)?;
        handle.write_all(&bytes).map_err(|error| {
            StageError::Core(orch_core::Error::io(
                "write staged template file",
                &file,
                error,
            ))
        })?;
        check_staging_stop(stop)?;
        handle.sync_all().map_err(|error| {
            StageError::Core(orch_core::Error::io(
                "sync staged template file",
                &file,
                error,
            ))
        })?;
        #[cfg(test)]
        if let Some(hold) = barrier.take() {
            hold.arrive_and_wait_blocking(stop);
        }
    }
    for dir in [
        staging.path().join("agents"),
        staging.path().join("rules"),
        staging.path().to_path_buf(),
    ] {
        check_staging_stop(stop)?;
        sync_directory(&dir).map_err(StageError::Core)?;
    }
    check_staging_stop(stop)?;
    Ok(StagedTemplateInit {
        parent,
        destination,
        staging,
        lock,
    })
}

fn sync_directory(path: &Path) -> Result<(), orch_core::Error> {
    #[cfg(unix)]
    {
        std::fs::File::open(path)
            .and_then(|file| file.sync_all())
            .map_err(|error| orch_core::Error::io("sync template directory", path, error))?;
    }
    Ok(())
}

/// Retain a started template init in an owned task through settlement so
/// dropping the caller cannot leave a partial staged directory or half-renamed
/// destination. A lost task reports `Execution::Unknown`.
async fn run_owned_task<T, F>(work: F) -> Result<T, ErrorBody>
where
    T: Send + 'static,
    F: Future<Output = Result<T, ErrorBody>> + Send + 'static,
{
    tokio::spawn(work).await.unwrap_or_else(|_| {
        Err(ErrorBody::new(
            ErrorCode::General,
            "template init task failed",
            Execution::Unknown,
        ))
    })
}

/// A failure after the template directory was published.
fn written(mut error: ErrorBody) -> ErrorBody {
    error.execution = Execution::Completed;
    error
}

fn applied(result: &impl Serialize) -> Result<Executed, ErrorBody> {
    serde_json::to_string(result)
        .map(Executed::Applied)
        .map_err(|_| {
            ErrorBody::new(
                ErrorCode::General,
                "the change was made, but its result could not be encoded",
                Execution::Completed,
            )
        })
}

#[cfg(test)]
mod tests;
