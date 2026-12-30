//! Inactive joined-router handlers for the two P3 host-file settings writes:
//! `config.global.set` and `ui.preferences.patch`.
//!
//! Both bind after `enter` admission to the host's concrete
//! `FileGlobalConfigStore`, share its resolved file and adjacent sidecar lock
//! with host reads, never touch the project writer or hold the project gate
//! while awaiting the lock, keep preparation and lock waiting cancellable,
//! recheck retirement and Stop under the lock immediately before publication,
//! and retain started publication in an owned task through settlement.

use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;
use serde::Serialize;

#[cfg(test)]
use super::super::joined_changes::host_settings::run_owned_task;
use super::super::joined_changes::{AdmittedChange, controls, host_settings};
use super::{Call, Host, Reply, Runtime, change_reply};
use crate::ops::authored::global_value_reply;
use crate::ops::protocol3::{Executed, refuse};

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
    let store = host.global_config_store()?;
    let request = call.request.req.clone();
    controls::settle_external_with_hint(call.request.req.name(), &call.context().cancelled, async {
        match request {
            Request::ConfigGlobalSet(args) => {
                let (key, edit) = call
                    .await_cancellable(
                        host_settings::prepare_global_set(&store, args),
                        runtime,
                        host,
                    )
                    .await?;
                let (path, lock_file) = call
                    .await_cancellable(host_settings::prepare_lock_path(&store), runtime, host)
                    .await?;
                let lock = call.acquire_file_lock(&lock_file, runtime, host).await?;
                let locked = call
                    .await_cancellable(
                        host_settings::stage_under_lock(
                            path,
                            lock,
                            edit,
                            #[cfg(test)]
                            host.prepare_barrier(),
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
                let config = locked.publish().await?;
                applied(&global_value_reply(&config, key))
            }
            Request::UiPreferencesPatch(args) => {
                let edit = call
                    .await_cancellable(
                        host_settings::prepare_preferences_patch(&store, args),
                        runtime,
                        host,
                    )
                    .await?;
                let (path, lock_file) = call
                    .await_cancellable(host_settings::prepare_lock_path(&store), runtime, host)
                    .await?;
                let lock = call.acquire_file_lock(&lock_file, runtime, host).await?;
                let locked = call
                    .await_cancellable(
                        host_settings::stage_under_lock(
                            path,
                            lock,
                            edit,
                            #[cfg(test)]
                            host.prepare_barrier(),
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
                let config = locked.publish().await?;
                applied(&config)
            }
            _ => Err(refuse("this operation does not write host settings")),
        }
    })
    .await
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
