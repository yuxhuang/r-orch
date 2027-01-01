//! Inactive file-backed peer reads. Only the listen preference uses SQLite.
//!
//! A failed read is answered as unknown, as the 1.0 handlers answer it. A
//! refused admission is answered as not executed, and so is a categorised
//! storage failure, as `read_error` answers it.

use std::future::Future;

use orch_core::store::{Caller, ReadSnapshot};
use orch_domain::LinkState;
use orch_engine::peer_facade::PeerListenerSnapshot;
use orch_engine::{NativeReadError, SnapshotWork};
use orch_infra::storage::remote::FileRemoteStore;
use orch_proto::error::ErrorBody;
use orch_proto::ops::Request;
use orch_proto::ops::results::{ConfigValue, RemoteStatusReport};
use orch_proto::v3::response::OkFrame3;
use serde::Serialize;

use super::AdmittedRead;
use super::status::{read_failure, unknown};
use crate::ops::authorization::refusal;
use crate::ops::get_reply::peer_listen;
use crate::ops::peripheral::offline;
use crate::ops::peripheral_reply::encode;
use crate::ops::protocol3::refuse;
use crate::ops::read_reply::{ReadReply, too_large};
use crate::ops::service_error;
use crate::session::MAX_STREAMED_RESULT_BYTES;

pub(in crate::ops::authorization) type ReadSetting = Box<
    dyn for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, Result<ConfigValue, ErrorBody>>
        + Send,
>;

impl AdmittedRead {
    pub(in crate::ops::authorization) async fn run_remote_list(
        self,
        files: impl FnOnce() -> FileRemoteStore,
    ) -> Result<ReadReply, ErrorBody> {
        if !matches!(self.request.req, Request::RemoteList(_)) {
            return Err(refuse("this operation does not list remotes"));
        }
        let entries = files().list_bounded().await.map_err(service_error)?;
        self.registry_reply(&entries)
    }

    #[cfg(test)]
    pub(in crate::ops::authorization) async fn run_remote_status<F>(
        self,
        setting: impl FnOnce(Caller, ReadSetting) -> F,
        files: impl FnOnce() -> FileRemoteStore,
        links: impl Fn(&str) -> bool,
    ) -> Result<ReadReply, ErrorBody>
    where
        F: Future<Output = Result<Result<ConfigValue, ErrorBody>, NativeReadError>>,
    {
        self.run_remote_status_with(
            setting,
            || std::future::ready(files()),
            links,
            |_| None,
            || None,
        )
        .await
    }

    pub(in crate::ops::authorization) async fn run_remote_status_with<F, H>(
        self,
        setting: impl FnOnce(Caller, ReadSetting) -> F,
        files: impl FnOnce() -> H,
        links: impl Fn(&str) -> bool,
        faults: impl Fn(&str) -> Option<&'static str>,
        listener: impl FnOnce() -> Option<PeerListenerSnapshot>,
    ) -> Result<ReadReply, ErrorBody>
    where
        F: Future<Output = Result<Result<ConfigValue, ErrorBody>, NativeReadError>>,
        H: Future<Output = FileRemoteStore>,
    {
        if !matches!(self.request.req, Request::RemoteStatus(_)) {
            return Err(refuse("this operation does not report remote status"));
        }
        // The snapshot belongs to the setting supplier and has settled
        // before this operation asks for any files.
        let expected = self.caller.clone();
        let read: ReadSetting = Box::new(move |snapshot| {
            Box::pin(async move {
                if *snapshot.caller() != expected {
                    return Err(refusal());
                }
                peer_listen(snapshot).await.map_err(unknown)
            })
        });
        let listen_configured = setting(self.caller.clone(), read)
            .await
            .map_err(read_failure)
            .and_then(std::convert::identity)?
            .value
            .as_ref()
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned);
        let files = files().await;
        let inbound = files.read_inbound_snapshot().await.map_err(service_error)?;
        let (listen, controller) = match listener() {
            Some(live) => (Some(live.bound.to_string()), live.controller),
            None => (None, None),
        };
        let mut report = RemoteStatusReport {
            listen,
            listen_configured,
            controller,
            last_session_error: None,
            inbound,
            remotes: Vec::new(),
        };
        let mut remaining =
            MAX_STREAMED_RESULT_BYTES - encode(&report, "remote.status")?.get().len();
        for entry in files.list_bounded().await.map_err(service_error)? {
            let mut status = files
                .read_status_snapshot(&entry.alias)
                .await
                .map_err(service_error)?
                .unwrap_or_else(|| offline(entry));
            // Only this process's link view can supply liveness.
            status.online = links(&status.alias);
            if status.online {
                status.link_state = LinkState::Online;
            } else if let Some(fault) = faults(&status.alias) {
                // The link is up and not ready; the stored record is stale.
                status.link_state = LinkState::Online;
                status.last_error = Some(fault.into());
            }
            // Charge the encoded rows as they arrive. A large registry may
            // reference many individually valid snapshots.
            let row = encode(&status, "remote.status")?;
            remaining = remaining
                .checked_sub(row.get().len() + usize::from(!report.remotes.is_empty()))
                .ok_or_else(|| too_large("remote.status"))?;
            report.remotes.push(status);
        }
        self.registry_reply(&report)
    }

    fn registry_reply(&self, value: &impl Serialize) -> Result<ReadReply, ErrorBody> {
        let operation = self.request.req.name();
        let body = encode(value, operation)?;
        ReadReply::new(
            OkFrame3::applied(self.request.id, body, self.commit_seq),
            || operation.to_owned(),
        )
    }
}
