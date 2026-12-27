//! Inactive writes of peer registry files and the stored listen preference.

use std::future::Future;

use orch_core::clock::iso_from_epoch_ms;
use orch_core::store::{Caller, WriteWork};
use orch_domain::RemoteConfig;
use orch_engine::NativeReadError;
use orch_infra::sqlite::WriteAttempt;
use orch_infra::storage::remote::{FileRemoteStore, RegistryEditError, validate_alias};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;
use serde_json::Value;

use super::{AdmittedChange, controls, settings};
use crate::ops::authorization::refusal;
use crate::ops::peripheral::normalize_addr;
use crate::ops::peripheral_reply::encode;
use crate::ops::protocol3::{Executed, read_error, refuse};
use crate::ops::service_error;

impl AdmittedChange {
    pub(in crate::ops::authorization) async fn run_remote_listen<F>(
        self,
        write: impl FnOnce(Caller, WriteWork) -> F,
    ) -> Result<Executed, ErrorBody>
    where
        F: Future<Output = Result<WriteAttempt, NativeReadError>>,
    {
        let Request::RemoteListen(args) = &self.request.req else {
            return Err(refuse("this operation does not set the listen preference"));
        };
        let args = args.clone();
        settings::run_setting_edit(self, write, move |unit| {
            let value = if args.enabled {
                let address = args
                    .addr
                    .as_ref()
                    .map_or("127.0.0.1:7690", |value| value.as_str())
                    .parse::<std::net::SocketAddr>()
                    .map_err(|_| refuse("Listen address must be an IP address and port"))?;
                Value::String(address.to_string())
            } else if args.addr.is_some() {
                return Err(refuse("remote listen off does not accept an address").into());
            } else {
                Value::Null
            };
            settings::write_typed_leaf(unit, "peer.listen", &value)?;
            Ok("null".to_owned())
        })
        .await
    }

    pub(in crate::ops::authorization) async fn run_remote_add(
        self,
        files: impl FnOnce() -> FileRemoteStore,
    ) -> Result<Executed, ErrorBody> {
        let Request::RemoteAdd(args) = self.request.req else {
            return Err(refuse("this operation does not add a remote"));
        };
        let entry = RemoteConfig {
            alias: args.alias.into_inner(),
            addr: normalize_addr(&args.addr).map_err(before_edit)?,
            added_at: iso_from_epoch_ms(self.now_ms),
        };
        validate_alias(&entry.alias).map_err(before_edit)?;
        let body = encode(&entry, "remote.add")?.get().to_owned();
        let write = async move {
            files().add_bounded(entry).await.map_err(edit_error)?;
            Ok(Executed::Applied(body))
        };
        controls::settle_with_hint("remote.add", &self.cancelled, write).await
    }

    pub(in crate::ops::authorization) async fn run_remote_remove<F>(
        self,
        associated: impl FnOnce(Caller, String) -> F,
        files: impl FnOnce() -> FileRemoteStore,
    ) -> Result<Executed, ErrorBody>
    where
        F: Future<Output = Result<bool, NativeReadError>>,
    {
        let Request::RemoteRemove(args) = self.request.req else {
            return Err(refuse("this operation does not remove a remote"));
        };
        let alias = args.alias.into_inner();
        validate_alias(&alias).map_err(before_edit)?;
        let caller = self.caller;
        let write = async move {
            if associated(caller, alias.clone())
                .await
                .map_err(association_error)?
            {
                return Err(ErrorBody::new(
                    ErrorCode::Conflict,
                    &format!("Remote {alias} has an unfinished association"),
                    Execution::NotExecuted,
                ));
            }
            files().remove_bounded(&alias).await.map_err(edit_error)?;
            Ok(Executed::Applied("null".into()))
        };
        controls::settle_with_hint("remote.remove", &self.cancelled, write).await
    }
}

fn association_error(error: NativeReadError) -> ErrorBody {
    match error {
        NativeReadError::NotPermitted => refusal(),
        NativeReadError::Stopping => ErrorBody::new(
            ErrorCode::ShuttingDown,
            "daemon is stopping",
            Execution::NotExecuted,
        ),
        NativeReadError::Store(error) => {
            let mut error = read_error(&error);
            error.execution = Execution::NotExecuted;
            error
        }
    }
}

fn before_edit(error: orch_core::Error) -> ErrorBody {
    let mut error = service_error(error);
    error.execution = Execution::NotExecuted;
    error
}

fn edit_error(error: RegistryEditError) -> ErrorBody {
    match error {
        RegistryEditError::NotExecuted(error) => before_edit(error),
        RegistryEditError::Unknown(error) => service_error(error),
    }
}
