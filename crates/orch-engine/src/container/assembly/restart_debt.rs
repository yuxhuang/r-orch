//! The restart debt an owner's attention list carries (E376).

use std::future::Future;

use orch_core::{
    Error,
    store::{self, Caller, Principal, StoreError},
};
use tokio::sync::oneshot;

use super::Inactive;
use crate::container::restart_authority::unknown_restart_debt;

impl Inactive {
    /// Observe the debt for the local owner of the served project. The owner
    /// keeps the read if the caller drops the response. Another principal or
    /// project and a stopping owner get the same unknown as a failed read.
    pub(crate) fn restart_debt(
        &self,
        caller: &Caller,
    ) -> impl Future<Output = store::Result<u64>> + Send + use<> {
        let admitted = matches!(caller.principal, Principal::Owner { .. })
            && caller.project == self.caller.project;
        let read = admitted.then(|| {
            let mut reads = self.reads.lock().expect("native status reads");
            if self.work.is_sealed() {
                return Err(unknown_restart_debt());
            }
            let (reply, read) = oneshot::channel();
            let authority = self.authority.clone();
            while reads.try_join_next().is_some() {}
            reads.spawn(async move {
                let _ = reply.send(authority.restart_debt().await);
            });
            Ok(read)
        });
        async move {
            read.ok_or_else(unknown_restart_debt)??
                .await
                .map_err(|_| StoreError::Backend(Error::other("restart debt read lost")))?
        }
    }
}
