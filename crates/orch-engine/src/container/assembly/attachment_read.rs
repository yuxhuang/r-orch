//! The attachment read of the native runtime, **inactive** (T24; spec R58): the
//! store's own read, which the port and `ReadSnapshot` do not carry.

use std::future::Future;

use orch_core::store::Caller;
use tokio::sync::OwnedSemaphorePermit;

use super::{AttachmentRead, NativeReadError, NativeRuntime};

impl NativeRuntime {
    /// [`Self::read`] for the attachment `name` of task `task`. The caller is
    /// already authorized and the name already judged.
    ///
    /// The store has given its snapshot back when this returns. A found result
    /// comes with the permit that charges its bytes and their encoding, which
    /// whoever delivers them keeps until they are gone. Stop interrupts the
    /// read and waits for it, but not for the permit.
    pub fn read_attachment(
        &self,
        caller: Caller,
        task: String,
        name: String,
    ) -> impl Future<
        Output = Result<(AttachmentRead, Option<OwnedSemaphorePermit>), NativeReadError>,
    > + Send
    + use<> {
        self.admit_read(caller, |storage, caller| async move {
            storage.read_attachment(caller, &task, &name).await
        })
    }
}
