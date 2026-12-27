//! The one check a caller of the joined build may run between the storage open
//! and recovery: it is lent the recorded import and may refuse the start (R121).

use futures::future::BoxFuture;
use orch_core::{
    error::{Error, Result},
    store::Caller,
};
use orch_infra::{
    import::completion::{ImportComplete, LegacyFile},
    sqlite::SqliteStorage,
};

/// The served project's finished import as the database recorded it. `None` is
/// a database no import wrote.
pub(super) type RecordedImport = Option<(ImportComplete, Vec<LegacyFile>)>;

/// A caller's check of one start. An error refuses the start.
pub(super) type StartCheck =
    Box<dyn FnOnce(RecordedImport) -> BoxFuture<'static, Result<()>> + Send>;

/// Reads the recorded import once and asks `check` about it. A record that
/// cannot be read refuses the start as the check does, and either refusal closes
/// `storage` before it is returned. Nothing here writes a row, but the storage
/// that was handed in may have migrated the database when it opened.
pub(super) async fn run(storage: &SqliteStorage, caller: Caller, check: StartCheck) -> Result<()> {
    let outcome = match storage.database_records(caller).await {
        Ok(records) => check(records.import).await,
        Err(error) => Err(Error::other(error.to_string())),
    };
    if outcome.is_err()
        && let Err(error) = storage.close().await
    {
        // The refusal is what the caller has to act on.
        tracing::warn!(%error, "could not close storage after a refused start");
    }
    outcome
}
