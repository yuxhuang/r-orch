//! The owner's `orch db query` on the open database (R74, R130). Inactive: nothing
//! in the product calls it.

use std::time::Instant;

use tokio_util::sync::CancellationToken;

use super::*;
use crate::sqlite::{
    ConnectionRole, FailureSource,
    query::{
        self, DEFAULT_ROWS, MAX_ROWS, MAX_RUN, QueryError, QuerySink, RunError, StatementRefusal,
    },
};

impl SqliteStorage {
    /// Gives `sink` the result of `statement`, one read of the diagnostic views,
    /// and returns it when the result is whole. `limit` is the most rows that may
    /// come back; a result with more is refused and never cut.
    ///
    /// The caller has to be the owner and `caller.project` the project that the
    /// daemon serves, `admitted_project`; anyone else gets `Unrepresentable`
    /// before the database is reached. The serving layer still has to check the
    /// owner's session.
    ///
    /// Each call opens a read-only connection of its own, never the writer and
    /// never a pooled one, and blocks a thread; nothing here limits how many run
    /// at once. The run ends at `deadline` or after [`MAX_RUN`], whichever is
    /// first. Closing the storage or dropping the future ends it too, and
    /// `close` does not wait for it, so the data directory stays held until it
    /// has ended.
    pub async fn query<S: QuerySink>(
        &self,
        caller: Caller,
        admitted_project: &str,
        statement: String,
        limit: Option<u32>,
        deadline: Instant,
        sink: S,
    ) -> std::result::Result<S, QueryError<S::Error>> {
        outbound::owner(&caller)?;
        if caller.project != admitted_project {
            return Err(StoreError::Unrepresentable.into());
        }
        port(self.owner.shared.readable())?;
        let limit = limit.unwrap_or(DEFAULT_ROWS);
        if !(1..=MAX_ROWS).contains(&limit) {
            return Err(StatementRefusal::InvalidLimit.into());
        }
        let deadline = deadline.min(Instant::now() + MAX_RUN);
        let owner = self.owner.clone();
        let cancel = owner.shared.closing.child_token();
        let _abandoned = cancel.clone().drop_guard();
        tokio::task::spawn_blocking(move || {
            on_own_connection(&owner, &statement, limit, deadline, cancel, sink)
        })
        .await
        .map_err(|_| backend("SQLite query worker failed"))?
    }
}

/// Blocks.
fn on_own_connection<S: QuerySink>(
    owner: &Owner,
    statement: &str,
    limit: u32,
    deadline: Instant,
    cancel: CancellationToken,
    mut sink: S,
) -> std::result::Result<S, QueryError<S::Error>> {
    let shared = &*owner.shared;
    let data = owner
        .data
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    let data = port(data.ok_or(SqliteError::WriterClosed))?;
    // A latch set before does not refuse a read; a fatal result during this one
    // discards it (R140, issue 389).
    let fatal = shared.state.fatal_observations();
    let failed = |error: SqliteError| {
        shared.memory.observe(&error);
        shared.state.observe(FailureSource::Tool, &error);
        port(shared.refuse_fresh_fatal(fatal).and(Err(error))).map_err(QueryError::Storage)
    };
    let mut connection = match crate::sqlite::open_connection_with_memory(
        &data,
        ConnectionRole::Reader,
        owner.sync,
        &shared.memory,
    ) {
        Ok(connection) => connection,
        Err(error) => return failed(error),
    };
    let ran = {
        let connection = connection.for_migration();
        let cancel = cancel.clone();
        let stop = move || cancel.is_cancelled() || Instant::now() >= deadline;
        connection
            .busy_timeout(deadline.saturating_duration_since(Instant::now()))
            .and_then(|()| query::confine(connection))
            .map_err(RunError::Sqlite)
            .and_then(|denial| query::run(connection, &denial, statement, limit, stop, &mut sink))
    };
    // An error of SQLite is judged before anything chooses the reply: a run
    // that was cancelled still fails the writer for what it found (R140).
    let answer = match ran {
        Ok(()) => Ok(sink),
        Err(RunError::Refused(refusal)) => Err(refusal.into()),
        Err(RunError::Sink(error)) => Err(QueryError::Sink(error)),
        Err(RunError::Sqlite(error)) => match query::refusal_of(&error, deadline) {
            Some(refusal) => Err(refusal.into()),
            None => failed(error.into()),
        },
    };
    // Whatever the statement said of itself, a connection that was found
    // damaged gives no result (R140).
    port(shared.refuse_fresh_fatal(fatal))?;
    if cancel.is_cancelled() {
        port(Err(SqliteError::WriterClosed))?;
    }
    answer
}
