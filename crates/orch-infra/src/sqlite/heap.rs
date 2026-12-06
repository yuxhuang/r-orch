//! Participating global SQLite heap policy. SQLite's PRAGMA may only lower
//! its process-wide hard limit. Closing a control never resets or raises it.
use super::{Result, SqliteError, SqliteMemory};
use rusqlite::Connection;

pub(crate) struct HeapPolicy {
    _control: Connection,
    _memory: SqliteMemory,
}
impl HeapPolicy {
    #[cfg(test)]
    pub(crate) fn install() -> Result<Self> {
        Self::install_with_memory(&SqliteMemory::new(crate::import::memory::Budget::new(
            Default::default(),
        ))?)
    }
    pub(crate) fn install_with_memory(memory: &SqliteMemory) -> Result<Self> {
        // The shared heap charge precedes even this non-destination bootstrap.
        // Requested bytes are not a physical proof of the foreign allocator.
        let install = || -> rusqlite::Result<_> {
            let control = Connection::open_in_memory()?;
            let bulk_disabled: bool = control.query_row(
                "SELECT sqlite_compileoption_used('DEFAULT_PCACHE_INITSZ=0')",
                [],
                |r| r.get(0),
            )?;
            if !bulk_disabled {
                return Err(rusqlite::Error::InvalidQuery);
            }
            let requested =
                i64::try_from(memory.heap_bytes()).map_err(|_| rusqlite::Error::InvalidQuery)?;
            if requested <= 0 {
                return Err(rusqlite::Error::InvalidQuery);
            }
            // Unlike the C setter, this safe built-in never raises the limit.
            control.pragma_update(None, "hard_heap_limit", requested)?;
            let effective: i64 =
                control.pragma_query_value(None, "hard_heap_limit", |r| r.get(0))?;
            if effective <= 0 || effective > requested {
                return Err(rusqlite::Error::InvalidQuery);
            }
            Ok(control)
        };
        match install() {
            Ok(control) => Ok(Self {
                _control: control,
                _memory: memory.clone(),
            }),
            Err(error) => {
                let error = SqliteError::Sql(error);
                memory.observe(&error);
                Err(error)
            }
        }
    }
    pub(crate) fn early_connection(conn: &Connection) -> rusqlite::Result<()> {
        for (name, value) in [("mmap_size", 0i64), ("temp_store", 2), ("threads", 0)] {
            conn.pragma_update(None, name, value)?;
            let actual: i64 = conn.pragma_query_value(None, name, |r| r.get(0))?;
            if actual != value {
                return Err(rusqlite::Error::InvalidQuery);
            }
        }
        conn.set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_WORKER_THREADS, 0)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    // SQLite's heap cap only lowers. Re-exec either scenario in a fresh
    // process and require its final marker, so a zero-test filter cannot pass.
    fn isolated_child(key: &str, test: &str, done: &str) -> Option<std::path::PathBuf> {
        if let Some(marker) = std::env::var_os(key) {
            return Some(marker.into());
        }
        let tmp = tempfile::tempdir().unwrap();
        let marker = tmp.path().join("child-completed");
        let mut child = crate::process::gate::with_spawn_gate(|| {
            std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", test, "--nocapture"])
                .env(key, &marker)
                .spawn()
        })
        .unwrap();
        assert!(child.wait().unwrap().success());
        assert_eq!(std::fs::read_to_string(marker).unwrap(), done);
        None
    }
    #[test]
    fn ordinary_connections_leave_process_heap_and_connection_defaults_unchanged() {
        const CHILD: &str = "ORCH_TEST_ORDINARY_HEAP_CHILD";
        const TEST: &str = "sqlite::heap::tests::ordinary_connections_leave_process_heap_and_connection_defaults_unchanged";
        let Some(marker) = isolated_child(CHILD, TEST, "completed") else {
            return;
        };
        use super::super::{ConnectionRole, Synchronous, migrations, open_connection};
        let control = Connection::open_in_memory().unwrap();
        let pragma = |c: &Connection, name: &str| {
            c.pragma_query_value(None, name, |r| r.get::<_, i64>(0))
                .unwrap()
        };
        assert_eq!(pragma(&control, "hard_heap_limit"), 0);
        let (_temp, data) = super::super::test_data();
        let mut writer =
            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        // Include migration setup: it used to install the offline spill policy.
        migrations::migrate(&data, &mut writer).unwrap();
        for role in [
            ConnectionRole::Writer,
            ConnectionRole::Reader,
            ConnectionRole::Checkpoint,
        ] {
            let c = open_connection(&data, role, Synchronous::Normal).unwrap();
            assert_eq!(pragma(&c, "hard_heap_limit"), 0);
            assert_eq!(pragma(&c, "temp_store"), pragma(&control, "temp_store"));
            assert_eq!(pragma(&c, "cache_spill"), pragma(&control, "cache_spill"));
        }
        assert_eq!(
            pragma(&writer, "cache_spill"),
            pragma(&control, "cache_spill")
        );
        assert_eq!(pragma(&control, "hard_heap_limit"), 0);
        std::fs::write(marker, "completed").unwrap();
    }
    #[test]
    fn shared_heap_isolated_opaque_refusal_and_never_raise_or_reset() {
        const CHILD: &str = "ORCH_TEST_SHARED_HEAP_CHILD";
        const TEST: &str =
            "sqlite::heap::tests::shared_heap_isolated_opaque_refusal_and_never_raise_or_reset";
        const DONE: &str = "heap-assertions-completed";
        let Some(marker) = isolated_child(CHILD, TEST, DONE) else {
            return;
        };
        use crate::import::memory::{Budget, Mechanism};
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("large-key.db");
        {
            let c = Connection::open(&path).unwrap();
            c.execute_batch("CREATE TABLE daemon_config(key TEXT PRIMARY KEY,value TEXT); INSERT INTO daemon_config VALUES(hex(zeroblob(4194304)),'x');").unwrap();
        }
        let budget = Budget::new(Default::default());
        let initial = budget.remaining().unwrap();
        let sample = SqliteMemory::new(budget.clone()).unwrap();
        let overhead = initial - budget.remaining().unwrap() - super::super::growth::HEAP;
        drop(sample);
        assert_eq!(
            budget.remaining().unwrap(),
            initial - super::super::growth::HEAP
        );
        // The small invocation can install its own lower cap; the first
        // invocation still retains its original heap charge.
        let small = Budget::new((overhead + 4_194_304).to_string().parse().unwrap());
        let memory = SqliteMemory::new(small.clone()).unwrap();
        assert_eq!(memory.heap_bytes(), 4_194_304);
        let policy = HeapPolicy::install_with_memory(&memory).unwrap();
        let c = Connection::open(&path).unwrap();
        HeapPolicy::early_connection(&c).unwrap();
        let error = c
            .query_row(
                "SELECT value FROM daemon_config WHERE key=?1",
                ["import:test"],
                |r| r.get::<_, String>(0),
            )
            .unwrap_err();
        assert_eq!(
            error.sqlite_error_code(),
            Some(rusqlite::ErrorCode::OutOfMemory)
        );
        memory.observe(&SqliteError::Sql(error));
        assert_eq!(small.failure().unwrap().observed, None);
        assert_eq!(small.failure().unwrap().mechanism, Mechanism::SqliteHeap);
        assert_eq!(
            c.query_row("SELECT 1", [], |r| r.get::<_, i64>(0)).unwrap(),
            1
        );
        let limit: i64 = c
            .pragma_query_value(None, "hard_heap_limit", |r| r.get(0))
            .unwrap();
        c.close().unwrap();
        drop(policy);
        let default = HeapPolicy::install().unwrap();
        let control = Connection::open_in_memory().unwrap();
        assert_eq!(
            control
                .pragma_query_value(None, "hard_heap_limit", |r| r.get::<_, i64>(0))
                .unwrap(),
            limit
        );
        drop(default);
        assert_eq!(
            control
                .pragma_query_value(None, "hard_heap_limit", |r| r.get::<_, i64>(0))
                .unwrap(),
            limit
        );
        std::fs::write(&marker, DONE).unwrap();
    }
}
