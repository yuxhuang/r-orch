use std::sync::Arc;

use orch_core::store::{
    self, Caller, CommitEvidence, Lane, Principal, ReadSnapshot, Storage, WriteWork,
};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_infra::storage::v2::FileStorage;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::handshake::{Caller as SessionCaller, CallerKind, Session, SessionMode};

use super::{Authority, OpContext};

pub(super) const PROJECT: &str = "project";

pub(super) fn owner(project: &str) -> Caller {
    Caller {
        principal: Principal::Owner {
            identity: "owner".into(),
        },
        project: project.into(),
    }
}

pub(super) fn worker() -> Caller {
    Caller {
        principal: Principal::Worker {
            identity: "worker".into(),
        },
        project: PROJECT.into(),
    }
}

pub(super) fn task() -> Caller {
    Caller {
        principal: Principal::Task {
            identity: "task".into(),
            task: "tsk_1".into(),
            run: "run_1".into(),
            lineage: "lineage".into(),
            epoch: 1,
        },
        project: PROJECT.into(),
    }
}

pub(super) fn session(kind: CallerKind, mode: SessionMode) -> OpContext {
    OpContext::new(Session {
        caller: SessionCaller {
            kind,
            agent_id: None,
            pid: None,
        },
        mode,
    })
}

pub(super) fn authority<'a>(caller: &'a Caller, session: &'a OpContext) -> Authority<'a> {
    Authority {
        project: PROJECT,
        caller,
        session: Some(session),
        lease: None,
    }
}

pub(super) fn assert_refused<T: std::fmt::Debug>(result: Result<T, ErrorBody>) {
    let error = result.unwrap_err();
    assert_eq!(error.code, ErrorCode::NotPermitted);
    assert_eq!(error.execution, Execution::NotExecuted);
}

pub(super) fn storages(root: &tempfile::TempDir) -> [Box<dyn Storage>; 2] {
    let data = DataDir::acquire(
        &root.path().join("sqlite"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    [
        Box::new(FileStorage::new(root.path().join("files"))),
        Box::new(SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap()),
    ]
}

/// Authorization refusals must never reach a port entry.
pub(super) struct Untouched;

#[async_trait::async_trait]
impl Storage for Untouched {
    async fn read(&self, _: Caller) -> store::Result<Box<dyn ReadSnapshot>> {
        panic!("opened a snapshot for a refused call");
    }

    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> store::Result<()> {
        panic!("admitted a write for a refused call");
    }

    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> store::Result<()> {
        panic!("admitted a daemon-owned write for a refused call");
    }
}
