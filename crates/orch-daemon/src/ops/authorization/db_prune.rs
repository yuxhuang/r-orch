//! Inactive `db.prune` session binding (T22, R52–R54, R79): `db.prune` is not
//! registered and no connection reaches this.
//!
//! It adds no rule of its own. The session entry decides under
//! [`DaemonOperation::PruneEvents`], and only an admitted call runs the factory
//! that may read or delete events. The matrix restricts admission to writing CLI
//! sessions, for a dry run too.

use orch_core::store::{Caller, Principal};
use orch_proto::error::ErrorBody;

use super::session::{Authenticated, Served, enter};
use super::{Authority, DaemonOperation, Subject};
use crate::ops::OpContext;

pub(crate) mod reply;

/// The owner the schema seeds and the importer writes as.
const LOCAL_OWNER: &str = "local_owner";

/// The `db.prune` authority of one connection. It is bound when it is made,
/// holds no lease and cannot be bound again.
pub(crate) struct DbPruneBinding {
    authenticated: Option<Authenticated>,
}

impl DbPruneBinding {
    /// For the connection's owner, once it has made its own checks of the peer.
    /// `project` is the served one: nothing the peer declares or sends chooses
    /// the identity or the project.
    pub(crate) fn local_owner(connection: &OpContext, project: &str) -> Self {
        Self {
            authenticated: Some(Authenticated {
                session_id: connection.session_id,
                caller: Caller {
                    principal: Principal::Owner {
                        identity: LOCAL_OWNER.into(),
                    },
                    project: project.into(),
                },
                lease: None,
            }),
        }
    }

    /// For the connection's owner, when the connection ends.
    pub(crate) fn retire(&mut self) {
        self.authenticated = None;
    }

    /// `open` runs once for an admitted call, with the authority the matrix
    /// admitted, and not at all for a refused one.
    pub(crate) fn admit<'a, T>(
        &'a self,
        project: &'a str,
        connection: &'a OpContext,
        open: impl FnOnce(Authority<'a>) -> T,
    ) -> Result<T, ErrorBody> {
        // No lease is served, so no expiry is checked and the time is not read.
        let served = Served {
            project,
            lease: None,
            now_ms: 0,
        };
        enter(
            &served,
            connection,
            self.authenticated.as_ref(),
            Subject::Daemon(DaemonOperation::PruneEvents),
            open,
        )
    }
}

#[cfg(all(test, target_os = "linux"))]
impl DbPruneBinding {
    /// A binding holding a record it would not make for itself, so that a test
    /// can put any principal in front of the served runtime.
    pub(super) fn injected(authenticated: Authenticated) -> Self {
        Self {
            authenticated: Some(authenticated),
        }
    }
}

#[cfg(test)]
mod tests {
    use orch_core::store::{Caller, Principal};
    use orch_proto::frame::RequestId;
    use orch_proto::handshake::{CallerKind, SessionMode};
    use orch_proto::ops::OpClass;

    use super::*;
    use crate::ops::authorization::tests::{PROJECT, assert_refused, owner, session, task, worker};

    const KINDS: [CallerKind; 5] = [
        CallerKind::Cli,
        CallerKind::Tui,
        CallerKind::Web,
        CallerKind::Mcp,
        CallerKind::Agent,
    ];
    const MODES: [SessionMode; 3] = [
        SessionMode::Normal,
        SessionMode::ReadOnly,
        SessionMode::AllowDestructive,
    ];
    /// The modes that may change something.
    const WRITING: [SessionMode; 2] = [SessionMode::Normal, SessionMode::AllowDestructive];

    fn local_owner() -> Caller {
        Caller {
            principal: Principal::Owner {
                identity: "local_owner".into(),
            },
            project: PROJECT.into(),
        }
    }

    fn cli() -> OpContext {
        session(CallerKind::Cli, SessionMode::Normal)
    }

    /// A record the binding would not make for itself.
    fn injected(connection: &OpContext, caller: Caller) -> DbPruneBinding {
        DbPruneBinding {
            authenticated: Some(Authenticated {
                session_id: connection.session_id,
                caller,
                lease: None,
            }),
        }
    }

    /// The entry refuses and never calls the factory, so nothing is read or
    /// deleted.
    #[track_caller]
    fn assert_no_factory(
        binding: &DbPruneBinding,
        project: &str,
        connection: &OpContext,
        what: &str,
    ) {
        let mut calls = 0;
        let result = binding.admit(project, connection, |_| calls += 1);
        assert_eq!(calls, 0, "{what} reached the factory");
        assert_refused(result);
    }

    #[test]
    fn the_command_line_enters_once_as_local_owner_with_no_lease() {
        for mode in WRITING {
            // Printed for the case that fails.
            println!("{mode:?}");
            let connection = session(CallerKind::Cli, mode);
            let binding = DbPruneBinding::local_owner(&connection, PROJECT);
            let mut admitted = Vec::new();
            for request in [1, 2] {
                let request = connection.for_request(
                    RequestId(request.try_into().unwrap()),
                    OpClass::Destructive,
                    None,
                );
                binding
                    .admit(PROJECT, &request, |authority| {
                        assert!(authority.lease.is_none());
                        admitted.push(authority.caller.clone());
                    })
                    .unwrap();
            }
            assert_eq!(admitted, [local_owner(), local_owner()]);
        }
    }

    /// Every caller kind in every mode with every principal: the command line's
    /// owner in a writing session is the one way in.
    #[test]
    fn every_other_kind_mode_and_principal_reaches_no_factory() {
        let mut admitted = Vec::new();
        for kind in KINDS {
            for mode in MODES {
                let connection = session(kind, mode);
                let records = [
                    ("owner", local_owner()),
                    ("worker", worker()),
                    ("task", task()),
                    ("foreign owner", owner("other")),
                ];
                for (principal, caller) in records {
                    let what = format!("{kind:?}, {mode:?}, {principal}");
                    let binding = injected(&connection, caller);
                    if kind == CallerKind::Cli && WRITING.contains(&mode) && principal == "owner" {
                        binding.admit(PROJECT, &connection, |_| ()).unwrap();
                        admitted.push(what);
                    } else {
                        assert_no_factory(&binding, PROJECT, &connection, &what);
                    }
                }
            }
        }
        assert_eq!(admitted.len(), WRITING.len(), "{admitted:?}");
    }

    #[test]
    fn another_project_reaches_no_factory() {
        let connection = cli();
        let here = DbPruneBinding::local_owner(&connection, PROJECT);
        assert_no_factory(&here, "other", &connection, "another served project");
        let elsewhere = DbPruneBinding::local_owner(&connection, "other");
        assert_no_factory(
            &elsewhere,
            PROJECT,
            &connection,
            "a binding for another project",
        );
    }

    #[test]
    fn the_binding_of_another_connection_reaches_no_factory() {
        let binding = DbPruneBinding::local_owner(&cli(), PROJECT);
        assert_no_factory(&binding, PROJECT, &cli(), "another connection");
    }

    #[test]
    fn a_retired_binding_reaches_no_factory() {
        let connection = cli();
        let mut binding = DbPruneBinding::local_owner(&connection, PROJECT);
        binding.admit(PROJECT, &connection, |_| ()).unwrap();
        binding.retire();
        assert_no_factory(&binding, PROJECT, &connection, "retired");
        binding.retire();
        assert_no_factory(&binding, PROJECT, &connection, "retired twice");
    }
}
