//! Switched-off T23 restore: the listener observation of R138 step 1. Nothing
//! calls this.
//!
//! It looks for the destination's daemon at every endpoint that the destination
//! itself gives: the default socket or its long-path fallback, an explicit
//! socket and the published record. No endpoint comes from a backup. Every
//! candidate is checked before the first is observed, nothing on disk changes,
//! and what cannot be established refuses.
//!
//! It is one observation. It does not exclude a daemon that starts after it, an
//! older daemon that takes no SQLite lock included.

use crate::DaemonError;
use crate::discovery::{self, SocketState};
use std::collections::BTreeSet;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

/// Why the restore may not go on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum ListenerRefusal {
    #[error("a project listener is still running; stop it first")]
    Running,
    #[error("cannot prove that the project listener is stopped")]
    Unproven,
}

/// `project` is the restore's destination, `explicit` the socket named for its
/// daemon (`ORCH_SOCKET`) and `tmpdir` the directory that holds its long-path
/// fallback. `probe` is [`discovery::classify_socket`] outside tests; any error
/// of its own refuses.
pub(crate) async fn require_no_listener<E>(
    project: &Path,
    explicit: Option<&Path>,
    tmpdir: &Path,
    mut probe: impl AsyncFnMut(&Path) -> Result<SocketState, E>,
) -> Result<(), ListenerRefusal> {
    for endpoint in endpoints(project, explicit, tmpdir)? {
        match probe(&endpoint).await {
            Ok(SocketState::Absent | SocketState::Stale { .. }) => {}
            Ok(SocketState::Live) => return Err(ListenerRefusal::Running),
            Ok(SocketState::Indeterminate(_) | SocketState::Unsafe(_)) | Err(_) => {
                return Err(ListenerRefusal::Unproven);
            }
        }
    }
    Ok(())
}

fn endpoints(
    project: &Path,
    explicit: Option<&Path>,
    tmpdir: &Path,
) -> Result<BTreeSet<PathBuf>, ListenerRefusal> {
    let unproven = |_: DaemonError| ListenerRefusal::Unproven;
    // The daemon computes its endpoint from the canonical root.
    let root = project
        .canonicalize()
        .map_err(|_| ListenerRefusal::Unproven)?;
    let record = discovery::read_restore_record(&root).map_err(unproven)?;
    let mut endpoints =
        BTreeSet::from([discovery::endpoint(&root, None, tmpdir).map_err(unproven)?]);
    let recorded = record.as_ref().map(|record| record.socket.as_path());
    for named in explicit.into_iter().chain(recorded) {
        discovery::validate_socket_path(named).map_err(unproven)?;
        endpoints.insert(named.to_owned());
    }
    if endpoints.iter().all(|path| private_or_missing_parent(path)) {
        Ok(endpoints)
    } else {
        Err(ListenerRefusal::Unproven)
    }
}

/// A daemon binds only in a directory that [`discovery::prepare_private_dir`]
/// accepts, so under any other parent an answer proves nothing. A missing
/// parent holds no socket.
fn private_or_missing_parent(endpoint: &Path) -> bool {
    let Some(parent) = endpoint.parent() else {
        return false;
    };
    match std::fs::symlink_metadata(parent) {
        Ok(meta) => {
            meta.is_dir()
                && meta.uid() == nix::unistd::geteuid().as_raw()
                && meta.mode() & 0o077 == 0
        }
        Err(error) => error.kind() == io::ErrorKind::NotFound,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discovery::{discovery_path, endpoint, project_identity};
    use orch_proto::discovery::{DISCOVERY_SCHEMA, DaemonRecord};
    use orch_proto::path::WirePath;
    use std::io;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    fn set_mode(path: &Path, mode: u32) {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    fn make_dir(path: &Path, mode: u32) {
        std::fs::create_dir(path).unwrap();
        set_mode(path, mode);
    }

    /// An invented destination: a project and a private directory for the
    /// sockets that its owner named. No socket is ever made.
    struct Destination {
        _temp: tempfile::TempDir,
        base: PathBuf,
        root: PathBuf,
        sockets: PathBuf,
        tmpdir: PathBuf,
    }

    impl Destination {
        fn new() -> Self {
            let temp = tempfile::tempdir().unwrap();
            let base = temp.path().canonicalize().unwrap();
            let root = base.join("p");
            make_dir(&root, 0o700);
            make_dir(&root.join(".orchestry"), 0o700);
            let sockets = base.join("s");
            make_dir(&sockets, 0o700);
            Self {
                _temp: temp,
                tmpdir: base.join("t"),
                base,
                root,
                sockets,
            }
        }

        fn default_endpoint(&self) -> PathBuf {
            endpoint(&self.root, None, &self.tmpdir).unwrap()
        }

        fn publish(&self, socket: &Path) {
            let record = DaemonRecord {
                schema: DISCOVERY_SCHEMA,
                project_root: WirePath::new(&self.root).unwrap(),
                project_id: project_identity(&self.root).unwrap().0,
                socket: WirePath::new(socket).unwrap(),
                pid: 42,
                binary: orch_proto::bounded::BoundedString::new("0.13.0").unwrap(),
                protocol: 1,
                executable: WirePath::new("/bin/orch").unwrap(),
                started_at: orch_proto::bounded::BoundedString::new("now").unwrap(),
                instance: orch_proto::bounded::BoundedString::new("i1").unwrap(),
            };
            self.write_record(&serde_json::to_vec(&record).unwrap());
        }

        fn write_record(&self, bytes: &[u8]) {
            let path = discovery_path(&self.root);
            std::fs::write(&path, bytes).unwrap();
            set_mode(&path, 0o600);
        }

        /// The verdict, and each path that was probed.
        async fn observe(
            &self,
            project: &Path,
            explicit: Option<&Path>,
            mut answer: impl FnMut(&Path) -> io::Result<SocketState>,
        ) -> (Result<(), ListenerRefusal>, Vec<PathBuf>) {
            let mut probed = Vec::new();
            let verdict =
                require_no_listener(project, explicit, &self.tmpdir, async |path: &Path| {
                    probed.push(path.to_owned());
                    answer(path)
                })
                .await;
            (verdict, probed)
        }
    }

    fn absent(_: &Path) -> io::Result<SocketState> {
        Ok(SocketState::Absent)
    }

    fn sorted<const N: usize>(mut paths: [PathBuf; N]) -> Vec<PathBuf> {
        paths.sort();
        paths.to_vec()
    }

    #[tokio::test]
    async fn every_endpoint_of_the_destination_is_probed_once() {
        let destination = Destination::new();
        let root = &destination.root;
        let default = destination.default_endpoint();
        let (verdict, probed) = destination.observe(root, None, absent).await;
        assert_eq!((verdict, probed), (Ok(()), vec![default.clone()]));

        let explicit = destination.sockets.join("e");
        let recorded = destination.sockets.join("r");
        destination.publish(&recorded);
        let (verdict, probed) = destination.observe(root, Some(&explicit), absent).await;
        assert_eq!(verdict, Ok(()));
        assert_eq!(probed, sorted([default.clone(), explicit, recorded]));

        destination.publish(&default);
        let (verdict, probed) = destination.observe(root, Some(&default), absent).await;
        assert_eq!((verdict, probed), (Ok(()), vec![default]));
    }

    #[tokio::test]
    async fn an_alias_of_the_project_is_observed_at_its_canonical_endpoint() {
        let destination = Destination::new();
        let alias = destination.base.join("alias");
        std::os::unix::fs::symlink(&destination.root, &alias).unwrap();
        let (verdict, probed) = destination.observe(&alias, None, absent).await;
        assert_eq!(
            (verdict, probed),
            (Ok(()), vec![destination.default_endpoint()])
        );
    }

    #[tokio::test]
    async fn a_long_project_path_is_observed_at_its_fallback() {
        let destination = Destination::new();
        let root = destination.base.join("p".repeat(100));
        make_dir(&root, 0o700);
        make_dir(&root.join(".orchestry"), 0o700);
        let fallback = endpoint(&root, None, &destination.tmpdir).unwrap();
        assert!(fallback.starts_with(&destination.tmpdir), "{fallback:?}");
        let (verdict, probed) = destination.observe(&root, None, absent).await;
        assert_eq!((verdict, probed), (Ok(()), vec![fallback]));
    }

    #[tokio::test]
    async fn only_an_absent_or_stale_endpoint_passes_and_nothing_is_removed() {
        let destination = Destination::new();
        let socket = destination.sockets.join("r");
        destination.publish(&socket);
        std::fs::write(&socket, b"left alone").unwrap();
        type Answer = fn() -> io::Result<SocketState>;
        let cases: [(Answer, Result<(), ListenerRefusal>); 6] = [
            (|| Ok(SocketState::Absent), Ok(())),
            (|| Ok(SocketState::Stale { dev: 1, ino: 2 }), Ok(())),
            (|| Ok(SocketState::Live), Err(ListenerRefusal::Running)),
            (
                || Ok(SocketState::Indeterminate(io::ErrorKind::PermissionDenied)),
                Err(ListenerRefusal::Unproven),
            ),
            (
                || Ok(SocketState::Unsafe("a regular file")),
                Err(ListenerRefusal::Unproven),
            ),
            (
                || Err(io::Error::other("probe failed")),
                Err(ListenerRefusal::Unproven),
            ),
        ];
        for (index, (answer, expected)) in cases.into_iter().enumerate() {
            let (verdict, probed) = destination
                .observe(&destination.root, None, |path| {
                    if path == socket {
                        answer()
                    } else {
                        Ok(SocketState::Absent)
                    }
                })
                .await;
            assert_eq!(verdict, expected, "case {index}");
            assert!(probed.contains(&socket), "case {index}: {probed:?}");
            assert_eq!(std::fs::read(&socket).unwrap(), b"left alone");
        }
    }

    #[tokio::test]
    async fn an_untrusted_candidate_refuses_before_any_probe() {
        async fn refused(destination: &Destination, explicit: Option<&Path>, case: &str) {
            let (verdict, probed) = destination
                .observe(&destination.root, explicit, absent)
                .await;
            assert_eq!(
                (verdict, probed),
                (Err(ListenerRefusal::Unproven), Vec::new()),
                "{case}"
            );
        }

        let destination = Destination::new();
        destination.write_record(b"{");
        refused(&destination, None, "a malformed record").await;

        let destination = Destination::new();
        refused(&destination, Some(Path::new("relative")), "a relative path").await;

        // A daemon binds only in a private directory of its own.
        let destination = Destination::new();
        let open = destination.base.join("open");
        make_dir(&open, 0o755);
        refused(&destination, Some(&open.join("e")), "an open parent").await;
        destination.publish(&open.join("r"));
        refused(&destination, None, "a record in an open parent").await;

        let destination = Destination::new();
        let link = destination.base.join("link");
        std::os::unix::fs::symlink(&destination.sockets, &link).unwrap();
        refused(&destination, Some(&link.join("e")), "a linked parent").await;

        let destination = Destination::new();
        let file = destination.base.join("file");
        std::fs::write(&file, b"").unwrap();
        set_mode(&file, 0o700);
        refused(
            &destination,
            Some(&file.join("e")),
            "a parent that is a file",
        )
        .await;

        let destination = Destination::new();
        make_dir(&destination.root.join(".orchestry/run"), 0o755);
        refused(&destination, None, "an open run directory").await;

        let destination = Destination::new();
        std::fs::remove_dir(destination.root.join(".orchestry")).unwrap();
        refused(&destination, None, "no state directory").await;
    }

    #[tokio::test]
    async fn a_missing_parent_holds_no_socket_and_is_probed() {
        let destination = Destination::new();
        let explicit = destination.base.join("gone/e");
        let (verdict, probed) = destination
            .observe(&destination.root, Some(&explicit), absent)
            .await;
        assert_eq!(verdict, Ok(()));
        assert_eq!(probed, sorted([destination.default_endpoint(), explicit]));
    }
}
