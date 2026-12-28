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

use crate::discovery::{self, SocketState};
use nix::errno::Errno;
use nix::fcntl::{OFlag, openat};
use nix::sys::stat::Mode;
use std::collections::BTreeSet;
use std::fs::File;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};

/// Why the restore may not go on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum ListenerRefusal {
    #[error("a project listener is still running; stop it first")]
    Running,
    #[error("cannot prove that the project listener is stopped")]
    Unproven,
}

/// `project` is the authorized canonical restore destination, `explicit` its
/// configured socket, and `tmpdir` the directory for the long-path fallback.
/// The observer receives a descriptor-relative pathname for the duration of
/// the call. An endpoint below a proven absent directory needs no observation.
pub(crate) async fn require_no_listener<E>(
    project: &Path,
    explicit: Option<&Path>,
    tmpdir: &Path,
    mut probe: impl AsyncFnMut(&Path) -> Result<SocketState, E>,
) -> Result<(), ListenerRefusal> {
    let root = CheckedDirectory::open(project)?;
    if root.missing {
        return Err(ListenerRefusal::Unproven);
    }
    let (state, record) = discovery::read_restore_record(project, &root.dir)
        .map_err(|_| ListenerRefusal::Unproven)?;
    let state_path = project.join(discovery::STATE_DIR);
    let state = match state {
        Some(dir) => CheckedDirectory {
            dir,
            missing: false,
        },
        // A project that only 1.1 has run may have no state directory, and so
        // no record. Its absence has to be proven and has to hold, as a
        // parent's does.
        None => {
            let absent = CheckedDirectory::open(&state_path)?;
            if !absent.missing {
                return Err(ListenerRefusal::Unproven);
            }
            absent
        }
    };
    let default =
        discovery::endpoint(project, None, tmpdir).map_err(|_| ListenerRefusal::Unproven)?;
    let mut paths = BTreeSet::from([default]);
    paths.extend(explicit.map(Path::to_path_buf));
    paths.extend(record.map(|record| record.socket.as_path().to_path_buf()));
    let endpoints = paths
        .iter()
        .map(|path| CheckedEndpoint::open(path))
        .collect::<Result<Vec<_>, _>>()?;

    root.verify_name(project)?;
    state.verify_name(&state_path)?;
    for endpoint in &endpoints {
        let Some(path) = &endpoint.probe_path else {
            continue;
        };
        match probe(path).await {
            Ok(SocketState::Absent | SocketState::Stale { .. }) => {}
            Ok(SocketState::Live) => return Err(ListenerRefusal::Running),
            Ok(SocketState::Indeterminate(_) | SocketState::Unsafe(_)) | Err(_) => {
                return Err(ListenerRefusal::Unproven);
            }
        }
    }
    for endpoint in &endpoints {
        endpoint.verify()?;
    }
    state.verify_name(&state_path)?;
    root.verify_name(project)
}

struct CheckedEndpoint<'a> {
    parent_path: &'a Path,
    parent: CheckedDirectory,
    probe_path: Option<PathBuf>,
}

impl<'a> CheckedEndpoint<'a> {
    fn open(path: &'a Path) -> Result<Self, ListenerRefusal> {
        discovery::validate_socket_path(path).map_err(|_| ListenerRefusal::Unproven)?;
        let parent_path = path.parent().ok_or(ListenerRefusal::Unproven)?;
        let name = path.file_name().ok_or(ListenerRefusal::Unproven)?;
        if parent_path.join(name).as_os_str() != path.as_os_str() {
            return Err(ListenerRefusal::Unproven);
        }
        let parent = CheckedDirectory::open(parent_path)?;
        let probe_path = if parent.missing {
            None
        } else {
            parent.check_private()?;
            let bound = parent.descriptor_path()?.join(name);
            discovery::validate_socket_path(&bound).map_err(|_| ListenerRefusal::Unproven)?;
            Some(bound)
        };
        Ok(Self {
            parent_path,
            parent,
            probe_path,
        })
    }

    fn verify(&self) -> Result<(), ListenerRefusal> {
        self.parent.verify_name(self.parent_path)?;
        if self.probe_path.is_some() {
            self.parent.check_private()?;
            self.parent.descriptor_path()?;
        }
        Ok(())
    }
}

/// Walk from the filesystem root and hold the final directory, or the
/// directory containing the first missing component. Each name is checked
/// relative to its immediate, already checked parent.
struct CheckedDirectory {
    dir: File,
    missing: bool,
}

impl CheckedDirectory {
    fn open(path: &Path) -> Result<Self, ListenerRefusal> {
        let mut parts = path.components();
        if parts.next() != Some(Component::RootDir)
            || PathBuf::from_iter(path.components()).as_os_str() != path.as_os_str()
            || parts
                .clone()
                .any(|part| !matches!(part, Component::Normal(_)))
        {
            return Err(ListenerRefusal::Unproven);
        }
        let mut dir = File::open("/").map_err(|_| ListenerRefusal::Unproven)?;
        let euid = nix::unistd::geteuid().as_raw();
        let flags = OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC;
        for part in parts {
            let shared = Self::check_owner(&dir, euid)?;
            match openat(&dir, part.as_os_str(), flags, Mode::empty()) {
                Ok(next) => dir = File::from(next),
                // A sticky shared directory protects existing trusted entries.
                // Other users can still fill an empty name there.
                Err(Errno::ENOENT) if !shared => return Ok(Self { dir, missing: true }),
                Err(_) => return Err(ListenerRefusal::Unproven),
            }
        }
        Self::check_owner(&dir, euid)?;
        Ok(Self {
            dir,
            missing: false,
        })
    }

    #[cfg(target_os = "linux")]
    fn descriptor_path(&self) -> Result<PathBuf, ListenerRefusal> {
        use nix::sys::statfs::{PROC_SUPER_MAGIC, statfs};
        use std::os::fd::AsRawFd as _;

        let proc_fds = Path::new("/proc/self/fd");
        let fs = statfs(proc_fds).map_err(|_| ListenerRefusal::Unproven)?;
        if fs.filesystem_type() != PROC_SUPER_MAGIC {
            return Err(ListenerRefusal::Unproven);
        }
        let path = proc_fds.join(self.dir.as_raw_fd().to_string());
        let resolved = path.metadata().map_err(|_| ListenerRefusal::Unproven)?;
        if !self.matches(&resolved)? {
            return Err(ListenerRefusal::Unproven);
        }
        Ok(path)
    }

    #[cfg(not(target_os = "linux"))]
    fn descriptor_path(&self) -> Result<PathBuf, ListenerRefusal> {
        Err(ListenerRefusal::Unproven)
    }

    fn check_private(&self) -> Result<(), ListenerRefusal> {
        let meta = self.dir.metadata().map_err(|_| ListenerRefusal::Unproven)?;
        if meta.uid() != nix::unistd::geteuid().as_raw() || meta.mode() & 0o077 != 0 {
            return Err(ListenerRefusal::Unproven);
        }
        Ok(())
    }

    fn check_owner(dir: &File, euid: u32) -> Result<bool, ListenerRefusal> {
        let meta = dir.metadata().map_err(|_| ListenerRefusal::Unproven)?;
        let shared = meta.mode() & 0o022 != 0;
        if (meta.uid() != euid && meta.uid() != 0)
            || (shared && (meta.uid() != 0 || meta.mode() & 0o1000 == 0))
        {
            return Err(ListenerRefusal::Unproven);
        }
        Ok(shared)
    }

    fn verify_name(&self, path: &Path) -> Result<(), ListenerRefusal> {
        let current = Self::open(path)?;
        let named = current
            .dir
            .metadata()
            .map_err(|_| ListenerRefusal::Unproven)?;
        if self.missing != current.missing || !self.matches(&named)? {
            return Err(ListenerRefusal::Unproven);
        }
        Ok(())
    }

    fn matches(&self, named: &std::fs::Metadata) -> Result<bool, ListenerRefusal> {
        let held = self.dir.metadata().map_err(|_| ListenerRefusal::Unproven)?;
        Ok((held.dev(), held.ino()) == (named.dev(), named.ino()))
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::discovery::{discovery_path, endpoint, project_identity};
    use orch_proto::discovery::{DISCOVERY_SCHEMA, DaemonRecord};
    use orch_proto::path::WirePath;
    use std::io::{self, Write};
    use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
    use std::path::PathBuf;

    fn set_mode(path: &Path, mode: u32) {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
            .expect("set the fixture mode");
    }

    fn make_dir(path: &Path, mode: u32) {
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(path)
            .expect("create the fixture directory");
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
            let temp = tempfile::Builder::new()
                .permissions(std::fs::Permissions::from_mode(0o700))
                .tempdir()
                .expect("create the invented destination");
            set_mode(temp.path(), 0o700);
            let base = temp
                .path()
                .canonicalize()
                .expect("resolve the invented destination");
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
            endpoint(&self.root, None, &self.tmpdir).expect("compute the default endpoint")
        }

        fn create_run_dir(&self) {
            make_dir(
                self.default_endpoint()
                    .parent()
                    .expect("the default endpoint has a parent"),
                0o700,
            );
        }

        fn publish(&self, socket: &Path) {
            let record = DaemonRecord {
                schema: DISCOVERY_SCHEMA,
                project_root: WirePath::new(&self.root).expect("encode the invented project root"),
                project_id: project_identity(&self.root)
                    .expect("identify the invented project")
                    .0,
                socket: WirePath::new(socket).expect("encode the recorded endpoint"),
                pid: 42,
                binary: orch_proto::bounded::BoundedString::new("0.13.0")
                    .expect("encode the fixture version"),
                protocol: 1,
                executable: WirePath::new("/bin/orch").expect("encode the unused executable path"),
                started_at: orch_proto::bounded::BoundedString::new("now")
                    .expect("encode the fixture start time"),
                instance: orch_proto::bounded::BoundedString::new("i1")
                    .expect("encode the fixture instance"),
            };
            self.write_record(&serde_json::to_vec(&record).expect("encode the discovery record"));
        }

        fn write_record(&self, bytes: &[u8]) {
            let path = discovery_path(&self.root);
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o600)
                .open(path)
                .expect("open the fixture record for writing");
            file.set_permissions(std::fs::Permissions::from_mode(0o600))
                .expect("set the fixture record mode independently of the umask");
            file.write_all(bytes).expect("write the discovery fixture");
        }

        async fn assert_observation(
            &self,
            project: &Path,
            explicit: Option<&Path>,
            expected: &Path,
        ) {
            let observed = self.observe(project, explicit, absent).await;
            assert_eq!(observed, (Ok(()), vec![expected.to_path_buf()]));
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
                    let parent = path.parent().expect("the observer receives a parent");
                    let name = path
                        .file_name()
                        .expect("the observer receives a socket name");
                    let original = parent.canonicalize()?.join(name);
                    probed.push(original.clone());
                    answer(&original)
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
        destination.create_run_dir();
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
    async fn a_destination_alias_is_refused_without_observation() {
        let destination = Destination::new();
        destination.create_run_dir();
        destination
            .assert_observation(&destination.root, None, &destination.default_endpoint())
            .await;
        let alias = destination.base.join("alias");
        std::os::unix::fs::symlink(&destination.root, &alias).expect("link the destination alias");
        let (verdict, probed) = destination.observe(&alias, None, absent).await;
        assert_eq!(
            (verdict, probed),
            (Err(ListenerRefusal::Unproven), Vec::new())
        );
    }

    #[tokio::test]
    async fn a_long_project_path_is_observed_at_its_fallback() {
        let destination = Destination::new();
        let root = destination.base.join("p".repeat(100));
        make_dir(&root, 0o700);
        make_dir(&root.join(".orchestry"), 0o700);
        let fallback =
            endpoint(&root, None, &destination.tmpdir).expect("compute the fallback endpoint");
        assert!(fallback.starts_with(&destination.tmpdir), "{fallback:?}");
        make_dir(&destination.tmpdir, 0o700);
        make_dir(
            fallback.parent().expect("fallback has a private parent"),
            0o700,
        );
        let (verdict, probed) = destination.observe(&root, None, absent).await;
        assert_eq!((verdict, probed), (Ok(()), vec![fallback]));
    }

    #[tokio::test]
    async fn only_an_absent_or_stale_endpoint_passes_and_nothing_is_removed() {
        let destination = Destination::new();
        let socket = destination.sockets.join("r");
        destination.publish(&socket);
        std::fs::write(&socket, b"left alone").expect("write the stale socket stand-in");
        set_mode(&socket, 0o600);
        let snapshot = || {
            let bytes = std::fs::read(&socket).expect("the stale socket stand-in still exists");
            let meta = std::fs::symlink_metadata(&socket).expect("stat the stale socket stand-in");
            (bytes, meta.dev(), meta.ino(), meta.mode())
        };
        let before = snapshot();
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
            assert_eq!(snapshot(), before, "case {index} changed the stand-in");
        }
    }

    #[tokio::test]
    async fn an_untrusted_candidate_refuses_before_any_probe() {
        async fn with_observed_default() -> Destination {
            let destination = Destination::new();
            destination.create_run_dir();
            destination
                .assert_observation(&destination.root, None, &destination.default_endpoint())
                .await;
            destination
        }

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

        let destination = with_observed_default().await;
        destination.write_record(b"{");
        refused(&destination, None, "a malformed record").await;

        let destination = with_observed_default().await;
        refused(&destination, Some(Path::new("relative")), "a relative path").await;

        // A daemon binds only in a private directory of its own.
        let destination = with_observed_default().await;
        let open = destination.base.join("open");
        make_dir(&open, 0o755);
        refused(&destination, Some(&open.join("e")), "an open parent").await;
        destination.publish(&open.join("r"));
        refused(&destination, None, "a record in an open parent").await;

        let destination = with_observed_default().await;
        let link = destination.base.join("link");
        std::os::unix::fs::symlink(&destination.sockets, &link).expect("link the endpoint parent");
        refused(&destination, Some(&link.join("e")), "a linked parent").await;

        let destination = with_observed_default().await;
        let file = destination.base.join("file");
        std::fs::write(&file, b"").expect("write the non-directory parent fixture");
        set_mode(&file, 0o700);
        refused(
            &destination,
            Some(&file.join("e")),
            "a parent that is a file",
        )
        .await;

        let destination = Destination::new();
        let explicit = destination.sockets.join("e");
        destination
            .assert_observation(&destination.root, Some(&explicit), &explicit)
            .await;
        make_dir(&destination.root.join(".orchestry/run"), 0o755);
        refused(&destination, Some(&explicit), "an open run directory").await;

        // A file for a state directory proves nothing about a record.
        let odd = destination.base.join("q");
        make_dir(&odd, 0o700);
        std::fs::write(odd.join(".orchestry"), b"").expect("write a file in its place");
        let observed = destination.observe(&odd, Some(&explicit), absent).await;
        assert_eq!(observed, (Err(ListenerRefusal::Unproven), Vec::new()));
    }

    #[tokio::test]
    async fn a_destination_without_a_state_directory_is_observed_and_gets_none() {
        let destination = Destination::new();
        let bare = destination.base.join("q");
        make_dir(&bare, 0o700);
        let explicit = destination.sockets.join("e");

        // Nothing below the absent directory needs observation.
        let observed = destination.observe(&bare, None, absent).await;
        assert_eq!(observed, (Ok(()), Vec::new()));
        // Every other endpoint still does.
        destination
            .assert_observation(&bare, Some(&explicit), &explicit)
            .await;
        let observed = destination
            .observe(&bare, Some(&explicit), |_| Ok(SocketState::Live))
            .await;
        assert_eq!(observed.0, Err(ListenerRefusal::Running));
        assert!(!bare.join(".orchestry").exists());

        // One that appears during the observation was never read.
        let observed = destination
            .observe(&bare, Some(&explicit), |_| {
                make_dir(&bare.join(".orchestry"), 0o700);
                Ok(SocketState::Absent)
            })
            .await;
        assert_eq!(observed, (Err(ListenerRefusal::Unproven), vec![explicit]));
    }

    #[tokio::test]
    async fn unproven_ancestry_refuses_before_any_observation() {
        let destination = Destination::new();
        destination.create_run_dir();
        let outer = destination.base.join("outer");
        make_dir(&outer, 0o700);
        make_dir(&outer.join("private"), 0o700);
        let explicit = outer.join("private/e");
        let observed = destination
            .observe(&destination.root, Some(&explicit), absent)
            .await;
        assert_eq!(
            observed,
            (Ok(()), sorted([destination.default_endpoint(), explicit]))
        );

        let other_root = outer.join("private");
        make_dir(&other_root.join(".orchestry"), 0o700);
        let other_endpoint = endpoint(&other_root, None, &destination.tmpdir)
            .expect("compute the second project's endpoint");
        make_dir(
            other_endpoint.parent().expect("the endpoint has a parent"),
            0o700,
        );
        destination
            .assert_observation(&other_root, None, &other_endpoint)
            .await;

        let alias = destination.base.join("alias");
        std::os::unix::fs::symlink(&outer, &alias).expect("link to the outer directory");

        for candidate in [alias.join("private/e"), alias.join("missing/e")] {
            let observed = destination
                .observe(&destination.root, Some(&candidate), absent)
                .await;
            assert_eq!(observed, (Err(ListenerRefusal::Unproven), Vec::new()));
        }

        set_mode(&outer, 0o770);
        for candidate in [outer.join("private/e"), outer.join("missing/e")] {
            let observed = destination
                .observe(&destination.root, Some(&candidate), absent)
                .await;
            assert_eq!(observed, (Err(ListenerRefusal::Unproven), Vec::new()));
        }

        let observed = destination.observe(&other_root, None, absent).await;
        assert_eq!(observed, (Err(ListenerRefusal::Unproven), Vec::new()));
    }

    #[tokio::test]
    async fn observation_stays_with_the_checked_parent_and_refuses_a_changed_name() {
        let destination = Destination::new();
        let endpoint = destination.sockets.join("e");
        std::fs::write(&endpoint, b"original").expect("write the original endpoint stand-in");
        set_mode(&endpoint, 0o600);
        let moved = destination.base.join("moved");
        let mut calls = 0;
        let verdict = require_no_listener(
            &destination.root,
            Some(&endpoint),
            &destination.tmpdir,
            async |bound: &Path| {
                calls += 1;
                std::fs::rename(&destination.sockets, &moved).expect("move the checked directory");
                make_dir(&destination.sockets, 0o700);
                std::fs::write(&endpoint, b"replacement").expect("write the replacement stand-in");
                set_mode(&endpoint, 0o600);
                assert_eq!(
                    std::fs::read(bound).expect("read through the held directory"),
                    b"original"
                );
                Ok::<_, io::Error>(SocketState::Stale { dev: 1, ino: 2 })
            },
        )
        .await;
        assert_eq!((verdict, calls), (Err(ListenerRefusal::Unproven), 1));
    }

    #[tokio::test]
    async fn a_parent_missing_below_checked_ancestry_needs_no_observation() {
        let destination = Destination::new();
        let explicit = destination.base.join("gone/e");
        let present = destination.sockets.join("e");
        destination
            .assert_observation(&destination.root, Some(&present), &present)
            .await;
        let observed = destination
            .observe(&destination.root, Some(&explicit), absent)
            .await;
        assert_eq!(observed, (Ok(()), Vec::new()));
    }
}
