//! Inactive Linux R85 sampler. Filesystem work stays on two owned threads.

use std::fs::File;
use std::io;
use std::os::fd::AsFd;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use nix::errno::Errno;
use nix::fcntl::{AT_FDCWD, OFlag, OpenHow, ResolveFlag, openat, openat2};
use nix::sys::stat::Mode;
use nix::sys::statvfs::fstatvfs;
use tokio::sync::oneshot;
use tokio::time::{Instant, sleep_until};

/// The two independent filesystems sampled for the disk floor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiskRole {
    Data,
    Workspaces,
}

/// Available space for unprivileged callers and total capacity, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FilesystemSpace {
    pub available_bytes: u64,
    pub total_bytes: u64,
}

#[derive(PartialEq, Eq)]
struct Identity {
    device: u64,
    inode: u64,
}

impl Identity {
    fn read(directory: &File) -> io::Result<Self> {
        let metadata = directory.metadata()?;
        Ok(Self {
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }
}

/// One directory as bound. Its anchor pins the inode against reuse with a new,
/// lock-independent description.
struct Anchor {
    identity: Identity,
    _file: File,
}

impl Anchor {
    fn pin(directory: &impl AsFd) -> io::Result<Self> {
        let flags = OFlag::O_PATH | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC;
        let file = File::from(openat(directory, ".", flags, Mode::empty())?);
        Ok(Self {
            identity: Identity::read(&file)?,
            _file: file,
        })
    }

    fn check(&self, opened: &File) -> io::Result<()> {
        if Identity::read(opened)? != self.identity {
            return Err(unavailable());
        }
        Ok(())
    }
}

/// How a sample opens a directory: afresh, through no symlink.
fn reading() -> OpenHow {
    let flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC | OFlag::O_NOFOLLOW;
    OpenHow::new()
        .flags(flags)
        .resolve(ResolveFlag::RESOLVE_NO_SYMLINKS)
}

/// A trusted directory identity and the absolute path to reopen for samples.
pub struct BoundRoot {
    path: PathBuf,
    /// `None` until a directory bound through its parent has been seen.
    own: Option<Anchor>,
    /// The holding directory of a role bound through it.
    parent: Option<Anchor>,
}

impl BoundRoot {
    /// Bind during setup from a caller-owned trusted directory descriptor.
    /// This synchronous operation opens a fresh identity anchor.
    pub fn new(path: PathBuf, trusted: &impl AsFd) -> io::Result<Self> {
        if !path.is_absolute() {
            return Err(unavailable());
        }
        let own = Anchor::pin(trusted).map_err(|_| unavailable())?;
        Ok(Self {
            path,
            own: Some(own),
            parent: None,
        })
    }

    /// Bind `name` in the trusted directory at `parent`, whether or not it has
    /// been made. Until it is, a sample measures the parent, on whose
    /// filesystem it would be made. It is held to the identity it has here, or
    /// else to the one the first sample finds: from then on another directory
    /// there, or none, is unavailable.
    pub fn under(parent: PathBuf, name: &str, trusted_parent: &impl AsFd) -> io::Result<Self> {
        let mut parts = Path::new(name).components();
        let single = matches!(
            (parts.next(), parts.next()),
            (Some(Component::Normal(part)), None) if part == name
        );
        if !parent.is_absolute() || !single {
            return Err(unavailable());
        }
        let bound = (|| {
            let holding = Anchor::pin(trusted_parent)?;
            let own = match openat2(trusted_parent, name, reading()) {
                Ok(made) => Some(Anchor::pin(&made)?),
                Err(Errno::ENOENT) => None,
                Err(error) => return Err(error.into()),
            };
            Ok::<_, io::Error>(Self {
                path: parent.join(name),
                own,
                parent: Some(holding),
            })
        })();
        bound.map_err(|_| unavailable())
    }

    fn measure(&mut self, read_space: &Measure) -> io::Result<FilesystemSpace> {
        let Some(own) = &self.own else {
            return self.measure_unmade(read_space);
        };
        let directory = File::from(openat2(AT_FDCWD, self.path.as_path(), reading())?);
        own.check(&directory)?;
        read_space(&directory)
    }

    /// The directory has not been seen: find it beneath its checked parent, and
    /// measure that parent only while it is proved absent.
    fn measure_unmade(&mut self, read_space: &Measure) -> io::Result<FilesystemSpace> {
        let (Some(parent), Some(at), Some(name)) =
            (&self.parent, self.path.parent(), self.path.file_name())
        else {
            return Err(unavailable());
        };
        let holding = File::from(openat2(AT_FDCWD, at, reading())?);
        parent.check(&holding)?;
        match openat2(&holding, name, reading()) {
            Ok(made) => {
                let made = File::from(made);
                self.own = Some(Anchor::pin(&made)?);
                read_space(&made)
            }
            Err(Errno::ENOENT) => read_space(&holding),
            Err(error) => Err(error.into()),
        }
    }
}

type Measure = dyn Fn(&File) -> io::Result<FilesystemSpace> + Send + Sync;
type Body = Box<dyn FnOnce() + Send>;
type Answer = oneshot::Sender<io::Result<FilesystemSpace>>;

enum Command {
    Measure(Answer),
    Stop,
}

/// Which roles have a sampler thread that may still be measuring. A
/// composition makes one, keeps it for as long as it may build samplers and
/// passes it to each, so that an unresolved role is never given a second thread.
#[derive(Clone, Default)]
pub struct SamplerRoles {
    data: Arc<AtomicBool>,
    workspaces: Arc<AtomicBool>,
}

/// One role, held by its thread until the thread's body returns.
struct Serving(Arc<AtomicBool>);

impl Serving {
    fn claim(role: &Arc<AtomicBool>) -> io::Result<Self> {
        if role.swap(true, Ordering::AcqRel) {
            return Err(unavailable());
        }
        Ok(Self(role.clone()))
    }
}

impl Drop for Serving {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

struct Worker {
    path: PathBuf,
    busy: Arc<AtomicBool>,
    stopping: Arc<AtomicBool>,
    commands: SyncSender<Command>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl Worker {
    fn spawn(
        name: &str,
        role: &Arc<AtomicBool>,
        root: BoundRoot,
        stopping: Arc<AtomicBool>,
        read_space: Arc<Measure>,
        spawn: &mut dyn FnMut(&str, Body) -> io::Result<JoinHandle<()>>,
    ) -> io::Result<Self> {
        let (commands, pending) = mpsc::sync_channel(1);
        let busy = Arc::new(AtomicBool::new(false));
        let path = root.path.clone();
        let serving = Serving::claim(role)?;
        let worker_busy = busy.clone();
        let worker_stopping = stopping.clone();
        let handle = spawn(
            name,
            Box::new(move || {
                let _serving = serving;
                run(pending, root, &worker_busy, &worker_stopping, &*read_space);
            }),
        )
        .map_err(|_| unavailable())?;
        Ok(Self {
            path,
            busy,
            stopping,
            commands,
            thread: Mutex::new(Some(handle)),
        })
    }

    fn request(&self) -> io::Result<oneshot::Receiver<io::Result<FilesystemSpace>>> {
        if self.stopping.load(Ordering::Acquire) || self.busy.swap(true, Ordering::AcqRel) {
            return Err(unavailable());
        }
        let (answer, answered) = oneshot::channel();
        if self.commands.try_send(Command::Measure(answer)).is_err() {
            self.busy.store(false, Ordering::Release);
            return Err(unavailable());
        }
        Ok(answered)
    }

    fn stop(&self) {
        self.stopping.store(true, Ordering::Release);
        // If the mailbox is full, its pending request already wakes the
        // worker. The worker checks the stop flag before opening anything.
        let _ = self.commands.try_send(Command::Stop);
    }

    fn join_finished(&self) -> bool {
        let mut thread = self.thread.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(handle) = thread.take_if(|handle| handle.is_finished()) {
            let _ = handle.join();
        }
        thread.is_none()
    }

    /// Stop and join a worker that was never asked to measure.
    fn discard(mut self) {
        self.stop();
        let thread = self
            .thread
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(idle) = thread.take() {
            let _ = idle.join();
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.stop();
        let thread = self
            .thread
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(handle) = thread.take() {
            if handle.is_finished() {
                let _ = handle.join();
            } else {
                // The owner normally stays alive through join. If shutdown
                // drops it early, retain the unresolved handle until exit.
                // Its role stays claimed until its body returns.
                let _ = Box::leak(Box::new(handle));
            }
        }
    }
}

fn run(
    pending: Receiver<Command>,
    mut root: BoundRoot,
    busy: &AtomicBool,
    stopping: &AtomicBool,
    read_space: &Measure,
) {
    while let Ok(Command::Measure(answer)) = pending.recv() {
        if stopping.load(Ordering::Acquire) {
            break;
        }
        let measured = root.measure(read_space).map_err(|_| unavailable());
        // The fresh descriptor has closed. A dropped waiter could not have
        // freed this claim, and a new waiter gets a different response channel.
        busy.store(false, Ordering::Release);
        let _ = answer.send(measured);
    }
}

/// Owns one sampler thread per role. Share this owner across disk consumers.
pub struct DiskSampler {
    workers: [Worker; 2],
}

impl DiskSampler {
    /// Start the permanent workers for the two distinct bound paths. Refused
    /// while an earlier sampler's thread still holds either of `roles`.
    pub fn new(roles: &SamplerRoles, data: BoundRoot, workspaces: BoundRoot) -> io::Result<Self> {
        Self::with_measure(roles, data, workspaces, read_space)
    }

    fn with_measure(
        roles: &SamplerRoles,
        data: BoundRoot,
        workspaces: BoundRoot,
        measure: impl Fn(&File) -> io::Result<FilesystemSpace> + Send + Sync + 'static,
    ) -> io::Result<Self> {
        Self::with_threads(roles, data, workspaces, measure, |name, body| {
            thread::Builder::new().name(name.into()).spawn(body)
        })
    }

    fn with_threads(
        roles: &SamplerRoles,
        data: BoundRoot,
        workspaces: BoundRoot,
        measure: impl Fn(&File) -> io::Result<FilesystemSpace> + Send + Sync + 'static,
        mut spawn: impl FnMut(&str, Body) -> io::Result<JoinHandle<()>>,
    ) -> io::Result<Self> {
        if data.path == workspaces.path {
            return Err(unavailable());
        }
        let stopping = Arc::new(AtomicBool::new(false));
        let measure: Arc<Measure> = Arc::new(measure);
        let data = Worker::spawn(
            "orch-disk-data",
            &roles.data,
            data,
            stopping.clone(),
            measure.clone(),
            &mut spawn,
        )?;
        let second = Worker::spawn(
            "orch-disk-workspaces",
            &roles.workspaces,
            workspaces,
            stopping,
            measure,
            &mut spawn,
        );
        match second {
            Ok(workspaces) => Ok(Self {
                workers: [data, workspaces],
            }),
            Err(error) => {
                data.discard();
                Err(error)
            }
        }
    }

    /// Await a fresh sample of one bound path. The caller applies its deadline.
    /// Dropping this waiter discards its answer and leaves the call owned.
    pub async fn sample(&self, path: &Path) -> io::Result<FilesystemSpace> {
        let worker = self
            .workers
            .iter()
            .find(|worker| worker.path == path)
            .ok_or_else(unavailable)?;
        worker.request()?.await.map_err(|_| unavailable())?
    }

    /// Close admission and signal both workers without waiting for either.
    pub fn stop(&self) {
        for worker in &self.workers {
            worker.stop();
        }
    }

    /// Join stopped workers through the shared shutdown deadline. A role is
    /// reported unfinished while its thread's body runs, and so while its call
    /// is outstanding. Keep this owner alive while roles are unfinished.
    ///
    /// The deadline does not bound the join of a returned body: that join still
    /// waits for the thread to exit, holding no call, descriptor or role.
    pub async fn join_until(&self, deadline: Instant) -> Vec<DiskRole> {
        self.stop();
        loop {
            let unfinished: Vec<_> = [DiskRole::Data, DiskRole::Workspaces]
                .into_iter()
                .zip(&self.workers)
                .filter_map(|(role, worker)| (!worker.join_finished()).then_some(role))
                .collect();
            let now = Instant::now();
            if unfinished.is_empty() || now >= deadline {
                return unfinished;
            }
            // `is_finished` says that the body returned, not that the thread
            // has exited.
            sleep_until(deadline.min(now + Duration::from_millis(1))).await;
        }
    }
}

fn read_space(directory: &File) -> io::Result<FilesystemSpace> {
    let stat = fstatvfs(directory)?;
    from_blocks(stat.fragment_size(), stat.blocks_available(), stat.blocks())
}

fn from_blocks(
    unit: impl Into<u64>,
    available: impl Into<u64>,
    total: impl Into<u64>,
) -> io::Result<FilesystemSpace> {
    let (unit, available, total) = (unit.into(), available.into(), total.into());
    if unit == 0 || available > total {
        return Err(unavailable());
    }
    Ok(FilesystemSpace {
        available_bytes: available.checked_mul(unit).ok_or_else(unavailable)?,
        total_bytes: total.checked_mul(unit).ok_or_else(unavailable)?,
    })
}

fn unavailable() -> io::Error {
    io::Error::other("disk measurement unavailable")
}

#[cfg(test)]
mod tests {
    use std::fs::{self, File};
    use std::os::unix::fs::symlink;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    use futures::poll;
    use nix::fcntl::{Flock, FlockArg};
    use tokio::time::{Instant, timeout};

    use super::*;
    use std::sync::atomic::AtomicBool;

    const PATIENCE: Duration = Duration::from_secs(3);
    const DATA: FilesystemSpace = FilesystemSpace {
        available_bytes: 11,
        total_bytes: 100,
    };
    const WORKSPACES: FilesystemSpace = FilesystemSpace {
        available_bytes: 29,
        total_bytes: 201,
    };

    struct Project {
        temp: tempfile::TempDir,
        paths: [PathBuf; 2],
    }

    impl Project {
        fn new() -> Self {
            let temp = tempfile::tempdir().expect("invented project");
            let paths = ["data", "workspaces"].map(|role| temp.path().join(role));
            for path in &paths {
                fs::create_dir(path).expect("invented role directory");
            }
            Self { temp, paths }
        }

        fn root(&self, index: usize) -> BoundRoot {
            let path = self.paths[index].clone();
            let trusted = File::open(&path).expect("trusted role directory");
            BoundRoot::new(path, &trusted).expect("bind trusted filesystem")
        }

        fn sampler(
            &self,
            measure: impl Fn(&File) -> io::Result<FilesystemSpace> + Send + Sync + 'static,
        ) -> DiskSampler {
            DiskSampler::with_measure(
                &SamplerRoles::default(),
                self.root(0),
                self.root(1),
                measure,
            )
            .expect("start both workers")
        }
    }

    #[tokio::test]
    async fn hung_roles_refuse_simultaneous_consumers_and_recover_after_waiter_drop() {
        let project = Project::new();
        let data = project.root(0).own.expect("bound data").identity;
        let (entered, mut entries) = tokio::sync::mpsc::unbounded_channel();
        let (release_data, data_released) = mpsc::channel();
        let (release_workspaces, workspaces_released) = mpsc::channel();
        let gates = [Mutex::new(data_released), Mutex::new(workspaces_released)];
        let calls = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
        let called = calls.clone();
        let sampler = project.sampler(move |file| {
            let index = usize::from(Identity::read(file)? != data);
            let call = called[index].fetch_add(1, Ordering::Relaxed);
            entered
                .send((index, thread::current().id()))
                .expect("observe worker entry");
            if call == 0 {
                gates[index]
                    .lock()
                    .expect("test gate")
                    .recv_timeout(PATIENCE)
                    .expect("release blocked call");
                return Ok(FilesystemSpace {
                    available_bytes: 0,
                    total_bytes: 1,
                });
            }
            Ok([DATA, WORKSPACES][index])
        });

        let [mut data_waiter, mut workspace_waiter] = project
            .paths
            .each_ref()
            .map(|path| Box::pin(sampler.sample(path)));
        assert!(poll!(data_waiter.as_mut()).is_pending());
        assert!(poll!(workspace_waiter.as_mut()).is_pending());
        let mut started = Vec::new();
        for _ in 0..2 {
            started.push(
                timeout(PATIENCE, entries.recv())
                    .await
                    .expect("worker reached gate")
                    .expect("worker entry"),
            );
        }
        started.sort_by_key(|(role, _)| *role);
        assert_eq!([started[0].0, started[1].0], [0, 1]);
        assert_ne!(started[0].1, started[1].1);

        drop(data_waiter);
        drop(workspace_waiter);
        for path in &project.paths {
            let mut contender = Box::pin(sampler.sample(path));
            assert!(matches!(
                poll!(contender.as_mut()),
                std::task::Poll::Ready(Err(_))
            ));
        }
        assert_eq!(
            calls.each_ref().map(|count| count.load(Ordering::Relaxed)),
            [1, 1]
        );

        release_data.send(()).expect("unblock data");
        release_workspaces.send(()).expect("unblock workspaces");
        // Synchronize with the claim release, after the old handle closes.
        timeout(PATIENCE, async {
            while sampler
                .workers
                .iter()
                .any(|worker| worker.busy.load(Ordering::Acquire))
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("both abandoned calls finished");
        for (index, path) in project.paths.iter().enumerate() {
            assert_eq!(
                timeout(PATIENCE, sampler.sample(path))
                    .await
                    .expect("fresh response")
                    .expect("available"),
                [DATA, WORKSPACES][index]
            );
            assert_eq!(
                entries.recv().await.expect("same worker entered"),
                started[index]
            );
        }
        assert_eq!(
            calls.each_ref().map(|count| count.load(Ordering::Relaxed)),
            [2, 2]
        );
        assert!(
            sampler
                .join_until(Instant::now() + PATIENCE)
                .await
                .is_empty()
        );
    }

    #[tokio::test]
    async fn substituted_directory_and_symlinked_ancestor_are_refused_before_statvfs() {
        let project = Project::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let called = calls.clone();
        let sampler = project.sampler(move |_| {
            called.fetch_add(1, Ordering::Relaxed);
            Ok(DATA)
        });
        let original = project.temp.path().join("original");
        fs::rename(&project.paths[0], &original).expect("keep the original inode live");
        fs::create_dir(&project.paths[0]).expect("replace with a different inode");
        assert!(sampler.sample(&project.paths[0]).await.is_err());
        assert!(sampler.sample(&original).await.is_err());
        assert!(
            sampler
                .join_until(Instant::now() + PATIENCE)
                .await
                .is_empty()
        );

        let alias = project.temp.path().join("alias");
        symlink(project.temp.path(), &alias).expect("symlink ancestor");
        let trusted = File::open(&project.paths[1]).expect("trusted workspaces");
        let alias_path = alias.join("workspaces");
        let root =
            BoundRoot::new(alias_path.clone(), &trusted).expect("bind through original descriptor");
        let called = calls.clone();
        let other =
            DiskSampler::with_measure(&SamplerRoles::default(), project.root(0), root, move |_| {
                called.fetch_add(1, Ordering::Relaxed);
                Ok(WORKSPACES)
            })
            .expect("start both workers");
        assert!(other.sample(&alias_path).await.is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert!(other.join_until(Instant::now() + PATIENCE).await.is_empty());
    }

    #[tokio::test]
    async fn stop_reports_hung_roles_and_the_fresh_handle_has_no_lock_custody() {
        let project = Project::new();
        let [data, workspaces] = &project.paths;
        let locked = Flock::lock(
            File::open(data).expect("lock directory"),
            FlockArg::LockExclusiveNonblock,
        )
        .expect("hold daemon custody on the original description");
        let root = BoundRoot::new(data.clone(), &*locked).expect("bind from the locked descriptor");
        let (entered, observed) = oneshot::channel();
        let entered = Mutex::new(Some(entered));
        let (release, released) = mpsc::channel();
        let released = Mutex::new(released);
        let roles = SamplerRoles::default();
        let sampler = DiskSampler::with_measure(&roles, root, project.root(1), move |file| {
            let sent = Flock::lock(
                file.try_clone()
                    .expect("copy the already-open sample for the witness"),
                FlockArg::LockExclusiveNonblock,
            )
            .expect_err("fresh handle conflicts with daemon custody");
            entered
                .lock()
                .expect("test entry")
                .take()
                .expect("one call")
                .send(sent.1)
                .expect("observe lock result");
            released
                .lock()
                .expect("test gate")
                .recv_timeout(PATIENCE)
                .expect("release statvfs");
            Ok(DATA)
        })
        .expect("start workers");

        let mut waiting = Box::pin(sampler.sample(data));
        assert!(poll!(waiting.as_mut()).is_pending());
        assert_eq!(
            timeout(PATIENCE, observed)
                .await
                .expect("entered kernel seam")
                .expect("lock result"),
            nix::errno::Errno::EWOULDBLOCK
        );
        sampler.stop();
        let unfinished = sampler.join_until(Instant::now()).await;
        assert!(unfinished.contains(&DiskRole::Data));
        let mut after_stop = Box::pin(sampler.sample(workspaces));
        assert!(matches!(
            poll!(after_stop.as_mut()),
            std::task::Poll::Ready(Err(_))
        ));
        assert!(
            Flock::lock(
                File::open(data).expect("check custody"),
                FlockArg::LockExclusiveNonblock
            )
            .is_err()
        );
        drop(locked);
        let _new_owner = Flock::lock(
            File::open(data).expect("independent open"),
            FlockArg::LockExclusiveNonblock,
        )
        .expect("the live sampler does not retain the old lock");
        drop(waiting);
        release.send(()).expect("return from statvfs");
        assert!(
            sampler
                .join_until(Instant::now() + PATIENCE)
                .await
                .is_empty()
        );
    }

    const PARENT: FilesystemSpace = FilesystemSpace {
        available_bytes: 41,
        total_bytes: 301,
    };

    /// A data directory and a state directory whose workspaces directory the
    /// test makes, or not.
    struct Fresh {
        temp: tempfile::TempDir,
        data: PathBuf,
        state: PathBuf,
        workspaces: PathBuf,
    }

    impl Fresh {
        fn new() -> Self {
            let temp = tempfile::tempdir().expect("invented project");
            let data = temp.path().join("data");
            let state = temp.path().join("state");
            let workspaces = state.join("workspaces");
            for path in [&data, &state] {
                fs::create_dir(path).expect("invented role directory");
            }
            Self {
                temp,
                data,
                state,
                workspaces,
            }
        }

        fn data_root(&self) -> BoundRoot {
            let trusted = File::open(&self.data).expect("trusted data");
            BoundRoot::new(self.data.clone(), &trusted).expect("bind data")
        }

        fn workspaces_root(&self) -> io::Result<BoundRoot> {
            let trusted = File::open(&self.state).expect("trusted state");
            BoundRoot::under(self.state.clone(), "workspaces", &trusted)
        }

        /// Answers by which directory was opened. Anything that is neither the
        /// data nor the state directory as bound is the workspaces one.
        fn sampler(&self) -> DiskSampler {
            let identity = |path: &Path| {
                Identity::read(&File::open(path).expect("role directory")).expect("identity")
            };
            let (data, state) = (identity(&self.data), identity(&self.state));
            let workspaces = self.workspaces_root().expect("bind workspaces");
            DiskSampler::with_measure(
                &SamplerRoles::default(),
                self.data_root(),
                workspaces,
                move |file| {
                    let opened = Identity::read(file)?;
                    Ok(if opened == data {
                        DATA
                    } else if opened == state {
                        PARENT
                    } else {
                        WORKSPACES
                    })
                },
            )
            .expect("start both workers")
        }
    }

    async fn measured(sampler: &DiskSampler, path: &Path) -> Option<FilesystemSpace> {
        timeout(PATIENCE, sampler.sample(path))
            .await
            .expect("an answer")
            .ok()
    }

    async fn joined(sampler: DiskSampler) {
        assert!(
            sampler
                .join_until(Instant::now() + PATIENCE)
                .await
                .is_empty()
        );
    }

    #[tokio::test]
    async fn an_absent_workspaces_directory_is_measured_through_its_parent_until_it_is_made() {
        let project = Fresh::new();
        let sampler = project.sampler();
        let workspaces = &project.workspaces;
        assert_eq!(measured(&sampler, workspaces).await, Some(PARENT));
        assert_eq!(measured(&sampler, &project.data).await, Some(DATA));

        fs::create_dir(workspaces).expect("first workspace");
        assert_eq!(measured(&sampler, workspaces).await, Some(WORKSPACES));

        // Once seen, neither its absence nor another directory is measured.
        let original = project.temp.path().join("original");
        fs::rename(workspaces, &original).expect("keep the seen inode live");
        assert_eq!(measured(&sampler, workspaces).await, None);
        fs::create_dir(workspaces).expect("another directory");
        assert_eq!(measured(&sampler, workspaces).await, None);
        fs::remove_dir(workspaces).expect("drop the other directory");
        fs::rename(&original, workspaces).expect("put the seen one back");
        assert_eq!(measured(&sampler, workspaces).await, Some(WORKSPACES));
        joined(sampler).await;
    }

    #[tokio::test]
    async fn a_workspaces_directory_present_at_binding_is_held_from_that_binding() {
        let project = Fresh::new();
        fs::create_dir(&project.workspaces).expect("existing workspaces");
        let sampler = project.sampler();
        // Replaced before the first sample.
        fs::rename(&project.workspaces, project.temp.path().join("original"))
            .expect("keep the bound inode live");
        assert_eq!(measured(&sampler, &project.workspaces).await, None);
        fs::create_dir(&project.workspaces).expect("another directory");
        assert_eq!(measured(&sampler, &project.workspaces).await, None);
        joined(sampler).await;
    }

    #[tokio::test]
    async fn links_files_and_a_replaced_parent_are_refused_while_the_directory_is_absent() {
        let project = Fresh::new();
        let sampler = project.sampler();
        let workspaces = &project.workspaces;

        symlink(&project.data, workspaces).expect("link in the way");
        assert_eq!(measured(&sampler, workspaces).await, None);
        assert!(project.workspaces_root().is_err(), "a link was bound");
        fs::remove_file(workspaces).expect("drop the link");

        File::create(workspaces).expect("file in the way");
        assert_eq!(measured(&sampler, workspaces).await, None);
        assert!(project.workspaces_root().is_err(), "a file was bound");
        fs::remove_file(workspaces).expect("drop the file");

        fs::rename(&project.state, project.temp.path().join("original"))
            .expect("keep the bound parent live");
        assert_eq!(measured(&sampler, workspaces).await, None);
        fs::create_dir(&project.state).expect("another parent");
        assert_eq!(measured(&sampler, workspaces).await, None);
        joined(sampler).await;
    }

    #[test]
    fn a_parent_binding_takes_one_name_and_stays_apart_from_the_data_root() {
        let project = Fresh::new();
        let trusted = File::open(project.temp.path()).expect("trusted parent");
        let under = |name: &str| BoundRoot::under(project.temp.path().to_owned(), name, &trusted);
        for name in ["", ".", "..", "state/workspaces", "data/", "/data"] {
            assert!(under(name).is_err(), "{name:?}");
        }
        let same = under("data").expect("bind the data directory by its parent");
        assert!(DiskSampler::new(&SamplerRoles::default(), project.data_root(), same).is_err());
    }

    fn threads(name: &str, body: Body) -> io::Result<JoinHandle<()>> {
        thread::Builder::new().name(name.into()).spawn(body)
    }

    #[test]
    fn a_failed_second_spawn_joins_the_first_worker_before_returning() {
        let project = Project::new();
        let ended = Arc::new(AtomicBool::new(false));
        let mut calls = 0;
        let observed = ended.clone();
        let roles = SamplerRoles::default();
        let failed = DiskSampler::with_threads(
            &roles,
            project.root(0),
            project.root(1),
            read_space,
            move |name, body| {
                calls += 1;
                if calls == 2 {
                    return Err(io::Error::other("no more threads"));
                }
                let ended = observed.clone();
                threads(
                    name,
                    Box::new(move || {
                        body();
                        // Only a join can see this set on return.
                        thread::sleep(Duration::from_millis(100));
                        ended.store(true, Ordering::Release);
                    }),
                )
            },
        );
        assert!(failed.is_err());
        assert!(ended.load(Ordering::Acquire), "the first worker was left");
        DiskSampler::new(&roles, project.root(0), project.root(1))
            .expect("nothing is left to refuse on");
    }

    #[tokio::test]
    async fn a_role_is_refused_a_second_sampler_until_its_thread_returns() {
        let project = Project::new();
        let roles = SamplerRoles::default();
        let (entered, observed) = oneshot::channel();
        let entered = Mutex::new(Some(entered));
        let (release, released) = mpsc::channel::<()>();
        let released = Mutex::new(released);
        let measure = move |_: &File| {
            if let Some(entered) = entered.lock().expect("test entry").take() {
                entered.send(()).expect("observe entry");
                released
                    .lock()
                    .expect("test gate")
                    .recv_timeout(PATIENCE)
                    .expect("release statvfs");
            }
            Ok(DATA)
        };
        let sampler = DiskSampler::with_measure(&roles, project.root(0), project.root(1), measure)
            .expect("start both workers");
        let again = || DiskSampler::new(&roles, project.root(0), project.root(1));
        assert!(again().is_err(), "two live samplers over one role");

        let mut waiting = Box::pin(sampler.sample(&project.paths[0]));
        assert!(poll!(waiting.as_mut()).is_pending());
        timeout(PATIENCE, observed)
            .await
            .expect("entered kernel seam")
            .expect("entry");
        drop(waiting);
        drop(sampler);
        assert!(again().is_err(), "an unresolved thread was replaced");

        release.send(()).expect("return from statvfs");
        timeout(PATIENCE, async {
            while again().is_err() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("a returned thread frees its role");
    }

    #[tokio::test]
    async fn every_outstanding_role_is_reported_at_the_one_shared_deadline() {
        let project = Project::new();
        let data = project.root(0).own.expect("bound data").identity;
        let (entered, mut entries) = tokio::sync::mpsc::unbounded_channel();
        let (release_data, data_released) = mpsc::channel::<()>();
        let (release_workspaces, workspaces_released) = mpsc::channel::<()>();
        let gates = [Mutex::new(data_released), Mutex::new(workspaces_released)];
        let sampler = project.sampler(move |file| {
            let index = usize::from(Identity::read(file)? != data);
            entered.send(()).expect("observe entry");
            gates[index]
                .lock()
                .expect("test gate")
                .recv_timeout(PATIENCE)
                .expect("release statvfs");
            Ok(DATA)
        });
        let mut waiters = project
            .paths
            .each_ref()
            .map(|path| Box::pin(sampler.sample(path)));
        for waiter in &mut waiters {
            assert!(poll!(waiter.as_mut()).is_pending());
        }
        for _ in 0..2 {
            timeout(PATIENCE, entries.recv())
                .await
                .expect("worker reached gate")
                .expect("worker entry");
        }
        drop(waiters);

        let started = Instant::now();
        let unfinished = sampler
            .join_until(started + Duration::from_millis(200))
            .await;
        assert_eq!(unfinished, [DiskRole::Data, DiskRole::Workspaces]);
        assert!(started.elapsed() < PATIENCE, "not one shared deadline");

        release_data.send(()).expect("let data return");
        let unfinished = sampler
            .join_until(Instant::now() + Duration::from_millis(200))
            .await;
        assert_eq!(unfinished, [DiskRole::Workspaces]);
        release_workspaces.send(()).expect("let workspaces return");
        joined(sampler).await;
    }

    #[test]
    fn invalid_filesystem_arithmetic_refuses_observation() {
        assert_eq!(
            from_blocks(4_u64, 3_u64, 7_u64).expect("valid"),
            FilesystemSpace {
                available_bytes: 12,
                total_bytes: 28
            }
        );
        assert!(from_blocks(0_u64, 3_u64, 7_u64).is_err());
        assert!(from_blocks(4_u64, 8_u64, 7_u64).is_err());
        assert!(from_blocks(4_u64, 3_u64, u64::MAX).is_err());
    }
}
