//! Inactive Linux R85 sampler. Filesystem work stays on two owned threads.

use std::fs::File;
use std::io;
use std::os::fd::AsFd;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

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

/// A trusted directory identity and the absolute path to reopen for samples.
pub struct BoundRoot {
    path: PathBuf,
    identity: Identity,
    // Pin the inode against reuse with a new, lock-independent description.
    _anchor: File,
}

impl BoundRoot {
    /// Bind during setup from a caller-owned trusted directory descriptor.
    /// This synchronous operation opens a fresh identity anchor.
    pub fn new(path: PathBuf, trusted: &impl AsFd) -> io::Result<Self> {
        if !path.is_absolute() {
            return Err(unavailable());
        }
        let flags = OFlag::O_PATH | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC;
        let result = (|| {
            let anchor = File::from(openat(trusted, ".", flags, Mode::empty())?);
            let identity = Identity::read(&anchor)?;
            Ok::<_, io::Error>(Self {
                path,
                identity,
                _anchor: anchor,
            })
        })();
        result.map_err(|_| unavailable())
    }

    fn measure(&self, read_space: &Measure) -> io::Result<FilesystemSpace> {
        let flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC | OFlag::O_NOFOLLOW;
        let how = OpenHow::new()
            .flags(flags)
            .resolve(ResolveFlag::RESOLVE_NO_SYMLINKS);
        let directory = File::from(openat2(AT_FDCWD, self.path.as_path(), how)?);
        if Identity::read(&directory)? != self.identity {
            return Err(unavailable());
        }
        read_space(&directory)
    }
}

type Measure = dyn Fn(&File) -> io::Result<FilesystemSpace> + Send + Sync;
type Answer = oneshot::Sender<io::Result<FilesystemSpace>>;

enum Command {
    Measure(Answer),
    Stop,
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
        root: BoundRoot,
        stopping: Arc<AtomicBool>,
        read_space: Arc<Measure>,
    ) -> io::Result<Self> {
        let (commands, pending) = mpsc::sync_channel(1);
        let busy = Arc::new(AtomicBool::new(false));
        let path = root.path.clone();
        let worker_busy = busy.clone();
        let worker_stopping = stopping.clone();
        let thread = thread::Builder::new()
            .name(name.into())
            .spawn(move || run(pending, root, &worker_busy, &worker_stopping, &*read_space))
            .map_err(|_| unavailable())?;
        Ok(Self {
            path,
            busy,
            stopping,
            commands,
            thread: Mutex::new(Some(thread)),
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
                let _ = Box::leak(Box::new(handle));
            }
        }
    }
}

fn run(
    pending: Receiver<Command>,
    root: BoundRoot,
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
    /// Start the permanent workers for the two distinct bound paths.
    pub fn new(data: BoundRoot, workspaces: BoundRoot) -> io::Result<Self> {
        Self::with_measure(data, workspaces, read_space)
    }

    fn with_measure(
        data: BoundRoot,
        workspaces: BoundRoot,
        measure: impl Fn(&File) -> io::Result<FilesystemSpace> + Send + Sync + 'static,
    ) -> io::Result<Self> {
        if data.path == workspaces.path {
            return Err(unavailable());
        }
        let stopping = Arc::new(AtomicBool::new(false));
        let measure: Arc<Measure> = Arc::new(measure);
        Ok(Self {
            workers: [
                Worker::spawn("orch-disk-data", data, stopping.clone(), measure.clone())?,
                Worker::spawn("orch-disk-workspaces", workspaces, stopping, measure)?,
            ],
        })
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

    /// Join stopped workers through the shared shutdown deadline. Keep this
    /// owner alive while the reported roles are still unfinished.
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
            // Only join a thread whose completion the OS has observed.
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
            DiskSampler::with_measure(self.root(0), self.root(1), measure)
                .expect("start both workers")
        }
    }

    #[tokio::test]
    async fn hung_roles_refuse_simultaneous_consumers_and_recover_after_waiter_drop() {
        let project = Project::new();
        let data = project.root(0).identity;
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
        let other = DiskSampler::with_measure(project.root(0), root, move |_| {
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
        let sampler = DiskSampler::with_measure(root, project.root(1), move |file| {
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
