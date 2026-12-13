//! Observe the accepting foreground child using its retained parent handle.
#![cfg(target_os = "linux")]

use anyhow::{Context, Result, bail, ensure};
use orch_client::Project;
use orch_core::storage::{RunStore, TaskStore};
use orch_domain::{Run, RunStatus, Task, TaskStatus};
use orch_infra::data_dir::{DataDir, Holder, LockKind, paths};
use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
use orch_infra::storage::{FileRunStore, FileTaskStore, Paths};
use orch_proto::{
    BINARY_VERSION, LOCAL_PROTOCOL,
    frame::{ErrFrame, MAX_FRAME_BYTES, RequestId},
    handshake::{
        Caller, CallerKind, HANDSHAKE_TIMEOUT, HandshakeReply, Hello, HelloFrame,
        MAX_HANDSHAKE_BYTES, ProjectId, Reply, STOP_COMPLETION_TIMEOUT, SessionMode, StopState,
        Welcome,
    },
    ndjson::{self, FrameReader},
    path::WirePath,
};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::json;
use std::{
    fs,
    num::NonZeroU64,
    os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{ExitStatus, Stdio},
    time::{Duration, SystemTime},
};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, BufReader},
    net::{UnixListener, UnixStream},
    process::{Child, Command},
    time::{Instant, timeout, timeout_at},
};

const START_TIMEOUT: Duration = Duration::from_secs(15);
const RELEASE_CONTROL: &str = "ORCH_T24_EARLY_RELEASE_CONTROL";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SandboxOk<T> {
    id: RequestId,
    ok: T,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum SandboxReply<T> {
    Ok(SandboxOk<T>),
    Err(ErrFrame),
}

struct Fixture {
    dir: tempfile::TempDir,
    project: Project,
}

/// Create `path` as a 0700 directory whatever the launch umask is: the mode
/// is requested at creation and then set explicitly, because the creation
/// mode alone is masked by the umask.
fn private_dir(path: &Path) -> Result<()> {
    fs::DirBuilder::new().mode(0o700).create(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    Ok(())
}

/// The effective UID of this test process, from its own kernel-owned entry.
fn effective_uid() -> Result<u32> {
    Ok(fs::metadata("/proc/self")?.uid())
}

/// A directory is private when it is the real directory owned by this
/// process's UID with exactly mode 0700.
fn ensure_private_dir(path: &Path) -> Result<()> {
    let meta = fs::symlink_metadata(path)?;
    ensure!(
        meta.is_dir() && meta.uid() == effective_uid()? && meta.mode() & 0o777 == 0o700,
        "{} is not a private 0700 directory owned by this UID: mode {:o}",
        path.display(),
        meta.mode() & 0o777
    );
    Ok(())
}

impl Fixture {
    fn new() -> Result<Self> {
        // The sandbox endpoint is native only inside a private parent, and the
        // ordinary builder creates 0755 under the common umask 022, so the
        // directory is made private explicitly and then verified.
        let dir = tempfile::Builder::new()
            .prefix("t24")
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir()?;
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700))?;
        ensure_private_dir(dir.path())?;
        let root = dir.path().join("p");
        private_dir(&root)?;
        private_dir(&root.join(".orchestry"))?;
        let project = Project::discover(&root, Some(&root))?;
        Ok(Self { dir, project })
    }

    /// The accepting child serves the native sandbox endpoint, not the legacy
    /// foreground daemon: a private parent and a private socket owned by this
    /// UID, and none of the legacy daemon's published state.
    fn ensure_native_endpoint(&self, welcome: &Welcome) -> Result<()> {
        ensure_private_dir(self.dir.path())?;
        ensure_private_dir(&self.project.root)?;
        let socket = fs::symlink_metadata(self.socket())?;
        ensure!(
            socket.file_type().is_socket()
                && socket.uid() == effective_uid()?
                && socket.mode() & 0o077 == 0,
            "the endpoint is not a private socket owned by this UID"
        );
        ensure!(
            !self.project.root.join(".orchestry/daemon.json").exists(),
            "the legacy daemon published its discovery record"
        );
        ensure!(
            welcome.project_root == self.root()? && welcome.project_id == self.project.id,
            "the native endpoint identity is not this project's"
        );
        Ok(())
    }

    fn socket(&self) -> PathBuf {
        self.dir.path().join("s")
    }

    fn command(&self, exe: impl AsRef<Path>) -> Command {
        let mut command = Command::new(exe.as_ref());
        command
            .kill_on_drop(true)
            .env_clear()
            .env("HOME", self.dir.path())
            .env("TMPDIR", self.dir.path())
            .env("XDG_CONFIG_HOME", self.dir.path().join("config"))
            .env("XDG_CACHE_HOME", self.dir.path().join("cache"))
            .env("XDG_DATA_HOME", self.dir.path().join("share"))
            .env("XDG_STATE_HOME", self.dir.path().join("state"))
            .env("XDG_RUNTIME_DIR", self.dir.path())
            .env(
                "ORCHESTRY_GLOBAL_CONFIG_PATH",
                self.dir.path().join("global.yml"),
            )
            .env("ORCH_DATA_HOME", self.data_home())
            .env("ORCH_SOCKET", self.socket())
            .current_dir(&self.project.root);
        command
    }

    fn data_home(&self) -> PathBuf {
        self.dir.path().join("d")
    }

    async fn import(&self) -> Result<PathBuf> {
        let output = timeout(
            START_TIMEOUT,
            self.command(env!("CARGO_BIN_EXE_orch"))
                .args(["import", "--from"])
                .arg(&self.project.root)
                .output(),
        )
        .await??;
        ensure!(output.status.success(), "import: {output:?}");
        let pointer = fs::read_to_string(self.project.root.join(".orch-project"))?;
        Ok(paths::resolve(
            None,
            &self.data_home(),
            pointer
                .strip_suffix('\n')
                .context("invalid imported project pointer")?,
        )?)
    }

    async fn seed_history(&self) -> Result<(Task, Run)> {
        let paths = Paths::new(&self.project.root);
        let task: Task = serde_json::from_value(json!({
            "id": "tsk_history",
            "title": "Imported history",
            "description": "",
            "status": "done",
            "priority": 3,
            "created_at": "2026-12-12T00:00:00.000Z",
            "updated_at": "2026-12-12T00:00:00.000Z",
            "attempts": 1,
            "max_attempts": 3
        }))?;
        let run = Run {
            id: "run_history".into(),
            task_id: task.id.clone(),
            agent_id: "agt_history".into(),
            attempt: 1,
            status: RunStatus::Succeeded,
            started_at: task.created_at.clone(),
            finished_at: Some(task.updated_at.clone()),
            workspace_path: String::new(),
            prompt: String::new(),
            pid: None,
            process_start: None,
            error: None,
            error_kind: None,
            tokens: None,
        };
        FileTaskStore::new(paths.clone()).save(&task).await?;
        FileRunStore::new(paths).save(&run).await?;
        Ok((task, run))
    }

    async fn call<T: DeserializeOwned>(
        &self,
        child: &Child,
        identity: &Welcome,
        op: &str,
        args: serde_json::Value,
    ) -> Result<T> {
        let (mut reader, mut writer, welcome, _) =
            self.exchange(child, self.session_hello()?).await?;
        same_identity(identity, &welcome)?;
        ensure!(welcome.compatible && welcome.stop_state.is_none());
        let id = RequestId(NonZeroU64::MIN);
        timeout(START_TIMEOUT, async {
            let request = json!({"id": id, "req": {"op": op, "args": args}});
            ndjson::write_frame(&mut writer, &request, MAX_FRAME_BYTES).await?;
            match reader
                .read::<SandboxReply<T>>(MAX_FRAME_BYTES)
                .await?
                .context("missing terminal reply")?
            {
                SandboxReply::Ok(reply) => {
                    ensure!(reply.id == id, "native result correlation mismatch");
                    Ok(reply.ok)
                }
                SandboxReply::Err(reply) => {
                    ensure!(reply.id == id, "native error correlation mismatch");
                    bail!("native {op} rejected: {:?}", reply.err);
                }
            }
        })
        .await
        .context("native request deadline")?
    }

    async fn start(&self, label: &str) -> Result<(Child, Welcome)> {
        let stderr_path = self.dir.path().join(format!("{label}.stderr"));
        let mut child = self
            .command(env!("CARGO_BIN_EXE_orch"))
            .args(["daemon", "start", "--dispatch", "off"])
            .stdout(Stdio::piped())
            .stderr(fs::File::create(&stderr_path)?)
            .spawn()?;
        let mut stdout = BufReader::new(child.stdout.take().context("foreground stdout")?);
        let ready = timeout(START_TIMEOUT, async {
            let mut line = String::new();
            ensure!(
                stdout.read_line(&mut line).await? > 0,
                "missing listening line"
            );
            ensure!(line.trim_end() == format!("listening {}", self.socket().display()));
            line.clear();
            ensure!(
                stdout.read_line(&mut line).await? > 0,
                "missing dispatch line"
            );
            ensure!(line.trim_end() == "dispatch off");
            self.session(&child).await
        })
        .await
        .context("foreground readiness timed out")
        .and_then(|result| result);
        let welcome = ready.with_context(|| {
            format!(
                "{label} stderr: {}",
                fs::read_to_string(stderr_path).unwrap_or_default()
            )
        })?;
        self.ensure_native_endpoint(&welcome)?;
        Ok((child, welcome))
    }

    fn root(&self) -> Result<WirePath> {
        Ok(WirePath::new(&self.project.root)?)
    }

    fn session_hello(&self) -> Result<Hello> {
        Ok(Hello::session(
            self.root()?,
            self.project.id,
            &Caller {
                kind: CallerKind::Cli,
                agent_id: None,
                pid: None,
            },
            SessionMode::Normal,
        ))
    }

    async fn session(&self, child: &Child) -> Result<Welcome> {
        let (_, _, welcome, _) = self.exchange(child, self.session_hello()?).await?;
        ensure!(welcome.compatible && welcome.stop_state.is_none());
        ensure!(welcome.protocol == LOCAL_PROTOCOL && welcome.binary.as_str() == BINARY_VERSION);
        Ok(welcome)
    }

    async fn exchange(
        &self,
        child: &Child,
        hello: Hello,
    ) -> Result<(
        FrameReader<BufReader<tokio::net::unix::OwnedReadHalf>>,
        tokio::net::unix::OwnedWriteHalf,
        Welcome,
        Instant,
    )> {
        timeout(HANDSHAKE_TIMEOUT, async {
            let stream = UnixStream::connect(self.socket()).await?;
            let credentials = stream.peer_cred()?;
            // SO_PEERCRED on our own socket pair provides the observer UID.
            let (local, _pair) = UnixStream::pair()?;
            ensure!(
                credentials.uid() == local.peer_cred()?.uid(),
                "foreign peer UID"
            );
            let kernel_pid = credentials
                .pid()
                .and_then(|pid| u32::try_from(pid).ok())
                .filter(|pid| *pid > 0)
                .context("missing kernel peer PID")?;
            ensure!(
                child.id() == Some(kernel_pid),
                "peer is not the direct child"
            );
            let (reader, mut writer) = stream.into_split();
            let mut reader = FrameReader::new(BufReader::new(reader));
            ndjson::write_frame(&mut writer, &HelloFrame { hello }, MAX_HANDSHAKE_BYTES).await?;
            let welcome = read_welcome(&mut reader).await?;
            let received = Instant::now();
            ensure!(welcome.pid == kernel_pid && welcome.project_id == self.project.id);
            ensure!(welcome.project_root == self.root()?);
            Ok((reader, writer, welcome, received))
        })
        .await
        .context("hello deadline")?
    }

    async fn stop(&self, child: &mut Child, identity: &Welcome) -> Result<ExitStatus> {
        let (mut reader, writer, accepted, received) = self
            .exchange(child, Hello::stop(self.root()?, self.project.id))
            .await?;
        let deadline = received + STOP_COMPLETION_TIMEOUT;
        ensure!(
            accepted.stop_state == Some(StopState::Accepted),
            "missing Stop Accepted"
        );
        same_identity(identity, &accepted)?;
        eprintln!("Stop Accepted at {:?}: {accepted:?}", SystemTime::now());
        let completed = timeout_at(deadline, read_welcome(&mut reader))
            .await
            .context("StopTimeout while awaiting Completed")??;
        ensure!(
            completed.stop_state == Some(StopState::Completed),
            "missing Stop Completed"
        );
        same_identity(&accepted, &completed)?;
        eprintln!(
            "Stop Completed after {:?}: {completed:?}",
            received.elapsed()
        );
        drop(reader);
        drop(writer);
        let status = timeout_at(deadline, child.wait())
            .await
            .context("StopTimeout while awaiting accepting child exit")??;
        ensure!(
            Instant::now() <= deadline,
            "StopTimeout while awaiting accepting child exit"
        );
        ensure!(status.success(), "accepting child exited {status}");
        eprintln!(
            "accepting child reaped after {:?}: {status}",
            received.elapsed()
        );
        Ok(status)
    }
}

fn same_identity(expected: &Welcome, actual: &Welcome) -> Result<()> {
    ensure!(
        actual.project_id == expected.project_id
            && actual.project_root == expected.project_root
            && actual.instance == expected.instance
            && actual.pid == expected.pid,
        "Stop identity changed",
    );
    Ok(())
}

async fn read_welcome<R: AsyncBufRead + Unpin>(reader: &mut FrameReader<R>) -> Result<Welcome> {
    let reply: HandshakeReply = reader
        .read(MAX_HANDSHAKE_BYTES)
        .await?
        .context("missing reply")?;
    match reply.into_reply() {
        Some(Reply::Welcome(welcome)) => Ok(welcome),
        Some(Reply::Reject(reject)) => bail!(
            "Stop or session rejected: {:?}: {}",
            reject.code,
            reject.message.as_str()
        ),
        None => bail!("invalid reply envelope"),
    }
}

fn locked_holder(data: &Path, welcome: &Welcome) -> Result<Holder> {
    let lock = data.join("orch.lock");
    let holder: Holder = serde_json::from_slice(&fs::read(&lock)?)?;
    ensure!(matches!(holder.kind, LockKind::Daemon) && holder.pid == welcome.pid);
    ensure!(
        holds_exclusive_lock(&lock, welcome.pid)?,
        "matching exclusive flock not held by child {}",
        welcome.pid
    );
    Ok(holder)
}

fn holds_exclusive_lock(lock: &Path, pid: u32) -> Result<bool> {
    let inode = fs::metadata(lock)?;
    let proc = PathBuf::from(format!("/proc/{pid}"));
    for fd in fs::read_dir(proc.join("fd"))? {
        let fd = fd?;
        let Ok(meta) = fs::metadata(fd.path()) else {
            continue;
        };
        if meta.dev() == inode.dev() && meta.ino() == inode.ino() {
            let info = fs::read_to_string(proc.join("fdinfo").join(fd.file_name()))?;
            if info.lines().any(|line| {
                let fields: Vec<_> = line.split_whitespace().collect();
                matches!(fields.as_slice(), ["lock:", _, "FLOCK", _, "WRITE", owner, ..]
                    if owner.parse::<u32>() == Ok(pid))
            }) {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn compare_database(data: &Path, project: &str, task: &Task, runs: &[Run]) -> Result<()> {
    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "2026-12-12T00:00:00.000Z".into(),
        binary_version: BINARY_VERSION.into(),
        executable: std::env::current_exe()?.display().to_string(),
    };
    let data = DataDir::acquire(data, &holder)?;
    let db = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)?;
    let stored: (String, String, u32) = db.query_row(
        "SELECT title, status, attempts FROM tasks WHERE project_id = ?1 AND id = ?2",
        [project, &task.id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    ensure!(
        stored
            == (
                task.title.clone(),
                task.status.as_str().into(),
                task.attempts
            )
    );
    let mut query = db.prepare(
        "SELECT id, task_id, agent_id, attempt, status FROM runs
         WHERE project_id = ?1 AND task_id = ?2 ORDER BY id",
    )?;
    let stored = query
        .query_map([project, &task.id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, u32>(3)?,
                row.get::<_, String>(4)?,
            ))
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let mut expected = runs
        .iter()
        .map(|run| {
            (
                run.id.clone(),
                run.task_id.clone(),
                run.agent_id.clone(),
                run.attempt,
                run.status.as_str().into(),
            )
        })
        .collect::<Vec<_>>();
    expected.sort_by(|left, right| left.0.cmp(&right.0));
    ensure!(
        stored == expected,
        "native RunList and SQLite disagree after restart"
    );
    Ok(())
}

#[test]
fn the_fixture_directories_are_private_whatever_the_umask() -> Result<()> {
    let fixture = Fixture::new()?;
    ensure_private_dir(fixture.dir.path())?;
    ensure_private_dir(&fixture.project.root)?;
    ensure_private_dir(&fixture.project.root.join(".orchestry"))?;
    Ok(())
}

#[test]
fn sandbox_success_rejects_any_sequence_key() {
    assert!(ndjson::decode::<SandboxReply<u32>>(br#"{"id":1,"ok":7}"#).is_ok());
    for reply in [
        br#"{"id":1,"ok":7,"commit_seq":null}"#.as_slice(),
        br#"{"id":1,"ok":7,"commit_seq":32}"#.as_slice(),
    ] {
        assert!(ndjson::decode::<SandboxReply<u32>>(reply).is_err());
    }
}

#[tokio::test]
async fn stop_reaps_the_accepting_child_before_the_immediate_successor() -> Result<()> {
    let fixture = Fixture::new()?;
    let (history, history_run) = fixture.seed_history().await?;
    let data = fixture.import().await?;
    let directory = fs::metadata(&data)?;
    let (mut first, first_identity) = fixture.start("first").await?;
    let holder = locked_holder(&data, &first_identity)?;
    eprintln!(
        "first at {:?}: {holder:?} {first_identity:?}",
        SystemTime::now()
    );
    let task: Task = fixture
        .call(
            &first,
            &first_identity,
            "task.create",
            json!({"title": "Native Todo"}),
        )
        .await?;
    ensure!(task.status == TaskStatus::Todo && task.attempts == 0);
    let before: Task = fixture
        .call(
            &first,
            &first_identity,
            "task.get",
            json!({"id": history.id}),
        )
        .await?;
    let runs: Vec<Run> = fixture
        .call(
            &first,
            &first_identity,
            "run.list",
            json!({"task_id": history.id}),
        )
        .await?;
    ensure!(
        before.id == history.id
            && before.status == history.status
            && before.attempts == history.attempts
    );
    ensure!(
        runs.len() == 1 && runs[0].id == history_run.id && runs[0].status == RunStatus::Succeeded
    );
    fixture.stop(&mut first, &first_identity).await?;

    let (mut successor, successor_identity) = fixture.start("successor").await?;
    ensure!(successor_identity.instance != first_identity.instance);
    let successor_dir = fs::metadata(&data)?;
    ensure!((successor_dir.dev(), successor_dir.ino()) == (directory.dev(), directory.ino()));
    let holder = locked_holder(&data, &successor_identity)?;
    eprintln!(
        "successor at {:?}: {holder:?} {successor_identity:?}",
        SystemTime::now()
    );
    let created_after: Task = fixture
        .call(
            &successor,
            &successor_identity,
            "task.get",
            json!({"id": task.id}),
        )
        .await?;
    let history_after: Task = fixture
        .call(
            &successor,
            &successor_identity,
            "task.get",
            json!({"id": history.id}),
        )
        .await?;
    let runs_after: Vec<Run> = fixture
        .call(
            &successor,
            &successor_identity,
            "run.list",
            json!({"task_id": history.id}),
        )
        .await?;
    let todo_runs: Vec<Run> = fixture
        .call(
            &successor,
            &successor_identity,
            "run.list",
            json!({"task_id": task.id}),
        )
        .await?;
    ensure!(
        created_after == task
            && history_after == before
            && runs_after == runs
            && todo_runs.is_empty()
    );
    fixture.stop(&mut successor, &successor_identity).await?;
    let project = paths::default_name(&fixture.project.root)?;
    compare_database(&data, &project, &history_after, &runs_after)?;
    compare_database(&data, &project, &created_after, &todo_runs)?;
    Ok(())
}

#[tokio::test]
async fn completed_and_early_guard_release_do_not_prove_exit() -> Result<()> {
    let fixture = Fixture::new()?;
    let mut command = fixture.command(std::env::current_exe()?);
    let mut child = command
        .args(["--exact", "early_release_child", "--ignored", "--nocapture"])
        .env(RELEASE_CONTROL, fixture.dir.path())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut stdout = BufReader::new(child.stdout.take().context("control stdout")?);
    timeout(START_TIMEOUT, async {
        let mut line = String::new();
        loop {
            line.clear();
            ensure!(
                stdout.read_line(&mut line).await? > 0,
                "control did not bind"
            );
            if line.trim_end() == "control ready" {
                return Ok::<(), anyhow::Error>(());
            }
        }
    })
    .await??;
    let identity = fixture.session(&child).await?;
    locked_holder(&fixture.data_home(), &identity)?;
    let error = fixture.stop(&mut child, &identity).await.unwrap_err();
    ensure!(
        error.to_string() == "StopTimeout while awaiting accepting child exit",
        "{error:#}"
    );
    ensure!(
        child.try_wait()?.is_none(),
        "negative control process exited"
    );
    ensure!(
        !holds_exclusive_lock(&fixture.data_home().join("orch.lock"), identity.pid)?,
        "guard survived"
    );
    child.kill().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "spawned only as the parent-held early-release control"]
async fn early_release_child() -> Result<()> {
    let root =
        PathBuf::from(std::env::var_os(RELEASE_CONTROL).context("missing control directory")?);
    let project = Project::discover(&root.join("p"), Some(&root.join("p")))?;
    let pid = std::process::id();
    let guard = DataDir::acquire(
        &root.join("d"),
        &Holder {
            kind: LockKind::Daemon,
            pid,
            started_at: "control".into(),
            binary_version: BINARY_VERSION.into(),
            executable: std::env::current_exe()?.display().to_string(),
        },
    )?;
    let socket = UnixListener::bind(root.join("s"))?;
    println!("control ready");
    let welcome = Welcome {
        protocol: LOCAL_PROTOCOL,
        binary: BINARY_VERSION.try_into()?,
        project_root: WirePath::new(&project.root)?,
        project_id: project.id,
        instance: "early-release".try_into()?,
        pid,
        compatible: true,
        stop_state: None,
    };
    let (_, mut writer) =
        control_hello(&socket, project.id, orch_proto::handshake::Intent::Session).await?;
    send_welcome(&mut writer, welcome.clone()).await?;
    drop(writer);
    let (_reader, mut writer) =
        control_hello(&socket, project.id, orch_proto::handshake::Intent::Stop).await?;
    send_welcome(
        &mut writer,
        Welcome {
            stop_state: Some(StopState::Accepted),
            ..welcome.clone()
        },
    )
    .await?;
    drop(guard);
    send_welcome(
        &mut writer,
        Welcome {
            stop_state: Some(StopState::Completed),
            ..welcome
        },
    )
    .await?;
    drop(writer);
    std::future::pending::<()>().await;
    Ok(())
}

async fn control_hello(
    listener: &UnixListener,
    project: ProjectId,
    intent: orch_proto::handshake::Intent,
) -> Result<(
    FrameReader<BufReader<tokio::net::unix::OwnedReadHalf>>,
    tokio::net::unix::OwnedWriteHalf,
)> {
    let (stream, _) = listener.accept().await?;
    let (reader, writer) = stream.into_split();
    let mut reader = FrameReader::new(BufReader::new(reader));
    let frame: HelloFrame = reader
        .read(MAX_HANDSHAKE_BYTES)
        .await?
        .context("missing hello")?;
    ensure!(frame.hello.project_id == project && frame.hello.intent == intent);
    Ok((reader, writer))
}

async fn send_welcome<W: AsyncWrite + Unpin>(writer: &mut W, welcome: Welcome) -> Result<()> {
    ndjson::write_frame(
        writer,
        &HandshakeReply::welcome(welcome),
        MAX_HANDSHAKE_BYTES,
    )
    .await?;
    Ok(())
}
