//! The **inactive** `orch task attachment read` front end: the bytes of one
//! attachment, newly attached or imported, through `task.attachment.read`
//! (SQLite storage spec R49, R58).
//!
//! [`crate::tree::TaskSub`] has no `attachment` command, so no `orch`
//! invocation reaches this module; registering it belongs to the switch. The
//! daemon judges the caller, the task and the file name. Discovery may read
//! `.orch-project`. Attachment bytes come only from the daemon.

use std::io::Write;
use std::num::NonZeroU64;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use clap::Subcommand;
use orch_client::{ClientConfig, protocol3};
use orch_core::error::{Error, Result};
use orch_proto::frame::RequestId;
use orch_proto::ops::{Request, args, results::AttachmentBytes};
use orch_proto::v3::request::RequestFrame3;
use serde_json::json;

use crate::commands::rpc::{arguments, client_error};
use crate::output::StructuredFormat;

#[derive(Debug, Subcommand)]
pub enum AttachmentSub {
    /// Write the bytes of one task attachment to standard output
    Read {
        /// The task that lists the attachment
        #[arg(value_name = "task-id")]
        task_id: String,
        /// The attachment's file name, without a path
        #[arg(value_name = "filename")]
        filename: String,
    },
}

/// Ask the configured project's daemon for the attachment and write it to
/// `out`: the stored bytes and nothing else, or with a structured format the
/// operation's result. Nothing is written unless the whole reply arrived and
/// is the attachment that was asked for.
pub async fn run(
    command: &AttachmentSub,
    config: &ClientConfig,
    format: Option<StructuredFormat>,
    out: &mut impl Write,
) -> Result<()> {
    let AttachmentSub::Read { task_id, filename } = command;
    let asked = arguments::<args::TaskAttachmentReadArgs>(json!({
        "task_id": task_id,
        "filename": filename,
    }))?;
    let request = RequestFrame3 {
        id: RequestId(NonZeroU64::MIN),
        key: None,
        req: Request::TaskAttachmentRead(asked),
        expected_revision: None,
        page: None,
        agent_limit: Default::default(),
    };
    let reply = protocol3::invoke(config, request)
        .await
        .map_err(client_error)?;

    let unreadable = || Error::other("cannot read the daemon's task.attachment.read result");
    let result: AttachmentBytes = serde_json::from_str(reply.ok.get()).map_err(|_| unreadable())?;
    // The frame is as large as the result; do not hold it beside the bytes.
    drop(reply);
    let bytes = STANDARD
        .decode(&result.data_base64)
        .map_err(|_| unreadable())?;
    if result.filename != *filename || result.size != bytes.len() as u64 {
        return Err(unreadable());
    }

    match format {
        Some(format) => out.write_all(format.render(&result)?.as_bytes()),
        None => out.write_all(&bytes),
    }
    // Standard output is buffered; an unflushed tail would fail silently.
    .and_then(|()| out.flush())
    .map_err(|error| Error::other(format!("cannot write the attachment: {error}")))
}

#[cfg(test)]
mod tests {
    //! The client against a private socket whose replies come from the daemon's own
    //! attachment handler over an invented SQLite database. No daemon runs, joined
    //! or not, and nothing is dispatched. Each test makes its own invented project
    //! in a temporary folder. The pointer of that project makes the client look
    //! for a data directory, so every test that reads runs again in a child whose
    //! home and data directory are its own.

    use std::fs;
    use std::future::Future;
    use std::io;
    use std::os::unix::fs::PermissionsExt as _;
    use std::path::{Path, PathBuf};
    use std::process::{Command, Stdio};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use clap::{CommandFactory as _, Parser};
    use orch_core::store::{Caller, Entity, Lane, Principal, StorageExt as _};
    use orch_daemon::ops::OpContext;
    use orch_daemon::ops::authorization::Authority;
    use orch_daemon::ops::protocol3::attachment_reply;
    use orch_infra::blob::{BlobHash, BlobReferences, DiskBlobStore, MAX_BLOB_BYTES};
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{
        ConnectionRole, SqliteStorage, StorageOptions, Synchronous, open_connection,
    };
    use orch_proto::bounded::{BoundedString, Id};
    use orch_proto::frame::{MAX_FRAME_BYTES, Part, PartFrame, PartKind};
    use orch_proto::handshake::{
        self, CallerKind, HandshakeReply, HelloFrame, Session, SessionMode, Welcome,
    };
    use orch_proto::ndjson::{self, FrameReader};
    use orch_proto::v3::PROTOCOL;
    use orch_proto::v3::response::{ErrFrame3, OkFrame3};
    use tokio::io::{AsyncWriteExt as _, BufReader};
    use tokio::net::UnixListener;
    use tokio::task::JoinHandle;

    use super::*;
    use crate::commands::rpc::recover_client_error;

    const PROJECT: &str = "synthetic-served";
    const OTHER: &str = "synthetic-other";
    /// The task both projects have under one id.
    const TASK: &str = "tsk_files";
    /// What the 1.0 files of the project hold. No output may hold it.
    const DECOY: &[u8] = b"1.0 decoy that no output may hold";
    const BYTES: &[u8] = b"\x00\xff\x1b[31m\r\n\nno newline at the end";
    /// Names the root of the private child a test runs in.
    const CHILD_ROOT: &str = "ORCH_ATTACHMENT_FIXTURE_ROOT";

    /// The whole environment of a private child besides [`CHILD_ROOT`]: every
    /// place the client or the importer could read a data directory or a global
    /// setting from is below the child's own root, never the user's home.
    fn private_environment(root: &Path) -> [(&'static str, PathBuf); 5] {
        [
            ("HOME", root.to_path_buf()),
            ("TMPDIR", root.to_path_buf()),
            ("ORCH_DATA_DIR", root.join("client-data")),
            ("ORCH_DATA_HOME", root.join("data-home")),
            ("ORCHESTRY_GLOBAL_CONFIG_PATH", root.join("global.yml")),
        ]
    }

    /// Run `test` of this module again in a child with a private environment; a
    /// test may not change its own process's. `false` in the parent, after the
    /// child ran that one test and passed; `true` in the child, which goes on.
    fn in_private_child(test: &str) -> bool {
        if let Some(root) = std::env::var_os(CHILD_ROOT).map(PathBuf::from) {
            for (name, value) in private_environment(&root) {
                assert_eq!(
                    std::env::var_os(name),
                    Some(value.into_os_string()),
                    "{name} of the private child"
                );
            }
            return true;
        }
        let scratch = tempfile::tempdir().expect("a root for the private child");
        let root = scratch.path().canonicalize().expect("the root resolves");
        let report = fs::File::create(root.join("report")).expect("the child's report");
        let module = module_path!()
            .split_once("::")
            .expect("a module below the crate")
            .1;
        let case = format!("{module}::{test}");
        let mut child = Command::new(std::env::current_exe().expect("this test binary"))
            .args([case.as_str(), "--exact", "--nocapture"])
            .env_clear()
            .envs(private_environment(&root))
            .env(CHILD_ROOT, &root)
            .current_dir(&root)
            .stdin(Stdio::null())
            .stdout(report.try_clone().expect("the report takes stdout"))
            .stderr(report)
            .spawn()
            .expect("the private child starts");
        let deadline = Instant::now() + Duration::from_secs(120);
        let status = loop {
            if let Some(status) = child.try_wait().expect("the private child is polled") {
                break status;
            }
            if Instant::now() >= deadline {
                child.kill().expect("the late child is killed");
                child.wait().expect("the late child is reaped");
                panic!("{case} did not end within 120 s");
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        let output = fs::read(root.join("report")).expect("the child's report is read");
        let output = String::from_utf8_lossy(&output);
        assert!(
            status.success()
                && output
                    .lines()
                    .any(|line| line.starts_with("test result: ok. 1 passed;")),
            "{case} in its private child ({status}):\n{output}"
        );
        false
    }

    #[derive(Debug, Parser)]
    struct Harness {
        #[command(subcommand)]
        command: AttachmentSub,
    }

    fn parsed(args: &[&str]) -> AttachmentSub {
        Harness::try_parse_from(args)
            .expect("the inactive command parses")
            .command
    }

    fn read(task: &str, name: &str) -> AttachmentSub {
        AttachmentSub::Read {
            task_id: task.into(),
            filename: name.into(),
        }
    }

    /// An invented project with 1.0 attachment files, and where its socket goes.
    struct Invented {
        root: tempfile::TempDir,
        source: PathBuf,
        socket: PathBuf,
    }

    impl Invented {
        fn new() -> Self {
            let root = tempfile::tempdir().expect("a temporary folder");
            let source = root.path().join("source");
            let state = source.join(".orchestry");
            fs::create_dir_all(&state).expect("the invented state directory");
            fs::set_permissions(&state, fs::Permissions::from_mode(0o700))
                .expect("the state directory is private");
            for name in ["a.bin", "file-only.bin", "gone.bin"] {
                put(&state, &format!("attachments/{TASK}/{name}"), DECOY);
            }
            let socket = root.path().join("s");
            Self {
                root,
                source,
                socket,
            }
        }

        /// [`Invented::new`] as the switched client needs it: with the pointer
        /// that names the served project.
        fn pointed() -> Self {
            let project = Self::new();
            put(&project.source, ".orch-project", format!("{PROJECT}\n"));
            project
        }

        fn config(&self) -> ClientConfig {
            ClientConfig {
                cwd: self.source.clone(),
                project_root: Some(self.source.clone()),
                socket: Some(self.socket.clone()),
                test_socket_root: Some(self.root.path().to_path_buf()),
                caller: handshake::Caller {
                    kind: CallerKind::Cli,
                    agent_id: None,
                    pid: None,
                },
                mode: SessionMode::Normal,
                agent_context: false,
            }
        }

        fn listen(&self) -> UnixListener {
            let _ = fs::remove_file(&self.socket);
            let listener = UnixListener::bind(&self.socket).expect("the private socket binds");
            fs::set_permissions(&self.socket, fs::Permissions::from_mode(0o600))
                .expect("the socket is private");
            listener
        }

        /// One read of `command`, and everything it wrote.
        async fn run(
            &self,
            command: &AttachmentSub,
            format: Option<StructuredFormat>,
        ) -> (Result<()>, Vec<u8>) {
            let mut out = Vec::new();
            let outcome = run(command, &self.config(), format, &mut out).await;
            (outcome, out)
        }
    }

    fn put(root: &Path, name: &str, bytes: impl AsRef<[u8]>) {
        let path = root.join(name);
        fs::create_dir_all(path.parent().expect("a fixture file has a parent"))
            .expect("the fixture parent is created");
        fs::write(path, bytes).expect("the fixture file is written");
    }

    /// One session on `listener`: the handshake, at most one request, and the
    /// lines `answer` gives for it. Returns how many lines a request was sent.
    fn serve<F, Fut>(
        listener: UnixListener,
        same_project: bool,
        answer: F,
    ) -> JoinHandle<Option<usize>>
    where
        F: FnOnce(RequestFrame3, Session) -> Fut + Send + 'static,
        Fut: Future<Output = Vec<Vec<u8>>> + Send,
    {
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("the client dials");
            let (reader, mut writer) = stream.into_split();
            let mut reader = FrameReader::new(BufReader::new(reader));
            let hello: HelloFrame = reader
                .read(handshake::MAX_HANDSHAKE_BYTES)
                .await
                .expect("the hello decodes")
                .expect("the client says hello");
            let session = hello
                .hello
                .session_identity()
                .expect("the hello names its caller");
            let mut project_id = hello.hello.project_id;
            if !same_project {
                project_id.ino += 1;
            }
            let welcome = Welcome {
                protocol: PROTOCOL,
                binary: BoundedString::new(orch_proto::BINARY_VERSION).expect("a short version"),
                project_id,
                project_root: hello.hello.project_root,
                instance: Id::new("test-instance").expect("a short id"),
                pid: 1,
                compatible: true,
                stop_state: None,
            };
            ndjson::write_frame(
                &mut writer,
                &HandshakeReply::welcome(welcome),
                handshake::MAX_HANDSHAKE_BYTES,
            )
            .await
            .expect("the welcome is sent");
            let line = reader.read_line(MAX_FRAME_BYTES).await.ok().flatten()?;
            let request =
                RequestFrame3::parse(std::str::from_utf8(&line).expect("the request is UTF-8"))
                    .expect("the request is protocol 3");
            let lines = answer(request, session).await;
            for line in &lines {
                writer.write_all(line).await.expect("the reply is sent");
            }
            Some(lines.len())
        })
    }

    /// The daemon's handler answering as `principal` of `project`.
    fn handled(
        listener: UnixListener,
        storage: Arc<SqliteStorage>,
        project: &str,
        principal: Principal,
    ) -> JoinHandle<Option<usize>> {
        let served = project.to_owned();
        let caller = Caller {
            principal,
            project: served.clone(),
        };
        handled_as(listener, storage, served, caller)
    }

    fn handled_as(
        listener: UnixListener,
        storage: Arc<SqliteStorage>,
        served: String,
        caller: Caller,
    ) -> JoinHandle<Option<usize>> {
        serve(listener, true, move |request, session| async move {
            let context = OpContext::new(session);
            let authority = Authority {
                project: &served,
                caller: &caller,
                session: Some(&context),
                lease: None,
            };
            match attachment_reply(&storage, &authority, &request, 5).await {
                Ok(reply) => reply.lines().collect(),
                Err(err) => vec![
                    ndjson::encode(
                        &ErrFrame3 {
                            id: request.id,
                            err,
                        },
                        MAX_FRAME_BYTES,
                    )
                    .expect("the refusal encodes"),
                ],
            }
        })
    }

    fn owner() -> Principal {
        Principal::Owner {
            identity: "test-owner".into(),
        }
    }

    fn holder() -> Holder {
        Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        }
    }

    fn open(data: &Path) -> SqliteStorage {
        let directory = DataDir::acquire(data, &holder()).expect("the data directory is free");
        SqliteStorage::open(Arc::new(directory), StorageOptions::default()).expect("storage opens")
    }

    /// Two projects with the same task id, each with its own attachments.
    async fn seeded(
        data: &Path,
        served: &[(&str, &[u8])],
        other: &[(&str, &[u8])],
    ) -> Arc<SqliteStorage> {
        let storage = open(data);
        for project in [PROJECT, OTHER] {
            let caller = Caller {
                principal: owner(),
                project: project.into(),
            };
            storage
                .transaction(caller, Lane::Entities, |unit| {
                    let task = serde_json::from_value(json!({
                        "id": TASK, "title": "Task with files", "description": "",
                        "status": "todo", "priority": 2,
                        "created_at": "2026-01-01T00:00:00.000Z",
                        "updated_at": "2026-01-01T00:00:00.000Z",
                        "attempts": 0, "max_attempts": 3
                    }))
                    .expect("the invented task is valid");
                    unit.create(Entity::Task(Box::new(task)))?;
                    Ok(())
                })
                .await
                .expect("the invented task is stored");
        }
        storage.close().await.expect("the seeding storage closes");
        drop(storage);

        let directory = DataDir::acquire(data, &holder()).expect("seeding released the directory");
        let disk = DiskBlobStore::open(directory.root()).expect("the blob store opens");
        let mut writer = open_connection(&directory, ConnectionRole::Writer, Synchronous::Normal)
            .expect("the offline fixture writer opens");
        let mut unit = writer.transaction().expect("attachment seeding begins");
        for (project, files) in [(PROJECT, served), (OTHER, other)] {
            let references = BlobReferences::new(&disk, project);
            for (name, bytes) in files {
                references
                    .store_attachment(&mut unit, TASK, name, bytes, 0)
                    .expect("the invented attachment is stored");
            }
        }
        unit.commit().expect("the attachments are committed");
        drop(writer);
        drop(directory);
        Arc::new(open(data))
    }

    /// The object stored for `bytes`.
    fn object(data: &Path, bytes: &[u8]) -> PathBuf {
        let hash = BlobHash::of(bytes).to_string();
        data.join("blobs/sha256")
            .join(&hash[..2])
            .join(&hash[2..4])
            .join(&hash)
    }

    /// The exit code and stderr text the CLI's one exit boundary gives `error`.
    fn exit(error: &Error) -> (i32, String) {
        match recover_client_error(error) {
            Some(client) => (client.exit_code(), client.render(false)),
            None => (error.exit_code(), error.to_string()),
        }
    }

    /// Assert a failed read: its exit code, its message and an empty output.
    fn refused(what: &str, (outcome, out): (Result<()>, Vec<u8>), code: i32, message: &str) {
        let error = outcome.expect_err(what);
        let (exit_code, text) = exit(&error);
        assert_eq!(exit_code, code, "{what}: {text}");
        assert!(text.contains(message), "{what}: {text}");
        assert!(out.is_empty(), "{what}: nothing may reach the output");
    }

    #[test]
    fn attachment_read_is_parsed_but_not_registered() {
        let tree = crate::tree::Cli::command();
        let task = tree.find_subcommand("task").expect("the task group");
        assert!(task.find_subcommand("attachment").is_none());

        for (args, name) in [
            (
                &["attachment", "read", TASK, "report.pdf"][..],
                "report.pdf",
            ),
            (
                &["attachment", "read", TASK, "with space.txt"][..],
                "with space.txt",
            ),
            (
                &["attachment", "read", TASK, "--", "-notes.txt"][..],
                "-notes.txt",
            ),
        ] {
            let AttachmentSub::Read { task_id, filename } = parsed(args);
            assert_eq!((task_id.as_str(), filename.as_str()), (TASK, name));
        }
        assert!(Harness::try_parse_from(["attachment", "read", TASK]).is_err());
    }

    #[tokio::test]
    async fn a_read_writes_the_stored_bytes_and_nothing_else() {
        if !in_private_child("a_read_writes_the_stored_bytes_and_nothing_else") {
            return;
        }
        let project = Invented::pointed();
        let longest = "n".repeat(255);
        let files: [(&str, &[u8]); 5] = [
            ("a.bin", BYTES),
            ("empty.bin", b""),
            ("-notes.txt", b"a leading hyphen\n"),
            ("R\u{e9}sum\u{e9} final (2).txt", b"a name with spaces\n"),
            (&longest, b"the longest file name"),
        ];
        let data = project.root.path().join("data");
        let storage = seeded(&data, &files, &[("a.bin", b"other project's bytes")]).await;

        for (name, bytes) in files {
            let daemon = handled(project.listen(), storage.clone(), PROJECT, owner());
            let (outcome, out) = project.run(&read(TASK, name), None).await;
            outcome.expect("the stored attachment is read");
            assert_eq!(out, bytes, "{name}");
            assert_eq!(daemon.await.expect("the daemon ends"), Some(1), "{name}");
        }

        let daemon = handled(project.listen(), storage.clone(), PROJECT, owner());
        let (outcome, out) = project
            .run(&read(TASK, "a.bin"), Some(StructuredFormat::Json))
            .await;
        outcome.expect("the stored attachment is read as a result");
        daemon.await.expect("the daemon ends");
        let result: serde_json::Value = serde_json::from_slice(&out).expect("the output is JSON");
        assert_eq!(
            result,
            json!({"filename": "a.bin", "size": BYTES.len(), "data_base64": STANDARD.encode(BYTES)})
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_largest_attachment_arrives_in_parts_and_is_written_whole() {
        if !in_private_child("the_largest_attachment_arrives_in_parts_and_is_written_whole") {
            return;
        }
        let project = Invented::pointed();
        let length = usize::try_from(MAX_BLOB_BYTES).expect("the limit fits memory");
        assert_eq!(length, 67_108_864);
        let bytes: Vec<u8> = (0..=250u8).cycle().take(length).collect();
        let data = project.root.path().join("data");
        let storage = seeded(&data, &[("large.bin", &bytes)], &[]).await;

        let daemon = handled(project.listen(), storage, PROJECT, owner());
        let (outcome, out) = project.run(&read(TASK, "large.bin"), None).await;
        outcome.expect("the largest attachment is read");
        // Not `assert_eq!`: a failure must not print the bytes.
        assert!(out == bytes, "the output is the stored bytes");
        let lines = daemon.await.expect("the daemon ends").expect("one request");
        assert!(lines > 2, "the result travelled in {lines} lines");
    }

    #[tokio::test]
    async fn a_refusal_writes_no_attachment_bytes_and_has_no_local_attachment_fallback() {
        const SHORT: &[u8] = b"to be truncated";
        const FLIPPED: &[u8] = b"to be rewritten";
        const GONE: &[u8] = b"to be removed";
        if !in_private_child(
            "a_refusal_writes_no_attachment_bytes_and_has_no_local_attachment_fallback",
        ) {
            return;
        }
        let project = Invented::pointed();
        let data = project.root.path().join("data");
        let storage = seeded(
            &data,
            &[
                ("a.bin", BYTES),
                ("short.bin", SHORT),
                ("flipped.bin", FLIPPED),
                ("gone.bin", GONE),
            ],
            &[
                ("a.bin", b"other project's bytes"),
                ("theirs.bin", b"only the other project has this"),
            ],
        )
        .await;
        fs::write(object(&data, SHORT), &SHORT[1..]).expect("the object is truncated");
        let flipped: Vec<u8> = FLIPPED.iter().map(|byte| byte ^ 1).collect();
        fs::write(object(&data, FLIPPED), flipped).expect("the object is rewritten");
        fs::remove_file(object(&data, GONE)).expect("the object is removed");

        let one_name = "attachment filename must be a single file name";
        for (task, name, code, message) in [
            (TASK, "absent.bin", 1, "attachment not found"),
            (TASK, "file-only.bin", 1, "attachment not found"),
            (TASK, "theirs.bin", 1, "attachment not found"),
            ("tsk_absent", "a.bin", 1, "entity not found"),
            (TASK, "../a.bin", 2, one_name),
            (TASK, "a.bin/", 2, one_name),
            (TASK, "/a.bin", 2, one_name),
            (TASK, "..", 2, one_name),
            (TASK, "", 2, one_name),
            (TASK, "short.bin", 1, "does not have its registered size"),
            (TASK, "flipped.bin", 1, "does not match its hash"),
            (TASK, "gone.bin", 1, "has no readable object"),
        ] {
            let daemon = handled(project.listen(), storage.clone(), PROJECT, owner());
            let failed = project.run(&read(task, name), None).await;
            refused(name, failed, code, message);
            daemon.await.expect("the daemon ends");
        }

        for (what, principal) in [
            (
                "a worker",
                Principal::Worker {
                    identity: "test-worker".into(),
                },
            ),
            (
                "a task with no lease",
                Principal::Task {
                    identity: "test-agent".into(),
                    task: TASK.into(),
                    run: "run_1".into(),
                    lineage: "lineage".into(),
                    epoch: 1,
                },
            ),
        ] {
            let daemon = handled(project.listen(), storage.clone(), PROJECT, principal);
            let failed = project.run(&read(TASK, "a.bin"), None).await;
            refused(what, failed, 2, "✕");
            daemon.await.expect("the daemon ends");
        }
        let foreign = Caller {
            principal: owner(),
            project: OTHER.into(),
        };
        let daemon = handled_as(project.listen(), storage.clone(), PROJECT.into(), foreign);
        let failed = project.run(&read(TASK, "a.bin"), None).await;
        refused("another project's owner", failed, 2, "✕");
        daemon.await.expect("the daemon ends");

        // The same task and name give each project its own bytes.
        for (served, bytes) in [(PROJECT, BYTES), (OTHER, &b"other project's bytes"[..])] {
            let daemon = handled(project.listen(), storage.clone(), served, owner());
            let (outcome, out) = project.run(&read(TASK, "a.bin"), None).await;
            outcome.expect("the served project reads its own attachment");
            assert_eq!(out, bytes, "{served}");
            daemon.await.expect("the daemon ends");
        }
    }

    #[tokio::test]
    async fn without_the_projects_daemon_nothing_is_read_from_the_project() {
        if !in_private_child("without_the_projects_daemon_nothing_is_read_from_the_project") {
            return;
        }
        let project = Invented::pointed();
        let failed = project.run(&read(TASK, "a.bin"), None).await;
        refused("no daemon", failed, 7, "✕");

        let daemon = serve(project.listen(), false, |_, _| async {
            unreachable!("a daemon of another project is sent no request")
        });
        let failed = project.run(&read(TASK, "a.bin"), None).await;
        refused("another project's daemon", failed, 7, "✕");
        assert_eq!(daemon.await.expect("the daemon ends"), None);

        // A name over the wire's bound is refused before anything is dialled.
        let failed = project.run(&read(TASK, &"n".repeat(257)), None).await;
        refused("a name over 256 bytes", failed, 2, "256-byte limit");
    }

    fn ok_line(request: &RequestFrame3, result: serde_json::Value) -> Vec<u8> {
        let ok = serde_json::value::to_raw_value(&result).expect("the result is JSON");
        ndjson::encode(&OkFrame3::applied(request.id, ok, 5), MAX_FRAME_BYTES)
            .expect("the frame fits")
    }

    fn part_line(request: &RequestFrame3, n: u64, chunk: &[u8]) -> Vec<u8> {
        let data = serde_json::value::to_raw_value(&STANDARD.encode(chunk)).expect("a JSON string");
        let frame = PartFrame {
            id: request.id,
            part: Part {
                n,
                kind: PartKind::ResultChunk,
                data,
            },
        };
        ndjson::encode(&frame, MAX_FRAME_BYTES).expect("the part fits")
    }

    #[tokio::test]
    async fn a_reply_that_is_not_the_whole_asked_attachment_writes_nothing() {
        if !in_private_child("a_reply_that_is_not_the_whole_asked_attachment_writes_nothing") {
            return;
        }
        let project = Invented::pointed();
        let unreadable = "cannot read the daemon's task.attachment.read result";
        for (what, result) in [
            (
                "another name",
                json!({"filename": "b.bin", "size": 2, "data_base64": "aGk="}),
            ),
            (
                "another size",
                json!({"filename": "a.bin", "size": 3, "data_base64": "aGk="}),
            ),
            (
                "not base64",
                json!({"filename": "a.bin", "size": 2, "data_base64": "a?k="}),
            ),
            ("no bytes member", json!({"filename": "a.bin", "size": 0})),
        ] {
            let daemon = serve(project.listen(), true, move |request, _| async move {
                vec![ok_line(&request, result)]
            });
            let failed = project.run(&read(TASK, "a.bin"), None).await;
            refused(what, failed, 1, unreadable);
            daemon.await.expect("the daemon ends");
        }

        // A first part, then the end of the stream.
        let daemon = serve(project.listen(), true, |request, _| async move {
            vec![part_line(&request, 0, br#"{"filename":"a.bin","#)]
        });
        let failed = project.run(&read(TASK, "a.bin"), None).await;
        refused("a truncated stream", failed, 7, "✕");
        daemon.await.expect("the daemon ends");

        // Every part, and a summary whose hash is not theirs.
        let daemon = serve(project.listen(), true, |request, _| async move {
            let whole = br#"{"filename":"a.bin","size":2,"data_base64":"aGk="}"#;
            let summary = json!({
                "streamed": true, "encoding": "json_utf8", "bytes": whole.len(),
                "sha256": "0".repeat(64)
            });
            vec![part_line(&request, 0, whole), ok_line(&request, summary)]
        });
        let failed = project.run(&read(TASK, "a.bin"), None).await;
        refused("a stream with another hash", failed, 7, "✕");
        daemon.await.expect("the daemon ends");
    }

    /// Takes every byte and fails when asked to hand them on.
    struct Unflushable;

    impl io::Write for Unflushable {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Err(io::ErrorKind::BrokenPipe.into())
        }
    }

    #[tokio::test]
    async fn an_output_that_cannot_be_flushed_is_an_error() {
        if !in_private_child("an_output_that_cannot_be_flushed_is_an_error") {
            return;
        }
        let project = Invented::pointed();
        let data = project.root.path().join("data");
        let storage = seeded(&data, &[("a.bin", BYTES)], &[]).await;
        let daemon = handled(project.listen(), storage, PROJECT, owner());
        let error = run(
            &read(TASK, "a.bin"),
            &project.config(),
            None,
            &mut Unflushable,
        )
        .await
        .expect_err("the bytes did not leave the process");
        let (code, text) = exit(&error);
        assert_eq!(code, 1);
        assert!(text.starts_with("cannot write the attachment: "), "{text}");
        daemon.await.expect("the daemon ends");
    }

    /// An invented 1.0 project whose one task lists `files`, imported offline.
    /// Returns the id the import gave the project.
    async fn imported(project: &Invented, files: &[(&str, &[u8])]) -> String {
        let state = project.source.join(".orchestry");
        put(
            &state,
            "config.yml",
            "project: {name: orchard, description: Invented orchard}\n",
        );
        put(
            &state,
            "state.json",
            r#"{"version":1,"onboardingCompleted":true,"running":{},"claimed":[],"retry_queue":[]}"#,
        );
        let names: Vec<&str> = files.iter().map(|(name, _)| *name).collect();
        put(
            &state,
            &format!("tasks/{TASK}.yml"),
            format!(
                "id: {TASK}\ntitle: Imported files\ndescription: invented task\nstatus: todo\n\
             priority: 2\ncreated_at: '2026-01-01T00:00:00.000Z'\n\
             updated_at: '2026-01-01T00:00:00.000Z'\nattempts: 0\nmax_attempts: 3\n\
             attachments: {}\n",
                json!(names)
            ),
        );
        put(
            &state,
            "tasks/_index.json",
            json!([{"id": TASK}]).to_string(),
        );
        // Only what the invented task lists, not this fixture's decoys.
        fs::remove_dir_all(state.join("attachments")).expect("the decoys make way for the source");
        for (name, bytes) in files {
            put(&state, &format!("attachments/{TASK}/{name}"), bytes);
        }

        let root = project.root.path();
        fs::create_dir(root.join("tmp")).expect("private import scratch directory");
        let request = orch_daemon::ImportRequest {
            source: project
                .source
                .canonicalize()
                .expect("the source directory resolves"),
            data_home: root.join("home"),
            data_dir: Some(root.join("data")),
            tmp_dir: root.join("tmp"),
            socket: None,
            dry_run: false,
            resume: false,
            confirm_preapproval: false,
            assume_stopped: Vec::new(),
            memory_limit: None,
        };
        let done = Box::pin(orch_daemon::import_offline(request, Arc::default())).await;
        assert_eq!(
            (done.exit_code, done.unfinished),
            (0, false),
            "{}",
            done.detail
        );
        fs::read_to_string(project.source.join(".orch-project"))
            .expect("the import names the project")
            .trim()
            .to_owned()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_imported_attachment_is_read_by_its_task_and_name() {
        if !in_private_child("an_imported_attachment_is_read_by_its_task_and_name") {
            return;
        }
        let project = Invented::new();
        let files: [(&str, &[u8]); 3] = [
            ("sample.bin", BYTES),
            ("empty.dat", b""),
            ("Imported notes (1).txt", b"notes from the 1.0 project\n"),
        ];
        let id = imported(&project, &files).await;
        // The 1.0 files now hold something else: the answer is what was imported.
        for (name, _) in files {
            put(
                &project.source.join(".orchestry"),
                &format!("attachments/{TASK}/{name}"),
                DECOY,
            );
        }
        let storage = Arc::new(open(&project.root.path().join("data")));
        for (name, bytes) in files {
            let daemon = handled(project.listen(), storage.clone(), &id, owner());
            let (outcome, out) = project.run(&read(TASK, name), None).await;
            outcome.expect("the imported attachment is read");
            assert_eq!(out, bytes, "{name}");
            daemon.await.expect("the daemon ends");
        }
    }
}
