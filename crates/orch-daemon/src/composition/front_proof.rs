//! Hosted proof of the joined session front over a real request handle
//! (t16-20.md gap G6; supervisor answer 8 B). `joined_front` has no caller,
//! not even a test: the router's tests run over a refusing runtime and the
//! session tests over a stand-in transport. Here a built owner hands the front
//! its own non-owning handle and the front serves framed sessions: it routes a
//! read and a supported write to SQLite, delivers the write's notice to a
//! subscriber after the commit, and keeps no runtime, so the owner stops and
//! gives its directory back while the front and its sessions live, and the
//! front then answers before anything is handed out.
//!
//! Every case makes its own invented project and hands out no work: no agent
//! exists, no dispatch is saved or started, and no launch is asked for. A
//! composed joined SQLite daemon runs in hosted CI only (E715), so this file
//! is compiled locally and never run there.

use super::*;
use crate::ops::authorization::fixture_facts;
use crate::session::Peer;
use orch_infra::process::EnvSnapshot;
use orch_proto::frame::{ChangeKind, EventBody, EventFrame, Store};
use orch_proto::handshake::{
    Caller as WireCaller, CallerKind, HandshakeReply, Hello, HelloFrame, ProjectId, Reply,
    SessionMode,
};
use orch_proto::ops::results::SubscribeAck;
use serde_json::Value;
use std::os::unix::fs::PermissionsExt;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream};

/// One instance name for the welcome, the host's status and every subscription.
const INSTANCE: &str = "front-proof";
const PROJECT_ID: ProjectId = ProjectId { dev: 7, ino: 11 };
const KEY: &str = "front-proof-key";
const VALUE: &str = "invented value";
/// Bounds every wait, so that a lost reply fails the case instead of hanging.
const BOUND: Duration = Duration::from_secs(10);
/// How long a subscriber is watched for a notice that must not come.
const QUIET: Duration = Duration::from_millis(100);

/// An invented project with an inert bootstrap image. Its data directory is
/// initialized once, so the owner's build finds it in place.
struct Invented {
    temp: tempfile::TempDir,
    project: PathBuf,
    holder: Holder,
}

impl Invented {
    fn new() -> Self {
        let temp = tempfile::tempdir().expect("invented project");
        let project = temp.path().join("project");
        std::fs::create_dir_all(Paths::new(&project).root()).expect("invented project marker");
        let image = project.join("inert-image");
        std::fs::write(&image, b"#!/bin/sh\nexit 97\n").expect("write inert image");
        std::fs::set_permissions(image, std::fs::Permissions::from_mode(0o700))
            .expect("make inert image executable");
        let holder = Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic-front-proof-holder".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        };
        drop(
            DataDir::acquire(&temp.path().join("data"), &holder)
                .expect("initialize invented data lock"),
        );
        Self {
            temp,
            project,
            holder,
        }
    }

    fn data(&self) -> PathBuf {
        self.temp.path().join("data")
    }

    /// The project the owner serves and every request is made for: the root
    /// path, as the composer names it. The runtime refuses a caller that names
    /// another project before any read.
    fn served(&self) -> String {
        self.project
            .to_str()
            .expect("an invented UTF-8 root")
            .to_owned()
    }

    /// The owner the composer builds with and the front authenticates: this
    /// process's kernel uid, as the composer names it.
    fn owner(&self) -> Caller {
        Caller {
            project: self.served(),
            principal: Principal::Owner {
                identity: format!("uid:{}", euid()),
            },
        }
    }

    fn config(&self) -> ServerConfig {
        ServerConfig {
            project_root: self.project.clone(),
            project_id: PROJECT_ID,
            instance: INSTANCE.into(),
            pid: std::process::id(),
            protocol: orch_proto::LOCAL_PROTOCOL,
            binary: orch_proto::BINARY_VERSION.into(),
            euid: euid(),
        }
    }

    /// Build the joined owner over the invented project as the composer does,
    /// with no transport, no dispatch and no launch.
    async fn build(&self) -> NativeRuntime {
        let data = Arc::new(
            DataDir::acquire(&self.data(), &self.holder)
                .expect("the invented data directory is free"),
        );
        NativeRuntime::build_checked(
            self.project.clone(),
            data,
            self.owner(),
            self.project.join("inert-image"),
            EnvSnapshot {
                base: vec![("HOME".into(), self.project.as_os_str().to_owned())],
                forced: Vec::new(),
            },
            EngineSeams {
                global_config_path: Some(self.project.join("global.yml")),
                claude_prompt_directory: Some(self.project.join("claude-prompts")),
                ..Default::default()
            },
            |_| async { Ok::<(), Error>(()) },
        )
        .await
        .expect("the joined owner builds over the invented project")
    }

    /// The front over the owner's real handle, composed as `Front::with_joined`
    /// composes it, and the joined server that serves it. The server keeps the
    /// front; the front keeps only the weak handle.
    fn serve(
        &self,
        runtime: &NativeRuntime,
        control: Arc<StopControl>,
        boundary: Arc<OperationBoundary>,
    ) -> Arc<Server> {
        let mut host = fixture_facts(
            &self.project,
            Box::new(|| Box::pin(std::future::pending())),
            control.clone(),
        );
        host.peer_removal = Arc::new(runtime.joined_peer_removal());
        host.peer_registration = Arc::new(runtime.joined_peer_registration());
        host.status.instance = INSTANCE.into();
        let composed = Composed {
            project: self.served(),
            instance: INSTANCE.into(),
            hub: Arc::default(),
            boundary,
            clock: Arc::new(SystemClock),
            host,
        };
        control.hold_discovery_work(Arc::clone(&composed.host.discovery_work));
        Server::joined(
            self.config(),
            joined_front(runtime.joined_request_handle(), composed),
        )
    }

    /// The owner's stop released the directory: a fresh holder takes it at once.
    fn released(&self) {
        drop(
            DataDir::acquire(&self.data(), &self.holder)
                .expect("the owner gave its directory back"),
        );
    }
}

fn euid() -> u32 {
    nix::unistd::geteuid().as_raw()
}

/// The owner's own stop, consumed to its end.
async fn stop_owner(runtime: NativeRuntime) {
    let mut stop = runtime.stop();
    let outcome = stop.wait().await;
    let outcome = outcome.as_ref().expect("the owner stops cleanly");
    assert!(outcome.workspace_outstanding.is_empty(), "{outcome:?}");
}

fn get() -> String {
    format!(r#"{{"key":"{KEY}"}}"#)
}

fn set(value: &str) -> String {
    format!(r#"{{"key":"{KEY}","value":"{value}"}}"#)
}

/// The notice a `context.set` leaves: the whole store, never an entity.
fn change(commit_seq: u64) -> EventBody {
    EventBody::Change {
        store: Store::Context,
        id: None,
        kind: ChangeKind::Updated,
        commit_seq,
    }
}

/// One admitted session of the served front, as a local owner's client.
struct Client {
    reader: BufReader<DuplexStream>,
}

async fn send(client: &mut Client, frame: &str) {
    client
        .reader
        .get_mut()
        .write_all(format!("{frame}\n").as_bytes())
        .await
        .expect("the front is reading");
}

async fn line(client: &mut Client) -> String {
    let mut line = String::new();
    let read = timeout(BOUND, client.reader.read_line(&mut line))
        .await
        .expect("the front answered in time")
        .expect("the pipe is readable");
    assert!(read > 0, "the front closed the session");
    line
}

/// Connect, greet the front as the local owner and hold the welcomed session.
async fn connect(server: &Arc<Server>, root: &Path) -> Client {
    let (client, stream) = tokio::io::duplex(64 * 1024);
    server.admit(
        stream,
        Peer {
            uid: Some(euid()),
            pid: None,
        },
    );
    let mut client = Client {
        reader: BufReader::new(client),
    };
    let mut hello = Hello::session(
        WirePath::new(root).expect("the fixture root is a valid wire path"),
        PROJECT_ID,
        &WireCaller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: None,
        },
        SessionMode::Normal,
    );
    hello.protocol = orch_proto::v3::PROTOCOL;
    let frame = serde_json::to_string(&HelloFrame { hello }).expect("a hello encodes");
    send(&mut client, &frame).await;
    let reply: HandshakeReply =
        serde_json::from_str(&line(&mut client).await).expect("a handshake reply");
    let Some(Reply::Welcome(welcome)) = reply.into_reply() else {
        panic!("the local owner's session is welcomed");
    };
    assert!(welcome.compatible, "the front reads protocol 3");
    assert_eq!(welcome.protocol, orch_proto::v3::PROTOCOL);
    assert_eq!(welcome.instance.as_str(), INSTANCE);
    assert_eq!(welcome.project_id, PROJECT_ID);
    client
}

/// One request and its terminal reply, as JSON.
async fn ask(client: &mut Client, id: u64, op: &str, args: &str) -> Value {
    send(
        client,
        &format!(r#"{{"id":{id},"req":{{"op":"{op}","args":{args}}}}}"#),
    )
    .await;
    serde_json::from_str(&line(client).await).expect("a reply is JSON")
}

/// The next line of a subscriber, which must be an event frame.
async fn notice(client: &mut Client) -> EventFrame {
    let line = line(client).await;
    serde_json::from_str(line.trim_end()).expect("the notice is an event frame")
}

/// Watch a client for a line that must not come.
async fn quiet(client: &mut Client, what: &str) {
    let mut line = String::new();
    match timeout(QUIET, client.reader.read_line(&mut line)).await {
        Err(_) => {}
        Ok(Ok(0)) => panic!("{what}: the front closed the session"),
        Ok(Ok(_)) => panic!("{what}: the front answered {:?}", line.trim_end()),
        Ok(Err(error)) => panic!("{what}: {error}"),
    }
}

/// The front routes a read and a supported write through the owner's real
/// handle to SQLite, and a subscriber receives the write's notice once, after
/// the commit. Teardown follows the composer's order: the sessions end, then
/// the owner stops and gives its directory back.
#[tokio::test]
async fn joined_front_over_a_real_handle_routes_a_read_and_a_supported_write_and_notices_the_write()
{
    let invented = Invented::new();
    let runtime = invented.build().await;
    let server = invented.serve(
        &runtime,
        Arc::new(StopControl::new()),
        Arc::new(OperationBoundary::new()),
    );
    let mut writer = connect(&server, &invented.project).await;
    let mut subscriber = connect(&server, &invented.project).await;

    // A subscriber is acknowledged before anything changes.
    let ack = ask(&mut subscriber, 1, "subscribe", r#"{"stores":["context"]}"#).await;
    assert_eq!(ack["id"], 1, "{ack}");
    assert!(ack.get("err").is_none(), "{ack}");
    let ack: SubscribeAck =
        serde_json::from_value(ack["ok"].clone()).expect("the subscribe reply decodes");
    assert_eq!(ack.instance, INSTANCE);
    assert_eq!(ack.seq, 0);

    // A read reaches SQLite through the handle: nothing is stored yet.
    let before = ask(&mut writer, 1, "context.get", &get()).await;
    assert_eq!(before["id"], 1, "{before}");
    assert!(before.get("err").is_none(), "{before}");
    assert!(before["ok"].is_null(), "{before}");
    assert_eq!(before["commit_seq"], 0, "{before}");

    // A supported write settles through the handle as the front's first commit.
    let written = ask(&mut writer, 2, "context.set", &set(VALUE)).await;
    assert_eq!(written["id"], 2, "{written}");
    assert!(written.get("err").is_none(), "{written}");
    assert_eq!(written["commit_seq"], 1, "{written}");
    assert!(written.get("replayed").is_none(), "{written}");
    assert_eq!(written["ok"]["key"], KEY, "{written}");
    assert_eq!(written["ok"]["revision"], 1, "{written}");
    assert_eq!(written["ok"]["value"], VALUE, "{written}");

    // The same read now answers the stored row.
    let after = ask(&mut writer, 3, "context.get", &get()).await;
    assert_eq!(after["id"], 3, "{after}");
    assert!(after.get("err").is_none(), "{after}");
    assert_eq!(after["ok"]["key"], KEY, "{after}");
    assert_eq!(after["ok"]["value"], VALUE, "{after}");
    assert_eq!(after["ok"]["revision"], 1, "{after}");
    assert_eq!(after["commit_seq"], 1, "{after}");

    // The subscriber receives exactly the write's notice, after its commit.
    let notice = notice(&mut subscriber).await;
    assert_eq!(notice.ev.subscription, ack.subscription);
    assert_eq!(notice.ev.instance.as_str(), INSTANCE);
    assert_eq!(notice.ev.seq, 1);
    assert_eq!(notice.ev.body, change(1));
    quiet(&mut subscriber, "no second notice").await;

    server.begin_drain();
    assert!(server.wait_idle(BOUND).await, "the sessions end");
    stop_owner(runtime).await;
    invented.released();
}

/// The front keeps no runtime. The owner alone is consumed by its stop while
/// the server, its front and both of its sessions are still held, and the stop
/// ends and gives the directory back regardless. The front then answers a read
/// and a write before anything is handed out, publishes nothing, and tears its
/// own sessions down without an owner.
#[tokio::test]
async fn joined_front_keeps_no_runtime_so_the_owner_stops_and_frees_its_directory_while_the_front_lives()
 {
    let invented = Invented::new();
    let runtime = invented.build().await;
    let server = invented.serve(
        &runtime,
        Arc::new(StopControl::new()),
        Arc::new(OperationBoundary::new()),
    );
    let mut owner = connect(&server, &invented.project).await;
    let mut subscriber = connect(&server, &invented.project).await;
    let ack = ask(&mut subscriber, 1, "subscribe", r#"{"stores":["context"]}"#).await;
    let ack: SubscribeAck =
        serde_json::from_value(ack["ok"].clone()).expect("the subscribe reply decodes");

    // While the owner lives, the front routes a write and notices it.
    let written = ask(&mut owner, 1, "context.set", &set(VALUE)).await;
    assert_eq!(written["ok"]["value"], VALUE, "{written}");
    assert_eq!(written["ok"]["revision"], 1, "{written}");
    let notice = notice(&mut subscriber).await;
    assert_eq!(notice.ev.subscription, ack.subscription);
    assert_eq!(notice.ev.body, change(1));

    // The owner alone is consumed by its stop; the front and its sessions live.
    assert!(server.has_joined_connections());
    stop_owner(runtime).await;
    assert!(
        server.has_joined_connections(),
        "the front and its sessions outlive the owner"
    );
    invented.released();

    // The handle answers before anything is handed out, a read and a write alike.
    let read = ask(&mut owner, 2, "context.get", &get()).await;
    assert_eq!(read["id"], 2, "{read}");
    assert_eq!(read["err"]["code"], "shutting_down", "{read}");
    assert_eq!(read["err"]["execution"], "not_executed", "{read}");
    let written = ask(&mut owner, 3, "context.set", &set("after the stop")).await;
    assert_eq!(written["id"], 3, "{written}");
    assert_eq!(written["err"]["code"], "shutting_down", "{written}");
    assert_eq!(written["err"]["execution"], "not_executed", "{written}");
    // Nothing was committed, so nothing is published.
    quiet(&mut subscriber, "no notice for a refused write").await;

    // The front's own teardown needs no owner.
    server.begin_drain();
    assert!(
        server.wait_idle(BOUND).await,
        "the sessions end without the owner"
    );
    assert!(!server.has_joined_connections());
}
