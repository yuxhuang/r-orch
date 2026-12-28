//! Connection-local transport controls and daemon-side mode enforcement.
use super::{Observations, OpContext, ServiceHandler, invalid};
use crate::coordinator::OpResult;
use crate::hub::Hub;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use nix::dir::Dir;
use nix::errno::Errno;
use nix::fcntl::{OFlag, openat};
use nix::sys::stat::Mode;
use nix::unistd::{UnlinkatFlags, unlinkat};
use orch_infra::data_dir::staging::{ScratchFile, Staging};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::limits;
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::ops::{OpClass, Request, args::*, results::*};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::ffi::OsStr;
use std::fs::{DirBuilder, File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

fn validate_private_directory(file: &File) -> OpResult<()> {
    let metadata = file
        .metadata()
        .map_err(|_| invalid("cannot inspect staging directory"))?;
    if metadata.uid() != nix::unistd::geteuid().as_raw() || metadata.mode() & 0o077 != 0 {
        return Err(invalid(
            "staging directory must be owned by this uid and private",
        ));
    }
    Ok(())
}

fn private_directory(path: &Path) -> OpResult<()> {
    if let Err(error) = DirBuilder::new().mode(0o700).create(path)
        && error.kind() != std::io::ErrorKind::AlreadyExists
    {
        return Err(invalid("cannot create staging directory"));
    }
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(nix::libc::O_DIRECTORY | nix::libc::O_NOFOLLOW)
        .open(path)
        .map_err(|_| invalid("staging directory must be a real directory"))?;
    // Never repair permissions on an unverified pre-existing directory.
    validate_private_directory(&file)
}

fn private_directory_at(parent: &File, name: &str) -> OpResult<Option<File>> {
    let fd = match openat(
        parent,
        name,
        OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
        Mode::empty(),
    ) {
        Ok(fd) => fd,
        Err(Errno::ENOENT) => return Ok(None),
        Err(_) => return Err(invalid("cannot open private staging directory")),
    };
    let file = File::from(fd);
    validate_private_directory(&file)?;
    Ok(Some(file))
}

fn cleanup_stale_directory(file: File, extension: &str) -> OpResult<()> {
    let fd = file
        .try_clone()
        .map_err(|_| invalid("cannot inspect stale transfer directory"))?;
    let mut directory =
        Dir::from_fd(fd.into()).map_err(|_| invalid("cannot inspect stale transfer directory"))?;
    for entry in directory.iter() {
        let entry = entry.map_err(|_| invalid("cannot inspect stale transfer"))?;
        let name = entry.file_name();
        if Path::new(OsStr::from_bytes(name.to_bytes()))
            .extension()
            .is_some_and(|ext| ext == extension)
        {
            // Names come from the pinned directory; unlinkat never follows a
            // final symlink, and a renamed ancestor cannot redirect removal.
            unlinkat(&file, name, UnlinkatFlags::NoRemoveDir)
                .map_err(|_| invalid("cannot remove stale transfer"))?;
        }
    }
    Ok(())
}

pub(super) fn authorize(ctx: &OpContext, request: &Request) -> OpResult<()> {
    let refuse = || {
        ErrorBody::new(
            ErrorCode::NotPermitted,
            "operation is not permitted for this session",
            Execution::NotExecuted,
        )
    };
    let name = request.name();
    let class = request.class(); // Never trust ctx.class from a raw client.
    if ctx.session.mode == SessionMode::ReadOnly
        && class != OpClass::Read
        && !matches!(name, "subscribe" | "unsubscribe" | "request.cancel")
    {
        return Err(refuse());
    }
    if ctx.session.caller.kind != CallerKind::Mcp {
        return Ok(());
    }
    // Exactly the existing MCP tool/resource surface and required transport
    // helpers. Owning the socket is not permission to widen an MCP mode.
    let exposed = matches!(
        name,
        "status.get"
            | "task.create"
            | "task.list"
            | "task.get"
            | "task.assign"
            | "task.cancel"
            | "task.approve"
            | "task.reject"
            | "task.retry"
            | "task.definition.get"
            | "task.definition.apply"
            | "agent.create"
            | "agent.list"
            | "agent.get"
            | "agent.remove"
            | "agent.enable"
            | "agent.disable"
            | "agent.autonomous"
            | "agent.definition.get"
            | "agent.definition.apply"
            | "goal.create"
            | "goal.list"
            | "goal.get"
            | "goal.update"
            | "goal.status"
            | "goal.delete"
            | "message.send"
            | "message.broadcast"
            | "message.inbox"
            | "message.list"
            | "context.set"
            | "context.get"
            | "context.list"
            | "context.delete"
            | "team.create"
            | "team.list"
            | "team.get"
            | "team.join"
            | "team.leave"
            | "team.add_task"
            | "team.set_lead"
            | "team.disband"
            | "config.get"
            | "config.set"
            | "config.definition.get"
            | "config.definition.apply"
            | "run.list"
            | "run.get"
            | "run.events"
            | "run.events_tail"
            | "remote.list"
            | "remote.status"
            | "doctor.run"
            | "subscribe"
            | "unsubscribe"
            | "request.cancel"
            | "transfer.begin"
            | "transfer.chunk"
            | "transfer.finish"
    );
    if !exposed {
        return Err(refuse());
    }
    if class == OpClass::Destructive && ctx.session.mode != SessionMode::AllowDestructive {
        return Err(refuse());
    }
    if matches!(request,Request::GoalStatus(a) if a.force)
        && ctx.session.mode != SessionMode::AllowDestructive
    {
        return Err(refuse());
    }
    if matches!(request,Request::TransferBegin(a) if a.purpose==TransferPurpose::ClipboardImage) {
        return Err(refuse());
    }
    Ok(())
}

enum Scratch {
    Legacy(PathBuf),
    Native(ScratchFile),
}

impl Scratch {
    fn path(&self) -> &Path {
        match self {
            Self::Legacy(path) => path,
            Self::Native(file) => file.ticket(),
        }
    }

    fn read(&self, limit: usize) -> OpResult<Vec<u8>> {
        let result = match self {
            Self::Legacy(path) => File::open(path).and_then(|file| {
                let mut bytes = Vec::new();
                file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
                Ok(bytes)
            }),
            Self::Native(file) => file.read(limit).map_err(std::io::Error::other),
        };
        result.map_err(|_| invalid("cannot read staged transfer"))
    }

    fn append(&self, offset: usize, bytes: &[u8]) -> std::io::Result<()> {
        match self {
            Self::Legacy(path) => OpenOptions::new().append(true).open(path)?.write_all(bytes),
            Self::Native(file) => file.append(offset, bytes).map_err(std::io::Error::other),
        }
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if let Self::Legacy(path) = self {
            let _ = std::fs::remove_file(path);
        }
    }
}

pub(super) enum TransferRoot<'a> {
    Legacy(&'a Path),
    Native(&'a Staging),
}

impl TransferRoot<'_> {
    fn create(&self, stem: &str, image: bool) -> OpResult<Scratch> {
        let (folder, ext, error) = if image {
            ("staged", "png", "cannot stage image")
        } else {
            ("transfers", "part", "cannot create staged transfer")
        };
        match self {
            Self::Native(root) => {
                let file = if image {
                    root.image(stem)
                } else {
                    root.transfer(stem)
                };
                file.map(Scratch::Native).map_err(|_| invalid(error))
            }
            Self::Legacy(root) => {
                let directory = root.join("run").join(folder);
                if !image {
                    private_directory(&root.join("run"))?;
                }
                private_directory(&directory)?;
                let path = directory.join(format!("{stem}.{ext}"));
                OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(&path)
                    .map_err(|_| invalid(error))?;
                Ok(Scratch::Legacy(path))
            }
        }
    }
}

struct Transfer {
    purpose: TransferPurpose,
    total: usize,
    file: Scratch,
    len: usize,
    next: u64,
    sealed: bool,
    touched: Instant,
}

impl Transfer {
    fn read(&self) -> OpResult<Vec<u8>> {
        let data = self.file.read(self.total)?;
        if data.len() != self.len || data.len() > self.total {
            return Err(invalid("staged transfer length changed"));
        }
        Ok(data)
    }
}

struct StagedImage {
    file: Scratch,
    bytes: usize,
    pending: bool,
}

#[derive(Default)]
pub(super) struct Transfers {
    entries: HashMap<(u64, String), Transfer>,
    images: HashMap<(u64, PathBuf), StagedImage>,
    reserved: usize,
    next: u64,
}

impl Transfers {
    pub(super) fn remove_session(&mut self, session: u64) {
        self.entries.retain(|(id, _), _| *id != session);
        self.images.retain(|(id, _), _| *id != session);
        self.recount();
    }
    pub(super) fn expire(&mut self) {
        self.entries
            .retain(|_, t| t.touched.elapsed() < limits::TRANSFER_INACTIVITY);
        self.recount();
    }
    fn recount(&mut self) {
        self.reserved = self.entries.values().map(|t| t.total).sum::<usize>()
            + self.images.values().map(|image| image.bytes).sum::<usize>();
    }
    fn remove(&mut self, key: &(u64, String)) -> Option<Transfer> {
        let transfer = self.entries.remove(key)?;
        self.reserved -= transfer.total;
        Some(transfer)
    }
    pub(super) fn stage_image(
        &mut self,
        session: u64,
        token: &TransferToken,
        root: TransferRoot<'_>,
        image_name: impl FnOnce() -> String,
    ) -> OpResult<StagedAttachment> {
        self.expire();
        let key = (session, token.0.to_string());
        let transfer = self
            .entries
            .get(&key)
            .ok_or_else(|| invalid("transfer does not exist or expired"))?;
        if !transfer.sealed || transfer.purpose != TransferPurpose::ClipboardImage {
            return Err(invalid("sealed clipboard-image transfer required"));
        }
        let bytes = transfer.read()?;
        if !bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
            return Err(invalid("image: expected PNG bytes"));
        }
        let file = root.create(&image_name(), true)?;
        let path = file.path().to_owned();
        let wire = orch_proto::path::WirePath::new(path.clone())
            .map_err(|_| invalid("staged image path exceeds protocol limit"))?;
        file.append(0, &bytes)
            .map_err(|_| invalid("cannot write staged image"))?;
        let transfer = self.entries.remove(&key).expect("transfer checked");
        // Ownership changes from sealed upload to attachment source. Its byte
        // reservation survives until copying into a task or session cleanup.
        self.images.insert(
            (session, path.clone()),
            StagedImage {
                file,
                bytes: transfer.total,
                pending: false,
            },
        );
        Ok(StagedAttachment {
            path: wire,
            bytes: transfer.total as u64,
        })
    }

    pub(super) fn reserve_images(
        &mut self,
        session: u64,
        paths: &[PathBuf],
        names: Vec<String>,
    ) -> OpResult<Vec<(String, Vec<u8>)>> {
        let keys: Vec<_> = paths.iter().cloned().map(|path| (session, path)).collect();
        let images =
            keys.iter()
                .map(|key| {
                    let image = self.images.get(key).ok_or_else(|| {
                        invalid("staged attachment does not exist in this session")
                    })?;
                    if image.pending {
                        return Err(invalid("staged attachment has an unsettled write"));
                    }
                    Ok(image)
                })
                .collect::<OpResult<Vec<_>>>()?;
        let bytes = images
            .into_iter()
            .zip(names)
            .map(|(image, name)| {
                let bytes = image.file.read(image.bytes)?;
                if bytes.len() != image.bytes {
                    return Err(invalid("staged attachment length changed"));
                }
                Ok((name, bytes))
            })
            .collect::<OpResult<Vec<_>>>()?;
        for key in keys {
            self.images
                .get_mut(&key)
                .expect("reserved image is still present")
                .pending = true;
        }
        Ok(bytes)
    }

    pub(super) fn release_images(&mut self, session: u64, paths: &[PathBuf]) {
        for path in paths {
            if let Some(image) = self.images.get_mut(&(session, path.clone())) {
                image.pending = false;
            }
        }
    }

    pub(super) fn retire_images(&mut self, session: u64, paths: &[PathBuf]) {
        for path in paths {
            if let Some(image) = self.images.remove(&(session, path.clone())) {
                self.reserved -= image.bytes;
            }
        }
    }

    pub(super) fn take_transfer_for(
        &mut self,
        session: u64,
        token: &TransferToken,
        purpose: TransferPurpose,
    ) -> OpResult<Vec<u8>> {
        self.expire();
        let key = (session, token.0.to_string());
        let transfer = self
            .entries
            .get(&key)
            .ok_or_else(|| invalid("transfer does not exist or expired"))?;
        if !transfer.sealed {
            return Err(invalid("transfer is not sealed"));
        }
        if transfer.purpose != purpose {
            return Err(invalid(
                "transfer purpose does not match consuming operation",
            ));
        }
        self.remove(&key).expect("transfer checked").read()
    }
    pub(super) fn begin(
        &mut self,
        session: u64,
        a: TransferBeginArgs,
        root: TransferRoot<'_>,
    ) -> OpResult<TransferHandle> {
        let total =
            usize::try_from(a.total_bytes).map_err(|_| invalid("transfer exceeds byte limit"))?;
        if total == 0 || total > limits::MAX_TRANSFER_BYTES {
            return Err(invalid("transfer exceeds byte limit"));
        }
        self.expire();
        if self.entries.len() + self.images.len() >= limits::MAX_QUEUED_OPERATIONS
            || self.entries.keys().filter(|(id, _)| *id == session).count() >= 1
        {
            return Err(ErrorBody::new(
                ErrorCode::Overloaded,
                "transfer count limit reached",
                Execution::NotExecuted,
            ));
        }
        if self.reserved.saturating_add(total) > limits::MAX_STAGED_BYTES {
            return Err(ErrorBody::new(
                ErrorCode::Overloaded,
                "staged transfer budget is full",
                Execution::NotExecuted,
            ));
        }
        self.next += 1;
        let token = TransferToken(
            format!("transfer_{}_{}", session, self.next)
                .try_into()
                .map_err(|_| invalid("transfer token invalid"))?,
        );
        let stem = format!("{}-{}", std::process::id(), &*token.0);
        let file = root.create(&stem, false)?;
        self.reserved += total;
        self.entries.insert(
            (session, token.0.to_string()),
            Transfer {
                purpose: a.purpose,
                total,
                file,
                len: 0,
                next: 0,
                sealed: false,
                touched: Instant::now(),
            },
        );
        Ok(TransferHandle {
            token,
            sealed: false,
        })
    }
    pub(super) fn chunk(&mut self, session: u64, a: TransferChunkArgs) -> OpResult<()> {
        let bytes = STANDARD
            .decode(a.data_base64.as_bytes())
            .map_err(|_| invalid("transfer chunk has invalid base64"))?;
        if bytes.len() > limits::MAX_CHUNK_BYTES {
            return Err(invalid("transfer chunk exceeds byte limit"));
        }
        self.expire();
        let key = (session, a.token.0.to_string());
        let transfer = self
            .entries
            .get_mut(&key)
            .ok_or_else(|| invalid("transfer does not exist or expired"))?;
        if transfer.sealed
            || a.n != transfer.next
            || transfer.len.saturating_add(bytes.len()) > transfer.total
        {
            self.remove(&key);
            return Err(invalid("invalid transfer chunk sequence or length"));
        }
        if transfer.file.append(transfer.len, &bytes).is_err() {
            self.remove(&key);
            return Err(invalid("cannot write staged transfer"));
        }
        transfer.len += bytes.len();
        transfer.next += 1;
        transfer.touched = Instant::now();
        Ok(())
    }
    pub(super) fn finish(
        &mut self,
        session: u64,
        a: TransferFinishArgs,
    ) -> OpResult<TransferHandle> {
        self.expire();
        let key = (session, a.token.0.to_string());
        let transfer = self
            .entries
            .get_mut(&key)
            .ok_or_else(|| invalid("transfer does not exist or expired"))?;
        let digest = format!("{:x}", Sha256::digest(transfer.read()?));
        if transfer.sealed || transfer.len != transfer.total || digest != a.sha256.as_ref() {
            self.remove(&key);
            return Err(invalid("transfer length or digest mismatch"));
        }
        transfer.sealed = true;
        transfer.touched = Instant::now();
        Ok(TransferHandle {
            token: a.token,
            sealed: true,
        })
    }
}

impl ServiceHandler {
    /// Call once after acquiring project ownership, before admitting sessions.
    /// Only this daemon's private transfer files are startup scratch space.
    pub fn cleanup_stale_transfers(&self) -> OpResult<()> {
        let root = OpenOptions::new()
            .read(true)
            .custom_flags(nix::libc::O_DIRECTORY | nix::libc::O_NOFOLLOW)
            .open(self.engine.paths.root())
            .map_err(|_| invalid("cannot inspect staging root"))?;
        let Some(run) = private_directory_at(&root, "run")? else {
            return Ok(());
        };
        for (name, extension) in [("transfers", "part"), ("staged", "png")] {
            if let Some(directory) = private_directory_at(&run, name)? {
                cleanup_stale_directory(directory, extension)?;
            }
        }
        Ok(())
    }

    pub(super) fn finish_staged_paths(&self, paths: &[PathBuf]) {
        let mut transfers = self.transfers.lock().unwrap_or_else(|e| e.into_inner());
        transfers
            .images
            .retain(|(_, path), _| !paths.contains(path));
        transfers.recount();
    }

    pub(super) async fn stage_image_transfer(
        &self,
        ctx: &OpContext,
        token: &TransferToken,
    ) -> OpResult<StagedAttachment> {
        self.transfers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stage_image(
                ctx.session_id,
                token,
                TransferRoot::Legacy(&self.engine.paths.root()),
                || self.engine.ids.generate("img"),
            )
    }

    pub(super) async fn take_transfer(
        &self,
        ctx: &OpContext,
        token: &TransferToken,
    ) -> OpResult<Vec<u8>> {
        self.take_transfer_for(ctx, token, TransferPurpose::Document)
            .await
    }

    pub(super) async fn take_transfer_for(
        &self,
        ctx: &OpContext,
        token: &TransferToken,
        purpose: TransferPurpose,
    ) -> OpResult<Vec<u8>> {
        self.transfers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take_transfer_for(ctx.session_id, token, purpose)
    }

    pub(super) async fn transfer_begin(
        &self,
        ctx: &OpContext,
        args: TransferBeginArgs,
    ) -> OpResult<TransferHandle> {
        self.transfers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .begin(
                ctx.session_id,
                args,
                TransferRoot::Legacy(&self.engine.paths.root()),
            )
    }

    pub(super) async fn transfer_chunk(
        &self,
        ctx: &OpContext,
        args: TransferChunkArgs,
    ) -> OpResult<()> {
        self.transfers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .chunk(ctx.session_id, args)
    }

    pub(super) async fn transfer_finish(
        &self,
        ctx: &OpContext,
        args: TransferFinishArgs,
    ) -> OpResult<TransferHandle> {
        self.transfers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .finish(ctx.session_id, args)
    }
    pub(super) async fn subscribe(
        &self,
        ctx: &OpContext,
        args: SubscribeArgs,
    ) -> OpResult<SubscribeAck> {
        register_subscription(
            &self.hub,
            ctx,
            &self.control.next_subscription,
            &self.control.instance(),
            self.coordinator.current_commit_seq(),
            args,
        )
    }
    pub(super) async fn unsubscribe(&self, ctx: &OpContext, args: UnsubscribeArgs) -> OpResult<()> {
        self.hub.remove(ctx.session_id, args.subscription);
        Ok(())
    }
    pub(super) async fn request_cancel(
        &self,
        ctx: &OpContext,
        a: RequestCancelArgs,
    ) -> OpResult<()> {
        cancel_observation(&self.observations, ctx.session_id, a);
        Ok(())
    }
}

pub(super) fn register_subscription(
    hub: &Hub,
    ctx: &OpContext,
    next_subscription: &AtomicU64,
    instance: &str,
    commit_seq: u64,
    args: SubscribeArgs,
) -> OpResult<SubscribeAck> {
    let id = next_subscription.fetch_add(1, Ordering::Relaxed);
    let wire_instance =
        orch_proto::bounded::Id::new(instance).map_err(|_| invalid("invalid daemon instance"))?;
    if !hub.register(
        ctx.session_id,
        ctx.event_output.clone(),
        id,
        wire_instance,
        commit_seq,
        args,
    ) {
        return Err(ErrorBody::new(
            ErrorCode::Overloaded,
            "subscription limit reached or session closed",
            Execution::NotExecuted,
        ));
    }
    Ok(SubscribeAck {
        subscription: id,
        instance: instance.into(),
        seq: 0,
    })
}

pub(super) fn cancel_observation(
    observations: &Mutex<Observations>,
    session: u64,
    args: RequestCancelArgs,
) {
    if let Some(cancelled) = observations
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&(session, args.id))
    {
        cancelled.store(true, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_proto::handshake::{Caller, Session};
    fn ctx(mode: SessionMode) -> OpContext {
        OpContext::new(Session {
            caller: Caller {
                kind: CallerKind::Mcp,
                agent_id: None,
                pid: None,
            },
            mode,
        })
    }
    #[cfg(target_os = "linux")]
    fn staging_fixture() -> (
        tempfile::TempDir,
        std::sync::Arc<orch_infra::data_dir::DataDir>,
    ) {
        use orch_infra::data_dir::{DataDir, Holder, LockKind};
        let temp = tempfile::tempdir().expect("private invented project");
        let data = DataDir::acquire(
            &temp.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .expect("acquire invented data directory");
        (temp, std::sync::Arc::new(data))
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn native_scratch_transfer_vectors() {
        let (project, data) = staging_fixture();
        let staging = Staging::recover(&data).expect("scratch begins empty");
        let legacy = project.path().join(".orchestry");
        std::fs::create_dir(&legacy).expect("invented legacy directory");
        std::fs::write(legacy.join("canary"), b"unchanged").expect("invented legacy sentinel");
        let mut table = Transfers::default();
        let png = b"\x89PNG\r\n\x1a\nhello";
        let begin = |table: &mut Transfers, session, purpose, bytes: &[u8]| {
            table.begin(
                session,
                TransferBeginArgs {
                    purpose,
                    total_bytes: bytes.len() as u64,
                },
                TransferRoot::Native(&staging),
            )
        };
        let chunk = |table: &mut Transfers, session, token: &TransferToken, n, bytes: &[u8]| {
            table.chunk(
                session,
                TransferChunkArgs {
                    token: token.clone(),
                    n,
                    data_base64: STANDARD.encode(bytes).try_into().expect("small chunk"),
                },
            )
        };
        let seal = |table: &mut Transfers, token: &TransferToken, bytes: &[u8]| {
            table.finish(
                1,
                TransferFinishArgs {
                    token: token.clone(),
                    sha256: format!("{:x}", Sha256::digest(bytes))
                        .try_into()
                        .expect("hash text"),
                },
            )
        };
        let stage = |table: &mut Transfers, session, token: &TransferToken| {
            table.stage_image(session, token, TransferRoot::Native(&staging), || {
                format!("image-{}", token.0.as_str())
            })
        };
        let clipboard = TransferPurpose::ClipboardImage;
        let token = begin(&mut table, 1, clipboard, png)
            .expect("begin first upload")
            .token;
        assert!(begin(&mut table, 1, clipboard, png).is_err());
        assert!(chunk(&mut table, 2, &token, 0, png).is_err());
        assert!(chunk(&mut table, 1, &token, 1, png).is_err());
        assert!(seal(&mut table, &token, png).is_err());
        let token = begin(&mut table, 1, clipboard, png)
            .expect("begin short upload")
            .token;
        chunk(&mut table, 1, &token, 0, &png[..3]).expect("accept short first chunk");
        assert!(seal(&mut table, &token, png).is_err());
        for (purpose, bytes) in [
            (TransferPurpose::Document, png.as_slice()),
            (clipboard, b"not PNG"),
        ] {
            let token = begin(&mut table, 1, purpose, bytes)
                .expect("begin purpose vector")
                .token;
            chunk(&mut table, 1, &token, 0, bytes).expect("send sealed candidate");
            seal(&mut table, &token, bytes).expect("seal candidate");
            assert!(stage(&mut table, 1, &token).is_err());
            table.remove_session(1);
        }
        let token = begin(&mut table, 1, clipboard, png)
            .expect("begin clipboard image")
            .token;
        chunk(&mut table, 1, &token, 0, png).expect("append PNG bytes");
        seal(&mut table, &token, png).expect("seal the PNG");
        assert!(stage(&mut table, 2, &token).is_err());
        let image = stage(&mut table, 1, &token).expect("stage PNG in its session");
        assert_eq!(image.bytes, png.len() as u64);
        assert!(image.path.as_path().exists());
        table.remove_session(2);
        assert!(image.path.as_path().exists());
        table.remove_session(1);
        assert!(!image.path.as_path().exists());
        assert_eq!(table.reserved, 0);
        assert_eq!(
            std::fs::read(legacy.join("canary")).expect("legacy survives"),
            b"unchanged"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn native_scratch_reservations_refuse_a_129th_entry_and_expire() {
        let (_project, data) = staging_fixture();
        let staging = Staging::recover(&data).expect("scratch begins empty");
        let mut table = Transfers::default();
        let begin = |table: &mut Transfers, session, total_bytes| {
            table.begin(
                session,
                TransferBeginArgs {
                    purpose: TransferPurpose::Document,
                    total_bytes,
                },
                TransferRoot::Native(&staging),
            )
        };
        for session in 0..128 {
            begin(&mut table, session, 1).expect("entry within count bound");
        }
        let extra = begin(&mut table, 128, 1).expect_err("129th entry must refuse");
        assert_eq!(extra.code, ErrorCode::Overloaded);
        assert_eq!(table.entries.len(), 128);
        assert_eq!(table.reserved, 128);

        for transfer in table.entries.values_mut() {
            transfer.touched = Instant::now() - limits::TRANSFER_INACTIVITY;
        }
        table.expire();
        assert!(table.entries.is_empty());
        assert_eq!(table.reserved, 0);
        for session in 0..4 {
            begin(&mut table, session, limits::MAX_TRANSFER_BYTES as u64).expect("within budget");
        }
        let overflow = begin(&mut table, 4, 1).expect_err("global byte budget must refuse");
        assert_eq!(overflow.code, ErrorCode::Overloaded);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn native_promoted_images_hold_the_shared_budget_until_retirement() {
        let (_project, data) = staging_fixture();
        let staging = Staging::recover(&data).expect("scratch begins empty");
        let mut table = Transfers::default();
        let begin = |table: &mut Transfers, session, total_bytes| {
            table.begin(
                session,
                TransferBeginArgs {
                    purpose: TransferPurpose::ClipboardImage,
                    total_bytes,
                },
                TransferRoot::Native(&staging),
            )
        };
        let max = limits::MAX_TRANSFER_BYTES;
        assert!(begin(&mut table, 0, max as u64 + 1).is_err());
        let mut bytes = vec![0; max];
        bytes[..8].copy_from_slice(b"\x89PNG\r\n\x1a\n");
        let digest: orch_proto::bounded::Id = format!("{:x}", Sha256::digest(&bytes))
            .try_into()
            .expect("digest fits the wire");
        let mut paths = Vec::new();
        for session in 0..4 {
            let token = begin(&mut table, session, max as u64)
                .expect("admit at the byte bound")
                .token;
            for (index, chunk) in bytes.chunks(limits::MAX_CHUNK_BYTES).enumerate() {
                table
                    .chunk(
                        session,
                        TransferChunkArgs {
                            token: token.clone(),
                            n: index as u64,
                            data_base64: STANDARD
                                .encode(chunk)
                                .try_into()
                                .expect("one bounded chunk"),
                        },
                    )
                    .expect("append chunk");
            }
            table
                .finish(
                    session,
                    TransferFinishArgs {
                        token: token.clone(),
                        sha256: digest.clone(),
                    },
                )
                .expect("seal maximum-size image");
            let image = table
                .stage_image(session, &token, TransferRoot::Native(&staging), || {
                    format!("invented-{session}")
                })
                .expect("promote image");
            paths.push(image.path.into_path_buf());
        }
        assert_eq!(table.reserved, limits::MAX_STAGED_BYTES);
        assert_eq!(
            begin(&mut table, 4, 1)
                .expect_err("promoted images still reserve bytes")
                .code,
            ErrorCode::Overloaded
        );
        let first = &paths[..1];
        let names = vec!["invented-0.png".to_owned()];
        assert!(table.reserve_images(4, first, names.clone()).is_err());
        assert_eq!(
            table
                .reserve_images(0, first, names.clone())
                .expect("own image")[0]
                .1,
            bytes
        );
        assert!(table.reserve_images(0, first, names.clone()).is_err());
        table.release_images(0, first);
        assert!(table.reserve_images(0, first, names).is_ok());
        assert_eq!(
            begin(&mut table, 4, 1)
                .expect_err("pending write retains reservation")
                .code,
            ErrorCode::Overloaded
        );
        table.retire_images(0, first);
        assert!(!first[0].exists());
        begin(&mut table, 4, max as u64).expect("retirement releases one full reservation");
        assert_eq!(table.reserved, limits::MAX_STAGED_BYTES);
    }

    #[test]
    fn raw_client_modes_cannot_bypass_daemon_policy() {
        for mode in [SessionMode::ReadOnly, SessionMode::Normal] {
            let err = authorize(
                &ctx(mode),
                &Request::TaskCancel(TaskCancelArgs {
                    id: "tsk_1".try_into().unwrap(),
                }),
            )
            .unwrap_err();
            assert_eq!(err.execution, Execution::NotExecuted);
        }
        let c = ctx(SessionMode::AllowDestructive);
        assert!(
            authorize(
                &c,
                &Request::TaskCancel(TaskCancelArgs {
                    id: "tsk_1".try_into().unwrap()
                })
            )
            .is_ok()
        );
        assert!(authorize(&c, &Request::DaemonStop(DaemonStopArgs {})).is_err());
        assert!(
            authorize(
                &c,
                &Request::MaintenanceExpireContext(MaintenanceExpireContextArgs {})
            )
            .is_err()
        );
    }
    #[test]
    fn force_requires_allow_destructive_even_for_mutate_class() {
        let r = Request::GoalStatus(GoalStatusArgs {
            id: "goal_1".try_into().unwrap(),
            status: orch_domain::GoalStatus::Achieved,
            force: true,
        });
        assert!(authorize(&ctx(SessionMode::Normal), &r).is_err());
        assert!(authorize(&ctx(SessionMode::AllowDestructive), &r).is_ok());
    }
    #[test]
    fn read_only_has_no_inbound_transfer() {
        let r = Request::TransferBegin(TransferBeginArgs {
            purpose: TransferPurpose::Document,
            total_bytes: 1,
        });
        assert!(authorize(&ctx(SessionMode::ReadOnly), &r).is_err());
    }
}

#[cfg(test)]
mod staging_tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    #[test]
    fn cleanup_keeps_using_checked_descriptors_after_directory_swaps() {
        for swap_run in [true, false] {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let run_path = root.join("run");
            let staging_path = run_path.join("transfers");
            private_directory(&run_path).unwrap();
            private_directory(&staging_path).unwrap();
            std::fs::write(staging_path.join("old.part"), b"stale").unwrap();
            let outside = root.join("outside");
            private_directory(&outside).unwrap();
            private_directory(&outside.join("transfers")).unwrap();
            std::fs::write(outside.join("keep.part"), b"sentinel").unwrap();
            std::fs::write(outside.join("transfers/keep.part"), b"sentinel").unwrap();
            let root_fd = File::open(root).unwrap();
            let run = private_directory_at(&root_fd, "run").unwrap().unwrap();
            if swap_run {
                std::fs::rename(&run_path, root.join("saved-run")).unwrap();
                symlink(&outside, &run_path).unwrap();
            }
            let staging = private_directory_at(&run, "transfers").unwrap().unwrap();
            if !swap_run {
                std::fs::rename(&staging_path, root.join("saved-staging")).unwrap();
                symlink(&outside, &staging_path).unwrap();
            }
            cleanup_stale_directory(staging, "part").unwrap();
            let old = if swap_run {
                root.join("saved-run/transfers/old.part")
            } else {
                root.join("saved-staging/old.part")
            };
            assert!(!old.exists(), "cleanup must use the checked directory");
            assert_eq!(
                std::fs::read(outside.join("keep.part")).unwrap(),
                b"sentinel"
            );
            assert_eq!(
                std::fs::read(outside.join("transfers/keep.part")).unwrap(),
                b"sentinel"
            );
        }
    }

    #[test]
    fn staging_creation_never_chmods_preexisting_directories_or_symlink_targets() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("staging");
        std::fs::create_dir(&path).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(private_directory(&path).is_err());
        assert_eq!(std::fs::metadata(&path).unwrap().mode() & 0o777, 0o755);
        let link = temp.path().join("link");
        symlink(&path, &link).unwrap();
        assert!(private_directory(&link).is_err());
        assert_eq!(std::fs::metadata(&path).unwrap().mode() & 0o777, 0o755);
        let created = temp.path().join("created");
        private_directory(&created).unwrap();
        assert_eq!(std::fs::metadata(&created).unwrap().mode() & 0o777, 0o700);
    }
}
