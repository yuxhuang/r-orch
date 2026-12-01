//! Shared outbound context; legacy state phases retain their original ordering.
use std::sync::Arc;

use orch_core::error::{Error, Result};
use orch_domain::{Agent, Message, MessageChannel, MessageStatus, RemoteConfig, RemoteStatus};
use orch_engine::peer_facade::PeerFacade;
use tokio::io::AsyncWrite;

use crate::{Context, Shutdown, protocol::Frame};

#[derive(Clone)]
enum Services {
    Legacy(Context),
    Native(Arc<dyn PeerFacade>),
}

#[derive(Clone)]
pub(crate) struct LinkContext {
    pub(crate) stop: Shutdown,
    pub(crate) instance_id: String,
    pub(crate) name: String,
    services: Services,
}

impl From<Context> for LinkContext {
    fn from(ctx: Context) -> Self {
        Self {
            stop: ctx.stop.clone(),
            instance_id: ctx.instance_id.clone(),
            name: ctx.name.clone(),
            services: Services::Legacy(ctx),
        }
    }
}

impl LinkContext {
    pub(crate) fn native(
        owner: Arc<dyn PeerFacade>,
        stop: Shutdown,
        instance_id: String,
        name: String,
    ) -> Self {
        Self {
            stop,
            instance_id,
            name,
            services: Services::Native(owner),
        }
    }
    pub(crate) fn fork_link(&mut self) {
        self.stop = Shutdown::default();
        if let Services::Legacy(ctx) = &mut self.services {
            ctx.stop = self.stop.clone();
            // One store per link owns its health lease, as in the legacy path.
            ctx.store = orch_infra::storage::remote::FileRemoteStore::new(ctx.engine.paths.clone());
        }
    }
    pub(crate) async fn write<W: AsyncWrite + Unpin>(
        &self,
        writer: &mut W,
        frame: &Frame,
    ) -> std::io::Result<()> {
        self.stop.io(crate::codec::write_frame(writer, frame)).await
    }
    pub(crate) async fn configs(&self) -> Result<Vec<RemoteConfig>> {
        match &self.services {
            Services::Legacy(ctx) => ctx.ordered(false, ctx.store.list()).await,
            Services::Native(owner) => {
                let configs = owner.remotes().await?;
                let mut aliases = std::collections::BTreeSet::new();
                for config in &configs {
                    orch_infra::storage::remote::validate_alias(&config.alias)?;
                    if !aliases.insert(&config.alias) {
                        return Err(Error::other("Duplicate peer registration"));
                    }
                }
                Ok(configs)
            }
        }
    }
    pub(crate) async fn read_status(&self, alias: &str) -> Result<Option<RemoteStatus>> {
        match &self.services {
            Services::Legacy(ctx) => ctx.ordered(false, ctx.store.read_status(alias)).await,
            Services::Native(owner) => owner.read_status(alias).await,
        }
    }
    pub(crate) async fn publish_status(
        &self,
        config: &RemoteConfig,
        status: &RemoteStatus,
    ) -> Result<()> {
        match &self.services {
            Services::Legacy(ctx) => ctx
                .ordered(true, ctx.store.publish_registered_status(config, status))
                .await
                .map(|_| ()),
            Services::Native(owner) => owner.publish_status(config, status).await,
        }
    }
    pub(crate) fn offline(&self, alias: &str) {
        match &self.services {
            Services::Legacy(ctx) => ctx.store.mark_link_offline(alias),
            Services::Native(owner) => owner.offline(alias),
        }
    }
    pub(crate) fn now_ms(&self) -> i64 {
        match &self.services {
            Services::Legacy(ctx) => ctx.engine.clock.now_ms(),
            Services::Native(owner) => owner.now_ms(),
        }
    }
    pub(crate) fn now_iso(&self) -> String {
        match &self.services {
            Services::Legacy(ctx) => ctx.engine.clock.now_iso(),
            Services::Native(owner) => orch_core::clock::iso_from_epoch_ms(owner.now_ms()),
        }
    }
    pub(crate) fn error(&self, error: String, context: String) {
        match &self.services {
            Services::Legacy(ctx) => {
                ctx.engine
                    .events
                    .emit(orch_domain::OrchestratorEvent::OrchestratorError {
                        error,
                        context,
                        fatal: false,
                    })
            }
            Services::Native(owner) => owner.report_error(&error, &context),
        }
    }
    pub(crate) fn status_error(&self, alias: &str, error: &Error) {
        let context = match &self.services {
            Services::Legacy(ctx) => format!(
                "Write peer status for {alias}; remote dispatch unavailable. Check permissions and free space in {}",
                ctx.engine.paths.remotes_dir().display()
            ),
            Services::Native(_) => {
                format!("Write peer status for {alias}; remote dispatch unavailable")
            }
        };
        self.error(error.to_string(), context);
    }
    pub(crate) async fn local_agents(&self) -> Result<Vec<Agent>> {
        match &self.services {
            Services::Legacy(ctx) => ctx.local_agents().await,
            Services::Native(owner) => {
                let agents = owner.local_agents().await?;
                orch_infra::storage::remote::validate_snapshot(&agents)?;
                Ok(orch_infra::storage::remote::public_snapshot::project(
                    &agents,
                ))
            }
        }
    }
    pub(crate) async fn outbox(&self, alias: &str) -> Result<Vec<Frame>> {
        match &self.services {
            Services::Legacy(ctx) => ctx.outbox(alias).await,
            Services::Native(owner) => {
                let mut frames = Vec::new();
                for message in owner.outbox(alias).await? {
                    if message.status != MessageStatus::Pending {
                        continue;
                    }
                    let Some((to, peer)) = message
                        .to_agent_id
                        .as_deref()
                        .and_then(|to| to.rsplit_once('@'))
                    else {
                        continue;
                    };
                    if peer != alias {
                        continue;
                    }
                    let frame = Frame::Msg {
                        id: message.id.clone(),
                        from: message.from_agent_id,
                        to: to.into(),
                        subject: message.subject,
                        body: message.body,
                        reply_to: message.reply_to,
                    };
                    if crate::codec::fits(&frame) {
                        frames.push(frame);
                    } else {
                        owner
                            .acknowledge_message(
                                alias,
                                &message.id,
                                Some("message too large for remote frame"),
                            )
                            .await?;
                    }
                }
                Ok(frames)
            }
        }
    }
    pub(crate) async fn ingest(&self, alias: &str, frame: &Frame) -> Result<Option<Frame>> {
        match &self.services {
            Services::Legacy(ctx) => ctx.ingest(alias, frame).await,
            Services::Native(owner) => {
                let Frame::Msg {
                    id,
                    from,
                    to,
                    subject,
                    body,
                    reply_to,
                } = frame
                else {
                    return Err(Error::invalid_arguments("Expected peer message"));
                };
                let message = Message {
                    id: id.clone(),
                    channel: MessageChannel::Direct,
                    from_agent_id: from.clone(),
                    to_agent_id: Some(to.clone()),
                    subject: subject.clone(),
                    body: body.clone(),
                    reply_to: reply_to.clone(),
                    created_at: self.now_iso(),
                    expires_at: None,
                    status: MessageStatus::Pending,
                    delivered_at: None,
                    team_id: None,
                };
                Ok(owner
                    .ingest(alias, message)
                    .await?
                    .map(|reason| Frame::MsgAck {
                        id: id.clone(),
                        reason,
                    }))
            }
        }
    }
    pub(crate) async fn msg_ack(&self, alias: &str, id: &str, reason: Option<&str>) -> Result<()> {
        match &self.services {
            Services::Legacy(ctx) => ctx.msg_ack(alias, id, reason).await,
            Services::Native(owner) => {
                let reason =
                    reason.map(|text| orch_infra::storage::remote::metadata_text(text, 256));
                if let Err(error) = owner
                    .acknowledge_message(alias, id, reason.as_deref())
                    .await
                {
                    self.error(
                        error.to_string(),
                        format!("Peer {alias} message acknowledge; session remains connected"),
                    );
                }
                Ok(())
            }
        }
    }
}
