//! Shared outbound context; legacy state phases retain their original ordering.
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    future::pending,
    sync::Arc,
    time::Duration,
};

use orch_core::error::{Error, Result};
use orch_domain::{
    Agent, DomainError, Message, MessageChannel, MessageStatus, RemoteConfig, RemoteStatus,
};
use orch_engine::peer_facade::{LinkTicket, PeerFacade};
use tokio::{io::AsyncWrite, time::Instant};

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

/// The budget belongs to a single operation in a single session.
#[derive(Default)]
pub(crate) struct Refusals(Option<Instant>);

impl Refusals {
    pub(crate) fn record(&mut self, refused: bool, operation: &str) -> Result<()> {
        if !refused {
            self.0 = None;
        } else if self.0.get_or_insert_with(Instant::now).elapsed() >= Duration::from_secs(60) {
            return Err(Error::other(format!(
                "Peer {operation} overloaded for 60 s"
            )));
        }
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct PendingAcks {
    outstanding: HashSet<String>,
    writes: VecDeque<(String, Option<String>)>,
    retry_at: Option<Instant>,
    refusals: Refusals,
}

impl PendingAcks {
    pub(crate) fn record_batch(&mut self, frames: &[Frame]) {
        debug_assert!(self.is_empty());
        self.outstanding.clear();
        self.outstanding
            .extend(frames.iter().filter_map(|frame| match frame {
                Frame::Msg { id, .. } => Some(id.clone()),
                _ => None,
            }));
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.writes.is_empty()
    }

    pub(crate) fn has_outstanding(&self) -> bool {
        !self.outstanding.is_empty()
    }

    pub(crate) async fn receive(
        &mut self,
        ctx: &LinkContext,
        alias: &str,
        id: String,
        reason: Option<String>,
    ) -> Result<()> {
        if self.enqueue(id, reason) {
            self.settle_front(ctx, alias).await?;
        }
        Ok(())
    }

    fn enqueue(&mut self, id: String, reason: Option<String>) -> bool {
        // Each sent message contributes one slot. Duplicates cannot replace
        // the original reason, and an Ack for unsent mail cannot fill a slot.
        if !self.outstanding.remove(&id) {
            return false;
        }
        let start = self.is_empty();
        let reason = reason
            .as_deref()
            .map(|text| orch_infra::storage::remote::metadata_text(text, 256));
        self.writes.push_back((id, reason));
        start
    }

    pub(crate) async fn retry_ready(&self) {
        match self.retry_at {
            Some(at) => tokio::time::sleep_until(at).await,
            None => pending().await,
        }
    }

    /// Commit one acknowledgement, so the session checks stop and takeover
    /// again before it can start the next write.
    pub(crate) async fn settle_front(&mut self, ctx: &LinkContext, alias: &str) -> Result<()> {
        let Some((id, reason)) = self.writes.front() else {
            return Ok(());
        };
        let settled = ctx.msg_ack(alias, id, reason.as_deref()).await?;
        self.refusals.record(!settled, "message acknowledgement")?;
        let now = Instant::now();
        if settled {
            self.writes.pop_front();
            self.retry_at = (!self.is_empty()).then_some(now);
        } else {
            self.retry_at = Some(now + Duration::from_secs(1));
        }
        Ok(())
    }
}

fn read_reply<T>(result: Result<T>) -> Result<Option<T>> {
    match result {
        Err(Error::Domain(DomainError::Other(message))) if message == "overloaded" => Ok(None),
        result => result.map(Some),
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
    // The legacy engine reads liveness from its files, so it keeps no alias
    // view: every attempt is admitted under the number 0.
    pub(crate) fn link_numbers(&self) -> BTreeMap<String, u64> {
        match &self.services {
            Services::Legacy(_) => BTreeMap::new(),
            Services::Native(owner) => owner.link_numbers(),
        }
    }
    pub(crate) fn link_begin(&self, config: &RemoteConfig, number: u64) -> Option<LinkTicket> {
        match &self.services {
            Services::Legacy(_) => Some(LinkTicket::default()),
            Services::Native(owner) => owner.link_begin(config, number),
        }
    }
    pub(crate) fn link_ready(&self, ticket: &LinkTicket, status: &RemoteStatus) {
        if let Services::Native(owner) = &self.services {
            owner.link_ready(ticket, status);
        }
    }
    pub(crate) fn link_unsaved(&self, ticket: &LinkTicket) {
        if let Services::Native(owner) = &self.services {
            owner.link_unsaved(ticket);
        }
    }
    pub(crate) fn link_gone(&self, ticket: &LinkTicket) {
        if let Services::Native(owner) = &self.services {
            owner.link_gone(ticket);
        }
    }
    pub(crate) fn stop_acknowledged(&self, alias: &str, key: &str) {
        if let Services::Native(owner) = &self.services {
            owner.stop_acknowledged(alias, key);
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
    ) -> Result<bool> {
        match &self.services {
            Services::Legacy(ctx) => ctx
                .ordered(true, ctx.store.publish_registered_status(config, status))
                .await
                .map(|outcome| outcome == orch_infra::storage::remote::Publication::Published),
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
    pub(crate) fn is_native(&self) -> bool {
        matches!(&self.services, Services::Native(_))
    }

    pub(crate) async fn poll_agents(&self) -> Result<Option<Vec<Agent>>> {
        let result = self.local_agents().await;
        if self.is_native() {
            read_reply(result)
        } else {
            result.map(Some)
        }
    }

    pub(crate) async fn outbox(&self, alias: &str) -> Result<Option<Vec<Frame>>> {
        match &self.services {
            Services::Legacy(ctx) => ctx.outbox(alias).await.map(Some),
            Services::Native(owner) => {
                let Some(messages) = read_reply(owner.outbox(alias).await)? else {
                    return Ok(None);
                };
                let mut frames = Vec::new();
                for message in messages {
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
                Ok(Some(frames))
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
    pub(crate) async fn msg_ack(
        &self,
        alias: &str,
        id: &str,
        reason: Option<&str>,
    ) -> Result<bool> {
        match &self.services {
            Services::Legacy(ctx) => ctx.msg_ack(alias, id, reason).await.map(|()| true),
            Services::Native(owner) => {
                let started = std::time::Instant::now();
                match owner.acknowledge_message(alias, id, reason).await {
                    Ok(()) => Ok(true),
                    Err(Error::Io {
                        context,
                        path: None,
                        source,
                    }) if context == "peer acknowledgement refused before start"
                        && source.kind() == std::io::ErrorKind::WouldBlock
                        && started.elapsed() <= Duration::from_millis(200) =>
                    {
                        Ok(false)
                    }
                    Err(error) => Err(error),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::PendingAcks;

    #[test]
    fn issue_838_pending_ack_retains_only_the_bounded_utf8_reason() {
        let mut pending = PendingAcks::default();
        pending.outstanding.insert("mail".into());
        let expected = "é".repeat(127);
        let reason = format!("\n{expected}\u{2028}€extra");
        assert!(pending.enqueue("mail".into(), Some(reason)));
        assert!(!pending.enqueue("mail".into(), Some("duplicate".into())));

        let (_, reason) = pending.writes.front().unwrap();
        let reason = reason.as_ref().unwrap();
        assert_eq!(reason, &expected);
        assert!(reason.capacity() <= 256);
    }
}
