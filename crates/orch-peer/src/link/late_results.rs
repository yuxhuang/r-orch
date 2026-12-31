use super::*;

pub(super) const LOOKUP_LIMIT: usize = 1024;
const COUNTED_LIMIT: usize = 4096;
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);

type CountedKey = (u64, String, String, String);

#[derive(Default)]
pub(super) struct LateResults {
    late: u64,
    undetermined: u64,
    oldest_first: VecDeque<CountedKey>,
    counted: BTreeSet<CountedKey>,
    warned: BTreeMap<String, Instant>,
}

#[derive(Clone, Copy)]
pub(super) struct ResultLink<'a> {
    pub alias: &'a str,
    pub number: u64,
    pub generation: u64,
}

impl ResultLink<'_> {
    pub(super) fn current(
        self,
        ctx: &LinkContext,
        authority: &crate::authority::Authority,
    ) -> bool {
        !ctx.stop.is_stopping()
            && authority.generation(self.alias) == Some(self.generation)
            && ctx
                .link_numbers()
                .get(self.alias)
                .copied()
                .unwrap_or_default()
                == self.number
    }
}

#[derive(Clone, Copy)]
pub(super) enum LateReason {
    Closed,
    Absent,
}

impl LinkHub {
    pub(super) fn count_late(
        &self,
        ctx: &LinkContext,
        link: ResultLink<'_>,
        key: &str,
        reason: LateReason,
    ) {
        let mut results = self.late_results.lock().unwrap_or_else(|e| e.into_inner());
        let identity = (
            link.number,
            ctx.instance_id.clone(),
            link.alias.into(),
            key.into(),
        );
        if !results.counted.insert(identity.clone()) {
            drop(results);
            let exec_key = metadata_text(key, MAX_EXEC_KEY_BYTES);
            tracing::debug!(alias = %link.alias, %exec_key, "Repeated late peer outcome");
            return;
        }
        results.oldest_first.push_back(identity);
        if results.oldest_first.len() > COUNTED_LIMIT
            && let Some(oldest) = results.oldest_first.pop_front()
        {
            results.counted.remove(&oldest);
        }
        results.late = results.late.saturating_add(1);
        drop(results);
        let exec_key = metadata_text(key, MAX_EXEC_KEY_BYTES);
        let reason = match reason {
            LateReason::Closed => "row closed",
            LateReason::Absent => "no row",
        };
        tracing::warn!(alias = %link.alias, %exec_key, reason, "Discarded late peer outcome");
    }

    pub(super) fn count_undetermined(&self, alias: &str) {
        let mut results = self.late_results.lock().unwrap_or_else(|e| e.into_inner());
        results.undetermined = results.undetermined.saturating_add(1);
        let now = Instant::now();
        let minute = Duration::from_secs(60);
        if results
            .warned
            .get(alias)
            .is_none_or(|last| now.duration_since(*last) >= minute)
        {
            results
                .warned
                .retain(|_, last| now.duration_since(*last) < minute);
            results.warned.insert(alias.into(), now);
            drop(results);
            tracing::warn!(%alias, "Discarded peer outcome without conclusive evidence");
        }
    }

    pub(super) async fn result_snapshot(
        &self,
        ctx: &LinkContext,
        alias: &str,
        key: &str,
    ) -> Result<Option<orch_core::store::leases::restart::PeerReservationRecord>> {
        let HubMessages::Native(owner) = &self.messages else {
            return Err(Error::other("No native peer owner"));
        };
        tokio::select! {
            biased;
            () = ctx.stop.cancelled() => Err(Error::other("Peer runtime stopping")),
            result = tokio::time::timeout(LOOKUP_TIMEOUT, owner.lookup_reservation(&ctx.instance_id, alias, key)) => {
                result.map_err(|_| Error::other("Peer reservation lookup timed out"))?
            }
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum ResultMessage {
    Finished,
    SyncState,
}

pub(super) struct Observer {
    sender: mpsc::Sender<Observation>,
    task: AbortOnDrop,
    hub: Arc<LinkHub>,
    alias: Arc<str>,
}

impl Observer {
    pub(super) fn start(hub: Arc<LinkHub>, ctx: LinkContext, link: ResultLink<'_>) -> Self {
        let alias: Arc<str> = link.alias.into();
        let worker_hub = hub.clone();
        let worker_alias = alias.clone();
        let ResultLink {
            number, generation, ..
        } = link;
        let (sender, mut receiver) = mpsc::channel::<Observation>(LOOKUP_LIMIT);
        let task = AbortOnDrop(tokio::spawn(async move {
            let link = ResultLink {
                alias: &worker_alias,
                number,
                generation,
            };
            while let Some(mut observation) = receiver.recv().await {
                let key = observation.key.as_str();
                let reason = match worker_hub.result_snapshot(&ctx, link.alias, key).await {
                    Ok(None) => LateReason::Absent,
                    Ok(Some(row))
                        if row.state == PeerReservationState::Closed
                            && row.reservation.controller_id == ctx.instance_id
                            && row.reservation.alias == link.alias
                            && row.reservation.execution_key == key =>
                    {
                        LateReason::Closed
                    }
                    _ => continue,
                };
                let authority = worker_hub
                    .authority
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if link.current(&ctx, &authority) && worker_hub.admit().is_ok() {
                    worker_hub.count_late(&ctx, link, key, reason);
                    observation.observed = true;
                }
            }
        }));
        Self {
            sender,
            task,
            hub,
            alias,
        }
    }

    pub(super) fn record(&self, key: &str, message: ResultMessage) {
        // TrySendError drops an unobserved entry, which records it as undetermined.
        let _ = self.sender.try_send(Observation {
            hub: self.hub.clone(),
            alias: self.alias.clone(),
            key: key.into(),
            observed: false,
            _message: message,
        });
    }

    pub(super) async fn stop(mut self) {
        self.task.0.abort();
        let _ = (&mut self.task.0).await;
    }
}

struct Observation {
    hub: Arc<LinkHub>,
    alias: Arc<str>,
    key: String,
    observed: bool,
    _message: ResultMessage,
}

impl Drop for Observation {
    fn drop(&mut self) {
        if !self.observed {
            self.hub.count_undetermined(&self.alias);
        }
    }
}

#[cfg(test)]
impl LateResults {
    pub(super) fn counts(&self) -> (u64, u64) {
        (self.late, self.undetermined)
    }
}
