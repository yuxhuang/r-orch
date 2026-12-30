//! The engine's handle to the custody owner (T16): one claim's counter and the
//! one fragment it may have outstanding. Assembly implements it over the storage
//! owner; the engine names no storage type.

use async_trait::async_trait;
use orch_core::store::events::{EventGap, SequencedEvent};
use orch_core::store::{Result, StoreError};

use super::buffer::{ClaimBuffer, Held, Loss, Piece};

/// The next fragment of a claim in number order.
pub(in crate::orchestrator) enum Handover {
    Rows(Vec<SequencedEvent>),
    Lost(EventGap),
}

/// A refusal made before the owner took anything: the fragment comes back as it
/// was handed over.
pub(in crate::orchestrator) struct Refused {
    pub(in crate::orchestrator) error: StoreError,
    pub(in crate::orchestrator) fragment: Handover,
}

/// One claim in the custody owner.
#[async_trait]
pub(in crate::orchestrator) trait ClaimCustody: Send {
    /// The run's next number. `None` once no further number is given.
    fn number(&mut self) -> Option<u64>;

    /// Take one fragment without waiting. The owner keeps it until every number
    /// in it has a row or a gap, whether or not anyone waits. A refusal means
    /// that it took nothing, and gives the fragment back.
    fn submit(&mut self, fragment: Handover) -> std::result::Result<(), Box<Refused>>;

    /// The cut: a number that storage has refused is not offered again.
    fn seal(&mut self) -> Result<()>;

    /// Wait until the outstanding fragment is settled. Dropping the wait
    /// withdraws nothing, and after an error the owner still holds it.
    async fn settled(&mut self) -> Result<()>;
}

/// What the outstanding fragment holds against the buffer.
enum Charge {
    Rows { _held: Held },
    Loss { _held: Loss },
}

/// Lives beside the buffer, so that a dropped wait frees no charge.
#[derive(Default)]
pub(super) struct Outstanding {
    charge: Option<Charge>,
    through: u64,
    /// The charged fragment while the owner has not taken it. Its numbers have
    /// left the buffer and are nowhere else, so it is offered again before
    /// anything that follows it.
    unsent: Option<Handover>,
}

impl Outstanding {
    pub(super) fn has_refusal(&self) -> bool {
        self.unsent.is_some()
    }

    pub(super) fn awaiting_receipt(&self) -> bool {
        self.charge.is_some() && self.unsent.is_none()
    }

    /// Transfer at most one fragment. A refusal keeps the original fragment
    /// and its charge here, ahead of everything that follows it.
    pub(super) fn submit(
        &mut self,
        buffer: &mut ClaimBuffer,
        custody: &mut dyn ClaimCustody,
    ) -> Result<()> {
        if self.charge.is_none() {
            match buffer.take_handover() {
                None => return Ok(()),
                Some(Piece::Rows(batch)) => {
                    let (rows, held) = batch.into_parts();
                    self.through = rows.last().expect("a nonempty row fragment").seq;
                    self.charge = Some(Charge::Rows { _held: held });
                    self.unsent = Some(Handover::Rows(rows));
                }
                Some(Piece::Loss(loss)) => {
                    let gap = loss.gap();
                    self.through = gap.after_seq + gap.dropped;
                    self.charge = Some(Charge::Loss { _held: loss });
                    self.unsent = Some(Handover::Lost(gap));
                }
            }
        }
        if let Some(fragment) = self.unsent.take()
            && let Err(refused) = custody.submit(fragment)
        {
            self.unsent = Some(refused.fragment);
            return Err(refused.error);
        }
        Ok(())
    }

    /// Dropping the wait or observing an error keeps the charge with the
    /// outstanding fragment. Only confirmed coverage releases it.
    pub(super) async fn receipt(&mut self, custody: &mut dyn ClaimCustody) -> Result<Option<u64>> {
        if !self.awaiting_receipt() {
            return Ok(None);
        }
        custody.settled().await?;
        self.charge = None;
        Ok(Some(self.through))
    }

    /// Force out every fragment in order, waiting for each confirmation.
    pub(super) async fn drain(
        &mut self,
        buffer: &mut ClaimBuffer,
        custody: &mut dyn ClaimCustody,
    ) -> Result<()> {
        loop {
            self.submit(buffer, custody)?;
            if self.receipt(custody).await?.is_none() {
                return Ok(());
            }
        }
    }
}
