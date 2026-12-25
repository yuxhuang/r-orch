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
    /// The charged fragment while the owner has not taken it. Its numbers have
    /// left the buffer and are nowhere else, so it is offered again before
    /// anything that follows it.
    unsent: Option<Handover>,
}

impl Outstanding {
    /// Hand the buffer over in number order, one fragment at a time, each
    /// settled before the next one leaves. After an error the fragment and its
    /// charge are still held, and the next call goes on from there.
    pub(super) async fn drain(
        &mut self,
        buffer: &mut ClaimBuffer,
        custody: &mut dyn ClaimCustody,
    ) -> Result<()> {
        loop {
            // No await may separate this from the take below: a dropped wait
            // must find the fragment either unsent or with the owner.
            if let Some(fragment) = self.unsent.take()
                && let Err(refused) = custody.submit(fragment)
            {
                self.unsent = Some(refused.fragment);
                return Err(refused.error);
            }
            if self.charge.is_some() {
                custody.settled().await?;
                self.charge = None;
            }
            match buffer.take_handover() {
                None => return Ok(()),
                Some(Piece::Rows(batch)) => {
                    let (rows, held) = batch.into_parts();
                    self.charge = Some(Charge::Rows { _held: held });
                    self.unsent = Some(Handover::Rows(rows));
                }
                Some(Piece::Loss(loss)) => {
                    let gap = loss.gap();
                    self.charge = Some(Charge::Loss { _held: loss });
                    self.unsent = Some(Handover::Lost(gap));
                }
            }
        }
    }
}
