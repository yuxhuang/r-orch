//! The engine's handle to the custody owner (T16): one claim's counter and the
//! one fragment it may have outstanding. Assembly implements it over the storage
//! owner; the engine names no storage type.

use async_trait::async_trait;
use orch_core::store::events::{EventGap, SequencedEvent};
use orch_core::store::{Result, StoreError};

use super::buffer::{ClaimBuffer, Held, Loss, Piece};

/// The next fragment of a claim in number order.
pub(super) enum Handover {
    Rows(Vec<SequencedEvent>),
    Lost(EventGap),
}

/// One claim in the custody owner.
#[async_trait]
pub(super) trait ClaimCustody: Send {
    /// The run's next number. `None` once no further number is given.
    fn number(&mut self) -> Option<u64>;

    /// Take one fragment without waiting. The owner keeps it until every number
    /// in it has a row or a gap, whether or not anyone waits. An error means
    /// that it took nothing.
    fn submit(&mut self, fragment: Handover) -> Result<()>;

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
    /// The owner refused a fragment: its numbers have left the buffer and are
    /// nowhere else, so its charge is never freed and nothing follows it.
    refused: bool,
}

impl Outstanding {
    /// Hand the buffer over in number order, one fragment at a time, each
    /// settled before the next one leaves.
    pub(super) async fn drain(
        &mut self,
        buffer: &mut ClaimBuffer,
        custody: &mut dyn ClaimCustody,
    ) -> Result<()> {
        loop {
            if self.refused {
                return Err(StoreError::InvalidEvents(
                    "custody refused an earlier fragment".into(),
                ));
            }
            if self.charge.is_some() {
                custody.settled().await?;
                self.charge = None;
            }
            let fragment = match buffer.take_handover() {
                None => return Ok(()),
                Some(Piece::Rows(batch)) => {
                    let (rows, held) = batch.into_parts();
                    self.charge = Some(Charge::Rows { _held: held });
                    Handover::Rows(rows)
                }
                Some(Piece::Loss(loss)) => {
                    let gap = loss.gap();
                    self.charge = Some(Charge::Loss { _held: loss });
                    Handover::Lost(gap)
                }
            };
            if let Err(error) = custody.submit(fragment) {
                self.refused = true;
                return Err(error);
            }
        }
    }
}
