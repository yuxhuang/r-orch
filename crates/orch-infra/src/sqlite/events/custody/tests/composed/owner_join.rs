//! The engine's handle and buffer over the real custody owner. This compiles
//! both halves into one crate; the cross-crate proof needs the owner's types to
//! be exported.

use super::handle::{ClaimCustody, Handover, Outstanding};
use super::*;
use crate::sqlite::events::custody::owner::{CustodyClaim, CustodyOwner};

struct Adapter {
    claim: CustodyClaim,
    project: String,
    lease: Lease,
}

#[async_trait::async_trait]
impl ClaimCustody for Adapter {
    fn number(&mut self) -> Option<u64> {
        self.claim.number()
    }

    fn submit(&mut self, fragment: Handover) -> orch_core::store::Result<()> {
        match fragment {
            Handover::Rows(rows) => self.claim.rows(rows),
            Handover::Lost(gap) => self.claim.lost(gap),
        }
    }

    fn seal(&mut self) -> orch_core::store::Result<()> {
        self.claim.seal(&self.project, &self.lease)
    }

    async fn settled(&mut self) -> orch_core::store::Result<()> {
        self.claim.settled().await
    }
}

fn offer(adapter: &mut Adapter, buffer: &mut ClaimBuffer, lost: bool) -> Offered {
    let mut event = output();
    if lost {
        event.data = serde_json::Value::String("x".repeat(buffer::BATCH_BYTES));
    }
    let numbered = match adapter.number() {
        Some(seq) => Ok(numbered(seq, event)),
        None => Err(event),
    };
    buffer.offer(numbered).unwrap()
}

#[tokio::test]
async fn the_engine_handle_hands_original_numbers_to_the_owner_in_order() {
    let fx = Fixture::new();
    fx.write(|tx| seed_events(tx, &[40])).unwrap();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default()).unwrap();
    let writer = writer_of(&storage, &fx).await;
    let owner = CustodyOwner::new(storage.clone(), writer, EventProducerOptions::default());
    let mut adapter = Adapter {
        claim: owner.claim(&fx.claim.caller, &fx.claim.lease, 40).unwrap(),
        project: fx.claim.caller.project.clone(),
        lease: fx.claim.lease.clone(),
    };
    let mut buffer = collector(&fx, 40);
    let mut outstanding = Outstanding::default();

    assert_eq!(offer(&mut adapter, &mut buffer, false), Offered::Retained);
    assert_eq!(offer(&mut adapter, &mut buffer, true), Offered::Lost);
    assert_eq!(offer(&mut adapter, &mut buffer, false), Offered::Retained);
    tokio::time::timeout(WATCHDOG, outstanding.drain(&mut buffer, &mut adapter))
        .await
        .expect("the handover stopped making progress")
        .unwrap();
    assert_eq!(fx.coverage(), (vec![40, 41, 43], vec![(41, 1)]));
    assert_eq!(buffer.pending_losses(), 0);

    adapter.seal().unwrap();
    buffer.seal();
    assert_eq!(offer(&mut adapter, &mut buffer, false), Offered::AfterCut);
    tokio::time::timeout(WATCHDOG, outstanding.drain(&mut buffer, &mut adapter))
        .await
        .expect("the handover stopped making progress")
        .unwrap();
    assert_eq!(fx.coverage(), (vec![40, 41, 43], vec![(41, 1)]));
    assert!(owner.close(std::time::Instant::now() + WATCHDOG).await);
    storage.close().await.unwrap();
}
