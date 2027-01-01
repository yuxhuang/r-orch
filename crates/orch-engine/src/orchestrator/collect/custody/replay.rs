//! Stop proof for a cancelled claim, and what a cancel or its key replay may
//! answer (R10, R45, R47, R51). Disabled: nothing outside the tests constructs
//! it.
//!
//! The daemon keeps one [`Proofs`] for its lifetime and writes none of it, so a
//! restart holds no proof. A cancelled row, a missing or finished stop intent,
//! a PID without a start identity and a successor's process prove nothing.
//!
//! # What the owner supplies at first use
//!
//! - Before it submits R37, [`Proofs::pin`] with the claim it read at the
//!   revision the request names. Evidence that arrives before the pin is not
//!   kept, so the owner offers what it already holds after pinning.
//! - [`Proofs::stopped`] for what it saw end that claim's original process.
//! - [`Proofs::answer`] with this attempt's own result.

use std::collections::VecDeque;

use orch_core::process::{IdentifiedStop, ProcessIdentity, ProcessStart};
use orch_core::store::leases::Lease;
use orch_core::store::request_keys::{KEY_TTL_MS, RequestScope};
use orch_core::store::{Caller, Revision, StoreError};
use orch_domain::Run;

use crate::orchestrator::lifecycle_v2::cancel::{Error, Outcome, Request};

#[cfg(test)]
mod tests;

/// Most requests with a held proof. An evicted one is unconfirmed.
const PROOFS: usize = 4_096;

/// The claim's original process, as its run records it.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Original {
    Identified(ProcessIdentity),
    /// A PID without a usable start identity: no later lookup can be matched
    /// to it.
    Unidentified,
    /// No PID. The row does not say whether a child was made.
    Unrecorded,
}

impl Original {
    fn of(run: &Run) -> Self {
        let start = run.process_start.as_deref();
        match (run.pid, start.map(ProcessStart::from_recorded)) {
            (None, _) => Self::Unrecorded,
            (Some(pid), Some(Ok(start))) => Self::Identified(ProcessIdentity { pid, start }),
            (Some(_), _) => Self::Unidentified,
        }
    }
}

/// What this daemon generation saw end a claim's original process.
enum Stop<'a> {
    /// It held the child of this project's claim and reaped it.
    Reaped(&'a str, &'a Lease),
    /// It withdrew this claim's start before making any child.
    NeverMade(&'a str, &'a Lease),
    /// The identity-checked stop answered for a recorded process.
    Identified(&'a ProcessIdentity, IdentifiedStop),
}

/// What a cancel reply may claim.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reply {
    /// R10 success: cancelled, and nothing of the original claim still runs.
    Stopped,
    /// "cancelled, stop unconfirmed".
    StopUnconfirmed,
    /// This attempt is proven to have changed nothing. It says nothing about an
    /// earlier one.
    NotExecuted,
    /// R51: nothing proves what this attempt did.
    Unknown,
}

struct Proof {
    scope: RequestScope,
    /// The request body: the hash covers exactly these two.
    task: String,
    revision: Revision,
    /// `None` when no lease held the task, so there was nothing to stop.
    claim: Option<(Lease, Original)>,
    pinned_at: i64,
    stopped: bool,
}

impl Proof {
    fn is_for(&self, scope: &RequestScope, request: &Request) -> bool {
        self.scope == *scope && self.task == request.task && self.revision == request.revision
    }
}

#[derive(Default)]
struct Proofs(VecDeque<Proof>);

impl Proofs {
    /// Keep the claim this request is about to end. `at` is the task's revision
    /// in the snapshot the claim was read from: at any other revision the read
    /// says nothing about the claim the request names, and nothing is kept. The
    /// first pin of a request is its original claim; later ones change nothing.
    fn pin(
        &mut self,
        caller: &Caller,
        request: &Request,
        at: Revision,
        claim: Option<(Lease, Original)>,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let scope = RequestScope::of(caller, &request.key)?;
        self.expire(now_ms);
        if at != request.revision || self.0.iter().any(|p| p.is_for(&scope, request)) {
            return Ok(());
        }
        if self.0.len() == PROOFS {
            self.0.pop_front();
        }
        self.0.push_back(Proof {
            scope,
            task: request.task.clone(),
            revision: request.revision,
            stopped: claim.is_none(),
            claim,
            pinned_at: now_ms,
        });
        Ok(())
    }

    fn stopped(&mut self, stop: &Stop<'_>) {
        for proof in &mut self.0 {
            let Some((lease, original)) = &proof.claim else {
                continue;
            };
            let project = proof.scope.project();
            proof.stopped |= match stop {
                Stop::Reaped(of, reaped) => *of == project && same_claim(lease, reaped),
                Stop::NeverMade(of, withdrawn) => {
                    *original == Original::Unrecorded
                        && *of == project
                        && same_claim(lease, withdrawn)
                }
                // Each answer says the process of this identity is gone.
                Stop::Identified(
                    identity,
                    IdentifiedStop::Stopped | IdentifiedStop::NotRunning | IdentifiedStop::Replaced,
                ) => matches!(original, Original::Identified(held) if held == *identity),
            };
        }
    }

    /// The reply for one attempt. `None` is an attempt whose result was lost,
    /// keyed or not. An error carries no proof of what the writer did, and an
    /// absent proof is never read as an absent execution.
    fn answer(
        &mut self,
        caller: &Caller,
        request: &Request,
        attempt: Option<&Result<Outcome, Error>>,
        now_ms: i64,
    ) -> Reply {
        match attempt {
            Some(Ok(Outcome::Cancelled | Outcome::Replay)) => {
                self.expire(now_ms);
                let proved = RequestScope::of(caller, &request.key).is_ok_and(|scope| {
                    self.0
                        .iter()
                        .any(|p| p.stopped && p.is_for(&scope, request))
                });
                if proved {
                    Reply::Stopped
                } else {
                    Reply::StopUnconfirmed
                }
            }
            Some(Ok(
                Outcome::KeyConflict
                | Outcome::ActiveExecution
                | Outcome::NotCancellable
                | Outcome::Missing
                | Outcome::RecoveryPending
                | Outcome::MergeConflict(_),
            )) => Reply::NotExecuted,
            Some(Err(_)) | None => Reply::Unknown,
        }
    }

    /// A proof lasts no longer than its key: the pin is never later than the
    /// time the key is stored at.
    fn expire(&mut self, now_ms: i64) {
        self.0
            .retain(|p| now_ms < p.pinned_at.saturating_add(KEY_TTL_MS));
    }
}

/// Renewal moves the expiry; every other field names the claim.
fn same_claim(held: &Lease, seen: &Lease) -> bool {
    held.task == seen.task
        && held.agent == seen.agent
        && held.run == seen.run
        && held.lineage == seen.lineage
        && held.epoch == seen.epoch
}
