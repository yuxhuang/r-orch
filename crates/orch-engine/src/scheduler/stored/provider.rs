//! The one owner, project and store that claims are admitted for (#1057).
//!
//! Inactive: nothing builds one yet. A [`Provider`] is the only way to build an
//! [`Admission`] or to change its facts from outside this module's parent. It
//! keeps its admission to itself and binds it once: a refresh carries new facts
//! and a caller that is only compared. Another owner, project or store needs
//! this provider retired and a new one.
//!
//! The dispatcher that builds it must have authenticated the owner. The daemon
//! still attests every fact of [`AdmissionPolicy`] and calls
//! [`Provider::refresh`] when one changes. What the store holds itself (the
//! paused goals, the owner's `run_cap` and the leases) is read from the store.

use std::ops::Deref;
use std::sync::Arc;

use orch_core::clock::Clock;
use orch_core::scheduler::{Request, Scheduler};
use orch_core::store::{Caller, Principal, Storage, StoreError};

use super::{Admission, AdmissionPolicy, ClaimAttempt, Selection, StoredInputError, select};

/// What a refresh came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refresh {
    /// The replacement had its turn on the writer. Every earlier selection is
    /// stale, also when the facts are equal, and a later refresh or a
    /// retirement that was asked for first keeps these facts out.
    Fenced,
    /// Not the bound owner and project. Nothing changed.
    Unauthorized,
}

/// An [`Admission`] that stays with the authority it was bound for.
#[derive(Debug)]
pub struct Provider<H> {
    owner: Caller,
    admission: Admission<H>,
}

impl<H, T> Provider<H>
where
    H: Deref<Target = T>,
    T: Storage + ?Sized,
{
    /// Bind the authenticated `owner` and its project to the opened store.
    /// `None` when the caller is not an owner.
    pub fn bind(store: H, owner: Caller, policy: AdmissionPolicy) -> Option<Self> {
        if !matches!(owner.principal, Principal::Owner { .. }) {
            return None;
        }
        let admission = Admission::new(store, owner.clone(), policy);
        Some(Self { owner, admission })
    }

    /// Admit new facts, for the bound owner and project only. A claim that
    /// reaches the writer after this call grants no selection made before it,
    /// and the call returns only after every claim already writing has
    /// committed or rolled back. An error, or a call dropped before it returns,
    /// admits nothing of the new facts.
    pub async fn refresh(
        &self,
        caller: &Caller,
        policy: AdmissionPolicy,
    ) -> Result<Refresh, StoreError> {
        if *caller != self.owner {
            return Ok(Refresh::Unauthorized);
        }
        self.admission.replace(self.owner.clone(), policy).await?;
        Ok(Refresh::Fenced)
    }

    /// [`select`] on the bound admission.
    pub async fn select<S: Scheduler>(
        &self,
        scheduler: S,
        page_limit: usize,
        request: Request,
        now_ms: i64,
    ) -> Result<Option<Selection<S>>, StoredInputError> {
        select(scheduler, &self.admission, page_limit, request, now_ms).await
    }

    /// [`Selection::claim`] on the bound admission. A caller other than the
    /// bound owner and project is refused here, before the writer: a selection
    /// that another provider made would match its own caller.
    pub async fn claim<S: Scheduler + 'static>(
        &self,
        selection: Selection<S>,
        caller: Caller,
        run_id: String,
        clock: Arc<dyn Clock>,
    ) -> Result<ClaimAttempt, StoreError> {
        if caller != self.owner {
            return Ok(ClaimAttempt::Unauthorized);
        }
        selection
            .claim(&self.admission, caller, run_id, clock)
            .await
    }

    /// [`Admission::retire`], for a store that is being closed or replaced.
    pub async fn retire(&self) -> Result<(), StoreError> {
        self.admission.retire().await
    }
}
