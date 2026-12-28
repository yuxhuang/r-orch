//! What the daemon admits a stored claim on (#1057).
//!
//! The dispatcher that authenticated the owner binds one
//! [`Provider`](super::Provider) to the store it opened, with the caller it
//! authorized and the facts only the daemon can attest ([`AdmissionPolicy`]).
//! The provider holds the one [`Admission`] of that owner and project; nothing
//! else outside [`stored`](super) builds one or changes its facts. A selection
//! is bound to the admission as it stands, and [`Selection::claim`] grants only
//! while it still stands. None of it is stored: a restarted daemon or a
//! reopened store has a new admission, so nothing selected before it can be
//! claimed. The admission's identity is the daemon generation a selection is
//! held to; no number is compared.
//!
//! The daemon calls [`Provider::refresh`](super::Provider::refresh) whenever a
//! fact here changes and after anything that resets row identities under an
//! open store. A store that is replaced gets its provider retired and a new
//! one.
//!
//! Both are ordered against grants by the store's one writer: each takes a unit
//! of its own, so it returns only after every claim already writing has
//! committed or rolled back. A replacement's facts are admitted only once that
//! unit is known to have committed, and only if no later replacement or
//! retirement was asked for meanwhile. A retired admission stays retired.
//!
//! [`Selection::claim`]: super::Selection::claim

use std::collections::BTreeSet;
use std::ops::Deref;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use orch_core::scheduler::Request;
use orch_core::store::{Caller, CommitEvidence, Lane, ReadSnapshot, Storage, StoreError};

use super::TickSettings;
use crate::joined_controls::Origin;

/// What only the daemon can attest about a start. The project's agent limit
/// ([`crate::run_cap`]) is not one of these facts: selection and claim read it
/// from the store, and the daemon adds no limit of its own.
#[derive(Debug, Clone, PartialEq)]
pub struct AdmissionPolicy {
    /// The pause policy and the controller of a tick.
    pub tick: TickSettings,
    /// The persistent dispatch switch. Only what [`Origin::Automatic`] asks for
    /// needs it. A selection takes a tick for that origin and a launch for the
    /// owner's, so there, as in 1.0, an explicit launch does not.
    pub dispatch: bool,
    /// Whether an explicit launch is admitted at all.
    pub explicit_launch: bool,
    /// Free space is under the disk floor, so nothing starts (R85).
    pub below_disk_floor: bool,
}

impl Default for AdmissionPolicy {
    fn default() -> Self {
        Self::new()
    }
}

impl AdmissionPolicy {
    /// Dispatch on and launches admitted.
    pub fn new() -> Self {
        Self {
            tick: TickSettings::default(),
            dispatch: true,
            explicit_launch: true,
            below_disk_floor: false,
        }
    }

    /// Whether the daemon admits a selection for `request`: a tick is its own
    /// loop's and a launch is the owner's.
    pub(super) fn admits(&self, request: &Request) -> bool {
        let origin = match request {
            Request::Tick => Origin::Automatic,
            Request::Launch { .. } => Origin::Owner,
        };
        self.admits_from(origin, request)
    }

    /// Whether the daemon admits a start that `origin` asks for by `request`.
    /// The saved switch holds back its own loop alone: an owner's operation and
    /// an owner's batch start with it off.
    pub(super) fn admits_from(&self, origin: Origin, request: &Request) -> bool {
        let switched_on = origin != Origin::Automatic || self.dispatch;
        let asked = match request {
            Request::Tick => true,
            Request::Launch { .. } => self.explicit_launch,
        };
        switched_on && asked && !self.below_disk_floor
    }
}

/// What a caller samples once for a pass and hands to each
/// [`Provider::plan`](super::Provider::plan) of it. None of it is kept, and none
/// of it is authority: whatever starts a planned pair decides again.
#[derive(Debug, Clone)]
pub struct Pass<'a> {
    /// Who asks.
    pub origin: Origin,
    /// The live admitted controller session, if any. It alone says which inbound
    /// mirrors are planned; [`AdmissionPolicy::tick`] does not.
    pub controller: Option<String>,
    /// Either filesystem was under its floor when the pass sampled them. It can
    /// only refuse: [`AdmissionPolicy::below_disk_floor`] holds besides.
    pub below_disk_floor: bool,
    /// Tasks that are not offered. They stay in the view, so their dependents
    /// wait, and hold no scope, agent or run slot.
    pub skip_tasks: &'a BTreeSet<String>,
    /// Agents that are given nothing. A task that names one waits for it.
    pub skip_agents: &'a BTreeSet<String>,
}

/// One set of facts. Its allocation is its identity: a selection keeps it
/// alive, so no later one can be mistaken for it.
#[derive(Debug)]
pub(super) struct Context {
    pub(super) caller: Caller,
    pub(super) policy: AdmissionPolicy,
    pub(super) dispatch_revision: Option<u64>,
}

#[derive(Debug)]
struct Slot {
    /// What claims are admitted on. `None` admits nothing.
    current: Option<Arc<Context>>,
    /// How many replacements have been asked for. Only the latest is admitted.
    asked: u64,
    /// Nothing is admitted again.
    retired: bool,
    /// The caller last bound, under which a retirement is fenced.
    caller: Caller,
}

/// The daemon's admission of claims on one open store. `store` is any handle
/// to it, such as an `Arc<dyn Storage>`.
///
/// Outside this module's parent, only a [`Provider`](super::Provider) builds
/// one or puts new facts in it. This compiles:
///
/// ```
/// use orch_core::store::{Caller, Storage};
/// use orch_engine::scheduler::stored::{AdmissionPolicy, Provider};
///
/// fn bind<'a>(store: &'a dyn Storage, owner: Caller, policy: AdmissionPolicy) {
///     let _ = Provider::bind(store, owner, policy);
/// }
/// ```
///
/// Building an admission directly does not:
///
/// ```compile_fail,E0624
/// use orch_core::store::{Caller, Storage};
/// use orch_engine::scheduler::stored::{Admission, AdmissionPolicy};
///
/// fn bind<'a>(store: &'a dyn Storage, owner: Caller, policy: AdmissionPolicy) {
///     let _ = Admission::new(store, owner, policy);
/// }
/// ```
///
/// Nor does replacing the facts of one:
///
/// ```compile_fail,E0624
/// use orch_core::store::{Caller, Storage};
/// use orch_engine::scheduler::stored::{Admission, AdmissionPolicy};
///
/// async fn refresh(desk: &Admission<&dyn Storage>, other: Caller, policy: AdmissionPolicy) {
///     let _ = desk.replace(other, policy).await;
/// }
/// ```
#[derive(Debug)]
pub struct Admission<H> {
    store: H,
    slot: Arc<Mutex<Slot>>,
}

fn lock(slot: &Mutex<Slot>) -> MutexGuard<'_, Slot> {
    slot.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A unit that writes no row has nothing a lost commit could leave missing.
struct NoRows;

#[async_trait]
impl CommitEvidence for NoRows {
    async fn committed(&self, _: &dyn ReadSnapshot) -> Result<bool, StoreError> {
        Ok(true)
    }
}

impl<H, T> Admission<H>
where
    H: Deref<Target = T>,
    T: Storage + ?Sized,
{
    /// Bind the authorized caller and its project to the opened store.
    pub(super) fn new(store: H, caller: Caller, policy: AdmissionPolicy) -> Self {
        let slot = Slot {
            current: Some(Arc::new(Context {
                caller: caller.clone(),
                policy,
                dispatch_revision: None,
            })),
            asked: 0,
            retired: false,
            caller,
        };
        Self {
            store,
            slot: Arc::new(Mutex::new(slot)),
        }
    }

    /// The store this admission is bound to.
    pub fn store(&self) -> &H {
        &self.store
    }

    pub(super) fn current(&self) -> Option<Arc<Context>> {
        lock(&self.slot).current.clone()
    }

    /// Whether `context` is still what claims are admitted on, asked by a unit
    /// on the writer.
    pub(super) fn stands(&self) -> impl Fn(&Arc<Context>) -> bool + Send + 'static {
        let slot = Arc::clone(&self.slot);
        move |context| {
            lock(&slot)
                .current
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, context))
        }
    }

    /// Put new facts in place of the current ones. A claim that reaches the
    /// writer after this call grants no selection made before it, also when the
    /// new facts equal the old. The new facts are admitted when this returns
    /// `Ok`, unless a later replacement or a retirement was asked for first. An
    /// error, or a call dropped before it returns, admits nothing of them.
    pub(super) async fn replace(
        &self,
        caller: Caller,
        policy: AdmissionPolicy,
    ) -> Result<(), StoreError> {
        self.replace_at(caller, policy, None).await
    }

    pub(super) async fn replace_at(
        &self,
        caller: Caller,
        policy: AdmissionPolicy,
        dispatch_revision: Option<u64>,
    ) -> Result<(), StoreError> {
        let asked = {
            let mut slot = lock(&self.slot);
            slot.current = None;
            slot.caller = caller.clone();
            slot.asked += 1;
            slot.asked
        };
        self.fence(caller.clone()).await?;
        let mut slot = lock(&self.slot);
        if slot.asked == asked && !slot.retired {
            slot.current = Some(Arc::new(Context {
                caller,
                policy,
                dispatch_revision,
            }));
        }
        Ok(())
    }

    /// Admit nothing more, ever, for a store that is being closed or replaced.
    pub async fn retire(&self) -> Result<(), StoreError> {
        let caller = {
            let mut slot = lock(&self.slot);
            slot.current = None;
            slot.retired = true;
            slot.caller.clone()
        };
        self.fence(caller).await
    }

    /// Take a turn on the writer, behind every unit already there. The unit
    /// does nothing: what it shows is that those before it have ended.
    async fn fence(&self, caller: Caller) -> Result<(), StoreError> {
        self.store
            .write_daemon_owned(caller, Lane::Claims, Box::new(|_| Ok(())), Arc::new(NoRows))
            .await
    }
}
