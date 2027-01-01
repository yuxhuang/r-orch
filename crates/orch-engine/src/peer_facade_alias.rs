//! Which peer aliases have a live link in this process (T24 8c-2, D2).
//!
//! The 1.0 files cannot say this for a daemon that holds no `orchestry.lock`,
//! so the answer is a fact of this process. Every method takes one mutex over
//! memory only: no I/O, file or writer is used inside it. The view shows and
//! selects peers; it authorizes nothing, since a claim still pins its link.
//!
//! **Read the numbers first, then the registry.** An attempt that reuses the
//! value it read presents the number it captured before that read, and loses if
//! the alias was removed or changed since, also when the new entry is equal in
//! every byte.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard},
};

use orch_domain::{RemoteConfig, RemoteStatus};

/// The public reason a connected link whose status save failed is not ready.
/// It is fixed: the storage error may name a path.
pub(crate) const STATUS_UNSAVED: &str =
    "Peer status could not be saved; no new work is dispatched until it is saved";

/// One link attempt's hold on an alias. Only the newest attempt of the current
/// registration can show or withdraw the alias.
#[derive(Debug, Clone, Default)]
pub struct LinkTicket {
    alias: String,
    number: u64,
    generation: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Removing {
    /// One removal owns the alias until it settles.
    Owned,
    /// One removal owns it and first waits for the registry read that settles
    /// an earlier edit. It has edited nothing.
    Reconciling,
    /// It ended before it settled: held until a later registry read.
    Unsettled,
}

/// Why a removal was not given the alias.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Held {
    /// Another removal owns it.
    Removal,
    /// A run is being started on it.
    Claim,
}

/// One registration a removal selected. The number tells it from a later one
/// that is equal in every byte.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Registration {
    number: u64,
    config: RemoteConfig,
}

impl Registration {
    pub(crate) fn number(&self) -> u64 {
        self.number
    }
}

#[derive(Default)]
struct Entry {
    /// Rises on every removal that may have happened and every seen change.
    number: u64,
    /// Rises only when the alias is registered anew or seen to change, so an
    /// unknown edit leaves it alone.
    registration: u64,
    registered: Option<RemoteConfig>,
    removing: Option<Removing>,
    /// The registration a removal selected, kept until a definite answer about
    /// it has been handed to a caller.
    unsettled: Option<Registration>,
    /// Claims whose reservation is not yet known. No removal starts beside one.
    claims: usize,
    generation: u64,
    /// What the ready link of the newest attempt last published.
    view: Option<RemoteStatus>,
    /// The link of the newest attempt could not save its status. It has no
    /// view and admits no claim until it saves again or ends.
    unsaved: bool,
}

impl Entry {
    /// Nothing captured or published before this stays usable.
    fn invalidate(&mut self) {
        self.number += 1;
        self.withdraw();
    }

    fn withdraw(&mut self) {
        self.view = None;
        self.unsaved = false;
    }

    /// The alias now names `registered`, which is not the earlier registration.
    fn supersede(&mut self, registered: Option<RemoteConfig>) {
        self.invalidate();
        self.registration += 1;
        self.registered = registered;
    }

    fn registration(&self) -> Option<Registration> {
        self.registered.clone().map(|config| Registration {
            number: self.registration,
            config,
        })
    }

    fn current(&self, ticket: &LinkTicket) -> bool {
        self.number == ticket.number && self.generation == ticket.generation
    }
}

#[derive(Default)]
pub(crate) struct AliasTable {
    entries: Mutex<BTreeMap<String, Entry>>,
    removal_settled: tokio::sync::Notify,
}

impl AliasTable {
    fn entries(&self) -> MutexGuard<'_, BTreeMap<String, Entry>> {
        self.entries.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The registration numbers to capture before reading the registry. An
    /// alias that is absent here has the number 0.
    pub(crate) fn numbers(&self) -> BTreeMap<String, u64> {
        self.entries()
            .iter()
            .map(|(alias, entry)| (alias.clone(), entry.number))
            .collect()
    }

    /// Capture a listed registration even when its link is offline.
    pub(crate) fn registered_number(&self, alias: &str) -> Option<u64> {
        let entries = self.entries();
        let entry = entries.get(alias)?;
        entry.registered.as_ref()?;
        Some(entry.number)
    }

    /// Prevent removal from overtaking the enqueue for this registration.
    /// Unlike a start, this may use a registration with no usable live link.
    pub(crate) async fn hold_registered(
        &self,
        alias: &str,
        number: u64,
    ) -> Option<RegistrationHold<'_>> {
        loop {
            let settled = self.removal_settled.notified();
            {
                let mut entries = self.entries();
                let entry = entries.get_mut(alias)?;
                if entry.number != number || entry.registered.is_none() {
                    return None;
                }
                match entry.removing {
                    Some(Removing::Owned | Removing::Reconciling) => {}
                    Some(Removing::Unsettled) => return None,
                    None => {
                        entry.claims += 1;
                        return Some(RegistrationHold {
                            table: self,
                            alias: alias.to_owned(),
                        });
                    }
                }
            }
            settled.await;
        }
    }

    /// The registration number of `alias`, to present to [`Self::enter_claim`].
    /// Product code captures it through [`Self::numbers`], before its registry
    /// read.
    #[cfg(test)]
    pub(crate) fn number(&self, alias: &str) -> u64 {
        self.entries().get(alias).map_or(0, |entry| entry.number)
    }

    /// Record one registry read that started after `captured` was taken. A
    /// value that differs from the one seen before supersedes the alias. A read
    /// that a removal or another change has overtaken says nothing about it.
    pub(crate) fn observe(&self, captured: &BTreeMap<String, u64>, registry: &[RemoteConfig]) {
        let mut entries = self.entries();
        for config in registry {
            entries.entry(config.alias.clone()).or_default();
        }
        for (alias, entry) in entries.iter_mut() {
            if entry.number != captured.get(alias).copied().unwrap_or(0) {
                continue;
            }
            entry.removing = match entry.removing {
                Some(Removing::Unsettled) => None,
                Some(Removing::Reconciling) => Some(Removing::Owned),
                other => other,
            };
            let listed = registry.iter().find(|config| config.alias == *alias);
            if entry.registered.is_none() {
                entry.registered = listed.cloned();
            } else if entry.registered.as_ref() != listed {
                entry.supersede(listed.cloned());
            }
        }
    }

    /// The registry now names `config`, added by this process. It is a new
    /// registration even if it equals an earlier one in every byte. Called
    /// under the registry lock, so a removal's edit sees it.
    pub(crate) fn added(&self, config: &RemoteConfig) {
        self.entries()
            .entry(config.alias.clone())
            .or_default()
            .supersede(Some(config.clone()));
    }

    /// Whether `listed`, read from the registry under its lock, is the
    /// registration a removal selected.
    pub(crate) fn still(&self, selected: &Registration, listed: &RemoteConfig) -> bool {
        selected.config == *listed
            && self
                .entries()
                .get(&listed.alias)
                .is_some_and(|entry| entry.registration == selected.number)
    }

    /// Whether an attempt that captured `number` may still use `alias`. It may
    /// not while the alias is being removed or its status is unsaved.
    pub(crate) fn unchanged(&self, alias: &str, number: u64) -> bool {
        self.entries().get(alias).map_or(number == 0, |entry| {
            entry.number == number && entry.removing.is_none() && !entry.unsaved
        })
    }

    /// A ticket for the registration that was read as `expected` under
    /// `number`, or `None` if that registration is gone, changed or being
    /// removed. A new ticket supersedes the earlier ones of the alias.
    pub(crate) fn link_begin(&self, expected: &RemoteConfig, number: u64) -> Option<LinkTicket> {
        let mut entries = self.entries();
        let entry = entries.get_mut(&expected.alias)?;
        if entry.removing.is_some()
            || entry.number != number
            || entry.registered.as_ref() != Some(expected)
        {
            return None;
        }
        entry.generation += 1;
        entry.withdraw();
        Some(LinkTicket {
            alias: expected.alias.clone(),
            number,
            generation: entry.generation,
        })
    }

    /// The link of `ticket` passed its Pong fence and published `status`.
    pub(crate) fn link_ready(&self, ticket: &LinkTicket, status: &RemoteStatus) {
        if let Some(entry) = self.entries().get_mut(&ticket.alias)
            && entry.current(ticket)
        {
            entry.view = Some(status.clone());
            entry.unsaved = false;
        }
    }

    /// The fenced link of `ticket` failed to save its status.
    pub(crate) fn link_unsaved(&self, ticket: &LinkTicket) {
        if let Some(entry) = self.entries().get_mut(&ticket.alias)
            && entry.current(ticket)
        {
            entry.view = None;
            entry.unsaved = true;
        }
    }

    pub(crate) fn link_gone(&self, ticket: &LinkTicket) {
        if let Some(entry) = self.entries().get_mut(&ticket.alias)
            && entry.current(ticket)
        {
            entry.withdraw();
        }
    }

    /// What the ready link of exactly this registration shows.
    pub(crate) fn view(&self, expected: &RemoteConfig) -> Option<RemoteStatus> {
        let entries = self.entries();
        let entry = entries.get(&expected.alias)?;
        entry
            .view
            .clone()
            .filter(|_| entry.registered.as_ref() == Some(expected))
    }

    /// Inspect the live advertisement and the exact link that published it.
    /// The reader only examines memory, under the same lock as link updates.
    pub(crate) fn ready_for_start<T>(
        &self,
        alias: &str,
        read: impl FnOnce(&RemoteConfig, (u64, u64), &RemoteStatus) -> T,
    ) -> Option<T> {
        let entries = self.entries();
        let entry = entries.get(alias)?;
        if entry.removing.is_some() {
            return None;
        }
        Some(read(
            entry.registered.as_ref()?,
            (entry.number, entry.generation),
            entry.view.as_ref()?,
        ))
    }

    pub(crate) fn online(&self, alias: &str) -> bool {
        self.entries()
            .get(alias)
            .is_some_and(|entry| entry.view.is_some())
    }

    /// One sample of what status shows for `alias`: whether its link is online
    /// and, if not, why a connected link is not ready.
    pub(crate) fn shown(&self, alias: &str) -> (bool, Option<&'static str>) {
        self.entries().get(alias).map_or((false, None), |entry| {
            (
                entry.view.is_some(),
                entry.unsaved.then_some(STATUS_UNSAVED),
            )
        })
    }

    /// Whether the current link of `alias` is withdrawn for an unsaved status.
    #[cfg(test)]
    pub(crate) fn unsaved(&self, alias: &str) -> bool {
        self.entries().get(alias).is_some_and(|entry| entry.unsaved)
    }

    /// Enter one claim on the registration captured as `number`. Refused once
    /// that registration is gone, changed or being removed, and while its
    /// link's status is unsaved.
    pub(crate) fn enter_claim(&self, alias: &str, number: u64) -> bool {
        let mut entries = self.entries();
        let entry = entries.entry(alias.into()).or_default();
        if entry.removing.is_some() || entry.number != number || entry.unsaved {
            return false;
        }
        entry.claims += 1;
        true
    }

    /// Take the new pin of a claim entered as `number`, unless its link's
    /// status is unsaved by now. The table stays locked over `pin`, so a failed
    /// save either comes first and refuses, or finds the pin already admitted.
    /// `pin` works in memory only and must not use the table.
    pub(crate) fn admit_pin<T>(
        &self,
        alias: &str,
        number: u64,
        pin: impl FnOnce() -> T,
    ) -> Option<T> {
        let entries = self.entries();
        let admitted = entries.get(alias).map_or(number == 0, |entry| {
            entry.number == number && !entry.unsaved
        });
        admitted.then(pin)
    }

    /// The claim's reservation is committed, or definitely never will be. A
    /// claim that cannot say which never leaves.
    pub(crate) fn leave_claim(&self, alias: &str) {
        if let Some(entry) = self.entries().get_mut(alias) {
            entry.claims = entry.claims.saturating_sub(1);
        }
    }

    /// Take sole ownership of removing `alias`. Until it settles no link and no
    /// claim is given. While a registration is kept from an earlier removal, or a
    /// removal ended without settling, the owner must see a later registry read
    /// first: see [`Removal::awaits_read`].
    pub(crate) fn begin_removal(self: &Arc<Self>, alias: &str) -> Result<Removal, Held> {
        let mut entries = self.entries();
        let entry = entries.entry(alias.into()).or_default();
        entry.removing = Some(match entry.removing {
            Some(Removing::Owned | Removing::Reconciling) => return Err(Held::Removal),
            None if entry.claims > 0 => return Err(Held::Claim),
            None if entry.unsettled.is_none() => Removing::Owned,
            // Another read may have lifted the hold; a kept registration is
            // still settled only by this removal's own read.
            None | Some(Removing::Unsettled) => Removing::Reconciling,
        });
        Ok(Removal {
            table: self.clone(),
            alias: alias.into(),
            settled: false,
        })
    }
}

pub(crate) struct RegistrationHold<'a> {
    table: &'a AliasTable,
    alias: String,
}

impl Drop for RegistrationHold<'_> {
    fn drop(&mut self) {
        self.table.leave_claim(&self.alias);
    }
}

/// The one owner of an alias removal. Dropping it unsettled, by a panic or a
/// lost job, counts as an unknown result.
pub(crate) struct Removal {
    table: Arc<AliasTable>,
    alias: String,
    settled: bool,
}

impl Removal {
    /// Whether this removal's own registry read is still due. Such a removal
    /// may only be dropped, which leaves the earlier one unsettled.
    pub(crate) fn awaits_read(&self) -> bool {
        self.table
            .entries()
            .get(&self.alias)
            .is_some_and(|entry| entry.removing == Some(Removing::Reconciling))
    }

    /// The registration an earlier removal left unsettled.
    pub(crate) fn kept(&self) -> Option<Registration> {
        self.table
            .entries()
            .get(&self.alias)
            .and_then(|entry| entry.unsettled.clone())
    }

    /// What the alias names now, or `None` while [`Self::awaits_read`].
    pub(crate) fn listed(&self) -> Option<Option<Registration>> {
        if self.awaits_read() {
            return None;
        }
        Some(
            self.table
                .entries()
                .get(&self.alias)
                .and_then(Entry::registration),
        )
    }

    /// The removal selected `selected`. The alias keeps that registration,
    /// however this removal ends, until [`Self::hand_over`] delivers.
    pub(crate) fn selects(&self, selected: Option<Registration>) {
        if let Some(entry) = self.table.entries().get_mut(&self.alias) {
            entry.unsettled = selected;
        }
    }

    /// The edit's result is unknown. The removal keeps the alias and now waits
    /// for a registry read that starts after this.
    pub(crate) fn unknown(&self) {
        if let Some(entry) = self.table.entries().get_mut(&self.alias) {
            entry.invalidate();
            entry.removing = Some(Removing::Reconciling);
        }
    }

    /// Give the definite answer of this removal to its caller with `send`, and
    /// release the kept registration only if that succeeds. `removed` says the
    /// edit is known to have happened. The table stays locked from before the
    /// send until retention is settled, so no other removal selects in
    /// between; `send` must not use the table.
    pub(crate) fn hand_over(mut self, removed: bool, send: impl FnOnce() -> bool) {
        self.settle(|entry| {
            if removed {
                // A registration added since the edit stays.
                if entry.registration() == entry.unsettled {
                    entry.supersede(None);
                } else {
                    entry.invalidate();
                }
            }
            if send() {
                entry.unsettled = None;
            }
            entry.removing = None;
        });
    }

    /// A delivered answer that removed nothing.
    #[cfg(test)]
    pub(crate) fn released(self) {
        self.hand_over(false, || true);
    }

    /// A delivered answer for an edit that happened.
    #[cfg(test)]
    pub(crate) fn ended(self) {
        self.hand_over(true, || true);
    }

    fn settle(&mut self, change: impl FnOnce(&mut Entry)) {
        self.settled = true;
        if let Some(entry) = self.table.entries().get_mut(&self.alias) {
            change(entry);
        }
        self.table.removal_settled.notify_waiters();
    }
}

impl Drop for Removal {
    fn drop(&mut self) {
        if !self.settled {
            self.settle(|entry| {
                if entry.removing != Some(Removing::Reconciling) {
                    entry.invalidate();
                }
                entry.removing = Some(Removing::Unsettled);
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_domain::LinkState;

    fn config(alias: &str) -> RemoteConfig {
        RemoteConfig {
            alias: alias.into(),
            addr: "127.0.0.1:7690".into(),
            added_at: "2026-10-15T00:00:00Z".into(),
        }
    }

    fn status(alias: &str) -> RemoteStatus {
        RemoteStatus {
            alias: alias.into(),
            addr: "127.0.0.1:7690".into(),
            online: true,
            last_seen: None,
            last_error: None,
            peer_name: None,
            instance_id: Some("orch_synthetic".into()),
            os: None,
            agents: vec![],
            peer_version: None,
            link_state: LinkState::Online,
            next_retry_at: None,
            attempts: 0,
        }
    }

    /// The capture, read and begin of one link attempt.
    fn attempt(table: &AliasTable, alias: &str) -> Option<LinkTicket> {
        let numbers = table.numbers();
        table.observe(&numbers, &[config(alias)]);
        table.link_begin(&config(alias), numbers.get(alias).copied().unwrap_or(0))
    }

    #[test]
    fn a_link_is_online_only_between_ready_and_gone() {
        let table = AliasTable::default();
        let ticket = attempt(&table, "w1").expect("a registered alias");
        assert!(!table.online("w1"), "a dial or handshake is not online");

        table.link_ready(&ticket, &status("w1"));
        assert!(table.online("w1"));
        assert_eq!(table.view(&config("w1")), Some(status("w1")));

        table.link_gone(&ticket);
        assert!(!table.online("w1"));
        assert_eq!(table.view(&config("w1")), None);
    }

    #[test]
    fn a_superseded_attempt_changes_nothing() {
        let table = AliasTable::default();
        let old = attempt(&table, "w1").expect("the first attempt");
        let new = attempt(&table, "w1").expect("the reconnect");

        table.link_ready(&old, &status("w1"));
        assert!(!table.online("w1"), "an old generation shows nothing");

        table.link_ready(&new, &status("w1"));
        table.link_gone(&old);
        assert!(table.online("w1"), "an old generation withdraws nothing");
    }

    #[test]
    fn an_unsaved_status_withdraws_readiness_until_the_same_link_saves() {
        let table = AliasTable::default();
        let ticket = attempt(&table, "w1").expect("registered");
        // The first save after the fence may already fail.
        table.link_unsaved(&ticket);
        assert!(!table.online("w1"));
        assert!(table.unsaved("w1"));
        assert!(!table.unchanged("w1", 0), "no claim");

        table.link_ready(&ticket, &status("w1"));
        assert!(table.online("w1"));
        assert!(!table.unsaved("w1"));
        assert!(table.unchanged("w1", 0));

        table.link_unsaved(&ticket);
        assert!(!table.online("w1"), "a ready link is withdrawn");
        assert_eq!(table.view(&config("w1")), None);
        assert!(table.unsaved("w1"));
        assert!(!table.unchanged("w1", 0), "no claim");

        table.link_ready(&ticket, &status("w1"));
        assert_eq!(table.view(&config("w1")), Some(status("w1")));
        assert!(!table.unsaved("w1"));
        assert!(table.unchanged("w1", 0));

        table.link_unsaved(&ticket);
        table.link_gone(&ticket);
        assert!(!table.unsaved("w1"), "the mark ends with its link");
        assert!(table.unchanged("w1", 0));
    }

    #[test]
    fn an_unsaved_status_admits_no_claim_and_no_new_pin() {
        let table = Arc::new(AliasTable::default());
        table.added(&config("w1"));
        let number = table.number("w1");
        let ticket = table.link_begin(&config("w1"), number).expect("live");
        table.link_ready(&ticket, &status("w1"));
        assert!(
            table.enter_claim("w1", number),
            "entered before the failure"
        );
        table.link_unsaved(&ticket);
        assert!(!table.enter_claim("w1", number), "no new claim");
        assert_eq!(table.admit_pin("w1", number, || "pin"), None);
        table.link_ready(&ticket, &status("w1"));
        assert_eq!(
            table.admit_pin("w1", number, || table.entries.try_lock().is_err()),
            Some(true),
            "no failed save lands between the check and the pin"
        );
    }

    #[test]
    fn only_the_current_link_is_withdrawn_for_an_unsaved_status() {
        let table = Arc::new(AliasTable::default());
        let first = attempt(&table, "w1").expect("the first attempt");
        let reconnect = attempt(&table, "w1").expect("the reconnect");
        table.link_ready(&reconnect, &status("w1"));
        table.link_unsaved(&first);
        assert!(table.online("w1"), "an old generation withdraws nothing");
        assert!(!table.unsaved("w1"));

        table.begin_removal("w1").expect("free").ended();
        let replacement = attempt(&table, "w1").expect("the new registration");
        table.link_ready(&replacement, &status("w1"));
        table.link_unsaved(&reconnect);
        assert!(table.online("w1"), "an old registration withdraws nothing");
        assert!(!table.unsaved("w1"));
        assert!(table.unchanged("w1", table.numbers()["w1"]));

        table.link_unsaved(&replacement);
        table.begin_removal("w1").expect("free").ended();
        assert!(!table.unsaved("w1"), "a removed alias keeps no mark");
    }

    #[test]
    fn an_equal_entry_added_after_a_removal_refuses_the_old_attempt() {
        let table = Arc::new(AliasTable::default());
        // The attempt picks the entry and pauses before it begins its link.
        let numbers = table.numbers();
        table.observe(&numbers, &[config("w1")]);
        let captured = numbers.get("w1").copied().unwrap_or(0);
        let ready = table.link_begin(&config("w1"), captured).expect("live");
        table.link_ready(&ready, &status("w1"));

        table.begin_removal("w1").expect("free").ended();
        assert!(!table.online("w1"), "a removed alias keeps no view");
        // The same bytes are registered again and read again.
        let new = attempt(&table, "w1").expect("the new registration");

        assert!(table.link_begin(&config("w1"), captured).is_none());
        assert!(!table.unchanged("w1", captured));
        table.link_ready(&ready, &status("w1"));
        assert!(!table.online("w1"), "the old ticket shows nothing");
        table.link_ready(&new, &status("w1"));
        assert!(table.online("w1"));
    }

    #[test]
    fn a_removal_has_one_owner_and_admits_nothing_until_it_settles() {
        let table = Arc::new(AliasTable::default());
        let ticket = attempt(&table, "w1").expect("registered");
        table.link_ready(&ticket, &status("w1"));

        let removal = table.begin_removal("w1").expect("free");
        assert_eq!(
            table.begin_removal("w1").err(),
            Some(Held::Removal),
            "one owner"
        );
        assert!(attempt(&table, "w1").is_none(), "no new link");
        assert!(!table.unchanged("w1", 0), "no claim");

        removal.released();
        assert!(table.unchanged("w1", 0), "a refusal changes no number");
        assert!(table.online("w1"), "nor the link");
        assert!(table.begin_removal("w1").is_ok());
    }

    #[test]
    fn a_claim_and_a_removal_exclude_each_other() {
        let table = Arc::new(AliasTable::default());
        assert!(table.enter_claim("w1", table.number("w1")));
        assert!(table.enter_claim("w1", 0), "claims do not exclude claims");
        table.leave_claim("w1");
        assert_eq!(table.begin_removal("w1").err(), Some(Held::Claim));
        table.leave_claim("w1");

        let removal = table.begin_removal("w1").expect("free");
        assert!(!table.enter_claim("w1", 0), "no claim beside a removal");
        removal.ended();
        assert!(!table.enter_claim("w1", 0), "nor one captured before it");
        assert!(table.enter_claim("w1", table.number("w1")));
    }

    #[test]
    fn an_unknown_removal_holds_until_a_later_registry_read() {
        let table = Arc::new(AliasTable::default());
        let ticket = attempt(&table, "w1").expect("registered");
        table.link_ready(&ticket, &status("w1"));
        let before = table.numbers();

        drop(table.begin_removal("w1").expect("free"));
        assert!(!table.online("w1"));
        // A read that began before the removal cannot settle it.
        table.observe(&before, &[config("w1")]);
        assert!(!table.unchanged("w1", table.number("w1")));
        assert!(table.begin_removal("w1").expect("free").awaits_read());
        assert!(attempt(&table, "w1").is_some(), "a later read settles it");
        let repeat = table.begin_removal("w1").expect("the user may repeat");
        assert!(!repeat.awaits_read());
    }

    #[test]
    fn an_unknown_edit_keeps_its_registration_through_drops_and_reads() {
        let table = Arc::new(AliasTable::default());
        let read = |listed: &[RemoteConfig]| table.observe(&table.numbers(), listed);
        read(&[config("w1")]);
        let removal = table.begin_removal("w1").expect("free");
        let original = removal
            .listed()
            .flatten()
            .expect("a registered alias is selected");
        removal.selects(Some(original.clone()));
        drop(removal);

        // A reconciler that is lost before its read changes nothing.
        drop(table.begin_removal("w1").expect("free"));
        // A read by someone else lifts the hold, not the need for an own read.
        read(&[config("w1")]);
        let removal = table.begin_removal("w1").expect("free");
        assert_eq!(removal.kept(), Some(original.clone()));
        assert_eq!(removal.listed(), None, "its own read is still due");
        read(&[config("w1")]);
        assert_eq!(removal.listed(), Some(Some(original.clone())));
        assert!(table.still(&original, &config("w1")));

        table.added(&config("w1"));
        let replacement = removal.listed().flatten().expect("listed");
        assert_ne!(replacement.number(), original.number());
        assert!(!table.still(&original, &config("w1")), "equal is not same");
        drop(removal);
        read(&[]);
        let removal = table.begin_removal("w1").expect("free");
        read(&[]);
        assert_eq!(removal.listed(), Some(None));
        assert_eq!(removal.kept(), Some(original), "kept until settled");
    }

    #[test]
    fn a_removal_waiting_for_its_read_is_the_only_one() {
        let table = Arc::new(AliasTable::default());
        attempt(&table, "w1").expect("registered");
        drop(table.begin_removal("w1").expect("free"));
        let number = table.number("w1");

        let waiting = table.begin_removal("w1").expect("the one reconciler");
        assert!(waiting.awaits_read());
        assert_eq!(table.begin_removal("w1").err(), Some(Held::Removal));
        assert!(!table.enter_claim("w1", number), "no claim beside it");
        drop(waiting);
        assert_eq!(table.number("w1"), number, "it edited nothing");

        let next = table.begin_removal("w1").expect("free again");
        assert!(next.awaits_read(), "still unsettled");
        table.observe(&table.numbers(), &[config("w1")]);
        assert!(!next.awaits_read());
        assert_eq!(table.begin_removal("w1").err(), Some(Held::Removal));
        next.released();
        assert!(table.enter_claim("w1", number), "settled");
    }

    #[test]
    fn a_seen_change_of_the_value_supersedes_the_captured_number() {
        let table = AliasTable::default();
        let ticket = attempt(&table, "w1").expect("registered");
        table.link_ready(&ticket, &status("w1"));
        let captured = table.numbers();

        let mut moved = config("w1");
        moved.addr = "127.0.0.1:7691".into();
        table.observe(&captured, &[moved.clone()]);

        assert!(!table.online("w1"));
        assert!(!table.unchanged("w1", 0));
        assert!(table.link_begin(&config("w1"), 0).is_none());
        let number = table.numbers()["w1"];
        assert!(table.link_begin(&moved, number).is_some());

        // Disappearance from the registry is a change too.
        table.observe(&table.numbers(), &[]);
        assert!(table.link_begin(&moved, number).is_none());
    }
}
