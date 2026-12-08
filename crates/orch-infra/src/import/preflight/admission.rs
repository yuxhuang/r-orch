//! Selected-ledger charges for the preflight allocations that sit between a source read
//! and the retained reservation (E67, E71): the whole state bytes, the Literal and typed
//! state, the `StatePlan` collections, the compatibility rows, the config, template and
//! attachment loads, the first-pass document reads, the `_index.json` reads and the
//! identity catalogues.
//!
//! The rule is the one the event path follows: reserve before allocating, keep the guard
//! for as long as the allocation lives, and when a block moves hold the old and the new
//! one together until the old one is freed. What E71 adds is the unit of the charge. A
//! per-source-byte rate has to assume the densest document its limit allows (a 16 MiB
//! `state.json` at 192 bytes per byte is 3 GiB), so it refused documents of a few MiB
//! that import without it. Here a document is measured first, by the structural pass
//! `document::shape_json` or `document::check_yaml`, which owns no tree, and what its tree
//! will own is worked out from the container sizes it counted. A source is read into one
//! block of the length that was measured, so that block is all that is ever live.
//!
//! Every figure is a working bound worked out from what was counted, not a measurement of RSS
//! and not a promise about the allocator. The tree figures are the bytes serde_json's `Value`
//! requests for the counted containers and one allocator header per block. They were checked
//! against a counting allocator on synthetic trees (the measurements are in the private receipt
//! of the task that froze this file), and `the_tree_charge_covers_what_a_decoded_value_owns`
//! checks them in the tree against the capacities a decoded `Value` shows.
use crate::import::document::{Expanded, Shape, table_capacity, vec_capacity};
use crate::import::memory::{Budget, Mechanism, MemoryFailure, Reservation};
use std::mem::size_of;

type Value = serde_json::Value;

/// What the allocator keeps for one block beyond the bytes asked for: a header, rounding
/// to 16 and a smallest block of 32. `block(0)` is 32; use it only for a block that exists.
pub(super) fn block(bytes: u64) -> u64 {
    bytes.saturating_add(24).max(32)
}

/// A `serde_json::Value` as the workspace builds it, with `preserve_order`: an array is a
/// `Vec` of `Value`, an object an insertion-ordered hash map of `(hash, String, Value)`
/// buckets over a table of one `usize` and one control byte per bucket, plus a group.
const VALUE: u64 = size_of::<Value>() as u64;
const MEMBER: u64 = size_of::<(usize, String, Value)>() as u64;
const TABLE_PER_BUCKET: u64 = size_of::<usize>() as u64 + 1;
const TABLE_FIXED: u64 = 16;

/// The buckets of the table that holds `slots`: four for the first three slots, then seven
/// eighths of a power of two.
fn buckets_of(slots: u64) -> u64 {
    if slots <= 3 { 4 } else { slots / 7 * 8 }
}

/// What a decoded `serde_json::Value` of this shape owns once it is built, one allocator
/// block per array, per object entry vector, per object table and per text.
pub(super) fn json_tree(shape: &Shape) -> Option<u64> {
    VALUE
        .checked_add(shape.array_slots.checked_mul(VALUE)?)?
        .checked_add(shape.object_slots.checked_mul(MEMBER)?)?
        .checked_add(shape.object_buckets.checked_mul(TABLE_PER_BUCKET)?)?
        .checked_add(shape.objects.checked_mul(TABLE_FIXED)?)?
        .checked_add(shape.text_bytes)?
        .checked_add(
            shape
                .arrays
                .checked_add(shape.objects.checked_mul(2)?)?
                .checked_mul(24)?,
        )?
        .checked_add(shape.texts.checked_mul(32)?)
}

/// What building that tree holds beyond the tree: the old block of the largest container
/// while it moves to its new one, and the scratch the parser grows for a text with
/// escapes, which doubles up to the longest text and so holds up to three times it.
pub(super) fn json_growth(shape: &Shape) -> Option<u64> {
    let array = (shape.array_largest / 2).checked_mul(VALUE)?;
    let object = (shape.object_largest / 2)
        .checked_mul(MEMBER)?
        .checked_add(buckets_of(shape.object_largest) / 2 * TABLE_PER_BUCKET)?
        .checked_add(TABLE_FIXED)?;
    array
        .max(if shape.objects > 0 { object } else { 0 })
        .checked_add(shape.longest_text.checked_mul(3)?)
}

/// The structural pass owns two stacks and validates one text at a time, which with its
/// escapes holds up to three times the longest. The longest is not known before the pass,
/// and is at most the document.
pub(super) fn json_pass(len: u64) -> Option<u64> {
    len.checked_mul(3)?.checked_add(8192)
}

/// The most a `serde_yaml_ng::Value` of a document costs per node while it is parsed:
/// the parser's event list, the tree, and the second pass that applies merge keys. The
/// bound is the measured worst case at 190,000 nodes (316 bytes per node) with room.
pub(super) const YAML_BYTES_PER_NODE: u64 = 400;

/// What decoding a YAML document of `len` bytes holds: a copy of its text and, with the
/// parser's own copy, three times it again; and, per node of the expanded document, the
/// events, tree and merge scratch.
pub(super) fn yaml_decode(len: u64, document: &Expanded) -> Option<u64> {
    len.checked_mul(4)?
        .checked_add(document.nodes.checked_mul(YAML_BYTES_PER_NODE)?)?
        .checked_add(document.bytes)
}

/// What the guarded reader holds before it parses the document: a copy of the text, and the
/// scan that counts the document with the same parser as the structural pass ([`yaml_scan`]),
/// which is gone when it returns. It is the greater step of the decode for a document of
/// flow collections or of many anchors, [`yaml_decode`] for one of many nodes: the two are
/// not live together, and the greater is what the decode holds.
pub(super) fn yaml_count(len: u64, document: &Expanded) -> Option<u64> {
    len.checked_add(yaml_scan(len, document.flow, document.anchors)?)
}

/// What the config's decode holds: the parse and the JSON copy made from its tree, or the
/// count that comes before them if that is more.
pub(super) fn yaml_config(len: u64, document: &Expanded) -> Option<u64> {
    let parsed = yaml_decode(len, document)?.checked_add(json_of_yaml(document)?)?;
    Some(parsed.max(yaml_count(len, document)?))
}

/// The structural pass over a YAML document owns its parser's events and, in proportion
/// to the document, the stacks it keeps, and what [`yaml_scan`] says. `flow` is the bytes
/// of the document from its first flow indicator, less what makes no token
/// (`document::flow_span`), and `ampersands` the number of `&` bytes in it, which bound the
/// tokens and the anchors before the pass has counted either.
pub(super) fn yaml_pass(len: u64, flow: u64, ampersands: u64) -> Option<u64> {
    len.checked_mul(2)?
        .checked_add(65_536)?
        .checked_add(yaml_scan(len, flow, ampersands)?)
}

/// The size of one token of saphyr-parser 0.2.2's scanner: two spans of two markers of
/// three words, and a token type of at most the two `Cow<str>` of a tag and a word of tag.
/// `the_scanner_figures_are_those_of_the_locked_parser` checks it from the types, and that
/// `Cargo.lock` still names that version.
const SCANNER_TOKEN: u64 = 104;

/// What the parser that counts a YAML document keeps while it scans it, beyond the
/// document and its events: the tokens it has not handed on, and the anchors.
///
/// The scanner holds a token back while the next one to be handed on may still turn out to
/// be a key. In a block collection a possible key goes stale after a line or 1,024 bytes; at
/// a flow level it does not, so a flow collection that may be a key is held to its end, and
/// in the worst case all the bytes from the first flow indicator are held at once, but for
/// the blank space and the comments among them, which make no token (`document::flow_span`).
/// A byte of a document is two tokens at the most (a `:` and its `,` make four, with the key and the
/// implicit mapping that the scanner adds; 1.93 was the most held in a search of repeated
/// and mixed snippets), and an eighth more is room. The queue of tokens grows by doubling and
/// holds the old block beside the new one: up to three times the tokens. A word of 16 covers
/// the strings of the scalars, anchors and aliases among them.
pub(super) fn yaml_scan(len: u64, flow: u64, ampersands: u64) -> Option<u64> {
    const PER_BYTE: u64 = SCANNER_TOKEN * 3 * 9 / 4 + 16;
    // `document::flow_span` reckons the bytes that make no token in units of this rate.
    const _: () = assert!(PER_BYTE == crate::import::document::FLOW_TOKEN_BYTE);
    flow.max(len.min(1_024))
        .checked_mul(PER_BYTE)?
        .checked_add(yaml_anchors(len, ampersands)?)
}

/// What one entry of the parser's table of anchor names costs: the name and its id in a
/// B-tree whose leaves hold eleven entries and are at least five full (368 bytes each), and
/// the internal nodes above them (464 bytes for at least six children), with the allocator's
/// header and some room.
const PARSER_ANCHOR_ENTRY: u64 = 104;

/// What the structural pass of a YAML document of `len` bytes holds for its anchors while
/// it runs. An anchor is defined by an `&` and a name of a character at least, so a document
/// defines at most as many as it has `&` bytes, and at most half its length of them. Each
/// definition is an entry in the fold's hash map (which holds the old table beside the new
/// one while it doubles, so one and a half times the final) and in the parser's B-tree of
/// names, and the parser owns each name as a `String` grown by pushing, so a block of up to
/// twice the name and the allocator's 32 bytes of header and rounding. The names are no more
/// than the document altogether.
pub(super) fn yaml_anchors(len: u64, ampersands: u64) -> Option<u64> {
    let definitions = ampersands.min(len / 2);
    // No document has this many; an arithmetic overflow is a refusal like any other.
    if definitions > 1 << 40 {
        return None;
    }
    let (_, buckets) = table_capacity(definitions);
    let table = buckets
        .checked_mul(crate::import::document::ANCHOR_FOLD_ENTRY + 1)?
        .checked_add(TABLE_FIXED)?;
    let fold = if buckets == 0 {
        0
    } else {
        table.checked_add(table / 2)?
    };
    let names = len
        .checked_mul(2)?
        .checked_add(definitions.checked_mul(32)?)?;
    fold.checked_add(definitions.checked_mul(PARSER_ANCHOR_ENTRY)?)?
        .checked_add(if definitions > 0 { names } else { 0 })
}

/// The most the JSON text of a tree converted from a YAML document of this expanded size
/// can be: a scalar's escapes take up to six bytes for each of its own, a node two for its
/// punctuation and a quote or two.
pub(super) fn json_text(document: &Expanded) -> Option<u64> {
    document
        .bytes
        .checked_mul(6)?
        .checked_add(document.nodes.checked_mul(6)?)?
        .checked_add(64)
}

/// What the first read of one YAML entity document holds beside its bytes: the decode,
/// the JSON copy of its tree and the typed value built from the tree, and the text of the
/// copy, which is written by pushing (a block that grows holds the old one beside the new
/// one) and kept as the comparison view. Returns `(working, retained)`, the second the
/// part that outlives the read.
pub(super) fn yaml_document(len: u64, document: &Expanded) -> Option<(u64, u64)> {
    let text = block(json_text(document)?);
    let working = yaml_decode(len, document)?
        .checked_add(json_of_yaml(document)?.checked_mul(2)?)?
        .checked_add(text.checked_mul(3)?)?;
    Some((
        working.max(yaml_count(len, document)?).checked_add(text)?,
        text,
    ))
}

/// What the first read of one JSON entity document holds beside its bytes while it is
/// decoded, and what it keeps: the comparison view, a copy of the document. A message or
/// a context entry decodes into at most the tree of its shape. A run is first rebuilt as
/// text without its former-daemon identity (pushed to, so held up to three times with the
/// block that moves) beside the text of the member being copied and the typed run, which
/// copies at most the whole once more.
pub(super) fn json_document(len: u64, shape: &Shape, run: bool) -> Option<(u64, u64)> {
    let typed = if run {
        len.checked_mul(5)?
            .checked_add(size_of::<orch_domain::Run>() as u64)?
            .checked_add(json_pass(len)?)?
    } else {
        json_tree(shape)?.checked_add(json_growth(shape)?)?
    };
    let view = block(len);
    Some((typed.checked_add(view)?, view))
}

/// Second-read JSON admission. The source buffer and the decoder's growth scratch
/// end with the load. The typed row and optional Run bootstrap survive through the
/// storage receipt. Charge a whole measured tree even for ignored members; a Run's
/// compatibility decoder additionally rebuilds text before decoding its typed value.
pub(super) fn json_row(len: u64, shape: &Shape, run: bool) -> Option<(u64, u64)> {
    let retained = json_tree(shape)?.checked_add(8192)?;
    let decode = if run {
        len.checked_mul(5)?.checked_add(json_pass(len)?)?
    } else {
        json_growth(shape)?.max(json_pass(len)?)
    };
    Some((block(len).checked_mul(2)?.checked_add(decode)?, retained))
}

/// What reading a `_index.json` of `len` bytes holds, beside those bytes: a box of the
/// text of each entry (their texts together are at most the document) with the allocator's
/// header on each, in a vector of fat pointers that doubles; the identities read from
/// them, an owned string each (at most the document again) in a vector; the set of the
/// names seen so far; the map the entity files are matched against; and the parse of
/// one entry's members into a map of owned names, which one entry of all the nodes
/// bounds. Returns `(working, retained)`: the entries and the map stay until every file
/// of the store has been matched.
pub(super) fn index(len: u64, shape: &Shape) -> Option<(u64, u64)> {
    // Each entry is an element of the array, and has at least one node of its own.
    let entries = shape.nodes;
    let fat = size_of::<Box<serde_json::value::RawValue>>() as u64;
    let boxes = len
        .checked_add(entries.checked_mul(24)?)?
        .checked_add(vec_capacity(entries).checked_mul(fat)?.checked_mul(3)? / 2)?;
    let identities = entries
        .checked_mul(size_of::<Option<String>>() as u64 + 32)?
        .checked_add(len)?;
    let seen = entries.checked_mul(48)?;
    // A map of owned names to entries, in nodes of at least five of eleven slots.
    let map = entries.checked_mul(
        size_of::<(String, (u64, Box<serde_json::value::RawValue>))>() as u64 * 11 / 5 + 8,
    )?;
    let parse = entries.checked_mul(152)?;
    let retained = boxes.checked_add(map)?.checked_add(len)?;
    let working = boxes
        .checked_add(identities)?
        .checked_add(seen)?
        .checked_add(map)?
        .checked_add(parse)?
        .checked_add(len)?;
    Some((working.max(retained), retained))
}

/// Comparing a document with the index entry for it parses each, one level at a time, into
/// an ordered map of owned names over borrowed members: about 150 bytes for each of the
/// members of every level, which the nodes of the document bound, and the names.
pub(super) fn comparison(nodes: u64, len: u64, entry: u64) -> Option<u64> {
    // An entry has at least two bytes for each of its members.
    let entry_nodes = (entry / 2).min(crate::import::document::Limits::JSON.nodes);
    nodes
        .checked_add(entry_nodes)?
        .checked_mul(152)?
        .checked_add(len)?
        .checked_add(entry)
}

/// The densest per-node cost of a `Value` built from a YAML document: an object of one
/// member is two nodes and costs 516 bytes, so 258 each; a node more or less can only
/// share a container. One more block for the text of each scalar, in the worst case.
pub(super) const JSON_BYTES_PER_NODE: u64 = 264 + 32;

/// A `Value` converted from a YAML document of this expanded size, never more than it.
pub(super) fn json_of_yaml(document: &Expanded) -> Option<u64> {
    VALUE
        .checked_add(document.nodes.checked_mul(JSON_BYTES_PER_NODE)?)?
        .checked_add(document.bytes)
}

/// One hash map or set filled by insertion: its entry vector at the slots of its table, the
/// table, and, while it grows, the old entry vector and table beside the new ones.
/// `(final, growth)`.
pub(super) fn map(len: u64, bucket: u64) -> Option<(u64, u64)> {
    let (slots, buckets) = table_capacity(len);
    if slots == 0 {
        return Some((0, 0));
    }
    let own = slots
        .checked_mul(bucket)?
        .checked_add(buckets.checked_mul(TABLE_PER_BUCKET)?)?
        .checked_add(TABLE_FIXED + 48)?;
    let old = (slots / 2)
        .checked_mul(bucket)?
        .checked_add(buckets / 2 * TABLE_PER_BUCKET)?
        .checked_add(TABLE_FIXED + 24)?;
    Some((own, old))
}

/// What `OrchestratorState::from_raw` and the running entries need beyond the Literal,
/// worked out from the three collections it decodes. `from_raw` clones one collection of
/// the tree at a time, decodes the typed collection from the clone and keeps the typed
/// one: a clone of the largest is live beside everything already kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct StateNeed {
    /// The largest clone `from_raw` makes, released when it returns.
    pub(super) clone: u64,
    /// The typed collections and the text they keep, held for as long as the state lives.
    pub(super) typed: u64,
    /// The running entries decoded for the liveness check.
    pub(super) entries: u64,
}

pub(super) fn state_need(literal: &Value) -> Option<StateNeed> {
    let text = |shape: &Shape| shape.text_bytes.checked_add(shape.texts.checked_mul(32)?);
    let mut need = StateNeed {
        clone: 0,
        typed: size_of::<orch_domain::OrchestratorState>() as u64,
        entries: 0,
    };
    // `from_raw` keeps `started_at` as an owned copy of the text, one block of its length,
    // for as long as the state lives. The former daemon's metadata is never used, but it
    // is decoded all the same.
    if let Some(started) = literal.get("started_at").and_then(Value::as_str)
        && !started.is_empty()
    {
        need.typed = need.typed.checked_add(block(started.len() as u64))?;
    }
    if let Some(running) = literal.get("running").filter(|v| v.is_object()) {
        let shape = Shape::of_value(running);
        let members = running.as_object().map_or(0, |m| m.len() as u64);
        let (own, old) = map(
            members,
            size_of::<(usize, String, orch_domain::RunningEntry)>() as u64,
        )?;
        need.clone = need.clone.max(json_tree(&shape)?.checked_add(old)?);
        need.typed = need.typed.checked_add(own)?.checked_add(text(&shape)?)?;
        if members > 0 {
            need.entries = members
                .checked_mul(size_of::<orch_domain::RunningEntry>() as u64)?
                .checked_add(32)?
                .checked_add(text(&shape)?)?;
        }
    }
    if let Some(claimed) = literal.get("claimed").filter(|v| v.is_array()) {
        let shape = Shape::of_value(claimed);
        let members = claimed.as_array().map_or(0, |a| a.len() as u64);
        let (own, old) = map(members, size_of::<(usize, String)>() as u64)?;
        need.clone = need.clone.max(json_tree(&shape)?.checked_add(old)?);
        need.typed = need.typed.checked_add(own)?.checked_add(text(&shape)?)?;
    }
    if let Some(retry) = literal.get("retry_queue").filter(|v| v.is_array()) {
        let shape = Shape::of_value(retry);
        let members = retry.as_array().map_or(0, |a| a.len() as u64);
        let slots =
            vec_capacity(members).checked_mul(size_of::<orch_domain::RetryEntry>() as u64)?;
        let old = slots / 2;
        need.clone = need.clone.max(json_tree(&shape)?.checked_add(old)?);
        need.typed = need
            .typed
            .checked_add(slots)?
            .checked_add(if members > 0 { 24 } else { 0 })?
            .checked_add(text(&shape)?)?;
    }
    Some(need)
}

/// Reserve `bytes` on the selected ledger, or record why not. An absent amount is
/// an arithmetic overflow, a refusal like any other.
pub(super) fn reserve(budget: &Budget, bytes: Option<u64>) -> Result<Reservation, MemoryFailure> {
    match bytes {
        Some(bytes) => budget.reserve(Mechanism::Orch, bytes),
        None => Err(budget.overflow(Mechanism::Orch)),
    }
}

/// A vector whose capacity and owned text are on the ledger before they exist.
///
/// [`ChargedVec::admit`] comes first and reserves everything the next item needs:
/// when the vector is full, the whole new capacity while the old charge is still
/// held (the peak is old plus new), allocated exactly, with any capacity the
/// allocator adds charged and only then the old block's charge released; and the
/// text the item will own. [`ChargedVec::store`] then moves the item in without
/// allocating. A refusal leaves the stored items and the held charge as they were.
/// The charge is the vector's capacity, not its length, and moves out with it
/// through [`ChargedVec::finish`].
pub(super) struct ChargedVec<T> {
    items: Vec<T>,
    charge: Reservation,
    budget: Budget,
}

impl<T> ChargedVec<T> {
    pub(super) fn new(budget: &Budget) -> Result<Self, MemoryFailure> {
        Ok(Self {
            items: Vec::new(),
            charge: budget.reserve(Mechanism::Orch, 0)?,
            budget: budget.clone(),
        })
    }

    /// Admit one more item that owns `text` bytes.
    pub(super) fn admit(&mut self, text: u64) -> Result<(), MemoryFailure> {
        let overflow = || self.budget.overflow(Mechanism::Orch);
        let slot = size_of::<T>() as u64;
        if self.items.len() == self.items.capacity() {
            let old = self.items.capacity();
            let new = old.checked_mul(2).ok_or_else(overflow)?.max(4);
            let mut fresh = self.budget.reserve(
                Mechanism::Orch,
                (new as u64).checked_mul(slot).ok_or_else(overflow)?,
            )?;
            self.items
                .try_reserve_exact(new - old)
                .map_err(|_| overflow())?;
            // The allocator may have returned more than was asked for.
            let extra = (self.items.capacity() - new) as u64;
            if extra > 0 {
                fresh.grow(extra.checked_mul(slot).ok_or_else(overflow)?)?;
            }
            // The old block is gone: its charge moves off and is released, and what
            // the items own stays on the new guard.
            let released = self
                .charge
                .split_off(old as u64 * slot)
                .ok_or_else(overflow)?;
            let own = std::mem::replace(&mut self.charge, fresh);
            drop(released);
            self.charge.absorb(own).map_err(|_| overflow())?;
        }
        self.charge.grow(text)
    }

    /// Store an item that [`ChargedVec::admit`] admitted. Never allocates.
    pub(super) fn store(&mut self, item: T) {
        debug_assert!(self.items.len() < self.items.capacity());
        self.items.push(item);
    }

    pub(super) fn finish(self) -> (Vec<T>, Reservation) {
        (self.items, self.charge)
    }
}

/// The charge of one identity catalogue (`import::memory::Catalogue`), grown by insertion:
/// each entry takes a slot in the entry list, up to two nodes of the trie (a leaf and the
/// split of an edge) and its own text, and a list that is full moves to a block of twice
/// the capacity while the old one is still live. `admit` comes before the `insert` it pays
/// for, and returns the overlap, which the caller drops once the insert has returned.
pub(super) struct Identity {
    held: Option<Reservation>,
    budget: Budget,
    slot: u64,
    entries: u64,
}

/// One trie node: seven machine words (`import::memory::CatalogueNode`).
const CATALOGUE_NODE: u64 = 7 * size_of::<usize>() as u64;

impl Identity {
    /// A charge for a catalogue whose entries are `(key, value)` slots of `slot` bytes.
    pub(super) fn new(budget: &Budget, slot: usize) -> Self {
        Self {
            held: None,
            budget: budget.clone(),
            slot: slot as u64,
            entries: 0,
        }
    }

    /// The bytes the two lists of a catalogue of `entries` entries own.
    fn lists(&self, entries: u64) -> Option<u64> {
        // An empty catalogue owns no heap: its lists are allocated by the first insert.
        if entries == 0 {
            return Some(0);
        }
        vec_capacity(entries).checked_mul(self.slot)?.checked_add(
            vec_capacity(entries.checked_mul(2)?.checked_add(1)?).checked_mul(CATALOGUE_NODE)?,
        )
    }

    /// Admit one more entry whose key is `key` bytes and whose value owns `text` bytes.
    pub(super) fn admit(&mut self, key: u64, text: u64) -> Result<Reservation, MemoryFailure> {
        let overflow = || self.budget.overflow(Mechanism::Orch);
        let next = self.entries.checked_add(1).ok_or_else(overflow)?;
        let before = self.lists(self.entries).ok_or_else(overflow)?;
        let after = self.lists(next).ok_or_else(overflow)?;
        let growth = after - before;
        // What stays is the growth and the entry's text; what the lists replace is held
        // as well until the caller has inserted.
        let own = growth
            .checked_add(key)
            .and_then(|n| n.checked_add(text))
            .ok_or_else(overflow)?;
        let moved = if growth > 0 { before } else { 0 };
        let mut guard = self.budget.reserve(
            Mechanism::Orch,
            own.checked_add(moved).ok_or_else(overflow)?,
        )?;
        let overlap = guard.split_off(moved).ok_or_else(overflow)?;
        match &mut self.held {
            Some(held) => held.absorb(guard).map_err(|_| overflow())?,
            None => self.held = Some(guard),
        }
        self.entries = next;
        Ok(overlap)
    }

    #[cfg(test)]
    pub(super) fn bytes(&self) -> u64 {
        self.held.as_ref().map_or(0, Reservation::bytes)
    }
}

/// The `StatePlan` itself and the text of its fixed members: the nine totals' keys (at
/// most 24 bytes each), the source hash, and the `Arc` that will own it.
pub(super) fn state_plan_fixed() -> u64 {
    (size_of::<crate::import::StatePlan>() + 2 * size_of::<usize>() + 9 * 24 + 64) as u64
}

/// Working sets of ids, built by inserting: each is a catalogue whose two vectors
/// grow by doubling, so the old and the new block coexist and the peak is three
/// times what the largest set needs. `count` and `key_bytes` are upper bounds.
pub(super) fn id_set(count: u64, key_bytes: u64) -> Option<u64> {
    if count == 0 {
        // An empty catalogue owns no heap.
        return Some(0);
    }
    crate::import::memory::AdmittedCatalogue::<String, usize>::working_bytes(count, key_bytes, 0)?
        .checked_mul(3)
}

/// The rows the compatibility reader keeps for the life of the prepared import: a key
/// and a value for each leaf of the schema (at most [`MAX_CONFIG_ROWS`]) and one for
/// the unknown keys. The value texts together are at most the JSON text of the merged
/// document and of the unknown keys; each text is built by pushing, so it can have
/// grown to twice its length. The vector holds at most three times its length.
pub(super) fn config_rows(merged: u64, unknown: u64) -> Option<u64> {
    let slots = MAX_CONFIG_ROWS
        .checked_mul(3)?
        .checked_mul(size_of::<orch_core::store::ConfigEntry>() as u64)?;
    let keys = MAX_CONFIG_ROWS.checked_mul(MAX_CONFIG_KEY_BYTES)?;
    merged
        .checked_add(unknown)?
        .checked_mul(2)?
        .checked_add(slots)?
        .checked_add(keys)
}
/// The schema names 20 leaves; the unknown keys make one more row.
pub(super) const MAX_CONFIG_ROWS: u64 = 64;
/// The longest key a row can have is a schema path such as `defaults.agent.stall_timeout_ms`.
pub(super) const MAX_CONFIG_KEY_BYTES: u64 = 64;

/// What the rows really own: their vector's capacity and the capacity of every text.
/// `None` if there are more rows than [`config_rows`] allows for, or on overflow.
pub(super) fn config_rows_kept(rows: &Vec<orch_core::store::ConfigEntry>) -> Option<u64> {
    if rows.len() as u64 > MAX_CONFIG_ROWS {
        return None;
    }
    rows.iter().try_fold(
        (rows.capacity() as u64).checked_mul(size_of::<orch_core::store::ConfigEntry>() as u64)?,
        |total, row| total.checked_add((row.key.capacity() + row.value.capacity()) as u64),
    )
}

/// One config row loaded for the writer: a clone of its key and value, the row's own
/// slot, and the 64-character hash text written for it.
pub(super) fn config_row(row: &orch_core::store::ConfigEntry) -> Option<u64> {
    (row.key.len() as u64)
        .checked_add(row.value.len() as u64)?
        .checked_add(size_of::<orch_core::store::ConfigEntry>() as u64)?
        .checked_add(64)
}

/// One template loaded for the writer: the body, which is the one block the file was read
/// into, a copy of the stem and the row. All of it stays until the row drops.
pub(super) fn template_row(admitted: u64, name: usize, hash: usize) -> Option<u64> {
    (name as u64)
        .checked_add(hash as u64)?
        .checked_add(size_of::<orch_core::store::TemplateEntry>() as u64)?
        .checked_add(block(admitted))
}

/// One attachment loaded for the writer: the bytes, the one block the file was read into,
/// beside the project path, the task and name copies and the hash text it keeps.
pub(super) fn attachment_row(
    admitted: u64,
    names: usize,
    source: usize,
    hash: usize,
) -> Option<u64> {
    (names as u64)
        .checked_add(source as u64)?
        .checked_add(hash as u64)?
        .checked_add(size_of::<crate::import::ImportAttachment>() as u64)?
        .checked_add(block(admitted))
}

/// The SQLite heap cap the import runs under whatever `--memory-limit-bytes` says. The
/// real cap is private to `crate::sqlite`, which this module cannot name, so a test next
/// to the native allocation keys pins this copy to it.
pub(crate) const SQLITE_HEAP_BYTES: u64 = 128 * 1024 * 1024;

/// The most a page-sized cell can leave on the first page of a chain: the legal local
/// payload of one cell (premise iii of Theorem I′, E104 design v2 §5.1). Six overflow
/// chains each keep their first page's worth outside the accounted pinned pages.
const CHAIN_LOCAL_PAYLOAD: u128 = 65_501;
const FRESH_KEY_CHAINS: u128 = 6;
const FRESH_KEY_SLACK: u128 = FRESH_KEY_CHAINS * CHAIN_LOCAL_PAYLOAD;

/// Byte length of the `claimed_run:<kind>:<form>:<hex>` name of a Task of `task_bytes` bytes. It
/// mirrors `NativeSql::allocation_key_len`, which a test next to the key itself checks
/// against the real key, and builds nothing.
fn allocation_key_len(task_bytes: u64, kind: &str) -> u128 {
    15 + kind.len() as u128 + 2 * u128::from(task_bytes)
}

/// E104 (Theorem I′, tier T0): a lower bound on the accounted SQLite heap that the first
/// transaction of a Run whose Task has `task_bytes` UTF-8 bytes needs, when none of the
/// Task's keys exist yet. That transaction holds six key copies (two names for each of
/// the `run_no` and `attempt_no` counters, the epoch key) plus the live record, so the
/// bound is `11L + 92` less the six chains' local payload. It is `Some` only when the bound
/// exceeds the fixed heap, and then it is the figure to report. The test is made by
/// addition alone, in `u128`, so every `u64` input is total: a tiny Task cannot wrap, and a
/// huge one saturates the diagnostic at `u64::MAX`.
pub(crate) fn fresh_key_heap_refusal(task_bytes: u64) -> Option<u64> {
    let copies = 2
        * (allocation_key_len(task_bytes, "run_no")
            + allocation_key_len(task_bytes, "attempt_no")
            + u128::from(task_bytes))
        + u128::from(task_bytes);
    (copies > u128::from(SQLITE_HEAP_BYTES) + FRESH_KEY_SLACK)
        .then(|| u64::try_from(copies - FRESH_KEY_SLACK).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod fresh_key_heap_tests {
    use super::*;

    #[test]
    fn the_threshold_is_exact_on_both_sides() {
        // E104 TV-2.
        assert_eq!(fresh_key_heap_refusal(12_237_331), None);
        assert_eq!(fresh_key_heap_refusal(12_237_332), Some(134_217_738));
        // E104 TV-1: the original fixture's Task of 12,582,913 bytes.
        assert_eq!(fresh_key_heap_refusal(12_582_913), Some(138_019_129));
    }

    #[test]
    fn a_tiny_task_neither_wraps_nor_panics() {
        // E104 TV-3: the bound crosses zero at 35,719; none of these is refused.
        for bytes in [0, 1, 255, 35_719, 35_720, 65_536, 65_537] {
            assert_eq!(fresh_key_heap_refusal(bytes), None, "{bytes}");
        }
    }

    #[test]
    fn a_huge_length_saturates_the_diagnostic() {
        // E104 TV-4: no string of that length exists anywhere in this test.
        assert_eq!(fresh_key_heap_refusal(u64::MAX), Some(u64::MAX));
        assert_eq!(fresh_key_heap_refusal(u64::MAX / 2), Some(u64::MAX));
        let edge = u64::MAX / 11;
        assert!(fresh_key_heap_refusal(edge).is_some());
    }

    #[test]
    fn the_bound_never_decreases_with_the_length() {
        let mut last = 0;
        for bytes in (12_237_332..12_237_400).chain([13_000_000, 100_000_000]) {
            let now = fresh_key_heap_refusal(bytes).expect("refused above the threshold");
            assert!(now > last, "{bytes}");
            assert!(now > SQLITE_HEAP_BYTES);
            last = now;
        }
    }
}
