//! Raw LS (U+2028) and PS (U+2029) in YAML source, read exactly as orch 1.0 reads them or refused.
//!
//! libyaml, the 1.0 reader, ends a line at LF, CR, NEL, LS and PS. `saphyr-parser` ends it at LF
//! and CR only and reads LS and PS as ordinary characters. Inside a **quoted scalar** libyaml
//! therefore drops the blanks beside an LS or PS and never folds it into a space; in a
//! **block scalar** it ends the content line and starts a new one; a **plain scalar** ends at it
//! and an **implicit key** may not contain one. No rewrite of the source that is blind to those
//! contexts is exact (see [`super::line_breaks`]).
//!
//! Before these passes, E50 prepares column-zero quoted block mapping values in a
//! length-nonincreasing private view (`prepared`). Its adapter supplies libyaml values
//! and C-coordinate spans; a repaired scalar is a forced edit even without LS/PS.
//! All policy checks and output slices still read canonical C, never the private view.
//!
//! This module is the context-aware correction the owner authorised (E48):
//!
//! 1. Charged passes over the safe parser's own events (measuring first, then building;
//!    see the accounting below), only for a text that holds an LS or PS. The scalar events and their
//!    spans say where each raw LS or PS stands.
//! 2. A raw LS or PS inside a quoted or block scalar **value** is read by [`flow_scalar`] or
//!    [`block_scalar`], which follow libyaml's scanner (`yaml_parser_scan_flow_scalar` and
//!    `yaml_parser_scan_block_scalar`) over that scalar's source, and must end exactly where the
//!    safe parser ended it. The libyaml value replaces the scalar's source as a double-quoted
//!    scalar in which every LS, PS, quote, backslash and control character is an escape. If
//!    that spelling would exhaust the signed default at the final parser, a further measuring
//!    pass selects shorter single quotes for printable values with no folding characters.
//!    The pinned parser reads their LS/PS literally; the source emulation already handled
//!    surrounding whitespace. If neither spelling fits, validation finishes without building
//!    either output; the existing nonexpanding parser view survives and an event adapter reuses
//!    the same scalar emulation after policy admission. Its actual parser view and a reusable
//!    worst-case scalar workspace are reserved before guard and construction. No corrected
//!    values are retained across events except those the consumer owns and budgets separately.
//!    All three representations give the shared reader 1.0's value. Everything outside the replaced scalars
//!    is copied byte for byte.
//! 3. Anything this cannot prove is refused with the named rule [`RULE`] (`line_break`, the importer's
//!    rule): an LS or PS anywhere but in a corrected value (a plain scalar, a key, a comment, a
//!    directive, between tokens, a block scalar's header), a scalar the emulation cannot read, or one
//!    whose end differs between the parsers. So is a text the safe parser itself refuses: it holds
//!    an LS or PS that is not provably read as 1.0 reads it, whatever else is wrong with it.
//!
//! # Accounting (E26)
//!
//! Every allocation the correction makes is charged to a [`Ledger`] **before** it is made, by the
//! capacity it will have, and the sum of the terms live at that moment is checked against an
//! allowance that [`Ledger::allowance`] derives from the length of the text actually read (not from
//! the reader's ceiling). A refusal is exact and a boundary is testable. The terms, in the order
//! they are charged, with the bytes each holds and how long it lives:
//!
//! | Term | Bytes | Lives |
//! |---|---|---|
//! | [`Term::Source`] | the caller's bytes, as they arrived | the whole call |
//! | [`Term::Canonical`] | the NEL-as-LF copy: its *capacity*, which is the source's length, not the shorter text it holds | until the corrected text exists (or becomes it) |
//! | [`Term::Parser`] | [`parser_bytes`]: the safe parser's retained memory, see below | one event pass |
//! | [`Term::Frames`] | `min(depth, FRAMES_MAX)` records of [`FRAME_BYTES`], allocated once | one event pass |
//! | [`Term::Scalar`] | [`scalar_bytes`]: libyaml's value and its working strings, each allocated once at a fixed capacity from the scalar's span and its lookahead, never grown | one scalar |
//! | [`Term::Output`] | the corrected text, allocated once at its exact length, at most twice the source | until the reader consumes it |
//!
//! The correction normally makes **two** event passes (three when selecting compact spelling).
//! The first measures the corrected text (every scalar is
//! read and its rendered length summed, nothing is kept), so the second can allocate the output once,
//! at its exact length, with no growth, no edit list and no value held across scalars. Each pass
//! charges and releases its own parser, frames and scalar scratch, so they are never live together
//! with each other; the output is live with the second pass's.
//!
//! ## The scalar scratch
//!
//! A scalar's scanner reads a **window** of the source, not the rest of the document: the scalar's
//! span (the safe parser's own start and end) and [`LOOKAHEAD_CHARS`] characters past it, which is as
//! far as either scanner ever looks beyond a place it has reached (a doubled quote, a `---` marker, the
//! indentation of the next line). The scalar is charged for that window **before** its storage is made
//! and the storage is then allocated once at that size and never grows, so the charge is the
//! capacity and a growth's transient (an old and a new buffer live together) cannot occur:
//!
//! * the value, at most 3/2 of the window (the most a byte of the source stands for is the 3 of an
//!   LS or PS, which `\L` and `\P` spell in 2) in a quoted scalar and at most the window in a block
//!   scalar, which has no escapes;
//! * the blanks (a quoted scalar only) and the breaks waiting to be folded, each at most the window,
//!   since each byte of either is a byte the scanner has read;
//! * the one break that precedes them, at most [`BREAK_BYTES`].
//!
//! A scanner that would go past a capacity refuses (the value is not provable) instead of growing; the
//! bounds above are why a scalar the safe parser read never does. A scan that does not end inside the
//! window is not one both parsers end alike and is refused as such.
//!
//! ## The parser's term
//!
//! `saphyr-parser` (pinned at 0.2.2) does not bound what it holds by the source: in flow context a
//! possible simple key at the head of the token queue makes its scanner queue **every** token of the
//! flow collection until the key is resolved (`Scanner::fetch_more_tokens`; `stale_simple_keys` only
//! applies at flow level 0), and the queue is a `VecDeque` that doubles, so its old and new buffer
//! are live together while it grows. The worst documents therefore hold several hundred bytes per
//! source byte, not one. The term is [`PARSER_BYTES_PER_SOURCE_BYTE`] per source byte plus
//! [`PARSER_FIXED_BYTES`] and is derived, not guessed:
//!
//! * a queued token is 104 bytes on a 64-bit target (a 48-byte span and a 56-byte token type);
//! * the shapes that queue the most (`[a:,a:,a:,...` and `[?:,?:,...`) queue about two tokens for each
//!   source byte (the queue reaches 2^18 entries at 131,357 bytes), and the queue's growth holds its old
//!   and its new buffer at once: just past a doubling, from capacity C to 2C, 104 x 3C bytes are live.
//!   That is 3 x 104 x 2 = 624 bytes per source byte, and the parser's other per-token structures bring
//!   the worst measured peak to **665.6 bytes per source byte** (an allocator-counting program that counts a
//!   `realloc` as the old block and the new one live together, run over 17 units under 7 openers on a
//!   grid fine enough to land just past each doubling, and 400 random flow documents; it needs an
//!   allocator, so it is a private measurement and not a test: the workspace forbids `unsafe`). Counted
//!   in place, as an allocator that extends a large block does, the worst is 445. The constant is 768,
//!   15% above the larger;
//! * everything else the parser keeps measured far below that: a long scalar 1.3 per source byte,
//!   dense anchors 55 (flow) and 5.9 (block), 20,000 `%TAG` lines 0.01, and nested blocks 19.6 KB at
//!   64 levels and 155 KB at 1,000 (under the per-byte term of the source that nests them; the fixed
//!   part covers the small texts).
//!
//! The measure is of the parser on the text this module hands it, which is the same text, and the
//! same parser, that the reader's guard and decoder go on to parse; the figure is theirs to reuse.

use super::BudgetRefusal;
use super::prepared::{self, Prepared};
use saphyr_parser::{Event, ScalarStyle};
use std::borrow::Cow;

/// The rule an ordinary reader names when it cannot read a raw LS or PS as orch 1.0 reads it.
/// It is the importer's rule, with the same limit (0) and observed count (1).
pub const RULE: &str = "line_break";

/// The rule named when the correction would hold more live bytes than its allowance.
pub const MEMORY_RULE: &str = "line_break_memory";

const LS: char = '\u{2028}';
const PS: char = '\u{2029}';

/// Bytes the safe parser may retain per byte of source: the worst queue of flow tokens, measured at
/// 665.6 with its growth's old and new buffer both counted, and given 15% more. See the module docs for the derivation.
pub const PARSER_BYTES_PER_SOURCE_BYTE: usize = 768;

/// Bytes the safe parser may retain whatever the source: its block indentation, flow, state and
/// anchor-name stacks, the `%TAG` table and the allocator's own rounding.
pub const PARSER_FIXED_BYTES: usize = 64 * 1024;

/// Most collections the event pass may hold open, whatever the reader's depth limit says.
pub const FRAMES_MAX: usize = 1024;

/// Most bytes one open collection costs in [`Term::Frames`].
pub(super) const FRAME_BYTES: usize = std::mem::size_of::<Frame>();

/// Bytes the scalar scratch may hold besides what its window gives it: the one break a scanner holds
/// ([`BREAK_BYTES`]) and the one byte a half rounds up by.
pub(super) const SCALAR_FIXED_BYTES: usize = BREAK_BYTES + 1;

/// Characters of source a scalar's scanner may read past the scalar's span: the most either scanner
/// looks ahead of a place it has reached (`---` and the blank or end after it is four; a doubled quote
/// and the indentation's next character are fewer).
pub(super) const LOOKAHEAD_CHARS: usize = 4;

/// Most bytes one line break occupies in a scanner's working string (an LS or PS keeps its three; CR,
/// LF, CRLF and NEL are one LF).
pub(super) const BREAK_BYTES: usize = 3;

/// Live bytes the correction may hold, per byte of source: every term of the module docs at its
/// longest at once. Source 1, NEL copy 1, parser [`PARSER_BYTES_PER_SOURCE_BYTE`], one scalar that
/// is the whole source 4 (a quoted scalar's value 3/2, its blanks 1 and its breaks 1: 3.5, and its
/// fixed part) and the output 2 (a byte of the source is at most two escaped, and the
/// replaced region is always longer than the quoted value by its own delimiters). The multiple is
/// the sum, not slack.
pub const ALLOWANCE_PER_SOURCE_BYTE: usize = 1 + 1 + PARSER_BYTES_PER_SOURCE_BYTE + 4 + 2;

/// Live bytes the correction may hold besides that: the parser's fixed part, the frames at their
/// most and the scalar scratch's one break and its rounding.
pub const ALLOWANCE_FIXED_BYTES: usize =
    PARSER_FIXED_BYTES + FRAMES_MAX * FRAME_BYTES + SCALAR_FIXED_BYTES;

/// The safe parser's retained bytes for a text of `source_bytes`, charged before the parser is made.
pub fn parser_bytes(source_bytes: usize) -> usize {
    source_bytes
        .saturating_mul(PARSER_BYTES_PER_SOURCE_BYTE)
        .saturating_add(PARSER_FIXED_BYTES)
}

/// The most bytes the value of a quoted scalar read from a window of `window` bytes may have: 3 for
/// each 2 (`\L` is two bytes of source and an LS is three of value). Nothing else makes more.
pub(super) fn quoted_value_bytes(window: usize) -> usize {
    window.saturating_add(window.div_ceil(2))
}

/// The scalar scratch's bytes for a scalar whose scanner reads a window of `window` bytes, allocated
/// once and never grown (see the module docs): a quoted scalar's value, blanks, waiting breaks and
/// one break; a block scalar's value, waiting breaks and one break (a block scalar has no escapes and
/// keeps no blanks apart).
pub fn scalar_bytes(window: usize, quoted: bool) -> usize {
    let value = if quoted {
        quoted_value_bytes(window)
    } else {
        window
    };
    let blanks = if quoted { window } else { 0 };
    value
        .saturating_add(blanks)
        .saturating_add(window)
        .saturating_add(BREAK_BYTES)
}

/// The part of `body` a scalar's scanner may read: the scalar's span `start..end` and
/// [`LOOKAHEAD_CHARS`] characters past it (fewer at the end of the text). `None` if `start` or
/// `end` is not a character boundary of `body` or they are out of order.
pub(super) fn window(body: &str, start: usize, end: usize) -> Option<&str> {
    let ahead: usize = body
        .get(end..)?
        .chars()
        .take(LOOKAHEAD_CHARS)
        .map(char::len_utf8)
        .sum();
    body.get(start..end.checked_add(ahead)?)
        .filter(|_| start <= end)
}

fn is_separator(c: char) -> bool {
    c == LS || c == PS
}

/// A line break to libyaml: CR, LF, NEL, LS and PS.
fn is_break(c: char) -> bool {
    matches!(c, '\n' | '\r' | '\u{85}' | LS | PS)
}

fn is_blank(c: char) -> bool {
    c == ' ' || c == '\t'
}

// ---------------------------------------------------------------------------------------------
// The ledger.

/// A group of allocations that are charged and released together.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Term {
    Source,
    Canonical,
    Parser,
    Frames,
    Scalar,
    Output,
}

const TERMS: [Term; 6] = [
    Term::Source,
    Term::Canonical,
    Term::Parser,
    Term::Frames,
    Term::Scalar,
    Term::Output,
];

/// Live bytes per term, their sum and its peak, checked against an allowance.
#[derive(Debug, Clone)]
pub struct Ledger {
    limit: usize,
    live: [usize; TERMS.len()],
    peak_of: [usize; TERMS.len()],
    peak: usize,
    refused: Option<Term>,
}

impl Ledger {
    /// A ledger that refuses a charge that would take the live sum over `limit` (inclusive).
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            live: [0; TERMS.len()],
            peak_of: [0; TERMS.len()],
            peak: 0,
            refused: None,
        }
    }

    /// A ledger with the allowance for a text of `source_bytes`, which the readers' entry points
    /// make from the length of the bytes they were given, not from the ceiling they would accept.
    pub fn for_source(source_bytes: usize) -> Self {
        Self::new(Self::allowance(source_bytes))
    }

    /// What the live terms may sum to.
    pub fn limit(&self) -> usize {
        self.limit
    }

    /// The allowance for the length actually read. Correction can render up to twice that
    /// length; its final parser needs a reservation for the rendered text, after correction's
    /// parser and scalar scratch have ended. E52 permits growing the default for that second
    /// source-length parser term only within 15,610,460 bytes. Preserve larger existing defaults
    /// (and the E50.3 allowance at 20,011 bytes) without growth. Explicit ledgers are unchanged.
    pub fn allowance(source_bytes: usize) -> usize {
        let original = source_bytes
            .saturating_mul(ALLOWANCE_PER_SOURCE_BYTE)
            .saturating_add(ALLOWANCE_FIXED_BYTES);
        let corrected =
            original.saturating_add(source_bytes.saturating_mul(PARSER_BYTES_PER_SOURCE_BYTE));
        original.max(corrected.min(15_610_460))
    }

    fn slot(term: Term) -> usize {
        TERMS.iter().position(|t| *t == term).unwrap_or(0)
    }

    fn total(&self) -> Option<usize> {
        self.live.iter().try_fold(0usize, |a, b| a.checked_add(*b))
    }

    /// Hold `bytes` more under `term`.
    pub fn charge(&mut self, term: Term, bytes: usize) -> Result<(), BudgetRefusal> {
        let slot = Self::slot(term);
        let sum = self
            .total()
            .and_then(|live| live.checked_add(bytes))
            .zip(self.live[slot].checked_add(bytes));
        let Some((sum, held)) = sum.filter(|(sum, _)| *sum <= self.limit) else {
            self.refused.get_or_insert(term);
            return Err(BudgetRefusal {
                rule: MEMORY_RULE,
                limit: self.limit as u64,
                observed: self
                    .total()
                    .and_then(|live| live.checked_add(bytes))
                    .map_or(u64::MAX, |sum| sum as u64),
            });
        };
        self.live[slot] = held;
        self.peak_of[slot] = self.peak_of[slot].max(held);
        self.peak = self.peak.max(sum);
        Ok(())
    }

    /// Give back `bytes` held under `term` (never more than it holds).
    pub fn release(&mut self, term: Term, bytes: usize) {
        let slot = Self::slot(term);
        self.live[slot] = self.live[slot].saturating_sub(bytes);
    }

    /// Make `term` hold exactly `bytes`.
    pub fn hold(&mut self, term: Term, bytes: usize) -> Result<(), BudgetRefusal> {
        let held = self.live[Self::slot(term)];
        if bytes >= held {
            self.charge(term, bytes - held)
        } else {
            self.release(term, held - bytes);
            Ok(())
        }
    }

    /// What the live terms may still grow by before a charge is refused.
    pub(super) fn spare(&self) -> usize {
        self.total()
            .map_or(0, |live| self.limit.saturating_sub(live))
    }

    /// The most the live terms ever summed to.
    pub fn peak(&self) -> usize {
        self.peak
    }

    /// The most `term` ever held.
    pub fn peak_of(&self, term: Term) -> usize {
        self.peak_of[Self::slot(term)]
    }

    /// What `term` holds now.
    pub fn live_of(&self, term: Term) -> usize {
        self.live[Self::slot(term)]
    }

    /// The term whose charge was the first one refused, if any was.
    pub fn refused_at(&self) -> Option<Term> {
        self.refused
    }

    /// A preliminary walk is over: its NEL copy and parser are gone. The caller's bytes remain.
    pub fn end_walk(&mut self) {
        self.release(Term::Canonical, self.live_of(Term::Canonical));
        self.release(Term::Parser, self.live_of(Term::Parser));
        self.release(Term::Output, self.live_of(Term::Output));
        self.release(Term::Frames, self.live_of(Term::Frames));
        self.release(Term::Scalar, self.live_of(Term::Scalar));
    }
}

/// Why an ordinary reader's text could not be read: the budget-style refusal that names its rule,
/// and, if the document's own fault is the cause, that fault, whose words the reader refuses with
/// ([`super::AnchorFault`]). Reads as its [`BudgetRefusal`].
#[derive(Debug)]
pub(super) struct Refusal {
    pub(super) budget: BudgetRefusal,
    pub(super) fault: Option<super::AnchorFault>,
}

impl From<BudgetRefusal> for Refusal {
    fn from(budget: BudgetRefusal) -> Self {
        Self {
            budget,
            fault: None,
        }
    }
}

impl From<super::AnchorFault> for Refusal {
    fn from(fault: super::AnchorFault) -> Self {
        Self {
            budget: fault.refusal(),
            fault: Some(fault),
        }
    }
}

impl std::ops::Deref for Refusal {
    type Target = BudgetRefusal;

    fn deref(&self) -> &BudgetRefusal {
        &self.budget
    }
}

fn unprovable() -> BudgetRefusal {
    BudgetRefusal {
        rule: RULE,
        limit: 0,
        observed: 1,
    }
}

// ---------------------------------------------------------------------------------------------
// Entry points: the text an ordinary reader parses.

/// Charge the source and, if `text` holds a NEL, the copy that reads each as the LF libyaml reads
/// it as ([`super::canonical_line_breaks`]) before making it. The copy is allocated at the source's
/// length (the text it holds is shorter by one byte per NEL), and is charged at that capacity.
fn charged_canonical<'t>(
    source: usize,
    text: &'t str,
    ledger: &mut Ledger,
) -> Result<Cow<'t, str>, BudgetRefusal> {
    ledger.charge(Term::Source, source)?;
    if !text.contains('\u{85}') {
        return Ok(Cow::Borrowed(text));
    }
    ledger.charge(Term::Canonical, text.len())?;
    let canonical = super::canonical_line_breaks(text);
    if let Cow::Owned(copy) = &canonical {
        ledger.hold(Term::Canonical, copy.capacity())?;
    }
    Ok(canonical)
}

/// The text an ordinary reader hands its parsers for `text` (the bytes as UTF-8): each raw NEL as
/// the LF libyaml reads it as ([`super::canonical_line_breaks`]) and each raw LS or PS corrected
/// as orch 1.0 reads it, or refused with [`RULE`].
///
/// Without an E50 region, a text without LS/PS pays the existing one owned copy.
/// With a region, the private view and an owned C copy survive through construction;
/// both capacities are charged as Output. E48 normally replaces them with its corrected
/// output after the event passes. If neither output spelling fits, the validated source
/// and private view survive for event correction instead. `depth` bounds the E48 collection frames.
pub(super) fn read_text(
    text: &str,
    depth: u64,
    ledger: &mut Ledger,
) -> Result<Prepared<'static>, Refusal> {
    let entry_output = ledger.live_of(Term::Output);
    let result = read_text_inner(text, depth, ledger);
    if result.is_err() {
        // All outputs allocated by this call have been dropped on its error path.
        ledger.release(Term::Output, ledger.live_of(Term::Output) - entry_output);
    }
    result
}

fn read_text_inner(
    text: &str,
    depth: u64,
    ledger: &mut Ledger,
) -> Result<Prepared<'static>, Refusal> {
    let canonical = charged_canonical(text.len(), text, ledger)?;
    let prepared = prepared::prepare(canonical, ledger)?;
    // A text the preparation refused is the guarded parse's to refuse, with its own words.
    if prepared.text_fault().is_some() || !super::has_line_separator(prepared.canonical()) {
        return Ok(prepared.into_owned(ledger)?);
    }
    let old_output = prepared.view_capacity();
    let Some(corrected) = correct(&prepared, text.len(), depth, ledger)? else {
        return Ok(prepared.with_deferred_correction().into_owned(ledger)?);
    };
    drop(prepared);
    ledger.release(Term::Canonical, ledger.live_of(Term::Canonical));
    ledger.release(Term::Output, old_output);
    Ok(Prepared::identity(Cow::Owned(corrected)))
}

/// [`read_text`] without its E50 preparation pass, for the one reader that can refuse a
/// document on its first events ([`Prepared::prefix_events`]): the same text and the same
/// charges as `read_text` makes when there is no region and no raw LS or PS to correct.
///
/// `None` when the text holds a raw LS or PS that the correction would read, which needs the
/// prepared view. The ledger has then been charged and the caller must restore it before
/// calling [`read_text`].
pub(super) fn read_text_unprepared(
    text: &str,
    ledger: &mut Ledger,
) -> Result<Option<Prepared<'static>>, BudgetRefusal> {
    let canonical = charged_canonical(text.len(), text, ledger)?;
    let (canonical, fault, shifted) = prepared::text_prepared(canonical, ledger)?;
    if fault.is_none() && super::has_line_separator(&canonical) {
        return Ok(None);
    }
    let prepared = match fault {
        Some(reason) => Prepared::refused(canonical, reason),
        None => Prepared::identity(canonical).with_shift(shifted),
    };
    prepared.into_owned(ledger).map(Some)
}

/// A walk's view of `text` (a preliminary pass of the strict or organization reader; `source` is
/// the length of the bytes the caller handed over): the NEL-as-LF text, borrowed when it holds no
/// NEL. Charged as the source, the NEL copy and the safe parser the walk is about to make; the
/// caller ends the walk with [`Ledger::end_walk`] when it drops the text and the parser.
pub(super) fn walk_text<'t>(
    source: usize,
    text: &'t str,
    ledger: &mut Ledger,
) -> Result<Prepared<'t>, BudgetRefusal> {
    let canonical = charged_canonical(source, text, ledger)?;
    let prepared = prepared::prepare(canonical, ledger)?;
    prepared.charge_events(ledger)?;
    Ok(prepared)
}

// ---------------------------------------------------------------------------------------------
// The event passes.

/// One open collection.
#[derive(Clone, Copy)]
struct Frame {
    mapping: bool,
    children: u64,
}

/// Maps the parser's character indexes to byte offsets, moving only a little between queries.
struct Cursor<'t> {
    text: &'t str,
    byte: usize,
    chars: usize,
}

impl<'t> Cursor<'t> {
    fn new(text: &'t str) -> Self {
        Self {
            text,
            byte: 0,
            chars: 0,
        }
    }

    fn byte_of(&mut self, chars: usize) -> Option<usize> {
        while self.chars < chars {
            self.byte += self.text[self.byte..].chars().next()?.len_utf8();
            self.chars += 1;
        }
        while self.chars > chars {
            self.byte -= self.text[..self.byte].chars().next_back()?.len_utf8();
            self.chars -= 1;
        }
        Some(self.byte)
    }
}

/// `text` (at most one leading byte-order mark, NEL already read as LF, at least one LS or PS)
/// with every raw LS and PS corrected as orch 1.0 reads it, or `Err` if one cannot be proven, the
/// safe parser refuses the text, or the correction is over its allowance.
///
/// Measure the escaped spelling first. If its final-parser charge would exceed the signed
/// default, measure the compact spelling too. The final pass builds the selected spelling in
/// a string allocated once at that exact length. All passes use the same charged workspace.
/// None selects event correction on the retained nonexpanding view when neither text fits;
/// both measuring passes must have validated the entire source before that choice.
fn correct(
    text: &Prepared<'_>,
    source_bytes: usize,
    depth: u64,
    ledger: &mut Ledger,
) -> Result<Option<String>, Refusal> {
    let mut spelling = Spelling::Escaped;
    let mut measured = pass(text, 0, depth, ledger, None, spelling)?;
    // Keep the established spelling and exact-budget diagnostics whenever its final
    // parser fits the signed default. This decision uses the source-derived default,
    // never the caller's selected limit or the ledger's remaining capacity.
    let final_charge = source_bytes
        .saturating_add(measured)
        .saturating_add(parser_bytes(measured));
    if final_charge > Ledger::allowance(source_bytes) {
        spelling = Spelling::Compact;
        measured = pass(text, 0, depth, ledger, None, spelling)?;
        if source_bytes
            .saturating_add(measured)
            .saturating_add(parser_bytes(measured))
            > Ledger::allowance(source_bytes)
        {
            // Neither spelling fits. Both measuring passes have already validated
            // the complete source. Keep the nonexpanding parser view and emulate
            // its admitted scalar events instead of retaining an expanding output.
            return Ok(None);
        }
    }
    ledger.charge(Term::Output, measured)?;
    let mut out = String::with_capacity(measured);
    // Reconcile this allocation, preserving every other live Output (in particular
    // Prepared's private view). charge checks both the term and aggregate sums.
    ledger.charge(Term::Output, out.capacity() - measured)?;
    let built = pass(text, 0, depth, ledger, Some(&mut out), spelling)?;
    // The passes read the same text with the same parser: they cannot differ, and a text that
    // does not come out as measured is not one this module proved.
    if built != measured || out.len() != measured || out.capacity() != measured {
        return Err(unprovable().into());
    }
    Ok(Some(out))
}

/// One event pass over `body`: the length of the corrected text (the byte-order mark `bom_len`
/// included), and, if `sink` is given, the corrected text pushed to it, which must have the capacity
/// for it already.
fn pass(
    prepared: &Prepared<'_>,
    bom_len: usize,
    depth: u64,
    ledger: &mut Ledger,
    mut sink: Option<&mut String>,
    spelling: Spelling,
) -> Result<usize, Refusal> {
    let body = prepared.canonical();
    let total = body.chars().filter(|c| is_separator(*c)).count();
    let frame_cap = usize::try_from(depth).map_or(FRAMES_MAX, |d| d.min(FRAMES_MAX));
    prepared.charge_events(ledger)?;
    let reserved_scalar = ledger.live_of(Term::Scalar);
    ledger.charge(Term::Frames, frame_cap * FRAME_BYTES)?;
    let mut frames: Vec<Frame> = Vec::with_capacity(frame_cap);
    let mut length = bom_len;
    let mut copied = 0usize;
    let mut handled = 0usize;
    let mut cursor = Cursor::new(body);
    // Where the last event that has source of its own (a scalar, an alias, the end of a collection)
    // ended: what a block scalar's header line holds before it, such as a key, ends here.
    let mut floor = 0usize;

    for event in prepared.checked_events() {
        // A policy fault that names itself is the refusal this text would meet without a raw LS
        // or PS: its own rule and words, not `line_break`. Any other error is a break libyaml
        // reads and the safe parser does not, or a fault this module cannot prove.
        let (event, span, repaired) = event.map_err(|error| match error {
            super::EventError::Policy(fault) if fault.is_reported_under_line_separators() => {
                Refusal::from(fault)
            }
            _ => Refusal::from(unprovable()),
        })?;
        match event {
            Event::DocumentStart(_) => frames.clear(),
            Event::MappingStart(..) | Event::SequenceStart(..) => {
                note_child(&mut frames);
                if frames.len() >= frame_cap {
                    return Err(BudgetRefusal {
                        rule: "depth",
                        limit: frame_cap as u64,
                        observed: frames.len() as u64 + 1,
                    }
                    .into());
                }
                frames.push(Frame {
                    mapping: matches!(event, Event::MappingStart(..)),
                    children: 0,
                });
            }
            Event::MappingEnd | Event::SequenceEnd => {
                frames.pop();
                floor = floor.max(cursor.byte_of(span.end.index()).ok_or_else(unprovable)?);
            }
            Event::Alias(_) => {
                note_child(&mut frames);
                floor = floor.max(cursor.byte_of(span.end.index()).ok_or_else(unprovable)?);
            }
            Event::Scalar(value, style, _, _) => {
                drop(value);
                let key = note_child(&mut frames);
                let (from, to) = (span.start.index(), span.end.index());
                if to <= from {
                    continue;
                }
                let (Some(start), Some(end)) = (cursor.byte_of(from), cursor.byte_of(to)) else {
                    return Err(unprovable().into());
                };
                // A block scalar's span starts at its content, so the key (and any text that
                // is not in a span) before its header is what the previous event ended with.
                let before = floor;
                floor = floor.max(end);
                let inside = body[start..end]
                    .chars()
                    .filter(|c| is_separator(*c))
                    .count();
                if inside == 0 && !repaired {
                    continue;
                }
                // An implicit key may not span a line to libyaml, and an LS or PS is one. A plain
                // scalar ends at it (see below). Neither has a value this module can prove.
                if key {
                    return Err(unprovable().into());
                }
                // A quoted scalar starts in column 0 only as a bare document or a key; keep
                // the proof to values that sit right of their collection.
                if span.start.col() == 0 {
                    return Err(unprovable().into());
                }
                let edit = match style {
                    ScalarStyle::SingleQuoted | ScalarStyle::DoubleQuoted => {
                        quoted_edit(body, start, end, style == ScalarStyle::SingleQuoted, ledger)?
                    }
                    ScalarStyle::Literal | ScalarStyle::Folded => block_edit(
                        body,
                        start,
                        end,
                        span.start.col(),
                        style == ScalarStyle::Literal,
                        before,
                        ledger,
                    )?,
                    ScalarStyle::Plain => return Err(unprovable().into()),
                };
                let Edit {
                    from,
                    to,
                    value,
                    handled: seps,
                    line_end,
                } = edit;
                // libyaml's reader refuses a character that is not printable anywhere in the
                // source. Replacing a region must not hide one that the guarded parse would see.
                if from < copied || !body[from..to].chars().all(super::source_printable) {
                    return Err(unprovable().into());
                }
                let single = spelling.single_len(&value);
                let rendered = single.unwrap_or_else(|| rendered_len(&value));
                length += from - copied + rendered + usize::from(line_end);
                if let Some(out) = sink.as_deref_mut() {
                    let before = out.len();
                    if before + (from - copied) + rendered + usize::from(line_end) > out.capacity()
                    {
                        return Err(unprovable().into());
                    }
                    out.push_str(&body[copied..from]);
                    if single.is_some() {
                        push_single_quoted(out, &value);
                    } else {
                        push_double_quoted(out, &value);
                    }
                    if line_end {
                        out.push('\n');
                    }
                }
                copied = to;
                handled += seps;
                ledger.hold(Term::Scalar, reserved_scalar)?;
            }
            _ => {}
        }
    }
    if handled != total {
        // An LS or PS outside every corrected value: a comment, a directive, a key, a header.
        return Err(unprovable().into());
    }
    length += body.len() - copied;
    if let Some(out) = sink {
        if out.len() + (body.len() - copied) > out.capacity() {
            return Err(unprovable().into());
        }
        out.push_str(&body[copied..]);
    }
    ledger.release(Term::Parser, ledger.live_of(Term::Parser));
    ledger.release(Term::Frames, ledger.live_of(Term::Frames));
    ledger.release(Term::Scalar, ledger.live_of(Term::Scalar));
    Ok(length)
}

/// Replay the already validated correction without an expanding parser spelling.
/// Policy and E50 projection run in `events` before this adapter sees an event.
/// No value or edit survives a yield except the scalar supplied to the consumer.
pub(super) fn correct_events<'t>(
    body: &'t str,
    enabled: bool,
    mut events: impl Iterator<Item = Result<(Event<'t>, saphyr_parser::Span, bool), super::EventError>>,
) -> impl Iterator<Item = Result<(Event<'t>, saphyr_parser::Span, bool), super::EventError>> {
    let mut cursor = Cursor::new(body);
    let mut floor = 0;
    let mut done = false;
    std::iter::from_fn(move || {
        if done {
            return None;
        }
        let item = events.next()?;
        if !enabled {
            return Some(item);
        }
        let result = item.and_then(|(mut event, span, repaired)| {
            let before = floor;
            if matches!(
                event,
                Event::Scalar(..) | Event::Alias(_) | Event::MappingEnd | Event::SequenceEnd
            ) {
                let end = cursor.byte_of(span.end.index()).ok_or_else(|| {
                    saphyr_parser::ScanError::new_str(span.start, "invalid corrected scalar span")
                })?;
                floor = floor.max(end);
            }
            if let Event::Scalar(value, style, _, _) = &mut event {
                let start = cursor.byte_of(span.start.index()).ok_or_else(|| {
                    saphyr_parser::ScanError::new_str(span.start, "invalid corrected scalar span")
                })?;
                let end = cursor.byte_of(span.end.index()).ok_or_else(|| {
                    saphyr_parser::ScanError::new_str(span.start, "invalid corrected scalar span")
                })?;
                if end > start && (repaired || body[start..end].chars().any(is_separator)) {
                    // E50 may have supplied an owned emulated value. Release it
                    // before using the same precharged scalar workspace again.
                    *value = Cow::Borrowed("");
                    let edit = match style {
                        ScalarStyle::SingleQuoted | ScalarStyle::DoubleQuoted => {
                            quoted_edit_reserved(
                                body,
                                start,
                                end,
                                *style == ScalarStyle::SingleQuoted,
                            )
                        }
                        ScalarStyle::Literal | ScalarStyle::Folded => block_edit_reserved(
                            body,
                            start,
                            end,
                            span.start.col(),
                            *style == ScalarStyle::Literal,
                            before,
                        ),
                        ScalarStyle::Plain => Err(unprovable()),
                    }
                    .map_err(|_| {
                        saphyr_parser::ScanError::new_str(
                            span.start,
                            "invalid corrected scalar span",
                        )
                    })?;
                    // The arena may retain this value across later events. Discard
                    // window-sized spare capacity before handing it off. Scanner
                    // scratch is gone; old+new shrink buffers fit the held scalar
                    // reservation even alongside earlier exact-sized values.
                    *value = Cow::Owned(edit.value.into_boxed_str().into_string());
                }
            }
            Ok((event, span, repaired))
        });
        done = result.is_err();
        Some(result)
    })
}

/// Count `event` as a child of the collection it stands in, and say whether it is a mapping key.
fn note_child(frames: &mut [Frame]) -> bool {
    match frames.last_mut() {
        Some(frame) => {
            let key = frame.mapping && frame.children % 2 == 0;
            frame.children += 1;
            key
        }
        None => false,
    }
}

/// A span of the source and what replaces it.
pub(super) struct Edit {
    pub(super) from: usize,
    pub(super) to: usize,
    value: String,
    /// LS and PS characters the replaced source held that the safe parser's span covers.
    pub(super) handled: usize,
    /// The replacement ends the line the replaced source ended (a block scalar's break).
    line_end: bool,
}

pub(super) fn quoted_edit(
    body: &str,
    start: usize,
    end: usize,
    single: bool,
    ledger: &mut Ledger,
) -> Result<Edit, BudgetRefusal> {
    // Charged for the window before the scanner allocates for it; the scanner reads nothing past it.
    let window = window(body, start, end).ok_or_else(unprovable)?;
    ledger.hold(
        Term::Scalar,
        ledger
            .live_of(Term::Scalar)
            .max(scalar_bytes(window.len(), true)),
    )?;
    quoted_edit_reserved(body, start, end, single)
}

// The caller reserved scalar_bytes for this window before opening the event stream.
fn quoted_edit_reserved(
    body: &str,
    start: usize,
    end: usize,
    single: bool,
) -> Result<Edit, BudgetRefusal> {
    let window = window(body, start, end).ok_or_else(unprovable)?;
    let scanned = flow_scalar(window, single).ok_or_else(unprovable)?;
    // The closing quote must lie inside what the safe parser took as the scalar: what follows it
    // in the span is trailing blanks and a comment, which an LS or PS may not touch.
    let after = body[start + scanned.len..].get(..end.saturating_sub(start + scanned.len));
    if start + scanned.len > end
        || after.is_none_or(|rest| {
            let rest = rest.trim_start_matches(is_blank);
            !(rest.is_empty() || rest.starts_with('#'))
        })
    {
        return Err(unprovable());
    }
    let handled = body[start..start + scanned.len]
        .chars()
        .filter(|c| is_separator(*c))
        .count();
    Ok(Edit {
        from: start,
        to: start + scanned.len,
        value: scanned.value,
        handled,
        line_end: false,
    })
}

pub(super) fn block_edit(
    body: &str,
    start: usize,
    end: usize,
    column: usize,
    literal: bool,
    floor: usize,
    ledger: &mut Ledger,
) -> Result<Edit, BudgetRefusal> {
    let header = block_header(body, start, literal, floor).ok_or_else(unprovable)?;
    let window = window(body, header, end).ok_or_else(unprovable)?;
    ledger.hold(Term::Scalar, scalar_bytes(window.len(), false))?;
    block_edit_reserved(body, start, end, column, literal, floor)
}

fn block_edit_reserved(
    body: &str,
    start: usize,
    end: usize,
    column: usize,
    literal: bool,
    floor: usize,
) -> Result<Edit, BudgetRefusal> {
    let header = block_header(body, start, literal, floor).ok_or_else(unprovable)?;
    let window = window(body, header, end).ok_or_else(unprovable)?;
    let scanned = block_scalar(window, literal, column).ok_or_else(unprovable)?;
    // Both parsers must resume at the same place, or one of them reads the rest as another
    // token: the text after the scalar is then a different document to each.
    if header + scanned.resume != end {
        return Err(unprovable());
    }
    let handled = body[start..end]
        .chars()
        .filter(|c| is_separator(*c))
        .count();
    Ok(Edit {
        from: header,
        to: header + scanned.end_mark,
        value: scanned.value,
        handled,
        line_end: true,
    })
}

/// The byte offset of the `|` or `>` that opens the block scalar whose content starts at `start`,
/// or `None` if the source does not show it unambiguously.
///
/// The safe parser's span for a block scalar starts at its content, not its header. The header
/// is on the last line before the content that holds anything but blanks. On that line it is the
/// first `|` or `>` that stands at the start of a token (after a blank, or at the start of the
/// line), is followed by nothing but a header's indicators, blanks and a comment, and lies at or
/// after `floor`, where the previous event's source ended (a key's text is that event's, and a
/// `|` in it is not an indicator). What stands between `floor` (or the start of the line) and it
/// must be the tokens that may lead a block scalar: `-`, `?`, `:`, `---`, an anchor or a tag.
/// Anything else (a comment, text that is neither) means the choice is not proved.
pub(super) fn block_header(body: &str, start: usize, literal: bool, floor: usize) -> Option<usize> {
    let want = if literal { '|' } else { '>' };
    let bytes = body.as_bytes();
    // The line that holds the content's first character; the header is on an earlier one.
    let mut line_start = body[..start].rfind(['\n', '\r']).map_or(0, |at| at + 1);
    while line_start > 0 {
        let mut end = line_start - 1;
        if bytes[end] == b'\n' && end > 0 && bytes[end - 1] == b'\r' {
            end -= 1;
        }
        let begin = body[..end].rfind(['\n', '\r']).map_or(0, |at| at + 1);
        let line = &body[begin..end];
        if line.chars().all(is_blank) {
            line_start = begin;
            continue;
        }
        let from = floor.saturating_sub(begin).min(line.len());
        let mut before = None;
        let at = line.char_indices().find(|&(at, c)| {
            let token_start = before.is_none_or(is_blank);
            before = Some(c);
            at >= from && c == want && token_start && header_tail(&line[at + c.len_utf8()..])
        })?;
        return leads_a_block_scalar(&line[from..at.0]).then_some(begin + at.0);
    }
    None
}

/// Whether `gap`, the text of a header line before its `|` or `>` and after the key it follows,
/// holds only what may lead a block scalar: blanks and the tokens `-`, `?`, `:`, `---`, an anchor
/// and a tag. A comment, or any other word, would put the indicator in text that is not a header.
fn leads_a_block_scalar(gap: &str) -> bool {
    gap.split(is_blank).all(|token| {
        matches!(token, "" | "-" | "?" | ":" | "---")
            || token
                .strip_prefix(['&', '!'])
                .is_some_and(|name| !name.is_empty())
    })
}

/// Whether `rest` is what may follow `|` or `>` on its line: a chomping and an indentation
/// indicator in either order, blanks, and a comment.
fn header_tail(rest: &str) -> bool {
    let mut chomp = false;
    let mut digit = false;
    let mut after = rest.len();
    for (at, c) in rest.char_indices() {
        match c {
            '+' | '-' if !chomp => chomp = true,
            '1'..='9' if !digit => digit = true,
            _ => {
                after = at;
                break;
            }
        }
    }
    let rest = rest[after..].trim_start_matches(is_blank);
    rest.is_empty() || rest.starts_with('#')
}

// ---------------------------------------------------------------------------------------------
// libyaml's scanner, for one scalar.

/// A quoted scalar libyaml read.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Flow {
    pub value: String,
    /// Bytes from the opening quote to just past the closing quote.
    pub len: usize,
    /// What the three working strings ended up holding, by capacity.
    pub scratch: usize,
}

/// A source with libyaml's position: the byte offset, and whether the column is 0.
struct Scan<'t> {
    src: &'t str,
    at: usize,
    column_zero: bool,
}

impl<'t> Scan<'t> {
    fn new(src: &'t str) -> Self {
        Self {
            src,
            at: 0,
            column_zero: false,
        }
    }

    fn peek(&self) -> Option<char> {
        self.src[self.at..].chars().next()
    }

    fn peek_at(&self, n: usize) -> Option<char> {
        self.src[self.at..].chars().nth(n)
    }

    fn skip(&mut self) -> Option<char> {
        let c = self.peek()?;
        self.at += c.len_utf8();
        self.column_zero = false;
        Some(c)
    }

    /// `SKIP_LINE`: one break, dropped; the character `READ_LINE` would append for it: CR, LF, CRLF
    /// and NEL as LF, LS and PS as themselves.
    fn skip_line(&mut self) -> Option<char> {
        let c = self.peek()?;
        let appended = match c {
            '\r' => {
                self.at += 1;
                if self.peek() == Some('\n') {
                    self.at += 1;
                }
                '\n'
            }
            '\n' | '\u{85}' => {
                self.at += c.len_utf8();
                '\n'
            }
            LS | PS => {
                self.at += c.len_utf8();
                c
            }
            _ => return None,
        };
        self.column_zero = true;
        Some(appended)
    }

    /// `READ_LINE`: one break, as libyaml appends it.
    fn read_line(&mut self, into: &mut Fixed) -> Option<()> {
        let appended = self.skip_line()?;
        into.put_char(appended)
    }

    fn is_blank_or_z(&self, n: usize) -> bool {
        self.peek_at(n).is_none_or(|c| is_blank(c) || is_break(c))
    }

    fn document_indicator(&self) -> bool {
        self.column_zero
            && (self.src[self.at..].starts_with("---") || self.src[self.at..].starts_with("..."))
            && self.is_blank_or_z(3)
    }
}

/// A string allocated once at a capacity it never goes past: a push that would is refused, not grown
/// into, so what was charged for it is all it ever holds and no old and new buffer are live together.
pub(super) struct Fixed {
    pub(super) text: String,
    cap: usize,
}

impl Fixed {
    pub(super) fn new(cap: usize) -> Self {
        Self {
            text: String::with_capacity(cap),
            cap,
        }
    }

    pub(super) fn put(&mut self, s: &str) -> Option<()> {
        (self.text.len() + s.len() <= self.cap).then(|| self.text.push_str(s))
    }

    pub(super) fn put_char(&mut self, c: char) -> Option<()> {
        (self.text.len() + c.len_utf8() <= self.cap).then(|| self.text.push(c))
    }

    fn clear(&mut self) {
        self.text.clear();
    }

    fn is_empty(&self) -> bool {
        self.text.is_empty()
    }

    fn starts_with_lf(&self) -> bool {
        self.text.starts_with('\n')
    }
}

/// libyaml's reading of the quoted scalar that starts at `window[0]`, or `None` where libyaml refuses
/// it, `window` holds a character its reader refuses, or the scalar does not close inside `window`.
/// `window` is what the caller charged ([`window`]); everything the scanner holds is allocated once
/// at a capacity set by its length ([`scalar_bytes`]).
pub(super) fn flow_scalar(window: &str, single: bool) -> Option<Flow> {
    let quote = if single { '\'' } else { '"' };
    let mut scan = Scan::new(window);
    scan.skip()?;
    let w = window.len();
    let mut string = Fixed::new(quoted_value_bytes(w));
    let mut leading_break = Fixed::new(BREAK_BYTES);
    let mut trailing_breaks = Fixed::new(w);
    let mut whitespaces = Fixed::new(w);
    loop {
        if scan.document_indicator() || scan.peek().is_none() {
            return None;
        }
        let mut leading_blanks = false;
        while let Some(c) = scan.peek().filter(|c| !is_blank(*c) && !is_break(*c)) {
            if single && c == '\'' && scan.peek_at(1) == Some('\'') {
                string.put_char('\'')?;
                scan.skip();
                scan.skip();
            } else if c == quote {
                break;
            } else if !single && c == '\\' && scan.peek_at(1).is_some_and(is_break) {
                scan.skip();
                scan.skip_line()?;
                leading_blanks = true;
                break;
            } else if !single && c == '\\' {
                escape(&mut scan, &mut string)?;
            } else {
                string.put_char(c)?;
                scan.skip();
            }
        }
        if scan.peek() == Some(quote) {
            break;
        }
        while let Some(c) = scan.peek().filter(|c| is_blank(*c) || is_break(*c)) {
            if is_blank(c) {
                if !leading_blanks {
                    whitespaces.put_char(c)?;
                }
                scan.skip();
            } else if !leading_blanks {
                whitespaces.clear();
                scan.read_line(&mut leading_break)?;
                leading_blanks = true;
            } else {
                scan.read_line(&mut trailing_breaks)?;
            }
        }
        if leading_blanks {
            if leading_break.starts_with_lf() {
                if trailing_breaks.is_empty() {
                    string.put_char(' ')?;
                } else {
                    string.put(&trailing_breaks.text)?;
                    trailing_breaks.clear();
                }
                leading_break.clear();
            } else {
                string.put(&leading_break.text)?;
                string.put(&trailing_breaks.text)?;
                leading_break.clear();
                trailing_breaks.clear();
            }
        } else {
            string.put(&whitespaces.text)?;
            whitespaces.clear();
        }
    }
    scan.skip();
    Some(Flow {
        scratch: leading_break.text.capacity()
            + trailing_breaks.text.capacity()
            + whitespaces.text.capacity(),
        value: string.text,
        len: scan.at,
    })
}

/// One escape sequence of a double-quoted scalar, at the backslash.
fn escape(scan: &mut Scan<'_>, string: &mut Fixed) -> Option<()> {
    let named = match scan.peek_at(1)? {
        '0' => Some('\0'),
        'a' => Some('\u{7}'),
        'b' => Some('\u{8}'),
        't' | '\t' => Some('\t'),
        'n' => Some('\n'),
        'v' => Some('\u{b}'),
        'f' => Some('\u{c}'),
        'r' => Some('\r'),
        'e' => Some('\u{1b}'),
        ' ' => Some(' '),
        '"' => Some('"'),
        '/' => Some('/'),
        '\\' => Some('\\'),
        'N' => Some('\u{85}'),
        '_' => Some('\u{a0}'),
        'L' => Some(LS),
        'P' => Some(PS),
        'x' | 'u' | 'U' => None,
        _ => return None,
    };
    if let Some(c) = named {
        scan.skip();
        scan.skip();
        return string.put_char(c);
    }
    let digits = match scan.peek_at(1)? {
        'x' => 2,
        'u' => 4,
        _ => 8,
    };
    scan.skip();
    scan.skip();
    let mut value = 0u32;
    for _ in 0..digits {
        let digit = scan.peek()?.to_digit(16)?;
        value = value.checked_mul(16)?.checked_add(digit)?;
        scan.skip();
    }
    // Surrogates and out-of-range values are refused; so is nothing else.
    string.put_char(char::from_u32(value)?)
}

/// A block scalar libyaml read.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Block {
    pub value: String,
    /// Bytes from the indicator to the end of the last line break libyaml took into the scalar.
    pub end_mark: usize,
    /// Bytes from the indicator to where libyaml scans on: the indentation of the next line that
    /// it has already passed.
    pub resume: usize,
    /// What the two working strings ended up holding, by capacity.
    pub scratch: usize,
}

/// libyaml's reading of the block scalar whose indicator is `window[0]`, given the column `indent`
/// at which the safe parser found the content (the lower bound for an unindicated scalar, and the
/// indentation of an indicated one). `None` where libyaml refuses it or `window` ends first. `window`
/// is what the caller charged ([`window`]); everything the scanner holds is allocated once at a
/// capacity set by its length ([`scalar_bytes`]).
pub(super) fn block_scalar(window: &str, literal: bool, indent: usize) -> Option<Block> {
    let mut scan = Scan::new(window);
    let w = window.len();
    let mut string = Fixed::new(w);
    let mut leading_break = Fixed::new(BREAK_BYTES);
    let mut trailing_breaks = Fixed::new(w);
    let mut chomping = 0i8;
    let mut explicit = false;
    let mut leading_blank = false;
    scan.skip()?;
    match scan.peek() {
        Some(c @ ('+' | '-')) => {
            chomping = if c == '+' { 1 } else { -1 };
            scan.skip();
            if let Some(d @ '0'..='9') = scan.peek() {
                if d == '0' {
                    return None;
                }
                explicit = true;
                scan.skip();
            }
        }
        Some(d @ '0'..='9') => {
            if d == '0' {
                return None;
            }
            explicit = true;
            scan.skip();
            if let Some(c @ ('+' | '-')) = scan.peek() {
                chomping = if c == '+' { 1 } else { -1 };
                scan.skip();
            }
        }
        _ => {}
    }
    while scan.peek().is_some_and(is_blank) {
        scan.skip();
    }
    if scan.peek() == Some('#') {
        while scan.peek().is_some_and(|c| !is_break(c)) {
            scan.skip();
        }
    }
    if scan.peek().is_some_and(|c| !is_break(c)) {
        return None;
    }
    if scan.peek().is_some() {
        scan.skip_line()?;
    }
    // The safe parser's indentation (an indicated scalar's, or at least the unindicated one's) stands
    // in for libyaml's `parser->indent`; see the module docs for why that is exact.
    let mut indent_now = if explicit { indent } else { 0 };
    let mut end_mark = scan.at;
    let mut column = 0usize;
    block_breaks(
        &mut scan,
        &mut indent_now,
        indent.max(1),
        &mut trailing_breaks,
        &mut end_mark,
        &mut column,
    )?;
    while column == indent_now && scan.peek().is_some() {
        let trailing_blank = scan.peek().is_some_and(is_blank);
        if !literal && leading_break.starts_with_lf() && !leading_blank && !trailing_blank {
            if trailing_breaks.is_empty() {
                string.put_char(' ')?;
            }
            leading_break.clear();
        } else {
            string.put(&leading_break.text)?;
            leading_break.clear();
        }
        string.put(&trailing_breaks.text)?;
        trailing_breaks.clear();
        leading_blank = trailing_blank;
        while let Some(c) = scan.peek().filter(|c| !is_break(*c)) {
            string.put_char(c)?;
            scan.skip();
        }
        if scan.peek().is_some() {
            scan.read_line(&mut leading_break)?;
        }
        block_breaks(
            &mut scan,
            &mut indent_now,
            indent.max(1),
            &mut trailing_breaks,
            &mut end_mark,
            &mut column,
        )?;
    }
    if chomping != -1 {
        string.put(&leading_break.text)?;
    }
    if chomping == 1 {
        string.put(&trailing_breaks.text)?;
    }
    Some(Block {
        scratch: leading_break.text.capacity() + trailing_breaks.text.capacity(),
        value: string.text,
        end_mark,
        resume: scan.at,
    })
}

/// `yaml_parser_scan_block_scalar_breaks`: the indentation and empty lines before a content line.
fn block_breaks(
    scan: &mut Scan<'_>,
    indent: &mut usize,
    lower: usize,
    breaks: &mut Fixed,
    end_mark: &mut usize,
    column: &mut usize,
) -> Option<()> {
    let mut max_indent = 0usize;
    *end_mark = scan.at;
    *column = 0;
    loop {
        while (*indent == 0 || *column < *indent) && scan.peek() == Some(' ') {
            scan.skip();
            *column += 1;
        }
        max_indent = max_indent.max(*column);
        if (*indent == 0 || *column < *indent) && scan.peek() == Some('\t') {
            return None;
        }
        if !scan.peek().is_some_and(is_break) {
            break;
        }
        scan.read_line(breaks)?;
        *column = 0;
        *end_mark = scan.at;
    }
    if *indent == 0 {
        *indent = max_indent.max(lower);
    }
    Some(())
}

// ---------------------------------------------------------------------------------------------
// Rendering a value as source the safe parser reads back to the same value.

/// The source that spells one character of a value inside double quotes: at most six bytes, held
/// inline, so rendering allocates nothing beyond the output it is writing to.
struct Escape {
    bytes: [u8; 6],
    len: usize,
}

impl Escape {
    fn named(spelling: &str) -> Self {
        let mut bytes = [0u8; 6];
        bytes[..spelling.len()].copy_from_slice(spelling.as_bytes());
        Self {
            bytes,
            len: spelling.len(),
        }
    }

    /// `\x` and two hex digits, or `\u` and four.
    fn hex(introducer: u8, value: u32, digits: usize) -> Self {
        let mut bytes = [0u8; 6];
        bytes[0] = b'\\';
        bytes[1] = introducer;
        for (i, slot) in bytes[2..2 + digits].iter_mut().enumerate() {
            let nibble = (value >> (4 * (digits - 1 - i))) & 0xf;
            *slot = b"0123456789ABCDEF"[nibble as usize];
        }
        Self {
            bytes,
            len: 2 + digits,
        }
    }

    fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..self.len]).unwrap_or_default()
    }
}

fn escape_of(c: char) -> Option<Escape> {
    Some(match c {
        '"' => Escape::named("\\\""),
        '\\' => Escape::named("\\\\"),
        '\n' => Escape::named("\\n"),
        '\r' => Escape::named("\\r"),
        '\t' => Escape::named("\\t"),
        LS => Escape::named("\\L"),
        PS => Escape::named("\\P"),
        '\u{85}' => Escape::named("\\N"),
        c if c < ' ' || ('\u{7f}'..='\u{9f}').contains(&c) => Escape::hex(b'x', c as u32, 2),
        '\u{feff}' | '\u{fffe}' | '\u{ffff}' => Escape::hex(b'u', c as u32, 4),
        _ => return None,
    })
}

/// The compact spelling is private to the safe parser. Its single-quote scanner
/// treats LS/PS as literal characters; libyaml would fold the surrounding blanks
/// again, so this spelling must never be sent back through the source correction.
#[derive(Clone, Copy)]
enum Spelling {
    Escaped,
    Compact,
}

impl Spelling {
    fn single_len(self, value: &str) -> Option<usize> {
        if matches!(self, Self::Escaped) {
            return None;
        }
        let mut length = 2usize;
        for c in value.chars() {
            // No folding, escape interpretation, byte-order mark or reader-invalid
            // character can be hidden by selecting the literal representation.
            if c < ' '
                || ('\u{7f}'..='\u{9f}').contains(&c)
                || matches!(c, '\u{feff}' | '\u{fffe}' | '\u{ffff}')
            {
                return None;
            }
            length += c.len_utf8() + usize::from(c == '\'');
        }
        (length < rendered_len(value)).then_some(length)
    }
}

fn push_single_quoted(out: &mut String, value: &str) {
    out.push('\'');
    for c in value.chars() {
        out.push(c);
        if c == '\'' {
            out.push('\'');
        }
    }
    out.push('\'');
}

fn rendered_len(value: &str) -> usize {
    2 + value
        .chars()
        .map(|c| escape_of(c).map_or(c.len_utf8(), |e| e.len))
        .sum::<usize>()
}

fn push_double_quoted(out: &mut String, value: &str) {
    out.push('"');
    for c in value.chars() {
        match escape_of(c) {
            Some(e) => out.push_str(e.as_str()),
            None => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn compact_ineligible_values_keep_ordinary_admission() {
        let path = std::path::Path::new("doc.yml");
        for tail in ["\tend", "\n\n  end", "\u{feff}end"] {
            let body = format!("k: '{}{tail}\u{2028}b'\n", "\"".repeat(30_000));
            let legacy: serde_yaml_ng::Value = serde_yaml_ng::from_str(&body).unwrap();
            let mut measured = Ledger::new(usize::MAX);
            let value = super::super::parse_yaml_bytes_scratch(
                path,
                body.as_bytes(),
                &super::super::YamlLimits::SHARED,
                &mut measured,
            )
            .await
            .unwrap();
            assert_eq!(value, legacy);
            assert!(measured.peak() <= Ledger::allowance(body.len()), "{tail:?}");
            for (limit, accepted) in [
                (Ledger::allowance(body.len()), true),
                (measured.peak(), true),
                (measured.peak() - 1, false),
            ] {
                let mut ledger = Ledger::new(limit);
                let result = super::super::parse_yaml_bytes_scratch(
                    path,
                    body.as_bytes(),
                    &super::super::YamlLimits::SHARED,
                    &mut ledger,
                )
                .await;
                assert_eq!(result.is_ok(), accepted, "{tail:?} {result:?}");
                if let Ok(again) = result {
                    assert_eq!(again, legacy);
                } else {
                    assert_eq!(ledger.refused_at(), Some(Term::Scalar));
                }
                assert_eq!(ledger.live_of(Term::Output), 0);
            }
            let mut ledger = Ledger::for_source(body.len());
            let prepared = read_text(&body, 128, &mut ledger).unwrap();
            assert!(prepared.parser_text().len() <= body.len());
            prepared.charge_events(&mut ledger).unwrap();
            assert_eq!(
                ledger.live_of(Term::Parser),
                parser_bytes(prepared.parser_text().len())
            );
        }
    }

    #[test]
    fn deferred_correction_hands_off_exact_capacity_values() {
        let body = format!("k: '{}\tend\u{2028}b'\n", "\"".repeat(30_000));
        let mut ledger = Ledger::for_source(body.len());
        let prepared = read_text(&body, 128, &mut ledger).unwrap();
        prepared.charge_events(&mut ledger).unwrap();
        let mut large = 0;
        for item in prepared.checked_events() {
            if let Event::Scalar(Cow::Owned(value), _, _, _) = item.unwrap().0
                && value.len() > 30_000
            {
                assert_eq!(value.capacity(), value.len());
                large += 1;
            }
        }
        assert_eq!(large, 1);
    }

    #[tokio::test]
    async fn compact_ineligible_source_keeps_shared_and_strict_ceilings() {
        let path = std::path::Path::new("doc.yml");
        for len in [600_012, super::super::MAX_YAML_READ_SIZE] {
            let empty = "k: '\tx\u{2028}b'\n";
            let body = format!("k: '{}\tx\u{2028}b'\n", "\"".repeat(len - empty.len()));
            assert_eq!(body.len(), len);
            let expected: serde_yaml_ng::Value = serde_yaml_ng::from_str(&body).unwrap();
            let value = super::super::parse_yaml_bytes(path, body.as_bytes())
                .await
                .unwrap();
            assert_eq!(value, expected);
            let strict = super::super::parse_definition_yaml_bytes(path, body.as_bytes())
                .await
                .unwrap();
            assert_eq!(strict, serde_json::to_value(&expected).unwrap());
        }
    }

    #[tokio::test]
    async fn deferred_correction_preserves_block_flow_and_projected_values() {
        let quotes = "\"".repeat(30_000);
        let large = format!("'{quotes}\tmid\u{2028}end'");
        let escaped = r#""\0\a\b\t\n\v\f\r\e\x7f\x80\N\uFEFF\uFFFE\uFFFF\L""#;
        let cases = [
            format!("k: [{large}, {escaped}]\n"),
            format!("outer:\n  k: '{quotes}\n\u{2028}\n    end\t'\n"),
            format!("outer:\n  k: |+\n    {quotes}\tmid\u{2028}    end\n\n"),
            format!("outer:\n  k: >-\n    {quotes}\tmid\u{2029}    end\n    next\n"),
            format!("\u{feff}k: {large}\n"),
            format!("k: '{quotes}\t\u{85}\n  end\tmid\u{2028}'\n"),
            format!("k: &v {large}\na: *v\n"),
        ];
        for (case, body) in cases.into_iter().enumerate() {
            let expected: serde_yaml_ng::Value =
                serde_yaml_ng::from_str(&body).unwrap_or_else(|e| panic!("case {case}: {e}"));
            let mut ledger = Ledger::for_source(body.len());
            let prepared = read_text(&body, 128, &mut ledger).unwrap();
            assert!(prepared.parser_text().len() <= body.len());
            prepared.charge_events(&mut ledger).unwrap();
            assert_eq!(
                ledger.live_of(Term::Parser),
                parser_bytes(prepared.parser_text().len())
            );
            assert_eq!(
                ledger.live_of(Term::Scalar),
                scalar_bytes(prepared.canonical().len(), true)
            );
            let value = super::super::parse_yaml_bytes_with(
                std::path::Path::new("doc.yml"),
                body.as_bytes(),
                &super::super::YamlLimits::SHARED,
            )
            .await
            .unwrap();
            assert_eq!(value, expected);
        }
    }

    #[test]
    fn deferred_correction_stops_at_the_admitted_policy_error() {
        let mut polls = 0;
        let events = std::iter::from_fn(|| {
            polls += 1;
            assert_eq!(polls, 1);
            Some(Err(super::super::EventError::Policy(
                super::super::AnchorFault::Syntax("policy before scalar correction"),
            )))
        });
        let mut corrected = correct_events("k: 'a\u{2028}b'", true, events);
        assert!(matches!(
            corrected.next(),
            Some(Err(super::super::EventError::Policy(_)))
        ));
        assert!(corrected.next().is_none());
        assert!(corrected.next().is_none());
    }

    #[test]
    fn a_large_expanding_scalar_has_a_nonexpanding_final_parser_view() {
        let body = format!("k: '{}\u{2028}b'\n", "\"".repeat(30_000));
        let mut ledger = Ledger::for_source(body.len());
        let prepared = read_text(&body, 128, &mut ledger).unwrap();
        assert!(prepared.parser_text().len() <= body.len());
        prepared.charge_events(&mut ledger).unwrap();
        assert_eq!(
            ledger.live_of(Term::Parser),
            parser_bytes(prepared.parser_text().len())
        );
    }

    #[test]
    fn compact_spelling_is_literal_under_the_pinned_parser() {
        // Spaces next to LS/PS must survive: these values have already been emulated.
        // Syntax, apostrophes and backslashes must remain content of one scalar.
        for tail in [
            " \u{2028}  \u{2029} ",
            "'\"\\[]{}:#&*!<>|%@`---...",
            "café日\u{a0}\u{2028}e\u{301}",
        ] {
            let value = format!("{}{tail}", "\"".repeat(100));
            let measured = Spelling::Compact.single_len(&value).unwrap();
            let mut rendered = String::with_capacity(measured);
            push_single_quoted(&mut rendered, &value);
            assert_eq!(rendered.len(), measured);
            let scalars = saphyr_parser::Parser::new_from_str(&rendered)
                .map(|event| event.unwrap().0)
                .filter_map(|event| match event {
                    Event::Scalar(value, _, _, _) => Some(value.into_owned()),
                    _ => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(scalars, [value]);
        }
        // Those characters would fold, be canonicalized, or violate source policy.
        for c in (0u8..=0x9f)
            .map(char::from)
            .chain(['\u{feff}', '\u{fffe}', '\u{ffff}'])
        {
            if c < ' '
                || ('\u{7f}'..='\u{9f}').contains(&c)
                || matches!(c, '\u{feff}' | '\u{fffe}' | '\u{ffff}')
            {
                let value = format!("{}{c}", "\"".repeat(100));
                assert_eq!(Spelling::Compact.single_len(&value), None, "{c:?}");
            }
        }
    }

    #[tokio::test]
    async fn compact_selection_preserves_values_and_explicit_exact_budgets() {
        let path = std::path::Path::new("doc.yml");
        // Many individually small scalars must select the compact spelling as a whole
        // document too; the decision is independent of scalar and explicit ledger size.
        let scalar = format!("{}''\\ : [a] \u{2028}  tail", "\"".repeat(300));
        let body = (0..100)
            .map(|n| format!("k{n}: '{scalar}'\n"))
            .collect::<String>();
        let mut measured = Ledger::new(usize::MAX);
        let value = super::super::parse_yaml_bytes_scratch(
            path,
            body.as_bytes(),
            &super::super::YamlLimits::SHARED,
            &mut measured,
        )
        .await
        .unwrap();
        let legacy: serde_yaml_ng::Value = serde_yaml_ng::from_str(&body).unwrap();
        assert_eq!(value, legacy);
        let peak = measured.peak();
        for (limit, accepted) in [(peak, true), (peak - 1, false)] {
            let mut ledger = Ledger::new(limit);
            let result = super::super::parse_yaml_bytes_scratch(
                path,
                body.as_bytes(),
                &super::super::YamlLimits::SHARED,
                &mut ledger,
            )
            .await;
            assert_eq!(result.is_ok(), accepted);
            if let Ok(again) = result {
                assert_eq!(again, value);
                assert_eq!(ledger.peak(), peak);
            } else {
                assert_eq!(ledger.refused_at(), Some(Term::Scalar));
            }
            assert_eq!(ledger.live_of(Term::Output), 0);
        }
    }

    #[test]
    fn both_correction_passes_admit_directives_before_later_events() {
        let body = "%TAG !e! tag:example.com,2000:\n---\nk: 'a\u{2028}b'\n";
        // Invoke measuring and building passes independently, without a long prefix or any tag uses.
        for building in [false, true] {
            let mut ledger = Ledger::for_source(body.len());
            let mut output = String::with_capacity(128);
            let prepared = Prepared::identity(Cow::Borrowed(body));
            let result = pass(
                &prepared,
                0,
                64,
                &mut ledger,
                building.then_some(&mut output),
                Spelling::Escaped,
            );
            assert_eq!(result.unwrap_err().rule, "directive");
            assert!(output.is_empty());
        }
    }
}

#[cfg(test)]
mod output_custody_tests {
    use super::*;

    #[test]
    fn e51_correction_preserves_simultaneous_view_and_sibling_output() {
        // The signed E48 own_line_col0 shape needs both elision and LS correction.
        let text = "k: 'a\n\u{2028}\n  b'\n";
        let mut ledger = Ledger::for_source(text.len());
        ledger.charge(Term::Output, 37).unwrap();
        let prepared = prepared::prepare(Cow::Borrowed(text), &mut ledger).unwrap();
        let view = prepared.parser_text().len();
        assert_ne!(view, text.len());
        assert_eq!(ledger.live_of(Term::Output), 37 + view);
        let out = correct(&prepared, text.len(), 64, &mut ledger)
            .unwrap()
            .unwrap();
        assert_eq!(ledger.live_of(Term::Output), 37 + view + out.capacity());
        assert_eq!(ledger.peak_of(Term::Output), 37 + view + out.capacity());
        drop(out);
    }

    #[test]
    fn e51_read_releases_only_its_dropped_view() {
        let text = "k: 'a\n\u{2028}\n  b'\n";
        let mut ledger = Ledger::for_source(text.len());
        ledger.charge(Term::Output, 37).unwrap();
        let out = read_text(text, 64, &mut ledger).unwrap();
        assert_eq!(ledger.live_of(Term::Output), 37 + out.capacity());
        assert!(ledger.peak_of(Term::Output) > ledger.live_of(Term::Output));
    }

    #[test]
    fn e51_refusal_releases_output_allocations_but_preserves_siblings() {
        let text = "k: 'a\n\u{2028}\n  b'\n";
        let mut full = Ledger::for_source(text.len());
        full.charge(Term::Output, 37).unwrap();
        read_text(text, 64, &mut full).unwrap();
        let mut ledger = Ledger::new(full.peak() - 1);
        ledger.charge(Term::Output, 37).unwrap();
        assert_eq!(
            read_text(text, 64, &mut ledger).unwrap_err().rule,
            MEMORY_RULE
        );
        assert_eq!(ledger.live_of(Term::Output), 37);
    }
}
