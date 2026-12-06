//! E50 block-value elision. Compatibility with the 1.0 quoted-scalar reader rules out
//! a text-only rewrite: preserving several folded breaks can require a longer spelling.
//! The pinned parser judges the bounded view; policy and emulation always read C.
use super::line_separators::{self as separators, Ledger, Term};
use super::{AnchorFault, AnchorNames, BudgetRefusal};
use saphyr_parser::{Event, Marker, Parser, ScalarStyle, ScanError, Span};
use std::borrow::Cow;

#[cfg(test)]
thread_local! { static VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
#[cfg(test)]
pub(super) fn visits(reset: bool) -> usize {
    VISITS.with(|n| if reset { n.replace(0) } else { n.get() })
}

#[cfg(test)]
thread_local! { static SCALAR_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
#[cfg(test)]
pub(super) fn scalar_reads(reset: bool) -> usize {
    SCALAR_READS.with(|n| if reset { n.replace(0) } else { n.get() })
}

#[cfg(test)]
thread_local! { static PULLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
/// Events requested from the parser by [`Prepared::prefix_events`] on this thread.
#[cfg(test)]
pub(super) fn pulls(reset: bool) -> usize {
    PULLS.with(|n| if reset { n.replace(0) } else { n.get() })
}

/// A reader keeps parser diagnostics and policy refusals distinct when mapping errors.
#[derive(Debug)]
pub enum EventError {
    Parser(ScanError),
    Policy(AnchorFault),
}
impl std::fmt::Display for EventError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Parser(error) => error.fmt(f),
            Self::Policy(fault) => fault.fmt(f),
        }
    }
}
impl std::error::Error for EventError {}
impl From<ScanError> for EventError {
    fn from(error: ScanError) -> Self {
        Self::Parser(error)
    }
}

/// Canonical policy text and a private, length-nonincreasing parser view.
/// Events, spans and diagnostics are in canonical (BOM-stripped, NEL-as-LF) coordinates.
#[derive(Debug)]
pub struct Prepared<'t> {
    canonical: Cow<'t, str>,
    view: Option<String>,
    regions: usize,
    scratch: usize,
    /// Full correction already validated this source; replay scalar emulation after policy.
    deferred_correction: bool,
    /// Why [`super::prepare_text`] refused the text, if it did. A refused text is never parsed.
    fault: Option<&'static str>,
    /// The canonical text begins with the one space that stands for a leading byte-order mark's
    /// column, so its first line's block collection is one column in where the source's is not.
    shifted: bool,
}

impl<'t> Prepared<'t> {
    pub(super) fn identity(canonical: Cow<'t, str>) -> Self {
        Self {
            canonical,
            view: None,
            regions: 0,
            scratch: 0,
            deferred_correction: false,
            fault: None,
            shifted: false,
        }
    }

    pub(super) fn with_shift(mut self, shifted: bool) -> Self {
        self.shifted = shifted;
        self
    }

    /// `text` as [`super::prepare_text`] leaves it, with no E50 view and no ledger: for the
    /// tests that read raw source.
    #[cfg(test)]
    pub(super) fn ready(text: &'t str) -> Self {
        match super::prepare_text(text) {
            Ok(prepared) => Self::identity(prepared),
            Err(reason) => Self::refused(Cow::Borrowed(text), reason),
        }
    }

    pub(super) fn refused(canonical: Cow<'t, str>, reason: &'static str) -> Self {
        Self {
            fault: Some(reason),
            ..Self::identity(canonical)
        }
    }

    /// The reason [`super::prepare_text`] refused the text. Readers report it as they report
    /// any refusal of the text before its events; the events refuse it too.
    pub fn text_fault(&self) -> Option<&'static str> {
        self.fault
    }

    #[cfg(test)]
    pub(super) fn capacity(&self) -> usize {
        match &self.canonical {
            Cow::Owned(s) => s.capacity(),
            Cow::Borrowed(_) => 0,
        }
    }

    #[cfg(test)]
    pub(super) fn owns_canonical(&self) -> bool {
        matches!(self.canonical, Cow::Owned(_))
    }

    pub fn canonical(&self) -> &str {
        &self.canonical
    }

    #[cfg(test)]
    pub(super) fn has_repairs(&self) -> bool {
        self.regions != 0
    }

    pub(super) fn view_capacity(&self) -> usize {
        self.view.as_ref().map_or(0, String::capacity)
    }

    pub(super) fn parser_text(&self) -> &str {
        self.view.as_deref().unwrap_or(&self.canonical)
    }

    pub(super) fn into_owned(
        self,
        ledger: &mut Ledger,
    ) -> Result<Prepared<'static>, BudgetRefusal> {
        let canonical = match self.canonical {
            Cow::Owned(s) => {
                ledger.release(Term::Canonical, s.capacity());
                ledger.charge(Term::Output, s.capacity())?;
                s
            }
            Cow::Borrowed(s) => {
                ledger.charge(Term::Output, s.len())?;
                s.to_owned()
            }
        };
        Ok(Prepared {
            canonical: Cow::Owned(canonical),
            view: self.view,
            regions: self.regions,
            scratch: self.scratch,
            deferred_correction: self.deferred_correction,
            fault: self.fault,
            shifted: self.shifted,
        })
    }

    pub(super) fn with_deferred_correction(mut self) -> Self {
        self.deferred_correction = true;
        self
    }

    /// Reserve before making a parser or emulating any scalar. A single reserved scalar
    /// workspace is reused across the pass; consumers must drop a yielded value before
    /// doing a separate emulation. Retained decoded values belong to construction's ledger.
    pub(super) fn charge_events(&self, ledger: &mut Ledger) -> Result<(), BudgetRefusal> {
        ledger.hold(
            Term::Parser,
            separators::parser_bytes(self.parser_text().len()),
        )?;
        if self.deferred_correction {
            // Each replay drops the dependency's scalar before emulating it. The
            // window lies inside canonical. Exact-sized values handed off from
            // earlier, disjoint spans plus this scan/shrink fit the worst full-
            // canonical scratch bound; reserve it before opening the stream.
            ledger.hold(
                Term::Scalar,
                separators::scalar_bytes(self.canonical.len(), true),
            )?;
        }
        if self.regions != 0 {
            ledger.hold(Term::Frames, separators::FRAMES_MAX.div_ceil(4))?;
            ledger.hold(Term::Scalar, self.scratch.max(ledger.live_of(Term::Scalar)))?;
        }
        Ok(())
    }

    /// Admit every event with AnchorNames before repairing its value or yielding it.
    /// Each item includes whether a private placeholder supplied this scalar's value.
    /// Neither the private view nor its coordinates leave this adapter. Policy refusal
    /// ends the stream without requesting a subsequent dependency event.
    pub fn checked_events(
        &self,
    ) -> impl Iterator<Item = Result<(Event<'_>, Span, bool), EventError>> {
        separators::correct_events(
            self.canonical(),
            self.deferred_correction,
            self.event_stream(true),
        )
    }

    /// Projection-only events, retaining the original parser diagnostic interface.
    /// Readers must use checked_events(), whose policy precedes repair decoding.
    pub fn events(&self) -> impl Iterator<Item = Result<(Event<'_>, Span, bool), ScanError>> {
        separators::correct_events(
            self.canonical(),
            self.deferred_correction,
            self.event_stream(false),
        )
        .map(|item| {
            item.map_err(|error| match error {
                EventError::Parser(error) => error,
                EventError::Policy(_) => unreachable!("no policy in projection-only tests"),
            })
        })
    }

    fn event_stream(
        &self,
        policy: bool,
    ) -> Events<'_, impl Iterator<Item = Result<(Event<'_>, Span), ScanError>>> {
        let mut locator = Locator::new(self.canonical(), self.shifted);
        let next = if self.regions == 0 {
            None
        } else {
            locator.next()
        };
        Events {
            prepared: self,
            names: policy.then(|| AnchorNames::new(self.canonical())),
            parser: Parser::new_from_str(self.parser_text()),
            locator,
            next,
            projection: Projection::default(),
            roles: [0; separators::FRAMES_MAX.div_ceil(4)],
            depth: 0,
            flow_base: None,
            seen: 0,
            last: 0,
            done: false,
        }
    }
}

/// Why [`Prepared::prefix_events`] cannot answer for the document.
pub(super) enum Stop {
    /// An E50 region may start at or before this point, so the parser's reading of the
    /// unprepared text cannot be trusted from here: only a full preparation can say.
    Prepare,
    Fault(EventError),
}

impl Prepared<'_> {
    /// The events [`Prepared::checked_events`] would give an unprepared text, for a reader
    /// that can refuse a document on its first events and so need not prepare the rest.
    ///
    /// The parser reads the canonical text itself and the Locator follows it, one event
    /// behind, never past the start of the event it has just seen. The text before the first
    /// region is the same in the parser's view and in C, so every event and error that
    /// starts before it is the one the prepared adapter gives, in C's coordinates. At the
    /// first event or error that starts at or after a region (and at the stream's end,
    /// which proves there was none) the stream stops with [`Stop::Prepare`] instead of
    /// answering. Policy runs on each event before it is yielded, as in the adapter.
    /// Nothing past the last event requested has been lexed beyond its own token.
    ///
    /// The text must be unprepared: no region has been measured and no view built.
    pub(super) fn prefix_events(&self) -> impl Iterator<Item = Result<Event<'_>, Stop>> {
        debug_assert!(self.view.is_none() && self.regions == 0);
        Prefix {
            parser: Parser::new_from_str(self.canonical()),
            names: AnchorNames::new(self.canonical()),
            locator: Locator::new(self.canonical(), self.shifted),
            done: false,
        }
    }
}

struct Prefix<'t, I> {
    parser: I,
    names: AnchorNames<'t>,
    locator: Locator<'t>,
    done: bool,
}

impl<'t, I: Iterator<Item = Result<(Event<'t>, Span), ScanError>>> Prefix<'t, I> {
    /// Whether a region starts at or before `at`, lexing no further than that.
    fn region_by(&mut self, at: usize) -> bool {
        matches!(self.locator.lex(at), Scan::Region(_))
    }
}

impl<'t, I: Iterator<Item = Result<(Event<'t>, Span), ScanError>>> Iterator for Prefix<'t, I> {
    type Item = Result<Event<'t>, Stop>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let item = self.parser.next()?;
        #[cfg(test)]
        PULLS.with(|n| n.set(n.get() + 1));
        let (event, span) = match item {
            Ok(item) => item,
            Err(error) => {
                self.done = true;
                return Some(Err(if self.region_by(error.marker().index()) {
                    Stop::Prepare
                } else {
                    Stop::Fault(EventError::Parser(error))
                }));
            }
        };
        // The end of the stream is the one event that vouches for the rest of the text.
        let at = if matches!(event, Event::StreamEnd) {
            usize::MAX
        } else {
            span.start.index()
        };
        if self.region_by(at) {
            self.done = true;
            return Some(Err(Stop::Prepare));
        }
        if let Err(fault) = self.names.observe(&event, span) {
            self.done = true;
            return Some(Err(Stop::Fault(EventError::Policy(fault))));
        }
        Some(Ok(event))
    }
}

impl AsRef<str> for Prepared<'_> {
    fn as_ref(&self) -> &str {
        self.canonical()
    }
}

/// A position in C. CRLF advances one line and two character indexes, as at the pin.
#[derive(Clone, Copy, Debug, Default)]
struct Position {
    byte: usize,
    chars: usize,
    line: usize,
    col: usize,
    cr: bool,
}
impl Position {
    fn marker(self) -> Marker {
        Marker::new(self.chars, self.line + 1, self.col)
    }
    fn step(&mut self, c: char) {
        #[cfg(test)]
        VISITS.with(|n| n.set(n.get() + 1));
        self.byte += c.len_utf8();
        self.chars += 1;
        match c {
            '\r' => {
                self.line += 1;
                self.col = 0;
            }
            '\n' => {
                if !self.cr {
                    self.line += 1;
                }
                self.col = 0;
            }
            _ => self.col += 1,
        }
        self.cr = c == '\r';
    }
}

#[derive(Clone, Copy, Debug)]
struct Region {
    start: Position,
    end: Position,
    single: bool,
    /// The last column at which a continuation line's first character is repaired away: 0, as
    /// the parser needs for a key at column 0, or the key's column where the shift put it one
    /// column in and libyaml did not.
    edge: usize,
}

fn blank(c: char) -> bool {
    matches!(c, ' ' | '\t')
}
fn br(c: char) -> bool {
    matches!(c, '\r' | '\n')
}
fn boundary(c: Option<char>) -> bool {
    c.is_none_or(|c| blank(c) || br(c))
}

/// A monotone lexical cursor. Quoted and block payloads, comments, properties, directives
/// and plain continuations are consumed as units. No scan starts again at an ancestor.
/// The event adapter independently certifies the mapping-value role and flow exclusion.
struct Locator<'t> {
    text: &'t str,
    pos: Position,
    flow: usize,
    value: bool,
    node: bool,
    indent: usize,
    line_start: bool,
    key_col: Option<usize>,
    /// The text begins with the space that stands for a leading mark ([`Prepared::shifted`]).
    shifted: bool,
    /// The column up to which a quoted value's continuation line is repaired: 0, or the first
    /// line's key column in a shifted text.
    edge: usize,
}
impl<'t> Locator<'t> {
    fn new(text: &'t str, shifted: bool) -> Self {
        Self {
            text,
            pos: Position::default(),
            flow: 0,
            value: false,
            node: true,
            indent: 0,
            line_start: true,
            key_col: None,
            shifted,
            edge: 0,
        }
    }
    fn rest(&self) -> &'t str {
        &self.text[self.pos.byte..]
    }
    fn peek(&self) -> Option<char> {
        self.rest().chars().next()
    }
    fn bump(&mut self) -> Option<char> {
        let c = self.peek()?;
        self.pos.step(c);
        Some(c)
    }
    fn line(&mut self) {
        while self.peek().is_some_and(|c| !br(c)) {
            self.bump();
        }
    }
    fn property(&mut self) {
        let tag = self.bump() == Some('!');
        if tag && self.peek() == Some('<') {
            while let Some(c) = self.bump() {
                if c == '>' || br(c) {
                    break;
                }
            }
        } else {
            while self
                .peek()
                .is_some_and(|c| !blank(c) && !br(c) && !super::is_flow_indicator(c))
            {
                self.bump();
            }
        }
    }
    fn quoted(&mut self, single: bool, edge: usize) -> Option<(Position, bool, bool)> {
        self.bump();
        let mut zero = false;
        let mut valid = true;
        let mut legacy_zero = false;
        // Whether only spaces stand between the start of this line and `c`, on a line that
        // continues the scalar. A tab is not one: a line that begins with a tab is read as it is.
        let mut lead = false;
        loop {
            let c = self.peek()?;
            if !blank(c) && !br(c) && (self.pos.col == 0 || (lead && self.pos.col <= edge)) {
                zero = true;
            }
            lead = br(c) || (lead && c == ' ');
            if legacy_zero
                && (self.rest().starts_with("---") || self.rest().starts_with("..."))
                && boundary(self.rest().chars().nth(3))
            {
                valid = false;
            }

            valid &= super::source_printable(c);
            if c == if single { '\'' } else { '"' } {
                self.bump();
                if single && self.peek() == Some('\'') {
                    self.bump();
                    legacy_zero = false;
                    continue;
                }
                return Some((self.pos, zero, valid));
            }
            if !single && c == '\\' {
                self.bump();
                let escaped = self.bump()?;
                legacy_zero = br(escaped);
                lead = br(escaped);
                if matches!(escaped, '\u{2028}' | '\u{2029}') {
                    valid = false;
                }
                if matches!(escaped, 'x' | 'u' | 'U') {
                    let mut code = 0u32;
                    for _ in 0..match escaped {
                        'x' => 2,
                        'u' => 4,
                        _ => 8,
                    } {
                        let Some(digit) = self.peek().and_then(|c| c.to_digit(16)) else {
                            valid = false;
                            break;
                        };
                        self.bump();
                        code = code.saturating_mul(16).saturating_add(digit);
                    }
                    valid &= char::from_u32(code).is_some();
                } else if !matches!(
                    escaped,
                    '0' | 'a'
                        | 'b'
                        | 't'
                        | '\t'
                        | 'n'
                        | 'v'
                        | 'f'
                        | 'r'
                        | 'e'
                        | ' '
                        | '"'
                        | '/'
                        | '\\'
                        | 'N'
                        | '_'
                        | 'L'
                        | 'P'
                        | '\r'
                        | '\n'
                ) {
                    valid = false;
                }
            } else {
                self.bump();
                legacy_zero = br(c) || matches!(c, '\u{2028}' | '\u{2029}');
            }
        }
    }
    fn block(&mut self) {
        let base = self.indent;
        self.bump();
        let explicit = self
            .rest()
            .chars()
            .take(2)
            .find_map(|c| c.to_digit(10))
            .map(|d| base + d as usize);
        self.line();
        let mut floor = explicit;
        while self.peek().is_some() {
            self.bump();
            if self.pos.cr && self.peek() == Some('\n') {
                self.bump();
            }
            let begin = self.pos;
            while self.peek() == Some(' ') {
                self.bump();
            }
            if self.peek().is_none_or(br) {
                continue;
            }
            let col = self.pos.col;
            let required = *floor.get_or_insert(col.max(base + 1));
            if col < required {
                self.pos = begin;
                self.line_start = true;
                return;
            }
            self.line();
        }
    }
    fn plain(&mut self) {
        let base = self.indent;
        loop {
            let Some(c) = self.peek() else {
                return;
            };
            if (c == ':' && boundary(self.rest().chars().nth(1)))
                || (self.flow > 0 && super::is_flow_indicator(c))
            {
                return;
            }
            if c == '#' && self.pos.byte > 0 && self.text[..self.pos.byte].ends_with([' ', '\t']) {
                return;
            }
            if br(c) {
                self.bump();
                if self.pos.cr && self.peek() == Some('\n') {
                    self.bump();
                }
                let begin = self.pos;
                while self.peek() == Some(' ') {
                    self.bump();
                }
                if self.peek().is_none_or(br) {
                    continue;
                }
                if self.peek() == Some('#') {
                    self.line();
                    continue;
                }
                if self.flow == 0 && self.pos.col <= base {
                    self.pos = begin;
                    self.line_start = true;
                    return;
                }
            } else {
                self.bump();
            }
        }
    }
}
/// Where a bounded [`Locator::lex`] stopped.
enum Scan {
    Region(Region),
    /// The next token would start after the limit; the cursor is between tokens.
    Paused,
    End,
}

impl Locator<'_> {
    /// Lex until a region is found, the text ends, or the next token would start after
    /// character `limit`. Tokens are never split, so a region that starts at or before
    /// `limit` is returned whole and the cursor always rests between tokens: `lex` calls
    /// with growing limits visit exactly the characters one unbounded pass visits.
    fn lex(&mut self, limit: usize) -> Scan {
        while let Some(c) = self.peek() {
            if self.pos.chars > limit {
                return Scan::Paused;
            }
            if self.line_start {
                while self.peek() == Some(' ') {
                    self.bump();
                }
                self.indent = self.pos.col;
                self.line_start = false;
                self.node = true;
                self.key_col = None;
                continue;
            }
            match c {
                ' ' | '\t' => {
                    self.bump();
                }
                '\r' | '\n' => {
                    self.bump();
                    self.line_start = true;
                }
                '#' => self.line(),
                '%' if self.pos.col == 0 => self.line(),
                '&' | '!' if self.node => self.property(),
                '\'' | '"' if self.node => {
                    if !self.value && self.flow == 0 {
                        self.key_col = Some(self.pos.col);
                    }
                    let start = self.pos;
                    let single = c == '\'';
                    let eligible = self.value && self.flow == 0 && start.col >= 1;
                    let edge = self.edge;
                    let scanned = self.quoted(single, edge);
                    self.node = false;
                    self.value = false;
                    let Some((end, zero, valid)) = scanned else {
                        return Scan::End;
                    };
                    let colon = self.rest().trim_start_matches(blank).starts_with(':');
                    if eligible && zero && valid && !colon {
                        return Scan::Region(Region {
                            start,
                            end,
                            single,
                            edge,
                        });
                    }
                }
                '[' | '{' => {
                    if self.node && !self.value && self.flow == 0 {
                        self.key_col = Some(self.pos.col);
                    }
                    self.bump();
                    self.flow += 1;
                    self.node = true;
                    self.value = false;
                }
                ']' | '}' => {
                    self.bump();
                    self.flow = self.flow.saturating_sub(1);
                    self.node = false;
                    self.value = false;
                }
                ',' if self.flow > 0 => {
                    self.bump();
                    self.node = true;
                    self.value = false;
                }
                ':' if self.flow > 0 || boundary(self.rest().chars().nth(1)) => {
                    if self.flow == 0 {
                        self.indent = self.key_col.take().unwrap_or(self.indent);
                        // A shifted first line puts its key one column in where the source's is
                        // not: the parser then refuses a continuation line at that column that
                        // libyaml reads, as it refuses one at column 0 under a key at column 0.
                        self.edge = if self.shifted && self.pos.line == 0 {
                            self.indent
                        } else {
                            0
                        };
                    }
                    self.bump();
                    self.node = true;
                    self.value = true;
                }
                '-' | '?' if self.node && boundary(self.rest().chars().nth(1)) => {
                    self.indent = self.pos.col;
                    self.bump();
                    self.node = true;
                    self.value = false;
                }
                '|' | '>' if self.node => {
                    self.block();
                    self.node = true;
                    self.value = false;
                }
                _ => {
                    if self.node && !self.value && self.flow == 0 {
                        self.key_col = Some(self.pos.col);
                    }
                    self.node = false;
                    self.value = false;
                    let before = self.pos.byte;
                    self.plain();
                    if before == self.pos.byte {
                        self.bump();
                    }
                }
            }
        }
        Scan::End
    }
}
impl Iterator for Locator<'_> {
    type Item = Region;
    fn next(&mut self) -> Option<Region> {
        match self.lex(usize::MAX) {
            Scan::Region(region) => Some(region),
            Scan::Paused | Scan::End => None,
        }
    }
}

/// Emit D1's subsequence, with the C position at each emitted character. Only line
/// breaks, indentation and one stand-in per kept line survive. Segments are disjoint.
fn render(text: &str, r: Region, mut put: impl FnMut(char, Position)) -> Position {
    let quote = if r.single { '\'' } else { '"' };
    put(quote, r.start);
    let mut at = r.start;
    at.step(quote);
    let mut closed = false;
    while at.byte < r.end.byte {
        // Skip the content of this physical line, then take its break.
        while at.byte < r.end.byte
            && !br(text[at.byte..]
                .chars()
                .next()
                .expect("inside a delimited scalar"))
        {
            at.step(
                text[at.byte..]
                    .chars()
                    .next()
                    .expect("inside a delimited scalar"),
            );
        }
        if at.byte == r.end.byte {
            break;
        }
        let break_at = at;
        let first = text[at.byte..]
            .chars()
            .next()
            .expect("inside a delimited scalar");
        at.step(first);
        if first == '\r' && text[at.byte..].starts_with('\n') {
            at.step('\n');
        }
        let mut tab = false;
        while at.byte < r.end.byte && text[at.byte..].chars().next().is_some_and(blank) {
            let c = text[at.byte..]
                .chars()
                .next()
                .expect("inside a delimited scalar");
            tab |= c == '\t';
            at.step(c);
        }
        let first_content = at;
        let mut end = at;
        while end.byte < r.end.byte
            && !br(text[end.byte..]
                .chars()
                .next()
                .expect("inside a delimited scalar"))
        {
            end.step(
                text[end.byte..]
                    .chars()
                    .next()
                    .expect("inside a delimited scalar"),
            );
        }
        let is_close_line = end.byte == r.end.byte;
        let has_content = first_content.byte < end.byte;
        if (has_content && first_content.col > r.edge) || (!has_content && tab) {
            let mut p = break_at;
            while p.byte < first_content.byte {
                let c = text[p.byte..]
                    .chars()
                    .next()
                    .expect("inside a delimited scalar");
                put(c, p);
                p.step(c);
            }
            if has_content {
                let close_only = first_content.chars + 1 == r.end.chars;
                if !close_only {
                    put('x', first_content);
                }
                if is_close_line {
                    let mut q = r.end;
                    q.byte -= 1;
                    q.chars -= 1;
                    q.col -= 1;
                    put(quote, q);
                    closed = true;
                }
            }
        }
        // Keep the next loop at the end of this line so no content is scanned twice.
        at = end;
    }
    if !closed {
        let mut q = r.end;
        q.byte -= 1;
        q.chars -= 1;
        q.col -= 1;
        put(quote, q);
    }
    r.end
}

/// The text as libyaml reads its first line ([`super::prepare_text`]): the leading mark's column
/// and a glued version comment are repaired once, here, so that the policy lexer, the parser and
/// every slice read one text. A copy is charged as the canonical copy and replaces the NEL copy,
/// if there was one. The reason is set when [`super::prepare_text`] refused the text, which is
/// then left as it was.
pub(super) fn text_prepared<'t>(
    canonical: Cow<'t, str>,
    ledger: &mut Ledger,
) -> Result<(Cow<'t, str>, Option<&'static str>, bool), BudgetRefusal> {
    let held = match &canonical {
        Cow::Owned(copy) => copy.capacity(),
        Cow::Borrowed(_) => 0,
    };
    // The most the copy can be before it is made: a leading mark is replaced by one space, and a
    // copy for version comments is true to the byte after it is made.
    let bound = if canonical.starts_with('\u{feff}') {
        canonical.len().saturating_sub(2)
    } else if canonical.contains("%YAML") {
        canonical.len()
    } else {
        0
    };
    ledger.charge(Term::Canonical, bound)?;
    let marked = canonical.starts_with('\u{feff}');
    Ok(match super::prepare_text(&canonical) {
        Err(reason) => {
            ledger.release(Term::Canonical, bound);
            (canonical, Some(reason), false)
        }
        Ok(Cow::Borrowed(kept)) => {
            // Borrowed is the text itself, or what follows a leading mark that a first-line
            // `%TAG` leaves unshifted: no copy is made, and the mark is not kept.
            let skip = canonical.len() - kept.len();
            ledger.release(Term::Canonical, bound);
            let text = match canonical {
                text if skip == 0 => text,
                Cow::Borrowed(text) => Cow::Borrowed(&text[skip..]),
                Cow::Owned(mut text) => {
                    text.drain(..skip);
                    Cow::Owned(text)
                }
            };
            (text, None, false)
        }
        Ok(Cow::Owned(copy)) => {
            ledger.hold(Term::Canonical, held + copy.capacity())?;
            ledger.release(Term::Canonical, held);
            // A copy of a text with a leading mark is the one that puts a space in its place.
            (Cow::Owned(copy), None, marked)
        }
    })
}

/// Measure and fill run identical lexical transitions. No edit or projection vector is retained.
pub(super) fn prepare<'t>(
    canonical: Cow<'t, str>,
    ledger: &mut Ledger,
) -> Result<Prepared<'t>, BudgetRefusal> {
    let (canonical, fault, shifted) = text_prepared(canonical, ledger)?;
    if let Some(reason) = fault {
        return Ok(Prepared::refused(canonical, reason));
    }
    let mut length = canonical.len();
    let mut regions = 0;
    let mut scratch = 0;
    for r in Locator::new(&canonical, shifted) {
        let window =
            separators::window(&canonical, r.start.byte, r.end.byte).ok_or_else(mismatch_budget)?;
        let bytes = separators::scalar_bytes(window.len(), true);
        // Only measure the future scratch here. Decoding waits until the carrying
        // event has passed AnchorNames; preparation must not decode a refused prefix.
        scratch = scratch.max(bytes);
        let mut kept = 0;
        render(&canonical, r, |c, _| kept += c.len_utf8());
        length = length
            .checked_sub(r.end.byte - r.start.byte)
            .and_then(|n| n.checked_add(kept))
            .ok_or_else(mismatch_budget)?;
        regions += 1;
    }
    if regions == 0 {
        return Ok(Prepared::identity(canonical).with_shift(shifted));
    }
    if length > canonical.len() {
        return Err(mismatch_budget());
    }
    ledger.charge(Term::Output, length)?;
    let mut view = String::with_capacity(length);
    let mut copied = 0;
    for r in Locator::new(&canonical, shifted) {
        view.push_str(&canonical[copied..r.start.byte]);
        render(&canonical, r, |c, _| view.push(c));
        copied = r.end.byte;
    }
    view.push_str(&canonical[copied..]);
    if view.len() != length || view.capacity() != length {
        return Err(mismatch_budget());
    }
    Ok(Prepared {
        canonical,
        view: Some(view),
        regions,
        scratch,
        deferred_correction: false,
        fault: None,
        shifted,
    })
}
fn mismatch_budget() -> BudgetRefusal {
    BudgetRefusal {
        rule: "parse",
        limit: 0,
        observed: 0,
    }
}
fn mismatch(at: Marker) -> ScanError {
    ScanError::new_str(at, "invalid indentation in quoted scalar")
}

#[derive(Default, Clone, Copy)]
struct Projection {
    bytes: usize,
    chars: usize,
    lines: usize,
    shift: isize,
    line: usize,
}
impl Projection {
    fn marker(self, at: Marker) -> Marker {
        Marker::new(
            at.index() + self.chars,
            at.line() + self.lines,
            if at.line() == self.line {
                at.col().saturating_add_signed(self.shift)
            } else {
                at.col()
            },
        )
    }
    fn region_end(&mut self, r: Region, end: Position) {
        self.bytes = r.end.byte - end.byte;
        self.chars = r.end.chars - end.chars;
        self.lines = r.end.line + 1 - (end.line + 1);
        self.shift = r.end.col as isize - end.col as isize;
        self.line = end.line + 1;
    }
}

/// Adapter for a prepared document. The packed role stack is bounded and inline;
/// each frame is pushed/popped once and no operation walks open ancestors.
struct Events<'t, I> {
    prepared: &'t Prepared<'t>,
    parser: I,
    names: Option<AnchorNames<'t>>,
    locator: Locator<'t>,
    next: Option<Region>,
    projection: Projection,
    roles: [u8; separators::FRAMES_MAX.div_ceil(4)],
    depth: usize,
    flow_base: Option<usize>,
    seen: usize,
    last: usize,
    done: bool,
}
impl<I> Events<'_, I> {
    fn role(&self) -> u8 {
        if self.depth == 0 {
            0
        } else {
            (self.roles[(self.depth - 1) / 4] >> (((self.depth - 1) % 4) * 2)) & 3
        }
    }
    fn set_role(&mut self, i: usize, role: u8) {
        let shift = (i % 4) * 2;
        self.roles[i / 4] = (self.roles[i / 4] & !(3 << shift)) | (role << shift);
    }
    fn child(&mut self) {
        if self.depth != 0 {
            let role = self.role();
            if role >= 2 {
                self.set_role(self.depth - 1, role ^ 1);
            }
        }
    }
    fn region_view_end(&self, r: Region, start: Marker) -> Position {
        let mut end = Position {
            byte: r.start.byte - self.projection.bytes,
            chars: start.index(),
            line: start.line() - 1,
            col: start.col(),
            ..Position::default()
        };
        render(self.prepared.canonical(), r, |c, _| end.step(c));
        end
    }
    fn matches_view(&self, r: Region, end: Position) -> bool {
        let from = r.start.byte - self.projection.bytes;
        let Some(text) = self.prepared.parser_text().get(from..end.byte) else {
            return false;
        };
        let mut chars = text.chars();
        let mut equal = true;
        render(self.prepared.canonical(), r, |c, _| {
            equal &= chars.next() == Some(c)
        });
        equal && chars.next().is_none()
    }
    fn error(&mut self, error: ScanError) -> ScanError {
        let at = *error.marker();
        while let Some(r) = self.next {
            let line = r.start.line + 1 - self.projection.lines;
            let col = if line == self.projection.line {
                r.start.col.saturating_add_signed(-self.projection.shift)
            } else {
                r.start.col
            };
            let start = Marker::new(r.start.chars - self.projection.chars, line, col);
            if at.index() < start.index() {
                break;
            }
            let end = self.region_view_end(r, start);
            if at.index() < end.chars {
                let mut index = start.index();
                let mut mapped = r.start.marker();
                render(self.prepared.canonical(), r, |_, p| {
                    if index == at.index() {
                        mapped = p.marker();
                    }
                    index += 1;
                });
                return ScanError::new_str(mapped, error.info());
            }
            self.projection.region_end(r, end);
            self.next = self.locator.next();
        }
        ScanError::new_str(self.projection.marker(at), error.info())
    }
}
impl<'t, I: Iterator<Item = Result<(Event<'t>, Span), ScanError>>> Iterator for Events<'t, I> {
    type Item = Result<(Event<'t>, Span, bool), EventError>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        if let Some(reason) = self.prepared.fault.filter(|_| self.names.is_some()) {
            // A text the preparation refused is never parsed.
            self.done = true;
            return Some(Err(EventError::Policy(AnchorFault::Syntax(reason))));
        }
        let item = self.parser.next()?;
        let (mut event, span) = match item {
            Ok(item) => item,
            Err(e) => {
                self.done = true;
                return Some(Err(self.error(e).into()));
            }
        };
        let start = self.projection.marker(span.start);
        // Project the placeholder's end without decoding it. Policy reads canonical
        // coordinates, and must run before any repaired decoded value is allocated.
        let policy_end = self
            .next
            .filter(|r| r.start.chars == start.index() && matches!(event, Event::Scalar(..)))
            .map_or_else(|| self.projection.marker(span.end), |r| r.end.marker());
        if let Some(names) = &mut self.names
            && let Err(fault) = names.observe(&event, Span::new(start, policy_end))
        {
            self.done = true;
            return Some(Err(EventError::Policy(fault)));
        }
        if self.prepared.regions == 0 {
            return Some(Ok((event, span, false)));
        }
        let mut repaired = false;
        if let Some(r) = self.next.filter(|r| r.start.chars <= start.index()) {
            let valid =
                start.index() == r.start.chars && self.flow_base.is_none() && self.role() == 3;
            let expected = if r.single {
                ScalarStyle::SingleQuoted
            } else {
                ScalarStyle::DoubleQuoted
            };
            let end = self.region_view_end(r, span.start);
            if let Event::Scalar(value, style, _, _) = &mut event {
                if !valid
                    || *style != expected
                    || span.end.index() < end.chars
                    || !self.matches_view(r, end)
                {
                    self.done = true;
                    return Some(Err(mismatch(r.start.marker()).into()));
                }
                let Some(window) =
                    separators::window(self.prepared.canonical(), r.start.byte, r.end.byte)
                else {
                    self.done = true;
                    return Some(Err(mismatch(r.start.marker()).into()));
                };
                #[cfg(test)]
                SCALAR_READS.with(|n| n.set(n.get() + 1));
                let Some(scanned) = separators::flow_scalar(window, r.single) else {
                    self.done = true;
                    return Some(Err(mismatch(r.start.marker()).into()));
                };
                *value = Cow::Owned(scanned.value);
                self.projection.region_end(r, end);
                self.next = self.locator.next();
                self.seen += 1;
                repaired = true;
            } else if !matches!(
                event,
                Event::MappingStart(..)
                    | Event::SequenceStart(..)
                    | Event::DocumentStart(_)
                    | Event::StreamStart
            ) {
                self.done = true;
                return Some(Err(mismatch(r.start.marker()).into()));
            }
        }
        let projected = Span::new(start, self.projection.marker(span.end));
        if self.seen != 0 && start.index() < self.last {
            self.done = true;
            return Some(Err(mismatch(start).into()));
        }
        self.last = start.index();
        match &event {
            Event::MappingStart(..) | Event::SequenceStart(..) => {
                self.child();
                if self.depth == separators::FRAMES_MAX {
                    self.done = true;
                    return Some(Err(mismatch(start).into()));
                }
                if span.start != span.end && self.flow_base.is_none() {
                    self.flow_base = Some(self.depth);
                }
                self.set_role(
                    self.depth,
                    if matches!(event, Event::MappingStart(..)) {
                        2
                    } else {
                        0
                    },
                );
                self.depth += 1;
            }
            Event::MappingEnd | Event::SequenceEnd => {
                self.depth = self.depth.saturating_sub(1);
                if self.flow_base.is_some_and(|d| self.depth <= d) {
                    self.flow_base = None;
                }
            }
            Event::Scalar(..) | Event::Alias(_) => self.child(),
            Event::StreamEnd if self.seen != self.prepared.regions => {
                self.done = true;
                return Some(Err(mismatch(start).into()));
            }
            _ => {}
        }
        Some(Ok((event, projected, repaired)))
    }
}

impl std::ops::Deref for Prepared<'_> {
    type Target = str;
    fn deref(&self) -> &str {
        self.canonical()
    }
}
