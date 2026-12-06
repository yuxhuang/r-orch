//! Guarded YAML byte parsing; paths label errors and are never opened.

use crate::error::{Error, Result};
use saphyr_parser::{Event, Span};

#[cfg(test)]
mod budget_tests;
#[cfg(test)]
mod compat_tests;
mod decode;
#[cfg(test)]
mod elision_tests;
mod line_breaks;
#[cfg(test)]
mod line_separator_tests;
mod line_separators;
#[cfg(test)]
mod prefix_tests;
mod prepared;
#[cfg(test)]
mod refused_prefix_tests;
#[cfg(test)]
mod source_limit_tests;
pub use line_breaks::{canonical_line_breaks, has_line_separator};
pub use line_separators::{
    ALLOWANCE_FIXED_BYTES, ALLOWANCE_PER_SOURCE_BYTE, FRAMES_MAX, Ledger as SeparatorLedger,
    MEMORY_RULE as LINE_BREAK_MEMORY_RULE, PARSER_BYTES_PER_SOURCE_BYTE, PARSER_FIXED_BYTES,
    RULE as LINE_BREAK_RULE, Term as SeparatorTerm, parser_bytes, scalar_bytes,
};
pub use prepared::{EventError, Prepared};
use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::path::Path;

/// Largest YAML document `read_yaml_value` will hand to the parser.
///
/// Every file ORCH writes is orders of magnitude smaller; the cap exists so a
/// hand-placed file cannot make the parser the expensive part.
pub const MAX_YAML_READ_SIZE: usize = 1024 * 1024;

/// Ceiling on a document's **exact** expanded node count.
///
/// This is the load-bearing defence against alias amplification, and it is
/// exact rather than estimated: [`expanded_node_count`] walks the document's
/// parse *events* once and computes what the expanded tree would contain,
/// without ever building it.
///
/// It replaced a `length × (1 + aliases)` estimate that the security review
/// broke (C0). The estimate assumed an alias expands to at most the whole
/// document, which is wildly wrong for *nested* aliases: doubling needs only
/// two aliases per level, so 30 levels is 60 aliases — under any sane alias
/// cap — for 2^30 expansion, while both factors in the estimate stay small.
/// The review's `shapeD_6000_30` is 84,661 bytes with 60 aliases, estimates at
/// 4.93 MiB, passes every cap, and took `orch status` to **19.3 GiB RSS in 28
/// seconds**, still climbing (180 GiB at three minutes in an unbounded run).
///
/// 200,000 nodes is roughly two orders of magnitude above anything ORCH writes
/// — the largest real file is an agent with a long role, a few hundred nodes —
/// and well under what `serde_yaml_ng` can build quickly.
const MAX_YAML_EXPANDED_NODES: u64 = 200_000;

/// Most anchor definitions the lexer holds between finding them and the parser
/// reporting the node that carries them.
///
/// A definition precedes the start mark of its own node, so legitimately the
/// queue holds one and, where the parser marks an anchored block mapping at its
/// first key's own anchor (`&m\n&k key: v`), two. The ceiling is not a limit on
/// input: no unique-anchor document holds more, and a document that needs more
/// is one the lexer has lost step with the parser on ([`AnchorFault::Unaligned`]).
const MAX_PENDING_ANCHORS: usize = 8;

/// `text` with one leading UTF-8 byte-order mark removed, or `None` for a second initial mark.
///
/// Only a mark that follows the permitted initial one is source syntax here. A later mark is
/// admitted as scalar data, or refused, by [`AnchorNames`], which tells scalar spans from syntax.
/// An escaped mark in scalar data is decoded normally. [`prepare_text`] is what the readers
/// call: it keeps the first line's column that libyaml gives the leading mark.
pub fn strip_bom(text: &str) -> Option<&str> {
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    (!text.starts_with('\u{feff}')).then_some(text)
}

/// The text both parsers read, made to read as libyaml (the 1.0 reader) reads the same bytes.
/// Every reader calls it once, after [`canonical_line_breaks`], and hands the result to both
/// parsers and to [`AnchorNames`], so the three see one text. The leading mark still counts
/// toward the source-byte limit, which is checked on the bytes as they were read. The text is
/// borrowed unless one of the repairs below needs a copy: a text with a leading mark always does,
/// and one without is rarely copied.
///
/// `Err` with the reason if the text cannot be read:
///
/// * a second mark follows the permitted initial mark at once ([`DOUBLE_BOM`]). A raw mark later
///   in the text is not judged here: [`AnchorNames`] refuses it as source syntax and admits it as
///   scalar data, as libyaml reads it. An escaped mark in scalar data is decoded normally; or
/// * the mark is followed at once by a document-end marker, `...` and then a space, a tab,
///   a line break or the end of the text ([`DOCUMENT_END_FIRST`], R-DOCEND-B).
///
/// **The mark.** libyaml does not drop a leading mark: it steps over it and counts it as a
/// column, so the first line begins at column 1. `saphyr-parser` reads the mark as the first
/// character of the first scalar, which hides a directive or a `---` marker, so the text is
/// handed over without it. That puts the first line at column 0, where a `---` or `%` that
/// libyaml read as scalar text (or refused) becomes a marker or a directive, and where a block
/// collection that begins on the first line and goes on at column 0 reads as well formed,
/// though 1.0 refused it (its second line dedents). The mark is therefore replaced by the one
/// space of column it takes, whatever the first line holds: `BOM--- a` reads as the string
/// `--- a`, `BOM%YAML 1.2` and `BOM---` followed by a mapping stay refused, `BOMa: 1` followed
/// by `b: 2` at column 0 is refused, and a mark alone on its line, or one entry, reads as it
/// did. A first line that begins `%TAG` is the exception: it is left unshifted so the lexer
/// refuses it by name, as it does without a mark.
///
/// **A comment glued to the version.** libyaml reads `%YAML 1.2#c` and `%YAML 1.2 #c` alike;
/// `saphyr-parser` refuses the glued form. A space is put between the version and the `#` of
/// a directive in the lines before the document, which are comments, blank lines and
/// directives and nothing else. The comment is a comment either way.
pub fn prepare_text(text: &str) -> std::result::Result<Cow<'_, str>, &'static str> {
    let Some(rest) = text.strip_prefix('\u{feff}') else {
        return Ok(separate_version_comments(text));
    };
    if rest.starts_with('\u{feff}') {
        return Err(DOUBLE_BOM);
    }
    // libyaml reads a `...` after the mark as the plain scalar "...", where the safe parser
    // reads the end of a document and, here, nothing: a different value without a word.
    // This one case is refused by name (R-DOCEND-B).
    if starts_with_marker(rest, "...") {
        return Err(DOCUMENT_END_FIRST);
    }
    // A `%TAG` is refused by name wherever it stands, which the lexer does at the start of the
    // line, as it is without a mark; 1.0 refuses it here too, so it is read unshifted.
    if rest.starts_with("%TAG") {
        return Ok(separate_version_comments(rest));
    }
    // The mark is one column of the first line, whatever the line holds. Without it a block
    // collection that begins on that line and goes on at column 0 would read as well formed,
    // where 1.0 refuses it (its first line begins one column in, and the second dedents).
    let mut shifted = String::with_capacity(rest.len() + 1);
    shifted.push(' ');
    shifted.push_str(rest);
    let separated = match separate_version_comments(&shifted) {
        Cow::Owned(copy) => Some(copy),
        Cow::Borrowed(_) => None,
    };
    Ok(Cow::Owned(separated.unwrap_or(shifted)))
}

/// Whether `text` begins with `marker` (`---` or `...`) as libyaml reads a marker: followed by
/// a blank, a line break or the end of the text.
fn starts_with_marker(text: &str, marker: &str) -> bool {
    text.strip_prefix(marker).is_some_and(|after| {
        after
            .chars()
            .next()
            .is_none_or(|c| matches!(c, ' ' | '\t' | '\n' | '\r'))
    })
}

/// `text` with a space between the version and the comment of each `%YAML` directive that has
/// none, in the lines before the first line of the document. A copy only if one was found.
fn separate_version_comments(text: &str) -> Cow<'_, str> {
    let mut at = Vec::new();
    let mut line_start = 0;
    while line_start < text.len() {
        let rest = &text[line_start..];
        let end = rest.find(['\n', '\r']).unwrap_or(rest.len());
        let line = &rest[..end];
        if let Some(args) = line.strip_prefix("%YAML") {
            // `major.minor` and then the `#`: the shape [`yaml_directive_version`] reads.
            let blanks = args.len() - args.trim_start_matches([' ', '\t']).len();
            let digits = |s: &str| s.bytes().take_while(u8::is_ascii_digit).count();
            let args = &args[blanks..];
            let major = digits(args);
            if blanks > 0 && major > 0 && args[major..].starts_with('.') {
                let minor = digits(&args[major + 1..]);
                if minor > 0 && args[major + 1 + minor..].starts_with('#') {
                    at.push(line_start + "%YAML".len() + blanks + major + 1 + minor);
                }
            }
        } else {
            let text = line.trim_start_matches([' ', '\t']);
            if !(line.starts_with('%') || text.is_empty() || text.starts_with('#')) {
                break;
            }
        }
        line_start += end;
        // One line break: LF, CR, or CR LF.
        let tail = &text[line_start..];
        line_start += if tail.starts_with("\r\n") {
            2
        } else {
            usize::from(!tail.is_empty())
        };
    }
    if at.is_empty() {
        return Cow::Borrowed(text);
    }
    let mut out = String::with_capacity(text.len() + at.len());
    let mut from = 0;
    for point in at {
        out.push_str(&text[from..point]);
        out.push(' ');
        from = point;
    }
    out.push_str(&text[from..]);
    Cow::Owned(out)
}

/// The refusal for a second leading byte-order mark ([`prepare_text`]).
const DOUBLE_BOM: &str = "a byte-order mark may begin the source once and nowhere else";
const UNKNOWN_DIRECTIVE: &str = "unknown YAML directive";

/// The refusal for a column-zero `...` before the first document ([`prepare_text`], and the
/// lexer for the same marker after comments and blank lines). libyaml reads `...` only to end a
/// document that began, and refuses it where the first would stand.
const DOCUMENT_END_FIRST: &str = "a document-end marker cannot come before the first document";

/// Longest anchor name a diagnostic quotes, in characters. The name is the
/// document's own text, so it is cut rather than echoed whole.
const MAX_FAULT_NAME_CHARS: usize = 64;

/// Raw characters accepted by the legacy reader, before scalar spans are masked.
/// Escapes are source text here; their decoded values are not checked by this predicate.
fn source_printable(c: char) -> bool {
    matches!(c, '\t' | '\n' | '\r' | ' '..='\u{7e}' | '\u{85}' | '\u{a0}'..='\u{d7ff}')
        || ('\u{e000}'..='\u{fffd}').contains(&c)
        || c >= '\u{10000}'
}

/// Why [`AnchorNames`] refused a document.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AnchorFault {
    /// One anchor name is defined twice in one document. `name` is cut to
    /// [`MAX_FAULT_NAME_CHARS`] characters; `cut` says whether it was.
    Repeated { name: String, cut: bool },
    /// The anchor definitions found in the text cannot be matched one for one,
    /// in order, to the parser's anchored nodes, so no name can be trusted.
    Unaligned,
    /// An anchor or alias name is empty or holds a character outside
    /// `[0-9A-Za-z_-]`. The two parsers disagree about where such a name ends, so
    /// one alias could mean two nodes. Nothing of the name is echoed.
    Name,
    /// A `%TAG` directive stands at the start of a line outside any scalar. A
    /// directive makes every later tag copy a prefix of the document's choosing.
    Directive,
    /// Syntax accepted by the safe event parser but refused by the legacy reader.
    Syntax(&'static str),
}

impl std::fmt::Display for AnchorFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Repeated { name, cut } => write!(
                f,
                "the anchor name {name:?}{} is defined more than once in one YAML document; \
                 two readers resolve an alias of it to different nodes, so it is refused. \
                 Give each anchor its own name.",
                if *cut { "…" } else { "" }
            ),
            Self::Unaligned => f.write_str(
                "the anchor definitions in this YAML document cannot be matched one for one to \
                 its anchored nodes, so repeated anchor names cannot be ruled out. Remove the \
                 anchors, or simplify the comments and tags around them.",
            ),
            Self::Name => f.write_str(
                "an anchor or alias name in this YAML document is empty or uses a character \
                 other than ASCII letters, digits, `_` and `-`, which is stricter than 1.0. \
                 Rename it.",
            ),
            Self::Syntax(message) => f.write_str(message),
            Self::Directive => f.write_str(
                "this YAML document begins a line with a `%TAG` directive, which is stricter \
                 than 1.0. Write the tags out in full, or remove them.",
            ),
        }
    }
}

impl std::error::Error for AnchorFault {}

impl AnchorFault {
    /// Whether a reader of text that holds a raw LS or PS refuses with this fault's own rule and
    /// words, as it does without one. The faults of the document's own anchors, names and
    /// directives and its misplaced byte-order mark are. The others (a control character, a tab
    /// indent, a document-end marker) stay `line_break`: the correction refuses them first, as it
    /// does a character libyaml's reader refuses, and nothing recorded names them.
    pub fn is_reported_under_line_separators(&self) -> bool {
        match self {
            Self::Repeated { .. } | Self::Name | Self::Directive => true,
            Self::Syntax(message) => *message == DOUBLE_BOM || *message == UNKNOWN_DIRECTIVE,
            Self::Unaligned => false,
        }
    }

    /// The importer-style rule that names this fault: its limit and the count it
    /// found. The anchor name itself is never part of it.
    pub fn refusal(&self) -> BudgetRefusal {
        let (rule, limit, observed) = match self {
            Self::Repeated { .. } => ("anchor_repeat", 1, 2),
            Self::Unaligned => ("anchor_alignment", 0, 1),
            Self::Name => ("anchor_name", 0, 1),
            Self::Directive => ("directive", 0, 1),
            Self::Syntax(_) => ("parse", 0, 0),
        };
        BudgetRefusal {
            rule,
            limit,
            observed,
        }
    }
}

/// A budget a YAML reader enforces, and the first charge that went over it.
///
/// Carried as the source of an [`Error::Serde`] so a caller that reports a rule
/// (the importer) can recover it with `downcast_ref`, while every other caller
/// keeps the message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BudgetRefusal {
    pub rule: &'static str,
    pub limit: u64,
    /// The first over-limit charge: a count, or `u64::MAX` for arithmetic that
    /// would have wrapped.
    pub observed: u64,
}

impl std::fmt::Display for BudgetRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}: limit {}, observed at least {}",
            self.rule, self.limit, self.observed
        )
    }
}

impl std::error::Error for BudgetRefusal {}

/// The ceilings of one YAML parse call, per reader. All are inclusive maxima.
///
/// Nodes, scalar bytes, tag bytes and depth are enforced by the preliminary
/// event fold, the constructor's unexpanded arena and its expanded value walk.
/// Each phase has its own counters; aliases share the expanded walk's allowance.
/// These are payload ceilings, not heap, RSS or time limits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct YamlLimits {
    /// UTF-8 source bytes, a byte-order mark included.
    pub source_bytes: usize,
    /// Constructed nodes: scalars, collections, mapping keys, every expansion of
    /// an alias and each tagged-value wrapper.
    pub nodes: u64,
    /// Expanded scalar text, in UTF-8 bytes, keys and alias expansions included.
    pub scalar_bytes: u64,
    /// Expanded tag text in UTF-8 bytes (`!` included). Zero refuses every tag.
    pub tag_bytes: u64,
    /// Collections open at once, as expanded; a lone scalar is depth 0.
    pub depth: u64,
    /// Alias occurrences in the source stream.
    pub aliases: usize,
}

impl YamlLimits {
    /// Config, entity and other legacy reads, which may carry tags and aliases.
    pub const SHARED: Self = Self {
        source_bytes: MAX_YAML_READ_SIZE,
        nodes: MAX_YAML_EXPANDED_NODES,
        scalar_bytes: MAX_YAML_EXPANDED_SCALAR_BYTES,
        tag_bytes: MAX_YAML_EXPANDED_SCALAR_BYTES,
        depth: 128,
        aliases: MAX_YAML_ALIASES,
    };
    /// Authored definitions, organization templates and the importer: no tag at
    /// all and a shallower depth.
    pub const STRICT: Self = Self {
        tag_bytes: 0,
        depth: 64,
        ..Self::SHARED
    };
}

/// Expanded scalar text, and separately tag text, one YAML parse may build: 4 MiB,
/// the importer's existing allowance.
pub const MAX_YAML_EXPANDED_SCALAR_BYTES: u64 = 4 * 1024 * 1024;

/// What [`AnchorNames`] spent, for the bound tests and for a caller that reports it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AnchorStats {
    /// Bytes of the text the lexer has stepped over. Never more than the text,
    /// whatever the number of documents: the cursor only moves forward.
    pub scanned_bytes: usize,
    /// Anchor definitions matched to a node.
    pub definitions: usize,
    /// Bytes of name held for the current document, summed over its names.
    /// Names are slices of the text, so this never exceeds the text's length.
    pub name_bytes: usize,
    /// The most definitions ever queued ahead of their node.
    pub peak_pending: usize,
}

#[derive(Clone, Copy)]
struct Found<'t> {
    name: &'t str,
    /// Character index just past the name, in the parser's marker units.
    end: usize,
}

/// Spells out the anchor names the pinned parser keeps private, so a document that
/// defines one name twice can be refused before anything builds a value from it.
///
/// # Why this exists
///
/// `saphyr-parser` 0.2.2 hands out an anchor's **number** (`Event::Alias(n)`, the
/// `n` on a scalar or collection start) and never its name; the scanner and the
/// name table are private. The decoder that builds the value, `serde_yaml_ng`
/// 0.10.0, resolves an alias differently from the parser once a name repeats:
/// for `a: &x 1`, `b: &x 2`, `c: &y 3`, `d: *x` the parser's alias points at the
/// second `&x` while the decoder returns the value of `&y`. The two readers
/// that ORCH relies on (the guards count what the parser sees; the value is what
/// the decoder sees) can therefore disagree on what a document means. The
/// owner's answer is to refuse a repeated anchor name within a document
/// (E42 R-2). Refusing needs the names; this is where they come from.
///
/// # How
///
/// Fed every parser event with its span, in order, it does two things:
///
/// * **Masks scalar content.** A scalar event's span is exactly its text, quotes
///   and block-scalar body included, so the lexer steps over it and never reads a
///   `&` that is prose in a plain, quoted or block scalar.
/// * **Lexes what is left** (indicators, tags, aliases, comments, directives and
///   anchors) with the YAML token rules: an `&` begins an anchor only where a node
///   property can begin (after whitespace, a line start or a flow indicator), its
///   name is the maximal run of the characters the scanner allows, comments run to
///   the end of the line, and a tag, an alias and a `%` directive line are
///   stepped over whole, so `!<tag:a&b>` and `*a&b` do not start an anchor.
///
/// A definition is matched to the next anchored node the parser reports, **in
/// document and node order**; the text and the events must agree one for one. A
/// definition with no node (found once the parser goes on past the document), a
/// node with no definition, a definition that ends
/// after its node starts, or more queued definitions than
/// [`MAX_PENDING_ANCHORS`] is [`AnchorFault::Unaligned`], and the document is
/// refused: equal totals are not enough, so the match is by position, and a
/// document on which the lexer and parser disagree is not guessed at.
///
/// Names are per document: the set is cleared at each `DocumentStart`.
///
/// # Bounds
///
/// * **Work:** the cursor only moves forward and each character is stepped over
///   once, so the work is O(text) however many documents or anchors it holds.
/// * **Memory:** names are slices of the text (no copy), held in one set per
///   document, so the bytes are at most the text's length (itself capped by
///   [`MAX_YAML_READ_SIZE`] / the importer's 1 MiB ceiling before this runs) and
///   the entries at most the anchored nodes, which the 200,000-node budget the
///   same loop enforces already bounds. At most [`MAX_PENDING_ANCHORS`] queued
///   definitions. **No limit is added that refuses a unique-anchor document.**
/// * **Diagnostic:** one name, cut at [`MAX_FAULT_NAME_CHARS`] characters and
///   escaped; or a fixed sentence.
///
/// This is a regression-tested lexer for the contexts listed, not a proof for
/// all YAML. The tests compare it, definition by definition, against the
/// parser's own name table.
pub struct AnchorNames<'t> {
    text: &'t str,
    invalid_controls: Option<usize>,
    rest: &'t str,
    /// Bytes consumed.
    byte: usize,
    /// Characters consumed: the unit of the parser's marker indexes.
    chars: usize,
    /// The last character consumed, whether lexed or stepped over as scalar.
    prev: Option<char>,
    /// Only indentation whitespace has appeared on this line.
    line_indent: bool,
    document_started: bool,
    /// Flow-collection depth, from the lexed text only.
    flow_depth: usize,
    pending: VecDeque<Found<'t>>,
    /// The last document ended with definitions no node had claimed.
    unclaimed: bool,
    /// This document's anchor names, each with the parser's number for it.
    names: HashMap<&'t str, usize>,
    stats: AnchorStats,
}

impl<'t> AnchorNames<'t> {
    /// A lexer over the text the parser will read, as [`prepare_text`] left it:
    /// spans are offsets into that same text.
    pub fn new(text: &'t str) -> Self {
        Self {
            text,
            invalid_controls: text.chars().position(|c| !source_printable(c)),
            rest: text,
            byte: 0,
            chars: 0,
            prev: None,
            line_indent: true,
            document_started: false,
            flow_depth: 0,
            pending: VecDeque::new(),
            unclaimed: false,
            names: HashMap::new(),
            stats: AnchorStats::default(),
        }
    }

    /// What the lexer has spent so far.
    pub fn stats(&self) -> AnchorStats {
        AnchorStats {
            scanned_bytes: self.byte,
            ..self.stats
        }
    }

    /// Feed the next parser event and its span, in order.
    ///
    /// Returns the name of the anchor the event defines, if it defines one.
    /// A repeated name or a lost alignment is the fault; after a fault the
    /// lexer must not be fed again.
    pub fn observe(
        &mut self,
        event: &Event<'_>,
        span: Span,
    ) -> std::result::Result<Option<&'t str>, AnchorFault> {
        if self.unclaimed {
            return Err(AnchorFault::Unaligned);
        }
        let (start, end) = (span.start.index(), span.end.index());
        let result = match event {
            Event::DocumentStart(_) => {
                // Lex up to this document so a directive written before it is seen
                // before any node of it is.
                self.lex_to(start)?;
                self.document_started = true;
                // A fresh table rather than `clear()`: a cleared table keeps its
                // bucket capacity, so a stream of many small documents would pay for
                // the largest earlier one at every start.
                self.names = HashMap::new();
                self.stats.name_bytes = 0;
                Ok(None)
            }
            Event::DocumentEnd => {
                // Whatever the lexer found that no node claimed is a definition
                // the parser does not know, or one it reported elsewhere. It is
                // held, not raised here: the parser can report a document's end
                // and then fail on what follows, with a span that has run ahead
                // into text it is about to reject, and its own error is the one
                // to give. The next event (the stream's end, at the latest) is
                // proof that the parser went on, and raises it.
                self.lex_to(end)?;
                self.unclaimed = !self.pending.is_empty();
                Ok(None)
            }
            Event::Scalar(_, style, anchor, _) => {
                self.lex_to(start)?;
                // libyaml treats a column-zero mark as stream syntax, whereas the
                // safe parser includes it in a plain scalar. Keep the signed BOM
                // restriction there; quoted and block scalar spans hold data.
                if *style == saphyr_parser::ScalarStyle::Plain
                    && span.start.col() == 0
                    && self.rest.starts_with('\u{feff}')
                {
                    return Err(AnchorFault::Syntax(DOUBLE_BOM));
                }
                let claimed = if *anchor == 0 {
                    None
                } else {
                    Some(self.claim(start, *anchor)?)
                };
                self.skip_to(end);
                Ok(claimed)
            }
            Event::SequenceStart(anchor, _) | Event::MappingStart(anchor, _) => {
                self.lex_to(start)?;
                if *anchor == 0 {
                    Ok(None)
                } else {
                    self.claim(start, *anchor).map(Some)
                }
            }
            Event::Alias(id) => {
                self.lex_to(start)?;
                // The alias token is text the lexer would step over anyway. Read it
                // on the way, and hold the name it spells to the number the parser
                // resolved it to. Only a name in this document's table may
                // resolve, and its ID must match before any alias traversal.
                if self.chars == start {
                    let from = self.byte;
                    self.skip_to(end);
                    let spelled = self.text[from..self.byte].strip_prefix('*');
                    if !spelled.is_some_and(is_plain_name) {
                        return Err(AnchorFault::Name);
                    }
                    if spelled.and_then(|name| self.names.get(name)) != Some(id) {
                        return Err(AnchorFault::Unaligned);
                    }
                } else {
                    return Err(AnchorFault::Unaligned);
                }
                Ok(None)
            }
            Event::StreamEnd => {
                self.lex_to(end)?;
                Ok(None)
            }
            _ => Ok(None),
        };
        // Keep source-order lexical refusals (notably %TAG) ahead of bad
        // scalar data that the parser has not reached yet.
        if result.is_ok() && self.invalid_controls.is_some_and(|at| at < start.max(end)) {
            return Err(AnchorFault::Syntax(
                "invalid control character in YAML source",
            ));
        }
        result
    }

    /// Match the oldest queued definition to a node that starts at `start`.
    fn claim(&mut self, start: usize, id: usize) -> std::result::Result<&'t str, AnchorFault> {
        let found = self.pending.pop_front().ok_or(AnchorFault::Unaligned)?;
        if found.end > start {
            return Err(AnchorFault::Unaligned);
        }
        if self.names.insert(found.name, id).is_some() {
            let mut chars = found.name.chars();
            let name: String = chars.by_ref().take(MAX_FAULT_NAME_CHARS).collect();
            return Err(AnchorFault::Repeated {
                name,
                cut: chars.next().is_some(),
            });
        }
        self.stats.definitions += 1;
        self.stats.name_bytes += found.name.len();
        Ok(found.name)
    }

    fn peek(&self) -> Option<char> {
        self.rest.chars().next()
    }

    fn bump(&mut self) -> Option<char> {
        let c = self.rest.chars().next()?;
        self.rest = &self.rest[c.len_utf8()..];
        self.byte += c.len_utf8();
        self.chars += 1;
        self.prev = Some(c);
        self.line_indent = is_break(c) || (self.line_indent && matches!(c, ' ' | '\t'));
        Some(c)
    }

    /// Step over `[self.chars, to)`: scalar text, which holds no definitions.
    fn skip_to(&mut self, to: usize) {
        while self.chars < to && self.bump().is_some() {}
    }

    fn take_while(&mut self, keep: impl Fn(char) -> bool) {
        while self.peek().is_some_and(&keep) {
            self.bump();
        }
    }

    /// Whether the lexer stands at the start of a line, where a directive can begin.
    fn line_start(&self) -> bool {
        self.prev.is_none_or(is_break)
    }

    /// Whether a node property or alias may begin here.
    fn token_start(&self) -> bool {
        match self.prev {
            None => true,
            Some(p) => {
                matches!(p, ' ' | '\t' | '\u{FEFF}')
                    || is_break(p)
                    || is_flow_indicator(p)
                    // `{"a":&x 1}`: a flow value may follow its key's colon directly.
                    || (p == ':' && self.flow_depth > 0)
            }
        }
    }

    /// Lex the text before character `to`, queueing each anchor definition. A
    /// token that starts before `to` is finished even if it runs past it.
    fn lex_to(&mut self, to: usize) -> std::result::Result<(), AnchorFault> {
        let from = self.byte;
        while self.chars < to {
            let Some(c) = self.peek() else { break };
            let start = self.token_start();
            match c {
                '\t' if !self.document_started && self.line_indent && self.flow_depth == 0 => {
                    return Err(AnchorFault::Syntax("tabs cannot indent a YAML document"));
                }
                // A comment needs whitespace (or the start of the text) before it.
                '#' if self.line_start() || matches!(self.prev, Some(' ' | '\t')) => {
                    self.take_while(|c| !is_break(c));
                }
                // A directive. Only `%TAG` is refused here: this is text the scalars'
                // spans do not cover, so a `%TAG` inside a quoted or block scalar is
                // scalar data and never reaches this arm.
                // libyaml ends a document with `...` and has none to end before the first, so
                // there it is a refusal; the safe parser reads it as nothing at all.
                '.' if self.line_start()
                    && !self.document_started
                    && starts_with_marker(self.rest, "...") =>
                {
                    return Err(AnchorFault::Syntax(DOCUMENT_END_FIRST));
                }
                '%' if self.line_start() => {
                    let begin = self.byte;
                    self.take_while(|c| !is_break(c));
                    let name = self.text[begin + 1..self.byte]
                        .split([' ', '\t'])
                        .next()
                        .unwrap_or_default();
                    if name == "TAG" {
                        return Err(AnchorFault::Directive);
                    }
                    if name != "YAML" {
                        return Err(AnchorFault::Syntax(UNKNOWN_DIRECTIVE));
                    }
                    yaml_directive_version(&self.text[begin + 1 + name.len()..self.byte])
                        .map_err(AnchorFault::Syntax)?;
                }
                '&' if start => {
                    self.bump();
                    let begin = self.byte;
                    self.take_while(is_anchor_char);
                    let name = &self.text[begin..self.byte];
                    if !is_plain_name(name) {
                        return Err(AnchorFault::Name);
                    }
                    if self.pending.len() >= MAX_PENDING_ANCHORS {
                        return Err(AnchorFault::Unaligned);
                    }
                    self.pending.push_back(Found {
                        name,
                        end: self.chars,
                    });
                    self.stats.peak_pending = self.stats.peak_pending.max(self.pending.len());
                }
                '*' if start => {
                    self.bump();
                    let begin = self.byte;
                    self.take_while(is_anchor_char);
                    if !is_plain_name(&self.text[begin..self.byte]) {
                        return Err(AnchorFault::Name);
                    }
                }
                '!' if start => {
                    self.bump();
                    if self.peek() == Some('<') {
                        // Verbatim: runs to its `>`.
                        while let Some(c) = self.peek() {
                            if matches!(c, ' ' | '\t' | '\n' | '\r') {
                                break;
                            }
                            self.bump();
                            if c == '>' {
                                break;
                            }
                        }
                    } else {
                        self.take_while(|c| {
                            !matches!(c, ' ' | '\t' | '\n' | '\r' | '\0') && !is_flow_indicator(c)
                        });
                    }
                }
                '[' | '{' => {
                    self.bump();
                    self.flow_depth += 1;
                }
                ']' | '}' => {
                    self.bump();
                    self.flow_depth = self.flow_depth.saturating_sub(1);
                }
                _ => {
                    self.bump();
                }
            }
        }
        // Scalar spans are skipped by observe, so only syntax (including
        // comments and node properties) reaches this check.
        if self.text[from..self.byte].contains('\u{feff}') {
            return Err(AnchorFault::Syntax(DOUBLE_BOM));
        }
        Ok(())
    }
}

/// A line break in either parser. `saphyr-parser` ends a line at LF or CR, and
/// libyaml also at NEL, LS and PS; a comment or directive boundary is taken at the
/// union, which can only refuse more.
fn is_break(c: char) -> bool {
    matches!(c, '\n' | '\r' | '\u{85}' | '\u{2028}' | '\u{2029}')
}

/// What follows `%YAML` on its line, judged as libyaml judges it: a version `major.minor`
/// of one to nine digits each, then at most blanks and a comment, and only 1.1 or 1.2. The
/// safe parser reads any version, and the 1.0 reader refuses every other one.
fn yaml_directive_version(args: &str) -> std::result::Result<(), &'static str> {
    const MALFORMED: &str = "the %YAML directive does not hold a version, `major.minor`";
    const INCOMPATIBLE: &str = "found incompatible YAML document: the %YAML directive names a \
                                version other than 1.1 or 1.2";
    fn number(text: &str) -> Option<(u32, &str)> {
        let digits = text.bytes().take_while(u8::is_ascii_digit).count();
        if !(1..=9).contains(&digits) {
            return None;
        }
        Some((text[..digits].parse().ok()?, &text[digits..]))
    }
    let (major, rest) = number(args.trim_start_matches([' ', '\t'])).ok_or(MALFORMED)?;
    let (minor, rest) = number(rest.strip_prefix('.').ok_or(MALFORMED)?).ok_or(MALFORMED)?;
    let rest = rest.trim_start_matches([' ', '\t']);
    if !(rest.is_empty() || rest.starts_with('#')) {
        return Err(MALFORMED);
    }
    if major == 1 && matches!(minor, 1 | 2) {
        Ok(())
    } else {
        Err(INCOMPATIBLE)
    }
}

/// The anchor and alias names ORCH accepts: nonempty ASCII letters, digits, `_`
/// and `-`. This is exactly libyaml's own name alphabet, so both parsers end a name
/// at the same place and one spelling cannot mean two different anchors.
fn is_plain_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn is_flow_indicator(c: char) -> bool {
    matches!(c, ',' | '[' | ']' | '{' | '}')
}

/// The characters `saphyr-parser`'s scanner allows in an anchor or alias name:
/// not a blank, a line break, a byte-order mark, a NUL or a flow indicator.
fn is_anchor_char(c: char) -> bool {
    !matches!(c, ' ' | '\t' | '\n' | '\r' | '\u{FEFF}' | '\0') && !is_flow_indicator(c)
}

#[cfg(test)]
fn expanded_node_count(path: &Path, content: &str) -> Result<u64> {
    guard_yaml(
        path,
        &Prepared::identity(std::borrow::Cow::Borrowed(
            strip_bom(content).unwrap_or(content),
        )),
        &YamlLimits::SHARED,
    )
}

/// What one node (and, for a collection, everything under it) costs, summed as the
/// event walk folds it into its parent. `height` is the node's own depth below it.
#[derive(Clone, Copy, Default)]
struct Cost {
    nodes: u64,
    bytes: u64,
    tag_bytes: u64,
    height: u64,
}

/// The resolved text of a tag and whether the decoder will wrap its node in a
/// [`serde_yaml_ng::Value::Tagged`] (only a tag that spells out as `!…` is wrapped).
fn tag_cost(tag: Option<&saphyr_parser::Tag>) -> (u64, u64) {
    let Some(tag) = tag else { return (0, 0) };
    let bytes = (tag.handle.len() + tag.suffix.len()) as u64;
    let wrapped =
        tag.handle.starts_with('!') || (tag.handle.is_empty() && tag.suffix.starts_with('!'));
    (bytes, u64::from(wrapped))
}

fn migration_notice(refusal: &BudgetRefusal) -> &'static str {
    if matches!(refusal.rule, "expanded_bytes" | "expanded_tag_bytes") {
        "; this is stricter than 1.0. Preserve the original and edit a copy."
    } else {
        ""
    }
}

/// The event-level budget walk shared by the shared, strict and importer readers:
/// the exact number of nodes, scalar bytes, tag bytes and depth the expanded
/// document would hold, checked against `limits`, and the exact alias cap across
/// the stream. Returns the node count.
///
/// The preliminary fold rejects excessive expansion before the constructor
/// retains its source arena. Construction then charges every actual expanded
/// node using the same safe parser. A clock cannot replace these bounds: blocking
/// parsing cannot be cancelled by a timeout (security review C0).
///
/// Weakening, short-circuiting or bypassing this function reopens a remote-ish DoS
/// with a measured 19.3 GiB RSS in 28 seconds and no process exit. **Any change to
/// it, or to the budget it enforces, needs a security review** — not a passing test
/// suite, which the vulnerable build also had.
///
/// **This walks events only. It never resolves an alias and never materialises
/// one.** That is the entire point: the cost being avoided is the expansion,
/// so a later refactor must not "simplify" this into a parse and read the
/// structure back. `saphyr-parser` streams events without expanding aliases, so
/// the walk is O(input) in time and O(depth + anchors) in memory however large
/// the expansion would be.
///
/// Counting rule: a scalar is 1 node; a collection is 1 plus the sum of its
/// children; a tagged node is one more for its wrapper; an alias is however many
/// nodes (and scalar and tag bytes) its anchor expands to. Anchors are
/// memoised by the parser's numeric anchor **id**, not by name. That was once
/// what made redefinition correct for free (a redefined `&x` gets a fresh id), and
/// it is still how aliases are counted, but it is no longer the whole story: the
/// previous decoder resolved a repeated name differently from the parser. A
/// document that defines one name twice remains refused by [`AnchorNames`] in this
/// event loop, before any count or value depends on which definition an alias meant.
///
/// Merge keys need no special case: `<<: *x` is emitted as a `<<` scalar
/// followed by an ordinary `Alias`, so `x`'s full expanded count is added at
/// every use. `apply_merge` subsequently moves those entries without cloning them.
///
/// Arithmetic is checked and the budget is tested at every accumulation, not
/// once at the end: nested doubling with two or three children per level wraps
/// `u64` after roughly 40–64 levels, and a wrapped count is a small number that
/// would sail through. Overflow is treated as over budget, never as a value.
///
/// Every charge is checked, and every fold re-tests the running sum, so nothing
/// wraps and nothing is built before the test. The sums are not refunded when a
/// document is refused.
fn guard_yaml(path: &Path, prepared: &Prepared<'_>, limits: &YamlLimits) -> Result<u64> {
    if let Some(reason) = prepared.text_fault() {
        return Err(text_fault_error(path, reason));
    }
    let events = prepared.checked_events().map(|event| {
        event
            .map(|(event, _, _)| event)
            .map_err(prepared::Stop::Fault)
    });
    let total = guard_events(path, events, limits)?;
    Ok(total.expect("a prepared text never defers its preparation"))
}

/// [`guard_yaml`] over any stream of checked events. `Ok(None)` is a stream that stopped for
/// [`prepared::Stop::Prepare`] before the guard refused or finished: it has judged nothing.
fn guard_events<'t>(
    path: &Path,
    events: impl Iterator<Item = std::result::Result<Event<'t>, prepared::Stop>>,
    limits: &YamlLimits,
) -> Result<Option<u64>> {
    let refuse = |rule: &'static str, limit: u64, observed: u64, message: String| -> Error {
        Error::serde(
            message,
            path,
            BudgetRefusal {
                rule,
                limit,
                observed,
            },
        )
    };
    let over = |cost: &Cost| -> Option<Error> {
        let p = path.display();
        if cost.nodes > limits.nodes {
            return Some(refuse(
                "expanded_nodes",
                limits.nodes,
                cost.nodes,
                format!(
                    "{p} expands to at least {} nodes, over the limit of {}: its aliases \
                     multiply out to far more than the document's own size. Nothing ORCH \
                     writes uses aliases at all.",
                    cost.nodes, limits.nodes
                ),
            ));
        }
        if cost.bytes > limits.scalar_bytes {
            return Some(refuse(
                "expanded_bytes",
                limits.scalar_bytes,
                cost.bytes,
                format!(
                    "{p} expands to at least {} bytes of scalar text, over the limit of {}; this is stricter than 1.0. Preserve the original and edit a copy.",
                    cost.bytes, limits.scalar_bytes
                ),
            ));
        }
        if cost.tag_bytes > limits.tag_bytes {
            return Some(if limits.tag_bytes == 0 {
                refuse(
                    "tag",
                    0,
                    1,
                    format!("{p}: explicit YAML tags are not allowed here"),
                )
            } else {
                refuse(
                    "expanded_tag_bytes",
                    limits.tag_bytes,
                    cost.tag_bytes,
                    format!(
                        "{p} expands to at least {} bytes of tag text, over the limit of {}; this is stricter than 1.0. Preserve the original and edit a copy.",
                        cost.tag_bytes, limits.tag_bytes
                    ),
                )
            });
        }
        None
    };
    let add = |a: Cost, b: Cost| -> Cost {
        Cost {
            nodes: a.nodes.saturating_add(b.nodes),
            bytes: a.bytes.saturating_add(b.bytes),
            tag_bytes: a.tag_bytes.saturating_add(b.tag_bytes),
            height: a.height.max(b.height),
        }
    };
    let deeper = |levels: u64| -> Error {
        refuse(
            "depth",
            limits.depth,
            levels,
            format!(
                "{} nests {levels} levels deep once its aliases are expanded, over the limit of {}",
                path.display(),
                limits.depth
            ),
        )
    };

    // Cost of each *closed* anchor definition, keyed by the parser's anchor id.
    let mut anchors: std::collections::HashMap<usize, Cost> = std::collections::HashMap::new();
    // One frame per open collection: the anchor id to memoise on close, and the
    // running cost of the collection and its children so far.
    let mut open: Vec<(usize, Cost)> = Vec::new();
    let mut total = Cost::default();
    let mut aliases: usize = 0;

    // Fold one finished node into its parent, or into the document total at the
    // top level, checking every budget as we go. Saturating sums only ever
    // saturate at `u64::MAX`, which is over every limit, so they refuse.
    let place = |cost: Cost, open: &mut Vec<(usize, Cost)>, total: &mut Cost| -> Result<()> {
        if let Some(err) = over(&cost) {
            return Err(err);
        }
        let target = open.last_mut().map_or(total, |(_, sum)| sum);
        *target = add(*target, cost);
        match over(target) {
            Some(err) => Err(err),
            None => Ok(()),
        }
    };

    // Refuse a repeated anchor name before any alias is counted, let alone before
    // a value is built: the counts below are per anchor id, and the decoder that
    // builds the value resolves a repeated name differently.
    for event in events {
        let event = match event {
            Ok(event) => event,
            Err(prepared::Stop::Prepare) => return Ok(None),
            Err(prepared::Stop::Fault(error)) => {
                return Err(match error {
                    EventError::Parser(error) => {
                        Error::other(format!("{} is not valid YAML: {error}", path.display()))
                    }
                    EventError::Policy(fault) => fault_error(path, &fault),
                });
            }
        };
        match event {
            Event::DocumentStart(_) => anchors = HashMap::new(),
            Event::Scalar(value, _, aid, tag) => {
                let (tag_bytes, wrapper) = tag_cost(tag.as_deref());
                let cost = Cost {
                    nodes: 1 + wrapper,
                    bytes: value.len() as u64,
                    tag_bytes,
                    height: 0,
                };
                if aid != 0 {
                    anchors.insert(aid, cost);
                }
                place(cost, &mut open, &mut total)?;
            }
            Event::SequenceStart(aid, tag) | Event::MappingStart(aid, tag) => {
                let levels = open.len() as u64 + 1;
                if levels > limits.depth {
                    return Err(deeper(levels));
                }
                let (tag_bytes, wrapper) = tag_cost(tag.as_deref());
                let cost = Cost {
                    nodes: 1 + wrapper,
                    tag_bytes,
                    ..Cost::default()
                };
                if let Some(err) = over(&cost) {
                    return Err(err);
                }
                open.push((aid, cost));
            }
            Event::SequenceEnd | Event::MappingEnd => {
                let (aid, mut cost) = open.pop().ok_or_else(|| {
                    Error::other(format!(
                        "{} is not valid YAML: unbalanced collection",
                        path.display()
                    ))
                })?;
                cost.height = cost.height.saturating_add(1);
                if aid != 0 {
                    anchors.insert(aid, cost);
                }
                place(cost, &mut open, &mut total)?;
            }
            Event::Alias(aid) => {
                aliases += 1;
                if aliases > limits.aliases {
                    return Err(refuse(
                        "aliases",
                        limits.aliases as u64,
                        aliases as u64,
                        format!(
                            "{} contains more than {} YAML aliases, over the limit of {}: \
                             nested aliases amplify, and the parser spends seconds on a few \
                             kilobytes of them. Nothing ORCH writes uses aliases at all.",
                            path.display(),
                            limits.aliases,
                            limits.aliases
                        ),
                    ));
                }
                // Absent means the anchor is not *closed* yet, i.e. the alias
                // sits inside its own definition (`a: &r [*r]`). That is a
                // cycle: its expansion is unbounded and serde_yaml_ng will
                // reject it too, so refuse rather than guess a count.
                let cost = *anchors.get(&aid).ok_or_else(|| {
                    Error::other(format!(
                        "{} aliases an anchor from inside its own definition, which \
                         expands forever. Nothing ORCH writes uses aliases at all.",
                        path.display()
                    ))
                })?;
                let levels = (open.len() as u64).saturating_add(cost.height);
                if levels > limits.depth {
                    return Err(deeper(levels));
                }
                place(cost, &mut open, &mut total)?;
            }
            _ => {}
        }
    }
    Ok(Some(total.nodes))
}

/// The refusal of a text that [`prepare_text`] refused.
fn text_fault_error(path: &Path, reason: &str) -> Error {
    Error::other(format!("{} is not valid YAML: {reason}", path.display()))
}

/// The refusal an [`AnchorFault`] becomes. A repeated or unmatched anchor keeps
/// its explanatory message; a name or directive refusal is a budget-style fault
/// that carries its rule for a caller that reports one.
fn fault_error(path: &Path, fault: &AnchorFault) -> Error {
    match fault {
        AnchorFault::Name | AnchorFault::Directive => Error::serde(
            format!("{}: {fault}", path.display()),
            path,
            fault.refusal(),
        ),
        _ => Error::other(format!("{}: {fault}", path.display())),
    }
}

/// Most YAML aliases a document may contain, counted exactly from parser
/// events by [`expanded_node_count`].
///
/// Defence in depth. A count alone cannot be the defence, because the cost of
/// an alias depends entirely on what it points at:
///
/// **The amplifying shape is one large *collection* anchor aliased many
/// times**, and each alias deep-copies every node in it. Measured on this
/// crate, 64 aliases of a map anchor:
///
/// | document | parse time |
/// |----------|------------|
/// | 27 KB    | 272 ms     |
/// | 71 KB    | 628 ms     |
/// | 211 KB   | 1.69 s     |
/// | 974 KB   | **7.51 s** |
///
/// Every one of those **parses successfully**, and the last is inside both
/// this cap and [`MAX_YAML_READ_SIZE`] — so size and count together are not
/// enough. [`MAX_YAML_EXPANDED_NODES`] is what rejects this shape, by counting
/// the expansion exactly instead of bounding its inputs. (A *scalar* anchor of
/// the same size is cheap: 316 KB aliased 64 times parses in 31 ms. The cost is
/// in copying structure, not bytes.)
///
/// Nested aliases are a different and lesser problem: `serde_yaml_ng`'s own
/// repetition limit rejects them, though it spends seconds doing so.
pub const MAX_YAML_ALIASES: usize = 64;

/// The words of a refusal to read a raw LS or PS, which carry the named rule and quote nothing
/// from the document.
pub const SEPARATOR_REFUSAL: &str = "rule line_break: a raw line separator (U+2028) or paragraph \
     separator (U+2029) cannot be read exactly as orch 1.0 reads it; write it as the escape \\L or \
     \\P in a double-quoted scalar, or remove it";

fn separator_error(path: &Path, refusal: BudgetRefusal) -> Error {
    let message = if refusal.rule == LINE_BREAK_RULE {
        format!("{}: {SEPARATOR_REFUSAL}", path.display())
    } else {
        format!(
            "{} is over the live-byte allowance for reading a raw LS, PS or NEL: {refusal}",
            path.display()
        )
    };
    Error::serde(message, path, refusal)
}

/// Prepare a preliminary walk over BOM-stripped `text`, charging the delivered `source`
/// length, its NEL canonical copy, any E50 elision view, and the next event pass.
/// Construct policy cursors over [`Prepared::canonical`] and consume [`Prepared::events`];
/// parser-view spans must never be used to slice policy text. Drop the prepared value
/// and its events before calling [`SeparatorLedger::end_walk`].
pub fn walk_text<'t>(
    source: usize,
    text: &'t str,
    ledger: &mut SeparatorLedger,
) -> std::result::Result<Prepared<'t>, BudgetRefusal> {
    line_separators::walk_text(source, text, ledger)
}

/// Parse an in-memory YAML document with the same size, alias and expanded-node
/// guards as file reads, resolving merge keys. `path` labels errors; no file is read.
pub async fn parse_yaml_bytes(path: &Path, content: &[u8]) -> Result<serde_yaml_ng::Value> {
    parse_yaml_bytes_with(path, content, &YamlLimits::SHARED).await
}

/// [`parse_yaml_bytes`] under the ceilings of one reader (see [`YamlLimits`]).
///
/// A budget refusal is an [`Error::Serde`] whose source is a [`BudgetRefusal`].
pub async fn parse_yaml_bytes_with(
    path: &Path,
    content: &[u8],
    limits: &YamlLimits,
) -> Result<serde_yaml_ng::Value> {
    // The allowance is the worst the correction can hold for a text this long, not for the longest
    // the reader would take.
    let mut scratch = SeparatorLedger::for_source(content.len());
    #[cfg(test)]
    line_separator_tests::note_default_ledger(&scratch);
    parse_yaml_bytes_scratch(path, content, limits, &mut scratch).await
}

/// [`parse_yaml_bytes_with`] with the ledger that charges the raw NEL, LS and PS correction, so a
/// test can give it any allowance and read what it held.
pub async fn parse_yaml_bytes_scratch(
    path: &Path,
    content: &[u8],
    limits: &YamlLimits,
    scratch: &mut SeparatorLedger,
) -> Result<serde_yaml_ng::Value> {
    let entry_output = scratch.live_of(SeparatorTerm::Output);
    let result = parse_yaml_bytes_scratch_inner(path, content, limits, scratch, true).await;
    // Both a completed constructor and every early refusal have dropped their Prepared.
    scratch.release(
        SeparatorTerm::Output,
        scratch.live_of(SeparatorTerm::Output) - entry_output,
    );
    result
}

/// `prefix` is false only for a test that wants the full preparation first, the reference
/// the first attempt ([`guard_prefix`]) must agree with.
async fn parse_yaml_bytes_scratch_inner(
    path: &Path,
    content: &[u8],
    limits: &YamlLimits,
    scratch: &mut SeparatorLedger,
    prefix: bool,
) -> Result<serde_yaml_ng::Value> {
    // Source size and a non-expanding event fold precede construction. The
    // constructor uses that same safe parser and separately budgets its arena
    // and each expansion into a Value.
    if content.len() > limits.source_bytes {
        return Err(Error::serde(
            format!(
                "{} is {} bytes, over the {}-byte YAML limit",
                path.display(),
                content.len(),
                limits.source_bytes
            ),
            path,
            BudgetRefusal {
                rule: "bytes",
                limit: limits.source_bytes as u64,
                observed: content.len() as u64,
            },
        ));
    }
    // One owned copy, with raw NEL read as the LF libyaml reads it as and a raw LS or PS read as
    // libyaml reads it, or refused ([`line_separators`]). The size limit above was checked on the
    // bytes as they arrived. The private corrected spelling preserves their decoded semantics;
    // a compact spelling may retain LS/PS as literal data for the safe parser.
    let text = std::str::from_utf8(content).map_err(|err| {
        Error::io(
            format!("read {}", path.display()),
            path,
            std::io::Error::new(std::io::ErrorKind::InvalidData, err),
        )
    })?;
    // The source ceiling was applied above to the bytes as they arrived. Correction may spell them
    // longer, so the constructor is told the original length rather than measure its own text.
    let source_bytes = content.len();
    // A document the guard refuses on its first events, or accepts with no E50 region in it,
    // is read without the preparation pass that would lex every byte after those events.
    let ledger_before = scratch.clone();
    // Only under the default allowance, which holds every charge the full preparation can make
    // for a text this long, so that no memory refusal of the full preparation could have come
    // before the guard's. A ledger with less spare than that reads as it always has.
    let first = if prefix && scratch.spare() >= SeparatorLedger::allowance(text.len()) {
        guard_prefix(path, text, limits, scratch)?
    } else {
        None
    };
    let content = match first {
        Some(content) => content,
        None => {
            // Anything the first attempt could not settle (a region, a charge it could not
            // make, a raw LS or PS) is read from the beginning, exactly as before it.
            *scratch = ledger_before;
            let content =
                line_separators::read_text(text, limits.depth, scratch).map_err(|refusal| {
                    match &refusal.fault {
                        Some(fault) => fault_error(path, fault),
                        None => separator_error(path, refusal.budget),
                    }
                })?;
            // Keep the preliminary check: it refuses expansions before building the
            // temporary arena. Its state is dropped before the blocking constructor.
            content
                .charge_events(scratch)
                .map_err(|refusal| separator_error(path, refusal))?;
            guard_yaml(path, &content, limits)?;
            content
        }
    };
    // There is no timeout: blocking tasks cannot be cancelled. Bounds are
    // enforced by the decoder before it retains or expands source nodes.
    let owned_path = path.to_path_buf();
    let limits = *limits;
    let parsed = tokio::task::spawn_blocking(move || {
        decode::decode_corrected_value(&content, source_bytes, &limits).map_err(|fault| match fault
        {
            decode::Fault::Budget(refusal) => Error::serde(
                format!(
                    "{} is over a YAML budget: {refusal}{}",
                    owned_path.display(),
                    migration_notice(&refusal)
                ),
                &owned_path,
                refusal,
            ),
            decode::Fault::Yaml(err) => {
                Error::serde(format!("parse {}", owned_path.display()), &owned_path, err)
            }
        })
    })
    .await;

    let mut value: serde_yaml_ng::Value = match parsed {
        Ok(result) => result?,
        Err(join_err) => {
            return Err(Error::other(format!(
                "parsing {} panicked: {join_err}",
                path.display()
            )));
        }
    };
    // YAML 1.1 resolves `<<`; serde_yaml_ng does not until
    // asked. Unconditional: it is a no-op on every document
    // ORCH itself writes.
    value.apply_merge().map_err(|err| {
        Error::serde(format!("apply merge keys in {}", path.display()), path, err)
    })?;
    scratch.release(
        SeparatorTerm::Parser,
        scratch.live_of(SeparatorTerm::Parser),
    );
    scratch.release(
        SeparatorTerm::Frames,
        scratch.live_of(SeparatorTerm::Frames),
    );
    scratch.release(
        SeparatorTerm::Scalar,
        scratch.live_of(SeparatorTerm::Scalar),
    );
    Ok(value)
}

/// The shared reader's first attempt at `text`: its [`Prepared`] value if the guard accepted
/// it on the parser's own reading, the guard's refusal if the guard refused it, and `None`
/// if only the full preparation can judge it ([`prepared::Stop::Prepare`]).
///
/// The parser reads the canonical text and the E50 locator follows one event behind
/// ([`Prepared::prefix_events`]), so a document refused at an early event is refused having
/// lexed little past it. Every event that starts before the first region is the one the
/// prepared adapter gives, so the refusal is the one the full preparation would reach.
fn guard_prefix(
    path: &Path,
    text: &str,
    limits: &YamlLimits,
    scratch: &mut SeparatorLedger,
) -> Result<Option<Prepared<'static>>> {
    // A charge the text's own preparation would not make, or one it could not afford, is the
    // full preparation's to judge: it makes the real ones, so no refusal is invented here.
    let Ok(Some(content)) = line_separators::read_text_unprepared(text, scratch) else {
        return Ok(None);
    };
    if content.charge_events(scratch).is_err() {
        return Ok(None);
    }
    if let Some(reason) = content.text_fault() {
        return Err(text_fault_error(path, reason));
    }
    Ok(guard_events(path, content.prefix_events(), limits)?.map(|_| content))
}

fn strict_yaml_error(path: &Path, err: &Error) -> Error {
    let invalid = |reason: &str| Error::invalid_arguments(format!("{}: {reason}", path.display()));
    match err {
        Error::Serde { source, .. } => match source.downcast_ref::<BudgetRefusal>() {
            Some(refusal) if refusal.rule == LINE_BREAK_RULE => invalid(SEPARATOR_REFUSAL),
            Some(refusal) => invalid(&format!(
                "invalid YAML (check duplicate keys and alias/node limits): budget {refusal}{}",
                migration_notice(refusal)
            )),
            None => invalid("invalid YAML (check duplicate keys and alias/node limits)"),
        },
        _ => invalid("invalid YAML (check duplicate keys and alias/node limits)"),
    }
}

/// Strict definition documents add JSON compatibility to the legacy guarded
/// parser, without changing legacy config/entity reads.
pub async fn parse_definition_yaml_bytes(path: &Path, content: &[u8]) -> Result<serde_json::Value> {
    let mut walk = SeparatorLedger::for_source(content.len());
    let mut read = SeparatorLedger::for_source(content.len());
    #[cfg(test)]
    line_separator_tests::note_default_ledger(&walk);
    parse_definition_yaml_bytes_scratch(path, content, &mut walk, &mut read).await
}

/// [`parse_definition_yaml_bytes`] with the ledger of its preliminary walk and the ledger of the
/// shared read that follows (the two are never live together), so a test can give either any
/// allowance and read what it held.
pub async fn parse_definition_yaml_bytes_scratch(
    path: &Path,
    content: &[u8],
    walk: &mut SeparatorLedger,
    read: &mut SeparatorLedger,
) -> Result<serde_json::Value> {
    use saphyr_parser::Event;
    let invalid = |reason: &str| Error::invalid_arguments(format!("{}: {reason}", path.display()));
    if content.len() > MAX_YAML_READ_SIZE {
        return Err(invalid("document exceeds 1 MiB"));
    }
    let text = std::str::from_utf8(content).map_err(|_| invalid("expected UTF-8"))?;
    // The preliminary walk's state (its name table above all) ends with this block,
    // before the decoder below builds anything: a strict read does not hold a table
    // sized by the document across the value it goes on to build.
    let checked = (|| -> Result<()> {
        // The same NEL-as-LF text the guarded parse below reads, so the two walks cannot
        // see different line structure. A NEL makes this an owned copy of at most the
        // source's size; it is a ledger term of its own ([`canonical_line_breaks`]) and
        // ends with this block, so it is never held beside the guarded parse's copy. A raw
        // LS or PS is left as it stands: the walk reads the same events either way, and the
        // guarded parse below corrects it or refuses it.
        let text = walk_text(content.len(), text, walk)
            .map_err(|refusal| invalid(&refusal.to_string()))?;
        let prepared = text;
        if let Some(reason) = prepared.text_fault() {
            return Err(invalid(reason));
        }
        let text = prepared.canonical();
        let mut depth = 0usize;
        let mut documents = 0usize;
        // The guarded parse below refuses a repeated anchor name too; checking here
        // as well lets the refusal say so instead of the generic message that follows.
        // A text that holds a raw LS or PS and does not parse is refused by name: the parse
        // may be failing at the very break libyaml reads and the safe parser does not.
        let separator = has_line_separator(text);
        for event in prepared.checked_events() {
            let (event, _, _) = event.map_err(|error| match error {
                _ if separator => invalid(SEPARATOR_REFUSAL),
                EventError::Parser(_) => invalid("invalid YAML document"),
                EventError::Policy(fault) => invalid(&fault.to_string()),
            })?;
            match event {
                Event::DocumentStart(_) => {
                    documents += 1;
                    if documents > 1 {
                        return Err(invalid("expected exactly one YAML document"));
                    }
                }
                Event::Scalar(_, _, _, Some(_)) => {
                    return Err(invalid("explicit YAML tags are not allowed"));
                }
                Event::SequenceStart(_, tag) | Event::MappingStart(_, tag) => {
                    if tag.is_some() {
                        return Err(invalid("explicit YAML tags are not allowed"));
                    }
                    depth += 1;
                    if depth > 64 {
                        return Err(invalid("document depth exceeds 64"));
                    }
                }
                Event::SequenceEnd | Event::MappingEnd => depth = depth.saturating_sub(1),
                _ => {}
            }
        }
        Ok(())
    })();
    // Success or refusal has dropped the walk's copy, parser and name table.
    walk.end_walk();
    checked?;
    let value = parse_yaml_bytes_scratch(path, content, &YamlLimits::STRICT, read)
        .await
        .map_err(|err| strict_yaml_error(path, &err))?;
    fn convert(
        value: serde_yaml_ng::Value,
        depth: usize,
    ) -> std::result::Result<serde_json::Value, &'static str> {
        use serde_json::Value as Json;
        use serde_yaml_ng::Value as Yaml;
        if depth > 64 {
            return Err("document depth exceeds 64");
        }
        Ok(match value {
            Yaml::Null => Json::Null,
            Yaml::Bool(value) => Json::Bool(value),
            Yaml::String(value) => Json::String(value),
            Yaml::Number(value) => {
                if let Some(n) = value.as_i64() {
                    Json::from(n)
                } else if let Some(n) = value.as_u64() {
                    Json::from(n)
                } else {
                    Json::Number(
                        serde_json::Number::from_f64(value.as_f64().ok_or("invalid number")?)
                            .ok_or("nonfinite number")?,
                    )
                }
            }
            Yaml::Sequence(items) => Json::Array(
                items
                    .into_iter()
                    .map(|v| convert(v, depth + 1))
                    .collect::<std::result::Result<_, _>>()?,
            ),
            Yaml::Mapping(map) => {
                let mut result = serde_json::Map::new();
                for (key, value) in map {
                    let Yaml::String(key) = key else {
                        return Err("mapping keys must be strings");
                    };
                    result.insert(key, convert(value, depth + 1)?);
                }
                Json::Object(result)
            }
            Yaml::Tagged(_) => return Err("explicit YAML tags are not allowed"),
        })
    }
    convert(value, 0).map_err(invalid)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn alias_events(content: &str) -> usize {
        use saphyr_parser::{Event, Parser};

        Parser::new_from_str(content)
            .map(|event| event.expect("valid YAML").0)
            .filter(|event| matches!(event, Event::Alias(_)))
            .count()
    }
    #[tokio::test]
    async fn document_end_before_first_document_is_syntax() {
        let mut accepted = Vec::new();
        for input in [
            "...\n",
            "# c\n...\n# d\n",
            "...\n...\n",
            "... # c\n",
            "...\n\n\n",
            "...\n---\n",
            "\u{feff}...\n",
            "...\nk: v\n",
            "...\n---\nk: v\n",
            "...\nhello\n",
            "...\n...\n---\nk: v\n",
            "\u{feff}...\n---\nk: v\n",
            "# c\n...\n--- {k: v}\n",
            "...",
            "...\t# c\n",
            "...\r\n",
            "...\u{85}",
        ] {
            // The lexer reads the canonical text, in which a raw NEL is the LF libyaml reads.
            let canonical = canonical_line_breaks(input);
            let lexed = AnchorNames::new(&canonical).lex_to(canonical.chars().count());
            assert!(
                // A leading mark is the readers' [`prepare_text`] to refuse, not the lexer's.
                matches!(lexed, Err(AnchorFault::Syntax(_)))
                    || (input.starts_with('\u{feff}') && prepare_text(&canonical).is_err()),
                "lexer did not report syntax: {input:?}"
            );
            if parse_yaml_bytes(Path::new("doc.yml"), input.as_bytes())
                .await
                .is_ok()
            {
                accepted.push(input);
            }
        }
        assert!(
            accepted.is_empty(),
            "accepted leading document ends: {accepted:?}"
        );
    }

    #[tokio::test]
    async fn invalid_legacy_syntax_cannot_become_a_default_config() {
        for input in [
            "\t{}\n",
            "\tproject: {name: p}\n",
            "\u{b}{}\n",
            "\u{1b}{}\n",
            "\u{feff}\t{}\n",
        ] {
            assert!(
                parse_yaml_bytes(Path::new("config.yml"), input.as_bytes())
                    .await
                    .is_err(),
                "invalid legacy syntax was accepted: {input:?}"
            );
        }
    }

    #[tokio::test]
    async fn yaml_bytes_resolve_merge_keys_without_reading_a_file() {
        let path = Path::new("buffer.yml");
        let value = parse_yaml_bytes(path, b"defaults: &d {a: 1}\nchild: {<<: *d, b: 2}\n")
            .await
            .unwrap();
        assert_eq!(value["child"]["a"].as_u64(), Some(1));
        assert_eq!(value["child"]["b"].as_u64(), Some(2));
    }

    #[tokio::test]
    async fn yaml_bytes_reject_oversized_input_before_parsing() {
        let err = parse_yaml_bytes(Path::new("buffer.yml"), &vec![b'x'; MAX_YAML_READ_SIZE + 1])
            .await
            .expect_err("over the size cap");
        assert!(err.to_string().contains("1048576-byte YAML limit"), "{err}");
    }

    #[tokio::test]
    async fn yaml_bytes_reject_invalid_utf8_with_the_source_name() {
        let err = parse_yaml_bytes(Path::new("buffer.yml"), &[0xff])
            .await
            .expect_err("not UTF-8");
        assert!(err.to_string().contains("read buffer.yml"), "{err}");
    }

    #[tokio::test]
    async fn yaml_bytes_enforce_the_alias_cap() {
        let doc = format!(
            "a: &a 1\nlist:\n{}",
            "  - *a\n".repeat(MAX_YAML_ALIASES + 1)
        );
        let err = parse_yaml_bytes(Path::new("buffer.yml"), doc.as_bytes())
            .await
            .expect_err("over the alias cap");
        assert!(
            err.to_string()
                .contains("YAML aliases, over the limit of 64"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn yaml_bytes_enforce_the_expanded_node_budget() {
        // Just over the budget, so a break check remains safe without the guard.
        let doc = format!(
            "a: &a [{}]\nlist:\n{}",
            vec!["1"; 3500].join(","),
            "  - *a\n".repeat(60)
        );
        assert!(doc.len() < MAX_YAML_READ_SIZE);
        assert!(alias_events(&doc) <= MAX_YAML_ALIASES);
        let err = parse_yaml_bytes(Path::new("buffer.yml"), doc.as_bytes())
            .await
            .expect_err("over the node budget");
        assert!(err.to_string().contains("expands to at least"), "{err}");
    }

    #[test]
    fn the_alias_cap_counts_across_documents() {
        let doc = format!(
            "a: &a 1\nl: [{}]\n---\nb: &b 2\nl: [{}]\n",
            vec!["*a"; 32].join(","),
            vec!["*b"; 33].join(",")
        );
        let err = expanded_node_count(Path::new("stream.yml"), &doc).expect_err("65 across stream");
        assert!(
            err.to_string()
                .contains("YAML aliases, over the limit of 64")
        );
    }

    #[test]
    fn alias_65_is_refused_before_a_large_suffix_is_walked() {
        let path = Path::new("suffix.yml");
        let mut doc = format!("a: &a 1\nl: [{}]\n", vec!["*a"; 65].join(","));
        for n in 0..30_000 {
            doc.push_str(&format!("k{n}: a plain scalar value here\n"));
        }
        // An invalid tail must also remain unseen: this proves early stopping
        // without relying solely on the timing assertion above.
        doc.push_str("invalid: [\n");
        let err = expanded_node_count(path, &doc).expect_err("stop at alias 65");
        assert!(
            err.to_string()
                .contains("YAML aliases, over the limit of 64")
        );
    }
    // ── Anchor names (E42 R-2) ────────────────────────────────────────────────
    //
    // The pinned parser's own name table is the oracle. `Parser` derives `Debug`,
    // and its `anchors` map prints there; it is read at each anchored event so a
    // redefinition that overwrites an entry is still seen. This is test-only: no
    // product path reads a `Debug` string.

    /// Parse the `anchors: {"name": id, ...}` map out of a `Parser`'s `Debug` text.
    fn debug_anchor_map(dbg: &str) -> Vec<(String, usize)> {
        let at = dbg.rfind("anchors: {").expect("anchors field") + "anchors: {".len();
        let mut chars = dbg[at..].chars().peekable();
        let mut out = Vec::new();
        loop {
            match chars.next().expect("closing brace") {
                '}' => return out,
                ',' | ' ' => {}
                '"' => {
                    let mut name = String::new();
                    loop {
                        match chars.next().expect("closing quote") {
                            '"' => break,
                            '\\' => match chars.next().expect("escape") {
                                'n' => name.push('\n'),
                                'r' => name.push('\r'),
                                't' => name.push('\t'),
                                '0' => name.push('\0'),
                                quoted @ ('\\' | '"' | '\'') => name.push(quoted),
                                'u' => {
                                    assert_eq!(chars.next(), Some('{'));
                                    let hex: String =
                                        chars.by_ref().take_while(|c| *c != '}').collect();
                                    name.push(
                                        char::from_u32(u32::from_str_radix(&hex, 16).unwrap())
                                            .unwrap(),
                                    );
                                }
                                other => panic!("unknown escape {other}"),
                            },
                            c => name.push(c),
                        }
                    }
                    assert_eq!(chars.next(), Some(':'));
                    assert_eq!(chars.next(), Some(' '));
                    let mut digits = String::new();
                    while let Some(c) = chars.peek().copied().filter(char::is_ascii_digit) {
                        digits.push(c);
                        chars.next();
                    }
                    out.push((name, digits.parse().unwrap()));
                }
                other => panic!("unexpected {other:?} in the anchor map"),
            }
        }
    }

    /// `StrInput` with a `Debug` impl, which the parser needs in order to print
    /// its name table. Every method is the real input's, so the wrapped parser
    /// emits what `Parser::new_from_str` does; [`oracle`] asserts that it does.
    struct DebugInput<'a>(saphyr_parser::StrInput<'a>);

    impl std::fmt::Debug for DebugInput<'_> {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("DebugInput")
        }
    }

    impl saphyr_parser::Input for DebugInput<'_> {
        fn lookahead(&mut self, count: usize) {
            self.0.lookahead(count)
        }
        fn buflen(&self) -> usize {
            self.0.buflen()
        }
        fn bufmaxlen(&self) -> usize {
            self.0.bufmaxlen()
        }
        fn buf_is_empty(&self) -> bool {
            self.0.buf_is_empty()
        }
        fn raw_read_ch(&mut self) -> char {
            self.0.raw_read_ch()
        }
        fn raw_read_non_breakz_ch(&mut self) -> Option<char> {
            self.0.raw_read_non_breakz_ch()
        }
        fn skip(&mut self) {
            self.0.skip()
        }
        fn skip_n(&mut self, count: usize) {
            self.0.skip_n(count)
        }
        fn peek(&self) -> char {
            self.0.peek()
        }
        fn peek_nth(&self, n: usize) -> char {
            self.0.peek_nth(n)
        }
        fn peek_opt(&self) -> Option<char> {
            self.0.peek_opt()
        }
        fn look_ch(&mut self) -> char {
            self.0.look_ch()
        }
        fn next_char_is(&self, c: char) -> bool {
            self.0.next_char_is(c)
        }
        fn nth_char_is(&self, n: usize, c: char) -> bool {
            self.0.nth_char_is(n, c)
        }
        fn next_2_are(&self, c1: char, c2: char) -> bool {
            self.0.next_2_are(c1, c2)
        }
        fn next_3_are(&self, c1: char, c2: char, c3: char) -> bool {
            self.0.next_3_are(c1, c2, c3)
        }
        fn next_is_document_indicator(&self) -> bool {
            self.0.next_is_document_indicator()
        }
        fn next_is_document_start(&self) -> bool {
            self.0.next_is_document_start()
        }
        fn next_is_document_end(&self) -> bool {
            self.0.next_is_document_end()
        }
        fn skip_ws_to_eol(
            &mut self,
            skip_tabs: saphyr_parser::input::SkipTabs,
        ) -> (
            usize,
            std::result::Result<saphyr_parser::input::SkipTabs, &'static str>,
        ) {
            self.0.skip_ws_to_eol(skip_tabs)
        }
        fn next_can_be_plain_scalar(&self, in_flow: bool) -> bool {
            self.0.next_can_be_plain_scalar(in_flow)
        }
        fn next_is_blank_or_break(&self) -> bool {
            self.0.next_is_blank_or_break()
        }
        fn next_is_blank_or_breakz(&self) -> bool {
            self.0.next_is_blank_or_breakz()
        }
        fn next_is_blank(&self) -> bool {
            self.0.next_is_blank()
        }
        fn next_is_break(&self) -> bool {
            self.0.next_is_break()
        }
        fn next_is_breakz(&self) -> bool {
            self.0.next_is_breakz()
        }
        fn next_is_z(&self) -> bool {
            self.0.next_is_z()
        }
        fn next_is_flow(&self) -> bool {
            self.0.next_is_flow()
        }
        fn next_is_digit(&self) -> bool {
            self.0.next_is_digit()
        }
        fn next_is_alpha(&self) -> bool {
            self.0.next_is_alpha()
        }
        fn skip_while_non_breakz(&mut self) -> usize {
            self.0.skip_while_non_breakz()
        }
        fn skip_while_blank(&mut self) -> usize {
            self.0.skip_while_blank()
        }
        fn fetch_while_is_alpha(&mut self, out: &mut String) -> usize {
            self.0.fetch_while_is_alpha(out)
        }
        fn fetch_while_is_yaml_non_space(&mut self, out: &mut String) -> usize {
            self.0.fetch_while_is_yaml_non_space(out)
        }
    }

    /// The generators' seed: fixed, so every run checks the same corpus, unless
    /// `ORCH_ANCHOR_DIFF_SEED` asks for another for a one-off campaign.
    fn seed(default: u64) -> u64 {
        std::env::var("ORCH_ANCHOR_DIFF_SEED")
            .ok()
            .and_then(|n| n.parse().ok())
            .filter(|n| *n != 0)
            .unwrap_or(default)
    }

    /// What the parser did with a text: each anchor definition's `(id, name,
    /// document)` in event order, and whether the stream parsed to its end.
    fn oracle(text: &str) -> (Vec<(usize, String, usize)>, bool) {
        use saphyr_parser::{Event, Parser, StrInput};
        let mut parser = Parser::new(DebugInput(StrInput::new(text)));
        // The wrapped parser must be the real one: same events, same spans, same
        // end (an error is compared by its text).
        // The parser is not fused: after an error it keeps returning errors, so each
        // run stops at its first.
        fn events<T: saphyr_parser::Input>(
            parser: Parser<'_, T>,
        ) -> Vec<std::result::Result<(Event<'_>, Span), String>> {
            let mut out = Vec::new();
            for item in parser {
                let failed = item.is_err();
                out.push(item.map_err(|e| e.to_string()));
                if failed {
                    break;
                }
            }
            out
        }
        let wrapped = events(Parser::new(DebugInput(StrInput::new(text))));
        let real = events(Parser::new_from_str(text));
        assert_eq!(wrapped, real, "wrapped input diverged on {text:?}");
        let mut defs = Vec::new();
        let mut document = 0;
        loop {
            let (event, _) = match parser.next() {
                None => return (defs, true),
                Some(Err(_)) => return (defs, false),
                Some(Ok(pair)) => pair,
            };
            let id = match event {
                Event::DocumentStart(_) => {
                    document += 1;
                    0
                }
                Event::Scalar(_, _, id, _)
                | Event::SequenceStart(id, _)
                | Event::MappingStart(id, _) => id,
                _ => 0,
            };
            if id != 0 {
                let map = debug_anchor_map(&format!("{parser:?}"));
                let name = map
                    .iter()
                    .find(|(_, v)| *v == id)
                    .unwrap_or_else(|| panic!("id {id} not in {map:?} for {text:?}"))
                    .0
                    .clone();
                defs.push((id, name, document));
            }
        }
    }

    #[derive(Default)]
    struct Verdict {
        /// Names the lexer matched, in event order.
        names: Vec<String>,
        fault: Option<AnchorFault>,
        stats: AnchorStats,
    }

    fn lex(text: &str) -> Verdict {
        use saphyr_parser::Parser;
        let mut guard = AnchorNames::new(text);
        let mut verdict = Verdict::default();
        for event in Parser::new_from_str(text) {
            let Ok((event, span)) = event else { break };
            match guard.observe(&event, span) {
                Ok(Some(name)) => verdict.names.push(name.to_owned()),
                Ok(None) => {}
                Err(fault) => {
                    verdict.fault = Some(fault);
                    break;
                }
            }
        }
        verdict.stats = guard.stats();
        verdict
    }

    /// The first definition (by event order) whose name an earlier one of its own
    /// document already used.
    fn first_repeat(defs: &[(usize, String, usize)]) -> Option<usize> {
        defs.iter()
            .enumerate()
            .position(|(i, (_, name, doc))| defs[..i].iter().any(|(_, n, d)| n == name && d == doc))
    }

    /// The differential check: the lexer's names are the parser's, and it refuses
    /// a repeat exactly at the first repeated name and never lets one pass.
    ///
    /// With `strict`, the lexer must also stay in step with the parser on every
    /// document. Without it, losing step ([`AnchorFault::Unaligned`]) is allowed,
    /// because it fails closed: the document is refused, and nothing it named
    /// before that point was wrong. Returns whether the stream parsed to its
    /// end, how many definitions the parser's table holds, and whether the
    /// lexer lost step.
    fn agree(text: &str, strict: bool) -> (bool, usize, bool) {
        let (defs, completed) = oracle(text);
        let verdict = lex(text);
        let repeat = first_repeat(&defs);
        let seen = verdict.names.len();
        for (i, name) in verdict.names.iter().enumerate() {
            assert_eq!(name, &defs[i].1, "definition {i} in {text:?}");
        }
        let mut unaligned = false;
        match (&verdict.fault, repeat) {
            (None, None) => {
                if completed {
                    assert_eq!(seen, defs.len(), "definitions seen in {text:?}");
                }
            }
            (Some(AnchorFault::Repeated { name, cut }), Some(at)) => {
                assert_eq!(seen, at, "refused at the wrong definition in {text:?}");
                assert!(!cut);
                assert_eq!(name, &defs[at].1, "{text:?}");
            }
            // A name outside `[0-9A-Za-z_-]` or a `%TAG` line is refused outright,
            // whatever else the document holds; what the lexer matched before that
            // point was still right (checked above).
            (Some(AnchorFault::Name | AnchorFault::Directive), _) => {}
            (Some(AnchorFault::Syntax(_)), _) => {
                assert!(
                    serde_yaml_ng::from_str::<serde_yaml_ng::Value>(text).is_err(),
                    "syntax refusal must preserve a baseline refusal: {text:?}"
                );
            }
            (Some(AnchorFault::Unaligned), _) if !strict => unaligned = true,
            (fault, repeat) => panic!(
                "lexer {fault:?} but the parser's table repeats at {repeat:?} in {text:?} \
                 (definitions {defs:?})"
            ),
        }
        (completed, defs.len(), unaligned)
    }

    #[test]
    fn the_lexer_agrees_with_the_parsers_name_table_on_a_hand_corpus() {
        let corpus: &[&str] = &[
            // Plain definitions and aliases.
            "a: &x 1\nb: *x\n",
            "&x a: 1\nb: *x\n",
            "&x\na: 1\n",
            "a: &x\nb: &y\n",
            "k: &x\n  # c\n  - 1\n",
            "k: &x\nj: 2\n",
            "- &x [1]\n- &y !!str foo\n- !!str &z foo\n- *x\n",
            "- &a x\n- &b !!int 3\n- &c\n- *c\n",
            "&m\n&k key: v\n",
            "&m\n&k key: v\nj: *m\n",
            // Collections, flow and block, with the property on the collection.
            "a: &x [1, &y 2, *x]\n",
            "a: &x {b: &y 1, &z c: 2}\nd: *z\n",
            "[&a x, &b {c: &c d}, &e [&f g]]\n",
            "{ &x a: &y b }\n",
            "{\"a\":&x 1, \"b\":*x}\n",
            "? &k a\n: &v b\n",
            "? &a\n: &b\n",
            "a: &x\n- 1\n- 2\n",
            "a: &x !!seq\n- 1\n",
            // Anchor-looking text that is not a definition.
            "a: plain &y text\n  &cont more\nb: &k 2\n",
            "a: \"q &y\"\nb: &w 'it''s &v'\n",
            "a: |\n  text &y\n  more &z\nb: &t >-\n  folded &u\nc: 1\n",
            "- |\n\n  text &y\n- >2\n    z &q\n",
            "a: &x |+\n\nb: 1\n",
            "a: 1 # &c\nb: &d 2 # &e\n# &f\n",
            "# &lead\n--- # &c1\n&a x # &c2\n",
            "a: x&y\nb: &z q&r\nc: *z\n",
            "a: &a&b 1\nb: *a&b\n",
            "a: &a:b 1\nc: &a#b 2\nd: *a:b\n",
            "a: !<tag:x&y> &q v\nb: *q\n",
            "a: !e&x v\n",
            "\"&x\": &y 1\n'&z': *y\n",
            "k: &x 'a &y'\nj: [\"&z\", &w 1]\n",
            // Repeats.
            "a: &x 1\nb: &x 2\n",
            "a: &x 1\nb: &x 2\nc: &y 3\nd: *x\n",
            "a: &x 1\nb: *x\nc: &x 2\nd: *x\n",
            "- &x [1]\n- &x [2]\n",
            "&x a: &x 1\n",
            "a: &x [&x 1]\n",
            "a: &x\nb: &x\n",
            "{&x a: &x b}\n",
            "a: &é😀 1\nb: &é😀 2\n",
            "a: &é😀 1\nb: &é 2\nc: *é😀\n",
            "a: &x 1\nb: &X 2\nc: *X\nd: *x\n",
            "k: !!str &x v\nj: &x !!str w\n",
            "a: &x 1\n# &x\nb: 'x &x'\n",
            // Documents.
            "a: &x 1\n---\nb: &x 2\n",
            "a: &x 1\nb: &x 2\n---\nc: &y 3\n",
            "a: &x 1\n...\n%YAML 1.2\n--- &c x\n",
            "---\n- a\n...\n---\n- &z b\n",
            "%YAML 1.2\n--- &d !!map\na: &x 1 # &c\n...\n",
            "%FOO &x bar\n--- &x a\n",
            "%YAML 1.2 # &x\n--- &x a\n",
            "a: 1\n--- &b\n x: y\n",
            "a: &x 1\n--- &x\n x: y\n",
            "--- &x a\n--- &x b\n",
            // Spacing, breaks and non-ASCII.
            "a: &x\r\nb: &y\r\n",
            "a: \"éé\"\nb: &x 1\nc: &é😀 2\n",
            "\u{feff}a: &x 1\nb: *x\n",
            "a:\t&x 1\n",
            "key: &x\n\n\n  v\n",
            // Merges.
            "d: &d {a: 1}\nc: {<<: *d, b: 2}\n",
            "d: &d {a: 1}\ne: &e {z: 1}\nc: {<<: [*d, *e], b: 2}\n",
            "d: &d {a: 1}\nc: &c {<<: *d, b: 2}\nf: {<<: *c}\n",
            // Degenerate streams.
            "",
            "# only &x a comment\n",
            "--- \n",
            "&x\n",
            "a: &x\n",
        ];
        let mut anchored = 0;
        for text in corpus {
            let (_, defs, _) = agree(text, true);
            anchored += usize::from(defs > 0);
        }
        assert!(anchored > 45, "only {anchored} documents held an anchor");
    }

    #[test]
    fn the_lexer_agrees_with_the_parser_on_generated_documents() {
        /// A small deterministic generator (xorshift): no dependency, same corpus
        /// every run.
        struct Rng(u64);
        impl Rng {
            fn next(&mut self) -> u64 {
                self.0 ^= self.0 << 13;
                self.0 ^= self.0 >> 7;
                self.0 ^= self.0 << 17;
                self.0
            }
            fn below(&mut self, n: usize) -> usize {
                (self.next() % n as u64) as usize
            }
            fn pick<'a>(&mut self, of: &[&'a str]) -> &'a str {
                of[self.below(of.len())]
            }
        }
        const NAMES: [&str; 8] = ["x", "y", "z", "w", "é", "a:b", "a#b", "x1"];
        const PLAIN: [&str; 6] = ["v", "two words", "q&r", "has &x inside", "a #b", "é"];
        const QUOTED: [&str; 4] = ["\"q &x\"", "'s &y'", "\"\"", "'it''s &z'"];
        const TAGS: [&str; 4] = ["!!str", "!t", "!<t:&x>", "!e!a"];
        const COMMENTS: [&str; 3] = [" # &c", " # c &x", ""];

        struct Gen<'r> {
            rng: &'r mut Rng,
            names: usize,
            defined: Vec<usize>,
        }
        impl Gen<'_> {
            fn props(&mut self) -> String {
                let mut out = String::new();
                let anchor = (self.rng.below(3) == 0).then(|| {
                    let n = self.rng.below(self.names);
                    self.defined.push(n);
                    format!(" &{}", NAMES[n])
                });
                let tag = (self.rng.below(8) == 0).then(|| format!(" {}", self.rng.pick(&TAGS)));
                match (anchor, tag, self.rng.below(2)) {
                    (Some(a), Some(t), 0) => out.push_str(&(a + &t)),
                    (Some(a), Some(t), _) => out.push_str(&(t + &a)),
                    (a, t, _) => {
                        out.push_str(&a.unwrap_or_default());
                        out.push_str(&t.unwrap_or_default());
                    }
                }
                out
            }
            fn scalar(&mut self) -> String {
                match self.rng.below(4) {
                    0 => self.rng.pick(&QUOTED).to_owned(),
                    _ => self.rng.pick(&PLAIN).to_owned(),
                }
            }
            fn alias(&mut self) -> Option<String> {
                if self.defined.is_empty() {
                    return None;
                }
                let n = self.defined[self.rng.below(self.defined.len())];
                Some(format!("*{}", NAMES[n]))
            }
            fn flow(&mut self, depth: usize) -> String {
                let props = self.props();
                let items = self.rng.below(4);
                let mut parts = Vec::new();
                let map = self.rng.below(2) == 0;
                for _ in 0..items {
                    let value = match self.rng.below(5) {
                        0 if depth < 3 => self.flow(depth + 1),
                        1 => self.alias().unwrap_or_else(|| "n".into()),
                        _ => {
                            let p = self.props();
                            format!("{}{}", p.trim_start(), if p.is_empty() { "" } else { " " })
                                + &self.scalar()
                        }
                    };
                    if map {
                        let k = self.rng.pick(&["k", "&x kk", "\"j\""]);
                        parts.push(format!("{k}: {value}"));
                    } else {
                        parts.push(value);
                    }
                }
                let (open, close) = if map { ('{', '}') } else { ('[', ']') };
                format!(
                    "{}{}{open}{}{close}",
                    props.trim_start(),
                    if props.is_empty() { "" } else { " " },
                    parts.join(", ")
                )
            }
            /// A node after an indicator; collections go on the following lines.
            fn node(&mut self, indent: usize, depth: usize) -> String {
                let pad = " ".repeat(indent);
                match self.rng.below(9) {
                    0 | 1 if depth < 3 => {
                        let props = self.props();
                        let mut out = format!("{props}{}", self.rng.pick(&COMMENTS));
                        for _ in 0..1 + self.rng.below(3) {
                            let key = self.key();
                            let value = self.node(indent + 2, depth + 1);
                            out.push_str(&format!("\n{pad}{key}:{value}"));
                        }
                        out
                    }
                    2 if depth < 3 => {
                        let props = self.props();
                        let mut out = format!("{props}{}", self.rng.pick(&COMMENTS));
                        for _ in 0..1 + self.rng.below(3) {
                            let value = self.node(indent + 2, depth + 1);
                            out.push_str(&format!("\n{pad}-{value}"));
                        }
                        out
                    }
                    3 => format!(" {}", self.flow(0)),
                    4 => match self.alias() {
                        Some(alias) => format!(" {alias}"),
                        None => String::new(),
                    },
                    5 => {
                        let props = self.props();
                        let style = self.rng.pick(&["|", ">", "|-", ">+", "|2"]);
                        format!(
                            "{props} {style}{}\n{pad}  line &x one\n{pad}  &y two\n{pad}   three",
                            self.rng.pick(&COMMENTS)
                        )
                    }
                    6 => self.props() + self.rng.pick(&COMMENTS),
                    _ => {
                        let props = self.props();
                        format!("{props} {}{}", self.scalar(), self.rng.pick(&COMMENTS))
                    }
                }
            }
            fn key(&mut self) -> String {
                let props = self.props();
                let key = self.rng.pick(&["k", "j", "\"q\"", "'s'"]);
                format!(
                    "{}{}{key}",
                    props.trim_start(),
                    if props.is_empty() { "" } else { " " }
                )
            }
            fn document(&mut self) -> String {
                let mut out = String::new();
                if self.rng.below(4) == 0 {
                    out.push_str("%YAML 1.2\n---");
                } else if self.rng.below(4) == 0 {
                    out.push_str("---");
                }
                if self.rng.below(5) == 0 {
                    out.push_str(self.rng.pick(&[" # &lead", " # lead"]));
                }
                // A root block mapping, so the node is at column zero.
                let mut body = String::new();
                for _ in 0..1 + self.rng.below(4) {
                    let key = self.key();
                    let value = self.node(2, 0);
                    body.push_str(&format!("\n{key}:{value}"));
                }
                out.push_str(&body);
                out.push('\n');
                out
            }
        }

        let mut rng = Rng(seed(0x9e37_79b9_7f4a_7c15));
        let (mut completed, mut anchored, mut repeats, mut total) = (0, 0, 0, 0);
        // `ORCH_ANCHOR_DIFF_ROUNDS` widens the campaign for a one-off run; the
        // default is the corpus every run checks.
        let rounds: usize = std::env::var("ORCH_ANCHOR_DIFF_ROUNDS")
            .ok()
            .and_then(|n| n.parse().ok())
            .unwrap_or(6000);
        for round in 0..rounds {
            let names = 1 + rng.below(NAMES.len());
            let mut g = Gen {
                rng: &mut rng,
                names,
                defined: Vec::new(),
            };
            let mut text = g.document();
            if round % 5 == 0 {
                let mut g = Gen {
                    rng: &mut rng,
                    names,
                    defined: Vec::new(),
                };
                text.push_str(if round % 10 == 0 { "...\n" } else { "" });
                text.push_str(&g.document());
            }
            let (done, defs, _) = agree(&text, true);
            total += 1;
            completed += usize::from(done);
            anchored += usize::from(done && defs > 0);
            repeats += usize::from(done && first_repeat(&oracle(&text).0).is_some());
        }
        // The corpus must exercise the thing: enough documents that parse and
        // hold anchors, and enough that repeat a name.
        let scale = rounds / 6000;
        assert!(
            completed > 1500 * scale.max(1),
            "only {completed} of {total} parsed"
        );
        assert!(
            anchored > 1000 * scale.max(1),
            "only {anchored} parsed and held an anchor"
        );
        assert!(
            repeats > 300 * scale.max(1),
            "only {repeats} repeated a name"
        );
    }

    #[test]
    fn the_lexer_never_names_a_wrong_anchor_in_token_soup() {
        // Mostly invalid YAML. Whatever the parser accepts before it gives up,
        // the lexer must have the same names for, and it must neither claim a repeat
        // the table does not have nor miss one it does. It may lose step with the
        // parser on the odd document (the parser accepts some malformed comments,
        // for instance `"k":# c` in a flow mapping), and then it refuses.
        const PIECES: [&str; 40] = [
            "a: ",
            "- ",
            "? ",
            ": ",
            "&x ",
            "&y ",
            "&x",
            "&é ",
            "&a:b ",
            "*x ",
            "*y",
            "[",
            "]",
            "{",
            "}",
            ", ",
            "\n",
            "\n  ",
            "\n    ",
            " ",
            "\"q &x\"",
            "'s &y'",
            "plain &z",
            "|\n  &x\n",
            ">-\n  &y\n",
            "# &x c\n",
            "!!str ",
            "!<t:&x> ",
            "---\n",
            "...\n",
            "%YAML 1.2\n",
            "1",
            "k",
            "&x\n",
            ":",
            "<<: ",
            "\t",
            "\r\n",
            "&x: ",
            "é",
        ];
        let mut state = seed(0x2545_f491_4f6c_dd1du64);
        let mut rng = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let (mut parsed, mut anchored, mut unaligned) = (0, 0, 0usize);
        let rounds: u64 = std::env::var("ORCH_ANCHOR_DIFF_ROUNDS")
            .ok()
            .and_then(|n| n.parse().ok())
            .map_or(20_000, |n: u64| n * 3);
        for _ in 0..rounds {
            let mut text = String::new();
            for _ in 0..2 + (rng() % 14) {
                text.push_str(PIECES[(rng() % PIECES.len() as u64) as usize]);
            }
            let (done, defs, lost) = agree(&text, false);
            parsed += usize::from(done);
            anchored += usize::from(defs > 0);
            unaligned += usize::from(lost);
        }
        let scale = usize::try_from((rounds / 20_000).max(1)).unwrap_or(usize::MAX);
        assert!(parsed > 300 * scale, "only {parsed} parsed");
        assert!(anchored > 1500 * scale, "only {anchored} held an anchor");
        // Losing step is allowed (it refuses) but must stay the exception.
        assert!(
            unaligned * 50 <= anchored,
            "{unaligned} of {anchored} lost step"
        );
    }

    /// The refusal came from the anchor guard, ahead of the decoder: a domain
    /// error naming the anchor, not a `serde_yaml_ng` failure.
    fn assert_anchor_refusal(err: &Error, name: &str) {
        assert!(matches!(err, Error::Domain(_)), "not the guard's: {err:?}");
        let text = err.to_string();
        assert!(
            text.contains("defined more than once") && text.contains(&format!("{name:?}")),
            "{text}"
        );
    }

    #[tokio::test]
    async fn the_signed_repeat_is_refused_before_the_decoder_builds_a_value() {
        // R-2 at its smallest on the pinned versions: the parser's alias points at
        // the second `&x`, the decoder's at the value of `&y` (3). Both accept the
        // document; only the guard stops it.
        let doc = "a: &x 1\nb: &x 2\nc: &y 3\nd: *x\n";
        assert!(serde_yaml_ng::from_str::<serde_yaml_ng::Value>(doc).is_ok());
        let err = parse_yaml_bytes(Path::new("r2.yml"), doc.as_bytes())
            .await
            .expect_err("repeated name");
        assert_anchor_refusal(&err, "x");
        // No alias between the definitions is still a repeat.
        let err = parse_yaml_bytes(Path::new("r2.yml"), b"a: &x 1\nb: &x 2\n")
            .await
            .expect_err("repeated name");
        assert_anchor_refusal(&err, "x");
        // Anchors on a key, on a collection, on an empty node and across a tag.
        for doc in [
            "&x a: 1\nb: &x 2\n",
            "a: &x [1]\nb: &x {c: 1}\n",
            "a: &x\nb: &x\n",
            "a: !!str &x 1\nb: &x !!str 2\n",
        ] {
            let err = parse_yaml_bytes(Path::new("r2.yml"), doc.as_bytes())
                .await
                .expect_err(doc);
            assert_anchor_refusal(&err, "x");
        }
    }

    #[tokio::test]
    async fn the_repeat_is_refused_ahead_of_the_budgets_that_come_after_it() {
        // The same loop would go on to refuse this for 65 aliases. The repeat is
        // met first, so its refusal is the one reported: nothing was counted or
        // built from a document whose aliases are ambiguous.
        let doc = format!(
            "a: &x 1\nb: &x 2\nl: [{}]\n",
            vec!["*x"; MAX_YAML_ALIASES + 1].join(",")
        );
        let err = parse_yaml_bytes(Path::new("r2.yml"), doc.as_bytes())
            .await
            .expect_err("repeat first");
        assert_anchor_refusal(&err, "x");
    }

    #[tokio::test]
    async fn unique_anchors_aliases_and_merges_are_preserved() {
        let doc = "base: &b {a: 1, b: 2}\nextra: &e {z: 9}\nchild: {<<: [*b, *e], b: 3}\n\
                   list: [&one 1, &two 2, *one, *two]\nk: &s 'it''s'\ncopy: *s\n";
        let value = parse_yaml_bytes(Path::new("ok.yml"), doc.as_bytes())
            .await
            .unwrap();
        assert_eq!(value["child"]["a"].as_u64(), Some(1));
        assert_eq!(value["child"]["b"].as_u64(), Some(3));
        assert_eq!(value["child"]["z"].as_u64(), Some(9));
        assert_eq!(value["list"][2].as_u64(), Some(1));
        assert_eq!(value["list"][3].as_u64(), Some(2));
        assert_eq!(value["copy"].as_str(), Some("it's"));
        // Names that differ only by case, or by one character, are different names.
        parse_yaml_bytes(
            Path::new("ok.yml"),
            b"a: &x 1\nb: &X 2\nc: &x1 3\nd: [*x, *X, *x1]\n",
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn anchor_looking_text_is_not_a_definition() {
        // Plain, quoted and block scalars, comments and a tag: none defines `x`,
        // and the one real `&x` is unique. (Names such as `&q&x` are legal to the
        // parser but not to the decoder, which refuses them; the lexer corpus
        // covers them.)
        let doc = "a: has &x inside\nb: \"&x\"\nc: '&x'\nd: |\n  &x\n  &x\ne: >-\n  &x\n\
                   f: 1 # &x\n# &x\ng: !<t:&x> v\nh: &x ok\ni: *x\n";
        let value = parse_yaml_bytes(Path::new("ok.yml"), doc.as_bytes()).await;
        // `!<t:&x>` is a tag, which the guarded legacy reader leaves to the decoder.
        assert!(value.is_ok(), "{value:?}");
    }

    #[test]
    fn names_are_per_document() {
        // Documents are counted together (the alias cap spans the stream) but a
        // name is only a repeat within one of them.
        let path = Path::new("stream.yml");
        expanded_node_count(path, "a: &x 1\nb: *x\n---\nc: &x 2\nd: *x\n").unwrap();
        expanded_node_count(path, "---\n&x a\n...\n---\n&x b\n").unwrap();
        let err = expanded_node_count(path, "a: &x 1\n---\nb: &y 2\nc: &y 3\n")
            .expect_err("repeat in the second document");
        assert!(err.to_string().contains("\"y\""), "{err}");
        let verdict = lex("a: &x 1\n---\nb: &x 2\n---\nc: &x 3\n");
        assert_eq!(verdict.names, ["x", "x", "x"]);
        assert_eq!(verdict.fault, None);
    }

    #[tokio::test]
    async fn the_definition_reader_refuses_a_repeat_and_says_why() {
        let err = parse_definition_yaml_bytes(Path::new("def.yml"), b"a: &x 1\nb: &x 2\n")
            .await
            .expect_err("repeat");
        assert!(err.to_string().contains("defined more than once"), "{err}");
        let ok = parse_definition_yaml_bytes(Path::new("def.yml"), b"a: &x 1\nb: *x\nc: &y 2\n")
            .await
            .unwrap();
        assert_eq!(ok["b"].as_u64(), Some(1));
    }

    #[test]
    fn a_lexer_that_loses_step_with_the_parser_fails_closed() {
        use saphyr_parser::{Marker, ScalarStyle};
        use std::borrow::Cow;
        let at = |from: usize, to: usize| {
            Span::new(Marker::new(from, 1, from + 1), Marker::new(to, 1, to + 1))
        };
        let scalar =
            |anchor: usize| Event::Scalar(Cow::Borrowed("v"), ScalarStyle::Plain, anchor, None);

        // A node the parser says is anchored, with no definition in the text.
        let mut guard = AnchorNames::new("a: v\n");
        assert_eq!(
            guard.observe(&scalar(1), at(3, 4)),
            Err(AnchorFault::Unaligned)
        );

        // A definition in the text that no node claims.
        let mut guard = AnchorNames::new("a: &x v\n");
        guard
            .observe(&Event::DocumentStart(false), at(0, 0))
            .unwrap();
        guard.observe(&scalar(0), at(0, 1)).unwrap();
        guard.observe(&scalar(0), at(6, 7)).unwrap();
        // Held at the document's end, raised when the parser goes on.
        guard.observe(&Event::DocumentEnd, at(8, 8)).unwrap();
        assert_eq!(
            guard.observe(&Event::StreamEnd, at(8, 8)),
            Err(AnchorFault::Unaligned)
        );

        // A definition that runs past the node it should belong to.
        let mut guard = AnchorNames::new("&abc v\n");
        assert_eq!(
            guard.observe(&scalar(1), at(2, 3)),
            Err(AnchorFault::Unaligned)
        );

        // More definitions waiting than any document could have queued.
        let many: String = (0..=MAX_PENDING_ANCHORS)
            .map(|n| format!("&a{n} "))
            .collect();
        let mut guard = AnchorNames::new(&many);
        assert_eq!(
            guard.observe(&scalar(1), at(many.len(), many.len())),
            Err(AnchorFault::Unaligned)
        );

        // An alias the parser resolved to another definition than the one the
        // text spells: the name table and the parser's numbers disagree.
        let mut guard = AnchorNames::new("a: &x 1\nb: *x\n");
        guard.observe(&scalar(1), at(6, 7)).unwrap();
        assert_eq!(
            guard.observe(&Event::Alias(2), at(11, 13)),
            Err(AnchorFault::Unaligned)
        );
        let mut guard = AnchorNames::new("a: &x 1\nb: *x\n");
        guard.observe(&scalar(1), at(6, 7)).unwrap();
        guard.observe(&Event::Alias(1), at(11, 13)).unwrap();

        // The aligned case is the same shape and is accepted, with its name.
        let mut guard = AnchorNames::new("a: &x v\n");
        assert_eq!(guard.observe(&scalar(1), at(6, 7)), Ok(Some("x")));
    }

    #[test]
    fn tracking_work_memory_and_diagnostic_are_bounded_by_the_input() {
        // Unique anchors: one pass, names as slices of the text, a queue of one.
        let mut doc = String::new();
        for n in 0..60_000 {
            doc.push_str(&format!("- &a{n} v\n"));
        }
        assert!(doc.len() < MAX_YAML_READ_SIZE);
        let verdict = lex(&doc);
        assert_eq!(verdict.fault, None);
        assert_eq!(verdict.names.len(), 60_000);
        let stats = verdict.stats;
        assert_eq!(stats.definitions, 60_000);
        assert!(stats.scanned_bytes <= doc.len(), "{stats:?}");
        assert!(stats.name_bytes <= doc.len(), "{stats:?}");
        assert!(stats.peak_pending <= 2, "{stats:?}");

        // Prose full of `&x`: scanned once, nothing defined, nothing held.
        let prose = format!("k: |\n{}", "  &x &y &z text\n".repeat(60_000));
        let verdict = lex(&prose);
        assert_eq!((verdict.fault, verdict.stats.definitions), (None, 0));
        assert_eq!(verdict.stats.name_bytes, 0);
        assert!(verdict.stats.scanned_bytes <= prose.len());

        // A repeated name of any length is quoted at most 64 characters.
        let long = "n".repeat(500_000);
        let doc = format!("a: &{long} 1\nb: &{long} 2\n");
        let fault = lex(&doc).fault.expect("repeat");
        let message = fault.to_string();
        assert!(message.len() < 500, "{} bytes", message.len());
        assert!(
            matches!(fault, AnchorFault::Repeated { cut: true, .. }),
            "{fault:?}"
        );

        // A name with a character that rewrites a terminal or a line is no longer a
        // name at all: it is refused by its rule, and none of it is echoed.
        let fault = lex("a: &q\"\u{202e}\\z 1\nb: &q\"\u{202e}\\z 2\n")
            .fault
            .expect("refused");
        assert_eq!(fault, AnchorFault::Name);
        let message = fault.to_string();
        assert!(
            !message.contains('\u{202e}') && !message.contains('q'),
            "{message}"
        );
    }

    #[tokio::test]
    async fn no_unique_anchor_document_is_refused_for_having_many_anchors() {
        // 60,000 distinct anchors, each a node: inside the 200,000-node budget and
        // the 1 MiB read size, so it is admissible, and R-2 adds no cap of its own.
        let mut doc = String::new();
        for n in 0..60_000 {
            doc.push_str(&format!("- &a{n} v\n"));
        }
        let value = parse_yaml_bytes(Path::new("many.yml"), doc.as_bytes())
            .await
            .unwrap();
        assert_eq!(value.as_sequence().map(Vec::len), Some(60_000));
    }

    /// What does the exact pre-pass cost on documents that are *legitimate*?
    /// It is a second O(input) pass over the bytes, so it is not free.
    #[tokio::test]
    #[ignore = "measurement, not an assertion"]
    async fn prepass_overhead() {
        for (label, doc) in [
            (
                "typical config (1 KB)",
                "project:\n  name: p\nscheduling:\n  max_concurrent_agents: 2\n".repeat(12),
            ),
            (
                "large agent (20 KB)",
                format!("role: |\n{}", "  a line of role prompt\n".repeat(900)),
            ),
            ("20k keys (320 KB)", {
                let mut s = String::from("items:\n");
                for i in 0..20_000 {
                    s.push_str(&format!("  - k{i}: v{i}\n"));
                }
                s
            }),
            ("1 MiB", {
                let mut s = String::from("items:\n");
                while s.len() < 1_000_000 {
                    s.push_str("  - keyX: valueY\n");
                }
                s
            }),
        ] {
            let t = std::time::Instant::now();
            let nodes = expanded_node_count(std::path::Path::new("x.yml"), &doc).unwrap_or(0);
            let prepass = t.elapsed();
            let t2 = std::time::Instant::now();
            let _ = serde_yaml_ng::from_str::<serde_yaml_ng::Value>(&doc);
            let parse = t2.elapsed();
            println!(
                "  {label:24} {:>8} B  nodes {nodes:>7}  prepass {prepass:>10.1?}  parse {parse:>10.1?}",
                doc.len()
            );
        }
    }
}
