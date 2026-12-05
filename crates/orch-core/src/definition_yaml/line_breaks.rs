//! Raw NEL, LS and PS in YAML source, against the 1.0 reader (libyaml).
//!
//! libyaml ends a line at LF, CR, NEL (U+0085), LS (U+2028) and PS (U+2029).
//! `saphyr-parser` ends it at LF and CR only and reads the other three as ordinary
//! characters, so the two parsers build different values from, or accept and
//! refuse, the same source. They agree on a source that holds none of the three.
//!
//! * **NEL** is exactly an LF to libyaml. It is read as `\n` in every place a break
//!   may stand: it folds in a quoted or plain scalar, ends a comment, a directive
//!   and an implicit key, and separates the lines of a block scalar. Rewriting each
//!   raw NEL as LF before either parser sees the text therefore gives the new
//!   reader the 1.0 value, or the same refusal. The rewrite is one character for
//!   one character, so character positions are unchanged; the caller keeps the
//!   original bytes for the size limit and for hashing. An escaped `\N` is two
//!   ASCII characters and is not touched, so scalar data that was written as an
//!   escape is not a break.
//! * **LS and PS** are breaks to libyaml that it keeps as text and never folds, while they also
//!   end a plain scalar, drop the blanks beside them in a quoted scalar, end a block-scalar line,
//!   reset the column and cannot stand inside an implicit key. No source rewrite that is blind to
//!   the scalar around them reproduces that, and the 1.0 writer emits a raw LS or PS (single-quoted,
//!   or inside a literal block) where a string holds one. They are therefore handled by scope:
//!   * the importer refuses a document that holds either, with the rule `line_break`
//!     ([`has_line_separator`]); and
//!   * the shared, strict and organization readers read a raw LS or PS that stands inside a quoted
//!     or block scalar value exactly as libyaml does, from the safe parser's own events, and refuse
//!     every other document that holds one with the same rule `line_break`
//!     (see [`super::line_separators`]).
//!
//! # Copy ledger
//!
//! The rewrite copies only a text that holds a NEL; any other text is borrowed. The copy is
//! allocated at the length of its source (the text it holds is one byte shorter per NEL), so
//! it is charged at that capacity, at most `source_bytes` (1 MiB on every ordinary reader, checked
//! on the original bytes first). Each ordinary reader holds at most one such copy beside the
//! caller's bytes at any moment. It is charged, before it is made, to an enforced ledger whose
//! allowance is derived from the length of the text actually read (not from the reader's ceiling),
//! never as part of the node, scalar or tag payload budgets. The ledger also charges what the safe
//! parser holds while a walk or the correction runs, and, for a text that holds a raw LS or PS, the
//! terms of [`super::line_separators`] (the frames and scalar scratch of its two event passes and
//! the corrected text, allocated once at its exact length):
//!
//! | Reader | Canonical copies, in order | Held together |
//! |---|---|---|
//! | shared (`parse_yaml_bytes_with`) | the one owned copy the guard and the decoder read; with a NEL and no LS or PS that copy is that text (charged once); with an LS or PS the corrected text replaces it | the NEL copy and the corrected text only during the correction |
//! | strict (`parse_definition_yaml_bytes`) | the preliminary walk's copy and parser, ended with the walk; then the shared reader's | never two |
//! | organization (`storage::org_templates::parse_document`) | the preliminary walk's copy and parser, dropped before the shared reader; then the shared reader's | never two |
//!
//! So the overlap a preliminary walk's copy would have across the later parse does not
//! exist: each walk releases its copy and parser before the parse makes its own. The original bytes,
//! the byte limit and every hash still measure the source as it arrived.

use std::borrow::Cow;

const NEL: char = '\u{85}';

/// `text` with each raw NEL read as the LF libyaml reads it as, unchanged (and not copied)
/// if it holds none.
///
/// A CR that is not the first half of a CRLF pair is rewritten as LF too, but only in a
/// text that holds a NEL: `CR NEL` is two breaks to libyaml, and as `CR LF` it would
/// join into one. A genuine CRLF keeps its pair. Both rewrites keep the break count and
/// replace one character with one character. Callers parse this text and size and hash
/// the bytes they read; the result is never longer than `text`.
pub fn canonical_line_breaks(text: &str) -> Cow<'_, str> {
    if !text.contains(NEL) {
        return Cow::Borrowed(text);
    }
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        out.push(match c {
            NEL => '\n',
            '\r' if chars.peek() != Some(&'\n') => '\n',
            c => c,
        });
    }
    Cow::Owned(out)
}

/// Whether `text` holds a raw LS (U+2028) or PS (U+2029).
///
/// See the module docs: libyaml and the safe parser disagree about these on a large
/// part of the input space, and no source rewrite reconciles them.
pub fn has_line_separator(text: &str) -> bool {
    text.contains(['\u{2028}', '\u{2029}'])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::definition_yaml::{
        BudgetRefusal, YamlLimits, parse_definition_yaml_bytes, parse_yaml_bytes,
        parse_yaml_bytes_with,
    };
    use serde_json::Value as Json;
    use std::path::Path;

    const NEL: &str = "\u{85}";
    const LS: &str = "\u{2028}";
    const PS: &str = "\u{2029}";

    /// What a reader made of a document: its JSON value, or that it refused. The words of a
    /// refusal differ by reader and by pass, so two refusals are one outcome.
    #[derive(Debug, Clone, PartialEq)]
    enum Outcome {
        Value(Json),
        Refused,
    }

    /// The 1.0 reader (libyaml) on `text` without its leading byte-order mark (every reader
    /// here strips it first): the value after merge keys, or a refusal.
    fn legacy(text: &str) -> Outcome {
        let text = text.strip_prefix('\u{feff}').unwrap_or(text);
        let parsed = serde_yaml_ng::from_str::<serde_yaml_ng::Value>(text).and_then(|mut v| {
            v.apply_merge()?;
            Ok(v)
        });
        match parsed.ok().and_then(|v| serde_json::to_value(&v).ok()) {
            Some(json) => Outcome::Value(json),
            None => Outcome::Refused,
        }
    }

    async fn shared(text: &str) -> Outcome {
        match parse_yaml_bytes(Path::new("doc.yml"), text.as_bytes()).await {
            Ok(v) => serde_json::to_value(&v).map_or(Outcome::Refused, Outcome::Value),
            Err(_) => Outcome::Refused,
        }
    }

    async fn strict(text: &str) -> Outcome {
        match parse_definition_yaml_bytes(Path::new("doc.yml"), text.as_bytes()).await {
            Ok(v) => Outcome::Value(v),
            Err(_) => Outcome::Refused,
        }
    }

    /// Templates with `{B}` where a line break may stand: scalar styles as keys and values,
    /// comments, directives, flow gaps and structure.
    const TEMPLATES: &[&str] = &[
        "k: 'a{B}b'\n",
        "k: \"a{B}b\"\n",
        "k: 'a{B} b'\n",
        "k: 'a\n  {B}b'\n",
        "k: 'a{B}\n  b'\n",
        "k: a{B}b\n",
        "k: ab{B}\n",
        "k: a{B}\n  b\n",
        "- 'a{B}b'\n",
        "k: ['a{B}b', c]\n",
        "'a{B}b': v\n",
        "a{B}b: v\n",
        "? 'a{B}\n  b'\n: v\n",
        "k: |\n  a{B}b\n",
        "k: |\n  a{B}\n  b\n",
        "k: |-\n  a\n  {B}\n  b\n",
        "k: >\n  a{B}b\n",
        "k: >+\n  a{B}\n\n",
        "k: | # c{B}  a\n",
        "k:{B}v\n",
        "a: 1{B}b: 2\n",
        "a: 1 {B}\nb: 2\n",
        "a: 1 # c{B}b: 2\n",
        "# c{B}d\na: 1\n",
        "{B}a: 1\n",
        "a: 1\n{B}\nb: 2\n",
        "a: 1\n{B}",
        "---{B}a: 1\n",
        "%YAML 1.1{B}---\na: 1\n",
        "a:\n  b: 1{B}  c: 2\n",
        "a: [1,{B}2]\n",
        "a: {b: 1,{B}c: 2}\n",
        "a: &x{B}1\nb: *x\n",
        "a: &x\n  p: 1{B}  q: 2\nb:\n  <<: *x\n",
        "- - a{B}  - b\n",
        "k: \"a\\{B}  b\"\n",
        "k: 'a\r{B}b'\n",
        "k: 'a\r\n{B}b'\n",
        "k: 'a{B}\r\nb'\n",
        "k: 'a{B}{B}b'\n",
        "k: 'a\r\r{B}b'\n",
        "\u{feff}k: 'a{B}b'\n",
        "\u{feff}a: 1{B}b: 2\n",
    ];

    /// `text` with each NEL as the LF it is to libyaml, and each lone CR as the LF it is, built
    /// without [`canonical_line_breaks`] so the reader is compared with something independent.
    fn lf_twin(text: &str) -> String {
        text.replace("\r\n", "\u{1}")
            .replace('\r', "\n")
            .replace(NEL, "\n")
            .replace('\u{1}', "\r\n")
    }

    fn fixtures(b: &str) -> impl Iterator<Item = (&'static str, String)> + '_ {
        TEMPLATES.iter().map(move |t| (*t, t.replace("{B}", b)))
    }

    #[test]
    fn a_text_without_a_nel_is_borrowed_untouched() {
        // The common case, CR and CRLF and LS and PS included: no copy at all.
        for text in [
            "k: v\n",
            "k: 'a\r\nb'\n",
            "k: a\rb\n",
            "a: 1\r\n\r\n",
            "",
            "k: \"a\\Nb\"\n",
            "k: 'a\u{2028}  b'\n",
            "k: 'a\u{2029}b'\n",
            "\u{feff}k: v\n",
        ] {
            assert!(
                matches!(canonical_line_breaks(text), Cow::Borrowed(t) if t == text),
                "{text:?}"
            );
        }
    }

    #[test]
    fn a_nel_is_one_lf_and_a_lone_cr_beside_one_is_one_lf_too() {
        // One character in, one out: positions and the number of breaks are kept, and a
        // `CR NEL` pair (two breaks to libyaml) never joins into one CRLF.
        for (input, want) in [
            ("a\u{85}b", "a\nb"),
            ("a\r\u{85}b", "a\n\nb"),
            ("a\r\r\u{85}b", "a\n\n\nb"),
            ("a\r\nb\u{85}", "a\r\nb\n"),
            ("a\u{85}\r\nb", "a\n\r\nb"),
            ("a\r\u{85}\nb", "a\n\n\nb"),
            ("\u{85}\u{85}", "\n\n"),
            ("a\rb\u{85}", "a\nb\n"),
            ("\u{feff}a\u{85}b", "\u{feff}a\nb"),
        ] {
            let got = canonical_line_breaks(input);
            assert!(matches!(got, Cow::Owned(_)), "{input:?}");
            assert_eq!(got, want, "{input:?}");
            assert_eq!(got.chars().count(), input.chars().count(), "{input:?}");
            assert!(got.len() <= input.len(), "{input:?}");
        }
    }

    #[tokio::test]
    async fn an_escape_is_two_ascii_characters_and_stays_data() {
        // `\N`, `\L` and `\P` are not breaks: with a raw NEL beside them only the raw one
        // is rewritten, and the escaped text still decodes to the character it names.
        let text = "k: \"a\\Nb\\Lc\\Pd\u{85}  e\"\n";
        assert_eq!(canonical_line_breaks(text), text.replace('\u{85}', "\n"));
        let plain = "k: \"a\\Nb\\Lc\\Pd\"\n";
        assert!(matches!(canonical_line_breaks(plain), Cow::Borrowed(_)));
        for escaped in [(r"\N", "\u{85}"), (r"\L", "\u{2028}"), (r"\P", "\u{2029}")] {
            let text = format!("k: \"a{}b\"\n", escaped.0);
            assert_eq!(
                legacy(&text),
                Outcome::Value(serde_json::json!({"k": format!("a{}b", escaped.1)}))
            );
            for (label, got) in [
                ("shared", shared(&text).await),
                ("strict", strict(&text).await),
            ] {
                assert_eq!(got, legacy(&text), "{label} {text:?}");
            }
        }
    }

    #[tokio::test]
    async fn a_raw_nel_reads_as_its_lf_twin_and_as_1_0_wherever_1_0_reads_it() {
        let (mut same_as_1_0, mut both_refused) = (0, 0);
        for (template, text) in fixtures(NEL) {
            let twin = lf_twin(&text);
            // To libyaml a NEL is an LF: the two documents read alike.
            assert_eq!(legacy(&text), legacy(&twin), "1.0: {template:?}");
            for (label, got, via_twin) in [
                ("shared", shared(&text).await, shared(&twin).await),
                ("strict", strict(&text).await, strict(&twin).await),
            ] {
                // The reader sees the NEL as the LF twin and nothing else.
                assert_eq!(got, via_twin, "{label}: {template:?}");
                match (&got, legacy(&text)) {
                    (Outcome::Value(a), Outcome::Value(b)) if *a == b => same_as_1_0 += 1,
                    (Outcome::Refused, Outcome::Refused) => both_refused += 1,
                    _ => {}
                }
            }
        }
        // Not vacuous: most fixtures give 1.0's value, the rest are shapes both refuse or
        // that the safe parser refuses for the LF twin too (a quoted continuation at column
        // 0), which a NEL inherits from its twin rather than from the NEL.
        assert!(same_as_1_0 >= 40, "{same_as_1_0} read as 1.0 reads them");
        assert!(both_refused >= 2, "{both_refused}");
    }

    #[tokio::test]
    async fn a_raw_nel_between_pairs_and_in_flow_gaps_reads_what_1_0_reads() {
        // Cases that parsed differently (or not at all) before the rewrite: the NEL was
        // taken for a character of the plain scalar.
        for (text, want) in [
            ("a: 1\u{85}b: 2\n", serde_json::json!({"a": 1, "b": 2})),
            ("a: [1,\u{85}  2]\n", serde_json::json!({"a": [1, 2]})),
            ("# c\u{85}d: 1\n", serde_json::json!({"d": 1})),
            ("k: |\n  a\u{85}  b\n", serde_json::json!({"k": "a\nb\n"})),
        ] {
            assert_eq!(legacy(text), Outcome::Value(want.clone()), "{text:?}");
            assert_eq!(shared(text).await, Outcome::Value(want.clone()), "{text:?}");
            assert_eq!(strict(text).await, Outcome::Value(want), "{text:?}");
        }
    }

    #[tokio::test]
    async fn the_limits_and_the_bytes_read_are_those_of_the_original() {
        // 9 characters, 10 bytes with the NEL: the source limit counts bytes as they arrived.
        let text = "k: a\u{85}  b\n";
        assert_eq!((text.chars().count(), text.len()), (9, 10));
        let limits = |source_bytes| YamlLimits {
            source_bytes,
            ..YamlLimits::SHARED
        };
        parse_yaml_bytes_with(Path::new("d.yml"), text.as_bytes(), &limits(10))
            .await
            .unwrap();
        let err = parse_yaml_bytes_with(Path::new("d.yml"), text.as_bytes(), &limits(9))
            .await
            .unwrap_err();
        let crate::error::Error::Serde { source, .. } = &err else {
            panic!("{err:?}");
        };
        let refusal = source.downcast_ref::<BudgetRefusal>().unwrap();
        assert_eq!(
            (refusal.rule, refusal.limit, refusal.observed),
            ("bytes", 9, 10)
        );
    }

    #[tokio::test]
    async fn the_ordinary_readers_read_a_raw_ls_or_ps_as_1_0_reads_it_or_refuse_it() {
        // Never another value and never a read where 1.0 refuses: each document is read as 1.0
        // reads it (a value inside a quoted or block scalar, corrected), or refused. The
        // exhaustive cases and the refusal's name are held by `line_separator_tests`.
        for b in [LS, PS] {
            let mut same = 0;
            for (template, text) in fixtures(b) {
                for (label, got) in [
                    ("shared", shared(&text).await),
                    ("strict", strict(&text).await),
                ] {
                    match (&got, legacy(&text)) {
                        (Outcome::Value(a), Outcome::Value(w)) if *a == w => same += 1,
                        (Outcome::Refused, _) => {}
                        (got, want) => {
                            panic!("{label}: {template:?} reads {got:?}, 1.0 reads {want:?}")
                        }
                    }
                }
            }
            assert!(same >= 20, "{same}");
        }
    }

    #[tokio::test]
    async fn a_raw_ls_or_ps_in_a_text_that_also_holds_a_nel_is_left_alone() {
        // The rewrite touches the NEL (and a lone CR beside it) and nothing else.
        let text = "k: 'a\u{2028}b'\nj: 'c\u{85}  d'\n";
        assert_eq!(
            canonical_line_breaks(text),
            "k: 'a\u{2028}b'\nj: 'c\n  d'\n"
        );
        assert!(has_line_separator(text));
    }
}
