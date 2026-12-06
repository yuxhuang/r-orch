//! The public readers against the 1.0 reader (`serde_yaml_ng`, libyaml) on a raw NEL, an
//! explicit float, a `%YAML` directive, a leading byte-order mark and a document marker. Synthetic documents
//! only. Each case runs through the shared reader and the strict reader, and compares with
//! the pinned 1.0 decoder; the organization reader's own cases are in its tests.

use super::*;
use serde_json::Value as Json;
use std::path::Path;

const NEL: &str = "\u{85}";
const BOM: &str = "\u{feff}";

/// What a reader made of a document: its value, or that it refused. The words of a refusal
/// differ by reader and by pass, so two refusals are one outcome.
#[derive(Debug, Clone, PartialEq)]
enum Outcome {
    Value(Json),
    Refused,
}

fn json(value: &serde_yaml_ng::Value) -> Outcome {
    // `serde_json` writes NaN and the infinities as null; spell them out, so a float that
    // reads back differently is not hidden by that.
    fn walk(v: &serde_yaml_ng::Value) -> Json {
        use serde_yaml_ng::Value as Y;
        match v {
            Y::Number(n) if n.as_f64().is_some_and(|f| !f.is_finite()) => {
                Json::String(format!("float {:?}", n.as_f64().unwrap()))
            }
            Y::Sequence(items) => Json::Array(items.iter().map(walk).collect()),
            Y::Mapping(map) => Json::Object(
                map.iter()
                    .map(|(k, v)| (format!("{k:?}"), walk(v)))
                    .collect(),
            ),
            other => serde_json::to_value(other).unwrap_or(Json::Null),
        }
    }
    Outcome::Value(walk(value))
}

/// The 1.0 reader on `text` exactly as it arrived: the value after merge keys, or a refusal.
fn legacy(text: &str) -> Outcome {
    match serde_yaml_ng::from_str::<serde_yaml_ng::Value>(text).and_then(|mut v| {
        v.apply_merge()?;
        Ok(v)
    }) {
        Ok(v) => json(&v),
        Err(_) => Outcome::Refused,
    }
}

async fn shared(text: &str) -> Outcome {
    match parse_yaml_bytes(Path::new("doc.yml"), text.as_bytes()).await {
        Ok(v) => json(&v),
        Err(_) => Outcome::Refused,
    }
}

/// The strict reader reads the same document, but refuses tags and non-string keys, which
/// 1.0 accepted; it is compared on the documents it must read as 1.0 did.
async fn strict(text: &str) -> Outcome {
    match parse_definition_yaml_bytes(Path::new("doc.yml"), text.as_bytes()).await {
        Ok(v) => Outcome::Value(v),
        Err(_) => Outcome::Refused,
    }
}

/// Where the readers and 1.0 part on `text`, if they do: the shared reader always, and the
/// strict reader when `strict_too`.
async fn parts(text: &str, strict_too: bool) -> Option<String> {
    let want = legacy(text);
    let got = shared(text).await;
    if got != want {
        return Some(format!("shared on {text:?}: {got:?}, 1.0: {want:?}"));
    }
    if strict_too {
        let got = strict(text).await;
        let plain = serde_yaml_ng::from_str::<serde_yaml_ng::Value>(text)
            .ok()
            .and_then(|v| serde_json::to_value(&v).ok());
        let same = match (&got, &want) {
            (Outcome::Value(got), Outcome::Value(_)) => Some(got) == plain.as_ref(),
            _ => got == want,
        };
        if !same {
            return Some(format!("strict on {text:?}: {got:?}, 1.0: {want:?}"));
        }
    }
    None
}

/// Each of `texts` reads as 1.0 reads it, or the test fails naming every one that does not.
async fn all_agree<S: AsRef<str>>(texts: impl IntoIterator<Item = S>, strict_too: bool) {
    let mut parted = Vec::new();
    for text in texts {
        parted.extend(parts(text.as_ref(), strict_too).await);
    }
    assert!(parted.is_empty(), "{}", parted.join("\n"));
}

// ---- B1: explicit floats ----------------------------------------------------------------

#[tokio::test]
async fn an_explicit_float_is_read_by_the_1_0_grammar() {
    let spellings = [
        "1.5", "+1.5", "-1.5", "1e3", "+1e3", "-1e-3", ".5", "5.", "0", "+0", "-0", "1_0", "0x1",
        "1.5.5", "inf", "+inf", "-inf", "nan", "NaN", "abc", "", " 1.5", "1.5 ", "1e400", "+1e400",
        ".inf", ".Inf", ".INF", "+.inf", "+.Inf", "+.INF", "-.inf", "-.Inf", "-.INF", ".nan",
        ".NaN", ".NAN", "+.nan", "+.NaN", "-.nan", "+-.inf", "-+.inf", "++.inf", "+-1.5", "-+1.5",
        "++1.5", "--1.5", "+-.nan", "+.infx", ".inf ", "+ 1.5", "+",
    ];
    all_agree(
        spellings.iter().flat_map(|s| {
            ["'", "\""]
                .into_iter()
                .map(move |q| format!("!!float {q}{s}{q}\n"))
        }),
        false,
    )
    .await;
    // Pinned, so that the table above cannot agree by both sides being wrong.
    for refused in ["+-1.5", "+-.inf", "+.nan", "++1.5", "-+1.5"] {
        assert_eq!(
            shared(&format!("!!float '{refused}'")).await,
            Outcome::Refused,
            "{refused}"
        );
    }
    for (read, want) in [
        ("+1.5", 1.5),
        ("-1.5", -1.5),
        ("+.inf", f64::INFINITY),
        ("-.inf", f64::NEG_INFINITY),
    ] {
        let value = parse_yaml_bytes(Path::new("doc.yml"), format!("!!float '{read}'").as_bytes())
            .await
            .unwrap_or_else(|e| panic!("{read}: {e}"));
        assert_eq!(value.as_f64(), Some(want), "{read}");
    }
    let nan = parse_yaml_bytes(Path::new("doc.yml"), b"!!float '.nan'")
        .await
        .unwrap();
    assert!(nan.as_f64().is_some_and(f64::is_nan));
}

// ---- B2: raw NEL ------------------------------------------------------------------------

#[tokio::test]
async fn a_raw_nel_is_a_line_break_as_it_is_to_1_0() {
    let cases = [
        // folded in a quoted scalar
        format!("a: \"x{NEL}  y\"\n"),
        format!("a: 'x{NEL}  y'\n"),
        format!("a: \"x {NEL} y\"\n"),
        format!("a: \"x{NEL}{NEL}  y\"\n"),
        format!("a: \"x\r{NEL}  y\"\n"),
        format!("a: \"x{NEL}\r\n  y\"\n"),
        format!("a: \"x\\N{NEL}  y\"\n"),
        format!("{BOM}a: \"x{NEL}  y\"\n"),
        format!("a: \"x\\{NEL}  y\"\n"),
        // plain: a continuation line, and the refused shapes
        format!("a: x{NEL}  y\n"),
        format!("a: x{NEL}y\n"),
        format!("a: x{NEL}\n"),
        format!("a: x{NEL}b: y\n"),
        format!("a: 1{NEL}b: 2\n"),
        format!("{NEL}a: 1\n"),
        format!("a: 1{NEL}"),
        // ends a comment, and a directive
        format!("a: 1 # note{NEL}b: 2\n"),
        format!("# note{NEL}a: 1\n"),
        format!("%YAML 1.2{NEL}---\na: 1\n"),
        // block scalars
        format!("a: |\n  x{NEL}  y\n"),
        format!("a: |\n  x{NEL}y\n"),
        format!("a: >\n  x{NEL}  y{NEL}  z\n"),
        // flow collections, keys and sequences
        format!("a: [1,{NEL} 2]\n"),
        format!("a: {{b: 1,{NEL} c: 2}}\n"),
        format!("- x{NEL}- y\n"),
        format!("\"k{NEL}j\": 1\n"),
        format!("? \"k{NEL}j\"\n: 1\n"),
        // CR beside a NEL
        format!("a: x\r{NEL}  y\n"),
        // an escape is data, not a break
        "a: \"x\\Ny\"\n".to_owned(),
        // after a byte-order mark
        // none at all
        "a: \"x y\"\n".to_owned(),
    ];
    all_agree(&cases, true).await;
    // A quoted scalar whose next line starts at column zero under a block mapping value is one the
    // safe parser refuses in an LF spelling too. E50 reads it as 1.0 does (`elision_tests`), so a
    // raw NEL, which is that LF, reads as 1.0 reads it and as its LF twin does.
    let column_zero = [
        format!("a: \"x{NEL}y\"\n"),
        format!("a: 'x{NEL}y'\n"),
        format!("a: \"x{NEL}{NEL}y\"\n"),
        format!("a: \"x\r{NEL}y\"\n"),
        format!("a: \"x{NEL}\r\ny\"\n"),
        format!("a: \"x\\N{NEL}y\"\n"),
        format!("{BOM}a: \"x{NEL}y\"\n"),
    ];
    for text in &column_zero {
        assert_ne!(legacy(text), Outcome::Refused, "1.0 reads {text:?}");
        if !text.contains('\r') {
            let twin = text.replace(NEL, "\n");
            assert_eq!(
                legacy(&twin),
                legacy(text),
                "1.0 reads the twin of {text:?}"
            );
            assert_eq!(
                shared(&twin).await,
                shared(text).await,
                "the twin of {text:?}"
            );
        }
    }
    all_agree(&column_zero, true).await;
    let value = parse_yaml_bytes(Path::new("doc.yml"), format!("a: \"x{NEL}  y\"").as_bytes())
        .await
        .unwrap();
    assert_eq!(value["a"].as_str(), Some("x y"));
    assert_eq!(shared(&format!("a: x{NEL}y\n")).await, Outcome::Refused);
    // Escaped, it is data and is kept.
    let value = parse_yaml_bytes(Path::new("doc.yml"), b"a: \"x\\Ny\"")
        .await
        .unwrap();
    assert_eq!(value["a"].as_str(), Some("x\u{85}y"));
}

// ---- I1: the %YAML directive ------------------------------------------------------------

#[tokio::test]
async fn a_yaml_directive_is_judged_as_1_0_judges_it() {
    let versions = [
        "1.1",
        "1.2",
        "1.0",
        "1.3",
        "1.10",
        "1.9",
        "2.0",
        "0.9",
        "1.01",
        "01.2",
        "1",
        "1.",
        ".2",
        "1.2.3",
        "1.x",
        "x.2",
        "a",
        "",
        "1.2 ",
        "1.2\t",
        "1.2 # c",
        "1.2 #c",
        "1.2 x",
        "  1.2",
        "1.2   x y",
        "123456789.2",
        "1.1234567890",
        "1234567890.1",
        "-1.2",
        "+1.2",
        "1 .2",
        "1. 2",
    ];
    all_agree(
        versions.iter().flat_map(|v| {
            [
                format!("%YAML {v}\n---\na: 1\n"),
                format!("%YAML\t{v}\n---\na: 1\n"),
            ]
        }),
        true,
    )
    .await;
    let cases = [
        "%YAML\n---\na: 1\n",
        "%YAML 1.2\n%YAML 1.2\n---\na: 1\n",
        "%YAML 1.2\n%YAML 1.1\n---\na: 1\n",
        "%YAML 1.2\n---\na: 1\n...\n%YAML 1.2\n---\nb: 2\n",
        "%YAML 1.2\n---\na: 1\n...\n%YAML 1.3\n---\nb: 2\n",
        "%YAML 1.3\n---\na: 1\n...\n%YAML 1.2\n---\nb: 2\n",
        "%YAML 1.2\n%YAML 1.2\n---\na: 1\n...\n---\nb: 2\n",
        "%YAML 1.2\n---\na: 1\n---\nb: 2\n",
        "%YAMLX 1.2\n---\na: 1\n",
        "%YAML1.2\n---\na: 1\n",
        "%YAML 1.2\na: 1\n",
        "%YAML 1.2\n",
        "%YAML 1.3\n",
        "%YAML 1.3\n---\n",
        "%YAML 1.2 \r\n---\r\na: 1\r\n",
        "%YAML 1.3\r\n---\r\na: 1\r\n",
        "\u{feff}%YAML 1.3\n---\na: 1\n",
        // a line that looks like a directive is data inside a scalar
        "a: |\n  %YAML 1.3\n",
        "a: \"x\n  %YAML 1.3\"\n",
        "a: x\n  %YAML 1.3\n",
        "a: 'x\n  %YAML 1.3'\n",
        "---\n%YAML 1.3\n",
        "a: 1\n%YAML 1.3\n",
    ];
    all_agree(cases, false).await;
    // The strict reader refuses a second document, 1.0 or not; it is held to 1.0 only where
    // there is one.
    all_agree(cases.iter().filter(|t| !t.contains("\n---\nb")), true).await;
    // Pinned: the one the review reproduced, and its two neighbours that 1.0 reads.
    assert_eq!(
        shared("%YAML 1.3\n---\na: 1\n").await,
        Outcome::Refused,
        "an unknown version"
    );
    assert!(matches!(
        shared("%YAML 1.2\n---\na: 1\n").await,
        Outcome::Value(_)
    ));
    assert!(matches!(
        shared("%YAML 1.1\n---\na: 1\n").await,
        Outcome::Value(_)
    ));
}

// ---- B3: a byte-order mark and a column-zero document end -------------------------------

const DOCEND: &str = "a document-end marker cannot come before the first document";

async fn shared_error(text: &str) -> String {
    parse_yaml_bytes(Path::new("doc.yml"), text.as_bytes())
        .await
        .expect_err(text)
        .to_string()
}

async fn strict_error(text: &str) -> String {
    parse_definition_yaml_bytes(Path::new("doc.yml"), text.as_bytes())
        .await
        .expect_err(text)
        .to_string()
}

#[tokio::test]
async fn a_byte_order_mark_then_a_document_end_is_refused_by_name() {
    // 1.0 read each of these as the string "..." (or a longer plain scalar that begins
    // with it); the readers refuse them (R-DOCEND-B), saying why, and never read Null.
    for text in [
        format!("{BOM}...\n"),
        format!("{BOM}..."),
        format!("{BOM}...\r\n"),
        format!("{BOM}... \n"),
        format!("{BOM}...\t\n"),
        format!("{BOM}... # note\n"),
        format!("{BOM}...\n\n# note\n"),
        format!("{BOM}...\n---\na: 1\n"),
        format!("{BOM}...{NEL}"),
    ] {
        assert!(
            shared_error(&text).await.contains(DOCEND),
            "shared reader on {text:?}"
        );
        assert!(
            strict_error(&text).await.contains(DOCEND),
            "strict reader on {text:?}"
        );
    }
    // Controls: the marker is a refusal only as the first thing after the mark, and only as
    // a marker.
    let controls = [
        format!("{BOM}a: 1\n"),
        format!("{BOM}...a: 1\n"),
        format!("{BOM}....\n"),
        format!("{BOM} ...\n"),
        format!("a: 1\n{BOM}...\n"),
        "a: 1\n...\n".to_owned(),
    ];
    all_agree(&controls, false).await;
}

// ---- B4, B5: the first line after a byte-order mark, and a document end first ------------

/// libyaml counts a leading mark as a column, so a first line that begins `---` or `%` is
/// scalar text or a refusal there, not a marker or a directive. Each of these reads as 1.0 read
/// it, in the same value or the same refusal, in the shared and the strict reader.
#[tokio::test]
async fn a_first_line_after_a_mark_is_not_a_marker_or_a_directive() {
    let cases = [
        // a value the marker used to change: the plain scalar that begins `---`
        format!("{BOM}--- ...\n"),
        format!("{BOM}--- a\n"),
        format!("{BOM}--- a: 1\n"),
        format!("{BOM}---\t a\n"),
        format!("{BOM}--- #c\n"),
        format!("{BOM}--- \n"),
        format!("{BOM}---\n"),
        format!("{BOM}---"),
        format!("{BOM}---\r\n"),
        format!("{BOM}---{NEL}"),
        // a mapping or directive the mark did not hide: refused
        format!("{BOM}---\na: 1\n"),
        format!("{BOM}---\r\na: 1\r\n"),
        format!("{BOM}--- a\nb: 1\n"),
        format!("{BOM}%YAML 1.2\n---\na: 1\n"),
        format!("{BOM}%YAML 1.1\n---\na: 1\n"),
        format!("{BOM}%YAML 1.2\r\n---\r\na: 1\r\n"),
        format!("{BOM}%FOO\n---\na: 1\n"),
        format!("{BOM}%\n"),
        format!("{BOM}%a\n"),
        // not a marker, so unchanged: a longer run, a word, a mark after a blank line
        format!("{BOM}---a\n"),
        format!("{BOM}----\n"),
        format!("{BOM}-- -\n"),
        format!("{BOM} ---\n"),
        format!("{BOM}\n---\na: 1\n"),
        format!("{BOM}\n%YAML 1.2\n---\na: 1\n"),
        format!("{BOM}# c\n---\na: 1\n"),
        format!("{BOM}# c\n%YAML 1.2\n---\na: 1\n"),
        format!("{BOM}a: 1\n"),
        format!("{BOM}a: --- b\n"),
        format!("{BOM}[---]\n"),
        format!("{BOM}\"---\"\n"),
        BOM.to_owned(),
        format!("{BOM}\n"),
        // the same shapes with no mark
        "--- ...\n".to_owned(),
        "--- a\n".to_owned(),
        "---\na: 1\n".to_owned(),
        "%YAML 1.2\n---\na: 1\n".to_owned(),
    ];
    all_agree(&cases, true).await;
    // Pinned: the reviewed input and its neighbours, by value.
    for (text, want) in [
        (format!("{BOM}--- ...\n"), "--- ..."),
        (format!("{BOM}--- a\n"), "--- a"),
        (format!("{BOM}---\n"), "---"),
    ] {
        assert_eq!(
            parse_yaml_bytes(Path::new("doc.yml"), text.as_bytes())
                .await
                .unwrap()
                .as_str(),
            Some(want),
            "{text:?}"
        );
        assert_eq!(
            parse_definition_yaml_bytes(Path::new("doc.yml"), text.as_bytes())
                .await
                .unwrap()
                .as_str(),
            Some(want),
            "{text:?} (strict)"
        );
    }
    for text in [
        format!("{BOM}---\na: 1\n"),
        format!("{BOM}%YAML 1.2\n---\na: 1\n"),
    ] {
        assert_eq!(shared(&text).await, Outcome::Refused, "{text:?}");
        assert_eq!(strict(&text).await, Outcome::Refused, "{text:?} (strict)");
    }
}

/// A document end that stands where no document has begun is refused by 1.0 and was refused by
/// the reader the budgeted decoder replaced; the safe parser reads it as nothing at all. It is
/// refused after blank lines, comments and a mark too, and not after a document or an explicit
/// start, where 1.0 reads it.
#[tokio::test]
async fn a_document_end_before_the_first_document_is_refused_as_1_0_refuses_it() {
    let cases = [
        "...\n".to_owned(),
        "...".to_owned(),
        "...\r\n".to_owned(),
        "... \n".to_owned(),
        "...\t\n".to_owned(),
        "... # note\n".to_owned(),
        "... a\n".to_owned(),
        "\n...\n".to_owned(),
        "# note\n...\n".to_owned(),
        "  # note\n\n...\n".to_owned(),
        "...\n...\n".to_owned(),
        "...\n---\na: 1\n".to_owned(),
        "...\na: 1\n".to_owned(),
        "...\n- a\n".to_owned(),
        "...\r\na: 1\r\n".to_owned(),
        format!("{BOM}\n...\n"),
        format!("{BOM}# note\n...\n"),
        format!("...{NEL}"),
        format!("# note{NEL}...\n"),
        // an explicit start, or a document, first: the end is read
        "---\n...\n".to_owned(),
        "--- a\n...\n".to_owned(),
        "--- a\n...\n...\n".to_owned(),
        "a: 1\n...\n".to_owned(),
        "a: 1\n...\n...\n".to_owned(),
        "a\n...\n".to_owned(),
        "# note\n---\na: 1\n...\n".to_owned(),
        "%YAML 1.2\n---\na: 1\n...\n".to_owned(),
        // not a marker
        "...a\n".to_owned(),
        "....\n".to_owned(),
        " ...\n".to_owned(),
        "a: ...\n".to_owned(),
        "[...]\n".to_owned(),
        "a: |\n  x\n...\n".to_owned(),
        "".to_owned(),
        "\n".to_owned(),
        "# note\n".to_owned(),
    ];
    all_agree(&cases, true).await;
    for text in ["...\n", "\n...\n", "# note\n...\n", "...\n---\na: 1\n"] {
        assert!(
            shared_error(text).await.contains(DOCEND),
            "shared reader on {text:?}"
        );
        assert!(
            strict_error(text).await.contains(DOCEND),
            "strict reader on {text:?}"
        );
    }
    // Scalar text that holds the marker is data.
    let value = parse_yaml_bytes(Path::new("doc.yml"), b"a: |\n  x\n  ...\n")
        .await
        .unwrap();
    assert_eq!(value["a"].as_str(), Some("x\n...\n"));
}

// ---- I2: a comment glued to the version -------------------------------------------------

/// libyaml reads `%YAML 1.2#c` as it reads `%YAML 1.2 #c`; the safe parser refused the glued
/// form. The text the parsers read has a space put in, which leaves the comment a comment.
#[tokio::test]
async fn a_comment_glued_to_the_yaml_version_is_read_as_1_0_reads_it() {
    let cases = [
        "%YAML 1.2#c\n---\na: 1\n".to_owned(),
        "%YAML 1.1#c\n---\na: 1\n".to_owned(),
        "%YAML 1.2#\n---\na: 1\n".to_owned(),
        "%YAML 1.2##\n---\na: 1\n".to_owned(),
        "%YAML 1.2#c: x\n---\na: 1\n".to_owned(),
        "%YAML 1.2#c\n---\n".to_owned(),
        "%YAML 1.2#c\n---\n...\n".to_owned(),
        "%YAML 1.2#c\r\n---\r\na: 1\r\n".to_owned(),
        "%YAML 1.2#c\r---\ra: 1\r".to_owned(),
        "%YAML 1.2\t#c\n---\na: 1\n".to_owned(),
        "%YAML\t1.2#c\n---\na: 1\n".to_owned(),
        "%YAML   1.2#c\n---\na: 1\n".to_owned(),
        "%YAML 123456789.2#c\n---\na: 1\n".to_owned(),
        "# note\n%YAML 1.2#c\n---\na: 1\n".to_owned(),
        "\n  # note\n\n%YAML 1.2#c\n---\na: 1\n".to_owned(),
        "%YAML 1.2#c\n# note\n---\na: 1\n".to_owned(),
        "%YAML 1.2#c\n\n---\na: 1\n".to_owned(),
        format!("{BOM}%YAML 1.2#c\n---\na: 1\n"),
        format!("{BOM}\n%YAML 1.2#c\n---\na: 1\n"),
        format!("{BOM}# note\n%YAML 1.2#c\n---\na: 1\n"),
        format!("%YAML 1.2#c{NEL}---\na: 1\n"),
        // the same, with the blank 1.0 and the safe parser both read
        "%YAML 1.2 #c\n---\na: 1\n".to_owned(),
        "%YAML 1.2\n---\na: 1\n".to_owned(),
        // still refused, as in 1.0: an unknown or malformed version, a second directive, a
        // second document
        "%YAML 1.3#c\n---\na: 1\n".to_owned(),
        "%YAML 1.0#c\n---\na: 1\n".to_owned(),
        "%YAML 1#c\n---\na: 1\n".to_owned(),
        "%YAML 1.#c\n---\na: 1\n".to_owned(),
        "%YAML 1.2.3#c\n---\na: 1\n".to_owned(),
        "%YAML 1.2x#c\n---\na: 1\n".to_owned(),
        "%YAML1.2#c\n---\na: 1\n".to_owned(),
        "%YAML 1.2#c\n%YAML 1.2#c\n---\na: 1\n".to_owned(),
        "%YAML 1.2#c\n%YAML 1.2\n---\na: 1\n".to_owned(),
        "%YAML 1.2#c".to_owned(),
        "%YAML 1.2#c\na: 1\n".to_owned(),
        "%YAML 1.2#c\n---\na: 1\n...\n%YAML 1.2#d\n---\nb: 2\n".to_owned(),
        "%FOO#c\n---\na: 1\n".to_owned(),
        "%TAG ! x#c\n---\na: 1\n".to_owned(),
        // not a directive: later lines, indented lines and scalar text are never edited
        "a: 1\n%YAML 1.2#c\n".to_owned(),
        "---\n%YAML 1.2#c\n".to_owned(),
        " %YAML 1.2#c\n---\na: 1\n".to_owned(),
        "---\na: |\n  x\n%YAML 1.2#c\n".to_owned(),
        "a: |\n  %YAML 1.2#c\n".to_owned(),
        "a: \"x\n  %YAML 1.2#c\"\n".to_owned(),
        "---\na: \"%YAML 1.2#c\"\n".to_owned(),
    ];
    all_agree(&cases, true).await;
    // The value is the mapping, and the comment is not in it.
    let value = parse_yaml_bytes(Path::new("doc.yml"), b"%YAML 1.2#c\n---\na: 1\n")
        .await
        .unwrap();
    assert_eq!(value["a"].as_i64(), Some(1));
    assert_eq!(value.as_mapping().map(|m| m.len()), Some(1));
    let value = parse_definition_yaml_bytes(Path::new("doc.yml"), b"%YAML 1.1#c\n---\na: 1\n")
        .await
        .unwrap();
    assert_eq!(value, serde_json::json!({"a": 1}));
    // Scalar text that looks like the directive is kept as it is written.
    let value = parse_yaml_bytes(Path::new("doc.yml"), b"a: |\n  %YAML 1.2#c\n")
        .await
        .unwrap();
    assert_eq!(value["a"].as_str(), Some("%YAML 1.2#c\n"));
}

/// The repair copies a text only when it needs one: a text that has none of the shapes is
/// borrowed as it came, and a copy differs from the original by exactly what the repair adds.
#[test]
fn the_prepared_text_is_borrowed_unless_a_repair_needs_a_copy() {
    use std::borrow::Cow;
    for text in [
        "a: 1\n",
        "",
        "%YAML 1.2\n---\na: 1\n",
        "%YAML 1.2 #c\n---\na: 1\n",
        "# c\n---\na: 1\n",
        "a: 1\n%YAML 1.2#c\n",
        "---\n%YAML 1.2#c\n",
        " %YAML 1.2#c\n",
    ] {
        assert!(
            matches!(prepare_text(text), Ok(Cow::Borrowed(t)) if t == text),
            "{text:?}"
        );
    }
    // A mark is one column of the first line, so its text is always a copy, shifted by a space
    // (was borrowed without the mark, before the first-line block collection was restored).
    let marked = format!("{BOM}a: 1\n");
    assert!(matches!(prepare_text(&marked), Ok(Cow::Owned(t)) if t == " a: 1\n"));
    assert_eq!(prepare_text(BOM).unwrap(), " ");
    assert_eq!(
        prepare_text(&format!("{BOM}\n%YAML 1.2#c\n---\n")).unwrap(),
        " \n%YAML 1.2 #c\n---\n",
        "a glued comment after a mark is still separated"
    );
    assert_eq!(
        prepare_text(&format!("{BOM}%YAML 1.2#c\n")).unwrap(),
        " %YAML 1.2#c\n",
        "a first line that begins `%YAML` after a mark is scalar text, left as it is"
    );
    assert_eq!(
        prepare_text("%YAML 1.2#c\n---\n").unwrap(),
        "%YAML 1.2 #c\n---\n"
    );
    assert_eq!(
        prepare_text("# n\n%YAML 1.1#c\r\n%YAML 1.2#d\n---\n").unwrap(),
        "# n\n%YAML 1.1 #c\r\n%YAML 1.2 #d\n---\n"
    );
    assert_eq!(
        prepare_text(&format!("{BOM}--- a")).unwrap(),
        " --- a",
        "the mark's column is kept"
    );
    assert_eq!(prepare_text(&format!("{BOM}%a")).unwrap(), " %a");
    assert!(prepare_text(&format!("{BOM}...")).is_err());
    // Only a second mark right after the first is refused here. A later one is scalar data to
    // libyaml; the policy lexer judges it with the scalar spans (`a_raw_mark_inside_a_scalar_is_data`).
    assert!(prepare_text(&format!("{BOM}{BOM}a")).is_err());
    assert_eq!(
        prepare_text(&format!("{BOM}a{BOM}")).unwrap(),
        format!(" a{BOM}")
    );
}

// ---- R1: a first line that opens a block collection, after a byte-order mark ------------

/// Documents whose first line, after a leading mark, opens a block collection that goes on at
/// column 0. libyaml counts the mark as a column, so line 1 begins one column in and line 2
/// dedents: 1.0 refuses each of them (E63, restored). Each is also pinned by `legacy`.
const BOM_FIRST_LINE_REFUSED: &[(&str, &str)] = &[
    ("mapping", concat!("\u{feff}", "a: 1\nb: 2\n")),
    ("mapping, CRLF", concat!("\u{feff}", "a: 1\r\nb: 2\r\n")),
    ("mapping, CR", concat!("\u{feff}", "a: 1\rb: 2\r")),
    ("mapping, NEL", concat!("\u{feff}", "a: 1\u{85}b: 2\n")),
    (
        "mapping, nested value",
        concat!("\u{feff}", "name: x\nitems:\n  - 1\n"),
    ),
    ("sequence", concat!("\u{feff}", "- a\n- b\n")),
    ("explicit key", concat!("\u{feff}", "? a\n: b\n")),
    ("anchored mapping", concat!("\u{feff}", "&x a: 1\nb: *x\n")),
    ("indented mapping", concat!("\u{feff}", "  a: 1\n  b: 2\n")),
    (
        "one column in, second at column 1",
        concat!("\u{feff}", " a: 1\n b: 2\n"),
    ),
    (
        "quoted value continued one column in, then a sibling at column 0",
        concat!("\u{feff}", "k: \"a\n b\"\nj: 1\n"),
    ),
];

/// The same marks that 1.0 reads, because the mark is not what stops the document: a single
/// entry, a first line that holds no collection, a mark alone on its line, and a second line
/// at the column libyaml gives the first.
const BOM_FIRST_LINE_ACCEPTED: &[(&str, &str)] = &[
    ("one key", concat!("\u{feff}", "a: 1\n")),
    (
        "one key, nested",
        concat!("\u{feff}", "a:\n  b: 1\n  c: 2\n"),
    ),
    ("one item", concat!("\u{feff}", "- a\n")),
    ("one explicit key", concat!("\u{feff}", "? a\n")),
    ("flow mapping", concat!("\u{feff}", "{a: 1, b: 2}\n")),
    ("flow sequence over lines", concat!("\u{feff}", "[a,\nb]\n")),
    ("quoted scalar", concat!("\u{feff}", "\"x\"\n")),
    (
        "mark alone on the line",
        concat!("\u{feff}", "\na: 1\nb: 2\n"),
    ),
    (
        "mark alone, then a sequence",
        concat!("\u{feff}", "\n- a\n- b\n"),
    ),
    (
        "mark alone, then an explicit key",
        concat!("\u{feff}", "\n? a\n: b\n"),
    ),
    ("comment first", concat!("\u{feff}", "# note\na: 1\nb: 2\n")),
    (
        "explicit start on line 2",
        concat!("\u{feff}", "\n---\na: 1\nb: 2\n"),
    ),
    (
        "directive on line 2",
        concat!("\u{feff}", "\n%YAML 1.2\n---\na: 1\nb: 2\n"),
    ),
    ("start and a scalar", concat!("\u{feff}", "--- a\n")),
    (
        "the second line at the first line's column",
        concat!("\u{feff}", " a: 1\n  b: 2\n"),
    ),
    // libyaml reads a quoted value's continuation line wherever it begins, so the one column the
    // mark gives the first line's key is no reason for the parser to refuse a line at that
    // column.
    (
        "double-quoted value, continued one column in",
        concat!("\u{feff}", "k: \"a\n b\"\n"),
    ),
    (
        "single-quoted value, continued one column in",
        concat!("\u{feff}", "k: 'a\n b'\n"),
    ),
    (
        "quoted value with a document marker one column in",
        concat!("\u{feff}", "'k': \"a\\n\n ---\\N\n     \\_\"\n"),
    ),
    (
        "quoted value, continued one column in, CRLF",
        concat!("\u{feff}", "k: \"a\r\n b\r\n  c\"\r\n"),
    ),
    (
        "quoted value on its own line, continued one column in",
        concat!("\u{feff}", "k:\n  \"a\n b\"\n"),
    ),
    (
        "key one column in, quoted value continued at the key's column",
        concat!("\u{feff}", "  k: \"a\n   b\"\n"),
    ),
    (
        "CRLF, mark alone",
        concat!("\u{feff}", "\r\na: 1\r\nb: 2\r\n"),
    ),
];

/// Every named document here reads as 1.0 reads it, in the shared and the strict reader, and
/// the lists keep both outcomes: a refusal that stops being one, or a control that begins to
/// refuse, fails by name.
#[tokio::test]
async fn a_first_line_block_collection_after_a_mark_is_read_as_1_0_reads_it() {
    for (name, text) in BOM_FIRST_LINE_REFUSED {
        assert_eq!(legacy(text), Outcome::Refused, "1.0 on {name}");
        assert_eq!(shared(text).await, Outcome::Refused, "shared on {name}");
        assert_eq!(strict(text).await, Outcome::Refused, "strict on {name}");
        // Without the mark the same document is one 1.0 reads: the mark is what it refuses.
        let bare = text.trim_start_matches(BOM);
        assert_ne!(
            legacy(bare),
            Outcome::Refused,
            "1.0 without the mark on {name}"
        );
        assert_eq!(
            shared(bare).await,
            legacy(bare),
            "shared without the mark on {name}"
        );
    }
    for (name, text) in BOM_FIRST_LINE_ACCEPTED {
        let want = legacy(text);
        assert_ne!(want, Outcome::Refused, "1.0 on {name}");
        assert_eq!(shared(text).await, want, "shared on {name}");
        assert!(
            matches!(strict(text).await, Outcome::Value(_)),
            "strict on {name}"
        );
    }
    all_agree(
        BOM_FIRST_LINE_REFUSED
            .iter()
            .chain(BOM_FIRST_LINE_ACCEPTED)
            .map(|(_, text)| *text),
        true,
    )
    .await;
}

/// A tab where the first line would begin is not indentation to libyaml, with or without the
/// space of column the mark gives, and the shift must not make it one.
#[tokio::test]
async fn a_tab_after_a_mark_is_read_as_1_0_reads_it() {
    let cases = [
        format!("{BOM}\t{{}}\n"),
        format!("{BOM}\ta: 1\n"),
        format!("{BOM} \ta: 1\n"),
        format!("{BOM}\n\ta: 1\n"),
        format!("{BOM}a: 1\t# c\n"),
    ];
    all_agree(&cases, true).await;
    for text in &cases[..3] {
        assert_eq!(legacy(text), Outcome::Refused, "1.0 on {text:?}");
        assert_eq!(shared(text).await, Outcome::Refused, "{text:?}");
    }
}

// ---- E50: a raw mark inside a scalar is data -------------------------------------------

/// A raw byte-order mark that is not the first character is scalar data to libyaml, wherever a
/// scalar can hold it: the readers keep it, as 1.0 does. (An earlier slice refused every later
/// mark; the policy lexer now tells a scalar's span from source syntax.)
#[tokio::test]
async fn a_raw_mark_inside_a_scalar_is_data() {
    let kept = [
        format!("a: \"x{BOM}y\"\n"),
        format!("a: 'x{BOM}y'\n"),
        format!("a: x{BOM}y\n"),
        format!("a: x{BOM}\n"),
        format!("a: |\n  x{BOM}y\n"),
        format!("a: |\n  {BOM}x\n"),
        format!("a: >\n  x{BOM}y\n  z\n"),
        format!("\"k{BOM}j\": 1\n"),
        format!("k{BOM}j: 1\n"),
        format!("- x{BOM}\n- \"{BOM}\"\n"),
        format!("a: [x{BOM}y, 'p{BOM}q']\n"),
        format!("{BOM}\na: \"x{BOM}y\"\n"),
    ];
    all_agree(&kept, true).await;
    for text in &kept {
        assert_ne!(shared(text).await, Outcome::Refused, "{text:?}");
    }
    // Source syntax is not scalar data: a second leading mark, a mark in a comment and a mark
    // that starts a later line are refused by name, as the signed mark rule always did (1.0 reads
    // some of these, which the manual records).
    for text in [
        format!("a: 1\n{BOM}b: 2\n"),
        format!("a: 1 # c{BOM}\n"),
        format!("{BOM}{BOM}a: 1\n"),
        format!("a: 1\n{BOM}\n"),
        format!("a:\n  - 1\n{BOM}- 2\n"),
    ] {
        assert_eq!(shared(&text).await, Outcome::Refused, "{text:?}");
        assert_eq!(strict(&text).await, Outcome::Refused, "{text:?}");
    }
}
