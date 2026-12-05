//! The public readers against the 1.0 reader (`serde_yaml_ng`, libyaml) on a raw NEL, an
//! explicit float, a `%YAML` directive and a leading byte-order mark. Synthetic documents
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
    // A quoted scalar whose next line starts at column zero is one the safe parser refuses in
    // an LF spelling too, a recorded difference from 1.0 (the manual's "Continuations at
    // column zero can be refused"). A raw NEL is that LF, so these are refused, and never
    // read with the NEL left in the value.
    for text in [
        format!("a: \"x{NEL}y\"\n"),
        format!("a: 'x{NEL}y'\n"),
        format!("a: \"x{NEL}{NEL}y\"\n"),
        format!("a: \"x\r{NEL}y\"\n"),
        format!("a: \"x{NEL}\r\ny\"\n"),
        format!("a: \"x\\N{NEL}y\"\n"),
        format!("{BOM}a: \"x{NEL}y\"\n"),
    ] {
        assert_ne!(legacy(&text), Outcome::Refused, "1.0 reads {text:?}");
        for reader in [shared(&text).await, strict(&text).await] {
            assert_eq!(reader, Outcome::Refused, "{text:?}");
        }
        if !text.contains('\r') {
            let twin = text.replace(NEL, "\n");
            assert_eq!(
                legacy(&twin),
                legacy(&text),
                "1.0 reads the twin of {text:?}"
            );
            assert_eq!(
                shared(&twin).await,
                Outcome::Refused,
                "the twin of {text:?}"
            );
        }
    }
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
