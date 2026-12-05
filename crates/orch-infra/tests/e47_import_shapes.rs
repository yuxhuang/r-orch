//! E47 importer refusals through whole-source preflight.

use orch_infra::import::preflight::{Options, SystemProbe, preflight};
use std::sync::Arc;

const NEL: &str = "\u{85}";
const LS: &str = "\u{2028}";
const PS: &str = "\u{2029}";

/// What the importer's whole-source check refused `bytes` with, as the only task file of a
/// source: (rule, limit, observed, detail), or `None` if the check passed.
async fn importer_refusal(bytes: &[u8]) -> Option<(String, u64, u64, String)> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(".orchestry/tasks/tsk_a.yml");
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, bytes).unwrap();
    let report = preflight(
        dir.path().to_owned(),
        Options::default(),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    let report = serde_json::to_value(&report).unwrap();
    let first = report["refusals"]["listed"]
        .as_array()
        .unwrap()
        .first()?
        .clone();
    Some((
        first["rule"].as_str().unwrap().to_owned(),
        first["limit"].as_u64().unwrap_or(0),
        first["observed"].as_str().map_or(0, |n| n.parse().unwrap()),
        first["detail"].as_str().unwrap_or_default().to_owned(),
    ))
}

async fn rule(text: &str) -> Option<String> {
    importer_refusal(text.as_bytes()).await.map(|r| r.0)
}

/// Whether none of the importer's YAML rules refused `text`. A document whose value is the wrong
/// type for a task is still `unreadable` here: these shapes are put where a task has no place
/// for them, and the exact readback is checked in the crate's own matrix.
async fn passes_the_yaml_rules(text: &str) -> bool {
    matches!(rule(text).await.as_deref(), None | Some("unreadable"))
}

/// A task file with `title` replaced by the given YAML text, so the importer's check passes a
/// document that is a task and the rule that refuses it is the one under test.
fn task_yaml(title: &str) -> String {
    format!(
        "id: tsk_a\ntitle: {title}\ndescription: d\nstatus: todo\npriority: 2\n\
         created_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\n\
         attempts: 0\nmax_attempts: 3\n"
    )
}

#[tokio::test]
async fn a_raw_ls_or_ps_is_refused_with_its_own_rule_wherever_it_stands() {
    for b in [LS, PS] {
        for text in [
            task_yaml(&format!("'a{b}b'")),
            task_yaml(&format!("\"a{b}b\"")),
            task_yaml(&format!("a{b}b")),
            task_yaml(&format!("|-\n  a{b}b")),
            format!("# c{b}d\n{}", task_yaml("t")),
            format!("{}# c{b}\n", task_yaml("t")),
            format!("%YAML 1.1{b}---\n{}", task_yaml("t")),
        ] {
            let refusal = importer_refusal(text.as_bytes()).await.expect(&text);
            assert_eq!(
                (refusal.0.as_str(), refusal.1, refusal.2),
                ("line_break", 0, 1),
                "{text:?}"
            );
            assert!(
                refusal.3.contains("stricter than the 1.0 reader"),
                "{text:?}"
            );
        }
    }
}

#[tokio::test]
async fn a_refusal_names_the_rule_and_echoes_nothing_of_the_document() {
    for text in [
        "k: 'private-marker\u{2028}more'\n".to_owned(),
        format!("{}z: |\n  \n", task_yaml("private-marker")),
        task_yaml("{'private-marker\nmore': 1}"),
        format!("{}z: |\n  private-marker", task_yaml("t")),
    ] {
        let (rule, _, _, detail) = importer_refusal(text.as_bytes()).await.expect(&text);
        assert!(
            [
                "line_break",
                "block_scalar_blank",
                "implicit_key",
                "block_scalar_eof",
                "unreadable"
            ]
            .contains(&rule.as_str()),
            "{rule}"
        );
        assert!(!detail.contains("private"), "{detail}");
    }
}

#[tokio::test]
async fn a_raw_nel_is_read_as_the_lf_it_is_and_never_refused_for_being_one() {
    for template in [
        "'a{B}b'",
        "\"a{B}b\"",
        "a{B}b",
        "'a{B}  b'",
        "|-\n  a{B}b",
        ">-\n  a{B}b\n",
    ] {
        let nel = task_yaml(&template.replace("{B}", NEL));
        let lf = task_yaml(&template.replace("{B}", "\n"));
        let got = importer_refusal(nel.as_bytes()).await.map(|r| r.0);
        assert_ne!(got.as_deref(), Some("line_break"), "{nel:?}");
        // As its LF twin is read, and refused.
        assert_eq!(
            got,
            importer_refusal(lf.as_bytes()).await.map(|r| r.0),
            "{nel:?}"
        );
    }
    // A NEL that stands where a task is whole imports: nothing refuses it.
    assert_eq!(rule(&task_yaml("'a\u{85}  b'")).await, None);
    assert!(passes_the_yaml_rules(&task_yaml("a\u{85}\u{85}")).await);
}

#[tokio::test]
async fn an_escape_is_data_not_a_break() {
    for escape in ["\\N", "\\L", "\\P"] {
        assert_eq!(rule(&task_yaml(&format!("\"a{escape}b\""))).await, None);
    }
}

#[tokio::test]
async fn shapes_the_two_readers_read_differently_are_refused_with_their_own_rule() {
    for (name, text, want) in [
        (
            "blank literal",
            format!("{}z: |\n  \n", task_yaml("t")),
            "block_scalar_blank",
        ),
        (
            "empty literal",
            format!("{}z: |\n", task_yaml("t")),
            "block_scalar_blank",
        ),
        (
            "blank folded",
            format!("{}z: >+\n\n  \n", task_yaml("t")),
            "block_scalar_blank",
        ),
        (
            "last line, no break",
            format!("{}z: |\n  text", task_yaml("t")),
            "block_scalar_eof",
        ),
        (
            "key across lines in a flow mapping",
            task_yaml("{'a\n b': 1}"),
            "implicit_key",
        ),
        (
            "colon on a later line",
            task_yaml("{'a'\n : 1}"),
            "implicit_key",
        ),
        (
            "key over 1,024 characters",
            task_yaml(&format!("{{{}: 1}}", "a".repeat(1025))),
            "implicit_key",
        ),
    ] {
        assert_eq!(rule(&text).await.as_deref(), Some(want), "{name}");
    }
    // Close neighbours that 1.0 reads alike are read.
    for (name, text) in [
        ("literal with text", task_yaml("|\n  a\n")),
        ("strip with no text", task_yaml("|-\n")),
        (
            "last line, strip",
            format!("{}z: |-\n  text", task_yaml("t")),
        ),
        (
            "key of exactly 1,024",
            task_yaml(&format!("{{{}: 1}}", "a".repeat(1024))),
        ),
        ("explicit key across lines", task_yaml("{? 'a\n b' : 1}")),
        ("key on one line", task_yaml("{'a': 1, b: 2}")),
    ] {
        assert!(passes_the_yaml_rules(&text).await, "{name}");
    }
}

#[tokio::test]
async fn the_byte_limit_counts_the_original_bytes_of_a_nel_document() {
    let ceiling = 1_048_576usize;
    // A comment of NELs, padded to the ceiling in bytes: 2 bytes each, so far fewer characters.
    let head = task_yaml("t");
    let mut text = format!("{head}#");
    while text.len() + 2 <= ceiling {
        text.push_str(NEL);
    }
    while text.len() < ceiling {
        text.push('x');
    }
    assert_eq!(text.len(), ceiling);
    assert_ne!(rule(&text).await.as_deref(), Some("bytes"));
    text.push('x');
    let over = importer_refusal(text.as_bytes()).await.unwrap();
    assert_eq!(over.0, "bytes");
}
