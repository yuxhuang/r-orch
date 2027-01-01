use super::*;
use clap::{CommandFactory, Parser};
use orch_proto::error::ErrorCode;
use orch_proto::v3::db_prune::DbPruneFrame;
use orch_proto::v3::db_query::{DbQueryFrame, DbQueryRequest, MAX_STATEMENT_BYTES};
use std::num::NonZeroU64;

mod status_verify;

/// The group as registration would mount it, without registering it.
#[derive(Debug, Parser)]
struct Harness {
    #[command(subcommand)]
    command: DbSub,
}

fn parse(args: &[&str]) -> Result<DbSub, clap::Error> {
    Harness::try_parse_from(std::iter::once("db").chain(args.iter().copied()))
        .map(|harness| harness.command)
}

fn id() -> RequestId {
    RequestId(NonZeroU64::new(7).unwrap())
}

fn line(args: &[&str]) -> String {
    serde_json::to_string(&parse(args).unwrap().request(id()).unwrap()).unwrap()
}

fn raw(json: &str) -> Box<RawValue> {
    RawValue::from_string(json.to_owned()).unwrap()
}

fn human(args: &[&str], result: &str) -> Result<String, ErrorBody> {
    parse(args)
        .unwrap()
        .render(&raw(result), &Styles::plain(), None)
        .map(|output| output.stdout)
}

#[test]
fn the_group_is_not_registered() {
    for args in [
        &["orch", "db", "query", "SELECT 1"][..],
        &["orch", "db", "prune", "--dry-run"],
        &["orch", "db", "restore", "/x"],
    ] {
        assert_eq!(
            crate::tree::Cli::try_parse_from(args).unwrap_err().kind(),
            clap::error::ErrorKind::InvalidSubcommand,
            "{args:?}"
        );
    }
    assert!(crate::tree::Cli::command().find_subcommand("db").is_none());
}

#[test]
fn query_becomes_the_typed_request() {
    let text = line(&["query", "SELECT id FROM diag_tasks", "--limit", "5"]);
    assert_eq!(
        text,
        r#"{"id":7,"req":{"op":"db.query","args":{"statement":"SELECT id FROM diag_tasks","limit":5}}}"#
    );
    let frame = DbQueryFrame::decode(text.as_bytes()).unwrap();
    assert_eq!(
        parse(&["query", "SELECT id FROM diag_tasks", "--limit", "5"])
            .unwrap()
            .request(id())
            .unwrap(),
        DbRequest::Query(frame)
    );
    // No limit leaves the daemon its default; the statement is not read here.
    let text = line(&["query", "DROP TABLE x; --"]);
    let DbQueryRequest::Query(args) = DbQueryFrame::decode(text.as_bytes()).unwrap().req;
    assert_eq!(
        (args.statement.as_str(), args.limit),
        ("DROP TABLE x; --", None)
    );
}

#[test]
fn prune_becomes_the_typed_request() {
    for (args, expected) in [
        (&["prune"][..], r#"{"dry_run":false,"older_than":null}"#),
        (
            &["prune", "--dry-run"],
            r#"{"dry_run":true,"older_than":null}"#,
        ),
        (
            &["prune", "--older-than", "4294967295"],
            r#"{"dry_run":false,"older_than":4294967295}"#,
        ),
        (
            &["prune", "--older-than", "0", "--dry-run"],
            r#"{"dry_run":true,"older_than":0}"#,
        ),
    ] {
        let text = line(args);
        assert_eq!(
            text,
            format!(r#"{{"id":7,"req":{{"op":"db.prune","args":{expected}}}}}"#),
            "{args:?}"
        );
        assert!(DbPruneFrame::decode(text.as_bytes()).is_ok(), "{args:?}");
    }
}

#[test]
fn arguments_past_their_bounds_are_refused_without_their_text() {
    let exact = "é".repeat(MAX_STATEMENT_BYTES / 2);
    assert!(parse(&["query", &exact]).unwrap().request(id()).is_ok());
    let over = format!("{exact}a");
    for (args, message) in [
        (
            &["query", over.as_str()][..],
            "the statement is over 16384 bytes",
        ),
        (
            &["query", "secret", "--limit", "0"],
            "--limit is 1 to 100000 rows",
        ),
        (
            &["query", "secret", "--limit", "100001"],
            "--limit is 1 to 100000 rows",
        ),
    ] {
        let error = parse(args).unwrap().request(id()).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArguments);
        assert_eq!(error.exit_code, 2);
        assert_eq!(error.execution, Execution::NotExecuted);
        assert_eq!(error.message.as_str(), message);
    }
    assert!(
        parse(&["query", "x", "--limit", "100000"])
            .unwrap()
            .request(id())
            .is_ok()
    );
}

#[test]
fn a_malformed_invocation_is_a_parse_error() {
    for args in [
        &["query"][..],
        &["query", "a", "b"],
        &["query", "a", "--limit"],
        &["query", "a", "--limit", "1.5"],
        &["query", "a", "--limit", "4294967296"],
        &["query", "a", "--limit", "1", "--limit", "2"],
        &["prune", "--older-than"],
        &["prune", "--older-than", "-1"],
        &["prune", "--older-than", "4294967296"],
        &["prune", "--older-than", "30d"],
        &["prune", "30"],
        &["prune", "--dry-run=false"],
        &["prune", "--yes"],
    ] {
        assert!(parse(args).is_err(), "{args:?}");
    }
}

#[test]
fn help_says_what_the_age_can_and_cannot_do() {
    let mut command = Harness::command();
    let help = command
        .find_subcommand_mut("prune")
        .unwrap()
        .render_long_help()
        .to_string();
    for needed in [
        "whole days",
        "4294967295",
        "only lengthen",
        "never",
        "retention.events",
        "deletes nothing",
    ] {
        assert!(help.contains(needed), "{needed} missing from:\n{help}");
    }
}

const ROWS: &str = r#"{"columns":["id","n"],"rows":[[{"type":"text","value":"a\nb\u001b[2J\u202e"},{"type":"integer","value":"-3"}],[{"type":"null"},{"type":"real","value":1.5}]]}"#;

#[test]
fn query_rows_are_a_table_with_outside_text_escaped() {
    let text = r"a\u{a}b\u{1b}[2J\u{202e}";
    assert_eq!(text.len(), 24);
    assert_eq!(
        human(&["query", "x"], ROWS).unwrap(),
        format!(
            "  {:<26}n    \n  {text}  -3   \n  {:<26}1.5  \n",
            "id", "NULL"
        )
    );
    // A column name is outside text too.
    let named = r#"{"columns":["\u001b]0;x\u0007"],"rows":[]}"#;
    assert_eq!(
        human(&["query", "x"], named).unwrap(),
        "  \\u{1b}]0;x\\u{7}  \n"
    );
}

#[test]
fn one_wide_cell_does_not_pad_every_other_row_to_its_width() {
    let wide = "w".repeat(100_000);
    let rows = vec![r#"[{"type":"text","value":"s"}]"#; 1_000].join(",");
    let result =
        format!(r#"{{"columns":["c"],"rows":[[{{"type":"text","value":"{wide}"}}],{rows}]}}"#);
    let output = human(&["query", "x"], &result).unwrap();
    assert!(output.contains(&wide));
    assert!(output.len() < wide.len() + 100 * 1_000, "{}", output.len());
}

#[test]
fn prune_counts_say_whether_anything_was_deleted() {
    let result = r#"{"runs":2,"events":40,"explanations":["failed runs: kept\u001b"]}"#;
    assert_eq!(
        human(&["prune"], result).unwrap(),
        "  Deleted 40 events from 2 runs.\n  failed runs: kept\\u{1b}\n"
    );
    assert_eq!(
        human(&["prune", "--dry-run"], result).unwrap(),
        "  Dry run: would delete 40 events from 2 runs.\n  failed runs: kept\\u{1b}\n"
    );
}

#[test]
fn structured_output_is_the_typed_result() {
    let prune = r#"{"runs":2,"events":40,"explanations":["kept"]}"#;
    for (args, result) in [(&["prune"][..], prune), (&["query", "x"], ROWS)] {
        let command = parse(args).unwrap();
        for format in [StructuredFormat::Json, StructuredFormat::Yaml] {
            let output = command
                .render(&raw(result), &Styles::plain(), Some(format))
                .unwrap();
            assert_eq!(output.exit_code, 0);
            let back: serde_json::Value = serde_yaml_ng::from_str(&output.stdout).unwrap();
            assert_eq!(
                back,
                serde_json::from_str::<serde_json::Value>(result).unwrap(),
                "{args:?} {format:?}"
            );
        }
    }
}

/// The C0 and C1 controls, DEL and every `Bidi_Control` character.
fn terminal_controls() -> Vec<char> {
    ('\0'..='\u{1f}')
        .chain('\u{7f}'..='\u{9f}')
        .chain(['\u{61c}', '\u{200e}', '\u{200f}'])
        .chain('\u{202a}'..='\u{202e}')
        .chain('\u{2066}'..='\u{2069}')
        .collect()
}

/// An `ok` result that carries the given text in one of its strings.
type ReplyWith = fn(&str) -> serde_json::Value;

#[test]
fn no_format_writes_a_control_of_outside_text_to_the_terminal() {
    let controls = terminal_controls();
    let hostile: String = "a\nb\u{1b}[2J\u{202e}"
        .chars()
        .chain(controls.iter().copied())
        .collect();
    let replies: [(&[&str], ReplyWith); 3] = [
        (
            &["query", "x"],
            |name| serde_json::json!({"columns": [name], "rows": []}),
        ),
        (
            &["query", "x"],
            |value| serde_json::json!({"columns": ["c"], "rows": [[{"type": "text", "value": value}]]}),
        ),
        (
            &["prune"],
            |explanation| serde_json::json!({"runs": 0, "events": 0, "explanations": [explanation]}),
        ),
    ];
    for (args, reply) in replies {
        let command = parse(args).unwrap();
        let expected = reply(&hostile);
        for format in [
            None,
            Some(StructuredFormat::Json),
            Some(StructuredFormat::Yaml),
        ] {
            let render = |result: serde_json::Value| {
                command
                    .render(&raw(&result.to_string()), &Styles::plain(), format)
                    .unwrap()
                    .stdout
            };
            let output = render(expected.clone());
            // A newline is the layout's own, so the text must add no line.
            let leaked: Vec<char> = output
                .chars()
                .filter(|c| *c != '\n' && controls.contains(c))
                .collect();
            assert!(leaked.is_empty(), "{args:?} {format:?} wrote {leaked:?}");
            assert_eq!(
                output.lines().count(),
                render(reply("x")).lines().count(),
                "{args:?} {format:?}"
            );
            let back: serde_json::Value = match format {
                Some(StructuredFormat::Json) => serde_json::from_str(&output).unwrap(),
                Some(StructuredFormat::Yaml) => serde_yaml_ng::from_str(&output).unwrap(),
                None => {
                    for c in &controls {
                        let shown = c.escape_unicode().to_string();
                        assert!(output.contains(&shown), "{args:?} lost {shown}");
                    }
                    continue;
                }
            };
            assert_eq!(back, expected, "{args:?} {format:?}");
        }
    }
}

#[test]
fn a_reply_that_is_not_this_commands_result_is_an_error() {
    let prune = r#"{"runs":1,"events":1,"explanations":[]}"#;
    let query = r#"{"columns":[],"rows":[]}"#;
    for (args, result, message) in [
        (
            &["query", "x"][..],
            prune,
            "cannot read the daemon's db.query result",
        ),
        (
            &["prune"],
            query,
            "cannot read the daemon's db.prune result",
        ),
    ] {
        let error = human(args, result).unwrap_err();
        assert_eq!(error.code, ErrorCode::General);
        assert_eq!(error.exit_code, 1);
        assert_eq!(error.message.as_str(), message);
        // The daemon answered `ok`, so what was asked has happened.
        assert_eq!(error.execution, Execution::Completed);
    }
}

#[test]
fn vacuum_parses_offline_and_is_no_daemon_request() {
    let command = parse(&["vacuum"]).expect("parse db vacuum");
    assert!(matches!(command, DbSub::Vacuum));
    let refused = command.request(id()).expect_err("no daemon request");
    assert_eq!(refused.code, ErrorCode::InvalidArguments);
    let refused = command
        .render(&raw("{}"), &Styles::plain(), None)
        .expect_err("no daemon reply");
    assert_eq!(refused.code, ErrorCode::InvalidArguments);
    assert!(parse(&["vacuum", "--yes"]).is_err());
    assert!(crate::tree::Cli::try_parse_from(["orch", "db", "vacuum"]).is_err());
}
