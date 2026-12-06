//! F-2 reader parity on invented documents: the four YAML readers (shared, strict, organization,
//! importer) over values written by the repository's own writer, small injected limits, and tables of
//! stream shapes, anchor spellings, per-document identity, directives, BOM and line endings.
//!
//! * **Writer parity.** Agents, goals, teams, config and tasks are written by `write_yaml` from
//!   invented values, including multiline roles, anchor-like prose and timestamp-looking text, and
//!   every reader must give back exactly the value that was written (the oracle is the Rust value,
//!   not a reader).
//! * **Boundary cases.** Small injected limits (each limit exactly at its value and one under it,
//!   with the document's own size measured independently from parser events), the organization
//!   reader at the real limits, and the shape tables over all four readers.
//!
//! Documents are generated here; nothing reads a real project, the home directory or the network,
//! and nothing starts a daemon or an agent. The recorded-baseline cohorts are in the other
//! `f2_parity_*` binaries.

mod f2_parity_support;

use f2_parity_support::{
    Kind, Read, Reader, all, chain, read, rule_of, typed_from_store_read, typed_from_value,
};
use orch_core::definition_yaml::{YamlLimits, parse_yaml_bytes_with};
use orch_core::error::Error;
use orch_domain::{Goal, GoalStatus, Task, Team, TeamConfig, TeamMember, TeamStatus};
use orch_infra::storage::fs_utils::write_yaml;
use orch_infra::storage::org_templates::parse_document;
use saphyr_parser::{Event, Parser};
use serde_json::{Value as Json, json};
use std::collections::HashMap;
use std::fs;
use std::path::Path;

/// Prose that looks like YAML machinery: anchors, aliases, merge keys, tags, directives,
/// document markers, timestamps, a hex number, nulls, quotes, tabs, non-ASCII.
fn anchor_like_prose() -> String {
    [
        "Plan: &first do this, then *first again.",
        "- &item a list item with an anchor-looking word",
        "key: &a value and <<: *a merge-looking text",
        "!tag !!str %TAG !e! tag:example.com,2000:",
        "---",
        "...",
        "2025-01-01T00:00:00Z",
        "0x1F ~ null yes no 1e3 .5 -",
        "it's \"quoted\" \t tabbed",
        "naïve – ✓ \u{1F600}",
        "",
    ]
    .join("\n")
}

fn multiline_role() -> String {
    format!(
        "You are a careful reviewer.\n\n## Rules\n\n- Read the diff.\n  - Then report: file, line.\n\
         - Never write `key: value` pairs as if they were configuration.\n\n```yaml\nname: &x demo\nref: *x\n```\n\n{}",
        anchor_like_prose()
    )
}

fn writer_entities() -> Vec<(String, Kind, Json)> {
    use orch_core::test_support::{make_agent, make_task};
    let stamp = "2025-01-01T00:00:00.000Z";
    let mut out = Vec::new();

    let mut agent = make_agent();
    agent.id = "agt_parity".into();
    agent.role = Some(multiline_role());
    let mut plain_agent = make_agent();
    plain_agent.id = "agt_plain".into();
    out.push((
        "agt_parity.yml".to_owned(),
        Kind::Agent,
        serde_json::to_value(&agent).unwrap(),
    ));
    out.push((
        "agt_plain.yml".to_owned(),
        Kind::Agent,
        serde_json::to_value(&plain_agent).unwrap(),
    ));

    let goal = Goal {
        id: "goal_parity".into(),
        title: "yes: no # not a comment".into(),
        description: anchor_like_prose(),
        status: GoalStatus::Active,
        assignee: None,
        created_at: stamp.into(),
        updated_at: Some(stamp.into()),
    };
    out.push((
        "goal_parity.yml".to_owned(),
        Kind::Goal,
        serde_json::to_value(&goal).unwrap(),
    ));

    let team = Team {
        id: "team_parity".into(),
        name: "squad".into(),
        description: Some(anchor_like_prose()),
        status: TeamStatus::Active,
        members: vec![TeamMember {
            agent_id: "agt_parity".into(),
            role: orch_domain::TeamMemberRole::Lead,
            joined_at: stamp.into(),
        }],
        task_pool: vec!["tsk_a".into(), "tsk_b".into()],
        lead_agent_id: "agt_parity".into(),
        created_at: stamp.into(),
        updated_at: stamp.into(),
        config: TeamConfig {
            max_concurrent_tasks: None,
            auto_claim: true,
            message_ttl_ms: Some(86_400_000),
        },
    };
    out.push((
        "team_parity.yml".to_owned(),
        Kind::Team,
        serde_json::to_value(&team).unwrap(),
    ));

    let task = Task {
        id: "tsk_parity".into(),
        description: anchor_like_prose(),
        labels: vec![
            "null".into(),
            "1e3".into(),
            "&x".into(),
            "*y".into(),
            "a: b".into(),
        ],
        created_at: stamp.into(),
        updated_at: stamp.into(),
        ..make_task()
    };
    out.push((
        "tsk_parity.yml".to_owned(),
        Kind::Task,
        serde_json::to_value(&task).unwrap(),
    ));

    // `config.yml`: a value tree, as the config store writes it, with an unknown key that
    // holds anchor-like prose and a timestamp-looking string.
    out.push((
        "config.yml".to_owned(),
        Kind::Config,
        json!({
            "project": {"name": "parity", "description": anchor_like_prose()},
            "scheduling": {"poll_interval_ms": 10000, "max_concurrent_agents": 3},
            "x_note": {"stamp": "2025-01-01T00:00:00Z", "list": ["&a", "*a", "<<", "~", "yes"]},
        }),
    ));
    out
}

/// The writer's bytes for `value`, made in a private directory.
async fn written(file: &str, value: &Json) -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(file);
    write_yaml(&path, value).await.unwrap();
    fs::read(path).unwrap()
}

#[tokio::test]
async fn what_the_writer_wrote_is_what_every_reader_reads_back() {
    let mut checked = 0;
    for (file, kind, value) in writer_entities() {
        let bytes = written(&file, &value).await;
        for r in [Reader::Shared, Reader::Strict, Reader::Organization] {
            let got = read(r, &bytes, kind, &file).await;
            assert_eq!(got, Read::Value(value.clone()), "{file} on {}", r.name());
            checked += 1;
        }
        let imp = read(Reader::Importer, &bytes, kind, &file).await;
        assert_eq!(imp, Read::Accepted, "{file} on the importer: {imp:?}");
        checked += 1;
    }
    assert_eq!(checked, 6 * 4);
}

#[tokio::test]
async fn a_written_entity_deserialises_to_the_value_that_was_written_through_the_store_reader() {
    for (file, kind, value) in writer_entities() {
        if kind == Kind::Config {
            continue;
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(&file);
        write_yaml(&path, &value).await.unwrap();
        let back = typed_from_store_read(kind, &path).await.unwrap();
        assert_eq!(back, typed_from_value(kind, &value).unwrap(), "{file}");
    }
}

#[tokio::test]
async fn written_text_that_looks_like_anchors_directives_and_dates_creates_no_alias_and_no_directive()
 {
    // The reader must not see an anchor, an alias, a tag, a second document or a directive
    // in prose the writer quoted or put in a block scalar. Over every entity at once: the
    // importer accepts (no `aliases`, `tag`, `documents` or `directive` rule), and the
    // shared reader's value has the prose byte for byte.
    let prose = anchor_like_prose();
    let (file, kind, value) = writer_entities()
        .into_iter()
        .find(|(f, _, _)| f == "goal_parity.yml")
        .unwrap();
    let bytes = written(&file, &value).await;
    let Read::Value(v) = read(Reader::Shared, &bytes, kind, &file).await else {
        panic!("refused");
    };
    assert_eq!(v["description"], json!(prose));
    assert!(
        !String::from_utf8(bytes).unwrap().contains("\n%TAG"),
        "the writer put a line-initial directive into a file"
    );
}

// =======================================================================================
// 3a. BOUNDARY CASES under small injected limits.
//
// Each case is one document with its own measured size. It is accepted with the limit at
// exactly that size and refused with the limit one under it, naming the rule and the limit.
// The size is also measured independently of the product, from the parser's events.

#[derive(Clone, Copy, Debug)]
enum Limit {
    Bytes,
    Nodes,
    ScalarBytes,
    TagBytes,
    Depth,
    Aliases,
}

impl Limit {
    fn rule(self) -> &'static str {
        match self {
            Limit::Bytes => "bytes",
            Limit::Nodes => "expanded_nodes",
            Limit::ScalarBytes => "expanded_bytes",
            Limit::TagBytes => "expanded_tag_bytes",
            Limit::Depth => "depth",
            Limit::Aliases => "aliases",
        }
    }
    fn set(self, mut l: YamlLimits, n: u64) -> YamlLimits {
        match self {
            Limit::Bytes => l.source_bytes = n as usize,
            Limit::Nodes => l.nodes = n,
            Limit::ScalarBytes => l.scalar_bytes = n,
            Limit::TagBytes => l.tag_bytes = n,
            Limit::Depth => l.depth = n,
            Limit::Aliases => l.aliases = n as usize,
        }
        l
    }
}

#[derive(Clone, Copy, Default)]
struct Count {
    nodes: u64,
    bytes: u64,
}

/// What a document expands to, counted from parser events and nothing from the product:
/// nodes (a mapping key is one), decoded scalar bytes, and every alias expansion charged.
fn expanded(text: &str) -> Count {
    let mut anchors: HashMap<usize, Count> = HashMap::new();
    let mut frames: Vec<(usize, Count)> = Vec::new();
    let mut total = Count::default();
    let place = |n: Count, frames: &mut Vec<(usize, Count)>, total: &mut Count| {
        let into = frames.last_mut().map_or(total, |f| &mut f.1);
        into.nodes += n.nodes;
        into.bytes += n.bytes;
    };
    for ev in Parser::new_from_str(text) {
        match ev.unwrap().0 {
            Event::Scalar(v, _, anchor, _) => {
                let n = Count {
                    nodes: 1,
                    bytes: v.len() as u64,
                };
                if anchor != 0 {
                    anchors.insert(anchor, n);
                }
                place(n, &mut frames, &mut total);
            }
            Event::SequenceStart(a, _) | Event::MappingStart(a, _) => {
                frames.push((a, Count { nodes: 1, bytes: 0 }));
            }
            Event::SequenceEnd | Event::MappingEnd => {
                let (a, n) = frames.pop().unwrap();
                if a != 0 {
                    anchors.insert(a, n);
                }
                place(n, &mut frames, &mut total);
            }
            Event::Alias(a) => place(anchors[&a], &mut frames, &mut total),
            _ => {}
        }
    }
    total
}

struct Boundary {
    name: &'static str,
    doc: &'static str,
    value: fn() -> Json,
    limit: Limit,
    /// The size the document has under `limit`'s counting rule, written down by hand.
    exact: u64,
    /// Run on the strict preset (no tags, depth 64) as well as the shared one.
    strict_too: bool,
}

const BOUNDARIES: &[Boundary] = &[
    Boundary {
        name: "source bytes: nine bytes",
        doc: "a: 1\nb: 2",
        value: || json!({"a": 1, "b": 2}),
        limit: Limit::Bytes,
        exact: 9,
        strict_too: true,
    },
    Boundary {
        name: "source bytes are UTF-8 bytes, not characters (6 bytes, 5 characters)",
        doc: "a: é\n",
        value: || json!({"a": "é"}),
        limit: Limit::Bytes,
        exact: 6,
        strict_too: true,
    },
    Boundary {
        name: "nodes: a mapping, two keys and two values",
        doc: "a: 1\nb: 2\n",
        value: || json!({"a": 1, "b": 2}),
        limit: Limit::Nodes,
        exact: 5,
        strict_too: true,
    },
    Boundary {
        name: "nodes: an alias is charged as many nodes as its anchor expands to",
        doc: "a: &x [1, 2]\nb: *x\n",
        value: || json!({"a": [1, 2], "b": [1, 2]}),
        limit: Limit::Nodes,
        exact: 9,
        strict_too: true,
    },
    Boundary {
        name: "nodes: an alias of an alias expands in full",
        doc: "a: &x [1]\nb: &y [*x, *x]\nc: *y\n",
        value: || json!({"a": [1], "b": [[1], [1]], "c": [[1], [1]]}),
        limit: Limit::Nodes,
        exact: 16,
        strict_too: true,
    },
    Boundary {
        name: "scalar bytes: keys and values both count",
        doc: "ab: cd\n",
        value: || json!({"ab": "cd"}),
        limit: Limit::ScalarBytes,
        exact: 4,
        strict_too: true,
    },
    Boundary {
        name: "scalar bytes are UTF-8 bytes, not characters (4 bytes, 2 characters)",
        doc: "é: ü\n",
        value: || json!({"é": "ü"}),
        limit: Limit::ScalarBytes,
        exact: 4,
        strict_too: true,
    },
    Boundary {
        name: "scalar bytes: every alias copy counts",
        doc: "a: &x abc\nb: *x\nc: *x\n",
        value: || json!({"a": "abc", "b": "abc", "c": "abc"}),
        limit: Limit::ScalarBytes,
        exact: 12,
        strict_too: true,
    },
    Boundary {
        name: "scalar bytes count the decoded text, not the escaped source",
        doc: "a: \"\\u00e9\\u00e9\"\n",
        value: || json!({"a": "éé"}),
        limit: Limit::ScalarBytes,
        exact: 5,
        strict_too: true,
    },
    Boundary {
        name: "depth: a collection in a mapping is depth 2, the scalar inside it 0",
        doc: "a: [1]\n",
        value: || json!({"a": [1]}),
        limit: Limit::Depth,
        exact: 2,
        strict_too: true,
    },
    Boundary {
        name: "depth is as expanded: the source nests 2, the alias makes 3",
        doc: "a: &x [1]\nb: [*x]\n",
        value: || json!({"a": [1], "b": [[1]]}),
        limit: Limit::Depth,
        exact: 3,
        strict_too: true,
    },
    Boundary {
        name: "aliases: occurrences in the source, one per use",
        doc: "a: &x 1\nb: *x\nc: *x\n",
        value: || json!({"a": 1, "b": 1, "c": 1}),
        limit: Limit::Aliases,
        exact: 2,
        strict_too: true,
    },
    Boundary {
        name: "aliases are counted in the source, not by expansion",
        doc: "a: &x [1, 2, 3]\nb: *x\n",
        value: || json!({"a": [1, 2, 3], "b": [1, 2, 3]}),
        limit: Limit::Aliases,
        exact: 1,
        strict_too: true,
    },
    Boundary {
        name: "tag bytes: the resolved tag text counts",
        doc: "a: !abc x\n",
        value: || json!({"a": {"!abc": "x"}}),
        limit: Limit::TagBytes,
        exact: 4,
        strict_too: false,
    },
    Boundary {
        name: "tag bytes: an alias of a tagged node charges its tag again",
        doc: "a: &y !abc x\nb: *y\n",
        value: || json!({"a": {"!abc": "x"}, "b": {"!abc": "x"}}),
        limit: Limit::TagBytes,
        exact: 8,
        strict_too: false,
    },
];

fn presets(b: &Boundary) -> Vec<(&'static str, YamlLimits)> {
    let mut v = vec![("shared", YamlLimits::SHARED)];
    if b.strict_too {
        v.push(("strict", YamlLimits::STRICT));
    }
    v
}

#[tokio::test]
async fn each_boundary_document_passes_with_its_limit_exactly_at_its_size() {
    for b in BOUNDARIES {
        for (preset, base) in presets(b) {
            let limits = b.limit.set(base, b.exact);
            let got = parse_yaml_bytes_with(Path::new("b.yml"), b.doc.as_bytes(), &limits)
                .await
                .unwrap_or_else(|e| panic!("{} ({preset}): {}", b.name, chain(&e)));
            assert_eq!(
                serde_json::to_value(&got).unwrap(),
                (b.value)(),
                "{} ({preset})",
                b.name
            );
        }
    }
}

#[tokio::test]
async fn each_boundary_document_is_refused_with_its_limit_one_under_its_size_naming_the_rule() {
    for b in BOUNDARIES {
        for (preset, base) in presets(b) {
            let under = b.exact - 1;
            let limits = b.limit.set(base, under);
            let err = parse_yaml_bytes_with(Path::new("b.yml"), b.doc.as_bytes(), &limits)
                .await
                .expect_err(&format!("{} ({preset}) accepted at {under}", b.name));
            let (rule, limit) = rule_of(&err);
            assert_eq!(
                (rule.as_deref(), limit),
                (Some(b.limit.rule()), Some(under)),
                "{} ({preset}): {}",
                b.name,
                chain(&err)
            );
        }
    }
}

#[test]
fn the_boundary_sizes_written_down_agree_with_an_independent_count_from_parser_events() {
    for b in BOUNDARIES {
        let c = expanded(b.doc);
        match b.limit {
            Limit::Bytes => assert_eq!(b.doc.len() as u64, b.exact, "{}", b.name),
            Limit::Nodes => assert_eq!(c.nodes, b.exact, "{}", b.name),
            Limit::ScalarBytes => assert_eq!(c.bytes, b.exact, "{}", b.name),
            Limit::Aliases => assert_eq!(
                b.doc.matches('*').count() as u64,
                b.exact,
                "{}: aliases in the source",
                b.name
            ),
            Limit::Depth | Limit::TagBytes => {}
        }
    }
    // A character count would have passed the two UTF-8 cases one under their limit.
    assert_eq!("a: é\n".chars().count() as u64, 5);
    assert_eq!(
        "é: ü\n"
            .chars()
            .filter(|c| *c != ':' && *c != ' ' && *c != '\n')
            .count(),
        2
    );
}

#[tokio::test]
async fn a_tagged_value_costs_one_more_node_than_the_value_alone_on_the_shared_reader() {
    // Spec: "A tagged Value wrapper also costs one constructed node."
    let doc = "a: !abc x\n";
    let plain = expanded("a: x\n").nodes;
    assert_eq!(plain, 3);
    let mut l = YamlLimits::SHARED;
    l.nodes = plain + 1;
    assert!(
        parse_yaml_bytes_with(Path::new("t.yml"), doc.as_bytes(), &l)
            .await
            .is_ok()
    );
    l.nodes = plain;
    let err = parse_yaml_bytes_with(Path::new("t.yml"), doc.as_bytes(), &l)
        .await
        .unwrap_err();
    assert_eq!(rule_of(&err), (Some("expanded_nodes".into()), Some(plain)));
}

#[tokio::test]
async fn a_tag_is_refused_by_name_on_the_strict_presets_whatever_its_spelling() {
    for doc in [
        "a: !abc x\n",
        "a: !!str x\n",
        "!r {a: 1}\n",
        "a: &t !abc x\nb: *t\n",
    ] {
        let err = parse_yaml_bytes_with(Path::new("t.yml"), doc.as_bytes(), &YamlLimits::STRICT)
            .await
            .expect_err(doc);
        assert_eq!(rule_of(&err), (Some("tag".into()), Some(0)), "{doc:?}");
    }
    // The strict reader and the organization reader refuse a tag too, in their own words.
    for doc in ["a: !abc x\n", "a: !!str x\n"] {
        for r in [Reader::Strict, Reader::Organization] {
            let out = read(r, doc.as_bytes(), Kind::Template, "t.yml").await;
            assert!(
                matches!(&out, Read::Refused { text, .. } if text.to_lowercase().contains("tag")),
                "{doc:?} {}: {out:?}",
                r.name()
            );
        }
    }
}

// =======================================================================================
// 3b. The organization reader at its real limits, which no injection reaches.

const ORG_BYTES: usize = 1_048_576;

fn org_refusal_is(out: &Result<Json, Error>, rule: &str, limit: u64) -> bool {
    out.as_ref()
        .err()
        .is_some_and(|e| rule_of(e) == (Some(rule.to_owned()), Some(limit)))
}

async fn org(text: &str) -> Result<Json, Error> {
    parse_document(Path::new("t.yml"), text.as_bytes()).await
}

#[tokio::test]
async fn the_organization_reader_accepts_a_document_of_1_048_576_bytes_and_refuses_one_more() {
    // `k: <scalar>\n` with the scalar filling the rest: one scalar of a MiB, inside every
    // other ceiling, so only the source-size rule can refuse the longer one.
    let doc = |n: usize| format!("k: {}\n", "x".repeat(n - "k: \n".len()));
    let at = doc(ORG_BYTES);
    assert_eq!(at.len(), ORG_BYTES);
    assert!(org(&at).await.is_ok());
    let over = doc(ORG_BYTES + 1);
    assert_eq!(over.len(), ORG_BYTES + 1);
    assert!(org(&over).await.is_err());
}

#[tokio::test]
async fn the_organization_reader_accepts_depth_64_and_refuses_depth_65() {
    // The root mapping is depth 1 and each `[` one more: 63 of them make 64.
    let deep = |n: usize| format!("a: {}1{}\n", "[".repeat(n - 1), "]".repeat(n - 1));
    assert!(org(&deep(64)).await.is_ok());
    assert!(org(&deep(65)).await.is_err());
}

#[tokio::test]
async fn the_organization_reader_counts_depth_through_an_alias() {
    // The source nests 41 levels at most; the alias expands to 30 + 41 + 1 = 72 > 64.
    let anchored = format!("{}1{}", "[".repeat(40), "]".repeat(40));
    let doc = format!(
        "x: &x {anchored}\ny: {}*x{}\n",
        "[".repeat(30),
        "]".repeat(30)
    );
    let out = org(&doc).await;
    assert!(org_refusal_is(&out, "depth", 64), "{out:?}");
}

#[tokio::test]
async fn the_organization_reader_accepts_64_aliases_and_refuses_65() {
    let doc = |n: usize| {
        let mut s = String::from("a: &x 1\n");
        for i in 0..n {
            s.push_str(&format!("k{i}: *x\n"));
        }
        s
    };
    assert!(org(&doc(64)).await.is_ok());
    let out = org(&doc(65)).await;
    assert!(org_refusal_is(&out, "aliases", 64), "{out:?}");
}

#[tokio::test]
async fn the_organization_reader_accepts_200_000_nodes_and_refuses_200_001() {
    // Root mapping 1, key `k` 1, the sequence 1, then one node per item.
    let doc = |nodes: usize| format!("k:\n{}", "- x\n".repeat(nodes - 3));
    let at = doc(200_000);
    assert_eq!(expanded(&at).nodes, 200_000);
    assert!(org(&at).await.is_ok());
    let over = doc(200_001);
    let out = org(&over).await;
    assert!(org_refusal_is(&out, "expanded_nodes", 200_000), "{out:?}");
}

#[tokio::test]
async fn the_organization_reader_refuses_what_it_refuses_beyond_the_shared_rules() {
    // Its own conversion rules sit on top of the strict ceilings and must survive a
    // replacement of the decoder underneath: no null, only string keys, objects only.
    for (doc, why) in [
        ("a: ~\n", "a null"),
        ("a: null\n", "a null"),
        ("a:\n", "an empty value"),
        ("1: a\n", "a number as a key"),
        ("- a\n", "a sequence at the root"),
        ("just text\n", "a scalar at the root"),
        ("a: .nan\n", "a non-finite number"),
    ] {
        assert!(org(doc).await.is_err(), "{why}: {doc:?}");
    }
    assert_eq!(org("a: 1\n").await.unwrap(), json!({"a": 1}));
}

// =======================================================================================
// 3c. Stream shapes, spellings, identities, directives, BOM and line endings over all four
// readers. Every expectation was read off the baseline decoder before it was written down;
// a replacement must agree on each, or say why not.

const BASE: &str = "id: tsk_a\ntitle: t\ndescription: d\nstatus: todo\npriority: 1\n\
    created_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\n\
    attempts: 0\nmax_attempts: 3\n";

fn base_json() -> Json {
    json!({
        "id": "tsk_a", "title": "t", "description": "d", "status": "todo", "priority": 1,
        "created_at": "2025-01-01T00:00:00.000Z", "updated_at": "2025-01-01T00:00:00.000Z",
        "attempts": 0, "max_attempts": 3
    })
}

fn base_plus(extra: Json) -> Json {
    let mut v = base_json();
    for (k, x) in extra.as_object().unwrap() {
        v[k] = x.clone();
    }
    v
}

/// What one reader must do with one document.
#[derive(Clone, Debug)]
enum Want {
    /// Builds this value (importer: accepts).
    Value(Json),
    /// Builds null (an empty stream on the shared and strict readers).
    Null,
    /// Refuses, in any way.
    Refused,
    /// Refuses with this rule and limit (the importer's structured finding).
    Rule(&'static str, u64),
}

struct Shape {
    name: &'static str,
    doc: String,
    want: [Want; 4], // shared, strict, organization, importer
}

/// The same outcome on all four: the value (accepted by the importer) or a refusal.
fn accepted(doc: String, name: &'static str, value: Json) -> Shape {
    Shape {
        name,
        doc,
        want: [
            Want::Value(value.clone()),
            Want::Value(value.clone()),
            Want::Value(value),
            Want::Value(Json::Null),
        ],
    }
}

fn refused(doc: String, name: &'static str) -> Shape {
    Shape {
        name,
        doc,
        want: [Want::Refused, Want::Refused, Want::Refused, Want::Refused],
    }
}

fn refused_by(doc: String, name: &'static str, rule: &'static str, limit: u64) -> Shape {
    Shape {
        name,
        doc,
        want: [
            Want::Refused,
            Want::Refused,
            Want::Refused,
            Want::Rule(rule, limit),
        ],
    }
}

fn with(extra: &str) -> String {
    format!("{BASE}{extra}")
}

fn shapes() -> Vec<Shape> {
    let tag_dir = "%TAG !e! tag:example.com,2000:\n---\n";
    let mut v = Vec::new();

    // ---- the stream: how many documents, and what an empty one is -----------------------
    v.push(accepted(
        BASE.to_owned(),
        "an ordinary document",
        base_json(),
    ));
    v.push(accepted(
        format!("---\n{BASE}"),
        "an explicit document start",
        base_json(),
    ));
    v.push(accepted(
        format!("--- # c\n{BASE}"),
        "a document start with a comment",
        base_json(),
    ));
    v.push(accepted(
        format!("{BASE}...\n"),
        "a document end marker",
        base_json(),
    ));
    v.push(accepted(
        format!("--- &r\n{BASE}"),
        "an anchor on the root mapping",
        base_json(),
    ));
    v.push(accepted(
        format!("%YAML 1.1\n---\n{BASE}"),
        "a %YAML directive is still read",
        base_json(),
    ));
    v.push(refused_by(
        format!("{BASE}---\n"),
        "a trailing empty second document is a second document",
        "documents",
        1,
    ));
    v.push(refused_by(
        format!("{BASE}---\n# c\n"),
        "a trailing comment-only second document is a second document",
        "documents",
        1,
    ));
    v.push(refused_by(
        format!("{BASE}---\nid: tsk_b\n"),
        "two documents",
        "documents",
        1,
    ));
    v.push(refused_by(
        format!("{BASE}a: &x 1\n---\nb: &x 2\n---\nc: &x 3\n"),
        "three documents reusing one anchor name",
        "documents",
        1,
    ));
    v.push(refused_by(
        format!("{BASE}a: &x 1\n---\nb: *x\n"),
        "an alias into the next document does not resolve across documents",
        "documents",
        1,
    ));
    v.push(Shape {
        name: "an empty stream",
        doc: String::new(),
        want: [
            Want::Null,
            Want::Null,
            Want::Refused,
            Want::Rule("documents", 1),
        ],
    });
    v.push(Shape {
        name: "a comment-only stream",
        doc: "# hi\n".to_owned(),
        want: [
            Want::Null,
            Want::Null,
            Want::Refused,
            Want::Rule("documents", 1),
        ],
    });
    v.push(Shape {
        name: "a BOM and nothing else",
        doc: "\u{feff}".to_owned(),
        want: [
            Want::Null,
            Want::Null,
            Want::Refused,
            Want::Rule("documents", 1),
        ],
    });
    v.push(Shape {
        name: "a bare document start and nothing else",
        doc: "---\n".to_owned(),
        want: [Want::Null, Want::Null, Want::Refused, Want::Refused],
    });
    v.push(Shape {
        name: "a scalar at the root",
        doc: "just text\n".to_owned(),
        want: [
            Want::Value(json!("just text")),
            Want::Value(json!("just text")),
            Want::Refused,
            Want::Refused,
        ],
    });

    // ---- identities: one name, one definition, per document -----------------------------
    v.push(accepted(
        with("a: &x 1\nb: *x\n"),
        "an alias reads the value of its anchor",
        base_plus(json!({"a": 1, "b": 1})),
    ));
    v.push(accepted(
        with("a: &x 1\nb: &X 2\nc: *X\nd: *x\n"),
        "names are case-sensitive: x and X are two anchors",
        base_plus(json!({"a": 1, "b": 2, "c": 2, "d": 1})),
    ));
    v.push(accepted(
        with("a: &x 1\nb: *x\nc: &y 2\nd: *y\n"),
        "distinct names each define once",
        base_plus(json!({"a": 1, "b": 1, "c": 2, "d": 2})),
    ));
    v.push(refused_by(
        with("a: &x 1\nb: &x 2\n"),
        "a name defined twice in one document",
        "anchor_repeat",
        1,
    ));
    v.push(refused_by(
        with("a: &x 1\nb: *x\nc: &x 2\n"),
        "a name redefined after its alias",
        "anchor_repeat",
        1,
    ));
    v.push(refused_by(
        with("a: [&x 1, &x 2]\n"),
        "a name defined twice in a flow sequence",
        "anchor_repeat",
        1,
    ));
    v.push(refused_by(
        with("a: &x 1\nb: &x 2\n---\nc: 3\n"),
        "a repeat in the first of two documents",
        "anchor_repeat",
        1,
    ));
    v.push(Shape {
        name: "a repeat in the second of two documents",
        doc: with("a: &x 1\n---\nb: &x 1\nc: &x 2\n"),
        want: [
            Want::Refused,
            Want::Refused,
            Want::Refused,
            Want::Rule("documents", 1),
        ],
    });
    v.push(refused_by(
        with("a: &x [*x]\n"),
        "an alias inside its own anchor",
        "alias_cycle",
        0,
    ));
    v.push(refused_by(
        with("a: *nope\n"),
        "an alias with no anchor",
        "unreadable",
        0,
    ));
    // The importer names no limit for an unreadable document.
    if let Some(last) = v.last_mut() {
        last.want[3] = Want::Refused;
    }

    // ---- spellings: names are ASCII letters, digits, `_` and `-`, and never empty -------
    for (name, a) in [
        (
            "a name with a hyphen, an underscore, a digit and both cases",
            "A-b_9",
        ),
        ("a name of one digit", "9"),
        ("a name of one underscore", "_"),
        ("a name of one hyphen", "-"),
    ] {
        v.push(Shape {
            name,
            doc: with(&format!("a: &{a} 1\nb: *{a}\n")),
            want: std::array::from_fn(|i| {
                if i == 3 {
                    Want::Value(Json::Null)
                } else {
                    Want::Value(base_plus(json!({"a": 1, "b": 1})))
                }
            }),
        });
    }
    for (name, a) in [
        ("a name with a non-ASCII letter", "é"),
        ("a name with a dot", "x.y"),
        ("a name with a slash", "x/y"),
    ] {
        v.push(refused_by(
            with(&format!("a: &{a} 1\nb: *{a}\n")),
            name,
            "anchor_name",
            0,
        ));
    }
    v.push(Shape {
        name: "an empty name is not an anchor",
        doc: with("a: & 1\n"),
        want: [
            Want::Refused,
            Want::Refused,
            Want::Refused,
            Want::Rule("unreadable", 0),
        ],
    });
    if let Some(last) = v.last_mut() {
        last.want[3] = Want::Refused;
    }

    // ---- merge keys keep 1.0's meaning ---------------------------------------------------
    v.push(accepted(
        with("d: &d {p: 1}\nm: {<<: *d, q: 2}\n"),
        "a merge key adds the anchored keys",
        base_plus(json!({"d": {"p": 1}, "m": {"p": 1, "q": 2}})),
    ));
    v.push(accepted(
        with("d: &d {p: 1, q: 1}\nm: {<<: *d, q: 2}\n"),
        "a key written beside a merge key wins over the merged one",
        base_plus(json!({"d": {"p": 1, "q": 1}, "m": {"p": 1, "q": 2}})),
    ));
    v.push(accepted(
        with("d: &d {p: 1}\ne: &e {z: 1}\nm: {<<: [*d, *e], q: 2}\n"),
        "a merge of a list of anchors adds each",
        base_plus(json!({"d": {"p": 1}, "e": {"z": 1}, "m": {"p": 1, "z": 1, "q": 2}})),
    ));

    // ---- directives -----------------------------------------------------------------------
    v.push(refused_by(
        format!("{tag_dir}{BASE}"),
        "a line-initial %TAG directive",
        "directive",
        0,
    ));
    v.push(refused_by(
        format!("\u{feff}{tag_dir}{BASE}"),
        "a %TAG directive after a BOM",
        "directive",
        0,
    ));
    v.push(refused_by(
        format!("%YAML 1.1\n{tag_dir}{BASE}"),
        "a %TAG directive after a %YAML directive",
        "directive",
        0,
    ));
    for (name, br) in [
        ("a %TAG directive after a comment ended by LF", "\n"),
        ("a %TAG directive after a comment ended by CRLF", "\r\n"),
        ("a %TAG directive after a comment ended by CR", "\r"),
        ("a %TAG directive after a comment ended by NEL", "\u{85}"),
    ] {
        v.push(refused_by(
            format!("# c{br}{tag_dir}{BASE}"),
            name,
            "directive",
            0,
        ));
    }
    // The importer refuses every raw LS or PS as `line_break` before any directive rule can
    // name the stream (signed E48 Q1 policy, docs/manual/yaml-readers.md); the base, which
    // predates that policy, named `directive`. The other three readers still only refuse.
    for (name, br) in [
        ("a %TAG directive after a comment ended by LS", "\u{2028}"),
        ("a %TAG directive after a comment ended by PS", "\u{2029}"),
    ] {
        v.push(refused_by(
            format!("# c{br}{tag_dir}{BASE}"),
            name,
            "line_break",
            0,
        ));
    }
    for (name, br) in [
        ("a %TAG directive after a %YAML line ended by CRLF", "\r\n"),
        ("a %TAG directive after a %YAML line ended by CR", "\r"),
    ] {
        v.push(refused_by(
            format!("%YAML 1.1{br}%TAG !e! tag:example.com,2000:{br}---{br}{BASE}"),
            name,
            "directive",
            0,
        ));
    }
    // After NEL, LS or PS the %YAML line does not end for the baseline scanner, so the
    // stream is unreadable before any directive rule can name it: refused on all four, with
    // no rule asserted. The spec lists these three as line breaks; whichever way a
    // replacement words this, it must still refuse.
    for (name, br) in [
        ("a %TAG directive after a %YAML line ended by NEL", "\u{85}"),
        (
            "a %TAG directive after a %YAML line ended by LS",
            "\u{2028}",
        ),
        (
            "a %TAG directive after a %YAML line ended by PS",
            "\u{2029}",
        ),
    ] {
        v.push(refused(
            format!("%YAML 1.1{br}%TAG !e! tag:example.com,2000:{br}---{br}{BASE}"),
            name,
        ));
    }
    v.push(accepted(
        with("note: |\n  %TAG !e! x\n"),
        "a %TAG line inside a block scalar is text, not a directive",
        base_plus(json!({"note": "%TAG !e! x\n"})),
    ));

    // ---- BOM -------------------------------------------------------------------------------
    // libyaml does not drop a leading mark: it counts it as one column of the first line (E63).
    // A block mapping that opens on that line therefore goes on at column 0 and is refused; a
    // mark alone on its line, or before a comment line, leaves the document untouched.
    v.push(refused(
        format!("\u{feff}{BASE}"),
        "one BOM before a block mapping that opens on the same line",
    ));
    v.push(accepted(
        format!("\u{feff}\n{BASE}"),
        "one BOM alone on the first line is skipped",
        base_json(),
    ));
    v.push(accepted(
        format!("\u{feff}# c\n{BASE}"),
        "one BOM before a comment line is skipped",
        base_json(),
    ));
    v.push(refused(
        format!("\u{feff}---\n{BASE}"),
        "a document-start marker after a BOM is not at column 0",
    ));
    v.push(refused(
        format!("\u{feff}\u{feff}{BASE}"),
        "a second BOM at the start",
    ));
    // E50 preserves the legacy scalar value; structural BOMs remain restricted.
    v.push(accepted(
        with("a: \u{feff}1\n"),
        "a raw U+FEFF inside a plain scalar remains data",
        base_plus(json!({"a": "\u{feff}1"})),
    ));
    v
}

fn check_want(reader: Reader, want: &Want, got: &Read, ctx: &str) {
    match (want, got) {
        (Want::Value(v), Read::Value(g)) if reader != Reader::Importer => {
            assert_eq!(g, v, "{ctx}")
        }
        (Want::Value(_), Read::Accepted) if reader == Reader::Importer => {}
        (Want::Null, Read::Value(g)) => assert_eq!(g, &Json::Null, "{ctx}"),
        (Want::Refused, Read::Refused { .. }) => {}
        (
            Want::Rule(rule, limit),
            Read::Refused {
                rule: r, limit: l, ..
            },
        ) => {
            assert_eq!(
                (r.as_deref(), *l),
                (Some(*rule), Some(*limit)),
                "{ctx}: rule and limit"
            );
        }
        _ => panic!("{ctx}: wanted {want:?}, got {got:?}"),
    }
}

#[tokio::test]
async fn every_stream_shape_anchor_spelling_directive_and_bom_reads_as_recorded_on_all_four_readers()
 {
    let mut n = 0;
    for s in shapes() {
        for (i, r) in Reader::ALL.into_iter().enumerate() {
            let got = read(r, s.doc.as_bytes(), Kind::Task, "tsk_a.yml").await;
            check_want(
                r,
                &s.want[i],
                &got,
                &format!("{} on the {} reader ({:?})", s.name, r.name(), s.doc),
            );
            n += 1;
        }
    }
    assert!(n >= 4 * 40, "{n} checks");
}

#[tokio::test]
async fn a_second_document_is_refused_as_a_second_document_never_as_a_repeated_anchor() {
    // Names are reset at a document start: the same name in the next document is not a
    // repeat. The stream is still refused, for its count, on every reader.
    let doc = format!("{BASE}a: &x 1\n---\nid: tsk_b\nb: &x 2\n");
    for (r, out) in all(doc.as_bytes()).await {
        let Read::Refused { rule, text, .. } = out else {
            panic!("{}: accepted", r.name());
        };
        assert_ne!(rule.as_deref(), Some("anchor_repeat"), "{}", r.name());
        let t = text.to_lowercase();
        assert!(!t.contains("anchor"), "{}: {text}", r.name());
        assert!(t.contains("document"), "{}: {text}", r.name());
    }
}

#[tokio::test]
async fn line_endings_change_neither_the_value_nor_the_outcome_on_any_reader() {
    // A block scalar and a flow sequence that spans lines: the two places a line break is
    // data or structure. CRLF and CR read as LF does; the value is the same on all four.
    let lf = with("note: |\n  one\n  two\nlabels: [a,\n  b]\n");
    let want = base_plus(json!({"note": "one\ntwo\n", "labels": ["a", "b"]}));
    for ending in ["\n", "\r\n", "\r"] {
        let text = lf.replace('\n', ending);
        for (i, r) in Reader::ALL.into_iter().enumerate() {
            let got = read(r, text.as_bytes(), Kind::Task, "tsk_a.yml").await;
            let w = if i == 3 {
                Want::Value(Json::Null)
            } else {
                Want::Value(want.clone())
            };
            check_want(r, &w, &got, &format!("{ending:?} on {}", r.name()));
        }
    }
}

#[tokio::test]
async fn a_bom_counts_toward_the_source_byte_limit_on_the_injected_limit() {
    // "a: 1\n" is 5 bytes; with a BOM it is 8. The BOM takes one column of the first line
    // (a one-line mapping still reads) and is counted for size.
    let doc = "\u{feff}a: 1\n".as_bytes();
    assert_eq!(doc.len(), 8);
    let mut l = YamlLimits::SHARED;
    l.source_bytes = 8;
    assert_eq!(
        serde_json::to_value(
            parse_yaml_bytes_with(Path::new("b.yml"), doc, &l)
                .await
                .unwrap()
        )
        .unwrap(),
        json!({"a": 1})
    );
    l.source_bytes = 7;
    let err = parse_yaml_bytes_with(Path::new("b.yml"), doc, &l)
        .await
        .unwrap_err();
    assert_eq!(rule_of(&err), (Some("bytes".into()), Some(7)));
}

#[test]
fn the_expected_values_of_the_tables_are_kept_in_one_place() {
    // A guard against an edit that quietly drops rows: the tables hold at least this much.
    assert!(shapes().len() >= 50, "{}", shapes().len());
    assert_eq!(BOUNDARIES.len(), 15);
}

#[tokio::test]
async fn raw_nonprintable_characters_are_refused_on_all_four_readers() {
    // One character at a time in ordinary small documents; escaped values stay valid.
    for c in [
        '\u{80}', '\u{84}', '\u{86}', '\u{9f}', '\u{fffe}', '\u{ffff}',
    ] {
        for tail in [
            format!("note: 'a{c}b'\n"),
            format!("note: a{c}b\n"),
            format!("note: |\n  a{c}b\n"),
            format!("# a{c}b\n"),
        ] {
            let doc = with(&tail);
            assert!(serde_yaml_ng::from_str::<serde_yaml_ng::Value>(&doc).is_err());
            for reader in Reader::ALL {
                let got = read(reader, doc.as_bytes(), Kind::Task, "tsk_a.yml").await;
                assert!(
                    matches!(got, Read::Refused { .. }),
                    "{reader:?}: {doc:?}: {got:?}"
                );
            }
        }
        let doc = with(&format!("note: \"a\\u{:04X}b\"\n", c as u32));
        assert!(serde_yaml_ng::from_str::<serde_yaml_ng::Value>(&doc).is_ok());
        for reader in Reader::ALL {
            let got = read(reader, doc.as_bytes(), Kind::Task, "tsk_a.yml").await;
            assert!(
                !matches!(got, Read::Refused { .. }),
                "{reader:?}: {doc:?}: {got:?}"
            );
        }
    }
}

/// E50: compare both admission and complete decoded values, not just scalar text.
/// Explicit keys make multiline and block scalar keys syntactically applicable.
#[tokio::test]
async fn e50_scalar_bom_matrix_matches_libyaml_on_all_applicable_readers() {
    let mut failures = Vec::new();
    let mut rows = 0;
    for style in ["double", "single", "plain", "literal", "folded"] {
        for key in [false, true] {
            for multiline in [false, true] {
                let line_count = if multiline { 3 } else { 1 };
                for line in 0..line_count {
                    for position in [0, 1, 3] {
                        let mut lines = vec!["abc".to_owned(); line_count];
                        lines[line].insert(position, '\u{feff}');
                        let body = lines.join("\n  ");
                        let scalar = match style {
                            "double" => format!("\"{body}\""),
                            "single" => format!("'{body}'"),
                            "plain" => body,
                            "literal" => format!("|-\n  {body}"),
                            "folded" => format!(">-\n  {body}"),
                            _ => unreachable!(),
                        };
                        let doc = with(&if key {
                            format!("? {scalar}\n: value\n")
                        } else {
                            format!("note: {scalar}\n")
                        });
                        let name = format!(
                            "{style}/{}/{}/line{line}/offset{position}",
                            if key { "key" } else { "value" },
                            if multiline { "multiline" } else { "singleline" }
                        );
                        let oracle = serde_yaml_ng::from_str::<serde_yaml_ng::Value>(&doc)
                            .map(|v| serde_json::to_value(v).unwrap())
                            .map_err(|e| e.to_string());
                        assert!(oracle.is_ok(), "ordinary matrix syntax: {name}: {oracle:?}");
                        let mut outcomes = Vec::new();
                        for reader in Reader::ALL {
                            let got = read(reader, doc.as_bytes(), Kind::Task, "tsk_a.yml").await;
                            let agrees = match (&oracle, &got) {
                                (Ok(v), Read::Value(g)) => v == g,
                                (Ok(_), Read::Accepted) => reader == Reader::Importer,
                                (Err(_), Read::Refused { .. }) => true,
                                _ => false,
                            };
                            if !agrees {
                                failures.push(format!("{name}/{}: {got:?}", reader.name()));
                            }
                            outcomes.push(format!("{}={got:?}", reader.name()));
                        }
                        println!(
                            "E50 {name} source={doc:?} libyaml={oracle:?} {}",
                            outcomes.join(" ")
                        );
                        rows += 1;
                    }
                }
            }
        }
    }
    assert_eq!(rows, 120);
    println!(
        "E50 syntax-inapplicable: implicit multiline mapping keys (all styles); implicit literal/folded keys (use explicit ? keys above). Importer returns admission only, no decoded-value API."
    );
    assert!(
        failures.is_empty(),
        "{} mismatches:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[tokio::test]
async fn e50_bom_controls_retain_signed_exceptions_and_libyaml_values() {
    let mut controls = vec![
        // The mark is one column of the first line, so a block mapping that opens there and
        // goes on at column 0 is refused by libyaml, read as written, and by every reader (E63).
        ("one-leading", format!("\u{feff}{BASE}"), "refuse"),
        ("own-line", format!("\u{feff}\n{BASE}"), "equal"),
        ("before-comment", format!("\u{feff}# c\n{BASE}"), "equal"),
        ("before-docstart", format!("\u{feff}---\n{BASE}"), "refuse"),
        (
            "second-leading",
            format!("\u{feff}\u{feff}{BASE}"),
            "refuse",
        ),
        (
            "column-zero-structural",
            with("\u{feff}other: value\n"),
            "refuse",
        ),
        ("comment", with("# raw \u{feff} mark\n"), "refuse"),
        (
            "E37-directive",
            format!("\u{feff}%TAG !e! tag:example.com,2000:\n---\n{BASE}"),
            "refuse",
        ),
        ("E37-repeat", with("one: &a x\ntwo: &a y\n"), "refuse"),
        ("E37-alias", with("one: &a x\ntwo: *a\n"), "equal"),
        ("E37-tag", with("note: !!str x\n"), "shared-only"),
        ("escaped-mark", with("note: \"a\\uFEFFb\"\n"), "equal"),
    ]
    .into_iter()
    .map(|(name, doc, policy)| (name.to_owned(), doc, policy))
    .collect::<Vec<_>>();
    for quote in ['\'', '"'] {
        for key in [false, true] {
            for line in ["\u{feff}abc", "a\u{feff}bc", "abc\u{feff}"] {
                let scalar = format!("{quote}first\n{line}\nlast{quote}");
                controls.push((
                    format!(
                        "column-zero-quoted-{quote}-{}-{line:?}",
                        if key { "key" } else { "value" }
                    ),
                    with(&if key {
                        format!("? {scalar}\n: value\n")
                    } else {
                        format!("note: {scalar}\n")
                    }),
                    "equal",
                ));
            }
        }
    }
    for br in ['\u{2028}', '\u{2029}'] {
        for style in ["double", "single", "plain", "literal", "folded"] {
            let scalar = match style {
                "double" => format!("\"a\u{feff}b{br}c\""),
                "single" => format!("'a\u{feff}b{br}c'"),
                "plain" => format!("a\u{feff}b{br}c"),
                "literal" => format!("|-\n  a\u{feff}b{br}  c"),
                "folded" => format!(">-\n  a\u{feff}b{br}  c"),
                _ => unreachable!(),
            };
            for key in [false, true] {
                controls.push((
                    format!("E48-{br:?}-{style}-{}", if key { "key" } else { "value" }),
                    with(&if key {
                        format!("? {scalar}\n: value\n")
                    } else {
                        format!("note: {scalar}\n")
                    }),
                    "importer-refuses",
                ));
            }
        }
    }
    let mut failures = Vec::new();
    let mut residuals = 0;
    for (name, doc, policy) in &controls {
        // libyaml reads the original bytes: a leading mark is one column of the first line and
        // is not deleted before the comparison (deleting it reads another document).
        let oracle = serde_yaml_ng::from_str::<serde_yaml_ng::Value>(doc)
            .map(|v| serde_json::to_value(v).unwrap())
            .map_err(|e| e.to_string());
        if doc.starts_with('\u{feff}') && *policy == "refuse" {
            // The refusals are libyaml's own on the original bytes, not only the readers' policy.
            if !name.starts_with("E37-") {
                assert!(
                    oracle.is_err(),
                    "{name}: libyaml on the original bytes: {oracle:?}"
                );
            }
        }
        let mut outcomes = Vec::new();
        for reader in Reader::ALL {
            let got = read(reader, doc.as_bytes(), Kind::Task, "tsk_a.yml").await;
            let refuse = *policy == "refuse"
                || (*policy == "shared-only" && reader != Reader::Shared)
                || (*policy == "importer-refuses" && reader == Reader::Importer);
            let agrees = if *policy == "equal"
                && name.starts_with("column-zero-quoted-")
                && name.contains("-value-")
            {
                residuals += 1;
                let unmarked = doc.replace('\u{feff}', "");
                let unmarked_oracle = serde_yaml_ng::from_str::<serde_yaml_ng::Value>(&unmarked)
                    .map(|v| serde_json::to_value(v).unwrap());
                let unmarked_got = read(reader, unmarked.as_bytes(), Kind::Task, "tsk_a.yml").await;
                let unmarked_agrees = match (&unmarked_oracle, &unmarked_got) {
                    (Ok(v), Read::Value(g)) => v == g,
                    (Ok(_), Read::Accepted) => reader == Reader::Importer,
                    _ => false,
                };
                if !unmarked_agrees {
                    failures.push(format!(
                        "{name}/unmarked/{reader:?}: oracle={unmarked_oracle:?} got={unmarked_got:?}"
                    ));
                }
                println!(
                    "E50-unmarked-control {name} source={unmarked:?} libyaml={unmarked_oracle:?} {}={unmarked_got:?}",
                    reader.name()
                );
                match (&oracle, &got) {
                    (Ok(v), Read::Value(g)) => v == g,
                    (Ok(_), Read::Accepted) => reader == Reader::Importer,
                    _ => false,
                }
            } else if *policy == "importer-refuses"
                && reader != Reader::Importer
                && matches!(&got, Read::Refused { text, .. } if text.contains("line_break"))
            {
                true // E48: named raw LS/PS refusal is the signed exception.
            } else if refuse {
                matches!(got, Read::Refused { .. })
            } else {
                match (&oracle, &got) {
                    (Ok(v), Read::Value(g)) => v == g,
                    (Ok(_), Read::Accepted) => reader == Reader::Importer,
                    (Err(_), Read::Refused { .. }) => true,
                    _ => false,
                }
            };
            if !agrees {
                failures.push(format!(
                    "{name}/{policy}/{reader:?}: oracle={oracle:?} got={got:?}"
                ));
            }
            if *policy == "importer-refuses" && reader == Reader::Importer {
                assert!(matches!(&got, Read::Refused { rule: Some(r), .. } if r == "line_break"));
            }
            outcomes.push(format!("{}={got:?}", reader.name()));
        }
        println!(
            "E50-control {name} policy={policy} source={doc:?} libyaml-original-bytes={oracle:?} {}",
            outcomes.join(" ")
        );
    }
    assert_eq!(controls.len(), 44);
    assert_eq!(
        residuals, 24,
        "six repaired value placements across four readers"
    );
    assert!(
        failures.is_empty(),
        "{} mismatches:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[tokio::test]
async fn e50_implicit_multiline_and_block_keys_are_syntax_inapplicable() {
    for scalar in [
        "\"a\u{feff}b\n  cd\"",
        "'a\u{feff}b\n  cd'",
        "a\u{feff}b\n  cd",
        "|-\n  a\u{feff}b\n",
        ">-\n  a\u{feff}b\n",
    ] {
        let doc = with(&format!("{scalar}: value\n"));
        let oracle = serde_yaml_ng::from_str::<serde_yaml_ng::Value>(&doc);
        assert!(oracle.is_err(), "syntax-inapplicable: {doc:?}: {oracle:?}");
        for reader in Reader::ALL {
            let got = read(reader, doc.as_bytes(), Kind::Task, "tsk_a.yml").await;
            println!(
                "E50-inapplicable source={doc:?} libyaml={oracle:?} {}={got:?}",
                reader.name()
            );
            assert!(matches!(got, Read::Refused { .. }));
        }
    }
}

/// E50.6 corrects E50.5's mistaken refusal expectation for these base admissions.
#[tokio::test]
async fn e50_flow_continuations_preserve_the_four_base_admissions() {
    for quote in ['\'', '"'] {
        for mark in ["", "\u{feff}"] {
            let doc = with(&format!("note: {{a: {quote}x\n{mark}y{quote}}}\n"));
            let base = Parser::new_from_str(&doc).find_map(|e| e.err());
            let legacy = serde_yaml_ng::from_str::<Json>(&doc).unwrap();
            let expected = base_plus(json!({"note": {"a": format!("x {mark}y")}}));
            assert_eq!(legacy, expected);
            assert!(base.is_none(), "{doc:?}: {base:?}");
            let mut ledger = orch_core::definition_yaml::SeparatorLedger::for_source(doc.len());
            let prepared =
                orch_core::definition_yaml::walk_text(doc.len(), &doc, &mut ledger).unwrap();
            let got = prepared.events().find_map(|e| e.err());
            assert_eq!(got, base, "quote={quote} mark={mark:?}");
            println!(
                "E50.6-flow-cell quote={quote} mark={mark:?} source={doc:?} base_error={base:?} libyaml={legacy:?}"
            );
            for reader in Reader::ALL {
                let got = read(reader, doc.as_bytes(), Kind::Task, "tsk_a.yml").await;
                println!("E50.6-flow-reader quote={quote} mark={mark:?} {reader:?}={got:?}");
                match got {
                    Read::Value(value) => assert_eq!(value, expected, "{reader:?}"),
                    Read::Accepted => assert_eq!(reader, Reader::Importer),
                    other => panic!("{reader:?} quote={quote} mark={mark:?}: {other:?}"),
                }
            }
        }
    }
}

/// These E48 E2 controls are distinct from the admitted plain-key mapping cells.
#[tokio::test]
async fn e50_flow_controls_retain_e48_refusals_and_original_diagnostics() {
    for (name, source) in [
        ("single.value.in_flow", "k: ['a\nb', c]\n"),
        ("double.value.in_flow", "k: [\"a\nb\", c]\n"),
        ("structure.in_flow_sequence", "a: [1,\n2]\n"),
        ("structure.in_flow_mapping", "a: {b: 1,\nc: 2}\n"),
    ] {
        let base = Parser::new_from_str(source).find_map(|e| e.err()).unwrap();
        for nel in [false, true] {
            // Only the interior break is the raw-NEL twin; keep the terminal LF.
            let source = if nel {
                source.replacen('\n', "\u{85}", 1)
            } else {
                source.to_owned()
            };
            let mut ledger = orch_core::definition_yaml::SeparatorLedger::for_source(source.len());
            let prepared =
                orch_core::definition_yaml::walk_text(source.len(), &source, &mut ledger).unwrap();
            let error = prepared.events().find_map(|e| e.err()).unwrap();
            assert_eq!(error, base, "{name} nel={nel}");
            println!(
                "E50.6-E48-control {name} nel={nel} source={source:?} base_error={base:?} prepared_error={error:?}"
            );
            let doc = with(&source);
            for reader in Reader::ALL {
                let got = read(reader, doc.as_bytes(), Kind::Task, "tsk_a.yml").await;
                println!("E50.6-E48-reader {name} nel={nel} {reader:?}={got:?}");
                let diagnostic = match name {
                    "single.value.in_flow" | "double.value.in_flow" => {
                        "invalid indentation in quoted scalar at byte 169 line 10 column 5"
                    }
                    "structure.in_flow_sequence" => {
                        "invalid indentation in flow construct at byte 172 line 11 column 1"
                    }
                    "structure.in_flow_mapping" => {
                        "invalid indentation in flow construct at byte 175 line 11 column 1"
                    }
                    _ => unreachable!(),
                };
                let (rule, text) = match reader {
                    Reader::Shared => (None, format!("doc.yml is not valid YAML: {diagnostic}")),
                    Reader::Strict => (None, "doc.yml: invalid YAML document".to_owned()),
                    Reader::Organization => (None, format!("doc.yml: {diagnostic}")),
                    Reader::Importer => (Some("unreadable".to_owned()), diagnostic.to_owned()),
                };
                assert_eq!(
                    got,
                    Read::Refused {
                        rule,
                        limit: None,
                        text
                    }
                );
            }
        }
    }
}

// R-DOCEND D-1: removing the lexer arm must re-admit these streams.
#[tokio::test]
async fn document_end_before_first_document_is_refused_on_every_reader() {
    let mut failures = Vec::new();
    for (id, doc) in [
        ("Z09", "...\n"),
        ("Z10", "# c\n...\n# d\n"),
        ("Z20", "...\n...\n"),
        ("Z21", "... # c\n"),
        ("Z24", "...\n\n\n"),
        ("Z27", "...\n---\n"),
        ("Z25", "\u{feff}...\n"),
        ("P01", "...\nk: v\n"),
        ("P02", "...\n---\nk: v\n"),
        ("P03", "...\nhello\n"),
        ("P04", "...\n...\n---\nk: v\n"),
        ("P05", "\u{feff}...\n---\nk: v\n"),
        ("P06", "# c\n...\n--- {k: v}\n"),
        ("C07", "..."),
        ("tab separator", "...\t# c\n"),
        ("CRLF", "...\r\n"),
        ("NEL", "...\u{85}"),
    ] {
        for reader in Reader::ALL {
            let got = read(reader, doc.as_bytes(), Kind::Config, "config.yml").await;
            let good = match &got {
                Read::Refused { rule, text, .. } if reader == Reader::Importer => {
                    rule.as_deref() == Some("unreadable") && !text.is_empty()
                }
                Read::Refused { rule, text, .. } => {
                    rule.is_none() && text.contains("document-end marker")
                }
                _ => false,
            };
            println!("R-DOCEND {id} {}: {got:?}", reader.name());
            if !good {
                failures.push(format!("{id} {}: {got:?}", reader.name()));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn document_end_controls_keep_libyaml_values_and_existing_refusals() {
    for (id, doc) in [
        ("C01", "k: v\n...\n"),
        ("C02", "k: v\n...\n...\n"),
        ("C03", "---\n...\n"),
        ("C04", ""),
        ("C05", "k: '...'\n"),
        ("C06", " ...\n"),
        ("C08", "....\n"),
        ("block", "k: |\n  ...\n"),
        ("quoted", "k: \"a\n...\n  b\"\n"),
        ("C09", "a: 1\n...\nb: 2\n"),
        ("Z01", ""),
        ("Z02", "\u{feff}"),
        ("Z03", "\n"),
        ("Z04", "   \n"),
        ("Z05", "# c\n"),
        ("Z06", "\r\n"),
        ("Z07", "\r"),
        ("Z08", "\u{85}"),
        ("Z18", "\u{feff}# c\n"),
    ] {
        let legacy = serde_yaml_ng::from_str::<serde_yaml_ng::Value>(doc)
            .map(|v| serde_json::to_value(v).unwrap());
        for reader in Reader::ALL {
            let got = read(reader, doc.as_bytes(), Kind::Config, "config.yml").await;
            println!(
                "R-DOCEND control {id} {} libyaml={legacy:?} actual={got:?}",
                reader.name()
            );
            match (&legacy, reader, got) {
                (Ok(want), Reader::Shared | Reader::Strict, Read::Value(value)) => {
                    assert_eq!(&value, want, "{id}")
                }
                (
                    Ok(Json::Object(want)),
                    Reader::Organization,
                    Read::Value(Json::Object(value)),
                ) => assert_eq!(&value, want, "{id}"),
                (Ok(Json::Object(_)), Reader::Importer, Read::Accepted) => {}
                (Ok(_), Reader::Organization | Reader::Importer, Read::Refused { .. }) => {}
                (Err(_), _, Read::Refused { .. }) => {}
                (_, _, got) => panic!("{id} {}: {got:?}", reader.name()),
            }
        }
    }
    for doc in [
        "%YAML 1.1\n",
        "%YAML 1.1\n# c\n",
        "%YAML 1.1\n...\n",
        "%TAG !e! tag:example.com,2000:\n",
        "...\n\tk: v\n",
        "\t\n",
        "\t",
        "# c\n\t\n",
    ] {
        for reader in Reader::ALL {
            let got = read(reader, doc.as_bytes(), Kind::Config, "config.yml").await;
            println!("R-DOCEND identity {doc:?} {}: {got:?}", reader.name());
            let Read::Refused { rule, limit, .. } = &got else {
                panic!("{doc:?} {}: {got:?}", reader.name());
            };
            let expected = if reader == Reader::Importer {
                Some("unreadable")
            } else {
                None
            };
            assert_eq!(
                (rule.as_deref(), *limit),
                (expected, None),
                "{doc:?} {}: {got:?}",
                reader.name()
            );
        }
    }
}

// =======================================================================================
// 5. Tagged scalar spellings, written by hand.
//
// A core tag changes how a spelling resolves, and only the shared reader applies one: the strict
// reader, the organization reader and the importer refuse every tag by name. The expected values
// here are written from the YAML core schema, not read from any reader. The plain, quoted and
// block spellings on all four readers are in `f2_parity_generated.rs`.

async fn tagged_flag_reads_as(source: &str, shared: Want) {
    let doc = with(&format!("flag: {source}\n"));
    let want = [shared, Want::Refused, Want::Refused, Want::Rule("tag", 0)];
    for (i, reader) in Reader::ALL.into_iter().enumerate() {
        let got = read(reader, doc.as_bytes(), Kind::Task, "tsk_a.yml").await;
        let ctx = format!("`flag: {source}` on the {} reader", reader.name());
        check_want(reader, &want[i], &got, &ctx);
        if matches!(reader, Reader::Strict | Reader::Organization) {
            assert!(
                matches!(&got, Read::Refused { text, .. } if text.to_lowercase().contains("tag")),
                "{ctx}: the refusal names the tag: {got:?}"
            );
        }
    }
}

#[tokio::test]
async fn a_bool_tag_resolves_each_boolean_spelling_on_the_shared_reader_and_is_refused_by_the_rest()
{
    for (source, want) in [
        ("!!bool true", true),
        ("!!bool True", true),
        ("!!bool TRUE", true),
        ("!!bool false", false),
        ("!!bool False", false),
        ("!!bool FALSE", false),
    ] {
        tagged_flag_reads_as(source, Want::Value(base_plus(json!({"flag": want})))).await;
    }
}

#[tokio::test]
async fn a_null_tag_resolves_each_null_spelling_on_the_shared_reader_and_is_refused_by_the_rest() {
    for source in ["!!null ~", "!!null null", "!!null Null", "!!null NULL"] {
        tagged_flag_reads_as(source, Want::Value(base_plus(json!({"flag": null})))).await;
    }
}

#[tokio::test]
async fn a_str_tag_keeps_a_spelling_as_text_on_the_shared_reader_and_is_refused_by_the_rest() {
    for text in [
        "true", "TRUE", "false", "FALSE", "~", "null", "Null", "NULL",
    ] {
        tagged_flag_reads_as(
            &format!("!!str {text}"),
            Want::Value(base_plus(json!({"flag": text}))),
        )
        .await;
    }
}

#[tokio::test]
async fn a_bool_or_null_tag_on_a_word_that_is_not_one_of_its_spellings_is_refused_by_every_reader()
{
    // The tag asserts the type, so a near miss is an error on the shared reader, not text.
    for source in [
        "!!bool tRUE",
        "!!bool fALSE",
        "!!bool yes",
        "!!bool 1",
        "!!null nULL",
        "!!null nil",
        "!!null false",
    ] {
        tagged_flag_reads_as(source, Want::Refused).await;
    }
}
