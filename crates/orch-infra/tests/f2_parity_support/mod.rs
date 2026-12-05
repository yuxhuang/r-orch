//! Shared harness for the F-2 fixture-parity tests: the four YAML readers behind one door, the
//! corpus of ordinary public documents split into cohorts, and the recorded baselines.
//!
//! Each cohort has its own binary and its own baseline file, so each runs and lands on its own.
#![allow(
    dead_code,
    reason = "every parity binary uses a subset of this shared harness"
)]

use orch_core::definition_yaml::{
    AnchorFault, BudgetRefusal, parse_definition_yaml_bytes, parse_yaml_bytes,
};
use orch_core::error::Error;
use orch_domain::{Agent, Goal, Task, Team};
use orch_infra::import::preflight::{Options, SystemProbe, preflight};
use orch_infra::storage::config::FileConfigStore;
use orch_infra::storage::fs_utils::read_yaml;
use orch_infra::storage::org_templates::parse_document;
use orch_infra::storage::paths::Paths;
use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

// ---------------------------------------------------------------------------------------
// The four readers behind one door.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reader {
    Shared,
    Strict,
    Organization,
    Importer,
}

impl Reader {
    pub const ALL: [Reader; 4] = [
        Reader::Shared,
        Reader::Strict,
        Reader::Organization,
        Reader::Importer,
    ];
    pub fn name(self) -> &'static str {
        match self {
            Reader::Shared => "shared",
            Reader::Strict => "strict",
            Reader::Organization => "organization",
            Reader::Importer => "importer",
        }
    }
}

/// What one reader made of one document.
#[derive(Clone, Debug, PartialEq)]
pub enum Read {
    /// A value the reader built (shared, strict, organization).
    Value(Json),
    /// The importer accepted the document; it builds no value to show here.
    Accepted,
    /// A refusal: the rule and limit when the reader names one, and its whole error text
    /// (the importer's text carries counts and rule names only).
    Refused {
        rule: Option<String>,
        limit: Option<u64>,
        text: String,
    },
    /// The importer has no kind for this document (an example template, not a stored file).
    NotApplicable,
}

/// The error and everything it wraps, joined, so a test can look for a word in any layer.
pub fn chain(e: &dyn std::error::Error) -> String {
    let mut text = e.to_string();
    let mut next = e.source();
    while let Some(inner) = next {
        text.push_str(" <- ");
        text.push_str(&inner.to_string());
        next = inner.source();
    }
    text
}

/// The rule and limit a reader's refusal carries, when it carries one.
pub fn rule_of(err: &Error) -> (Option<String>, Option<u64>) {
    if let Error::Serde { source, .. } = err {
        if let Some(b) = source.downcast_ref::<BudgetRefusal>() {
            return (Some(b.rule.to_owned()), Some(b.limit));
        }
        if let Some(a) = source.downcast_ref::<AnchorFault>() {
            let b = a.refusal();
            return (Some(b.rule.to_owned()), Some(b.limit));
        }
    }
    (None, None)
}

pub fn refusal(err: &Error) -> Read {
    let (rule, limit) = rule_of(err);
    Read::Refused {
        rule,
        limit,
        text: chain(err),
    }
}

/// The importer's directory and file name for a document of `kind`.
fn importer_rel(kind: Kind, file: &str) -> Option<String> {
    match kind {
        Kind::Task => Some(format!("tasks/{file}")),
        Kind::Agent => Some(format!("agents/{file}")),
        Kind::Goal => Some(format!("goals/{file}")),
        Kind::Team => Some(format!("teams/{file}")),
        Kind::Config => Some("config.yml".to_owned()),
        Kind::Template => None,
    }
}

pub async fn read(reader: Reader, bytes: &[u8], kind: Kind, file: &str) -> Read {
    match reader {
        Reader::Shared => match parse_yaml_bytes(Path::new("doc.yml"), bytes).await {
            Ok(v) => Read::Value(serde_json::to_value(&v).unwrap()),
            Err(e) => refusal(&e),
        },
        Reader::Strict => match parse_definition_yaml_bytes(Path::new("doc.yml"), bytes).await {
            Ok(v) => Read::Value(v),
            Err(e) => refusal(&e),
        },
        Reader::Organization => match parse_document(Path::new("doc.yml"), bytes).await {
            Ok(v) => Read::Value(v),
            Err(e) => refusal(&e),
        },
        Reader::Importer => match importer_rel(kind, file) {
            Some(rel) => importer(bytes, &rel).await,
            None => Read::NotApplicable,
        },
    }
}

/// `bytes` as the only file of a one-file source, checked in this process.
pub async fn importer(bytes: &[u8], rel: &str) -> Read {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(".orchestry").join(rel);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(&file, bytes).unwrap();
    let report = preflight(
        dir.path().to_owned(),
        Options::default(),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    let report = serde_json::to_value(&report).unwrap();
    match report["refusals"]["listed"].as_array().unwrap().first() {
        None => Read::Accepted,
        Some(f) => Read::Refused {
            rule: Some(f["rule"].as_str().unwrap().to_owned()),
            limit: f["limit"].as_u64(),
            text: f["detail"].as_str().unwrap().to_owned(),
        },
    }
}

/// All four readers on a task-shaped document (the importer's kind is a task).
pub async fn all(bytes: &[u8]) -> Vec<(Reader, Read)> {
    let mut out = Vec::new();
    for r in Reader::ALL {
        out.push((r, read(r, bytes, Kind::Task, "tsk_a.yml").await));
    }
    out
}

// ---------------------------------------------------------------------------------------
// The corpus: which documents, of what kind, from where.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Task,
    Agent,
    Goal,
    Team,
    Config,
    /// An organization-template or mutation example: not a stored entity.
    Template,
}

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Kind::Task => "task",
            Kind::Agent => "agent",
            Kind::Goal => "goal",
            Kind::Team => "team",
            Kind::Config => "config",
            Kind::Template => "template",
        }
    }
}

/// A public root of ordinary documents and where they came from. Paths are relative to the
/// repository root. Every root is read-only here.
pub struct Root {
    pub dir: &'static str,
    pub origin: &'static str,
}

/// A group of ordinary documents with its own baseline file, tested by its own binary.
pub struct Cohort {
    pub name: &'static str,
    pub roots: &'static [Root],
    /// Whole fixture trees the importer reads (see the note above `TREES` in the corpus list).
    pub trees: &'static [&'static str],
    /// File in `tests/fixtures/f2_parity/` that holds this cohort's recorded values.
    pub baseline: &'static str,
    pub documents: usize,
    pub configs: usize,
}

pub const GENERATED: Cohort = Cohort {
    name: "generated",
    roots: &[Root {
        dir: "fixtures/storage/generated/small/.orchestry",
        origin: "orch-1.0-file-backend: `cargo xtask fixture-gen` (spec R90, O10), seed 1; \
                 invented content written through the real 1.0 file stores",
    }],
    trees: &["fixtures/storage/generated/small"],
    baseline: "baseline_generated.json",
    documents: 20,
    configs: 1,
};

pub const STORAGE_V1: Cohort = Cohort {
    name: "storage-v1",
    roots: &[Root {
        dir: "fixtures/storage-v1",
        origin: "hand-written invented conformance corpus (spec O10, entry step B)",
    }],
    // `storage-v1/in-flight` is left out: its importer finding depends on whether the invented
    // pid in its `state.json` is alive on the machine that runs the test, which is not about YAML.
    // Its YAML documents are in the corpus.
    trees: &[
        "fixtures/storage-v1/empty",
        "fixtures/storage-v1/every-kind",
        "fixtures/storage-v1/index-disagrees",
        "fixtures/storage-v1/merge-config",
        "fixtures/storage-v1/small",
    ],
    baseline: "baseline_storage_v1.json",
    documents: 20,
    configs: 4,
};

pub const EXAMPLES: Cohort = Cohort {
    name: "examples",
    roots: &[
        Root {
            dir: "crates/orch-infra/tests/fixtures/f2_decoder",
            origin: "repository writer `fs_utils::write_yaml` from invented tasks \
                     (F-2 decoder fixtures, PROVENANCE.md beside them)",
        },
        Root {
            dir: "examples/org-templates",
            origin: "shipped organization-template and mutation examples",
        },
    ],
    trees: &[],
    baseline: "baseline_examples.json",
    documents: 8,
    configs: 0,
};

pub const COHORTS: [&Cohort; 3] = [&GENERATED, &STORAGE_V1, &EXAMPLES];

pub fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

pub fn parity_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/f2_parity")
}

pub fn sha256(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
    let mut entries: Vec<_> = fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("{}: {e}", dir.display()))
        .map(|e| e.unwrap().path())
        .collect();
    entries.sort();
    for path in entries {
        if path.is_dir() {
            walk(&path, out);
        } else if matches!(
            path.extension().and_then(|e| e.to_str()),
            Some("yml" | "yaml")
        ) {
            out.push(path);
        }
    }
}

fn kind_of(rel: &str) -> Kind {
    let file = rel.rsplit('/').next().unwrap();
    if rel.starts_with("examples/") {
        Kind::Template
    } else if file == "config.yml" {
        Kind::Config
    } else if file.starts_with("tsk_") {
        Kind::Task
    } else if file.starts_with("agt_") {
        Kind::Agent
    } else if file.starts_with("goal_") {
        Kind::Goal
    } else if file.starts_with("team_") {
        Kind::Team
    } else {
        panic!("a fixture of unknown kind: {rel}")
    }
}

pub struct Doc {
    pub rel: String,
    pub abs: PathBuf,
    pub origin: &'static str,
    pub kind: Kind,
    pub bytes: Vec<u8>,
}

pub fn corpus(cohort: &Cohort) -> Vec<Doc> {
    let root = repo();
    let mut out = Vec::new();
    for r in cohort.roots {
        let mut files = Vec::new();
        walk(&root.join(r.dir), &mut files);
        for abs in files {
            let rel = abs
                .strip_prefix(&root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            let rel = rel.trim_start_matches("./").to_owned();
            // Paths are normalised through `..`: the manifest dir is `crates/orch-infra`.
            let rel = normalise(&rel);
            out.push(Doc {
                kind: kind_of(&rel),
                bytes: fs::read(&abs).unwrap(),
                abs,
                rel,
                origin: r.origin,
            });
        }
    }
    out
}

fn normalise(rel: &str) -> String {
    let mut parts: Vec<&str> = Vec::new();
    for p in rel.split('/') {
        match p {
            "." | "" => {}
            ".." => {
                parts.pop();
            }
            p => parts.push(p),
        }
    }
    parts.join("/")
}

/// A whole fixture tree the importer reads: directories that hold a `.orchestry` source.
fn copy_tree(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for e in fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let target = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_tree(&e.path(), &target);
        } else {
            fs::copy(e.path(), target).unwrap();
        }
    }
}

/// What the importer made of a whole tree: the counts of the four YAML-backed kinds, what it
/// read out of `config.yml`, and every refusal it listed. A private copy is checked, never the
/// repository's own directory.
pub async fn tree_summary(rel: &str) -> Json {
    let dir = tempfile::tempdir().unwrap();
    copy_tree(
        &repo().join(rel).join(".orchestry"),
        &dir.path().join(".orchestry"),
    );
    let report = preflight(
        dir.path().to_owned(),
        Options::default(),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    let report = serde_json::to_value(&report).unwrap();
    let counts = &report["counts"];
    let refusals: Vec<Json> = report["refusals"]["listed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| json!({"path": f["path"], "rule": f["rule"], "limit": f["limit"], "observed": f["observed"]}))
        .collect();
    json!({
        "counts": {
            "tasks": counts["tasks"], "agents": counts["agents"],
            "goals": counts["goals"], "teams": counts["teams"],
        },
        "run_cap": report["run_cap"],
        "legacy_config_bytes": report["legacy_config_bytes"],
        "preapproval_requires_confirmation": report["preapproval_requires_confirmation"],
        "refusals": refusals,
        "refusals_more": report["refusals"]["more"],
    })
}

/// The typed value of an entity document: the domain type the reader's value deserialises
/// into and serialises back. `None` for kinds with no domain type.
pub fn typed_from_value(kind: Kind, value: &Json) -> Option<Json> {
    fn through<T: serde::de::DeserializeOwned + serde::Serialize>(v: &Json) -> Json {
        serde_json::to_value(serde_json::from_value::<T>(v.clone()).unwrap()).unwrap()
    }
    Some(match kind {
        Kind::Task => through::<Task>(value),
        Kind::Agent => through::<Agent>(value),
        Kind::Goal => through::<Goal>(value),
        Kind::Team => through::<Team>(value),
        Kind::Config | Kind::Template => return None,
    })
}

/// The shared reader's typed read of the file itself (`read_yaml`, what every store uses).
pub async fn typed_from_store_read(kind: Kind, path: &Path) -> Option<Json> {
    async fn go<T: serde::de::DeserializeOwned + serde::Serialize>(p: &Path) -> Json {
        let v: T = read_yaml(p).await.unwrap().unwrap();
        serde_json::to_value(v).unwrap()
    }
    Some(match kind {
        Kind::Task => go::<Task>(path).await,
        Kind::Agent => go::<Agent>(path).await,
        Kind::Goal => go::<Goal>(path).await,
        Kind::Team => go::<Team>(path).await,
        Kind::Config | Kind::Template => return None,
    })
}

pub fn read_to_baseline(r: &Read) -> Json {
    match r {
        Read::Value(v) => json!({"outcome": "value", "value": v}),
        Read::Accepted => json!({"outcome": "accepted"}),
        Read::NotApplicable => json!({"outcome": "not_applicable"}),
        Read::Refused { rule, limit, .. } => {
            json!({"outcome": "refused", "rule": rule, "limit": limit})
        }
    }
}

async fn document_entry(d: &Doc) -> Json {
    let file = d.rel.rsplit('/').next().unwrap();
    let mut readers = serde_json::Map::new();
    let mut strict_value = None;
    for r in Reader::ALL {
        let out = read(r, &d.bytes, d.kind, file).await;
        if r == Reader::Strict
            && let Read::Value(v) = &out
        {
            strict_value = Some(v.clone());
        }
        readers.insert(r.name().to_owned(), read_to_baseline(&out));
    }
    let typed = strict_value
        .as_ref()
        .and_then(|v| typed_from_value(d.kind, v));
    json!({
        "sha256": sha256(&d.bytes),
        "bytes": d.bytes.len(),
        "origin": d.origin,
        "kind": d.kind.name(),
        "readers": readers,
        "typed": typed,
    })
}

pub fn baseline(cohort: &Cohort) -> Json {
    let text = fs::read_to_string(parity_dir().join(cohort.baseline)).unwrap();
    serde_json::from_str(&text).unwrap()
}

/// Re-record `cohort`'s baseline. Not a check: run it only on the baseline decoder (see
/// `PROVENANCE.md`). Re-recording on a replacement decoder would make the expected values agree
/// with whatever it does, and prove nothing.
pub async fn record(cohort: &Cohort) {
    let (Some(commit), Some(tree)) = (
        std::env::var_os("F2_PARITY_RECORD_COMMIT"),
        std::env::var_os("F2_PARITY_RECORD_TREE"),
    ) else {
        return;
    };
    let mut documents = serde_json::Map::new();
    for d in corpus(cohort) {
        documents.insert(d.rel.clone(), document_entry(&d).await);
    }
    let mut trees = serde_json::Map::new();
    for t in cohort.trees {
        trees.insert((*t).to_owned(), tree_summary(t).await);
    }
    let out = json!({
        "format": 1,
        "recorded_on": {
            "commit": commit.to_string_lossy(),
            "tree": tree.to_string_lossy(),
            "decoder": "the baseline: the serde_yaml_ng-based budgeted decoder, no vendor tree",
        },
        "documents": documents,
        "trees": trees,
    });
    fs::write(
        parity_dir().join(cohort.baseline),
        serde_json::to_string_pretty(&out).unwrap() + "\n",
    )
    .unwrap();
}

// ---------------------------------------------------------------------------------------
// Checks every cohort runs against its own baseline.

pub fn the_baseline_binds_exactly_the_documents_it_was_recorded_from(cohort: &Cohort) {
    let base = baseline(cohort);
    let recorded = base["documents"].as_object().unwrap();
    let docs = corpus(cohort);
    let mut found: Vec<&str> = docs.iter().map(|d| d.rel.as_str()).collect();
    found.sort();
    let mut bound: Vec<&str> = recorded.keys().map(String::as_str).collect();
    bound.sort();
    assert_eq!(
        found, bound,
        "a fixture was added or removed; the baseline binds a fixed set"
    );
    assert_eq!(docs.len(), cohort.documents, "documents in the cohort");
    for d in &docs {
        let entry = &recorded[&d.rel];
        assert_eq!(
            entry["sha256"].as_str().unwrap(),
            sha256(&d.bytes),
            "{}: the source changed since its expected values were recorded",
            d.rel
        );
        assert_eq!(entry["bytes"].as_u64().unwrap(), d.bytes.len() as u64);
        assert_eq!(entry["origin"].as_str().unwrap(), d.origin, "{}", d.rel);
        assert_eq!(entry["kind"].as_str().unwrap(), d.kind.name(), "{}", d.rel);
    }
}

pub async fn corpus_reader_matches_baseline(cohort: &Cohort, reader: Reader) {
    let base = baseline(cohort);
    let recorded = base["documents"].as_object().unwrap();
    let mut seen = 0;
    for d in corpus(cohort) {
        let want = &recorded[&d.rel]["readers"][reader.name()];
        let file = d.rel.rsplit('/').next().unwrap();
        let got = read_to_baseline(&read(reader, &d.bytes, d.kind, file).await);
        assert_eq!(&got, want, "{} on the {} reader", d.rel, reader.name());
        seen += 1;
    }
    assert_eq!(seen, cohort.documents, "documents in the corpus");
}

pub async fn every_entity_reads_to_its_recorded_typed_value(cohort: &Cohort) {
    let base = baseline(cohort);
    let recorded = base["documents"].as_object().unwrap();
    let mut typed = 0;
    let docs = corpus(cohort);
    for d in &docs {
        let want = &recorded[&d.rel]["typed"];
        let strict = parse_definition_yaml_bytes(Path::new("doc.yml"), &d.bytes)
            .await
            .unwrap();
        let via_strict = typed_from_value(d.kind, &strict);
        let via_store = typed_from_store_read(d.kind, &d.abs).await;
        match (via_strict, via_store) {
            (Some(a), Some(b)) => {
                assert_eq!(&a, want, "{} typed via the strict reader", d.rel);
                assert_eq!(&b, want, "{} typed via `read_yaml`", d.rel);
                typed += 1;
            }
            (None, None) => assert!(want.is_null(), "{}", d.rel),
            other => panic!("{}: {other:?}", d.rel),
        }
    }
    let entities = docs
        .iter()
        .filter(|d| !matches!(d.kind, Kind::Config | Kind::Template))
        .count();
    assert_eq!(typed, entities, "every entity document was typed");
}

pub async fn every_config_reads_through_the_store_to_the_recorded_value_merged_over_the_defaults(
    cohort: &Cohort,
) {
    let base = baseline(cohort);
    let recorded = base["documents"].as_object().unwrap();
    let defaults = serde_json::to_value(orch_domain::default_config()).unwrap();
    let mut seen = 0;
    for d in corpus(cohort)
        .into_iter()
        .filter(|d| d.kind == Kind::Config)
    {
        let dir = tempfile::tempdir().unwrap();
        let orchestry = dir.path().join(".orchestry");
        fs::create_dir_all(&orchestry).unwrap();
        fs::write(orchestry.join("config.yml"), &d.bytes).unwrap();
        let store = FileConfigStore::new(Paths::new(dir.path()));
        let entry = &recorded[&d.rel]["readers"];
        let raw = &entry["strict"]["value"];
        assert_eq!(&store.read_raw().await.unwrap(), raw, "{} raw", d.rel);
        // The merged read is the shared reader's value laid over the defaults; the expected
        // value is built here from the recorded shared value, so a change of defaults does
        // not touch this baseline.
        let merged = orch_domain::deep_merge(&defaults, &entry["shared"]["value"]);
        assert_eq!(
            store.read_merged().await.unwrap(),
            merged,
            "{} merged over the defaults",
            d.rel
        );
        seen += 1;
    }
    assert_eq!(seen, cohort.configs, "configs in the corpus");
}

pub async fn the_importer_reads_each_whole_fixture_tree_as_recorded(cohort: &Cohort) {
    let base = baseline(cohort);
    let recorded = base["trees"].as_object().unwrap();
    let mut want_keys: Vec<&str> = recorded.keys().map(String::as_str).collect();
    want_keys.sort();
    let mut have: Vec<&str> = cohort.trees.to_vec();
    have.sort();
    assert_eq!(want_keys, have);
    for t in cohort.trees {
        assert_eq!(tree_summary(t).await, recorded[*t], "{t}");
    }
}
