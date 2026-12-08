//! E67/E71: every allocation between a source read and the retained reservation is admitted
//! on the selected ledger before it exists, held while it lives, and released with it.
//! Each owner has a lower-limit test: the limit one byte below its need is refused with
//! that need as the observed value, before the owner is built, and the need itself passes
//! it. The charges are of the shape a structural pass counted, not of the length of the
//! file; every source is a private temporary directory of invented content.
use super::admission::{self, block};
use super::*;
use crate::import::memory::{Budget, Mechanism, MemoryLimit, Phase};
use std::fs;
use std::mem::size_of;

fn budget(bytes: u64) -> Budget {
    Budget::new(bytes.to_string().parse::<MemoryLimit>().unwrap())
}
const AMPLE: u64 = 1 << 32;
/// What the scan of a YAML document holds for each byte it may keep tokens for: a token of
/// 104 bytes, two to a byte and an eighth more, three times over, and a word of 16.
const SCAN_PER_BYTE: u64 = 104 * 3 * 9 / 4 + 16;

/// The YAML decode is charged four times the text and 400 bytes for every node of the
/// expanded document, beside its scalar bytes; the document read adds its JSON copy to it.
/// The rung tests state their needs through these functions, so this pins them.
#[test]
fn a_yaml_decode_is_charged_for_its_text_and_every_expanded_node() {
    let none = crate::import::document::Expanded::default();
    let one = crate::import::document::Expanded {
        nodes: 1,
        ..Default::default()
    };
    let text = crate::import::document::Expanded {
        bytes: 7,
        ..Default::default()
    };
    assert_eq!(admission::yaml_decode(1000, &none), Some(4000));
    assert_eq!(admission::yaml_decode(1000, &one), Some(4400));
    assert_eq!(admission::yaml_decode(1000, &text), Some(4007));
    assert_eq!(admission::yaml_decode(u64::MAX, &none), None);
    let (working, kept) = admission::yaml_document(1000, &one).unwrap();
    assert!(
        working >= 4400 + 2 * admission::json_of_yaml(&one).unwrap(),
        "{working}"
    );
    assert!(kept < working);
    assert_eq!(
        admission::yaml_pass(1000, 0, 0),
        Some(2000 + 65_536 + 1000 * SCAN_PER_BYTE)
    );
}

/// The conversion of a YAML tree to JSON, the document read built from it, the `_index.json`
/// read and the comparison are each a stated sum of counted terms: these pin the terms.
#[test]
fn the_document_and_index_charges_are_the_stated_sums() {
    use crate::import::document::{Expanded, Shape};
    let value = size_of::<serde_json::Value>() as u64;
    let doc = Expanded {
        nodes: 1000,
        bytes: 5000,
        ..Default::default()
    };
    // A node is 264 for its own members and 32 for the block of its text.
    assert_eq!(
        admission::json_of_yaml(&doc),
        Some(value + 1000 * 296 + 5000)
    );
    // Escapes take six bytes for each scalar byte, a node two for its punctuation and a quote.
    let text = block(5000 * 6 + 1000 * 6 + 64);
    assert_eq!(admission::json_text(&doc), Some(5000 * 6 + 1000 * 6 + 64));
    let decode = admission::yaml_decode(20_000, &doc).unwrap();
    let converted = admission::json_of_yaml(&doc).unwrap();
    // The JSON text is pushed to, so it is held with the blocks it moves from, three times.
    assert_eq!(
        admission::yaml_document(20_000, &doc),
        Some((decode + 2 * converted + 3 * text + text, text))
    );

    let (n, len) = (1024_u64, 100_000_u64);
    let shape = Shape {
        nodes: n,
        ..Shape::default()
    };
    let fat = size_of::<Box<serde_json::value::RawValue>>() as u64;
    let boxes = len + n * 24 + 1024 * fat * 3 / 2;
    let identities = n * (size_of::<Option<String>>() as u64 + 32) + len;
    let map =
        n * (size_of::<(String, (u64, Box<serde_json::value::RawValue>))>() as u64 * 11 / 5 + 8);
    let retained = boxes + map + len;
    let working = boxes + identities + n * 48 + map + n * 152 + len;
    assert_eq!(
        admission::index(len, &shape),
        Some((working.max(retained), retained))
    );

    // Each level of both documents is about 152 bytes a member, the entry at two bytes a member.
    assert_eq!(
        admission::comparison(10, 100, 20),
        Some((10 + 10) * 152 + 100 + 20)
    );
    // ... but never more members than a document may have nodes.
    let cap = crate::import::document::Limits::JSON.nodes;
    assert_eq!(
        admission::comparison(0, 0, 1 << 40),
        Some(cap * 152 + (1 << 40))
    );
    assert_eq!(admission::comparison(0, 0, u64::MAX), None);
}

/// `from_raw` clones one collection of the tree beside everything it already holds and the
/// old block of the map or vector it is filling: that clone is the largest of the three.
#[test]
fn the_state_clone_is_the_largest_collection_tree_and_its_old_block() {
    use crate::import::document::Shape;
    let ids: Vec<_> = (0..300).map(|i| format!("{i:036}")).collect();
    let claimed = serde_json::json!({ "claimed": ids });
    let tree = Shape::of_value(&claimed["claimed"]);
    let (own, old) = admission::map(300, size_of::<(usize, String)>() as u64).unwrap();
    let need = admission::state_need(&claimed).unwrap();
    assert_eq!(need.clone, admission::json_tree(&tree).unwrap() + old);
    assert_eq!(
        need.typed,
        size_of::<orch_domain::OrchestratorState>() as u64
            + own
            + tree.text_bytes
            + tree.texts * 32
    );
    assert_eq!(need.entries, 0);

    let retry = serde_json::json!({ "retry_queue": ids });
    let tree = Shape::of_value(&retry["retry_queue"]);
    let slots = 512 * size_of::<orch_domain::RetryEntry>() as u64;
    let need = admission::state_need(&retry).unwrap();
    assert_eq!(need.clone, admission::json_tree(&tree).unwrap() + slots / 2);
    assert_eq!(
        need.typed,
        size_of::<orch_domain::OrchestratorState>() as u64
            + slots
            + 24
            + tree.text_bytes
            + tree.texts * 32
    );
    // The two together keep both and clone the larger.
    let both = serde_json::json!({ "claimed": ids, "retry_queue": ids });
    let need_both = admission::state_need(&both).unwrap();
    assert!(need_both.typed > need.typed);
    assert!(need_both.clone >= need.clone);
}

/// The block charge is the allocator's, not a rate: a header of 24 bytes and a smallest
/// block of 32. Every other test here states its need through `block`, so this pins it.
#[test]
fn a_block_is_charged_with_its_header_and_a_smallest_size() {
    assert_eq!(block(0), 32);
    assert_eq!(block(8), 32);
    assert_eq!(block(9), 33);
    assert_eq!(block(100), 124);
    assert_eq!(block(4 << 20), (4 << 20) + 24);
    assert_eq!(block(u64::MAX), u64::MAX);
}

fn project(files: &[(&str, &[u8])]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let orch = dir.path().join(".orchestry");
    fs::create_dir_all(&orch).unwrap();
    for (name, bytes) in files {
        let path = orch.join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, bytes).unwrap();
    }
    dir
}

/// What the listing of `.orchestry` and of its directories is charged, until the check
/// ends: `704 + 6 x name bytes` per entry.
fn listing(dir: &tempfile::TempDir) -> u64 {
    fn level(path: &std::path::Path, depth: u32) -> u64 {
        fs::read_dir(path)
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                let own = source::Metadata::entry_charge(entry.file_name().len()).unwrap();
                own + if depth > 0 && entry.file_type().unwrap().is_dir() {
                    level(&entry.path(), depth - 1)
                } else {
                    0
                }
            })
            .sum()
    }
    level(&dir.path().join(".orchestry"), 1)
}

/// A JSON object of exactly `len` bytes with one long member, valid.
fn state_of(len: usize) -> Vec<u8> {
    let fill = len - r#"{"note":""}"#.len();
    format!(r#"{{"note":"{}"}}"#, "x".repeat(fill)).into_bytes()
}

/// The report of a dry run at `limit`, with what the ledger still held afterwards, which
/// must be nothing: no owner outlives the call.
async fn dry(dir: &tempfile::TempDir, limit: u64) -> Report {
    let b = budget(limit);
    let report = preflight(
        dir.path().to_owned(),
        Options::new(b.clone()),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    assert_eq!(b.remaining().unwrap(), limit, "everything was released");
    report
}

/// `(path, observed)` of the check's memory refusal, which must be the only finding.
fn refusal(report: &Report, limit: u64) -> (String, u64) {
    let finding = report.memory_refusal().expect("a memory refusal");
    assert_eq!(finding.rule, MEMORY_RULE);
    assert_eq!(finding.limit, Some(limit));
    assert_eq!(finding.phase, Some(Phase::PreWrite));
    assert!(matches!(
        finding.mechanism,
        Some(Mechanism::Orch | Mechanism::Metadata)
    ));
    assert_eq!(report.refusals.total(), 1, "{:?}", report.refusals);
    (
        finding.path.clone(),
        finding.observed.as_deref().unwrap().parse().unwrap(),
    )
}

/// The owners the check reserves for, in order: each rung is `(path, need)`, the whole
/// reservation the owner makes on top of everything held before it. A limit that is
/// refused names the need, and a limit equal to the need gets past that owner to the next.
/// Each rung is verified in both directions: one byte less is refused with that need as the
/// observed value, and the need itself is not refused there.
async fn rungs(dir: &tempfile::TempDir) -> Vec<(String, u64)> {
    let mut found: Vec<(String, u64)> = Vec::new();
    let mut limit = 1;
    loop {
        let report = dry(dir, limit).await;
        if report.memory_refusal().is_none() {
            return found;
        }
        let (path, need) = refusal(&report, limit);
        assert!(need > limit, "{path}: the need is beyond the limit");
        assert_eq!(
            refusal(&dry(dir, need - 1).await, need - 1),
            (path.clone(), need),
            "one byte less is the same refusal"
        );
        found.push((path, need));
        limit = need;
    }
}

/// The least limit that admits the whole check.
async fn least(dir: &tempfile::TempDir) -> u64 {
    let (mut refused, mut admitted) = (0u64, AMPLE);
    assert!(!dry(dir, admitted).await.refused());
    while refused + 1 < admitted {
        let middle = refused + (admitted - refused) / 2;
        if dry(dir, middle).await.refused() {
            refused = middle;
        } else {
            admitted = middle;
        }
    }
    admitted
}

/// Take what is left on `b` but `bytes`, so the next reservation has exactly that much.
fn leave(b: &Budget, bytes: u64) -> crate::import::memory::Reservation {
    b.reserve(Mechanism::Orch, b.remaining().unwrap() - bytes)
        .unwrap()
}

/// A state whose only content is one array of `n` zeros under an unknown member.
fn state_nodes(n: usize) -> Vec<u8> {
    format!(r#"{{"version":1,"extra":[{}]}}"#, vec!["0"; n].join(",")).into_bytes()
}

/// A state of `n` claimed ids.
fn state_claimed(n: usize) -> Vec<u8> {
    let ids = (0..n)
        .map(|i| format!(r#""{i:08x}-aaaa-bbbb-cccc-{i:012x}""#))
        .collect::<Vec<_>>()
        .join(",");
    format!(r#"{{"version":1,"running":{{}},"retry_queue":[],"claimed":[{ids}]}}"#).into_bytes()
}

// ---- state.json: whole bytes, Literal, typed state, running entries

#[tokio::test]
async fn the_state_bytes_the_literal_and_the_typed_state_are_each_admitted_before_they_are_built() {
    // 1,500 scalars: 3,000 bytes of document that build a 2,048-slot array of 72-byte values.
    let state = state_nodes(1_500);
    let b = state.len() as u64;
    let dir = project(&[("state.json", &state)]);
    let held = listing(&dir);
    let found = rungs(&dir).await;
    // The listing, then the read buffer (one block of exactly the file), then the Literal.
    assert_eq!(found[0], (String::new(), held));
    assert_eq!(found[1], ("state.json".into(), held + block(b)));
    let (path, literal) = found.last().unwrap().clone();
    assert_eq!(path, "state.json");
    // The Literal is admitted at its shape: at least the 2,048 slots the array grows to, and
    // the 1,024 of the block it moved from beside it, at 72 bytes each. Nothing like the 192
    // bytes per byte of source the length alone would have charged.
    assert!(literal >= held + block(b) + 3_072 * 72, "{literal}");
    assert!(
        literal < held + block(b) + 2 * 192 * b,
        "not the per-byte rate"
    );
    assert_eq!(literal, least(&dir).await);
    // The need itself passes, and so does any larger limit.
    for limit in [literal, literal + 1, AMPLE] {
        let report = dry(&dir, limit).await;
        assert!(!report.refused(), "{limit}: {:?}", report.refusals);
    }
}

#[tokio::test]
async fn the_need_of_a_state_follows_its_shape_not_its_length() {
    // The same 4,000 bytes, as padding and as nodes.
    let padded = project(&[("state.json", &state_of(4_000))]);
    let nodes = project(&[("state.json", &state_nodes(1_990))]);
    let (cheap, dear) = (least(&padded).await, least(&nodes).await);
    assert!(dear > cheap + 1_500 * 72, "{cheap} {dear}");
    // A document that is nearly all white space needs next to nothing beyond its bytes.
    let mut blank = state_nodes(0);
    blank.resize(100_000, b' ');
    let blank = project(&[("state.json", &blank)]);
    let need = least(&blank).await;
    assert!(
        need < listing(&blank) + block(100_000) + 3 * 100_000 + 9_000,
        "{need}"
    );
}

#[tokio::test]
async fn nothing_is_decoded_before_its_admission() {
    const B: u64 = 4_000;
    // Not JSON at all: the structural pass refuses it, before any tree exists, and the
    // ledger is where it is refused first, at the pass.
    let mut garbage = vec![b'{'; B as usize];
    garbage[1] = b'!';
    let dir = project(&[("state.json", &garbage)]);
    let read = listing(&dir) + block(B);
    assert_eq!(refusal(&dry(&dir, read - 1).await, read - 1).1, read);
    let report = dry(&dir, AMPLE).await;
    assert_eq!(report.refusals.listed[0].rule, "unreadable");
    // A well-formed document with a wrong shape is decoded, and only then refused.
    let dir = project(&[("state.json", br#"{"running":[1,2,3]}"#)]);
    let report = dry(&dir, AMPLE).await;
    assert!(report.memory_refusal().is_none(), "{:?}", report.refusals);
}

#[tokio::test]
async fn the_running_entries_are_admitted_with_the_typed_state_before_either_is_built() {
    // Three entries that do not decode: the count is all admission needs.
    let state = br#"{"running":{"a":{},"b":{},"c":{}},"version":1}"#.to_vec();
    let dir = project(&[("state.json", &state)]);
    let found = rungs(&dir).await;
    let (path, need) = found.last().unwrap();
    assert_eq!(path, "state.json");
    // The entries are part of the admission of the typed state: the whole of it is refused
    // at one byte less, before `from_raw` runs.
    let report = dry(&dir, need - 1).await;
    assert_eq!(report.refusals.listed[0].rule, MEMORY_RULE);
    // At the need the entries are built and refused for what they are, not for their size.
    let report = dry(&dir, *need).await;
    assert!(report.memory_refusal().is_none(), "{:?}", report.refusals);
    assert_eq!(report.refusals.listed[0].rule, "unreadable");
}

#[tokio::test]
async fn the_claimed_collection_is_admitted_with_its_clone_and_its_typed_copy() {
    let state = state_claimed(300);
    let b = state.len() as u64;
    let dir = project(&[("state.json", &state)]);
    let found = rungs(&dir).await;
    let (path, need) = found.last().unwrap();
    assert_eq!(path, "state.json");
    // 300 ids of 36 bytes make at least those bytes in the clone, in the typed set and in
    // the Literal itself.
    assert!(*need > listing(&dir) + block(b) + 3 * 300 * 36, "{need}");
    assert!(!dry(&dir, *need).await.refused());
}

#[test]
fn a_state_that_grows_after_it_was_measured_is_not_read_past_its_admitted_bytes() {
    const B: usize = 4_000;
    let dir = project(&[("state.json", &state_of(B))]);
    let path = dir.path().join(".orchestry/state.json");
    // The read happens on this thread, so the hook sees it.
    let options = Options::new(budget(AMPLE));
    super::allocation_tests::reset_largest_read();
    super::allocation_tests::grow_at_next_read(path, 20_000);
    let report = check::run(dir.path(), &options, &SystemProbe).unwrap();
    assert_eq!(report.refusals.listed[0].rule, "bytes");
    assert_eq!(report.refusals.listed[0].limit, Some(B as u64));
    assert!(
        super::allocation_tests::largest_read() <= B,
        "no read request beyond the admitted {B} bytes: {}",
        super::allocation_tests::largest_read()
    );
    assert_eq!(options.budget.remaining().unwrap(), AMPLE);
}

#[tokio::test]
async fn a_prepared_import_keeps_what_the_plan_owns_and_releases_it_with_the_plan() {
    const B: u64 = 4_000;
    let dir = project(&[("state.json", &state_of(B as usize))]);
    let b = budget(AMPLE);
    let prepared = prepare(
        dir.path().to_owned(),
        Options::new(b.clone()),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    assert!(!prepared.report.refused());
    let settled = b.remaining().unwrap();
    let handle = prepared.state_plan();
    assert!(!prepared.release_state_plan());
    assert_eq!(b.remaining().unwrap(), settled);
    drop(handle);
    assert_eq!(b.remaining().unwrap(), settled);
    assert!(prepared.release_state_plan());
    let released = b.remaining().unwrap();
    let plan_charge = released - settled;
    assert!(
        plan_charge >= admission::state_plan_fixed(),
        "the full charge includes the fixed plan and its shared index"
    );
    assert!(settled < AMPLE - plan_charge);
    assert!(prepared.release_state_plan());
    assert_eq!(b.remaining().unwrap(), released);
    drop(prepared);
    assert_eq!(b.remaining().unwrap(), AMPLE);
}

#[tokio::test]
async fn the_state_plan_and_its_reservation_are_released_together_once_no_handle_lives() {
    const B: u64 = 4_000;
    let dir = project(&[("state.json", &state_of(B as usize))]);
    let b = budget(AMPLE);
    let prepared = prepare(
        dir.path().to_owned(),
        Options::new(b.clone()),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    let hold = admission::state_plan_fixed();
    let settled = b.remaining().unwrap();

    // A live handle keeps the plan allocated, so it stays charged.
    let handle = prepared.state_plan();
    assert!(!prepared.release_state_plan());
    assert_eq!(b.remaining().unwrap(), settled, "nothing was released");
    drop(handle);

    assert!(prepared.release_state_plan());
    // The plan's own hold and whatever its index held come back; nothing is left over.
    let freed = b.remaining().unwrap();
    assert!(freed >= settled + hold, "the plan's hold is released");
    assert!(prepared.release_state_plan(), "a second release is a no-op");
    assert_eq!(b.remaining().unwrap(), freed);

    // Nothing answers from a plan that is gone.
    assert!(matches!(
        prepared.verify_state_identity(),
        Err(PreflightError::Source(why)) if why == "state plan released"
    ));
    assert!(matches!(
        prepared.load_state_group(0),
        Err(PreflightError::Source(_))
    ));
    drop(prepared);
    assert_eq!(b.remaining().unwrap(), AMPLE);
}

// ---- config.yml: bytes, trees, derived values, compatibility rows

fn config_of(len: usize) -> Vec<u8> {
    // An unknown key with a long value: legacy.config keeps it, under its 65,536 limit.
    let head = "note: \"";
    let fill = len - head.len() - 2;
    format!("{head}{}\"\n", "x".repeat(fill)).into_bytes()
}

#[tokio::test]
async fn the_config_bytes_trees_derived_values_and_rows_are_each_admitted_before_they_are_built() {
    const B: u64 = 4_000;
    let dir = project(&[("config.yml", &config_of(B as usize))]);
    let held = listing(&dir);
    let found = rungs(&dir).await;
    assert_eq!(found[0], (String::new(), held));
    assert_eq!(found[1], ("config.yml".into(), held + block(B)));
    assert!(found.len() >= 3, "{found:?}");
    assert!(found.iter().skip(1).all(|(path, _)| path == "config.yml"));
    assert_eq!(found.last().unwrap().1, least(&dir).await);
    assert!(!dry(&dir, found.last().unwrap().1).await.refused());
}

#[tokio::test]
async fn a_config_at_its_byte_ceiling_is_admitted_and_one_over_is_refused_as_it_always_was() {
    // 1 MiB is the YAML ceiling: a padded config of exactly that size imports at the default
    // selection, and its need is a small multiple of its bytes.
    let one = 1024 * 1024;
    let mut text = b"scheduling:\n  max_concurrent_agents: 3\n".to_vec();
    text.resize(one, b' ');
    let dir = project(&[("config.yml", &text)]);
    let report = dry(&dir, 1 << 30).await;
    assert!(!report.refused(), "{:?}", report.refusals);
    let need = least(&dir).await;
    assert!(need < 8 * one as u64, "{need}");
    // One byte over the ceiling is the document refusal, not a memory one, at any limit.
    text.push(b' ');
    let dir = project(&[("config.yml", &text)]);
    for limit in [1 << 30, AMPLE] {
        let report = dry(&dir, limit).await;
        assert_eq!(report.refusals.listed[0].rule, "bytes");
        assert!(report.memory_refusal().is_none());
    }
}

#[tokio::test]
async fn the_compatibility_rows_are_held_at_what_they_own_and_released_with_the_import() {
    const B: u64 = 4_000;
    let dir = project(&[("config.yml", &config_of(B as usize))]);
    let b = budget(AMPLE);
    let prepared = prepare(
        dir.path().to_owned(),
        Options::new(b.clone()),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    assert!(!prepared.report.refused());
    {
        let held = prepared.config_rows();
        let held = held.as_ref().unwrap();
        let rows = &held.rows;
        assert!(rows.len() > 2, "the schema's leaves and the legacy object");
        assert_eq!(rows.len(), prepared.config_count);
        // What the rows own, worked out here rather than by the helper under test.
        let kept = rows.capacity() as u64 * size_of::<orch_core::store::ConfigEntry>() as u64
            + rows
                .iter()
                .map(|row| (row.key.capacity() + row.value.capacity()) as u64)
                .sum::<u64>();
        assert!(kept > B, "the long legacy value is in it");
        assert_eq!(held._hold.as_ref().unwrap().bytes(), kept);
        assert_eq!(admission::config_rows_kept(rows), Some(kept));
        // The bound was released down to what the rows own, and the legacy row carries
        // the long unknown value.
        assert!(
            rows.iter()
                .any(|row| row.key == "legacy.config" && row.value.len() as u64 > B - 20)
        );
    }
    drop(prepared);
    assert_eq!(b.remaining().unwrap(), AMPLE);
}

#[tokio::test]
async fn a_config_row_is_admitted_before_it_is_cloned_and_released_with_the_row() {
    const B: u64 = 4_000;
    let dir = project(&[("config.yml", &config_of(B as usize))]);
    let b = budget(AMPLE);
    let prepared = prepare(
        dir.path().to_owned(),
        Options::new(b.clone()),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    let last = prepared.native.len() + prepared.templates.len() + prepared.config_count - 1;
    let source = prepared
        .config_rows()
        .as_ref()
        .unwrap()
        .rows
        .last()
        .unwrap()
        .clone();
    let source = &source;
    // The key, the value, the row's own slot and the 64-character hash text.
    let need = (source.key.len() + source.value.len()) as u64
        + size_of::<orch_core::store::ConfigEntry>() as u64
        + 64;
    assert_eq!(admission::config_row(source), Some(need));
    let settled = b.remaining().unwrap();

    let row = prepared.load_row(last).unwrap();
    assert_eq!(b.remaining().unwrap(), settled - need, "held by the row");
    let clone = row.clone();
    drop(row);
    assert_eq!(
        b.remaining().unwrap(),
        settled - need,
        "a clone shares the hold"
    );
    drop(clone);
    assert_eq!(
        b.remaining().unwrap(),
        settled,
        "released with the last holder"
    );

    // With `need - 1` left the row is refused before it is cloned, and nothing leaks;
    // with `need` left it is admitted.
    let pad = leave(&b, need - 1);
    let Err(PreflightError::Memory(failure)) = prepared.load_row(last) else {
        panic!("expected a memory refusal");
    };
    assert_eq!((failure.limit, failure.observed), (AMPLE, Some(AMPLE + 1)));
    assert_eq!(b.remaining().unwrap(), need - 1, "nothing leaked");
    drop(pad);
    let pad = leave(&b, need);
    assert!(prepared.load_row(last).is_ok());
    drop(pad);
    assert_eq!(b.remaining().unwrap(), settled);
}

#[tokio::test]
async fn the_config_rows_and_their_reservation_are_released_together_after_their_last_use() {
    const B: u64 = 4_000;
    let dir = project(&[("config.yml", &config_of(B as usize))]);
    let b = budget(AMPLE);
    let prepared = prepare(
        dir.path().to_owned(),
        Options::new(b.clone()),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    let hold = prepared
        .config_rows()
        .as_ref()
        .unwrap()
        ._hold
        .as_ref()
        .unwrap()
        .bytes();
    assert!(hold > B);
    let count = prepared.row_count();
    let last = count - 1;
    // A row taken before the release keeps its own custody, and the keys are copied.
    let row = prepared.load_row(last).unwrap();
    let inventory = prepared.inventory_with_budget(&b).unwrap();
    let settled = b.remaining().unwrap();

    prepared.release_config_rows();
    assert_eq!(
        b.remaining().unwrap(),
        settled + hold,
        "exactly the rows' hold"
    );
    assert_eq!(prepared.row_count(), count, "the numbering does not shift");
    assert!(prepared.config_rows().is_none());
    prepared.release_config_rows();
    assert_eq!(
        b.remaining().unwrap(),
        settled + hold,
        "a second release is a no-op"
    );

    // Nothing answers from rows that are gone.
    assert!(matches!(
        prepared.load_row(last),
        Err(PreflightError::Source(why)) if why == "config rows released"
    ));
    assert!(matches!(
        prepared.inventory_with_budget(&b),
        Err(crate::import::memory::CatalogueError::InvalidKey)
    ));
    assert_eq!(
        b.remaining().unwrap(),
        settled + hold,
        "refusals left nothing held"
    );
    drop((row, inventory));
    drop(prepared);
    assert_eq!(b.remaining().unwrap(), AMPLE);
}

// ---- templates

#[tokio::test]
async fn a_template_is_admitted_before_it_is_read_in_the_check_and_at_its_load() {
    const B: u64 = 3_000;
    let body = vec![b'x'; B as usize];
    let dir = project(&[("templates/t.md", &body)]);
    // The check's read buffer, one block of exactly the bytes beside the listing.
    let need = listing(&dir) + block(B);
    assert_eq!(
        refusal(&dry(&dir, need - 1).await, need - 1),
        ("templates/t.md".into(), need)
    );
    assert!(!dry(&dir, need).await.refused());

    // The load reserves the buffer and the row beside everything the prepared import keeps.
    let b = budget(AMPLE);
    let prepared = prepare(
        dir.path().to_owned(),
        Options::new(b.clone()),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    assert!(!prepared.report.refused());
    let settled = b.remaining().unwrap();
    let hash = prepared.templates[0].hash.len();
    // The body is the one block the file is read into, and the row stays beside it.
    let retained = admission::template_row(B, "t.md".len(), hash).unwrap();
    let working = retained;
    assert_eq!(
        retained,
        block(B)
            + "t.md".len() as u64
            + hash as u64
            + size_of::<orch_core::store::TemplateEntry>() as u64,
        "the block of the body, and the row beside it"
    );
    let row = prepared.load_template(0).unwrap();
    assert_eq!(
        b.remaining().unwrap(),
        settled - retained,
        "the body and the row stay held"
    );
    drop(row);
    assert_eq!(b.remaining().unwrap(), settled);

    let pad = leave(&b, working - 1);
    let Err(PreflightError::Memory(failure)) = prepared.load_template(0) else {
        panic!("expected a memory refusal");
    };
    assert_eq!(failure.observed, Some(AMPLE + 1));
    assert_eq!(b.remaining().unwrap(), working - 1, "nothing leaked");
    drop(pad);
    let pad = leave(&b, working);
    assert!(prepared.load_template(0).is_ok());
    drop(pad);
    assert_eq!(b.remaining().unwrap(), settled);
}

#[tokio::test]
async fn a_template_that_grows_after_it_was_measured_is_not_read_past_its_admitted_bytes() {
    const B: usize = 3_000;
    let dir = project(&[("templates/t.md", &vec![b'x'; B])]);
    let prepared = prepare(
        dir.path().to_owned(),
        Options::default(),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    super::allocation_tests::reset_largest_read();
    super::allocation_tests::grow_at_next_read(dir.path().join(".orchestry/templates/t.md"), 100);
    let Err(PreflightError::Source(message)) = prepared.load_template(0) else {
        panic!("expected a changed source");
    };
    assert_eq!(message, "template changed since preflight");
    assert!(super::allocation_tests::largest_read() <= B);
}

// ---- attachments

fn attachment_project(bytes: &[u8]) -> tempfile::TempDir {
    let mut task = orch_core::test_support::make_task();
    task.id = "owner".into();
    task.attachments = Some(vec!["data.bin".into()]);
    let yaml = serde_yaml_ng::to_string(&task).unwrap();
    project(&[
        ("tasks/owner.yml", yaml.as_bytes()),
        ("attachments/owner/data.bin", bytes),
    ])
}

#[tokio::test]
async fn an_attachment_is_admitted_before_it_is_read_and_its_hold_travels_with_it() {
    const B: u64 = 50_000;
    let dir = attachment_project(&vec![7u8; B as usize]);
    let b = budget(AMPLE);
    let prepared = prepare(
        dir.path().to_owned(),
        Options::new(b.clone()),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    assert!(!prepared.report.refused(), "{:?}", prepared.report.refusals);
    let settled = b.remaining().unwrap();
    let source = prepared.project.as_os_str().len();
    let retained = admission::attachment_row(
        B,
        "owner".len() + "data.bin".len(),
        source,
        prepared.attachments[0].hash.len(),
    )
    .unwrap();
    let working = retained;
    assert!(retained > block(B));

    let loaded = prepared.load_attachment(0).unwrap();
    assert_eq!(loaded.bytes.len() as u64, B);
    assert_eq!(
        b.remaining().unwrap(),
        settled - retained,
        "the bytes and names stay held while the attachment is queued or consumed"
    );
    drop(loaded);
    assert_eq!(
        b.remaining().unwrap(),
        settled,
        "released when it is dropped"
    );

    // One byte less than the load's working set: refused before the file is read.
    let pad = leave(&b, working - 1);
    super::allocation_tests::reset_largest_read();
    let Err(PreflightError::Memory(failure)) = prepared.load_attachment(0) else {
        panic!("expected a memory refusal");
    };
    assert_eq!(failure.observed, Some(AMPLE + 1));
    assert_eq!(
        super::allocation_tests::largest_read(),
        0,
        "nothing was read"
    );
    assert_eq!(b.remaining().unwrap(), working - 1, "nothing leaked");
    drop(pad);
    let pad = leave(&b, working);
    assert!(prepared.load_attachment(0).is_ok());
    drop(pad);
    assert_eq!(b.remaining().unwrap(), settled);
}

#[tokio::test]
async fn an_attachment_that_grows_after_it_was_measured_is_not_read_past_its_admitted_bytes() {
    const B: usize = 50_000;
    let dir = attachment_project(&vec![7u8; B]);
    let b = budget(AMPLE);
    let prepared = prepare(
        dir.path().to_owned(),
        Options::new(b.clone()),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    let settled = b.remaining().unwrap();
    super::allocation_tests::reset_largest_read();
    super::allocation_tests::grow_at_next_read(
        dir.path().join(".orchestry/attachments/owner/data.bin"),
        1_000_000,
    );
    assert!(prepared.load_attachment(0).is_err());
    assert!(
        super::allocation_tests::largest_read() <= B,
        "{}",
        super::allocation_tests::largest_read()
    );
    assert_eq!(
        b.remaining().unwrap(),
        settled,
        "a refused load holds nothing"
    );
}

// ---- first-pass document reads

/// A context entry whose unknown member `extra` holds `nodes` zeros: a document that is
/// mostly nodes, which the structural pass measures at once and the tree then costs most.
fn context_nodes(nodes: usize) -> Vec<u8> {
    format!(
        r#"{{"key":"k","value":"v","created_at":"2025-01-01T00:00:00.000Z","updated_at":"2025-01-01T00:00:00.000Z","extra":[{}]}}"#,
        vec!["0"; nodes].join(",")
    )
    .into_bytes()
}

/// The rungs of the file at `path` above what was held before it: the read buffer (one
/// block of exactly the file), then the structural pass beside the buffer (released before
/// the document is built), then, if it is the greater, the document's working set beside the
/// buffer, and whatever the document makes of itself once it is read.
fn rungs_of(found: &[(String, u64)], path: &str, held: u64) -> Vec<u64> {
    found
        .iter()
        .filter(|(p, _)| p == path)
        .map(|(_, need)| need - held)
        .collect()
}

#[tokio::test]
async fn a_json_document_is_admitted_beside_its_bytes_from_its_shape_before_it_is_decoded() {
    use crate::import::document::{Limits, shape_json};
    // A document of nodes: the tree is the most it holds, 2,048 slots of 72 bytes and the
    // 1,024-slot block it moved from, beside the bytes and a copy of them as the view.
    let nodes = context_nodes(1_500);
    let b = nodes.len() as u64;
    let dir = project(&[("context/k.json", &nodes)]);
    let held = listing(&dir);
    let found = rungs(&dir).await;
    let shape = shape_json(&nodes, Limits::JSON).unwrap();
    let (working, view) = admission::json_document(b, &shape, false).unwrap();
    assert_eq!(
        rungs_of(&found, "context/k.json", held),
        [
            block(b),
            block(b) + admission::json_pass(b).unwrap(),
            block(b) + working
        ]
    );
    assert!(working > admission::json_pass(b).unwrap());
    assert!(working >= 3_072 * 72 + b, "{working}");
    assert_eq!(
        view,
        block(b),
        "a copy of the document stays as the comparison view"
    );
    assert_eq!(found.last().unwrap().1, least(&dir).await);
    assert!(!dry(&dir, found.last().unwrap().1).await.refused());

    // The same length as one long text is a few nodes: only the structural pass is above
    // the bytes, and nothing like 192 bytes for every byte of source is admitted.
    let frame = |fill: usize| {
        format!(
            r#"{{"key":"k","value":"{}","created_at":"2025-01-01T00:00:00.000Z","updated_at":"2025-01-01T00:00:00.000Z"}}"#,
            "x".repeat(fill)
        )
        .into_bytes()
    };
    let text = frame(b as usize - frame(0).len());
    assert_eq!(text.len() as u64, b);
    let dir = project(&[("context/k.json", &text)]);
    let held = listing(&dir);
    let found = rungs(&dir).await;
    let shape = shape_json(&text, Limits::JSON).unwrap();
    assert!(
        admission::json_document(b, &shape, false).unwrap().0 < admission::json_pass(b).unwrap()
    );
    assert_eq!(
        rungs_of(&found, "context/k.json", held),
        [block(b), block(b) + admission::json_pass(b).unwrap()],
        "the pass is the peak: a long text is a few nodes"
    );
}

#[tokio::test]
async fn a_yaml_document_is_admitted_beside_its_bytes_from_its_expansion_before_it_is_decoded() {
    use crate::import::document::{Limits, expand_yaml};
    // A task whose extra member is a long block sequence: nodes, not text, and no flow
    // collection for the scanner to hold.
    let yaml = format!(
        "id: t1\ntitle: t\ndescription: d\nstatus: todo\npriority: 1\n\
         created_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\n\
         attempts: 0\nmax_attempts: 3\nextra:\n{}",
        "- 0\n".repeat(2_000)
    );
    let b = yaml.len() as u64;
    let dir = project(&[("tasks/t1.yml", yaml.as_bytes())]);
    let held = listing(&dir);
    let found = rungs(&dir).await;
    let expanded = expand_yaml(yaml.as_bytes(), Limits::YAML).unwrap();
    let (working, view) = admission::yaml_document(b, &expanded).unwrap();
    let rungs = rungs_of(&found, "tasks/t1.yml", held);
    assert_eq!(
        rungs[..3],
        [
            block(b),
            block(b)
                + admission::yaml_pass(b, crate::import::document::flow_span(yaml.as_bytes()), 0)
                    .unwrap(),
            block(b) + working
        ]
    );
    assert!(
        working
            > admission::yaml_pass(b, crate::import::document::flow_span(yaml.as_bytes()), 0)
                .unwrap(),
        "{working}"
    );
    assert!(view < working, "only the comparison view stays");
    // After the read the task is entered in the identity catalogue: its first entry's
    // lists, 4 slots of a `(String, TaskStatus)` and 4 nodes of 56 bytes, and its id.
    let slot = size_of::<(String, orch_domain::TaskStatus)>() as u64;
    assert_eq!(rungs[3], rungs[2] + 4 * slot + 4 * 56 + "t1".len() as u64);
    assert_eq!(rungs.len(), 4);
    assert_eq!(found.last().unwrap().1, least(&dir).await);
}

/// A document that is matched with its index entry keeps its comparison view for the match,
/// beside the index it is matched with and the maps the match builds; not its working set.
#[tokio::test]
async fn a_document_is_matched_with_its_index_entry_beside_its_comparison_view() {
    use crate::import::document::{Limits, expand_yaml};
    const N: usize = 3_000;
    let extra = vec!["0"; N].join(",");
    let task = format!(
        "id: t1\ntitle: t\ndescription: d\nstatus: todo\npriority: 1\n\
         created_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\n\
         attempts: 0\nmax_attempts: 3\nextra:\n{}",
        "- 0\n".repeat(N)
    );
    let entry = format!(
        r#"{{"id":"t1","title":"t","description":"d","status":"todo","priority":1,"created_at":"2025-01-01T00:00:00.000Z","updated_at":"2025-01-01T00:00:00.000Z","attempts":0,"max_attempts":3,"extra":[{extra}]}}"#
    );
    let index = format!("[{entry}]");
    let dir = project(&[
        ("tasks/t1.yml", task.as_bytes()),
        ("tasks/_index.json", index.as_bytes()),
    ]);
    let found = rungs(&dir).await;
    let expanded = expand_yaml(task.as_bytes(), Limits::YAML).unwrap();
    let (working, view) = admission::yaml_document(task.len() as u64, &expanded).unwrap();
    // The document's text is the view: its JSON, which the entry is compared with.
    let compare = admission::comparison(expanded.nodes, view - 32, entry.len() as u64).unwrap();
    let slot = size_of::<(String, orch_domain::TaskStatus)>() as u64;
    let catalogue = 4 * slot + 4 * 56 + "t1".len() as u64;
    let task_rungs: Vec<u64> = found
        .iter()
        .filter(|(p, _)| p == "tasks/t1.yml")
        .map(|(_, need)| *need)
        .collect();
    // The structural pass is the first rung the document makes above the index it is held
    // beside, then the read of the document, which is the peak; after it only the catalogue
    // entry is added. The match is admitted beside the view, which is far less than the
    // working set the read held, so it makes no rung of its own.
    assert_eq!(task_rungs.len(), 3, "{found:?}");
    // The match is admitted against the index's path: nothing after the read is above it.
    assert_eq!(
        found.last().unwrap(),
        &("tasks/t1.yml".to_owned(), task_rungs[2])
    );
    assert_eq!(task_rungs[2], task_rungs[1] + catalogue);
    let pass = admission::yaml_pass(task.len() as u64, 0, 0).unwrap();
    let held = task_rungs[1] - block(task.len() as u64) - working;
    assert_eq!(task_rungs[0], held + block(task.len() as u64) + pass);
    // What is held at the read is the listing and the index's entries and map, which stay
    // until the store has been matched.
    let shape = crate::import::document::shape_json(index.as_bytes(), Limits::JSON).unwrap();
    let (_, retained) = admission::index(index.len() as u64, &shape).unwrap();
    assert_eq!(held, listing(&dir) + retained);
    assert!(held + view + catalogue + compare < task_rungs[2]);
    assert!(held + working + catalogue + compare > task_rungs[2]);
    assert_eq!(found.last().unwrap().1, least(&dir).await);
}

#[tokio::test]
async fn a_run_is_admitted_for_the_text_it_is_rebuilt_from_and_a_refusal_keeps_nothing() {
    use crate::import::document::{Limits, shape_json};
    let run = serde_json::to_vec(&orch_core::test_support::make_run()).unwrap();
    let b = run.len() as u64;
    let dir = project(&[("runs/run_1.json", &run)]);
    let held = listing(&dir);
    let found = rungs(&dir).await;
    let shape = shape_json(&run, Limits::JSON).unwrap();
    let (working, _) = admission::json_document(b, &shape, true).unwrap();
    let (plain, _) = admission::json_document(b, &shape, false).unwrap();
    assert!(
        working > plain,
        "a run is copied once more than other documents"
    );
    let rungs = rungs_of(&found, "runs/run_1.json", held);
    assert_eq!(rungs[0], block(b));
    assert!(
        rungs.contains(&(block(b) + working.max(admission::json_pass(b).unwrap()))),
        "{rungs:?}"
    );
    // Refused at one byte less, the check holds nothing: `dry` verifies the ledger.
    let need = held + block(b) + working;
    let report = dry(&dir, need - 1).await;
    assert_eq!(report.memory_refusal().unwrap().path, "runs/run_1.json");
}

// ---- _index.json

#[tokio::test]
async fn an_index_is_admitted_beside_its_bytes_from_its_entries_before_any_is_built() {
    let ids: Vec<String> = (0..40).map(|i| format!("t{i:03}")).collect();
    let index = format!(
        "[{}]",
        ids.iter()
            .map(|id| format!(r#"{{"id":"{id}"}}"#))
            .collect::<Vec<_>>()
            .join(",")
    );
    let b = index.len() as u64;
    let files: Vec<(String, String)> = ids
        .iter()
        .map(|id| {
            (
                format!("tasks/{id}.yml"),
                format!(
                    "id: {id}\ntitle: t\ndescription: d\nstatus: todo\npriority: 1\n\
             created_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\n\
             attempts: 0\nmax_attempts: 3\n"
                ),
            )
        })
        .collect();
    let mut all: Vec<(&str, &[u8])> = files
        .iter()
        .map(|(n, c)| (n.as_str(), c.as_bytes()))
        .collect();
    all.push(("tasks/_index.json", index.as_bytes()));
    let dir = project(&all);
    let found = rungs(&dir).await;
    let shape = crate::import::document::shape_json(
        index.as_bytes(),
        crate::import::document::Limits::JSON,
    )
    .unwrap();
    // The listing of `tasks` grows with every entry file: the index is read after it.
    let held = found
        .iter()
        .filter(|(p, _)| p.is_empty())
        .map(|(_, n)| *n)
        .max()
        .unwrap();
    let (working, retained) = admission::index(b, &shape).unwrap();
    assert_eq!(
        rungs_of(&found, "tasks/_index.json", held),
        [
            block(b),
            block(b) + admission::json_pass(b).unwrap(),
            block(b) + working
        ]
    );
    assert!(
        retained <= working && retained > b,
        "the entries and the map stay, beside the bytes"
    );
    // The entry files are matched afterwards, with the entries and the map still held, so
    // the whole check needs more than the index alone.
    assert!(
        found.last().unwrap().1 > held + block(b) + working,
        "{found:?}"
    );
    assert_eq!(found.last().unwrap().1, least(&dir).await);
}

#[tokio::test]
async fn an_index_that_is_not_json_or_not_an_array_costs_its_bytes_and_its_pass_only() {
    for (text, name) in [
        (&b"not json"[..], "unreadable"),
        (&b"{\"id\":\"a\"}"[..], "an object"),
    ] {
        let dir = project(&[("tasks/_index.json", text)]);
        let held = listing(&dir);
        let found = rungs(&dir).await;
        let b = text.len() as u64;
        let own: Vec<_> = found
            .iter()
            .filter(|(p, _)| p == "tasks/_index.json")
            .collect();
        assert_eq!(own[0].1, held + block(b), "{name}");
        assert!(
            found.last().unwrap().1 <= held + block(b) + admission::json_pass(b).unwrap(),
            "{name}: {found:?}"
        );
    }
}

// ---- identity catalogues

/// The bytes the two lists of a catalogue of `n` entries own, from first principles: an
/// entry list of the power-of-two capacity (at least 4) the pushes reach, and a node list
/// of the capacity for the root and two nodes for each entry. An empty catalogue owns none.
fn catalogue_lists(n: u64, slot: u64) -> u64 {
    let capacity = |n: u64| {
        if n == 0 {
            0
        } else {
            n.next_power_of_two().max(4)
        }
    };
    if n == 0 {
        0
    } else {
        capacity(n) * slot + capacity(2 * n + 1) * 56
    }
}

#[test]
fn an_identity_catalogue_is_admitted_entry_by_entry_and_the_old_lists_are_the_overlap() {
    const SLOT: usize = 40;
    let b = budget(AMPLE);
    let mut identity = admission::Identity::new(&b, SLOT);
    assert_eq!(identity.bytes(), 0, "an empty catalogue owns nothing");
    let mut keys = 0;
    for n in 1..=70u64 {
        let key = 10 + n % 7;
        let before = catalogue_lists(n - 1, SLOT as u64);
        let after = catalogue_lists(n, SLOT as u64);
        let free = b.remaining().unwrap();
        let overlap = identity.admit(key, 0).unwrap();
        keys += key;
        assert_eq!(
            identity.bytes(),
            after + keys,
            "{n}: what the catalogue owns"
        );
        // A list that grew held the old one beside the new one until the insert returned.
        let moved = if after > before && n > 1 { before } else { 0 };
        assert_eq!(overlap.bytes(), moved, "{n}");
        assert_eq!(
            free - b.remaining().unwrap(),
            (after - before) + key + moved,
            "{n}: the growth, the key and the overlap are all on the ledger"
        );
        drop(overlap);
    }
    // Released with the catalogue.
    drop(identity);
    assert_eq!(b.remaining().unwrap(), AMPLE);
}

#[test]
fn an_identity_entry_that_does_not_fit_is_refused_before_it_is_inserted_and_changes_nothing() {
    const SLOT: usize = 40;
    // The fifth entry doubles both lists: it needs the new capacity beside the old.
    let need = |n: u64| catalogue_lists(n, SLOT as u64) + 12 * n;
    let fits = need(4) + (need(5) - need(4)) + catalogue_lists(4, SLOT as u64);
    let b = budget(fits);
    let mut identity = admission::Identity::new(&b, SLOT);
    for _ in 0..4 {
        drop(identity.admit(12, 0).unwrap());
    }
    let held = identity.bytes();
    assert_eq!(held, need(4));
    let free = b.remaining().unwrap();
    // One byte less than the growth and the overlap: refused, nothing taken.
    let pad = leave(
        &b,
        (need(5) - need(4)) + catalogue_lists(4, SLOT as u64) - 1,
    );
    let failure = identity
        .admit(12, 0)
        .expect_err("one byte short is refused");
    assert_eq!(failure.mechanism, Mechanism::Orch);
    assert_eq!(identity.bytes(), held, "the held charge is as it was");
    drop(pad);
    assert_eq!(b.remaining().unwrap(), free, "nothing leaked");
    // With exactly that much room the same entry is admitted.
    assert!(identity.admit(12, 0).is_ok());
}

// ---- the tree charge against a decoded tree

/// What a decoded `Value` visibly owns: the capacity of every array's vector, an entry of
/// the size of an object's member for each of its members, and the capacity of every text
/// (member names included). The hash tables of objects and the allocator's headers are not
/// visible from outside, so this is less than what the tree holds.
fn visible(value: &serde_json::Value) -> u64 {
    use serde_json::Value;
    match value {
        Value::String(text) => text.capacity() as u64,
        Value::Array(items) => {
            items.capacity() as u64 * size_of::<Value>() as u64
                + items.iter().map(visible).sum::<u64>()
        }
        Value::Object(members) => members
            .iter()
            .map(|(name, member)| {
                size_of::<(usize, String, Value)>() as u64
                    + name.capacity() as u64
                    + visible(member)
            })
            .sum(),
        _ => 0,
    }
}

#[test]
fn the_tree_charge_covers_what_a_decoded_value_owns() {
    use crate::import::document::{Limits, shape_json};
    let object = |m: usize| {
        format!(
            "{{{}}}",
            (0..m)
                .map(|i| format!(r#""k{i}":{i}"#))
                .collect::<Vec<_>>()
                .join(",")
        )
    };
    let array = |n: usize| format!("[{}]", vec!["0"; n].join(","));
    let mut documents = vec![
        "0".to_owned(),
        r#""text of some length""#.to_owned(),
        "[]".to_owned(),
        "{}".to_owned(),
        format!(
            "[{}]",
            vec![r#""abcdefghijklmnopqrstuvwxyz""#; 300].join(",")
        ),
        format!("[{}]", vec!["{\"\":0}"; 500].join(",")),
        format!("[{}]", vec!["[0]"; 500].join(",")),
        format!(
            "[{}]",
            (0..50).map(|_| array(7)).collect::<Vec<_>>().join(",")
        ),
        format!(
            "[{}]",
            (0..20).map(|_| object(9)).collect::<Vec<_>>().join(",")
        ),
        format!("{}0{}", "[".repeat(60), "]".repeat(60)),
        format!("{}0{}", "{\"a\":".repeat(40), "}".repeat(40)),
    ];
    for n in [1, 3, 4, 5, 8, 9, 100, 1_000, 20_000] {
        documents.push(array(n));
        documents.push(object(n));
    }
    for text in &documents {
        let shape = shape_json(text.as_bytes(), Limits::JSON).unwrap();
        let tree: serde_json::Value = serde_json::from_str(text).unwrap();
        let charge = admission::json_tree(&shape).unwrap();
        let owned = visible(&tree) + size_of::<serde_json::Value>() as u64;
        assert!(
            charge >= owned,
            "{charge} < {owned} for {}",
            &text[..text.len().min(60)]
        );
        // Not an absurd overcharge: an object's hash table is not visible from outside, and
        // is the most of a small one.
        assert!(
            charge <= 5 * owned + 4_096,
            "{charge} > 5 x {owned} for {}",
            &text[..text.len().min(60)]
        );
    }
}

// ---- a genuine large input against its selected limit

/// A `state.json` of exactly `size` bytes of a million nodes: the densest document the
/// 4 MiB of source holds that decodes (an unknown member of zeros).
fn million_nodes(size: usize) -> Vec<u8> {
    let mut text =
        String::from(r#"{"version":1,"running":{},"claimed":[],"retry_queue":[],"extra":["#);
    text.push_str(&vec!["0"; 998_000].join(","));
    text.push_str("]}");
    assert!(text.len() <= size);
    text.extend(std::iter::repeat_n(' ', size - text.len()));
    text.into_bytes()
}

#[tokio::test]
async fn a_four_mebibyte_state_of_a_million_nodes_is_refused_below_its_need_and_imports_at_the_default()
 {
    const SIZE: usize = 4 * 1024 * 1024;
    const DEFAULT: u64 = 1 << 30;
    let dir = project(&[("state.json", &million_nodes(SIZE))]);
    // At the default limit the real input is admitted whole, and everything is released.
    let report = dry(&dir, DEFAULT).await;
    assert!(!report.refused(), "{:?}", report.refusals);
    // Its need is far above what a limit of 64 MiB holds, and the refusal is the ledger's
    // existing one, naming the limit that was selected and a need beyond it, before the
    // million-node tree was built.
    let limit = 64 * 1024 * 1024;
    let report = dry(&dir, limit).await;
    let (path, need) = refusal(&report, limit);
    assert_eq!(path, "state.json");
    assert!(need > limit && need < DEFAULT, "{need}");
    // Every owner on the way has its own exact need (`rungs` checks each, one byte less
    // against it and the need itself past it), and the last is the whole: admitted at it,
    // refused one byte below it.
    let found = rungs(&dir).await;
    let (_, whole) = found.last().unwrap().clone();
    assert!(found.iter().any(|(_, need)| *need > limit), "{found:?}");
    assert!(!dry(&dir, whole).await.refused());
    assert_eq!(refusal(&dry(&dir, whole - 1).await, whole - 1).1, whole);
    // The whole is the Literal's tree (1,000,000 nodes of 72 bytes in the 2,097,152 slots the
    // array grows to, and the block it moved from) with the typed state beside the bytes:
    // not 192 bytes for every byte of source, which is 800 MiB.
    assert!(whole > limit && whole < 160 * 1024 * 1024, "{whole}");
}

// ---- the vectors and sets a plan is built from

#[test]
fn a_charged_vec_holds_the_old_block_beside_the_new_one_and_the_text_before_the_item() {
    const SLOT: u64 = size_of::<[u8; 16]>() as u64;
    let text = 3u64;
    // Four items fill the first block of four slots; the fifth moves to eight, with the
    // four-slot block still held beside it until the move is done.
    let first = 4 * SLOT + 4 * text;
    // (The new item's text is charged once the old block has gone.)
    let growth_peak = first + 8 * SLOT;
    let b = budget(growth_peak);
    let mut items = admission::ChargedVec::<[u8; 16]>::new(&b).unwrap();
    for _ in 0..4 {
        items.admit(text).unwrap();
        items.store([0; 16]);
    }
    assert_eq!(b.remaining().unwrap(), growth_peak - first);
    // One byte short of the peak: refused, and the held charge is exactly as it was.
    let pad = leave(&b, 8 * SLOT - 1);
    let failure = items.admit(text).expect_err("one byte short");
    assert_eq!(failure.mechanism, Mechanism::Orch);
    assert_eq!(b.remaining().unwrap(), 8 * SLOT - 1, "nothing leaked");
    drop(pad);
    // At the peak it is admitted, and what stays is the new capacity and all five texts.
    items.admit(text).unwrap();
    items.store([0; 16]);
    assert_eq!(
        b.remaining().unwrap(),
        growth_peak - (8 * SLOT + 5 * text),
        "the old block's charge is gone, the texts stay"
    );
    // An item's text is on the ledger before the item exists: with no room for it, it is
    // refused though a slot is free.
    let held = b.remaining().unwrap();
    let pad = leave(&b, text - 1);
    assert!(items.admit(text).is_err());
    drop(pad);
    assert_eq!(b.remaining().unwrap(), held);
    let (kept, charge) = items.finish();
    assert_eq!(kept.len(), 5);
    assert_eq!(
        charge.bytes(),
        8 * SLOT + 5 * text,
        "the capacity, not the length"
    );
    drop(charge);
    assert_eq!(b.remaining().unwrap(), growth_peak);
}

#[test]
fn an_id_set_is_three_times_what_a_catalogue_of_its_size_needs_and_nothing_when_empty() {
    use crate::import::memory::AdmittedCatalogue;
    assert_eq!(admission::id_set(0, 0), Some(0));
    for (count, keys) in [(1u64, 5u64), (7, 70), (1_000, 36_000)] {
        let one = AdmittedCatalogue::<String, usize>::working_bytes(count, keys, 0).unwrap();
        assert_eq!(admission::id_set(count, keys), Some(3 * one), "{count}");
    }
    assert_eq!(admission::id_set(u64::MAX, 0), None);
}

// ---- E71 conditions S1 and S2: the typed `started_at`, and the anchors of the structural pass

/// `from_raw` keeps the former daemon's `started_at` as an owned copy, whatever the
/// importer does with it: its block is part of the typed state, and only a non-empty string
/// has one. The field is a member of no collection, so the clone is not changed by it.
#[test]
fn a_started_at_text_is_charged_to_the_typed_state_as_one_block() {
    const N: usize = 50_000;
    let base = admission::state_need(&serde_json::json!({ "version": 1 })).unwrap();
    assert_eq!(
        base.typed,
        size_of::<orch_domain::OrchestratorState>() as u64
    );
    let text = "x".repeat(N);
    let kept = admission::state_need(&serde_json::json!({ "started_at": text })).unwrap();
    assert_eq!(kept.typed, base.typed + block(N as u64));
    assert_eq!((kept.clone, kept.entries), (base.clone, base.entries));
    // A string of a byte is a block of the allocator's smallest, an empty one has none, and a
    // value that is not a string is not kept at all.
    let one = admission::state_need(&serde_json::json!({ "started_at": "x" })).unwrap();
    assert_eq!(one.typed, base.typed + 32);
    for other in [
        serde_json::json!({ "started_at": "" }),
        serde_json::json!({ "started_at": 7 }),
        serde_json::json!({ "started_at": null }),
        serde_json::json!({ "started_at": [text] }),
    ] {
        assert_eq!(admission::state_need(&other).unwrap().typed, base.typed);
    }
    // `from_raw` makes exactly that block: the text is kept at the capacity of its length.
    let state = orch_domain::OrchestratorState::from_raw(Some(&serde_json::json!({
        "started_at": text
    })));
    assert_eq!(state.started_at.as_ref().map(String::capacity), Some(N));
}

/// A state of a long text under `key`, which is `started_at` for the first and an unknown
/// member of the same length for the other, and a retry queue of `retries` entries.
fn state_with_text(key: &str, text: usize, retries: usize) -> Vec<u8> {
    let queue = (0..retries)
        .map(|i| {
            format!(
                r#"{{"task_id":"t{i}","attempt":1,"due_at":"2026-01-01T00:00:00.000Z","error":"e"}}"#
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    format!(
        r#"{{"version":1,"{key}":"{}","retry_queue":[{queue}]}}"#,
        "x".repeat(text)
    )
    .into_bytes()
}

#[tokio::test]
async fn a_started_at_text_is_admitted_with_the_typed_state_before_it_is_built() {
    const N: usize = 60_000;
    assert_eq!("started_at".len(), "xxxxxxxxxx".len());
    let (field, other) = (
        state_with_text("started_at", N, 20),
        state_with_text("xxxxxxxxxx", N, 20),
    );
    assert_eq!(field.len(), other.len());
    let (field_dir, other_dir) = (
        project(&[("state.json", &field)]),
        project(&[("state.json", &other)]),
    );
    // The two documents have one shape, so every owner before the typed state is admitted
    // at the same need, and the typed state at a block more for the field. The field is part
    // of the typed state's charge, which is the part that stays when the clone is released
    // (`a_started_at_text_is_charged_to_the_typed_state_as_one_block`).
    let (with, without) = (rungs(&field_dir).await, rungs(&other_dir).await);
    assert_eq!(with.len(), without.len(), "{with:?} {without:?}");
    let dear: Vec<_> = with
        .iter()
        .zip(&without)
        .map(|(a, b)| {
            assert_eq!(a.0, b.0);
            a.1 - b.1
        })
        .collect();
    let at = dear.iter().position(|d| *d != 0).expect("a rung is dearer");
    assert!(at >= 2, "the bytes and the Literal come first: {dear:?}");
    assert_eq!(dear[at..], [block(N as u64)], "{dear:?}: the typed state");
    // One byte less than the typed state's need is refused before the state is built, and
    // the need itself is admitted at that owner.
    let need = with[at].1;
    let report = dry(&field_dir, need - 1).await;
    assert_eq!(refusal(&report, need - 1), ("state.json".into(), need));
    assert!(dry(&field_dir, AMPLE).await.refusals.listed.is_empty());
    assert_eq!(with.last().unwrap().1, least(&field_dir).await);
}

/// The anchors the structural pass of a YAML document keeps are admitted from the number
/// of `&` in it: the fold's table, the parser's tree of names and the names.
#[test]
fn the_anchors_of_a_yaml_pass_are_charged_from_the_ampersands_the_document_has() {
    use crate::import::document::ANCHOR_FOLD_ENTRY;
    assert_eq!(ANCHOR_FOLD_ENTRY, 32);
    // No `&`, no anchor.
    assert_eq!(admission::yaml_anchors(100_000, 0), Some(0));
    // 1,000 definitions in 100,000 bytes: a table of 2,048 buckets of an entry and a control
    // byte and a group, one and a half times over while it doubles; an entry of the parser's
    // tree each; the names at twice the document and 32 bytes each.
    let table = 2_048 * 33 + 16;
    let anchors = table + table / 2 + 1_000 * 104 + 2 * 100_000 + 1_000 * 32;
    assert_eq!(admission::yaml_anchors(100_000, 1_000), Some(anchors));
    // A definition is at least two bytes, `&` and a character of a name, whatever else the
    // document holds that is an `&`.
    assert_eq!(
        admission::yaml_anchors(100, 1_000_000),
        admission::yaml_anchors(100, 50)
    );
    // More anchors are never cheaper, and an overflow is no charge but a refusal.
    let mut last = 0;
    for ampersands in [0, 1, 3, 4, 7, 8, 100, 10_000, 500_000] {
        let now = admission::yaml_anchors(1_048_576, ampersands).unwrap();
        assert!(now >= last, "{ampersands}");
        last = now;
    }
    assert_eq!(admission::yaml_anchors(u64::MAX, u64::MAX), None);
}

/// What the scan of a document holds is its tokens, for the bytes from the first flow
/// indicator or the 1,024 of a possible key if that is more, and its anchors. The pass
/// is that beside twice the document and 64 KiB; the guarded reader's count is that and
/// the text it copies.
#[test]
fn the_scan_of_a_yaml_document_is_charged_for_its_flow_bytes_and_its_anchors() {
    use crate::import::document::Expanded;
    // No flow indicator: a possible key is held for a line, or 1,024 bytes.
    assert_eq!(
        admission::yaml_scan(100_000, 0, 0),
        Some(1_024 * SCAN_PER_BYTE)
    );
    assert_eq!(admission::yaml_scan(500, 0, 0), Some(500 * SCAN_PER_BYTE));
    // A flow collection is held to its end, all the bytes from its start.
    assert_eq!(
        admission::yaml_scan(100_000, 60_000, 0),
        Some(60_000 * SCAN_PER_BYTE)
    );
    assert_eq!(
        admission::yaml_scan(100_000, 100_000, 1_000),
        Some(100_000 * SCAN_PER_BYTE + admission::yaml_anchors(100_000, 1_000).unwrap())
    );
    assert_eq!(
        admission::yaml_pass(100_000, 60_000, 1_000),
        Some(2 * 100_000 + 65_536 + admission::yaml_scan(100_000, 60_000, 1_000).unwrap())
    );
    assert_eq!(admission::yaml_pass(u64::MAX / 2, 0, 0), None);
    assert_eq!(admission::yaml_scan(1_000, u64::MAX, 0), None);
    // The count the guarded reader makes holds the text beside it, and is not part of the
    // parse: the decode is admitted at the greater.
    let doc = Expanded {
        nodes: 10,
        bytes: 5,
        anchors: 1_000,
        flow: 100_000,
    };
    assert_eq!(
        admission::yaml_count(100_000, &doc),
        Some(100_000 + admission::yaml_scan(100_000, 100_000, 1_000).unwrap())
    );
    assert_eq!(
        admission::yaml_decode(100_000, &doc),
        Some(400_000 + 4_000 + 5)
    );
}

/// The constants of the scan are those of the parser they were taken from: its token is two
/// spans and the two strings of a tag with a word beside them, the table of the fold is the
/// size of its entry, and the parser is the one `Cargo.lock` pins.
#[test]
fn the_scanner_figures_are_those_of_the_locked_parser() {
    use saphyr_parser::{Marker, Span};
    assert_eq!(size_of::<Marker>(), 24);
    assert_eq!(
        size_of::<Span>() + 2 * size_of::<std::borrow::Cow<str>>() + 8,
        104,
        "a token is a span, a token type of at most two strings and a word"
    );
    assert_eq!(
        size_of::<(std::borrow::Cow<str>, usize)>() as u64 + 72,
        104,
        "the entry of the parser's names, and the tree around it, as the charge says"
    );
    let lock = include_str!("../../../../../Cargo.lock");
    assert!(
        lock.contains("name = \"saphyr-parser\"\nversion = \"0.2.2\""),
        "the scan was measured on saphyr-parser 0.2.2; measure the new parser first"
    );
}

/// The table is sized by the same rule as the map the fold fills: the charge is made for
/// the buckets a `HashMap` of that many entries has, so a change of the capacity rule shows.
#[test]
fn the_anchor_table_has_the_buckets_a_hash_map_of_its_definitions_reaches() {
    use crate::import::document::table_capacity;
    for definitions in [1u64, 3, 4, 7, 8, 14, 15, 100, 1_000, 5_000, 70_000] {
        let mut map = std::collections::HashMap::new();
        for id in 0..definitions as usize {
            map.insert(id + 1, (0u64, 0u64, 0u64));
        }
        let (slots, buckets) = table_capacity(definitions);
        assert_eq!(map.capacity() as u64, slots, "{definitions}");
        assert!(buckets.is_power_of_two());
    }
}

/// A task of `anchors` distinct anchors in a flow sequence.
fn task_with_anchors(anchors: usize) -> String {
    let items = (0..anchors)
        .map(|i| format!("&a{i} 0"))
        .collect::<Vec<_>>()
        .join(",");
    format!(
        "id: t1\ntitle: t\ndescription: d\nstatus: todo\npriority: 1\n\
         created_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\n\
         attempts: 0\nmax_attempts: 3\nextra: [{items}]\n"
    )
}

#[tokio::test]
async fn a_yaml_document_of_many_anchors_is_admitted_for_them_before_it_is_parsed() {
    use crate::import::document::{Limits, expand_yaml, flow_span};
    const N: usize = 8_000;
    let yaml = task_with_anchors(N);
    let b = yaml.len() as u64;
    let ampersands = yaml.bytes().filter(|byte| *byte == b'&').count() as u64;
    assert_eq!(ampersands, N as u64);
    let flow = flow_span(yaml.as_bytes());
    let dir = project(&[("tasks/t1.yml", yaml.as_bytes())]);
    let held = listing(&dir);
    let found = rungs(&dir).await;
    let ladder = rungs_of(&found, "tasks/t1.yml", held);
    let pass = admission::yaml_pass(b, flow, ampersands).unwrap();
    assert_eq!(ladder[..2], [block(b), block(b) + pass]);
    // The anchors are what makes the pass dearer than the same document without them.
    let plain = admission::yaml_pass(b, flow, 0).unwrap();
    assert_eq!(
        pass - plain,
        admission::yaml_anchors(b, ampersands).unwrap(),
        "{pass} {plain}"
    );
    assert!(pass - plain > N as u64 * 104);
    // The document is parsed, with every anchor it defines, once the pass is admitted, and
    // the pass counts them: they are what the guarded reader is admitted for beside it.
    let expanded = expand_yaml(yaml.as_bytes(), Limits::YAML).unwrap();
    assert_eq!(expanded.anchors, N as u64);
    assert_eq!(expanded.flow, flow);
    assert!(expanded.nodes > N as u64);
    // The limit that admitted the pass when it was charged for neither anchors nor tokens
    // refuses it now, at the pass, and says what the pass needs.
    let old = held + block(b) + 2 * b + 65_536;
    let report = dry(&dir, old).await;
    assert_eq!(
        refusal(&report, old),
        ("tasks/t1.yml".into(), held + block(b) + pass)
    );
    // The need itself passes the pass, and the check ends in the least limit.
    assert_eq!(found.last().unwrap().1, least(&dir).await);
    // The control: the same document with the anchors taken off is dearer by none of them.
    let plain_doc = task_with_anchors(N).replace('&', "");
    let dir = project(&[("tasks/t1.yml", plain_doc.as_bytes())]);
    let found = rungs(&dir).await;
    let len = plain_doc.len() as u64;
    assert_eq!(
        rungs_of(&found, "tasks/t1.yml", listing(&dir))[1],
        block(len) + admission::yaml_pass(len, flow_span(plain_doc.as_bytes()), 0).unwrap()
    );
}

/// A document of a flow collection that begins where a key may begin is held by the scanner
/// to its end, so the pass is admitted for all its bytes, not the line of a block document.
#[tokio::test]
async fn a_yaml_document_in_flow_style_is_admitted_for_its_tokens_before_it_is_scanned() {
    use crate::import::document::flow_span;
    // One flow mapping that is the whole document, and the same pairs as block lines.
    let pairs: Vec<String> = (0..3_000).map(|i| format!("k{i}: v")).collect();
    let flow = format!("{{{}}}\n", pairs.join(", "));
    let block_doc = format!("{}\n", pairs.join("\n"));
    // The blank space of the pairs makes no token; the rest of the document is the span.
    let span = flow_span(flow.as_bytes());
    let blank = flow
        .bytes()
        .filter(|byte| *byte == b' ' || *byte == b'\n')
        .count() as u64;
    assert!(
        span < flow.len() as u64 && span > flow.len() as u64 - blank,
        "{span}"
    );
    assert_eq!(flow_span(block_doc.as_bytes()), 0);
    let (flow_dir, block_dir) = (
        project(&[("config.yml", flow.as_bytes())]),
        project(&[("config.yml", block_doc.as_bytes())]),
    );
    let fb = flow.len() as u64;
    let bb = block_doc.len() as u64;
    let (flow_need, block_need) = (rungs(&flow_dir).await, rungs(&block_dir).await);
    let pass = |len: u64, flow: u64| block(len) + admission::yaml_pass(len, flow, 0).unwrap();
    let held = listing(&flow_dir);
    assert!(
        flow_need.contains(&("config.yml".into(), held + pass(fb, span))),
        "{flow_need:?}"
    );
    let held = listing(&block_dir);
    assert!(
        block_need.contains(&("config.yml".into(), held + pass(bb, 0))),
        "{block_need:?}"
    );
    // The flow document is admitted for 700 bytes a byte of its tokens, the block document for
    // a thousand bytes of possible key and no more.
    assert!(
        admission::yaml_pass(fb, span, 0).unwrap() > 700 * span,
        "{}",
        fb
    );
    assert!(admission::yaml_pass(bb, 0, 0).unwrap() < 2 * bb + 65_536 + 1_024 * 800);
    // One byte under the pass is refused before the document is scanned, at the pass.
    let limit = listing(&flow_dir) + pass(fb, span) - 1;
    assert_eq!(
        refusal(&dry(&flow_dir, limit).await, limit),
        ("config.yml".into(), limit + 1)
    );
    for dir in [&flow_dir, &block_dir] {
        let need = least(dir).await;
        assert!(!dry(dir, need).await.refused());
        assert!(dry(dir, need - 1).await.refused());
    }
}

#[tokio::test]
async fn the_anchors_of_a_config_are_admitted_before_it_is_parsed_and_released_with_the_pass() {
    use crate::import::document::flow_span;
    const N: usize = 6_000;
    let items = (0..N)
        .map(|i| format!("&c{i} 0"))
        .collect::<Vec<_>>()
        .join(",");
    let config = format!("note: [{items}]\n");
    let b = config.len() as u64;
    let dir = project(&[("config.yml", config.as_bytes())]);
    let held = listing(&dir);
    let found = rungs(&dir).await;
    let pass = block(b) + admission::yaml_pass(b, flow_span(config.as_bytes()), N as u64).unwrap();
    assert!(
        found.contains(&("config.yml".into(), held + pass)),
        "{found:?}"
    );
    // The limit that admitted the pass before the anchors and tokens were charged refuses it
    // now.
    let old = held + block(b) + 2 * b + 65_536;
    assert_eq!(
        refusal(&dry(&dir, old).await, old),
        ("config.yml".into(), held + pass)
    );
    // Everything after the pass is admitted beside the bytes alone, and none of it is as dear
    // as the pass: it is the last rung, and the least limit of the whole check.
    assert_eq!(found.last(), Some(&("config.yml".into(), held + pass)));
    assert_eq!(held + pass, least(&dir).await);
    assert!(!dry(&dir, AMPLE).await.refused());
}

/// The read of a YAML document holds the greater of its two steps: the count the guarded
/// reader makes first (the text and the scan of flow tokens and anchors), or the parse and
/// the copies made from it. A document of few nodes in flow collections is the first; one of
/// many nodes in block style, the second.
#[test]
fn a_yaml_document_is_read_for_the_greater_of_its_count_and_its_parse() {
    use crate::import::document::Expanded;
    let flow = Expanded {
        nodes: 10,
        bytes: 5,
        anchors: 0,
        flow: 100_000,
    };
    let (working, view) = admission::yaml_document(100_000, &flow).unwrap();
    let count = admission::yaml_count(100_000, &flow).unwrap();
    let parse = admission::yaml_decode(100_000, &flow).unwrap()
        + 2 * admission::json_of_yaml(&flow).unwrap()
        + 3 * view;
    assert!(count > parse, "{count} {parse}");
    assert_eq!(working, count + view);
    let nodes = Expanded {
        nodes: 190_000,
        bytes: 190_000,
        anchors: 0,
        flow: 0,
    };
    let (working, view) = admission::yaml_document(380_000, &nodes).unwrap();
    let count = admission::yaml_count(380_000, &nodes).unwrap();
    assert!(working - view > count, "{working} {count}");
    assert_eq!(
        working,
        admission::yaml_decode(380_000, &nodes).unwrap()
            + 2 * admission::json_of_yaml(&nodes).unwrap()
            + 4 * view
    );
}

/// The config is read for the same two steps, and for the JSON copy beside the parse.
#[test]
fn a_config_is_read_for_its_count_or_its_parse_and_its_json_copy() {
    use crate::import::document::Expanded;
    let flow = Expanded {
        nodes: 10,
        bytes: 5,
        anchors: 0,
        flow: 100_000,
    };
    assert_eq!(
        admission::yaml_config(100_000, &flow),
        admission::yaml_count(100_000, &flow)
    );
    let nodes = Expanded {
        nodes: 190_000,
        bytes: 190_000,
        anchors: 0,
        flow: 0,
    };
    assert_eq!(
        admission::yaml_config(380_000, &nodes),
        Some(
            admission::yaml_decode(380_000, &nodes).unwrap()
                + admission::json_of_yaml(&nodes).unwrap()
        )
    );
    assert_eq!(admission::yaml_config(u64::MAX, &nodes), None);
}

/// A configuration that opens with a flow mapping and is padded with comments is admitted for
/// its tokens, not for every byte of its padding: the limit that admitted it before the pass
/// was charged for the whole span (E71) admits it now at the pass.
#[tokio::test]
async fn a_flow_config_padded_with_comments_is_admitted_for_its_tokens() {
    use crate::import::document::flow_span;
    let mut config = String::from("{scheduling: {max_concurrent_agents: 3}}\n");
    while config.len() < 600_000 {
        config.push_str("# padding padding padding padding padding padding padding\n");
    }
    let b = config.len() as u64;
    let dir = project(&[("config.yml", config.as_bytes())]);
    let held = listing(&dir);
    let span = flow_span(config.as_bytes());
    assert!(span < b / 10, "{span} {b}");
    let pass = admission::yaml_pass(b, span, 0).unwrap();
    // What the span of every byte from the first indicator would have charged.
    let whole = admission::yaml_pass(b, b, 0).unwrap();
    assert!(whole > 30 * pass, "{whole} {pass}");
    let found = rungs(&dir).await;
    assert!(
        found.contains(&("config.yml".into(), held + block(b) + pass)),
        "{found:?}"
    );
    let need = least(&dir).await;
    assert!(need < held + block(b) + whole, "{need}");
    assert!(!dry(&dir, need).await.refused());
    assert!(dry(&dir, need - 1).await.refused());
    // A limit one under the old pass is one that refused the document at the pass before.
    let between = held + block(b) + whole - 1;
    assert!(between >= need);
    assert!(!dry(&dir, between).await.refused());
}

/// The bytes a flow collection can be held for start at the first `[` or `{`, wherever it is,
/// and blank space and comments among them are not tokens.
#[test]
fn the_flow_span_of_a_document_starts_at_its_first_flow_indicator() {
    use crate::import::document::flow_span;
    assert_eq!(flow_span(b""), 0);
    assert_eq!(flow_span(b"a: b\nc: d\n"), 0);
    assert_eq!(flow_span(b"[a]"), 3);
    // A byte that makes no token counts at 16 of 718, rounded up: a unit for the first few.
    assert_eq!(flow_span(b"{a: b}"), 5 + 1);
    assert_eq!(flow_span(b"a: b\nc: [d]\n"), 3 + 1);
    assert_eq!(flow_span(b"a: b\nc: {d}\n- [e]\n"), 7 + 1);
    assert_eq!(flow_span(b"[x] [y]"), 6 + 1);
    // Nothing is unrounded to nothing: a span that is only space is one unit at least.
    assert_eq!(flow_span(b"[ ]"), 2 + 1);
}

/// Blank space makes no token wherever it is; the bytes left out are charged for the text
/// they may be part of, so a document that is all of them is not free.
#[test]
fn the_blank_space_of_a_flow_document_is_not_a_token_but_is_not_free() {
    use crate::import::document::{FLOW_STRING_BYTE, FLOW_TOKEN_BYTE, flow_span};
    let dense = format!("[{}]", ":,".repeat(5_000));
    let spaced = format!("[{}]", ": , ".repeat(5_000));
    let lines = format!("[{}]", ":,\n\t \r\n".repeat(5_000));
    assert_eq!(flow_span(dense.as_bytes()), dense.len() as u64);
    let tokens = dense.len() as u64;
    for text in [&spaced, &lines] {
        let blank = text.len() as u64 - tokens;
        assert_eq!(
            flow_span(text.as_bytes()),
            tokens + (blank * FLOW_STRING_BYTE).div_ceil(FLOW_TOKEN_BYTE),
            "{}",
            &text[..20]
        );
    }
    // A million bytes of space after a short flow mapping are a few tens of thousands of units.
    let padded = format!("{{a: 1}}{}", " ".repeat(1_000_000));
    assert!(flow_span(padded.as_bytes()) < 25_000);
}

/// A comment ends at the end of its line and makes no token, where no quoted scalar can be
/// open. It needs blank space or a line start before its `#`. Between the first quote of the
/// document and its last, a `#` can be text and what follows it on the line can be tokens, so
/// it is counted.
#[test]
fn a_comment_of_a_flow_document_is_not_a_token_outside_its_quotes() {
    use crate::import::document::{FLOW_STRING_BYTE, FLOW_TOKEN_BYTE, flow_span};
    let units =
        |tokens: u64, spare: u64| tokens + (spare * FLOW_STRING_BYTE).div_ceil(FLOW_TOKEN_BYTE);
    // The span of a text the test says the tokens of: the rest is blank space or comment.
    let check = |text: &str, tokens: u64| {
        assert_eq!(
            flow_span(text.as_bytes()),
            units(tokens, text.len() as u64 - tokens),
            "{text:?}"
        );
    };
    let comment = "# padding padding padding padding\n".repeat(2_000);
    // No quote at all: every comment line is left out; the blank space too.
    check(&format!("{{a: 1}}\n{comment}"), "{a:1}".len() as u64);
    // After the last quote the comment is left out and the quoted text before it is not.
    check(&format!("{{a: 'x'}}\n{comment}"), "{a:'x'}".len() as u64);
    // Before the first quote likewise, and a quote in the comment itself is the first.
    check("{a: 1} # a note\n{b: 'x'}\n", "{a:1}{b:'x'}".len() as u64);
    check(
        &format!("{{a: 1}}\n{comment}# it's\n"),
        "{a:1}".len() as u64,
    );
    // Between two quotes a comment is counted whole: it can be text, and tokens can follow it.
    check(
        "['a\n# b', :,:,:,:,\n'c']",
        "['a#b',:,:,:,:,'c']".len() as u64,
    );
    // A `#` that follows no blank space is not a comment: it is part of a word.
    check("[a#b, :]", "[a#b,:]".len() as u64);
    // A comment does not run past a line end of either kind or a NUL (a NUL is not blank).
    for end in ["\n", "\r", "\0"] {
        let nul = u64::from(end == "\0");
        check(
            &format!("[a # note{end}:,:,]"),
            "[a".len() as u64 + nul + ":,:,]".len() as u64,
        );
    }
}

/// The fold counts the anchors it defines, scalars and collections alike, once each however
/// often they are used or named again.
#[test]
fn the_expansion_of_a_yaml_document_counts_its_anchor_definitions() {
    use crate::import::document::{Limits, expand_yaml};
    let count = |text: &str| expand_yaml(text.as_bytes(), Limits::YAML).unwrap().anchors;
    assert_eq!(count("a: b\n"), 0);
    assert_eq!(count("a: &x 1\nb: *x\nc: *x\n"), 1);
    assert_eq!(count("a: &x [1]\nb: &y {c: 1}\nd: &z s\ne: *x\n"), 3);
    assert_eq!(count("- &m [1, &n 2]\n- *m\n"), 2);
}

#[tokio::test]
async fn a_config_of_many_nodes_is_admitted_for_its_parse_and_its_json_copy_before_it_is_decoded() {
    use crate::import::document::{Limits, expand_yaml};
    // 4,000 members of an unknown key: nodes, not text, and no flow collection.
    let config: String = std::iter::once("extra_unknown:\n".to_owned())
        .chain((0..4_000).map(|i| format!("  k{i}: 1\n")))
        .collect();
    let b = config.len() as u64;
    let dir = project(&[("config.yml", config.as_bytes())]);
    let held = listing(&dir);
    let found = rungs(&dir).await;
    let expanded = expand_yaml(config.as_bytes(), Limits::YAML).unwrap();
    let read = admission::yaml_config(b, &expanded).unwrap();
    let pass = admission::yaml_pass(b, 0, 0).unwrap();
    assert!(read > pass, "the parse is the greater: {read} {pass}");
    // The bytes, the pass, then the parse and the JSON copy of the tree beside the bytes.
    let ladder = rungs_of(&found, "config.yml", held);
    assert_eq!(ladder[..3], [block(b), block(b) + pass, block(b) + read]);
    assert_eq!(found.last().unwrap().1, least(&dir).await);
}
