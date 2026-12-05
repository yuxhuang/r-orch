//! The shared reader's first attempt ([`guard_prefix`]): it refuses or accepts a document on
//! the parser's own reading, lexing for E50 regions no further than the events it has seen, and
//! leaves everything it cannot judge to the full preparation. Synthetic documents only.

use super::*;
use std::path::Path;

fn aliases(count: usize) -> String {
    format!("a: &a 1\nl: [{}]\n", vec!["*a"; count].join(","))
}

/// The 65-alias prefix of the alias-cap test, then `lines` more lines of `suffix(n)`.
fn with_suffix(count: usize, lines: usize, suffix: impl Fn(usize) -> String) -> String {
    let mut doc = aliases(count);
    for n in 0..lines {
        doc.push_str(&suffix(n));
    }
    doc
}

fn plain_line(n: usize) -> String {
    format!("k{n}: a plain scalar value here\n")
}

/// A column-zero quoted continuation: the shape E50 repairs, so the full preparation would
/// find a region on every one of these lines.
fn region_line(n: usize) -> String {
    format!("k{n}: 'quoted\ncontinued'\n")
}

async fn read(path: &Path, text: &str) -> Result<serde_yaml_ng::Value> {
    parse_yaml_bytes(path, text.as_bytes()).await
}

/// Parser events a reader must request to reach, and refuse at, the 65th alias.
fn events_through_alias_65(prefix: &str) -> usize {
    let mut count = 0;
    let mut seen = 0;
    for item in saphyr_parser::Parser::new_from_str(prefix) {
        count += 1;
        if matches!(item.unwrap().0, saphyr_parser::Event::Alias(_)) {
            seen += 1;
            if seen == 65 {
                return count;
            }
        }
    }
    panic!("fewer than 65 aliases");
}

fn rule_of(err: &Error) -> BudgetRefusal {
    match err {
        Error::Serde { source, .. } => *source.downcast_ref::<BudgetRefusal>().unwrap(),
        other => panic!("not a budget refusal: {other}"),
    }
}

#[test]
fn sixty_four_aliases_read_and_sixty_five_are_refused_before_construction() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    // A runtime of its own that counts the threads it starts: only the constructor runs on one.
    let started = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&started);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .on_thread_start(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        })
        .build()
        .unwrap();
    let dir = std::env::temp_dir().join("orch-core-prefix-tests");
    // The refusals first: they must leave the runtime without a constructor thread.
    for lines in [0, 3_000] {
        let path = dir.join(format!("alias-65-{lines}.yml"));
        let err = runtime
            .block_on(read(&path, &with_suffix(65, lines, plain_line)))
            .unwrap_err();
        let message = err.to_string();
        assert!(
            message.contains("YAML aliases, over the limit of 64"),
            "{message}"
        );
        assert!(message.contains(path.to_str().unwrap()), "{message}");
        assert_eq!(
            rule_of(&err),
            BudgetRefusal {
                rule: "aliases",
                limit: 64,
                observed: 65,
            }
        );
        assert_eq!(
            started.load(Ordering::SeqCst),
            0,
            "{lines}: before construction"
        );
    }
    let path = dir.join("alias-64.yml");
    let value = runtime
        .block_on(read(&path, &with_suffix(64, 3_000, plain_line)))
        .unwrap();
    assert_eq!(value["l"].as_sequence().unwrap().len(), 64);
    assert_eq!(
        started.load(Ordering::SeqCst),
        1,
        "the control reaches the constructor"
    );
}

/// The work the first attempt does before refusing alias 65 does not depend on what follows
/// it: the same characters are lexed and the same events requested whether 0 or 30,000 lines
/// follow, and those are the prefix's own. The full preparation lexes the whole text.
#[tokio::test]
async fn the_work_before_a_refusal_does_not_grow_with_the_suffix() {
    let prefix = aliases(65);
    let want_events = events_through_alias_65(&prefix);
    for (name, suffix) in [
        ("plain", plain_line as fn(usize) -> String),
        ("regions", region_line as fn(usize) -> String),
    ] {
        let mut visits = Vec::new();
        for lines in [0, 1_000, 10_000, 30_000] {
            let text = with_suffix(65, lines, suffix);
            let path = Path::new("suffix.yml");
            prepared::visits(true);
            prepared::pulls(true);
            let err = read(path, &text).await.unwrap_err();
            let (lexed, pulled) = (prepared::visits(true), prepared::pulls(true));
            assert!(
                err.to_string()
                    .contains("YAML aliases, over the limit of 64"),
                "{name} {lines}: {err}"
            );
            assert_eq!(pulled, want_events, "{name} {lines}: events requested");
            assert!(lexed <= prefix.chars().count(), "{name} {lines}: {lexed}");
            visits.push(lexed);
            println!(
                "prefix-work suffix={name} lines={lines} bytes={} lexed={lexed} events={pulled}",
                text.len()
            );

            // The control: what the full preparation lexes for the same text.
            let mut ledger = SeparatorLedger::for_source(text.len());
            prepared::visits(true);
            walk_text(text.len(), &text, &mut ledger).unwrap();
            let full = prepared::visits(true);
            println!(
                "prefix-work-control suffix={name} lines={lines} full_preparation_lexed={full}"
            );
            assert!(full >= text.chars().count(), "{name} {lines}: {full}");
        }
        assert!(
            visits.windows(2).all(|w| w[0] == w[1]),
            "{name}: {visits:?}"
        );
    }
}

/// A refusal after the first region still comes from the full preparation, which owns the
/// region's repair; the first attempt must hand the text over, not guess.
#[tokio::test]
async fn a_region_before_the_refusal_is_left_to_the_full_preparation() {
    let path = Path::new("region.yml");
    let mut scratch = SeparatorLedger::for_source(4096);
    let before = format!("note: 'a\nb'\n{}", aliases(65));
    let after = format!("{}note: 'a\nb'\n", aliases(65));
    for (name, text, settled) in [("before", &before, false), ("after", &after, true)] {
        let first = guard_prefix(path, text, &YamlLimits::SHARED, &mut scratch);
        assert_eq!(
            first.is_err(),
            settled,
            "{name}: a refusal ahead of the region is the first attempt's"
        );
        if !settled {
            assert!(first.unwrap().is_none(), "{name}");
        }
        let err = read(path, text).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("YAML aliases, over the limit of 64"),
            "{name}: {err}"
        );
    }
    // And it reads: a region and then 64 aliases is a value, as 1.0 reads it.
    let text = format!("note: 'a\nb'\n{}", aliases(64));
    assert_eq!(
        read(path, &text).await.unwrap(),
        serde_yaml_ng::from_str::<serde_yaml_ng::Value>(&text).unwrap()
    );
}

// ---------------------------------------------------------------------------------------------
// The first attempt against the full preparation, on documents of every shape that matters.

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

fn scalar(rng: &mut Rng) -> String {
    let body = rng.pick(&[
        "plain",
        "it's",
        "x: y",
        "a\nb",
        "a\n\nb",
        "a\n  b",
        "a\r\nb",
        "a\u{85}b",
        "a\n---\nb",
        "a\n\tb",
        "\u{feff}a\nb",
        "a\\/b\nc",
        "q\\x41\nw",
        "e\u{1}f\ng",
        "a\u{2028}b",
        "a\n\u{2029}\nb",
    ]);
    match rng.below(14) {
        0 | 8 => format!("'{}'", body.replace('\'', "''")),
        1 | 2 | 9 => format!("\"{}\"", body.replace('"', "\\\"")),
        3 => format!("'{}", body),
        4 => format!("&n{} '{}'", rng.below(3), body.replace('\'', "''")),
        5 => "*a".to_owned(),
        6 => format!("[{}]", vec!["*a"; rng.below(70)].join(", ")),
        7 => format!("|\n  {}", body.replace('\n', "\n  ")),
        _ => rng
            .pick(&["1", "true", "~", "word", "&b 2", "!t v"])
            .to_owned(),
    }
}

fn document(rng: &mut Rng) -> String {
    let mut out = String::new();
    if rng.below(8) == 0 {
        out.push('\u{feff}');
    }
    if rng.below(10) == 0 {
        out.push_str(rng.pick(&["---\n", "%TAG !e! tag:x,2000:\n---\n", "# c\n", "...\n"]));
    }
    out.push_str("a: &a 1\n");
    for i in 0..1 + rng.below(6) {
        let nl = rng.pick(&["\n", "\n", "\n", "\r\n", "\u{85}"]);
        match rng.below(7) {
            0 => out.push_str(&format!("k{i}:{nl}  n: {}{nl}", scalar(rng))),
            1 => out.push_str(&format!("k{i}:{nl}  - {}{nl}", scalar(rng))),
            2 => out.push_str(&format!("? k{i}{nl}: {}{nl}", scalar(rng))),
            3 => out.push_str(&format!("k{i}: {{k: {}}}{nl}", scalar(rng))),
            4 => out.push_str(&format!("# note {i}{nl}")),
            _ => out.push_str(&format!("k{i}: {}{nl}", scalar(rng))),
        }
    }
    if rng.below(5) == 0 {
        out.push_str(&format!(
            "tail: [{}]\n",
            vec!["*a"; 60 + rng.below(10)].join(",")
        ));
    }
    out.push_str(rng.pick(&[
        "",
        "",
        "bad: [oops\n",
        "x: *nope\n",
        "dup: &a 2\n",
        "z: 'open\n",
    ]));
    out
}

fn same(a: &Result<serde_yaml_ng::Value>, b: &Result<serde_yaml_ng::Value>) -> bool {
    match (a, b) {
        (Ok(a), Ok(b)) => a == b,
        (Err(a), Err(b)) => a.to_string() == b.to_string(),
        _ => false,
    }
}

/// For every document, the first attempt and the full preparation agree: the value, or the
/// refusal and its message, and for a value the ledger it leaves. The corpus must show the
/// first attempt settling documents both ways and handing others over.
#[tokio::test]
async fn the_first_attempt_agrees_with_the_full_preparation() {
    let path = Path::new("doc.yml");
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let mut corpus: Vec<String> = (0..4_000).map(|_| document(&mut rng)).collect();
    corpus.extend([
        aliases(64),
        aliases(65),
        with_suffix(65, 50, region_line),
        format!("note: 'a\nb'\n{}", aliases(65)),
        format!("{}note: 'a\nb'\n", aliases(65)),
        format!("{}k: 'a\u{2028}b'\n", aliases(64)),
        format!("\u{feff}\u{feff}{}", aliases(3)),
        "k: &a.b 'a\nb'\nnext: 'c\nd'\n".to_owned(),
        "%TAG !e! tag:example.com,2000:\n---\nk: 'a\nb'\n".to_owned(),
        String::new(),
    ]);
    let (mut accepted, mut refused, mut handed) = (0, 0, 0);
    let (mut capped, mut handed_read) = (0, 0);
    for text in &corpus {
        let limits = YamlLimits::SHARED;
        let mut ledger = SeparatorLedger::for_source(text.len());
        let mut was_handed = false;
        match guard_prefix(path, text, &limits, &mut ledger) {
            Ok(Some(_)) => accepted += 1,
            Ok(None) => {
                handed += 1;
                was_handed = true;
            }
            Err(e) if e.to_string().contains("YAML aliases, over the limit") => {
                refused += 1;
                capped += 1;
            }
            Err(_) => refused += 1,
        }
        let (mut first, mut full) = (
            SeparatorLedger::for_source(text.len()),
            SeparatorLedger::for_source(text.len()),
        );
        let a =
            parse_yaml_bytes_scratch_inner(path, text.as_bytes(), &limits, &mut first, true).await;
        let b =
            parse_yaml_bytes_scratch_inner(path, text.as_bytes(), &limits, &mut full, false).await;
        assert!(same(&a, &b), "{text:?}\n first {a:?}\n full  {b:?}");
        if was_handed && a.is_ok() {
            handed_read += 1;
        }
        if a.is_ok() {
            assert_eq!(first.peak(), full.peak(), "{text:?}");
            for term in TERMS {
                assert_eq!(first.peak_of(term), full.peak_of(term), "{text:?} {term:?}");
                assert_eq!(first.live_of(term), full.live_of(term), "{text:?} {term:?}");
            }
        }
    }
    println!(
        "prefix-corpus documents={} accepted={accepted} refused={refused} (alias cap {capped}) \
         handed_over={handed} (read by the full preparation {handed_read})",
        corpus.len()
    );
    assert!(
        accepted > 100 && capped > 50 && refused > capped && handed_read > 50,
        "accepted {accepted} refused {refused} capped {capped} handed over {handed} read {handed_read}"
    );
}

/// A text the first attempt hands over leaves the ledger as it found it, whatever it charged.
const TERMS: [SeparatorTerm; 6] = [
    SeparatorTerm::Source,
    SeparatorTerm::Canonical,
    SeparatorTerm::Parser,
    SeparatorTerm::Frames,
    SeparatorTerm::Scalar,
    SeparatorTerm::Output,
];

/// A text the first attempt hands over is read as if it never ran, whatever the ledger it is
/// given held already: the value or the very refusal, and every term the ledger leaves. A text
/// it settles leaves the same terms too, and a ledger without the spare for the first attempt
/// never runs it.
#[tokio::test]
async fn a_text_handed_over_is_read_as_if_the_first_attempt_never_ran() {
    let texts = [
        "note: 'a\nb'\nnext: 'c\nd'\n".to_owned(),
        format!("note: 'a\n{}'\n", "x\n".repeat(300)),
        "note: 'a\nb'\n".to_owned() + &aliases(65),
        aliases(65) + "note: 'a\nb'\n",
        "k: v\n".to_owned(),
        aliases(65),
        aliases(64),
    ];
    for text in &texts {
        for (extra, held) in [(0, 0), (0, 37), (37, 37), (1_000, 37), (0, 20_000)] {
            let limit = SeparatorLedger::allowance(text.len()) + extra;
            let run = |first: bool| {
                let mut ledger = SeparatorLedger::new(limit);
                ledger.charge(SeparatorTerm::Output, held).unwrap();
                async move {
                    let got = parse_yaml_bytes_scratch_inner(
                        Path::new("d.yml"),
                        text.as_bytes(),
                        &YamlLimits::SHARED,
                        &mut ledger,
                        first,
                    )
                    .await;
                    (got, ledger)
                }
            };
            let ((a, first), (b, full)) = (run(true).await, run(false).await);
            let at = format!("{text:?} limit {limit} holding {held}");
            assert!(same(&a, &b), "{at}: {a:?} / {b:?}");
            // What the full preparation reserved for a region that the refusal came before is
            // the one thing the ledger of a refused text does not give back the same.
            let mut probe = SeparatorLedger::for_source(text.len());
            let early = guard_prefix(Path::new("d.yml"), text, &YamlLimits::SHARED, &mut probe);
            let mut walked = SeparatorLedger::for_source(text.len());
            let regions = walk_text(text.len(), strip_bom(text).unwrap_or(text), &mut walked)
                .unwrap()
                .has_repairs();
            if early.is_err() && regions {
                continue;
            }
            assert_eq!(first.refused_at(), full.refused_at(), "{at}");
            assert_eq!(first.peak(), full.peak(), "{at}");
            for term in TERMS {
                assert_eq!(first.live_of(term), full.live_of(term), "{at} {term:?}");
                assert_eq!(first.peak_of(term), full.peak_of(term), "{at} {term:?}");
            }
        }
    }
}

/// The first attempt does not rely on this, since it also hands over at the first event that
/// starts at or after a region; it is why that second check has never had to fire. The plain
/// parser has no reading of a column-zero continuation in a block value, so it fails on every
/// text E50 repairs.
#[test]
fn the_plain_parser_refuses_every_text_with_a_region() {
    let mut rng = Rng(0x1234_5678_9abc_def1);
    let mut with_regions = 0;
    for _ in 0..20_000 {
        let text = document(&mut rng);
        let Some(body) = strip_bom(&text) else {
            continue;
        };
        let mut ledger = SeparatorLedger::for_source(text.len());
        let Ok(prepared) = walk_text(text.len(), body, &mut ledger) else {
            continue;
        };
        if prepared.has_repairs() {
            with_regions += 1;
            assert!(
                saphyr_parser::Parser::new_from_str(prepared.canonical()).any(|e| e.is_err()),
                "{text:?}"
            );
        }
    }
    assert!(with_regions > 1_000, "{with_regions}");
}

/// The first attempt's own charges are never a refusal: whatever it cannot afford, the full
/// preparation (which makes the real charges) judges.
#[tokio::test]
async fn a_charge_the_first_attempt_cannot_afford_is_handed_over_not_refused() {
    let text = "k: v\n";
    for limit in [0, 4, 8, 64, 4096] {
        let mut ledger = SeparatorLedger::new(limit);
        assert!(
            matches!(
                guard_prefix(Path::new("d.yml"), text, &YamlLimits::SHARED, &mut ledger),
                Ok(None)
            ),
            "{limit}"
        );
    }
}

/// A ledger with less spare than the allowance for its text reads in the full preparation's
/// order, so that a memory refusal that precedes the guard's still does: here the allowance
/// is one byte short of what the full preparation needs, and the alias refusal that the first
/// attempt would reach (a region only follows it) must not be given in its place.
#[tokio::test]
async fn a_ledger_short_of_the_allowance_keeps_the_full_preparations_order() {
    let text = with_suffix(65, 1_000, plain_line) + "note: 'a\nb'\n";
    let path = Path::new("d.yml");
    let mut sized = SeparatorLedger::for_source(text.len());
    let capped = parse_yaml_bytes_scratch_inner(
        path,
        text.as_bytes(),
        &YamlLimits::SHARED,
        &mut sized,
        false,
    )
    .await
    .unwrap_err();
    assert!(capped.to_string().contains("YAML aliases"), "{capped}");
    let mut short = SeparatorLedger::new(sized.peak() - 1);
    let err = parse_yaml_bytes_scratch_inner(
        path,
        text.as_bytes(),
        &YamlLimits::SHARED,
        &mut short,
        true,
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains(LINE_BREAK_MEMORY_RULE), "{err}");
    // The first attempt alone, given that ledger, would have said otherwise.
    let mut alone = SeparatorLedger::new(sized.peak() - 1);
    assert!(guard_prefix(path, &text, &YamlLimits::SHARED, &mut alone).is_err());
}
