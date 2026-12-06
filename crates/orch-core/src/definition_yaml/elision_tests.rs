use super::*;

#[tokio::test]
async fn column_zero_mapping_values_preserve_legacy_folding() {
    for text in [
        "note: 'a\nb'\n",
        "note: 'a\n\n\nb'\n",
        "note: \"a\n\\/b\nc\"\n",
        "? k\n: &a 'x\ny'\n",
    ] {
        let want: serde_yaml_ng::Value = serde_yaml_ng::from_str(text).unwrap();
        let got = parse_yaml_bytes(Path::new("fixture.yml"), text.as_bytes())
            .await
            .unwrap();
        assert_eq!(got, want, "{text:?}");
        let strict = parse_definition_yaml_bytes(Path::new("fixture.yml"), text.as_bytes())
            .await
            .unwrap();
        assert_eq!(strict, serde_json::to_value(want).unwrap(), "{text:?}");
    }
}

fn prepared(text: &str) -> (Prepared<'_>, SeparatorLedger) {
    let mut ledger = SeparatorLedger::for_source(text.len());
    let value = walk_text(text.len(), text, &mut ledger).unwrap();
    (value, ledger)
}

#[test]
fn excluded_contexts_keep_base_events_and_exact_diagnostics() {
    use saphyr_parser::Parser;
    let mut cases = vec![
        "{a: 'x\ny'}: v".to_owned(),
        "[ {a: 'x\ny'}: v ]".to_owned(),
        "- {a: 'x\ny'}: v".to_owned(),
        "? {a: 'x\ny'}: v".to_owned(),
        "a: 1\n{b: 'x\ny'}\n".to_owned(),
        "k: [ {a: 'x\ny'} ]".to_owned(),
        "? 'first\nabc\nlast'\n: v".to_owned(),
        "k:\n  - 'x\ny'".to_owned(),
        "- 'x\ny'".to_owned(),
        "{\"a\":\"z} q: 'a\nb'\"}".to_owned(),
        "{a: 'x\ny'}".to_owned(),
        "a:\n'x\ny'\n".to_owned(),
        "note: 'x\ny'   : z\n".to_owned(),
        "? k\n: 'x\ny': z\n".to_owned(),
        "note: 'a\n---\nb'".to_owned(),
        "note: \"a\n\\q\"".to_owned(),
        "note: 'a\n\u{1}b'".to_owned(),
        "note: \"a\n\\\u{2028}b\"\n".to_owned(),
        "note: \"a\n\\\u{2029}b\"\n".to_owned(),
        "note: \"a\\\u{2028}b\"\n".to_owned(),
    ];
    // E50.6: these four plain-key flow forms are base admissions.
    // They stay on the identity path, including their event values and spans.
    for quote in ['\'', '"'] {
        for mark in ["", "\u{feff}"] {
            cases.push(format!("k: {{a: {quote}x\n{mark}y{quote}}}"));
        }
    }
    for text in cases {
        let (p, _) = prepared(&text);
        assert!(!p.has_repairs(), "{text:?}");
        let first_error = |items: &mut dyn Iterator<
            Item = std::result::Result<
                (saphyr_parser::Event<'_>, saphyr_parser::Span),
                saphyr_parser::ScanError,
            >,
        >| {
            let mut collected = Vec::new();
            for item in items {
                let failed = item.is_err();
                collected.push(format!("{item:?}"));
                if failed {
                    break;
                }
            }
            collected
        };
        let got = first_error(&mut p.events().map(|e| {
            e.map(|(event, span, changed)| {
                assert!(!changed);
                (event, span)
            })
        }));
        let base = first_error(&mut Parser::new_from_str(p.canonical()));
        assert_eq!(got, base, "{text:?}");
    }
}

#[tokio::test]
async fn elision_keeps_tabs_folding_anchors_properties_and_separators() {
    for text in [
        "a:\n   b: 'x\n    \ty\nz'\n",
        "a:\n   b: 'x\n    \t\nz'\n",
        "note: 'a\n---x\nb'\n",
        "note: 'a\nb' # c\n",
        "note: &a 'x\ny'\nother: *a\n",
        "? k\n: 'x\ny'\n",
        "{a: b}: 'x\ny'\n",
        "note: 'a\r\nb'\r\n",
        "\u{feff}note: 'a\u{85}b'\n",
        "note: \"a\n\\x41\\L\nb\\\nc\"\n",
        "note: 'a\nb\u{2028}c\nd'\n",
        "note: 'a\n b\nc'\nnext: 'd\ne'\n",
    ] {
        let want: serde_yaml_ng::Value = serde_yaml_ng::from_str(text).unwrap();
        let got = parse_yaml_bytes(Path::new("fixture.yml"), text.as_bytes())
            .await
            .unwrap();
        assert_eq!(got, want, "{text:?}");
    }
    for text in [
        "a:\n    b: 'x\n  y\nz'\n",
        "note: 'a\n\tb\nc'\n",
        "a:\n   b: 'x\n \t\nz'\n",
        "note: 'a\nb' x\n",
        "note: &a 'x\ny'\nother: &a z\n",
    ] {
        assert!(
            parse_yaml_bytes(Path::new("fixture.yml"), text.as_bytes())
                .await
                .is_err(),
            "{text:?}"
        );
    }
}

#[test]
fn adapter_spans_and_diagnostics_stay_in_canonical_coordinates() {
    use saphyr_parser::{Event, Parser, ScalarStyle};
    for newline in ["\n", "\r\n", "\u{85}"] {
        // A mark is the column of the first line, so a block mapping on that line would end at
        // column zero (refused as 1.0 refuses it): the mark stands alone on its line here.
        for bom in ["", "\u{feff}\n"] {
            let text =
                format!("{bom}note: 'a{newline}b'{newline}next: 'd{newline}e'   # c{newline}x: [");
            let (p, _) = prepared(&text);
            let err = p.events().find_map(|e| e.err()).unwrap();
            let control = p
                .canonical()
                .replace("\nb'", "\n b'")
                .replace("\ne'", "\n e'");
            let base = Parser::new_from_str(&control)
                .find_map(|e| e.err())
                .unwrap();
            assert_eq!(err.info(), base.info());
            assert_eq!(err.marker().line(), base.marker().line());
            assert_eq!(err.marker().col(), base.marker().col());
            assert_eq!(err.marker().index() + 2, base.marker().index());
        }
    }
    let text = "note: 'a\nb'\nc:\n  - d\ne: f\n";
    let (p, _) = prepared(text);
    let mut last = 0;
    let mut repaired = 0;
    for item in p.events() {
        let (event, span, changed) = item.unwrap();
        assert!(span.start.index() >= last);
        last = span.start.index();
        if changed {
            repaired += 1;
            assert_eq!(span.start.index(), 6);
            assert_eq!(span.end.index(), 11);
            assert!(matches!(
                event,
                Event::Scalar(_, ScalarStyle::SingleQuoted, _, _)
            ));
        }
    }
    assert_eq!(repaired, 1);
}

#[tokio::test]
async fn source_sized_elision_fits_and_one_byte_short_refuses() {
    for text in [
        format!("note: 'a\n{}'\n", "x\n".repeat(10_000)),
        format!("a:\n{}b: 'x\ny\n'\n", " ".repeat(5_000)),
        (0..120).map(|i| format!("k{i}: 'x\ny'\n")).collect(),
    ] {
        let (p, walk) = prepared(&text);
        assert!(p.parser_text().len() <= text.len());
        assert!(walk.peak() <= SeparatorLedger::allowance(text.len()));
        let mut read = SeparatorLedger::for_source(text.len());
        let value = parse_yaml_bytes_scratch(
            Path::new("fixture.yml"),
            text.as_bytes(),
            &YamlLimits::SHARED,
            &mut read,
        )
        .await
        .unwrap();
        let peak = read.peak();
        let mut fit = SeparatorLedger::new(peak);
        assert_eq!(
            parse_yaml_bytes_scratch(
                Path::new("fixture.yml"),
                text.as_bytes(),
                &YamlLimits::SHARED,
                &mut fit
            )
            .await
            .unwrap(),
            value
        );
        let mut short = SeparatorLedger::new(peak - 1);
        let err = parse_yaml_bytes_scratch(
            Path::new("fixture.yml"),
            text.as_bytes(),
            &YamlLimits::SHARED,
            &mut short,
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains(LINE_BREAK_MEMORY_RULE));
        println!(
            "E50-resource n={} view={} walk_peak={} read_peak={} allowance={}",
            text.len(),
            p.parser_text().len(),
            walk.peak(),
            peak,
            SeparatorLedger::allowance(text.len())
        );
    }
}

#[test]
fn nested_indentation_and_many_regions_do_linear_cursor_work() {
    for size in [128, 256, 512, 1024, 5000] {
        let text = format!("a:\n{}b: 'x\n{}'\n", " ".repeat(size), "y\n".repeat(size));
        super::prepared::visits(true);
        let (p, _) = prepared(&text);
        for item in p.events() {
            item.unwrap();
        }
        let visits = super::prepared::visits(false);
        assert!(visits <= 20 * text.len(), "{visits} / {}", text.len());
        println!("E50-linear n={} visits={} size={size}", text.len(), visits);
    }
    let text: String = (0..1000).map(|i| format!("k{i}: 'x\ny'\n")).collect();
    super::prepared::visits(true);
    let (p, _) = prepared(&text);
    for item in p.events() {
        item.unwrap();
    }
    assert!(super::prepared::visits(false) <= 20 * text.len());
}

#[test]
fn e50_6_plain_key_flow_cells_keep_the_exact_parser_view() {
    // Same complete synthetic task prefix and suffix as f2_fixture_parity's BASE.
    const BASE: &str = "id: tsk_a\ntitle: t\ndescription: d\nstatus: todo\npriority: 1\n\
        created_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\n\
        attempts: 0\nmax_attempts: 3\n";
    for quote in ['\'', '"'] {
        for mark in ["", "\u{feff}"] {
            let text = format!("{BASE}note: {{a: {quote}x\n{mark}y{quote}}}\n");
            let (p, _) = prepared(&text);
            assert_eq!(p.parser_text().as_bytes(), text.as_bytes());
            assert!(!p.has_repairs());
            assert!(saphyr_parser::Parser::new_from_str(&text).all(|e| e.is_ok()));
            assert!(p.events().all(|e| e.is_ok()));
        }
    }
}

#[test]
fn e51_preparation_does_not_decode_before_event_policy() {
    for text in [
        "%TAG !e! tag:example.com,2000:\n---\nk: 'a\nb'\n",
        "k: &a.b 'a\nb'\n",
    ] {
        super::prepared::scalar_reads(true);
        let (p, ledger) = prepared(text);
        assert!(p.has_repairs());
        // Preparation may hold a parser view, but decoded scratch starts only once
        // an event has passed policy. walk_text reserves that scratch for the pass.
        assert_eq!(
            ledger.peak_of(SeparatorTerm::Scalar),
            ledger.live_of(SeparatorTerm::Scalar)
        );
        assert_eq!(super::prepared::scalar_reads(true), 0);
    }
}

#[test]
fn e51_events_refuse_names_before_decoding_and_stop_at_the_fault() {
    let text = "k: &a.b 'a\nb'\nnext: 'c\nd'\n";
    let (p, _) = prepared(text);
    super::prepared::scalar_reads(true);
    let mut events = p.checked_events();
    let fault = loop {
        if let Err(e) = events.next().expect("the invalid name must refuse") {
            break e;
        }
    };
    assert!(fault.to_string().contains("anchor"));
    assert_eq!(super::prepared::scalar_reads(false), 0);
    assert!(events.next().is_none());
}

#[tokio::test]
async fn e51_shared_releases_its_output_after_success_and_guard_refusal() {
    for text in ["k: 'a\nb'\n", "k: &a.b 'a\nb'\n"] {
        let mut ledger = SeparatorLedger::for_source(text.len());
        ledger.charge(SeparatorTerm::Output, 37).unwrap();
        let result = parse_yaml_bytes_scratch(
            Path::new("fixture.yml"),
            text.as_bytes(),
            &YamlLimits::SHARED,
            &mut ledger,
        )
        .await;
        assert_eq!(result.is_ok(), !text.contains("&a.b"));
        assert_eq!(ledger.live_of(SeparatorTerm::Output), 37);
    }
}

#[tokio::test]
async fn e51_identity_reader_reserves_dependency_work_before_events() {
    let text = "k: v\n";
    let mut ledger = SeparatorLedger::new(2 * text.len());
    let error = parse_yaml_bytes_scratch(
        Path::new("fixture.yml"),
        text.as_bytes(),
        &YamlLimits::SHARED,
        &mut ledger,
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains(LINE_BREAK_MEMORY_RULE));
    assert_eq!(ledger.refused_at(), Some(SeparatorTerm::Parser));
    assert_eq!(ledger.live_of(SeparatorTerm::Output), 0);
}

#[tokio::test]
async fn e51_strict_preliminary_refusal_releases_the_view_before_returning() {
    let text = "%TAG !e! tag:example.com,2000:\n---\nk: 'a\nb'\n";
    let mut walk = SeparatorLedger::for_source(text.len());
    let mut read = SeparatorLedger::for_source(text.len());
    let error = parse_definition_yaml_bytes_scratch(
        Path::new("fixture.yml"),
        text.as_bytes(),
        &mut walk,
        &mut read,
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("%TAG"));
    assert_eq!(walk.live_of(SeparatorTerm::Output), 0);
    assert_eq!(read.peak(), 0);
}
