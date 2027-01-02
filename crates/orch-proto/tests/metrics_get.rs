use orch_proto::frame::{MAX_DEPTH, MAX_FRAME_BYTES, RequestFrame};
use orch_proto::ops::{CATALOGUE, OpClass};
use orch_proto::v3::db_status::DbStatusFrame;
use orch_proto::v3::key::{KeyRule, key_rule};
use orch_proto::v3::metrics_get::{MetricsGetFrame, MetricsGetResult, OP, TickSeconds};
use orch_proto::v3::request::{RequestError, RequestFrame3};

const FRAME: &str = r#"{"id":7,"req":{"op":"metrics.get","args":{}}}"#;
const SAMPLE: &str = r#"{"last_tick":{"scheduler_tick_seconds":0.025,"scheduler_open_tasks":{"todo":3,"in_progress":2,"retrying":1,"review":4}},"writer_commit_seconds":0.007,"wal_bytes":8192,"wal_file_bytes":12360}"#;
const NONE: &str =
    r#"{"last_tick":null,"writer_commit_seconds":null,"wal_bytes":null,"wal_file_bytes":null}"#;

#[test]
fn metrics_round_trip_is_dormant() {
    let frame = MetricsGetFrame::decode(FRAME.as_bytes()).unwrap();
    assert_eq!(serde_json::to_string(&frame).unwrap(), FRAME);
    assert_eq!(orch_proto::LOCAL_PROTOCOL, 2);
    assert_eq!(orch_proto::v3::class_of(OP), Some(OpClass::Read));
    assert_eq!(key_rule(OP, OpClass::Read), KeyRule::Ignored);
    assert!(!CATALOGUE.iter().any(|(op, _)| *op == OP));
    assert!(serde_json::from_str::<RequestFrame>(FRAME).is_err());
    assert!(RequestFrame3::decode(FRAME.as_bytes()).is_err());
    assert!(DbStatusFrame::decode(FRAME.as_bytes()).is_err());

    let result: MetricsGetResult = serde_json::from_str(SAMPLE).unwrap();
    let tick = result.last_tick.unwrap();
    assert_eq!(
        tick.scheduler_tick_seconds,
        TickSeconds::try_from(0.025).unwrap()
    );
    assert_eq!(tick.scheduler_open_tasks.retrying, 1);
    assert_eq!(
        result.writer_commit_seconds.expect("commit seconds").get(),
        0.007
    );
    assert_eq!(result.wal_bytes, Some(8192));
    assert_eq!(result.wal_file_bytes, Some(12360));
    assert_eq!(serde_json::to_string(&result).unwrap(), SAMPLE);
}

#[test]
fn metrics_frame_is_closed_and_bounded() {
    for line in [
        r#"{"id":7,"id":8,"req":{"op":"metrics.get","args":{}}}"#,
        r#"{"id":7,"req":{"op":"metrics.get","op":"metrics.get","args":{}}}"#,
        r#"{"id":7,"req":{"op":"metrics.get","args":{},"args":{}}}"#,
        r#"{"id":7,"req":{"op":"metrics.get"}}"#,
        r#"{"id":7,"req":{"op":"metrics.get","args":{"project":"test"}}}"#,
        r#"{"id":7,"req":{"op":"metrics.get","args":[]} }"#,
        r#"{"id":7,"req":["metrics.get",{}]}"#,
        r#"[7,{"op":"metrics.get","args":{}}]"#,
        r#"{"id":7,"req":{"op":"metrics.get","args":{}},"key":"test"}"#,
        r#"{"id":-1,"req":{"op":"metrics.get","args":{}}}"#,
    ] {
        assert!(MetricsGetFrame::decode(line.as_bytes()).is_err(), "{line}");
    }
    let mut line = FRAME.as_bytes().to_vec();
    line.resize(MAX_FRAME_BYTES, b' ');
    assert!(MetricsGetFrame::decode(&line).is_ok());
    line.push(b' ');
    assert_eq!(MetricsGetFrame::decode(&line), Err(RequestError::TooLarge));
    assert_eq!(
        MetricsGetFrame::decode(&[b'['; MAX_DEPTH + 1]),
        Err(RequestError::TooDeep),
    );
}

#[test]
fn metrics_null_and_an_empty_tick_are_distinct() {
    let missing: MetricsGetResult = serde_json::from_str(NONE).expect("decode absent samples");
    let empty: MetricsGetResult = serde_json::from_str(
        r#"{"last_tick":{"scheduler_tick_seconds":0.0,"scheduler_open_tasks":{"todo":0,"in_progress":0,"retrying":0,"review":0}},"writer_commit_seconds":0.0,"wal_bytes":0,"wal_file_bytes":0}"#,
    ).unwrap();
    assert_eq!(missing.last_tick, None);
    assert_eq!(empty.last_tick.unwrap().scheduler_tick_seconds.get(), 0.0);
    assert_eq!(
        serde_json::to_string(&missing).expect("encode absent samples"),
        NONE
    );
    assert_eq!(
        (
            missing.writer_commit_seconds,
            missing.wal_bytes,
            missing.wal_file_bytes
        ),
        (None, None, None)
    );
    assert_eq!(
        empty.writer_commit_seconds.expect("commit seconds").get(),
        0.0
    );
    assert_eq!((empty.wal_bytes, empty.wal_file_bytes), (Some(0), Some(0)));
}

#[test]
fn metrics_figures_round_trip_at_the_codec_limits() {
    for (seconds, expected) in [
        ("1.7976931348623157e308", f64::MAX),
        ("2.2250738585072014e-308", f64::MIN_POSITIVE),
    ] {
        let line = format!(
            r#"{{"last_tick":null,"writer_commit_seconds":{seconds},"wal_bytes":{},"wal_file_bytes":{}}}"#,
            u64::MAX,
            u64::MAX,
        );
        let figures: MetricsGetResult =
            serde_json::from_str(&line).expect("the codec admits finite figures at its limits");
        assert_eq!(
            figures.writer_commit_seconds.expect("commit seconds").get(),
            expected,
        );
        assert_eq!(figures.wal_bytes, Some(u64::MAX));
        assert_eq!(figures.wal_file_bytes, Some(u64::MAX));
        let encoded = serde_json::to_string(&figures).expect("encode the valid figures");
        let decoded: MetricsGetResult =
            serde_json::from_str(&encoded).expect("decode the encoded figures");
        assert_eq!(decoded, figures);
    }
}

#[test]
fn metrics_figures_are_required_and_closed() {
    for member in ["writer_commit_seconds", "wal_bytes", "wal_file_bytes"] {
        let present = format!(r#""{member}":null"#);
        for (what, line) in [
            ("absent", NONE.replace(&format!(",{present}"), "")),
            (
                "repeated",
                NONE.replace(&present, &format!("{present},{present}")),
            ),
            (
                "negative",
                NONE.replace(&present, &format!(r#""{member}":-1"#)),
            ),
            (
                "a string",
                NONE.replace(&present, &format!(r#""{member}":"1""#)),
            ),
        ] {
            assert_ne!(line, NONE, "{what} {member}");
            assert!(
                serde_json::from_str::<MetricsGetResult>(&line).is_err(),
                "{what}: {line}"
            );
        }
    }
    for (old, new) in [
        (r#""wal_bytes":null"#, r#""wal_bytes":1.5"#),
        (r#""wal_bytes":null"#, r#""wal_bytes":18446744073709551616"#),
        (r#""wal_file_bytes":null"#, r#""wal_file_bytes":1.5"#),
        (
            r#""wal_file_bytes":null"#,
            r#""wal_file_bytes":18446744073709551616"#,
        ),
        (
            r#""writer_commit_seconds":null"#,
            r#""writer_commit_seconds":-0.0"#,
        ),
        (
            r#""writer_commit_seconds":null"#,
            r#""writer_commit_seconds":1e999"#,
        ),
    ] {
        let line = NONE.replace(old, new);
        assert!(
            serde_json::from_str::<MetricsGetResult>(&line).is_err(),
            "{line}"
        );
    }
}

#[test]
fn metrics_refuses_invalid_or_incomplete_samples() {
    let mut invalid = vec![
        "{}".to_owned(),
        NONE.replace(
            r#""last_tick":null"#,
            r#""last_tick":null,"last_tick":null"#,
        ),
        NONE.replace(r#""last_tick":null"#, r#""last_tick":null,"unknown":7"#),
        NONE.replace(
            r#""last_tick":null"#,
            r#""last_tick":[0.0,{"todo":0,"in_progress":0,"retrying":0,"review":0}]"#,
        ),
        SAMPLE.replace(r#""todo":3"#, r#""todo":3,"todo":3"#),
        SAMPLE.replace(r#""review":4"#, r#""done":4"#),
        SAMPLE.replace(r#""review":4"#, r#""review":4,"done":0"#),
        SAMPLE.replace(r#""review":4"#, r#""review":-1"#),
        SAMPLE.replace(r#""review":4"#, r#""review":18446744073709551616"#),
        SAMPLE.replace(r#""review":4"#, r#""review":1.5"#),
        SAMPLE.replace(
            r#"{"todo":3,"in_progress":2,"retrying":1,"review":4}"#,
            "[3,2,1,4]",
        ),
    ];
    for duration in ["-1.0", "1e999", "null", r#""0.025""#] {
        invalid.push(SAMPLE.replace("0.025", duration));
    }
    for line in invalid {
        assert!(
            serde_json::from_str::<MetricsGetResult>(&line).is_err(),
            "{line}"
        );
    }
    assert!(TickSeconds::try_from(f64::NAN).is_err());
    assert!(TickSeconds::try_from(f64::INFINITY).is_err());
}
