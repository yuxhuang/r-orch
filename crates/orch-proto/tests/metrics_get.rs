use orch_proto::frame::{MAX_DEPTH, MAX_FRAME_BYTES, RequestFrame};
use orch_proto::ops::{CATALOGUE, OpClass};
use orch_proto::v3::db_status::DbStatusFrame;
use orch_proto::v3::key::{KeyRule, key_rule};
use orch_proto::v3::metrics_get::{MetricsGetFrame, MetricsGetResult, OP, TickSeconds};
use orch_proto::v3::request::{RequestError, RequestFrame3};

const FRAME: &str = r#"{"id":7,"req":{"op":"metrics.get","args":{}}}"#;
const SAMPLE: &str = r#"{"last_tick":{"scheduler_tick_seconds":0.025,"scheduler_open_tasks":{"todo":3,"in_progress":2,"retrying":1,"review":4}}}"#;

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
    let missing: MetricsGetResult = serde_json::from_str(r#"{"last_tick":null}"#).unwrap();
    let empty: MetricsGetResult = serde_json::from_str(
        r#"{"last_tick":{"scheduler_tick_seconds":0.0,"scheduler_open_tasks":{"todo":0,"in_progress":0,"retrying":0,"review":0}}}"#,
    ).unwrap();
    assert_eq!(missing.last_tick, None);
    assert_eq!(empty.last_tick.unwrap().scheduler_tick_seconds.get(), 0.0);
    assert_eq!(
        serde_json::to_string(&missing).unwrap(),
        r#"{"last_tick":null}"#
    );
}

#[test]
fn metrics_refuses_invalid_or_incomplete_samples() {
    let mut invalid = vec![
        "{}".to_owned(),
        r#"{"last_tick":null,"last_tick":null}"#.to_owned(),
        r#"{"last_tick":null,"unknown":7}"#.to_owned(),
        r#"{"last_tick":[0.0,{"todo":0,"in_progress":0,"retrying":0,"review":0}]}"#.to_owned(),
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
