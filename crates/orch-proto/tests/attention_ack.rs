use orch_proto::frame::{MAX_DEPTH, MAX_FRAME_BYTES};
use orch_proto::v3::attention::{AttentionAckFrame, AttentionFrame};
use orch_proto::v3::request::{RequestError, RequestFrame3};

#[test]
fn acknowledgement_has_its_own_keyed_envelope() {
    let line = br#"{"id":1,"key":"synthetic-ack-key","req":{"op":"attention.ack","args":{"id":7,"expected_revision":3}}}"#;
    let frame = AttentionAckFrame::decode(line).expect("the typed acknowledgement decodes");
    assert_eq!(frame.id.0.get(), 1);
    assert_eq!(frame.args.id.get(), 7);
    assert_eq!(frame.args.expected_revision.expect("a revision").get(), 3);
    assert_eq!(
        serde_json::to_vec(&frame).expect("the frame serializes"),
        line
    );
    assert!(RequestFrame3::decode(line).is_err());

    let read =
        br#"{"id":1,"key":"synthetic-ack-key","req":{"op":"attention.get","args":{"id":7}}}"#;
    assert_eq!(AttentionFrame::decode_get(read), Err(RequestError::Shape));
    let read = br#"{"id":1,"key":"synthetic-ack-key","req":{"op":"attention.list","args":{}}}"#;
    assert_eq!(AttentionFrame::decode_list(read), Err(RequestError::Shape));
}

#[test]
fn absent_and_null_revision_have_one_typed_body() {
    let absent = br#"{"id":1,"req":{"op":"attention.ack","args":{"id":9223372036854775807}}}"#;
    let null = br#"{"id":1,"key":null,"req":{"op":"attention.ack","args":{"id":9223372036854775807,"expected_revision":null}}}"#;
    let absent = AttentionAckFrame::decode(absent).expect("the maximum id is accepted");
    assert_eq!(AttentionAckFrame::decode(null), Ok(absent));
}

#[test]
fn acknowledgement_refuses_bad_shapes_before_the_handler() {
    for args in [
        r#"{"id":0}"#,
        r#"{"id":9223372036854775808}"#,
        r#"{"id":"7"}"#,
        r#"{"id":7,"fixture_canary":1}"#,
        r#"{"id":7,"id":8}"#,
        r#"{"id":7,"expected_revision":null,"expected_revision":2}"#,
        r#"{"id":7,"expected_revision":0}"#,
        r#"{"id":7,"expected_revision":"3"}"#,
        "[7,null]",
    ] {
        let line = format!(r#"{{"id":1,"req":{{"op":"attention.ack","args":{args}}}}}"#);
        assert_eq!(
            AttentionAckFrame::decode(line.as_bytes()),
            Err(RequestError::Arguments)
        );
    }
    for line in [
        r#"[1,null,{"op":"attention.ack","args":{"id":7}}]"#,
        r#"{"id":1,"req":["attention.ack",{"id":7}]}"#,
        r#"{"id":1,"id":2,"req":{"op":"attention.ack","args":{"id":7}}}"#,
        r#"{"id":1,"key":null,"key":null,"req":{"op":"attention.ack","args":{"id":7}}}"#,
        r#"{"id":1,"key":"short","req":{"op":"attention.ack","args":{"id":7}}}"#,
        r#"{"id":1,"req":{"op":"attention.ack","op":"attention.get","args":{"id":7}}}"#,
        r#"{"id":1,"req":{"op":"attention.ack","args":{"id":7}}}{}"#,
    ] {
        assert_eq!(
            AttentionAckFrame::decode(line.as_bytes()),
            Err(RequestError::Shape)
        );
    }
}

#[test]
fn acknowledgement_obeys_frame_byte_and_nesting_bounds() {
    let mut line = br#"{"id":1,"req":{"op":"attention.ack","args":{"id":7}}}"#.to_vec();
    line.resize(MAX_FRAME_BYTES, b' ');
    assert!(AttentionAckFrame::decode(&line).is_ok());
    line.push(b' ');
    assert_eq!(
        AttentionAckFrame::decode(&line),
        Err(RequestError::TooLarge)
    );

    let nested = format!(
        "{}0{}",
        "[".repeat(MAX_DEPTH + 1),
        "]".repeat(MAX_DEPTH + 1)
    );
    assert_eq!(
        AttentionAckFrame::decode(nested.as_bytes()),
        Err(RequestError::TooDeep)
    );
}
