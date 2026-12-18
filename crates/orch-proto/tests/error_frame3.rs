//! Protocol 3 reads all sixteen error codes (spec R51) in its own error frame,
//! and the frame stays closed.

use orch_proto::error::ErrorCode;

fn wire_name(code: ErrorCode) -> String {
    serde_json::to_value(code)
        .unwrap()
        .as_str()
        .unwrap()
        .to_owned()
}

fn err_line(code: ErrorCode) -> String {
    format!(
        r#"{{"id":7,"err":{{"code":"{}","message":"refused","exit_code":{},"execution":"not_executed"}}}}"#,
        wire_name(code),
        code.exit_code()
    )
}

#[test]
fn protocol_3_reads_all_sixteen_error_codes() {
    use orch_proto::v3::response::ErrFrame3;
    for code in ErrorCode::PROTOCOL_2
        .into_iter()
        .chain(ErrorCode::NEW_IN_PROTOCOL_3)
    {
        let line = err_line(code);
        let frame: ErrFrame3 =
            serde_json::from_str(&line).unwrap_or_else(|e| panic!("{code:?}: {e}"));
        assert_eq!(frame.err.code, code);
        assert_eq!(serde_json::to_string(&frame).unwrap(), line, "{code:?}");
    }
    // Still closed: an unknown member or an unknown code is refused.
    assert!(
        serde_json::from_str::<ErrFrame3>(
            &err_line(ErrorCode::General).replace("\"id\":7", "\"id\":7,\"x\":1")
        )
        .is_err()
    );
    assert!(
        serde_json::from_str::<ErrFrame3>(
            &err_line(ErrorCode::General).replace("\"general\"", "\"nope\"")
        )
        .is_err()
    );
}
