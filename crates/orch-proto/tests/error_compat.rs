//! The error codes across the two protocols (spec R50, R51): protocol 2 decodes
//! exactly the twelve codes it always had, protocol 3 the sixteen.
//!
//! Nothing here starts a daemon. `LOCAL_PROTOCOL` is still 2.

use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::RequestId;

fn rid() -> RequestId {
    serde_json::from_str("7").unwrap()
}

fn wire_name(code: ErrorCode) -> String {
    serde_json::to_value(code)
        .unwrap()
        .as_str()
        .unwrap()
        .to_owned()
}

#[test]
fn protocol_2_error_frames_decode_exactly_as_before() {
    use orch_proto::frame::{ErrFrame, ServerFrame};
    for code in ErrorCode::PROTOCOL_2 {
        let body = ErrorBody::new(code, "refused", Execution::NotExecuted);
        let line = serde_json::to_string(&ErrFrame {
            id: rid(),
            err: body.clone(),
        })
        .unwrap();
        let ServerFrame::Err(frame) =
            ServerFrame::decode(line.as_bytes()).unwrap_or_else(|e| panic!("{code:?}: {e}"))
        else {
            panic!("{code:?}")
        };
        assert_eq!(frame.err, body, "{code:?}");
        assert!(serde_json::from_str::<ErrFrame>(&line).is_ok(), "{code:?}");
    }
}

fn err_line(code: ErrorCode) -> String {
    format!(
        r#"{{"id":7,"err":{{"code":"{}","message":"refused","exit_code":{},"execution":"not_executed"}}}}"#,
        wire_name(code),
        code.exit_code()
    )
}

#[test]
fn protocol_2_refuses_an_error_code_only_protocol_3_has() {
    use orch_proto::frame::{ErrFrame, ServerFrame};
    for code in ErrorCode::NEW_IN_PROTOCOL_3 {
        let line = err_line(code);
        assert!(ServerFrame::decode(line.as_bytes()).is_err(), "{code:?}");
        assert!(serde_json::from_str::<ErrFrame>(&line).is_err(), "{code:?}");
    }
    for code in ErrorCode::PROTOCOL_2 {
        let line = err_line(code);
        assert!(ServerFrame::decode(line.as_bytes()).is_ok(), "{code:?}");
    }
}
