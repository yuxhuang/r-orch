use super::*;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use orch_proto::frame::RequestId;
use serde_json::Value;
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};

/// A JSON string of exactly `len` bytes, as the frame of request `id`.
fn frame(len: usize, id: u64, commit_seq: u64) -> OkFrame3 {
    let mut text = "a".repeat(len - 2);
    text.insert(0, '"');
    text.push('"');
    OkFrame3::applied(
        RequestId(id.try_into().unwrap()),
        RawValue::from_string(text).unwrap(),
        commit_seq,
    )
}

fn reply(len: usize) -> Result<ReadReply, ErrorBody> {
    ReadReply::new(frame(len, 7, 3), || "task tsk_1".into())
}

/// The result length whose frame, without its LF, is exactly the line bound.
fn at_the_bound(id: u64, commit_seq: u64) -> usize {
    let probe = ndjson::encode(&frame(100, id, commit_seq), MAX_FRAME_BYTES).unwrap();
    100 + MAX_FRAME_BYTES - (probe.len() - 1)
}

/// Read the lines back one at a time, checking the framing and the summary.
/// Returns the number of parts and the length of the result.
fn drain(reply: &ReadReply) -> (usize, usize) {
    let mut digest = Sha256::new();
    let (mut parts, mut bytes, mut terminal) = (0, 0, false);
    for line in reply.lines() {
        assert!(!terminal, "nothing follows the terminal frame");
        assert_eq!(line.last(), Some(&b'\n'));
        assert!(line.len() - 1 <= MAX_FRAME_BYTES);
        let value: Value = serde_json::from_slice(&line).unwrap();
        assert_eq!(value["id"], 7);
        if let Some(part) = value.get("part") {
            assert_eq!(part["n"], parts);
            assert_eq!(part["kind"], "result_chunk");
            let chunk = STANDARD.decode(part["data"].as_str().unwrap()).unwrap();
            assert!(!chunk.is_empty() && chunk.len() <= limits::MAX_CHUNK_BYTES);
            digest.update(&chunk);
            bytes += chunk.len();
            parts += 1;
            continue;
        }
        terminal = true;
        assert_eq!(value["commit_seq"], 3);
        if parts == 0 {
            bytes = serde_json::to_vec(&value["ok"]).unwrap().len();
        } else {
            let hex: String = digest
                .clone()
                .finalize()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect();
            assert_eq!(
                value["ok"],
                serde_json::json!({
                    "streamed": true, "encoding": "json_utf8", "bytes": bytes, "sha256": hex
                })
            );
        }
    }
    assert!(terminal, "every reply ends in a terminal frame");
    (parts, bytes)
}

#[test]
fn a_result_is_one_line_up_to_the_frame_bound_and_parts_above_it() {
    let edge = at_the_bound(7, 3);
    for len in [edge - 1, edge] {
        assert_eq!(drain(&reply(len).unwrap()), (0, len));
    }
    let parts = (edge + 1).div_ceil(limits::MAX_CHUNK_BYTES);
    assert_eq!(drain(&reply(edge + 1).unwrap()), (parts, edge + 1));
    // A result that alone is at or over the bound, the envelope aside.
    for len in [MAX_FRAME_BYTES - 1, MAX_FRAME_BYTES, MAX_FRAME_BYTES + 1] {
        assert_eq!(drain(&reply(len).unwrap()).1, len);
    }
}

#[test]
fn the_ids_and_the_commit_ordinal_are_part_of_the_frame() {
    let len = at_the_bound(9, 9);
    let fit = |id, commit_seq| fits(&frame(len, id, commit_seq));
    assert!(fit(9, 9));
    assert!(!fit(10, 9), "one more digit of the request id");
    assert!(!fit(9, 10), "one more digit of commit_seq");
}

#[test]
fn only_a_result_over_the_ceiling_is_refused() {
    for len in [MAX_STREAMED_RESULT_BYTES - 1, MAX_STREAMED_RESULT_BYTES] {
        let (parts, bytes) = drain(&reply(len).unwrap());
        assert_eq!((parts, bytes), (384, len));
    }
    let error = reply(MAX_STREAMED_RESULT_BYTES + 1).unwrap_err();
    assert_eq!(error.code, ErrorCode::General);
    assert_eq!(error.execution, Execution::NotExecuted);
    assert_eq!(error.exit_code, 1);
    assert_eq!(
        error.message.as_str(),
        "task tsk_1: the result is more than the 100663296-byte local transport bound"
    );
}
