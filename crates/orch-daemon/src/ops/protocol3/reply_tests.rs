//! The bounded terminal line of one change (spec R47, R51).

use super::tests::{NOW, cli, list_authority, owner, sqlite};
use super::*;
use orch_core::storage::ContextEntry;
use orch_core::store::Principal;
use orch_core::store::request_keys::MAX_RESULT_BYTES;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

const KEY: &str = "synthetic-request-key-0001";
/// Sits in every synthetic result, so that a reply which carries any of it shows.
const PAYLOAD: char = 'z';

fn assign(id: u64) -> RequestFrame3 {
    RequestFrame3::parse(&format!(
        r#"{{"id":{id},"key":"{KEY}","req":{{"op":"task.assign","args":{{"id":"tsk_1","agent_id":"agt_1"}}}}}}"#
    ))
    .expect("a valid frame")
}

/// A JSON string of `len` bytes, quotes included.
fn result_of(len: usize) -> String {
    format!("\"{}\"", PAYLOAD.to_string().repeat(len - 2))
}

/// The longest result whose `ok` frame for `request` is still one frame.
fn largest_result(request: &RequestFrame3, commit_seq: u64) -> usize {
    let empty = OkFrame3::applied(
        request.id,
        RawValue::from_string("\"\"".into()).unwrap(),
        commit_seq,
    );
    MAX_FRAME_BYTES - serde_json::to_vec(&empty).unwrap().len() + 2
}

fn body(line: &[u8]) -> &[u8] {
    assert!(line.len() <= MAX_FRAME_BYTES + 1, "{} bytes", line.len());
    let (last, body) = line.split_last().expect("a line");
    assert_eq!(*last, b'\n');
    assert!(!body.contains(&b'\n'), "one line");
    body
}

fn ok_frame(line: &[u8]) -> OkFrame3 {
    ndjson::decode(body(line)).expect("an ok frame")
}

fn err_frame(line: &[u8]) -> ErrFrame3 {
    ndjson::decode(body(line)).expect("an error frame")
}

/// The error a proven commit gets when its result does not fit.
fn assert_completed_without_result(line: &[u8], request: &RequestFrame3) {
    let frame = err_frame(line);
    assert_eq!(frame.id, request.id);
    assert_eq!(
        frame.err,
        ErrorBody::new(
            ErrorCode::General,
            "the change was made, but its result is too large for one reply frame",
            Execution::Completed,
        )
    );
    let text = std::str::from_utf8(line).unwrap();
    assert!(!text.contains(KEY) && !text.contains(&PAYLOAD.to_string().repeat(8)));
}

#[test]
fn a_result_that_fills_the_frame_is_sent_and_one_byte_more_is_completed_without_it() {
    let request = assign(19);
    let fits = largest_result(&request, 41);

    // A formatted result is bounded by the same count: its newlines are bytes too.
    let formatted = |len: usize| format!("[\n{}\n]", result_of(len - 4));
    for result in [&result_of as &dyn Fn(usize) -> String, &formatted] {
        let line = change_reply(&request, Ok(Executed::Applied(result(fits))), 41);
        assert_eq!(line.len(), MAX_FRAME_BYTES + 1, "the bound is reached");
        let sent = ok_frame(&line);
        assert_eq!((sent.id, sent.commit_seq), (request.id, 41));
        assert!(!sent.replayed && !sent.result_truncated);
        assert_eq!(sent.ok.get(), result(fits).replace('\n', " "));

        let line = change_reply(&request, Ok(Executed::Applied(result(fits + 1))), 41);
        assert_completed_without_result(&line, &request);
    }
}

#[test]
fn an_ordinary_reply_is_the_frame_it_was_before() {
    let request = assign(7);
    for done in [
        Executed::Applied(r#"{"done":true}"#.into()),
        Executed::Applied("null".into()),
        Executed::Replayed(Some(r#"["first"]"#.into())),
        Executed::Replayed(None),
    ] {
        let before =
            ndjson::encode(&done.clone().into_ok(&request, 3).unwrap(), MAX_FRAME_BYTES).unwrap();
        assert_eq!(change_reply(&request, Ok(done), 3), before);
    }
}

#[test]
fn an_error_keeps_its_own_execution_and_text() {
    let request = assign(23);
    for execution in [
        Execution::NotExecuted,
        Execution::Unknown,
        Execution::Completed,
    ] {
        // The longest error there is, in the characters JSON escapes widest.
        let widest = "\u{1}".repeat(orch_proto::error::MAX_ERROR_MESSAGE_BYTES);
        let error = ErrorBody::new(ErrorCode::General, &widest, execution).with_hint(&widest);
        let frame = err_frame(&change_reply(&request, Err(error.clone()), 3));
        assert_eq!((frame.id, frame.err), (request.id, error));
    }

    for invalid in ["not json", "\"raw\nnewline\""] {
        let line = change_reply(&request, Ok(Executed::Applied(invalid.into())), 3);
        let frame = err_frame(&line);
        assert_eq!(frame.id, request.id);
        assert_eq!(frame.err.execution, Execution::Completed);
        assert_eq!(frame.err.message.as_str(), "stored result is not JSON");
    }
}

#[tokio::test]
async fn a_lost_receipt_stays_unknown_however_large_the_result_is() {
    let (storage, _root) = sqlite(vec![]).await;
    let request = assign(29);
    let outcome = execute_change_with(
        |caller, work| async {
            storage.write(caller, Lane::Entities, work).await.unwrap();
            Err(ErrorBody::new(
                ErrorCode::General,
                "no receipt",
                Execution::Unknown,
            ))
        },
        owner(),
        |_| Ok(()),
        &request,
        NOW,
        move |_| Ok(result_of(MAX_FRAME_BYTES)),
    )
    .await;

    let frame = err_frame(&change_reply(&request, outcome, 3));
    assert_eq!(frame.id, request.id);
    assert_eq!(frame.err.execution, Execution::Unknown);
    assert_eq!(frame.err.message.as_str(), "no receipt");
}

/// Run `task.assign` once under [`KEY`], with a change that stores one context
/// entry and answers `result`.
async fn assign_with_result(
    storage: &SqliteStorage,
    caller: &Caller,
    request: &RequestFrame3,
    runs: &Arc<AtomicUsize>,
    result: String,
) -> Result<Executed, ErrorBody> {
    let cli = cli();
    let runs = Arc::clone(runs);
    dispatch_change(
        storage,
        &list_authority(caller, &cli),
        request,
        NOW,
        move |unit| {
            runs.fetch_add(1, Ordering::SeqCst);
            unit.create(Entity::Context(ContextEntry {
                key: "effect".into(),
                value: "made".into(),
                created_at: iso_from_epoch_ms(NOW),
                updated_at: iso_from_epoch_ms(NOW),
                ttl_ms: None,
                expires_at: None,
            }))?;
            Ok(result)
        },
    )
    .await
}

#[tokio::test]
async fn the_retention_limit_and_the_frame_bound_apply_independently() {
    let worker = Caller {
        principal: Principal::Worker {
            identity: "worker".into(),
        },
        ..owner()
    };
    let resend = assign(2);
    // Over the retention limit and well inside a frame: sent whole, not kept.
    // Over the frame bound: neither sent nor kept.
    for (len, sent_whole) in [(MAX_RESULT_BYTES + 1, true), (MAX_FRAME_BYTES, false)] {
        let (storage, _root) = sqlite(vec![]).await;
        let runs = Arc::new(AtomicUsize::new(0));
        let first = assign(1);

        let done = assign_with_result(&storage, &owner(), &first, &runs, result_of(len)).await;
        let line = change_reply(&first, done, 8);
        if sent_whole {
            let sent = ok_frame(&line);
            assert!(!sent.replayed && !sent.result_truncated);
            assert_eq!(sent.ok.get(), result_of(len));
        } else {
            assert_completed_without_result(&line, &first);
        }
        assert!(
            get_versioned(&storage, owner(), EntityKind::Context, "effect")
                .await
                .unwrap()
                .is_some(),
            "the change is durable"
        );

        let again = assign_with_result(&storage, &owner(), &resend, &runs, result_of(len)).await;
        let replay = ok_frame(&change_reply(&resend, again, 9));
        assert_eq!((replay.id, replay.commit_seq), (resend.id, 9));
        assert!(replay.replayed && replay.result_truncated);
        assert_eq!(replay.ok.get(), "null");

        // The matrix refuses a worker and nothing runs again. This does not show
        // that the refusal comes before the lookup, since a worker's scope would
        // miss the owner's key anyway:
        // `ops_request_keys::a_refused_principal_gets_no_replay` counts that.
        let refused = assign_with_result(&storage, &worker, &resend, &runs, result_of(len)).await;
        let refused = err_frame(&change_reply(&resend, refused, 9)).err;
        assert_eq!(
            (refused.code, refused.execution),
            (ErrorCode::NotPermitted, Execution::NotExecuted)
        );
        assert_eq!(runs.load(Ordering::SeqCst), 1, "one effect for one key");
    }
}

/// The one line `line` is to the reader the client uses, with nothing after it.
async fn read_reply(line: &[u8]) -> OkFrame3 {
    let mut reader = ndjson::FrameReader::new(line);
    let reply = reader
        .read_line(MAX_FRAME_BYTES)
        .await
        .expect("a complete line")
        .expect("a reply");
    let frame = ndjson::decode(&reply).expect("an ok frame on the first line");
    let rest = reader.read_line(MAX_FRAME_BYTES).await;
    assert!(matches!(rest, Ok(None)), "nothing follows the reply");
    frame
}

#[tokio::test]
async fn a_formatted_result_is_one_line_when_applied_and_when_replayed() {
    let value = serde_json::json!({"note": "first\nsecond", "items": [1, 2]});
    let formatted = serde_json::to_string_pretty(&value).unwrap();
    assert!(formatted.contains('\n') && formatted.contains(r"first\nsecond"));
    let (storage, _root) = sqlite(vec![]).await;
    let runs = Arc::new(AtomicUsize::new(0));

    for (id, commit_seq, replayed) in [(1, 8, false), (2, 9, true)] {
        let request = assign(id);
        let done = assign_with_result(&storage, &owner(), &request, &runs, formatted.clone()).await;
        // The result is returned and kept as the change wrote it.
        let expected = if replayed {
            Executed::Replayed(Some(formatted.clone()))
        } else {
            Executed::Applied(formatted.clone())
        };
        assert_eq!(done, Ok(expected));

        let sent = read_reply(&change_reply(&request, done, commit_seq)).await;
        assert_eq!((sent.id, sent.commit_seq), (request.id, commit_seq));
        assert_eq!((sent.replayed, sent.result_truncated), (replayed, false));
        // Only the newlines between tokens differ; the escaped one is still there.
        assert_eq!(sent.ok.get(), formatted.replace('\n', " "));
        let read: serde_json::Value = serde_json::from_str(sent.ok.get()).unwrap();
        assert_eq!(read, value);
    }
    assert_eq!(runs.load(Ordering::SeqCst), 1, "one effect for one key");
}
