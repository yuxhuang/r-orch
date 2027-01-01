//! A busy daemon refuses a call it did not admit (its queue is full, or the
//! call waited out `ADMISSION_TIMEOUT`). Nothing ran, so a test client sends
//! the same call again.

use serde_json::{Value, json};
use std::fmt::Debug;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// The daemon's message for a full queue. A joined write keeps it as it is.
pub const NOT_ADMITTED: &str = "daemon operation queue is full or admission timed out";

/// The diagnostic of a joined write that storage did not admit: its code is an
/// overload and nothing ran. Every other joined failure reads differently.
pub const JOINED_NOT_ADMITTED: &str = "Change was not executed: daemon or storage overloaded.";

/// Whether `message` is, as a whole, one of the two admission refusals.
pub fn is_not_admitted(message: &str) -> bool {
    message == NOT_ADMITTED || message == JOINED_NOT_ADMITTED
}

/// Keeps a refusal that is answered at once from spinning.
const PAUSE: Duration = Duration::from_millis(50);

/// Whether an `orch` command was refused at admission: exit 7 and one of those
/// messages alone on stderr.
pub fn cli_not_admitted(code: Option<i32>, stderr: &[u8]) -> bool {
    code == Some(7)
        && String::from_utf8_lossy(stderr)
            .trim()
            .strip_prefix("✕ ")
            .is_some_and(is_not_admitted)
}

/// Whether an `orch mcp` tool call was refused at admission: a tool error with
/// exit 7 whose only content is one text block with one of those messages. A
/// reply with any member `orch mcp` does not write for that refusal is not one,
/// so a call that may have run is never sent again.
#[allow(dead_code, reason = "not every including test drives `orch mcp`")]
pub fn mcp_not_admitted(response: &Value) -> bool {
    let result = &response["result"];
    let Some(text) = result["content"][0]["text"].as_str() else {
        return false;
    };
    // No `error`, not even a null one, beside or inside the result.
    has_no_member_beyond(response, &["jsonrpc", "id", "result"])
        && has_no_member_beyond(
            result,
            &["content", "structuredContent", "isError", "resultType"],
        )
        && result
            .get("resultType")
            .is_none_or(|kind| *kind == "complete")
        && result["isError"] == true
        && result["structuredContent"] == json!({"exit_code": 7})
        && result["content"] == json!([{"type": "text", "text": text}])
        && is_not_admitted(text)
}

/// Whether `value` is an object whose members are all among `members`.
#[allow(dead_code, reason = "not every including test drives `orch mcp`")]
fn has_no_member_beyond(value: &Value, members: &[&str]) -> bool {
    value
        .as_object()
        .is_some_and(|object| object.keys().all(|name| members.contains(&name.as_str())))
}

/// `send()`, sent again while `refused` accepts the answer and `until` is not
/// reached; the last answer either way. Each resend is counted in `resends`.
pub fn until_admitted<T>(
    until: Instant,
    resends: &AtomicU64,
    what: &dyn Debug,
    refused: impl Fn(&T) -> bool,
    mut send: impl FnMut() -> T,
) -> T {
    let mut answer = send();
    while refused(&answer) {
        std::thread::sleep(PAUSE);
        if Instant::now() >= until {
            break;
        }
        let n = resends.fetch_add(1, Ordering::SeqCst) + 1;
        eprintln!("resend #{n}: the daemon did not admit {what:?}");
        answer = send();
    }
    answer
}
