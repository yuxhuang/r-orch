//! A busy daemon refuses a call it did not admit (its queue is full, or the
//! call waited out `ADMISSION_TIMEOUT`). Nothing ran, so a test client sends
//! the same call again.

use std::fmt::Debug;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// The daemon's message for that refusal.
pub const NOT_ADMITTED: &str = "daemon operation queue is full or admission timed out";

/// Keeps a refusal that is answered at once from spinning.
const PAUSE: Duration = Duration::from_millis(50);

/// Whether an `orch` command was refused at admission: exit 7 and that message
/// alone on stderr.
pub fn cli_not_admitted(code: Option<i32>, stderr: &[u8]) -> bool {
    code == Some(7)
        && String::from_utf8_lossy(stderr).trim().strip_prefix("✕ ") == Some(NOT_ADMITTED)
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
