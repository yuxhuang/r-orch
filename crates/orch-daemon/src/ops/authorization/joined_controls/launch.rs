//! The certainty of a launch operation's error answer, from the request's
//! effect log. A committed, admitted or undecided write, a retry exhaustion
//! included, makes every failure unknown.

use orch_engine::joined_controls::{Certainty, LaunchSample, Refusal};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};

use super::switch::{OWNERSHIP_LOST, STOPPING, execution};

/// `body` carries what the operation's own table says: unknown for an engine
/// or storage failure. The log can only raise it.
pub(crate) fn by_log(mut body: ErrorBody, log: &LaunchSample) -> ErrorBody {
    let table = if body.execution == Execution::Unknown {
        Certainty::Unknown
    } else {
        Certainty::NotExecuted
    };
    body.execution = execution(log.certainty(table));
    body
}

fn conflict(message: &str, log: &LaunchSample) -> ErrorBody {
    by_log(
        ErrorBody::new(ErrorCode::Conflict, message, Execution::NotExecuted),
        log,
    )
}

/// `run_task` and `run_all` whose watching ended. The runs go on.
pub(crate) fn interrupted(log: &LaunchSample) -> ErrorBody {
    conflict("observation interrupted; runs continue in the daemon", log)
}

/// `run_task` whose start gave no run, also after it wrote a retry exhaustion.
pub(crate) fn not_eligible(log: &LaunchSample) -> ErrorBody {
    conflict("task is not eligible for launch", log)
}

/// The error for a refused final admission. A switched-off start is not an
/// error, and an unreadable row is answered with its own read error. A further
/// write under a seat that is not the start's got no run from it.
pub(crate) fn refused(refusal: Refusal, log: &LaunchSample) -> Option<ErrorBody> {
    match refusal {
        Refusal::ShuttingDown => Some(by_log(
            ErrorBody::new(ErrorCode::ShuttingDown, STOPPING, Execution::NotExecuted),
            log,
        )),
        Refusal::OwnershipLost => Some(conflict(OWNERSHIP_LOST, log)),
        Refusal::Interrupted => Some(interrupted(log)),
        Refusal::SeatMismatch => Some(not_eligible(log)),
        Refusal::SwitchedOff | Refusal::Unreadable => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn log(effect_possible: bool) -> LaunchSample {
        LaunchSample {
            effect_possible,
            runs: Vec::new(),
        }
    }

    #[test]
    fn a_possible_effect_makes_every_error_unknown() {
        for (effect, expected) in [(false, Execution::NotExecuted), (true, Execution::Unknown)] {
            let log = log(effect);
            for body in [
                interrupted(&log),
                not_eligible(&log),
                refused(Refusal::ShuttingDown, &log).expect("an error body"),
                refused(Refusal::OwnershipLost, &log).expect("an error body"),
                refused(Refusal::Interrupted, &log).expect("an error body"),
                refused(Refusal::SeatMismatch, &log).expect("an error body"),
            ] {
                assert_eq!(body.execution, expected, "{}", body.message.as_str());
            }
        }
    }

    #[test]
    fn the_log_never_lowers_an_unknown_of_the_table() {
        let failure = ErrorBody::new(ErrorCode::General, "storage", Execution::Unknown);
        assert_eq!(by_log(failure, &log(false)).execution, Execution::Unknown);
    }

    #[test]
    fn a_switched_off_start_is_no_error() {
        assert_eq!(refused(Refusal::SwitchedOff, &log(false)), None);
        assert_eq!(refused(Refusal::Unreadable, &log(false)), None);
    }
}
