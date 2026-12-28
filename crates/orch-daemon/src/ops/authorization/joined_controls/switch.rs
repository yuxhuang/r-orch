//! The replies of `dispatch.set`. The book decides the certainty (controls
//! rule 1); the event that ended the watching only selects the code.

use orch_engine::joined_controls::{Answer, Cause, Certainty, Sample, SetRefusal};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::results::DispatchState;

pub(crate) const STOPPING: &str = "daemon is stopping";
pub(crate) const OWNERSHIP_LOST: &str = "daemon ownership was lost";
const REPLACED: &str = "replaced by a newer dispatch.set";

pub(crate) fn execution(certainty: Certainty) -> Execution {
    match certainty {
        Certainty::Done => Execution::Completed,
        Certainty::Unknown => Execution::Unknown,
        Certainty::NotExecuted => Execution::NotExecuted,
    }
}

/// The reply for one answer. `failure` is the error of the request's own save
/// or of its time limit; it keeps its code and message, never its execution,
/// and the other events do not use it.
pub(crate) fn reply(answer: &Answer, failure: ErrorBody) -> Result<DispatchState, ErrorBody> {
    if answer.certainty == Certainty::Done {
        return Ok(DispatchState {
            dispatch_on: answer.sample.dispatch_on,
            batch_active: answer.sample.batch_active,
        });
    }
    let mut body = match answer.cause {
        Cause::Replaced => ErrorBody::new(ErrorCode::Conflict, REPLACED, Execution::Unknown),
        Cause::Sealed => ErrorBody::new(ErrorCode::ShuttingDown, STOPPING, Execution::Unknown),
        Cause::OwnershipLost => {
            ErrorBody::new(ErrorCode::Conflict, OWNERSHIP_LOST, Execution::Unknown)
        }
        Cause::OwnEnd | Cause::TimedOut => failure,
    };
    body.execution = execution(answer.certainty);
    Err(body)
}

/// A set that was never admitted has no effect.
pub(crate) fn refused(refusal: SetRefusal) -> ErrorBody {
    let (code, message) = match refusal {
        SetRefusal::ShuttingDown => (ErrorCode::ShuttingDown, STOPPING),
        SetRefusal::OwnershipLost => (ErrorCode::Conflict, OWNERSHIP_LOST),
    };
    ErrorBody::new(code, message, Execution::NotExecuted)
}

/// What status and bootstrap show.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Shown {
    On,
    Off,
    Unreadable,
}

/// The row is read first and never says `on`: only an open latch in the one
/// sample taken after the read does. The sample is `Book::sample`, which
/// applies a pending loss or seal before it looks.
pub(crate) fn shown(row_readable: bool, sample: Sample) -> Shown {
    match (row_readable, sample.dispatch_on) {
        (false, _) => Shown::Unreadable,
        (true, true) => Shown::On,
        (true, false) => Shown::Off,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failure() -> ErrorBody {
        ErrorBody::new(ErrorCode::General, "save failed", Execution::NotExecuted)
    }

    fn answer(cause: Cause, certainty: Certainty) -> Answer {
        Answer {
            number: 1,
            cause,
            certainty,
            sample: Sample {
                dispatch_on: false,
                batch_active: true,
            },
        }
    }

    #[test]
    fn the_cause_selects_the_code_and_the_certainty_the_execution() {
        for (cause, code, message) in [
            (Cause::Replaced, ErrorCode::Conflict, REPLACED),
            (Cause::Sealed, ErrorCode::ShuttingDown, STOPPING),
            (Cause::OwnershipLost, ErrorCode::Conflict, OWNERSHIP_LOST),
            (Cause::OwnEnd, ErrorCode::General, "save failed"),
            (Cause::TimedOut, ErrorCode::General, "save failed"),
        ] {
            for (certainty, execution) in [
                (Certainty::Unknown, Execution::Unknown),
                (Certainty::NotExecuted, Execution::NotExecuted),
            ] {
                let body =
                    reply(&answer(cause, certainty), failure()).expect_err("an error answer");
                assert_eq!(
                    (body.code, body.message.as_str(), body.execution),
                    (code, message, execution),
                    "{cause:?}"
                );
            }
        }
    }

    #[test]
    fn a_done_answer_is_the_sample_whatever_ended_the_watching() {
        for cause in [Cause::OwnEnd, Cause::Replaced, Cause::Sealed] {
            let state = reply(&answer(cause, Certainty::Done), failure()).expect("a done answer");
            assert_eq!((state.dispatch_on, state.batch_active), (false, true));
        }
    }

    #[test]
    fn a_refusal_is_not_executed_and_only_an_open_latch_shows_on() {
        for (refusal, code) in [
            (SetRefusal::ShuttingDown, ErrorCode::ShuttingDown),
            (SetRefusal::OwnershipLost, ErrorCode::Conflict),
        ] {
            let body = refused(refusal);
            assert_eq!((body.code, body.execution), (code, Execution::NotExecuted));
        }
        let sample = |dispatch_on| Sample {
            dispatch_on,
            batch_active: false,
        };
        assert_eq!(shown(true, sample(true)), Shown::On);
        assert_eq!(shown(true, sample(false)), Shown::Off);
        assert_eq!(shown(false, sample(true)), Shown::Unreadable);
    }
}
