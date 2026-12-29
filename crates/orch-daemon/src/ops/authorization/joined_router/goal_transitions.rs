use orch_domain::DomainError;
use orch_engine::NativeReadError;
use orch_engine::container::OperationBoundary;
use orch_engine::container::commit::{CommitSource, CommitStore};
use orch_proto::error::{ErrorCode, Execution};

use super::{AdmittedChange, ErrorBody, Executed, Runtime};

pub(super) type PauseReply = Result<Result<(bool, Option<String>), DomainError>, NativeReadError>;

pub(super) async fn run(
    change: AdmittedChange,
    runtime: &impl Runtime,
    boundary: &OperationBoundary,
) -> Result<Option<Executed>, ErrorBody> {
    let pause = change.is_goal_pause();
    let done = boundary
        .run_from(CommitSource::Rpc, false, async {
            let answer = if pause {
                Box::pin(change.run_goal_pause(|caller, goal, expected, key| {
                    runtime.pause_goal(caller, goal, expected, key)
                }))
                .await
            } else {
                Box::pin(change.run_forced_achievement(|caller, work| runtime.write(caller, work)))
                    .await
            };
            // The ordinary goal hint is part of this same publication. A replay
            // only reads its receipt, so it must never emit these extra hints.
            // A pause ends the execution of each task it cancels, so a client
            // watching runs hears of it here too, as it does when the pause's
            // settlement is unknown. Forced achievement ends no execution.
            if matches!(
                answer,
                Ok(Executed::Applied(_))
                    | Err(ErrorBody {
                        execution: Execution::Unknown,
                        ..
                    })
            ) {
                boundary.note_store(CommitStore::Tasks);
                if pause {
                    boundary.note_store(CommitStore::Runs);
                }
                if !matches!(&answer, Ok(Executed::Applied(text)) if !pause && is_conflict(text)) {
                    boundary.note_store(CommitStore::Agents);
                }
            }
            answer
        })
        .await
        .value?;

    if !pause
        && let Executed::Applied(text) | Executed::Replayed(Some(text)) = &done
        && is_conflict(text)
    {
        return Err(
            ErrorBody::new(ErrorCode::Conflict, text, Execution::Completed)
                .with_hint("Use --force to cancel pending tasks and mark achieved"),
        );
    }
    Ok(Some(done))
}

fn is_conflict(text: &str) -> bool {
    text.starts_with("Cannot mark goal ")
}

#[cfg(test)]
mod tests;
