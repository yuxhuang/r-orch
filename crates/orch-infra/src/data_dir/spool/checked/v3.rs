//! Required decision provenance for newly authored private finishes.
use super::*;
use orch_domain::ReviewCriterion;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "origin", rename_all = "snake_case", deny_unknown_fields)]
pub enum DecisionContext {
    Ordinary,
    ExplicitOverride,
    Criteria {
        configuration: Vec<ReviewCriterion>,
        observation: CriteriaObservation,
    },
    Auto {
        configuration: Vec<ReviewCriterion>,
        observation: CriteriaObservation,
    },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CriteriaObservation {
    pub state: CriteriaState,
    pub results: Vec<CriterionOutcome>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CriteriaState {
    Unexecuted,
    Observed,
    Cancelled,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CriterionOutcome {
    pub criterion: ReviewCriterion,
    pub passed: bool,
}
impl CriteriaObservation {
    pub fn fully_passed(&self, configuration: &[ReviewCriterion]) -> bool {
        self.state == CriteriaState::Observed
            && self.results.len() == configuration.len()
            && self.results.iter().all(|r| r.passed)
    }
    pub fn auto_eligible(&self, configuration: &[ReviewCriterion]) -> bool {
        self.fully_passed(configuration)
            || (self.state == CriteriaState::Observed
                && self.results.last().is_some_and(|r| !r.passed))
    }
    fn valid(&self, configuration: &[ReviewCriterion]) -> bool {
        let mut ordered = configuration.to_vec();
        ordered.sort_by_key(|c| match c {
            ReviewCriterion::Typecheck => 0,
            ReviewCriterion::Lint => 1,
            ReviewCriterion::TestPass => 2,
        });
        self.results.len() <= ordered.len()
            && self
                .results
                .iter()
                .zip(&ordered)
                .all(|(r, c)| r.criterion == *c)
            && self
                .results
                .iter()
                .take(self.results.len().saturating_sub(1))
                .all(|r| r.passed)
            && (self.state != CriteriaState::Unexecuted || self.results.is_empty())
    }
}
impl DecisionContext {
    pub fn criteria(&self) -> Option<(&[ReviewCriterion], &CriteriaObservation)> {
        match self {
            Self::Criteria {
                configuration,
                observation,
            }
            | Self::Auto {
                configuration,
                observation,
            } => Some((configuration, observation)),
            _ => None,
        }
    }
    /// Validate direct submissions too; a malformed new decision never takes the
    /// historical absence path, even when durable publication cannot succeed.
    pub fn valid(&self, status: RunStatus, policy: &FinishPolicy) -> bool {
        let consistent = match self {
            Self::Ordinary => policy.completion_override.is_none() && !policy.remove_workspace,
            Self::ExplicitOverride => policy.completion_override.is_some(),
            Self::Criteria {
                configuration,
                observation,
            } => {
                status == RunStatus::Succeeded
                    && observation.valid(configuration)
                    && match policy.completion_override {
                        Some(TaskStatus::Done) => {
                            !configuration.is_empty() && observation.fully_passed(configuration)
                        }
                        Some(TaskStatus::Cancelled) => {
                            observation.state == CriteriaState::Cancelled
                                && !policy.remove_workspace
                        }
                        Some(TaskStatus::Review) => {
                            observation.state != CriteriaState::Cancelled
                                && !policy.remove_workspace
                        }
                        _ => false,
                    }
            }
            Self::Auto {
                configuration,
                observation,
            } => {
                status == RunStatus::Succeeded
                    && policy.approval_policy == Some(ApprovalPolicy::Auto)
                    && policy.completion_override.is_none()
                    && observation.valid(configuration)
                    && observation.auto_eligible(configuration)
            }
        };
        consistent && serde_json::to_vec(self).is_ok_and(|b| b.len() <= MAX_FINISH_BYTES)
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FinishRecordV3 {
    pub facts: FinishRecordV2,
    pub decision: DecisionContext,
}
impl FinishRecordV3 {
    pub(super) fn valid(&self) -> bool {
        self.facts.valid() && self.decision.valid(self.facts.status, &self.facts.policy)
    }
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EnvelopeV3 {
    pub version: u32,
    pub finish: FinishRecordV3,
    pub checksum: String,
}
pub(super) fn encode_v3(finish: &FinishRecordV3) -> Result<Vec<u8>, SpoolError> {
    if !finish.valid() {
        return Err(SpoolError::InvalidRecord);
    }
    let envelope = EnvelopeV3 {
        version: 3,
        finish: finish.clone(),
        checksum: digest(finish)?,
    };
    let mut writer = BoundedBytes::default();
    serde_json::to_writer(&mut writer, &envelope).map_err(|_| {
        if writer.full {
            SpoolError::TooLarge
        } else {
            SpoolError::InvalidRecord
        }
    })?;
    Ok(writer.bytes)
}

#[cfg(test)]
#[path = "v3_tests.rs"]
mod tests;
