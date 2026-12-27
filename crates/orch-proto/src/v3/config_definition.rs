//! Inactive protocol-3 members of `config.definition.apply`, and of the document
//! that it and `config.definition.get` answer (R70, E576 Q4).
//!
//! The document shows an absent agent limit and a stored six alike, so its
//! digest cannot tell them apart. The reply names which one it read. An apply
//! that wishes to change only that says so and names what it saw.
//!
//! [`RequestFrame3`](super::request::RequestFrame3) lifts the two request
//! members out of the arguments; protocol 2's closed struct does not have them.

use crate::bounded::Id;
use serde::{Deserialize, Serialize};

pub const OP: &str = "config.definition.apply";

/// What an apply wishes for the row of `scheduling.max_concurrent_agents`,
/// beyond the value the document shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentLimitWish {
    /// Store the shown limit, also when it equals the default.
    Explicit,
    /// Remove the stored limit, so that the default applies.
    Default,
}

/// Where the shown agent limit comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentLimitSource {
    /// No row: the limit is the default.
    Default,
    /// A stored row, whatever it says.
    Stored,
}

/// The two request members: `agent_limit` and `base_agent_limit_source`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AgentLimitArgs {
    pub wish: Option<AgentLimitWish>,
    pub base_source: Option<AgentLimitSource>,
}

/// Protocol 2's document and digest, and the source of the shown agent limit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DefinitionDocument3 {
    pub document: String,
    pub digest: Id,
    pub agent_limit_source: AgentLimitSource,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v3::request::{RequestError, RequestFrame3};

    const APPLY: &str =
        r#""definition":{"input":{"format":"yaml","document":"a: 1"},"kind":"patch"}"#;

    fn parse(op: &str, args: &str) -> Result<RequestFrame3, RequestError> {
        RequestFrame3::parse(&format!(
            r#"{{"id":7,"req":{{"op":"{op}","args":{{{args}}}}}}}"#
        ))
    }

    #[test]
    fn the_limit_members_are_lifted_and_put_back() {
        let plain = parse(OP, APPLY).expect("an apply without them");
        assert_eq!(plain.agent_limit, AgentLimitArgs::default());
        let text = format!(r#"{APPLY},"agent_limit":"default","base_agent_limit_source":"stored""#);
        let frame = parse(OP, &text).expect("an apply with them");
        assert_eq!(
            frame.agent_limit,
            AgentLimitArgs {
                wish: Some(AgentLimitWish::Default),
                base_source: Some(AgentLimitSource::Stored),
            }
        );
        let written = serde_json::to_string(&frame).expect("it encodes");
        assert_eq!(RequestFrame3::parse(&written), Ok(frame));
    }

    #[test]
    fn a_limit_member_has_one_spelling_and_one_operation() {
        for bad in [
            r#""agent_limit":"unlimited""#,
            r#""agent_limit":6"#,
            r#""base_agent_limit_source":"explicit""#,
        ] {
            let text = format!("{APPLY},{bad}");
            assert_eq!(parse(OP, &text), Err(RequestError::Arguments), "{bad}");
        }
        assert_eq!(
            parse("config.definition.get", r#""agent_limit":"default""#),
            Err(RequestError::Arguments)
        );
        let mut frame = parse("config.definition.get", "").expect("a read");
        frame.agent_limit.wish = Some(AgentLimitWish::Explicit);
        assert!(serde_json::to_string(&frame).is_err());
    }
}
