//! Inactive `policy.get` and `policy.set` requests and their result (R93,
//! R133). Only [`PolicyFrame::decode_get`] and [`PolicyFrame::decode_set`] read
//! a request. The daemon owns authorization and the project.

use super::decode_standalone;
use super::request::RequestError;
use super::revision::Revision;
use crate::frame::RequestId;
use serde::{Deserialize, Serialize};

pub const GET: &str = "policy.get";
pub const SET: &str = "policy.set";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyGetArgs {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicySetArgs {
    /// Required: a request that leaves it out changes nothing.
    pub on: bool,
    /// The revision of the stored policy the change is for (R48); absent or
    /// `null` applies to whatever is stored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<Revision>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "op", content = "args")]
pub enum PolicyRequest {
    #[serde(rename = "policy.get")]
    Get(PolicyGetArgs),
    #[serde(rename = "policy.set")]
    Set(PolicySetArgs),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct PolicyFrame {
    pub id: RequestId,
    pub req: PolicyRequest,
}

impl PolicyFrame {
    /// Decode one `policy.get` line without its LF. Errors describe the rule,
    /// not the input.
    pub fn decode_get(line: &[u8]) -> Result<Self, RequestError> {
        let (id, args) = decode_standalone(line, GET)?;
        Ok(Self {
            id,
            req: PolicyRequest::Get(args),
        })
    }

    /// Decode one `policy.set` line without its LF.
    pub fn decode_set(line: &[u8]) -> Result<Self, RequestError> {
        let (id, args) = decode_standalone(line, SET)?;
        Ok(Self {
            id,
            req: PolicyRequest::Set(args),
        })
    }
}

/// The project's pre-approval policy, the answer of both operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyResult {
    pub preapproval: bool,
    /// `null` while the project stores no policy, which is off.
    pub revision: Option<Revision>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame::RequestFrame;
    use crate::ops::{CATALOGUE, OpClass};
    use crate::v3::class_of;
    use crate::v3::key::{KeyRule, key_rule};
    use crate::v3::request::RequestFrame3;

    fn line(op: &str, args: &str) -> String {
        format!(r#"{{"id":7,"req":{{"op":"{op}","args":{args}}}}}"#)
    }

    fn set_args(args: &str) -> Result<PolicySetArgs, RequestError> {
        let frame = PolicyFrame::decode_set(line(SET, args).as_bytes())?;
        match frame.req {
            PolicyRequest::Set(args) => Ok(args),
            PolicyRequest::Get(_) => panic!("decode_set answered a read"),
        }
    }

    #[test]
    fn the_requests_round_trip_and_stay_dormant() {
        let get = line(GET, "{}");
        let set = line(SET, r#"{"on":true,"expected_revision":3}"#);
        for (text, frame) in [
            (&get, PolicyFrame::decode_get(get.as_bytes())),
            (&set, PolicyFrame::decode_set(set.as_bytes())),
        ] {
            let frame = frame.expect("the request decodes");
            assert_eq!(
                serde_json::to_string(&frame).expect("the request encodes"),
                *text
            );
            assert!(serde_json::from_str::<RequestFrame>(text).is_err());
            assert!(RequestFrame3::decode(text.as_bytes()).is_err());
        }
        assert_eq!(crate::LOCAL_PROTOCOL, 2);
        for (op, class) in [(GET, OpClass::Read), (SET, OpClass::Mutate)] {
            assert_eq!(class_of(op), Some(class));
            assert!(!CATALOGUE.iter().any(|(name, _)| *name == op));
        }
        assert_eq!(key_rule(SET, OpClass::Mutate), KeyRule::Ignored);
        assert!(crate::v3::revision::accepts_expected_revision(SET));
        assert!(!crate::v3::revision::accepts_expected_revision(GET));
    }

    #[test]
    fn a_change_takes_a_boolean_and_at_most_a_revision() {
        for args in [
            r#"{"on":false}"#,
            r#"{"on":false,"expected_revision":null}"#,
        ] {
            let args = set_args(args).expect("the change decodes");
            assert_eq!((args.on, args.expected_revision), (false, None));
        }
        for args in [
            "{}",
            r#"{"on":null}"#,
            r#"{"on":1}"#,
            r#"{"on":"true"}"#,
            r#"{"on":true,"expected_revision":0}"#,
            r#"{"on":true,"expected_revision":"1"}"#,
            r#"{"on":true,"on":true}"#,
            r#"{"on":true,"project":"other"}"#,
            "[true]",
        ] {
            assert!(set_args(args).is_err(), "{args}");
        }
        // Each decoder takes its own operation and closed arguments.
        assert!(PolicyFrame::decode_get(line(GET, r#"{"on":true}"#).as_bytes()).is_err());
        assert!(PolicyFrame::decode_get(line(SET, "{}").as_bytes()).is_err());
        assert!(PolicyFrame::decode_set(line(GET, r#"{"on":true}"#).as_bytes()).is_err());
    }

    #[test]
    fn the_result_names_a_missing_revision() {
        let unset = PolicyResult {
            preapproval: false,
            revision: None,
        };
        let text = serde_json::to_string(&unset).expect("the result encodes");
        assert_eq!(text, r#"{"preapproval":false,"revision":null}"#);
        assert_eq!(
            serde_json::from_str::<PolicyResult>(&text).expect("the result decodes"),
            unset
        );
        let stored = r#"{"preapproval":true,"revision":2}"#;
        let result: PolicyResult = serde_json::from_str(stored).expect("the result decodes");
        assert_eq!(result.revision, Revision::new(2));
    }
}
