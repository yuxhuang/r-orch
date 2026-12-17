//! Request keys (spec R45, R46, R47, R134, "Request keys").
//!
//! A request frame may carry `key`, 16 to 128 characters of `A-Z a-z 0-9 _ -`.
//! The key is a frame field and never part of the arguments, so it is not in the
//! request hash. This module decides only *shape* and *applicability*: the
//! storage port stores, looks up and replays (`orch_core::store::request_keys`),
//! and the daemon hashes the request and authorizes before any lookup.

use crate::ops::OpClass;
use serde::de::{self, Deserializer};
use serde::{Deserialize, Serialize, Serializer};
use std::fmt;

/// Shortest key, in bytes.
pub const MIN_KEY_BYTES: usize = 16;
/// Longest key, in bytes.
pub const MAX_KEY_BYTES: usize = 128;

/// A key that is not 16 to 128 characters of `A-Z a-z 0-9 _ -`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a request key is {MIN_KEY_BYTES} to {MAX_KEY_BYTES} characters of A-Z a-z 0-9 _ -")]
pub struct InvalidKey;

/// A well-formed request key. The bearer of a stored result, so `Debug` does not
/// print it.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct RequestKey(String);

impl RequestKey {
    pub fn new(value: impl Into<String>) -> Result<Self, InvalidKey> {
        let value = value.into();
        let shaped = (MIN_KEY_BYTES..=MAX_KEY_BYTES).contains(&value.len())
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'));
        if shaped {
            Ok(Self(value))
        } else {
            Err(InvalidKey)
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for RequestKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RequestKey(..)")
    }
}

impl Serialize for RequestKey {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for RequestKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Self::new(value).map_err(de::Error::custom)
    }
}

/// Operations that issue, rotate or enrol a credential. A key never applies to
/// one, whatever its class (R134). Protocol 3 has none, so the list is empty; the
/// test `credential_operations_are_excluded_from_request_keys` fails when the
/// catalogue gains an operation whose name says it is one and it is not added
/// here.
pub const CREDENTIAL_OPERATIONS: &[&str] = &[];

/// Operations of a mutate or destructive class whose effect is a file or a
/// bounded series of transactions, so no single transaction can carry a key
/// (spec "Request keys"). A key sent with one is ignored and never resent.
pub const NO_KEY_OPERATIONS: &[&str] = &["db.backup", "db.export", "db.prune"];

/// What a request key means for one operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyRule {
    /// The change and the key commit together, and a repeat is a replay.
    Applies,
    /// The key is not used: the request runs as if it carried none, and the
    /// client does not resend it.
    Ignored,
    /// A key on this operation is refused as `invalid_arguments` and is never
    /// resent (R134).
    Refused,
}

impl KeyRule {
    /// The rule, with the list of credential operations given, so that a test can
    /// stand one in. Production code calls [`key_rule`].
    pub fn with_credential_operations(credential: &[&str], op: &str, class: OpClass) -> Self {
        if credential.contains(&op) {
            return KeyRule::Refused;
        }
        match class {
            OpClass::Read | OpClass::Control => KeyRule::Ignored,
            OpClass::Mutate | OpClass::Destructive => {
                if NO_KEY_OPERATIONS.contains(&op) {
                    KeyRule::Ignored
                } else {
                    KeyRule::Applies
                }
            }
        }
    }
}

/// What a request key means for `op` of `class`.
pub fn key_rule(op: &str, class: OpClass) -> KeyRule {
    KeyRule::with_credential_operations(CREDENTIAL_OPERATIONS, op, class)
}

/// Whether a client may send the request again with the same key after a
/// connection that dropped once the request was written. Only a keyed operation
/// may be resent: for the others the first attempt may have run, and a second
/// would run it again (spec "Request keys"; the resend itself is the client's,
/// and it resends once).
pub fn may_resend(op: &str, class: OpClass) -> bool {
    key_rule(op, class) == KeyRule::Applies
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_is_16_to_128_characters_of_the_set() {
        for good in [
            "a".repeat(16),
            "Z".repeat(128),
            "0123456789_-abcdEFGH".to_owned(),
        ] {
            assert!(RequestKey::new(good).is_ok());
        }
        for bad in [
            String::new(),
            "a".repeat(15),
            "a".repeat(129),
            format!("{} ", "a".repeat(16)),
            format!("{}.", "a".repeat(16)),
            format!("{}é", "a".repeat(16)),
            format!("{}\n", "a".repeat(16)),
            format!("{}/", "a".repeat(16)),
        ] {
            assert_eq!(RequestKey::new(bad.clone()), Err(InvalidKey), "{bad:?}");
        }
    }

    #[test]
    fn a_key_does_not_print_itself() {
        let key = RequestKey::new("secretsecretsecret").unwrap();
        assert!(!format!("{key:?}").contains("secret"));
    }

    #[test]
    fn serde_enforces_the_shape() {
        let key: RequestKey = serde_json::from_str("\"abcdefghijklmnop\"").unwrap();
        assert_eq!(key.as_str(), "abcdefghijklmnop");
        assert!(serde_json::from_str::<RequestKey>("\"short\"").is_err());
        assert!(serde_json::from_str::<RequestKey>("12345678901234567").is_err());
        assert!(serde_json::from_str::<RequestKey>("null").is_err());
    }

    #[test]
    fn the_rule_follows_the_class_and_the_named_exclusions() {
        assert_eq!(key_rule("task.create", OpClass::Mutate), KeyRule::Applies);
        assert_eq!(
            key_rule("task.delete", OpClass::Destructive),
            KeyRule::Applies
        );
        assert_eq!(key_rule("task.get", OpClass::Read), KeyRule::Ignored);
        assert_eq!(key_rule("daemon.stop", OpClass::Control), KeyRule::Ignored);
        for name in NO_KEY_OPERATIONS {
            for class in [OpClass::Mutate, OpClass::Destructive] {
                assert_eq!(key_rule(name, class), KeyRule::Ignored, "{name}");
                assert!(!may_resend(name, class));
            }
        }
    }

    #[test]
    fn a_credential_operation_is_refused_whatever_its_class() {
        for class in [
            OpClass::Read,
            OpClass::Mutate,
            OpClass::Destructive,
            OpClass::Control,
        ] {
            assert_eq!(
                KeyRule::with_credential_operations(&["token.issue"], "token.issue", class),
                KeyRule::Refused
            );
            assert_eq!(
                KeyRule::with_credential_operations(
                    &["token.issue"],
                    "task.create",
                    OpClass::Mutate
                ),
                KeyRule::Applies
            );
        }
    }

    #[test]
    fn only_a_keyed_operation_may_be_resent() {
        assert!(may_resend("task.create", OpClass::Mutate));
        assert!(!may_resend("task.get", OpClass::Read));
        assert!(!may_resend("dispatch.tick", OpClass::Control));
    }
}
