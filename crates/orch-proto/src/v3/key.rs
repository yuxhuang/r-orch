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
/// catalogue gains an operation whose name says it is one and it is not marked
/// [`Retry::Credential`] in [`RETRY_TABLE`] and listed here.
pub const CREDENTIAL_OPERATIONS: &[&str] = &[];

/// Why an operation takes no request key. The reason is the effect, read from the
/// handler the operation has in 1.1 and not from its name or its class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Why {
    /// Writes a file or a directory outside the database: a config or definition
    /// document, the global config, a template directory, the remote registry, a
    /// backup or an export. No stored key can commit with it.
    Files,
    /// Consumes or produces state of one connection (a staged transfer). A result
    /// kept for a later connection would name something that is gone.
    Session,
    /// Signals or starts a process.
    Process,
    /// A sweep, or several service calls that are not one unit of work: a key
    /// cannot make the series atomic.
    Series,
    /// Planned and not built, and the spec does not say its change is one unit.
    Unbuilt,
    /// In no row of [`RETRY_TABLE`]: nobody has decided. This is what a lookup
    /// answers for an operation that is missing, so the answer is never "keyed".
    Unlisted,
}

/// What a request key means for one operation of a mutate or destructive class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retry {
    /// The change, or its durable intent, and the key commit in one unit of work,
    /// so a repeat is a replay and the client may send the request again once.
    Keyed,
    /// No key is stored and the client never sends the request again.
    NoKey(Why),
    /// Issues, rotates or enrols a credential (R134): a key is refused.
    Credential,
}

/// The decision for every operation that changes state, protocol 2's 52 and the
/// planned ones. An explicit table and not a rule over the class: an operation
/// that is not in it takes no key and is never resent, and the test
/// `the_table_names_every_change_exactly_once` fails when the catalogue gains one
/// that nobody has put in (spec "Request keys": a key applies only where the
/// change is a database transaction).
///
/// `Keyed` rows name entities of the storage port (tasks, agents, goals, teams,
/// messages, context, config entries): their handlers are units of work, and the
/// file side of an attachment is a blob with an intent row (spec decision 7),
/// which is the durable intent of the same unit. The other rows are read from the
/// handlers of 1.0 (`orch-daemon/src/ops/{core,authored,peripheral,transport}.rs`)
/// and are promoted one by one, with the proof that their effect joins the unit,
/// by the task that wires the handler.
pub const RETRY_TABLE: &[(&str, Retry)] = &[
    ("task.create", Retry::Keyed),
    ("task.assign", Retry::Keyed),
    ("task.cancel", Retry::Keyed),
    ("task.approve", Retry::Keyed),
    ("task.review_complete", Retry::Keyed),
    ("task.reject", Retry::Keyed),
    ("task.retry", Retry::Keyed),
    ("task.delete", Retry::Keyed),
    ("task.update_fields", Retry::Keyed),
    ("task.definition.apply", Retry::Keyed),
    // The staged image is a transfer of the connection that uploaded it.
    ("attachment.stage_image", Retry::NoKey(Why::Session)),
    ("agent.create", Retry::Keyed),
    ("agent.update_fields", Retry::Keyed),
    ("agent.remove", Retry::Keyed),
    ("agent.enable", Retry::Keyed),
    ("agent.disable", Retry::Keyed),
    ("agent.autonomous", Retry::Keyed),
    ("agent.stop", Retry::NoKey(Why::Process)),
    ("agent.definition.apply", Retry::Keyed),
    ("goal.create", Retry::Keyed),
    ("goal.update", Retry::Keyed),
    ("goal.status", Retry::Keyed),
    ("goal.delete", Retry::Keyed),
    ("message.send", Retry::Keyed),
    ("message.broadcast", Retry::Keyed),
    ("message.mark_read", Retry::Keyed),
    ("context.set", Retry::Keyed),
    ("context.delete", Retry::Keyed),
    // A sweep: its result is the count removed at that moment.
    ("maintenance.expire_context", Retry::NoKey(Why::Series)),
    ("team.create", Retry::Keyed),
    ("team.join", Retry::Keyed),
    ("team.leave", Retry::Keyed),
    ("team.add_task", Retry::Keyed),
    ("team.remove_task", Retry::Keyed),
    ("team.set_lead", Retry::Keyed),
    ("team.disband", Retry::Keyed),
    ("config.set", Retry::Keyed),
    // The project config document, the global config and the prompt mode are
    // files that the handlers of 1.0 write; the toggle is not idempotent.
    ("config.definition.apply", Retry::NoKey(Why::Files)),
    ("config.global.set", Retry::NoKey(Why::Files)),
    ("ui.preferences.patch", Retry::NoKey(Why::Files)),
    ("config.prompt_mode.set", Retry::NoKey(Why::Files)),
    ("config.prompt_mode.toggle", Retry::NoKey(Why::Files)),
    ("state.complete_onboarding", Retry::NoKey(Why::Files)),
    ("remote.add", Retry::NoKey(Why::Files)),
    ("remote.remove", Retry::NoKey(Why::Files)),
    ("remote.listen", Retry::NoKey(Why::Process)),
    // Creates a team, agents and a goal by separate service calls.
    ("org.deploy", Retry::NoKey(Why::Series)),
    ("org.template.init", Retry::NoKey(Why::Files)),
    ("org.template.definition.apply", Retry::NoKey(Why::Files)),
    ("org.template.agent.add", Retry::NoKey(Why::Files)),
    (
        "org.template.agent.definition.apply",
        Retry::NoKey(Why::Files),
    ),
    ("org.template.agent.delete", Retry::NoKey(Why::Files)),
    // Planned (spec "Protocol 3 and errors"). R48 names the unit of `attention.ack`;
    // the spec says nothing of `policy.set`'s.
    ("attention.ack", Retry::Keyed),
    ("policy.set", Retry::NoKey(Why::Unbuilt)),
    ("db.backup", Retry::NoKey(Why::Files)),
    ("db.export", Retry::NoKey(Why::Files)),
    ("db.prune", Retry::NoKey(Why::Series)),
];

/// The row of [`RETRY_TABLE`] for `op`. An operation with no row is
/// [`Retry::NoKey`] for [`Why::Unlisted`]: the answer is never "keyed".
pub fn retry_of(op: &str) -> Retry {
    RETRY_TABLE
        .iter()
        .find(|(name, _)| *name == op)
        .map_or(Retry::NoKey(Why::Unlisted), |(_, retry)| *retry)
}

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
        Self::resolve(credential, RETRY_TABLE, op, class)
    }

    /// The rule from a credential list and a table given. It fails closed: only a
    /// mutate or destructive operation that the table marks [`Retry::Keyed`]
    /// applies, one marked [`Retry::Credential`] or listed as a credential
    /// operation is refused, and everything else, a missing row included, is
    /// ignored and never resent.
    pub fn resolve(credential: &[&str], table: &[(&str, Retry)], op: &str, class: OpClass) -> Self {
        let row = table.iter().find(|(name, _)| *name == op).map(|(_, r)| *r);
        if credential.contains(&op) || row == Some(Retry::Credential) {
            return KeyRule::Refused;
        }
        match (class, row) {
            (OpClass::Mutate | OpClass::Destructive, Some(Retry::Keyed)) => KeyRule::Applies,
            _ => KeyRule::Ignored,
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
    fn the_rule_follows_the_table_and_the_class() {
        assert_eq!(key_rule("task.create", OpClass::Mutate), KeyRule::Applies);
        assert_eq!(
            key_rule("task.delete", OpClass::Destructive),
            KeyRule::Applies
        );
        assert_eq!(key_rule("task.get", OpClass::Read), KeyRule::Ignored);
        assert_eq!(key_rule("daemon.stop", OpClass::Control), KeyRule::Ignored);
        // A row cannot make a read or a control operation keyed.
        assert_eq!(
            KeyRule::resolve(
                &[],
                &[("task.get", Retry::Keyed)],
                "task.get",
                OpClass::Read
            ),
            KeyRule::Ignored
        );
        for (name, retry) in RETRY_TABLE {
            if matches!(retry, Retry::NoKey(_)) {
                for class in [OpClass::Mutate, OpClass::Destructive] {
                    assert_eq!(key_rule(name, class), KeyRule::Ignored, "{name}");
                    assert!(!may_resend(name, class), "{name}");
                }
            }
        }
    }

    #[test]
    fn a_change_that_nobody_decided_fails_closed() {
        for class in [OpClass::Mutate, OpClass::Destructive] {
            assert_eq!(
                KeyRule::resolve(&[], &[], "task.create", class),
                KeyRule::Ignored
            );
            assert_eq!(retry_of("no.such.operation"), Retry::NoKey(Why::Unlisted));
            assert_eq!(
                key_rule("no.such.operation", class),
                KeyRule::Ignored,
                "an unknown change takes no key"
            );
            assert!(!may_resend("no.such.operation", class));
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
            // A row that says credential refuses the key even where the list does not.
            assert_eq!(
                KeyRule::resolve(
                    &[],
                    &[("token.issue", Retry::Credential)],
                    "token.issue",
                    class
                ),
                KeyRule::Refused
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
