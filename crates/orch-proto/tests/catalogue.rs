//! The class test of the catalogue that spec R134 asks for: it fails when an
//! operation that issues, rotates or enrols a credential is added without the
//! exclusion from request keys, and it pins what a key means for every other.

use orch_proto::ops::{CATALOGUE, OpClass};
use orch_proto::v3::key::{
    CREDENTIAL_OPERATIONS, KeyRule, NO_KEY_OPERATIONS, key_rule, may_resend,
};
use orch_proto::v3::{FUTURE_OPERATIONS, class_of};

/// Words that make an operation name a credential operation. A name segment, split
/// at `.` and `_`, equal to one of these is enough.
const CREDENTIAL_WORDS: &[&str] = &[
    "issue",
    "rotate",
    "enrol",
    "enroll",
    "enrolment",
    "enrollment",
    "token",
    "credential",
    "credentials",
    "certificate",
    "cert",
    "secret",
    "password",
    "revoke",
];

fn all_operations() -> Vec<(&'static str, OpClass)> {
    CATALOGUE
        .iter()
        .chain(FUTURE_OPERATIONS.iter())
        .copied()
        .collect()
}

#[test]
fn credential_operations_are_excluded_from_request_keys() {
    for (name, class) in all_operations() {
        let looks_like_one = name
            .split(['.', '_'])
            .any(|segment| CREDENTIAL_WORDS.contains(&segment));
        if looks_like_one {
            assert!(
                CREDENTIAL_OPERATIONS.contains(&name),
                "{name} looks like a credential operation: add it to CREDENTIAL_OPERATIONS (R134)"
            );
        }
        if CREDENTIAL_OPERATIONS.contains(&name) {
            assert_eq!(key_rule(name, class), KeyRule::Refused, "{name}");
            assert!(!may_resend(name, class), "{name} is never resent");
        }
    }
    for name in CREDENTIAL_OPERATIONS {
        assert!(class_of(name).is_some(), "{name} is not an operation");
    }
}

#[test]
fn the_exclusion_list_names_only_operations_of_the_catalogue() {
    for name in NO_KEY_OPERATIONS {
        let class = class_of(name).unwrap_or_else(|| panic!("{name} is not an operation"));
        assert!(
            matches!(class, OpClass::Mutate | OpClass::Destructive),
            "{name} is {class:?}: an exclusion from keys is only needed for a change"
        );
    }
}

#[test]
fn keys_apply_to_every_change_but_the_named_exceptions() {
    // Pinned counts of protocol 2's 111 operations: 42 mutate + 10 destructive take
    // a key; 47 reads and 12 controls ignore one. The count changes only with the
    // catalogue, and the change is then a decision, not a drift.
    let applies = CATALOGUE
        .iter()
        .filter(|(n, c)| key_rule(n, *c) == KeyRule::Applies)
        .count();
    let ignored = CATALOGUE
        .iter()
        .filter(|(n, c)| key_rule(n, *c) == KeyRule::Ignored)
        .count();
    let refused = CATALOGUE
        .iter()
        .filter(|(n, c)| key_rule(n, *c) == KeyRule::Refused)
        .count();
    assert_eq!(
        (CATALOGUE.len(), applies, ignored, refused),
        (111, 52, 59, 0)
    );

    for (name, class) in all_operations() {
        let rule = key_rule(name, class);
        match class {
            OpClass::Read | OpClass::Control => assert_eq!(rule, KeyRule::Ignored, "{name}"),
            OpClass::Mutate | OpClass::Destructive if NO_KEY_OPERATIONS.contains(&name) => {
                assert_eq!(rule, KeyRule::Ignored, "{name}");
            }
            OpClass::Mutate | OpClass::Destructive => {
                assert_eq!(rule, KeyRule::Applies, "{name}");
            }
        }
        assert_eq!(may_resend(name, class), rule == KeyRule::Applies, "{name}");
    }
}

#[test]
fn the_planned_operations_are_the_twelve_of_the_spec_with_their_classes() {
    let mut read: Vec<&str> = FUTURE_OPERATIONS
        .iter()
        .filter(|(_, c)| *c == OpClass::Read)
        .map(|(n, _)| *n)
        .collect();
    read.sort();
    assert_eq!(
        read,
        [
            "attention.get",
            "attention.list",
            "db.query",
            "db.status",
            "db.verify",
            "metrics.get",
            "policy.get"
        ]
    );
    let mut mutate: Vec<&str> = FUTURE_OPERATIONS
        .iter()
        .filter(|(_, c)| *c == OpClass::Mutate)
        .map(|(n, _)| *n)
        .collect();
    mutate.sort();
    assert_eq!(
        mutate,
        ["attention.ack", "db.backup", "db.export", "policy.set"]
    );
    assert_eq!(
        FUTURE_OPERATIONS
            .iter()
            .filter(|(_, c)| *c == OpClass::Destructive)
            .count(),
        1
    );
    for (name, _) in FUTURE_OPERATIONS {
        assert!(
            CATALOGUE.iter().all(|(n, _)| *n != name),
            "{name} is planned, not yet in the catalogue; move it when its types exist"
        );
    }
}
