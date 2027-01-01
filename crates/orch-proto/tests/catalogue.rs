//! The class test of the catalogue that spec R134 asks for: it fails when an
//! operation that issues, rotates or enrols a credential is added without the
//! exclusion from request keys, and it pins what a key means for every other.
//! The decision is an explicit table of operations (spec "Request keys": a key
//! applies only where the change is a database transaction), so a new change
//! cannot become resendable by its class alone.

use orch_proto::ops::{CATALOGUE, OpClass};
use orch_proto::v3::key::{
    CREDENTIAL_OPERATIONS, KeyRule, RETRY_TABLE, Retry, Why, key_rule, may_resend, retry_of,
};
use orch_proto::v3::page::{NOT_A_LIST, PAGED_OPS, Sort, UNPAGED_LISTS, sorts_of};
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::{FUTURE_OPERATIONS, class_of};
use std::collections::BTreeSet;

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
fn every_read_operation_is_classified() {
    let mut classified = BTreeSet::new();
    for name in PAGED_OPS.iter().chain(UNPAGED_LISTS).chain(NOT_A_LIST) {
        assert_eq!(
            class_of(name),
            Some(OpClass::Read),
            "stale read entry: {name}"
        );
        assert!(classified.insert(*name), "duplicate read entry: {name}");
    }
    for (name, class) in all_operations() {
        if class == OpClass::Read {
            assert!(classified.contains(name), "unclassified read: {name}");
        }
        assert_eq!(
            sorts_of(name).is_some(),
            PAGED_OPS.contains(&name),
            "{name}"
        );
    }
}

#[test]
fn inbox_uses_message_paging_sorts() {
    assert!(PAGED_OPS.contains(&"message.inbox"));
    assert_eq!(
        sorts_of("message.inbox"),
        Some([Sort::Default, Sort::Id].as_slice())
    );
}

fn changes() -> Vec<(&'static str, OpClass)> {
    all_operations()
        .into_iter()
        .filter(|(_, class)| matches!(class, OpClass::Mutate | OpClass::Destructive))
        .collect()
}

#[test]
fn credential_operations_are_excluded_from_request_keys() {
    let marked: BTreeSet<&str> = RETRY_TABLE
        .iter()
        .filter(|(_, retry)| *retry == Retry::Credential)
        .map(|(name, _)| *name)
        .collect();
    let listed: BTreeSet<&str> = CREDENTIAL_OPERATIONS.iter().copied().collect();
    assert_eq!(
        marked, listed,
        "the table and the list name the same operations"
    );
    for (name, class) in all_operations() {
        let looks_like_one = name
            .split(['.', '_'])
            .any(|segment| CREDENTIAL_WORDS.contains(&segment));
        if looks_like_one {
            assert!(
                CREDENTIAL_OPERATIONS.contains(&name) && retry_of(name) == Retry::Credential,
                "{name} looks like a credential operation: mark it Retry::Credential in \
                 RETRY_TABLE and add it to CREDENTIAL_OPERATIONS (R134)"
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
fn an_unmarked_credential_effect_is_refused_and_a_marked_one_passes_the_class_rule() {
    // The class rule below holds for every operation but a credential one, which
    // is refused whatever its class; both checks run on a stand-in operation.
    let table = [
        ("token.issue", Retry::Credential),
        ("task.create", Retry::Keyed),
    ];
    for class in [
        OpClass::Read,
        OpClass::Mutate,
        OpClass::Destructive,
        OpClass::Control,
    ] {
        // Marked in the table only, or listed only: refused either way.
        assert_eq!(
            KeyRule::resolve(&[], &table, "token.issue", class),
            KeyRule::Refused
        );
        assert_eq!(
            KeyRule::resolve(&["token.issue"], &[], "token.issue", class),
            KeyRule::Refused
        );
    }
    // A credential operation with no row at all and no listing is only ignored:
    // the catalogue test above is what catches the missing mark, by its name.
    assert_eq!(
        KeyRule::resolve(&[], &[], "token.issue", OpClass::Mutate),
        KeyRule::Ignored
    );
}

#[test]
fn the_table_names_every_change_exactly_once() {
    let mut seen = BTreeSet::new();
    for (name, _) in RETRY_TABLE {
        assert!(seen.insert(*name), "{name} has two rows");
        let class = class_of(name).unwrap_or_else(|| panic!("{name} is not an operation"));
        assert!(
            matches!(class, OpClass::Mutate | OpClass::Destructive),
            "{name} is {class:?}: only a change has a row"
        );
        assert!(
            !matches!(retry_of(name), Retry::NoKey(Why::Unlisted)),
            "{name}: a row cannot say it is unlisted"
        );
    }
    let changes: BTreeSet<&str> = changes().into_iter().map(|(n, _)| n).collect();
    let missing: Vec<&&str> = changes.difference(&seen).collect();
    assert!(
        missing.is_empty(),
        "decide whether a request key applies to {missing:?}: add a row to RETRY_TABLE"
    );
    assert_eq!((changes.len(), seen.len()), (57, 57));
}

#[test]
fn the_keyed_set_is_pinned_by_name() {
    // The 34 changes of protocol 2 whose handler is a unit of work on the storage
    // port, and `attention.ack`. Moving an operation in or out is a decision.
    let keyed: BTreeSet<&str> = RETRY_TABLE
        .iter()
        .filter(|(_, retry)| *retry == Retry::Keyed)
        .map(|(name, _)| *name)
        .collect();
    let expected: BTreeSet<&str> = [
        "agent.autonomous",
        "agent.create",
        "agent.definition.apply",
        "agent.disable",
        "agent.enable",
        "agent.remove",
        "agent.update_fields",
        "attention.ack",
        "config.set",
        "context.delete",
        "context.set",
        "goal.create",
        "goal.delete",
        "goal.status",
        "goal.update",
        "message.broadcast",
        "message.mark_read",
        "message.send",
        "task.approve",
        "task.assign",
        "task.cancel",
        "task.create",
        "task.definition.apply",
        "task.delete",
        "task.reject",
        "task.retry",
        "task.review_complete",
        "task.update_fields",
        "team.add_task",
        "team.create",
        "team.disband",
        "team.join",
        "team.leave",
        "team.remove_task",
        "team.set_lead",
    ]
    .into_iter()
    .collect();
    assert_eq!(keyed, expected);
}

#[test]
fn an_effect_outside_the_database_takes_no_key_and_is_never_resent() {
    // Each of these writes a file, consumes a connection's transfer, signals or
    // starts a process, or is a series. A key neither stores a result for it nor
    // lets the client send it again.
    for (name, why) in [
        ("attachment.stage_image", Why::Session),
        ("agent.stop", Why::Process),
        ("remote.listen", Why::Process),
        ("config.global.set", Why::Files),
        ("ui.preferences.patch", Why::Files),
        ("config.definition.apply", Why::Files),
        ("config.prompt_mode.set", Why::Files),
        ("config.prompt_mode.toggle", Why::Files),
        ("state.complete_onboarding", Why::Files),
        ("remote.add", Why::Files),
        ("remote.remove", Why::Files),
        ("org.template.init", Why::Files),
        ("org.template.definition.apply", Why::Files),
        ("org.template.agent.add", Why::Files),
        ("org.template.agent.definition.apply", Why::Files),
        ("org.template.agent.delete", Why::Files),
        ("org.deploy", Why::Series),
        ("maintenance.expire_context", Why::Series),
        ("db.backup", Why::Files),
        ("db.export", Why::Files),
        ("db.prune", Why::Series),
        ("policy.set", Why::Unbuilt),
    ] {
        assert_eq!(retry_of(name), Retry::NoKey(why), "{name}");
        let class = class_of(name).unwrap();
        assert_eq!(key_rule(name, class), KeyRule::Ignored, "{name}");
        assert!(!may_resend(name, class), "{name}");
    }
}

#[test]
fn a_key_on_a_session_or_file_effect_is_carried_and_not_used_by_the_frame() {
    for req in [
        r#"{"op":"attachment.stage_image","args":{"input_transfer":"transfer-1","format":"png"}}"#,
        r#"{"op":"config.global.set","args":{"key":"palette","value":"forest"}}"#,
        r#"{"op":"agent.stop","args":{"id":"a1"}}"#,
        r#"{"op":"remote.remove","args":{"alias":"r1"}}"#,
    ] {
        let line = format!(r#"{{"id":7,"key":"0123456789abcdefABCDEF_-","req":{req}}}"#);
        let frame = RequestFrame3::parse(&line).unwrap_or_else(|e| panic!("{req}: {e}"));
        assert!(frame.key.is_some(), "{req}");
        assert_eq!(
            frame.effective_key(),
            None,
            "{req}: no key reaches the store"
        );
    }
    // The same key on a unit of work is the key the executor stores.
    let line = r#"{"id":7,"key":"0123456789abcdefABCDEF_-","req":{"op":"task.assign","args":{"id":"t","agent_id":"a"}}}"#;
    assert!(
        RequestFrame3::parse(line)
            .unwrap()
            .effective_key()
            .is_some()
    );
}

#[test]
fn keys_apply_to_the_keyed_changes_and_to_nothing_else() {
    // Pinned counts of protocol 2's 111 operations: 34 of the 52 changes are keyed;
    // the other 18 changes, 47 reads and 12 controls ignore a key. The count
    // changes only with the table, and the change is then a decision, not a drift.
    let count = |rule| {
        CATALOGUE
            .iter()
            .filter(|(n, c)| key_rule(n, *c) == rule)
            .count()
    };
    assert_eq!(
        (
            CATALOGUE.len(),
            count(KeyRule::Applies),
            count(KeyRule::Ignored),
            count(KeyRule::Refused)
        ),
        (111, 34, 77, 0)
    );

    for (name, class) in all_operations() {
        if CREDENTIAL_OPERATIONS.contains(&name) {
            continue; // refused whatever its class, by the test above
        }
        let rule = key_rule(name, class);
        match (class, retry_of(name)) {
            (OpClass::Read | OpClass::Control, _) => {
                assert_eq!(rule, KeyRule::Ignored, "{name}");
            }
            (_, Retry::Keyed) => assert_eq!(rule, KeyRule::Applies, "{name}"),
            (_, _) => assert_eq!(rule, KeyRule::Ignored, "{name}"),
        }
        assert_eq!(may_resend(name, class), rule == KeyRule::Applies, "{name}");
    }
}

#[test]
fn the_table_names_only_operations_of_the_catalogue() {
    for (name, _) in RETRY_TABLE {
        let class = class_of(name).unwrap_or_else(|| panic!("{name} is not an operation"));
        assert!(
            matches!(class, OpClass::Mutate | OpClass::Destructive),
            "{name} is {class:?}: an exclusion from keys is only needed for a change"
        );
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

/// An older daemon refuses the unknown field, and a request without the
/// confirmation stays as it was.
#[test]
fn remote_remove_omits_assume_stopped_until_it_is_set() {
    use orch_proto::ops::args::RemoteRemoveArgs;
    let plain: RemoteRemoveArgs = serde_json::from_str(r#"{"alias":"r1"}"#).expect("no field");
    assert!(!plain.assume_stopped);
    assert_eq!(
        serde_json::to_string(&plain).expect("encode"),
        r#"{"alias":"r1"}"#
    );
    let set = r#"{"alias":"r1","assume_stopped":true}"#;
    let assumed: RemoteRemoveArgs = serde_json::from_str(set).expect("the confirmation");
    assert!(assumed.assume_stopped);
    assert_eq!(serde_json::to_string(&assumed).expect("encode"), set);
}
