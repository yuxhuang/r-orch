//! Revisions on the wire (spec R48).
//!
//! Every entity object a protocol-3 daemon returns carries `revision`, a positive
//! integer that is 1 at creation and goes up by one on every update. A change
//! that names `expected_revision` fails with `stale_revision` when it is not the
//! stored one; a change that names none applies as in 1.0. A replay never fails
//! with `stale_revision`: the first outcome stands (spec "Request keys").

use serde::de::{self, Deserializer};
use serde::ser::{self, Serializer};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::num::NonZeroU64;

/// A stored entity version: 1 or more. Zero, a negative number, a fraction and a
/// string are decode errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Revision(NonZeroU64);

impl Revision {
    pub fn new(value: u64) -> Option<Self> {
        NonZeroU64::new(value).map(Self)
    }

    pub fn get(self) -> u64 {
        self.0.get()
    }
}

/// Operations that change one entity and so may name `expected_revision` in their
/// arguments. Creation has no stored revision to compare, and the operations that
/// change several entities (`message.mark_read`, `org.deploy`) or none
/// (`agent.stop`, the dispatch controls) take none. `attention.ack` is planned
/// (R48: absent means the current revision, read inside the write unit).
///
/// The list is the contract of protocol 3. Which entity's revision each one
/// compares is the daemon's, at activation.
pub const EXPECTED_REVISION_OPS: &[&str] = &[
    "task.assign",
    "task.cancel",
    "task.approve",
    "task.review_complete",
    "task.reject",
    "task.retry",
    "task.delete",
    "task.update_fields",
    "task.definition.apply",
    "agent.update_fields",
    "agent.remove",
    "agent.enable",
    "agent.disable",
    "agent.autonomous",
    "agent.definition.apply",
    "goal.update",
    "goal.status",
    "goal.delete",
    "team.join",
    "team.leave",
    "team.add_task",
    "team.remove_task",
    "team.set_lead",
    "team.disband",
    "context.set",
    "context.delete",
    "config.set",
    "attention.ack",
    "policy.set",
];

/// Whether `op` may name `expected_revision`.
pub fn accepts_expected_revision(op: &str) -> bool {
    EXPECTED_REVISION_OPS.contains(&op)
}

/// The result of `config.get` and `config.set` in protocol 3: the members of
/// protocol 2's and, for a setting that has a stored row, its `revision`. A
/// parent, and a setting at its default with no row, have none, so a change that
/// names an `expected_revision` for one is stale.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConfigValue3 {
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<Revision>,
}

/// An entity object with its `revision`: the entity's own fields and one more,
/// `revision`, in the same object. Built by hand rather than with `flatten`,
/// because the closed argument and result structs of this crate refuse it.
///
/// An entity that already has a field called `revision` cannot be wrapped: both
/// directions refuse it rather than let one value shadow the other.
#[derive(Debug, Clone, PartialEq)]
pub struct Versioned<T> {
    pub entity: T,
    pub revision: Revision,
}

impl<T: Serialize> Serialize for Versioned<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Value::Object(mut object) =
            serde_json::to_value(&self.entity).map_err(ser::Error::custom)?
        else {
            return Err(ser::Error::custom("a versioned entity is a JSON object"));
        };
        if object.contains_key("revision") {
            return Err(ser::Error::custom(
                "the entity already has a revision field",
            ));
        }
        object.insert("revision".into(), Value::from(self.revision.get()));
        object.serialize(serializer)
    }
}

impl<'de, T: de::DeserializeOwned> Deserialize<'de> for Versioned<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut object = Map::deserialize(deserializer)?;
        let revision = object
            .remove("revision")
            .ok_or_else(|| de::Error::missing_field("revision"))?;
        let revision = Revision::deserialize(revision).map_err(de::Error::custom)?;
        let entity = serde_json::from_value(Value::Object(object)).map_err(de::Error::custom)?;
        Ok(Versioned { entity, revision })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ops::{CATALOGUE, OpClass};
    use crate::v3::FUTURE_OPERATIONS;

    #[test]
    fn a_revision_is_a_positive_integer() {
        assert_eq!(serde_json::from_str::<Revision>("1").unwrap().get(), 1);
        assert_eq!(
            serde_json::from_str::<Revision>("18446744073709551615")
                .unwrap()
                .get(),
            u64::MAX
        );
        for bad in [
            "0",
            "-1",
            "1.0",
            "1.5",
            "\"1\"",
            "null",
            "true",
            "18446744073709551616",
        ] {
            assert!(serde_json::from_str::<Revision>(bad).is_err(), "{bad}");
        }
        assert_eq!(Revision::new(0), None);
    }

    #[test]
    fn expected_revision_is_only_for_changes_of_one_entity() {
        for name in EXPECTED_REVISION_OPS {
            let class = CATALOGUE
                .iter()
                .chain(FUTURE_OPERATIONS.iter())
                .find(|(n, _)| n == name)
                .unwrap_or_else(|| panic!("{name} is not in the catalogue"))
                .1;
            assert!(
                matches!(class, OpClass::Mutate | OpClass::Destructive),
                "{name} is {class:?}"
            );
            assert!(!name.ends_with(".create"), "{name}");
        }
        let mut seen = EXPECTED_REVISION_OPS.to_vec();
        seen.sort();
        seen.dedup();
        assert_eq!(
            seen.len(),
            EXPECTED_REVISION_OPS.len(),
            "a name is listed twice"
        );
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Thing {
        id: String,
        n: u32,
    }

    #[test]
    fn a_versioned_entity_is_its_fields_plus_revision() {
        let v = Versioned {
            entity: Thing {
                id: "a".into(),
                n: 7,
            },
            revision: Revision::new(3).unwrap(),
        };
        let json = serde_json::to_string(&v).unwrap();
        assert_eq!(json, r#"{"id":"a","n":7,"revision":3}"#);
        assert_eq!(serde_json::from_str::<Versioned<Thing>>(&json).unwrap(), v);
    }

    #[test]
    fn a_versioned_entity_without_a_valid_revision_is_refused() {
        for bad in [
            r#"{"id":"a","n":7}"#,
            r#"{"id":"a","n":7,"revision":0}"#,
            r#"{"id":"a","n":7,"revision":"3"}"#,
            r#"{"id":"a","n":7,"revision":null}"#,
            r#"[1]"#,
        ] {
            assert!(
                serde_json::from_str::<Versioned<Thing>>(bad).is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn an_entity_with_its_own_revision_field_is_not_wrapped() {
        #[derive(Serialize)]
        struct Clash {
            revision: u32,
        }
        let v = Versioned {
            entity: Clash { revision: 9 },
            revision: Revision::ONE_FOR_TEST,
        };
        assert!(serde_json::to_string(&v).is_err());
    }

    impl Revision {
        const ONE_FOR_TEST: Revision = Revision(NonZeroU64::MIN);
    }
}
