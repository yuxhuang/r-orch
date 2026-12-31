//! Protocol 3, **inactive** (SQLite storage spec R45 to R51 and R134; plan T17).
//!
//! Nothing here is on the wire yet. [`crate::LOCAL_PROTOCOL`] is still 2, the
//! daemon still decodes [`crate::frame::RequestFrame`], and no operation, argument
//! struct or result type of protocol 2 changes. This module is the contract that
//! the activation (plan T24) switches on: the pieces that do not need a SQLite
//! daemon to be specified and tested.
//!
//! - [`key`]: the request key of a request frame, and the table that says which
//!   operations take one, which are never resent and which never may have one
//!   (R45, R134).
//! - [`revision`]: the `revision` an entity carries and the `expected_revision` a
//!   change may name (R48).
//! - [`page`]: `limit`, `cursor`, `sort` and `with_count` in, `items`,
//!   `next_cursor` and `total` out (R49), and the one refusal a walker restarts on.
//! - [`request`]: the request frame of protocol 3 and the codec that maps it onto
//!   the closed protocol-2 [`crate::ops::Request`] without touching its structs.
//! - [`response`]: the terminal `ok` frame with `replayed` and `result_truncated`
//!   (R47), and the `err` frame that reads all sixteen error codes (R51).
//!
//! The four new error codes (R51) are in [`crate::error::ErrorCode`]: a daemon of
//! protocol 2 never emits them, and the frame of protocol 2 refuses them on
//! decode, so adding them does not change the active wire.
//!
//! The live decoder accepts none of the planned operations in
//! [`FUTURE_OPERATIONS`]. Some have standalone message formats for later use.

pub mod attention;
pub mod bootstrap;
pub mod config_definition;
pub mod daemon_status;
pub mod db_backup;
pub mod db_export;
pub mod db_prune;
pub mod db_query;
pub mod db_status;
pub mod db_verify;
pub mod doctor_run;
pub mod key;
pub mod metrics_get;
pub mod page;
pub mod policy;
pub mod request;
pub mod response;
pub mod revision;
pub mod storage_health;
pub mod time;

use crate::ops::OpClass;
use serde::Deserialize;
use serde::de::{self, Deserializer, MapAccess, Visitor, value::MapAccessDeserializer};
use serde_json::value::RawValue;
use std::fmt;
use std::marker::PhantomData;

/// A standalone read envelope. The operation decoder selects its only name.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StandaloneFrame<'a> {
    id: crate::frame::RequestId,
    #[serde(borrow, deserialize_with = "deserialize_object")]
    req: StandaloneRequest<'a>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StandaloneRequest<'a> {
    #[serde(borrow)]
    op: std::borrow::Cow<'a, str>,
    #[serde(borrow)]
    args: &'a RawValue,
}

fn decode_standalone<T: de::DeserializeOwned>(
    line: &[u8],
    op: &str,
) -> Result<(crate::frame::RequestId, T), request::RequestError> {
    use crate::frame::{MAX_DEPTH, MAX_FRAME_BYTES};
    use request::RequestError;

    if line.len() > MAX_FRAME_BYTES {
        return Err(RequestError::TooLarge);
    }
    crate::ndjson::check_depth(line, MAX_DEPTH).map_err(|_| RequestError::TooDeep)?;
    let mut decoder = serde_json::Deserializer::from_slice(line);
    let frame: StandaloneFrame =
        deserialize_object(&mut decoder).map_err(|_| RequestError::Shape)?;
    decoder.end().map_err(|_| RequestError::Shape)?;
    if frame.req.op != op {
        return Err(RequestError::Arguments);
    }
    let mut decoder = serde_json::Deserializer::from_str(frame.req.args.get());
    let args = deserialize_object(&mut decoder).map_err(|_| RequestError::Arguments)?;
    Ok((frame.id, args))
}

// Derived structs also accept positional arrays. The standalone JSON formats
// use objects so each field must be supplied by name.
fn deserialize_object<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<T, D::Error> {
    struct Object<T>(PhantomData<T>);

    impl<'de, T: Deserialize<'de>> Visitor<'de> for Object<T> {
        type Value = T;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("an object")
        }

        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
            T::deserialize(MapAccessDeserializer::new(map))
        }
    }

    deserializer.deserialize_map(Object(PhantomData))
}

/// The protocol revision that activation will make [`crate::LOCAL_PROTOCOL`]
/// (spec R50). Until then the two differ on purpose, and the test
/// `local_protocol_is_still_2_until_activation` is the tripwire that the
/// activating change must delete.
///
/// The non-default `skew-seam` test feature can override this revision at
/// build time through `ORCH_SEAM_V3_PROTOCOL`.
pub const PROTOCOL: u32 = {
    let protocol = 3;
    #[cfg(feature = "skew-seam")]
    let protocol = match option_env!("ORCH_SEAM_V3_PROTOCOL") {
        Some(raw) => crate::seam_protocol(Some(raw)),
        None => protocol,
    };
    protocol
};

/// The twelve operations that protocol 3 adds (spec "Protocol 3 and errors"),
/// with the class the spec gives them. Naming the dormant operations here
/// lets the request-key, revision and paging rules be tested against the entire
/// planned catalogue.
pub const FUTURE_OPERATIONS: [(&str, OpClass); 12] = [
    ("db.status", OpClass::Read),
    ("db.verify", OpClass::Read),
    ("db.query", OpClass::Read),
    ("metrics.get", OpClass::Read),
    ("attention.list", OpClass::Read),
    ("attention.get", OpClass::Read),
    ("policy.get", OpClass::Read),
    ("db.backup", OpClass::Mutate),
    ("db.export", OpClass::Mutate),
    ("attention.ack", OpClass::Mutate),
    ("policy.set", OpClass::Mutate),
    ("db.prune", OpClass::Destructive),
];

/// The class of an operation of protocol 2 or of the planned twelve.
pub fn class_of(op: &str) -> Option<OpClass> {
    crate::ops::CATALOGUE
        .iter()
        .chain(FUTURE_OPERATIONS.iter())
        .find(|(name, _)| *name == op)
        .map(|(_, class)| *class)
}

#[cfg(test)]
mod protocol_tests {
    #[test]
    fn only_the_skew_feature_can_override_the_native_protocol() {
        let override_value = option_env!("ORCH_SEAM_V3_PROTOCOL");
        let expected = if cfg!(feature = "skew-seam") {
            override_value.map_or(3, |raw| raw.parse().expect("numeric protocol revision"))
        } else {
            3
        };
        assert_eq!(super::PROTOCOL, expected);
    }
}
