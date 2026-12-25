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
//! Protocol 3 carries no operation of its own yet. The twelve planned operations
//! are only named, in [`FUTURE_OPERATIONS`], so that the rules above are checked
//! against them before their argument and result types exist.

pub mod db_export;
pub mod db_status;
pub mod key;
pub mod page;
pub mod request;
pub mod response;
pub mod revision;
pub mod time;

use crate::ops::OpClass;

/// The protocol revision that activation will make [`crate::LOCAL_PROTOCOL`]
/// (spec R50). Until then the two differ on purpose, and the test
/// `local_protocol_is_still_2_until_activation` is the tripwire that the
/// activating change must delete.
pub const PROTOCOL: u32 = 3;

/// The twelve operations that protocol 3 adds (spec "Protocol 3 and errors"),
/// with the class the spec gives them. They are planned, not implemented: their
/// argument and result types belong to the tasks that build them (T19 attention
/// and policy, T22 `db.*` and metrics, T23 backup and export). Naming them here
/// lets the request-key, revision and paging rules be tested against the whole
/// protocol-3 catalogue.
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
