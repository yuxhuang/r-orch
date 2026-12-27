//! The request frame of protocol 3 and its codec (spec R45, R48, R49, R134).
//!
//! `{"id":1,"key":"…","req":{"op":"task.assign","args":{…,"expected_revision":3}}}`
//!
//! The protocol-2 argument structs are closed and stay as they are. This codec
//! lifts the protocol-3 additions out of `args` before the typed decode and puts
//! them back when it encodes:
//!
//! - `key`, a frame field (never part of the arguments or of their hash);
//! - `expected_revision`, in the `args` of the operations in
//!   [`EXPECTED_REVISION_OPS`](super::revision::EXPECTED_REVISION_OPS);
//! - `limit`, `cursor`, `sort` and `with_count`, in the `args` of the operations
//!   in [`PAGED_OPS`](super::page::PAGED_OPS). For `run.list` the page `limit`
//!   replaces the protocol-2 `limit` of that operation;
//! - `agent_limit` and `base_agent_limit_source`, in the `args` of
//!   `config.definition.apply` (see [`super::config_definition`]).
//!
//! Everything else still goes through the closed structs, so an unknown field,
//! a duplicate field and an oversize value are refused exactly as before. A field
//! at the top of `args` that appears twice is refused here too, which a pass
//! through `serde_json::Value` would not do.
//!
//! The boundary is [`RequestFrame3::decode`] (and [`RequestFrame3::parse`] for a
//! `&str`): it holds the frame to the byte and depth limits of the transport,
//! reads only objects (never serde's positional form of a struct from an array),
//! and answers a fixed [`RequestError`] that names the rule and never the
//! content. The `Deserialize` impl follows the same rules for a caller that
//! reaches the frame through `ndjson::decode` or `serde_json` directly.

use super::config_definition::{self, AgentLimitArgs};
use super::key::{CREDENTIAL_OPERATIONS, KeyRule, RequestKey, key_rule};
use super::page::{Cursor, PageArgs, PageError, Sort, sorts_of};
use super::revision::{Revision, accepts_expected_revision};
use crate::frame::{MAX_DEPTH, MAX_FRAME_BYTES, RequestId};
use crate::ndjson::check_depth;
use crate::ops::Request;
use serde::de::{self, Deserializer, MapAccess, Visitor};
use serde::ser::{self, Serializer};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;
use std::collections::HashSet;
use std::fmt;

/// Why a request of protocol 3 is refused. The text is fixed: it never echoes
/// request content.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RequestError {
    #[error("a request is an object with `op` and `args`")]
    Shape,
    #[error("an argument appears twice")]
    DuplicateField,
    #[error("a request key cannot be used with this operation")]
    KeyRefused,
    #[error("this operation does not take expected_revision")]
    ExpectedRevisionNotAccepted,
    #[error("expected_revision is a positive integer")]
    ExpectedRevision,
    #[error("this operation is not a paged list")]
    NotPaged,
    #[error("limit must be an integer of 1 to 1000")]
    Limit,
    #[error("cursor is a string of 1 to 512 bytes")]
    Cursor,
    #[error("sort is not one this list offers")]
    Sort,
    #[error("with_count is true or false")]
    WithCount,
    #[error("arguments do not match the operation")]
    Arguments,
    #[error("run.list takes its limit as a page limit; set the page, not the argument")]
    AmbiguousLimit,
    #[error("run.list sorts by attempt only for the runs of one task: name task_id")]
    SortNeedsTask,
    #[error("a request frame is at most {MAX_FRAME_BYTES} bytes")]
    TooLarge,
    #[error("a request frame nests at most {MAX_DEPTH} deep")]
    TooDeep,
}

/// One request frame of protocol 3.
#[derive(Debug, Clone, PartialEq)]
pub struct RequestFrame3 {
    pub id: RequestId,
    /// The key as the client sent it. Use [`RequestFrame3::effective_key`].
    pub key: Option<RequestKey>,
    /// The operation and its protocol-2 arguments, without the additions above.
    pub req: Request,
    pub expected_revision: Option<Revision>,
    /// Always `Some` for a paged list when decoded, with the defaults filled in.
    pub page: Option<PageArgs>,
    /// Empty for every operation but `config.definition.apply`.
    pub agent_limit: AgentLimitArgs,
}

impl RequestFrame3 {
    /// The key when it applies to this operation: [`KeyRule::Applies`]. A key on
    /// a read, a control or an excluded operation is carried and ignored.
    pub fn effective_key(&self) -> Option<&RequestKey> {
        match key_rule(self.req.name(), self.req.class()) {
            KeyRule::Applies => self.key.as_ref(),
            KeyRule::Ignored | KeyRule::Refused => None,
        }
    }
}

/// The outer object of a frame. Read from a map only: serde's derived struct
/// would also accept a JSON array in field order, and would put the name of an
/// unknown member in its error.
struct FrameWire {
    id: RequestId,
    key: Option<RequestKey>,
    req: Box<RawValue>,
}

/// `req`, read the same way.
struct ReqWire {
    op: String,
    args: Box<RawValue>,
}

/// Every error of the two envelopes is the same fixed one, so none can carry
/// what the sender wrote.
fn envelope_error<E: de::Error>() -> E {
    E::custom(RequestError::Shape)
}

impl<'de> Deserialize<'de> for FrameWire {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = FrameWire;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a request frame object")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<FrameWire, A::Error> {
                let (mut id, mut key, mut req) = (None, None, None);
                while let Some(name) = map.next_key::<String>().map_err(|_| envelope_error())? {
                    match name.as_str() {
                        "id" if id.is_none() => {
                            id = Some(
                                map.next_value::<RequestId>()
                                    .map_err(|_| envelope_error())?,
                            );
                        }
                        "key" if key.is_none() => {
                            key = Some(
                                map.next_value::<Option<RequestKey>>()
                                    .map_err(|_| envelope_error())?,
                            );
                        }
                        "req" if req.is_none() => {
                            req = Some(
                                map.next_value::<Box<RawValue>>()
                                    .map_err(|_| envelope_error())?,
                            );
                        }
                        // An unknown member, or one that appears twice.
                        _ => return Err(envelope_error()),
                    }
                }
                match (id, req) {
                    (Some(id), Some(req)) => Ok(FrameWire {
                        id,
                        key: key.flatten(),
                        req,
                    }),
                    _ => Err(envelope_error()),
                }
            }
        }
        deserializer
            .deserialize_map(V)
            .map_err(|_| envelope_error())
    }
}

impl<'de> Deserialize<'de> for ReqWire {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = ReqWire;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a request object")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<ReqWire, A::Error> {
                let (mut op, mut args) = (None, None);
                while let Some(name) = map.next_key::<String>().map_err(|_| envelope_error())? {
                    match name.as_str() {
                        "op" if op.is_none() => {
                            op = Some(map.next_value::<String>().map_err(|_| envelope_error())?);
                        }
                        "args" if args.is_none() => {
                            args = Some(
                                map.next_value::<Box<RawValue>>()
                                    .map_err(|_| envelope_error())?,
                            );
                        }
                        _ => return Err(envelope_error()),
                    }
                }
                match (op, args) {
                    (Some(op), Some(args)) => Ok(ReqWire { op, args }),
                    _ => Err(envelope_error()),
                }
            }
        }
        deserializer
            .deserialize_map(V)
            .map_err(|_| envelope_error())
    }
}

/// The top-level members of an object in order, refusing a repeated name.
struct Members(Vec<(String, Box<RawValue>)>);

impl<'de> Deserialize<'de> for Members {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Members;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an object")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Members, A::Error> {
                let mut seen = HashSet::new();
                let mut members = Vec::new();
                while let Some(name) = map.next_key::<String>()? {
                    if !seen.insert(name.clone()) {
                        return Err(de::Error::custom("duplicate field"));
                    }
                    members.push((name, map.next_value::<Box<RawValue>>()?));
                }
                Ok(Members(members))
            }
        }
        deserializer.deserialize_map(V)
    }
}

fn take(members: &mut Vec<(String, Box<RawValue>)>, name: &str) -> Option<Box<RawValue>> {
    let at = members.iter().position(|(n, _)| n == name)?;
    Some(members.remove(at).1)
}

/// `null` is an absent optional, as it is for a protocol-2 `Option` field.
fn present(raw: Option<Box<RawValue>>) -> Option<Box<RawValue>> {
    raw.filter(|raw| raw.get() != "null")
}

/// An absent or `null` member of a closed set of names.
fn named<T: de::DeserializeOwned>(raw: Option<Box<RawValue>>) -> Result<Option<T>, RequestError> {
    present(raw)
        .map(|raw| serde_json::from_str(raw.get()).map_err(|_| RequestError::Arguments))
        .transpose()
}

type DecodedArgs = (Request, Option<Revision>, Option<PageArgs>, AgentLimitArgs);

fn decode_args(op: &str, args: &RawValue) -> Result<DecodedArgs, RequestError> {
    let Members(mut members) = serde_json::from_str(args.get()).map_err(|error| {
        if error.to_string().starts_with("duplicate field") {
            RequestError::DuplicateField
        } else {
            RequestError::Shape
        }
    })?;

    let expected_revision = match (
        accepts_expected_revision(op),
        take(&mut members, "expected_revision"),
    ) {
        (_, None) => None,
        (true, raw) => match present(raw) {
            None => None,
            Some(raw) => Some(
                serde_json::from_str::<Revision>(raw.get())
                    .map_err(|_| RequestError::ExpectedRevision)?,
            ),
        },
        (false, Some(_)) => return Err(RequestError::ExpectedRevisionNotAccepted),
    };

    let page = if sorts_of(op).is_some() {
        let limit = present(take(&mut members, "limit"))
            .map(|raw| serde_json::from_str::<u64>(raw.get()).map_err(|_| RequestError::Limit))
            .transpose()?;
        let cursor = present(take(&mut members, "cursor"))
            .map(|raw| serde_json::from_str::<Cursor>(raw.get()).map_err(|_| RequestError::Cursor))
            .transpose()?;
        let sort = present(take(&mut members, "sort"))
            .map(|raw| serde_json::from_str::<Sort>(raw.get()).map_err(|_| RequestError::Sort))
            .transpose()?;
        let with_count = present(take(&mut members, "with_count"))
            .map(|raw| serde_json::from_str::<bool>(raw.get()).map_err(|_| RequestError::WithCount))
            .transpose()?
            .unwrap_or(false);
        Some(
            PageArgs::check(op, limit, cursor, sort, with_count).map_err(|error| match error {
                PageError::Limit => RequestError::Limit,
                PageError::Sort { .. } => RequestError::Sort,
                PageError::NotPaged { .. } => RequestError::NotPaged,
            })?,
        )
    } else {
        None
    };

    let agent_limit = if op == config_definition::OP {
        AgentLimitArgs {
            wish: named(take(&mut members, "agent_limit"))?,
            base_source: named(take(&mut members, "base_agent_limit_source"))?,
        }
    } else {
        AgentLimitArgs::default()
    };

    // Rebuild `args` from the members that are left and decode it with the
    // closed protocol-2 struct, which refuses what it does not know.
    let mut text = String::from("{");
    for (at, (name, raw)) in members.iter().enumerate() {
        if at > 0 {
            text.push(',');
        }
        text.push_str(&serde_json::to_string(name).map_err(|_| RequestError::Shape)?);
        text.push(':');
        text.push_str(raw.get());
    }
    text.push('}');
    let name = serde_json::to_string(op).map_err(|_| RequestError::Shape)?;
    let request = serde_json::from_str::<Request>(&format!(r#"{{"op":{name},"args":{text}}}"#))
        .map_err(|_| RequestError::Arguments)?;
    if let Some(page) = &page {
        check_sort_scope(&request, page)?;
    }
    Ok((request, expected_revision, page, agent_limit))
}

/// `Sort::Attempt` is the numeric attempt order of the runs of one task (spec
/// "Run and goal default order"): the port offers it for a run list whose filter
/// names a task, with or without an agent, and refuses it for any other. The
/// codec holds a request to that on decode and on encode, so the refusal does not
/// first reach storage.
fn check_sort_scope(request: &Request, page: &PageArgs) -> Result<(), RequestError> {
    match (request, page.sort) {
        (Request::RunList(args), Sort::Attempt) if args.task_id.is_none() => {
            Err(RequestError::SortNeedsTask)
        }
        _ => Ok(()),
    }
}

impl RequestFrame3 {
    /// Decode one frame line. Errors name the rule and never echo content.
    pub fn parse(line: &str) -> Result<Self, RequestError> {
        Self::decode(line.as_bytes())
    }

    /// [`RequestFrame3::parse`] with the list of credential operations given, so
    /// that a test can stand one in while the real list is empty (R134).
    pub fn parse_with(credential_operations: &[&str], line: &str) -> Result<Self, RequestError> {
        Self::decode_with(credential_operations, line.as_bytes())
    }

    /// Decode one frame from the bytes of a line, without its LF: the transport
    /// boundary. The line is at most [`MAX_FRAME_BYTES`], nests at most
    /// [`MAX_DEPTH`], and is one JSON object whose `req` is one too.
    pub fn decode(line: &[u8]) -> Result<Self, RequestError> {
        Self::decode_with(CREDENTIAL_OPERATIONS, line)
    }

    /// [`RequestFrame3::decode`] with the list of credential operations given.
    pub fn decode_with(credential_operations: &[&str], line: &[u8]) -> Result<Self, RequestError> {
        if line.len() > MAX_FRAME_BYTES {
            return Err(RequestError::TooLarge);
        }
        check_depth(line, MAX_DEPTH).map_err(|_| RequestError::TooDeep)?;
        let wire = serde_json::from_slice::<FrameWire>(line).map_err(|_| RequestError::Shape)?;
        Self::from_wire(credential_operations, wire)
    }

    fn from_wire(credential_operations: &[&str], wire: FrameWire) -> Result<Self, RequestError> {
        let ReqWire { op, args } =
            serde_json::from_str(wire.req.get()).map_err(|_| RequestError::Shape)?;
        let (req, expected_revision, page, agent_limit) = decode_args(&op, &args)?;
        if wire.key.is_some()
            && KeyRule::with_credential_operations(credential_operations, req.name(), req.class())
                == KeyRule::Refused
        {
            return Err(RequestError::KeyRefused);
        }
        Ok(RequestFrame3 {
            id: wire.id,
            key: wire.key,
            req,
            expected_revision,
            page,
            agent_limit,
        })
    }
}

impl<'de> Deserialize<'de> for RequestFrame3 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = FrameWire::deserialize(deserializer)?;
        Self::from_wire(CREDENTIAL_OPERATIONS, wire).map_err(de::Error::custom)
    }
}

impl Serialize for RequestFrame3 {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let name = self.req.name();
        let refuse = |error: RequestError| ser::Error::custom(error);
        if self.key.is_some() && key_rule(name, self.req.class()) == KeyRule::Refused {
            return Err(refuse(RequestError::KeyRefused));
        }
        let Value::Object(mut req) = serde_json::to_value(&self.req).map_err(ser::Error::custom)?
        else {
            return Err(refuse(RequestError::Shape));
        };
        let Some(Value::Object(args)) = req.get_mut("args") else {
            return Err(refuse(RequestError::Shape));
        };
        if let Some(revision) = self.expected_revision {
            if !accepts_expected_revision(name) {
                return Err(refuse(RequestError::ExpectedRevisionNotAccepted));
            }
            args.insert("expected_revision".into(), Value::from(revision.get()));
        }
        if self.agent_limit != AgentLimitArgs::default() && name != config_definition::OP {
            return Err(refuse(RequestError::Arguments));
        }
        if let Some(wish) = self.agent_limit.wish {
            let wish = serde_json::to_value(wish).map_err(ser::Error::custom)?;
            args.insert("agent_limit".into(), wish);
        }
        if let Some(source) = self.agent_limit.base_source {
            let source = serde_json::to_value(source).map_err(ser::Error::custom)?;
            args.insert("base_agent_limit_source".into(), source);
        }
        if self.page.is_some() && sorts_of(name).is_none() {
            return Err(refuse(RequestError::NotPaged));
        }
        if sorts_of(name).is_some() {
            // The protocol-2 `limit` of `run.list` serializes as `null` when it is
            // absent, which is not a limit. A value is a legacy limit, and the page
            // limit is the only one protocol 3 has: refuse it, with a page or not.
            match args.remove("limit") {
                None | Some(Value::Null) => {}
                Some(_) => return Err(refuse(RequestError::AmbiguousLimit)),
            }
        }
        if let Some(page) = &self.page {
            check_sort_scope(&self.req, page).map_err(refuse)?;
            PageArgs::check(
                name,
                Some(u64::from(page.limit)),
                page.cursor.clone(),
                Some(page.sort),
                page.with_count,
            )
            .map_err(|_| refuse(RequestError::Sort))?;
            args.insert("limit".into(), Value::from(page.limit));
            if let Some(cursor) = &page.cursor {
                args.insert("cursor".into(), Value::from(cursor.as_str()));
            }
            args.insert(
                "sort".into(),
                serde_json::to_value(page.sort).map_err(ser::Error::custom)?,
            );
            if page.with_count {
                args.insert("with_count".into(), Value::Bool(true));
            }
        }
        let mut frame = serde_json::Map::new();
        frame.insert("id".into(), Value::from(self.id.0.get()));
        if let Some(key) = &self.key {
            frame.insert("key".into(), Value::from(key.as_str()));
        }
        frame.insert("req".into(), Value::Object(req));
        Value::Object(frame).serialize(serializer)
    }
}
