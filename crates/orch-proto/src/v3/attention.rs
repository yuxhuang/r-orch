//! Inactive T19 reads for the three kinds in the attention store.
//! Before serving either read, admit retry-deletion facts. The caller must
//! authorize the session and use its storage scope, and evaluate restart debt
//! for the header of every list reply. The empty scope selects daemon-wide
//! disk findings.

use super::page::{Cursor, MAX_LIMIT, PageArgs, Sort};
use super::request::RequestError;
use super::revision::Revision;
use super::{decode_standalone, deserialize_object};
use crate::bounded::BoundedVec;
use crate::frame::{MAX_DEPTH, MAX_FRAME_BYTES, RequestId};
use serde::{Deserialize, Deserializer, Serialize, de};

pub const LIST_OP: &str = "attention.list";
pub const GET_OP: &str = "attention.get";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "u64")]
pub struct AttentionId(u64);

impl TryFrom<u64> for AttentionId {
    type Error = &'static str;

    fn try_from(id: u64) -> Result<Self, Self::Error> {
        if (1..=i64::MAX as u64).contains(&id) {
            Ok(Self(id))
        } else {
            Err("invalid attention id")
        }
    }
}

impl AttentionId {
    pub fn get(self) -> u64 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Filter {
    All,
    #[default]
    Open,
    Resolved,
}

impl Filter {
    fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Open => "open",
            Self::Resolved => "resolved",
        }
    }

    fn matches(self, item: &AttentionItem) -> bool {
        match self {
            Self::All => true,
            Self::Open => item.resolution.is_none(),
            Self::Resolved => item.resolution.is_some(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttentionListArgs {
    #[serde(default)]
    pub filter: Filter,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<Cursor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sort: Option<Sort>,
    #[serde(default)]
    pub with_count: bool,
}

impl AttentionListArgs {
    pub fn page_args(&self) -> Result<PageArgs, super::page::PageError> {
        PageArgs::check(
            LIST_OP,
            self.limit,
            self.cursor.clone(),
            self.sort,
            self.with_count,
        )
    }

    /// Check before opening the scoped snapshot. The cursor only supplies a
    /// position. The session supplies scope and the request supplies the filter.
    pub fn resume_after(&self, project: &str) -> Result<Option<AttentionId>, AttentionError> {
        check_scope(project)?;
        self.cursor
            .as_ref()
            .map(|cursor| cursor_after(cursor, project, self.filter))
            .transpose()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttentionGetArgs {
    pub id: AttentionId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "op", content = "args")]
pub enum AttentionRequest {
    #[serde(rename = "attention.list")]
    List(AttentionListArgs),
    #[serde(rename = "attention.get")]
    Get(AttentionGetArgs),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AttentionFrame {
    pub id: RequestId,
    pub req: AttentionRequest,
}

impl AttentionFrame {
    pub fn decode_list(line: &[u8]) -> Result<Self, RequestError> {
        let (id, args): (_, AttentionListArgs) = decode_standalone(line, LIST_OP)?;
        args.page_args().map_err(|_| RequestError::Arguments)?;
        Ok(Self {
            id,
            req: AttentionRequest::List(args),
        })
    }

    pub fn decode_get(line: &[u8]) -> Result<Self, RequestError> {
        let (id, args) = decode_standalone(line, GET_OP)?;
        Ok(Self {
            id,
            req: AttentionRequest::Get(args),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AttentionError {
    #[error("attention result exceeds frame limit")]
    TooLarge,
    #[error("attention result exceeds nesting limit")]
    TooDeep,
    #[error("invalid attention result")]
    Result,
    #[error("invalid attention scope")]
    Scope,
    #[error("invalid cursor")]
    Cursor,
}

fn check_scope(project: &str) -> Result<(), AttentionError> {
    if !project.is_empty() && !is_diagnostic_id(project) {
        return Err(AttentionError::Scope);
    }
    Ok(())
}

/// Build a continuation from a scoped snapshot's last row when more rows
/// remain. Clients treat the value as opaque and send it back unchanged.
pub fn continuation(
    project: &str,
    filter: Filter,
    last: AttentionId,
) -> Result<Cursor, AttentionError> {
    check_scope(project)?;
    if last.get() == i64::MAX as u64 {
        return Err(AttentionError::Cursor);
    }
    Cursor::new(format!(
        "attention:{}:{project}:{}",
        filter.as_str(),
        last.get()
    ))
    .ok_or(AttentionError::Cursor)
}

fn cursor_after(
    cursor: &Cursor,
    project: &str,
    filter: Filter,
) -> Result<AttentionId, AttentionError> {
    let (_, text) = cursor
        .as_str()
        .rsplit_once(':')
        .ok_or(AttentionError::Cursor)?;
    let id = text
        .parse::<u64>()
        .ok()
        .and_then(|id| AttentionId::try_from(id).ok())
        .ok_or(AttentionError::Cursor)?;
    if continuation(project, filter, id)?.eq(cursor) {
        Ok(id)
    } else {
        Err(AttentionError::Cursor)
    }
}

fn is_diagnostic_id(text: &str) -> bool {
    (1..=128).contains(&text.len())
        && text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

/// The identifier alphabet and byte limit of the attention store (R131).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct DiagnosticId(String);

impl DiagnosticId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for DiagnosticId {
    type Error = &'static str;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        if is_diagnostic_id(&text) {
            Ok(Self(text))
        } else {
            Err("invalid attention diagnostic id")
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DiskSubject {
    DataDirectory {},
    ProjectWorkspaces { project: DiagnosticId },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct Lineage(String);

impl Lineage {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for Lineage {
    type Error = &'static str;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        if text.len() == 32
            && text
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
        {
            Ok(Self(text))
        } else {
            Err("invalid attention lineage")
        }
    }
}

/// Only daemon-derived facts cross the wire. Presentation prose is fixed by
/// kind and is supplied by the consumer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AttentionFacts {
    DiskFloor {
        #[serde(deserialize_with = "deserialize_object")]
        subject: DiskSubject,
        free_bytes: u64,
        floor_bytes: u64,
    },
    DispatchOffWithWork {
        waiting_tasks: u64,
        oldest_waiting_at: i64,
    },
    StrandedLease {
        run: DiagnosticId,
        task: DiagnosticId,
        lineage: Lineage,
        epoch: u64,
        task_in_progress: bool,
        agent_busy: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Acknowledgement {
    pub identity: DiagnosticId,
    pub at: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResolutionReason {
    DiskSpaceRecovered,
    DispatchEnabled,
    NoDispatchableWork,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Resolution {
    pub reason: ResolutionReason,
    pub at: i64,
}

#[derive(Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
struct Object<T>(#[serde(deserialize_with = "deserialize_object")] T);

fn nullable_object<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    // These fields are present in every row. Null represents no transition.
    Option::<Object<T>>::deserialize(deserializer).map(|object| object.map(|Object(value)| value))
}

/// A stored row projected into the inactive read format. Read one through the
/// checked get or list decoder, which binds it to the original query and the
/// session scope. A plain serde read would skip those checks, so there is none.
///
/// ```
/// fn reads<T: serde::de::DeserializeOwned>() {}
/// reads::<orch_proto::v3::attention::AttentionFacts>();
/// ```
///
/// ```compile_fail,E0277
/// fn reads<T: serde::de::DeserializeOwned>() {}
/// reads::<orch_proto::v3::attention::AttentionItem>();
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AttentionItem {
    pub id: AttentionId,
    pub facts: AttentionFacts,
    pub opened_at: i64,
    pub acknowledgement: Option<Acknowledgement>,
    pub resolution: Option<Resolution>,
    pub revision: Revision,
}

/// An [`AttentionItem`] as read, before any check.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ItemWire {
    id: AttentionId,
    #[serde(deserialize_with = "deserialize_object")]
    facts: AttentionFacts,
    opened_at: i64,
    #[serde(deserialize_with = "nullable_object")]
    acknowledgement: Option<Acknowledgement>,
    #[serde(deserialize_with = "nullable_object")]
    resolution: Option<Resolution>,
    revision: Revision,
}

impl From<ItemWire> for AttentionItem {
    fn from(wire: ItemWire) -> Self {
        Self {
            id: wire.id,
            facts: wire.facts,
            opened_at: wire.opened_at,
            acknowledgement: wire.acknowledgement,
            resolution: wire.resolution,
            revision: wire.revision,
        }
    }
}

impl AttentionItem {
    fn check(&self, project: &str) -> Result<(), AttentionError> {
        use ResolutionReason::*;

        let facts_match_scope = match &self.facts {
            AttentionFacts::DiskFloor {
                free_bytes,
                floor_bytes,
                ..
            } => project.is_empty() && free_bytes < floor_bytes && *floor_bytes <= i64::MAX as u64,
            AttentionFacts::DispatchOffWithWork {
                waiting_tasks,
                oldest_waiting_at,
            } => {
                !project.is_empty()
                    && (1..=i64::MAX as u64).contains(waiting_tasks)
                    && (0..=self.opened_at).contains(oldest_waiting_at)
            }
            AttentionFacts::StrandedLease {
                epoch,
                task_in_progress,
                agent_busy,
                ..
            } => {
                !project.is_empty()
                    && (1..=i64::MAX as u64).contains(epoch)
                    && (*task_in_progress || *agent_busy)
            }
        };
        if !facts_match_scope
            || self.opened_at < 0
            || self.revision.get() > i64::MAX as u64
            || self
                .acknowledgement
                .as_ref()
                .is_some_and(|ack| ack.at < self.opened_at)
        {
            return Err(AttentionError::Result);
        }
        if let Some(resolution) = &self.resolution
            && (resolution.at < self.opened_at
                || !matches!(
                    (&self.facts, resolution.reason),
                    (AttentionFacts::DiskFloor { .. }, DiskSpaceRecovered)
                        | (
                            AttentionFacts::DispatchOffWithWork { .. },
                            DispatchEnabled | NoDispatchableWork
                        )
                ))
        {
            return Err(AttentionError::Result);
        }
        Ok(())
    }

    /// Decode the get result with the original request and authorized scope.
    pub fn decode(
        line: &[u8],
        project: &str,
        args: AttentionGetArgs,
    ) -> Result<Self, AttentionError> {
        let item = Self::from(decode_result::<ItemWire>(line)?);
        item.check_get(project, args)?;
        Ok(item)
    }

    /// Encode the get result for the protocol-3 ok payload. Absent items use
    /// the ordinary not-found error frame.
    pub fn encode(&self, project: &str, args: AttentionGetArgs) -> Result<Vec<u8>, AttentionError> {
        self.check_get(project, args)?;
        encode_result(self)
    }

    fn check_get(&self, project: &str, args: AttentionGetArgs) -> Result<(), AttentionError> {
        check_scope(project)?;
        if self.id != args.id {
            return Err(AttentionError::Result);
        }
        self.check(project)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", try_from = "String")]
pub enum AdmissionReason {
    RestartRecovery,
}

impl TryFrom<String> for AdmissionReason {
    type Error = &'static str;

    // A derived unit variant would also read `{"restart_recovery":null}`.
    fn try_from(text: String) -> Result<Self, Self::Error> {
        if text == "restart_recovery" {
            Ok(Self::RestartRecovery)
        } else {
            Err("invalid attention admission reason")
        }
    }
}

/// The list reply's header while restart debt is open. It is not a row: items,
/// count, order, filter and cursor do not depend on it.
///
/// ```compile_fail,E0277
/// fn reads<T: serde::de::DeserializeOwned>() {}
/// reads::<orch_proto::v3::attention::Admission>();
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Admission {
    pub reason: AdmissionReason,
    /// The daemon's total of unresolved restart obligations, from 1 to
    /// `i64::MAX`.
    pub unresolved: u64,
}

/// An [`Admission`] as read, before any check.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AdmissionWire {
    reason: AdmissionReason,
    unresolved: u64,
}

// Only an omitted header means none, so a present one must be an object.
fn present_admission<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Admission>, D::Error> {
    deserialize_object(deserializer)
        .map(|AdmissionWire { reason, unresolved }| Some(Admission { reason, unresolved }))
}

/// One page of rows. [`AttentionListResult::decode`] is the only way to read
/// one, as for [`AttentionItem`].
///
/// ```compile_fail,E0277
/// fn reads<T: serde::de::DeserializeOwned>() {}
/// reads::<orch_proto::v3::attention::AttentionListResult>();
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AttentionListResult {
    pub items: BoundedVec<AttentionItem, { MAX_LIMIT as usize }>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<Cursor>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total: Option<u64>,
    /// Send `None` only after reading the debt and finding it settled. A
    /// caller that cannot read it fails the request instead. On decode, `None`
    /// proves no settlement: a reply from before the header omits it too.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub admission: Option<Admission>,
}

/// An [`AttentionListResult`] as read, before any check.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListWire {
    #[serde(deserialize_with = "deserialize_items")]
    items: BoundedVec<AttentionItem, { MAX_LIMIT as usize }>,
    #[serde(default)]
    next_cursor: Option<Cursor>,
    #[serde(default)]
    total: Option<u64>,
    #[serde(default, deserialize_with = "present_admission")]
    admission: Option<Admission>,
}

fn deserialize_items<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<BoundedVec<AttentionItem, { MAX_LIMIT as usize }>, D::Error> {
    let items = BoundedVec::<Object<ItemWire>, { MAX_LIMIT as usize }>::deserialize(deserializer)?;
    let items = items
        .into_inner()
        .into_iter()
        .map(|Object(item)| AttentionItem::from(item))
        .collect();
    BoundedVec::new(items).map_err(de::Error::custom)
}

impl AttentionListResult {
    pub fn decode(
        line: &[u8],
        project: &str,
        args: &AttentionListArgs,
    ) -> Result<Self, AttentionError> {
        let wire: ListWire = decode_result(line)?;
        let page = Self {
            items: wire.items,
            next_cursor: wire.next_cursor,
            total: wire.total,
            admission: wire.admission,
        };
        page.check(project, args)?;
        Ok(page)
    }

    pub fn encode(
        &self,
        project: &str,
        args: &AttentionListArgs,
    ) -> Result<Vec<u8>, AttentionError> {
        self.check(project, args)?;
        encode_result(self)
    }

    fn check(&self, project: &str, args: &AttentionListArgs) -> Result<(), AttentionError> {
        let requested = args.page_args().map_err(|_| AttentionError::Result)?;
        let start = args.resume_after(project)?;
        let len = self.items.len();
        if len > requested.limit as usize
            || self
                .admission
                .is_some_and(|debt| !(1..=i64::MAX as u64).contains(&debt.unresolved))
            || requested.with_count != self.total.is_some()
            || self.total.is_some_and(|total| {
                total > i64::MAX as u64
                    || total < len as u64
                    || (self.next_cursor.is_some() && total == len as u64)
                    || (start.is_none() && self.next_cursor.is_none() && total != len as u64)
            })
        {
            return Err(AttentionError::Result);
        }

        let mut last = start;
        for item in self.items.iter() {
            item.check(project)?;
            if last.is_some_and(|id| item.id <= id) || !args.filter.matches(item) {
                return Err(AttentionError::Result);
            }
            last = Some(item.id);
        }
        if let Some(cursor) = &self.next_cursor
            && (len != requested.limit as usize
                || Some(cursor_after(cursor, project, args.filter)?) != last)
        {
            return Err(AttentionError::Cursor);
        }
        Ok(())
    }
}

fn decode_result<T: de::DeserializeOwned>(line: &[u8]) -> Result<T, AttentionError> {
    if line.len() > MAX_FRAME_BYTES {
        return Err(AttentionError::TooLarge);
    }
    crate::ndjson::check_depth(line, MAX_DEPTH).map_err(|_| AttentionError::TooDeep)?;
    let mut decoder = serde_json::Deserializer::from_slice(line);
    let result = deserialize_object(&mut decoder).map_err(|_| AttentionError::Result)?;
    decoder.end().map_err(|_| AttentionError::Result)?;
    Ok(result)
}

fn encode_result<T: Serialize>(value: &T) -> Result<Vec<u8>, AttentionError> {
    let line = serde_json::to_vec(value).map_err(|_| AttentionError::Result)?;
    if line.len() > MAX_FRAME_BYTES {
        return Err(AttentionError::TooLarge);
    }
    Ok(line)
}
