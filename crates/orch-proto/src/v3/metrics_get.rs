//! Inactive `metrics.get` response: the last scheduler decision tick (R57, plan
//! T14) and the writer's and its log's figures (R126).
//! Only [`MetricsGetFrame::decode`] reads this standalone request.

use super::{decode_standalone, deserialize_object, request::RequestError};
use crate::frame::RequestId;
use serde::{Deserialize, Deserializer, Serialize};

pub const OP: &str = "metrics.get";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricsGetArgs {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "op", content = "args")]
pub enum MetricsGetRequest {
    #[serde(rename = "metrics.get")]
    Get(MetricsGetArgs),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct MetricsGetFrame {
    pub id: RequestId,
    pub req: MetricsGetRequest,
}

impl MetricsGetFrame {
    /// Decode a line without its LF. Errors describe the rule, not the input.
    pub fn decode(line: &[u8]) -> Result<Self, RequestError> {
        let (id, args) = decode_standalone(line, OP)?;
        Ok(Self {
            id,
            req: MetricsGetRequest::Get(args),
        })
    }
}

/// The monotonic time of the decision in seconds, under the metric name in O9.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "f64")]
pub struct TickSeconds(f64);

impl TryFrom<f64> for TickSeconds {
    type Error = &'static str;

    fn try_from(seconds: f64) -> Result<Self, Self::Error> {
        if seconds.is_finite() && !seconds.is_sign_negative() {
            Ok(Self(seconds))
        } else {
            Err("invalid scheduler tick duration")
        }
    }
}

impl TickSeconds {
    pub fn get(self) -> f64 {
        self.0
    }
}

/// A duration on the wire: a finite, non-negative number of seconds.
pub type CommitSeconds = TickSeconds;

/// A count for each nonterminal task status, including zero counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenTasks {
    pub todo: u64,
    pub in_progress: u64,
    pub retrying: u64,
    pub review: u64,
}

/// One tick's decision time and counts from that tick's input task view.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TickSample {
    pub scheduler_tick_seconds: TickSeconds,
    #[serde(deserialize_with = "deserialize_object")]
    pub scheduler_open_tasks: OpenTasks,
}

/// The sample is null until the first scheduler tick. An empty tick has a
/// sample with four zero counts. A manual launch leaves the sample alone.
///
/// Every member is on the wire. The three figures are not one instant.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct MetricsGetResult {
    pub last_tick: Option<TickSample>,
    /// The time inside `COMMIT` of the latest transaction known to have
    /// committed. `None`: none has since storage was opened.
    pub writer_commit_seconds: Option<CommitSeconds>,
    /// The log's backlog, not its length. `None`: nothing has reported it since
    /// open.
    pub wal_bytes: Option<u64>,
    /// The length of `orch.db-wal`. `None`: it could not be read. An absent log
    /// is not 0.
    pub wal_file_bytes: Option<u64>,
}

impl<'de> Deserialize<'de> for MetricsGetResult {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire<'a> {
            #[serde(borrow)]
            last_tick: &'a serde_json::value::RawValue,
            // Named deserializers make an absent member an error, not a null.
            #[serde(deserialize_with = "Option::deserialize")]
            writer_commit_seconds: Option<CommitSeconds>,
            #[serde(deserialize_with = "Option::deserialize")]
            wal_bytes: Option<u64>,
            #[serde(deserialize_with = "Option::deserialize")]
            wal_file_bytes: Option<u64>,
        }

        let wire: Wire<'_> = deserialize_object(deserializer)
            .map_err(|_| serde::de::Error::custom("invalid metrics report"))?;
        let last_tick = if wire.last_tick.get() == "null" {
            None
        } else {
            Some(
                deserialize_object(&mut serde_json::Deserializer::from_str(
                    wire.last_tick.get(),
                ))
                .map_err(|_| serde::de::Error::custom("invalid scheduler tick sample"))?,
            )
        };
        Ok(Self {
            last_tick,
            writer_commit_seconds: wire.writer_commit_seconds,
            wal_bytes: wire.wal_bytes,
            wal_file_bytes: wire.wal_file_bytes,
        })
    }
}
