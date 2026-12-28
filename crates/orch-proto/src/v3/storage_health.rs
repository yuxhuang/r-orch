//! Storage health on protocol 3, **inactive** (contract 4A; SQLite storage spec
//! R128, R129 and R140).
//!
//! The closed `health` member that three replies carry: `daemon.status`,
//! `status.get` and `doctor.run`. Nothing registers it on the wire. It holds
//! counts, times and fixed names, and no error text, id or path. Its encoding
//! stays under 4 KiB.
//!
//! A reply leaves the whole member out for a caller who may not see it, and
//! that absence never means healthy. Inside the member every key is required:
//! a `null` means what its field says, and an absent key does not decode.

use super::deserialize_object;
use serde::de::value::StringDeserializer;
use serde::de::{self, Deserializer};
use serde::{Deserialize, Serialize};

/// What the daemon can tell of its storage from memory. A refused report names
/// the rule and never the input.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StorageHealth {
    /// The latched failure, which only a restart ends. `null`: none is latched.
    pub writer: Option<WriterFailure>,
    /// Failed pooled reads in a row. `null`: fewer than three.
    pub pooled_read_failures: Option<u32>,
    /// `null`: the checkpoint job does not run in this daemon.
    pub checkpoint: Option<Checkpoint>,
    /// `null`: the counts could not be read in time. It is not zero.
    pub finishes: Option<Finishes>,
    pub last_tool_failure: ToolFailures,
}

impl<'de> Deserialize<'de> for StorageHealth {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // A derived struct would also read an array in field order, and serde's
        // error for an unknown name or field quotes it.
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            #[serde(deserialize_with = "nullable_object")]
            writer: Option<WriterFailure>,
            #[serde(deserialize_with = "Option::deserialize")]
            pooled_read_failures: Option<u32>,
            #[serde(deserialize_with = "nullable_object")]
            checkpoint: Option<Checkpoint>,
            #[serde(deserialize_with = "nullable_object")]
            finishes: Option<Finishes>,
            #[serde(deserialize_with = "deserialize_object")]
            last_tool_failure: ToolFailures,
        }

        let wire: Wire = deserialize_object(deserializer)
            .map_err(|_| de::Error::custom("invalid storage health report"))?;
        Ok(Self {
            writer: wire.writer,
            pooled_read_failures: wire.pooled_read_failures,
            checkpoint: wire.checkpoint,
            finishes: wire.finishes,
            last_tool_failure: wire.last_tool_failure,
        })
    }
}

/// The outer member of a reply: left out, or a whole report. It is never `null`.
pub(super) fn disclosed<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<StorageHealth>, D::Error> {
    StorageHealth::deserialize(deserializer).map(Some)
}

/// The first fatal observation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WriterFailure {
    /// The connection that saw it, which need not be the writer's.
    #[serde(deserialize_with = "deserialize_name")]
    pub connection: Connection,
    pub causes: Causes,
}

/// One fatal cause and the side of a rollback it came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WriterCause {
    #[serde(deserialize_with = "deserialize_name")]
    pub side: Side,
    #[serde(deserialize_with = "deserialize_name")]
    pub cause: Cause,
}

/// The fatal causes of one failure: each distinct pair once, in the order first
/// seen, and never none. The pairs are few, which bounds the report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Causes(Vec<WriterCause>);

impl Causes {
    /// A repeated pair says nothing more and is kept once. `None`: nothing was
    /// observed, so there is no failure to report.
    pub fn new(observed: impl IntoIterator<Item = WriterCause>) -> Option<Self> {
        let mut causes = Vec::new();
        for cause in observed {
            if !causes.contains(&cause) {
                causes.push(cause);
            }
        }
        (!causes.is_empty()).then_some(Self(causes))
    }

    pub fn as_slice(&self) -> &[WriterCause] {
        &self.0
    }
}

impl<'de> Deserialize<'de> for Causes {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let listed = Vec::<Object<WriterCause>>::deserialize(deserializer)?;
        let count = listed.len();
        Self::new(listed.into_iter().map(|Object(cause)| cause))
            .filter(|causes| causes.0.len() == count)
            .ok_or_else(|| de::Error::custom("not a list of distinct causes"))
    }
}

/// The kind of connection, as the failure state names it. An external artifact
/// never latches; it is named so that every source has one name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Connection {
    Writer,
    Reader,
    Checkpoint,
    Tool,
    Artifact,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    Operation,
    Rollback,
}

/// Why the failure state latched (R128, R140).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Cause {
    SqliteCorrupt,
    SqliteNotADatabase,
    ConsecutiveIoErrors,
    RetryWithoutCommit,
    SettlementFailed,
    LogicalCorruption,
    RollbackLeftTransactionOpen,
    SynchronousNotRestored,
}

/// What a running checkpoint job reports (R140). Each member ends when its
/// condition does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checkpoint {
    /// Calls in a row that ended busy or failed. `null`: fewer than three.
    #[serde(deserialize_with = "Option::deserialize")]
    pub failing_calls: Option<u32>,
    /// `null`: no backlog has stayed over its ceiling for long enough.
    #[serde(deserialize_with = "nullable_object")]
    pub backlog: Option<Backlog>,
}

/// A backlog of the log that stays over its ceiling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Backlog {
    pub bytes: u64,
    /// How long it has stayed over the ceiling, in milliseconds.
    pub over_ms: u64,
    /// The age of the oldest read in milliseconds. `null`: no read is open.
    #[serde(deserialize_with = "Option::deserialize")]
    pub oldest_read_ms: Option<u64>,
    /// How the last checkpoint call ended. `null`: there is no outcome yet.
    #[serde(deserialize_with = "nullable_name")]
    pub last_outcome: Option<CheckpointOutcome>,
}

/// The one outcome of a checkpoint call (R137).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckpointOutcome {
    CopiedAll,
    CopiedPart,
    NothingToCopy,
    HeldBack,
    Busy,
    Failed,
    Unknown,
}

/// What the owner of the finishes counts (R129).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Finishes {
    /// Finishes neither proven spooled nor committed.
    pub unspooled: u64,
    pub counter_exhausted: bool,
}

/// The last failure of each tool. `null`: none since its last success.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolFailures {
    #[serde(deserialize_with = "nullable_object")]
    pub backup: Option<ToolFailure>,
    #[serde(deserialize_with = "nullable_object")]
    pub export: Option<ToolFailure>,
    #[serde(deserialize_with = "nullable_object")]
    pub query: Option<ToolFailure>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolFailure {
    /// UTC milliseconds.
    pub at: i64,
    #[serde(deserialize_with = "deserialize_name")]
    pub code: ToolCode,
}

/// Why a backup, export or query failed: the engine's failure codes of all
/// three under one set of names. A refusal that is the caller's doing, or that
/// only says to wait, is not a failure and has no name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolCode {
    Unavailable,
    Generation,
    Project,
    Naming,
    Space,
    Measurement,
    Calculation,
    Parent,
    Unmeasured,
    TooLarge,
    Failed,
}

/// A nested value read from an object only.
#[derive(Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
struct Object<T>(#[serde(deserialize_with = "deserialize_object")] T);

/// A required key holding an object or `null`. Naming it in `deserialize_with`
/// is what makes an absent key an error.
fn nullable_object<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    Option::<Object<T>>::deserialize(deserializer).map(|object| object.map(|Object(value)| value))
}

/// A name from a string only: a derived unit variant would also read
/// `{"name":null}`.
fn deserialize_name<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<T, D::Error> {
    let name = String::deserialize(deserializer)?;
    T::deserialize(StringDeserializer::<D::Error>::new(name))
}

fn nullable_name<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    Option::<String>::deserialize(deserializer)?
        .map(|name| T::deserialize(StringDeserializer::<D::Error>::new(name)))
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    /// Every member holds a value.
    const POPULATED: &str = concat!(
        r#"{"writer":{"connection":"checkpoint","causes":["#,
        r#"{"side":"operation","cause":"sqlite_corrupt"},"#,
        r#"{"side":"rollback","cause":"rollback_left_transaction_open"}]},"#,
        r#""pooled_read_failures":3,"#,
        r#""checkpoint":{"failing_calls":4,"backlog":{"bytes":268435457,"over_ms":300001,"#,
        r#""oldest_read_ms":31000,"last_outcome":"held_back"}},"#,
        r#""finishes":{"unspooled":2,"counter_exhausted":true},"#,
        r#""last_tool_failure":{"backup":{"at":1000,"code":"space"},"#,
        r#""export":{"at":2000,"code":"too_large"},"#,
        r#""query":{"at":3000,"code":"unavailable"}}}"#,
    );

    /// Every member that may be `null` at the top is `null`.
    const NULL: &str = concat!(
        r#"{"writer":null,"pooled_read_failures":null,"checkpoint":null,"finishes":null,"#,
        r#""last_tool_failure":{"backup":null,"export":null,"query":null}}"#,
    );

    /// The job runs and has nothing to report; the finish counts were read.
    const QUIET: &str = concat!(
        r#"{"writer":null,"pooled_read_failures":null,"#,
        r#""checkpoint":{"failing_calls":null,"backlog":null},"#,
        r#""finishes":{"unspooled":0,"counter_exhausted":false},"#,
        r#""last_tool_failure":{"backup":null,"export":null,"query":null}}"#,
    );

    /// A backlog with neither an open read nor a finished call.
    const BARE_BACKLOG: &str = concat!(
        r#"{"writer":null,"pooled_read_failures":null,"#,
        r#""checkpoint":{"failing_calls":null,"backlog":{"bytes":268435457,"over_ms":300001,"#,
        r#""oldest_read_ms":null,"last_outcome":null}},"#,
        r#""finishes":null,"#,
        r#""last_tool_failure":{"backup":null,"export":null,"query":null}}"#,
    );

    /// Every object of [`POPULATED`] and the number of its keys.
    const OBJECTS: [(&str, usize); 11] = [
        ("", 5),
        ("/writer", 2),
        ("/writer/causes/0", 2),
        ("/writer/causes/1", 2),
        ("/checkpoint", 2),
        ("/checkpoint/backlog", 4),
        ("/finishes", 2),
        ("/last_tool_failure", 3),
        ("/last_tool_failure/backup", 2),
        ("/last_tool_failure/export", 2),
        ("/last_tool_failure/query", 2),
    ];

    fn cause(side: Side, cause: Cause) -> WriterCause {
        WriterCause { side, cause }
    }

    fn populated() -> StorageHealth {
        let tool = |at, code| Some(ToolFailure { at, code });
        StorageHealth {
            writer: Some(WriterFailure {
                connection: Connection::Checkpoint,
                causes: Causes::new([
                    cause(Side::Operation, Cause::SqliteCorrupt),
                    cause(Side::Rollback, Cause::RollbackLeftTransactionOpen),
                ])
                .expect("two causes"),
            }),
            pooled_read_failures: Some(3),
            checkpoint: Some(Checkpoint {
                failing_calls: Some(4),
                backlog: Some(Backlog {
                    bytes: 268_435_457,
                    over_ms: 300_001,
                    oldest_read_ms: Some(31_000),
                    last_outcome: Some(CheckpointOutcome::HeldBack),
                }),
            }),
            finishes: Some(Finishes {
                unspooled: 2,
                counter_exhausted: true,
            }),
            last_tool_failure: ToolFailures {
                backup: tool(1000, ToolCode::Space),
                export: tool(2000, ToolCode::TooLarge),
                query: tool(3000, ToolCode::Unavailable),
            },
        }
    }

    fn decodes(text: &str) -> bool {
        serde_json::from_str::<StorageHealth>(text).is_ok()
    }

    fn fixture() -> Value {
        serde_json::from_str(POPULATED).expect("the fixture is JSON")
    }

    /// [`POPULATED`] with the value at `pointer` replaced.
    fn with(pointer: &str, value: Value) -> String {
        let mut report = fixture();
        *report.pointer_mut(pointer).expect("the fixture has it") = value;
        report.to_string()
    }

    fn assert_pinned(text: &str, value: &StorageHealth) {
        assert_eq!(serde_json::to_string(value).expect("it encodes"), text);
        assert_eq!(
            &serde_json::from_str::<StorageHealth>(text).expect("it decodes"),
            value
        );
    }

    #[test]
    fn a_populated_report_has_the_pinned_bytes_and_round_trips() {
        assert_pinned(POPULATED, &populated());
    }

    #[test]
    fn reports_with_nulls_have_the_pinned_bytes_and_round_trip() {
        let null = StorageHealth {
            writer: None,
            pooled_read_failures: None,
            checkpoint: None,
            finishes: None,
            last_tool_failure: ToolFailures {
                backup: None,
                export: None,
                query: None,
            },
        };
        assert_pinned(NULL, &null);

        let quiet = StorageHealth {
            checkpoint: Some(Checkpoint {
                failing_calls: None,
                backlog: None,
            }),
            finishes: Some(Finishes {
                unspooled: 0,
                counter_exhausted: false,
            }),
            ..null.clone()
        };
        assert_pinned(QUIET, &quiet);

        let bare_backlog = StorageHealth {
            checkpoint: Some(Checkpoint {
                failing_calls: None,
                backlog: Some(Backlog {
                    bytes: 268_435_457,
                    over_ms: 300_001,
                    oldest_read_ms: None,
                    last_outcome: None,
                }),
            }),
            ..null
        };
        assert_pinned(BARE_BACKLOG, &bare_backlog);
    }

    #[test]
    fn every_key_of_every_object_is_required() {
        for (pointer, count) in OBJECTS {
            let report = fixture();
            let keys: Vec<String> = report
                .pointer(pointer)
                .and_then(Value::as_object)
                .expect("an object")
                .keys()
                .cloned()
                .collect();
            assert_eq!(keys.len(), count, "{pointer}");
            for key in keys {
                let mut report = fixture();
                report
                    .pointer_mut(pointer)
                    .and_then(Value::as_object_mut)
                    .expect("an object")
                    .remove(&key);
                assert!(!decodes(&report.to_string()), "{pointer} without {key}");
            }
        }
    }

    #[test]
    fn no_object_takes_an_extra_field() {
        for (pointer, _) in OBJECTS {
            let mut report = fixture();
            report
                .pointer_mut(pointer)
                .and_then(Value::as_object_mut)
                .expect("an object")
                .insert("detail".into(), json!("x"));
            assert!(!decodes(&report.to_string()), "{pointer}");
        }
    }

    #[test]
    fn no_object_is_read_from_an_array() {
        // Each array holds the fields in the order they are declared.
        for (pointer, array) in [
            (
                "",
                json!([null, null, null, null, {"backup": null, "export": null, "query": null}]),
            ),
            (
                "/writer",
                json!(["writer", [{"side": "operation", "cause": "sqlite_corrupt"}]]),
            ),
            ("/writer/causes/0", json!(["operation", "sqlite_corrupt"])),
            ("/checkpoint", json!([null, null])),
            ("/checkpoint/backlog", json!([1, 1, null, null])),
            ("/finishes", json!([0, false])),
            ("/last_tool_failure", json!([null, null, null])),
            ("/last_tool_failure/backup", json!([1, "space"])),
            ("/last_tool_failure/export", json!([1, "space"])),
            ("/last_tool_failure/query", json!([1, "space"])),
        ] {
            assert!(!decodes(&with(pointer, array)), "{pointer}");
        }
    }

    #[test]
    fn a_name_is_a_string_of_the_closed_set() {
        for pointer in [
            "/writer/connection",
            "/writer/causes/0/side",
            "/writer/causes/0/cause",
            "/checkpoint/backlog/last_outcome",
            "/last_tool_failure/backup/code",
            "/last_tool_failure/export/code",
            "/last_tool_failure/query/code",
        ] {
            let report = fixture();
            let name = report
                .pointer(pointer)
                .and_then(Value::as_str)
                .expect("a name");
            for bad in [
                json!({ name: null }),
                json!(name.to_uppercase()),
                json!("other"),
                json!(""),
                json!(0),
            ] {
                assert!(!decodes(&with(pointer, bad.clone())), "{pointer} {bad}");
            }
        }
    }

    #[test]
    fn a_value_of_the_wrong_kind_does_not_decode() {
        for (pointer, bad) in [
            ("/writer", json!(false)),
            ("/writer/connection", json!(null)),
            ("/writer/causes", json!(null)),
            ("/writer/causes", json!({})),
            ("/pooled_read_failures", json!(-1)),
            ("/pooled_read_failures", json!(3.5)),
            ("/pooled_read_failures", json!("3")),
            ("/pooled_read_failures", json!(4_294_967_296_u64)),
            ("/checkpoint/failing_calls", json!(-1)),
            ("/checkpoint/failing_calls", json!(4_294_967_296_u64)),
            ("/checkpoint/backlog/bytes", json!(null)),
            ("/checkpoint/backlog/bytes", json!("1")),
            ("/checkpoint/backlog/over_ms", json!(null)),
            ("/checkpoint/backlog/oldest_read_ms", json!(-1)),
            ("/finishes/unspooled", json!(null)),
            ("/finishes/unspooled", json!(-1)),
            ("/finishes/counter_exhausted", json!(null)),
            ("/finishes/counter_exhausted", json!(0)),
            ("/last_tool_failure", json!(null)),
            ("/last_tool_failure/backup/at", json!(null)),
            ("/last_tool_failure/backup/at", json!("1000")),
            ("/last_tool_failure/backup/at", json!(1.5)),
            ("/last_tool_failure/backup/code", json!(null)),
        ] {
            assert!(!decodes(&with(pointer, bad.clone())), "{pointer} {bad}");
        }
    }

    #[test]
    fn a_repeated_key_does_not_decode() {
        for (once, twice) in [
            (r#""writer":null,"#, r#""writer":null,"writer":null,"#),
            (r#""unspooled":0,"#, r#""unspooled":0,"unspooled":0,"#),
            (r#""backup":null,"#, r#""backup":null,"backup":null,"#),
        ] {
            let text = QUIET.replacen(once, twice, 1);
            assert_ne!(text, QUIET, "{once}");
            assert!(!decodes(&text), "{once}");
        }
    }

    #[test]
    fn causes_are_distinct_and_never_none() {
        let first = cause(Side::Rollback, Cause::SqliteCorrupt);
        let second = cause(Side::Operation, Cause::SqliteCorrupt);
        let causes = Causes::new([first, second, first]).expect("two distinct causes");
        assert_eq!(causes.as_slice(), [first, second]);
        assert_eq!(Causes::new([]), None);

        let row = json!({"side": "operation", "cause": "sqlite_corrupt"});
        for bad in [json!([]), json!([row, row])] {
            assert!(!decodes(&with("/writer/causes", bad.clone())), "{bad}");
        }
    }

    #[test]
    fn a_refusal_does_not_quote_the_input() {
        for text in [
            POPULATED.replacen("\"space\"", "\"/invented/secret\"", 1),
            POPULATED.replacen("\"finishes\"", "\"/invented/secret\"", 1),
        ] {
            let error = serde_json::from_str::<StorageHealth>(&text).expect_err("it is refused");
            assert!(!error.to_string().contains("secret"), "{error}");
        }
    }

    fn assert_names<T>(table: &[(T, &str)])
    where
        T: Copy + std::fmt::Debug + PartialEq + Serialize + serde::de::DeserializeOwned,
    {
        for &(value, name) in table {
            assert_eq!(
                serde_json::to_value(value).expect("it encodes"),
                json!(name)
            );
            assert_eq!(
                serde_json::from_value::<T>(json!(name)).expect("it decodes"),
                value
            );
        }
    }

    const CONNECTIONS: [(Connection, &str); 5] = [
        (Connection::Writer, "writer"),
        (Connection::Reader, "reader"),
        (Connection::Checkpoint, "checkpoint"),
        (Connection::Tool, "tool"),
        (Connection::Artifact, "artifact"),
    ];

    const SIDES: [(Side, &str); 2] = [(Side::Operation, "operation"), (Side::Rollback, "rollback")];

    const CAUSES: [(Cause, &str); 8] = [
        (Cause::SqliteCorrupt, "sqlite_corrupt"),
        (Cause::SqliteNotADatabase, "sqlite_not_a_database"),
        (Cause::ConsecutiveIoErrors, "consecutive_io_errors"),
        (Cause::RetryWithoutCommit, "retry_without_commit"),
        (Cause::SettlementFailed, "settlement_failed"),
        (Cause::LogicalCorruption, "logical_corruption"),
        (
            Cause::RollbackLeftTransactionOpen,
            "rollback_left_transaction_open",
        ),
        (Cause::SynchronousNotRestored, "synchronous_not_restored"),
    ];

    const OUTCOMES: [(CheckpointOutcome, &str); 7] = [
        (CheckpointOutcome::CopiedAll, "copied_all"),
        (CheckpointOutcome::CopiedPart, "copied_part"),
        (CheckpointOutcome::NothingToCopy, "nothing_to_copy"),
        (CheckpointOutcome::HeldBack, "held_back"),
        (CheckpointOutcome::Busy, "busy"),
        (CheckpointOutcome::Failed, "failed"),
        (CheckpointOutcome::Unknown, "unknown"),
    ];

    const CODES: [(ToolCode, &str); 11] = [
        (ToolCode::Unavailable, "unavailable"),
        (ToolCode::Generation, "generation"),
        (ToolCode::Project, "project"),
        (ToolCode::Naming, "naming"),
        (ToolCode::Space, "space"),
        (ToolCode::Measurement, "measurement"),
        (ToolCode::Calculation, "calculation"),
        (ToolCode::Parent, "parent"),
        (ToolCode::Unmeasured, "unmeasured"),
        (ToolCode::TooLarge, "too_large"),
        (ToolCode::Failed, "failed"),
    ];

    #[test]
    fn every_name_is_pinned() {
        assert_names(&CONNECTIONS);
        assert_names(&SIDES);
        assert_names(&CAUSES);
        assert_names(&OUTCOMES);
        assert_names(&CODES);
    }

    #[test]
    fn the_largest_report_is_under_4_kib() {
        let every_pair = SIDES
            .iter()
            .flat_map(|&(side, _)| CAUSES.iter().map(move |&(c, _)| cause(side, c)));
        let causes = Causes::new(every_pair).expect("sixteen causes");
        assert_eq!(causes.as_slice().len(), 16);
        let tool = Some(ToolFailure {
            at: i64::MIN,
            code: ToolCode::Measurement,
        });
        let largest = StorageHealth {
            writer: Some(WriterFailure {
                connection: Connection::Checkpoint,
                causes,
            }),
            pooled_read_failures: Some(u32::MAX),
            checkpoint: Some(Checkpoint {
                failing_calls: Some(u32::MAX),
                backlog: Some(Backlog {
                    bytes: u64::MAX,
                    over_ms: u64::MAX,
                    oldest_read_ms: Some(u64::MAX),
                    last_outcome: Some(CheckpointOutcome::NothingToCopy),
                }),
            }),
            finishes: Some(Finishes {
                unspooled: u64::MAX,
                counter_exhausted: false,
            }),
            last_tool_failure: ToolFailures {
                backup: tool,
                export: tool,
                query: tool,
            },
        };
        let text = serde_json::to_string(&largest).expect("it encodes");
        assert!(text.len() < 4096, "{}", text.len());
        assert_pinned(&text, &largest);
    }
}
