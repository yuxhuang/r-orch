//! R138 step 3: the marker of an unfinished restore. Each field is there for a
//! read that the end step, `--continue` or `--abandon` makes, and none of those
//! is built. No field is a path: the two directory names are built again from
//! the checked random part and time, and the member names are fixed.
use super::{PRE_RESTORE, Result, STAGING, is_generation};
pub(super) use crate::data_dir::RESTORE_MARKER as NAME;
use serde::{Deserialize, Serialize};
use std::io;

pub(super) mod archive;

pub(super) const MAX_BYTES: usize = 4096;
/// A plain restore's; an archive import's is [`archive::FORMAT`].
const FORMAT: u32 = 1;
/// The longest name one directory entry can have on Linux.
const BACKUP_NAME_BYTES: usize = 255;

/// One of the seven fixed members of the state.
pub(super) struct Member {
    pub name: &'static str,
    pub directory: bool,
}

pub(super) const MEMBERS: [Member; 7] = [
    Member {
        name: "orch.db",
        directory: false,
    },
    Member {
        name: "orch.db-wal",
        directory: false,
    },
    Member {
        name: "orch.db-shm",
        directory: false,
    },
    Member {
        name: "blobs",
        directory: true,
    },
    Member {
        name: "repos",
        directory: true,
    },
    Member {
        name: "spool",
        directory: true,
    },
    Member {
        name: "generation",
        directory: false,
    },
];

/// R78's confirmation as it was given.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Confirmation {
    #[serde(rename = "typed")]
    Typed,
    #[serde(rename = "yes")]
    Yes,
}

/// `back` is published by [`super::abandon_restore`] alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Direction {
    #[serde(rename = "forward")]
    Forward,
    #[serde(rename = "back")]
    Back,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Marker {
    /// Read first by every later step: another number fails closed.
    #[serde(rename = "format")]
    pub format: u32,
    /// Names the staging directory, which the end checks empty and removes and
    /// where `--continue` and `--abandon` look for each member.
    #[serde(rename = "staging")]
    pub staging: String,
    /// Names `backups/pre-restore-<time>/`, where the same three look and which
    /// the restore reports.
    #[serde(rename = "replaced_at")]
    pub replaced_at: String,
    /// The completion report and D-1's recomputation: which backup.
    #[serde(rename = "backup")]
    pub backup: String,
    /// D-1.3: a recomputation equals the first only from the same manifest.
    #[serde(rename = "manifest_sha256")]
    pub manifest_sha256: String,
    /// The project and the project directory that the restore is for, by
    /// digest. `--continue` and `--abandon` run for no other.
    #[serde(rename = "destination_sha256")]
    pub destination_sha256: String,
    /// The completion report.
    #[serde(rename = "lineage")]
    pub lineage: String,
    /// The end holds the `generation` file to it; the report names it.
    #[serde(rename = "generation")]
    pub generation: String,
    /// D-1.2: `--continue` uses it and does not ask again.
    #[serde(rename = "confirmation")]
    pub confirmation: Confirmation,
    /// Which of `--continue` and `--abandon` may run.
    #[serde(rename = "direction")]
    pub direction: Direction,
    /// The end holds the bytes of `orch.db` at its live name to it.
    #[serde(rename = "database_sha256")]
    pub database_sha256: String,
    /// Where `--continue` and `--abandon` may find each member, and what the
    /// end expects where, in the order of [`MEMBERS`]. The staged bits of
    /// `blobs` and `repos` also say which restore this is, so no field does: a
    /// full restore stages both, empty ones too, and a database-only restore
    /// stages neither and keeps both.
    #[serde(rename = "replaced")]
    pub replaced: [bool; 7],
    #[serde(rename = "staged")]
    pub staged: [bool; 7],
}

impl Marker {
    pub(super) fn staging_directory(&self) -> String {
        self.common().staging_directory()
    }

    pub(super) fn pre_restore_directory(&self) -> String {
        self.common().pre_restore_directory()
    }

    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        self.check()?;
        Ok(serde_json::to_vec(self).map_err(io::Error::from)?)
    }

    /// One whole marker of at most [`MAX_BYTES`] with every field in bounds.
    pub(super) fn decode(bytes: &[u8]) -> Result<Self> {
        if number(bytes)? != FORMAT {
            return Err(refused("its format number is an archive import's"));
        }
        let marker: Self =
            serde_json::from_slice(bytes).map_err(|_| refused("it is not one marker"))?;
        marker.check()?;
        Ok(marker)
    }

    pub(super) fn check(&self) -> Result<()> {
        if self.format != FORMAT {
            return Err(outside_bounds("format"));
        }
        if !is_hex(&self.destination_sha256, 64) {
            return Err(outside_bounds("destination_sha256"));
        }
        self.common().check()
    }

    pub(super) fn common(&self) -> CommonFields<'_> {
        CommonFields {
            staging: &self.staging,
            replaced_at: &self.replaced_at,
            backup: &self.backup,
            manifest_sha256: &self.manifest_sha256,
            lineage: &self.lineage,
            generation: &self.generation,
            confirmation: self.confirmation,
            database_sha256: &self.database_sha256,
            replaced: self.replaced,
            staged: self.staged,
        }
    }
}

/// The R138 fields that a marker of either kind holds, lent for reading. It is
/// not a marker: it has no format number, direction or writer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CommonFields<'a> {
    pub(super) staging: &'a str,
    pub(super) replaced_at: &'a str,
    pub(super) backup: &'a str,
    pub(super) manifest_sha256: &'a str,
    pub(super) lineage: &'a str,
    pub(super) generation: &'a str,
    pub(super) confirmation: Confirmation,
    pub(super) database_sha256: &'a str,
    pub(super) replaced: [bool; 7],
    pub(super) staged: [bool; 7],
}

impl CommonFields<'_> {
    pub(super) fn staging_directory(&self) -> String {
        format!("{STAGING}{}", self.staging)
    }

    pub(super) fn pre_restore_directory(&self) -> String {
        format!("{PRE_RESTORE}{}", self.replaced_at)
    }

    /// The bounds, which are one for both kinds.
    fn check(&self) -> Result<()> {
        let [database, wal, shm, blobs, repos, spool, generation] = self.staged;
        let bad = if !is_hex(self.staging, 32) {
            "staging"
        } else if !is_time(self.replaced_at) {
            "replaced_at"
        } else if !is_name(self.backup) {
            "backup"
        } else if !is_hex(self.manifest_sha256, 64) {
            "manifest_sha256"
        } else if !is_hex(self.lineage, 32) {
            "lineage"
        } else if !is_generation(self.generation) {
            "generation"
        } else if !is_hex(self.database_sha256, 64) {
            "database_sha256"
        } else if !database || wal || shm || !spool || !generation || blobs != repos {
            "staged"
        } else if !blobs && (self.replaced[3] || self.replaced[4]) {
            // R76: the copy of the database alone leaves both as they are.
            "replaced"
        } else {
            return Ok(());
        };
        Err(outside_bounds(bad))
    }
}

/// A standing marker of either kind.
#[derive(Debug)]
pub(crate) enum Standing {
    Plain(Marker),
    Archive(archive::ArchiveMarker),
}

impl Standing {
    pub(super) fn decode(bytes: &[u8]) -> Result<Self> {
        Ok(match number(bytes)? {
            FORMAT => Self::Plain(Marker::decode(bytes)?),
            _ => Self::Archive(archive::ArchiveMarker::decode(bytes)?),
        })
    }
}

/// The format number of a marker of at most [`MAX_BYTES`], read before anything
/// else of it: another format may hold other fields. One of the two known here.
fn number(bytes: &[u8]) -> Result<u32> {
    #[derive(Deserialize)]
    struct Number {
        #[serde(rename = "format")]
        format: Option<u64>,
    }
    if bytes.len() > MAX_BYTES {
        return Err(refused("it is larger than the bound"));
    }
    let Number { format } =
        serde_json::from_slice(bytes).map_err(|_| refused("it is not one marker"))?;
    let Some(format) = format else {
        return Err(refused("it has no format number"));
    };
    [FORMAT, archive::FORMAT]
        .into_iter()
        .find(|&known| u64::from(known) == format)
        .ok_or_else(|| refused(format!("a newer orch wrote it, in format {format}")))
}

pub(super) fn is_hex(text: &str, length: usize) -> bool {
    text.len() == length && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// `YYYYmmddTHHMMSS.nnnnnnnnnZ`, as staging writes it.
pub(super) fn is_time(text: &str) -> bool {
    text.len() == 26
        && text.bytes().enumerate().all(|(at, b)| match at {
            8 => b == b'T',
            15 => b == b'.',
            25 => b == b'Z',
            _ => b.is_ascii_digit(),
        })
}

/// One path component, as a report shows it and a continuation looks it up.
pub(super) fn is_name(text: &str) -> bool {
    !matches!(text, "" | "." | "..")
        && text.len() <= BACKUP_NAME_BYTES
        && !text.chars().any(|c| c == '/' || c.is_control())
}

fn refused(reason: impl std::fmt::Display) -> crate::sqlite::SqliteError {
    io::Error::other(format!("restore marker refused: {reason}")).into()
}

fn outside_bounds(field: &str) -> crate::sqlite::SqliteError {
    refused(format_args!("its {field} is outside its bounds"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn marker() -> Marker {
        Marker {
            format: 1,
            staging: "0123456789abcdef".repeat(2),
            replaced_at: "20260101T000000.000000000Z".into(),
            backup: "20251231T000000.000000000Z-g5".into(),
            manifest_sha256: "ab".repeat(32),
            destination_sha256: "12".repeat(32),
            lineage: "cd".repeat(16),
            generation: "Ab_-0".repeat(4) + "z",
            confirmation: Confirmation::Yes,
            direction: Direction::Forward,
            database_sha256: "ef".repeat(32),
            replaced: [true; 7],
            staged: [true, false, false, true, true, true, true],
        }
    }

    #[test]
    fn the_largest_marker_is_below_the_bound_and_reads_back() {
        let mut marker = marker();
        // The longest name, of the characters that JSON writes at double length.
        marker.backup = "\"".repeat(255);
        let bytes = marker.encode().unwrap();
        assert!(bytes.len() < MAX_BYTES, "{}", bytes.len());
        assert_eq!(Marker::decode(&bytes).unwrap(), marker);
        assert_eq!(
            marker.staging_directory(),
            format!("restore-staging-{}", marker.staging)
        );
        assert_eq!(
            marker.pre_restore_directory(),
            "pre-restore-20260101T000000.000000000Z"
        );
    }

    #[test]
    fn a_plain_marker_is_written_with_its_exact_wire_names() {
        let written: Value = serde_json::from_slice(&marker().encode().unwrap()).unwrap();
        assert_eq!(
            written,
            json!({
                "format": 1,
                "staging": "0123456789abcdef0123456789abcdef",
                "replaced_at": "20260101T000000.000000000Z",
                "backup": "20251231T000000.000000000Z-g5",
                "manifest_sha256": "ab".repeat(32),
                "destination_sha256": "12".repeat(32),
                "lineage": "cd".repeat(16),
                "generation": "Ab_-0Ab_-0Ab_-0Ab_-0z",
                "confirmation": "yes",
                "direction": "forward",
                "database_sha256": "ef".repeat(32),
                "replaced": [true, true, true, true, true, true, true],
                "staged": [true, false, false, true, true, true, true],
            })
        );
    }

    #[test]
    fn a_plain_marker_written_as_a_positional_array_is_refused() {
        let object = serde_json::to_value(marker()).unwrap();
        let array: Value = [
            "format",
            "staging",
            "replaced_at",
            "backup",
            "manifest_sha256",
            "destination_sha256",
            "lineage",
            "generation",
            "confirmation",
            "direction",
            "database_sha256",
            "replaced",
            "staged",
        ]
        .iter()
        .map(|name| object[*name].clone())
        .collect();
        // Serde's derived reader takes it for the whole marker.
        assert_eq!(
            serde_json::from_value::<Marker>(array.clone()).unwrap(),
            marker()
        );
        let bytes = serde_json::to_vec(&array).unwrap();
        for error in [
            Marker::decode(&bytes).unwrap_err(),
            Standing::decode(&bytes).unwrap_err(),
        ] {
            let error = error.to_string();
            assert!(error.contains("it is not one marker"), "{error}");
        }
    }

    #[test]
    fn back_direction_round_trips_with_its_wire_spelling() {
        let mut marker = marker();
        marker.direction = Direction::Back;
        let bytes = marker.encode().unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap()["direction"],
            "back"
        );
        assert_eq!(Marker::decode(&bytes).unwrap(), marker);
    }

    #[test]
    fn a_field_outside_its_bounds_is_neither_written_nor_read() {
        type Change = fn(&mut Marker);
        let changes: [Change; 29] = [
            |m| m.format = 2,
            |m| m.destination_sha256 = "a".repeat(63),
            |m| m.destination_sha256 = "A".repeat(64),
            |m| m.staging = "0".repeat(31),
            |m| m.staging = "A".repeat(32),
            |m| m.staging = "../".to_owned() + &"0".repeat(29),
            |m| m.replaced_at = "20260101T000000Z".into(),
            |m| m.replaced_at = "../".to_owned() + &"0".repeat(23),
            |m| m.replaced_at = "20260101X000000.000000000Z".into(),
            |m| m.backup = String::new(),
            |m| m.backup = ".".into(),
            |m| m.backup = "..".into(),
            |m| m.backup = "a/b".into(),
            |m| m.backup = "a\nb".into(),
            |m| m.backup = "a".repeat(256),
            |m| m.manifest_sha256 = "a".repeat(63),
            |m| m.database_sha256 = "A".repeat(64),
            |m| m.lineage = "a".repeat(31),
            |m| m.generation = "a".repeat(20),
            |m| m.generation = "a".repeat(20) + "/",
            // Lists of members that no restore can have.
            |m| m.staged[0] = false,
            |m| m.staged[1] = true,
            |m| m.staged[2] = true,
            |m| m.staged[3] = false,
            |m| m.staged[4] = false,
            |m| m.staged[5] = false,
            |m| m.staged[6] = false,
            // A database-only restore keeps the blobs and the repositories.
            |m| {
                m.staged[3] = false;
                m.staged[4] = false;
                m.replaced[4] = false;
            },
            |m| {
                m.staged[3] = false;
                m.staged[4] = false;
                m.replaced[3] = false;
            },
        ];
        for (index, change) in changes.into_iter().enumerate() {
            let mut marker = marker();
            change(&mut marker);
            assert!(marker.encode().is_err(), "{index}: {marker:?}");
            let bytes = serde_json::to_vec(&marker).unwrap();
            assert!(Marker::decode(&bytes).is_err(), "{index}: {marker:?}");
        }
    }

    #[test]
    fn the_two_directory_bits_say_which_restore_it_is() {
        for bits in 0..16_u8 {
            let [staged_blobs, staged_repos, replaced_blobs, replaced_repos] =
                [1, 2, 4, 8].map(|bit| bits & bit != 0);
            let mut marker = marker();
            [marker.staged[3], marker.staged[4]] = [staged_blobs, staged_repos];
            [marker.replaced[3], marker.replaced[4]] = [replaced_blobs, replaced_repos];
            // Full: both staged, each replaced or not. Database-only: neither
            // staged and neither replaced.
            let expected = match (staged_blobs, staged_repos) {
                (true, true) => None,
                (false, false) if !replaced_blobs && !replaced_repos => None,
                (false, false) => Some("its replaced is outside its bounds"),
                _ => Some("its staged is outside its bounds"),
            };
            let written = marker.encode();
            let read = Marker::decode(&serde_json::to_vec(&marker).unwrap());
            match expected {
                None => {
                    assert_eq!(read.unwrap(), marker, "{bits:04b}");
                    written.unwrap();
                }
                Some(reason) => {
                    for error in [written.unwrap_err(), read.unwrap_err()] {
                        assert!(error.to_string().contains(reason), "{bits:04b}: {error}");
                    }
                }
            }
        }
    }

    #[test]
    fn bytes_that_are_not_one_marker_are_refused() {
        let good = serde_json::to_value(marker()).unwrap();
        type Change = fn(&mut Value);
        let changes: [Change; 5] = [
            |v| v["synthetic"] = json!(1),
            |v| {
                v.as_object_mut().unwrap().remove("lineage");
            },
            |v| v["direction"] = json!("sideways"),
            |v| v["confirmation"] = json!("assumed"),
            |v| v["staged"] = json!([true, false, false, true, true, true]),
        ];
        for (index, change) in changes.into_iter().enumerate() {
            let mut value = good.clone();
            change(&mut value);
            let bytes = serde_json::to_vec(&value).unwrap();
            assert!(Marker::decode(&bytes).is_err(), "{index}: {value}");
        }
        let mut bytes = serde_json::to_vec(&good).unwrap();
        assert!(Marker::decode(&bytes[..bytes.len() - 1]).is_err());
        assert!(Marker::decode(b"").is_err());
        // Whitespace keeps it JSON, so only the size refuses it.
        bytes.resize(MAX_BYTES, b' ');
        assert!(Marker::decode(&bytes).is_ok());
        bytes.push(b' ');
        assert!(Marker::decode(&bytes).is_err());
    }
}
