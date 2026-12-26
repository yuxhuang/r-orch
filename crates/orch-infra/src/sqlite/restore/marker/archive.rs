//! The marker of an unfinished archive import (R115 at the R138 boundary):
//! format 2, a document and a writer of its own. Nothing publishes it, and
//! archive recovery is not built.
use super::{Confirmation, Direction, FORMAT as PLAIN, Marker, is_hex, number, refused};
use crate::{data_dir::paths::validate_project_id, sqlite::Result};
use serde::{Deserialize, Serialize};
use std::io;

pub(super) const FORMAT: u32 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum ArchiveDirection {
    Forward,
    /// Discovery publication has begun, so only `--continue` may run.
    Discovery,
    /// Abandonment has begun, so only `--abandon` may run.
    Back,
}

/// The fields of [`Marker`] and the two that bind the import to its recovery
/// record. All are private: a marker is made once and after that only turned,
/// so no later version can lose the binding or be a plain restore's.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ArchiveMarker {
    format: u32,
    staging: String,
    replaced_at: String,
    backup: String,
    manifest_sha256: String,
    lineage: String,
    generation: String,
    confirmation: Confirmation,
    direction: ArchiveDirection,
    database_sha256: String,
    replaced: [bool; 7],
    staged: [bool; 7],
    project_id: String,
    /// Of the archive's bytes as admitted. It is compared and restores nothing.
    archive_sha256: String,
}

impl ArchiveMarker {
    /// The first version, `forward`, with the R138 fields of `restore`.
    pub(crate) fn new(restore: Marker, project_id: &str, archive_sha256: &str) -> Result<Self> {
        restore.check()?;
        let marker = Self {
            format: FORMAT,
            staging: restore.staging,
            replaced_at: restore.replaced_at,
            backup: restore.backup,
            manifest_sha256: restore.manifest_sha256,
            lineage: restore.lineage,
            generation: restore.generation,
            confirmation: restore.confirmation,
            direction: ArchiveDirection::Forward,
            database_sha256: restore.database_sha256,
            replaced: restore.replaced,
            staged: restore.staged,
            project_id: project_id.to_owned(),
            archive_sha256: archive_sha256.to_owned(),
        };
        marker.check()?;
        Ok(marker)
    }

    pub(crate) fn direction(&self) -> ArchiveDirection {
        self.direction
    }

    pub(crate) fn project_id(&self) -> &str {
        &self.project_id
    }

    pub(crate) fn archive_sha256(&self) -> &str {
        &self.archive_sha256
    }

    /// The version to publish before the first discovery write.
    pub(crate) fn discovery(&self) -> Result<Self> {
        self.turned(ArchiveDirection::Discovery)
    }

    /// The version to publish before the first undo of an abandonment.
    pub(crate) fn back(&self) -> Result<Self> {
        self.turned(ArchiveDirection::Back)
    }

    fn turned(&self, direction: ArchiveDirection) -> Result<Self> {
        if self.direction != ArchiveDirection::Forward {
            return Err(refused("only a forward marker turns"));
        }
        Ok(Self {
            direction,
            ..self.clone()
        })
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        self.check()?;
        Ok(serde_json::to_vec(self).map_err(io::Error::from)?)
    }

    /// One whole archive marker, within a plain marker's size bound, with every
    /// field in bounds.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        if number(bytes)? != FORMAT {
            return Err(refused("it marks no archive import"));
        }
        let marker: Self =
            serde_json::from_slice(bytes).map_err(|_| refused("it is not one archive marker"))?;
        marker.check()?;
        Ok(marker)
    }

    fn check(&self) -> Result<()> {
        // The bounds of the R138 fields are a plain marker's.
        Marker {
            format: PLAIN,
            staging: self.staging.clone(),
            replaced_at: self.replaced_at.clone(),
            backup: self.backup.clone(),
            manifest_sha256: self.manifest_sha256.clone(),
            lineage: self.lineage.clone(),
            generation: self.generation.clone(),
            confirmation: self.confirmation,
            direction: Direction::Forward,
            database_sha256: self.database_sha256.clone(),
            replaced: self.replaced,
            staged: self.staged,
        }
        .check()?;
        let bad = if self.format != FORMAT {
            "format"
        } else if validate_project_id(&self.project_id).is_err() {
            "project_id"
        } else if !is_hex(&self.archive_sha256, 64) {
            "archive_sha256"
        } else {
            return Ok(());
        };
        Err(refused(format!("its {bad} is outside its bounds")))
    }
}

#[cfg(test)]
mod tests {
    use super::{super::Standing, *};
    use serde_json::{Value, json};

    fn restore() -> Marker {
        Marker {
            format: 1,
            staging: "0123456789abcdef".repeat(2),
            replaced_at: "20260101T000000.000000000Z".into(),
            backup: "20251231T000000.000000000Z-g5".into(),
            manifest_sha256: "ab".repeat(32),
            lineage: "cd".repeat(16),
            generation: "Ab_-0".repeat(4) + "z",
            confirmation: Confirmation::Typed,
            direction: Direction::Forward,
            database_sha256: "ef".repeat(32),
            replaced: [true; 7],
            staged: [true, false, false, true, true, true, true],
        }
    }

    fn archive() -> ArchiveMarker {
        ArchiveMarker::new(restore(), "prj_test1", &"9a".repeat(32)).unwrap()
    }

    fn json_of(marker: &ArchiveMarker) -> Value {
        serde_json::from_slice(&marker.encode().unwrap()).unwrap()
    }

    /// The reason each of the three readers gives for refusing `value`.
    fn refusals(value: &Value) -> [String; 3] {
        let bytes = serde_json::to_vec(value).unwrap();
        [
            Standing::decode(&bytes).unwrap_err().to_string(),
            Marker::decode(&bytes).unwrap_err().to_string(),
            ArchiveMarker::decode(&bytes).unwrap_err().to_string(),
        ]
    }

    #[test]
    fn the_largest_archive_marker_reads_back_within_the_spec_bound() {
        let mut restore = restore();
        // The longest name, of the characters that JSON writes at double length,
        // and the longer spelling of as many flags as a full restore allows.
        restore.backup = "\"".repeat(255);
        restore.replaced = [false; 7];
        let first = ArchiveMarker::new(restore, &"p".repeat(63), &"a".repeat(64)).unwrap();
        for marker in [
            first.clone(),
            first.discovery().unwrap(),
            first.back().unwrap(),
        ] {
            let bytes = marker.encode().unwrap();
            // The spec's upper bound for format 2, below the reader's 4 KiB.
            assert!(bytes.len() <= 1192, "{}", bytes.len());
            assert_eq!(ArchiveMarker::decode(&bytes).unwrap(), marker);
        }
    }

    #[test]
    fn each_turn_keeps_the_number_the_binding_and_every_other_field() {
        let first = archive();
        let mut expected = json_of(&first);
        assert_eq!(expected["format"], 2);
        assert_eq!(expected["direction"], "forward");
        assert_eq!(expected["project_id"], "prj_test1");
        assert_eq!(expected["archive_sha256"], "9a".repeat(32));
        for (marker, direction, spelled) in [
            (
                first.discovery().unwrap(),
                ArchiveDirection::Discovery,
                "discovery",
            ),
            (first.back().unwrap(), ArchiveDirection::Back, "back"),
        ] {
            expected["direction"] = json!(spelled);
            assert_eq!(json_of(&marker), expected);
            let read = ArchiveMarker::decode(&marker.encode().unwrap()).unwrap();
            assert_eq!(read.direction(), direction);
            assert_eq!(read.project_id(), "prj_test1");
            assert_eq!(read.archive_sha256(), "9a".repeat(32));
        }
    }

    #[test]
    fn only_a_forward_marker_turns() {
        let first = archive();
        for turned in [first.discovery().unwrap(), first.back().unwrap()] {
            for again in [turned.discovery(), turned.back()] {
                let error = again.unwrap_err().to_string();
                assert!(error.contains("only a forward marker turns"), "{error}");
            }
        }
    }

    #[test]
    fn each_kind_is_read_as_itself_and_never_as_the_other() {
        let plain = restore();
        let bytes = plain.encode().unwrap();
        assert!(matches!(
            Standing::decode(&bytes).unwrap(),
            Standing::Plain(read) if read == plain
        ));
        let error = ArchiveMarker::decode(&bytes).unwrap_err().to_string();
        assert!(error.contains("it marks no archive import"), "{error}");

        let first = archive();
        for marker in [
            first.clone(),
            first.discovery().unwrap(),
            first.back().unwrap(),
        ] {
            let bytes = marker.encode().unwrap();
            let error = Marker::decode(&bytes).unwrap_err().to_string();
            assert!(error.contains("it marks an archive import"), "{error}");
            assert!(matches!(
                Standing::decode(&bytes).unwrap(),
                Standing::Archive(read) if read == marker
            ));
        }
    }

    #[test]
    fn a_missing_number_is_refused_by_every_reader() {
        for mut value in [
            json_of(&archive()),
            serde_json::to_value(restore()).unwrap(),
        ] {
            value.as_object_mut().unwrap().remove("format");
            for error in refusals(&value) {
                assert!(error.contains("it has no format number"), "{error}");
            }
        }
    }

    #[test]
    fn an_unknown_number_is_a_newer_orchs_and_refers_to_no_manual_recovery() {
        let mut value = json_of(&archive());
        value["format"] = json!(3);
        // What a newer format may also hold must not hide its number.
        value["direction"] = json!("sideways");
        value["synthetic"] = json!(1);
        for error in refusals(&value) {
            assert!(
                error.ends_with("restore marker refused: a newer orch wrote it, in format 3"),
                "{error}"
            );
        }
    }

    #[test]
    fn a_missing_binding_is_never_read_as_a_plain_marker() {
        for field in ["project_id", "archive_sha256"] {
            let mut value = json_of(&archive());
            value.as_object_mut().unwrap().remove(field);
            refusals(&value);
        }
        let mut value = json_of(&archive());
        for field in ["project_id", "archive_sha256"] {
            value.as_object_mut().unwrap().remove(field);
        }
        refusals(&value);
    }

    #[test]
    fn the_binding_is_held_to_its_exact_bounds_when_written_and_read() {
        let digest = "0".repeat(64);
        for id in ["a".to_owned(), "_-AZaz09".to_owned(), "p".repeat(63)] {
            ArchiveMarker::new(restore(), &id, &digest).unwrap();
        }
        let long = "p".repeat(64);
        for id in ["", &long, "a b", "a.b", "a/b", "a\n", "é"] {
            let error = ArchiveMarker::new(restore(), id, &digest)
                .unwrap_err()
                .to_string();
            assert!(error.contains("its project_id"), "{id:?}: {error}");
            let mut value = json_of(&archive());
            value["project_id"] = json!(id);
            let [_, _, error] = refusals(&value);
            assert!(error.contains("its project_id"), "{id:?}: {error}");
        }
        for digest in [
            String::new(),
            "a".repeat(63),
            "a".repeat(65),
            "A".repeat(64),
            "g".repeat(64),
        ] {
            let error = ArchiveMarker::new(restore(), "prj_test1", &digest)
                .unwrap_err()
                .to_string();
            assert!(error.contains("its archive_sha256"), "{digest:?}: {error}");
            let mut value = json_of(&archive());
            value["archive_sha256"] = json!(digest);
            let [_, _, error] = refusals(&value);
            assert!(error.contains("its archive_sha256"), "{digest:?}: {error}");
        }
    }

    #[test]
    fn an_archive_marker_holds_the_plain_fields_to_the_plain_bounds() {
        let mut bad = restore();
        bad.format = 2;
        assert!(ArchiveMarker::new(bad, "prj_test1", &"0".repeat(64)).is_err());
        let mut value = json_of(&archive());
        value["staging"] = json!("../".to_owned() + &"0".repeat(29));
        let [_, _, error] = refusals(&value);
        assert!(error.contains("its staging"), "{error}");
    }
}
