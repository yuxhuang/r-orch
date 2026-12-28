//! The marker of an unfinished archive import (R115 at the R138 boundary):
//! format 2, a document and a writer of its own. Its one writer to the disk is
//! the swap's archive form, which nothing calls.
use super::{
    CommonFields, Confirmation, Direction, Marker, is_hex, number, outside_bounds, refused,
};
use crate::{data_dir::paths::validate_project_id, sqlite::Result};
use serde::{Deserialize, Serialize};
use std::io;

pub(super) const FORMAT: u32 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum ArchiveDirection {
    #[serde(rename = "forward")]
    Forward,
    /// Discovery publication has begun, so only `--continue` may run.
    #[serde(rename = "discovery")]
    Discovery,
    /// Abandonment has begun, so only `--abandon` may run.
    #[serde(rename = "back")]
    Back,
}

/// The format 2 document as it is written: the R138 fields of [`CommonFields`],
/// its own direction and the two that bind the import to its recovery record.
/// A plain marker's destination digest is not among them. It is private, and only
/// [`ArchiveMarker`] holds one that has passed the checks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Wire {
    #[serde(rename = "format")]
    format: u32,
    #[serde(rename = "staging")]
    staging: String,
    #[serde(rename = "replaced_at")]
    replaced_at: String,
    #[serde(rename = "backup")]
    backup: String,
    #[serde(rename = "manifest_sha256")]
    manifest_sha256: String,
    #[serde(rename = "lineage")]
    lineage: String,
    #[serde(rename = "generation")]
    generation: String,
    #[serde(rename = "confirmation")]
    confirmation: Confirmation,
    #[serde(rename = "direction")]
    direction: ArchiveDirection,
    #[serde(rename = "database_sha256")]
    database_sha256: String,
    #[serde(rename = "replaced")]
    replaced: [bool; 7],
    #[serde(rename = "staged")]
    staged: [bool; 7],
    #[serde(rename = "project_id")]
    project_id: String,
    /// Of the archive's bytes as admitted. It is compared and restores nothing.
    #[serde(rename = "archive_sha256")]
    archive_sha256: String,
}

impl Wire {
    fn common(&self) -> CommonFields<'_> {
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

    fn check(&self) -> Result<()> {
        self.common().check()?;
        let bad = if self.format != FORMAT {
            "format"
        } else if validate_project_id(&self.project_id).is_err() {
            "project_id"
        } else if !is_hex(&self.archive_sha256, 64) {
            "archive_sha256"
        } else {
            return Ok(());
        };
        Err(outside_bounds(bad))
    }
}

/// A checked archive marker, made by [`Self::new`] or read by [`Self::decode`].
/// After that only its direction turns, so each version it writes keeps the
/// format number and the binding. It has no Serde implementation, and it lends
/// its R138 fields but no [`Marker`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ArchiveMarker(Wire);

impl ArchiveMarker {
    /// The first version, `forward`, with the R138 fields of `restore`, which
    /// must be `forward` too.
    pub(crate) fn new(restore: Marker, project_id: &str, archive_sha256: &str) -> Result<Self> {
        restore.check()?;
        if restore.direction != Direction::Forward {
            return Err(refused("an archive import starts from a forward restore"));
        }
        let wire = Wire {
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
        wire.check()?;
        Ok(Self(wire))
    }

    pub(crate) fn common(&self) -> CommonFields<'_> {
        self.0.common()
    }

    pub(crate) fn direction(&self) -> ArchiveDirection {
        self.0.direction
    }

    pub(crate) fn project_id(&self) -> &str {
        &self.0.project_id
    }

    pub(crate) fn archive_sha256(&self) -> &str {
        &self.0.archive_sha256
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
        if self.0.direction != ArchiveDirection::Forward {
            return Err(refused("only a forward marker turns"));
        }
        Ok(Self(Wire {
            direction,
            ..self.0.clone()
        }))
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        self.0.check()?;
        Ok(serde_json::to_vec(&self.0).map_err(io::Error::from)?)
    }

    /// One whole archive marker, within a plain marker's size bound, with every
    /// field in bounds.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        if number(bytes)? != FORMAT {
            return Err(refused("its format number is not an archive import's"));
        }
        let wire: Wire =
            serde_json::from_slice(bytes).map_err(|_| refused("it is not one archive marker"))?;
        wire.check()?;
        Ok(Self(wire))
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
            destination_sha256: "12".repeat(32),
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
    fn the_checked_type_has_no_serde_reader_or_writer() {
        // With either implementation two of these apply and the `_` below is
        // ambiguous, so this module stops compiling.
        trait Unimplemented<Which> {
            fn holds() {}
        }
        impl<T> Unimplemented<()> for T {}
        impl<T: Serialize> Unimplemented<u8> for T {}
        impl<T: serde::de::DeserializeOwned> Unimplemented<u16> for T {}
        <ArchiveMarker as Unimplemented<_>>::holds();
    }

    #[test]
    fn a_new_marker_writes_every_field_of_its_restore_and_the_binding_given() {
        let mut expected = serde_json::to_value(restore()).unwrap();
        // The archive's own binding takes the place of a plain restore's.
        expected
            .as_object_mut()
            .expect("an object")
            .remove("destination_sha256")
            .expect("the plain marker's destination");
        expected["format"] = json!(2);
        expected["project_id"] = json!("prj_test1");
        expected["archive_sha256"] = json!("9a".repeat(32));
        assert_eq!(json_of(&archive()), expected);
    }

    #[test]
    fn every_version_lends_the_fields_of_its_restore() {
        let restore = restore();
        let first = archive();
        let read = ArchiveMarker::decode(&first.encode().unwrap()).unwrap();
        for marker in [
            first.clone(),
            first.discovery().unwrap(),
            first.back().unwrap(),
            read,
        ] {
            // Every field is named, so a new one has to be compared here.
            let CommonFields {
                staging,
                replaced_at,
                backup,
                manifest_sha256,
                lineage,
                generation,
                confirmation,
                database_sha256,
                replaced,
                staged,
            } = marker.common();
            assert_eq!(staging, restore.staging);
            assert_eq!(replaced_at, restore.replaced_at);
            assert_eq!(backup, restore.backup);
            assert_eq!(manifest_sha256, restore.manifest_sha256);
            assert_eq!(lineage, restore.lineage);
            assert_eq!(generation, restore.generation);
            assert_eq!(confirmation, restore.confirmation);
            assert_eq!(database_sha256, restore.database_sha256);
            assert_eq!(replaced, restore.replaced);
            assert_eq!(staged, restore.staged);
        }
    }

    #[test]
    fn only_a_forward_restore_begins_an_archive_import() {
        let mut restore = restore();
        restore.direction = Direction::Back;
        // A whole plain marker within its bounds: only its direction is refused.
        restore.encode().unwrap();
        let error = ArchiveMarker::new(restore, "prj_test1", &"0".repeat(64))
            .unwrap_err()
            .to_string();
        assert!(
            error.ends_with("an archive import starts from a forward restore"),
            "{error}"
        );
    }

    #[test]
    fn an_archive_marker_written_as_a_positional_array_is_refused() {
        let object = json_of(&archive());
        let array: Value = [
            "format",
            "staging",
            "replaced_at",
            "backup",
            "manifest_sha256",
            "lineage",
            "generation",
            "confirmation",
            "direction",
            "database_sha256",
            "replaced",
            "staged",
            "project_id",
            "archive_sha256",
        ]
        .iter()
        .map(|name| object[*name].clone())
        .collect();
        // Serde's derived reader takes it for the whole document.
        assert_eq!(
            ArchiveMarker(serde_json::from_value(array.clone()).unwrap()),
            archive()
        );
        for error in refusals(&array) {
            assert!(error.contains("it is not one marker"), "{error}");
        }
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
        assert!(
            error.contains("its format number is not an archive import's"),
            "{error}"
        );

        let first = archive();
        for marker in [
            first.clone(),
            first.discovery().unwrap(),
            first.back().unwrap(),
        ] {
            let bytes = marker.encode().unwrap();
            let error = Marker::decode(&bytes).unwrap_err().to_string();
            assert!(
                error.contains("its format number is an archive import's"),
                "{error}"
            );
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
