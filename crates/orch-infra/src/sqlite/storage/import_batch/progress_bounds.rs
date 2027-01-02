//! Disposable structural prepass; owns no destination strings or collections.
use serde::{
    Deserialize,
    de::{self, DeserializeSeed, SeqAccess, Visitor},
};
use serde_json::value::RawValue;
use std::fmt;

type Checked<T> = Result<T, &'static str>;

pub(in crate::sqlite::storage) fn raw_limit(source: &str) -> Checked<usize> {
    // Source is the already checked canonical UTF-8 path. The Task id equals
    // its ext4 filename stem (ASCII); 255 is conservative on this pinned host.
    source
        .len()
        .checked_mul(6)
        .and_then(|n| n.checked_add(4096 + 255))
        .ok_or("progress bound overflow")
}

struct Text<'a> {
    limit: usize,
    exact: Option<&'a str>,
}
impl<'de> DeserializeSeed<'de> for Text<'_> {
    type Value = ();
    fn deserialize<D: de::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_str(self)
    }
}
impl<'de> Visitor<'de> for Text<'_> {
    type Value = ();
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("bounded string")
    }
    fn visit_str<E: de::Error>(self, s: &str) -> Result<(), E> {
        if s.len() > self.limit || self.exact.is_some_and(|expected| expected != s) {
            return Err(E::custom("progress string bound"));
        }
        Ok(())
    }
}
fn text(raw: &RawValue, limit: usize, exact: Option<&str>) -> Checked<()> {
    Text { limit, exact }
        .deserialize(&mut serde_json::Deserializer::from_str(raw.get()))
        .map_err(|_| "progress string bound")
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(
    dead_code,
    reason = "Serde checks these fields for shape and type without retaining owned values"
)]
struct Progress<'a> {
    #[serde(borrow)]
    source: &'a RawValue,
    status: &'a RawValue,
    #[serde(default)]
    version: Option<u32>,
    #[serde(default)]
    task_inventory: Option<&'a RawValue>,
    #[serde(default)]
    task_rank: Option<u64>,
    #[serde(default)]
    task: Option<&'a RawValue>,
    #[serde(default)]
    legacy_files: Option<&'a RawValue>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(
    dead_code,
    reason = "Serde checks these fields for shape and type without retaining owned values"
)]
struct Pin<'a> {
    #[serde(borrow)]
    path: &'a RawValue,
    root: (u64, u64),
    directory: Option<(u64, u64)>,
    file: Option<(u64, u64)>,
    size: u64,
    sha256: &'a RawValue,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(
    dead_code,
    reason = "Serde checks these fields for shape and type without retaining owned values"
)]
struct Stage<'a> {
    #[serde(borrow)]
    id: &'a RawValue,
    sha256: &'a RawValue,
    source: &'a RawValue,
    position: u64,
    phase: &'a RawValue,
    next: u64,
    encoding: &'a RawValue,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(
    dead_code,
    reason = "Serde checks these fields for shape and type without retaining owned values"
)]
struct Provenance<'a> {
    root: (u64, u64),
    state: (u64, u64),
    directory: (u64, u64),
    file: (u64, u64),
    bytes: u64,
    rank: u64,
    #[serde(borrow)]
    inventory: &'a RawValue,
    previous_inventory: &'a RawValue,
}
struct Pins;
impl<'de> Visitor<'de> for Pins {
    type Value = ();
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("at most six legacy pins")
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        let mut count = 0;
        while let Some(raw) = seq.next_element::<&RawValue>()? {
            if count == 6 {
                return Err(de::Error::custom("too many legacy pins"));
            }
            let pin: Pin<'_> = serde_json::from_str(raw.get()).map_err(de::Error::custom)?;
            // Fixed paths, not an arbitrary bounded-but-owned destination path.
            let valid = crate::import::completion::LEGACY_PATHS
                .iter()
                .any(|p| text(pin.path, p.len(), Some(p)).is_ok());
            if !valid {
                return Err(de::Error::custom("invalid legacy pin path"));
            }
            text(pin.sha256, 64, None).map_err(de::Error::custom)?;
            count += 1;
        }
        Ok(())
    }
}

pub(in crate::sqlite::storage) fn validate(value: &str, source: &str) -> Checked<()> {
    if value.len() > raw_limit(source)? {
        return Err("progress raw bound");
    }
    let (mut depth, mut string, mut escaped) = (0usize, false, false);
    for byte in value.bytes() {
        if string {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                string = false;
            }
        } else {
            match byte {
                b'"' => string = true,
                b'{' | b'[' => {
                    depth += 1;
                    if depth > 8 {
                        return Err("progress depth");
                    }
                }
                b'}' | b']' => {
                    depth = depth.saturating_sub(1);
                }
                _ => (),
            }
        }
    }
    let shape: Progress<'_> = serde_json::from_str(value).map_err(|_| "progress shape")?;
    text(shape.source, source.len(), Some(source))?;
    text(shape.status, 10, Some("unfinished"))?;
    if let Some(hash) = shape.task_inventory {
        text(hash, 64, None)?;
    }
    if let Some(pins) = shape.legacy_files {
        serde::Deserializer::deserialize_seq(
            &mut serde_json::Deserializer::from_str(pins.get()),
            Pins,
        )
        .map_err(|_| "progress legacy pin bounds")?;
    }
    if let Some(raw) = shape.task {
        let stage: Stage<'_> =
            serde_json::from_str(raw.get()).map_err(|_| "progress stage shape")?;
        text(stage.id, 255, None)?;
        text(stage.sha256, 64, None)?;
        text(stage.phase, 16, None)?;
        text(stage.encoding, 64, None)?;
        let p: Provenance<'_> =
            serde_json::from_str(stage.source.get()).map_err(|_| "progress provenance shape")?;
        text(p.inventory, 64, None)?;
        text(p.previous_inventory, 64, None)?;
    }
    Ok(())
}

pub(super) fn row(
    row: &rusqlite::Row<'_>,
    column: usize,
    source: &str,
) -> rusqlite::Result<String> {
    let raw = row
        .get_ref(column)?
        .as_str()
        .map_err(|_| rusqlite::Error::InvalidQuery)?;
    // Borrow first. Serde's escaped-string scratch is bounded by raw_limit;
    // there is no Value, String or Vec from this row before this prepass.
    validate(raw, source).map_err(|_| rusqlite::Error::InvalidQuery)?;
    Ok(raw.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn value() -> serde_json::Value {
        serde_json::json!({"source":"/private/source","status":"unfinished","legacy_files":[{"path":"state.json","root":[1,2],"directory":null,"file":null,"size":0,"sha256":""}]})
    }
    #[test]
    fn experimental_progress_structure_bounds_precede_ownership() {
        let src = "/private/source";
        let mut v = value();
        assert!(validate(&v.to_string(), src).is_ok());
        let pin = v["legacy_files"][0].clone();
        v["legacy_files"] = serde_json::json!([
            pin.clone(),
            pin.clone(),
            pin.clone(),
            pin.clone(),
            pin.clone(),
            pin.clone()
        ]);
        assert!(validate(&v.to_string(), src).is_ok());
        v["legacy_files"].as_array_mut().unwrap().push(pin);
        assert!(validate(&v.to_string(), src).is_err());
        let mut v = value();
        v["legacy_files"][0]["sha256"] = "x".repeat(65).into();
        assert!(validate(&v.to_string(), src).is_err());
        assert!(
            validate(
                r#"{"source":"/private/source","status":"unfinished","status":"unfinished"}"#,
                src
            )
            .is_err()
        );
        assert!(
            validate(
                r#"{"source":"/private/source","status":"unfinished","other":[]}"#,
                src
            )
            .is_err()
        );
        assert!(
            validate(
                &format!("{}{}", value(), " ".repeat(raw_limit(src).unwrap())),
                src
            )
            .is_err()
        );
        let escaped = r#"{"source":"\u002fprivate/source","status":"unfinished"}"#;
        assert!(validate(escaped, src).is_ok());
        let nested = format!(
            r#"{{"source":"/private/source","status":"unfinished","task":{}0{}}}"#,
            "[".repeat(9),
            "]".repeat(9)
        );
        assert!(validate(&nested, src).is_err());
    }
    #[test]
    fn experimental_borrowed_row_refuses_oversize_and_keeps_valid_progress() {
        let c = rusqlite::Connection::open_in_memory().unwrap();
        let src = "/private/source";
        let good = value().to_string();
        assert_eq!(
            c.query_row("SELECT ?1", [&good], |r| row(r, 0, src))
                .unwrap(),
            good
        );
        let too_big = "x".repeat(raw_limit(src).unwrap() + 1);
        assert!(
            c.query_row("SELECT ?1", [&too_big], |r| row(r, 0, src))
                .is_err()
        );
        assert!(
            c.query_row("SELECT zeroblob(10)", [], |r| row(r, 0, src))
                .is_err()
        );
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(
    dead_code,
    reason = "Serde checks these fields for shape and type without retaining owned values"
)]
struct Events<'a> {
    #[serde(borrow)]
    source: &'a RawValue,
    hash: &'a RawValue,
    run: &'a RawValue,
    items: u64,
    events: u64,
    gaps: u64,
    last: u64,
    complete: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(
    dead_code,
    reason = "Serde checks these fields for shape and type without retaining owned values"
)]
struct Attachment<'a> {
    #[serde(borrow)]
    source: &'a RawValue,
    task: &'a RawValue,
    name: &'a RawValue,
    hash: &'a RawValue,
    bytes: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(
    dead_code,
    reason = "Serde checks these fields for shape and type without retaining owned values"
)]
struct State<'a> {
    version: u32,
    #[serde(borrow)]
    source: StateSource<'a>,
    plan: &'a RawValue,
    groups: usize,
    retries: usize,
    complete: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(
    dead_code,
    reason = "Serde checks these fields for shape and type without retaining owned values"
)]
struct StateSource<'a> {
    root: (u64, u64),
    directory: (u64, u64),
    file: Option<(u64, u64)>,
    bytes: u64,
    #[serde(borrow)]
    sha256: &'a RawValue,
}
pub(super) fn checkpoint_row(
    row: &rusqlite::Row<'_>,
    column: usize,
    source: &str,
    kind: &str,
) -> rusqlite::Result<String> {
    let raw = row
        .get_ref(column)?
        .as_str()
        .map_err(|_| rusqlite::Error::InvalidQuery)?;
    let check = || -> Checked<()> {
        if raw.len() > raw_limit(source)? {
            return Err("checkpoint raw bound");
        }
        match kind {
            "event" => {
                let p: Events<'_> = serde_json::from_str(raw).map_err(|_| "event shape")?;
                text(p.source, source.len(), Some(source))?;
                text(p.hash, 64, None)?;
                text(p.run, 255, None)?;
            }
            "attachment" => {
                let p: Attachment<'_> =
                    serde_json::from_str(raw).map_err(|_| "attachment shape")?;
                text(p.source, source.len(), Some(source))?;
                text(p.hash, 64, None)?;
                text(p.task, 255, None)?;
                text(p.name, 255, None)?;
            }
            "state" => {
                let p: State<'_> = serde_json::from_str(raw).map_err(|_| "state shape")?;
                text(p.plan, 64, None)?;
                text(p.source.sha256, 64, None)?;
            }
            _ => return Err("unknown checkpoint kind"),
        }
        Ok(())
    };
    check().map_err(|_| rusqlite::Error::InvalidQuery)?;
    Ok(raw.to_owned())
}
pub(super) fn bounded_column(
    row: &rusqlite::Row<'_>,
    column: usize,
    limit: usize,
) -> rusqlite::Result<String> {
    let raw = row
        .get_ref(column)?
        .as_str()
        .map_err(|_| rusqlite::Error::InvalidQuery)?;
    if raw.len() > limit {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(raw.to_owned())
}

#[cfg(test)]
mod checkpoint_tests {
    use super::*;
    #[test]
    fn experimental_checkpoint_fields_are_bounded_while_borrowed() {
        let c = rusqlite::Connection::open_in_memory().unwrap();
        let src = "/private/source";
        for (kind, mut value, field, limit) in [
            (
                "event",
                serde_json::json!({"source":src,"hash":"a".repeat(64),"run":"r","items":0,"events":0,"gaps":0,"last":0,"complete":false}),
                "run",
                255,
            ),
            (
                "attachment",
                serde_json::json!({"source":src,"task":"t","name":"n","hash":"a".repeat(64),"bytes":0}),
                "name",
                255,
            ),
            (
                "state",
                serde_json::json!({"version":1,"source":{"root":[1,2],"directory":[1,2],"file":null,"bytes":0,"sha256":""},"plan":"a".repeat(64),"groups":0,"retries":0,"complete":false}),
                "plan",
                64,
            ),
        ] {
            let encoded = value.to_string();
            assert_eq!(
                c.query_row("SELECT ?1", [&encoded], |r| checkpoint_row(r, 0, src, kind))
                    .unwrap(),
                encoded
            );
            value[field] = "x".repeat(limit + 1).into();
            assert!(
                c.query_row("SELECT ?1", [value.to_string()], |r| checkpoint_row(
                    r, 0, src, kind
                ))
                .is_err()
            );
        }
        let src = format!("/{}", "x".repeat(5000));
        let raw = serde_json::json!({"source":src,"status":"unfinished"}).to_string();
        assert!(validate(&raw, &src).is_ok());
    }
}
