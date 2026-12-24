//! Read-side reconciliation. Never open names found inside an index or config.
use super::*;
use serde::de::{Deserializer as _, MapAccess, Visitor};
use std::cmp::Ordering;
use std::collections::BTreeMap;

/// The source is bounded by one index's JSON budget. Entity files are checked one at
/// a time; their contents are not accumulated across a directory.
pub(super) struct IndexPlan {
    /// In identity byte order, without repeats. The store's files are matched in
    /// the same order, so one forward cursor finds each file's entry.
    entries: Vec<IndexEntry>,
    cursor: usize,
    /// The lowest `REPORT_LIMIT` positions. Bounded by that constant and not by
    /// the source, so each insert costs a constant number of comparisons.
    order: BTreeMap<u64, String>,
    next: u64,
    usable: bool,
    stopped: bool,
    omitted: u64,
    /// The entries and the maps built from them stay on the selected ledger for as long as
    /// the plan does: until the store's files have been matched and `finish_index`.
    _hold: Option<crate::import::memory::Reservation>,
}

struct IndexEntry {
    id: String,
    /// One-based place in the index array.
    position: u64,
    /// `None` once a file of this identity has been seen.
    entry: Option<Box<RawValue>>,
}

impl IndexPlan {
    /// The entry for the file `stem`, taken at most once. Calls arrive in
    /// ascending stem byte order (`Check::store`), so the cursor only moves
    /// forward: every comparison consumes an entry or ends the call, which is
    /// linear in the identity and stem bytes.
    fn take(&mut self, stem: &[u8]) -> Option<(u64, Box<RawValue>)> {
        while let Some(next) = self.entries.get_mut(self.cursor) {
            match next.id.as_bytes().cmp(stem) {
                Ordering::Less => self.cursor += 1,
                Ordering::Equal => {
                    self.cursor += 1;
                    let position = next.position;
                    return next.entry.take().map(|entry| (position, entry));
                }
                Ordering::Greater => break,
            }
        }
        None
    }
}

/// The string member `key` of one index entry, as a map of the entry's members
/// would give it: the last of a repeated member, and none for an entry that is not
/// an object or has a member name that does not decode. No map of the members is
/// built, so one entry costs its bytes.
fn identity(entry: &RawValue, key: &str) -> Option<String> {
    struct Member<'k>(&'k str);
    impl<'de> Visitor<'de> for Member<'_> {
        type Value = Option<&'de RawValue>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("an index entry")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut found = None;
            while let Some(name) = map.next_key::<String>()? {
                let value = map.next_value::<&'de RawValue>()?;
                if name == self.0 {
                    found = Some(value);
                }
            }
            Ok(found)
        }
    }
    let found = serde_json::Deserializer::from_str(entry.get())
        .deserialize_map(Member(key))
        .ok()??;
    serde_json::from_str(found.get()).ok()
}

enum IndexRead {
    /// The entries, and the guard of what holding them and the identities taken from them
    /// costs, with the part of it that outlives the plan's construction.
    Value(Vec<Box<RawValue>>, crate::import::memory::Reservation, u64),
    Unreadable,
    Stopped,
}

impl Check<'_> {
    pub(super) fn index_plan(
        &mut self,
        store: Store,
        level: &Level,
    ) -> Result<IndexPlan, PreflightError> {
        let name = OsStr::new("_index.json");
        let path = relative(&[OsStr::new(store.dir()), name]);
        let mut plan = IndexPlan {
            entries: Vec::new(),
            cursor: 0,
            order: BTreeMap::new(),
            next: 1,
            usable: false,
            stopped: false,
            omitted: 0,
            _hold: None,
        };
        let value = if level.names.iter().any(|n| n == name) {
            let Some(file) = self.acquire(&level.dir, name, &path) else {
                plan.stopped = true;
                return Ok(plan);
            };
            let file_id = super::super::identity(&file)?;
            let directory = super::super::identity(&level.dir)?;
            let Some((bytes, _bytes_hold)) =
                self.read_admitted(&file, Limits::JSON.bytes, &path)?
            else {
                plan.stopped = true;
                return Ok(plan);
            };
            self.legacy_pins.push(crate::import::completion::LegacyPin {
                path: path.clone(),
                root: (0, 0),
                directory: Some(directory),
                file: Some(file_id),
                size: bytes.len() as u64,
                sha256: format!("{:x}", Sha256::digest(&bytes)),
            });
            match self.index_bytes(&bytes, &path)? {
                IndexRead::Value(value, hold, kept) => Some((value, hold, kept)),
                IndexRead::Unreadable => None,
                IndexRead::Stopped => {
                    plan.stopped = true;
                    return Ok(plan);
                }
            }
        } else {
            None
        };
        let Some((entries, mut hold, kept)) = value else {
            self.note(
                &path,
                "index_unreadable",
                None,
                "missing or unusable index; entity files are ordered by id",
            );
            return Ok(plan);
        };
        let key = if store == Store::Context { "key" } else { "id" };
        // Extract identities without judging other fields. RawValue preserves
        // valid ignored numbers that a generic Value cannot represent.
        let identities: Vec<_> = entries.iter().map(|entry| identity(entry, key)).collect();
        // Whole-array precedence is part of R122, independent of entry order.
        if identities.iter().any(Option::is_none) {
            self.refuse(&path, "index_entry", None, None, "index entry has no string identity; 1.0 rebuilt such an index; after taking a copy, remove the index to accept id order");
            plan.stopped = true;
            return Ok(plan);
        }
        let count = entries.len() as u64;
        let mut sorted = Vec::with_capacity(entries.len());
        for (position, (id, entry)) in identities.into_iter().zip(entries).enumerate() {
            self.cancelled()?;
            sorted.push(IndexEntry {
                id: id.expect("checked whole array"),
                position: position as u64 + 1,
                entry: Some(entry),
            });
        }
        ByteRadix::sort(&mut sorted, |entry| entry.id.as_bytes());
        self.cancelled()?;
        // Equal identities are now adjacent and keep array order, so the lowest
        // second member of such a pair is the first repeat in the array.
        let repeated = sorted
            .windows(2)
            .filter(|pair| pair[0].id == pair[1].id)
            .map(|pair| &pair[1])
            .min_by_key(|entry| entry.position);
        if let Some(entry) = repeated {
            self.refuse(&path, "index_duplicate", None, Some(bounded(&entry.id)), "repeated identity; 1.0 used such an index only if every entry was a complete entity of this directory's type, and otherwise rebuilt it; after taking a copy, remove the extra entry or remove the index to accept id order");
            plan.stopped = true;
            return Ok(plan);
        }
        plan.usable = true;
        plan.next = count + 1;
        plan.entries = sorted;
        // The identity list and the sort's scratch are gone. What stays is the sorted
        // entries and their text, which the matching consumes.
        plan._hold = hold.split_off(kept);
        Ok(plan)
    }

    #[cfg(test)]
    fn index_read(&mut self, reader: impl Read, path: &str) -> Result<IndexRead, PreflightError> {
        let Some(bytes) = self.read(reader, Limits::JSON.bytes, path)? else {
            return Ok(IndexRead::Stopped);
        };
        self.index_bytes(&bytes, path)
    }

    fn index_bytes(&mut self, bytes: &[u8], path: &str) -> Result<IndexRead, PreflightError> {
        let pass = self.admit(
            path,
            crate::import::preflight::admission::json_pass(bytes.len() as u64),
        )?;
        let shape = shape_json(bytes, Limits::JSON);
        drop(pass);
        match shape {
            Ok(shape) => {
                self.counts().indexes += 1;
                if bytes.iter().copied().find(|b| !b.is_ascii_whitespace()) != Some(b'[') {
                    return Ok(IndexRead::Unreadable);
                }
                // The entries (a box of each one's text, in a vector that grows by
                // doubling), the identities read from them, the set that finds a repeat and
                // the map the files are matched against are admitted before the first is
                // built: all of it is bounded by the entries the structural pass counted.
                let (working, retained) =
                    crate::import::preflight::admission::index(bytes.len() as u64, &shape)
                        .map_or((None, 0), |(working, retained)| (Some(working), retained));
                let hold = self.admit(path, working)?;
                let entries = serde_json::from_slice::<Vec<Box<RawValue>>>(bytes)
                    .expect("JSON budget pass checked an array's syntax");
                Ok(IndexRead::Value(entries, hold, retained))
            }
            Err(r) if r.rule == "parse" => {
                self.counts().indexes += 1;
                Ok(IndexRead::Unreadable)
            }
            Err(r) => {
                self.refusal(path, r);
                Ok(IndexRead::Stopped)
            }
        }
    }

    pub(super) fn index_invalid_file(&mut self, plan: &mut IndexPlan, stem: &[u8]) {
        // The file has already produced its refusal. It exists, so do not also
        // tell the owner that its index names a file that is missing.
        plan.take(stem);
    }

    pub(super) fn index_file(
        &mut self,
        store: &'static str,
        plan: &mut IndexPlan,
        stem: &[u8],
        value: &DocumentContent,
    ) -> Result<Option<u64>, PreflightError> {
        if plan.stopped {
            return Ok(None);
        }
        let id = std::str::from_utf8(stem).expect("validated ASCII stem");
        let path = format!("{store}/_index.json");
        let position = match plan.take(stem) {
            Some((position, entry)) => {
                // Matching parses the document and its entry level by level into maps of
                // owned names over borrowed members: admitted from what each holds.
                let document = value.0.as_deref().map_or(0, |view| view.get().len() as u64);
                let _compare = self.admit(
                    &path,
                    crate::import::preflight::admission::comparison(
                        value.2,
                        document,
                        entry.get().len() as u64,
                    ),
                )?;
                if !value.matches(&entry) {
                    self.note(
                        &path,
                        "index_differs",
                        Some(bounded(id)),
                        "entity content is taken from its file, not its index",
                    );
                }
                position
            }
            None => {
                if plan.usable {
                    self.note(
                        &path,
                        "index_unlisted",
                        Some(bounded(id)),
                        "entity file is not listed in its index; appended in id order",
                    );
                }
                let position = plan.next;
                plan.next += 1;
                position
            }
        };
        plan.order.insert(position, id.to_owned());
        if plan.order.len() > crate::import::preflight::REPORT_LIMIT {
            plan.order.pop_last();
            plan.omitted += 1;
        }
        Ok(Some(position))
    }

    pub(super) fn finish_index(&mut self, store: &'static str, plan: IndexPlan) {
        if plan.stopped {
            return;
        }
        let path = format!("{store}/_index.json");
        for missing in plan.entries.iter().filter(|entry| entry.entry.is_some()) {
            self.note(
                &path,
                "index_missing_file",
                Some(bounded(&missing.id)),
                "index entry has no entity file; skipped without opening its identity as a path",
            );
        }
        self.report.order.more += plan.omitted;
        for (position, id) in plan.order {
            self.report.order.push(OrderedEntity {
                store,
                id: bounded(&id),
                position,
            });
        }
    }

    pub(super) fn config_unknown_notes(&mut self, path: &str, value: &Value, prefix: &str) {
        if let Some(map) = value.as_object() {
            for (key, value) in map {
                // Bound each component before concatenating, including at every level.
                let key = if prefix.is_empty() {
                    key.chars().take(DETAIL_CHARS).collect()
                } else {
                    format!(
                        "{prefix}.{}",
                        key.chars().take(DETAIL_CHARS).collect::<String>()
                    )
                };
                if value.is_object() && !value.as_object().expect("object").is_empty() {
                    self.config_unknown_notes(path, value, &key);
                } else {
                    self.note(path, "unknown_config", Some(bounded(&key)), "unknown key is kept inert in legacy.config; its value is never interpreted");
                }
            }
        }
    }
}

/// Only schema-named keys leave the inert legacy object. Values stay JSON text.
/// Candidate row representation is deliberately independent of the runtime defaults.
pub(super) fn native_config(
    value: &Value,
    schema: &Value,
    unknown: &Value,
) -> Vec<orch_core::store::ConfigEntry> {
    use orch_core::store::ConfigEntry;
    fn leaves(value: &Value, schema: &Value, path: &str, rows: &mut Vec<ConfigEntry>) {
        if let (Some(map), Some(expected)) = (value.as_object(), schema.as_object()) {
            for (key, child_schema) in expected {
                if let Some(child) = map.get(key) {
                    let path = if path.is_empty() {
                        key.clone()
                    } else {
                        format!("{path}.{key}")
                    };
                    let prompt_schema = serde_json::json!({"template":null,"system_template":null,"user_template":null});
                    leaves(
                        child,
                        if path == "prompt" && child.is_object() {
                            &prompt_schema
                        } else {
                            child_schema
                        },
                        &path,
                        rows,
                    );
                }
            }
        } else {
            rows.push(ConfigEntry {
                key: if path == "scheduling.max_concurrent_agents" {
                    "run_cap".into()
                } else {
                    path.into()
                },
                value: value.to_string(),
            });
        }
    }
    let mut rows = Vec::new();
    leaves(value, schema, "", &mut rows);
    rows.push(ConfigEntry {
        key: "legacy.config".into(),
        value: unknown.to_string(),
    });
    rows
}

/// Frozen 1.0 defaults (fb6a1e1), independent of later product defaults. Optional
/// keys are present as null so unknown-key classification knows their names too.
pub(super) fn legacy_defaults() -> Value {
    serde_json::json!({
        "project": {"name":"my-project", "description":null},
        "defaults": {
            "agent": {"adapter":"claude", "approval_policy":"auto", "max_turns":50,
                "timeout_ms":3600000, "stall_timeout_ms":600000, "workspace_mode":"worktree", "prompt_mode":"normal"},
            "task": {"max_attempts":3, "priority":3}
        },
        "scheduling": {"poll_interval_ms":10000, "max_concurrent_agents":6,
            "retry_base_delay_ms":10000, "retry_max_delay_ms":300000},
        "prompt": null,
        "peer": {"name":null,"listen":null}
    })
}

pub(super) fn unknown_config(value: &Value, schema: &Value) -> Value {
    let Some(map) = value.as_object() else {
        return serde_json::json!({});
    };
    let mut unknown = serde_json::Map::new();
    for (key, value) in map {
        let expected = if key == "prompt" && schema.get(key).is_some_and(Value::is_null) {
            Some(serde_json::json!({"template":null,"system_template":null,"user_template":null}))
        } else {
            schema.get(key).cloned()
        };
        match expected {
            None => {
                unknown.insert(key.clone(), value.clone());
            }
            Some(expected) if expected.is_object() => {
                let child = unknown_config(value, &expected);
                if child.as_object().is_some_and(|m| !m.is_empty()) {
                    unknown.insert(key.clone(), child);
                }
            }
            _ => {}
        }
    }
    Value::Object(unknown)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Fault {
        bytes: &'static [u8],
        offset: usize,
        fired: bool,
        kind: io::ErrorKind,
    }
    impl Read for Fault {
        fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
            if self.offset == 2 && !self.fired {
                self.fired = true;
                return Err(self.kind.into());
            }
            let n = out.len().min(2).min(self.bytes.len() - self.offset);
            out[..n].copy_from_slice(&self.bytes[self.offset..self.offset + n]);
            self.offset += n;
            Ok(n)
        }
    }

    #[test]
    fn an_index_read_error_stops_and_an_interrupted_read_is_retried() {
        let options = Options::default();
        let probe = crate::import::preflight::SystemProbe;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        for kind in [io::ErrorKind::Interrupted, io::ErrorKind::PermissionDenied] {
            let mut check = Check::new(&options, &probe, &runtime);
            let fault = Fault {
                bytes: br#"[{"id":"b"}]"#,
                offset: 0,
                fired: false,
                kind,
            };
            let result = check.index_read(fault, "tasks/_index.json").unwrap();
            if kind == io::ErrorKind::Interrupted {
                assert!(matches!(result, IndexRead::Value(..)));
                assert!(!check.report.refused());
            } else {
                assert!(matches!(result, IndexRead::Stopped));
                assert_eq!(check.report.refusals.listed[0].rule, "io");
                assert_eq!(check.report.refusals.listed[0].path, "tasks/_index.json");
            }
            assert!(
                !check
                    .report
                    .notes
                    .listed
                    .iter()
                    .any(|f| f.rule == "index_unreadable")
            );
        }
    }

    fn entry_text(text: &str) -> Box<RawValue> {
        serde_json::from_str(text).unwrap()
    }

    #[test]
    fn an_identity_is_what_a_map_of_the_members_would_give() {
        for text in [
            r#"{"id":"a"}"#,
            r#"{"x":{"id":"nested"},"id":"a","y":[1e999]}"#,
            r#"{"id":"first","id":"last"}"#,
            r#"{"id":"first","id":2}"#,
            r#"{"id":2,"id":"last"}"#,
            r#"{"\u0069d":"escaped name"}"#,
            r#"{"id":"a\u0000b"}"#,
            r#"{"id":"\ud800"}"#,
            r#"{"\ud800":1,"id":"a"}"#,
            r#"{"key":"a"}"#,
            r#"{}"#,
            r#"[{"id":"a"}]"#,
            r#""id""#,
            r#"null"#,
        ] {
            let entry = entry_text(text);
            let expected = serde_json::from_str::<BTreeMap<String, &RawValue>>(entry.get())
                .ok()
                .and_then(|map| {
                    map.get("id")
                        .and_then(|id| serde_json::from_str::<String>(id.get()).ok())
                });
            assert_eq!(identity(&entry, "id"), expected, "{text}");
        }
    }

    fn index_of(check: &mut Check<'_>, ids: &[&str]) -> IndexPlan {
        let dir = tempfile::tempdir().unwrap();
        let entries: Vec<_> = ids.iter().map(|id| serde_json::json!({"id": id})).collect();
        std::fs::write(
            dir.path().join("_index.json"),
            serde_json::to_vec(&entries).unwrap(),
        )
        .unwrap();
        let level = Level {
            dir: ConfinedDir::open(dir.path()).unwrap(),
            names: vec![OsString::from("_index.json")],
        };
        check.index_plan(Store::Tasks, &level).unwrap()
    }

    #[test]
    fn a_repeated_identity_is_the_first_repeat_of_the_array_not_of_the_byte_order() {
        let options = Options::default();
        let probe = crate::import::preflight::SystemProbe;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        for (ids, named) in [
            (&["z", "b", "b", "a", "a"][..], "b"),
            (&["a", "b", "c", "b", "a"][..], "b"),
            (&["m", "m", "m"][..], "m"),
            (&["a-b", "a", "a-b"][..], "a-b"),
        ] {
            let mut check = Check::new(&options, &probe, &runtime);
            let mut plan = index_of(&mut check, ids);
            assert!(plan.stopped && !plan.usable, "{ids:?}");
            assert!(plan.take(named.as_bytes()).is_none());
            let findings = &check.report.refusals.listed;
            assert_eq!(findings.len(), 1, "{ids:?}");
            assert_eq!(findings[0].rule, "index_duplicate");
            assert_eq!(findings[0].observed.as_deref(), Some(named), "{ids:?}");
        }
    }

    #[test]
    fn files_in_stem_order_take_their_entries_once_and_leave_the_rest_in_byte_order() {
        let options = Options::default();
        let probe = crate::import::preflight::SystemProbe;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut check = Check::new(&options, &probe, &runtime);
        let mut plan = index_of(&mut check, &["c", "zz", "a-b", "b", "A", "a"]);
        assert!(plan.usable);
        assert_eq!(plan.next, 7);
        // "0" precedes every entry, "a0" falls between two, "d" passes the
        // missing "b" and "c" is not asked for twice.
        let taken: Vec<_> = ["0", "a", "a-b", "a0", "c", "d"]
            .into_iter()
            .map(|stem| plan.take(stem.as_bytes()).map(|(position, _)| position))
            .collect();
        assert_eq!(taken, [None, Some(6), Some(3), None, Some(1), None]);
        check.finish_index("tasks", plan);
        let missing: Vec<_> = check
            .report
            .notes
            .listed
            .iter()
            .filter(|f| f.rule == "index_missing_file")
            .map(|f| f.observed.as_deref().unwrap())
            .collect();
        assert_eq!(missing, ["A", "b", "zz"]);
    }
}
