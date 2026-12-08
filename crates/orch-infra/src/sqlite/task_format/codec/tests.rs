use super::*;
use orch_domain::{ReviewCriterion, ReviewResult, TaskProof, WorkspaceMode};

fn task() -> Task {
    serde_json::from_value(serde_json::json!({
        "id":"tsk_Test", "title":"sample", "description":"", "status":"todo", "priority":-3,
        "labels":["b","a","b"], "depends_on":["z","a","z"],
        "created_at":"2026-11-20T10:00:00.000Z", "updated_at":"2026-11-20T10:00:00.000Z",
        "attempts":0, "max_attempts":3,
    }))
    .unwrap()
}

fn detail(text: &str) -> Detail {
    Detail {
        inline: Some(text.into()),
        bytes: text.len() as u64,
        sha256: BlobHash::of(text.as_bytes()).to_string(),
        refs: BTreeMap::new(),
    }
}

#[test]
fn an_absent_proof_and_workspace_mode_stay_absent_and_an_empty_proof_and_a_mode_word_are_kept() {
    let (_temp, data) = crate::sqlite::test_data();
    let store = DiskBlobStore::open(data.root()).unwrap();
    let mut task = task();
    let encoded = encode(&store, &task).unwrap();
    assert!(!encoded.inline.as_ref().unwrap().contains("proof"));
    assert!(!encoded.inline.as_ref().unwrap().contains("workspace_mode"));
    assert_eq!(decode(&store, &encoded).unwrap(), task);
    task.proof = Some(TaskProof::default());
    task.workspace_mode = Some(WorkspaceMode::Worktree);
    task.scope = Some(vec![]);
    task.review_criteria = Some(vec![]);
    task.review_results = Some(vec![]);
    task.attachments = Some(vec![]);
    task.feedback = Some(String::new());
    let encoded = encode(&store, &task).unwrap();
    let json = encoded.inline.as_ref().unwrap();
    assert!(json.contains(r#""proof":{"files_changed":[]}"#));
    assert!(json.contains(r#""workspace_mode":"worktree""#));
    assert_eq!(json, &serde_json::to_string(&task).unwrap());
    assert_eq!(decode(&store, &encoded).unwrap(), task);
}

#[test]
fn explicit_null_and_a_proof_without_files_changed_are_refused() {
    let (_temp, data) = crate::sqlite::test_data();
    let store = DiskBlobStore::open(data.root()).unwrap();
    let task = task();
    for key in [
        "assignee",
        "workspace_mode",
        "workspace",
        "proof",
        "review_criteria",
        "review_results",
        "scope",
        "feedback",
        "goalId",
        "attachments",
    ] {
        let mut json = serde_json::to_value(&task).unwrap();
        json[key] = Value::Null;
        assert!(
            matches!(
                decode(&store, &detail(&json.to_string())),
                Err(CodecError::Invalid { .. })
            ),
            "{key}"
        );
    }
    for proof in [
        serde_json::json!({}),
        serde_json::json!({"files_changed":[], "remote":null}),
        serde_json::json!({"files_changed":[], "extra":false}),
    ] {
        let mut json = serde_json::to_value(&task).unwrap();
        json["proof"] = proof;
        assert!(matches!(
            decode(&store, &detail(&json.to_string())),
            Err(CodecError::Invalid { .. })
        ));
    }
}

#[test]
fn strict_decode_refuses_unknown_duplicate_missing_wrong_and_lossy_values() {
    let (_temp, data) = crate::sqlite::test_data();
    let store = DiskBlobStore::open(data.root()).unwrap();
    let text = serde_json::to_string(&task()).unwrap();
    for (from, to) in [
        (r#""priority":-3"#, r#""priority":-3,"priority":-3"#),
        (r#""priority":-3"#, r#""priority":-3.0"#),
        (r#""priority":-3"#, r#""priority":-3e0"#),
        (r#""priority":-3"#, r#""priority":9223372036854775808"#),
        (r#""attempts":0"#, r#""attempts":4294967296"#),
        (r#""attempts":0"#, r#""attempts":-1"#),
        (r#""max_attempts":3"#, r#""max_attempts":3.0"#),
        (r#""title":"sample""#, r#""title":false"#),
        (r#""status":"todo""#, r#""status":"unknown""#),
        (r#""priority":-3,"labels""#, r#""labels""#),
        (r#""priority":-3"#, r#""priority":-3,"extra":true"#),
    ] {
        assert!(text.contains(from), "test mutation must match: {from}");
        assert!(
            matches!(
                decode(&store, &detail(&text.replace(from, to))),
                Err(CodecError::Invalid { .. })
            ),
            "{to}"
        );
    }
    for priority in [i64::MIN, i64::MAX] {
        let mut task = task();
        task.priority = priority;
        task.attempts = u32::MAX;
        assert_eq!(
            decode(&store, &encode(&store, &task).unwrap()).unwrap(),
            task
        );
    }
    let mut value = serde_json::to_value(task()).unwrap();
    value["review_results"] =
        serde_json::json!([{"criterion":"lint", "passed":true, "output":"x"}]);
    let text = value.to_string();
    for (from, to) in [
        (r#""output":"x""#, r#""output":"x","output":"x"#),
        (r#""passed":true"#, r#""passed":true,"unknown":0"#),
        (r#""criterion":"lint""#, r#""criterion":"invalid""#),
        (r#""passed":true"#, r#""passed":1"#),
    ] {
        assert!(text.contains(from));
        assert!(matches!(
            decode(&store, &detail(&text.replace(from, to))),
            Err(CodecError::Invalid { .. })
        ));
    }
}

#[test]
fn all_nested_text_and_ordered_duplicate_lists_round_trip_with_exact_locators() {
    let (_temp, data) = crate::sqlite::test_data();
    let store = DiskBlobStore::open(data.root()).unwrap();
    let large = "é".repeat(32769);
    let mut task = task();
    task.title = large.clone();
    task.description = large.clone();
    task.workspace = Some(large.clone());
    task.feedback = Some(large.clone());
    task.proof = Some(TaskProof {
        remote: Some(large.clone()),
        branch: Some(large.clone()),
        pr_url: Some(large.clone()),
        files_changed: vec![large.clone(), "b".into(), large.clone()],
        test_results: Some(large.clone()),
        agent_summary: Some(large.clone()),
    });
    task.review_criteria = Some(vec![
        ReviewCriterion::Lint,
        ReviewCriterion::TestPass,
        ReviewCriterion::Lint,
    ]);
    task.review_results = Some(vec![ReviewResult {
        criterion: ReviewCriterion::Lint,
        passed: false,
        output: large.clone(),
    }]);
    task.labels.extend([large.clone(), large.clone()]);
    task.depends_on.extend([large.clone(), large.clone()]);
    task.scope = Some(vec![large.clone(), "x".into(), large.clone()]);
    task.attachments = Some(vec!["../is-only-data".into(), large.clone()]);
    let encoded = encode(&store, &task).unwrap();
    assert_eq!(
        encoded.refs.keys().map(String::as_str).collect::<Vec<_>>(),
        [
            "/attachments/1",
            "/depends_on/3",
            "/depends_on/4",
            "/description",
            "/feedback",
            "/labels/3",
            "/labels/4",
            "/proof/agent_summary",
            "/proof/branch",
            "/proof/files_changed/0",
            "/proof/files_changed/2",
            "/proof/pr_url",
            "/proof/remote",
            "/proof/test_results",
            "/review_results/0/output",
            "/scope/0",
            "/scope/2",
            "/title",
            "/workspace",
        ]
    );
    assert_eq!(decode(&store, &encoded).unwrap(), task);
    let physical = encoded.inline.as_ref().unwrap();
    assert!(!physical.contains(&large));
    assert!(physical.contains("$blob"));
    assert!(
        encoded
            .refs
            .values()
            .all(|rows| rows.len() == 1 && rows[0].size == large.len() as u64)
    );
}

#[test]
fn aggregate_detail_threshold_and_exact_reference_coverage_are_checked() {
    let (_temp, data) = crate::sqlite::test_data();
    let store = DiskBlobStore::open(data.root()).unwrap();
    let mut task = task();
    task.labels = vec!["small".repeat(100); 200];
    let encoded = encode(&store, &task).unwrap();
    assert!(encoded.inline.is_none());
    assert!(encoded.bytes > 65536);
    assert_eq!(
        encoded.refs.keys().map(String::as_str).collect::<Vec<_>>(),
        [""]
    );
    assert_eq!(decode(&store, &encoded).unwrap(), task);
    let mut broken = encoded.clone();
    broken.refs.remove("");
    assert!(matches!(
        decode(&store, &broken),
        Err(CodecError::Invalid { .. })
    ));
    let mut broken = encoded.clone();
    broken
        .refs
        .insert("/unknown".into(), encoded.refs[""].clone());
    assert!(matches!(
        decode(&store, &broken),
        Err(CodecError::Invalid { .. })
    ));
    let mut broken = encoded.clone();
    broken.refs.get_mut("").unwrap()[0].ordinal = 1;
    assert!(matches!(
        decode(&store, &broken),
        Err(CodecError::Invalid { .. })
    ));
    let mut broken = encoded.clone();
    broken.sha256 = "0".repeat(64);
    assert!(matches!(
        decode(&store, &broken),
        Err(CodecError::Invalid { .. })
    ));
}

#[test]
fn key_and_timestamp_validation_precedes_publication() {
    let (_temp, data) = crate::sqlite::test_data();
    let store = DiskBlobStore::open(data.root()).unwrap();
    let mut task = task();
    task.description = "large".repeat(14000);
    for field in ["id", "assignee", "goalId"] {
        let mut value = serde_json::to_value(&task).unwrap();
        value[field] = Value::String("k".repeat(65537));
        let task: Task = serde_json::from_value(value).unwrap();
        assert!(matches!(
            encode(&store, &task),
            Err(CodecError::Unrepresentable(_))
        ));
    }
    for time in [
        "2026-11-20T10:00:00Z",
        "2026-11-20T10:00:00.000000Z",
        "2026-11-20T11:00:00.000+01:00",
        "2026-13-20T10:00:00.000Z",
        "-000001-01-01T00:00:00.000Z",
    ] {
        task.created_at = time.into();
        assert!(matches!(
            encode(&store, &task),
            Err(CodecError::Unrepresentable(_))
        ));
    }
    // An invalid key/time must not even publish the otherwise-valid description.
    assert!(
        store
            .get(&BlobHash::of(task.description.as_bytes()))
            .is_err()
    );
    assert_eq!(
        milliseconds("0000-01-01T00:00:00.000Z").unwrap(),
        -62_167_219_200_000
    );
}

#[test]
fn malformed_tags_wrong_locators_and_unregistered_extra_references_are_refused() {
    let (_temp, data) = crate::sqlite::test_data();
    let store = DiskBlobStore::open(data.root()).unwrap();
    let mut task = task();
    task.description = "a".repeat(65537);
    let encoded = encode(&store, &task).unwrap();
    let mut missing = encoded.clone();
    missing.refs.clear();
    assert!(matches!(
        decode(&store, &missing),
        Err(CodecError::Invalid { .. })
    ));
    let text = encoded.inline.as_ref().unwrap();
    for (from, to) in [
        ("\"chunks\":1", "\"chunks\":1,\"chunks\":1"),
        ("\"chunks\":1", "\"chunks\":1.0"),
        ("\"chunks\":1", "\"chunks\":1,\"extra\":false"),
        ("\"bytes\":65537", "\"bytes\":65536"),
        ("\"$blob\":", "\"$wrong\":"),
    ] {
        assert!(text.contains(from));
        let mut broken = detail(&text.replace(from, to));
        broken.refs = encoded.refs.clone();
        assert!(matches!(
            decode(&store, &broken),
            Err(CodecError::Invalid { .. })
        ));
    }
    let mut broken = encoded.clone();
    broken
        .refs
        .insert("/title".into(), encoded.refs["/description"].clone());
    assert!(matches!(
        decode(&store, &broken),
        Err(CodecError::Invalid { .. })
    ));
}

#[test]
fn inline_root_and_text_boundaries_have_the_prescribed_physical_form() {
    let (_temp, data) = crate::sqlite::test_data();
    let store = DiskBlobStore::open(data.root()).unwrap();
    let mut task = task();
    let fixed = serde_json::to_vec(&task).unwrap().len();
    for length in [65536, 65537] {
        task.description = "a".repeat(length - fixed);
        let encoded = encode(&store, &task).unwrap();
        assert_eq!(encoded.bytes, length as u64);
        assert_eq!(encoded.inline.is_some(), length == 65536);
        assert_eq!(encoded.refs.contains_key(""), length == 65537);
        assert_eq!(decode(&store, &encoded).unwrap(), task);
    }
    for length in [65536, 65537] {
        task.description = "a".repeat(length);
        let encoded = encode(&store, &task).unwrap();
        assert_eq!(encoded.refs.contains_key("/description"), length == 65537);
        // The exactly-inline field can make the aggregate detail indirect.
        assert_eq!(encoded.refs.contains_key(""), length == 65536);
        assert_eq!(decode(&store, &encoded).unwrap(), task);
    }
    // A literal tag-looking user string is plain text and creates no reference.
    task.description = r#"{"$blob":{"sha256":"user text","bytes":99999,"chunks":1}}"#.into();
    let encoded = encode(&store, &task).unwrap();
    assert!(encoded.refs.is_empty());
    assert_eq!(decode(&store, &encoded).unwrap(), task);
}

#[test]
fn transient_object_access_is_distinct_from_a_proven_missing_or_corrupt_object() {
    use std::os::unix::fs::PermissionsExt;
    let (temp, data) = crate::sqlite::test_data();
    let store = DiskBlobStore::open(data.root()).unwrap();
    let mut task = task();
    task.description = "a".repeat(65537);
    let encoded = encode(&store, &task).unwrap();
    let hash = &encoded.refs["/description"][0].sha256;
    let path = temp
        .path()
        .join("data/blobs/sha256")
        .join(&hash[..2])
        .join(&hash[2..4])
        .join(hash);
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
    let error = decode(&store, &encoded).unwrap_err();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(
        matches!(
            error,
            CodecError::Access {
                kind: std::io::ErrorKind::PermissionDenied,
                ..
            }
        ),
        "{error}"
    );
    assert!(
        !error
            .to_string()
            .contains(&temp.path().display().to_string())
    );
    std::fs::write(&path, b"corrupt").unwrap();
    assert!(matches!(
        decode(&store, &encoded),
        Err(CodecError::Invalid {
            check: "referenced bytes",
            ..
        })
    ));
    std::fs::remove_file(path).unwrap();
    assert!(matches!(
        decode(&store, &encoded),
        Err(CodecError::Invalid {
            check: "referenced bytes",
            ..
        })
    ));
}

#[test]
fn an_aggregate_detail_over_one_object_reconstructs_before_decoding_the_task() {
    let (_temp, data) = crate::sqlite::test_data();
    let store = DiskBlobStore::open(data.root()).unwrap();
    let mut task = task();
    task.labels = vec!["a".repeat(65536); 1024];
    let encoded = encode(&store, &task).unwrap();
    assert!(encoded.inline.is_none());
    assert!(encoded.bytes > MAX_BLOB_BYTES);
    assert_eq!(encoded.refs.len(), 1);
    assert_eq!(encoded.refs[""].len(), 2);
    assert_eq!(encoded.refs[""][0].size, MAX_BLOB_BYTES);
    assert_eq!(encoded.refs[""][1].size, encoded.bytes - MAX_BLOB_BYTES);
    assert_eq!(decode(&store, &encoded).unwrap(), task);
    let mut swapped = encoded;
    swapped.refs.get_mut("").unwrap().swap(0, 1);
    assert!(matches!(
        decode(&store, &swapped),
        Err(CodecError::Invalid { .. })
    ));
}

#[test]
fn stored_noncanonical_time_and_oversized_inline_text_are_typed_corruption() {
    let (_temp, data) = crate::sqlite::test_data();
    let store = DiskBlobStore::open(data.root()).unwrap();
    let mut value = serde_json::to_value(task()).unwrap();
    value["created_at"] = "2026-11-20T10:00:00Z".into();
    assert!(matches!(
        decode(&store, &detail(&value.to_string())),
        Err(CodecError::Invalid {
            check: "keys or timestamps",
            ..
        })
    ));
    value = serde_json::to_value(task()).unwrap();
    value["title"] = "a".repeat(65537).into();
    let bytes = serde_json::to_vec(&value).unwrap();
    let (reference, rows) = text::publish(&store, &bytes).unwrap();
    let stored = Detail {
        inline: None,
        bytes: reference.bytes,
        sha256: reference.sha256,
        refs: BTreeMap::from([(String::new(), rows)]),
    };
    assert!(matches!(decode(&store, &stored),
        Err(CodecError::Invalid { check:"inline text size", locator }) if locator=="/title"));
}

#[test]
fn all_reference_metadata_is_checked_before_any_slot_object_access() {
    use std::os::unix::fs::PermissionsExt;
    let (temp, data) = crate::sqlite::test_data();
    let store = DiskBlobStore::open(data.root()).unwrap();
    let mut task = task();
    task.description = "a".repeat(65537);
    task.feedback = Some("b".repeat(65537));
    let mut encoded = encode(&store, &task).unwrap();
    let hash = &encoded.refs["/description"][0].sha256;
    let path = temp
        .path()
        .join("data/blobs/sha256")
        .join(&hash[..2])
        .join(&hash[2..4])
        .join(hash);
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
    encoded
        .refs
        .insert("/title".into(), encoded.refs["/description"].clone());
    let coverage = decode(&store, &encoded);
    encoded.refs.remove("/title");
    encoded.refs.get_mut("/feedback").unwrap()[0].ordinal = 1;
    let metadata = decode(&store, &encoded);
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(matches!(
        coverage,
        Err(CodecError::Invalid {
            check: "reference locators",
            ..
        })
    ));
    assert!(
        matches!(metadata, Err(CodecError::Invalid { check:"reference metadata", locator }) if locator=="/feedback")
    );
}

#[test]
fn typed_damage_is_checked_before_any_slot_object_access() {
    use std::os::unix::fs::PermissionsExt;
    let (temp, data) = crate::sqlite::test_data();
    let store = DiskBlobStore::open(data.root()).unwrap();
    let mut task = task();
    task.description = "a".repeat(65537);
    let encoded = encode(&store, &task).unwrap();
    let hash = &encoded.refs["/description"][0].sha256;
    let path = temp
        .path()
        .join("data/blobs/sha256")
        .join(&hash[..2])
        .join(&hash[2..4])
        .join(hash);
    let original: Value = serde_json::from_str(encoded.inline.as_ref().unwrap()).unwrap();
    for (field, damage, check) in [
        ("priority", Value::from("high"), "typed detail"),
        ("status", Value::from("bogus"), "typed detail"),
        ("attempts", Value::from(-1), "typed detail"),
        (
            "created_at",
            Value::from("2026-11-20T10:00:00Z"),
            "keys or timestamps",
        ),
    ] {
        let mut value = original.clone();
        value[field] = damage;
        let mut broken = detail(&value.to_string());
        broken.refs = encoded.refs.clone();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        let control = decode(&store, &encoded);
        let damaged = decode(&store, &broken);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(matches!(
            control,
            Err(CodecError::Access {
                kind: std::io::ErrorKind::PermissionDenied,
                ..
            })
        ));
        assert!(
            matches!(damaged, Err(CodecError::Invalid { check: actual, .. }) if actual == check),
            "{field}: {damaged:?}"
        );
    }
    assert_eq!(decode(&store, &encoded).unwrap(), task);
}

// Issue 227: the reader's policy for valid Task detail that the writer would not
// have produced. These tests pin the policy as built: the reader accepts any valid
// JSON form whose stored length and digest describe the stored bytes, returns the
// typed Task, and never rewrites or re-hashes what it read. Whether a stricter read
// policy should replace it is a spec decision recorded in the T22 handoff, not here.
mod noncanonical_reads {
    use super::*;
    use std::path::{Path, PathBuf};

    /// Everything a reader is given about the stored detail, compared as raw bytes.
    #[derive(Debug, PartialEq)]
    struct Physical {
        inline: Option<String>,
        bytes: u64,
        sha256: String,
        refs: BTreeMap<String, Vec<Chunk>>,
    }

    fn physical(detail: &Detail) -> Physical {
        Physical {
            inline: detail.inline.clone(),
            bytes: detail.bytes,
            sha256: detail.sha256.clone(),
            refs: detail.refs.clone(),
        }
    }

    /// Every file under the blob root with its bytes, and every directory.
    fn tree(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
        fn walk(dir: &Path, out: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    out.insert(path.clone(), None);
                    walk(&path, out);
                } else {
                    out.insert(path.clone(), Some(std::fs::read(&path).unwrap()));
                }
            }
        }
        let mut out = BTreeMap::new();
        walk(root, &mut out);
        out
    }

    /// Reverse every object's member order at every depth. Array order is typed data.
    fn reversed(value: &Value) -> Value {
        match value {
            Value::Object(map) => Value::Object(
                map.iter()
                    .rev()
                    .map(|(key, value)| (key.clone(), reversed(value)))
                    .collect(),
            ),
            Value::Array(items) => Value::Array(items.iter().map(reversed).collect()),
            other => other.clone(),
        }
    }

    /// A task with every optional field present and text that JSON can spell two ways.
    fn rich_task() -> Task {
        let mut task = task();
        task.title = "sample é/<>&".into();
        task.description = "line\nbreak \"q\" \u{1F600}".into();
        task.assignee = Some("agent-1".into());
        task.goal_id = Some("goal_1".into());
        task.workspace_mode = Some(WorkspaceMode::Worktree);
        task.workspace = Some("ws".into());
        task.scope = Some(vec!["src/**".into(), "src/**".into()]);
        task.feedback = Some("fb".into());
        task.attachments = Some(vec!["a.txt".into()]);
        task.review_criteria = Some(vec![ReviewCriterion::Lint]);
        task.review_results = Some(vec![ReviewResult {
            criterion: ReviewCriterion::Lint,
            passed: true,
            output: "ok".into(),
        }]);
        task.proof = Some(TaskProof {
            remote: Some("origin".into()),
            branch: Some("b".into()),
            pr_url: Some("u".into()),
            files_changed: vec!["f".into(), "f".into()],
            test_results: Some("t".into()),
            agent_summary: Some("s".into()),
        });
        task
    }

    /// Valid JSON forms of one detail that the writer never emits.
    fn variants(canonical: &str) -> Vec<(&'static str, String)> {
        let value: Value = serde_json::from_str(canonical).unwrap();
        let reversed = reversed(&value);
        vec![
            ("reversed members, compact", reversed.to_string()),
            (
                "writer order, pretty printed",
                serde_json::to_string_pretty(&value).unwrap(),
            ),
            (
                "reversed members, pretty printed",
                serde_json::to_string_pretty(&reversed).unwrap(),
            ),
            ("surrounding whitespace", format!(" \r\n\t{canonical}\n\n ")),
            (
                "unicode escapes in a value and a key",
                canonical
                    .replacen("\"title\":\"sample", "\"title\":\"\\u0073ample", 1)
                    .replacen("\"id\":", "\"\\u0069d\":", 1),
            ),
            (
                "escaped solidus",
                canonical.replacen("src/**", "src\\/**", 1),
            ),
        ]
    }

    fn canonical_of(store: &DiskBlobStore, task: &Task) -> (Detail, String) {
        let encoded = encode(store, task).unwrap();
        let text = encoded.inline.clone().expect("inline fixture");
        (encoded, text)
    }

    fn invalid(error: CodecError) -> &'static str {
        match error {
            CodecError::Invalid { check, .. } => check,
            other => panic!("expected a corruption check, got {other:?}"),
        }
    }

    #[test]
    fn every_valid_json_form_with_matching_length_and_digest_decodes_to_the_same_typed_task() {
        let (_temp, data) = crate::sqlite::test_data();
        let store = DiskBlobStore::open(data.root()).unwrap();
        let task = rich_task();
        let (canonical, text) = canonical_of(&store, &task);
        assert_eq!(decode(&store, &canonical).unwrap(), task);
        for (name, variant) in variants(&text) {
            assert_ne!(variant, text, "{name} must differ from the writer's bytes");
            let stored = detail(&variant);
            assert_ne!(stored.sha256, canonical.sha256, "{name}");
            assert_eq!(decode(&store, &stored).unwrap(), task, "{name}");
        }
    }

    #[test]
    fn a_read_leaves_the_stored_bytes_hash_references_and_every_object_unchanged() {
        let (temp, data) = crate::sqlite::test_data();
        let store = DiskBlobStore::open(data.root()).unwrap();
        let mut task = rich_task();
        task.description = "a".repeat(65537);
        let (canonical, text) = canonical_of(&store, &task);
        assert!(canonical.refs.contains_key("/description"));
        for (name, variant) in variants(&text) {
            let mut stored = detail(&variant);
            stored.refs = canonical.refs.clone();
            let before = physical(&stored);
            let objects = tree(&temp.path().join("data/blobs"));
            assert!(!objects.is_empty());
            let by_decode = decode(&store, &stored).unwrap();
            let by_parts = preflight(&store, &stored).unwrap().decode(&store).unwrap();
            assert_eq!(by_decode, task, "{name}");
            assert_eq!(by_parts, task, "{name}");
            assert_eq!(physical(&stored), before, "{name}: detail changed");
            assert_eq!(
                BlobHash::of(stored.inline.as_ref().unwrap().as_bytes()).to_string(),
                before.sha256,
                "{name}: stored bytes no longer match the recorded digest"
            );
            assert_eq!(tree(&temp.path().join("data/blobs")), objects, "{name}");
        }
    }

    #[test]
    fn re_encoding_the_decoded_task_yields_the_writer_bytes_so_only_the_stored_bytes_reproduce_a_row()
     {
        let (_temp, data) = crate::sqlite::test_data();
        let store = DiskBlobStore::open(data.root()).unwrap();
        let task = rich_task();
        let (canonical, text) = canonical_of(&store, &task);
        for (name, variant) in variants(&text) {
            let stored = detail(&variant);
            let decoded = decode(&store, &stored).unwrap();
            // Typed equality holds, physical equality does not: an export or import
            // that went through the typed Task would change this row's bytes and hash.
            assert_eq!(decoded, task, "{name}");
            let again = encode(&store, &decoded).unwrap();
            assert_eq!(physical(&again), physical(&canonical), "{name}");
            assert_ne!(again.sha256, stored.sha256, "{name}");
        }
    }

    #[test]
    fn an_aggregate_detail_in_another_valid_form_decodes_and_its_whole_object_stays_as_stored() {
        let (temp, data) = crate::sqlite::test_data();
        let store = DiskBlobStore::open(data.root()).unwrap();
        let mut task = task();
        task.labels = vec!["small".repeat(100); 200];
        let canonical = encode(&store, &task).unwrap();
        assert!(canonical.inline.is_none());
        let value = serde_json::to_value(&task).unwrap();
        let other = serde_json::to_vec_pretty(&reversed(&value)).unwrap();
        assert!(other.len() as u64 > canonical.bytes);
        let (reference, rows) = text::publish(&store, &other).unwrap();
        let stored = Detail {
            inline: None,
            bytes: reference.bytes,
            sha256: reference.sha256.clone(),
            refs: BTreeMap::from([(String::new(), rows.clone())]),
        };
        assert_ne!(stored.sha256, canonical.sha256);
        let before = physical(&stored);
        let objects = tree(&temp.path().join("data/blobs"));
        assert_eq!(decode(&store, &stored).unwrap(), task);
        assert_eq!(physical(&stored), before);
        assert_eq!(tree(&temp.path().join("data/blobs")), objects);
        assert_eq!(
            store.get(&rows[0].sha256.parse().unwrap()).unwrap(),
            other,
            "the object that the row names still holds the stored bytes"
        );
        assert_eq!(
            encode(&store, &decode(&store, &stored).unwrap())
                .unwrap()
                .sha256,
            canonical.sha256
        );
    }

    #[test]
    fn a_reordered_tag_and_pretty_detail_keep_the_referenced_text_and_the_sql_projection() {
        let (_temp, data) = crate::sqlite::test_data();
        let store = DiskBlobStore::open(data.root()).unwrap();
        let mut task = rich_task();
        task.description = "d".repeat(65537);
        task.labels.push("l".repeat(65537));
        task.feedback = Some("f".repeat(65537));
        let (canonical, text) = canonical_of(&store, &task);
        let value: Value = serde_json::from_str(&text).unwrap();
        let other = serde_json::to_string_pretty(&reversed(&value)).unwrap();
        assert!(other.contains("\"chunks\""));
        let mut stored = detail(&other);
        stored.refs = canonical.refs.clone();
        assert_eq!(decode(&store, &stored).unwrap(), task);
        let expected = preflight(&store, &canonical).unwrap().projection();
        let projection = preflight(&store, &stored).unwrap().projection();
        assert_eq!(projection, expected);
        assert_eq!(projection.feedback, None);
        assert!(!projection.labels.iter().any(|label| label.len() > 65536));
    }

    #[test]
    fn a_stale_length_or_digest_refuses_every_valid_form_even_when_the_other_metadata_is_right() {
        let (_temp, data) = crate::sqlite::test_data();
        let store = DiskBlobStore::open(data.root()).unwrap();
        let task = rich_task();
        let (canonical, text) = canonical_of(&store, &task);
        let variants = variants(&text);
        let same_length = &variants[0].1;
        let pretty = &variants[1].1;
        assert_eq!(same_length.len(), text.len(), "reordering keeps the length");
        assert_ne!(pretty.len(), text.len());
        let flipped = text.replacen("sample", "sampld", 1);
        assert_eq!(flipped.len(), text.len());
        let wrong = |inline: &str, bytes: usize, sha256: &str| Detail {
            inline: Some(inline.into()),
            bytes: bytes as u64,
            sha256: sha256.into(),
            refs: BTreeMap::new(),
        };
        let digest_of = |value: &str| BlobHash::of(value.as_bytes()).to_string();
        for (name, stored, check) in [
            (
                "reordered bytes under the writer's digest",
                wrong(same_length, text.len(), &canonical.sha256),
                "detail length or hash",
            ),
            (
                "pretty bytes under the writer's digest",
                wrong(pretty, pretty.len(), &canonical.sha256),
                "detail length or hash",
            ),
            (
                "writer bytes under another form's digest",
                wrong(&text, text.len(), &digest_of(pretty)),
                "detail length or hash",
            ),
            (
                "pretty bytes under the writer's length",
                wrong(pretty, text.len(), &digest_of(pretty)),
                "inline detail size",
            ),
            (
                "pretty bytes with a digest that is not hex",
                wrong(pretty, pretty.len(), "not-a-digest"),
                "detail length or hash",
            ),
            (
                "a same-length edit under the writer's digest",
                wrong(&flipped, text.len(), &canonical.sha256),
                "detail length or hash",
            ),
        ] {
            assert_eq!(
                invalid(decode(&store, &stored).unwrap_err()),
                check,
                "{name}"
            );
            assert_eq!(
                invalid(preflight(&store, &stored).err().unwrap()),
                check,
                "{name}"
            );
        }
        // Each refused value is a readable task once its metadata is right.
        assert_eq!(decode(&store, &detail(same_length)).unwrap(), task);
        assert_eq!(decode(&store, &detail(pretty)).unwrap(), task);
        assert!(decode(&store, &detail(&flipped)).is_ok());
    }

    #[test]
    fn a_stale_whole_digest_refuses_an_aggregate_detail_in_another_valid_form() {
        let (_temp, data) = crate::sqlite::test_data();
        let store = DiskBlobStore::open(data.root()).unwrap();
        let mut task = task();
        task.labels = vec!["small".repeat(100); 200];
        let canonical = encode(&store, &task).unwrap();
        let value = serde_json::to_value(&task).unwrap();
        let same_length = reversed(&value).to_string().into_bytes();
        assert_eq!(same_length.len() as u64, canonical.bytes);
        let (reference, rows) = text::publish(&store, &same_length).unwrap();
        let stored = |sha256: &str| Detail {
            inline: None,
            bytes: reference.bytes,
            sha256: sha256.into(),
            refs: BTreeMap::from([(String::new(), rows.clone())]),
        };
        assert_eq!(decode(&store, &stored(&reference.sha256)).unwrap(), task);
        let error = decode(&store, &stored(&canonical.sha256)).unwrap_err();
        assert!(
            matches!(error, CodecError::Invalid { check: "referenced bytes", ref locator } if locator.is_empty()),
            "{error:?}"
        );
    }

    #[test]
    fn json_that_is_not_strict_domain_form_is_refused_even_with_a_matching_length_and_digest() {
        let (_temp, data) = crate::sqlite::test_data();
        let store = DiskBlobStore::open(data.root()).unwrap();
        let (_, text) = canonical_of(&store, &rich_task());
        for (name, damaged) in [
            ("byte order mark", format!("\u{feff}{text}")),
            ("trailing text", format!("{text}x")),
            ("two documents", format!("{text}{text}")),
            (
                "form feed is not JSON whitespace",
                text.replacen('{', "{\u{c}", 1),
            ),
            (
                "no-break space is not JSON whitespace",
                text.replacen('{', "{\u{a0}", 1),
            ),
            (
                "an escaped spelling of a present key",
                text.replacen("\"title\":", "\"title\":\"x\",\"\\u0074itle\":", 1),
            ),
        ] {
            assert_eq!(
                invalid(decode(&store, &detail(&damaged)).unwrap_err()),
                "strict JSON",
                "{name}"
            );
        }
    }
}
