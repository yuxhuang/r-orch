use super::*;
use serde_json::json;

async fn assert_parse_failure_reason(bytes: &[u8], reason: &str) {
    let path = Path::new("input.yml");
    let err = parse_document(path, bytes).await.unwrap_err();
    assert_eq!(err.path(), Some(path));
    assert_eq!(err.exit_code(), 1);
    assert!(std::error::Error::source(&err).is_some());
    let message = err.to_string();
    assert!(message.contains("input.yml"), "{message}");
    assert!(message.contains(reason), "{message}");
}

#[tokio::test]
async fn duplicate_yaml_keys_report_the_input_path_and_reason() {
    assert_parse_failure_reason(
        b"name: extra\nrole: x\nrole: y\n",
        "duplicate entry with key \"role\"",
    )
    .await;
}

#[tokio::test]
async fn duplicate_json_keys_report_the_input_path_and_reason() {
    assert_parse_failure_reason(
        br#"{"name":"extra","role":"x","role":"y"}"#,
        "duplicate entry with key \"role\"",
    )
    .await;
}

#[tokio::test]
async fn multiple_yaml_documents_report_the_input_path_and_reason() {
    assert_parse_failure_reason(
        b"name: extra\nrole: x\n---\nname: extra\nrole: y\n",
        "more than one document",
    )
    .await;
}

#[tokio::test]
async fn builtin_is_complete_self_contained_and_portable() {
    let bundle = builtin("a-team").await.unwrap();
    assert_eq!(bundle.agents.len(), 27);
    for agent in &bundle.agents {
        let role = bundle.render_role(agent).unwrap();
        assert!(!role.contains(".claude/agent-rules/"), "{}", agent.name);
        assert!(!role.contains("/Users/"));
        assert!(agent.model.is_none());
    }
    assert!(
        bundle
            .agents
            .iter()
            .find(|a| a.name == "sec-reviewer-codex")
            .unwrap()
            .role
            .contains("Default Codex model/effort")
    );
}

#[tokio::test]
async fn strict_documents_reject_hostile_shapes() {
    for bytes in [
        b"a: 1\na: 2\n".as_slice(),
        b"1: a",
        b"a: !tag x",
        b"a: .nan",
        b"a: 1\n---\nb: 2",
        b"{\"a\":1,\"a\":2}",
        b"a: null",
    ] {
        assert!(
            parse_document(std::path::Path::new("input.yml"), bytes)
                .await
                .is_err(),
            "{:?}",
            bytes
        );
    }
    let deep = format!("a: {}1{}", "[".repeat(65), "]".repeat(65));
    assert!(
        parse_document(std::path::Path::new("deep.yml"), deep.as_bytes())
            .await
            .is_err()
    );
}

/// A raw NEL is the line break it is to orch 1.0 (libyaml): a key ends at it, a quoted
/// scalar folds across it, and a comment ends at it.
#[tokio::test]
async fn a_raw_nel_is_a_line_break_in_an_organization_document() {
    let nel = "\u{85}";
    let path = Path::new("input.yml");
    for (text, expected) in [
        (format!("a: 1{nel}b: 2\n"), json!({"a": 1, "b": 2})),
        (format!("a: x{nel}  y\n"), json!({"a": "x y"})),
        (format!("a: \"x{nel}  y\"\n"), json!({"a": "x y"})),
        (format!("a: 1 # note{nel}b: 2\n"), json!({"a": 1, "b": 2})),
        (format!("a: |\n  x{nel}  y\n"), json!({"a": "x\ny\n"})),
        // after a byte-order mark alone on its line (the mark is a column of the first line)
        (
            format!("\u{feff}{nel}a: 1{nel}b: 2\n"),
            json!({"a": 1, "b": 2}),
        ),
    ] {
        let value = parse_document(path, text.as_bytes())
            .await
            .unwrap_or_else(|e| panic!("{text:?}: {e}"));
        assert_eq!(value, expected, "{text:?}");
        let legacy: serde_yaml_ng::Value = serde_yaml_ng::from_str(&text).unwrap();
        assert_eq!(
            serde_json::to_value(&legacy).unwrap(),
            expected,
            "1.0 on {text:?}"
        );
    }
    // A NEL after `a: 1` on the line of the mark is a dedent, refused by 1.0 and here alike.
    let text = format!("\u{feff}a: 1{nel}b: 2\n");
    assert!(parse_document(path, text.as_bytes()).await.is_err());
    assert!(serde_yaml_ng::from_str::<serde_yaml_ng::Value>(&text).is_err());
    // As a plain scalar's line, the next line at column zero is not a continuation: refused
    // by 1.0 and here alike, with the NEL's LF twin.
    for text in [format!("a: x{nel}y\n"), "a: x\ny\n".to_owned()] {
        assert!(
            parse_document(path, text.as_bytes()).await.is_err(),
            "{text:?}"
        );
        assert!(serde_yaml_ng::from_str::<serde_yaml_ng::Value>(&text).is_err());
    }
    // Never the NEL kept in the value: a quoted scalar that goes on at column zero is read as 1.0
    // reads it (E50), and as its LF twin is.
    let text = format!("a: \"x{nel}y\"\n");
    let value = parse_document(path, text.as_bytes()).await.unwrap();
    assert_eq!(value, json!({"a": "x y"}));
    let legacy: serde_yaml_ng::Value = serde_yaml_ng::from_str(&text).unwrap();
    assert_eq!(serde_json::to_value(&legacy).unwrap(), value);
}

/// The three other compatibility changes of the budgeted decoder reach this reader too: a
/// `%YAML` version, a byte-order mark followed by a column-zero `...`, and (shared reader
/// only) an explicit float.
#[tokio::test]
async fn an_organization_document_keeps_1_0_directive_and_marker_rules() {
    let path = Path::new("input.yml");
    for version in ["1.1", "1.2"] {
        let text = format!("%YAML {version}\n---\na: 1\n");
        assert_eq!(
            parse_document(path, text.as_bytes()).await.unwrap(),
            json!({"a": 1}),
            "{text:?}"
        );
    }
    for version in ["1.3", "1.0", "2.0", "1.10", "x"] {
        let text = format!("%YAML {version}\n---\na: 1\n");
        assert!(
            parse_document(path, text.as_bytes()).await.is_err(),
            "{text:?}"
        );
        assert!(serde_yaml_ng::from_str::<serde_yaml_ng::Value>(&text).is_err());
    }
    for text in ["\u{feff}...\n", "\u{feff}...", "\u{feff}... # note\n"] {
        let err = parse_document(path, text.as_bytes()).await.unwrap_err();
        let message = err.to_string();
        assert!(message.contains("input.yml"), "{message}");
        assert!(
            message.contains("a document-end marker cannot come before the first document"),
            "{message}"
        );
    }
    // A comment glued to the version is a comment, as 1.0 reads it; the first line after a
    // mark is not a marker or a directive; a document end before any document is refused.
    for text in [
        "%YAML 1.2#c\n---\na: 1\n",
        "%YAML 1.1#c\r\n---\r\na: 1\r\n",
        "# note\n%YAML 1.2#c\n---\na: 1\n",
        "\u{feff}\n%YAML 1.2#c\n---\na: 1\n",
        "\u{feff}\n---\na: 1\n",
    ] {
        assert_eq!(
            parse_document(path, text.as_bytes()).await.unwrap(),
            json!({"a": 1}),
            "{text:?}"
        );
        assert!(serde_yaml_ng::from_str::<serde_yaml_ng::Value>(text).is_ok());
    }
    assert_eq!(
        parse_document(path, "\u{feff}--- a: 1\n".as_bytes())
            .await
            .unwrap(),
        json!({"--- a": 1})
    );
    for text in [
        "\u{feff}---\na: 1\n",
        "\u{feff}%YAML 1.2\n---\na: 1\n",
        "\u{feff}\n...\n",
        "...\n",
        "\n...\n",
        "# note\n...\n",
        "...\n---\na: 1\n",
        "...\na: 1\n",
    ] {
        assert!(
            parse_document(path, text.as_bytes()).await.is_err(),
            "{text:?}"
        );
        assert!(serde_yaml_ng::from_str::<serde_yaml_ng::Value>(text).is_err());
    }
}

/// E63 (R1): a leading mark is a column of the first line, so a first line that opens a block
/// collection going on at column 0 is a refusal here as in 1.0, for a mapping, a sequence and
/// an explicit key; the controls that 1.0 reads are read, with the same value.
#[tokio::test]
async fn a_first_line_block_collection_after_a_mark_is_refused_as_1_0_refuses_it() {
    let path = Path::new("input.yml");
    for (name, text) in [
        ("mapping", "\u{feff}a: 1\nb: 2\n"),
        ("mapping, CRLF", "\u{feff}a: 1\r\nb: 2\r\n"),
        ("sequence", "\u{feff}- a\n- b\n"),
        ("explicit key", "\u{feff}? a\n: b\n"),
        ("anchored mapping", "\u{feff}&x a: 1\nb: *x\n"),
    ] {
        assert!(
            serde_yaml_ng::from_str::<serde_yaml_ng::Value>(text).is_err(),
            "1.0 on {name}"
        );
        assert!(
            parse_document(path, text.as_bytes()).await.is_err(),
            "{name}"
        );
        // Without the mark it is a document.
        let bare = text.trim_start_matches('\u{feff}');
        assert!(serde_yaml_ng::from_str::<serde_yaml_ng::Value>(bare).is_ok());
        // (An organization document is a mapping, so a bare sequence is refused for that.)
        if name != "sequence" {
            assert!(
                parse_document(path, bare.as_bytes()).await.is_ok(),
                "{name} without the mark"
            );
        }
    }
    for (name, text, expected) in [
        ("one key", "\u{feff}a: 1\n", json!({"a": 1})),
        (
            "mark alone, two keys",
            "\u{feff}\na: 1\nb: 2\n",
            json!({"a": 1, "b": 2}),
        ),
        (
            "comment first, two keys",
            "\u{feff}# note\na: 1\nb: 2\n",
            json!({"a": 1, "b": 2}),
        ),
        (
            "explicit start, two keys",
            "\u{feff}\n---\na: 1\nb: 2\n",
            json!({"a": 1, "b": 2}),
        ),
        (
            "second line at the first line's column",
            "\u{feff} a: 1\n  b: 2\n",
            json!({"a": 1, "b": 2}),
        ),
    ] {
        let legacy: serde_yaml_ng::Value = serde_yaml_ng::from_str(text).unwrap();
        assert_eq!(
            serde_json::to_value(&legacy).unwrap(),
            expected,
            "1.0 on {name}"
        );
        assert_eq!(
            parse_document(path, text.as_bytes()).await.unwrap(),
            expected,
            "{name}"
        );
    }
}

#[tokio::test]
async fn aliases_cannot_expand_a_template_past_the_strict_depth_ceiling() {
    // The source nests 41 levels at most, so the event pass accepts it; the alias
    // expands to 30 + 41 + 1 levels, past the strict 64 and inside the shared 128.
    let anchored = format!("{}1{}", "[".repeat(40), "]".repeat(40));
    let doc = format!(
        "x: &x {anchored}\ny: {}*x{}\n",
        "[".repeat(30),
        "]".repeat(30)
    );
    let path = Path::new("deep-alias.yml");
    let err = parse_document(path, doc.as_bytes()).await.unwrap_err();
    let Error::Serde { source, .. } = &err else {
        panic!("expected the budgeted decoder's refusal, got {err:?}");
    };
    let refusal = source
        .downcast_ref::<orch_core::definition_yaml::BudgetRefusal>()
        .unwrap_or_else(|| panic!("not a budget refusal: {err}"));
    assert_eq!((refusal.rule, refusal.limit), ("depth", 64), "{err}");
}

#[tokio::test]
async fn invalid_candidates_never_publish_and_delete_can_repair() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("team");
    init_bundle(&root, &builtin("a-team").await.unwrap())
        .await
        .unwrap();
    let target = root.join("agents/backend-eng.yml");
    std::fs::write(&target, "not: [valid").unwrap();
    let before = std::fs::read(&target).unwrap();
    assert!(
        mutate(
            &root,
            None,
            Target::Agent("backend-eng".into()),
            Mutation::Replace(b"name: wrong\nrole: valid".to_vec())
        )
        .await
        .is_err()
    );
    assert_eq!(std::fs::read(&target).unwrap(), before);
    mutate(
        &root,
        None,
        Target::Agent("backend-eng".into()),
        Mutation::Delete,
    )
    .await
    .unwrap();
    assert_eq!(load_directory(&root, None).await.unwrap().agents.len(), 26);
}

#[cfg(unix)]
#[tokio::test]
async fn symlinks_and_yaml_members_are_never_ignored() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("team");
    init_bundle(&root, &builtin("a-team").await.unwrap())
        .await
        .unwrap();
    std::os::unix::fs::symlink(root.join("org.yml"), root.join("agents/escape.yml")).unwrap();
    assert!(load_directory(&root, None).await.is_err());
    std::fs::remove_file(root.join("agents/escape.yml")).unwrap();
    std::fs::write(
        root.join("agents/hidden.yaml"),
        "name: hidden\nrole: hidden",
    )
    .unwrap();
    assert!(
        load_directory(&root, None)
            .await
            .unwrap_err()
            .to_string()
            .contains(".yml")
    );
}

#[tokio::test]
async fn overlay_repairs_only_the_selected_bounded_target() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("team");
    init_bundle(&root, &builtin("a-team").await.unwrap())
        .await
        .unwrap();
    let path = root.join("agents/backend-eng.yml");
    std::fs::write(&path, "role: [broken").unwrap();
    let replacement = b"name: backend-eng\nrole: Backend developer\n".to_vec();
    mutate(
        &root,
        None,
        Target::Agent("backend-eng".into()),
        Mutation::Replace(replacement.clone()),
    )
    .await
    .unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), replacement);
    std::fs::write(root.join("agents/backend-eng-2.yml"), "broken: [").unwrap();
    let before = std::fs::read(&path).unwrap();
    assert!(
        mutate(
            &root,
            None,
            Target::Agent("backend-eng".into()),
            Mutation::Replace(b"name: backend-eng\nrole: Changed".to_vec())
        )
        .await
        .is_err()
    );
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

#[tokio::test]
async fn root_repair_preserves_parseable_identity_and_schema() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("team");
    let bundle = builtin("a-team").await.unwrap();
    init_bundle(&root, &bundle).await.unwrap();
    let root_bytes = std::fs::read(root.join("org.yml")).unwrap();
    std::fs::write(root.join("org.yml"), "broken: [").unwrap();
    mutate(
        &root,
        Some("a-team"),
        Target::Org,
        Mutation::Replace(root_bytes.clone()),
    )
    .await
    .unwrap();
    let mut wrong = bundle.org.clone();
    wrong.name = "different".into();
    assert!(
        mutate(
            &root,
            None,
            Target::Org,
            Mutation::Replace(serde_json::to_vec(&wrong).unwrap())
        )
        .await
        .is_err()
    );
    wrong = bundle.org;
    wrong.schema_version = 2;
    std::fs::write(root.join("org.yml"), serde_json::to_vec(&wrong).unwrap()).unwrap();
    assert!(
        mutate(&root, None, Target::Org, Mutation::Replace(root_bytes))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn full_root_update_repairs_missing_name_with_user_key() {
    assert_missing_root_identity_repaired("name", Some("a-team")).await;
}

#[tokio::test]
async fn full_root_update_repairs_missing_name_with_explicit_directory() {
    assert_missing_root_identity_repaired("name", None).await;
}

#[tokio::test]
async fn full_root_update_repairs_missing_schema_with_user_key() {
    assert_missing_root_identity_repaired("schema_version", Some("a-team")).await;
}

#[tokio::test]
async fn full_root_update_repairs_missing_schema_with_explicit_directory() {
    assert_missing_root_identity_repaired("schema_version", None).await;
}

async fn assert_missing_root_identity_repaired(field: &str, expected: Option<&str>) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("team");
    let bundle = builtin("a-team").await.unwrap();
    init_bundle(&root, &bundle).await.unwrap();
    let path = root.join("org.yml");
    let replacement = std::fs::read(&path).unwrap();
    let mut old = serde_json::to_value(&bundle.org).unwrap();
    old.as_object_mut().unwrap().remove(field);
    std::fs::write(&path, serde_json::to_vec(&old).unwrap()).unwrap();
    let mut retained = RawSnapshot::capture(&root).unwrap().files;
    retained.remove("org.yml");
    let modified: Vec<_> = retained
        .keys()
        .map(|file| {
            std::fs::metadata(root.join(file))
                .unwrap()
                .modified()
                .unwrap()
        })
        .collect();

    mutate(
        &root,
        expected,
        Target::Org,
        Mutation::Replace(replacement.clone()),
    )
    .await
    .unwrap();

    assert_eq!(std::fs::read(&path).unwrap(), replacement);
    let repaired = load_directory(&root, expected).await.unwrap();
    assert_eq!(repaired.org.name, "a-team");
    assert_eq!(repaired.org.schema_version, 1);
    let mut after = RawSnapshot::capture(&root).unwrap().files;
    after.remove("org.yml");
    assert_eq!(after, retained);
    for (file, before) in retained.keys().zip(modified) {
        assert_eq!(
            std::fs::metadata(root.join(file))
                .unwrap()
                .modified()
                .unwrap(),
            before,
            "{file} was rewritten"
        );
    }
}

#[tokio::test]
async fn missing_root_identity_does_not_allow_changing_present_identity() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("team");
    let bundle = builtin("a-team").await.unwrap();
    init_bundle(&root, &bundle).await.unwrap();
    let path = root.join("org.yml");
    let replacement = std::fs::read(&path).unwrap();
    for (missing, present, value) in [
        ("name", "schema_version", serde_json::json!(2)),
        ("name", "schema_version", Value::Null),
        ("schema_version", "name", serde_json::json!("different")),
        ("schema_version", "name", Value::Null),
    ] {
        let mut old = serde_json::to_value(&bundle.org).unwrap();
        old.as_object_mut().unwrap().remove(missing);
        old[present] = value;
        let before = serde_json::to_vec(&old).unwrap();
        std::fs::write(&path, &before).unwrap();
        let err = mutate(
            &root,
            None,
            Target::Org,
            Mutation::Replace(replacement.clone()),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("is immutable"));
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
}

#[tokio::test]
async fn missing_root_name_repair_still_requires_user_directory_key() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("team");
    let bundle = builtin("a-team").await.unwrap();
    init_bundle(&root, &bundle).await.unwrap();
    let path = root.join("org.yml");
    let mut old = serde_json::to_value(&bundle.org).unwrap();
    old.as_object_mut().unwrap().remove("name");
    let before = serde_json::to_vec(&old).unwrap();
    std::fs::write(&path, &before).unwrap();
    let mut replacement = bundle.org;
    replacement.name = "different".into();
    let err = mutate(
        &root,
        Some("a-team"),
        Target::Org,
        Mutation::Replace(serde_json::to_vec(&replacement).unwrap()),
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("user directory key"));
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

#[tokio::test]
async fn missing_root_schema_repair_rejects_retained_corruption() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("team");
    let bundle = builtin("a-team").await.unwrap();
    init_bundle(&root, &bundle).await.unwrap();
    let path = root.join("org.yml");
    let replacement = std::fs::read(&path).unwrap();
    let mut old = serde_json::to_value(&bundle.org).unwrap();
    old.as_object_mut().unwrap().remove("schema_version");
    std::fs::write(&path, serde_json::to_vec(&old).unwrap()).unwrap();
    std::fs::write(root.join("agents/backend-eng.yml"), "broken: [").unwrap();
    let before = RawSnapshot::capture(&root).unwrap().files;
    let err = mutate(&root, None, Target::Org, Mutation::Replace(replacement))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("agents/backend-eng.yml"));
    assert_eq!(RawSnapshot::capture(&root).unwrap().files, before);
}

#[tokio::test]
async fn delete_refuses_lead_and_init_never_overwrites_an_existing_directory() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("team");
    let bundle = builtin("a-team").await.unwrap();
    init_bundle(&root, &bundle).await.unwrap();
    let before = std::fs::read(root.join("agents/orchestrator.yml")).unwrap();
    assert!(
        mutate(
            &root,
            None,
            Target::Agent("orchestrator".into()),
            Mutation::Delete
        )
        .await
        .is_err()
    );
    assert_eq!(
        std::fs::read(root.join("agents/orchestrator.yml")).unwrap(),
        before
    );
    let empty = dir.path().join("existing");
    std::fs::create_dir(&empty).unwrap();
    assert!(init_bundle(&empty, &bundle).await.is_err());
    assert!(std::fs::read_dir(empty).unwrap().next().is_none());
}

#[tokio::test]
async fn snapshot_bounds_old_targets_even_when_deleting_or_replacing() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("team");
    init_bundle(&root, &builtin("a-team").await.unwrap())
        .await
        .unwrap();
    let target = root.join("agents/backend-eng.yml");
    std::fs::write(&target, vec![b'x'; MAX_DOCUMENT_BYTES + 1]).unwrap();
    assert!(
        mutate(
            &root,
            None,
            Target::Agent("backend-eng".into()),
            Mutation::Delete
        )
        .await
        .is_err()
    );
    assert_eq!(
        std::fs::metadata(target).unwrap().len(),
        (MAX_DOCUMENT_BYTES + 1) as u64
    );
}

#[tokio::test]
async fn all_legacy_presets_have_owned_views_without_mutating_the_catalogue() {
    for legacy in &orch_domain::ORG_TEMPLATES {
        let view = builtin(legacy.key).await.unwrap();
        assert_eq!(view.agents.len(), legacy.agents.len());
    }
}

#[tokio::test(start_paused = true)]
async fn lock_wait_is_bounded_and_drop_releases_it() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("team");
    init_bundle(&root, &builtin("a-team").await.unwrap())
        .await
        .unwrap();
    let held = LockedTemplate::open(&root, None).await.unwrap();
    let error = LockedTemplate::open(&root, None)
        .await
        .err()
        .expect("contended lock");
    assert!(error.to_string().contains("5 s"));
    drop(held);
    assert!(LockedTemplate::open(&root, None).await.is_ok());
}

#[cfg(unix)]
#[tokio::test]
async fn broken_optional_rule_directory_symlinks_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("team");
    let mut bundle = builtin("a-team").await.unwrap();
    bundle.agents.retain(|a| a.name.starts_with("backend-eng"));
    bundle.org.lead = "backend-eng".into();
    bundle.org.rules.clear();
    bundle.rules.clear();
    init_bundle(&root, &bundle).await.unwrap();
    std::fs::remove_dir(root.join("rules")).unwrap();
    std::os::unix::fs::symlink(dir.path().join("missing"), root.join("rules")).unwrap();
    assert!(load_directory(&root, None).await.is_err());
}

#[tokio::test]
async fn parseable_root_with_null_cannot_bypass_identity_or_schema_immutability() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("team");
    let bundle = builtin("a-team").await.unwrap();
    init_bundle(&root, &bundle).await.unwrap();
    let replacement = std::fs::read(root.join("org.yml")).unwrap();
    let mut old = serde_json::to_value(&bundle.org).unwrap();
    old["schema_version"] = serde_json::json!(2);
    old["description"] = serde_json::Value::Null;
    let old_bytes = serde_json::to_vec(&old).unwrap();
    std::fs::write(root.join("org.yml"), &old_bytes).unwrap();
    assert!(
        mutate(&root, None, Target::Org, Mutation::Replace(replacement))
            .await
            .is_err()
    );
    assert_eq!(std::fs::read(root.join("org.yml")).unwrap(), old_bytes);
}

#[tokio::test]
async fn legacy_owned_views_preserve_each_declared_approval_policy() {
    for legacy in &orch_domain::ORG_TEMPLATES {
        let bundle = builtin(legacy.key).await.unwrap();
        for entry in legacy.agents {
            let shop = orch_domain::get_shop_template_by_key(entry.shop_key).unwrap();
            let name = entry.name.to_ascii_lowercase().replace(' ', "-");
            assert_eq!(
                bundle
                    .agents
                    .iter()
                    .find(|a| a.name == name)
                    .unwrap()
                    .approval_policy,
                Some(shop.approval_policy)
            );
        }
    }
}

#[tokio::test]
async fn equivalent_replacement_preserves_authored_bytes_and_timestamp() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("team");
    init_bundle(&root, &builtin("a-team").await.unwrap())
        .await
        .unwrap();
    let path = root.join("agents/backend-eng.yml");
    let bytes = b"# Keep this comment\nname: backend-eng\nrole: Backend developer\n";
    std::fs::write(&path, bytes).unwrap();
    let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
    mutate(
        &root,
        None,
        Target::Agent("backend-eng".into()),
        Mutation::Replace(br#"{"name":"backend-eng","role":"Backend developer"}"#.to_vec()),
    )
    .await
    .unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    assert_eq!(
        std::fs::metadata(&path).unwrap().modified().unwrap(),
        modified
    );
}

#[test]
fn snapshot_ignores_dot_entries_before_inspecting_their_type() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("org.yml"), "name: team\n").unwrap();
    for member_dir in ["agents", "rules"] {
        let path = dir.path().join(member_dir);
        std::fs::create_dir_all(path.join(".worker.yml.0123abcd.tmp")).unwrap();
    }
    let snapshot = RawSnapshot::capture(dir.path()).unwrap();
    assert_eq!(
        snapshot
            .files
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["org.yml"]
    );
}

#[test]
fn snapshot_ignores_members_removed_after_directory_listing() {
    for (member_dir, name, ext) in [
        ("agents", "worker.yml", "yml"),
        ("rules", "shared.md", "md"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(name);
        std::fs::write(&path, "content").unwrap();
        let entry = std::fs::read_dir(dir.path())
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(capture_member(member_dir, ext, entry).unwrap().is_none());
    }
}

#[cfg(unix)]
fn write_root_fixture(root: &Path) {
    std::fs::create_dir_all(root.join("agents")).unwrap();
    std::fs::write(
        root.join("org.yml"),
        "schema_version: 1\nname: victim\nlead: lead\n",
    )
    .unwrap();
    std::fs::write(
        root.join("agents/lead.yml"),
        "name: lead\nrole: Original instructions\n",
    )
    .unwrap();
}

#[cfg(unix)]
fn root_fixture_state(root: &Path) -> Vec<(Vec<u8>, std::time::SystemTime)> {
    ["", "agents", "org.yml", "agents/lead.yml"]
        .iter()
        .map(|name| {
            let path = root.join(name);
            let metadata = std::fs::metadata(&path).unwrap();
            let bytes = if metadata.is_file() {
                std::fs::read(path).unwrap()
            } else {
                Vec::new()
            };
            (bytes, metadata.modified().unwrap())
        })
        .collect()
}

#[cfg(unix)]
#[tokio::test]
async fn selected_symlink_root_suffixes_reject_reads_without_changing_victim() {
    let dir = tempfile::tempdir().unwrap();
    let victim = dir.path().join("victim");
    write_root_fixture(&victim);
    let link = dir.path().join("root-link");
    std::os::unix::fs::symlink(&victim, &link).unwrap();
    let before = root_fixture_state(&victim);
    let mut results = Vec::new();
    for suffix in ["", "/", "/.", "//", "/./"] {
        let selected = PathBuf::from(format!("{}{suffix}", link.display()));
        let result = load_directory(&selected, None).await;
        results.push((
            suffix,
            result.is_err(),
            root_fixture_state(&victim) == before,
        ));
    }
    assert_eq!(
        results,
        vec![
            ("", true, true),
            ("/", true, true),
            ("/.", true, true),
            ("//", true, true),
            ("/./", true, true)
        ]
    );
    assert!(!victim.join(".template.lock").exists());
}

#[cfg(unix)]
#[tokio::test]
async fn selected_symlink_root_suffixes_reject_mutations_without_changing_victim() {
    let dir = tempfile::tempdir().unwrap();
    let victim = dir.path().join("victim");
    write_root_fixture(&victim);
    let link = dir.path().join("root-link");
    std::os::unix::fs::symlink(&victim, &link).unwrap();
    let before = root_fixture_state(&victim);
    let mut results = Vec::new();
    for suffix in ["", "/", "/.", "//", "/./"] {
        let selected = PathBuf::from(format!("{}{suffix}", link.display()));
        let result = mutate(
            &selected,
            None,
            Target::Agent("lead".into()),
            Mutation::Replace(b"name: lead\nrole: Changed via symlink\n".to_vec()),
        )
        .await;
        results.push((
            suffix,
            result.is_err(),
            root_fixture_state(&victim) == before,
        ));
    }
    assert_eq!(
        results,
        vec![
            ("", true, true),
            ("/", true, true),
            ("/.", true, true),
            ("//", true, true),
            ("/./", true, true)
        ]
    );
    assert!(!victim.join(".template.lock").exists());
}

#[cfg(unix)]
#[tokio::test]
async fn regular_root_suffixes_allow_reads_and_mutations_beneath_tmp_ancestor() {
    let dir = tempfile::tempdir_in("/tmp").unwrap();
    let root = dir.path().join("team");
    write_root_fixture(&root);
    for (index, suffix) in ["", "/", "/.", "//", "/./"].iter().enumerate() {
        let selected = PathBuf::from(format!("{}{suffix}", root.display()));
        assert_eq!(
            load_directory(&selected, None).await.unwrap().org.name,
            "victim"
        );
        let bytes = format!("name: lead\nrole: Revision {index}\n").into_bytes();
        mutate(
            &selected,
            None,
            Target::Agent("lead".into()),
            Mutation::Replace(bytes.clone()),
        )
        .await
        .unwrap();
        assert_eq!(std::fs::read(root.join("agents/lead.yml")).unwrap(), bytes);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn root_guard_preserves_parent_aliases_and_parent_components() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("team");
    write_root_fixture(&root);
    std::fs::create_dir(root.join("child")).unwrap();
    let alias = dir.path().join("alias");
    std::os::unix::fs::symlink(root.join("child"), &alias).unwrap();
    // Resolving alias/.. must reach team, not the lexical parent of alias.
    let selected = alias.join("..").join(".");
    assert_eq!(
        load_directory(&selected, None).await.unwrap().org.name,
        "victim"
    );
    mutate(
        &selected,
        None,
        Target::Agent("lead".into()),
        Mutation::Replace(b"name: lead\nrole: Via parent alias\n".to_vec()),
    )
    .await
    .unwrap();
    assert_eq!(
        std::fs::read(root.join("agents/lead.yml")).unwrap(),
        b"name: lead\nrole: Via parent alias\n"
    );
}

// A raw NEL (U+0085) is a line break to the 1.0 reader (libyaml). The preliminary event walk
// must read the same NEL-as-LF text as the shared reader that follows it, after a byte-order
// mark too, or the walk refuses (or counts) what that reader reads.

/// The 1.0 reader (libyaml) on the original text, including a leading byte-order mark.
fn legacy(text: &str) -> Option<Value> {
    let mut value: serde_yaml_ng::Value = serde_yaml_ng::from_str(text).ok()?;
    value.apply_merge().ok()?;
    serde_json::to_value(&value).ok()
}

fn lf_twin(text: &str) -> String {
    text.replace("\r\n", "\u{1}")
        .replace(['\r', '\u{85}'], "\n")
        .replace('\u{1}', "\r\n")
}

#[tokio::test]
async fn a_raw_nel_between_pairs_reads_as_1_0_reads_it_with_and_without_a_bom() {
    // A marker on the BOM's own line is scalar text to 1.0, even before a NEL.
    for marked in [
        "\u{feff}---\u{85}a: 1\n",
        "\u{feff}a: 1\u{85}b: 2\n",
        "\u{feff}a: 1\r\u{85}b: 2\r\nc: 3\n",
    ] {
        assert!(legacy(marked).is_none(), "{marked:?}");
        assert!(
            parse_document(Path::new("org.yml"), marked.as_bytes())
                .await
                .is_err(),
            "{marked:?}"
        );
    }
    for text in [
        "a: 1\u{85}b: 2\n",
        "\u{feff}\u{85}a: 1\u{85}b: 2\n",
        "# c\u{85}a: 1\n",
        "a: [1,\u{85}  2]\n",
        "a: 1\u{85}\u{85}b: |\u{85}  x\u{85}  y\u{85}",
        "\u{feff}\na: 1\r\u{85}b: 2\r\nc: 3\n",
    ] {
        let want = legacy(text).unwrap_or_else(|| panic!("1.0 refuses {text:?}"));
        let got = parse_document(Path::new("org.yml"), text.as_bytes())
            .await
            .unwrap_or_else(|e| panic!("{text:?}: {e}"));
        assert_eq!(got, want, "{text:?}");
        // Exactly what the LF twin reads.
        assert_eq!(
            got,
            parse_document(Path::new("org.yml"), lf_twin(text).as_bytes())
                .await
                .unwrap(),
            "{text:?}"
        );
    }
}

#[tokio::test]
async fn the_preliminary_walk_applies_its_tag_and_depth_rules_to_a_nel_document() {
    // The refusals are the rules' own, because the walk reads the structure as the LF twin
    // has it, not the parse error a raw NEL (a plain-scalar character to the safe parser) gives.
    async fn refusal(text: &str) -> String {
        parse_document(Path::new("org.yml"), text.as_bytes())
            .await
            .unwrap_err()
            .to_string()
    }
    let message = refusal("\u{feff}\u{85}a: 1\u{85}b: !!str x\n").await;
    assert!(
        message.contains("explicit YAML tags are forbidden"),
        "{message}"
    );
    let nested = |levels: usize| {
        let mut text = String::new();
        for level in 0..levels {
            text.push_str(&format!("{}k{level}:\u{85}", " ".repeat(level)));
        }
        text.push_str(&format!("{}v\n", " ".repeat(levels)));
        text
    };
    let message = refusal(&nested(66)).await;
    assert!(message.contains("structural depth exceeds 64"), "{message}");
    // A shallow document of the same shape is not refused for a depth it does not have.
    parse_document(Path::new("org.yml"), nested(8).as_bytes())
        .await
        .unwrap();
}

#[tokio::test]
async fn an_escape_is_data_and_is_not_a_break_in_the_organization_reader() {
    for text in [
        "k: \"a\\Nb\"\n",
        "k: \"a\\Lb\"\n",
        "k: \"a\\Pb\"\n",
        "k: \"a\\Nb\u{85}  c\"\n",
        "\u{feff}k: \"a\\Nb\"\n",
    ] {
        let want = legacy(text).unwrap_or_else(|| panic!("1.0 refuses {text:?}"));
        let got = parse_document(Path::new("org.yml"), text.as_bytes()).await;
        assert_eq!(got.unwrap(), want, "{text:?}");
    }
}

#[tokio::test]
async fn a_raw_ls_or_ps_is_read_as_1_0_reads_it_or_refused_by_name() {
    // A quoted or block value is read as libyaml (orch 1.0) reads it: the blanks beside the break
    // are dropped, and nothing folds. Elsewhere the reader cannot prove it and says so.
    for b in ["\u{2028}", "\u{2029}"] {
        for template in [
            "k: 'a{B} b'\n",
            "k: \"a {B}b\"\n",
            "k: |-\n  a{B}  b\nj: 1\n",
            "\u{feff}k: 'a{B}b'\n",
        ] {
            let text = template.replace("{B}", b);
            let got = parse_document(Path::new("org.yml"), text.as_bytes())
                .await
                .unwrap_or_else(|e| panic!("{template:?}: {e}"));
            let old: serde_yaml_ng::Value =
                serde_yaml_ng::from_str(text.strip_prefix('\u{feff}').unwrap_or(&text)).unwrap();
            assert_eq!(got, serde_json::to_value(old).unwrap(), "{template:?}");
        }
        for template in [
            "k: a{B}b\n",
            "# c{B}d\nk: 1\n",
            "'a{B}b': 1\n",
            "k: 'a'\n# c{B}\n",
        ] {
            let err = parse_document(Path::new("org.yml"), template.replace("{B}", b).as_bytes())
                .await
                .unwrap_err();
            assert!(
                format!("{err:#}").contains("line_break"),
                "{template:?}: {err:#}"
            );
        }
    }
}

#[tokio::test]
async fn e53_organization_preserves_the_raw_separator_policy_cause() {
    use orch_core::definition_yaml::{
        BudgetRefusal, SEPARATOR_REFUSAL, SeparatorLedger, SeparatorTerm,
    };

    // A policy fault the shared reader does not name under a raw LS or PS (a control character the
    // 1.0 reader refuses) must retain the shared reader's structured separator cause, without
    // starting that reader. The faults it does name (a repeated or invalid anchor name, an unknown
    // or `%TAG` directive, a misplaced byte-order mark) keep their own diagnostic: see
    // `refused_prefix_tests`.
    let text = "k: 'a\u{2029}\u{1}b'\n";
    let path = Path::new("doc.yml");
    let mut walk = SeparatorLedger::for_source(text.len());
    let mut read = SeparatorLedger::for_source(text.len());
    let error = parse_document_scratch(path, text.as_bytes(), &mut walk, &mut read)
        .await
        .unwrap_err();
    let Error::Serde {
        context,
        path: got_path,
        source,
    } = error
    else {
        panic!("expected structured separator refusal, got {error:#}");
    };
    assert_eq!(got_path.as_deref(), Some(path));
    assert_eq!(
        source.downcast_ref::<BudgetRefusal>(),
        Some(&BudgetRefusal {
            rule: "line_break",
            limit: 0,
            observed: 1
        })
    );
    assert_eq!(
        context,
        format!("doc.yml: {SEPARATOR_REFUSAL}: line_break: limit 0, observed at least 1")
    );
    assert_eq!(
        source.to_string(),
        "line_break: limit 0, observed at least 1"
    );
    assert_eq!(walk.live_of(SeparatorTerm::Output), 0);
    assert_eq!(read.peak(), 0);
}

/// A leading mark is one column of the first line (E63), so a first line that opens a block
/// collection which goes on at column 0 fails to parse in the preliminary walk, as it does in 1.0.
/// The refusal of the document's raw LS or PS is the one it gives without the mark's column
/// (E54, E62): this walk reports what the same text reports without the mark, whichever refusal
/// that is, and keeps its bare named refusal where the parse fails without the column too.
#[tokio::test]
async fn a_leading_mark_does_not_change_which_raw_separator_refusal_the_walk_names() {
    use orch_core::definition_yaml::{
        BudgetRefusal, SEPARATOR_REFUSAL, SeparatorLedger, SeparatorTerm,
    };
    let path = Path::new("doc.yml");
    let refused = |text: &str| {
        let text = text.to_owned();
        async move {
            let mut walk = SeparatorLedger::for_source(text.len());
            let mut read = SeparatorLedger::for_source(text.len());
            let error = parse_document_scratch(path, text.as_bytes(), &mut walk, &mut read)
                .await
                .unwrap_err();
            assert_eq!(walk.live_of(SeparatorTerm::Parser), 0, "{text:?}");
            assert_eq!(walk.live_of(SeparatorTerm::Canonical), 0, "{text:?}");
            // The second walk charges the caller's bytes once, not on top of the first's.
            assert_eq!(walk.live_of(SeparatorTerm::Source), text.len(), "{text:?}");
            error
        }
    };
    // The shared read refuses the raw PS by name, with the structured cause.
    let marked = refused("\u{feff}k0: a\u{2029}b\nk1: c\n").await;
    let Error::Serde {
        context, source, ..
    } = &marked
    else {
        panic!("expected the structured separator refusal, got {marked:?}");
    };
    assert_eq!(
        source.downcast_ref::<BudgetRefusal>(),
        Some(&BudgetRefusal {
            rule: "line_break",
            limit: 0,
            observed: 1
        })
    );
    assert_eq!(
        context,
        &format!("doc.yml: {SEPARATOR_REFUSAL}: line_break: limit 0, observed at least 1")
    );
    // A policy fault ahead of that refusal is named as it is without the mark (E62).
    for (marked, bare) in [
        (
            "\u{feff}k0: &x a\u{2029}b\nk1: &x c\n",
            "k0: &x a\u{2029}b\nk1: &x c\n",
        ),
        (
            "\u{feff}k0: a\u{2029}b\nk1: !!str c\n",
            "k0: a\u{2029}b\nk1: !!str c\n",
        ),
    ] {
        assert_eq!(
            refused(marked).await.to_string(),
            refused(bare).await.to_string(),
            "{marked:?}"
        );
    }
    let repeated = refused("\u{feff}k0: &x a\u{2029}b\nk1: &x c\n").await;
    assert!(
        repeated.to_string().contains("more than once"),
        "{repeated}"
    );
    // A parse that fails without the column too keeps the bare named refusal.
    let broken = refused("\u{feff}k0: a\u{2029}b\n*x\n").await;
    assert_eq!(
        broken.to_string(),
        refused("k0: a\u{2029}b\n*x\n").await.to_string()
    );
    assert!(
        matches!(&broken, Error::Domain(_)) && broken.to_string().contains(SEPARATOR_REFUSAL),
        "{broken:?}"
    );
    // Without a raw LS or PS the mark's own refusal stands, as 1.0 gives it.
    let plain = refused("\u{feff}k0: a\nk1: c\n").await;
    assert!(!plain.to_string().contains(SEPARATOR_REFUSAL), "{plain}");
}

#[tokio::test]
async fn e51_organization_checks_policy_in_the_preliminary_pass_and_releases_view() {
    use orch_core::definition_yaml::{SeparatorLedger, SeparatorTerm};
    for text in [
        "%TAG !e! tag:example.com,2000:\n---\nk: 'a\nb'\n",
        "k: &a.b 'a\nb'\n",
    ] {
        let mut walk = SeparatorLedger::for_source(text.len());
        let mut read = SeparatorLedger::for_source(text.len());
        let error = parse_document_scratch(
            std::path::Path::new("fixture.yml"),
            text.as_bytes(),
            &mut walk,
            &mut read,
        )
        .await
        .unwrap_err();
        assert!(
            error.to_string().contains("directive") || error.to_string().contains("anchor_name")
        );
        assert_eq!(walk.live_of(SeparatorTerm::Output), 0);
        assert_eq!(read.peak(), 0, "the shared pass must never be reached");
    }
}
