use super::*;
use orch_domain::{ReviewCriterion::*, TaskStatus};
fn fixture() -> (tempfile::TempDir, ConfinedDir, FinishSpool) {
    let t = tempfile::tempdir().unwrap();
    let root = ConfinedDir::open(t.path()).unwrap();
    root.create_dir("spool")
        .unwrap()
        .create_dir("finish")
        .unwrap();
    root.create_dir("blobs").unwrap().create_dir("tmp").unwrap();
    let spool = FinishSpool::open(&root).unwrap();
    (t, root, spool)
}
fn record() -> FinishRecordV3 {
    let mut facts =
        serde_json::from_slice::<super::super::EnvelopeV2>(include_bytes!("../fixtures/v2.json"))
            .unwrap()
            .finish;
    facts.error = None;
    facts.status = RunStatus::Succeeded;
    facts.policy.completion_override = Some(TaskStatus::Done);
    facts.policy.retry = None;
    FinishRecordV3 {
        facts,
        decision: DecisionContext::Criteria {
            configuration: vec![Lint, TestPass],
            observation: CriteriaObservation {
                state: CriteriaState::Observed,
                results: vec![
                    CriterionOutcome {
                        criterion: Lint,
                        passed: true,
                    },
                    CriterionOutcome {
                        criterion: TestPass,
                        passed: true,
                    },
                ],
            },
        },
    }
}
#[test]
fn v3_roundtrip_conflict_traversal_and_conditional_ack_bind_origin_and_order() {
    let (_t, root, spool) = fixture();
    let mut r = record();
    r.facts.error = Some(spool.write_error(&"full error λ".repeat(10000)).unwrap());
    spool.write_v3(&r).unwrap();
    spool.write_v3(&r).unwrap();
    let selected = spool.select_exact_v3(&r).unwrap().unwrap();
    assert_eq!(selected.finish(), &StoredFinish::V3(Box::new(r.clone())));
    let mut explicit = r.clone();
    explicit.decision = DecisionContext::ExplicitOverride;
    assert!(matches!(
        spool.write_v3(&explicit),
        Err(SpoolError::Conflict)
    ));
    assert!(matches!(
        spool.select_exact_v3(&explicit),
        Err(SpoolError::Conflict)
    ));
    let mut reordered = r.clone();
    if let DecisionContext::Criteria { configuration, .. } = &mut reordered.decision {
        configuration.reverse();
    }
    assert!(matches!(
        spool.write_v3(&reordered),
        Err(SpoolError::Conflict)
    ));
    let name = finish_file_name(&r.facts.project, &r.facts.run);
    // An old supported entry point must retain these new bytes.
    assert!(
        spool
            .replay(|_| Ok::<_, std::io::Error>(ReplayDisposition::Committed))
            .is_err()
    );
    let reopened = FinishSpool::open(&root).unwrap();
    let step = reopened.traverse(&FinishTraversal::default()).unwrap();
    assert_eq!(step.pending, 1);
    assert!(!step.exhausted());
    assert!(reopened.traverse(&step.cursor).unwrap().exhausted());
    assert_eq!(step.entry.unwrap().unwrap().finish(), selected.finish());
    // Replacement invalidates acknowledgement even when its outcome is equal.
    let bytes = encode_v3(&explicit).unwrap();
    std::fs::write(_t.path().join("spool/finish").join(&name), bytes).unwrap();
    assert!(matches!(
        reopened.acknowledge(&selected),
        Err(SpoolError::Conflict)
    ));
    let exact = reopened.select_exact_v3(&explicit).unwrap().unwrap();
    reopened.acknowledge(&exact).unwrap();
    reopened.acknowledge(&exact).unwrap();
    assert!(reopened.select_exact_v3(&explicit).unwrap().is_none());
    assert_eq!(
        reopened
            .read_error(r.facts.error.as_ref().unwrap())
            .unwrap(),
        "full error λ".repeat(10000)
    );
}
#[test]
fn v3_missing_unknown_corrupt_and_inconsistent_decisions_are_damage_never_legacy() {
    let (t, _root, spool) = fixture();
    let r = record();
    let path = t
        .path()
        .join("spool/finish")
        .join(finish_file_name(&r.facts.project, &r.facts.run));
    let valid: serde_json::Value = serde_json::from_slice(&encode_v3(&r).unwrap()).unwrap();
    for case in 0..7 {
        let mut v = valid.clone();
        match case {
            0 => {
                v["finish"].as_object_mut().unwrap().remove("decision");
            }
            1 => v["finish"]["decision"] = serde_json::Value::Null,
            2 => v["finish"]["decision"]["origin"] = "future".into(),
            3 => v["finish"]["decision"]["observation"]["results"] = serde_json::json!([]),
            4 => {
                v["finish"]["decision"]
                    .as_object_mut()
                    .unwrap()
                    .remove("configuration");
            }
            5 => v["finish"]["decision"]["observation"]["state"] = "cancelled".into(),
            _ => v["finish"]["decision"]["configuration"] = serde_json::json!(["lint"]),
        }
        // Recompute even the inconsistent semantic cases; checksum alone is insufficient.
        if case != 6
            && let Ok(e) = serde_json::from_value::<EnvelopeV3>(v.clone())
        {
            v["checksum"] = super::super::digest(&e.finish).unwrap().into();
        }
        std::fs::write(&path, serde_json::to_vec(&v).unwrap()).unwrap();
        let selected = spool.select().unwrap().selected.unwrap();
        assert_eq!(selected.finish(), &StoredFinish::Damaged, "case {case}");
        assert!(matches!(spool.write_v3(&r), Err(SpoolError::Conflict)));
        spool.acknowledge(&selected).unwrap();
    }
    let mut invalid = r.clone();
    if let DecisionContext::Criteria { observation, .. } = &mut invalid.decision {
        observation.results.pop();
    }
    assert!(matches!(
        spool.write_v3(&invalid),
        Err(SpoolError::InvalidRecord)
    ));
}
#[test]
fn v3_keeps_authentic_v2_and_retains_unknown_oversized_and_indeterminate_bytes() {
    let (t, _root, spool) = fixture();
    let bytes = include_bytes!("../fixtures/v2.json");
    let v2 = serde_json::from_slice::<super::super::EnvelopeV2>(bytes)
        .unwrap()
        .finish;
    let path = t
        .path()
        .join("spool/finish")
        .join(finish_file_name(&v2.project, &v2.run));
    std::fs::write(&path, bytes).unwrap();
    let selected = spool.select().unwrap().selected.unwrap();
    assert_eq!(selected.finish(), &StoredFinish::V2(Box::new(v2)));
    spool.acknowledge(&selected).unwrap();
    let r = record();
    let path = t
        .path()
        .join("spool/finish")
        .join(finish_file_name(&r.facts.project, &r.facts.run));
    for prefix in ["{\"version\":4,\"padding\":\"", "{\"padding\":\""] {
        let bytes = format!("{prefix}{}", "x".repeat(MAX_FINISH_BYTES + 1));
        std::fs::write(&path, &bytes).unwrap();
        assert!(spool.select().is_err());
        assert!(
            spool
                .replay(|_| Ok::<_, std::io::Error>(ReplayDisposition::Committed))
                .is_err()
        );
        assert_eq!(std::fs::read(&path).unwrap(), bytes.as_bytes());
        std::fs::remove_file(&path).unwrap();
    }
    let bytes = format!(
        "{{\"version\":3,\"padding\":\"{}",
        "x".repeat(MAX_FINISH_BYTES + 1)
    );
    std::fs::write(&path, &bytes).unwrap();
    assert!(matches!(
        super::super::oversized_version(bytes.as_bytes()),
        Err(SpoolError::UnsupportedVersion)
    ));
    assert!(
        spool
            .replay(|_| Ok::<_, std::io::Error>(ReplayDisposition::Committed))
            .is_err()
    );
    assert_eq!(
        spool.select().unwrap().selected.unwrap().finish(),
        &StoredFinish::Damaged
    );
}

#[test]
fn v3_enforces_encoded_ceiling_and_detects_changed_referenced_error_during_traversal() {
    let (t, _root, spool) = fixture();
    let mut r = record();
    r.facts.project = "x".repeat(MAX_FINISH_BYTES);
    assert!(matches!(spool.write_v3(&r), Err(SpoolError::TooLarge)));
    r = record();
    r.facts.error = Some(spool.write_error("first full error").unwrap());
    spool.write_v3(&r).unwrap();
    let step = spool.traverse(&FinishTraversal::default()).unwrap();
    assert!(!step.exhausted());
    assert!(spool.traverse(&step.cursor).unwrap().exhausted());
    let blob = r.facts.error.as_ref().unwrap();
    std::fs::write(
        t.path().join("spool/error-blobs/objects").join(&blob.hash),
        b"other full error",
    )
    .unwrap();
    assert!(spool.select_exact_v3(&r).is_err());
    let next = spool.traverse(&step.cursor).unwrap();
    assert!(next.changed);
    assert!(!next.exhausted());
}

#[test]
fn frozen_v3_bytes_require_context_and_preserve_version_specific_checksum() {
    assert_eq!(
        encode_v3(&record()).unwrap(),
        include_bytes!("../fixtures/v3.json")
    );
}
