use orch_peer::protocol::Frame;
use serde_json::json;

#[test]
fn optional_authority_fields_round_trip_with_v1_shapes() {
    for value in [
        json!({"t":"hello","proto":1,"instance_id":"controller","name":"C","os":"linux","agents":[],"execution_authority":1}),
        json!({"t":"welcome","proto":1,"instance_id":"worker","name":"W","os":"linux","agents":[],"execution_authority":1}),
        json!({"t":"submit","exec_key":"key","agent_id":"a","from":"a","prompt":"p","title":"t","priority":1,"review_criteria":[],"execution_authority":1}),
        json!({"t":"submitted","exec_key":"key","worker_task_id":"tsk_one","execution_session":"worker:01234567890123456789012345678901"}),
        json!({"t":"attach","exec_key":"key","after_seq":0,"authority_challenge":{"session":"worker:01234567890123456789012345678901","nonce":"01234567890123456789012345678901"}}),
        json!({"t":"sync_state","items":[{"exec_key":"key","state":"running","worker_task_id":"tsk_one","execution_observation":{"session":"worker:01234567890123456789012345678901","nonce":"01234567890123456789012345678901"}}]}),
    ] {
        let frame: Frame = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(frame).unwrap(), value);
    }
    let legacy = r#"{"t":"attach","exec_key":"key","after_seq":0}"#;
    assert_eq!(
        serde_json::to_string(&serde_json::from_str::<Frame>(legacy).unwrap()).unwrap(),
        legacy
    );
}
