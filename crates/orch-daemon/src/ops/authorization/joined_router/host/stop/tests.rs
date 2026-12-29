use super::super::super::tests::Refusing;
use super::super::tests::{ask, daemon, session};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};

#[tokio::test]
async fn a_session_still_cannot_stop_the_daemon() {
    let daemon = daemon(Refusing::default());
    let mut client = session(&daemon).await;
    let reply = ask(&mut client, 1, "daemon.stop", "{}").await;
    assert_eq!(
        serde_json::from_value::<ErrorBody>(reply["err"].clone()).expect("a wire refusal"),
        ErrorBody::new(
            ErrorCode::General,
            "daemon.stop is not available: a session cannot stop this daemon; use `orch daemon stop`",
            Execution::NotExecuted,
        )
    );
    assert!(daemon.runtime.calls().is_empty());
}
