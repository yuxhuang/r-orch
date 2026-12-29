use super::super::tests::{Refusing, change_error, frame, run_frame};
use super::super::{ErrorBody, ErrorCode, Execution};

#[tokio::test]
async fn pause_and_forced_achieve_still_refuse_without_a_writer() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    for args in [
        r#"{"id":"goal_invented","status":"paused"}"#,
        r#"{"id":"goal_invented","status":"achieved","force":true}"#,
    ] {
        let host = Refusing::default();
        let reply = run_frame(project, &host, frame("goal.status", args))
            .await
            .expect("an admitted goal change has a change envelope");
        assert_eq!(
            change_error(reply),
            ErrorBody::new(
                ErrorCode::General,
                "goal.status is not available: this request shape has no joined handler",
                Execution::NotExecuted,
            )
        );
        assert_eq!(host.calls(), ["disk_sampler"]);
    }
}
