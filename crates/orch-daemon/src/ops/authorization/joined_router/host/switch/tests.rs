use super::super::super::tests::{Refusing, frame};
use super::super::super::{ErrorCode, Execution, Request};
use super::super::tests::front;
use super::{ErrorBody, run};

#[tokio::test]
async fn the_inactive_host_still_refuses_to_switch_dispatch() {
    let root = tempfile::tempdir().expect("a new invented project");
    let (front, _) = front(root.path(), Refusing::default());
    let Request::DispatchSet(setting) = frame("dispatch.set", r#"{"dispatch":"off"}"#).req else {
        panic!("the fixture contains a switch setting");
    };
    let error = run(&front.host, &setting)
        .await
        .expect_err("there is no switch owner");
    assert_eq!(
        error,
        ErrorBody::new(
            ErrorCode::General,
            "dispatch.set is not available: this daemon cannot switch dispatch",
            Execution::NotExecuted,
        )
    );
    assert!(front.runtime.calls().is_empty());
}
