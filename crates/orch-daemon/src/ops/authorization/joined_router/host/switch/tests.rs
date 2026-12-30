use super::super::super::Request;
use super::super::super::tests::{Refusing, frame, owner_of};
use super::super::tests::front;
use super::run;
use crate::ops::authorization::refusal;

#[tokio::test]
async fn a_host_without_a_runtime_refuses_before_switch_admission() {
    let root = tempfile::tempdir().expect("a new invented project");
    let (front, _) = front(root.path(), Refusing::default());
    let Request::DispatchSet(setting) = frame("dispatch.set", r#"{"dispatch":"off"}"#).req else {
        panic!("the fixture contains a switch setting");
    };
    let error = run(&front.host, &owner_of(&front.project), &setting)
        .await
        .expect_err("there is no switch owner");
    assert_eq!(error, refusal());
    assert!(front.runtime.calls().is_empty());
}
