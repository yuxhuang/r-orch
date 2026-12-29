use super::super::super::Host;
use super::super::super::tests::Refusing;
use super::super::tests::front;

#[test]
fn the_inactive_host_still_reports_no_live_dispatch() {
    let root = tempfile::tempdir().expect("a new invented project");
    let (front, _) = front(root.path(), Refusing::default());
    assert!(!front.host.dispatch_live());
    assert!(front.runtime.calls().is_empty());
}
