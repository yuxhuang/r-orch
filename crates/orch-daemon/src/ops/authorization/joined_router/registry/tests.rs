use super::super::tests::assert_dormant;

#[tokio::test]
async fn registry_refuse_without_effects() {
    for (operation, args) in [
        ("remote.list", r#"{}"#),
        (
            "remote.add",
            r#"{"alias":"invented","addr":"example.invalid"}"#,
        ),
        ("remote.remove", r#"{"alias":"invented"}"#),
        ("remote.listen", r#"{"enabled":false}"#),
    ] {
        assert_dormant(operation, args, "joined peer transport is not composed").await;
    }
}
