use super::super::tests::assert_dormant;

#[tokio::test]
async fn host_writes_refuse_without_effects() {
    for (operation, args) in [
        (
            "config.global.set",
            r#"{"key":"palette","value":"invented"}"#,
        ),
        ("ui.preferences.patch", r#"{}"#),
    ] {
        assert_dormant(operation, args, "joined host settings are not composed").await;
    }
}
