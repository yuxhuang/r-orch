use super::super::tests::assert_dormant;

#[tokio::test]
async fn template_writes_refuse_without_effects() {
    for (operation, args) in [
        ("org.template.init", r#"{"name":"invented"}"#),
        (
            "org.template.agent.delete",
            r#"{"selector":{},"agent":"invented"}"#,
        ),
    ] {
        assert_dormant(
            operation,
            args,
            "joined catalogue and host operations are not composed",
        )
        .await;
    }
}
