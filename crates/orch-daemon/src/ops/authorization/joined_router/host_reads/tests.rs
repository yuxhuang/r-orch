use super::super::tests::assert_dormant;

#[tokio::test]
async fn host_reads_refuse_without_effects() {
    for (operation, args, reason) in [
        (
            "config.global.get",
            r#"{"key":"palette"}"#,
            "joined host settings are not composed",
        ),
        (
            "config.global.show",
            r#"{}"#,
            "joined host settings are not composed",
        ),
        (
            "models.catalog",
            r#"{}"#,
            "joined catalogue and host operations are not composed",
        ),
        (
            "org.template.list",
            r#"{}"#,
            "joined catalogue and host operations are not composed",
        ),
        (
            "org.template.show",
            r#"{"selector":{},"resolved":true}"#,
            "joined catalogue and host operations are not composed",
        ),
        (
            "org.template.definition.get",
            r#"{"selector":{}}"#,
            "joined catalogue and host operations are not composed",
        ),
        (
            "org.template.agent.list",
            r#"{"selector":{}}"#,
            "joined catalogue and host operations are not composed",
        ),
        (
            "org.template.agent.definition.get",
            r#"{"selector":{},"agent":"invented"}"#,
            "joined catalogue and host operations are not composed",
        ),
    ] {
        assert_dormant(operation, args, reason).await;
    }
}
