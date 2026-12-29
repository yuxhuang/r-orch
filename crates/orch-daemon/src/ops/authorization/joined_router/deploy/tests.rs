use super::super::tests::assert_dormant;

#[tokio::test]
async fn deploy_refuse_without_effects() {
    assert_dormant(
        "org.deploy",
        r#"{"selector":{}}"#,
        "joined catalogue and host operations are not composed",
    )
    .await;
}
