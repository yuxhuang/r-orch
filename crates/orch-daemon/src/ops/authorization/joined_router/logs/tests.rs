use super::super::tests::assert_dormant;

#[tokio::test]
async fn logs_refuse_without_effects() {
    assert_dormant(
        "logs.follow",
        r#"{}"#,
        "joined log observation and disconnect are not composed",
    )
    .await;
}
