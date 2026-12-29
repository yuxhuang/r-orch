use super::super::tests::assert_dormant;

#[tokio::test]
async fn remote_status_refuse_without_effects() {
    assert_dormant(
        "remote.status",
        r#"{}"#,
        "joined peer transport is not composed",
    )
    .await;
}
