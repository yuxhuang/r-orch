//! R80's notice is defined beside the export for the daemon's before-copy
//! callback and alongside the wire types for the client's before-send hook.

#[test]
fn the_export_shows_the_notice_that_the_wire_requires() {
    assert_eq!(
        orch_infra::sqlite::EXPORT_NOTICE,
        orch_proto::v3::db_export::NOTICE
    );
}
