//! R80's notice is written twice: beside the export, which shows it before it
//! copies anything, and in the wire types, whose reply must carry it. The two
//! crates do not depend on each other; this one depends on both.

#[test]
fn the_export_shows_the_notice_that_the_wire_requires() {
    assert_eq!(
        orch_infra::sqlite::EXPORT_NOTICE,
        orch_proto::v3::db_export::NOTICE
    );
}
