//! The standalone database frames accepted by the joined session decoder.

use std::borrow::Cow;

use orch_proto::frame::RequestId;
use orch_proto::v3::{
    db_prune::{self, DbPruneFrame, DbPruneRequest},
    db_query::{self, DbQueryFrame},
    db_status::{self, DbStatusFrame},
    db_verify::{self, DbVerifyFrame},
    request::RequestError,
};
use serde::Deserialize;

#[derive(Debug)]
pub(crate) enum DbFrame {
    Status(DbStatusFrame),
    Verify(DbVerifyFrame),
    Query(DbQueryFrame),
    Prune(DbPruneFrame),
}

impl DbFrame {
    /// Select a typed decoder after the generic decoder has checked the
    /// transport limits. Only the typed decoder can accept the original line.
    pub(crate) fn decode(line: &[u8]) -> Option<Result<Self, RequestError>> {
        #[derive(Deserialize)]
        struct Envelope<'a> {
            #[serde(borrow)]
            req: Operation<'a>,
        }

        #[derive(Deserialize)]
        struct Operation<'a> {
            #[serde(borrow)]
            op: Cow<'a, str>,
        }

        let envelope: Envelope<'_> = serde_json::from_slice(line).ok()?;
        Some(match envelope.req.op.as_ref() {
            db_status::OP => DbStatusFrame::decode(line).map(Self::Status),
            db_verify::OP => DbVerifyFrame::decode(line).map(Self::Verify),
            db_query::OP => DbQueryFrame::decode(line).map(Self::Query),
            db_prune::OP => DbPruneFrame::decode(line).map(Self::Prune),
            _ => return None,
        })
    }

    pub(crate) fn id(&self) -> RequestId {
        match self {
            Self::Status(frame) => frame.id,
            Self::Verify(frame) => frame.id,
            Self::Query(frame) => frame.id,
            Self::Prune(frame) => frame.id,
        }
    }

    pub(crate) fn name(&self) -> &'static str {
        match self {
            Self::Status(_) => db_status::OP,
            Self::Verify(_) => db_verify::OP,
            Self::Query(_) => db_query::OP,
            Self::Prune(_) => db_prune::OP,
        }
    }

    pub(crate) fn is_read(&self) -> bool {
        match self {
            Self::Status(_) | Self::Verify(_) | Self::Query(_) => true,
            Self::Prune(frame) => {
                let DbPruneRequest::Prune(args) = frame.req;
                args.dry_run
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::joined::{Frame, decode};

    #[test]
    fn the_joined_decoder_accepts_each_typed_db_request() {
        for (op, args, read) in [
            (db_status::OP, r#"{}"#, true),
            (db_verify::OP, r#"{"quick":true,"blobs":false}"#, true),
            (db_query::OP, r#"{"statement":"SELECT 1","limit":1}"#, true),
            (db_prune::OP, r#"{"dry_run":true}"#, true),
            (db_prune::OP, r#"{"dry_run":false,"older_than":7}"#, false),
        ] {
            let line = format!(r#"{{"id":42,"req":{{"op":"{op}","args":{args}}}}}"#);
            let Frame::Database(frame) = decode(line.as_bytes()).expect("valid joined frame")
            else {
                panic!("a DB frame is distinct from the generic catalogue");
            };
            assert_eq!(frame.name(), op);
            assert_eq!(frame.id().0.get(), 42);
            assert_eq!(frame.is_read(), read, "{op} {args}");
        }
    }

    #[test]
    fn the_joined_decoder_keeps_the_closed_db_frame_limits() {
        for line in [
            r#"{"id":1,"req":{"op":"db.status","args":{"project":"other"}}}"#,
            r#"{"id":1,"req":{"op":"db.verify","args":{"quick":true}}}"#,
            r#"{"id":1,"req":{"op":"db.query","args":{"statement":"SELECT 1","limit":0}}}"#,
            r#"{"id":1,"req":{"op":"db.prune","args":{}}}"#,
            r#"{"id":1,"key":"00000000-0000-4000-8000-000000000001","req":{"op":"db.prune","args":{"dry_run":false}}}"#,
            r#"{"id":1,"key":null,"req":{"op":"db.status","args":{}}}"#,
            r#"{"id":1,"req":{"op":"db.status","op":"db.status","args":{}}}"#,
            r#"{"id":1,"req":{"op":"db.status","args":[]}}"#,
            r#"{"id":1,"req":{"op":"db.backup","args":{}}}"#,
        ] {
            assert!(decode(line.as_bytes()).is_err(), "{line}");
        }
        let catalogue = br#"{"id":1,"req":{"op":"task.list","args":{}}}"#;
        assert!(matches!(decode(catalogue), Ok(Frame::Catalogue(_))));
    }
}
