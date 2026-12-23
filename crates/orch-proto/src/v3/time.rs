//! The inactive protocol-3 envelope for a timed list's continuation cursor.

use super::page::{Cursor, MAX_CURSOR_BYTES};

const VERSION: char = 'a';
const INSTANT_HEX_BYTES: usize = 16;
const PREFIX_BYTES: usize = 1 + INSTANT_HEX_BYTES;

/// A timed cursor that could not be sealed or opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TimeCursorError {
    #[error("invalid cursor")]
    InvalidCursor,
    #[error("the next cursor would exceed {MAX_CURSOR_BYTES} bytes")]
    TooLong,
}

/// Carry the captured Unix milliseconds alongside an opaque storage token.
pub fn seal(as_of: i64, storage: &str) -> Result<Cursor, TimeCursorError> {
    if storage.is_empty() {
        return Err(TimeCursorError::InvalidCursor);
    }
    if storage.len() > MAX_CURSOR_BYTES - PREFIX_BYTES {
        return Err(TimeCursorError::TooLong);
    }
    Cursor::new(format!("{VERSION}{as_of:016x}{storage}")).ok_or(TimeCursorError::TooLong)
}

/// Recover the captured milliseconds and borrow the original storage token.
/// The caller must still validate that token against the resumed query.
pub fn open(cursor: &Cursor) -> Result<(i64, &str), TimeCursorError> {
    let invalid = TimeCursorError::InvalidCursor;
    let rest = cursor.as_str().strip_prefix(VERSION).ok_or(invalid)?;
    let (instant, storage) = rest.split_at_checked(INSTANT_HEX_BYTES).ok_or(invalid)?;
    if storage.is_empty()
        || !instant
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(invalid);
    }
    let bits = u64::from_str_radix(instant, 16).map_err(|_| invalid)?;
    Ok((i64::from_be_bytes(bits.to_be_bytes()), storage))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v3::page::Page;
    use crate::v3::request::{RequestError, RequestFrame3};
    use crate::v3::response::OkFrame3;
    use serde_json::{Value, json};

    #[test]
    fn signed_instants_and_opaque_tokens_round_trip() {
        for (as_of, storage, wire) in [
            (10_000, "file-1", "a0000000000002710file-1"),
            (
                10_000,
                "0123456789abcdef0a",
                "a00000000000027100123456789abcdef0a",
            ),
            (-1, "fake:1", "afffffffffffffffffake:1"),
            (i64::MIN, "é", "a8000000000000000é"),
            (i64::MAX, "Z", "a7fffffffffffffffZ"),
            (0, " 🦀 ", "a0000000000000000 🦀 "),
        ] {
            let sealed = seal(as_of, storage).unwrap();
            assert_eq!(sealed.as_str(), wire);
            assert_eq!(open(&sealed), Ok((as_of, storage)));
        }
    }

    #[test]
    fn seal_checks_the_suffix_byte_budget() {
        for storage in ["x".repeat(495), format!("{}x", "é".repeat(247))] {
            let cursor = seal(0, &storage).unwrap();
            assert_eq!(cursor.as_str().len(), 512);
            assert_eq!(open(&cursor), Ok((0, storage.as_str())));
        }
        for storage in ["x".repeat(496), "é".repeat(248), "x".repeat(512)] {
            assert_eq!(seal(0, &storage), Err(TimeCursorError::TooLong));
        }
        assert_eq!(seal(0, ""), Err(TimeCursorError::InvalidCursor));
    }

    #[test]
    fn open_rejects_malformed_prefix_and_missing_suffix() {
        for text in [
            "file-1",
            "A0000000000000000x",
            "b0000000000000000x",
            "a000000000000000Fx",
            "a000000000000000+x",
            "a+000000000000000x",
            "a000000000000000éx",
            "a000000000000000é",
            "a0000000000000000",
            "a000000000000000",
            "a",
        ] {
            let cursor = Cursor::new(text).unwrap();
            assert_eq!(open(&cursor), Err(TimeCursorError::InvalidCursor), "{text}");
        }
    }

    fn request_cursor(op: &str, text: &str) -> Result<Cursor, RequestError> {
        let request = json!({"id": 7, "req": {"op": op, "args": {"cursor": text}}});
        let frame = RequestFrame3::decode(request.to_string().as_bytes())?;
        Ok(frame.page.unwrap().cursor.unwrap())
    }

    fn response_page(body: Value) -> Result<Page<u32>, serde_json::Error> {
        let frame: OkFrame3 =
            serde_json::from_str(&json!({"id": 7, "ok": body, "commit_seq": 0}).to_string())?;
        serde_json::from_str(frame.ok.get())
    }

    #[test]
    fn request_and_response_frames_enforce_the_same_byte_limit() {
        for storage in ["x".repeat(495), format!("{}x", "é".repeat(247))] {
            let cursor = seal(0, &storage).unwrap();
            let over = format!("{}x", cursor.as_str());
            assert_eq!(over.len(), 513);
            for op in ["run.list", "context.list"] {
                assert_eq!(request_cursor(op, cursor.as_str()), Ok(cursor.clone()));
                assert_eq!(request_cursor(op, &over), Err(RequestError::Cursor));
            }

            let page = Page {
                items: vec![1],
                next_cursor: Some(cursor),
                total: None,
            };
            let raw = serde_json::value::to_raw_value(&page).unwrap();
            let frame = OkFrame3::applied(crate::frame::RequestId(7.try_into().unwrap()), raw, 0);
            let decoded: OkFrame3 =
                serde_json::from_str(&serde_json::to_string(&frame).unwrap()).unwrap();
            assert_eq!(
                serde_json::from_str::<Page<u32>>(decoded.ok.get()).unwrap(),
                page
            );
            assert!(response_page(json!({"items": [1], "next_cursor": over})).is_err());
        }
    }

    #[test]
    fn untimed_frames_preserve_the_opaque_cursor() {
        let text = "file-1";
        assert_eq!(request_cursor("task.list", text).unwrap().as_str(), text);
        let page = response_page(json!({"items": [1], "next_cursor": text})).unwrap();
        assert_eq!(page.next_cursor.unwrap().as_str(), text);
    }
}
