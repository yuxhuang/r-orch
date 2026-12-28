//! One inactive `messages.expire` step.

use orch_core::clock::iso_from_epoch_ms;
use orch_core::store::expiry::{RowExpiryCursor, RowExpiryFamily, RowExpiryStore};
use orch_core::store::{Caller, Entity, Filter, Result, Storage};

use super::context_expiry::{delete_expired, delete_expired_scanned};

const DELIVERED_RETENTION_MS: i64 = 3_600_000;

/// Delete at most one batch in the caller's project. As in 1.0, expiry text
/// must be strictly before the captured clock text, or the delivery timestamp
/// must be more than one hour old. The status field is independent of delivery age.
pub(crate) async fn expire(storage: &dyn Storage, caller: Caller, now_ms: i64) -> Result<usize> {
    delete_expired(
        storage,
        caller,
        Filter::Messages {
            recipient: None,
            participant: None,
        },
        expired_at(now_ms),
    )
    .await
}

/// [`expire`] over one page of the storage's physical scan, from `cursor`.
pub(super) async fn expire_scanned(
    storage: &dyn Storage,
    pages: &dyn RowExpiryStore,
    caller: Caller,
    now_ms: i64,
    cursor: &mut Option<RowExpiryCursor>,
) -> Result<usize> {
    delete_expired_scanned(
        storage,
        pages,
        caller,
        RowExpiryFamily::Message,
        cursor,
        expired_at(now_ms),
    )
    .await
}

fn expired_at(now_ms: i64) -> impl Fn(&Entity) -> bool + Send {
    let now = iso_from_epoch_ms(now_ms);
    let cutoff = now_ms.checked_sub(DELIVERED_RETENTION_MS);
    move |entity| {
        let Entity::Message(message) = entity else {
            return false;
        };
        message
            .expires_at
            .as_deref()
            .is_some_and(|expiry| expiry < now.as_str())
            || message
                .delivered_at
                .as_deref()
                .and_then(legacy_delivery_ms)
                .zip(cutoff)
                .is_some_and(|(at, cutoff)| at < cutoff)
    }
}

// Preserve the file store's fixed-position delivery parser. The general clock
// parser also accepts bare dates and interprets offsets, which would change
// eligibility for existing rows.
fn legacy_delivery_ms(iso: &str) -> Option<i64> {
    let bytes = iso.as_bytes();
    if bytes.len() < 20 || bytes[10] != b'T' {
        return None;
    }
    let num = |range: std::ops::Range<usize>| iso.get(range)?.parse::<i64>().ok();
    let (year, month, day) = (num(0..4)?, num(5..7)?, num(8..10)?);
    let (hour, minute, second) = (num(11..13)?, num(14..16)?, num(17..19)?);
    let millis = if bytes.get(19) == Some(&b'.') {
        num(20..23).unwrap_or(0)
    } else {
        0
    };

    // Howard Hinnant's days_from_civil, as used by the 1.0 message store.
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year - era * 400;
    let mp = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(((days * 86_400) + hour * 3_600 + minute * 60 + second) * 1_000 + millis)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::maintenance::context_expiry::tests::{
        FUTURE, Interposed, Intervention, NOW, OLD, caller, rows, seed,
    };
    use orch_core::clock::epoch_ms_from_iso;
    use orch_core::store::EntityKind;
    use orch_core::store::fake::FakeStorage;
    use orch_domain::{Message, MessageChannel, MessageStatus};

    const FILTER: Filter = Filter::Messages {
        recipient: None,
        participant: None,
    };
    const CUTOFF: &str = "2026-01-02T00:00:00.000Z";
    const OLDER_DELIVERY: &str = "2026-01-01T23:59:59.999Z";

    fn message(id: &str, expiry: Option<&str>, delivered: Option<&str>) -> Entity {
        Entity::Message(Box::new(Message {
            id: id.into(),
            channel: MessageChannel::Direct,
            from_agent_id: "sender".into(),
            to_agent_id: Some("receiver".into()),
            subject: "synthetic".into(),
            body: "synthetic".into(),
            created_at: NOW.into(),
            expires_at: expiry.map(Into::into),
            status: MessageStatus::Pending,
            delivered_at: delivered.map(Into::into),
            team_id: None,
            reply_to: None,
        }))
    }

    #[tokio::test]
    async fn messages_page_past_kept_rows_with_legacy_delivery_cutoffs() {
        let storage = FakeStorage::default();
        let now_ms = epoch_ms_from_iso(NOW).unwrap();
        let kept = (0..101).map(|n| message(&format!("a{n:03}"), None, None));
        let boundary = [
            message("equal_delivery", None, Some(CUTOFF)),
            message("equal_expiry", Some(NOW), None),
            message("fresh_delivery", None, Some("2026-01-02T00:00:00.001Z")),
            message("malformed_delivery", Some(FUTURE), Some("2020-01-01")),
        ];
        let due = (0..100).map(|n| message(&format!("z{n:03}"), Some(OLD), None));
        let old_delivery = message("z_delivery", Some(FUTURE), Some(OLDER_DELIVERY));
        seed(&storage, "other", vec![old_delivery.clone()]).await;
        let foreign = rows(&storage, "other", &FILTER).await;
        seed(
            &storage,
            "project",
            kept.chain(boundary)
                .chain(due)
                .chain([old_delivery])
                .collect(),
        )
        .await;
        let before = rows(&storage, "project", &FILTER).await;
        let remaining = before.len() - 101;

        assert_eq!(
            expire(&storage, caller("project"), now_ms).await.unwrap(),
            100
        );
        let mut expected = before[..remaining].to_vec();
        expected.push(before.last().unwrap().clone());
        assert_eq!(rows(&storage, "project", &FILTER).await, expected);
        assert_eq!(
            expire(&storage, caller("project"), now_ms).await.unwrap(),
            1
        );
        let replay = Interposed(&storage, Intervention::NoWrite);
        assert_eq!(expire(&replay, caller("project"), now_ms).await.unwrap(), 0);
        assert_eq!(
            rows(&storage, "project", &FILTER).await,
            before[..remaining]
        );
        assert_eq!(rows(&storage, "other", &FILTER).await, foreign);
    }

    #[test]
    fn message_delivery_parser_keeps_the_legacy_time_shapes() {
        let cutoff = epoch_ms_from_iso(CUTOFF).unwrap();
        for text in [CUTOFF, "2026-01-02T00:00:00Z", "2026-01-02T00:00:00+01:00"] {
            assert_eq!(legacy_delivery_ms(text), Some(cutoff), "{text}");
        }
        for text in ["2026-01-02", "not a delivery time", ""] {
            assert_eq!(legacy_delivery_ms(text), None, "{text}");
        }
    }

    #[tokio::test]
    async fn messages_roll_back_the_batch_and_keep_changed_rows() {
        let storage = FakeStorage::default();
        let now_ms = epoch_ms_from_iso(NOW).unwrap();
        seed(
            &storage,
            "project",
            ["first", "second", "third"]
                .map(|id| message(id, None, Some(OLDER_DELIVERY)))
                .to_vec(),
        )
        .await;
        let before = rows(&storage, "project", &FILTER).await;
        let rolled_back = Interposed(&storage, Intervention::RollBack(EntityKind::Message));
        let error = expire(&rolled_back, caller("project"), now_ms)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("injected after both deletes"));
        assert_eq!(rows(&storage, "project", &FILTER).await, before);

        let updated = message("first", None, Some(CUTOFF));
        let recreated = message("second", Some(OLD), None);
        let replaced = Interposed(
            &storage,
            Intervention::Replace(Box::new((updated.clone(), recreated.clone()))),
        );
        assert_eq!(
            expire(&replaced, caller("project"), now_ms).await.unwrap(),
            1
        );
        let left = rows(&storage, "project", &FILTER).await;
        assert_eq!(
            left.iter().map(|row| &row.entity).collect::<Vec<_>>(),
            [&updated, &recreated]
        );
        assert_eq!(
            expire(&storage, caller("project"), now_ms).await.unwrap(),
            1
        );
    }
}
