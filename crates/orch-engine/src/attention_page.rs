//! Inactive attention paging for a future protocol 3 handler.

use orch_core::store::attention::{
    AttentionCursor, AttentionFilter, AttentionPage, AttentionRead, MAX_ATTENTION_PAGE, check_limit,
};
use orch_core::store::{ReadSnapshot, Result, StoreError};

/// The requested page and, if requested, the number of rows matching its filter.
pub struct CountedAttentionPage {
    pub page: AttentionPage,
    pub total: Option<u64>,
}

/// Execute one page in the caller's project using an already authorized snapshot.
/// The continuation resumes by ID in the next request's snapshot.
pub async fn execute(
    snapshot: &dyn ReadSnapshot,
    filter: AttentionFilter,
    after: Option<&AttentionCursor>,
    limit: usize,
    with_count: bool,
) -> Result<CountedAttentionPage> {
    check_limit(limit)?;
    if let Some(cursor) = after {
        let id = cursor.check(&snapshot.caller().project, filter)?;
        if id == 0 || id > i64::MAX as u64 {
            return Err(StoreError::InvalidCursor);
        }
    }

    read_page(snapshot, filter, after, limit, with_count).await
}

async fn read_page(
    snapshot: &dyn AttentionRead,
    filter: AttentionFilter,
    after: Option<&AttentionCursor>,
    limit: usize,
    with_count: bool,
) -> Result<CountedAttentionPage> {
    let page = snapshot.read_attention_page(filter, after, limit).await?;
    let total = if with_count {
        // A resumed page excludes the prefix, but the total covers the whole
        // filter. On page one the requested rows already count toward it.
        let (mut count, mut next) = if after.is_none() {
            (page.items.len() as u64, page.next.clone())
        } else {
            let first = snapshot
                .read_attention_page(filter, None, MAX_ATTENTION_PAGE)
                .await?;
            (first.items.len() as u64, first.next)
        };
        while let Some(cursor) = next {
            let batch = snapshot
                .read_attention_page(filter, Some(&cursor), MAX_ATTENTION_PAGE)
                .await?;
            count += batch.items.len() as u64;
            next = batch.next;
        }
        Some(count)
    } else {
        None
    };

    Ok(CountedAttentionPage { page, total })
}

#[cfg(test)]
mod tests;
