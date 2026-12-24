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
/// The continuation resumes by ID in the next request's snapshot. A page from the
/// store that does not advance is `InvalidCursor` too, with no rows and no total.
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

    let project = &snapshot.caller().project;
    read_page(snapshot, project, filter, after, limit, with_count).await
}

async fn read_page(
    snapshot: &dyn AttentionRead,
    project: &str,
    filter: AttentionFilter,
    after: Option<&AttentionCursor>,
    limit: usize,
    with_count: bool,
) -> Result<CountedAttentionPage> {
    let start = after
        .map(|cursor| cursor.check(project, filter))
        .transpose()?
        .unwrap_or(0);
    let page = snapshot.read_attention_page(filter, after, limit).await?;
    // Only the requested page may be empty after a cursor: the client's cursor
    // can come from an older snapshot, and nothing may be left behind it.
    let mut last = check_progress(&page, project, filter, start, limit)?;
    let total = if with_count {
        // A resumed page excludes the prefix, but the total covers the whole
        // filter. On page one the requested rows already count toward it.
        let (mut count, mut next) = if after.is_none() {
            (page.items.len() as u64, page.next.clone())
        } else {
            let first = snapshot
                .read_attention_page(filter, None, MAX_ATTENTION_PAGE)
                .await?;
            last = check_progress(&first, project, filter, 0, MAX_ATTENTION_PAGE)?;
            (first.items.len() as u64, first.next)
        };
        while let Some(cursor) = next {
            let batch = snapshot
                .read_attention_page(filter, Some(&cursor), MAX_ATTENTION_PAGE)
                .await?;
            // The store saw a row past the previous page in this same snapshot.
            if batch.items.is_empty() {
                return Err(StoreError::InvalidCursor);
            }
            last = check_progress(&batch, project, filter, last, MAX_ATTENTION_PAGE)?;
            count += batch.items.len() as u64;
            next = batch.next;
        }
        Some(count)
    } else {
        None
    };

    Ok(CountedAttentionPage { page, total })
}

/// Refuse a page that does not move forward from the id `last`: more rows than
/// asked, ids that do not ascend, or a continuation that is not at the page's
/// last row. Returns the id the walk has reached.
fn check_progress(
    page: &AttentionPage,
    project: &str,
    filter: AttentionFilter,
    mut last: u64,
    limit: usize,
) -> Result<u64> {
    if page.items.len() > limit {
        return Err(StoreError::InvalidCursor);
    }
    for row in &page.items {
        if row.id <= last {
            return Err(StoreError::InvalidCursor);
        }
        last = row.id;
    }
    if let Some(next) = &page.next
        && (page.items.is_empty() || *next != AttentionCursor::after(project, filter, last))
    {
        return Err(StoreError::InvalidCursor);
    }
    Ok(last)
}

#[cfg(test)]
mod tests;
