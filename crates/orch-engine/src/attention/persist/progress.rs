//! The page check both persistence walks make before using any row (#1123).

use orch_core::store::attention::{
    AttentionCursor, AttentionFilter, AttentionPage, MAX_ATTENTION_PAGE,
};
use orch_core::store::{Result, StoreError};

/// Check one page of a walk over every item of `project`, requested `after` the
/// last accepted page with the largest page size.
///
/// A page that could repeat or skip an item, or keep the walk from ending, is
/// refused. A store hands out a cursor only after seeing an item past the page,
/// in the same snapshot or unit, so only a first page without one may be empty.
pub(super) fn check(
    page: &AttentionPage,
    project: &str,
    after: Option<&AttentionCursor>,
) -> Result<()> {
    if page.items.len() > MAX_ATTENTION_PAGE
        || page.items.is_empty() && (after.is_some() || page.next.is_some())
    {
        return Err(StoreError::InvalidCursor);
    }
    let mut last = after.map_or(Ok(0), |cursor| cursor.check(project, AttentionFilter::All))?;
    for row in &page.items {
        if row.id <= last {
            return Err(StoreError::InvalidCursor);
        }
        last = row.id;
    }
    match &page.next {
        Some(next) if *next != AttentionCursor::after(project, AttentionFilter::All, last) => {
            Err(StoreError::InvalidCursor)
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests;
