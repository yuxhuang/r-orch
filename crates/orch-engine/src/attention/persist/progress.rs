//! The bounded newest-item walks used for sighting and Open revalidation.

use std::ops::Deref;

use orch_core::store::attention::{
    Attention, AttentionCursor, AttentionFilter, AttentionPage, AttentionRead, MAX_ATTENTION_PAGE,
};
use orch_core::store::{Result, StoreError, UnitOfWork};

use super::Subject;

// Match the full-walk policy in orch-cli::list_paging. The fourth attempt
// returns its typed error. Page validation failures are terminal on any attempt.
// Doctor's reading restarts under the same policy.
pub(super) const MAX_RESTARTS: usize = 3;

#[derive(Default)]
struct Walk {
    after: Option<AttentionCursor>,
    newest: Option<Attention>,
}

impl Walk {
    fn restart(&self, error: &StoreError, attempt: usize) -> bool {
        self.after.is_some() && matches!(error, StoreError::InvalidCursor) && attempt < MAX_RESTARTS
    }

    /// Accept a page after checking all of it. IDs ascend, so the last match
    /// replaces any match from the previous page.
    fn accept(&mut self, page: AttentionPage, project: &str, subject: &Subject) -> Result<()> {
        check(&page, project, self.after.as_ref())?;
        if let Some(row) = page
            .items
            .into_iter()
            .rfind(|row| subject.matches(&row.facts))
        {
            self.newest = Some(row);
        }
        self.after = page.next;
        Ok(())
    }
}

pub(super) async fn sight_with<S>(
    subject: &Subject,
    mut snapshot: impl AsyncFnMut() -> Result<(String, S)>,
) -> Result<Option<Attention>>
where
    S: Deref,
    S::Target: AttentionRead,
{
    let mut attempt = 0;
    loop {
        let (project, items) = snapshot().await?;
        let mut walk = Walk::default();
        loop {
            let page = items
                .read_attention_page(
                    AttentionFilter::All,
                    walk.after.as_ref(),
                    MAX_ATTENTION_PAGE,
                )
                .await;
            match page {
                Err(error) if walk.restart(&error, attempt) => break,
                page => walk.accept(page?, &project, subject)?,
            }
            if walk.after.is_none() {
                return Ok(walk.newest);
            }
        }
        // The cursor and any sighted row belong to the discarded snapshot.
        attempt += 1;
    }
}

pub(super) fn newest_in_unit(
    unit: &dyn UnitOfWork,
    subject: &Subject,
) -> Result<Option<Attention>> {
    let mut attempt = 0;
    loop {
        let mut walk = Walk::default();
        loop {
            let page = unit.attention_page(
                AttentionFilter::All,
                walk.after.as_ref(),
                MAX_ATTENTION_PAGE,
            );
            match page {
                Err(error) if walk.restart(&error, attempt) => break,
                page => walk.accept(page?, &unit.caller().project, subject)?,
            }
            if walk.after.is_none() {
                return Ok(walk.newest);
            }
        }
        // Re-read from the head in the same unit. No effects have been staged.
        attempt += 1;
    }
}

/// Check one page of a walk over every item of `project`, requested `after` the
/// last accepted page with the largest page size.
///
/// A page that could repeat or skip an item, or keep the walk from ending, is
/// refused. A store hands out a cursor only after seeing an item past the page,
/// in the same snapshot or unit, so only a first page without one may be empty.
fn check(page: &AttentionPage, project: &str, after: Option<&AttentionCursor>) -> Result<()> {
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
