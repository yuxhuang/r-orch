//! Compare one aged disk page against a consistent, cross-project registration snapshot.
//! The result is advisory. The publisher/backup exclusion and the final writer-side
//! recheck must be integrated before a consumer can act on it.
use super::{BlobHash, Result};
use rusqlite::Transaction;
use std::collections::BTreeMap;

const PROJECT_STEPS: usize = 8;

/// Keep the same read transaction for the entire comparison. Enumerate project
/// keys from the registrations themselves, including any project without a
/// separate live record. Each seek and hash probe uses the existing primary key.
/// Finish or drop this check promptly to release the WAL snapshot.
struct RegistrationCheck<'tx, 'db> {
    snapshot: &'tx Transaction<'db>,
    remaining: BTreeMap<String, BlobHash>,
    last_project: Option<String>,
}

impl<'tx, 'db> RegistrationCheck<'tx, 'db> {
    fn new(snapshot: &'tx Transaction<'db>, aged: Vec<BlobHash>) -> Self {
        Self {
            snapshot,
            remaining: aged
                .into_iter()
                .map(|hash| (hash.to_string(), hash))
                .collect(),
            last_project: None,
        }
    }

    /// Compare up to eight projects per call, with one exact-key lookup per
    /// remaining hash from the bounded disk page. Return candidates only when
    /// all relevant projects have been checked in this snapshot.
    fn step(&mut self) -> Result<Option<Vec<BlobHash>>> {
        for _ in 0..PROJECT_STEPS {
            if self.remaining.is_empty() {
                return Ok(Some(Vec::new()));
            }
            let project: Option<String> = match &self.last_project {
                Some(previous) => self.snapshot.query_row(
                    "SELECT min(project_id) FROM blobs WHERE project_id > ?1",
                    [previous],
                    |row| row.get(0),
                )?,
                None => {
                    self.snapshot
                        .query_row("SELECT min(project_id) FROM blobs", [], |row| row.get(0))?
                }
            };
            let Some(project) = project else {
                return Ok(Some(
                    std::mem::take(&mut self.remaining).into_values().collect(),
                ));
            };
            let mut lookup = self.snapshot.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM blobs WHERE project_id = ?1 AND sha256 = ?2)",
            )?;
            let mut registered = Vec::new();
            for hash in self.remaining.keys() {
                if lookup.query_row([&project, hash], |row| row.get::<_, bool>(0))? {
                    registered.push(hash.clone());
                }
            }
            for hash in registered {
                self.remaining.remove(&hash);
            }
            self.last_project = Some(project);
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests;
