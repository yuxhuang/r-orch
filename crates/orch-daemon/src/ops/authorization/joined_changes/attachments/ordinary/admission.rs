//! Attachment preflight components shared by the eventual served write path.
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};

use orch_core::store::request_keys::{KeyCheck, RequestScope};
use orch_proto::bounded::Id;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};

use crate::ops::protocol3::{Executed, key_conflict, refuse};

type ProjectKey = (String, String);

#[derive(Default)]
pub(super) struct InFlightKeys {
    keys: Arc<Mutex<HashSet<ProjectKey>>>,
}

pub(super) struct KeyReservation {
    keys: Arc<Mutex<HashSet<ProjectKey>>>,
    key: ProjectKey,
}

impl Drop for KeyReservation {
    fn drop(&mut self) {
        self.keys
            .lock()
            .expect("attachment key set")
            .remove(&self.key);
    }
}

pub(super) enum Admission {
    New(Option<KeyReservation>),
    Replay(Executed),
}

impl InFlightKeys {
    fn reserve(&self, scope: &RequestScope) -> Result<KeyReservation, ErrorBody> {
        let key = (scope.project().to_owned(), scope.key().to_owned());
        if !self
            .keys
            .lock()
            .expect("attachment key set")
            .insert(key.clone())
        {
            return Err(ErrorBody::new(
                ErrorCode::Overloaded,
                "attachment request with this key is already in progress",
                Execution::NotExecuted,
            ));
        }
        Ok(KeyReservation {
            keys: Arc::clone(&self.keys),
            key,
        })
    }

    /// The lookup uses the full authenticated scope both times. The narrower
    /// runtime reservation prevents overlapping work without holding a lock
    /// across a durable lookup. Carry New's reservation into the admitted job.
    ///
    /// The lookup is a plain closure returning its future: an async closure's
    /// future cannot be proved `Send` on a served connection.
    pub(super) async fn admit<F>(
        &self,
        scope: Option<&RequestScope>,
        mut lookup: impl FnMut(RequestScope) -> F,
    ) -> Result<Admission, ErrorBody>
    where
        F: Future<Output = Result<KeyCheck, ErrorBody>>,
    {
        let Some(scope) = scope else {
            return Ok(Admission::New(None));
        };
        let initial = lookup(scope.clone()).await?;
        if initial != KeyCheck::New {
            return answer_key(initial, None);
        }
        let reservation = self.reserve(scope)?;
        answer_key(lookup(scope.clone()).await?, Some(reservation))
    }
}

fn answer_key(
    check: KeyCheck,
    reservation: Option<KeyReservation>,
) -> Result<Admission, ErrorBody> {
    match check {
        KeyCheck::New => Ok(Admission::New(reservation)),
        KeyCheck::Replay(body) => Ok(Admission::Replay(Executed::Replayed(Some(body)))),
        KeyCheck::ReplayWithoutResult => Ok(Admission::Replay(Executed::Replayed(None))),
        KeyCheck::Mismatch => Err(key_conflict()),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::ops::authorization::joined_changes::attachments) enum SourceKind {
    Ordinary,
    Ticket,
}

/// Route by daemon-owned path namespaces, even when the ticket table has no
/// entry. Only exact ticket spellings are eligible for the subsequent lookup.
/// The ordinary opener independently excludes aliases to all protected roots.
pub(in crate::ops::authorization::joined_changes::attachments) fn classify(
    paths: &[PathBuf],
    ticket_root: &Path,
    transfer_root: &Path,
) -> Result<SourceKind, ErrorBody> {
    let mut kind = None;
    for path in paths {
        if !path.is_absolute() {
            return Err(refuse("attachment source paths must be absolute"));
        }
        let mut normalized = PathBuf::from("/");
        for part in path.components() {
            match part {
                Component::RootDir | Component::CurDir => {}
                Component::Normal(name) => normalized.push(name),
                Component::ParentDir => {
                    if normalized.starts_with(ticket_root) || normalized.starts_with(transfer_root)
                    {
                        return Err(refuse("ambiguous staged attachment path"));
                    }
                    normalized.pop();
                }
                Component::Prefix(_) => return Err(refuse("invalid attachment source path")),
            }
        }
        let current = if normalized.starts_with(transfer_root) || normalized == ticket_root {
            return Err(refuse("invalid staged attachment path"));
        } else if normalized.starts_with(ticket_root) {
            if path.parent() != Some(ticket_root) {
                return Err(refuse("invalid staged attachment path"));
            }
            SourceKind::Ticket
        } else {
            SourceKind::Ordinary
        };
        if kind.is_some_and(|previous| previous != current) {
            return Err(refuse(
                "ordinary sources and staged attachments cannot be mixed",
            ));
        }
        kind = Some(current);
    }
    kind.ok_or_else(|| refuse("no attachment sources"))
}

pub(in crate::ops::authorization::joined_changes::attachments) fn ordinary_names(
    paths: &[PathBuf],
) -> Result<Vec<String>, ErrorBody> {
    let mut seen = HashMap::new();
    paths
        .iter()
        .map(|path| {
            let name = path
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or_else(|| refuse("invalid attachment name"))?;
            Id::new(name).map_err(|_| refuse("attachment name exceeds the filename limit"))?;
            if let Some(first) = seen.insert(name.to_lowercase(), path) {
                return Err(refuse(&format!(
                    "Duplicate attachment name: {name} ({}, {})",
                    first.display(),
                    path.display()
                )));
            }
            Ok(name.to_owned())
        })
        .collect()
}

#[cfg(test)]
mod tests;
