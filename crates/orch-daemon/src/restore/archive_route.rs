//! Inactive decisions for stopped archive import and recovery. The storage
//! façade owns admission, marker decoding, evidence collection and writes.

use super::RestorePreview;
use orch_infra::data_dir::DataDir;
use std::io;

/// The routing facts from storage's authoritative marker decode.
#[derive(Clone, Copy)]
pub(super) enum Marker {
    Plain,
    Forward,
    Discovery,
    Back,
}

#[derive(Clone, Copy)]
pub(super) enum Action {
    Continue,
    Abandon,
}

pub(super) enum Route<'a> {
    Nothing,
    Plain(&'a DataDir, Action),
    Archive(&'a DataDir, Action),
}

#[derive(Debug, thiserror::Error)]
pub(super) enum RecoveryRefusal<E> {
    #[error(transparent)]
    Marker(E),
    #[error("archive discovery has begun; use --continue")]
    UseContinue,
    #[error("archive abandonment has begun; use --abandon")]
    UseAbandon,
}

/// After the holder is published, classify exactly one read under that lock.
/// A read or decode failure has no route, including for a newer format.
pub(super) fn recovery_route<E>(
    held: &DataDir,
    action: Action,
    read: impl FnOnce(&DataDir) -> Result<Option<Marker>, E>,
) -> Result<Route<'_>, RecoveryRefusal<E>> {
    match (read(held).map_err(RecoveryRefusal::Marker)?, action) {
        (None, _) => Ok(Route::Nothing),
        (Some(Marker::Plain), action) => Ok(Route::Plain(held, action)),
        (Some(Marker::Discovery), Action::Abandon) => Err(RecoveryRefusal::UseContinue),
        (Some(Marker::Back), Action::Continue) => Err(RecoveryRefusal::UseAbandon),
        (Some(Marker::Forward | Marker::Discovery | Marker::Back), action) => {
            Ok(Route::Archive(held, action))
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum ConsentRefusal {
    #[error(transparent)]
    Check(#[from] io::Error),
    #[error("archive import was declined")]
    Declined,
    #[error("the archive import destination changed after confirmation")]
    Stale,
}

type PreviewSink<'a> = &'a mut dyn FnMut(RestorePreview<'_>) -> io::Result<()>;

/// Disclose the initial plan, ask at most once, then re-read the plan against
/// the same held destination. The façade supplies the complete plan and any
/// staging can start only after this comparison succeeds.
pub(super) fn confirm_destination<Plan: Eq>(
    held: &DataDir,
    yes: bool,
    show: &mut dyn FnMut(RestorePreview<'_>) -> io::Result<bool>,
    disclose: impl FnOnce(&DataDir, PreviewSink<'_>) -> io::Result<Plan>,
    recheck: impl FnOnce(&DataDir) -> io::Result<Plan>,
) -> Result<(), ConsentRefusal> {
    let disclosed = disclose(held, &mut |row| show(row).map(drop))?;
    show(RestorePreview::Shown)?;
    if !yes && !show(RestorePreview::Question)? {
        return Err(ConsentRefusal::Declined);
    }
    if recheck(held)? != disclosed {
        return Err(ConsentRefusal::Stale);
    }
    Ok(())
}

#[cfg(test)]
#[path = "archive_route_tests.rs"]
mod tests;

#[cfg(test)]
#[cfg(target_os = "linux")]
#[path = "archive_route_s8_tests.rs"]
mod s8_tests;
