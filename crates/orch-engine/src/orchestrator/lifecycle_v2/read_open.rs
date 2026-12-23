//! #935: a snapshot open that the port refuses as `overloaded` goes again once a
//! second, within one 60 s window. Only the open is repeated: it did nothing, so
//! no callback, merge, launch or send happens twice.
use crate::container::restart_authority::Authority;
use orch_core::store::{Caller, ReadSnapshot, Storage, StoreError};
use std::time::Duration;
use tokio::{sync::watch, time::Instant};
use tokio_util::sync::CancellationToken;

const PAUSE: Duration = Duration::from_secs(1);
pub(crate) const WINDOW: Duration =
    Duration::from_millis(orch_core::store::leases::LEASE_MS as u64 / 2);

#[cfg(test)]
tokio::task_local! {
    /// The place that is opening, for a test that refuses one place's open.
    pub(crate) static SITE: &'static str;
}

/// One operation's retry window, shared by every open that operation makes. It
/// runs from the first refused open's first attempt and covers the later
/// attempts and the pauses between them.
#[derive(Default)]
pub(crate) struct Window {
    deadline: Option<Instant>,
    /// Completions waiting for a gate the operation holds. Their wait for it
    /// is capped, so the first of them ends this one.
    waiting: Option<watch::Receiver<usize>>,
}

impl Window {
    /// A window for an operation that holds the gate completions wait for.
    pub(crate) fn yielding(waiting: watch::Receiver<usize>) -> Self {
        Self {
            deadline: None,
            waiting: Some(waiting),
        }
    }
}

/// Resolves once a completion waits for the gate.
async fn contended(waiting: &mut Option<watch::Receiver<usize>>) {
    if let Some(waiting) = waiting
        && waiting.wait_for(|count| *count > 0).await.is_ok()
    {
        return;
    }
    std::future::pending().await
}

/// Why no snapshot was opened. A wait that was ended still carries the refusal
/// it was waiting out.
#[derive(Debug)]
pub(crate) enum OpenError {
    Cancelled(StoreError),
    Stopped(StoreError),
    Failed(StoreError),
}

impl From<OpenError> for StoreError {
    fn from(error: OpenError) -> Self {
        match error {
            OpenError::Cancelled(error) | OpenError::Stopped(error) | OpenError::Failed(error) => {
                error
            }
        }
    }
}

pub(crate) struct Opened {
    pub(crate) view: Box<dyn ReadSnapshot>,
    /// Set when an open was refused first: time has passed, so what held
    /// before the first attempt may not hold in this view. It is also the
    /// instant by which the view must have been accepted.
    pub(crate) until: Option<Instant>,
}

/// Open one snapshot. The first attempt is made whatever `cancellation` says;
/// only a refusal is waited out, and cancellation, the stop of `authority` or
/// a waiting completion ends that wait at once. A snapshot that a wait
/// produced is handed out only if none of those, nor the window, ended it
/// meanwhile.
pub(crate) async fn open(
    storage: &dyn Storage,
    caller: &Caller,
    site: &'static str,
    window: &mut Window,
    cancellation: &CancellationToken,
    authority: Option<&Authority>,
) -> Result<Opened, OpenError> {
    let attempt = || {
        let open = storage.read(caller.clone());
        #[cfg(test)]
        let open = SITE.scope(site, open);
        open
    };
    let began = Instant::now();
    let mut refusal = match attempt().await {
        Err(error) if refused(&error) => error,
        answer => {
            return answer
                .map(|view| Opened { view, until: None })
                .map_err(OpenError::Failed);
        }
    };
    let deadline = *window.deadline.get_or_insert(began + WINDOW);
    let stopped = async {
        match authority {
            Some(authority) => authority.wait_stopped().await,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(stopped);
    loop {
        let next = Instant::now() + PAUSE;
        if next >= deadline {
            return Err(OpenError::Failed(refusal));
        }
        tracing::debug!(site, "snapshot open refused; opening again");
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(OpenError::Cancelled(refusal)),
            _ = &mut stopped => return Err(OpenError::Stopped(refusal)),
            _ = contended(&mut window.waiting) => return Err(OpenError::Failed(refusal)),
            _ = tokio::time::sleep_until(next) => {}
        }
        // A suspend or clock fault during the pause latches only when sampled.
        if authority.is_some_and(|authority| authority.sample().is_err()) {
            return Err(OpenError::Stopped(refusal));
        }
        // Dropping an open withdraws it, so an ended attempt leaves nothing.
        let answer = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(OpenError::Cancelled(refusal)),
            _ = &mut stopped => return Err(OpenError::Stopped(refusal)),
            answer = tokio::time::timeout_at(deadline, attempt()) => answer,
        };
        match answer {
            Err(_) => return Err(OpenError::Failed(refusal)),
            Ok(Err(error)) if refused(&error) => refusal = error,
            Ok(Err(error)) => return Err(OpenError::Failed(error)),
            // The open can answer in the same instant as, or just before, what
            // ends the wait: ask again before the view is used.
            Ok(Ok(view)) => {
                if cancellation.is_cancelled() {
                    return Err(OpenError::Cancelled(refusal));
                }
                if authority.is_some_and(|authority| authority.sample().is_err()) {
                    return Err(OpenError::Stopped(refusal));
                }
                if Instant::now() >= deadline {
                    return Err(OpenError::Failed(refusal));
                }
                return Ok(Opened {
                    view,
                    until: Some(deadline),
                });
            }
        }
    }
}

fn refused(error: &StoreError) -> bool {
    matches!(error, StoreError::Backend(cause) if cause.to_string() == "overloaded")
}
