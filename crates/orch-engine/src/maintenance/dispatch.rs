//! Startup dispatch policy (R44). The caller supplies the saved setting and
//! the facts of this startup after recovery and before dispatch begins.

use async_trait::async_trait;
use orch_core::store;

/// How the current data was acquired. A migration can accompany any origin.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataOrigin {
    Existing,
    Import,
    Restore,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DispatchReason {
    Override,
    Import,
    Restore,
    Migration,
    Saved,
    NoSavedState,
}

impl DispatchReason {
    /// The reason to report alongside the startup state.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Override => "override",
            Self::Import => "import",
            Self::Restore => "restore",
            Self::Migration => "migration",
            Self::Saved => "saved",
            Self::NoSavedState => "no saved state",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StartupDispatch {
    pub enabled: bool,
    pub reason: DispatchReason,
}

/// Where the effective dispatch setting is kept. Nothing implements it yet.
#[async_trait]
pub trait SavedDispatch: Send + Sync {
    /// `None` when no setting was ever saved.
    async fn load(&self) -> store::Result<Option<bool>>;

    /// Durably replace the saved setting.
    async fn save(&self, enabled: bool) -> store::Result<()>;
}

/// Decide this start's dispatch state and save it before the caller dispatches
/// anything, so that the next ordinary start resumes it. An error establishes
/// no state: the caller must not dispatch.
pub async fn start(
    saved: &dyn SavedDispatch,
    origin: DataOrigin,
    migrated: bool,
    override_enabled: Option<bool>,
) -> store::Result<StartupDispatch> {
    let startup = decide(saved.load().await?, origin, migrated, override_enabled);
    saved.save(startup.enabled).await?;
    Ok(startup)
}

/// An explicit startup flag wins. Import and restore take precedence over an
/// accompanying migration in the reported reason. An ordinary restart takes
/// the last saved setting, or starts off when there has never been one.
/// This saves nothing; [`start`] does.
pub fn decide(
    saved: Option<bool>,
    origin: DataOrigin,
    migrated: bool,
    override_enabled: Option<bool>,
) -> StartupDispatch {
    let (enabled, reason) = match (override_enabled, origin, migrated, saved) {
        (Some(enabled), _, _, _) => (enabled, DispatchReason::Override),
        (None, DataOrigin::Import, _, _) => (false, DispatchReason::Import),
        (None, DataOrigin::Restore, _, _) => (false, DispatchReason::Restore),
        (None, DataOrigin::Existing, true, _) => (false, DispatchReason::Migration),
        (None, DataOrigin::Existing, false, Some(enabled)) => (enabled, DispatchReason::Saved),
        (None, DataOrigin::Existing, false, None) => (false, DispatchReason::NoSavedState),
    };
    StartupDispatch { enabled, reason }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAVED_STATES: [Option<bool>; 3] = [None, Some(false), Some(true)];
    const ORIGINS: [DataOrigin; 3] = [
        DataOrigin::Existing,
        DataOrigin::Import,
        DataOrigin::Restore,
    ];

    #[test]
    fn ordinary_restart_resumes_both_saved_states() {
        for enabled in [false, true] {
            let resumed = decide(Some(enabled), DataOrigin::Existing, false, None);
            assert_eq!(resumed.enabled, enabled);
            assert_eq!(resumed.reason, DispatchReason::Saved);
            assert_eq!(resumed.reason.as_str(), "saved");
        }
    }

    #[test]
    fn no_saved_state_defaults_off_with_its_own_reason() {
        let startup = decide(None, DataOrigin::Existing, false, None);
        assert!(!startup.enabled);
        assert_eq!(startup.reason, DispatchReason::NoSavedState);
        assert_eq!(startup.reason.as_str(), "no saved state");
    }

    #[test]
    fn import_starts_off_even_if_it_also_applied_migrations() {
        for saved in SAVED_STATES {
            for migrated in [false, true] {
                let startup = decide(saved, DataOrigin::Import, migrated, None);
                assert!(!startup.enabled);
                assert_eq!(startup.reason, DispatchReason::Import);
                assert_eq!(startup.reason.as_str(), "import");
            }
        }
    }

    #[test]
    fn restore_starts_off_even_if_it_also_applied_migrations() {
        for saved in SAVED_STATES {
            for migrated in [false, true] {
                let startup = decide(saved, DataOrigin::Restore, migrated, None);
                assert!(!startup.enabled);
                assert_eq!(startup.reason, DispatchReason::Restore);
                assert_eq!(startup.reason.as_str(), "restore");
            }
        }
    }

    #[test]
    fn migrating_start_is_off_for_every_saved_state() {
        for saved in SAVED_STATES {
            let startup = decide(saved, DataOrigin::Existing, true, None);
            assert!(!startup.enabled);
            assert_eq!(startup.reason, DispatchReason::Migration);
            assert_eq!(startup.reason.as_str(), "migration");
        }
    }

    #[test]
    fn explicit_on_and_off_each_override_every_startup_case() {
        for saved in SAVED_STATES {
            for origin in ORIGINS {
                for migrated in [false, true] {
                    for enabled in [false, true] {
                        let startup = decide(saved, origin, migrated, Some(enabled));
                        assert_eq!(startup.enabled, enabled);
                        assert_eq!(startup.reason, DispatchReason::Override);
                        assert_eq!(startup.reason.as_str(), "override");
                    }
                }
            }
        }
    }

    #[test]
    fn next_ordinary_restart_uses_effective_state_saved_by_caller() {
        let saved = Some(true);
        let restored = decide(saved, DataOrigin::Restore, false, None);
        assert_eq!(
            decide(Some(restored.enabled), DataOrigin::Existing, false, None),
            StartupDispatch {
                enabled: false,
                reason: DispatchReason::Saved,
            }
        );
        let overridden = decide(saved, DataOrigin::Restore, false, Some(true));
        assert_eq!(
            decide(Some(overridden.enabled), DataOrigin::Existing, false, None),
            StartupDispatch {
                enabled: true,
                reason: DispatchReason::Saved,
            }
        );
    }

    use orch_core::store::StoreError;
    use std::sync::Mutex;

    /// One stored setting whose reads or writes can be refused.
    #[derive(Default)]
    struct Stored {
        value: Mutex<Option<bool>>,
        unreadable: bool,
        read_only: bool,
    }

    impl Stored {
        fn holding(value: bool) -> Self {
            Self {
                value: Mutex::new(Some(value)),
                ..Self::default()
            }
        }

        fn value(&self) -> Option<bool> {
            *self.value.lock().unwrap()
        }
    }

    #[async_trait]
    impl SavedDispatch for Stored {
        async fn load(&self) -> store::Result<Option<bool>> {
            if self.unreadable {
                return Err(StoreError::Unrepresentable);
            }
            Ok(self.value())
        }

        async fn save(&self, enabled: bool) -> store::Result<()> {
            if self.read_only {
                return Err(StoreError::CounterExhausted);
            }
            *self.value.lock().unwrap() = Some(enabled);
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_start_saves_its_effective_state_for_the_next_ordinary_start() {
        for (origin, migrated, override_enabled, saved, effective) in [
            (DataOrigin::Restore, false, None, true, false),
            (DataOrigin::Import, false, None, true, false),
            (DataOrigin::Existing, true, None, true, false),
            (DataOrigin::Existing, false, Some(true), false, true),
            (DataOrigin::Existing, false, Some(false), true, false),
        ] {
            let stored = Stored::holding(saved);
            let first = start(&stored, origin, migrated, override_enabled)
                .await
                .unwrap();
            let next = start(&stored, DataOrigin::Existing, false, None)
                .await
                .unwrap();
            assert_eq!(
                (first.enabled, stored.value(), next),
                (
                    effective,
                    Some(effective),
                    StartupDispatch {
                        enabled: effective,
                        reason: DispatchReason::Saved
                    }
                ),
                "{origin:?} migrated={migrated} override={override_enabled:?}"
            );
        }
    }

    #[tokio::test]
    async fn an_ordinary_start_resumes_what_was_stored() {
        let stored = Stored::holding(true);
        let startup = start(&stored, DataOrigin::Existing, false, None)
            .await
            .unwrap();
        assert_eq!(
            startup,
            StartupDispatch {
                enabled: true,
                reason: DispatchReason::Saved
            }
        );
    }

    #[tokio::test]
    async fn a_start_that_cannot_save_establishes_no_state() {
        let stored = Stored {
            read_only: true,
            ..Stored::holding(true)
        };
        let startup = start(&stored, DataOrigin::Restore, false, None).await;
        assert!(startup.is_err(), "{startup:?}");
    }

    #[tokio::test]
    async fn a_start_that_cannot_read_the_saved_state_saves_nothing() {
        let stored = Stored {
            unreadable: true,
            ..Stored::holding(true)
        };
        let startup = start(&stored, DataOrigin::Restore, false, None).await;
        assert!(startup.is_err(), "{startup:?}");
        assert_eq!(stored.value(), Some(true));
    }
}
