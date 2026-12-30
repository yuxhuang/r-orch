//! Host-file settings mutations for the inactive joined front.

use std::future::Future;
use std::path::{Path, PathBuf};

use orch_core::storage::GlobalConfigStore;
use orch_domain::GlobalConfig;
#[cfg(test)]
use orch_infra::storage::fs_utils;
use orch_infra::storage::global_config::FileGlobalConfigStore;
use orch_proto::bounded::Id;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::args::{ConfigGlobalSetArgs, UiPreferencesPatchArgs};
#[cfg(test)]
use orch_proto::ops::results::ConfigValue;

use crate::coordinator::OpResult;
use crate::ops::authored::PreferencesEdit;
#[cfg(test)]
use crate::ops::authored::global_value_reply;
use crate::ops::service_error;

/// Validated host-file write holding the sidecar lock and in-memory merged
/// preferences, ready to be handed off to an owned publication task.
pub(in crate::ops::authorization) struct LockedHostWrite {
    path: PathBuf,
    config: GlobalConfig,
    lock: std::fs::File,
}

impl LockedHostWrite {
    /// Hand off the locked atomic replacement to an owned task that retains
    /// the sidecar lock through settlement even if the caller is dropped.
    pub(in crate::ops::authorization) async fn publish(self) -> OpResult<GlobalConfig> {
        run_owned_task(async move {
            let Self { path, config, lock } = self;
            let _lock = lock;
            let store = FileGlobalConfigStore::at(path);
            store.write(&config).await.map_err(service_error)?;
            Ok(config)
        })
        .await
    }
}

/// Retain a started host-settings write in an owned task through settlement so
/// dropping the caller does not abort an atomic replacement mid-flight. A lost
/// task reports `Execution::Unknown`, never `NotExecuted`.
pub(in crate::ops::authorization) async fn run_owned_task<T, F>(work: F) -> Result<T, ErrorBody>
where
    T: Send + 'static,
    F: Future<Output = Result<T, ErrorBody>> + Send + 'static,
{
    tokio::spawn(work).await.unwrap_or_else(|_| {
        Err(ErrorBody::new(
            ErrorCode::General,
            "host settings write task failed",
            Execution::Unknown,
        ))
    })
}

/// Prepare and validate a `config.global.set` edit without creating directories
/// or acquiring the sidecar lock.
pub(in crate::ops::authorization) async fn prepare_global_set(
    store: &FileGlobalConfigStore,
    args: ConfigGlobalSetArgs,
) -> OpResult<(Id, PreferencesEdit)> {
    prepare(store, PreferencesEdit::global_set(args)).await
}

/// Prepare and validate a `ui.preferences.patch` edit without creating
/// directories or acquiring the sidecar lock.
pub(in crate::ops::authorization) async fn prepare_preferences_patch(
    store: &FileGlobalConfigStore,
    args: UiPreferencesPatchArgs,
) -> OpResult<PreferencesEdit> {
    prepare(store, PreferencesEdit::patch(args)).await
}

/// Resolve the host config path once and ensure its parent directory exists
/// before awaiting the stable sidecar lock.
pub(in crate::ops::authorization) async fn prepare_lock_path(
    store: &FileGlobalConfigStore,
) -> OpResult<(PathBuf, PathBuf)> {
    // Resolve once so the read, write, and stable sidecar refer to the same
    // file even when the caller supplies a store that resolves an override.
    let path = store.path();
    let parent = path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    tokio::fs::create_dir_all(parent).await.map_err(|error| {
        before_write(orch_core::Error::io(
            "create config directory",
            parent,
            error,
        ))
    })?;
    let lock = lock_path(&path);
    Ok((path, lock))
}

/// Read the current file under the held sidecar lock and compute the merged
/// config in memory without modifying disk yet.
pub(in crate::ops::authorization) async fn stage_under_lock(
    path: PathBuf,
    lock: std::fs::File,
    edit: PreferencesEdit,
    #[cfg(test)] prepare_barrier: Option<std::sync::Arc<super::super::joined_router::TestBarrier>>,
) -> OpResult<LockedHostWrite> {
    let store = FileGlobalConfigStore::at(path.clone());
    let mut config = store.read().await.map_err(before_write)?;
    #[cfg(test)]
    if let Some(barrier) = prepare_barrier {
        barrier.arrive_and_wait().await;
    }
    edit.apply(&mut config);
    Ok(LockedHostWrite { path, config, lock })
}

/// Call after host admission. The global file is shared across projects.
#[cfg(test)]
async fn config_global_set(
    store: &FileGlobalConfigStore,
    args: ConfigGlobalSetArgs,
) -> OpResult<ConfigValue> {
    let (key, edit) = prepare_global_set(store, args).await?;
    let config = write(store, edit).await?;
    Ok(global_value_reply(&config, key))
}

/// Call after host admission, with the same store used for global reads.
#[cfg(test)]
async fn ui_preferences_patch(
    store: &FileGlobalConfigStore,
    args: UiPreferencesPatchArgs,
) -> OpResult<GlobalConfig> {
    let edit = prepare_preferences_patch(store, args).await?;
    write(store, edit).await
}

async fn prepare<T>(store: &FileGlobalConfigStore, edit: OpResult<T>) -> OpResult<T> {
    if edit.is_err() {
        // The legacy handlers report a config read error ahead of an invalid
        // edit. Preserve that order without creating a directory or lock.
        store.read().await.map_err(before_write)?;
    }
    edit
}

#[cfg(test)]
async fn write(store: &FileGlobalConfigStore, edit: PreferencesEdit) -> OpResult<GlobalConfig> {
    let (path, sidecar) = prepare_lock_path(store).await?;
    let lock = orch_infra::storage::fs_utils::mutation_lock(&sidecar)
        .await
        .map_err(before_write)?;
    stage_under_lock(path, lock, edit, None)
        .await?
        .publish()
        .await
}

fn lock_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(".lock");
    name.into()
}

fn before_write(error: orch_core::Error) -> ErrorBody {
    let mut error = service_error(error);
    error.execution = Execution::NotExecuted;
    error
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_proto::error::ErrorCode;
    use serde_json::{Value, json};

    fn args<T: serde::de::DeserializeOwned>(value: Value) -> T {
        serde_json::from_value(value).expect("valid typed request")
    }

    #[tokio::test]
    async fn host_settings_preserve_global_set_and_patch_answers() {
        let temp = tempfile::tempdir().expect("temporary host");
        let store = FileGlobalConfigStore::at(temp.path().join("config/global.yml"));

        let reply = config_global_set(&store, args(json!({"key":"palette","value":"OCEAN"})))
            .await
            .expect("set palette");
        assert_eq!(reply.key, "palette");
        assert_eq!(reply.value, Some(json!("ocean")));

        let reply = config_global_set(
            &store,
            args(json!({"key":"activity_filter","value":"errors"})),
        )
        .await
        .expect("set activity filter");
        assert_eq!(reply.key, "activity_filter");
        assert_eq!(reply.value, Some(json!("errors")));

        ui_preferences_patch(&store, args(json!({"notifications":{"toast":false}})))
            .await
            .expect("patch toast");
        let config = ui_preferences_patch(&store, args(json!({"notifications":{"bell":true}})))
            .await
            .expect("patch bell");
        assert_eq!(
            serde_json::to_value(&config).expect("encode preferences"),
            json!({"tui":{"palette":"ocean","activity_filter":"errors",
                          "notifications":{"toast":false,"bell":true}}}),
        );
        assert_eq!(store.read().await.expect("read saved preferences"), config);
        assert_eq!(
            ui_preferences_patch(&store, args(json!({})))
                .await
                .expect("empty patch"),
            config,
        );
    }

    #[tokio::test]
    async fn host_settings_validate_before_touching_the_file() {
        let temp = tempfile::tempdir().expect("temporary host");
        let path = temp.path().join("absent/global.yml");
        let store = FileGlobalConfigStore::at(&path);

        for (key, value, message) in [
            ("other", "ocean", "unknown global config key"),
            ("palette", "bogus", "palette: unknown palette"),
            (
                "activity_filter",
                "ERRORS",
                "activity_filter: unknown preset",
            ),
        ] {
            let error = config_global_set(&store, args(json!({"key":key,"value":value})))
                .await
                .expect_err("refuse invalid config");
            assert_eq!(error.code, ErrorCode::InvalidArguments);
            assert_eq!(error.execution, Execution::NotExecuted);
            assert_eq!(error.message.as_str(), message);
        }
        let error = ui_preferences_patch(
            &store,
            args(
                json!({"palette":"ocean","activity_filter":"bogus","notifications":{"bell":true}}),
            ),
        )
        .await
        .expect_err("refuse entire invalid patch");
        assert_eq!(error.code, ErrorCode::InvalidArguments);
        assert_eq!(error.execution, Execution::NotExecuted);
        assert_eq!(error.message.as_str(), "activity_filter: unknown preset");
        assert!(!temp.path().join("absent").exists());
    }

    #[tokio::test]
    async fn host_settings_contend_on_the_sidecar_and_read_after_locking() {
        use std::time::Duration;

        let temp = tempfile::tempdir().expect("temporary host");
        let path = temp.path().join("global.yml");
        let first = FileGlobalConfigStore::at(&path);
        first
            .write(&GlobalConfig::default())
            .await
            .expect("seed preferences");
        let lock = fs_utils::mutation_lock(&lock_path(&path))
            .await
            .expect("hold writer lock");

        let second = FileGlobalConfigStore::at(&path);
        let patch = ui_preferences_patch(&second, args(json!({"notifications":{"bell":true}})));
        tokio::pin!(patch);
        assert!(
            tokio::time::timeout(Duration::from_millis(75), &mut patch)
                .await
                .is_err(),
            "second writer must wait for the sidecar lock"
        );
        let mut config = first.read().await.expect("read under first lock");
        assert!(!config.tui.notifications.bell);
        PreferencesEdit::patch(args(json!({"notifications":{"toast":false}})))
            .expect("prepare first edit")
            .apply(&mut config);
        first.write(&config).await.expect("commit first edit");
        drop(lock);

        let config = patch.await.expect("second edit");
        assert!(!config.tui.notifications.toast);
        assert!(config.tui.notifications.bell);
        assert_eq!(first.read().await.expect("read both changes"), config);
    }

    #[tokio::test]
    async fn host_settings_read_error_precedes_invalid_edit() {
        let temp = tempfile::tempdir().expect("temporary host");
        let path = temp.path().join("global.yml");
        let original = b"? [sequence]\n: value\n";
        std::fs::write(&path, original).expect("seed YAML with non-JSON key");
        let store = FileGlobalConfigStore::at(&path);

        let error = config_global_set(&store, args(json!({"key":"unknown","value":"ocean"})))
            .await
            .expect_err("read fails before validation");
        assert_eq!(error.code, ErrorCode::General);
        assert_eq!(error.execution, Execution::NotExecuted);
        assert!(error.message.as_str().contains("convert"));
        assert!(!lock_path(&path).exists());
        assert_eq!(std::fs::read(path).expect("read original YAML"), original);
    }

    #[tokio::test]
    async fn host_settings_lock_failure_leaves_config_untouched() {
        let temp = tempfile::tempdir().expect("temporary host");
        let path = temp.path().join("global.yml");
        let original = b"tui: { palette: amber }\n";
        std::fs::write(&path, original).expect("seed preferences");
        std::fs::create_dir(lock_path(&path)).expect("occupy lock path");
        let store = FileGlobalConfigStore::at(&path);

        let error = config_global_set(&store, args(json!({"key":"palette","value":"ocean"})))
            .await
            .expect_err("invalid lock path refuses before execution");
        assert_eq!(error.code, ErrorCode::General);
        assert_eq!(error.execution, Execution::NotExecuted);
        assert_eq!(
            std::fs::read(path).expect("read original preferences"),
            original
        );
    }

    #[tokio::test]
    async fn host_settings_write_failure_keeps_the_existing_destination() {
        let temp = tempfile::tempdir().expect("temporary host");
        let path = temp.path().join("global.yml");
        let marker = path.join("marker");
        std::fs::create_dir(&path).expect("occupy target with a directory");
        std::fs::write(&marker, b"original bytes").expect("write marker");
        let store = FileGlobalConfigStore::at(&path);

        let error = ui_preferences_patch(&store, args(json!({"palette":"ocean"})))
            .await
            .expect_err("atomic rename fails on a directory");
        assert_eq!(error.code, ErrorCode::General);
        assert_eq!(error.execution, Execution::Unknown);
        assert!(error.message.as_str().contains("rename into"));
        assert_eq!(
            std::fs::read(marker).expect("read marker"),
            b"original bytes"
        );
        let mut names = std::fs::read_dir(temp.path())
            .expect("read host directory")
            .map(|entry| entry.expect("host entry").file_name())
            .collect::<Vec<_>>();
        names.sort();
        assert_eq!(names, ["global.yml", "global.yml.lock"]);
    }
}
