//! Inactive source selection for the stopped archive import caller.

use super::ImportCmd;
use std::path::{Path, PathBuf};

#[derive(Debug, PartialEq, Eq)]
pub(super) enum ImportSource {
    Legacy { path: PathBuf, resume: bool },
    Archive { path: PathBuf },
}

/// Select a route before either offline worker acquires its destination.
/// The archive reader still owns the confined open, descriptor and validation.
pub(super) async fn select(args: &ImportCmd, cwd: &Path) -> Result<ImportSource, String> {
    let legacy = |path| ImportSource::Legacy {
        path,
        resume: args.resume,
    };
    let Some(from) = args.from.as_deref() else {
        return Ok(legacy(cwd.to_owned()));
    };
    if from.as_os_str().is_empty() {
        return Err("import source path is empty".into());
    }
    let path = cwd.join(from);
    let kind = tokio::fs::symlink_metadata(&path)
        .await
        .map_err(|error| format!("cannot inspect import source: {error}"))?
        .file_type();
    if kind.is_file() {
        // The archive route honours none of these; to run on as if it did
        // would write what the owner did not ask for.
        let unsupported = [
            (args.resume, "--resume"),
            (args.dry_run, "--dry-run"),
            (!args.memory_limit_bytes.is_empty(), "--memory-limit-bytes"),
        ];
        return match unsupported.into_iter().find(|(given, _)| *given) {
            Some((_, option)) => Err(format!("archive import does not support {option}")),
            None => Ok(ImportSource::Archive { path }),
        };
    }
    // Directory aliases already work for legacy imports. Keep their spelling
    // for the legacy consent binding, and never select an archive through a link.
    if kind.is_dir()
        || (kind.is_symlink() && tokio::fs::metadata(&path).await.is_ok_and(|m| m.is_dir()))
    {
        return Ok(legacy(path));
    }
    Err("import source must be a directory or a regular archive file".into())
}
