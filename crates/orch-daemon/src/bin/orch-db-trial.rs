//! The status-only trial server. It parses its arguments and runs
//! `orch_daemon::serve_status_only` in the foreground until Ctrl-C.

use std::ffi::OsString;
use std::path::PathBuf;
use std::process::ExitCode;

use orch_daemon::StatusOnlyOptions;

const USAGE: &str = "usage: orch-db-trial --project <dir> --data-dir <copy> --socket <path> \
                     [--sync normal|full]";

fn main() -> ExitCode {
    // As `orch import` chooses it, so that the import's record can be read.
    let data_home = std::env::var_os("ORCH_DATA_HOME")
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".orchestry/daemons"))
        });
    let Some(options) = parse(std::env::args_os().skip(1), data_home) else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        eprintln!("orch-db-trial: cannot start the async runtime");
        return ExitCode::from(1);
    };
    match runtime.block_on(orch_daemon::serve_status_only(options, |line| {
        eprintln!("orch-db-trial: {line}");
    })) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("orch-db-trial: {error}");
            ExitCode::from(error.exit_code())
        }
    }
}

/// Every option takes one value and is given once; three are required.
fn parse(
    mut args: impl Iterator<Item = OsString>,
    data_home: Option<PathBuf>,
) -> Option<StatusOnlyOptions> {
    let (mut project, mut data_dir, mut socket, mut full_sync) = (None, None, None, None);
    while let Some(flag) = args.next() {
        let value = args.next()?;
        let repeated = match flag.to_str()? {
            "--project" => project.replace(PathBuf::from(value)).is_some(),
            "--data-dir" => data_dir.replace(PathBuf::from(value)).is_some(),
            "--socket" => socket.replace(PathBuf::from(value)).is_some(),
            "--sync" => full_sync
                .replace(match value.to_str()? {
                    "normal" => false,
                    "full" => true,
                    _ => return None,
                })
                .is_some(),
            _ => return None,
        };
        if repeated {
            return None;
        }
    }
    Some(StatusOnlyOptions {
        project: project?,
        data_dir: data_dir?,
        socket: socket?,
        data_home,
        full_sync: full_sync.unwrap_or(false),
    })
}
