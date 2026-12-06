//! Runtime policy for the offline importer.
use crate::tree::Command;

// A request, not an RSS ceiling: native rounding, guards, TLS and allocator
// overhead still need separate accounting in the whole-process budget.
const IMPORT_THREAD_STACK_BYTES: usize = 8 * 1024 * 1024;

pub(super) fn build(command: Option<&Command>) -> std::io::Result<tokio::runtime::Runtime> {
    if matches!(command, Some(Command::Import(_))) {
        // Import awaits blocking operations in sequence. Its storage workers own
        // separate threads, so receipt waits do not need a second blocking slot.
        // Keep the multithread scheduler: the owned import task runs off main.
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .thread_stack_size(IMPORT_THREAD_STACK_BYTES)
            .thread_name("orch-import")
            .enable_all()
            .build()
    } else {
        tokio::runtime::Runtime::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tree::Cli;
    use clap::Parser;
    use std::sync::mpsc;
    use std::time::Duration;

    fn import_runtime() -> tokio::runtime::Runtime {
        let cli = Cli::try_parse_from(["orch", "import", "--dry-run"]).unwrap();
        build(cli.command.as_ref()).unwrap()
    }

    #[test]
    fn import_runtime_has_one_async_worker() {
        let runtime = import_runtime();
        assert_eq!(runtime.metrics().num_workers(), 1);
    }

    #[test]
    fn import_runtime_serializes_blocking_work_without_stalling_async_work() {
        let runtime = import_runtime();
        runtime.block_on(async {
            let (started, ready) = mpsc::channel();
            let (release, wait) = mpsc::channel();
            let first = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                wait.recv().unwrap();
            });
            ready.recv_timeout(Duration::from_secs(5)).unwrap();
            let (second_started, second_ready) = mpsc::channel();
            let second = tokio::task::spawn_blocking(move || second_started.send(()).unwrap());
            let early = second_ready.recv_timeout(Duration::from_millis(100));
            let heartbeat = tokio::time::timeout(
                Duration::from_secs(5),
                tokio::spawn(async { tokio::time::sleep(Duration::from_millis(1)).await }),
            )
            .await;
            // Always release before asserting, including when the policy regresses.
            release.send(()).unwrap();
            first.await.unwrap();
            second.await.unwrap();
            assert!(matches!(early, Err(mpsc::RecvTimeoutError::Timeout)));
            assert!(matches!(heartbeat, Ok(Ok(()))));
        });
    }

    #[cfg(target_os = "linux")]
    fn stack_mapping_bytes() -> usize {
        let marker = 0_u8;
        let address = &marker as *const u8 as usize;
        let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
        maps.lines()
            .find_map(|line| {
                let range = line.split_whitespace().next()?;
                let (start, end) = range.split_once('-')?;
                let start = usize::from_str_radix(start, 16).ok()?;
                let end = usize::from_str_radix(end, 16).ok()?;
                (start <= address && address < end).then_some(end - start)
            })
            .unwrap()
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn import_runtime_requests_eight_mib_for_both_worker_kinds() {
        let runtime = import_runtime();
        let sizes = runtime.block_on(async {
            let async_stack = tokio::spawn(async { stack_mapping_bytes() }).await.unwrap();
            let blocking_stack = tokio::task::spawn_blocking(stack_mapping_bytes)
                .await
                .unwrap();
            [async_stack, blocking_stack]
        });
        eprintln!("runtime stack mapping bytes (virtual, not RSS): {sizes:?}");
        for size in sizes {
            assert!(
                (8 * 1024 * 1024..10 * 1024 * 1024).contains(&size),
                "mapping: {size}"
            );
        }
    }
}
