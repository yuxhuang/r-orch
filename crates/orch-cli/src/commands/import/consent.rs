use nix::sys::signal::{SigSet, SigmaskHow, Signal};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::fs::{File, OpenOptions};
use std::io::{self, Cursor, IsTerminal, Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::time::Duration;
use tokio::io::unix::AsyncFd;
use tokio::time::{Instant, timeout_at};

const PROMPT_LIMIT: Duration = Duration::from_secs(300);
const ANSWER: &[u8] = b"confirm import\n";

#[derive(Deserialize)]
struct Report<'a> {
    #[serde(borrow)]
    refusals: Refusals<'a>,
    #[serde(borrow)]
    confirmations: &'a RawValue,
}

#[derive(Deserialize)]
struct Refusals<'a> {
    #[serde(borrow)]
    listed: &'a RawValue,
    more: u64,
}

#[derive(Deserialize)]
struct Finding<'a> {
    #[serde(borrow)]
    run_id: &'a RawValue,
    #[serde(borrow)]
    task_id: &'a RawValue,
    pid: u32,
    #[serde(borrow)]
    found: &'a str,
}

pub(super) async fn ask(report: &str) -> bool {
    if !io::stdin().is_terminal() || !io::stderr().is_terminal() {
        return false;
    }
    let deadline = Instant::now() + PROMPT_LIMIT;
    matches!(
        timeout_at(deadline, display_and_read(report, deadline)).await,
        Ok(Ok(true))
    ) && Instant::now() < deadline
}

fn findings(report: &str) -> Option<&str> {
    let report: Report<'_> = serde_json::from_str(report).ok()?;
    if report.refusals.more != 0 || report.refusals.listed.get() != "[]" {
        return None;
    }
    let rows = report
        .confirmations
        .get()
        .strip_prefix('[')?
        .strip_suffix(']')?;
    (!rows.trim().is_empty()).then_some(rows)
}

async fn display_and_read(report: &str, deadline: Instant) -> io::Result<bool> {
    let Some(mut rows) = findings(report) else {
        return Ok(false);
    };
    let input = terminal("/proc/self/fd/0", false)?;
    let output = terminal("/proc/self/fd/2", true)?;
    write_all(
        &output,
        b"Import found named local runs that may still be working:\n",
        deadline,
    )
    .await?;
    // The facade already escaped and bounded each identifier. Borrow the encoded
    // rows and render one on the stack, even for a report with many findings.
    let mut line = [0; 8192];
    loop {
        let mut stream = serde_json::Deserializer::from_str(rows).into_iter::<Finding<'_>>();
        let finding = stream
            .next()
            .transpose()?
            .ok_or(io::ErrorKind::InvalidData)?;
        let mut rendered = Cursor::new(line.as_mut_slice());
        writeln!(
            rendered,
            "  run {}, task {}, PID {}: {}",
            finding.run_id.get(),
            finding.task_id.get(),
            finding.pid,
            finding.found,
        )?;
        let len = rendered.position() as usize;
        write_all(&output, &line[..len], deadline).await?;
        let remaining = rows[stream.byte_offset()..].trim_start();
        if remaining.is_empty() {
            break;
        }
        rows = remaining
            .strip_prefix(',')
            .ok_or(io::ErrorKind::InvalidData)?;
    }
    write_all(
        &output,
        b"This closes runs in the database only. A process that is still working can cause work to run twice.\n\
          The answer counts as --yes for every run named with --assume-stopped, even if its PID or finding changes or it starts a new process.\n\
          If the source uses automatic approval, this also enables preapproval: implicit trust of agents.\n\
          Type exactly 'confirm import' and press Enter to continue:\n",
        deadline,
    )
    .await?;
    read_answer(&input).await
}

fn terminal(path: &str, writing: bool) -> io::Result<AsyncFd<File>> {
    // Reopen to get independent file status flags. A duplicate would change
    // O_NONBLOCK on the invoking terminal's original open file description.
    let file = OpenOptions::new()
        .read(!writing)
        .write(writing)
        .custom_flags(nix::libc::O_NONBLOCK | nix::libc::O_NOCTTY)
        .open(path)?;
    if !file.is_terminal() {
        return Err(io::ErrorKind::NotConnected.into());
    }
    register_file(file)
}

#[allow(
    deprecated,
    reason = "The owned File keeps a stable descriptor and this module only borrows it immutably. Tokio's replacement requires unsafe."
)]
fn register_file(file: File) -> io::Result<AsyncFd<File>> {
    AsyncFd::new(file)
}

fn terminal_io<T>(operation: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
    // Mask job-control signals for the nonblocking syscall only. A background
    // read fails on Linux instead of stopping the process and its deadline.
    let mut signals = SigSet::empty();
    signals.add(Signal::SIGTTIN);
    signals.add(Signal::SIGTTOU);
    let previous = signals.thread_swap_mask(SigmaskHow::SIG_BLOCK)?;
    let result = operation();
    previous.thread_set_mask()?;
    result
}

async fn write_all(output: &AsyncFd<File>, mut bytes: &[u8], deadline: Instant) -> io::Result<()> {
    // File writes are unbuffered. No flush or trailing refusal write can wait
    // beyond this deadline or hold a terminal descriptor after cancellation.
    while !bytes.is_empty() {
        if Instant::now() >= deadline {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let written = output
            .async_io(tokio::io::Interest::WRITABLE, |mut file| {
                terminal_io(|| file.write(bytes))
            })
            .await?;
        if written == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        bytes = &bytes[written..];
    }
    Ok(())
}

async fn read_answer(input: &AsyncFd<File>) -> io::Result<bool> {
    let mut byte = [0];
    let mut expected = ANSWER.iter().copied();
    let mut matches = true;
    loop {
        let n = input
            .async_io(tokio::io::Interest::READABLE, |mut file| {
                terminal_io(|| file.read(&mut byte))
            })
            .await?;
        if n == 0 {
            return Ok(false);
        }
        // Consume the rest of a wrong line so a shell does not inherit it.
        // Keep no input buffer and stop at the first newline.
        matches &= expected.next() == Some(byte[0]);
        if byte[0] == b'\n' {
            return Ok(matches);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;

    #[test]
    fn only_a_nonempty_confirmation_list_without_hard_refusals_qualifies() {
        let row =
            r#"{"run_id":"run_one","task_id":"tsk_one","pid":5,"found":"the process was found"}"#;
        let report = |listed, more, rows| {
            format!(r#"{{"refusals":{{"listed":{listed},"more":{more}}},"confirmations":{rows}}}"#)
        };
        let rows = format!("[{row}]");
        let eligible = report("[]", 0, rows.as_str());
        assert_eq!(findings(&eligible), Some(row));
        for rejected in [
            report("[{}]", 0, rows.as_str()),
            report("[]", 1, rows.as_str()),
            report("[]", 0, "[]"),
            report("[]", 0, "null"),
            "null".to_owned(),
        ] {
            assert!(findings(&rejected).is_none(), "{rejected}");
        }
    }

    #[tokio::test]
    async fn reads_only_the_exact_newline_terminated_phrase() {
        for (line, accepted) in [
            (ANSWER, true),
            (b"confirm import".as_slice(), false),
            (b" confirm import\n", false),
            (b"confirm import \n", false),
            (b"confirm 4100\n", false),
            (b"\xff\n", false),
        ] {
            let (input, mut peer) = UnixStream::pair().unwrap();
            input.set_nonblocking(true).unwrap();
            peer.write_all(line).unwrap();
            drop(peer);
            let input = register_file(File::from(OwnedFd::from(input))).unwrap();
            assert_eq!(read_answer(&input).await.unwrap(), accepted);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn deadline_includes_blocked_prompt_output_and_unavailable_input() {
        let (mut terminal, _peer) = UnixStream::pair().unwrap();
        terminal.set_nonblocking(true).unwrap();
        let chunk = [b'x'; 8192];
        loop {
            match terminal.write(&chunk) {
                Ok(n) => assert!(n > 0),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("{e}"),
            }
        }
        let terminal = register_file(File::from(OwnedFd::from(terminal))).unwrap();
        let deadline = Instant::now() + PROMPT_LIMIT;
        let result = timeout_at(deadline, write_all(&terminal, &chunk, deadline)).await;
        assert!(result.is_err() || result.unwrap().unwrap_err().kind() == io::ErrorKind::TimedOut);
        assert!(Instant::now() >= deadline);

        let deadline = Instant::now() + PROMPT_LIMIT;
        assert!(timeout_at(deadline, read_answer(&terminal)).await.is_err());
        assert!(Instant::now() >= deadline);
    }
}
