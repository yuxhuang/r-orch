//! Private Linux trusted setup, before any normal CLI initialization.
//!
//! Compatibility exemption (AGENTS.md §4): the frozen held-launch v1 exchange
//! requires this small std-only codec; no public protocol or general parser.
use std::ffi::OsString;
use std::fs::File;
use std::io::{Read, Write};
use std::os::fd::AsFd;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio, exit};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const MAX_PAYLOAD: usize = 2_162_688;
const MAX_STRINGS: usize = 2_097_152;
const MAX_STRING: usize = 131_071;
const MAX_COUNT: usize = 4096;
const HELLO_DEADLINE: Duration = Duration::from_secs(1);
const DEADLINE: Duration = Duration::from_secs(10);

type Result<T> = std::result::Result<T, Refusal>;

#[derive(Clone, Copy)]
struct Refusal {
    code: i32,
    reason: Option<u16>,
}
const BAD_FRAME: Refusal = Refusal {
    code: 20,
    reason: Some(1),
};
const OVER_LIMIT: Refusal = Refusal {
    code: 21,
    reason: Some(2),
};
const CHANNEL: Refusal = Refusal {
    code: 22,
    reason: None,
};
const PARENT: Refusal = Refusal {
    code: 23,
    reason: None,
};
const TOKEN: Refusal = Refusal {
    code: 24,
    reason: Some(3),
};
const BAD_LAUNCH: Refusal = Refusal {
    code: 25,
    reason: Some(4),
};
const DESCRIPTORS: Refusal = Refusal {
    code: 26,
    reason: None,
};
const BAD_RELEASE: Refusal = Refusal {
    code: 27,
    reason: Some(5),
};

struct Watch {
    authorized: AtomicBool,
    deadline: Mutex<Option<Instant>>,
    parent: u32,
}
impl Watch {
    fn set_deadline(&self, value: Option<Instant>) {
        match self.deadline.lock() {
            Ok(mut deadline) => *deadline = value,
            Err(_) => exit(CHANNEL.code),
        }
    }
    fn expired(&self) -> bool {
        match self.deadline.lock() {
            Ok(deadline) => deadline.is_some_and(|end| Instant::now() >= end),
            Err(_) => true,
        }
    }
    fn check_deadline(&self) -> Result<()> {
        if self.expired() { Err(CHANNEL) } else { Ok(()) }
    }
    fn start_frame(&self) {
        match self.deadline.lock() {
            Ok(mut deadline) => {
                let end = Instant::now() + DEADLINE;
                // Progress never extends a state deadline. HELD alone has none.
                *deadline = Some(deadline.map_or(end, |old| old.min(end)));
            }
            Err(_) => exit(CHANNEL.code),
        }
    }
    fn parent_matches(&self) -> bool {
        nix::unistd::getppid().as_raw() as u32 == self.parent
    }
}

pub(super) fn run() -> ! {
    if discard_inherited_descriptors().is_err() {
        exit(DESCRIPTORS.code);
    }
    let hello_deadline = Instant::now() + HELLO_DEADLINE;
    std::panic::set_hook(Box::new(|_| exit(CHANNEL.code)));
    let watch = Arc::new(Watch {
        parent: nix::unistd::getppid().as_raw() as u32,
        authorized: AtomicBool::new(false),
        deadline: Mutex::new(Some(hello_deadline)),
    });
    let monitor = Arc::clone(&watch);
    if std::thread::Builder::new()
        .name("held-parent".into())
        .spawn(move || {
            loop {
                if monitor.authorized.load(Ordering::SeqCst) {
                    return;
                }
                if monitor.expired() {
                    exit(CHANNEL.code);
                }
                if !monitor.parent_matches() {
                    exit(PARENT.code);
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        })
        .is_err()
    {
        exit(CHANNEL.code);
    }

    let Ok(mut input) = std::io::stdin()
        .as_fd()
        .try_clone_to_owned()
        .map(File::from)
    else {
        exit(if watch.expired() {
            CHANNEL.code
        } else {
            DESCRIPTORS.code
        });
    };
    let Ok(mut output) = std::io::stderr()
        .as_fd()
        .try_clone_to_owned()
        .map(File::from)
    else {
        exit(if watch.expired() {
            CHANNEL.code
        } else {
            DESCRIPTORS.code
        });
    };
    let result =
        check_descriptors(&input, &output).and_then(|()| exchange(&mut input, &mut output, &watch));
    match result {
        Ok(launch) => {
            // These duplicates are CLOEXEC, but dispose of them even if exec fails.
            drop(input);
            drop(output);
            let mut command = Command::new(&launch.program);
            command.args(launch.args).env_clear().envs(launch.env);
            if !launch.pipe {
                command.stdin(Stdio::null());
            }
            let error = command.exec();
            // A failed exec resets SIGPIPE to default. Block it only now, so
            // successful agent exec retains its ordinary signal state, and a
            // closed diagnostic reader cannot replace the required exit code.
            let mut signals = nix::sys::signal::SigSet::empty();
            signals.add(nix::sys::signal::Signal::SIGPIPE);
            if signals.thread_block().is_ok() {
                let mut line = b"orch: cannot execute ".to_vec();
                line.extend(launch.program.as_bytes());
                line.extend(format!(": {error}\n").as_bytes());
                let _ = std::io::stderr().write_all(&line);
            }
            exit(if matches!(error.raw_os_error(), Some(2 | 20)) {
                127
            } else {
                126
            });
        }
        Err(refusal) => {
            let refusal = if watch.expired() { CHANNEL } else { refusal };
            if let Some(reason) = refusal.reason {
                let mut payload = reason.to_le_bytes().to_vec();
                payload.extend([0, 0]);
                let _ = write_frame(&mut output, 6, &payload);
            }
            exit(refusal.code);
        }
    }
}

fn discard_inherited_descriptors() -> Result<()> {
    // Run before the monitor or protocol duplicates exist. Close only this
    // child's copies; unlocking would release the parent's shared lock too.
    let descriptors = std::fs::read_dir("/proc/self/fd")
        .map_err(|_| DESCRIPTORS)?
        .map(|entry| {
            entry
                .map_err(|_| DESCRIPTORS)?
                .file_name()
                .to_str()
                .and_then(|name| name.parse::<i32>().ok())
                .ok_or(DESCRIPTORS)
        })
        .collect::<Result<Vec<_>>>()?;
    // Collection drops the directory stream before any close. Its own fd may
    // appear in the list but is already absent; no other thread can reuse it.
    for descriptor in descriptors.into_iter().filter(|fd| *fd > 2) {
        match nix::unistd::close(descriptor) {
            Ok(()) | Err(nix::errno::Errno::EBADF) => {}
            Err(_) => return Err(DESCRIPTORS),
        }
    }
    Ok(())
}

fn check_descriptors(input: &File, output: &File) -> Result<()> {
    let stdout = std::io::stdout()
        .as_fd()
        .try_clone_to_owned()
        .map(File::from)
        .map_err(|_| DESCRIPTORS)?;
    let mut identities = Vec::new();
    for file in [input, &stdout, output] {
        let metadata = file.metadata().map_err(|_| DESCRIPTORS)?;
        if !metadata.file_type().is_fifo() {
            return Err(DESCRIPTORS);
        }
        let identity = (metadata.dev(), metadata.ino());
        if identities.contains(&identity) {
            return Err(DESCRIPTORS);
        }
        identities.push(identity);
    }
    Ok(())
}

fn read_frame(input: &mut File, kind: u8, watch: &Watch) -> Result<Vec<u8>> {
    let mut header = [0; 12];
    // No buffered reader: agent stdin can follow RELEASE in the same write.
    input.read_exact(&mut header[..1]).map_err(|_| CHANNEL)?;
    watch.start_frame();
    input.read_exact(&mut header[1..]).map_err(|_| CHANNEL)?;
    watch.check_deadline()?;
    if &header[..4] != b"OHLB" || header[4] != 1 || header[5] != kind || header[6..8] != [0, 0] {
        return Err(BAD_FRAME);
    }
    let length = u32::from_le_bytes(header[8..12].try_into().map_err(|_| BAD_FRAME)?) as usize;
    let limit = match kind {
        1 => 20,
        3 => MAX_PAYLOAD,
        5 => 24,
        _ => return Err(BAD_FRAME),
    };
    if length > limit {
        return Err(OVER_LIMIT);
    }
    if kind != 3 && length != limit {
        return Err(BAD_FRAME);
    }
    let mut payload = vec![0; length];
    input.read_exact(&mut payload).map_err(|_| CHANNEL)?;
    watch.check_deadline()?;
    Ok(payload)
}
fn write_frame(output: &mut File, kind: u8, payload: &[u8]) -> Result<()> {
    let mut frame = b"OHLB\x01\0\0\0".to_vec();
    frame[5] = kind;
    frame.extend((payload.len() as u32).to_le_bytes());
    frame.extend(payload);
    output.write_all(&frame).map_err(|_| CHANNEL)
}
fn u32_at(bytes: &[u8]) -> u32 {
    u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
}
fn exchange(input: &mut File, output: &mut File, watch: &Watch) -> Result<Launch> {
    let hello = read_frame(input, 1, watch)?;
    if u32_at(&hello[..4]) != watch.parent || !watch.parent_matches() {
        return Err(PARENT);
    }
    watch.check_deadline()?;
    let token = &hello[4..20];
    let mut ready = std::process::id().to_le_bytes().to_vec();
    ready.extend(watch.parent.to_le_bytes());
    ready.extend(token);
    watch.check_deadline()?;
    write_frame(output, 2, &ready)?;
    watch.set_deadline(Some(Instant::now() + DEADLINE));
    let payload = read_frame(input, 3, watch)?;
    let launch = decode_launch(&payload, token)?;
    let mut held = token.to_vec();
    held.extend((launch.args.len() as u32).to_le_bytes());
    held.extend((launch.env.len() as u32).to_le_bytes());
    // Clear the setup deadline before announcing HELD, which has no wait limit.
    watch.set_deadline(None);
    write_frame(output, 4, &held)?;
    let release = read_frame(input, 5, watch)?;
    if &release[..16] != token {
        return Err(TOKEN);
    }
    if u32_at(&release[16..20]) != std::process::id() || u32_at(&release[20..24]) != watch.parent {
        return Err(BAD_RELEASE);
    }
    if !watch.parent_matches() {
        return Err(PARENT);
    }
    watch.authorized.store(true, Ordering::SeqCst);
    Ok(launch)
}

struct Launch {
    program: OsString,
    args: Vec<OsString>,
    env: Vec<(OsString, OsString)>,
    pipe: bool,
}
struct Decoder<'a> {
    rest: &'a [u8],
    strings: usize,
}
impl<'a> Decoder<'a> {
    fn take(&mut self, count: usize) -> Result<&'a [u8]> {
        if count > self.rest.len() {
            return Err(BAD_LAUNCH);
        }
        let (value, rest) = self.rest.split_at(count);
        self.rest = rest;
        Ok(value)
    }
    fn count(&mut self) -> Result<usize> {
        Ok(u32_at(self.take(4)?) as usize)
    }
    fn string(&mut self) -> Result<&'a [u8]> {
        let len = self.count()?;
        if len > MAX_STRING {
            return Err(OVER_LIMIT);
        }
        self.strings += len;
        if self.strings > MAX_STRINGS {
            return Err(OVER_LIMIT);
        }
        let bytes = self.take(len)?;
        if bytes.contains(&0) {
            return Err(BAD_LAUNCH);
        }
        Ok(bytes)
    }
}
fn decode_launch(payload: &[u8], token: &[u8]) -> Result<Launch> {
    let mut decoder = Decoder {
        rest: payload,
        strings: 0,
    };
    if decoder.take(16)? != token {
        return Err(TOKEN);
    }
    let mode = decoder.take(4)?;
    if mode[0] > 1 || mode[1..] != [0, 0, 0] {
        return Err(BAD_LAUNCH);
    }
    let argc = decoder.count()?;
    let envc = decoder.count()?;
    if argc > MAX_COUNT || envc > MAX_COUNT {
        return Err(OVER_LIMIT);
    }
    let program = decoder.string()?;
    if program.is_empty() {
        return Err(BAD_LAUNCH);
    }
    let mut args = Vec::with_capacity(argc);
    for _ in 0..argc {
        args.push(OsString::from_vec(decoder.string()?.to_vec()));
    }
    let mut env = Vec::with_capacity(envc);
    let mut previous: Option<&[u8]> = None;
    for _ in 0..envc {
        let name = decoder.string()?;
        if name.is_empty() || name.contains(&b'=') || previous.is_some_and(|last| last >= name) {
            return Err(BAD_LAUNCH);
        }
        previous = Some(name);
        let value = decoder.string()?;
        env.push((
            OsString::from_vec(name.to_vec()),
            OsString::from_vec(value.to_vec()),
        ));
    }
    if !decoder.rest.is_empty() {
        return Err(BAD_LAUNCH);
    }
    Ok(Launch {
        program: OsString::from_vec(program.to_vec()),
        args,
        env,
        pipe: mode[0] == 1,
    })
}
