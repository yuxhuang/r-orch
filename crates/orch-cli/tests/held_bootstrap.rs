//! Linux private bootstrap contract: synthetic children only, no daemon or AI CLI.
#![cfg(target_os = "linux")]

use std::io::{Read, Write};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const TOKEN: [u8; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
const BINS: [&str; 3] = [
    env!("CARGO_BIN_EXE_orch"),
    env!("CARGO_BIN_EXE_ao"),
    env!("CARGO_BIN_EXE_orchestry"),
];

fn frame(kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut bytes = b"OHLB\x01\0\0\0".to_vec();
    bytes[5] = kind;
    bytes.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    bytes.extend_from_slice(payload);
    bytes
}
fn spawn(image: &str) -> Child {
    Command::new(image)
        .arg("--orch-held-bootstrap-v1")
        .env_clear()
        .current_dir("/")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .spawn()
        .unwrap()
}
use std::os::unix::process::CommandExt;
fn send(child: &mut Child, bytes: &[u8]) {
    child.stdin.as_mut().unwrap().write_all(bytes).unwrap();
}
fn answer(child: &mut Child, kind: u8, payload: &[u8]) {
    let expected = frame(kind, payload);
    let mut stderr = child.stderr.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let len = expected.len();
    let reader = std::thread::spawn(move || {
        let mut actual = vec![0; len];
        let result = stderr.read_exact(&mut actual);
        let _ = tx.send((stderr, actual, result));
    });
    let result = rx.recv_timeout(Duration::from_secs(3));
    if result.is_err() {
        let _ = child.kill();
        let _ = child.wait();
    }
    let (stderr, actual, read) = result.expect("bounded bootstrap answer");
    reader.join().unwrap();
    child.stderr = Some(stderr);
    read.unwrap();
    assert_eq!(actual, expected);
}
fn hello(child: &mut Child) {
    let mut bytes = std::process::id().to_le_bytes().to_vec();
    bytes.extend(TOKEN);
    send(child, &frame(1, &bytes));
    let mut ready = child.id().to_le_bytes().to_vec();
    ready.extend(std::process::id().to_le_bytes());
    ready.extend(TOKEN);
    answer(child, 2, &ready);
}
fn string(out: &mut Vec<u8>, value: &[u8]) {
    out.extend((value.len() as u32).to_le_bytes());
    out.extend(value);
}
fn launch(program: &[u8], args: &[&[u8]], env: &[(&[u8], &[u8])], pipe: bool) -> Vec<u8> {
    let mut bytes = TOKEN.to_vec();
    bytes.extend([u8::from(pipe), 0, 0, 0]);
    bytes.extend((args.len() as u32).to_le_bytes());
    bytes.extend((env.len() as u32).to_le_bytes());
    string(&mut bytes, program);
    for arg in args {
        string(&mut bytes, arg);
    }
    for (key, value) in env {
        string(&mut bytes, key);
        string(&mut bytes, value);
    }
    frame(3, &bytes)
}
fn held(child: &mut Child, argc: u32, envc: u32) {
    let mut bytes = TOKEN.to_vec();
    bytes.extend(argc.to_le_bytes());
    bytes.extend(envc.to_le_bytes());
    answer(child, 4, &bytes);
}
fn release(child: &Child) -> Vec<u8> {
    let mut bytes = TOKEN.to_vec();
    bytes.extend(child.id().to_le_bytes());
    bytes.extend(std::process::id().to_le_bytes());
    frame(5, &bytes)
}
fn wait(child: &mut Child, code: i32) {
    let until = Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert_eq!(status.code(), Some(code));
            return;
        }
        if Instant::now() > until {
            let _ = child.kill();
            child.wait().unwrap();
            panic!("bootstrap did not exit");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}
#[test]
fn exact_dispatch_bypasses_normal_cli_in_every_alias() {
    for bin in BINS {
        let mut child = spawn(bin);
        hello(&mut child);
        drop(child.stdin.take());
        wait(&mut child, 22);
    }
}
#[test]
fn malformed_header_is_refused_without_payload_or_stdout() {
    for (offset, value, code, reason) in [
        (0, 0, 20, 1),
        (4, 2, 20, 1),
        (6, 1, 20, 1),
        (7, 1, 20, 1),
        (8, 21, 21, 2),
    ] {
        let mut child = spawn(BINS[0]);
        let mut bytes = frame(1, &[0; 20]);
        bytes[offset] = value;
        send(&mut child, &bytes[..12]);
        answer(&mut child, 6, &[reason, 0, 0, 0]);
        wait(&mut child, code);
        let mut stdout = Vec::new();
        child
            .stdout
            .take()
            .unwrap()
            .read_to_end(&mut stdout)
            .unwrap();
        assert!(stdout.is_empty());
    }
}
#[test]
fn release_executes_same_pid_and_preserves_stdin_bytes() {
    let mut child = spawn(BINS[0]);
    hello(&mut child);
    let wire = launch(b"/bin/cat", &[], &[], true);
    send(&mut child, &wire);
    held(&mut child, 0, 0);
    let pid = child.id();
    let before = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let mut bytes = release(&child);
    bytes.extend(vec![b'x'; 65536]);
    // Drain concurrently: the pipe's capacity need not accommodate the full payload.
    let mut stdout = child.stdout.take().unwrap();
    let reader = std::thread::spawn(move || {
        let mut out = Vec::new();
        stdout.read_to_end(&mut out).unwrap();
        out
    });
    send(&mut child, &bytes);
    drop(child.stdin.take());
    wait(&mut child, 0);
    assert_eq!(reader.join().unwrap(), vec![b'x'; 65536]);
    assert!(before.starts_with(&format!("{pid} ")));
}

fn finish(child: &mut Child, code: i32) -> (Vec<u8>, Vec<u8>) {
    drop(child.stdin.take());
    let mut stdout = child.stdout.take().unwrap();
    let drain = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        stdout.read_to_end(&mut bytes).unwrap();
        bytes
    });
    wait(child, code);
    let mut stderr = Vec::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_end(&mut stderr)
        .unwrap();
    (drain.join().unwrap(), stderr)
}
fn refuse_launch(wire: &[u8], code: i32, reason: u8) {
    let mut child = spawn(BINS[0]);
    hello(&mut child);
    send(&mut child, wire);
    answer(&mut child, 6, &[reason, 0, 0, 0]);
    assert_eq!(finish(&mut child, code), (vec![], vec![]));
}
#[test]
fn exact_wire_vectors() {
    fn hex(s: &str) -> Vec<u8> {
        s.split_whitespace()
            .map(|byte| u8::from_str_radix(byte, 16).unwrap())
            .collect()
    }
    let mut hello = 1000u32.to_le_bytes().to_vec();
    hello.extend(TOKEN);
    assert_eq!(
        frame(1, &hello),
        hex(
            "4f 48 4c 42 01 01 00 00 14 00 00 00 e8 03 00 00 00 01 02 03 04 05 06 07 08 09 0a 0b 0c 0d 0e 0f"
        )
    );
    assert_eq!(
        launch(b"agent", &[b"a"], &[(b"K", b"v")], false),
        hex(
            "4f 48 4c 42 01 03 00 00 34 00 00 00 00 01 02 03 04 05 06 07 08 09 0a 0b 0c 0d 0e 0f 00 00 00 00 01 00 00 00 01 00 00 00 05 00 00 00 61 67 65 6e 74 01 00 00 00 61 01 00 00 00 4b 01 00 00 00 76"
        )
    );
    let mut ready = 1001u32.to_le_bytes().to_vec();
    ready.extend(1000u32.to_le_bytes());
    ready.extend(TOKEN);
    let mut held = TOKEN.to_vec();
    held.extend(1u32.to_le_bytes());
    held.extend(1u32.to_le_bytes());
    let mut release = TOKEN.to_vec();
    release.extend(1001u32.to_le_bytes());
    release.extend(1000u32.to_le_bytes());
    assert_eq!(
        frame(2, &ready),
        hex(
            "4f 48 4c 42 01 02 00 00 18 00 00 00 e9 03 00 00 e8 03 00 00 00 01 02 03 04 05 06 07 08 09 0a 0b 0c 0d 0e 0f"
        )
    );
    assert_eq!(
        frame(4, &held),
        hex(
            "4f 48 4c 42 01 04 00 00 18 00 00 00 00 01 02 03 04 05 06 07 08 09 0a 0b 0c 0d 0e 0f 01 00 00 00 01 00 00 00"
        )
    );
    assert_eq!(
        frame(5, &release),
        hex(
            "4f 48 4c 42 01 05 00 00 18 00 00 00 00 01 02 03 04 05 06 07 08 09 0a 0b 0c 0d 0e 0f e9 03 00 00 e8 03 00 00"
        )
    );
    assert_eq!(
        frame(6, &[4, 0, 0, 0]),
        hex("4f 48 4c 42 01 06 00 00 04 00 00 00 04 00 00 00")
    );
}
#[test]
fn malformed_launch_and_token_refusals() {
    for wire in [
        launch(b"", &[], &[], false),
        launch(b"x\0", &[], &[], false),
        launch(b"x", &[], &[(b"", b"v")], false),
        launch(b"x", &[], &[(b"A=", b"v")], false),
        launch(b"x", &[], &[(b"A", b"v"), (b"A", b"v")], false),
        launch(b"x", &[], &[(b"B", b"v"), (b"A", b"v")], false),
        launch(b"x", &[b"a\0"], &[], false),
        launch(b"x", &[], &[(b"A", b"v\0")], false),
    ] {
        refuse_launch(&wire, 25, 4);
    }
    for index in [28, 29] {
        let mut wire = launch(b"x", &[], &[], false);
        wire[index] = 2;
        refuse_launch(&wire, 25, 4);
    }
    let mut wire = launch(b"x", &[], &[], false);
    wire.push(1);
    let len = (wire.len() - 12) as u32;
    wire[8..12].copy_from_slice(&len.to_le_bytes());
    refuse_launch(&wire, 25, 4);
    let mut wire = launch(b"x", &[], &[], false);
    wire[12] = 99;
    refuse_launch(&wire, 24, 3);
    for kind in [1, 5] {
        refuse_launch(&frame(kind, &[]), 20, 1);
    }
}
#[test]
fn header_and_launch_limits_refuse_without_unbounded_reads() {
    for (kind, limit) in [(1, 20u32), (3, 2_162_688), (5, 24)] {
        let mut child = spawn(BINS[0]);
        if kind != 1 {
            hello(&mut child);
        }
        if kind == 5 {
            send(&mut child, &launch(b"x", &[], &[], false));
            held(&mut child, 0, 0);
        }
        let mut header = frame(kind, &[]);
        header[8..12].copy_from_slice(&(limit + 1).to_le_bytes());
        send(&mut child, &header);
        answer(&mut child, 6, &[2, 0, 0, 0]);
        finish(&mut child, 21);
    }
    for offset in [32, 36] {
        let mut wire = launch(b"x", &[], &[], false);
        wire[offset..offset + 4].copy_from_slice(&4097u32.to_le_bytes());
        refuse_launch(&wire, 21, 2);
    }
    let mut wire = launch(b"x", &[], &[], false);
    wire[40..44].copy_from_slice(&131072u32.to_le_bytes());
    refuse_launch(&wire, 21, 2);
    let arg = vec![b'x'; 131071];
    let mut args: Vec<&[u8]> = vec![&arg; 16];
    args.push(b"1234567890123456");
    refuse_launch(&launch(b"x", &args, &[], false), 21, 2);
    // Legal maxima are decoded while held even if the host's exec would reject E2BIG.
    for wire in [
        launch(&arg, &[], &[], false),
        launch(b"x", &vec![b"".as_slice(); 4096], &[], false),
    ] {
        let mut child = spawn(BINS[0]);
        hello(&mut child);
        send(&mut child, &wire);
        held(
            &mut child,
            u32::from_le_bytes(wire[32..36].try_into().unwrap()),
            0,
        );
        finish(&mut child, 22);
    }
}
#[test]
fn wrong_parent_release_identity_and_duplicate_launch_fail_closed() {
    let mut child = spawn(BINS[0]);
    let mut payload = 0u32.to_le_bytes().to_vec();
    payload.extend(TOKEN);
    send(&mut child, &frame(1, &payload));
    finish(&mut child, 23);
    for (offset, code, reason) in [(12, 24, 3), (28, 27, 5), (32, 27, 5)] {
        let mut child = spawn(BINS[0]);
        hello(&mut child);
        send(&mut child, &launch(b"x", &[], &[], false));
        held(&mut child, 0, 0);
        let mut bytes = release(&child);
        bytes[offset] ^= 255;
        send(&mut child, &bytes);
        answer(&mut child, 6, &[reason, 0, 0, 0]);
        finish(&mut child, code);
    }
    let mut child = spawn(BINS[0]);
    hello(&mut child);
    let bytes = launch(b"x", &[], &[], false);
    send(&mut child, &bytes);
    held(&mut child, 0, 0);
    send(&mut child, &bytes);
    answer(&mut child, 6, &[1, 0, 0, 0]);
    finish(&mut child, 20);
}
#[test]
fn truncation_and_eof_in_every_state_never_release() {
    for prefix in [0, 1, 11, 12, 31] {
        let mut child = spawn(BINS[0]);
        let mut bytes = std::process::id().to_le_bytes().to_vec();
        bytes.extend(TOKEN);
        send(&mut child, &frame(1, &bytes)[..prefix]);
        finish(&mut child, 22);
    }
    for phase in [0, 1] {
        let mut child = spawn(BINS[0]);
        hello(&mut child);
        if phase == 1 {
            send(&mut child, &launch(b"x", &[], &[], false));
            held(&mut child, 0, 0);
        }
        finish(&mut child, 22);
    }
}
#[test]
fn non_pipe_and_shared_pipe_descriptors_are_refused() {
    for fd in [0, 1, 2] {
        let mut cmd = Command::new(BINS[0]);
        cmd.arg("--orch-held-bootstrap-v1")
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        match fd {
            0 => {
                cmd.stdin(Stdio::null());
            }
            1 => {
                cmd.stdout(Stdio::null());
            }
            _ => {
                cmd.stderr(Stdio::null());
            }
        }
        let mut child = cmd.spawn().unwrap();
        wait(&mut child, 26);
    }
    let (reader, writer) = std::io::pipe().unwrap();
    let copy = writer.try_clone().unwrap();
    let mut child = Command::new(BINS[0])
        .arg("--orch-held-bootstrap-v1")
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::from(writer))
        .stderr(Stdio::from(copy))
        .spawn()
        .unwrap();
    wait(&mut child, 26);
    drop(reader);
}
#[test]
fn sent_environment_path_and_ignore_stdin_are_exact() {
    let dir = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink("/bin/cat", dir.path().join("private-tool")).unwrap();
    let path = dir.path().as_os_str().as_encoded_bytes();
    let env: [(&[u8], &[u8]); 2] = [(b"ONLY", b"synthetic"), (b"PATH", path)];
    let mut child = spawn(BINS[0]);
    hello(&mut child);
    send(
        &mut child,
        &launch(b"private-tool", &[b"/proc/self/environ"], &env, false),
    );
    held(&mut child, 1, 2);
    // Never print the bytes: a leak here would be the parent's environment.
    assert!(
        std::fs::read(format!("/proc/{}/environ", child.id()))
            .unwrap()
            .is_empty(),
        "the held bootstrap has an environment"
    );
    assert_eq!(
        std::fs::read(format!("/proc/{}/cmdline", child.id()))
            .unwrap()
            .split(|b| *b == 0)
            .filter(|s| !s.is_empty())
            .count(),
        2
    );
    let bytes = release(&child);
    send(&mut child, &bytes);
    let (out, err) = finish(&mut child, 0);
    let mut expected = b"ONLY=synthetic\0PATH=".to_vec();
    expected.extend(path);
    expected.push(0);
    assert!(
        out == expected,
        "the launched environment differs from the one sent"
    );
    assert!(err.is_empty());
    let mut child = spawn(BINS[0]);
    hello(&mut child);
    send(
        &mut child,
        &launch(b"/bin/readlink", &[b"/proc/self/fd/0"], &[], false),
    );
    held(&mut child, 1, 0);
    let bytes = release(&child);
    send(&mut child, &bytes);
    assert_eq!(finish(&mut child, 0), (b"/dev/null\n".to_vec(), vec![]));
}
#[test]
fn exec_failure_reports_only_program_and_os_error() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("not-executable");
    std::fs::write(&file, b"fixture").unwrap();
    for (program, code) in [
        (dir.path().join("missing"), 127),
        (file, 126),
        (dir.path().to_path_buf(), 126),
    ] {
        let mut child = spawn(BINS[0]);
        hello(&mut child);
        send(
            &mut child,
            &launch(
                program.as_os_str().as_encoded_bytes(),
                &[b"SECRET-ARG"],
                &[(b"SECRET-ENV", b"SECRET-VALUE")],
                false,
            ),
        );
        held(&mut child, 1, 1);
        let bytes = release(&child);
        send(&mut child, &bytes);
        let (out, err) = finish(&mut child, code);
        assert!(out.is_empty());
        let text = String::from_utf8(err).unwrap();
        assert!(text.starts_with("orch: cannot execute "));
        assert_eq!(text.lines().count(), 1);
        assert!(!text.contains("SECRET"));
    }
}

fn read_stat(pid: u32) -> (String, String, String) {
    let text = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let fields: Vec<_> = text
        .rsplit_once(") ")
        .unwrap()
        .1
        .split_whitespace()
        .collect();
    (fields[19].into(), fields[2].into(), fields[3].into()) // start tick, group, session
}
fn until(mut condition: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(3);
    while !condition() {
        assert!(Instant::now() < end, "fixture readiness deadline");
        std::thread::sleep(Duration::from_millis(5));
    }
}
#[test]
fn agent_fixture() {
    let Some(dir) = std::env::var_os("HELD_AGENT_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    let pid = std::process::id();
    let (tick, group, session) = read_stat(pid);
    let image = std::fs::read_link("/proc/self/exe").unwrap();
    let mut fds: Vec<_> = std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    fds.sort();
    std::fs::write(
        dir.join("identity"),
        format!(
            "{pid}\n{tick}\n{group}\n{session}\n{}\n{fds:?}",
            image.display()
        ),
    )
    .unwrap();
    // The parent polls for the name, so publish it only with its content.
    std::fs::write(dir.join("marker.tmp"), b"once").unwrap();
    std::fs::rename(dir.join("marker.tmp"), dir.join("marker")).unwrap();
    until(|| dir.join("done").exists());
}
fn prove_image(image: &str) {
    let dir = tempfile::tempdir().unwrap();
    let agent = std::env::current_exe().unwrap();
    // The gate may inherit a non-CLOEXEC lease descriptor. A disposable
    // launcher supplies the clean parent descriptor table required by A3.
    // Close only in that subprocess, never in this multithreaded test runner.
    let mut child = Command::new("/usr/bin/python3")
        .args(["-c", "import os,sys,resource; os.closerange(3, resource.getrlimit(resource.RLIMIT_NOFILE)[0]); os.execve(sys.argv[1], [sys.argv[1], '--orch-held-bootstrap-v1'], {})"])
        .arg(image)
        .env_clear()
        .current_dir("/")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .spawn()
        .unwrap();
    hello(&mut child);
    let args: &[&[u8]] = &[b"--exact", b"agent_fixture", b"--nocapture"];
    let env: [(&[u8], &[u8]); 1] = [(b"HELD_AGENT_DIR", dir.path().as_os_str().as_encoded_bytes())];
    send(
        &mut child,
        &launch(agent.as_os_str().as_encoded_bytes(), args, &env, false),
    );
    held(&mut child, 3, 1);
    let pid = child.id();
    let before = read_stat(pid);
    let image_before = std::fs::read_link(format!("/proc/{pid}/exe")).unwrap();
    assert!(!dir.path().join("marker").exists());
    assert_eq!(before.1, pid.to_string());
    let bytes = release(&child);
    send(&mut child, &bytes);
    until(|| dir.path().join("marker").exists());
    assert_eq!(read_stat(pid), before);
    assert_ne!(
        std::fs::read_link(format!("/proc/{pid}/exe")).unwrap(),
        image_before
    );
    let identity = std::fs::read_to_string(dir.path().join("identity")).unwrap();
    assert!(identity.starts_with(&format!("{pid}\n{}\n{pid}\n", before.0)));
    // read_dir itself opens fd 3; no control or cwd descriptor survived exec.
    assert!(
        identity.ends_with("[\"0\", \"1\", \"2\", \"3\"]"),
        "{identity}"
    );
    assert_eq!(std::fs::read(dir.path().join("marker")).unwrap(), b"once");
    std::fs::write(dir.path().join("done"), b"").unwrap();
    finish(&mut child, 0);
}
#[test]
fn aliases_links_and_exec_wrapper_preserve_identity() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    for (i, bin) in BINS.into_iter().enumerate() {
        prove_image(bin);
        let dir = tempfile::tempdir().unwrap();
        let link = dir.path().join(format!("alias-{i}"));
        std::os::unix::fs::symlink(bin, &link).unwrap();
        prove_image(link.to_str().unwrap());
        // The test temp directory can be on a different mount from Cargo's binaries.
        let binary = std::fs::canonicalize(bin).unwrap();
        let hard_dir = tempfile::tempdir_in(binary.parent().unwrap()).unwrap();
        let hard = hard_dir.path().join("hard");
        std::fs::hard_link(&binary, &hard).unwrap();
        let original = std::fs::metadata(&binary).unwrap();
        let alias = std::fs::symlink_metadata(&hard).unwrap();
        assert_eq!((alias.dev(), alias.ino()), (original.dev(), original.ino()));
        prove_image(hard.to_str().unwrap());
        let wrapper = dir.path().join("wrapper");
        std::fs::write(
            &wrapper,
            format!("#!/bin/sh\nexec '{}' \"$@\"\n", bin.replace('\'', "'\\''")),
        )
        .unwrap();
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();
        prove_image(wrapper.to_str().unwrap());
    }
}
#[test]
fn non_utf8_empty_newline_and_maximum_argument_survive_exec() {
    let max = vec![b'x'; 131071];
    let args: &[&[u8]] = &[b"%s\0", b"", b"line\n", b"\xff", &max];
    // printf's format must contain a backslash escape, not an embedded NUL.
    let mut args = args.to_vec();
    args[0] = b"%s\\0";
    let mut child = spawn(BINS[0]);
    hello(&mut child);
    send(&mut child, &launch(b"/usr/bin/printf", &args, &[], false));
    held(&mut child, 5, 0);
    let bytes = release(&child);
    send(&mut child, &bytes);
    let (out, err) = finish(&mut child, 0);
    let mut expected = b"\0line\n\0\xff\0".to_vec();
    expected.extend(max);
    expected.push(0);
    assert_eq!(out, expected);
    assert!(err.is_empty());
}
#[test]
fn agent_loader_marker_is_absent_until_release() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("loader");
    let env: [(&[u8], &[u8]); 2] = [
        (b"LD_DEBUG", b"files"),
        (b"LD_DEBUG_OUTPUT", prefix.as_os_str().as_encoded_bytes()),
    ];
    let mut child = spawn(BINS[0]);
    hello(&mut child);
    send(&mut child, &launch(b"/bin/true", &[], &env, false));
    held(&mut child, 0, 2);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    let pid = child.id();
    let bytes = release(&child);
    send(&mut child, &bytes);
    assert_eq!(finish(&mut child, 0), (vec![], vec![]));
    let files: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
    assert_eq!(files.len(), 1);
    assert!(dir.path().join(format!("loader.{pid}")).is_file());
}
#[test]
fn near_invocations_keep_normal_alias_help_and_refusals() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join(".orchestry")).unwrap();
    // The pointer makes this a project, so each near miss reaches the parser.
    // The bare state directory alone would be refused as not initialized.
    std::fs::write(dir.path().join(".orch-project"), "proj_held_near\n").expect("invented pointer");
    for bin in BINS {
        for args in [
            vec!["--orch-held-bootstrap-v1", "extra"],
            vec!["--ORCH-HELD-BOOTSTRAP-V1"],
            vec!["--json", "--orch-held-bootstrap-v1"],
        ] {
            let out = Command::new(bin)
                .args(args)
                .env_clear()
                .current_dir(dir.path())
                .output()
                .unwrap();
            assert_eq!(out.status.code(), Some(1));
            assert!(!out.stderr.starts_with(b"OHLB"));
        }
        let out = Command::new(bin)
            .arg("--help")
            .env_clear()
            .env("ORCH_HELD_BOOTSTRAP_V1", "1")
            .current_dir(dir.path())
            .output()
            .unwrap();
        assert!(out.status.success());
        assert!(String::from_utf8_lossy(&out.stdout).contains("Usage:"));
    }
}
#[test]
fn poisoned_config_is_never_read_or_written_by_exact_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join(".orchestry")).unwrap();
    let config = dir.path().join(".orchestry/config.yml");
    std::fs::write(&config, b"not: [valid yaml").unwrap();
    let mut child = Command::new(BINS[0])
        .arg("--orch-held-bootstrap-v1")
        .env_clear()
        .env("ORCH_PROJECT", "/unreachable")
        .env(
            "ORCHESTRY_GLOBAL_CONFIG_PATH",
            dir.path().join("global.yml"),
        )
        .current_dir(dir.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    hello(&mut child);
    assert_eq!(finish(&mut child, 22), (vec![], vec![]));
    assert!(!dir.path().join("global.yml").exists());
    assert_eq!(std::fs::read(config).unwrap(), b"not: [valid yaml");
}

#[test]
#[allow(
    clippy::zombie_processes,
    reason = "The subreaper test supervisor adopts and reaps both children when this fixture parent exits"
)]
fn parent_fixture() {
    use std::os::fd::AsFd;
    let Some(dir) = std::env::var_os("HELD_PARENT_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    let phase = std::env::var("HELD_PHASE").unwrap();
    let mut child = spawn(BINS[0]);
    let duplicate = child
        .stdin
        .as_ref()
        .unwrap()
        .as_fd()
        .try_clone_to_owned()
        .unwrap();
    let holder = Command::new("/bin/sleep")
        .arg("15")
        .env_clear()
        .current_dir(&dir)
        .stdin(Stdio::from(duplicate))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    if phase != "setup" {
        hello(&mut child);
    }
    if phase == "held" {
        send(
            &mut child,
            &launch(
                b"/bin/touch",
                &[dir.join("forbidden-marker").as_os_str().as_encoded_bytes()],
                &[],
                false,
            ),
        );
        held(&mut child, 1, 0);
    }
    // Kill before HELLO only after the watchdog is demonstrably installed.
    until(|| {
        std::fs::read_dir(format!("/proc/{}/task", child.id()))
            .is_ok_and(|entries| entries.count() >= 2)
    });
    std::fs::write(
        dir.join("pids.tmp"),
        format!("{} {}", child.id(), holder.id()),
    )
    .unwrap();
    std::fs::rename(dir.join("pids.tmp"), dir.join("pids")).unwrap();
    std::thread::sleep(Duration::from_secs(10));
    panic!("supervisor did not stop the fixture parent");
}
#[test]
fn parent_loss_with_duplicate_writer_exits_during_setup_ready_and_held() {
    let root = tempfile::tempdir().unwrap();
    // Only this single-purpose process adopts and waits for the orphaned fixtures.
    let script = r#"import ctypes,os,signal,subprocess,sys,time
assert ctypes.CDLL(None,use_errno=True).prctl(36,1,0,0,0)==0 # PR_SET_CHILD_SUBREAPER
exe,base=sys.argv[1:]
for phase in ('setup','ready','held'):
    path=os.path.join(base,phase)
    os.mkdir(path)
    env=dict(HELD_PARENT_DIR=path,HELD_PHASE=phase,TMPDIR=path)
    parent=subprocess.Popen([exe,'--exact','parent_fixture','--nocapture'],
                            cwd=path,env=env,stdin=subprocess.DEVNULL)
    child=holder=None
    try:
        ready=os.path.join(path,'pids')
        end=time.monotonic()+3
        while not os.path.exists(ready):
            assert parent.poll() is None and time.monotonic()<end, ('fixture readiness',phase)
            time.sleep(.005)
        with open(ready) as record:
            child,holder=map(int,record.read().split())
        parent.kill()
        assert parent.wait(timeout=3)==-signal.SIGKILL
        end=time.monotonic()+2
        while True:
            pid,status=os.waitpid(child,os.WNOHANG)
            if pid:
                child=None
                break
            assert time.monotonic()<end, ('bootstrap survived parent loss',phase)
            time.sleep(.005)
        assert os.waitstatus_to_exitcode(status) in (22,23), (phase,status)
        assert os.waitpid(holder,os.WNOHANG)==(0,0), ('duplicate writer exited',phase)
        assert not os.path.exists(os.path.join(path,'forbidden-marker')), phase
    finally:
        parent.kill()
        parent.wait(timeout=3)
        for pid in (child,holder):
            if pid is None:
                continue
            try:
                # Only a live, unreaped child of this supervisor can reach kill.
                if os.waitpid(pid,os.WNOHANG)==(0,0):
                    os.kill(pid,signal.SIGKILL)
                    os.waitpid(pid,0)
            except ChildProcessError:
                pass
        # Early failure can precede publication of the PIDs. The watchdog and
        # the holder's finite lifetime bound the wait for those adopted children.
        while True:
            try:
                os.waitpid(-1,0)
            except ChildProcessError:
                break
"#;
    let output = Command::new("/usr/bin/python3")
        .args(["-I", "-S", "-c", script])
        .arg(std::env::current_exe().unwrap())
        .arg(root.path())
        .env_clear()
        .current_dir(root.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn maximum_counts_string_total_and_payload_boundaries() {
    let large = vec![b'x'; 131071];
    let mut args: Vec<&[u8]> = vec![&large; 16];
    args.push(b"123456789012345");
    let mut child = spawn(BINS[0]);
    hello(&mut child);
    send(&mut child, &launch(b"x", &args, &[], false));
    held(&mut child, 17, 0);
    finish(&mut child, 22);
    let names: Vec<String> = (0..4096).map(|i| format!("K{i:04}")).collect();
    let env: Vec<(&[u8], &[u8])> = names
        .iter()
        .map(|name| (name.as_bytes(), b"".as_slice()))
        .collect();
    let mut child = spawn(BINS[0]);
    hello(&mut child);
    send(&mut child, &launch(b"x", &[], &env, false));
    held(&mut child, 0, 4096);
    finish(&mut child, 22);
    let mut payload = TOKEN.to_vec();
    payload.resize(2_162_688, 0);
    // The maximum header is read, then rejected for an empty program, not length.
    refuse_launch(&frame(3, &payload), 25, 4);
}
#[test]
fn regular_file_and_socket_are_not_private_control_pipes() {
    let file = tempfile::tempfile().unwrap();
    let mut child = Command::new(BINS[0])
        .arg("--orch-held-bootstrap-v1")
        .env_clear()
        .stdin(Stdio::from(file))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait(&mut child, 26);
    let (socket, _peer) = std::os::unix::net::UnixStream::pair().unwrap();
    let fd: std::os::fd::OwnedFd = socket.into();
    let mut child = Command::new(BINS[0])
        .arg("--orch-held-bootstrap-v1")
        .env_clear()
        .stdin(Stdio::from(fd))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait(&mut child, 26);
}
const SIGNAL_FIELDS: [&str; 3] = ["SigIgn:", "SigBlk:", "SigCgt:"];

fn signal_state(bytes: &[u8]) -> [u64; 3] {
    let status = std::str::from_utf8(bytes).unwrap();
    SIGNAL_FIELDS.map(|field| {
        let value = status
            .lines()
            .find_map(|line| line.strip_prefix(field))
            .unwrap_or_else(|| panic!("{field} missing from /proc/self/status"));
        u64::from_str_radix(value.trim(), 16).unwrap()
    })
}

fn has_qualified_glibc() -> bool {
    cfg!(all(
        target_arch = "x86_64",
        target_pointer_width = "64",
        target_env = "gnu",
        not(target_feature = "crt-static")
    )) && Command::new("/usr/bin/getconf")
        .arg("GNU_LIBC_VERSION")
        .env_clear()
        .output()
        .is_ok_and(|output| output.status.success() && output.stdout == b"glibc 2.41\n")
}

fn signal_differences(held: [u64; 3], immediate: [u64; 3], qualified_glibc: bool) -> [u64; 3] {
    // The watchdog's first pthread can change NPTL's SIGCANCEL (32) and
    // SIGSETXID (33). Kernel signal N is bit N - 1 in /proc/self/status.
    let reserved = if qualified_glibc {
        (1 << 31) | (1 << 32)
    } else {
        0
    };
    let exemptions = [reserved, reserved, 0];
    std::array::from_fn(|field| (held[field] ^ immediate[field]) & !exemptions[field])
}

#[test]
fn signal_parity_exempts_only_qualified_reserved_bits() {
    let immediate = [0x5555_5555_5555_5555; 3];
    for (field, name) in SIGNAL_FIELDS.into_iter().enumerate() {
        // Exercise every bit independently, including each reserved bit in
        // each field and the ordinary signals directly beside them.
        for signal in 1..=64 {
            let bit = 1 << (signal - 1);
            let mut held = immediate;
            held[field] ^= bit;
            let mut expected = [0; 3];
            expected[field] = bit;
            assert_eq!(
                signal_differences(held, immediate, false),
                expected,
                "unqualified ABI, {name} signal {signal}"
            );
            if name != "SigCgt:" && (signal == 32 || signal == 33) {
                expected[field] = 0;
            }
            assert_eq!(
                signal_differences(held, immediate, true),
                expected,
                "qualified ABI, {name} signal {signal}"
            );
        }
    }
}

fn comparator_signal_state(bytes: &[u8], side: &str) -> [u64; 3] {
    // cat emits the NUL-delimited environment before the text status.
    let env_end = bytes
        .iter()
        .rposition(|&byte| byte == 0)
        .map_or(0, |i| i + 1);
    let (environment, status) = bytes.split_at(env_end);
    assert!(
        environment == b"LC_ALL=C\0",
        "{side} comparator environment differs from the explicit allowlist"
    );
    signal_state(status)
}

#[test]
fn signal_state_matches_immediate_exec() {
    use orch_core::process::{ProcessManager, SpawnOptions};
    use orch_infra::process::{EnvSnapshot, SnapshotEnvProcessManager};
    use tokio::io::AsyncReadExt;

    // Both probes use absolute paths and only need a fixed locale. The
    // snapshot manager clears the immediate child's inherited environment.
    let env = [("LC_ALL", "C")];
    let manager = SnapshotEnvProcessManager::new(EnvSnapshot {
        base: env.map(|(key, value)| (key.into(), value.into())).into(),
        ..Default::default()
    });
    let immediate = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let mut child = manager
                .spawn(
                    "/bin/cat",
                    &["/proc/self/environ".into(), "/proc/self/status".into()],
                    SpawnOptions {
                        cwd: "/".into(),
                        ..Default::default()
                    },
                )
                .unwrap();
            let mut stdout = Vec::new();
            let mut stderr = Vec::new();
            let mut child_stdout = child.stdout.take().unwrap();
            let mut child_stderr = child.stderr.take().unwrap();
            tokio::try_join!(
                child_stdout.read_to_end(&mut stdout),
                child_stderr.read_to_end(&mut stderr),
            )
            .unwrap();
            assert!(child.exit.wait().await.success());
            assert!(stderr.is_empty());
            stdout
        });

    let held_env = env.map(|(key, value)| (key.as_bytes(), value.as_bytes()));
    let mut child = spawn(BINS[0]);
    hello(&mut child);
    send(
        &mut child,
        &launch(
            b"/bin/cat",
            &[b"/proc/self/environ", b"/proc/self/status"],
            &held_env,
            false,
        ),
    );
    held(&mut child, 2, held_env.len() as u32);
    let bytes = release(&child);
    send(&mut child, &bytes);
    let (out, err) = finish(&mut child, 0);
    assert!(err.is_empty());

    let immediate = comparator_signal_state(&immediate, "immediate");
    let held = comparator_signal_state(&out, "held");
    let qualified_glibc = has_qualified_glibc();
    assert_eq!(
        signal_differences(held, immediate, qualified_glibc),
        [0; 3],
        "SigIgn/SigBlk/SigCgt: held {held:016x?}, immediate {immediate:016x?}, qualified glibc: {qualified_glibc}"
    );
}

#[test]
fn setup_and_partial_release_deadlines_exit_without_authorizing() {
    let mut setup = spawn(BINS[0]);
    let mut partial = spawn(BINS[0]);
    hello(&mut partial);
    send(&mut partial, &launch(b"/bin/true", &[], &[], false));
    held(&mut partial, 0, 0);
    send(&mut partial, b"O");
    let end = Instant::now() + Duration::from_secs(13);
    let mut codes = [None, None];
    while codes.iter().any(Option::is_none) && Instant::now() < end {
        if codes[0].is_none() {
            codes[0] = setup.try_wait().unwrap().map(|status| status.code());
        }
        if codes[1].is_none() {
            codes[1] = partial.try_wait().unwrap().map(|status| status.code());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    if codes[0].is_none() {
        let _ = setup.kill();
    }
    if codes[1].is_none() {
        let _ = partial.kill();
    }
    let _ = setup.wait();
    let _ = partial.wait();
    assert_eq!(codes, [Some(Some(22)), Some(Some(22))]);
}

// A complete HELLO must arrive within the original entry deadline, even when
// a healthy parent sends a first byte promptly and keeps its writer open.
#[test]
fn partial_hello_does_not_extend_the_entry_deadline() {
    let mut child = spawn(BINS[0]);
    let start = Instant::now();
    send(&mut child, b"O");
    std::thread::sleep(Duration::from_millis(1300));
    let status = child.try_wait().unwrap();
    if status.is_none() {
        child.kill().unwrap();
        child.wait().unwrap();
    }
    assert_eq!(status.and_then(|s| s.code()), Some(22));
    assert!(start.elapsed() < Duration::from_secs(2));
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    child
        .stdout
        .take()
        .unwrap()
        .read_to_end(&mut stdout)
        .unwrap();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_end(&mut stderr)
        .unwrap();
    assert!(stdout.is_empty() && stderr.is_empty());
}

#[test]
fn timely_hello_allows_launch_after_the_startup_deadline_and_indefinite_hold() {
    let mut child = spawn(BINS[0]);
    hello(&mut child);
    std::thread::sleep(Duration::from_millis(1300));
    send(&mut child, &launch(b"/bin/true", &[], &[], false));
    held(&mut child, 0, 0);
    // Pin the absence of a held idle deadline, including the old 10s one.
    std::thread::sleep(Duration::from_secs(11));
    assert!(child.try_wait().unwrap().is_none());
    let bytes = release(&child);
    send(&mut child, &bytes);
    finish(&mut child, 0);
}

#[test]
fn exec_failure_keeps_its_status_with_a_closed_diagnostic_reader() {
    for (program, code) in [(b"/missing-held-program".as_slice(), 127), (b"/", 126)] {
        let mut child = spawn(BINS[0]);
        hello(&mut child);
        send(&mut child, &launch(program, &[], &[], false));
        held(&mut child, 0, 0);
        drop(child.stderr.take());
        let bytes = release(&child);
        send(&mut child, &bytes);
        wait(&mut child, code);
    }
}

#[test]
fn healthy_parent_stalled_before_hello_gets_silent_refusal_and_reaps() {
    let mut child = spawn(BINS[0]);
    // Retain the writer: EOF is not the reason for this refusal. No LAUNCH or
    // RELEASE is sent, and the healthy parent definitively waits for exit 22.
    wait(&mut child, 22); // stdin is still open until the child is reaped.
    let (stdout, stderr) = finish(&mut child, 22);
    assert!(stdout.is_empty() && stderr.is_empty());
}

#[test]
fn complete_hello_queued_after_expiry_is_never_accepted() {
    use nix::sys::signal::{Signal, kill};
    use nix::unistd::Pid;
    let mut child = spawn(BINS[0]);
    let pid = Pid::from_raw(child.id() as i32);
    until(|| {
        std::fs::read_dir(format!("/proc/{}/task", child.id()))
            .is_ok_and(|entries| entries.count() >= 2)
    });
    kill(pid, Signal::SIGSTOP).unwrap();
    until(|| {
        std::fs::read_to_string(format!("/proc/{}/stat", child.id()))
            .is_ok_and(|s| s.rsplit_once(") ").unwrap().1.starts_with('T'))
    });
    std::thread::sleep(Duration::from_millis(1300));
    let mut bytes = std::process::id().to_le_bytes().to_vec();
    bytes.extend(TOKEN);
    send(&mut child, &frame(1, &bytes));
    kill(pid, Signal::SIGCONT).unwrap();
    let (stdout, stderr) = finish(&mut child, 22);
    assert!(stdout.is_empty() && stderr.is_empty());
}

#[test]
fn partial_launch_does_not_extend_the_ready_deadline() {
    let mut child = spawn(BINS[0]);
    hello(&mut child);
    std::thread::sleep(Duration::from_secs(8));
    send(&mut child, b"O");
    std::thread::sleep(Duration::from_secs(3));
    let status = child.try_wait().unwrap();
    if status.is_none() {
        child.kill().unwrap();
        child.wait().unwrap();
    }
    assert_eq!(status.and_then(|s| s.code()), Some(22));
    let (stdout, stderr) = finish(&mut child, 22);
    assert!(stdout.is_empty() && stderr.is_empty());
}

#[test]
fn exec_failure_preserves_non_utf8_program_bytes() {
    let program = b"/missing-held-\xff";
    let mut child = spawn(BINS[0]);
    hello(&mut child);
    send(&mut child, &launch(program, &[], &[], false));
    held(&mut child, 0, 0);
    let bytes = release(&child);
    send(&mut child, &bytes);
    let (stdout, stderr) = finish(&mut child, 127);
    assert!(stdout.is_empty());
    let mut prefix = b"orch: cannot execute ".to_vec();
    prefix.extend(program);
    prefix.extend(b": ");
    assert!(stderr.starts_with(&prefix));
    assert!(stderr.ends_with(b"\n"));
}
