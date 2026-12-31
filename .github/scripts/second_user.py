"""Hosted Linux proof of filesystem and daemon refusal on one synthetic endpoint."""

import errno
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time


OWNER_UID = 1001
PEER_UID = 1002
# The frames below are those of a SQLite daemon, which `orch init` sets up on
# Linux and whose session front announces protocol 3:
# crates/orch-daemon/src/session.rs (`Server::joined`) and
# crates/orch-proto/src/v3/mod.rs (`PROTOCOL`).
PROTOCOL = 3
DEADLINE = 15
SHUTDOWN_DEADLINE = 15
REJECTION = "peer credential rejected"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def frame(value):
    return json.dumps(value).encode() + b"\n"


def send(pipe, value):
    pipe.write(frame(value))
    pipe.flush()


def receive(pipe):
    line = pipe.readline(65537)
    require(len(line) <= 65536 and line.endswith(b"\n"), "missing complete frame")
    return json.loads(line)


def unix_socket():
    connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    connection.settimeout(DEADLINE)
    return connection


def expect(pipe, value):
    actual = receive(pipe)
    require(actual == value, f"expected {value!r}, got {actual!r}")


def foreign_peer():
    send(sys.stdout.buffer, {"uid": os.geteuid(), "pid": os.getpid()})
    for stage in ("filesystem", "silent", "hello"):
        request = receive(sys.stdin.buffer)
        require(request["stage"] == stage, f"unexpected stage: {request['stage']}")
        with unix_socket() as connection:
            try:
                connection.connect(request["socket"])
            except OSError as error:
                if stage != "filesystem" or error.errno != errno.EACCES:
                    raise
                send(sys.stdout.buffer, "EACCES")
                continue
            require(stage != "filesystem", "foreign connect passed deployed modes")
            if stage == "hello":
                connection.sendall(frame(request["hello"]))
                send(sys.stdout.buffer, "complete hello sent")
            try:
                reply = connection.recv(1)
                reset = False
            except ConnectionResetError:
                # Linux reports reset when an accepted stream is dropped with
                # unread input. Still require an actual zero-byte read at EOF.
                require(stage == "hello", "reset on silent connection")
                reset = True
                reply = connection.recv(1)
            require(reply == b"", f"{stage}: received a response byte")
            send(sys.stdout.buffer, {"eof": True, "reset": reset})


def wait_until(predicate, description, daemon):
    deadline = time.monotonic() + DEADLINE
    while time.monotonic() < deadline and daemon.poll() is None:
        if predicate():
            return
        time.sleep(0.02)
    raise RuntimeError(f"daemon {daemon.pid}: {description} (exit={daemon.poll()})")


def owner_control(endpoint, hello, title, expected):
    with unix_socket() as connection:
        connection.connect(str(endpoint))
        with connection.makefile("rb") as responses:
            connection.sendall(frame(hello))
            # crates/orch-proto/src/handshake.rs (`Welcome`).
            welcome = receive(responses)["welcome"]
            require(welcome["compatible"] and welcome["protocol"] == PROTOCOL, "owner welcome")

            # Request: crates/orch-proto/src/v3/request.rs (`RequestFrame3`), where
            # `key` is a frame member and never an argument. Terminal frame:
            # crates/orch-proto/src/v3/response.rs (`OkFrame3`).
            def call(request_id, op, args, **members):
                request = {"id": request_id, **members, "req": {"op": op, "args": args}}
                connection.sendall(frame(request))
                response = receive(responses)
                require(response.get("id") == request_id and "ok" in response, repr(response))
                return response["ok"]

            # crates/orch-proto/src/v3/daemon_status.rs (`DaemonStatus3`).
            status = call(1, "daemon.status", {})
            require(status["dispatch"]["dispatch_on"] is False, "dispatch must be off")
            # A change carries a request key, as the client sends it
            # (crates/orch-client/src/protocol3/task_change.rs). Its form is in
            # crates/orch-proto/src/v3/key.rs: at least 16 of A-Z a-z 0-9 _ -.
            created = call(2, "task.create", {"title": title}, key=f"second-user-create-{title}")
            require(created["title"] == title, "owner create")
            # A list is one page: crates/orch-proto/src/v3/page.rs (`Page`).
            page = call(3, "task.list", {})
            require("next_cursor" not in page, "owner task list is one page")
            require(sorted(task["title"] for task in page["items"]) == expected, "owner task list")


def widen_disposable_socket_access(root, endpoint):
    # Search-only access to the enclosing directories and connect-only
    # access to this socket. The project, home and daemon log stay private.
    endpoint.chmod(0o602)
    endpoint.parent.chmod(0o711)
    root.chmod(0o711)


def exercise(root, endpoint, hello, daemon, log, peer_in, peer_out):
    peer = receive(peer_out)
    require(peer["uid"] == PEER_UID and peer["pid"] > 0, "second account identity")
    peer_fields = rf"\bpeer_uid=Some\({PEER_UID}\).*\bpeer_pid=Some\({peer['pid']}\)(?:\s|$)"

    def refusals(expected):
        lines = [line for line in log.read_text().splitlines() if REJECTION in line]
        require(len(lines) <= expected, f"unexpected refusal lines: {lines!r}")
        require(all(re.search(peer_fields, line) for line in lines), "unexpected logged peer")
        return lines

    require(stat.S_IMODE(endpoint.parent.stat().st_mode) == 0o700, "deployed directory mode")
    meta = endpoint.lstat()
    require(stat.S_ISSOCK(meta.st_mode) and meta.st_uid == OWNER_UID, "owner's socket")
    require(stat.S_IMODE(meta.st_mode) == 0o600, "deployed socket mode")
    owner_control(endpoint, hello, "owner-1", ["owner-1"])
    send(peer_in, {"stage": "filesystem", "socket": str(endpoint)})
    expect(peer_out, "EACCES")
    refusals(0)
    print("Stage A: owner served, foreign connect EACCES, no credential refusal",
          file=sys.stderr, flush=True)

    widen_disposable_socket_access(root, endpoint)
    send(peer_in, {"stage": "silent", "socket": str(endpoint)})
    expect(peer_out, {"eof": True, "reset": False})
    wait_until(lambda: len(refusals(1)) == 1, "silent peer refusal missing", daemon)
    print("Stage B silent: connected, zero bytes, EOF", file=sys.stderr, flush=True)

    # Queue the complete hello before the listener can accept and close the
    # stream. Otherwise a correct daemon can beat sendall and yield EPIPE.
    daemon.send_signal(signal.SIGSTOP)
    try:
        wait_until(
            lambda: os.waitid(os.P_PID, daemon.pid, os.WSTOPPED | os.WNOHANG) is not None,
            "daemon did not stop before queuing hello",
            daemon,
        )
        send(peer_in, {"stage": "hello", "socket": str(endpoint), "hello": hello})
        expect(peer_out, "complete hello sent")
    finally:
        daemon.send_signal(signal.SIGCONT)
    outcome = receive(peer_out)
    require(outcome in ({"eof": True, "reset": False}, {"eof": True, "reset": True}), repr(outcome))
    wait_until(lambda: len(refusals(2)) == 2, "hello peer refusal missing", daemon)
    print(f"Stage B hello: connected, complete hello sent, zero bytes, EOF, reset={outcome['reset']}",
          file=sys.stderr)
    owner_control(endpoint, hello, "owner-2", ["owner-1", "owner-2"])
    final = endpoint.lstat()
    require((final.st_dev, final.st_ino) == (meta.st_dev, meta.st_ino), "endpoint replaced")
    require(daemon.poll() is None, "daemon exited before final owner control")
    for line in refusals(2):
        print(line, file=sys.stderr)
    print("Stage B: owner served after both refusals on the same daemon", file=sys.stderr)


class ProofSignals:
    def __init__(self):
        self.raise_immediately = False
        self.error = None

    def __call__(self, signum, _frame):
        if self.error is None:
            self.error = RuntimeError(f"proof interrupted by signal {signum}")
            # Preserve an error already being handled while the owner unwinds.
            if self.raise_immediately and sys.exception() is None:
                raise self.error

    def check(self):
        if self.error is not None:
            raise self.error


def stop_daemon(daemon):
    if daemon.poll() is None:
        daemon.terminate()
        # An interruption can land while the hello check has the daemon stopped.
        daemon.send_signal(signal.SIGCONT)
    try:
        status = daemon.wait(timeout=SHUTDOWN_DEADLINE)
    except subprocess.TimeoutExpired:
        daemon.kill()
        daemon.wait(timeout=SHUTDOWN_DEADLINE)
        raise RuntimeError("daemon shutdown timed out and required SIGKILL") from None
    require(status == 0, f"daemon exited with status {status}")


def owner(binary, peer_in, peer_out, signals):
    binary = Path(binary).resolve(strict=True)
    with binary.open("rb") as artifact:
        print(f"orch sha256={hashlib.file_digest(artifact, 'sha256').hexdigest()}",
              file=sys.stderr, flush=True)
    root = Path(tempfile.mkdtemp(prefix="orch-peer-", dir="/tmp"))
    daemon = None
    try:
        project = root / "project"
        home = root / "home"
        for directory in (project, home):
            directory.mkdir(mode=0o700)
        endpoint = root / "endpoint" / "orch.sock"
        env = {
            "PATH": "/usr/bin:/bin",
            "HOME": str(home),
            "TMPDIR": str(home),
            "XDG_CONFIG_HOME": str(home),
            "ORCHESTRY_GLOBAL_CONFIG_PATH": str(home / "global.yml"),
            "ORCH_PROJECT_ROOT": str(project),
            "ORCH_SOCKET": str(endpoint),
            "NO_COLOR": "1",
            "RUST_LOG": "orch_daemon=debug",
        }
        options = {"cwd": project, "env": env, "stdin": subprocess.DEVNULL}
        signals.check()
        subprocess.run([binary, "init", "--name", "second-user-proof", "--adapter", "shell"],
                       check=True, timeout=DEADLINE, stdout=sys.stderr, **options)
        signals.check()
        version = subprocess.check_output([binary, "--version"], timeout=DEADLINE, **options)
        metadata = (project / ".orchestry").stat()
        # crates/orch-proto/src/handshake.rs (`HelloFrame`, `Hello::session`). The
        # owner and the second account send these same bytes.
        hello = {"hello": {
            "protocol": PROTOCOL, "binary": version.decode().strip(),
            "project_root": {"utf8": str(project)},
            "project_id": {"dev": metadata.st_dev, "ino": metadata.st_ino},
            "intent": "session", "caller": {"kind": "cli"}, "mode": "normal",
        }}
        log = home / "daemon.log"
        ready = home / "daemon.stdout"
        signals.check()
        # Record signals until Popen returns and the parent owns the child handle.
        with ready.open("wb") as stdout, log.open("wb") as stderr:
            daemon = subprocess.Popen([binary, "daemon", "start"], stdout=stdout, stderr=stderr,
                                      **options)
        signals.raise_immediately = True
        try:
            signals.check()
            wait_until(lambda: f"listening {endpoint}" in ready.read_text().splitlines(),
                       "listener not ready", daemon)
            print(f"daemon pid={daemon.pid}, owner uid={os.geteuid()}, peer uid={PEER_UID}",
                  file=sys.stderr, flush=True)
            exercise(root, endpoint, hello, daemon, log, peer_in, peer_out)
            signals.raise_immediately = False
        except Exception as error:
            try:
                print(log.read_text(), file=sys.stderr)
            except OSError as diagnostic_error:
                error.add_note(f"daemon log unavailable: {diagnostic_error}")
            raise
    finally:
        signals.raise_immediately = False
        signal.alarm(0)
        original = sys.exception()
        try:
            try:
                if daemon is not None:
                    stop_daemon(daemon)
            finally:
                if daemon is None or daemon.returncode is not None:
                    shutil.rmtree(root)
                else:
                    print(f"daemon reap unconfirmed, retaining fixture: {root}", file=sys.stderr)
        except Exception as cleanup_error:
            if original is not None:
                original.add_note(f"daemon cleanup: {cleanup_error}")
            elif signals.error is not None:
                signals.error.add_note(f"daemon cleanup: {cleanup_error}")
                signals.check()
            else:
                raise
    signals.check()


def main():
    if sys.argv[1:] == ["peer"]:
        required_uid, required_gid = PEER_UID, 65534
    elif len(sys.argv) == 3 and sys.argv[1] == "owner":
        required_uid = required_gid = OWNER_UID
    else:
        raise RuntimeError("expected peer or owner with a freshly built orch binary")
    require(os.getresuid() == (required_uid,) * 3, "wrong user identity")
    require(os.getresgid() == (required_gid,) * 3 and not os.getgroups(), "wrong group identity")
    signals = ProofSignals()
    for signum in (signal.SIGALRM, signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, signals)
    signal.alarm(120)
    if required_uid == PEER_UID:
        signals.raise_immediately = True
        signals.check()
        foreign_peer()
        signals.check()
    else:
        owner(sys.argv[2], sys.stdout.buffer, sys.stdin.buffer, signals)


if __name__ == "__main__":
    main()
