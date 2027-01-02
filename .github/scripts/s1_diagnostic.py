"""Print only safe outcomes from the pinned nextest JSON stream for draft #1664."""

from collections import Counter
import json
import math
from pathlib import Path
import re
import subprocess
import sys


MAX_RECORD = 256 * 1024
MAX_IDENTITIES = 32_768
IDENTITY = re.compile(
    r"(orch-(?:core|infra|engine|client|daemon|cli))::"
    r"([A-Za-z0-9_-]{1,96})\$([A-Za-z0-9_:#-]{1,256})"
)
# In the pinned format, an output-bearing failure begins with this prefix.
# A timeout is a short record with a reason and no stdout field.
OUTPUT_FAILURE = re.compile(
    rb'^\{"type":"test","event":"failed","name":"([^"]{1,390})",'
    rb'"exec_time":[0-9.eE+-]{1,32},"stdout":"'
)
PANIC = re.compile(
    r"^thread '[^'\r\n]{1,256}'(?: \([0-9]{1,12}\))? panicked at "
    r"([A-Za-z0-9_./-]{1,384}\.rs):([1-9][0-9]{0,6}):[0-9]{1,6}:\r?$",
    re.MULTILINE,
)
# Preserve the fixed categories while filtering the detail of each panic.
SAFE_CATEGORIES = {
    "assertion \x60left == right\x60 failed": "assertion-equal",
    "assertion \x60left != right\x60 failed": "assertion-not-equal",
    "build the fixture with cargo build -p orch-cli --bin orch": "fixture-binary",
    "build actual bootstrap with cargo build -p orch-cli --bin orch": "fixture-binary",
    "create the private child root": "fixture-root",
    "fixture orch init failed": "fixture-init",
    "run fixture orch init": "fixture-init",
    "daemon did not become ready": "daemon-ready",
    "daemon failed to start": "daemon-start",
    "wait for the daemon child": "daemon-wait",
}

# These are the spellings written by the pinned harnesses. In particular, the
# structured code is ErrorCode's Debug variant name, not its wire spelling.
SUBPROCESS_HARNESS = "crates/orch-cli/tests/common/daemon.rs"
TUI_HARNESS = "crates/orch-cli/tests/tui_support/mod.rs"
STARTUP_FORMS = {
    SUBPROCESS_HARNESS: {
        "test daemon exited before readiness": "daemon-start",
        "test daemon not ready within 30s": "daemon-ready",
        "could not check test daemon readiness": "daemon-wait",
    },
    TUI_HARNESS: {"could not start the test daemon": "daemon-start"},
}
CHILD_EXIT = re.compile(r"0|[1-9][0-9]{0,2}")
FRONTEND_FIXTURE = "crates/orch-cli/tests/daemon_support/frontends.rs"
FIXTURE_TREE_HEADER = re.compile(r"fixture tree changed: (project|data|sockets)")
FIXTURE_TREE_ENTRY = re.compile(
    r'fixture entry: "([A-Za-z0-9_./-]{1,128})" (-|0|[1-9][0-9]{0,19}) (-|0|[1-9][0-9]{0,19})'
)
# Only literal names from this invented fixture may bypass the path redactor.
FIXTURE_TREE_NAMES = frozenset({
    ".orch-project", ".orchestry", ".orchestry/daemon.json",
    "blobs", "home", "one-byte-control", "orch.db", "orch.db-journal",
    "orch.db-shm", "orch.db-wal", "orch.lock", "run", "run/daemon.json",
    "run/orch.sock", "s",
})
STARTUP_CODES = frozenset({
    "General", "InvalidArguments", "NotInitialized", "LockConflict",
    "AgentAdapter", "Workspace", "NotFound", "Conflict", "NotPermitted",
    "Overloaded", "ShuttingDown", "Unimplemented", "StaleRevision",
    "QuotaExceeded", "StorageUnavailable", "SnapshotExpired",
})
MAX_DETAIL = 200
HARNESS_DETAIL_LIMIT = 160
CLI_TRANSCRIPT_SITES = {
    "crates/orch-cli/tests/org_templates.rs": "stdout:",
    "crates/orch-cli/tests/task_attach.rs": "stdout: ",
    "crates/orch-cli/tests/update_patch.rs": "stdout: ",
}
PANIC_BACKTRACE_NOTE = "note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"
WITHHELD = "<x>"
SOURCE_WORDS = re.compile(rb"[A-Za-z]+")
RUST_PATHSPEC = ":(glob)crates/**/*.rs"
SAFE_PUNCTUATION = " .,:;()'_\x60-"
DETAIL_TOKEN = re.compile(r"[ .,:;()'_\x60\-]+|[^ .,:;()'_\x60\-]+")
# LF and CRLF delimit physical lines. A bare CR, NEL, LS or PS can interrupt
# a field within one such line. Never resume reading it after that break.
INTERRUPTION = re.compile(r"[\r\x85\u2028\u2029]")
AMBIGUOUS_DETAIL = re.compile(
    r"[=/\\<>@\x00-\x1f\x7f-\x9f\u2028\u2029]|[A-Za-z0-9]\.[A-Za-z0-9]"
)
OPAQUE_CHUNK = re.compile(
    r"(?:^|[^A-Za-z0-9])(?=[0-9A-Fa-f:]*[0-9A-Fa-f])"
    r"[0-9A-Fa-f]*:[0-9A-Fa-f]*:[0-9A-Fa-f]*(?=[^A-Za-z0-9]|$)|"
    r"\b[0-9]+:[0-9]+\b|"
    r"\b(?=[A-Za-z0-9_]*[A-Za-z])(?=[A-Za-z0-9_]*[0-9])[A-Za-z0-9_]+\b"
)
DETAIL_CHUNK = re.compile(r" +|[^ ]+")
WORD = re.compile(r"[A-Za-z]{2,24}")
NUMBER = re.compile(r"[0-9]{1,3}")
# Either harness can stop at the first slash in Display. Only these whole,
# exact shapes establish an operation without lifting any dynamic prefix.
STARTUP_PATH_LABELS = {
    "the project lock .orchestry<path>": "the project lock <x>",
    "read <path>": "read <x>",
    "create <path>": "create <x>",
}
AGENT_CONTEXT_DETAIL = (
    "Refusing to start the orch daemon from an agent context "
    "(ORCH_TASK_ID or ORCH_AGENT_ID is set). The owner starts the daemon; "
    "pass --from-agent only if the owner deliberately intends this."
)


def read_vocabulary(repo):
    # Read the public source blobs from the checkout's commit. Untracked
    # files, working-tree changes and symlink targets cannot add words.
    try:
        result = subprocess.run(
            ["git", "grep", "--no-color", "-a", "-h", "-o", "-E",
             "[A-Za-z]+", "HEAD", "--", RUST_PATHSPEC],
            cwd=repo, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            check=False,
        )
    except OSError:
        return frozenset()
    if result.returncode != 0:
        return frozenset()
    return frozenset(
        word.decode("ascii") for word in result.stdout.split(b"\n")
        if 2 <= len(word) <= 24 and SOURCE_WORDS.fullmatch(word)
    )


def sanitize(line, vocabulary):
    # Whitespace cannot establish the bounds of a path or assignment. Check
    # the entire field before cutting it so a late marker cannot expose a prefix.
    if AMBIGUOUS_DETAIL.search(line):
        return WITHHELD
    if len(line) > MAX_DETAIL and line[MAX_DETAIL - 1] != " " and line[MAX_DETAIL] != " ":
        return WITHHELD
    tokens = []
    for chunk in DETAIL_CHUNK.findall(line[:MAX_DETAIL]):
        if OPAQUE_CHUNK.search(chunk):
            tokens.append(WITHHELD)
            continue
        for token in DETAIL_TOKEN.findall(chunk):
            if WORD.fullmatch(token):
                tokens.append(token if token in vocabulary else WITHHELD)
            elif NUMBER.fullmatch(token) or all(c in SAFE_PUNCTUATION for c in token):
                tokens.append(token)
            else:
                tokens.append(WITHHELD)
    return re.sub(r"<x>(?: *<x>)+", WITHHELD, "".join(tokens)).strip() or WITHHELD


def closed_startup_message(message):
    # A final inner parenthesis is not the envelope terminator. Withhold an
    # unbalanced payload, while retaining any metadata already delimited.
    if not message.endswith(")"):
        return None
    depth = 0
    for char in message[:-1]:
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth < 0:
                return None
    return message[:-1] if depth == 0 else None


def startup_detail(site, first_line, vocabulary):
    interruption = INTERRUPTION.search(first_line)
    line = first_line[:interruption.start()] if interruption else first_line
    form, opener, fields = line.partition(" (")
    category = STARTUP_FORMS.get(site, {}).get(form)
    if not opener or category is None:
        return None

    status, code_marker, tail = fields.partition(", error CODE: ")
    code, detail_marker, message = tail.partition(", first error: ")
    detail = ""
    status = status.removeprefix("exit status: ") if status.startswith("exit status: ") else ""
    if code_marker and (status == "unavailable" or (
        site == SUBPROCESS_HARNESS and form == "test daemon exited before readiness"
        and CHILD_EXIT.fullmatch(status) and int(status) <= 255
    )):
        detail += f" | child_exit={status}"
    if detail_marker and (code in STARTUP_CODES or code == "unavailable"):
        detail += f" | code={code}"

    safe_message = WITHHELD
    message = closed_startup_message(message) if detail_marker and not interruption else None
    if message is not None:
        if message in STARTUP_PATH_LABELS:
            safe_message = STARTUP_PATH_LABELS[message]
        elif len(message) < HARNESS_DETAIL_LIMIT or message == AGENT_CONTEXT_DETAIL[:HARNESS_DETAIL_LIMIT]:
            safe_message = sanitize(message, vocabulary)
    return category, detail + f" | first_error={safe_message}"


def physical_line(output):
    line, newline, remaining = output.partition("\n")
    return (line.removesuffix("\r") if newline else line), remaining


def cli_error(site, first_line, remaining, vocabulary):
    stdout_label = CLI_TRANSCRIPT_SITES.get(site)
    if stdout_label is None or INTERRUPTION.search(first_line):
        return ""
    if not re.search(r" exited Some\([0-9]{1,3}\)$", first_line):
        return ""
    stdout, remaining = physical_line(remaining)
    separate = stdout_label == "stdout:"
    if not stdout.startswith(stdout_label) or (separate and stdout != stdout_label):
        return ""
    if INTERRUPTION.search(stdout):
        return ""

    found_stderr = False
    error = None
    for match in re.finditer(r"^[^\n]*(?:\n|$)", remaining, re.MULTILINE):
        raw = match[0]
        if not raw:
            break
        line, _ = physical_line(raw)
        if INTERRUPTION.search(line):
            return ""
        if line.startswith(("note:", "stack backtrace:", "thread '")):
            # Accept only the single terminal note. A marker in captured stdout
            # could otherwise hide the actual stderr label later in the record.
            if line == PANIC_BACKTRACE_NOTE and match.end() == len(remaining):
                break
            return ""
        if line.startswith("stderr:"):
            if found_stderr:
                return ""
            found_stderr = True
            if separate and line == "stderr:":
                continue
            if separate or not line.startswith("stderr: "):
                return ""
            line = line[len("stderr: "):]
        elif not found_stderr or error is not None:
            continue
        elif raw == "\r\n":
            # The pinned Linux panic hook appends LF after its message. An
            # empty stderr field therefore ends at a bare LF, not a CRLF.
            continue

        candidate = line.lstrip(" ")
        for prefix in ("Error: ", "error: ", "✕ ", "x "):
            if candidate.startswith(prefix) and candidate[len(prefix):].strip():
                error = candidate
                break
        if error is None:
            return ""
    return " | cli_error=" + sanitize(error, vocabulary) if error is not None else ""


def panic_summary(output, package, repo, vocabulary):
    if not isinstance(output, str):
        return "-", "failure-detail-unavailable", ""
    match = PANIC.search(output)
    if match is None:
        return "-", "failure-detail-unavailable", ""
    source, number = match.groups()
    path = Path(source)
    if not path.is_absolute() and path.parts[0] in ("src", "tests"):
        path = Path("crates") / package / path
    declared_path = repo / path
    location = "-"
    try:
        path = declared_path.resolve().relative_to(repo)
        if (
            ".." not in Path(source).parts
            and re.fullmatch(r"crates/[A-Za-z0-9_./-]{1,240}\.rs", path.as_posix())
            and (repo / path).is_file()
        ):
            location = f"{path}:{number}"
    except (OSError, ValueError, RuntimeError):
        pass

    first_line, remaining = physical_line(output[match.end():].removeprefix("\n"))
    if location != "-" and package == "orch-cli" and declared_path == repo / path:
        detail = startup_detail(path.as_posix(), first_line, vocabulary)
        if detail is not None:
            category, fields = detail
            return location, category, fields
    category = "panic"
    comparison = ""
    for message, known_category in SAFE_CATEGORIES.items():
        if first_line == message or first_line.startswith(message + ": "):
            category = known_category
            if category in ("assertion-equal", "assertion-not-equal"):
                comparison = message
            break
    if comparison:
        suffix = first_line[len(comparison):]
        rendered = comparison + (": " + sanitize(suffix[2:], vocabulary) if suffix else "")
    else:
        rendered = sanitize(first_line, vocabulary)
    detail = f" | panic={rendered}"
    if category == "assertion-equal" and not INTERRUPTION.search(first_line):
        # A continuation can hide a label. Only the adjacent pair is evidence
        # of a one-line layout. Do not search arbitrary continuation text.
        left, remaining = physical_line(remaining)
        right, _ = physical_line(remaining)
        left = left.lstrip(" ")
        right = right.lstrip(" ")
        if left.startswith("left:") and right.startswith("right:"):
            # Fixed comparisons only. Never print captured run or frame data.
            if location.endswith(("/served_1591.rs:644", "/done_removal.rs:1700", "/served_1591.rs:192")):
                for a, b in [
                    ("Failed", "Cancelled"),
                    ("(1, Done)", "(0, Review)"),
                    ("NativeShutdown { completed: 1, failed: 0, restart_remaining: 0, workspace_outstanding: [] }",
                     "NativeShutdown { completed: 0, failed: 1, restart_remaining: 0, workspace_outstanding: [] }"),
                ]:
                    if (left, right) == ("left: " + a, "right: " + b):
                        detail += f" | confirmed={a} vs {b}"
            detail += f" | left={sanitize(left[5:], vocabulary)}"
            detail += f" | right={sanitize(right[6:], vocabulary)}"
    if category == "panic" and location != "-" and package == "orch-cli" and declared_path == repo / path:
        detail += cli_error(path.as_posix(), first_line, remaining, vocabulary)
    return location, category, detail


def fixture_tree_detail(output):
    match = PANIC.search(output)
    if match is None:
        return ""
    header, rest = physical_line(output[match.end():].removeprefix("\n"))
    tree = FIXTURE_TREE_HEADER.fullmatch(header)
    if tree is None:
        return ""
    entries = []
    for _ in range(32):
        line, rest = physical_line(rest)
        if not line.startswith("fixture entry: "):
            break
        entry = FIXTURE_TREE_ENTRY.fullmatch(line)
        if entry is None:
            entries.append(WITHHELD)
            continue
        name, before, after = entry.groups()
        entries.append(f"{name if name in FIXTURE_TREE_NAMES else WITHHELD} {before} {after}")
    if not entries:
        return ""
    return f" | fixture_tree={tree[1]} | entries=" + ", ".join(entries)


def cutoff_detail(output):
    match = PANIC.search(output)
    if match is None:
        return ""
    line, rest = physical_line(output[match.end():].removeprefix("\n"))
    reason, _ = physical_line(rest)
    if reason != "EOF by outcome + reply bound with teardown held: Elapsed(())":
        return ""
    parts = line.split(" | ", 129)
    if not 2 <= len(parts) <= 129 or parts.pop() != "new-1 omitted=0":
        return ""
    duration = r"[0-9]{1,5}(?:\.[0-9]{1,9})?(?:ns|µs|ms|s)"
    names = (
        "cutoff selected", "session selected", "retained minimum", "installed minimum",
        "cutoff poll", "deadline poll", "deadline wake", "deadline already elapsed on poll",
        "watch change received", "watch closed", "server duplex destroyed", "first blocked write",
        "watchdog armed", "read pending", "read EOF", "read I/O error", "watchdog poll",
        "watchdog task wake", "watchdog returned EOF", "watchdog returned I/O error",
        "watchdog elapsed", "blocked write acknowledgement failed", "early outcome check failed",
        "destruction not observed under hold",
    )
    row = re.compile(
        rf"new-1 ([0-9]{{3}}) \+({duration}) ({'|'.join(names)}) "
        rf"deadline=(?:None|Some\(({duration})\))"
    )
    result = []
    for index, part in enumerate(parts):
        event = row.fullmatch(part)
        if not event or event[1] != f"{index:03}":
            return ""
        deadline = f" by +{event[4]}" if event[4] else ""
        result.append(f" | +{event[2]} {event[3]}{deadline}")
    return "".join(result)


# The closed grammar of the remote_peers fixture's peer block. Only fixed words,
# small counts and synthetic ordinals match, so no line can carry project,
# daemon or environment text.
PEER_MARK = "S1PEER"
PEER_BEGIN = re.compile(r"S1PEER v1 begin peers=([1-4])")
PEER_END = "S1PEER v1 end"
_COUNT = r"[0-9]{1,2}"
_WHY = r"(?:failed|timeout|invalid)"
_PRESENCE = r"(?:none|unknown|%s)"
_ENDED = (
    r"(?:ownership_lost|shutting_down|interrupted|switched_off|not_admitted|"
    r"switch_unreadable|disk_floor|disk_unavailable|seat_mismatch|unknown)"
)
_TASK_STATUS = r"(?:todo|in_progress|retrying|review|done|failed|cancelled|unknown)"
_RUN_STATUS = r"(?:preparing|running|succeeded|failed|timed_out|cancelled|unknown)"
_TRI = r"(?:yes|no|unknown)"
PEER_HEAD = re.compile(
    r"role=(?:controller|worker|other) "
    r"owner=(?:running|exit-zero|exit-nonzero|signaled|absent|unknown)"
)
PEER_LINK = re.compile(
    rf"link read=(?:{_WHY}|ok listen={_PRESENCE % 'bound'} "
    rf"controller={_PRESENCE % 'connected'} "
    + " ".join(
        f"{field}={_COUNT}" for field in (
            "remotes", "online", "connecting", "linked", "backoff", "busy",
            "errors", "agents", "idle", "instances",
        )
    )
    + ")"
)
PEER_LOG = re.compile(
    rf"log read=(?:unavailable|(?:whole|tail) ended=(?:none|{_ENDED}(?:,{_ENDED}){{0,3}}) "
    rf"round-failed={_COUNT} remote-read-failed={_COUNT} answer-lost={_COUNT} "
    rf"loop-lost={_COUNT})"
)
PEER_TASKS = re.compile(
    rf"tasks read=(?:{_WHY}|ok total=[0-9]{{1,3}} shown=([0-6]))"
)
PEER_TASK = re.compile(
    rf"task=([0-5]) status={_TASK_STATUS} mirror={_TRI} exec={_TRI} "
    rf"assignee=(?:none|local|remote|unknown) attempts=(?:{_COUNT}|unknown) "
    rf"runs=(?:{_COUNT}|unknown) "
    rf"run-status=(?:none|{_RUN_STATUS}(?:,{_RUN_STATUS}){{0,2}}) skip=unknown"
)


def parse_peer_block(lines, start):
    """Return the admitted bodies and the index of the end line, or None."""
    begin = PEER_BEGIN.fullmatch(lines[start])
    if begin is None:
        return None
    peers = int(begin[1])
    bodies = [f"peers={peers}"]
    position = start + 1

    def take(peer, grammar):
        nonlocal position
        prefix = f"{PEER_MARK} peer={peer} "
        if position >= len(lines) or not lines[position].startswith(prefix):
            return None
        match = grammar.fullmatch(lines[position][len(prefix):])
        if match is not None:
            bodies.append(f"peer={peer} {match[0]}")
            position += 1
        return match

    for peer in range(peers):
        if not all(take(peer, grammar) for grammar in (PEER_HEAD, PEER_LINK, PEER_LOG)):
            return None
        tasks = take(peer, PEER_TASKS)
        if tasks is None:
            return None
        for ordinal in range(int(tasks[1] or 0)):
            task = take(peer, PEER_TASK)
            if task is None or int(task[1]) != ordinal:
                return None
    if position >= len(lines) or lines[position] != PEER_END:
        return None
    return bodies, position


def peer_report(output):
    # Exactly one complete, contiguous block, and no other line naming the mark.
    # Anything else is ambiguous and nothing from it is printed.
    if not isinstance(output, str):
        return ["block=absent"]
    lines = output.split("\n")
    marked = [index for index, line in enumerate(lines) if PEER_MARK in line]
    if not marked:
        return ["block=absent"]
    parsed = parse_peer_block(lines, marked[0])
    if parsed is None or marked != list(range(marked[0], parsed[1] + 1)):
        return ["block=rejected"]
    return parsed[0]


def show(event, repo, vocabulary, seen, counts, oversized=False):
    kind, outcome = event.get("type"), event.get("event")
    if kind == "suite" and outcome == "started":
        announced = event.get("test_count")
        if type(announced) is int and 0 <= announced <= MAX_IDENTITIES:
            counts["announced"] += announced
        else:
            counts["dropped"] += 1
        return
    if kind != "test" or outcome not in ("ok", "failed", "ignored"):
        return

    name = event.get("name")
    identity = IDENTITY.fullmatch(name) if isinstance(name, str) else None
    if identity is None:
        counts["dropped"] += 1
        return
    if name in seen:
        counts["duplicate"] += 1
        return
    if len(seen) >= MAX_IDENTITIES:
        counts["dropped"] += 1
        return
    seen.add(name)

    package, binary, test = identity.groups()
    label = f"{package}::{binary} {test}"
    status = {"ok": "PASS", "failed": "FAIL", "ignored": "SKIP"}[outcome]
    if status == "FAIL" and event.get("reason") == "time limit exceeded":
        status = "TIMEOUT"
    counts[status] += 1

    elapsed = event.get("exec_time")
    timing = ""
    if type(elapsed) in (int, float) and 0 <= elapsed <= 10800 and math.isfinite(elapsed):
        timing = f" [{elapsed:.3f}s]"
    if status in ("PASS", "SKIP"):
        print(f"{status}{timing} {label}")
        return

    location = "-"
    detail = ""
    if status == "TIMEOUT":
        category = "test-time-limit"
    elif oversized:
        category = "oversized-output"
    else:
        location, category, detail = panic_summary(event.get("stdout"), package, repo, vocabulary)
        if (
            package == "orch-cli"
            and binary == "daemon_nodaemon_matrix"
            and location.rpartition(":")[0] == FRONTEND_FIXTURE
        ):
            detail += fixture_tree_detail(event["stdout"])
        if (
            name == (
                "orch-daemon::orch_daemon$composition::tests::joined_host::"
                "early_stop_outcome_cuts_backpressure_before_teardown"
            )
            and category == "panic"
            and location == "crates/orch-daemon/src/composition.rs:8104"
        ):
            detail += cutoff_detail(event["stdout"])
    # The pinned libtest-json-plus stream has no per-test process exit code.
    print(
        f"{status}{timing} {label} | exit=unavailable | category={category} | site={location}{detail}"
    )
    if status == "FAIL" and (package, binary) == ("orch-cli", "remote_peers"):
        report = ["block=oversized"] if oversized else peer_report(event.get("stdout"))
        for body in report:
            print(f"PEERS {label} | {body}")


def main():
    repo = Path.cwd().resolve()
    vocabulary = read_vocabulary(repo)
    stream = sys.stdin.buffer
    seen = set()
    counts = Counter()
    while record := stream.readline(MAX_RECORD + 1):
        if len(record) > MAX_RECORD:
            counts["oversized"] += 1
            match = OUTPUT_FAILURE.match(record)
            while record and not record.endswith(b"\n"):
                record = stream.readline(MAX_RECORD + 1)
            if match is None or not record:
                counts["dropped"] += 1
                continue
            show({"type": "test", "event": "failed",
                  "name": match[1].decode("ascii", errors="replace")}, repo, vocabulary, seen, counts,
                 oversized=True)
            continue
        if not record.endswith(b"\n"):
            counts["dropped"] += 1
            break
        try:
            event = json.loads(record)
        except (ValueError, RecursionError):
            counts["dropped"] += 1
            continue
        if not isinstance(event, dict):
            counts["dropped"] += 1
            continue
        show(event, repo, vocabulary, seen, counts)

    summary = ("announced", "PASS", "FAIL", "TIMEOUT", "SKIP", "dropped", "oversized", "duplicate")
    print("COLLECTOR " + " ".join(f"{field}={counts[field]}" for field in summary))


if __name__ == "__main__":
    main()
