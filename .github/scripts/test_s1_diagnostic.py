"""Synthetic tests for the remote_peers peer block of s1_diagnostic.py.

Run from the repository root: python3 -I .github/scripts/test_s1_diagnostic.py
"""

import contextlib
import importlib.util
import io
import json
from collections import Counter
from pathlib import Path
import sys
import unittest
from unittest import mock


sys.dont_write_bytecode = True
_SPEC = importlib.util.spec_from_file_location(
    "s1_diagnostic", Path(__file__).with_name("s1_diagnostic.py")
)
formatter = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(formatter)

SENTINEL = "SENTINEL-invented-9f3a"
NAME = "orch-cli::remote_peers$s02_invented"
LABEL = "orch-cli::remote_peers s02_invented"

# The block the fixture's own encoder test expects for hostile peer data.
BLOCK = [
    "S1PEER v1 begin peers=2",
    "S1PEER peer=0 role=controller owner=running",
    "S1PEER peer=0 link read=ok listen=none controller=none remotes=1 online=1 "
    "connecting=0 linked=1 backoff=0 busy=0 errors=1 agents=2 idle=1 instances=1",
    "S1PEER peer=0 log read=whole ended=switched_off,not_admitted,unknown "
    "round-failed=1 remote-read-failed=1 answer-lost=1 loop-lost=1",
    "S1PEER peer=0 tasks read=ok total=2 shown=2",
    "S1PEER peer=0 task=0 status=in_progress mirror=no exec=no assignee=remote "
    "attempts=1 runs=1 run-status=running skip=unknown",
    "S1PEER peer=0 task=1 status=unknown mirror=unknown exec=unknown assignee=local "
    "attempts=unknown runs=unknown run-status=unknown skip=unknown",
    "S1PEER peer=1 role=worker owner=running",
    "S1PEER peer=1 link read=ok listen=bound controller=connected remotes=0 online=0 "
    "connecting=0 linked=0 backoff=0 busy=0 errors=0 agents=0 idle=0 instances=0",
    "S1PEER peer=1 log read=tail ended=none round-failed=0 remote-read-failed=0 "
    "answer-lost=0 loop-lost=0",
    "S1PEER peer=1 tasks read=ok total=1 shown=1",
    "S1PEER peer=1 task=0 status=todo mirror=yes exec=yes assignee=local attempts=0 "
    "runs=0 run-status=none skip=unknown",
    "S1PEER v1 end",
]
ADMITTED = [
    "peers=2",
    *(line.removeprefix("S1PEER ") for line in BLOCK[1:-1]),
]


def output(block, before=(), after=()):
    return "\n".join([
        "running 1 test",
        "thread 's02_invented' (7) panicked at tests/remote_peers.rs:1:1:",
        "timed out waiting for delegated task done",
        "Elapsed 60s",
        *before,
        *block,
        *after,
        "note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace",
        "",
    ])


def printed(event, oversized=False):
    captured = io.StringIO()
    with contextlib.redirect_stdout(captured):
        formatter.show(event, Path.cwd(), frozenset(), set(), Counter(), oversized)
    return captured.getvalue()


def failed(stdout, name=NAME, **extra):
    return {"type": "test", "event": "failed", "name": name, "stdout": stdout, **extra}


def peer_lines(text, label=LABEL):
    prefix = f"PEERS {label} | "
    return [line.removeprefix(prefix) for line in text.splitlines()
            if line.startswith("PEERS ")]


def changed(index, line):
    block = list(BLOCK)
    block[index] = line
    return block


class PeerBlock(unittest.TestCase):
    def test_a_failure_prints_both_peers_and_every_shown_task(self):
        self.assertEqual(peer_lines(printed(failed(output(BLOCK)))), ADMITTED)

    def test_raw_multiline_text_around_the_block_is_never_printed(self):
        raw = (f"logs: {SENTINEL}", f"/srv/{SENTINEL}", f"KEY={SENTINEL}")
        text = printed(failed(output(BLOCK, before=raw, after=raw)))
        self.assertNotIn("SENTINEL", text)

    def test_an_ambiguous_or_malformed_block_prints_only_rejected(self):
        cases = {
            "sentinel appended to a line": changed(1, BLOCK[1] + " " + SENTINEL),
            "sentinel in a field": changed(
                1, f"S1PEER peer=0 role={SENTINEL} owner=running"),
            "unrelated line inside": BLOCK[:3] + [SENTINEL] + BLOCK[3:],
            "marked line outside": BLOCK + [f"S1PEER {SENTINEL}"],
            "marker inside other text": [f"{SENTINEL} S1PEER"] + BLOCK,
            "two blocks": BLOCK + BLOCK,
            "missing end": BLOCK[:-1],
            "marked line in place of the end": changed(
                len(BLOCK) - 1, f"S1PEER v1 end {SENTINEL}"),
            "missing task line": BLOCK[:5] + BLOCK[6:],
            "task ordinal out of order": changed(5, BLOCK[6]),
            "peer out of order": changed(1, BLOCK[7]),
            "too many peers": changed(0, "S1PEER v1 begin peers=5"),
            "fewer peers than announced": changed(0, "S1PEER v1 begin peers=3"),
            "three digit count": changed(
                3, BLOCK[3].replace("round-failed=1", "round-failed=100")),
            "too many round reasons": changed(
                3, BLOCK[3].replace("unknown", "unknown,unknown,unknown")),
            "unknown vocabulary": changed(
                5, BLOCK[5].replace("in_progress", "exfiltrate")),
            "non ascii digit": changed(
                5, BLOCK[5].replace("attempts=1", "attempts=\u0661")),
            "carriage return": changed(1, BLOCK[1] + "\r"),
            "oversized line": changed(1, BLOCK[1] + "a" * 100_000),
        }
        for case, block in cases.items():
            with self.subTest(case=case):
                self.assertEqual(
                    peer_lines(printed(failed(output(block)))), ["block=rejected"])

    def test_a_failure_without_a_block_says_it_is_absent(self):
        self.assertEqual(
            peer_lines(printed(failed(output([SENTINEL])))), ["block=absent"])

    def test_a_failure_without_captured_output_says_it_is_absent(self):
        self.assertEqual(peer_lines(printed(failed(None))), ["block=absent"])

    def test_a_passing_test_prints_no_peer_line(self):
        event = {"type": "test", "event": "ok", "name": NAME, "stdout": output(BLOCK)}
        self.assertEqual(printed(event), f"PASS {LABEL}\n")

    def test_a_time_limit_kill_prints_no_peer_line(self):
        event = failed(output(BLOCK), reason="time limit exceeded")
        self.assertEqual(peer_lines(printed(event)), [])

    def test_other_binaries_and_packages_print_no_peer_line(self):
        for name in (
            "orch-cli::daemon_lifecycle$s02_invented",
            "orch-daemon::remote_peers$s02_invented",
        ):
            with self.subTest(name=name):
                self.assertNotIn("PEERS", printed(failed(output(BLOCK), name=name)))

    def test_peer_lines_leave_the_failed_result_line_unchanged(self):
        with_block = printed(failed(output(BLOCK))).splitlines()[0]
        without_block = printed(failed(output([]))).splitlines()[0]
        self.assertEqual(with_block, without_block)


class Stream(unittest.TestCase):
    def run_stream(self, *events):
        stream = b"".join(json.dumps(event, separators=(",", ":")).encode() + b"\n"
                          for event in events)
        captured = io.StringIO()
        with mock.patch.object(sys, "stdin", mock.Mock(buffer=io.BytesIO(stream))), \
                mock.patch.object(formatter, "read_vocabulary", lambda _: frozenset()), \
                contextlib.redirect_stdout(captured):
            formatter.main()
        return captured.getvalue()

    def test_an_oversized_record_prints_only_that_the_block_was_oversized(self):
        # The collector recognises an oversized failure by this field order.
        event = {"type": "test", "event": "failed", "name": NAME, "exec_time": 1.0,
                 "stdout": SENTINEL * (formatter.MAX_RECORD // len(SENTINEL) + 1)}
        self.assertEqual(peer_lines(self.run_stream(event)), ["block=oversized"])

    def test_peer_lines_are_not_counted_as_results(self):
        passed = {"type": "test", "event": "ok",
                  "name": "orch-cli::remote_peers$s01_invented"}
        text = self.run_stream(failed(output(BLOCK)), passed)
        self.assertEqual(
            text.splitlines()[-1],
            "COLLECTOR announced=0 PASS=1 FAIL=1 TIMEOUT=0 SKIP=0 dropped=0 "
            "oversized=0 duplicate=0",
        )


if __name__ == "__main__":
    unittest.main()
