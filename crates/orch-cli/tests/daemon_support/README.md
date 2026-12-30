# Daemon fixture cleanup

Normal exit and panic use the existing Rust child and tmux drop guards. On Linux,
each `Sandbox` and socket-backed skew `Scene` also arms a Python watchdog before
frontends launch. Python runs with `-I -S` and a cleared environment. This is test
support only; the product daemon retains its independent lifetime.

The test holds the sole write end of a close-on-exec pipe. EOF tells the watchdog
that its fixture was dropped or its test process died, including SIGKILL. A stopped
but live test keeps the pipe open. This avoids polling a parent PID that can be
reused or remain a zombie. Watchdog readiness checks pidfd support; unsupported
Linux/Python versions fail fixture setup rather than silently omitting cleanup.

## Telling one test's processes from another's

`daemon_admission`, `daemon_lifecycle_nospawn`, `daemon_nodaemon_matrix` and `daemon_skew_two_binaries`
assert that a client starts no `orch` process. They run beside other tests, so each case runs the binary
from a hard link of its own in the build's temporary directory (`Sandbox::with_own_binary`,
`frontends::Own`). The product starts `orch` again only through `current_exe()`, so a process left behind
by a client, detached or not, runs from that link. The watch counts those, and the shared binary while it
works inside the case's project or socket directory. A case killed with SIGKILL can leave its `own-*`
link directory.

## What may be read about a process

Process tables hold numbers only (pid, parent, group). No test reads a command line or another process's
environment. Who a process is comes from its executable and working-directory links. A signal needs both:
an executable the fixture starts and a working directory inside its private folders. The TUI pane fixture
additionally signals only what it reaches from a pid it retained or its private socket reported: that
process, its pane group and their children. A live process that does not pass is reported and left alone.

## Watchdog budget

After EOF, observation and signalling have a five-second budget. Each scan accepts
at most 100,000 `/proc` entries. A target must work inside this fixture's unique
private directories and have the device/inode of this checkout's orch executable,
the resolved tmux binary, `/bin/sh`, or `/bin/sleep`. The private tmux server and
its clients work in the socket directory for that reason. A pidfd pins the
process; ownership is checked again before sending SIGKILL through that
descriptor. No name, argument or environment match and no discovered process group
receives a signal. Another executable working there is reported on stderr and left
running. Scans repeat after process exit to cover children forked during cleanup.
The watcher then removes its two recorded temporary directories only while their
device/inode identities still match, refusing a replacement root or symlink.

The bounds cover observation and signalling, not arbitrary filesystem stalls or
recursive deletion of an unbounded directory. Fixtures contain synthetic data on
local disk. This is cooperative fixture ownership, not an access-control boundary
against hostile same-user processes. A process that leaves the private
directories, changes to an unlisted executable, or outlives the budget may escape; the
watchdog itself can be killed. The short allocation/readiness interval before the
watchdog is armed is also outside the backstop. macOS retains normal drop cleanup;
its interrupted-run verification is deferred. Normal child reaping remains with
the Rust fixture; an orphan's final zombie reaping belongs to the system reaper.

`orphans.rs::watchdog_cleans_after_sigkill_without_signalling_foreign_fixtures`
runs the synthetic Python controls in each integration suite importing these
helpers. Run the controls directly with an isolated HOME and TMPDIR:

```sh
python3 -I -S crates/orch-cli/tests/daemon_support/orphan_watchdog_test.py -v
cargo test -p orch-cli --test daemon_nodaemon_matrix
```

The controls kill only retained synthetic child handles, use pidfd readiness for
exit observation, and retain emergency cleanup if the watchdog is deliberately
broken. They cover SIGKILL, live siblings sharing the same executable, processes
working elsewhere, incorrect executable identity and its report, path prefixes,
removed and replaced directories. Real TUI acceptance additionally kills the matrix test once its owner
daemon starts and checks the private tmux, wrappers, TUI, daemon and paths while a
live sibling and unrelated private tmux session survive.
