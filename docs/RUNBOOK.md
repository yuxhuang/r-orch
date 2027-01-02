# r-orch operator runbook

Recovery and gotcha reference for running r-orch. Entries describe current behaviour that is known, not yet
changed, and has a documented remedy.

The command blocks are bash. In zsh, run `setopt interactivecomments` first, or the `#` comments are passed to the
commands as arguments.

If you are looking for *what r-orch is* and how to build it, start at the [README](../README.md).

---

## Quick index

| Symptom | Go to |
|---|---|
| `No orch daemon is running for <project root>` (exit 7), from any command, the dashboard, `orch web` or an MCP client | [No orch daemon is running](#no-orch-daemon-is-running-for-project-root) |
| How do I start, see or stop the daemon? | [Start, check and stop the daemon](#start-check-and-stop-the-daemon) |
| `orch daemon start` exits 2 naming the socket, or `connection refused` in the no-daemon detail | [A stale or stuck socket](#a-stale-or-stuck-socket) |
| The daemon crashed or was killed | [After a daemon crash](#after-a-daemon-crash-or-kill--9) |
| `⚠ ownership lost: the data directory lock is missing or belongs to something else` on the daemon's standard error or in `daemon.log`, and the daemon is gone: its foreground start ended with code 1 and `orch daemon status` exits 7 | [A daemon that stopped because it lost its data lock](#a-daemon-that-stopped-because-it-lost-its-data-lock) |
| `ownership: LOST — stop and restart the daemon` in `orch daemon status` of a 1.0 file project, `daemon ownership was lost` from a dispatch command or the dashboard, or tasks stop starting and `orch daemon status` shows `dispatch OFF` | [Against 1.0](#against-10), in the same entry |
| `daemon is orch … protocol …, this client is orch …`, or upgrading orch | [Version skew and upgrading](#version-skew-and-upgrading-orch) |
| Commands time out, or `orch daemon stop` says the PID is still running | [A hung daemon](#a-hung-daemon) |
| `orch` commands, the dashboard or MCP tools are slow while many tasks fail to start | [Commands are slow while many tasks fail to start](#orch-commands-are-slow-while-many-tasks-fail-to-start) |
| The dashboard or an MCP client re-reads everything at once, `resources/subscribe` is refused, or a new task does not start within a second | [Live updates and dispatch wake](#live-updates-and-dispatch-wake) |
| `orch daemon already running (PID unavailable)` while `orch daemon status` exits 7 | [Corrupt lock file](#corrupt-lock-file) |
| `serve --once` never exits | [`serve --once` hangs on review](#serve---once-hangs-on-a-task-in-review) |
| `task show <id>` works but `task list` omits the task | [Rebuilding an index](#rebuilding-an-index-after-a-lost-update) (legacy procedure) |
| Every command fails after a crash or power loss | [state.json recovery](#statejson-parse-failure) |
| `.state.json.*.tmp` files piling up | [Temp-file litter](#state-file-temp-litter) |
| `serve:started` logged but the daemon is not up | [serve:started ordering](#servestarted-precedes-the-batch-check) |
| Planning an upgrade that migrates a SQLite database, or a sweep, backup or export that names a damaged retry diagnostic (the migration is built; the commands are specified, not built) | [Retry diagnostics and the pre-upgrade backup](#retry-diagnostics-and-the-pre-upgrade-backup) |
| An older importer refuses an unfinished 1.0 directory import with `native source/manifest check refused resume; import unfinished` after a binary change | [An older importer refuses an unfinished R119 import](#an-older-importer-refuses-an-unfinished-r119-import) |
| `orch import` exits 1 with `cannot start native writer: …` | [An offline import stops while starting the SQLite writer](#an-offline-import-stops-while-starting-the-sqlite-writer) |
| `orch import --resume` or `--dry-run` exits 2 with `stored an agent limit that the source does not set` | [Resume refuses a stored agent limit](#resume-refuses-a-stored-agent-limit-that-the-source-does-not-set) |
| Need to see what r-orch is doing internally | [Debugging](#debugging) |
| A provider reports failure even though its process exits 0 | [An adapter reports a terminal failure](#an-adapter-reports-a-terminal-failure) |
| `Claude reported a failed result` in a run log | [Claude reports a failed result](#claude-reports-a-failed-result) |
| `Claude stdout frame exceeded 1048576 bytes` in a run log | [Claude stdout frame exceeds the limit](#claude-stdout-frame-exceeds-the-limit) |
| Agent processes still running after a cancel | [Stray agent subprocesses](#stray-agent-subprocesses-after-a-cancel) |
| An agent has run for hours and nothing stopped it | [`timeout_ms` is not a timeout](#timeout_ms-is-not-a-timeout) |
| Running r-orch from inside a Claude Code session | [Nested agent sessions](#nested-agent-sessions) |
| Worried about API keys in agent config | [Secrets in agent config](#secrets-in-agent-config) |
| Cannot select text in the dashboard any more | [Mouse capture holds the pointer](#mouse-capture-holds-the-pointer) |
| The terminal prints `[<0;44;8M` when you click | [A leaked mouse mode](#a-leaked-mouse-or-paste-mode-after-an-abnormal-exit) |
| A task handed to a peer shows `dispatched`, `queued` or `RUN?` | [Remote task phases](#remote-task-phases) |
| A peer is `offline` and you cannot tell why | [Reading a peer's link state](#reading-a-peers-link-state) |
| A mirror on a worker sits `todo` for ever | [Mirrors left behind on a worker](#mirrors-left-behind-on-a-worker) |
| A checked workspace merge sends a task to Review with `MERGE IDENTITY REQUIRED` | [A workspace merge needs a project Git identity](#a-workspace-merge-needs-a-project-git-identity) |
| Changing the peer protocol | [Peer protocol compatibility](#peer-protocol-compatibility) |
| `orch agent shop` prints `Cancelled.` or a table instead of a picker | [The agent shop picker](#the-agent-shop-picker) |
| `orch --json doctor` or `--yaml doctor` output will not parse | [Structured output for `doctor`, `logs --follow` and `serve`](#structured-output-for-doctor-logs---follow-and-serve) |
| `update`/`patch` fails with `mutation lock timed out`, `read mutation input` or a `<stdin>:` error | [File mutations: update and patch failures](#file-mutations-update-and-patch-failures) |
| `org deploy` failed half way, or a template will not load or change | [Organization templates: failures and recovery](#organization-templates-failures-and-recovery) |
| A task stays `todo` with `configuration preflight` or the eco/custom-template message, or a run fails before start with `effort preparation failed` | [Prompt mode and effort failures](#prompt-mode-and-effort-failures) |
| A goal was resumed but its checkpoint or continuation stays `cancelled` and the tasks after it never start | [A resumed goal leaves cancelled tasks cancelled](#a-resumed-goal-leaves-cancelled-tasks-cancelled) |
| Data lost or overwritten while orch 0.13.0 `orch mcp` clients and other writers shared a project | [Recovering after concurrent MCP writers](#recovering-after-concurrent-mcp-writers) (legacy) |
| `orch status`, `orch task list` or the MCP `status` tool fails with `parse <project>/.orchestry/config.yml`, or a new `orch mcp` session fails `initialize` with it | [Restoring a broken configuration](#restoring-a-broken-configuration) |
| No trace of what an `orch mcp` server did, or its client discards stderr | [Capturing `orch mcp` diagnostics](#capturing-orch-mcp-diagnostics) |
| An `orch mcp` server does not answer, every call is `Not executed: timed out …`, or a server outlives its client | [A stuck or leftover `orch mcp` process](#a-stuck-or-leftover-orch-mcp-process) |

---

## The orch daemon

Every orch command that reads or changes a project, the dashboard, `orch web` and `orch mcp` talk to the project's
daemon. **Nothing starts the daemon but you.** The operator's reference is [manual chapter 18](manual/18-daemon.md);
the normative contract is the spec's
[recovery table](specs/2026-11-09-daemon-owned-state.md#normative-recovery-table). These entries are the
procedures.

### Start, check and stop the daemon

| To | Run | Expect |
|---|---|---|
| Start it in this terminal, dispatch off | `orch daemon start` | `listening <socket>`, then the dispatch state; it runs until stopped |
| Start it in the background | `orch daemon start --detach` | Returns 0 only once the daemon is ready; output goes to `.orchestry/daemon.log` |
| Start it with dispatch on | `orch serve`, `orch run --watch` or `orch daemon start --dispatch on` | As above, dispatch on |
| See it | `orch daemon status` | `orch daemon PID <pid> · dispatch ON\|OFF`, then its socket, instance, running tasks and ownership; exit 7 if none answers |
| Turn dispatch on or off | `orch daemon dispatch on` / `off` | Off does not stop running agents |
| Stop it | `orch daemon stop` | Returns once the daemon has confirmed its cleanup and released the project, by exiting or by releasing its ownership lock (at most 30 s); it stops the local agents (the usual 10 s grace) and records their runs `cancelled`; remote runs are not cancelled. If it cannot confirm that an agent stopped, it exits 1 with `daemon shutdown cleanup failed; recovery evidence was retained` |

`Ctrl+C`, SIGTERM and SIGHUP (closing the terminal or tmux pane of a foreground daemon) request a clean stop.
During startup, the daemon can stop waiting for a stalled configuration read or discovery record write and sync.
If recovery is already running, the daemon keeps the project lock and lets recovery finish before acting on the
stop. After staging discovery, it checks for a pending stop immediately
before activation. A signal observed by that check skips discovery publication, client and inbound peer admission,
dispatch and the `listening` line. The foreground daemon exits 0 after clean shutdown. A detached launcher
reports a failed start when its child exits before readiness.

After the activation check, the daemon publishes the record and can serve clients before it prints `listening`.
Signals observed after that check use the normal shutdown path. On a clean stop, the daemon removes its PID lock
and releases the advisory owner guard. The stable `.orchestry/.daemon-owner.lock` file stays in place.

Discovery is staged in `.orchestry/run/` and atomically renamed to `.orchestry/daemon.json`. If those directories
are on different filesystems, startup fails without publishing a new record. Keep `.orchestry/run/` and
`.orchestry/` on the same filesystem.

After the daemon lifecycle returns, the CLI waits up to two seconds for abandoned runtime work. Startup recovery
can take longer. If recovery is stuck and you need to force termination, verify the daemon PID and project as
described in [After a daemon crash or `kill -9`](#after-a-daemon-crash-or-kill--9) before sending SIGKILL. Process
exit can be delayed while the kernel is blocked on I/O. After the process exits, the next start can reclaim the
stale PID lock once it acquires the owner guard and confirms the recorded PID is dead.

A detached daemon survives closing its terminal or pane. It does not survive a reboot, and orch supplies no
launchd job, watchdog or restart.

To see which orch processes run, `pgrep -fl orch` lists the daemon (`orch daemon start`, `orch serve` or
`orch run --watch`) and its clients (`orch mcp`, `orch tui`, `orch web`) separately. On Linux use `pgrep -af orch`:
there `-l` prints only the process name, not its arguments.

### `No orch daemon is running for <project root>`

**Symptom.** A command, the dashboard, `orch web` or an MCP client reports, with exit 7 (`exit_code` 7 in MCP):

```text
  ✕ No orch daemon is running for <project root> (<detail>)
    Start it with: orch daemon start
```

**Cause.** No daemon answers for this project. The detail says why: `no daemon.json`, `no socket`,
`connection refused` (a socket left by a daemon that exited or was killed), `timed out`, `permission denied`,
`handshake failed`, `connection lost` or `daemon is stopping`. Clients never start, restart or repair a daemon, and
never delete its socket or `daemon.json`.

**Fix.**

1. Check that the project is the one you expect: the message names its root. If not, check `ORCH_PROJECT_ROOT`,
   `ORCH_SOCKET` and your working directory ([Which project](manual/18-daemon.md#which-project)).
2. Start the daemon: `orch daemon start` (or `--detach`).
3. Retry the command. In an MCP client, reconnect or restart the MCP session: not every client re-initialises by
   itself.

**In an agent's environment** (`ORCH_TASK_ID` or `ORCH_AGENT_ID` set) the message reads
`The orch daemon for <root> is not running. Do not start it; report this to the owner and stop.` The agent is
meant to stop and report; you start the daemon, then inspect the task, its run and what it changed before you
retry it. A restart does not resume the agent's conversation. `orch daemon start`, `orch serve` and
`orch run --watch` refuse to start from such an environment (exit 2); each accepts `--from-agent` to override
that on purpose.

This is also what the agents that survive a daemon crash meet. An agent process whose environment has neither
variable (a child that cleared its environment, for example) is not recognised as an agent: it gets the ordinary
message with `Start it with: orch daemon start`. If it runs `orch daemon start`, the start is not refused, because orch
cannot tell that process from you. Only a start with `ORCH_TASK_ID` or `ORCH_AGENT_ID` set is refused (exit 2), with
`Refusing to start the orch daemon from an agent context (ORCH_TASK_ID or ORCH_AGENT_ID is set). The owner starts the
daemon; pass --from-agent only if the owner deliberately intends this.`, which names `--from-agent`. The check
reads only those two variables, so it is not a security boundary: whether an agent can run `orch daemon start` with
its variables cleared, or with `--from-agent`, is decided by your agent roles or sandboxes, not by orch.

**Not this entry:** `daemon_busy` (the daemon runs but found no room for the client within about 13 s, that is 10 s
of waiting plus one last connection attempt, for a session
or for the connection itself, so the count can read `1/64 sessions`: close clients and retry), `wrong_project` (the socket
belongs to another project: fix `ORCH_SOCKET`/`ORCH_PROJECT_ROOT`. If both paths in the message are the same,
`.orchestry/` was replaced under a running daemon, for example by a restore from a backup: `orch daemon stop` fails
the same way, so find the daemon with `pgrep -fl orch` (Linux: `pgrep -af orch`), check it with
`ps -p <pid> -o command=` and `lsof -p <pid> | grep daemon-owner`, stop it with `kill -TERM <pid>`, then start the
daemon again. If you cannot verify the process and project, do not signal it or remove the project's lock.),
`Cannot confirm the orch request outcome`
(the reply was lost: read the state before you retry; see
[the manual](manual/18-daemon.md#when-no-daemon-answers)).

### A change fails on a joined daemon

This applies to protocol 3, which stays switched off. A failed change says whether it ran.

| The message | Did the change run? | What to do |
|---|---|---|
| The daemon's own reason, such as a task that does not exist or an invalid argument | No | Correct what it names |
| `daemon operation queue is full or admission timed out` or `Change was not executed: daemon or storage overloaded.` | No | Send it again later |
| `Change was not executed.` | No | Another operation held the daemon's capacity. Let it finish, then send it again |
| `Change was not executed: the daemon is shutting down.` | No | Send it again once you have started the daemon |
| `Change was not executed: storage unavailable.` | No | Restart the daemon |
| `Change was not executed: storage quota exceeded.` | No | Free disk space |
| `Change committed. Its result is unavailable.` | Yes | Read the state. Do not send it again |
| `The daemon could not establish whether the change ran.` | Unknown | Read the state before you decide to send it again |
| `Cannot confirm the orch request outcome` | Unknown: no usable reply arrived | Read the state before you decide to send it again. An agent reports to the owner and stops |

### A stale or stuck socket

**Symptom.** `connection refused` in the no-daemon detail, or `orch daemon start` exits 2 naming the socket path.

**Cause and fix.** Only an explicit start replaces a socket, and only one it can prove dead:

| `orch daemon start` says | Meaning | Fix |
|---|---|---|
| nothing; it starts | Connecting to the old socket was refused, so nobody listens: the start replaced it | None |
| `<path> already has a live listener; another daemon or program uses it. Set ORCH_SOCKET to a different path` | Something answers on that path | `orch daemon status`. If a daemon of this project runs, use it. If another program owns the path, give this project its own `ORCH_SOCKET` |
| `<path> could not be probed (<reason>), so it may still have a live listener; it was left alone. Check its owner and mode, or set ORCH_SOCKET to a different path` | The connect failed with something other than connection refused, for example permission denied | Check the socket's owner and mode (`ls -l <path>`). Remove it yourself only after `orch daemon status` and `pgrep -fl orch` show no daemon for this project |
| `<path> is a symbolic link` (or `a regular file`, `not a socket`, `a socket owned by another user`)`; it is never removed automatically. Remove it yourself or set ORCH_SOCKET to a different path` | The path is not this user's socket | Inspect it and remove it yourself if it is yours and unused |

Never delete `.orchestry/run/orch.sock` or `.orchestry/daemon.json` while a daemon runs: its clients find it
through them, and it cannot republish them.

**Give each project its own socket.** A project is identified by the device and inode of its `.orchestry/`
directory. On a file system that reuses inodes, two projects pointed at one `ORCH_SOCKET` path can, in a narrow
window, have one daemon remove the other's socket. Set `ORCH_SOCKET` per project, or leave it unset.

### After a daemon crash or `kill -9`

**Symptom.** Every client reports no daemon (`connection refused` or `no socket`); nothing restarts it.

**Fix.**

1. Confirm no daemon of this project runs: `orch daemon status` exits 7 (a daemon whose `.orchestry/` was replaced
   also exits 7, with `wrong_project`), and `pgrep -fl orch` (Linux: `pgrep -af orch`) shows no
   `orch daemon start`, `orch serve` or `orch run --watch`. For one that is listed, `lsof -p <pid> | grep daemon-owner` shows the
   `.orchestry/` it holds (for a replaced `.orchestry/`, the old path). If you cannot verify the process and project,
   do not signal it or remove the project's lock.
2. Start it: `orch daemon start`. It starts with dispatch **off**, whatever it ran with before.
3. At start it reconciles what the dead daemon left: stale claims are cleared; a run whose local agent died is
   recorded `cancelled` and its agent `idle`; a run that was still preparing is cancelled; remote runs stay
   unknown until their peer syncs. It also rebuilds any missing or corrupt `_index.json`. It does not rebuild an index
   that is stale but still valid: if `orch task show <id>` finds a task that `orch task list` omits, see
   [Rebuilding an index](#rebuilding-an-index-after-a-lost-update). Agents can outlive the crash: for an ordinary local
   task with a saved running entry, a live recorded PID keeps that entry and its agent reservation; after a reboot or
   PID reuse, that PID can belong to another process (see
   [ARCHITECTURE.md](ARCHITECTURE.md#21-daemon-ownership-guarantees-and-limits)). If the start fails
   with `Daemon recovery could not stop an orphaned local child: run <run-id>, PID <pid>`, the daemon did not start
   and recovery could not confirm that process stopped: check that PID with `ps -p <pid> -o user=,command=` before
   you do anything else.
4. Inspect before you go on: `orch task list`, `orch logs --task <id>`, `orch daemon status`. Retry what needs it
   (`orch task retry <id>`), then `orch daemon dispatch on`.

If the start fails with exit 1 naming a write, recovery could not save a change (permissions, disk full). Fix the
cause and start again; the state it needs is kept.

### A daemon that stopped because it lost its data lock

This entry is about a SQLite project, whose state lives in a data directory that the daemon holds with an
exclusive lock on `orch.lock` inside it, from its start until its process has gone. It does not apply to a 1.0
file project: that daemon keeps the 1.0 behaviour, described [against 1.0](#against-10) at the end.

**Symptom.** The daemon is gone, and it left one fixed line on its standard error (two spaces, then `⚠`):

```text
  ⚠ ownership lost: the data directory lock is missing or belongs to something else; dispatch is off and this daemon is stopping. Check the data folder, then start it again with `orch daemon start`
```

A foreground daemon (`orch daemon start`, `orch serve`, `orch run --watch`) wrote it to its terminal and then
ended with **exit code 1**; a detached daemon (`--detach`) wrote it to the capped `.orchestry/daemon.log`.
Afterwards `orch daemon status` exits 7 with the usual no-daemon message, as after any stop. `orch daemon
status` never reports this loss: while the daemon answers, it says `ownership: held`.

**Exit code 1, not 0.** The daemon ended because of a fault, not because you asked for a stop, so a service
manager or a script can tell the two apart. An ordinary stop with a verified lock ends with 0. If the daemon
finds loss during shutdown, it still writes the notice and exits with 1. An unclean stop reports its shutdown
error.

**Cause.** The daemon compares the lock it holds with the name `orch.lock` once a second, including while
transport and SQLite are draining. It makes one final check after the drain, while it still holds the lock.
If the witness disappears or that final check takes more than a second, the daemon treats ownership as
unverified and reports loss. A check can also find that the name no longer leads to the file it locked. `orch.lock` was deleted; replaced by another file, a symbolic link or a second
name for the file it holds; or is no longer private to you (another owner, or a mode that lets group or others at
it). Or the data directory itself was replaced, renamed, made public or cannot be opened at its path. The daemon
repairs none of this: it does not recreate the name, does not rewrite or remove what replaced it, and does not
take the lock again. The file it locked stays locked until the process has gone.

**What the daemon does.** It ends at once in its ordinary controlled stop, the one `orch daemon stop` asks for. It
grants nothing further: no readiness, no dispatch decision, no agent start. What it was running is stopped as any
stop stops it, its socket and its endpoint record go, and the data lock goes with the process. A stop that was
already running when the loss was found goes on as it was and ends the same way. With `RUST_LOG=error` one error
line reaches the same output after the notice, `ownership_lost: the data directory lock is missing or belongs to
something else`, with the reason.

**The notice is best effort.** It is attempted once, from a separate thread, and it names no path. The thread and
where it writes are fixed the moment the loss is found, before the stop is woken: a detached daemon's log is
redirected when its shutdown begins, and the notice still reaches `daemon.log`. The line itself is written only
once the stop has begun, so a daemon that says it is stopping is. The end waits for that thread for at most two
seconds, and no longer:

- a standard error that can take the line takes it at once, and nothing follows it (with `RUST_LOG=error`, the
  error line above comes after it);
- a full standard-error pipe holds up neither the loss nor the stop: the line waits behind what is already there
  and arrives when the pipe is read, and nothing follows it; the end waits for it for those two seconds at most,
  then the line is lost with the process;
- it is absent if the thread or the duplicate of the standard-error descriptor cannot be created; a failed write
  is not retried.

The loss and the stop never wait on output. With an explicit `RUST_LOG` the daemon's other log lines go to the same
standard error as before and are not made non-blocking, so a pipe that nobody reads can still stall them.

Do not conclude from a missing line that the lock is held: `orch daemon status` is the authoritative signal, and
here it exits 7 because the daemon is gone.

**Fix.**

1. Find what changed the data directory while the daemon ran, for example a restore from a backup, a cleanup, a
   sync or a manual edit. Check that the folder is yours and `0700`, and look at what is in it, before you go on.
   The daemon recreated nothing, so what you see is what the change left.
2. Start it again: `orch daemon start`. It starts with dispatch **off**. If it exits 4 with
   `data directory held by …`, another process holds the data directory: a daemon started meanwhile.
   Check that process and stop it first.
3. `orch daemon status` shows `ownership: held`. Inspect (`orch task list`, `orch logs --task <id>`), retry what
   needs it (`orch task retry <id>`), then `orch daemon dispatch on`.

**Why it ends instead of staying up.** Once `orch.lock` is gone, a later start can take the data directory: the
start creates a missing name and locks it. A daemon that stayed up would go on writing beside that second owner.
Ending at once bounds the time in which two could hold the directory to about one second, the check's period, plus
the stop. This is not a proof that two never can: nothing fences whatever changed the folder.

**What may have been written.** Until the daemon noticed, at most about a second, it worked as usual, and dispatch,
if it was on, could still start tasks. From the moment it noticed it granted nothing further; what was already
running ended under the stop's rules. So the daemon can have written to the database in that second. A second
daemon is not excluded once the name is gone; that is the reason the first ends at once.

**A command that was waiting on the daemon.** It ends as it does whenever the daemon stops under it, and nothing
retries it. After the restart, repeat a command that only reads; before you repeat one that changes state, look at
the state (see [When no daemon answers](manual/18-daemon.md#when-no-daemon-answers)).

#### Against 1.0

A 1.0 daemon, and on a build that still has the file backend a project without `.orch-project`, is fenced by
`.orchestry/orchestry.lock`, checked every 10 seconds. When that lock was lost the daemon **stayed up**: it turned
dispatch off, reported the loss and kept serving, and it left the stopping to you. That time was not bounded, and
the notice did not stop a second writer. A SQLite daemon ends by itself instead, within about a second plus its
stop, with exit code 1, and `orch daemon status` never says `lost`. The rest of this entry is the 1.0 behaviour.

**Symptom.** `orch daemon status` prints `ownership: LOST — stop and restart the daemon` (`--json` and `--yaml`
show `"ownership": "lost"`). A command that switches dispatch or starts a run fails with `daemon ownership was lost`
(exit 1):

- `orch daemon dispatch on` and `orch daemon dispatch off`;
- `orch run --once`, `orch run <task-id>`, `orch run --all` and `orch serve --once`;
- the dashboard's `/watch`, `/run` and `/run-all`, which show `Failed: daemon ownership was lost` (`/pause` has
  nothing to stop: the header shows dispatch off, and it answers `Watch mode not active`).

Besides the notice below, the daemon's log records nothing about it (without `RUST_LOG` and without
`ORCHESTRY_DEBUG` it records only process-spawn warnings and a one-line `⚠ orchestrator:error` notice
per engine error, and losing ownership produces neither of those). Often the first sign is that tasks stop starting and `orch daemon status` shows
`dispatch OFF`.

**The notice.** When the daemon finds its ownership lost it writes one fixed line to its standard error (two spaces,
then `⚠`):

```text
  ⚠ ownership lost: the project PID lock is missing or names another process; dispatch is off and this daemon is still running
```

In a foreground daemon that is the terminal; in a detached daemon (`--detach`) it is the capped `.orchestry/daemon.log`.
`RUST_LOG` does not suppress it. The daemon attempts it once, from a separate thread that nothing waits for, and
it is written even when recording the loss returned an error. A recording that never completes, panics or is cancelled
is not covered: the line is written only after the recording returns. It is best effort:

- it arrives late when standard error is drained later (for example a pipe whose reader is slow);
- it is lost if the daemon exits before anyone reads it;
- a full standard-error pipe does not hold the daemon up at the default log level; with an explicit `RUST_LOG` the
  daemon's other log lines go to the same standard error as before and are not made non-blocking, so a pipe that nobody
  reads can still stall them (shown only with a standard error that is being read);
- it is absent if the thread or the duplicate of the standard-error descriptor cannot be created; a failed write is
  not retried.

Do not conclude from a missing line that ownership is held: `orch daemon status` is the authoritative signal.
**The notice does not stop a second writer.** The daemon turns dispatch off and reports LOST; it does not exit by
itself, and it does not prevent another process from writing to the project.

**Cause.** The daemon re-checks `.orchestry/orchestry.lock` every 10 seconds. The file was deleted, it names
another PID, or it no longer holds a PID (it is damaged). The daemon does not recreate it.

- **You deleted it while the daemon ran.** The [Corrupt lock file](#corrupt-lock-file) steps tell you to
  `rm .orchestry/orchestry.lock` only after you checked that no daemon runs. If one does run, it finds the file
  missing at its next check, reports LOST and turns dispatch off, as described here.
- **An orch 0.13.0 binary took the lock.** orch 0.13.0 treats a lock file that has not been touched for 60 seconds as
  abandoned, even when its process is alive. The daemon touches the file every 10 seconds, so this concerns a daemon
  that was suspended for longer (a laptop with its lid closed, for example). This is read from the code, not
  observed. Stop every 0.13.0 process of the project before you start the daemon, and do not run one beside it.

**What the daemon still does.** Dispatch is off and stays off. Agents already running keep running. Every request
that is not in the list above is still executed, reads and writes, for every client.

**Fix.**

1. Stop it: `orch daemon stop`. It attempts to stop the recorded local agents with a 10 s grace and records the runs
   it stopped as `cancelled`. A PID it cannot verify, or an agent that survives, prevents complete cleanup: the
   command then exits 1 with `daemon shutdown cleanup failed; recovery evidence was retained`. Remote runs are
   not cancelled, and an agent's descendants may survive. Check the stop result before you restart.
2. Start it: `orch daemon start`. It starts with dispatch **off**. If it exits 4 with
   `the project lock .orchestry/orchestry.lock is held by live PID <pid>`, run `ps -p <pid> -o command=`. If that
   is an orch process, stop it and start the daemon again. If it is not an orch process, the lock is stale:
   `rm .orchestry/orchestry.lock` and start again. If it exits 4 with `orch daemon already running (PID unavailable)`
   while `orch daemon status` exits 7, the lock no longer holds a PID: follow
   [Corrupt lock file](#corrupt-lock-file).
3. `orch daemon status` shows `ownership: held`. Inspect (`orch task list`, `orch logs --task <id>`), retry what
   needs it (`orch task retry <id>`), then `orch daemon dispatch on`.

**What may have been written between the loss and the stop.** The daemon checks for ownership loss on a 10-second
timer; scheduling and waiting for the control operation can delay recording the loss further. Until the loss is
recorded, dispatch, if it is on, can still start tasks. After it is recorded, the requests listed above are
refused, but every other request, including writes, runs until you stop the daemon. Agents already running still
commit their results, and the daemon's own maintenance (dead-run reconciliation, context expiry) and a hosted peer
runtime keep writing too. So the daemon can have written to the project in that time. A second daemon cannot have, as long as `.orchestry/.daemon-owner.lock` was not deleted
or replaced as well: the daemon holds the lock on that file until it exits. Whether a process that is not a daemon
wrote to the project in that time is not excluded by the code, and no test covers it.

**A command that was running at the moment of the loss.** A request the daemon had accepted and not yet started
ends with `request cancelled before execution` (exit 1); nothing was executed. A diagnostic that was already
running, such as `orch doctor`, ends with `diagnostic cancelled` (exit 1). A command that was following its runs
stops following them, and the agents keep running: `orch run <task-id>` and `orch run --all` end with
`observation interrupted; runs continue in the daemon` (exit 1), `orch serve --once` ends its batch as
`interrupted` (exit 1), and `orch logs --follow` returns without a message (exit 0). The agents they started keep running until you stop the
daemon. Nothing retries any of these: repeat the command after the restart.

### Version skew and upgrading orch

**Symptom.** Every command fails with exit 7 and:

```text
  ✕ No orch daemon is running for <project root> (daemon is orch <a> protocol <n>, this client is orch <b> protocol <m>)
    Start it with: orch daemon stop, then orch daemon start
```

**Cause.** The running daemon is a different orch or protocol version from the `orch` you ran. They refuse to talk,
before any request is read, so nothing changed.

**1.0.0 upgrade note (2026-11-14).** Ordinary local sessions require exact equality of both the package version
and local protocol, so daemon-era builds whose package version or protocol differs refuse each other even when the
local protocol is 2 on both sides. Released v0.13.0 has no daemon handshake and is **not** refused: it writes
`.orchestry/` directly, so stop every 0.13.0 process, including editor-held `orch mcp` servers, before starting the
daemon. Stop/start explicitly and restart MCP sessions as below. This is not remote TCP version negotiation, and the
version number is not evidence of compatibility beyond the recorded checks.

**Fix (also the upgrade procedure).**

1. `orch daemon stop`. It works with either binary (a test runs both directions; the case where the old executable
   was deleted while its daemon runs has not been tested: unproven, waived by the owner's word of 2026-11-14). It stops the running agents
   (10 s grace) and records their runs as `cancelled`: an upgrade is not transparent to running work, so do it when
   nothing important runs.
2. Install the new orch.
3. `orch daemon start` (or `--detach`), then `orch daemon status`.
4. Restart MCP sessions so that they run the new `orch mcp`.

Developers: two builds with the same version and protocol cannot tell each other apart. Stop the daemon before
you switch builds; `orch daemon status` shows the executable and start time of the one that runs.

**Upgrading from orch 0.13.0** adds one step before the first start: stop **every** orch 0.13.0 process of the
project, including `orch mcp` servers held by IDE, Claude Code or Codex sessions. They write `.orchestry/` without
the daemon's locks. `pgrep -fl orch` must show none. See the [README](../README.md#upgrading-from-v0130).

### A hung daemon

orch never kills a daemon for you, and the PID in `daemon.json` is only a hint. Which fix applies depends on
whether you already asked it to stop.

**Symptom A.** Commands time out (`timed out`), and you have not run `orch daemon stop`.

**Fix.** Signal it yourself, only after you verify it:

1. Read the candidate PID: the `pid` field of `.orchestry/daemon.json`.
2. `ps -p <pid> -o command=` must show an orch daemon (`orch daemon start`, `orch serve` or `orch run --watch`) for
   this project. If it does not, or you cannot tell, **do not signal it**.
3. `kill -TERM <pid>`: the same clean stop as `orch daemon stop`.
4. When it has exited, `orch daemon start`.

**Symptom B.** `orch daemon stop` reports `daemon accepted stop but PID <pid> is still running after 30 s`
(exit 7), and `orch daemon start` then exits 4 with `orch daemon already running (PID <pid>)`.

**Cause.** The daemon is finishing an operation it already accepted, such as a hung `git worktree add`, and owns
the project until that call returns. Its shutdown is already under way, so **`kill -TERM` does nothing**.

**Fix.** Wait: the daemon exits by itself when the call returns. To end it now, follow
[manual 18, Recovery, row "`orch daemon stop` timed out"](manual/18-daemon.md#recovery):

1. `ps -p <pid> -o command=` must show an orch daemon for this project. If it does not, **do not signal it**.
2. List its child processes: `pgrep -P <pid>`.
3. `kill -KILL <pid>`. Its children are not killed with it.
4. Check each child with `ps -p <child-pid> -o command=` and stop it too, or wait until it has exited.
5. `orch daemon start`. The new daemon reconciles the killed one's work as after a crash.

### A process is waiting to start

On macOS the daemon admits complete process spawns one at a time. A diagnostic
waiting or stuck in spawn does not make a queued agent launch hold the project
operation boundary. Reads, queued task cancellation and goal pause can still
complete. A task cancelled or paused while queued is checked again before launch.

The private daemon log reports `process spawn pending` with `stage=Waiting` or
`stage=Entered`, a generated `spawn_id`, fixed `site`, and monotonic `elapsed_ms`.
The first warning is after 1 s; persistent warnings are at least 5 s apart per
record. These are warning thresholds, not execution timeouts. Records are bounded
(128 individual entries plus fixed overflow counts); the log includes no command,
arguments, environment, prompt or process output. Records clear when that stage
ends, including cancellation and spawn errors.

With neither `RUST_LOG` nor `ORCHESTRY_DEBUG` set, explicit daemon starts
(`daemon start`, detached starts, `serve`, and `run --watch`) enable these
warnings alone. Foreground warnings go to stderr; detached warnings go to the
existing private capped `.orchestry/daemon.log`. Other commands keep their quiet
default. An explicit logging filter takes precedence, including `RUST_LOG=off`;
SDK debug/trace payloads remain excluded even with a specific SDK directive.

`Entered` means the actual synchronous spawn has begun. The OS call cannot be
interrupted safely by dropping its caller. Stop first terminates registered agent
groups; an unresolved entered diagnostic makes stop report incomplete and keeps
project ownership until the late child has been killed/reaped and accepted work
has drained. Do not start a second daemon while ownership is retained. An actual
agent already inside spawn can still hold the final project boundary; this is
separate from waiting behind an unrelated diagnostic. Use [A hung daemon](#a-hung-daemon)
for owner-directed recovery.

### `orch` commands are slow while many tasks fail to start

**Symptom.** Dispatch is on and many tasks fail before their agent starts, for example because their workspace
cannot be prepared. Meanwhile `orch task list`, `orch status`, the dashboard and MCP tools take noticeably longer
than usual. In the [measured burst](manual/18-daemon.md#why-a-daemon), every sampled read succeeded; other requests
can be refused at admission.

**Cause.** Reads such as `orch task list` and `orch status` share a FIFO operation boundary with failure-record
writes: each read waits behind operations already queued to acquire that boundary. This orders boundary
acquisition, not every request's network arrival; some external operations do work outside it. These store
writes await file sync and attempt a best-effort parent-directory sync before releasing the boundary. Read times
depending on writes are a stated non-guarantee: see
[What the daemon does not promise](manual/18-daemon.md#why-a-daemon).

**What to check.**

1. `orch daemon status` answers and shows `dispatch ON`. If it does not answer, this is not the entry: see
   [No orch daemon is running](#no-orch-daemon-is-running-for-project-root).
2. `orch task list --status retrying` lists tasks waiting for another attempt and exhausted tasks awaiting
   final-failure recording; `orch task show <id>` shows the attempts already used, for example
   `retrying · attempt 1/3`.
3. Why they fail: `orch --json status` shows each waiting retry's error in `state.retry_queue[].error`, for
   example `"error": "workspace_mode \"worktree\" requires a git repository"`. Once terminal `failed` is recorded,
   the failed task and status retry queue no longer retain its workspace failure reason (pending fix).
   An exhausted `retrying · attempt 3/3` can still carry the reason
   while final-failure recording is pending, so read it while the task is still `retrying`.

**Fix.** For a finite burst with working storage, preparations stop at each task's attempt limit (`max_attempts`,
3 unless set; [How orch retries by itself](manual/04-tasks.md#how-orch-retries-by-itself)). After final-failure
recording succeeds, those tasks are `failed` and the burst's writes cease. Queueing alone needs no state
recovery. This does not promise convergence or normal read times with failed or hung storage. If a cascade-list
read fails during final recording, a task can remain exhausted `retrying` with its error and back-off; subsequent
back-offs retry the recording without another workspace preparation. Resolve storage errors first. Two
consecutive preparation-release errors can retain an agent reservation; cancelling the task does not free it.
After storage recovery, explicitly stop and start the daemon to clear the reservation; this recovery is
code-audited, not an end-to-end fault-recovery test result.

To stop future starts and retries sooner, use `orch daemon dispatch off`; it does not cancel a preparation
already executing or free a retained reservation. Fix the cause the errors name, then `orch task retry <id>`
for each failed task and `orch daemon dispatch on`.

If the error is `daemon operation queue is full or admission timed out` (`Overloaded`, `NotExecuted`), the
request was not run and can be retried. An ordinary request still waiting to acquire the boundary after 10 s
is refused this way; this is not a completion deadline for work already started. If the error instead says
`request outcome unknown`, inspect state before retrying: the request may have applied. Exit 7 or elapsed time
alone does not establish that nothing ran.

---

### Live updates and dispatch wake

The daemon pushes change notices to the dashboard (every `orch web` tab runs one) and to `orch mcp` for subscribed
resources, and wakes its own scheduler about half a second after a change
([How clients follow changes](manual/18-daemon.md#how-clients-follow-changes)). No client polls.

| Symptom | Cause | Fix |
|---|---|---|
| The dashboard re-reads every view at once, or an MCP client gets `notifications/resources/updated` for every subscribed resource | The client fell behind (more than 256 waiting notices on a subscription, or 4 MiB on its connection), a change failed part-way with the affected stores unknown, or the daemon stopped or restarted | Nothing, if reads work: the client is catching up. If they fail with the no-daemon message, start the daemon yourself; nothing restarts it. Frequent resyncs mean a client reads too slowly: close clients you do not need. |
| `resources/subscribe` is refused | That `orch mcp` process follows 256 distinct URIs, or the URI exceeds 527 bytes or an identifier/alias exceeds 256 bytes | Unsubscribe to free a slot; for `-32602`, correct the URI. Oversized strings are refused before retention. |
| The prompt-mode header temporarily shows the old value during an F3 change | Its own asynchronous write is still pending | Wait for its answer. A pushed invalidation received meanwhile is refreshed after the usual debounce on success or refusal, without another key press or event. |
| With dispatch on, a new or unblocked task does not start within about a second | The task is not eligible: dispatch is off, its goal is paused, its agent is busy, disabled or at capacity, it waits out a retry delay, or a failed preparation is backing off. A long scheduling check can also delay the next one. | `orch daemon status` (dispatch ON?), `orch task show <id>`, `orch logs --task <id>`. The periodic check still runs every `scheduling.poll_interval_ms`; a wake never overrides these checks. |

The engine's per-operation domain-event buffer is not capped: it holds the events of one operation until
the operation releases the permit and grows with the number of events the operation emits. Commit metadata
(256 entries / 64 KiB), subscription counts and staged output have separate limits; see
[How clients follow changes](manual/18-daemon.md#how-clients-follow-changes). An overflow design for in-process
listeners remains deferred.

## Retry diagnostics and the pre-upgrade backup

**Status: the migration is built; the commands are specified, not built.** The retry format and its migration, number
007, exist in the code of PR #578. An independent code review passed with conditions on 2026-11-29 and this entry
carries its two corrections; hosted CI on the actual merge is required before the change lands. The running daemon uses
the 1.0 file backend and SQLite is inactive, so no database in use has been migrated by it. None of the commands or
messages below (`orch db backup`, `verify` and `restore`, the sweep, and the refusals of a backup or an export) exists at
`main` `aa7cb89c1`. This entry states what an operator must know before a SQLite database is
activated and the migration changes it (issue 546; the spec's "Retry diagnostic format v2 (SQLite, issue 546)", ADR 0020
decision 11). Do not read it as a procedure you can run today.

### Purpose

The migration moves the ordered chunk list of every long retry diagnostic out of the `retry_queue.error` document into
rows of a new table, `retry_blob_refs`, and it does this in one transaction when a start finds a database that is one
version behind. It writes no object and opens none. The notes below say what that migration costs you if it goes wrong
and what its safety copy does and does not give back.

### Prerequisites

- A verified build that contains the migration. T24's activation waits for a verified commit of `main` that contains it,
  so a database in use is never migrated by an earlier build.
- A backup taken **before** the upgrade, with `orch db backup` (R75; specified, built by T23). It is one directory that
  holds the database, every blob the database names, the repositories and a manifest with hashes. It is the only
  restorable point of database and blobs.

### What the safety copy is, and is not

Before it migrates a database that holds a project, the daemon writes `backups/pre-migration-v<from>-<UTC time>/` (R124).
It keeps the two newest such copies and removes older ones after a start that migrated.

| Asset | Does the copy give it back? |
|---|---|
| Database rows as of the migration | Yes, while the copy exists |
| Every write since the migration | **No.** All are lost |
| Blobs that only the copy's rows name | Only until the sweep deletes them, 7 days after their last naming row (R60). Retry rows are short-lived, so most long diagnostics in the copy lose their blobs first. `orch db verify --blobs` then names each blob deleted since |
| Blobs that live rows still name | Yes |

The copy is a database recovery point. It is **not** a restorable point of database and blobs.

### Steps

1. Stop here if the daemon is not on a build that contains the migration, or if you have no backup of this data
   directory made with `orch db backup`.
2. Start the new daemon. Expected: it writes `backups/pre-migration-v<from>-<UTC time>/`, then migrates. The log counts
   the retry rows as three numbers: unchanged (inline), converted and left. The numbers carry no task id and no text.
3. A `left` count above zero means the database already held retry rows that the migration refuses to touch (text that
   is valid UTF-8 but not a valid document, one with a wrong chunk count, a NULL, one over 4 MiB). They are unchanged
   and read as damaged. Go to "A damaged retry row holds a sweep". A row whose text is not valid UTF-8 is different: if
   it is at most 4 MiB the migration aborts instead (next table), and only above 4 MiB is it left.

### Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| The start fails with `retry format v2 conversion differs` | The migration compared a converted row with the original and found a difference, so it rolled back. The database is at the previous version with every row as it was, and the previous binary opens it | Do not retry in a loop. Each failing start writes one more copy under `backups/` until the disk floor refuses the start (R124; copy retention on a failed start belongs to #104). Keep the logs and report it |
| The start fails with `invalid utf-8 sequence` in the migration error | A retry row's `error` value of at most 4,194,304 bytes is stored as TEXT but is not valid UTF-8. The migration reads each such value as text, so the read fails, and a native read failure is not a refused document: it aborts the migration, rolls back every write and leaves the database at version 6. The error text does not name the row. The previous binary opens the database. A value over 4,194,304 bytes is never decoded and is left in place instead. No writer produces this damage: it comes from corruption or a hand edit | Do not retry in a loop: every failing start writes another pre-migration copy under `backups/` until the disk floor refuses the start (#104), and the same copy of the database fails the same way each time. Keep the logs and report it. No repair command exists, and the migration does not skip the row |
| Any other migration failure | The migration aborts on every failure that is not a refused document: a statement error, a type error, an allocation failure or a failed comparison. Same state as above | As above |
| A sweep, backup or export refuses and names a task (T15, T23; specified) | One retry row of that project is damaged: a NULL or oversized document, text that is not JSON, a wrong chunk count, a chunk row that is missing, a missing registration, or a native column that is invalid. A complete set of names cannot be trusted | The hold is for that project only. It ends when the row is replaced by a new write for the task, or removed (starting a run for the task and cancelling it both delete its retry row: R35, R37). No repair command exists; T22's `orch db verify` reports every failing row, and the RUNBOOK will name any repair when it exists |
| `orch db verify` (T22; specified) lists chunk rows with no header | Damage that this code never writes. The objects they name stay pinned | Report it. Do not delete rows by hand |
| `orch db verify --blobs` (T22, specified) reports an incomplete check | A registration with an unreadable checksum makes the check incomplete. The report cannot name that registration | Report the incomplete check and preserve the database for diagnosis. |

### Do not do these

- **Never replace `orch.db` by a copy's file by hand.** The copy keeps its lineage and epochs, so the next claim can
  reissue a lineage-and-epoch pair that a later lease already held, and the live-process check of a restore never runs
  (R77, R100).
- **Never delete blobs by hand** to clear a hold: other rows and projects can share their bytes.

### Rollback

- *Before any database is activated:* revert the change. A database already at the new version is refused by the
  reverted binary and is recreated by import from the untouched 1.0 directory.
- *After the migration committed on a database in use:* there is no way back in place; the older binary refuses the
  newer version. The only procedure is `orch db restore` of the pre-migration copy (R124, R76), which is a restore in
  every respect: a new generation and lineage (R77), refused while a recorded run's process is alive (R100), and it
  lists the identities and tokens it re-enables and asks for confirmation (R78). **That restore is not built and not
  proven across schema versions:** which binary restores a copy of one version over a state of the next, and that the
  restore does not migrate the copy again, is not specified yet (T23). The restore loses every write since the
  migration. Restore the backup you took before the upgrade instead if you need the blobs.

Restore relies on programs running as your user leaving the data directory alone, so close any that could
change it before restoring.

## Unconfirmed packed backup publication

The T23 packed export writer is built and switched off. This guidance applies once `orch db export --to <file>`
is enabled.

Publication is unconfirmed if the archive was linked and syncing its directory failed, or if a link error
left it unclear whether the archive was linked. **Keep the directory backup in either case.** Leave any
entry at the destination in place. Treat even a visible, readable archive as unconfirmed and use the
directory backup as your recovery copy. See [Packed archive container](specs/2026-11-20-sqlite-storage.md#packed-archive-container)
for the publication rules.

## Staged SQLite goal counter damage

The SQLite goal adapter is internal and inactive; the running daemon still uses file storage.
Its `CounterMissing`, `CounterNegative` and `CounterBehind` errors indicate inconsistent staged
storage. A nonpositive surviving goal position is also damaged metadata. Create and move refuse
these states without consuming a position. Delete retains the durable high-water mark.

Never reset a counter from the maximum surviving row position: deleted rows may have used higher
positions, so that reset loses allocation history. If every row has been deleted, a missing counter
cannot be distinguished from a new family. Import/export must preserve those durable marks.

After SQLite activation, supported verification and restore tooling must guide recovery before
mutation resumes; those commands and that recovery workflow are not supplied by this internal slice.
T22 owns verification of positive positions, nonnegative counters, presence for nonempty families
and positions no greater than the matching counter. T21/T23 own import/export and restore obligations.
Do not treat this note as an available repair command or manually rewrite counters.

## Corrupt lock file

**Symptom.** `orch daemon start` (or `orch serve`, `orch run --watch`) exits 4 with
`orch daemon already running (PID unavailable)`, and `orch daemon status` exits 7. orch 0.13.0 printed
`Orchestrator already running (PID: undefined)` for the same cause.

No daemon is actually running. The words `PID unavailable` are the tell.

**Cause.** `.orchestry/orchestry.lock` holds something that is not a decimal PID — empty, truncated, or
garbage. A lock whose PID parses is handled correctly (a dead PID is replaced, a live one is reported with its
number); a lock whose PID does **not** parse is refused and **never cleaned up**. The 60-second staleness
escape hatch does not apply, because reaching it requires a parseable PID.

**In orch 0.13.0 the suggested command will not help you, and neither will the dashboard.** This is the part worth knowing:

- the hint says `Use: orch status`, but `orch status` is deliberately mtime-blind and **reports the project
  unlocked** on a corrupt lock — so it tells you nothing is wrong;
- `orch status` also prints `watching` whenever `state.json` has a `pid` field, with **no liveness check**.
  After a `SIGKILL` the field is still set, because the graceful shutdown never ran, so it says `watching`
  indefinitely;
- in the **TUI**, a refused lock becomes **silent observer mode** — a badge, no message. You get a dashboard
  that appears to be watching someone else's orchestrator, forever.

The remedy lives here rather than in the code.

**Recovery.**

1. **Confirm no daemon is running.** Do not skip this; deleting the lock under a live daemon makes it report
   `ownership: LOST`. `orch daemon status` must exit 7 (a daemon whose `.orchestry/` was replaced also exits 7, with
   `wrong_project`), and `pgrep -fl orch` (Linux: `pgrep -af orch`) must show no `orch daemon start`, `orch serve`
   or `orch run --watch`; for one that is listed, `lsof -p <pid> | grep daemon-owner` shows the `.orchestry/` it holds (for a
   replaced `.orchestry/`, the old path). If you cannot verify the process and project, do not signal it or remove the
   project's lock. Then inspect the lock.
   ```bash
   orch daemon status ; pgrep -fl orch
   cat .orchestry/orchestry.lock        # inspect what is actually in there
   ```
2. Delete the lock:
   ```bash
   rm .orchestry/orchestry.lock
   ```
3. Start the daemon again: `orch daemon start`. If it fails again immediately with a *numeric* PID, that PID is
   real — find it before deleting anything.

**Prevention.** Nothing in r-orch writes a malformed lock; this comes from an interrupted write, a full disk,
or external editing.

---

## A workspace merge needs a project Git identity

The checked workspace merge uses the project's local Git `user.name` and
`user.email` for both the author and committer. On a peer worker, set them in
the worker's project repository. Run these commands from that repository.

```sh
git config --local user.name "Your Name"
git config --local user.email "you@example.com"
```

If either setting is missing, the task goes to **Review** with its branch and
work folder retained. Check out the intended target branch in the project
root and run the exact manual merge command in the task's proof. It has this form.

```sh
git merge --no-ff refs/heads/<task-branch> -m "Merge <task-branch>"
```

## `serve --once` hangs on a task in `review`

**Symptom.** `orch serve --once` runs, logs activity, and then never returns. No timeout. Ctrl-C works.

**Cause.** `--once` polls until **every** task is terminal, and the terminal statuses are
`done`, `failed`, `cancelled` — **`review` is not among them**. A task that lands in `review` and has nothing
to approve it blocks the loop forever.

**This is reachable out of the box.** The `agt_creator` agent that `orch init` creates ships with
`approval_policy: suggest`, so a task assigned to the default agent will sit in `review` and hang `--once`.

**Three escapes**, in order of how often they are the right answer:

1. **Set the agent's approval policy to `auto`** so completed work self-approves:
   ```bash
   orch agent edit <agent-id>          # opens $EDITOR; set approval_policy: auto
   ```
2. **Give the task review criteria**, so auto-review decides:
   ```bash
   orch task add "..." --review-criteria test_pass,typecheck
   ```
   All criteria passing transitions `review → done`.
3. **Approve out of band**, from another shell while `--once` is still polling:
   ```bash
   orch task list --status review
   orch task approve <task-id>
   ```

**In CI**, prefer (1) or (2). An unattended `--once` that can reach `review` will hang the job rather than
fail it, which is the worse failure mode.

---

## Rebuilding an index after a lost update

> **Legacy procedure.** This entry describes orch 0.13.0, where several processes wrote the stores. With the
> daemon as the only writer, two writers can no longer leave an index behind its files; a crash of the daemon
> between the two writes still can. The daemon rebuilds a **missing or corrupt** `_index.json` at start, but not
> one that is stale and still valid. The procedure with a daemon: `orch daemon stop`, remove the affected
> `_index.json`, `orch daemon start`; never remove an index while the daemon runs. A listing that an earlier
> version left inconsistent on a disk that ignores case (a deleted context key or agent that is still listed, or
> one key listed under two spellings) is not repaired by upgrading and is not detected by `orch doctor`; remove the
> affected `_index.json` as above to rebuild it from the files (`orch agent remove` cannot clear a listed agent
> whose file is gone: it reports `Agent not found`).

**Symptom.** `orch task show <id>` returns the task, but `orch task list` and `orch status` do not show it,
and the orchestrator never dispatches it. The entity's `.yml` file exists on disk.

**Cause.** Each store keeps an `_index.json` cache alongside the individual entity files. Current orch
serialises every index read-modify-write across processes with `<store>/.index.lock` (waiting at most 5 s), so
two current writers creating different entities keep both entries. The entity file and its index entry are still
written as two separate steps, not one transaction, and a writer that does not take the lock (an older orch
binary, a hand edit) can still overwrite the index. A crash between the two writes, or such a writer, leaves the
index behind the files. See [ARCHITECTURE.md §2.1](ARCHITECTURE.md#21-daemon-ownership-guarantees-and-limits).

This is a documented hazard with a one-command recovery.

**Recovery.** Delete the index; the next read rebuilds it from the entity files, which are the source of
truth:

```bash
orch daemon stop
rm .orchestry/tasks/_index.json
orch daemon start --detach
orch task list
orch daemon dispatch on
```

For another store, remove `agents/_index.json`, `goals/_index.json`, `context/_index.json` or
`messages/_index.json` instead. `orch task list` then lists every task again. Run the last line only if dispatch was on
before. Instead of `--detach` you can run `orch daemon start` in a pane you keep open and the other commands in a
second shell.

Safe with the daemon stopped. Never remove an index while a daemon runs. There is **no command that does this for you**, and nothing reports the divergence —
the only symptom is the disagreement above.

**Prevention.** Avoid running mutating commands (`task add`, `agent add`, `goal add`), or `orch mcp` clients that
change the project, concurrently with a `serve` or `run --watch` during bulk changes, and do not mix orch
versions on one project. `teams/` and `runs/` have no index and are immune.

**The inverse case, worth knowing while you are here.** A listing reads only the index — it never opens the
entity files — so the failure can run the other way too: a **corrupt or truncated** `tasks/<id>.yml` is
**invisible** to `task list`, which keeps serving the stale-but-valid index entry. It surfaces on
`task show <id>`, or once the index is rebuilt. So a healthy-looking `task list` is **not** evidence that
your entity files are intact. If you suspect corruption, force the read:

```bash
orch daemon stop && rm .orchestry/tasks/_index.json && orch daemon start --detach && orch task list
```

If dispatch was on before, turn it back on with `orch daemon dispatch on`.

A rebuild reads every file and **fails loudly, naming the offending one** — which is what you want when
diagnosing, and is why the rebuild is the diagnostic as well as the repair.

---

## `state.json` parse failure

**Symptom.** Every command that reads orchestrator state fails, immediately and identically, after a crash or
power loss.

**Cause.** `.orchestry/state.json` is truncated or corrupt. Writes are atomic against *process* crashes
(temp file + rename), so a half-written file means the machine lost power or the filesystem did not order the
data before the rename.

**Recovery.** The file is **runtime state, not your data** — tasks, agents and goals live in their own files
and are untouched. Delete it:

```bash
rm .orchestry/state.json
```

The next run recreates it from defaults. What you lose: cumulative statistics (`total_runs`, token totals,
runtime), the retry queue, and the record of what was running. Tasks left mid-flight will be reconciled on the
next `start_watch` — `in_progress` tasks with no live process are cancelled rather than retried, so agents do
not redo committed work.

Check also for a stale lock afterwards ([above](#corrupt-lock-file)).

---

## State-file temp litter

**Symptom.** Files named `.state.json.<8 hex>.tmp` (or `.<entity>.yml.<hex>.tmp`) accumulate in
`.orchestry/`.

**Cause.** `atomic_write` writes a temp file and renames it. A process killed **between** the write and the
rename leaves the temp file behind; cleanup only runs on the write's own error paths.

**These files are inert.** Directory scans filter by `.yml`/`.json`, so index rebuilds ignore them, and
`.orchestry/.gitignore` keeps them out of git. They cost disk and nothing else.

**Recovery.** Delete them whenever you like, including while the orchestrator runs:

```bash
find .orchestry -name '*.tmp' -delete
```

Nothing sweeps them automatically and nothing reports them, so add this to periodic maintenance on a
long-lived deployment.

---

## `serve:started` precedes the batch check

A foreground `orch serve` is the daemon and writes no `serve:started` record; treat it as up once it prints
`listening <socket>`, or once `orch daemon status` exits 0.

`orch serve --once` logs `serve:started` after it has reached the daemon but before the daemon accepts the batch.
When dispatch is on (exit 2) or another batch runs (exit 4) you get one `serve:started`, possibly `serve:diagnostic`
records, no `serve:finished`, and the refusal on stderr. Treat a batch as running only after a later record, and
check the exit code.

---

## Debugging

Internal diagnostics go to **stderr** and never to stdout, so they cannot corrupt `--json` output or the log
stream.

| Variable | Effect |
|---|---|
| `ORCHESTRY_DEBUG=1` | Installs the tracing subscriber and dumps the full error chain on failure |
| `RUST_LOG=…` | Standard `tracing-subscriber` filter, e.g. `RUST_LOG=orch_engine=debug,orch_infra=trace` |
| `ORCHESTRY_GLOBAL_CONFIG_PATH=<path>` | Redirects `~/.orchestry/global.yml`. Useful for isolating a test run from your real settings |

```bash
ORCHESTRY_DEBUG=1 orch run <task-id> 2>debug.log
```

For `orch mcp`, stderr belongs to the MCP client, which may discard it; see
[Capturing `orch mcp` diagnostics](#capturing-orch-mcp-diagnostics). On that path the MCP SDK's `debug` and
`trace` events, which carry tool arguments and results, are never recorded, whatever `RUST_LOG` says.

Without `ORCHESTRY_DEBUG` (and without `RUST_LOG`), tracing output is suppressed, except the process-spawn warnings
of a daemon start. You do not need it to tell the lock cases apart: `orch daemon start` exits 4 and names the case.
`orch daemon already running (PID <pid>)` means another daemon owns the project;
`the project lock .orchestry/orchestry.lock is held by live PID <pid>; …` means a live process holds the lock file;
`orch daemon already running (PID unavailable)` means no PID could be read: if `orch daemon status` exits 7 as well,
see [Corrupt lock file](#corrupt-lock-file). **For anything these messages do not explain, set
`ORCHESTRY_DEBUG`.**

Other useful reads:

```bash
orch logs --task <task-id>            # run metadata + rendered events
orch logs --task <task-id> --json     # the Run records, including the full prompt
cat .orchestry/runs/<run-id>.jsonl    # raw append-only event log
orch doctor                           # adapter availability — note it checks nothing operational
```

`orch doctor` reports whether the AI CLIs are installed and whether you are in a git repository. It does
**not** check the lock, the state file, index consistency, or disk space. With a daemon it exits 0 even when
checks fail. Without one it runs no check and exits 7 (3 outside a project).

---

## An adapter reports a terminal failure

A child exit status of 0 can still leave a run failed when the provider reports a terminal failure
without a later successful completion. Look for `Grok reported an error`, `OpenCode reported a failed step`,
`Cursor reported a failed result`, `Claude reported an error`, or the provider's own message for a
failed Codex turn (with `Codex reported a failed turn` as the fallback). An explicit Cursor failure also fails the run if the child exits nonzero. Use
`orch logs <run-id>` to inspect the stored provider events. The task retries if it has attempts left.

---

## Claude reports a failed result

Run `orch logs <run-id>` and look for the terminal diagnostic `Claude reported a failed result`. In a
local run, orch treats a parsed Claude result as a failure when it has `is_error: true`, a `subtype`
starting with `error_`, or `terminal_reason: max_turns`. A child exit status of 0 still leaves the run
failed. The diagnostic can include the `terminal_reason` and `subtype` in parentheses. A `max_turns`
reason means Claude reported reaching its turn limit. The diagnostic omits missing or blank markers
and displays `unrecognized` for nonblank markers outside the allowed form of 1–64 ASCII characters
from `a–z`, `0–9`, underscore and hyphen.

With attempts remaining, the task goes to `retrying` and waits for its configured backoff. Waiting
dependents stay blocked. When the attempt budget is exhausted, the task goes to `failed` and orch
also marks its nonterminal dependents `failed` without dispatching the waiting tasks. A dependent's
cascade reason identifies the failed prerequisite and includes its terminal diagnostic.

The terminal diagnostic and cascade reason omit free text from the failed result. The active local
event stream omits the stored `done` event. The automatically assembled retry prompt uses the
diagnostic and selects previous output from ordinary output and error events, which can contain their own text.

The human `orch logs <run-id>` output also shows a separate preview of each returned event. For the
failed result's `done` event, this preview can show provider fields as serialized JSON, including JSON
escapes, in up to 80 UTF-16 code units. A character that would cross that boundary is omitted whole.
Use `orch --json logs <run-id>` to read the stored events in the log window, which defaults to the
last 50 events. For storage, orch reserializes the parsed result, keeping up to 8,192 Unicode scalar
values and appending an ellipsis if truncated. The run records reported token usage separately. A
configured peer can also forward a [bounded copy of the result event](#mirrored-claude-progress-is-shortened)
through its separate event stream.

---

## Claude stdout frame exceeds the limit

Run `orch logs <run-id>` and look for either terminal diagnostic.

```text
Claude stdout frame exceeded 1048576 bytes; the run was stopped
Claude stdout frame exceeded 1048576 bytes; the child could not be confirmed stopped
```

Claude stdout frames can contain up to 1,048,576 raw bytes. The terminating LF is excluded and a CR
counts toward the limit. The reader rejects a frame as soon as it exceeds the limit, even without a
terminating LF. The overflow diagnostic contains no frame content or child exit code. The adapter
reports `ProcessCrash`. The recorded failure kind can come from an earlier error event.

For this overflow, orch closes stdout and asks the child owner to signal the group while the leader
is unreaped. The owner handles SIGTERM and, if needed, SIGKILL. There is no fallback that signals
by recorded PID. Cleanup can wait up to 25 seconds across the 10-second SIGTERM grace period and
three five-second waits for the owner replies and final exit. Cancellation observed before
reporting takes precedence, including cancellation during cleanup. Cleanup runs within its bounds
before the adapter checks cancellation again.

The first message confirms the leader exited. Descendants can survive either outcome, including
processes that inherited the pipes. With the second message, check for the leader as well as any
descendants on the machine where the run executed. Use the process listing in
[Stray agent subprocesses after a cancel](#stray-agent-subprocesses-after-a-cancel) and verify current
process identity before taking cleanup action. A recorded PID alone is insufficient.

Reduce the amount of text the task asks Claude to return in a single result or tool event. For
example, split the work into smaller tasks or ask for a short summary with large output written
to a file. Check the task's status before retrying. If it is already `retrying`, it has a scheduled
attempt. If it is `failed`, use `orch task retry <id>` after correcting the task or output source.

### Mirrored Claude progress is shortened

For Claude runs on a peer worker, each forwarded event's `data` is limited to 32,768 serialized
JSON bytes, 1,024 JSON values and a maximum depth of 32 (root at depth zero). To fit an oversized
copy, orch tries shortening long string values to a UTF-8 prefix of up to 4,096 bytes and appending
`…`. If the copy still exceeds the limits, `data` is replaced with
`{"truncated":true,"message":"event too large for remote frame"}`.

The worker's replay ring holds up to 1,000 events per execution. That is at most 31.25 MiB of
serialized event data for a Claude run, plus event metadata. Heap use also includes parsed JSON
and allocation overhead. Check the worker's own run log for more detail. Its existing storage
limit still applies, and terminal outcomes travel separately from the forwarded progress.

---

## Stray agent subprocesses after a cancel

**Symptom.** You cancelled a task, force-stopped an agent, or shut the orchestrator down, and a process the
agent started is still running — often reparented to init (`ppid 1`).

**Cause.** Stopping an agent sends `SIGTERM` to the whole **process group**, then waits for the **direct
child** to exit and returns. The final `SIGKILL` sweep of the group never happens. A process forked in the
window between the group signal and the child's death **inherits the group without having been signalled**,
survives, and is reparented. Load-dependent, so it shows up under contention rather than reliably.

**Spotting it.** Agents are spawned into their own process group whose **group id is the child's pid**, and
that pid is in the run record:

```bash
# the pid for a task's most recent run
orch logs --task <task-id> --json | grep -o '"pid":[0-9]*'
# or straight from disk
grep -h '"pid"' .orchestry/runs/*.json

# anything still alive in that group
ps -eo pid,ppid,pgid,stat,etime,args | awk -v g=<pid> 'NR==1 || $3==g'
```

A row with `ppid 1` and an `etime` older than your cancel is a survivor.

**Cleanup.** Signal the group explicitly, which is the step that was skipped:

```bash
kill -TERM -<pid>      # note the leading minus: the GROUP, not the process
sleep 2
kill -KILL -<pid>      # if anything remains
```

Check before you do: confirm the group id is the one from the run record, and that no *current* run is using
it. A recycled pid would make you kill an unrelated group.

**Prevention.** None available at the operator level — it is inherent to the cancel path. If stray processes
are a recurring problem in your deployment (long-running builds, test runners that fork), prefer
`workspace_mode: worktree` so survivors at least operate on a throwaway checkout rather than your working
tree.

---

## `timeout_ms` is not a timeout

**It is accepted, stored, displayed — and never enforced.** `orch agent add --timeout <ms>` and
`defaults.agent.timeout_ms` (default `3600000`) write a field that **no code reads**. If you set it expecting a run to be killed after an hour, nothing will kill it.

**What actually bounds a run** is `stall_timeout_ms` (default `600000`), and only partly:

| Situation | Bounded? |
|---|---|
| Agent emits no events for `stall_timeout_ms`, under `run --watch` or `serve` | **Yes** — the run is killed and the task fails or retries |
| Agent keeps emitting events but never finishes | **No** — every event refreshes the stall clock, so it runs forever |
| `orch run <task-id>` or `orch run --all` | **No stall detection at all** — these wait for completion, so a hung agent wedges the command indefinitely |

The last row is the one that catches people: stall detection lives in the watch loop's reconcile phase, so
the one-shot commands have none of it.

**What to do.**

- **Don't rely on `timeout_ms`.** Leave it at the default; changing it has no effect.
- **Bound it outside r-orch.** For one-shot runs, wrap the command:
  ```bash
  timeout 3600 orch run <task-id>
  ```
  In CI, set a job-level timeout — that is your real backstop.
- **Prefer `serve` or `run --watch` for unattended work**, so `stall_timeout_ms` is at least active, and tune
  it per agent (`stall_timeout_ms` in the agent's config) rather than reaching for `timeout_ms`.
- **To stop a wedged run by hand:** `orch task cancel <task-id>`, then check for survivors as
  [above](#stray-agent-subprocesses-after-a-cancel).

The inert field and the one-shot gap are not fixed: the field name and shape are part of the `--json`
contract.

---

## Nested agent sessions

**Hazard, with no guard in the product.** If you run `orch` from inside an agent session — a Claude Code
session, say — and dispatch a task to an agent whose adapter is `claude`, r-orch spawns a **nested** `claude`
process inside the session you are already in. Nested sessions compete for the same credentials and rate
limits, produce interleaved output, and are hard to attribute.

**r-orch itself does not prevent it.** It sets exactly three environment variables on every child —
`ORCH_AGENT_ID`, `ORCH_AGENT_NAME`, `ORCH_TASK_ID` — and inspects **no** session marker. There is no
`CLAUDECODE` check in r-orch, and no guard is planned. Do not expect one.

**In practice the `claude` CLI usually stops it for you — by failing.** Recent Claude Code versions set
`CLAUDECODE=1` in the session environment, and the `claude` CLI refuses to start a *nested* session when it
sees it. Adapters inherit the parent environment and only overlay their own keys — verified: nothing in
r-orch calls `env_clear`, so every variable in your shell reaches the child — so `CLAUDECODE` arrives with
it. The visible result is that **every `claude`-adapter agent exits immediately**, the task fails, and
`orch logs` shows a near-instant non-zero exit rather than any useful agent output. If you see that pattern
inside an agent session, this is why; it is the outer CLI declining, not an r-orch fault.

**What to do:**

- **Preferred — run from a plain shell.** `orch serve` and `orch run` belong outside any agent session.
- **If you must drive r-orch from inside one**, use `shell`-adapter agents: they spawn `bash -lc <command>`
  and start no AI CLI, so the guard is irrelevant.
- **To force it anyway**, strip the variable for r-orch and everything it spawns:
  ```bash
  env -u CLAUDECODE orch serve
  ```
  Understand what this does: it removes the guard rather than satisfying it, so you get genuinely nested
  sessions competing for the same credentials and rate limits, with interleaved output that is hard to
  attribute. Use it knowingly, not as the default fix.

---

## Mouse capture holds the pointer

**Symptom.** `orch tui` is running and you cannot select text with the mouse: dragging moves the
dashboard's selection instead of highlighting, and your terminal's own copy-on-drag does nothing.

**Why.** The dashboard asks the terminal for mouse reports (DEC 1000 + 1002 + 1006), so button events are
routed to the application instead of to the terminal's selection handling. That is the trade mouse
support makes.

**Fix**, in increasing order of permanence:

```bash
# 1. In the dashboard: release the pointer for this session.
#    F2, or type the command:
/mouse off          # /mouse on to re-enable, /mouse status to check

# 2. Keep it: hold Shift while dragging (most terminals bypass reporting).
#    NOT under tmux — see below.

# 3. Start with it off, every time:
ORCH_TUI_MOUSE=0 orch
```

While capture is off the footer shows `⌨ F2 mouse`, so there is never a doubt about which mode you
are in.

**Under tmux.** Shift+drag is **not** the bypass here: tmux holds the *outer* terminal's mouse mode,
so Shift+drag selects raw outer-terminal cells, spanning pane borders and neighbouring panes rather
than the pane's text. Use `F2` or `/mouse off`, which also gives tmux's own drag-to-copy back.
`prefix [` copy mode works either way. And note that tmux must have `set -g mouse on` for clicks to
reach the dashboard in the first place — with it off, mouse support silently does nothing, which is
not a fault.

---

## A leaked mouse or paste mode after an abnormal exit

**Symptom.** `orch tui` is gone, but clicking in that terminal prints gibberish like `[<0;44;8M`, or
the shell receives it as input. Or a paste into that terminal arrives wrapped in `^[[200~` … `^[[201~`
(often shown as `[200~`), with the markers landing in your shell command instead of the text.

**Why.** Mouse reporting and bracketed paste are terminal modes the application turns on and is
responsible for turning off. Every normal exit does: `q`, a signal, a panic, and a terminal that hangs
up all run the same restore, and the disables are written *first*, before leaving
the alternate screen. `SIGKILL` and an abort cannot be covered — nothing runs on the way out.

**Fix.**

```bash
printf '\033[?1006l\033[?1002l\033[?1000l\033[?2004l'   # mouse SGR, mouse, bracketed paste
reset                                         # or just reset the terminal wholesale
```

---

## Secrets in agent config

**Agent configuration can hold credentials. r-orch protects those files better than you might expect — and not well enough to put a key in one.**

An agent's `env:` map is written verbatim into `.orchestry/agents/<agent-id>.yml` and passed to every child
process it spawns. So this puts a live key on disk in plain text:

```yaml
config:
  env:
    ANTHROPIC_API_KEY: sk-ant-...      # ← don't
```

**r-orch protects the file locally.** `.orchestry/agents/<id>.yml` and `.orchestry/config.yml` are written
**`0600`**, owner-only — and the mode is set when the temp file is created, so the file is never even briefly
world-readable. A file written at the process umask would typically be `0644`; r-orch is deliberately stricter.

**And git ignores the whole directory by default.** `orch init` appends `.orchestry` to your project's
**root** `.gitignore` (creating it if absent), so no entity file is committed unless you go out of your way.
Verify on your own project:

```bash
git check-ignore -v .orchestry/agents/*.yml     # should name the root .gitignore rule
git status --short | grep orchestry             # should be empty
```

**So the exposure is narrower than it looks — but it is not zero.** What remains:

1. **Someone force-adds or un-ignores the directory.** `git add -f .orchestry` works, and teams sometimes
   un-ignore it deliberately to share agent definitions. Once a key is in a repository, **`0600` protects
   nothing** — git preserves no mode beyond the executable bit, and anyone who can read the repo can read
   the key.
2. **Not every file is owner-only.** Orch writes the entity YAML files in `tasks/`, `goals/` and `teams/` with an
   owner-only mode, but `tasks/_index.json` (which holds every task's description), `goals/_index.json` and the
   message and context files follow the process umask. A credential pasted into a task description or context value may be
   readable by other local accounts, including group members, when file permissions, directory permissions and ACLs
   allow access. For what a 0700 `.orchestry` does and does not protect, see [Permissions of
   `.orchestry/`](manual/18-daemon.md#permissions-of-orchestry).
3. **The child process still receives it.** `env:` is passed to every agent the entry spawns, so anything
   that agent logs, echoes or sends onward can leak it.
4. **Backups and sync tools do not read `.gitignore`.** Dropbox, Time Machine, `rsync` without
   `--exclude` and most backup agents copy `.orchestry/` verbatim.

**Do this instead.** Leave the key out of the agent and let it inherit from the environment — children
receive the parent environment, overlaid with `env:` and the three `ORCH_*` variables:

```bash
export ANTHROPIC_API_KEY=sk-ant-...
orch serve
```

Use `env:` only for non-secret, per-agent settings.

**If a key has already reached a repository**, treat it as disclosed: rotate it first, then purge it from
history. Rotation is the step that matters — a purge alone leaves the key live in every existing clone.

**If you deliberately un-ignore `.orchestry/` to share agent definitions across a team** — a reasonable thing
to want, since those files *are* your agent and task definitions — then re-ignore the parts that can hold
credentials, and keep versioning the rest:

```gitignore
!.orchestry/
.orchestry/agents/
.orchestry/config.yml
```

The guidance is the same either way: **version the definitions if you want to, keep secrets in the
environment.**

---

## Remote task phases

**A task dispatched to a peer is `in_progress` here from the moment the controller reserves it** — before a
byte reaches the worker. So task views do not show that status for remote work; they show the phase the
worker last reported, in `orch task list`, `orch task show` and the dashboard's status chip:

| Shown | Means | What to do |
|---|---|---|
| `dispatched → 2com` | The request is queued locally. The worker has not acknowledged it. | Nothing, unless it stays. After **5 minutes of link time** (offline time does not count) the task fails with `remote 2com never acknowledged submit` and a cancel goes to the worker. |
| `queued @2com` | The worker holds a mirror that has not started. | If the WAITING column says `awaiting approval: orch task approve <id> on 2com`, that command has to be run **on the worker** — its own owner decides whether a peer may use a `suggest`/`manual` agent. |
| `RUN @2com` | The worker says its agent is executing. | Nothing. This is never shown without a running signal from the worker. |
| `RUN? (2com offline)` | The link dropped after the submit was written, so nobody here knows what the worker has. | Nothing. The next session's sync resolves it to queued, running or finished — or to a failure if the worker has lost the record. |

**A restart or a shutdown does not change any of this.** A graceful exit
(`SIGTERM`, the dashboard's `/pause`, a service-manager restart) **detaches** a
remote run: no cancel is sent, the worker keeps executing, and the entry stays
in `state.running` as `RUN?` for the next start to pick back up. Only a peer
that has been **removed** from the registry turns its runs into
`remote <alias> removed; outcome unknown`.

Two messages come out of the deadlines:

- **`tsk_x has been queued on 2com for 1h`** (`orchestrator:error`, once an hour, with the approve command as
  its context). A queued mirror is usually waiting for the worker owner's approval, which this side cannot
  grant, so it is **never** failed automatically however long it waits.
- **`remote lost execution record (2com: worker storage error: corrupt record)`**. The worker answered a sync
  with `unknown`: it has no execution record for the key. The parenthesis is the worker's own reason, and it
  is the part that says where to look — on the worker, in that example, at the mirror's task file. The task
  fails without a retry, and a cancel goes out in case the mirror becomes readable again.

### What the deadlines do not cover

- **`RUN?` has no deadline.** An execution nobody can account for — a dropped
  link, a detached shutdown, a rehydrated restart — waits for a sync, for as
  long as that takes. Nothing times it out, because the only thing that can
  resolve it is the worker. If the peer never returns, `orch remote remove
  <alias>` is the deliberate way to end it (that fails its runs as
  `removed; outcome unknown`). The joined SQLite daemon, not yet wired,
  refuses this while a run is open: cancel the run first, then see
  [removing a remote](manual/11-remote-agents.md#removing-a-remote-in-the-joined-daemon).
- **The clocks live in memory.** A restart starts every phase clock again, so a
  dispatched run gets a fresh five minutes and a queued one a fresh hour.
- **A clock counts reconciles, not wall time.** Each pass credits at most two
  poll intervals, so a laptop that slept for eight hours does not fail a
  dispatched run on the first tick after it wakes.
- **A deadline is final for the controller, not for the worker.** When a
  dispatched run is failed, a Cancel goes out, but if the worker's acceptance
  was merely slow, a success landing after that is dropped: the task is
  terminal and the key is no longer tracked, and the worker's mirror is
  cancelled on the next sync. Check the worker before re-running such a task,
  or the work may happen twice.

---

## Reading a peer's link state

`orch remote status` and `orch remote list` no longer print a bare `offline`, which covered three very
different situations:

```
  2com: offline (Peer closed connection; retry in 12s, attempt 5)
  2com: offline (Worker busy: controlled by mac; retry in 8s)
  2com: offline (connecting)
  2com: online v0.5.0
```

- **`attempt N`** is the number of consecutive dials since the last session that proved the peer healthy. A
  climbing count with a short `retry in` is the signature of a worker that accepts a connection and then
  closes it — look in the **worker's** `serve.log` and at `orch remote status` there, which reports
  `Listen: … (last session ended: <error>)`.
- **`retry in Ns`** counts down to the next dial. The backoff is 1, 2, 4, 8, capped at 15 seconds, each with
  ±25 % jitter — so the longest real wait is about 18.75 s — and it only resets after a session has cleared
  its sync fence and stayed up for 30 seconds. The disconnect event in the activity feed is debounced to one
  per distinct error per 30 s, so a peer that drops every session reports once, not once per redial; the
  `attempt` counter is what shows the rate.
- **`(version unknown)`** beside an online peer means that peer predates the version field in the handshake.
  Nothing is wrong with the link; it is an older build.
- **`Write peer status for 2com: Lock remote registry …: timed out after 5s`** means something held
  `.orchestry/remotes.lock` for over five seconds, usually an `orch remote add` or `remove` that is stopped
  or hung. A link records its status only under that lock, and only while its exact registry entry still
  exists, so that a removal cannot be undone by a late write. Until it can, the remote reports `offline`.
  Let the command finish or stop it; the next status write recovers. A registry that cannot be read
  (`Duplicate remote alias`, `Invalid remote alias`) is reported the same way: fix `.orchestry/remotes.yml`.

---

## Mirrors left behind on a worker

A **mirror** is the task a worker creates for a controller's request (labelled `remote-ctl:<controller id>`).
A mirror runs only while the controller that submitted it is connected, so one left behind by a controller
that never comes back would sit `todo` in a local agent's queue indefinitely.

The worker sweeps for those hourly, and once when `orch serve` starts listening. A `todo` mirror whose
controller has not been admitted for **24 hours** is cancelled with:

```
orphaned remote mirror: controller <instance id> absent since <timestamp>
```

A mirror can also be cancelled for two other reasons, and both say so on the
task:

- **`orphaned remote mirror: controller <id> no longer tracks execution <key>`**
  — the controller synced and did not list that key, so it has already
  accounted for the execution (finished, failed, or given up as unknown). This
  is the common one after a controller failed a run whose mirror it could not
  read.
- **`cancelled by controller <name>`** — an `orch task cancel` on the
  controller, or its reconcile, reached this worker.

Three things are deliberately *not* swept:

1. **`in_progress` mirrors.** They own a live local process, and the quarantine path owns that pid.
2. **The connected controller's mirrors.** A controller that is here now is not absent.
3. **A controller this worker has never recorded.** Its 24 hours start at the first sweep that sees it, which
   is also what spares mirrors that predate the feature.

Last-seen timestamps live in `.orchestry/remotes/_controllers.json` (owner-only). Deleting it restarts every
controller's clock; it is safe to delete.

To cancel one by hand, on the worker: `orch task cancel <mirror task id>`.

---

## Peer protocol compatibility

**Within one `PROTOCOL` number, every peer must tolerate every frame variant and every omitted field.** Both
sides of a link can be different builds — that is the normal case for a LAN of machines upgraded one at a
time — so a change that keeps the current `PROTOCOL` may only **add fields**, each with
`#[serde(default)]` (to read an old peer's frame) and `skip_serializing_if` (so an old peer reads ours
byte-identically to what it used to see).

A **new frame variant, a removed field, or a changed meaning for an existing one requires a `PROTOCOL`
bump**, because an old peer treats a frame it cannot parse as fatal and closes the session. A mismatched
`PROTOCOL` is refused at the handshake with `Peer protocol mismatch`, which is the honest failure: both
owners then know to upgrade.

**Downgrading is not symmetric.** A 0.5.0 build understands every frame this release sends, but it does
not have the behaviour behind them: it **cancels** remote runs on a restart or a `SIGTERM` instead of
detaching them, it never sweeps orphaned mirrors on a worker, and it shows a dispatched or queued remote
task as `RUN`. So a downgrade with remote runs in flight loses them, and the work may already have happened
on the worker. Drain remote work first, or check each worker's task list afterwards.

The rule is enforced by tests in `crates/orch-peer/src/protocol.rs`, in both directions — current frames
parsed by a copy of the previous release's shapes, and previous-release JSON parsed by the current frames.
If you add a field, extend those tests; if you cannot keep them passing, you need the bump.

## Copying text from the dashboard

1. Focus a text section or open its viewer. Ctrl+Y copies the whole field/representation; viewer `y` copies its selection. Open F6 and choose
   Copy selection or an explicit destination with arrows/Tab and Enter. F6, End, Enter explicitly chooses **Copy on this host**. The mouse
   Copy chip/carousel offers the same actions. F1 shows the full matching request status and route guidance.
2. **Copy requested from terminal** acknowledges emission only. The terminal must support and permit OSC 52.
   Under tmux, `set-clipboard on` permits application requests subject to terminal policy; `external` ignores
   application requests. Orch never changes this setting. Choose Copy on this host when the host clipboard is
   the intended destination. With SSH, that host may be the server rather than your client.
3. Under GNU screen the unwrapped OSC path is unsupported. Choose the host route or retry outside screen in a
   supporting terminal. Auto under screen still requests the terminal; it does not write both clipboards.
4. In `orch web`, request copy, then click **Copy to clipboard**. A secure context and browser permission are
   needed. Denial or an insecure page exposes a selectable text box. Select that text and use the browser's
   ordinary copy command. The client never reads the clipboard.
5. **Busy** means the bounded host worker/tickets are occupied. Let results drain; a timed-out OS call cannot
   be killed by the UI and no replacement worker is spawned. Native failure does not trigger a terminal write.
   Requests over 64 KiB on the terminal route or 1 MiB on the host route are refused whole; select less text.

The viewer includes the pressed glyph in a drag. Textarea selection uses insertion-position endpoints, so the
same reverse drag can copy one fewer glyph there. Both preserve original source bytes. F2 releases capture for
terminal-native selection. Hardware Option/Alt delivery depends on the terminal profile; use F6/arrows/Enter
when modified copy keys are unavailable. Native Terminal.app/iTerm2 profiles and a real clipboard smoke have
not been verified for this change; fake-sink tests do not prove OS delivery.

## Editor exits and session drafts

A changed editor offers Continue, Keep draft and Discard before navigation drops its edits. Keeping a draft
uses RAM only, keyed to the edited form/entity. Reopening offers recovery; full/oversized draft storage refuses
the save visibly. Quitting with drafts asks for confirmation and discards them on exit. A signal exits without
an interactive prompt. Drafts do not survive crashes or restart, and wall-clock backsteps are not a durability
mechanism. On a primary submit error, correct the retained form and retry. A partial post-create failure names
the created entity; repair that entity rather than creating a duplicate.

## The agent shop picker

**Symptom.** `orch agent shop` prints `  Cancelled.` at once, or prints a table instead of the interactive picker.

**Cause.** The picker draws only when stdin **and** stdout are terminals. With stdout redirected (a pipe, a file,
a CI log) the command prints the same table as `--list`; with a terminal on stdout but stdin not a terminal
(`echo | orch agent shop`) it cancels immediately. Both are exit 0 and neither creates an agent. The command
needs an initialised project; elsewhere it prints `Not initialized` / `Run: orch init`. `--json` and `--quiet`
are ignored here.

**Fix.** Run it from an interactive terminal inside a project, or use `orch agent shop --list` and add the
agent you want with `orch agent add`.

**Display.** The picker fits every row to the terminal width and counts its heading, blank lines and footer
against the terminal height, so it should never wrap or scroll the heading away. On a terminal narrower than
the full help it chooses the widest heading that fits: `AGENT SHOP  ↑↓ move · enter select · q cancel`,
then `AGENT SHOP  ↑↓ Enter q`. At 30 and 40 columns the compact heading keeps all three keys visible;
below its display width it is cut with an ellipsis. The footer `n-m of total` appears only when the list is
taller than the terminal. The template slice reads the current size before each frame, retaining the event-loop
correction for a resize received together with a keypress; heading state-machine tests alone do not prove that case.

## Structured output for `doctor`, `logs --follow` and `serve`

**Symptom.** `orch --json doctor` (or `--yaml doctor`) piped into a parser fails on the first line;
`orch --yaml logs --follow` or `orch --yaml serve --once` prints text or JSON Lines, not YAML.

**Cause.**
- `doctor` prints its human header (`  orch doctor · checking adapters and dependencies`) to **stdout** before the
  structured document, whichever of `--json` or `--yaml` is given. The header is older than `--yaml` (master
  prints it under `--json` too), and `--yaml` does not change it. Without a daemon, `doctor` ignores both flags
  and prints a plain-text discovery note; the exit code (7, or 3 outside a project) is the signal.
- `logs --follow` prints a text banner and then live events; `serve --once` writes JSON Lines
  (`--log-format json`, the default) or text. `--yaml` changes neither, and it never changes the on-disk `.jsonl`
  logs. A foreground `serve` is the daemon: it prints `listening <socket>` and `dispatch on`, no event lines, and
  its operator diagnostics go to stderr regardless of `RUST_LOG` (to `.orchestry/daemon.log` when detached).
  Arbitrary error details are omitted there; use `orch logs --follow` for the live error text and context.
- A failing command prints its error as text on stderr under every output flag; stdout is empty.

**Fix.** For `doctor`, drop the leading header lines before parsing: `orch --json doctor | sed '1,2d'`. For
streams, parse the JSON Lines `serve --once` writes, or poll `orch --yaml logs --task <id>` for run metadata. To tell an
error from output, check the exit code; never parse stderr as YAML or JSON.

## File mutations: `update` and `patch` failures

Applies to `orch agent|task|config update|patch -f FILE` ([guide](file-mutations.md)). Every failure leaves the
definition unchanged, because parsing, merging and validation finish before anything is written.

| Symptom | Cause | Fix |
|---|---|---|
| `<source>: mutation lock timed out after 5 s; retry` (exit 1) | The daemon was running another change that holds `.orchestry/.definition.lock` (another `update`, `patch` or `edit`, `agent add`, `config set`, a prompt-mode change or `org deploy`) and kept it for 5 s. It releases the lock when that operation ends. | Retry. If it persists, `lsof .orchestry/.definition.lock` names the process that holds it: normally the daemon, and if it is hung see [A hung daemon](#a-hung-daemon). Do not delete the file. |
| `read mutation input` (exit 1) | The `-f` file cannot be read: missing, unreadable or a permission problem. The message does not name the path or the OS reason. | Check the path and permissions yourself (`ls -l FILE`). |
| `<source>: <field>: read-only field` / `unknown field` / `required string` (exit 2) | The document names a field that cannot be written, does not exist or is missing. | Fix the document. `orch --yaml agent show <id>` shows the shape; read-only fields can be echoed back in `update` only when unchanged. |
| `Agent not found: <name>` (exit 1) | `update`/`patch` take the id (`agt_…`), not the name. | `orch agent list` for the id. |
| `cannot mutate a running or remote agent definition` (or task) | The target is running, `in_progress`, remote (`@` in the id) or mirrors a remote task. | Stop or cancel the run first, then retry; remote entities are changed on their own host. |
| `labels: remote-ctl: and exec: prefixes are reserved for worker mirrors` | A label uses a reserved prefix. | Use another label. |
| You are unsure whether a failed or interrupted command saved | The write is a temporary file renamed over the target; a crash after the rename but before the output has still saved. | `orch agent show <id>`, `orch task show <id>` or `orch config get <key>` before retrying. |

Mutations cannot interlock with `edit`, `agent add`, a running orchestrator or the dashboard: those keep
last-writer-wins behaviour. For bulk changes, stop the runner and use one writer. To roll back, run `update` with
the definition you saved earlier (`orch --yaml agent show <id> > before.yaml`).

## Prompt mode and effort failures

Applies to the eco prompt mode and effort validation ([manual](manual/16-eco-mode-and-effort.md)). These
failures take one of three paths:

- **Configuration errors** (`configuration preflight` and the eco/custom-template message) stop the dispatch
  before any run exists. No run is recorded, the task stays `todo` with its attempts unchanged, and the agent
  stays idle. `orch run <id>` prints the error and exits without running the task. Foreground `orch serve`
  writes only `⚠ orchestrator:error (details omitted from daemon stderr; use orch logs --follow)` to stderr.
  In another terminal, start `orch logs --follow` to see the task context and full error text from subsequent
  scheduling checks. The underlying live `orchestrator:error` event carries `context=dispatch task <id>` and
  `fatal=false`; the daemon's stderr omits those fields. Dispatch tries again at each periodic or change-triggered scheduling
  check (the periodic interval is `scheduling.poll_interval_ms`, 10 s by default) until the file is fixed.
  These configuration failures do not consume an attempt or enter the workspace-preparation retry back-off. `orch serve --once` does not finish
  while this repeats. There is nothing to retry by hand: once the file is fixed, the next tick dispatches the
  task.
- **`effort preparation failed`** fails one run before the tool starts, through the normal failed-run path (the
  agent goes back to idle, the task retries with its usual backoff).
- **A refused write** leaves the files unchanged.

| Symptom | Cause | Fix |
|---|---|---|
| `orch logs --follow` shows `configuration preflight: cannot read defaults.agent.prompt_mode: …` on scheduling checks; foreground `orch serve` prints the redacted diagnostic above; the task stays `todo` | `.orchestry/config.yml` became unreadable or invalid while `serve` was running. orch reads only the prompt mode again before each dispatch; other settings come from start-up. Commands that load the config, such as `orch run` and `orch task show`, refuse to start with the parse error itself. | Repair `.orchestry/config.yml`. The next tick reads it again and dispatches the task. |
| `eco prompt mode is incompatible with custom templates (…)` from `orch run` (exit code 2), or in `orch logs --follow` on scheduling checks; foreground `orch serve` prints the redacted diagnostic above; the task stays `todo` | A hand-edited file combines eco with a custom prompt template. | `orch agent update <id> --prompt-mode normal` for each listed agent, or `orch config set defaults.agent.prompt_mode normal`. A running `serve` picks either up on the next tick. Removing the template instead needs a `serve` restart, because `serve` reads the `prompt` settings only at start-up. |
| Run fails: `effort preparation failed: … the installed opencode did not prove provider/model#variant support …` | OpenCode agent with an effort newer than 0.9.4's, and the `opencode` on `PATH` is not version 2 (or the check timed out after 2 s or produced more than 64 KiB). | Install OpenCode 2, or `orch agent update <id> --effort default`. A stored `low`/`medium`/`high` never fails this way: it is dropped with a `legacy-ignored` warning. |
| `legacy-ignored`, `capability-unknown` and other effort warnings at `orch run` start, or `serve:diagnostic` records in `orch serve --once` output | Stored efforts that this adapter or model cannot take, or that orch cannot check. Not an error. | Review with `orch agent list`; clear with `--effort default` or set a model. |
| `⚠ effort preparation: …` on foreground `orch serve` or `orch run --watch` stderr; `orch logs --follow` shows the full warning and `effort preparation for run … (agent …)` context | Each effort warning for that run, once: the same statuses as the start-up warnings, after the OpenCode version check where there is one. An agent with no warning logs none. Not an error; the run goes ahead. | Treat it as in the row above. |
| v0.9.4 fails every agent command with `parse …/agents/agt_….yml` | A newer effort value in that file. | Clear it with the newer binary, or restore the file from a backup. Do not hand-map `max`/`ultra` to `high`. |

The OpenCode check runs `opencode --version` and `opencode run --help` in the agent's workspace with the agent's
environment; on a timeout or too much output orch kills the process group. Its diagnostics name a fixed reason,
never the tool's output. A binary replaced between the check and the run is not detected; pin the installed
version if that matters.

To turn eco off everywhere: `orch config set defaults.agent.prompt_mode normal`, then
`orch agent update <id> --prompt-mode inherit` for agents with their own eco setting. It applies from the next
run; nothing needs restarting.

## Organization templates: failures and recovery

Applies to `orch org deploy`, `orch agent shop --template…` and `orch org template …`
([guide](org-templates.md)). Template commands change one file at a time and validate the whole template first, so a
refused command leaves the template unchanged; `deploy` is the only command that can leave work behind.

| Symptom | Cause | Fix |
|---|---|---|
| `Template deployment failed at <stage>: … Surviving entities: {"agentIds":[…],"teamId":…,"goalId":…,"unverifiedIds":[…]}` (exit 1) | A step failed after earlier ones succeeded. Nothing is rolled back. | Fix the cause (a full disk, a bad `.orchestry/` file), then remove the survivors: `orch agent remove <id>` for each agent, `orch team disband <team>`, `orch goal delete <goal>`. `unverifiedIds` could not be checked: look for their files. |
| After cleaning up, the same deploy fails at `team` with `Team "<name>" already exists` and leaves new agents | A disbanded team keeps its name, and deploy checks agent names but not team names before creating anything. | Remove the new agents again, then deploy a copy under another name (`orch org template init <new> --from user:<name>`), or delete the leftover `.orchestry/teams/<team-id>.yml` by hand (not a supported interface). |
| `Agent "<name>" already exists; no agents created` (exit 2) | A member name is taken. Nothing was created. | Remove or rename the existing agent, or edit the member's name in a copy of the template. |
| `Builtins are read-only; run orch org template init … --from builtin:…` | You tried to change `a-team` or a legacy preset. | Copy it with `init --from`, then change the copy. |
| `<file>: <reason>` from `list`, `show`, `deploy` or the shop (exit 2) | A file in the template fails validation. `list` shows the reason for each user template. | Fix the named file. `org template update` with a complete definition repairs one broken `org.yml` or member; `patch` and `edit` need a file that parses. |
| `name is immutable` / `schema_version is immutable` | `org.yml` has a present `name` or `schema_version` (even `null`, or an unsupported version) and the update changes it. | Edit the file by hand. An *absent* key can be repaired with `update`. |
| `…/agents/<file>: exceeds 1 MiB` on every command | A file larger than 1 MiB blocks the whole template, `update` included. | Shrink or delete it by hand. |
| `Timed out after 5 s locking …/.template.lock` (exit 2) | Another template command holds the lock. The lock is released when its process exits. | Retry. Do not delete the file. |
| `expected directory without symlinks` | The selected template root, with or without a trailing `/` or `/.`, is a symlink. | Point `--template-dir` at the real directory. |
| The shop refused a member and the screen shows nothing | The refusal (`Agent "<name>" already exists; no agents created`) goes to stderr and exit status 2; the picker may clear the screen. | Check `echo $?` and `orch agent list`. |
| A deployed agent does not follow the template after you edited it | Deployed agents are snapshots; nothing synchronises them. | Remove the agent and deploy or shop again. |

A change made while another tool writes the same template, or a hand edit during a command, is not covered by the
lock: the last writer wins. If a command was interrupted, run `orch org template show` before repeating it, because
a crash after the file was renamed has still saved the change.

## A resumed goal leaves cancelled tasks cancelled

**Symptom.** You paused a goal (`orch goal status <id> paused`, dashboard `P`, or the MCP `goal_status` tool) and
resumed it, and the work does not pick up again: a checkpoint or continuation is `cancelled`, and the tasks that
depend on it sit in `todo` and never start. A task can also end `cancelled` although it was already running when
the pause happened.

**Cause.** Pausing cancels the assignee's `todo`/`retrying` tasks that are labelled `autonomous` and linked to that
goal. Resuming does not restore them, and a dependent stays blocked until each task it depends on is `done`. The
pause is not an atomic barrier either: it lists the tasks and then cancels them, so a listed task that an
orchestrator starts in between is cancelled anyway, and a live orchestrator then stops its run. See
[what a pause cancels](manual/17-mcp-server.md#choose-a-mode) and
[Pause, resume and finish a goal](manual/05-teams-and-goals.md#pause-resume-and-finish-a-goal).

**Recovery.**

1. Find the cancelled task. `orch goal show <goal-id>` lists the goal's tasks with their status:

   ```text
     Tasks (2)
     ──────────────────────────────────────────
     STATUS       ID           TITLE               AGENT
     ○ todo       tsk_G5ggNHE  next step           agt_8EplcH4
     ○ cancelled  tsk_IA7oEPK  [ateam] checkpoint  agt_8EplcH4
   ```

2. Confirm what waits on it: `orch --json task show <dependent-id>` shows the dependency in `depends_on`
   (`orch task show` without `--json` does not list dependencies).
3. Decide whether the cancelled task is still wanted. Retrying runs it again, so do not retry work that is no
   longer needed or was already done another way.
4. Retry that same task, which keeps its id and dependents and resets it to `todo` with a fresh attempt budget:

   ```console
   $ orch task retry tsk_IA7oEPK
     ✓ Reset tsk_IA7oEPK to todo
   ```

   From an MCP client, call `task_retry` with `{"id": "tsk_IA7oEPK"}`; it works in the default mode.
5. Wait for it to reach `done` (a running orchestrator such as `orch serve`, `orch run --watch` or the dashboard
   dispatches it). Only then can its dependents start.

Do not recreate the task graph, and do not wait for the resumed goal to seed a replacement. Resuming re-enables
the assignee's `autonomous` flag, but a fresh `[auto]` task is seeded only for an agent with no unfinished task
assigned, so a blocked dependent assigned to the same agent prevents it; and seeding never brings back a
cancelled task.

**Prevention.** None makes a pause atomic. After every resume, check the goal's tasks (step 1) before you expect
work to continue.

## Recovering after concurrent MCP writers

> **Legacy procedure, for orch 0.13.0 only.** With the daemon every client, `orch mcp` included, goes through one
> writer, so this hazard no longer arises between orch processes of this release
> ([One writer: the daemon](manual/17-mcp-server.md#one-writer-the-daemon)). Use this entry only to repair a
> project that orch 0.13.0 processes shared.

Applies to projects that `orch mcp` clients share with other writers: `orch run --watch`, `orch serve`, the
dashboard, other `orch mcp` processes and one-off `orch` commands of orch 0.13.0 (the 0.13.0 manual's "Concurrent
writers" section; this release replaces it with [One writer: the daemon](manual/17-mcp-server.md#one-writer-the-daemon)).

**Symptom.** A field you set through a tool, the CLI or the orchestrator is back to an older value (a task's
status or assignee, an agent setting); a context key that was just set or renewed is gone; a task exists as a file
but is missing from `task list`; or, after a directory under `.orchestry/` was removed or replaced, calls keep
failing with an I/O error.

**Cause.** The server is not transactional, and its one-call-at-a-time queue covers only its own calls. It shares
the hazards of any two orch processes on one project:

| Boundary | Existing protection at source base | Remaining failure |
|---|---|---|
| IndexManager | Cross-process `.index.lock`, bounded 5-second wait, locked read-modify-publish and stable ordering | Entity+index are not one atomic transaction; old writers may ignore the protocol. Modern distinct-id creates must retain both index entries. |
| Task/other whole-record updates | Single-file atomic writes; some authored-definition paths have `.definition.lock` | Concurrent owner status advancement and task assignment can overwrite one another's whole records. No compare-and-swap promise. |
| Context expiry | list/get can delete expired entity files and list publishes a computed keep-list | Another writer's newly indexed key may disappear from that list; a renewal of an expired key may be deleted. Read-only sessions also participate. |
| Messages | Store transaction holds its mutation lock across entity/index operations | Do not generalize weaker task/context guarantees to messages or imply a multi-service transaction. |
| Process directory cache | Fresh Engines refresh config/service defaults, but `ensure_dir` retains a process-global set | In orch 0.13.0, removing a cached directory can make later operations fail until process restart. The daemon of this release recreates the directory at its next write into it and needs no restart. |

These interleavings are traced from the code; none is a measured failure rate. `--read-only` sessions are
included: their context reads delete expired entries.

**Recovery.**

1. Stop issuing work in every connected MCP client.
2. Stop every writer: disconnect or quit each client (which ends its `orch mcp` child; check with
   `pgrep -fl 'orch mcp'`, and stop a leftover one as in
   [A stuck or leftover `orch mcp` process](#a-stuck-or-leftover-orch-mcp-process)), stop the orchestrator owner (`orch serve`, `orch run --watch` or the dashboard), and let
   one-off `orch` commands finish.
3. Back up the state before you touch it:

   ```bash
   cp -R .orchestry ../orchestry-backup-$(date +%Y%m%d-%H%M%S)
   ```

4. Inspect what is wrong: `orch --json task show <id>`, `orch --json agent status <id>`,
   `orch --json context list`, `orch logs --task <id>`.
5. If a list disagrees with the entity files, rebuild the index as in
   [Rebuilding an index after a lost update](#rebuilding-an-index-after-a-lost-update). A rebuild restores
   entries for files that exist; it cannot bring back an overwritten field or a deleted context entry.
6. Restore lost fields and entries from what you know is right: your backups, the run logs, the messages and the
   agents' outputs. Use the normal commands (`orch task assign`, `orch agent update`, `orch context set`), one
   writer at a time.
7. Restart the orchestrator owner, then **every** MCP session (restart each client, or its MCP server). A restart
   is required after a directory under `.orchestry/` was removed or replaced: each orch 0.13.0 `orch mcp` process
   remembers the directories it has created, and only a new process forgets them. (The daemon of this release
   recreates such a directory at its next write into it.)

**Prevention.** Do not remove or replace directories under `.orchestry/` while anything runs. Make bulk or
consistency-sensitive changes (configuration, many tasks, team changes) while the other writers and any client
that reads context are stopped. This is advice, not a lock: nothing enforces it.

## Restoring a broken configuration

**Symptom.** `orch status` and `orch task list` fail with `✕ parse <project>/.orchestry/config.yml` (exit 1), while
other commands such as `orch agent list`, `orch context list` and `orch config get` still work. In an open
`orch mcp` session, `status` and the `orch://status` resource fail with the same error and other tools still
answer. A new `orch mcp` starts but answers every request, `initialize` included, with that error (JSON-RPC
`-32001`, `exit_code` 1). If the file is not valid YAML at all, the error reads
`<project>/.orchestry/config.yml is not valid YAML: …` instead.

**Cause.** `config.yml` holds a value of the wrong type for a known key, or invalid YAML, written by a hand edit
or another program. orch's own writers do not store a wrongly typed value: `orch config set` and `config_set`
reject it with `config: missing required field or invalid known field type/enum` (the CLI exits 2), `config_patch`
with `<file>: config.<key>: invalid field type`, and the file is left unchanged.

**Fix.**

1. Find the bad key. The error does not name it: compare with a backup
   (`diff <backup>/config.yml .orchestry/config.yml`), or check the values you edited last. `orch config get <key>`
   still prints the stored value, for example `scheduling.poll_interval_ms = "hello"` where a number belongs.
2. Restore a valid file: copy back your backup, or edit `.orchestry/config.yml` by hand. For a wrongly typed value
   you can also set that key to a valid value, `orch config set scheduling.poll_interval_ms 10000`; setting any other
   key fails while the file is broken, and on invalid YAML `orch config set` fails too.
3. Check with the CLI: `orch status` succeeds again. The daemon needs no restart.
4. An open MCP session sees the repair at its next call. A session whose `initialize` failed must initialise
   again: reconnect the server, or restart the client's session.

**Prevention.** Change configuration with `orch config set` (or `config_set`) rather than by hand, and back up
`.orchestry/config.yml` before a hand edit.

## Capturing `orch mcp` diagnostics

**Why.** `orch mcp` keeps no log file and no record of requests or errors. Its diagnostics go to stderr only, and
they are off unless `RUST_LOG` or `ORCHESTRY_DEBUG` is set. Only startup errors and the fatal
`cannot write to stdout` error are printed without them. The MCP client owns the server's stderr and may discard
it, so by default there may be no trace at all. stdout cannot carry diagnostics: it is the protocol.

**Recipe.** Register a wrapper instead of `orch mcp`. It appends the server's stderr to one file per server
process and leaves stdout alone:

```sh
#!/bin/sh
# orch-mcp-logged: run orch mcp with its stderr kept in one file per server.
# stdout is left alone: it carries the protocol.
umask 077                                   # logs can hold project content
dir="$HOME/.local/state/orch-mcp"
mkdir -p "$dir"
log="$dir/orch-mcp-$$.log"                  # exec keeps the PID: $$ is the server's
echo "start $(date -u +%Y-%m-%dT%H:%M:%SZ) pid $$ cwd $PWD args $*" >>"$log"
export NO_COLOR=1                           # no colour codes in the file
exec /path/to/orch mcp "$@" 2>>"$log"
```

1. Save it, for example as `~/bin/orch-mcp-logged`, replace `/path/to/orch` with `command -v orch`, and
   `chmod +x` it.
2. In the client's entry, replace `orch` and its `mcp` argument with the wrapper, and keep the other arguments:
   `claude mcp add orch -- /path/to/orch-mcp-logged`, or `"command": "/path/to/orch-mcp-logged", "args":
   ["--agent", "agt_example"]`.
3. Choose how much to record in the entry's environment (`"env": {"RUST_LOG": "info"}`, or `[mcp_servers.orch.env]`
   in Codex). The wrapper passes the environment through.

The file name carries the server's PID, so it matches `ps` and the procedure below. Measured with the wrapper
above, for a session with a `task_add`, a `task_show` of a missing task, an invalid JSON line and an unknown
tool:

| Setting | What the file records |
|---|---|
| none | The wrapper's `start` line, startup errors and the `cannot write to stdout` error |
| `RUST_LOG=warn` | Also each JSON-RPC error sent to the client: `WARN rmcp::service: response error id=4 error=ErrorData { code: ErrorCode(-32602), message: "tool not found", data: None }` |
| `RUST_LOG=info` | Also the connection's life: `Service initialized as server`, `client initialized`, `input stream terminated`, `serve finished quit_reason=Closed` |
| `RUST_LOG=debug` or `ORCHESTRY_DEBUG=1` | The same as `info` for this session. The SDK's `debug` and `trace` events (requests and responses with their arguments and results) are never recorded, even with `RUST_LOG=trace` or `RUST_LOG=rmcp=trace`; orch's own `debug` lines, such as an error's cause chain, are still recorded |

- Tool errors (`isError: true`, such as `Task not found: tsk_nope`) and dropped invalid JSON lines leave no SDK
  line at any level.
- `RUST_LOG` wins over `ORCHESTRY_DEBUG` when both are set.
- Lines have no timestamps; the `start` line has one.
- The file can still hold project content. `info` lines include the client's `initialize` parameters and each
  notification it sends; a `warn` line repeats the error sent to the client. An invalid-arguments error names the
  argument and the type or form it expects, never the value sent (``field `priority`: expected i64``, or
  `Invalid since duration: expected ASCII digits followed by s, m, h, or d within the supported time range` for
  a bad `logs` `since`); for an unknown argument it names that argument. `umask 077` makes it readable by you only
  (mode `600`). Nothing rotates or deletes these files.

When the client stops reading the server's output, a file recorded at `RUST_LOG=info` ends like this (from a
disposable project):

```
ERROR serve_inner: rmcp::service: fail to response message error=Broken pipe (os error 32)
 INFO serve_inner: rmcp::service: task cancelled
 INFO serve_inner: rmcp::service: serve finished quit_reason=Cancelled
  ✕ cannot write to stdout: Broken pipe (os error 32); the MCP client can no longer receive responses. Calls already started may have completed: inspect state before retrying
```

The server then exits with code 1. In this example the `task_add` whose answer was lost had run: the task
exists.

## A stuck or leftover `orch mcp` process

**Current daemon bridge.** Check `orch daemon status` first. The bridge admits up to 16 project calls and
two diagnostic calls; excess calls are refused immediately, while daemon admission and storage can delay
admitted work. A lost observation is recovered on a later explicit call, with at most one recovery pending.
There is no background daemon start or mutation replay.

On stdin EOF the bridge stops its observation/recovery tasks and drains healthy responses. A stdout frame's
writes and flush share a 5 s budget, even with partial progress; pending output shutdown is also bounded.
Output failure returns `cannot write to stdout` and exit 1, including when the client has already closed stdin
but keeps output unread. This is not a total-stop deadline or a limit on an already-started daemon operation.
Inspect state before repeating a call whose answer was lost. Restarting the MCP client does not stop the daemon
or undo its writes. See [MCP lifecycle](manual/17-mcp-server.md#exit-codes-and-startup-errors).

### Legacy direct-writer MCP recovery (0.12–0.13)

The observations and procedure below describe the old direct-writer server, which ran its own probes and FIFO.
They are retained for older installations; the exit times are historical observations, not deadlines for the
daemon bridge. Its probes now run in the daemon: do not apply the legacy probe-cleanup procedure to them.

**Legacy symptom.** A client shows the orch server as not responding; every call is refused with
`Not executed: timed out after 10 s waiting for the store queue; retry later`; or an `orch mcp` process is still
running after its client quit.

**What normally happens.** Measured on macOS with disposable projects:

| Event | Exit | Time to exit |
|---|---|---|
| SIGTERM, SIGINT or SIGHUP, also during a stalled `doctor` probe (SIGTERM also during a write waiting for a held `.index.lock`) | 0 | about 2.3 s |
| The client closes stdin | 0 | up to about 5 s, while running calls finish |
| The client stops reading stdout | 1, `cannot write to stdout` | 0.3 s |
| SIGKILL | killed | at once; a running `doctor` probe is left behind |

A call still running when the server stops gets no answer, and its change may be saved: in the `.index.lock` case
the new task's file was written and the client got no reply. **A server still running 10 s after SIGTERM is
stuck.** A server whose calls all time out has one call that never finishes, usually on a slow or hung file
system: a running call has no time limit of its own.

**Do not** use `pkill -f 'orch mcp'` or `killall orch`. Every client has its own server, and a pattern also stops
the servers of other clients and projects, and `orch run` or `orch serve`.

**Procedure.**

1. Find the exact process:

   ```bash
   ps -o pid,ppid,pgid,stat,etime,command -p "$(pgrep -d, -f 'orch mcp')"
   ```

   ```
     PID  PPID  PGID STAT ELAPSED COMMAND
   62392 62297 62295 T      00:02 /path/to/orch mcp --project-root /path/to/project
   ```

   Pick the row by its parent (`PPID` is the client; `ps -o pid,command -p <ppid>` shows it, and `1`, or on
   Linux a subreaper such as `systemd --user`, means the client is gone), its age and its arguments. Then
   `PID=<pid>`.
2. Note the server's `doctor` probes before you signal it. They are its only child processes; usually there are
   none. Keep each probe's `PID`, `PGID`, `STARTED` and `COMMAND`: after a SIGKILL its parent changes, so these
   are what identify it later:

   ```bash
   for p in $(pgrep -P "$PID"); do ps -o pid,pgid,lstart,command -p "$p"; done
   ```

   ```
     PID  PGID STARTED                      COMMAND
    5987  5987 Sat Nov  7 18:45:41 2026     /bin/sh /path/to/bin/claude --version
   ```

3. Ask it to stop, and wait at most 10 s:

   ```bash
   kill -TERM "$PID"
   for i in 1 2 3 4 5 6 7 8 9 10; do kill -0 "$PID" 2>/dev/null || break; sleep 1; done
   ps -o pid,stat,etime,command -p "$PID"
   ```

   If only the header line prints, it has exited, and it stopped its own probes: go to step 7.
4. Still listed? Read `STAT` before you escalate:

   | `STAT` | Meaning | Do |
   |---|---|---|
   | `T` | Stopped, by job control or a debugger; it has not acted on the SIGTERM | `kill -CONT "$PID"`: it then finishes stopping (measured: within 1 s). Or go on to step 5 |
   | `Z` | Already exited; its client has not collected it | Nothing to kill. Quit or restart the client |
   | `D` (Linux) or `U` (macOS) | Waiting in the kernel, usually on storage | Fix the storage first. If the wait is truly uninterruptible, a SIGKILL takes effect only when it ends; the state letter alone does not tell you that (Linux also shows `D` for waits a SIGKILL can end). Not measured here |
   | anything else | It ignored the SIGTERM | Step 5 |

5. Kill it: `kill -KILL "$PID"`. A SIGKILL gives the server no chance to stop its probes.
6. Stop leftover probes. For each pid from step 2 that is still running, check that it is still the probe: the
   same `PGID` (equal to its pid), `STARTED` and `COMMAND` as you noted. Do not require a particular parent. The
   killed server's probes are adopted by a new parent: PID 1 on macOS (measured); on Linux, PID 1 or the nearest
   ancestor that set `PR_SET_CHILD_SUBREAPER`, such as `systemd --user` or a container's init (checked in a
   Linux container with a stand-in for the server, not with orch itself). Then signal its process group:

   ```bash
   ps -o pid,ppid,pgid,lstart,command -p <probe-pid>
   kill -TERM -<probe-pid>      # leading minus: the probe's process group
   ```

   If you did not note them (the server was killed or crashed before you looked), search for probes left behind.
   A probe is an adapter's version check, such as `claude --version`, or `opencode run --help`, leading its own
   group. The search does not filter on the parent, so it can also list a version check that something else is
   running now:

   ```bash
   ps -eo pid,ppid,pgid,etime,args | awk 'NR == 1 || ($1 == $3 && / (--version|run --help)$/)'
   ```

   Check each row before you signal it. Its command must be one of this project's adapters, and it must have
   started before the server died; a probe never runs longer than 10 s while its server is alive. Look at its
   parent (`ps -o pid,command -p <ppid>`): a leftover probe's parent is PID 1 or, on Linux, a subreaper, such as
   a service manager, a container's init or a supervisor. A version check whose parent is a shell is someone's
   current command, not a leftover. A recycled pid would make you kill an unrelated group.
7. Inspect before anything is retried. Each call that was in flight, and each call whose answer was lost, may have
   saved its change. Read the entities it touched (`orch --json task show <id>`, `orch --json task list`,
   `orch --json context get <key>`, `orch --json agent status <id>`) and the captured log, if any. Retry only what
   is missing. For a create, look in the list first: repeating it makes a second entity.
8. If a list disagrees with the entity files (a task `task show` finds but `task list` omits), stop every writer,
   back up and rebuild the index, as in steps 2 to 5 of
   [Recovering after concurrent MCP writers](#recovering-after-concurrent-mcp-writers).
9. Restart the client. It starts a new server.

**Never delete `.index.lock` files** while you do this. A store's `.index.lock` stays after every write: that is
normal, not a sign of a stuck process, and the file is locked only while a writer updates the index. Deleting it
lets two writers update the same index at once. `orch mcp` never takes the orchestrator's PID lock,
`.orchestry/orchestry.lock` ([Corrupt lock file](#corrupt-lock-file)), so there is no MCP lock to clear.

**Prevention.** Keep the server's stderr ([Capturing `orch mcp` diagnostics](#capturing-orch-mcp-diagnostics)).
Treat a server still running 10 s after its client closed stdin or sent SIGTERM as stuck. Send a call that depends
on an earlier one only after the earlier call's answer arrives
([manual](manual/17-mcp-server.md#results-and-errors)).


## Tiered gate

What each tier is for, who runs it and what it does not prove is in
[AGENTS.md](../AGENTS.md#verification-tiers). This section is the operator's side:
reading results, evidence, refusals and recovery. `./xtask/gate.sh full` is the
goal/release gate. `pr` is the merge-condition tier by approved policy, but the
live GitHub rules still require both `check` and `test` until the owner applies the
reviewed change. `fast` is local iteration. The suite step runs on
cargo-nextest, pinned to 0.9.152 (owner decision of 2026-11-24, reversing the
deferral of 2026-11-17; [ADR 0022](decisions/0022-adopt-cargo-nextest.md)): install
it with `cargo install cargo-nextest --locked --version 0.9.152`. A missing or
different version fails the `build` step with that line and does not fall back;
there is no second runner, and the rollback is to revert the adoption. The suite is two
`nextest` passes — everything, then orch-cli's `remote_peers` alone on the host
with its own tests in parallel — and the step's `test.log` carries one record per
pass, each with that pass's exit status and the number of event lines it produced;
a log missing, renaming or reordering a pass, or claiming a count the stream does
not have, refuses on read-back. The counts are what let each pass's status be
judged against its own events: a pass exits 100 only when its own stream reports a
failure and 4 only when it reported no suite at all. Doc-tests
are still libtest's own `cargo test --doc`, run beside them and judged as one
inventory over the union of both passes against one unfiltered
`cargo nextest list --ignore-default-filter`. Tests that need isolation, and the
pass split itself, are named with their evidence in
`.config/nextest.toml`; that file is part of the judge's source set, so editing it
during a run invalidates the run, and its content hash is recorded in the
evidence's `tools.txt` beside the runner's version. No tier's wall time is
measured against its target, and the tool's dependency audit is not resolved by
the adoption (see ADR 0022).
Two tests are named as load-sensitive, neither fixed here because neither is
this change's to fix (one is under `crates/**`, which it does not touch):
`orch-daemon::daemon_prelaunch_failure::a_read_queued_during_a_failure_batch_is_served_before_the_batch_ends`
failed once in the `pr` run of 2026-11-25 with "connection closed before reply"
inside the child it re-execs, while that run's own sampling recorded a load peak
of 124.79 and 5 foreign builds from a bare `cargo test` outside the lease. Its
child is fully sandboxed, so it is a scheduling failure and not an isolation
gap. And:
`xtask::gate::target::tests::f3_publication_boundary_observes_cancellation_after_command_owner_lifetime`
failed once at a load average of 141, with another agent's run overlapping this
host, and passed 13 of 13 other times. A failure there is this known timing
sensitivity, to be diagnosed on a quiet host — never retried, and not evidence
about the runner or the pass split.
Use `qualifying: yes` in verified exact-head evidence; an exit0 or a consistent
inventory alone is insufficient. A direct unstamped executable cannot qualify.
The wrapper privately publishes a single-link executable after Cargo success and
source rechecks before stamping; do not manually copy/unlink output for acceptance.

Handled cancellation retains targets on capture/reap failure or unresolved output.
A cooperative lease busy refusal includes `stage=admission-turnstile` while
waiting for admission, or `stage=lease-shared` / `stage=lease-exclusive` for the
requested lease mode behind a holder. It still exits 75 without running work.
Purpose/holder text remains unvalidated and gives no signal or reset authority.
The stage labels describe current contention; they do not identify a holder or
establish the cause of a historical failure.

Do not delete a busy/unfinished marker or run `cargo clean` to force admission.
Special target entries and inspection-budget refusals remain fail-closed; preserve
the target and diagnostics for owner disposition rather than removing it while
writers are unresolved. Explicit marker removal is an unprevented separate risk.

Share only an exporter-produced, verified bundle. Raw local records are private.
Known sensitive values shorter than four bytes or unsupported encodings refuse
report/export; recursive JSON and preparation-budget failures leave no shareable
partial bundle. Unknown secrets are outside known-value redaction.

Option3 direct-writer/legacy-use overlap is accepted, not repaired. FS1 indirect
writers and interim D45 checked-path/by-name races remain separate. RC18 was
replaced as a precondition; finite propagation and last-close observations do not
prove universal writer cessation. No timing target is implied by scoped
implementation checks. The owner's nextest bar is 5 consecutive green runs on one
Linux host; decision 24's remaining 15 runs per platform are not claimed.

### Local fast checks

```
./xtask/gate.sh fast --base origin/main
./xtask/gate.sh fast --plan
cargo xtask gate select --base origin/main --format json
```

`gate select` builds no workspace crate and runs no test, but `cargo xtask` is a
`cargo run` of the `xtask` package, so cargo compiles `xtask` and its dependencies
first when they are out of date. `fast --plan` through the wrapper runs no step but
takes the shared lease and may build and stamp the judge in `target/gate-xtask`.

The default base is `origin/main`; the selector compares its merge base, staged,
working-tree and untracked paths, and Cargo workspace reverse dependencies.
Unknown/error/global paths and an empty change set select everything. Pure docs
select no suite tests; `docs/ARCHITECTURE.md` is coupled to xtask. A selection that
contains orch-cli also adds orch-infra without adding its other dependents.
Every selected package and quoted classification/reason appears in the result.

Fast runs fmt, workspace all-target clippy and crate graph first, without
advisories. Package/all paths then explicitly build current selected targets,
compile the executable map, and run the selected suite from outside the workspace
under sentinel HOME and agent shims. The build completes before any selected
path-executing test starts, even on a warm target. When xtask is unselected, only
its exact environment witness test runs first, with a separate map/inventory.
The selected suite must independently execute nonzero tests. The HOME, shim and
real-home checks judge that run. Documentation-only runs fmt/clippy/crate graph
and a workspace all-target build, with no witness or suite tests. No new link
checker or documentation tool is installed.

The wrapper and fast runner request the shared machine lease. Fast runs in
different worktrees can coexist; one warm target still has an exclusive use
marker. A queued exclusive requester holds the turnstile, so new fast requests
wait behind it. The separate bootstrap marker still excludes simultaneous judge
builds in the same worktree. `--lease-wait` is in minutes (default 30; 0 tries
once). An external live exclusive `gate lease exec` holder can lend its authority;
that deliberately prevents unrelated concurrent gates until it finishes.

Fast always says `qualifying: no: local iteration; never merge evidence`.
`--evidence` can export diagnostics but returns 3 on otherwise passing fast
checks; the verifier rejects that bundle. `--part` is pr/full-only and `--warm`
is full-only. Warm ownership/content checks, retained failure logs, signal/reap
rules and the accepted option3/FS1/D45/manual-removal risks above still apply.
No rule/CI transition or native performance claim follows from fast passing.

Fast has a known source-scanner gap: the orch-engine guard
`token_eco_preparation::dispatch_is_the_only_production_caller_of_adapter_execute_and_awaits_preparation_first`
reads every crate's source without a Cargo edge. The orch-infra guards
`spawn_gate` and `synthetic_spawn_domain_guard` also scan crates; D39 covers them
incidentally while every crate reaches orch-cli. This adds no coupling policy.
Fast is an iteration signal; the full PR check remains the merge check.

### Reading a result and common refusals

A run that reaches the judge prints its summary table (status, step, wall seconds,
exit, detail) and writes the same text to `target/gate-result.txt`; the reserved
per-run directory is `target/gate-runs/run-*`. The file first reads
`verdict: IN PROGRESS`, so a killed run leaves that. A wrapper refusal (exit 75 lease
busy, bootstrap exit 1), a usage error (exit 2) and `--plan` write no result:
`target/gate-result.txt` may be an older run's and may say `qualifying: yes` for
another commit, so read its `commit` line. Exit status: 0 passed, 1 a step failed or the run was
refused, 2 bad arguments, 3 nothing failed but a step was `ENV-LIMITED`,
`--evidence` found the run non-qualifying or `--receipt` found the receipt
unsuccessful, 75 the lease was busy and nothing ran,
128 plus the signal after an interrupt.

| Symptom | Cause | Fix |
|---|---|---|
| Exit 75, `REFUSED: bootstrap cooperative lease busy` with `stage=lease-exclusive`, `lease-shared` or `admission-turnstile` | Another gate, or `gate lease exec`, holds the host-wide lease, or a queued exclusive requester is ahead of you | Wait or raise `--lease-wait` (minutes). `cargo xtask gate lease status` observes it. Do not delete the lease file or signal the holder: its text is unvalidated and gives no authority. |
| `gate: --warm is only valid for full` (exit 2) | `--warm` is a developer option of the cold tier | Drop it, or run `full --warm`. |
| `gate: --part is only valid for pr/full` (exit 2) | `fast` has no partial runs | Drop `--part`, or use `pr`/`full`. |
| `REFUSED: inherited variable: <names>; unset the variable or run the opt-in test directly with cargo` | An opt-in `ORCH_*`/`ORCHESTRY_*` test variable is set; opt-in tests are not part of a gate | Unset it, or run that test directly with cargo. |
| `REFUSED: configured lease required before target admission` | `--no-lease` was given; a gate must hold the configured lease | Remove `--no-lease`. |
| `cold gate requires 12 GiB free; only <n> KiB available` | `full` needs room for a cold target | Free disk space. |
| Exit 3, `advisories` is `ENV-LIMITED`: `cargo-deny not installed` | The advisories, licences, bans and sources check was not evaluated | `cargo install cargo-deny --locked`, then rerun. `ENV-LIMITED` is not a pass. |
| `fast` selects `all` and you expected one crate | A `global`, `unknown` or `error` row in the printed reasons (shared input, unclassified path, unreadable base, empty change set) | Read the row; this is the fail-closed design, not a fault. Use `--base` for the right base. |
| `REFUSED` with `marker:` and `target in use` / `an earlier use did not finish` | A target use marker is held or left by an unfinished use | Do not remove the marker, `target/` or run `cargo clean`. Inspect read-only with `lsof` on the marker; preserve the target and diagnostics for the owner. |
| CI `preflight` fails with `PR merge preflight:` | One of three causes: a lookup or fetch failed, GitHub published no current merge within the 120-second deadline, or the live PR no longer matches the event (changed head, target, repository, number or state) | Read the first `::error::PR merge preflight:` line (the closing `resolution failed or total deadline expired` line also follows every inner refusal and does not name the cause). Follow [Recovering from a refused preflight](#recovering-from-a-refused-preflight). Do not treat skipped downstream jobs as qualifying evidence. |
| CI `check` fails at `Require valid classification` (`invalid classification mode`) | The `changes` job did not produce `docs-only`, `packages` or `all` | Read the `changes` job log. Do not re-run it away; a missing or unresolvable base already selects `all`. |
| A documentation-only PR shows `test` as skipped | By design: the `test` job's condition excludes `docs-only` | Nothing. A conditionally skipped job satisfies the required check; a skipped whole workflow would not. |

### Judging a PR's evidence

Status: approved policy (the owner's Q1 and Q2 answers and the unavailable-host
answer); the live rules are unchanged.

1. Take the PR's final head commit. Evidence at an earlier head does not carry over.
2. GitHub CI at that head is the default evidence: `changes` and `check` succeeded
   and, for a code change, `test` succeeded with its diagnostic receipt; for a
   proven documentation-only change `test` is skipped. Both required jobs are
   still required by the live ruleset.
3. A native Linux run may stand in for the suite evidence only with a record of a
   clean tree at that exact head before and after, the pinned tools and
   configuration, a warm target unique to the worktree, the lease, complete logs,
   per-step exit status and the named test and doc-test inventory, linked from the
   PR. Check a bundle with
   `cargo xtask gate evidence verify <dir> --commit <sha>` (prints
   `evidence verified`, exit 0; `evidence rejected: ...`, exit 1). It does not
   satisfy the live required `test` job.
4. If that host or the Mac is unavailable, GitHub's CI is the evidence for an
   ordinary PR; say which local check did not run. This does not waive the cold
   `full` run a goal or release needs on its platform.
5. A reviewer may cite any evidence that names its commit, for the claim it
   supports and with its scope stated (a fix round's `fast`, a `--part` run, a
   receipt, a builder's report). A `fast` result, `qualifying: no`, a `--part` run
   or receipt alone, a `--warm` or dirty-tree run never counts as merge evidence.
   Do not rerun a failed job to obtain a pass: keep the failed run and diagnose it.

### PR3 CI suite receipts and required-check transition

The `test` job runs exactly one
`./xtask/gate.sh pr --part suite --receipt <new-dir> --lease-wait 5 --host-label "$HOST_LABEL"`
under the normal configured lease. `HOST_LABEL` is `github-hosted-linux` on a
GitHub-hosted runner and `self-hosted-linux` on the self-hosted one (see "CI
runners" below). It does not override the lease directory or
bypass target lifecycle. Registry/git dependencies are cached; all build targets,
state, raw records, exported receipts and cold paths are excluded. Hosted boot
identity invalidates restored warm targets; do not weaken freshness checks.

`cargo xtask gate evidence verify-receipt <dir> --commit <tested-checkout-sha>`
verifies diagnostic integrity and reports completeness/outcome/safety separately.
Verifier zero can describe a failed or interrupted suite: preserve the original
producer command/job failure. Only this verified redacted export is uploaded.
Missing final receipt/inventory fails retention acceptance; bounded static phase
progress after timeout/cancel/runner loss cannot replace it. No arbitrary loss
can guarantee log delivery. The test and ambient jobs have a 40-minute ceiling.
A six-run Linux main sample peaked at 29m42s for test and 28m46s for ambient,
leaving only 18s and 74s under the previous 30-minute ceiling. This bounded
sample motivates the added headroom; it does not establish the <=20-minute PR
performance target. Continue recording real durations in TV51/53.
Do not rerun failures away.

PR code executes static plus one suite; docs-only executes build/static without
tests. Main forces all and retains a separate unwrapped ordinary ambient suite.
Schedule deliberately skips classification and runs static checks alone. PRs first
run `preflight` before classification, caches or builds. It validates the live PR
number, open state, repository, target branch and head against the event, then
checks the target branch tip and upstream PR head ref. A matching event merge
uses the fast path without fetching. Otherwise, within one 120-second total
deadline (including network calls, fetches and waits), it resolves the advertised
PR merge to an immutable SHA, fetches that object and checks exactly two ordered
parents: current target tip first, unchanged event head second. Missing/stale
merge publication is polled within that window. Failed or indeterminate live
lookups/fetches refuse qualification; head or target changes require a fresh event.
The resolver rechecks live identity and refs after fetching and before exporting
its verified merge SHA and first parent, and logs observed/expected hashes and
the verified tree. The preflight job has a five-minute ceiling including checkout.

Checkout disables persisted credentials; Git reads use anonymous public access.
Only the live GitHub PR API request uses the job's read-only token (contents and
pull requests). Throttling or unavailable access fails closed. The parser uses
Python 3, already required by the folded gate in the pinned container. No write
token, PR reopen loop or automatic workflow event is used.

On success, classification and both required jobs check out the same verified
merge SHA; classification compares against its verified first parent, rather than
the event's stale base. `check` retains `always()` and fails its first admission
step on a failed PR preflight or missing merge/base output, before checkout,
caches or builds. Classification and the expensive test job skip on that failure.
On pushes and schedules, preflight is intentionally skipped and existing lanes
continue; only the schedule's skipped/empty classifier is exempt from classification.

Preflight remains a point-in-time check: before qualifying or merging, verify the
executed merge's ordered parents against the then-current base tip and reviewed
PR head, and its tree against the expected squash tree. Movement after preflight
invalidates that pair's qualification. Docker Linux checks
remain ordinary/probed-platform checks, never equivalent to the hosted fold.

#### Recovering from a refused preflight

Which recovery applies depends on the first `::error::PR merge preflight:` line.
Rerunning reuses the original event: the same `GITHUB_SHA` (the stale event merge)
and the same event head and target. That is enough when only the merge is
missing or stale, and never enough when the PR itself changed.

| What the log shows | Cause | Recovery |
|---|---|---|
| `live PR lookup failed`, `live ref lookup failed; expected pair indeterminate`, `live ref missing; expected pair indeterminate`, `candidate fetch failed`, `malformed live ref`, `duplicate live base`/`head`/`merge` | **Lookup failure.** An API, `ls-remote` or fetch call failed or answered nonsense. Nothing was verified, and no partial answer is used. | **Re-run all jobs** of the same workflow run. The re-resolution starts from scratch. If the same line comes back, read the log for throttling or access errors before trying again. |
| `awaiting publication of current ordered pair` repeated, then `resolution failed or total deadline expired (status=…)` | **Delayed publication.** The live pair is readable, but `refs/pull/<n>/merge` stayed unpublished or stale (first parent is not the current target tip) for the whole 120 seconds. | Wait, then **re-run all jobs**; the resolver picks up the merge GitHub has published by then. If a second run after several minutes expires the same way, obtain a fresh event (next row). |
| `live PR identity, target or head differs from event; fresh event required`, `live head differs from event; fresh event required` | **Changed head or target** (also a closed PR, another repository or another number). Rerunning compares against the same event again and refuses again. | Obtain a **fresh `pull_request` event**: push a commit, or close and reopen the PR. The workflow lists no `types:`, so GitHub's defaults (`opened`, `synchronize`, `reopened`) apply: retargeting a PR (`edited`) starts no run. A pushed commit is a changed head and needs delta review and fresh CI. Reopening keeps the head, so the reviewed head and its review stand. Qualify only the newest run for the current head: a push cancels the superseded run. |

Re-run **all** jobs, not only the failed ones. GitHub keeps the outputs of jobs
that are not re-run from the earlier attempt, so re-running only a failed `test`
or `check` job would reuse the earlier `preflight` merge and base. A
re-run of the failed `preflight` job also re-runs `changes`, `check` and `test`
that depend on it.

##### Verify the current parent and tree

A green `check` and `test` qualify the merge they checked out, not the PR head
alone. Before recommending the head or merging, compare that merge with the
state of `main` now, from the run's `preflight` log line
`verified merge=<sha> tree=<tree> base=<sha> head=<sha>`:

```sh
git fetch --no-tags origin main
git rev-parse origin/main                           # current target tip
git fetch --no-tags origin <merge-sha>              # the tested merge, by SHA
git show -s --format='merge=%H parents=[%P] tree=%T' <merge-sha>
git merge-tree --write-tree origin/main <reviewed-head-sha>   # expected squash tree
```

Require that:

1. the merge has exactly two parents, in this order: the current `origin/main`
   tip, then the reviewed head;
2. its tree equals the `git merge-tree` tree (the squash result);
3. `mergeStateStatus` is `CLEAN` and `closingIssuesReferences` lists the issues
   the description says it closes.

| Observation | Meaning | Action |
|---|---|---|
| First parent is an older `main` commit, head unchanged | **Only the target moved** after preflight. The head review stands. | Re-run all jobs (a resolver run picks the new pair once GitHub publishes it, or expires as delayed publication) and compare again. |
| First parent is current, tree differs from `merge-tree` | The merge is not the squash of the reviewed head | Do not qualify. Investigate before any rerun. |
| Second parent is not the reviewed head | **Changed head.** The CI result belongs to another head. | Delta review and fresh CI on the new head. |

Both existing required checks remain until the owner applies the independently
reviewed split. After transition, the monitor requires the latest correct PR
workflow attempt at exact current head: successful classification with proven
mode, successful check, and successful test with final receipt for code; a skipped
test is allowed only for proven docs-only mode. Missing, cancelled, timed-out,
neutral, failed or unexplained skipped jobs block merge. Record tested merge
SHA/tree separately from PR head. Before the next stacked merge, require previous
main-push test and ambient success at that merge commit. Rule readback and rollback
are owner-only operations; no agent applies them. TV50–55/cache/native remain due.

### CI runners

Every `ci.yml` job runs in the same pinned `rust:1-trixie` job container, so a job
behaves the same on either runner type. The repository variable
`CI_SELF_HOSTED_RUNNER` names an owner-managed self-hosted runner:

- **Set:** pushes to `main`, the weekly run and pull requests from branches of this
  repository run there. Pull requests from forks always run on `ubuntu-latest`.
- **Unset:** every job runs on `ubuntu-latest`. Deleting the variable
  (`gh variable delete CI_SELF_HOSTED_RUNNER`) is the rollback, and needs no PR.

Only repository admins can change the variable. The `runs-on` expression is routing,
not security: a fork writes its own workflow file, so the self-hosted runner refuses
fork jobs itself, before any container starts. Inside a job container the
`github.workspace` and `runner.temp` contexts name the host's paths, so `ci.yml`
uses the container's `/__w` paths or the shell's `$GITHUB_WORKSPACE` and
`$RUNNER_TEMP`; `xtask/tests/ci_workflow.rs` rejects the contexts. A container
action (`uses: docker://…` or a Docker-based action) would run outside the job
container on the self-hosted runner, so cargo-deny runs in the job from its
release archive, checked against the published sha256.

The suite runs as an ordinary user (uid 1001) through each test step's `shell:`,
because as root a read-only directory never refuses a write. Its container needs
a PID 1 that reaps orphans, as init does on a VM: tests find a detached server by
`ppid == 1`. GitHub-hosted runners get it from `options: --init`; a Kubernetes
runner ignores `options`, so its job pod must set `shareProcessNamespace: true`
(the pause process is then PID 1).


## SQLite adapter groundwork

The `orch-infra` SQLite and data-directory modules are available for adapter development. The running daemon still uses the 1.0 file backend; this change does not introduce an import command or change startup or discovery.

The new data-directory guard requires an absolute, owner-only root (0700), refuses network and unsupported filesystems and holds `orch.lock` until all borrowed connections close. A contending guard reports its holder and maps to exit 4; do not delete the lock file to bypass it. Linux supports ext2/3/4, XFS, Btrfs, F2FS, tmpfs and overlayfs; macOS supports APFS, HFS, UFS and tmpfs. Unknown types are refused. An existing 1.0 `.daemon-owner.lock` can be held without creating or rewriting a legacy file. An absent legacy lock does not prove exclusion: the eventual startup caller must check socket liveness and document procedural exclusion.

Connections check WAL, foreign keys, a five-second busy timeout and NORMAL (or explicit FULL) synchronous mode. Writing connections disable automatic checkpoints and read back full-sync settings. Numbered migrations commit one version at a time, refuse a newer database with both versions, and verify the recorded history. Before upgrading a database containing a project, migration setup requires space above the disk floor for a database copy, writes a `database_only` manifest with its SHA-256 and size, checks the copy, and retains the two newest copies after success. Such a copy does not include blobs or repositories and is not a complete restore point. A failed copy stops migration; a failed migration preserves the preceding committed version. Incomplete copy directories are left untouched and excluded from retention. A pruning error after commit emits a warning and leaves the committed migration successful; inspect the retained copies before any manual cleanup.

The initial schema uses project-scoped primary keys, including `(project_id, id)` for projects, intents and attention, and `(project_id, sha256)` for blobs. A project's two ID columns must match. Empty scope is reserved for daemon intents and attention. Intent writers must allocate integer IDs and finish by both scope and ID. New databases seed `local_owner`, `local_worker` and a random 128-bit `lineage`; reopening preserves that lineage. Restore will replace it in its own implementation.


## Inactive SQLite blob adapter (T11)

The running daemon still uses file storage until the SQLite cutover. The new adapter writes bytes to
`blobs/tmp/`, syncs them, and renames them to `blobs/sha256/ab/cd/<hash>` before a transaction registers
`blobs` and a run prompt or task attachment reference. Display names are database values, never paths.
Every disk read checks the SHA-256; missing, malformed, oversized or corrupt blobs fail explicitly.

A failed or rolled-back database transaction can leave an unreferenced blob file. Do not delete blobs
manually: different projects, prompts and attachments can share their bytes. Reference-aware sweeping
belongs to the maintenance implementation; this adapter does not start a sweep. Failed directory syncs
are errors, and retries re-sync even an intact file before returning its hash. Reverting T11 requires no
schema rollback or data migration and leaves the active file backend unchanged.


## A corrupt run summary blocks recovery (#657)

A malformed or empty `runs/<run-id>.json` remains an error for direct run
lookup and unfiltered operator history. Task-filtered execution history skips
malformed summaries and emits a warning containing the summary path; I/O failures
still propagate. Keep the original summary and JSONL events for investigation.
Do not infer the final outcome from an empty summary or overwrite it with a
fabricated record.

Dispatch-off maintenance can reconcile a current local reservation after its
valid saved PID is observed dead and no active or finishing collector owns it.
Before release, task feedback records the original run identity and that the
outcome is unknown. No signal is authorized by corruption or PID liveness. Live,
invalid-PID and unverified remote reservations remain subject to their ownership
rules. Repeated maintenance leaves the original run evidence untouched. A task
cancelled by this recovery can be retried separately with `orch task retry` after
the owner checks the interrupted work.

Queued cancellation preflights its history reads. If cancellation subsequently
fails, the error reports the task state read back from storage alongside the
failure; inspect that state before repeating the operation. A failed reply does
not necessarily mean that the task write failed.


## An offline import stops while starting the SQLite writer

`orch import --from <project>` exits 1 and prints `"unfinished": true` with a detail that starts
`cannot start native writer: `. The new destination exists, this run had not copied anything into it yet, and the
1.0 `.orchestry/` directory was never written. The detail names one of five fixed stages. It never carries an error
text, a path or a value, so the stage is all the command reports.

| Detail after `cannot start native writer: ` | Meaning | What to do |
|---|---|---|
| `free disk space is below the floor` | The filesystem holding the destination has less free space than the larger of 5 GiB and 5% of its size. | Free space on that filesystem, then re-run with `--resume`. |
| `free disk space cannot be read` | The free-space query failed. | Check that the filesystem holding the destination is mounted and readable, then re-run with `--resume`. |
| `the database stayed busy; another connection is attached` | Another process kept the new database open for the whole five-second retry window. A short-lived reader is waited out; this one did not leave. | Stop the process that holds `<destination>/orch.db` open (`lsof` on that file names it), then re-run with `--resume`. |
| `the database did not open` | Any other failure to open, configure or migrate the new database, for example a permission problem, a damaged database or one written by a newer orch. The cause is not printed. | Check that the destination is a directory you own with mode 0700 on a supported local filesystem. Re-run with `--resume`. If it is refused again, keep the destination as it is and report it. |
| `the startup worker failed` | The background worker that opens the database did not return. | Re-run with `--resume`. If it repeats, keep the destination as it is and report it. |

An existing destination is refused without `--resume` (`existing destination requires --resume`), so a plain
re-run does not retry. Do not delete or edit files inside the destination to clear a refusal: it holds the
import's progress, and the importer never repairs existing entries.


## An offline import stops with an unclear destination state

On exit 2, `"imported": 0` describes this invocation. A memory refusal can
report `"unfinished": false` before orch inspects the destination, even when
rows from an earlier attempt are still there. The flag alone cannot confirm
that the destination is empty or complete. A pointer publication failure exits
1 and can report `"unfinished": true` after completion is already durable.

Keep the source, destination, project record, import progress and any existing
`.orch-project` pointer intact, unless the detail itself says to remove
something (an incompatible destination schema, or a new destination that could
not be removed). Use the reported detail to choose the next step.

- If the selected memory budget was exhausted during interrupted work, increase
  `--memory-limit-bytes` and retry with `--resume` at the same destination.
  Give again any `--yes` and `--assume-stopped` that the source needed. Fixed
  limits still apply.
- If the detail is `completion durable; pointer publication failed, rerun import
  to repair`, `completion durable; cancelled before pointer publication, rerun
  import to repair`, or on a replay `completed import pointer repair failed`,
  `completed import pointer synchronization failed` or `cancelled before
  completed pointer repair`, rerun the offline import against the same source and
  destination. The importer checks the completed destination before it can
  repair a missing pointer. The
  [offline importer reference](specs/2026-11-20-sqlite-storage.md#offline-importer-first-caller-as-built)
  describes checked replay.
- A detail that ends `pointer not published` without asking for a rerun, such as
  `completed import refused: <reason>; pointer not published`, reports a failed
  step or check. Keep the reason with the report; a rerun alone does not fix a
  destination that fails its check.

### What `procedural_exclusion` tells you

`true` means orch saw no `.daemon-owner.lock` in the source's `.orchestry/`. It
then holds no lock against a 1.0 daemon: it refuses while a daemon answers on a
known socket, and beyond that the exclusion rests on your having stopped the
daemons. `false` alone does not prove that a lock exists or that orch held it:

- A memory refusal while orch checks the source reports what that check saw when
  it started. A detail ending `source owner lock state unknown` means it saw
  neither a lock nor its absence.
- Several refusals print `false` without having looked, among them memory
  refusals that come before the source check. Their detail has no such ending.
- `a daemon may still be listening; stop both daemons before import` prints
  `false` although orch had already looked: that refusal does not carry the
  observation. A few other refusals after the source check lose it the same way.

Stop both daemons before you import, whatever the field says.


## An older importer refuses an unfinished R119 import

**Draft #1156.** The catch-up write and verification repairs are implemented. Linux CI
qualification is pending. A named local run whose process or group still exists also needs
confirmation, including on resume. With terminal stdin and stderr on Linux, the CLI prints the findings
after the first pass returns and releases its locks. Type `confirm import` within five minutes, including
display time, or supply `--yes` on the command line. Dry runs and redirected stdin or stderr use `--yes`.
The answer covers every explicit `--assume-stopped` name as `--yes` does, including a changed PID for a
named run. It also authorizes preapproval when the source uses automatic approval, granting implicit trust
to agents. The fresh pass checks the source, listener and destination again and asks no second question.
New unnamed live or remote entries and missing names still refuse. An incorrect answer, EOF, timeout,
SIGINT or SIGTERM while asking keeps the initial refusal. A retained destination may already have undergone
the spec's permitted locked WAL/SHM housekeeping during preflight.

When an unfinished destination contains an `assume_stopped` manifest row, an older
importer that lacks the family refuses `--resume`. The import result reports
`native source/manifest check refused resume; import unfinished`. This detail covers
other source and manifest failures too. The underlying storage error for an unknown
family is `unsupported retained import family`. The import result does not expose it.

1. Preserve the unfinished destination and the 1.0 `.orchestry/` source. Leave the
   manifest, recovery checkpoints and database files intact.
2. To continue that destination, use a compatible importer that supports the family
   and resume against the same source. Revert afterward only if the older binary is
   known to support the completed destination.
3. To import with the older binary before finishing, use the untouched 1.0 source and
   a fresh destination. The fresh import starts from the source and carries over none
   of the unfinished destination's progress. If returning to 1.0, use its legacy
   directory with the 1.0 binary.

## Resume refuses a stored agent limit that the source does not set

`orch import --resume`, and a dry run over the same destination, exit 2 with
`the unfinished import in "<destination>" stored an agent limit that the source does not set; resume refused before writing, nothing changed; start the import again into a new destination, without --resume: set ORCH_DATA_DIR to a directory that does not exist yet`.
When the stopped import had already published its project record, the same detail goes on with
`, and ORCH_DATA_HOME to a new private directory, because the project record "<record>" names this destination`.
The JSON result has `imported: 0` and `unfinished: true`.

The trigger is an unfinished destination that already holds the imported `run_cap` setting while the
source's `config.yml` sets no `scheduling.max_concurrent_agents`. Either of these leaves one:

- A development build stored six for a source that set no limit. No release contains `orch import`,
  so no released binary did this. The current importer stores no limit for such a source and applies
  six at run time.
- The limit was removed from `config.yml` after the import stopped. If you meant to keep it, restore
  the line and resume instead.

1. Leave the unfinished destination and any project record as they are. The refusal changes nothing
   in them or in the 1.0 `.orchestry/` source.
2. Make a new directory that only you can read, outside the project: `mkdir -m 700 <new>`.
3. If the detail names only `ORCH_DATA_DIR`, import into the new directory. `orch import` has no
   option for the destination, only this variable. Leave out `--resume`, and give an absolute path:

   ```
   ORCH_DATA_DIR=<new>/destination orch import --from <project> --dry-run
   ORCH_DATA_DIR=<new>/destination orch import --from <project>
   ```

4. If the detail also names `ORCH_DATA_HOME`, set both. The old project record stays in the old data
   home and names the old destination, so a new destination alone is refused with
   `project record conflicts with the import destination`.

   ```
   ORCH_DATA_HOME=<new>/home ORCH_DATA_DIR=<new>/destination orch import --from <project> --dry-run
   ORCH_DATA_HOME=<new>/home ORCH_DATA_DIR=<new>/destination orch import --from <project>
   ```

   The new import publishes the project record under `<new>/home`. Set the same `ORCH_DATA_HOME`
   for every later `orch import` of this project, including a rerun that repairs the pointer.

The new import reads the source from the start and carries over none of the unfinished destination's
progress. Give again any `--yes`, `--assume-stopped` and `--memory-limit-bytes` that the source
needed. Delete the unfinished destination only after the new import has completed, if you no longer
need it.

## Completed R119 replay fails its integrity check

If a retained owner statement fails verification, replay exits 2 with
`completed import refused: destination failed its integrity check; pointer not published`.
The JSON result has `preflight: null`, `imported: 0` and `unfinished: false`.
This detail also covers other completed-destination integrity failures. The importer checks
each surviving statement for a positive recording time, a matching retained `state.json`
hash and a recovery proof for the same project and run. The current Run row can have changed
or been removed. The check cannot detect a statement whose entire row is missing.

Preserve the source and destination and report the refusal with the import result. Leave
any existing `.orch-project` pointer and manifest rows intact. A healthy replay can repair
a missing discovery pointer. It records no new owner statements. See the
[R119 manifest reference](specs/2026-11-20-sqlite-storage.md#r119-owner-statement-manifest).
