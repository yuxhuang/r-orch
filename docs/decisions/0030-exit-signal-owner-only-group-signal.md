# 0030. Owner-only signalling of an unreaped child through `ExitSignal`

- Status: accepted
- Date: 2026-12-10

## Context

The T12 checked workspace (the storage spec's R145 (2) and (7), "Claiming, filling and removing a task's directory")
runs Git and rsync through `ProcessManager::spawn_workspace_tool` ([ADR 0029](0029-workspace-tool-launch-on-process-manager.md)).
When such a run is cancelled, or the daemon shuts down, the workspace code must stop the tool and must know
afterwards that the tool's process group is gone. `ProcessManager::kill(pid, signal)` cannot give that. It signals
the group `-pid` first and, only if that fails, the bare pid, both by number. Between the caller's last look at the child and the signal, the child can exit
and be reaped, and its pid and group id can then belong to an unrelated process. A caller that observed "alive"
earlier has no way to turn that observation into a safe signal. A shutdown that signals by number, or concludes
"gone" from a pid that answers nothing, can hit the wrong process or can release its custody while a descendant
still holds the directory.

The one task that can know the child is unreaped is the one that holds it and waits for it. While that task has
not reaped the child, the child's pid, which is also its group's id, cannot be reused: the kernel keeps it as a
zombie at worst. A signal sent by that task, in the same poll in which it found the child unreaped, is addressed to the
child's own group and cannot be addressed to an unrelated process through a reused id. It is not a promise that any
member receives it: on Linux `kill(-pid)` succeeds once at least one member is signalled and fails when none is, and
the owner's handle can then still kill the leader alone, for `Kill` only (decision 4).

`ExitSignal` is listed in `docs/TRAITS-FROZEN.md` (§4) and is the type that every `SpawnedChild` carries. AGENTS.md
lets a frozen core type change only through an ADR. The owner accepted the extension on 2026-12-10 ("Accept, with
ADR"): additive `ExitSignal` methods for owner-only signalling of an unreaped child (the shutdown rule of the
workspace work), with the existing methods unchanged. This ADR and the matching `docs/TRAITS-FROZEN.md` and
`docs/ARCHITECTURE.md` entries are that condition.

## Decision

1. **The owner's channel.** `orch_core::process` gains `ExitSignal::owned_channel() -> (ChildOwner, ExitSignal)`.
   `ChildOwner` is the one end that the task owning the unreaped child holds. It publishes the exit
   (`ChildOwner::notify`, first call wins, as `ExitNotifier::notify`) and receives signal requests
   (`ChildOwner::next_request`). The `ExitSignal` end stays `Clone`. It carries a private, optional sender to the
   owner, so no existing construction (`channel`, `resolved`) changes and every existing `ExitSignal` has no owner.
2. **Requests, not signals.** `ExitSignal::signal_group(Signal) -> PendingSignal` never signals anything itself and
   never takes a pid. It asks the owner. `PendingSignal::outcome()` resolves to a `GroupSignal`:
   - `Delivered`: a signal was sent while the child was unreaped, by one of two routes. Either the system accepted
     it for the child's process group (on Linux, `kill(-pid)` succeeds once at least one member is signalled), or the
     group signal failed and, for `Kill` only, the owner's own handle killed the child alone. `Delivered` does not say
     which route was taken, and on neither route does it say that every member of the group received the signal or
     has exited.
   - `Failed`: the owner held the unreaped child and no signal could be sent: the group signal was refused and the
     handle's own kill was refused or the signal was not `Kill`.
   - `Reaped`: nothing was signalled because the child was already reaped: the owner found its handle finished, or
     nothing answered the request and an affirmed exit was published.
   - `Unowned`: nothing was signalled and nothing answered: the `ExitSignal` has no owner, or the owner is gone or
     dropped the request unserved, and no affirmed exit was published.
   An unanswered request never reads as success. One rule decides every request that nothing answers (an
   `ExitSignal` from `channel` or `resolved`, an owner that was dropped, or a request the owner dropped unserved):
   the published exit evidence alone. An affirmed exit gives `Reaped`; none published, a notifier dropped without
   publishing (`Lost`) or an unaffirmed outcome gives `Unowned`. In particular `ExitSignal::resolved` with an
   unaffirmed outcome (the empty outcome of a failed reap) gives `Unowned`, and with an affirmed outcome gives
   `Reaped`; so does a `channel` whose notifier published an affirmed exit, and so does an `owned_channel` whose
   owner published an affirmed exit and was then dropped. `channel` before anything is published, and `owned_channel`
   whose owner was dropped without publishing, give `Unowned`.
3. **Evidence, not authority.** `ExitSignal::state() -> ExitState` reads the exit evidence without waiting:
   `Pending`, `Published(ExitOutcome)` or `Lost` (the notifier dropped without publishing, which is never reported as
   `Pending`). It is a snapshot and never authority to signal; only the owner's answer to `signal_group` is.
   `ExitOutcome::is_affirmed()` tells an outcome that says how the child ended (an exit code or a terminating
   signal) from the empty outcome of a failed reap or abandoned notifier, which proves no exit.
4. **The system managers' owner.** In `orch-infra`, every child that `SystemProcessManager` or `SnapshotEnvProcessManager`
   spawns is now reaped by a `supervise` task that owns an `owned_channel`. It polls the wait first (`biased`), in the
   same poll as any request is served, so a request is served only after a poll that found the child unreaped. A served
   request signals the child's process group (`-pid`). Only if that signal fails does it fall back, and then for `Kill`
   only, to the handle's own kill, which signals the child and not its group; both routes answer `Delivered`. A
   handle that has no id any more is `Reaped`, because tokio's `start_kill` reports success for a finished child
   without signalling. A request that arrives once the child is reaped is dropped unanswered, and `PendingSignal` then
   decides from the published evidence by the rule of decision 2 (`Reaped` for an affirmed exit, otherwise `Unowned`).
   The legacy `kill` also tries the bare pid only if the group signal failed, and does so for any signal. The new path
   differs in being served only by the task that holds the unreaped child, and in using its handle, not a number, for
   the fallback, which only `Kill` may use.
5. **What does not change.** `ExitSignal::channel`, `resolved`, `wait` and `try_get`, `ExitNotifier`, `SpawnedChild`,
   `ProcessManager` (all five methods, ADR 0029 included), `HeldProcessManager`, `kill`, `kill_with_grace`, the spawn gate, the work
   lease, the process group, the environment composition, the fakes and doubles, and every existing caller. Ordinary
   children (adapters, agent launches, diagnostics) keep their pid-keyed `kill` and are never signalled through
   this surface.

   **Amendment (2026-12-13).** Claude's stdout frame-limit overflow stop in
   [`adapters/util.rs`](../../crates/orch-infra/src/adapters/util.rs) is the first production request through
   `ExitSignal::signal_group` for an ordinary child. This approval amends decision 5 only for that overflow stop.
   The statements about production use in decision 6 and Consequences describe the original rollout.
   The adapter asks the task that owns the unreaped child to send SIGTERM. It requests SIGKILL if the owner
   reports that SIGTERM failed or if the 10-second grace expires after SIGTERM is delivered. There is no
   pid-keyed fallback. The owner may use its own child handle for SIGKILL under decision 4.

   Each owner reply and the final exit wait have a 5-second bound, for a total wait budget of up to 25 seconds.
   A reaped or unowned response, or a timeout waiting for the SIGTERM reply, leads to a bounded wait for exit
   evidence. The stop is confirmed only when the adapter observes an affirmed exit of the leader. Group
   settlement still requires independent evidence under decision 7. Cancellation takes precedence over the
   overflow when the stop finishes.

6. **No production request yet.** Production does use the channel: every child that `SystemProcessManager` or
   `SnapshotEnvProcessManager` spawns (ordinary children and workspace tools alike, through the shared `spawn_with`) is
   created with `owned_channel` and reaped by `supervise`. What does not exist is a production caller of
   `signal_group` or `state`: no workspace code consumes them yet, and nothing outside tests sends a request. The
   change adds no activation, no first use and no consumer. A workspace tool is to be cancelled and shut down only
   through `signal_group`, never by a bare pid or group id, and `ProcessManager::kill` is not part of its lifecycle.
   The consumer (the checked-workspace slice) lands separately, on the squash of this one, and keeps its own hold
   conditions.
7. **Settlement is separate.** An answer starts a stop and never settles it. A caller that must know a tool is gone
   needs two separate facts: an affirmed exit of the leader (`ExitSignal::wait`, or `state()` giving `Published` with
   `ExitOutcome::is_affirmed`) and independent proof that the process group has no members left. `Delivered` gives
   neither; `Reaped` and `Unowned` give no group evidence; an unaffirmed outcome or `Lost` is no evidence of an exit.
   The group-empty proof is not part of this change; the consumer supplies it and must treat a missing or
   unaffirmed exit as "not settled", never as "gone".

## Consequences

- A consumer can signal a child's group only while it is unreaped, and learns from the answer, not from an earlier
  observation, whether anything was signalled.
- `ExitSignal` is one field larger and every system-spawned child's reaper is a little more elaborate: one more
  `select` arm and one unbounded channel per child. A child's reaping and its published `ExitOutcome` are
  otherwise as before.
- A fake or custom `ProcessManager` that builds its own `ExitSignal` through `channel` or `resolved` has no owner, so
  `signal_group` sends nothing and answers from the published evidence alone: `Reaped` when an affirmed exit was
  published, `Unowned` otherwise (none, `Lost`, or an unaffirmed outcome such as the empty outcome of a failed reap).
  Neither reads as success. Only a manager that serves an owner can deliver.
- The owner serves requests until it reaps. A consumer that needs the group to be empty afterwards still has to
  establish that itself (decision 7): `Delivered` says a signal was sent, to the group or to the leader alone, while the
  leader was unreaped, not that every member received it or has exited.
- Every child of both system managers pays for the channel (decision 6), though nothing requests a signal in
  production yet. Requests are submitted without a bound, and an abandoned or timed-out pending answer leaves its
  request for the owner to serve; the first consumer must keep submission within trusted, bounded custody and keep
  the duty to settle through a timeout.

## Alternatives considered

- **Signal by pid or group id after observing the child alive.** Rejected: the observe/act interval is exactly
  the pid-reuse hole. `ProcessManager::kill` keeps that behaviour for ordinary children, which this change does not touch.
- **A new method on `ProcessManager` taking a handle.** Rejected. `ProcessManager` is already extended by ADR 0029;
  the child's owner is the reaper task inside the manager, not the trait's caller, and a manager-side lookup would
  need a table keyed by pid, which has the same reuse problem.
- **A separate port or wrapper beside `SpawnedChild`.** Rejected: the signal has to ride the child's own exit
  channel so that publishing the exit and answering a request are decided in one place; a second object would
  reintroduce two observations.
- **Using `pidfd`.** Rejected for now: Linux-specific, a new dependency or `unsafe` surface for the same guarantee
  that the unreaped zombie already gives, and it would not cover non-Linux hosts that still build the crate.
