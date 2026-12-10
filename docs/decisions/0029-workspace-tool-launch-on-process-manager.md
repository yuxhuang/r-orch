# 0029. A default-refusing workspace-tool launch on `ProcessManager`

- Status: accepted
- Date: 2026-12-10

## Context

The T12 workspace implementation claims, fills and removes a task's directory with Git and rsync (the storage spec's
R145 (2) and (7) and its "Claiming, filling and removing a task's directory"). The 1.0 workspace code runs both tools
through the `ProcessManager` that it is given: `ProcessManager::spawn` receives the bare names `git` and `rsync`, which
are resolved through `PATH`. The environment is the inherited one or, in the daemon, its snapshot; the per-spawn
overlay follows, and in the daemon the forced keys come last. An inherited `PATH`, a `GIT_*` variable or a system or global Git
configuration can therefore change which executable runs and what Git loads. A workspace tool needs a fixed executable
and an environment closed after every composition layer, which no `SpawnOptions` value can reopen.

The launch must still keep what ordinary spawns have: the shared spawn gate, the manager's work lease (sealed at
shutdown), its own process group, piped output and the `ExitSignal`. In the daemon these come with the assembled
`SnapshotEnvProcessManager`, which the workspace code already receives as its `ProcessManager`. `ProcessManager` is listed in `docs/TRAITS-FROZEN.md` (§4), and Amendment 5
recorded that it gained no method. AGENTS.md lets a frozen core trait change only through an ADR. The owner accepted
this change on 2026-12-10, on the condition that the method refuses by default, that only the workspace code uses the
override, and that this ADR and the matching `docs/TRAITS-FROZEN.md` and `docs/ARCHITECTURE.md` updates land in the
same PR.

## Decision

1. `orch_core::process` gains `enum WorkspaceTool { Git, Rsync }`, and `ProcessManager` gains one provided method:
   `fn spawn_workspace_tool(&self, tool: WorkspaceTool, args: &[String], opts: SpawnOptions) -> Result<SpawnedChild>`.
2. **Default refusal.** The provided body creates no child and returns `Err`, with the message
   `workspace tool launch unsupported`. A default or an implementation without real support never forwards to
   `ProcessManager::spawn`. Every other implementation, including `FakeProcessManager` and the test doubles, compiles
   unchanged and refuses.
3. **Supported launch.** On Linux, `SystemProcessManager` and `SnapshotEnvProcessManager` in `orch-infra` override the
   method. The process manager chooses the executable: `/usr/bin/git` or `/usr/bin/rsync`. The caller supplies only
   separate argv entries and the options. After the base, snapshot, overlay and forced layers are composed, the child's
   environment is cleared and set to exactly `PATH=/usr/bin:/bin`, `LANG=C`, `LC_ALL=C`, `GIT_CONFIG_NOSYSTEM=1`,
   `GIT_CONFIG_SYSTEM=/dev/null` and `GIT_CONFIG_GLOBAL=/dev/null`. The launch uses the same gate, work lease (where
   the manager has one), process group, pipes and supervision as that manager's `spawn`. `opts.cwd` is still a path.
   Other hosts keep the refusal.
4. **Workspace-only override.** The workspace code is the method's only intended caller. Adapters and agent launches
   keep `spawn` and Amendment 5's held start. Launching an agent or any other program through this method is a defect.
   An unsupported manager means refusal, never a fallback to an ordinary spawn.
5. Nothing else changes. `spawn` and its environment composition, the four other `ProcessManager` methods,
   `SpawnOptions`, `SpawnedChild`, `HeldProcessManager`, the adapters, orch-peer, the wire and the schema stay as they
   are.

## Consequences

- Workspace code gets a fixed tool and a closed environment from the same injected manager that it already uses, and
  tests can still substitute that manager. Existing implementations and call sites need no edit.
- `ProcessManager` now has five methods. Any new real implementation must either apply decision 3 in full or inherit
  the refusal.
- This change is neither activation nor first use. The caller still owns its commands, operands, trusted roots and Git
  configuration, its exact-child checks, custody, settlement and quiescence. The child enters `opts.cwd` by path, not by
  a held descriptor. Native mount refusal and directory width and work bounds remain T12's first-use conditions.
  This ADR moves no T12 acceptance, first-use or activation hold.

## Alternatives considered

- **A separate workspace-only port beside `ProcessManager`, as Amendment 5 did for the held start.** Rejected. That
  port returns a different kind of child (`HeldChild`) and takes a descriptor. This launch returns an ordinary
  `SpawnedChild` and needs the same owner's gate, work lease, snapshot and supervision. A second port would have to be
  wired from the same object through the daemon and the workspace code, or it would duplicate the gate. Under
  Amendment 5 rule 1, a type that implements two process ports shares nothing between them by default.
- **A required method with no default body.** Rejected. Every implementation in the tree would have to change for no
  gain, and refusal is the correct answer for a manager without fixed tools.
- **A default body that forwards to `spawn`.** Rejected. A manager that does not know the tool rules would launch with
  a `PATH` lookup and an open environment. The core test `workspace_tools_refuse_before_spawn_on_a_legacy_manager`
  pins the refusal.
- **`spawn` with an absolute path and a new `SpawnOptions` field that closes the environment.** Rejected. It changes a
  frozen type that every adapter builds, and any caller could then choose the executable or request the closed
  form.
- **Workspace code calling `tokio::process::Command` directly.** Rejected. It bypasses the gate, the work lease and
  shutdown seal, the process group and supervision, and tests could not substitute the launcher.
