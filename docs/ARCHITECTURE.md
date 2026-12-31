# r-orch Architecture

Design of r-orch: crate boundaries, traits, concurrency and error model, and test strategy. The README says
what users see; this document says how it is built.

---

## 1. Context

r-orch is an AI-agent orchestrator: a CLI, a TUI, and a long-running engine that spawns external AI coding CLIs
(`claude`, `codex`, `cursor`, …) as child processes, streams their JSONL output, drives a task state machine,
and persists everything as plain files under `.orchestry/`. It is a layered Rust workspace with trait seams for
every external effect, so the engine is testable deterministically without real processes, clocks or AI CLIs.
For the runtime flows (scheduling, handoffs, goals, pause, and how adapters drive each CLI), see
[docs/internal/](internal/README.md).

**No distributed system here.** (Optional peer links delegate work between installations; each project still has one engine.) One daemon per project, guarded by an advisory owner lock and a PID file, with a filesystem as the
database. The hard problems are (a) child-process lifecycle and cancellation, (b) exact, stable
serialization of the on-disk and `--json` formats, and (c) not regressing a state machine that has had many bug fixes layered into it.

---

## 2. Assumptions

Load-bearing, stated so they can be challenged:

| # | Assumption | If wrong |
|---|---|---|
| A1 | **Scale is small.** Tens of agents, hundreds of tasks, thousands of run events per run. The caps (16 KB lines, 8 KB events, 1024-event buffer, 500-entry LRU) are generous. | Nothing in the design changes; the file-per-entity store would need an index rework only at ~10⁵ tasks. |
| A2 | **One daemon owns each project.** Stateful frontends use its socket; all project-store operations and agent execution belong to that daemon. The filesystem must support advisory locking, and every process that can open the project must see the same lock. orch cannot detect a filesystem that accepts `flock` without sharing its exclusion across those processes; its PID check sees only the local PID namespace. Other programs must respect ownership. | A direct writer can bypass the daemon; replacing the owner-lock file can allow another daemon to start if the PID file no longer excludes it (§2.1 N3). |
| A3 | **POSIX only.** r-orch uses process groups (`kill(-pid)`), `bash -lc`, `rsync`, and `O_APPEND` atomicity. Windows support is already partial at best. | Windows would need a separate process-group strategy (job objects) and no `bash`. Out of scope; keep platform code behind a `cfg` boundary so it can be added. |
| A4 | **Latency is human-scale.** Automatic dispatch uses the configured poll interval and coalesced commit wakes; frontend requests also pay for socket and operation admission. | A slow operation can delay other state work; the single operation boundary favors consistency over parallel store throughput (§6). |
| A5 | **Prompt text must be byte-exact** because agents are prompt-sensitive and the system prompt is a cache key. | If approximate were acceptable, the Liquid risk (§4.3) would mostly evaporate. It is not acceptable. |
| A6 | **No external Rust consumer of the library crates yet.** | Public API stability is not a constraint; we are free to pick idiomatic signatures. |

### 2.1 Daemon ownership: guarantees and limits

One daemon per project owns `.orchestry/`, every project store and every agent process it launches. The CLI,
dashboard, web dashboard, MCP bridge and agent-run CLI commands are clients for state reads and writes.
`orch init` is the bootstrap exception; explicit daemon starts are the ownership entry points. The
client-side clipboard, terminal and editor are frontend effects, not a second project-store owner.
The assembly is in `crates/orch-daemon/src/lifecycle.rs`; request routing is in
`crates/orch-daemon/src/ops/` and `crates/orch-cli/src/commands/rpc.rs`.

```text
CLI / dashboard / web / MCP / agent CLI
                   | typed socket requests
                   v
        daemon sessions and coordinator
                   | project operation boundary
                   v
    services / dispatch / collectors / peer callbacks / expiry
                   | tracked stores
                   v
             entity files + indexes
```

**Guarantees within this model.** These statements assume an intact owner-lock file and a filesystem
that honors its advisory lock. The named tests exercise the mechanisms; they are not a claim of
crash transactionality or protection from a program bypassing the daemon.

1. **G1 — Competing daemon starts have one owner.** `OwnerGuard` takes a nonblocking exclusive
   advisory lock on the stable `.orchestry/.daemon-owner.lock` before `PidLock` acquires
   `orchestry.lock`. The owner-lock file is kept, and its descriptor is close-on-exec. A live foreign
   PID is refused regardless of the PID file's age (`crates/orch-daemon/src/guard.rs`).
   `crates/orch-daemon/tests/daemon_lifecycle.rs` covers simultaneous contenders, an old live owner,
   and the guard not being inherited by agent children.
2. **G2 — Daemon state operations share one serialization boundary.** The coordinator uses the
   engine's `OperationBoundary`; nested service/store calls reuse its task-local context. The
   read/validate/modify/save phase holds the permit across file I/O. External preparation and
   observation release it and revalidate before committing. Accepted requests run in daemon-owned
   tasks, so dropping a socket observer does not abort an entered write
   (`crates/orch-daemon/src/coordinator.rs`, `ops/mod.rs`,
   `crates/orch-engine/src/container/operation.rs`). `crates/orch-daemon/tests/ops_coordinator.rs`
   checks commit order and invalidation after partial failure;
   `crates/orch-cli/tests/stress_single_writer.rs` checks simultaneous client mutations, field
   updates, context renewal and entity/index agreement. This removes independent frontend
   read-modify-write races; it does not turn multiple files into a transaction.
3. **G3 — Pause and cancel reach the executing engine.** Goal pause and final launch checks share
   the project operation boundary, and launch re-reads eligibility. `task.cancel` reaches the daemon's
   orchestrator. For a recorded local running entry, it signals the process group (falling back
   to the recorded PID if group signalling fails) and replies successfully only after that PID
   is no longer alive. Descendants are not tracked one by one, and after a restart the target
   is a recorded PID rather than verified process identity (N7)
   (`crates/orch-engine/src/goal_service.rs`, `task_service.rs`,
   `orchestrator/daemon.rs`, `crates/orch-daemon/src/ops/core.rs`).
   `crates/orch-daemon/tests/daemon_engine.rs` covers no post-pause launch and live-process
   cancellation through CLI, MCP and TUI sessions. Pausing automatic dispatch is different:
   `dispatch.set off` leaves running agents alive (`crates/orch-daemon/src/ops/control.rs`,
   `crates/orch-daemon/tests/daemon_dispatch.rs`).
4. **G4 — Context reads do not perform expiry.** Reads filter expired entries; explicit daemon
   maintenance removes them under the same operation boundary, including with dispatch off
   (`crates/orch-infra/src/storage/context.rs`, `crates/orch-engine/src/container.rs`,
   `crates/orch-daemon/src/ops/control.rs`). `reads_do_not_expire_and_renewal_survives` in
   `crates/orch-daemon/tests/daemon_engine.rs` checks read-only behavior and renewal against expiry.
5. **G5 — Client failure does not start a replacement owner.** `orch-client` connects and
   handshakes; frontends report an unavailable daemon instead of opening stores or starting one.
   `orch serve` without `--once` and `orch run --watch` are explicit foreground daemon starts,
   not client recovery (`crates/orch-cli/src/commands/daemon.rs`).
   `crates/orch-cli/tests/daemon_nodaemon_matrix.rs` checks client failure forms;
   `daemon_lifecycle_nospawn.rs` checks that absent/stale/skewed endpoints cause no daemon spawn
   and no endpoint repair.
6. **G6 — The local socket checks the peer's uid and session versions.** The listener obtains
   kernel credentials; the session rejects a foreign or unavailable uid before reading a byte.
   Ordinary sessions require exact protocol and binary versions; stop uses a separate version-tolerant
   control intent. Socket mode is `0600` in a private `0700` directory
   (`crates/orch-daemon/src/listener.rs`, `session.rs`, `discovery.rs`).
   `crates/orch-daemon/tests/daemon_security.rs` checks permissions and a real same-uid connection;
   `session.rs` unit tests inject foreign/missing credentials and version skew. This is a uid
   boundary, not authentication between programs running as the same user.
7. **G7 — Changes are published after the operation releases its permit.** The engine buffers
   operation events and publishes commit metadata in order; the daemon hub sends bounded
   subscription streams. A lag or uncertain store set requires refetching, not replaying a write
   (`crates/orch-engine/src/container/operation.rs`, `crates/orch-daemon/src/hub.rs`,
   `session.rs`). `one_operation_delivers_one_thousand_events_in_order_after_release` in
   `operation.rs` checks the release order; `crates/orch-daemon/tests/daemon_push.rs` covers
   subscribe/snapshot gaps, acknowledgement ordering, overflow and a stalled subscriber.

**Non-guarantees and failure boundaries.**

1. **N1 — Entity and index writes are not transactional.** For example, `FileTaskStore::save`
   writes YAML, then updates `_index.json` (`crates/orch-infra/src/storage/task.rs`). A crash or
   I/O failure between them can leave an entity absent from a valid index. `get` reads the entity;
   `list` reads the index. `IndexManager::read_index` rebuilds a missing or corrupt index, not a
   syntactically valid stale one (`storage/index.rs`). Startup recovery does not make this pair
   atomic, and a failed multi-entity operation can leave partial work committed.
2. **N2 — Same-uid direct writers are outside the boundary.** Advisory locks do not prevent a
   program with filesystem access from editing `.orchestry/`, replacing a lock file or writing an
   entity without updating its index. An old binary or hand edit can bypass the coordinator.
   The retained index locks serialize cooperating index publishers only
   (`crates/orch-infra/src/storage/index.rs`); they do not protect an entire entity operation.
3. **N3 — Ownership loss is detected periodically, and is not a general write fence.** The
   heartbeat rechecks the PID file every 10 seconds (`PID_REFRESH` in
   `crates/orch-daemon/src/guard.rs`, `heartbeat` in `lifecycle.rs`). Detection can lag by a
   recheck interval; scheduling or waiting for the control operation can delay the recorded
   transition further. Work can run in that window. While the owner-lock file is intact,
   the retained owner guard excludes a second cooperating daemon. Removing or replacing
   `.orchestry/.daemon-owner.lock` leaves that guard attached to the old file. A second daemon
   can start if the PID file also no longer excludes it; replacing only the guard does not
   bypass the refusal of a live foreign PID (`guard.rs`). Restoring `.orchestry/` from a backup
   without the live PID file can replace both locks and leave two daemons running on the same
   project root until the first is stopped. Discovery points clients to the current
   `daemon.json`. If the replacement directory has a different device/inode identity,
   connections to the old daemon, including `orch daemon stop`, fail with `wrong_project`;
   that daemon must be stopped by signal (`discovery.rs`, `session.rs`).
   A non-daemon writer is possible as well; the tests do not establish safety against either
   concurrent writer. Once loss is recorded, automatic dispatch stops and `dispatch.set`,
   `dispatch.tick`, `dispatch.run_task`, `dispatch.run_all` and `dispatch.until_terminal` refuse.
   Other requests remain available, including mutations. Agents that were already running
   keep running and their outcomes are still committed. The one-second maintenance loop
   (dead-run reconciliation and context expiry, `run_maintenance` in `ops/control.rs`) and
   the hosted peer runtime also continue writing; loss does not bound these writes to the
   detection window. Existing observations are cancelled (`crates/orch-daemon/src/ops/control.rs`,
   `ops/mod.rs`, `peer/mod.rs`). `crates/orch-daemon/tests/daemon_lifecycle.rs` tests the loss
   transition and retained reads, not concurrent external writes. A missing, foreign or
   unparsable PID file counts as lost and is not recreated; the next start refuses a live
   foreign PID and an unparsable file (both exit 4) until the owner stops that process or
   removes the file.
4. **N4 — The engine's per-operation event buffer is not capped.** It is a `Vec` in
   `OperationContext` (`crates/orch-engine/src/container/operation.rs`). Wire-frame, admission
   and subscriber limits do not bound this buffer or the total project size.
5. **N5 — There is no persisted entity revision.** `commit_seq` is an in-memory ordinal of one
   daemon lifetime, not an entity version (`crates/orch-engine/src/container/operation.rs`).
   Task, agent and goal records have no revision field (`crates/orch-domain/src/task.rs`,
   `agent.rs`, `goal.rs`). Authored-definition edits can compare a supplied content digest
   (`crates/orch-daemon/src/ops/authored.rs`); that is not general compare-and-swap for every
   store write.
6. **N6 — Notifications and disconnected requests are not durable delivery.** Subscription
   overflow requires a new subscription and reads; the stream is not a persisted event log.
   A disconnected client can lack the outcome of a request the daemon completed. The client
   closes a failed lane and does not replay mutations (`crates/orch-client/src/lib.rs`,
   `crates/orch-daemon/src/hub.rs`). Consult current state before repeating an uncertain write.
7. **N7 — Agent process identity is a recorded PID.** The daemon saves a local child's PID
   after the spawn returns (`crates/orch-engine/src/orchestrator/daemon.rs`, `run_service.rs`).
   Cancel and stall handling send SIGTERM to its process group, falling back to the PID if
   group signalling fails. `kill_with_grace` polls only that PID and sends SIGKILL after the
   grace period if it has not observed the PID exit (`crates/orch-infra/src/process/manager.rs`).
   A descendant that left the group, or that survives SIGTERM after the leader exits, can
   survive a successful cancel. Agents can outlive a daemon that crashes or is killed.
   For ordinary local tasks, the next start keeps a running entry whose PID is alive,
   cancels one whose PID is dead, and attempts to stop a running run with a live PID but
   no running entry (`crates/orch-engine/src/orchestrator/recovery.rs`,
   `orchestrator/daemon/startup.rs`). Liveness is `kill(pid, 0)`: it proves that some process
   has the PID, not that it is the agent; a process of another user counts as alive.
   After a reboot or PID reuse, a recorded PID can keep a task in progress and its agent
   reserved, make `task.cancel` signal an unrelated same-user process group, or fail startup
   with `Daemon recovery could not stop an orphaned local child`. A child started before
   its PID was saved cannot be identified from those records and is not signalled by recovery.
   Executions run for a peer have a separate quarantine path that avoids signalling an
   unverified saved PID; that is not a general identity check for ordinary local tasks.

**Definition locking remains inside the daemon.** Authored task, agent and config mutations use
`.orchestry/.definition.lock` while reading, validating and applying their definitions
(`crates/orch-daemon/src/ops/authored.rs`, `crates/orch-engine/src/prompt_mode.rs`).
`fs_utils::mutation_lock` waits at most 5 seconds for the advisory lock; it is additional to the
project operation boundary, not the ownership mechanism. `crates/orch-cli/tests/update_patch.rs`
covers lock timeout without changes and owner-only lock creation. The entity and index are still
separate writes (N1).

### Daemon process admission

Serving routes share one complete-spawn exclusion domain on macOS, from before
pipe construction until spawn actually returns, errors or unwinds. Async workspace
capture, version probes (including OpenCode forwarded-effort compatibility),
diagnostics and final launches reserve admission before
calling their synchronous process port. Final launch then takes the project
boundary and state mutex, revalidates task/goal/config/generation/shutdown, and
hands the reservation to the synchronous builder without another acquisition.
The reservation's thread-local handoff spans no await. Hostname fallback is admitted
during container construction before serving. Peer execution uses the same engine.
Linux takes no macOS exclusion permit; diagnostic offload and ownership tracking
are shared code and still require native Linux verification.

Diagnostics submit blocking spawn jobs only after yielding admission. Their
registry retains at most 32 job slots through output/late cleanup, including after
an observer ends. Existing request and dispatch caps bound queued observers;
manager exit observers retain the same ownership registry for their already
admitted children. Sealing and registration share a mutex. Normal shutdown and
Drop drainage kill registered groups first, then drain accepted requests, entered
jobs/late children and collectors before releasing project ownership. A private-log
observer runs independently of polling workers and the project boundary, with
bounded records, fixed labels, and 1 s/5 s warning thresholds. Parsed explicit
daemon starts enable only the exact spawn warning target by default, through
stderr or the existing capped detached log. Explicit logging filters and the
independent SDK payload exclusion remain authoritative.

This does not make a kernel spawn preemptible. A diagnostic held inside spawn
leaves independent control available but causes incomplete stop with ownership
retained until drainage. An actual final agent spawn can still retain the project
boundary as before. The exclusion covers descriptors created inside these spawn
calls; sockets accepted/created elsewhere on macOS retain their separate
close-on-exec window. No immunity to crash transactionality or external writers
is implied. See [process start diagnosis](RUNBOOK.md#a-process-is-waiting-to-start).

Test-only assembly may explicitly opt a wholly non-forking fake process manager
into one synthetic admission domain per harness, shared by launch, the
`GitWorkspaceManager` git and rsync commands (workspace preparation, cleanup,
changed-files listing) and OpenCode effort-wire probes. Merge remains
process-wide. Default harnesses and real-process tests retain production
admission. Covered crate-internal real builders reject a synthetic token before
invoking their spawn closure; external direct-fork managers must never opt in.
In an opted-in harness that rejection is a panic: it stops that harness's
dispatch loop and can leave a task `in_progress` in the harness's temporary
project. It is a test-configuration error, and no real child is started.
Doctor/version probes, merge, real discovery and hostname remain process-global.
Linux creates no synthetic semaphore. This capability is library assembly data,
never selected by environment, config, CLI or RPC.

---

## 3. Crate layout

```
r-orch/
├── Cargo.toml                 # workspace root, shared [workspace.dependencies]
├── rust-toolchain.toml        # pin 1.99.1, edition 2024
├── crates/
│   ├── orch-domain/           # pure types + pure functions. NO I/O, NO async.
│   ├── orch-core/             # the port traits (storage, adapter, process, workspace, clock, ids)
│   ├── orch-infra/            # implementations of orch-core traits
│   ├── orch-engine/           # services + orchestrator + event bus + container
│   ├── orch-peer/             # remote-peer protocol: links, mirrors, reconnect (core, domain, engine, infra)
│   ├── orch-proto/            # local daemon protocol: wire types, versions, bounded NDJSON framing (domain only)
│   ├── orch-daemon/           # the project daemon: ownership, socket, coordinator, hosted engine
│   ├── orch-client/           # daemon client: discovery, connect, handshake, typed calls (domain, proto)
│   ├── orch-cli/              # clap command tree, human + JSON rendering, serve mode. bins live here.
│   └── orch-tui/              # ratatui dashboard
├── xtask/                     # dev tooling: crate-graph, fixture-gen, linux, gate.sh, mouse-e2e
├── fixtures/                  # golden prompts, adapter stdout recordings, shop catalogue, fake agents
└── skills/library/            # shipped skill markdown
```

### 3.1 Dependency direction

```
            orch-domain                     (no workspace dependencies)
                 ▲
                 │
             orch-core                      (traits only; depends on orch-domain)
                 ▲
        ┌────────┴────────┐
    orch-infra ◄───── orch-engine           (engine → infra: 10 source files + 4 test files, see below)
        ▲                 ▲
        └────────┬────────┘
                 │
             orch-peer ──────────► orch-proto        (remote-peer protocol; composes engine + infra;
                 ▲                   ▲    ▲            uses orch-proto only for the shared framing)
                 │                   │    │
            orch-daemon ─────────────┘    │          (owns the project; composes engine, infra, peer, proto)
                 ▲                        │
                 │  daemon, init, import  │
                 │                   orch-client     (domain + proto only; no store, no process API)
                 │                        ▲
             orch-cli ────────────────────┘          (also → orch-proto; owner access only at daemon/init/import)
                 │
                 ▼  implements TuiBackend
             orch-tui                       (depends on orch-domain ONLY)
```

Arrows mean "depends on". The diagram leaves out the direct `orch-domain` and `orch-core` edges that most
crates also have; the exact edge set is the table in `xtask crate-graph` (below).

The daemon opens the project's stores after initialization, and every stateful frontend uses typed
operations over `orch-client` (`crates/orch-cli/src/commands/rpc.rs`). `orch mcp` bridges stdio to
the socket. `DaemonBackend` subscribes to every store and the event bus before its first read,
then refreshes views made stale by push; there is no dashboard directory observer or periodic state
poll (`crates/orch-cli/src/tui/backend.rs`). `orch web` checks for a daemon before listening and
before serving a page or websocket; an unavailable daemon produces HTTP 503, with project details
only for an authenticated request (`crates/orch-cli/src/web/mod.rs`).

No client starts a daemon when connection fails. CLI state commands and web startup exit 7; the
dashboard offers `r retry · q quit`, with quit on that screen exiting 7. MCP reports connection
failure using JSON-RPC code `-32001` and `data.exit_code` 7 for initialize, pre-initialize requests
and resource reads (`crates/orch-cli/src/mcp/server.rs`). `orch serve` without `--once` and
`orch run --watch` explicitly start a foreground daemon with dispatch on; `orch serve --once`,
`orch run --once` and `orch run <id>` request work from a running daemon
(`crates/orch-cli/src/commands/daemon.rs`, `commands/run.rs`). `init` bootstraps the project and
`update` prints upgrade information without a daemon. `doctor` attempts a daemon connection and,
if unavailable, prints a discovery-only note before returning the connection error; this is not an
offline store-reading engine (`commands/run.rs`, `doctor.rs`).

`orch import` is the other command that runs with no daemon, and it is not a daemon client: it is
container-less (`CONTAINER_LESS_COMMANDS` in `tree.rs`), sends no protocol operation and starts no daemon.
`commands/import.rs` builds a typed `ImportRequest` from its flags and the environment (`ORCH_DATA_HOME`,
else `$HOME/.orchestry/daemons`; `ORCH_DATA_DIR`; `ORCH_SOCKET`), calls `orch_daemon::import_offline(request,
cancel)`, sets the cancel flag on SIGINT or SIGTERM and keeps awaiting the result, and prints the
`ImportOutcome`. An explicit `ORCH_DATA_DIR` names the destination; completion still publishes the project
record under the data home. The facade in `crates/orch-daemon/src/import.rs` composes the whole-source preflight and the
native writer of `orch-infra`; its request and outcome carry no storage handle, callback or SQL, and the CLI
gains no edge to `orch-infra`. The offline caller checks a stopped 1.0 source and imports native config,
indexed entities, teams, Runs, staged Tasks, state, events and attachments. Successful completion verifies
the final transaction and destination before publishing `.orch-project` and exiting 0; interrupted or
uncertain writes retain a prefix (exit 1), and pre-write refusals exit 2. `--yes` confirms the implicit trust
of imported preapproval. Its guard refuses an existing destination that lacks its lock rather than repairing
it. The spec's "Offline importer first caller" has the contract and the plan's T21 row what remains.
The implementation of completion does not establish full T21 acceptance or authorize daemon cutover.

The CLI's normal workspace dependencies are client, core, daemon, domain, proto and TUI. Engine and infra
are dev dependencies only, and peer is absent. The gate checks declared dependency kinds, aliases,
target conditions and optional edges, so an inactive dependency cannot bypass that boundary. The
source scan restricts daemon-facade references in its retained production tokens to the explicit
daemon/init wrappers; the four dedicated CLI fixture modules must retain their own test guards. For
the item and element forms it recognizes, the cfg scan exempts the attributed item or element,
including block-ended arms, statements and macros; the raw let-keyword macro boundary is listed as
not caught below. For macro calls recognized as invocations, the cfg scan retains argument tokens
without interpreting cfg-looking sequences as test guards; the raw declaration-keyword macro case is
listed as not caught below.
The following inventory retains the delivery-stage labels from the
[plan](plans/2026-11-09-daemon-owned-state.md#tasks); the runtime wiring is described above:

| Edge or rule | Lands in | What it means |
|---|---|---|
| `orch-proto → orch-domain` (only workspace edge) | PR 1 | Local request/response DTOs, `LOCAL_PROTOCOL`, the hello/welcome/reject envelope, the `daemon.json` record type and the bounded NDJSON reader/writer. No filesystem store, service or process execution. |
| `orch-daemon → orch-engine, orch-infra, orch-peer, orch-proto, orch-core, orch-domain` | PR 1 | The one owner of a project's stores and agent processes. The stores and their file formats stay behind this crate; it exposes `start`, `initialize` and a test harness, never a store implementation or an arbitrary execute closure. |
| `orch-peer → orch-proto` | PR 1 | The generic bounded NDJSON framing moves out of `orch-peer` so both protocols share one reader. The peer `Frame` schema, `PROTOCOL` constant and 0.5.x tolerance are unchanged. |
| `orch-client → orch-domain, orch-proto` | PR 1 (control plane), PR 2 (every operation) | Discovery, connect, kernel peer-uid check, handshake and the uniform NoDaemon error. PR 1 carries only what `orch daemon status`, `stop` and `dispatch` need; PR 2 adds every operation and converts the CLI, dashboard backend, `orch web` and `orch mcp` to it. The crate has no process API: it never spawns, forks or execs. |
| `orch-cli → orch-daemon` only from `commands/daemon.rs`, `commands/init.rs` and `commands/import.rs` | PR 1 (the edge), PR 4 (the allowlist), T21 first caller (`commands/import.rs`) | The bidirectional `CLI_DAEMON_SITES` table checks retained CLI production tokens against reviewed files and bootstrap symbols; an unlisted retained daemon reference or a listed file with no retained daemon reference fails. A `use` that itself names the daemon crate in those retained tokens fails if it is public or renamed, except for the listed InitOutcome re-export. `commands/import.rs` may name only `import_offline`, `ImportRequest` and `ImportOutcome` (the offline importer facade, described above); any other daemon symbol there, or those three anywhere else, fails. Normal/build engine, infra and peer edges are forbidden; engine and infra remain dev-only for fixtures. Core stays normal for state-free helpers and port types. The source half tokenizes ASCII identifiers and the string/raw-string/character/byte literal forms it recognizes, skips line and nested block comments, then scans cfg attributes and macro invocation arguments. Literal suffixes are not modeled; the literal-boundary and raw-keyword cfg/macro omissions are listed as not caught below. SOURCE_SPELLING rejects non-ASCII characters emitted as non-literal tokens from all daemon and boundary source files, including test-only tokens and attribute/macro arguments; source misclassified as literal content is not checked. Raw identifiers and plain identifiers name the same tracked token. The bootstrap contracts pin function-signature tokens (including `import_offline`), option/result field tokens (including the fields of `ImportRequest` and `ImportOutcome`), the private `mod import;` with its one `pub use import::{ImportOutcome, ImportRequest, import_offline};` in `lib.rs` (a `pub mod import`, a `pub(crate) mod import`, a second or renamed `pub use` that names the module, and any public declaration in `import.rs` other than the two payload structs and `import_offline` fail), and DaemonError and DispatchMode variant/payload tokens; the impl scan rejects public PreparedStart fields visible in its tokens. For each of the nine BOOTSTRAP_TYPES (the seven reviewed bootstrap types plus `ImportRequest` and `ImportOutcome`, pinned to `import.rs`), the scan requires exactly one struct/enum declaration in its raw non-literal tokens, at brace depth zero of its pinned file and present in production tokens; type/as/union/trait/mod bindings of these names in the raw non-literal tokens fail. Pinned payload-token lists in bootstrap.rs, import.rs, lifecycle.rs, discovery.rs and error.rs reject declarations, renames and imports visible as non-literal tokens, except their exact reviewed imports and test-only super globs; the literal-boundary residual can conceal bindings from these checks. For explicit inherent/trait impls visible as non-literal tokens across daemon source, the scan follows identity type aliases and import renames across files/scopes, with optional generic parameters and pre-equals where clauses; it does not inspect the outside definitions reached by the foreign re-export residual below. For impl headers containing a tracked bootstrap name or alias in those tokens, only exact BOOTSTRAP_IMPLS headers and member signatures pass. In those emitted tokens, unresolved bootstrap-bearing aliases/headers, variable macro receivers and unreviewed type-parameter impls fail; the single exact reviewed test-only blanket impl must remain memberless. Local macro definitions and calls carrying bootstrap names visible as non-literal tokens fail, except bare matches/assert/assert_eq/vec calls whose argument tokens remain scanned; explicit rebinding of these macro names visible in those tokens fails. Boundary crates reject unreviewed build scripts. For code-loading forms retained by the token and cfg scans, boundary and daemon source roots accept only plain literal paths to enumerated files inside that root (include calls and path values in attributes, including cfg_attr); imports/renames of include in those tokens fail. Data includes remain allowed. Normal/build feature closures cannot select test APIs. These source checks flag architectural changes for review; they do not hold against an author deliberately defeating the scan. **Not caught:** external fixed impl macros; procedural, attribute, derive and token-synthesizing expansion; semantic binding, including glob rebinding of bare value-macro names; and macro-generated include/path attributes (macro fragments are not expanded). A cfg-looking attribute in the arguments of a macro invocation whose raw name is the declaration keyword can hide an explicitly written CLI daemon reference. A test-only raw let-keyword macro invocation can make the text scan omit the following production statement. A daemon re-export can bind a bootstrap name to a same-named type declared outside the daemon source root, leaving additional methods outside the checked bootstrap surface. Adjacent suffixed literals in macro input can make the tokenizer treat subsequent source as literal content, concealing non-ASCII identifiers, explicit CLI daemon references, bootstrap impl headers and aliased receivers, pinned payload-name bindings, and source-loading attributes. External/provider source still needs review; existing derives, glob imports and proto meta/callback macros rule out blanket bans. The checks compare the recognized token forms above with explicit site, contract and loading tables; they do not resolve other source forms or establish that unreviewed source is absent. |

Every writer, remote peer callbacks included, is owned by the daemon's coordination, not by a UI handle.
[ADR 0012](decisions/0012-daemon-owned-state.md) records the decision.

Two things in this diagram were wrong in earlier revisions, and both are now enforced rather than described.

**1. `orch-engine` does depend on `orch-infra`.** An earlier revision said "engine depends on core, NOT on
infra". The edge is real. `ENGINE_INFRA_SITES` allows **15** files under `crates/orch-engine/src/` to name
`orch_infra`: **10** source files and **5** test files — **4** under `orchestrator/tests/` and **1**,
`orchestrator/claim_v2/tests.rs`, under `orchestrator/claim_v2/`. The check matches any mention of
`orch_infra` in a file, doc comments and in-file `#[cfg(test)]` modules included.

| Site | What it names | Why it is acceptable |
|---|---|---|
| `container.rs` | every concrete infra type it assembles — the `File*Store` stores, `Paths`, `build_registry_with_clock`, `REGISTRATION_ORDER`, `LiquidTemplateEngine`, `GitWorkspaceManager`, `SystemProcessManager`, `FileSkillLoader`, `NanoIdGenerator`, `SystemClock` — plus `RemoteAgentDirectory`, `default_peer_name` and `fs_utils::clear_ensured_dirs` | Assembly has to name implementations somewhere. The composition root. |
| `orchestrator.rs` | `CachedTaskStore`, `CachedAgentStore`, `CachedGoalStore` | The orchestrator constructs the tick-scoped cache wrappers itself. |
| `orchestrator/dispatch.rs` | `build_prompt_context`, `build_eco_prompt_context`, `render_prompt`, `BuildPromptOptions`, `RenderedPrompt`; `RemoteAgentDirectory` and `Paths`; `adapters::effort_diagnostics` | Dispatch renders the prompt with the template engine's builders, lists local plus remote agents to pick an assignee, and checks the adapter's effort settings. |
| `orchestrator/tick.rs` | `FileRemoteStore`, `Paths` | Reconcile reads the remote registry so it can fail a remote run whose peer was removed, without a retry. |
| `orchestrator/recovery.rs` | `FileRemoteStore`, `Paths` | Startup cleanup reads the same registry, to keep remote runs whose peer is still registered. |
| `orchestrator/remote.rs` | `RemoteAgentDirectory`, `Paths` | Rehydrating remote runs at startup reads the persisted remote-agent snapshot. |
| `task_service.rs` | `Paths`, `fs_utils` — for attachment paths; `RemoteAgentDirectory` | Attachment paths need the project layout. The optional remote directory lets assignment accept a remote agent. |
| `message_service.rs` | `RemoteAgentDirectory` (its test module also names `Paths` and `FileRemoteStore`) | Remote recipient validation goes through the opt-in remote directory; the local `AgentStore` stays a trait. |
| `prompt_mode.rs` | `FileConfigStore`, `Paths`, `fs_utils` | The project prompt-mode toggle edits one key of the raw config under `.definition.lock`, with `FileConfigStore::read_raw`/`write_raw`, which the `orch-core` `ConfigStore` trait does not expose. |
| `lock.rs` | `storage::lock`, re-exporting `LOCK_STALE` and `LockResult` | The lock *mechanism* is infra; `ProjectLock` is a thin wrapper over it. |
| `orchestrator/tests/harness.rs` | `RemoteAgentDirectory`, `Paths` | Test assembly wires the remote directory to `TaskService`. |
| `orchestrator/tests/remote.rs` | `FileRemoteStore`, `Paths`, `FileConfigStore`, `storage::lock::acquire_lock` | Remote lifecycle tests use the real registry and status files and stale-lock guards. |
| `orchestrator/tests/skills.rs` | `DEFAULT_SYSTEM_TEMPLATE`, `DEFAULT_USER_TEMPLATE` | A test asserting the dispatch templates are the real ones. |
| `orchestrator/tests/token_eco.rs` | `DEFAULT_USER_TEMPLATE` | A test asserting that a normal-mode agent with only a custom system template still renders the real default user template. |
| `orchestrator/claim_v2/tests.rs` | `storage::v2::FileStorage` | The `#[cfg(test)]` test module of the reservation commit. It assembles the file reference storage to check commit, rollback and approval refusal there; keeping it beside the code preserves access to the private rollback seam. This exception covers only this test module. |

**What actually holds is narrower: every service's injected stores, clock and ID generator are `orch-core`
trait objects (`Arc<dyn …>`), and the only concrete infra types a service constructor or builder accepts are
optional.** `TaskService::new` takes `Option<Paths>`, and `TaskService::with_remote_directory` and
`MessageService::with_remote_directory` take a concrete `RemoteAgentDirectory`; without them the services
start with `None`. The service files that do not appear in the table (`agent_service.rs`, `goal_service.rs`,
`run_service.rs` and the rest) do not name `orch_infra` at all. Elsewhere, the orchestrator and
`prompt_mode.rs` construct concrete infra types (`FileRemoteStore`, `RemoteAgentDirectory`, `FileConfigStore`)
from the project root at the moment they need them, rather than having them injected.

What that buys: services remain unit-testable against `test_support` fakes, with the optional infra values left
unset. What it does not: `orch-infra` cannot be swapped wholesale through the container alone, because the
remote registry, the remote-agent directory, the raw config edit and the project layout are reached directly
at the sites above.

If the edge ever needs severing, each site needs its own move. `storage::cached` lifts into `orch-core` (it is
already generic over the traits). The remote registry and remote-agent directory need an `orch-core` trait
injected through the container. The raw config edit needs `ConfigStore` to expose it. The prompt builders and
`effort_diagnostics` need a home outside `orch-infra`. None of this is planned: it would add churn for no
behavioural gain.

**2. `orch-tui` depends on `orch-domain` alone — not on the engine.** An earlier revision of this diagram had
the TUI depending on `orch-engine`. WP-6 **inverted** it: everything the dashboard needs crosses a single
trait, `orch_tui::backend::TuiBackend` (`crates/orch-tui/BACKEND.md`), so the TUI names only
the domain types that pass through it. `orch-cli` implements that trait with `DaemonBackend` over
the daemon socket (`crates/orch-cli/src/tui/backend.rs`), and the TUI's own tests use an in-crate `FakeBackend`. **The real
layering is tighter than this document originally specified** — a genuine improvement, recorded rather than
quietly absorbed.

**The authoritative enumeration lives in the check, not in this prose.** `ENGINE_INFRA_SITES` in
`xtask/src/crate_graph.rs` lists each permitted site with its justification, and it is bidirectional: **a new
engine file naming `orch_infra` fails the build until it is justified, and a stale entry fails too.** The
stale-entry half is what caught the TUI inversion above — it turned "someone quietly improved the layering"
into a failure somebody had to look at, rather than a diff nobody read. The table above keeps the *rationale*;
the check keeps the *list*. If they disagree, the check is right.

**Enforced invariant: `orch-engine` has zero dependency on `orch-cli`, `orch-tui`, `orch-client` or
`orch-daemon`.** The core engine has no knowledge of the CLI, TUI or daemon layers; the daemon composes the engine,
not the other way round.

`xtask` is the one tooling crate with normal edges into the product crates: `orch-core`, `orch-domain` and
`orch-infra`, so that `cargo xtask fixture-gen` can script the real 1.0 file backend. It takes no test-support feature.

`xtask crate-graph` asserts the **whole edge set** against a table, not just that one forbidden edge —
including build- and dev-dependencies, since a test-only edge still compiles the crate. A single
forbidden-edge check would pass a workspace in which `orch-infra` had started depending on `orch-engine`,
inverting the layering while satisfying the letter of the rule.

**Why `orch-core` exists as a separate crate from `orch-domain`.** The orchestrator depends on the storage and
adapter interfaces, which are implemented in infrastructure. That is a dependency cycle unless the traits live
in their own crate. `orch-core` holds **only** trait definitions and the types that appear in their
signatures. It is what lets `orch-engine` be unit-testable with in-memory fakes and lets `orch-infra` be
swapped wholesale.

**Why `orch-infra` is one crate, not five.** Splitting storage / adapters / process / workspace / templates
into separate crates would add five `Cargo.toml` files and compile-graph edges to buy an isolation we already
get from the `orch-core` traits. One crate with clear modules (`storage`, `adapters`, `process`, `workspace`,
`template`, `skills`, `clipboard`, `models`) is the right granularity at this size. If adapter development
becomes a bottleneck we can extract `orch-adapters` later — the trait boundary makes that a mechanical move.

### 3.2 Binaries

All three names are the same program:

```toml
# crates/orch-cli/Cargo.toml
[[bin]] name = "orch"      path = "src/bin/main.rs"
[[bin]] name = "orchestry" path = "src/bin/main.rs"
[[bin]] name = "ao"        path = "src/bin/main.rs"
```

(A single `main.rs` shared by three `[[bin]]` targets compiles three times. If that becomes annoying, make
`orchestry` and `ao` thin shims that `pub use orch_cli::main`.) The clap program name is `orchestry`.

### 3.3 Module map per crate

| Crate | Modules |
|---|---|
| `orch-domain` | `task`, `agent`, `run`, `goal`, `team`, `message`, `state`, `config`, `global_config`, `events`, `error`, `transitions`, `scope`, `model_tiers`, `shop` (agent-shop + org-shop + default-agents) |
| `orch-core` | `storage` (v1 traits), `store::{entity, page, events, leases, retries, intents, request_keys, attention, blob, fake}` (additive v2 entity, paging, event, lease, retry, intent, request-key, attention and blob-store port, and the memory reference `fake`, built only with the `test-support` feature; `store::Lane` is the port's lane, not the SQLite writer's, §6.6), `adapter` (`Adapter`, `AgentEvent`, `ExecuteParams`, `Registry`), `usage` (`RunUsage`, `RunUsageObserver`), `process` (`ProcessManager`), `workspace` (`WorkspaceManager`), `template` (`TemplateEngine`), `skills` (`SkillLoader`), `clock` (`Clock`), `ids` (`IdGenerator`) |
| `orch-infra` | `storage::{paths, fs_utils, index, task, agent, run, state, config, global_config, context, message, goal, team, cached, lock, v2}` (`v2` is the file reference `FileStorage` of the v2 port, for the conformance suite only; its submodules are `events`, `leases`, `retries`, `intents`, `request_keys`, `attention`, `order` and `text`), `adapters::{claude, codex, cursor, opencode, pi, grok, antigravity, shell, util, buffer, registry}`, `process`, `workspace::{manager, merge}`, `template`, `skills`, `clipboard`, `models`, `data_dir::{confined, paths, backup}` (`DataDir`, the exclusive data-directory lock, and `ConfinedDir`, the descriptor-confined file access), `blob::{DiskBlobStore, BlobReferences}` (the blob-store adapter, with `BlobHash` and `placement`; `BlobReferences` links task attachments only), `sqlite::{connection, migrations, writer, read_pool, events, leases, intents, attention, request_keys, retry_message, storage, ...}` (the SQLite connection, migrations, writer, read pool and the adapters of the v2 port; `sqlite::Lane` is the writer's lane, §6.6; the daemon does not use it before T24) |
| `orch-engine` | `events` (bus), `task_service`, `agent_service`, `run_service`, `goal_service`, `team_service`, `message_service`, `agent_factory`, `review_runner`, `doctor_service`, `orchestrator`, `maintenance::roster` (inactive lease-expiry roster capture), `container` |
| `orch-cli` | `commands::{agent, config, context, daemon, goal, import, init, msg, org, org_template, remote, rpc, run, status, task, team}`, `doctor`, `logs`, `tui` (`DaemonBackend`), `update`, `web`, `routing`, `tree`, `output` (human rendering and the `--json`/`--yaml` `StructuredFormat`), `context`, `document_input` (bounded JSON/YAML input and `apply_mutation` for `update`/`patch`), `editor`, `shop_picker`, `update_check`, `serve::logger`, `mcp::{server, registry, mode, identity, projections, resources, system, tools::{task, goal, msg, context, agent, team, logs, config, remote}}` (the `orch mcp` stdio server, §3.3.1) |
| `orch-tui` | **`backend`** (the `TuiBackend` trait + an in-crate `FakeBackend` — the crate's only seam to the engine, §3.1), `app`, `state`, `views::{goals, tasks, agents, logs}`, `widgets::*`, `command_bar`, `wizard`, `theme`, `keys` |

The additive `orch_core::store` entity port is the first part of SQLite-storage
plan T8. `Storage::read(Caller)` returns an immutable committed snapshot;
`Storage::write(Caller, Lane, WriteWork)` runs a synchronous, fallible unit of
work on one writer. A callback error discards its entity, revision and position
changes. Owned callbacks can cross a dedicated writer-task boundary.
`StorageExt::transaction` returns a typed callback result only after the backend
confirms the commit, without serializing it through the port.
A caller selects one project at entry; row keys cannot select another project.
Operation authorization remains the dispatcher's responsibility.

`Record` wraps the existing task, goal, agent, team, run, message or context
payload, or a project setting (`ConfigEntry`, a key and its value text) or a
template (`TemplateEntry`, a name and its body), with a positive revision and an
explicit position. Updates preserve
position; `move_to_end` changes position and revision. `Filter` selects an entity
family and its filters; `PageRequest` bounds each list and selects a supported
sort. `store::fake::FakeStorage`, behind `test-support`, serializes in-memory
writers and retains immutable read views. Its cursor registry holds query
bindings and sort keys, not snapshots, and lives only as long as that fake.
`ReadSnapshot` also extends `RetryTextRead`, `AttentionRead`, `EventRead`, `IntentRead`, `LeaseRead` and `RetryRead`; `UnitOfWork`
extends `AttentionWrite`, `EventWrite`, `IntentWrite`, `LeaseWrite`, `RequestKeyWrite` and `RetryWrite`
([TRAITS-FROZEN](TRAITS-FROZEN.md) records each signature). Event batches keep the first
payload for each sequence and report stored/skipped counts; range/tail reads are
in sequence order, gaps are retained when bounded pruning removes event rows.
A gap is keyed by project, run and `after_seq`: replaying the same `dropped`
count is a no-op; a conflicting count returns `InvalidEvents` without a write.
Claim, renew, release and event append share the enclosing transaction. The fake
uses one per-project lease state and one daemon lineage for every lease-bound
write, checking task/run/lineage/epoch before event append even for an empty or
fully duplicate batch. SQLite, the file reference and the fake check each task,
run and agent ID against a 128-byte limit before a claim writes anything, including
when allocating a claimed Run. See [ADR 0034](decisions/0034-bounded-lease-roster.md).
A claim refuses an occupied task, agent or run and consumes no epoch. Release
keeps the task's epoch counter. Lease times are caller-supplied
UTC milliseconds from `Clock::now_ms()`. Claims and renewals use checked
`now_ms + LEASE_MS`, where `LEASE_MS = 120_000`. The
port reads no clock and never expires a lease merely because time advanced:
after sleep the daemon renews its supervised runs before expiry (spec AP12).
Physical suspend, recovery and engine expiry ordering are later integration checks.
The lease and combined conformance scenarios accept backend factories with a
fixture restore hook; the memory and file references are registered for the event,
lease and combined families.
`orch_infra::storage::v2::FileStorage` is the file reference for the
conformance suite (test-only by design: nothing outside tests constructs it).
Its project document also holds events, gaps, leases and epoch counters, replaced
by one rename with the rows; the daemon lineage is one file at its root, and
`restore_to_lineage` (fixture authority) ends every lease and keeps every counter.
The daemon and all v1 storage traits still use the existing file implementation;
this additive module changes no runtime storage path. Operational families beyond
the entity, event, lease, retry, intent, request-key, attention and blob ports are
later slices.

Three contracts for its consumers are decided in
[ADR 0020](decisions/0020-storage-consumer-contracts.md) and implemented on the memory and file references.
`Filter::PendingMessages { recipient, now }` selects a recipient's unexpired pending messages before the page is cut,
with 1.0's string comparison of the expiry (equality is pending). `Sort::Attempt`, offered only for one task's runs,
orders by `Run.attempt` descending, then by id; it is the explicit form of the default order of a run list whose filter
names a task (PR #225), and a run list with no task still defaults to `started_at` descending. A retry keeps its whole `error` text: inline up to 65,536 UTF-8 bytes,
one blob object up to the blob store's 64 MiB object limit, and above that a whole-value hash with an ordered mapping
to chunk objects. The file reference holds the mapping in the retry row (`{"sha256": ...}`, or with a `chunks` list);
the memory fake keeps whole strings by default and takes a blob store only for the tests that prove publication and
damaged references. A retry read resolves only the rows it returns, so a damaged row outside a due read's deadline or a
page's limit does not fail it; the file reference refuses a stored mapping with an unknown field on load; and the async
retry reads of both references do their blob I/O on the blocking boundary. `main` at `07b5f967`, before this change, refused a retry `error` over 65,536 bytes and had
neither variant. These are reference-port contracts; the SQLite mapping, the callers and the import and restore
paths remain with T10, T12, T21 and T23.

The SQLite mapping of a retry's chunk list is decided apart (ADR 0020 decision 11, issue 546) and is built by PR #578
(migration 007). Before it, the SQLite adapter wrote the whole ordered list into the `retry_queue.error` document and
refused a document over 4 MiB with `Unrepresentable`, which size alone should never do. Migration 007 now moves the list
into rows of a table of its own, `retry_blob_refs` (one row per chunk occurrence, repeats included), behind a header of
at most 121 bytes in the same column, and converts every valid embedded list. The migration leaves a document that the
frozen v1 reader refuses and aborts on a native failure, such as a value of at most 4 MiB that is not valid UTF-8. The
adapter provides what a consumer needs to trust the names: `check_named_complete`, which validates every retry row of a
project without opening an object, and `named_objects_page`, a paged enumeration of the names. The bounded read reports
damaged stored retry metadata as the public `Corrupt` result and keeps native SQLite and object I/O errors on their own
path. The consumers that must use the check and the page in one snapshot, a blob sweep, a backup and an export, are not built, and each
must hold off for a project when one row is damaged. The memory fake and the file reference are not touched. The daemon
runs on the 1.0 file backend until the SQLite switch (T24), which waits for a verified commit of `main` that contains
the migration.

The file reference checks its persisted request-key rows when it loads a document: the epoch is at most `i64::MAX`
(the ceiling `RequestScope::of` applies), the expiry is exactly one hour after creation, a row refuses an unknown field
and the collection that holds the rows ignores one. Because the check needs the one-hour TTL, a change of `KEY_TTL_MS`
must migrate or reconcile the rows already stored. The order in which rows with an equal expiry are deleted is not
visible through the port and is proved on SQLite by T10 (issue 127).

The inactive `orch_core::store::attention` operational port shares these buffered
transactions and snapshots in both references. Fixed typed facts control item text;
open rows are unique by kind/subject, acknowledgement preserves caller identity,
and explicit resolution and retention preserve revisions and monotonic ids. Pages
are bounded and ordered by id. Empty-project daemon disk attention is separate
from nonempty-project dispatch attention; health consumers explicitly read two
scopes, with two snapshots. The dispatcher owns authorization; no evaluator,
maintenance timer, SQLite mapping or CLI caller is activated by this port.

The additive `orch_core::store::blob::BlobStore` port is synchronous and names
bytes by a parsed content hash. Its inactive `orch_infra::blob::DiskBlobStore`
implementation uses `data_dir::confined::ConfinedDir` for every file operation.
`BlobReferences` publishes the bytes before registering `blobs` and
linking a task attachment (`store_attachment`) inside a savepoint of the
transaction the caller passes; it does not commit the outer transaction. That
savepoint comes from `Transaction::savepoint`, which needs `&mut Transaction`,
and the writer lends its callbacks `&Transaction`, so only tests call
`store_attachment` today and no writer callback can. `load_attachment` validates
the hash, registered size and storage location. Its independent run-prompt
writer and reader no longer exist (two `compile_fail` doctests in
`blob/references.rs` pin that): the run prompt belongs to the native
Agent/Team/Run path in `sqlite/agent_team_run`, which keeps the prompt's chunk
references, whole-content hash and revision together with the run row. An event
payload over the inline limit takes its own path in `sqlite/events`, which
publishes the bytes and registers the `blobs` row in the writer's transaction. A
rollback may leave unreferenced bytes. Async consumers must keep this blocking
I/O off their executor. Neither the adapter nor these reference helpers change
the active file-backed runtime.

### 3.3.1 `orch mcp` (`orch-cli::mcp`)

The stdio MCP bridge ([ADR 0012](decisions/0012-daemon-owned-state.md), [manual](manual/17-mcp-server.md))
lives in `orch-cli`. Tools and resource reads open authenticated `orch-client` sessions; the daemon owns the
stores, ordering and execution. The bridge builds no Engine and never starts a daemon.

| Module | Owns |
|---|---|
| `mcp` (`mcp.rs`) | Entry: identity, mode and project root resolved before protocol output; discovery only at launch; its own Tokio runtime with a 250 ms shutdown bound after the service finishes (not a total-stop deadline) |
| `mcp::server` | `rmcp::ServerHandler`; immediate admission bounds: 16 project calls, 2 diagnostic calls with a 120 s whole-call deadline; no bridge FIFO. Healthy EOF drains responses. Failed or stalled stdout write/flush/shutdown stops new admission and returns `cannot write to stdout` (exit 1). One frame's writes and flush share a 5 s output budget; partial writes do not reset it. |
| `mcp::server::subscriptions` | One observation session, at most one scheduled recovery including mutex waiters, and owned reader/writer/recovery tasks. Stop or stdin EOF cancels recovery; shutdown joins tasks and drop aborts them. At most 256 distinct canonical URIs, at most 527 bytes per URI and 256 bytes per identifier/alias component, checked before retention; updates coalesce per URI. |
| `mcp::registry` | `Registry::add` over rmcp's `ToolRouter`: one name, schema (`schemars`), annotations and class per tool; strict decode (unknown fields refused) and `ToolArgs::validate` before RPC; mode filtering at registration and again at call |
| `mcp::mode`, `mcp::identity` | Pure policy: `Default`/`ReadOnly`/`AllowDestructive` and the `Read`/`Mutate`/`Destructive` classes; `--agent` over `ORCH_AGENT_ID` |
| `mcp::projections`, `mcp::resources` | Print-free read projections shared by tools and the `orch://` resources; strict URI grammar |
| `mcp::system`, `mcp::tools::*` | `status`/`doctor`, and one leaf module per tool group, each exporting only `register` |

Rules that keep it correct:
- **No client stores.** The bridge builds no orchestrator, scheduler or listener; `task_cancel` reaches the
  daemon's live process registry. Reads do not expire context; daemon maintenance does.
- **Shared authority.** Typed operations and daemon-side validation preserve the tool modes and identity rules.
- **stdout is the protocol.** Diagnostics go through the existing stderr `tracing` subscriber; no command wrapper
  runs after the transport starts; `file: "-"` is refused so nothing reads stdin but the transport.
- **Observation recovery is explicit.** A later tool call, resource read or subscribe can request recovery of a
  lost observation session. There is no autonomous retry or mutation replay, and no daemon start or repair.

### 3.3.2 Push ordering and deferred refresh

The daemon registers a subscription before the initial reads and buffers its events while inactive. Its sole
session writer activates it only after the correlated acknowledgement has been written and flushed successfully;
reply-queue priority alone cannot establish that order. Inactive events still consume the existing count/byte
budgets. Unsubscribe drops buffered events; an event already selected by the writer precedes its acknowledgement.
Session cleanup stops observations and preserves healthy terminal replies, but ordered state cleanup can delay
the later drain timers: those timers are not a total-stop guarantee.

The dashboard, including each web PTY dashboard, refreshes from invalidations rather than periodic state reads.
An asynchronous prompt-mode write defers that view's refresh. When its answer arrives, success or refusal,
the dashboard rearms the existing debounce if the view is still dirty, so a newer external mode is read without
another event or key press. A clean view causes no extra read. See the spec's
[push contract](specs/2026-11-09-daemon-owned-state.md#push-gaps-and-snapshot-ordering).

### 3.4 Organization templates

A template is data plus four small layers, each in the crate that already owns that kind of work:

| Layer | Owns |
|---|---|
| `orch-domain::org_templates` | The authoring types (`OrgDefinition`, `AgentDefinition`, `Bundle`), identifier rules, the limits (1 MiB per document, 16 MiB, 128 agents, 64 rules), rule-reference parsing and role rendering (`Bundle::render_role`), and the embedded a-team files (`builtin`). Pure: no I/O. |
| `orch-infra::storage::org_templates` | Reading a directory as a bounded no-follow snapshot (`RawSnapshot`), whole-bundle validation, resolution (`resolve`), the lock and atomic publication (`LockedTemplate`), `init`. The only layer that touches template files. |
| `orch-engine::org_templates` | `resolve_inputs`: the one path from a `Bundle` to agent inputs, used by `deploy`, `show --resolved` and the shop; `preflight`; `deploy_bundle`, which drives the ordinary agent, team and goal services and reports survivors. |
| `orch-cli` | `commands::org_template` (the `org template …` commands), `commands::org` (`deploy`), `template_shop`, and `document_input`, shared with the live-definition `update`/`patch` commands. |

Data flows one way: directory or embedded files → `RawSnapshot` → `Bundle` (validated) → `resolve_inputs` →
`CreateAgentInput` → the existing services. Because preview, deploy and shop share `resolve_inputs`, they cannot
disagree about a role. A deployed agent is an ordinary record with the rules already embedded in its role; it keeps no
reference to the template.

Mutations take `.template.lock`, snapshot the files, build a candidate snapshot with one file replaced, added or
removed, validate **all** of it, and only then write that one file (temporary file and rename). Nothing about this is
transactional across files or against other writers, and `deploy` is deliberately not transactional either; see
[org-templates.md](org-templates.md#concurrency-and-limits) and [ADR 0006](decisions/0006-org-templates.md). New
parsing guards (explicit YAML tags, nesting depth) sit on top of the existing `parse_yaml_bytes` guard and
`saphyr-parser`; `json-patch` ([ADR 0005](decisions/0005-file-mutations.md)) provides RFC 7396.

---

## 4. Dependencies

All versions verified present on crates.io via `cargo search` on 2026-10-13 against cargo 1.94.1 / rustc 1.94.1.
Pin minors in `[workspace.dependencies]`; let patches float.

### 4.1 Core

| Crate | Version | Why |
|---|---|---|
| `tokio` | `1.53` | The async runtime. Needed for: concurrent child-process stdout/stderr draining (the shell adapter deadlocks without it), `select!` for cancellation, and timers. Features: `rt-multi-thread`, `macros`, `fs`, `io-util`, `process`, `signal`, `sync`, `time`. |
| `futures` | `0.3` | `Stream`/`StreamExt` for the adapter event streams. |
| `async-trait` | `0.1` | Async methods in the `orch-core` traits. Native AFIT cannot produce `dyn`-compatible traits, and the container stores `Arc<dyn ...>` — so `async-trait` is required, not stylistic. |
| `serde` | `1.0` | derive. |
| `serde_json` | `1.0` | JSON + JSONL. **Enable the `preserve_order` feature** so `Value` round-trips key order; and prefer typed structs over `json!` for anything persisted (see §5.2). |
| `json-patch` | `4.2` (`default-features = false`) | RFC 7396 JSON Merge Patch for `orch {agent,task,config} patch -f`. Only `json_patch::merge` is used, in `orch-cli`'s `document_input`. Adoption checks in [ADR 0005](decisions/0005-file-mutations.md). |
| `thiserror` | `2.0` | The error enum in `orch-domain`. |
| `anyhow` | `1.0` | Only in `orch-cli`/`xtask` top-level glue, never in library error signatures. |
| `clap` | `4.6` | derive. Subcommands, aliases, `required`, defaults, global args. |
| `nanoid` | `0.5` | `nanoid::alphabet::SAFE` is the URL-safe 64-character set the ID format uses, so no custom alphabet is needed. |

### 4.2 YAML — the one genuinely awkward choice

`serde_yaml` is **archived and deprecated**; its last release is literally versioned `0.9.34+deprecated`.
Three maintained options:

| Candidate | Version | Assessment |
|---|---|---|
| **`serde_yaml_ng`** | `0.10.0` | A direct, actively maintained continuation of `serde_yaml` with the same API. **Chosen.** |
| **`saphyr-parser`** | `0.2` | **Also adopted**, for a different job: the event-streaming parser behind the expanded-node pre-pass. Not a `serde_yaml_ng` replacement — see below. |
| `serde_norway` | `0.9.42` | Also a maintained `serde_yaml` fork, same API. Verified to read and emit identically to `serde_yaml_ng` on our data. A drop-in fallback if `_ng` stalls. |
| `saphyr` / `yaml-rust2` | `0.2.1` / `0.13.0` | Full YAML 1.2 engines, but **no serde integration** — we would hand-write (de)serialization for 7 entity types. Rejected as a default; see §5.3 for where a raw emitter would be needed anyway. |

**Decision: `serde_yaml_ng = "0.10"`.** Re-confirmed at the gate against measured alternatives rather than
left as a first-pass choice:



| Candidate | DoS behaviour on the C0 bombs | Why not |
|---|---|---|
| **`serde_yaml_ng` 0.10** — chosen | 5 s / 65 s *unguarded*; **refused in 18 ms** with the expanded-node pre-pass in front of it | — |
| `serde-saphyr` | **excellent — ~80 ms refusal** unaided | **No dynamic `Value` model and no `apply_merge`.** Adopting it would mean hand-writing merge-key resolution, the timestamp quoting guard (§5.3) and surrogate repair — three wire-contract behaviours — on top of a parser that cannot express them. Rejected on **API fit**, not performance |
| `serde_norway` 0.9 | 5 s / 65 s — same libyaml design | No advantage; retained only as a drop-in if `_ng` stalls |

Both chosen and fallback were tested against real YAML files (including the folded-scalar `>-` 3 KB
`agt_creator` role) and read it correctly.

**`saphyr-parser` 0.2 is a direct dependency** — and note which half of the saphyr family we took.
`serde-saphyr` was rejected above for having no `Value` model, but `saphyr-parser`, the **event-streaming
parser underneath it**, is exactly the right tool for the expanded-node pre-pass: it streams events without
resolving aliases, which is what makes an exact expansion count O(input) instead of O(expansion). So the
family is split by job — `serde_yaml_ng` for serde deserialisation, `saphyr-parser` for the guard in front of
it.

**`unsafe-libyaml` (RUSTSEC-2024-0449, unmaintained) is accepted**, because the expanded-node pre-pass closes the
amplification class **before the parser is reached** — refusing the shape that defeated every prior guard in
**18 ms**, while the worst legitimate 1 MiB document still parses in 161 ms. The guard is needed regardless
of crate: `serde_norway` measures identically on the same inputs, so this is not a crate-specific weakness.
**Revisit if `serde-saphyr` gains a `Value` API**, at which point the API-fit objection disappears and it
becomes the better choice on both axes.

**`--yaml` output does not go through `serde_yaml_ng`.** `orch-cli`'s `output::StructuredFormat` renders the
`serde_json::Value` the JSON path would print with a small emitter of its own, so YAML and JSON carry the same
data in the same key order. The emitter writes every key and string double-quoted (JSON string escaping, plus
`\uXXXX` for characters YAML readers treat as line breaks or BOMs) so YAML 1.1 and 1.2 readers agree on types, and
it never emits a tag. This is the §4.8 exemption "no maintained crate fits": the code comment records it and
[ADR 0007](decisions/0007-hand-written-yaml-output-emitter.md) the reasoning. Parsing, including the guards above, is unchanged.

### 4.3 Templates — the highest-risk dependency

| Crate | Version | Notes |
|---|---|---|
| `liquid` | `0.26.11` | The only maintained Liquid implementation for Rust. `kstring` floats (the 2.0.2 MSRV pin went with the 1.99 toolchain); its 2.0.3+ crate-wide deprecation is allowed in `template/lenient.rs`, whose trait impls must name `KStringCow`. |

`liquid` 0.26.11 was measured on the exact constructs the default templates use. Summary:

- **Whitespace handling is exact**, including the `\n\n\n` runs the real prompts produce. This was the biggest
  unknown and it came out in our favour.
- Truthiness, `.size`, `!=`, `>`, `default:`, inline `if`, and `for`-over-objects all behave as the templates
  expect.
- Two real quirks, both mitigable in the *context builder* rather than the engine:
  1. Missing keys error instead of rendering empty → **always emit every documented variable, using explicit
     `nil` for absent optionals.** Verified identical once done.
  2. Object iteration order is unspecified → **pass `shared_context` as an ordered array of `[k, v]` pairs**,
     which renders identically through `entry[0]`/`entry[1]` and fixes ordering. Verified.
- One accepted divergence: unknown filters fail at parse time instead of passing through. Only reachable via
  user-supplied templates in `config.prompt.*`.

**The gate is golden fixtures, not reasoning.** The renderer must reproduce the golden prompts in
`fixtures/prompts/` byte for byte across the full branch matrix (§8.3). If it cannot, the contingency is
a ~400-line purpose-built renderer for the 7 constructs actually used — a bounded, well-specified fallback,
not open-ended work.

### 4.4 TUI

| Crate | Version | Notes |
|---|---|---|
| `ratatui` | `0.30` | Includes `TestBackend`, which is what makes the TUI tests deterministic. |
| `crossterm` | `0.29` | Backend + key events. Note `ratatui` 0.30 re-exports a crossterm; use the re-export to avoid a version clash. |

### 4.5 Support

| Crate | Version | Why |
|---|---|---|
| `jiff` | `0.2` | Timestamps. Chosen over `chrono` because we need exactly one thing — RFC 3339 with **millisecond precision and a `Z` suffix** — and `jiff` makes that unambiguous without timezone-database surprises. `chrono 0.4.45` is a fine fallback if `jiff` friction appears. |
| `nix` | `0.31` | `kill(2)` with negative PIDs (process groups), `setsid`. The one place we need real POSIX semantics; `std::process` cannot express group kill. |
| `tempfile` | `3.27` | Atomic writes (temp + rename) and test temp dirs. |
| `dirs` | `7.0` | `~/.orchestry/`. |
| `which` | `8.0` | Adapter binary probing (`cursor-agent` → `agent` fallback). |
| `globset` | `0.4` | Available if scope matching ever becomes real glob matching. **Not used for `scopesOverlap`**, which is deliberately raw string-prefix logic and must stay that way. |
| `tracing` + `tracing-subscriber` | `0.1` / `0.3` | Internal diagnostics. **Must not** write to stdout — stdout is the CLI contract. Writes to stderr and is off by default; `RUST_LOG` (a filter) or `ORCHESTRY_DEBUG` (`debug`) turns it on. The MCP SDK's (`rmcp`) `debug` and `trace` events are never recorded, whatever `RUST_LOG` says, because they carry raw tool arguments and results; its `info` and above stay. |
| `indexmap` | `2.14` | Insertion-ordered maps where key order is part of the format. |
| `toml` | `1.1` | Only for our own tooling/config, not for `.orchestry/`. |

### 4.5.1 `orch web` (`orch-cli` only)

| Crate | Version | Why |
|---|---|---|
| `axum` | `0.8` (`http1`, `tokio`, `ws`) | Router, middleware and websocket upgrade for `orch web`. Features are minimal: no `json`, `form`, `query` or HTTP/2. Rejected: a hand-rolled server over `hyper` + `tokio-tungstenite` (more code for the same routing, middleware and upgrade hooks); `actix-web` (a second runtime model next to tokio). |
| `portable-pty` | `0.9` | Opens the pseudo-terminal `orch tui` runs in. Rejected: `nix::pty::openpty` plus hand-rolled spawn, `setsid` and `TIOCSCTTY` (this crate forbids `unsafe`, and portable-pty already does it and handles resize); `pty-process` (async API, but smaller and less used). Its I/O is blocking, so it runs on plain threads bridged by channels. |
| `base64` | `0.22` | Decodes the HTTP Basic header. Already in the tree via axum. |
| `sha2` + `subtle` | `0.10` / `2.6` | Credentials are compared as SHA-256 digests with `subtle`'s constant-time equality: fixed-length inputs, so neither content nor length leaks. `sha2` was already in the tree; `subtle` is new and tiny. Rejected: a hand-written compare (easy to get subtly wrong, and optimisers can undo it). |
| `nanoid` | `0.5` | The 128-bit access token. Already how the workspace makes ids; its default RNG is an OS-seeded `StdRng`. Rejected: adding `rand` or `getrandom` directly for one call. |
| `nix` (`signal`) | `0.31` | SIGHUP, then SIGKILL after a grace period, to the pty child. `portable-pty`'s own `kill()` escalates in about 200 ms, too fast for `orch tui` to stop its agents. |
| `tokio-tungstenite` | `0.29` (dev) | Websocket client for the bridge tests. Pinned to the `tungstenite` axum already uses, so there is one copy in the graph. |

Windows is out of scope: the cargo-deny graph is Linux-only (`deny.toml`) and `portable-pty` pulls in
Windows-only crates the gate never resolves.

### 4.5.2 `orch mcp` (`orch-cli` only)

| Crate | Version | Why |
|---|---|---|
| `rmcp` | `3.9` (default features off; `server`, `macros`, `transport-io`) | The official MCP Rust SDK: JSON-RPC framing (lines bounded at 16 MiB), lifecycle and version negotiation, tool and resource routing, stdio transport. Apache-2.0, MSRV 1.88. Rejected: hand-rolled JSON-RPC and MCP lifecycle (no §4.8 exemption applies). [ADR 0011](decisions/0011-mcp-server.md). |
| `schemars` | `1.2` | JSON Schemas for tool arguments, derived from the typed argument structs. Declared directly so `#[derive(JsonSchema)]` paths resolve. |
| `tokio` (`io-std`) | `1` | Feature added to `orch-cli`'s existing Tokio for the stdin/stdout transport. `tokio-util` (already a dependency) supplies the `CancellationToken` that stops the service on SIGINT/SIGTERM. |

Known duplicate: rmcp needs `sha2` 0.11 while `orch web`'s stack holds 0.10, so both are in the graph (see the
comment in the workspace `Cargo.toml`).

### 4.6 Dev-dependencies

| Crate | Version | Why |
|---|---|---|
| `insta` | `1.49` | Snapshot tests for adapter argv, rendered prompts, human CLI output. |
| `assert_cmd` | `2.2` | Running our own binary in integration tests. |
| `predicates` | `3.1` | Assertions on command output. |
| `tempfile` | `3.27` | Isolated project dirs per test. |
| `proptest` | *(add when needed)* | For the scope-overlap equivalence property and the ID-format property. |

### 4.7 Deliberately not used

- **`git2`** (`0.21`) — binds libgit2. The workspace manager uses *exact git command lines*
  (`git worktree add … -b …`, `git worktree prune`, `git merge --no-ff … -m …`, `git merge --abort`), and
  depends on their exact behaviour and exit codes, including `worktree prune` semantics libgit2 models
  differently. **Shelling out to `git` is the correct choice here** and it also removes a C dependency from
  the build. Decision recorded because it looks backwards at first glance.
- **`notify`** — dashboard state changes arrive through daemon subscriptions
  (`crates/orch-cli/src/tui/backend.rs`); that path needs no directory watcher.
- **`sysinfo`** — overkill. PID liveness is `kill(pid, 0)` via `nix`.
- **`libc` 1.0** — still alpha (`1.0.0-alpha.5`). `nix` 0.31 pulls a stable `libc` 0.2; let it.

---

### 4.8 Library-first policy (user directive, 2026-10-13)

**Where a well-supported third-party crate covers a complex feature, use it instead of hand-rolling.**
Hand-roll only when (a) no maintained crate fits, or (b) a documented format or behaviour requirement rules the crate
out — and say which in a code comment. Candidates for areas that would otherwise be hand-written (verify
version compatibility with `ratatui` 0.30 / the pinned toolchain before adopting; record the choice in
`[workspace.dependencies]`):

| Area | Crate(s) | Note |
|---|---|---|
| Process groups / session spawn + group kill (tokio) | `process-wrap` 10 (tokio feature) | Prefer over hand-rolled `setsid` + `kill(-pid)`; keep `nix` for `kill(pid, 0)` liveness if `process-wrap` lacks it |
| TUI multi-line/single-line text editing (wizards, command bar, undo) | `tui-textarea` / `tui-input` (or a maintained ratatui-0.30-compatible fork) | Wrap the widget, don't rewrite an editor |
| Grapheme segmentation / display width  | `unicode-segmentation`, `unicode-width` | Cursor movement and column layout |
| Clipboard text/image (TUI paste) | `arboard` (with image support) | Degrade to "empty" on any failure |
| Diffs in test failures | `pretty_assertions` | |
| Version comparison (update check) | `semver` | |
| Templates | `liquid` (already chosen) | The ~400-line fallback renderer is a last resort only, after escalation |

Things that **stay hand-written because the format or behaviour is pinned**: the PID lock-file format,
`scopesOverlap`'s raw string-prefix logic, the line reader's 16 KB cap/empty-line semantics, the retry backoff
formula, the `--since` duration regex, the table renderer's exact padding, and the atomic-write temp naming.

---

## 5. Key traits and types

Signatures below are the contract that WP-0 freezes. Illustrative but intended to be close to final.

### 5.1 Storage

```rust
// orch-core/src/storage.rs
#[async_trait]
pub trait TaskStore: Send + Sync {
    async fn list(&self, filter: &TaskFilter) -> Result<Vec<Task>>;
    async fn get(&self, id: &str) -> Result<Option<Task>>;
    async fn save(&self, task: &Task) -> Result<()>;
    async fn delete(&self, id: &str) -> Result<()>;
}

#[derive(Default, Clone)]
pub struct TaskFilter { pub status: Option<TaskStatus>, pub goal_id: Option<String> }

#[async_trait]
pub trait AgentStore: Send + Sync {
    async fn list(&self) -> Result<Vec<Agent>>;
    async fn get(&self, id: &str) -> Result<Option<Agent>>;
    async fn get_by_name(&self, name: &str) -> Result<Option<Agent>>;
    async fn save(&self, agent: &Agent) -> Result<()>;
    async fn delete(&self, id: &str) -> Result<()>;
}

#[async_trait]
pub trait RunStore: Send + Sync {
    async fn save(&self, run: &Run) -> Result<()>;
    async fn get(&self, id: &str) -> Result<Option<Run>>;
    async fn list_all(&self) -> Result<Vec<Run>>;
    async fn list_for_task(&self, task_id: &str) -> Result<Vec<Run>>;
    async fn list_for_agent(&self, agent_id: &str) -> Result<Vec<Run>>;
    async fn append_event(&self, run_id: &str, event: &RunEvent) -> Result<()>;
    async fn read_events(&self, run_id: &str) -> Result<Vec<RunEvent>>;
    async fn read_events_tail(&self, run_id: &str, count: usize) -> Result<Vec<RunEvent>>;
    /// Reads the JSONL file to EOF and ends — **not** a tail-follow. Waits up to 30 s
    /// for the file to appear. Cancellable. Has no production caller (tests only);
    /// `logs --follow` subscribes to the EventBus instead.
    fn stream_events(&self, run_id: &str, token: CancellationToken)
        -> BoxStream<'static, Result<RunEvent>>;
    /// Release the cached O_APPEND handle for this run.
    fn close_run_events(&self, run_id: &str);
}

// Plus: StateStore, ConfigStore, ContextStore, MessageStore, GoalStore, TeamStore
// — same style: `&self`, async, `Result` return.
```

Notes:
- `&self`, not `&mut self`: stores are shared as `Arc<dyn TaskStore>` and own their interior mutability
  (the index mutex).
- `TaskFilter` as a struct rather than two `Option` parameters, so adding a filter dimension is not a
  signature break.
- `close_run_events` is **not** async and should stay sync — it is a cache eviction.

### 5.2 Serialization helpers (the on-disk format)

```rust
// orch-infra/src/storage/fs_utils.rs

/// Durable atomic write. Temp name: `.{basename}.{8 hex}.tmp` in the same directory.
/// Order: write temp -> **fsync the temp file** -> rename over the target ->
/// **fsync the parent directory**. Both fsyncs are required: without the first,
/// a power loss can make the rename durable while the data is not; without the
/// second, the rename itself may not survive. rename() alone is only safe
/// against *process* crashes, not machine crashes (sre C5).
pub async fn atomic_write(path: &Path, content: &str) -> Result<()>;

/// `serde_json::to_string_pretty` + '\n'. 2-space indent, trailing newline.
pub async fn write_json<T: Serialize>(path: &Path, value: &T) -> Result<()>;

/// YAML emission that YAML 1.1 readers parse back to the same types. See `quote_ambiguous_scalars`.
pub async fn write_yaml<T: Serialize>(path: &Path, value: &T) -> Result<()>;

/// Compact JSON + '\n' appended through a cached O_APPEND handle, with the
/// PIPE_BUF truncation rule: a record over the limit is truncated so one write stays atomic.
pub async fn append_jsonl<T: Serialize>(path: &Path, record: &T) -> Result<()>;
```

Two rules every entity struct must follow, or the on-disk format drifts silently:

1. **Every optional field** carries `#[serde(skip_serializing_if = "Option::is_none")]`: absent is *omitted*,
   not null. The sole exception is `Message::to_agent_id`, which must emit `null`.
2. **Never use `serde_json::json!` for a persisted record.** `serde_json::Map` defaults to `BTreeMap`, so
   `json!` **alphabetizes** keys — a JSONL event came out `{"data":…,"timestamp":…,"type":…}` in testing
   instead of `{"timestamp":…,"type":…,"data":…}`. Derived structs emit declaration order. Use typed structs,
   and enable `preserve_order` as belt-and-braces.

### 5.3 The YAML timestamp guard

This is the one place where correctness required measurement. The YAML 1.1 schema includes a `timestamp`
type, so an **unquoted** `created_at: 2026-10-13T16:37:58.959Z` is read by a YAML 1.1 reader as a date, not a
string — and any consumer that then treats it as text fails. Both `serde_yaml_ng` and `serde_norway` emit such scalars unquoted.

```rust
/// Post-emit pass over serialized YAML: force single-quoting on any plain scalar that
/// a YAML 1.1 reader would resolve as a timestamp or date.
/// Operates on the emitted document, keyed off the scalar grammar — not on field names,
/// so a user-supplied `description` that happens to look like a date is also protected.
fn quote_ambiguous_scalars(yaml: &str) -> String;
```

Implemented inside `write_yaml` so no caller can forget it. **Tests:** `crates/orch-domain/tests/yaml_emission.rs`
pins which scalars `serde_yaml_ng` emits unquoted (the hazard the guard exists for) and that the domain types
round-trip through `serde_yaml_ng`; the `fs_utils` unit tests pin the quoting guard against a hand-measured
YAML 1.1 date table; `crates/orch-infra/tests/store_round_trip.rs` writes every entity through the real stores
and checks the written bytes for any timestamp-shaped scalar left unquoted. No YAML 1.1 parser is involved. If the post-emit pass proves leaky in practice, the escalation is a hand-written emitter over
`serde_norway::Value` with explicit scalar styles (~150 lines) — which is also where `saphyr` would earn its
place.

### 5.4 Adapters

```rust
// orch-core/src/adapter.rs
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentEventKind { Output, FileChange, Command, ToolCall, Error, Done }

#[derive(Debug, Clone)]
pub struct AgentEvent {
    pub kind: AgentEventKind,
    pub timestamp: String,               // ISO-8601, minted at parse time
    pub data: serde_json::Value,
    pub tokens: Option<TokenUsage>,
    pub error_kind: Option<AdapterErrorKind>,
}

pub struct ExecuteParams {
    pub prompt: String,
    pub system_prompt: Option<String>,
    pub workspace: PathBuf,
    pub env: BTreeMap<String, String>,
    pub config: AgentConfig,
    pub cancel: CancellationToken,
}

/// Returned synchronously: the PID is available before any event is pulled.
pub struct ExecuteHandle {
    pub pid: u32,
    pub events: BoxStream<'static, Result<AgentEvent, AdapterError>>,
}

#[async_trait]
pub trait Adapter: Send + Sync {
    fn kind(&self) -> &'static str;
    async fn test(&self) -> AdapterTestResult;
    /// NOT async: returns { pid, events } synchronously.
    /// Lifecycle listeners must be attached before the stream is polled.
    fn execute(&self, params: ExecuteParams) -> Result<ExecuteHandle, AdapterError>;
    async fn stop(&self, pid: u32) -> Result<()>;
}
```

`execute` being sync is a deliberate contract choice, not an oversight: the lifecycle and stderr listeners
are attached *eagerly* precisely so a fast-failing child is not missed, and the orchestrator needs the
PID to write `state.running` before it starts consuming events. Spawning is itself non-blocking, so sync costs
nothing.

Stream errors are modelled as `Result` items rather than terminating the stream, because the stream
distinguishes "an `error` event occurred" (continue) from "the generator threw" (run failed). The thrown case
is the stream yielding `Err` and then ending.

[Adapter Amendment 7](TRAITS-FROZEN.md#amendment-7--model-attribution-for-opencode-terminal-items)
specifies one optional method for [inactive item observation](#inactive-opencode-terminal-model-observation).
The provided synchronous `execute_observing_items(ExecuteParams, UsageFeed)` returns the PID and
a stream of `Result<(AgentEvent, Option<String>), AdapterError>`. The default delegates once to
`execute_observing`, returns its PID, and lazily pairs each successful event with `None`.
Launch errors still return from the call, and stream errors keep their order and contents.
The installed file-backed path continues to call `execute_observing` and keeps its existing persisted records.

```rust
pub struct AdapterRegistry { adapters: Vec<Arc<dyn Adapter>> }  // Vec, not HashMap — order is contract
impl AdapterRegistry {
    pub fn get(&self, kind: &str) -> Option<&Arc<dyn Adapter>>;
    pub fn require(&self, kind: &str) -> Result<&Arc<dyn Adapter>, DomainError>;
    pub fn kinds(&self) -> Vec<&'static str>;   // registration order is part of the contract
}
```

### 5.5 Process management

```rust
#[async_trait]
pub trait ProcessManager: Send + Sync {
    fn is_alive(&self, pid: u32) -> bool;
    fn kill(&self, pid: u32, signal: Signal);
    async fn kill_with_grace(&self, pid: u32, grace: Duration);
    fn spawn(&self, command: &str, args: &[String], opts: SpawnOptions) -> Result<SpawnedChild>;
    // ADR 0029: workspace code only; the provided default refuses before any child exists
    fn spawn_workspace_tool(&self, tool: WorkspaceTool, args: &[String], opts: SpawnOptions)
        -> Result<SpawnedChild>;
}

pub enum WorkspaceTool { Git, Rsync }

pub struct SpawnOptions {
    pub cwd: PathBuf,
    pub env: BTreeMap<String, String>,   // overlaid on the inherited environment
    pub stdin: StdioMode,                // Ignore by default; Pipe for codex and pi
}

pub struct SpawnedChild {
    pub pid: u32,
    pub stdout: Option<ChildStdout>,
    pub stderr: Option<ChildStderr>,
    pub stdin: Option<ChildStdin>,
    pub exit: BoxFuture<'static, ExitOutcome>,  // resolves once, shareable
}
```

Implementation requirements:

- `pre_exec(|| { setsid(); Ok(()) })` to create a new process group — the child leads its own session
  and group. This is what makes `kill(-pid)` reap the whole tree.
- `kill` tries the **group first** (`nix::sys::signal::kill(Pid::from_raw(-(pid as i32)), sig)`), falling back
  to the direct PID, swallowing errors.
- `kill_with_grace`: return if dead; `SIGTERM`; poll `is_alive` every **200 ms** to the deadline; `SIGKILL`.
- `is_alive` = `kill(pid, None)` is `Ok`, **or** `Err(EPERM)`.
- `exit` must be subscribable before the output streams are read, and resolvable more than once by the
  consumer — use a `tokio::sync::watch` or a shared `OnceCell`, not a plain oneshot.
- `spawn_workspace_tool` ([ADR 0029](decisions/0029-workspace-tool-launch-on-process-manager.md)) is for the workspace
  code only. Its default returns `Err` before creating a child and never calls `spawn`. On Linux,
  `SystemProcessManager` and `SnapshotEnvProcessManager` override it: the manager picks `/usr/bin/git` or
  `/usr/bin/rsync`, the caller passes only separate arguments, and after every environment layer the child's
  environment becomes exactly `PATH=/usr/bin:/bin`, `LANG=C`, `LC_ALL=C`, `GIT_CONFIG_NOSYSTEM=1`,
  `GIT_CONFIG_SYSTEM=/dev/null` and `GIT_CONFIG_GLOBAL=/dev/null`. The launch uses the same gate, work lease (where
  the manager has one), process group and supervision as that manager's `spawn`. Adapters never call it.
- `ExitSignal` can be made with an owner ([ADR 0030](decisions/0030-exit-signal-owner-only-group-signal.md)):
  `ExitSignal::owned_channel()` returns a `ChildOwner` for the one task that holds and reaps the child, and
  `ExitSignal::signal_group(signal)` asks that owner, never a pid, to signal the child's process group. The owner
  serves a request only in a poll that found the child unreaped, so the group id cannot have been reused. It answers
  `Delivered` (a signal was sent to the group or, for `Kill` when the group signal failed, to the child alone; not
  proof that every member got it or exited), `Failed`, `Reaped` or `Unowned`. An exit signal without an owner sends
  nothing: an affirmed published exit gives `Reaped` and anything else `Unowned`. An answer is not a settlement: a
  tool is gone only after an affirmed exit of its leader and independent proof that its group is empty.
  `ExitSignal::state()` reads the exit evidence without waiting and is never authority to signal.
  `SystemProcessManager` and `SnapshotEnvProcessManager` create every child they spawn, ordinary children included, with
  such an owner. Claude's stdout frame-limit overflow is the first production use of `signal_group` for an
  ordinary child. It requests SIGTERM through the owner, then SIGKILL if the owner reports failure or the grace
  period expires. Waits are bounded and there is no pid-keyed fallback. Only an affirmed leader exit confirms
  the stop. The caller rechecks cancellation after the stop and suppresses the overflow error if cancelled.
  Other ordinary-child stops keep their existing paths, including pid-keyed `kill` and `kill_with_grace`.

### 5.6 Injected seams for determinism — a deliberate addition

Time and ID generation are injected, so tests can assert exact values instead of prefixes and timing-dependent
cases do not flake.

```rust
pub trait Clock: Send + Sync {
    fn now_ms(&self) -> i64;
    /// ISO-8601 UTC, exactly 3 fractional digits, 'Z'
    fn now_iso(&self) -> String;
}
pub trait IdGenerator: Send + Sync {
    fn generate(&self, prefix: &str) -> String;   // "<prefix>_<nanoid(7)>"
}
```

Real implementations in `orch-infra`; `FixedClock`/`SeqIdGenerator` in a `test-support` module. Both are
threaded through the container and reachable by every service. This is what lets tests assert on exact values,
lets retry/backoff and stall-detection tests run instantly instead of sleeping, and removes a whole class of
flake.

### 5.7 Error model

`DomainError` carries a message, an exit code and an optional hint.

```rust
// orch-domain/src/error.rs
#[derive(Debug, thiserror::Error)]
pub enum DomainError {
    #[error("Not initialized")]                                    NotInitialized,
    #[error("{0}")]                                                InvalidArguments(String),
    #[error("Orchestrator already running (PID: {0})")]            LockConflict(u32),
    #[error("Agent adapter \"{adapter}\" not available")]          AgentAdapter { adapter: String, detail: String },
    #[error("No agents configured")]                               NoAgents,
    #[error("Task not found: {0}")]                                TaskNotFound(String),
    #[error("Agent not found: {0}")]                               AgentNotFound(String),
    #[error("Task {task_id} is already running (run: {run_id}, agent: {agent})")]
                                                                   TaskAlreadyRunning { task_id: String, run_id: String, agent: String },
    #[error("Invalid transition for {task_id}: {from} → {to}")]     InvalidTransition { task_id: String, from: TaskStatus, to: TaskStatus },
    #[error("Goal not found: {0}")]                                GoalNotFound(String),
    #[error("Cannot mark goal {id} as achieved: {count} task(s) still pending — {summary}")]
                                                                   GoalHasPendingTasks { id: String, count: usize, summary: String },
    #[error("Team not found: {0}")]                                TeamNotFound(String),
    #[error("Message not found: {0}")]                             MessageNotFound(String),
    #[error("{message}")]                                          Workspace { message: String, hint: Option<String> },
    #[error("{0}")]                                                Other(String),
}

impl DomainError {
    pub fn exit_code(&self) -> i32 { /* per-variant exit code */ }
    pub fn hint(&self) -> Option<String> { /* per-variant hint, exact strings */ }
}
```

The `Display` strings **are** the user-facing messages — writing them in `#[error(...)]` makes them hard to
drift. `exit_code()` and `hint()` are the only two places the
CLI needs. `orch-cli`'s top-level handler is the single exit point: downcast to `DomainError` → print
`  ✕ <msg>` (+ hint) to stderr → exit with `exit_code()`; anything else → exit 1, and dump the chain when
`ORCHESTRY_DEBUG` is set.

Infrastructure errors (`std::io::Error`, YAML, JSON) get their own enums per module and convert **into**
`DomainError::Other` or a specific variant at the service boundary. Library crates never return `anyhow`.

---

## 6. Concurrency model

### 6.1 State mutex

The daemon coordinator and engine share the outer project operation boundary (§2.1 G2). Inside it,
the orchestrator protects execution state with a `tokio::sync::Mutex`, and each index manager has its own:

```rust
pub struct Orchestrator {
    state: Arc<Mutex<OrchestratorState>>,
    active_collectors: Arc<Mutex<HashSet<String>>>,
    finishing_collectors: Arc<Mutex<HashSet<String>>>,
    cancels: Arc<Mutex<HashMap<String, CancellationToken>>>,
    /* deps: Arc<dyn …> */
}
```

`tokio::sync::Mutex` (not `std::sync::Mutex`) because the critical sections `await` on store I/O . Two properties must be preserved:

1. **The lock is held across awaits**, including file writes. This is intentional: it is what makes
   tick/stop/completion mutually exclusive. Do not "optimize" it into fine-grained locking — the bug
   history (the `active_collectors` guard, the early removal of `state.running[task_id]`, the
   re-read-before-save patterns) is all about this serialization.
2. **`std::sync::Mutex` would be correct for the index manager**'s *in-memory* guard only if no await happens inside;
   it does (file I/O), so use `tokio::sync::Mutex` there too.

`Orchestrator` is `Clone`-able over `Arc`s so background tasks can hold it. One `Arc<Mutex<_>>` per concern
rather than one giant lock. Daemon state phases acquire the project operation boundary before
these internal locks (`crates/orch-engine/src/orchestrator/daemon.rs`).

Reconcile and a run's collector meet at two guards. While a collector is registered in `active_collectors`,
reconcile skips the PID check: the child may have exited cleanly with the success handler queued for the state
lock, and the collector reports the outcome. The stall check still runs, because an open stream with no events
is what it exists to catch. Once the stream ends, the collector adds the task to `finishing_collectors`, and
reconcile skips the stall check too until the collector deregisters (removing `finishing` before `active`).
Dispatch waits for that deregistration before starting the task again: collector state and cancel tokens are keyed
by task id, so a second run alongside a draining collector would be completed by the old run's late handler.

#### Inactive SQLite lifecycle coordinator

The Linux SQLite lifecycle coordinator serializes recovery, start admission and
completion at a coordinator mutex. Its worker set bounds concurrent runs, and
each admitted task owns its cancellation control. Supervision and lease renewal
can run between the start and completion critical sections. The coordinator
checks start receipts for replay and submits completion through the checked
finish spool. Startup recovery reports remaining leases and blocks new starts
while those leases await recovery. File-backed daemon dispatch uses the state
mutex described above.

#### Inactive SQLite native peer owner

The inactive native owner composes the peer controller facade, the held-launch
lifecycle and the finish path into one `Inactive` value on Linux. Nothing binds
a socket, starts a link or reaches file-daemon dispatch from it, and no
production caller constructs it yet. Shutdown is transport-first. The caller
shuts the peer transport down before the owner, because the transport's hub
holds the facade, the facade holds `PeerRuns`, and `PeerRuns` reaches storage.
`Inactive::shutdown` then seals spawn admission, stops inbound admission and
drains the transport cleanups the owner retained, joins every admitted peer
phase and lets `PeerRuns` give up its hold on the installed transport, shuts
the lifecycle down and waits for spawn work to go idle. Joined phases keep
their typed outcomes in the report.

`Drop` on the owner is narrower than shutdown. It calls only
`PeerRuns::abandon`, which closes admission, aborts pending phases and releases
the installed transport; it does not settle phases, run the lifecycle shutdown
or report outcomes. Its purpose is to cut the cycle through the hub, so that an
owner dropped without shutdown still lets go of its storage. Neither call
releases the data directory lock as such, because the lock lives in `DataDir`.
Storage, the scratch area and the spool each hold a strong reference to it.
The restart and peer authorities hold weak references. The caller may keep
clones of the `DataDir` it passed to the owner. The
lock is released when the final `DataDir` reference is dropped, including any
the caller retains, which can follow either path by some time. The spec and plan
rows for native consumption stay pending until first use is proven.

`NativeRuntime::stop` consumes the inactive runtime and seals spawn admission.
An owned task settles the lifecycle and outstanding remote dispatches, closes
and joins SQLite, then joins admitted status reads and drops the owner. A
successful wait confirms directory release, so the caller can acquire it
immediately. The wait can be interrupted and resumed with the same receipt.
A stuck write keeps the stop pending. A retained directory owner is reported
as an error. The runtime's narrow database status read admits only a local
owner of the served project and gives the caller a reply without exposing storage.
`NativeRuntime::read` is the one other read: it lends a single snapshot, opened
for one caller of the served project, to one piece of work and returns only what
that work owns, so neither storage nor the snapshot leaves the runtime. It
decides no authorization. The daemon's matrix does, before it asks, and the
joined `context.get` and `context.list` replies are built this way, with no
production caller and no file-store fallback. Stop interrupts such a read and
joins it like a status read.

### 6.2 Tick loop

Automatic dispatch lives in `crates/orch-daemon/src/dispatch/mod.rs`, not in a dashboard or a
second watch process. The loop waits for the earlier of the next configured poll or a coalesced
commit wake, then calls `ServiceHandler::automatic_tick`. That handler checks the dispatch
switch, active batch and stopping state before entering the engine.

```text
non-tick commit --500 ms coalesced wake--+
                                      +--> automatic_tick --> engine dispatch
configured poll ----------------------+       | mode/generation checks
                                              +--> no-op when disabled
```

`dispatch/wake.rs` keeps one dirty generation and a fixed debounce deadline. A commit during a
tick's external preparation retains a follow-up wake. After a tick the loop schedules the next
poll from the current time, rather than catching up a burst of missed ticks. The configured
interval is re-read each round, with a 100 ms floor and a 10 s fallback.

PID refresh, context expiry, local-run maintenance, collectors and peer handling remain independent
of the dispatch switch (`crates/orch-daemon/src/lifecycle.rs`, `ops/control.rs`). Turning dispatch
off stops future automatic scheduling; stopping the daemon is a separate lifecycle operation.

### 6.3 Child process I/O

Per run, one `tokio::spawn`ed collector task:

```rust
let (mut out_lines, mut err_tail) = (lines(child.stdout), stderr_tail(child.stderr));
loop {
    tokio::select! {
        line = out_lines.next_line() => match line { Some(l) => emit(parse(l)), None => break },
        _ = cancel.cancelled()       => { pm.kill_with_grace(pid, Duration::from_secs(5)).await; return; }
    }
}
```

- **stdout and stderr must be drained concurrently.** Reading them
  sequentially deadlocks on a full pipe. Two tasks, or two `select!` arms — never sequential.
- The stderr tail is a bounded **4096-byte** ring, attached before the stream is polled, used only to enrich
  an error message.
- The shared `read_lines` reader splits on `0x0A`, keeps `\r`, skips empty lines and yields a trailing
  fragment. Its legacy truncation counts UTF-16 code units. Codex calls `streaming_events` without an
  explicit byte frame limit, so the truncation does not establish a 16 KiB byte bound.

`orch_core::usage::RunUsage` holds the nullable usage fields of storage v2 (SQLite spec R86/R87): five token
counts, the model and the CLI version. It lives in `orch-core` because the orchestrator's collector, which may
not name `orch_infra` (`cargo xtask crate-graph`), observes through it. The model is seeded from the prepared
configuration and replaced by the one the CLI reports; the version stays unknown, because 1.1 probes no CLI
for accounting and a diagnostic's result never reaches a run. Omitted counters remain
unknown, explicit zero stays zero, and repeated snapshots are not summed. Invalid counts (fractional, negative
or outside SQLite's signed INTEGER range) are ignored. Blank or over-64-KiB model/version strings are ignored
without truncation. The helper performs no I/O and does not infer counts from the lossy legacy `TokenUsage`,
which fills absent counters with zero.

`collect_events_observing` calls `RunUsage::observe_event` on every event an adapter supplies, before the event
is reduced, and hands the result to the `RunUsageObserver` set with `Orchestrator::set_run_usage_observer` once
the stream ends: after a normal run, a failed run (an `Err` item or an `error` event), a cancellation or a
shutdown. Only what survives the adapter's own event conversion is observable: a lifecycle record an adapter
drops (OpenCode `tool-calls` step finishes, Pi's passive `message_end`/`turn_end` running reports, so a Pi run
that dies before `agent_end` reports nothing, and Codex lifecycle records) stays unknown. The
observation is in memory and storage-independent; the 1.0 token record, run events and run finish are
unchanged, and the durable finish (R36) will read the same value. Nothing probes a CLI version, so a run's
version is unknown; remote runs are not observed.

#### Planned for T28: local Codex lifecycle usage

[ADR 0033](decisions/0033-codex-lifecycle-usage.md) and
[frozen Adapter Amendment 6](TRAITS-FROZEN.md#amendment-6--usage-from-silent-codex-records-t28)
propose one in-memory `UsageFeed` per observed local run. Legacy dispatch and daemon launch
pass it to the adapter. The feed keeps only validated usage and model from the original
top-level record Codex suppresses. The consumer folds the pending fields before observing each
yielded event and performs exactly one final accounting drain on every exit once observation
begins. The legacy collector then publishes usage once to its installed observer. A failure reporting
3 input tokens, a silent start reporting 8 and a suppressed repeat of the failure yield observer values
of 3, 8 and 3 when the stream ends at each respective record. The event stream still carries only the first
diagnostic. The feed is outside the event tap, retry context, activity and persistence paths.

The separate OB-1 check follows the v2 launch through supervision to every exit from observation.
It checks the consumed usage prefix after the final drain even when the coordinator refuses finish.
Authorized completion transfers usage once into the existing finish record. Refusal submits zero
finishes and adds no publication. A winning stop preserves the running row and lease for restart.
OB-1 includes a paused-time check of the original stall deadline and is required for T28 acceptance.
Legacy observer proof covers the file runtime. Durable finish qualification and remote accounting
remain separate. See the [T28 plan](plans/2026-11-20-sqlite-storage.md#t28-codex-lifecycle-usage-accounting-887).

#### Inactive OpenCode terminal model observation

[ADR 0040](decisions/0040-opencode-item-model.md) defines model attribution for terminal
`step_finish` items (`Done` and reported `Error`). Only OpenCode supplies a model companion.
It pairs a valid wrapper model with the same event when the event's original `part` lacks a valid
model. The order is valid part, valid wrapper, then the prior model or unknown.

The inactive collector folds the event and applies its companion once, when it consumes that item.
The SQLite coordinator's held launch reads the same companion and drains OpenCode's feed; it leaves
Codex's feed unread until T28.
Cutoff discards the event and companion together, including during final drain. `UsageFeed` remains
reserved for suppressed records, including any that precede a discarded item. The companion affects
only model attribution. Diagnostic bytes, event counts, nullable counters, legacy totals,
classification and recovery follow the existing rules.

Activation requires separate approval. Release 1.1 does not depend on this work.
[#123](https://github.com/yuxhuang/r-orch/issues/123) remains open.

### 6.4 Cancellation

`tokio_util::sync::CancellationToken`, one per running task, stored in
`Orchestrator::cancels`. Cancelling it both stops the collector loop and triggers `kill_with_grace`.
Grace periods by call site: `cancel_task`/`force_stop_agent` 3 s, stall/abort 5 s, `stop()` 10 s.

A `Drop` guard on the orchestrator is **not** sufficient for process cleanup (async work cannot run in
`Drop`); shutdown must be explicit, which is already the shape of `stop()`.

### 6.5 Event bus

`crates/orch-engine/src/events.rs` provides synchronous handlers and a broadcast stream. Events
emitted inside a project operation are buffered until its permit is released; outside an operation,
handlers run inline. The broadcast channel has a 4096-event capacity and its receiver logs lag.
This is in-process delivery inside the daemon, not a shared bus between frontend processes.

The daemon hub publishes store invalidations and bus events over socket subscriptions. The dashboard
has a dedicated observation session and bounded local activity queue
(`crates/orch-daemon/src/hub.rs`, `crates/orch-cli/src/tui/backend.rs`). Slow consumers can lose activity
or need a resync (§2.1 G7, N4, N6). Persisted run events take a different path: the collector calls
`RunService::append_event` directly (`crates/orch-engine/src/orchestrator/collect.rs`); the run log is
not written by a dashboard broadcast subscriber.

### 6.6 SQLite writer and read pool (foundation, not wired)

[ADR 0017](decisions/0017-sqlite-storage.md) decision 6 gives SQLite one task that performs every write, one
transaction at a time, and a pool of read-only connections. `crates/orch-infra/src/sqlite/{writer,read_pool}.rs`
is that executor and pool as an independent foundation (plan T10, first slice). The internal goal adapter borrows both. It groups goal changes in a writer transaction and reads a consistent
snapshot through the pool. Each goal operation uses the project supplied by its caller. A failed savepoint
rollback invalidates the write callback. Timestamps must round-trip as millisecond UTC strings, and revisions
and positions must fit a positive signed SQLite integer. The daemon uses file storage and the mutex model of
§6.1. The executor runs on a dedicated thread.

**Trust.** Both types run owned or borrowed closures written by the storage adapter, which must already have
checked the caller and the project. Neither is an endpoint for client-supplied SQL, and neither has an
authorizer.

**One writer.** `Writer::open(&DataDir, Synchronous, capacity)` opens the only writing connection and returns a
`Writer` and a cloneable `WriterHandle`. `Writer::run` blocks the calling thread until admission is closed and the
queue is empty, so it belongs on a dedicated thread, started with `std::thread::scope`. `Writer` borrows the
`DataDir`, so the exclusive data-directory lock outlives the connection, and a connection cannot be taken out of
its handle. Open one executor per adapter, after migrations.

```text
clients ── WriterHandle::submit(lane, deadline, closure) ──> bounded queue (Mutex + Condvar)
                                                                   │ one job at a time
                                                      writer thread: BEGIN IMMEDIATE ── closure ── COMMIT
clients <── WriteReceipt::wait() ───────────────────────── result (body or commit error)
```

- **Connection.** The writer connection has WAL, the configured `synchronous` level, foreign keys, a 5 s busy
  timeout, `BEGIN IMMEDIATE` transactions, and automatic checkpointing off (`sqlite/connection.rs`).
- **Transaction.** The closure receives a borrowed `rusqlite::Transaction` and returns `sqlite::Result<T>`. An
  error from the closure rolls the transaction back and the worker takes the next job; a `COMMIT` that fails is
  judged as the "Retry and retained writes" bullet says. A panic in a closure submitted with `submit` rolls back, ends `run` and drops the `Writer`,
  which closes admission and drops every queued job. Their receipts then return `WriterClosed`, or
  `StorageUnavailable` when a fatal cause was latched.
  `submit_contained` is the entry for a callback that must not end the writer (spec Amendment 3, issue 379). It wraps
  the closure in `contain`, which catches that closure's own panic: the transaction rolls back, the receipt returns
  `CallbackPanicked` for the caller to resume, nothing is latched and the writer serves the next job. Give it only the
  caller's callback, never adapter setup, a `Clock` read or a completion check, which would then be taken for the
  caller's panic. `SqliteStorage::write` (PR 385) calls the SQLite-private `contain` inside its own `submit` job, around
  the user `WriteWork` alone; `submit_contained` is `cfg(test)` and only tests call it. Two tests in
  `sqlite/storage/containment_tests.rs` show that a panic in the `Clock` read and one in the completion check after a
  successful callback reach the caller as an error, not as a resumed callback panic.
  In the lease, intent, retry, message, Agent/Team/Run, Task (both `task_entity` and the outer
  `entity_task_move`) and native Context/Config/Template/Goal leaves, a savepoint cleanup failure
  does not return an error that a callback could catch and commit past. It unwinds with a typed `CleanupUnwind`, which `contain` reports to the failure
  state, so that `SQLITE_CORRUPT` or `SQLITE_NOTADB` latches although the outer rollback would succeed, and then raises
  again. `run` ends as for any other panic under `submit`. The operation's cause and the cleanup's are observed
  separately (spec record O): the receipts return `StorageUnavailable` when either is fatal and so latched, and
  `WriterClosed`, with nothing latched, when both are ordinary. A failed outer rollback after a callback panic keeps the payload, which the
  caller can still reach with `SqliteError::callback_panic()`. A callback is trusted not to swallow an unwind itself.
- **Atomicity of a request** (issue 127, PR #188; `Gate` in `writer.rs`). The closure holds the transaction itself, so
  the writer connection carries a commit hook and a rollback hook, and only the executor's own `COMMIT` can make a
  request durable. A closure's own transaction control cannot persist a row:
  - The commit hook is armed only around the executor's `COMMIT` and turns every other commit into a rollback. A
    closure's `COMMIT` fails with an SQL error and keeps nothing; once SQLite has ended the transaction (a full disk,
    an I/O error, `RAISE(ROLLBACK)`), a later statement that runs alone in autocommit mode is refused the same way, so
    a closure that swallows the failure and writes on makes nothing durable.
  - The rollback hook records that the transaction was rolled back since the request began: a closure's `ROLLBACK`, one
    that SQLite made, or the rollback of a vetoed commit. `ROLLBACK TO` does not run it, so a savepoint's rollback is not
    the transaction's end. If the transaction has ended when the closure returns, the request answers
    `TransactionAborted` and commits nothing, even when the closure then issued `BEGIN IMMEDIATE` and wrote more: a
    `BEGIN` inside the open transaction is an SQLite error (SQLite does not nest transactions), and one after it ended
    opens a transaction that the executor never commits. This is the answer for a closure that returned success. A
    closure that returned an error keeps that error as the answer (`execute_episode` classifies it, rolls back and
    returns it), and a latched failure state is checked first, so a latched writer answers `StorageUnavailable` and not
    `TransactionAborted`.
  - A closure may open savepoints of its own, and the leaves do. Writes under a released savepoint commit with the
    request; `ROLLBACK TO` undoes only its own writes; a statement that fails alone leaves the transaction open.
  - A closure that returns success after it reported a fatal cause or a failed savepoint rollback to the shared failure
    state (`FailureState::observe`), or after a leaf asked for the callback-wide abort, is rolled back and answers
    `TransactionAborted`, or `StorageUnavailable` once a cause has latched; it is never committed, whether or not either
    cause is fatal.
  - An explicit top-level rollback that fails and leaves the connection inside a transaction latches
    `FatalCause::RollbackLeftTransactionOpen` before the request is answered. Queued and later requests answer
    `StorageUnavailable`, and the worker ends by a panic, which drops the connection and releases the write lock.

  Tests (`cargo test -p orch-infra --lib sqlite::writer::` and `--test sqlite_writer_policy`; 62 and 23 passed on `main`
  `56ecd762e`): `a_callback_cannot_commit_or_restart_the_transaction_behind_the_executor`,
  `a_sqlite_rollback_in_the_body_leaves_no_later_write_durable`,
  `savepoints_and_their_rollbacks_inside_a_request_still_commit`,
  `a_failed_top_level_rollback_that_leaves_the_transaction_open_fails_the_writer` and
  `a_failed_savepoint_rollback_forbids_the_enclosing_commit_even_when_neither_cause_is_fatal`.
- **Queue.** `capacity` bounds the number of waiting transactions, not their bytes. A full queue, and a second
  waiting `Events` transaction, return `Overloaded` at once; the producer keeps its batch. The writer itself coalesces
  nothing: the event producer below does. A retained write that is rebuilt in an open episode takes the writer's one in-progress slot and does not
  wait in the queue.
- **Order.** `Lane` (`orch_infra::sqlite::Lane`) is `Claims`, `Entities`, `Events` or `Maintenance`. The port has a
  second enum with the same four names, `orch_core::store::Lane`, which is what a `Storage::write` or `retained_write`
  caller names. The caller's lane becomes the writer's in `RetainedWrite::attempt_unit`
  (`sqlite/storage/retained.rs`), in a `match` with no default arm, so a lane added to the port does not compile until
  it is mapped there. `SqliteStorage::write` matches the port lane a second time, on its own, to choose the admission
  deadline of the request (50 ms, 200 ms, 1 s and 5 s; "Request deadline" below). The lease adapter takes no lane from
  a caller. Its helper `writer_lane` (`sqlite/leases/adapter.rs`) is a third one-for-one `match` over the same four
  lanes, and it only defines two constants: `LEASE_LANE`, the lane of a lease change submitted on its own (claim,
  renewal, release), which is `Claims`; and `COMPOSED_RELEASE_LANE`, the lane of a lease release that is one step of a
  larger change such as a finish, which must be an `Entities` job and not a second submission (only tests use it so
  far; tests in `sqlite/leases/contract_tests.rs`, among them `port_lanes_map_one_to_one_onto_writer_lanes`). The
  daemon's `orch_daemon::coordinator::Lane` (`Ordinary`, `Control`, `Internal`) is a third, unrelated enum for its
  operation boundary (§2.1 G2). The worker takes the oldest waiting `Claims` job first (but see "Retry and retained
  writes": while a retained write's episode is open the worker runs no queued job). Otherwise it takes the job with the
  earliest deadline, which is its arrival plus the lane's wait budget (entities 200 ms, events 1 s, maintenance 5 s),
  and the earlier arrival wins a tie. The budgets are priorities, not timeouts and not measured results (ADR 0017
  decision 9).
- **Request deadline.** `submit` takes an optional `Instant`. The worker checks it before each `BEGIN` attempt, once
  `BEGIN IMMEDIATE` has obtained the write reservation, and between the pieces of a backoff wait. A request found
  expired at any check returns `Overloaded` before its closure runs. After `BEGIN` the transaction is rolled back and
  the reservation released, so a request that expired while it waited for another connection's write lock never
  commits (spec R128). The deadline is an admission check, not an interrupt. It does not shorten the busy wait
  inside `BEGIN IMMEDIATE`, which runs for up to the 5 s busy timeout whatever the deadline, and it does not stop a
  closure or a `COMMIT` that has started: both can finish after the deadline. A `BEGIN` that is still busy at the
  timeout is classified: when the deadline has passed the receipt is `Overloaded` and the closure has not run (a probe
  with a 100 ms deadline and a 300 ms busy timeout was answered after 301 ms), and otherwise the `BEGIN` is tried
  again (next bullet). A queued request is checked only when the worker reaches it.
- **Retry and retained writes** (spec R128, record P; landed in PR #412 as `53136a969`, source equal to `2a7cb83e4`; not wired to the daemon).
  The writer retries what it issues itself and never a closure. A failed `BEGIN IMMEDIATE` with a primary result of
  `SQLITE_BUSY`, `SQLITE_LOCKED`, `SQLITE_FULL` or `SQLITE_IOERR` keeps the request, waits 50 ms doubling to 2 s on
  the writer's thread, and tries again within the original deadline; the closure runs once. A `COMMIT` that fails with
  `SQLITE_BUSY` while the same transaction is still active is issued again on it. Any other `COMMIT` failure is
  observed, rolled back and judged by record L, and the outcome is `RolledBack` or `Unknown`; the connection being in
  autocommit mode afterwards proves no noncommit. A closure that returns an error that carries a retryable-class
  result, observed at the writer's source before the unit converted it, is rolled back and is not run again; a closure
  that catches a clean nonfatal refusal of a leaf and returns success commits its unrelated work, and a logical refusal
  it returns later is its own answer. The SQLite-only `RetainedWrite`
  (`sqlite/storage/retained.rs`; `SqliteStorage::retained_write`) lets a producer that kept its input submit a new
  closure after a confirmed noncommit and reconcile an unknown commit with a new snapshot of the bound caller;
  `Storage::write` is one attempt of its own. One episode (`sqlite/writer/policy.rs`) spans a logical request, holds
  its deadline and backoff, and while it is open the worker runs no queued job but the retained continuation. `Writer::run`
  takes a queued job only while `FailureState::claims_suppressed()` is false (the name is narrower than the use: it is true
  while any episode is open), so `Claims`, `Entities`, `Events` and `Maintenance` all wait, and one logical operation owns
  the writer until its outcome is known. R128 requires only that no claim is granted; the rest is how the source is built,
  not a ruling of the owner. A request that carries a deadline (`Storage::write`: 50 ms for `Claims`, 200 ms for `Entities`, 1 s for `Events`, 5 s
  for `Maintenance`) is answered `Overloaded` when the worker reaches it past that deadline, which can be well after it, and
  a queued claim is answered the same way, because the check does not depend on the lane;
  no time bound is given (the spec's "While one logical operation is retained"; since PR #443 (issue 429) and PR #455 (issue 445) a permanent test covers the lanes other
  than claims for an expired deadline, for none and for a finite one that is still in the future (3,600 s in the test); no test advances a clock across the original deadline). The worker retires an episode whose last outcome is a known noncommit at its original
  deadline, between the producer's submissions; an unknown commit stays fenced until it is reconciled. A second
  `SQLITE_IOERR` in a row, counted by the writer across logical requests and ended by a known commit or another SQL
  failure, and sixty seconds from an episode's first failure without a known commit latch
  `FatalCause::ConsecutiveIoErrors` and `FatalCause::RetryWithoutCommit`; the worker checks the sixty seconds every 50 ms. For each physical transaction
  the writer counts the SQL changes and the elapsed time, `COMMIT` included and without its own waits, rollback included, and
  `FailureState::writer_txn_over_bound_total()` rises once for more than 1,000 rows or more than 20 ms of that time. The count
  is of cost, not of cause: an ordinary event batch that the producer cut at 20 ms has by then run 20 ms of statements and a
  `COMMIT`, so it is counted too, and the counter alone cannot tell it from an operation that cannot be cut (rows over 1,000
  are specific to the latter, and only the per-transaction accounting shows them). A leaf's cleanup unwind is
  outside all of this (record O).
- **Event producer** (`sqlite/events/producer.rs`, exported from `orch_infra::sqlite`; spec "As built: the event producer",
  plan "As built: the event producer, first form" and "As built: the event producer, encoded form"; landed in
  PRs #420, #425 and #427, read in its encoded form with the corrected order of receipts (spec bullet "When capacity comes
  back"); it is on `main` and no code of the daemon, the engine or the CLI calls it: not wired to the daemon or to a collector; the daemon
  still uses files).
  `EventProducer` is the first caller of `retained_write`, on the `Events` lane
  with no request deadline; while one of its writes has an episode open, the rule of the bullet above holds for it, so the
  worker runs no job of another lane until that write is answered. One task owns every numbered `EventBatch` until the writer has answered for it and has one
  transaction in flight, which is the one that the spec's R26 allows the event lane. Each transaction takes the waiting
  batches of the first batch's caller, of any number of runs, in arrival order, and cuts them at 1,000 rows (an event
  whose payload goes behind a blob reference counts two) or at 20 ms read between statements of at most 32 events (one
  statement always runs); a batch of another caller waits, and no later batch of a run overtakes an earlier one. What
  is not committed is kept in order for the next transaction. After a confirmed noncommit with a retryable cause it builds
  the same transaction again from the retained input in the same episode; after an unknown commit it reads the rows back
  with a snapshot of the bound caller before it submits anything, and an answer that it cannot establish fails the
  producer closed and marks the batches in doubt (`SubmitFailure::outcome_unknown`). A stale lease or invalid events
  answer one batch alone; another failure of a coalesced transaction replans it with its first batch alone. The producer
  never counts the rows and time of a transaction: the writer does, once, and it counts a transaction that the producer cut by
  time (the spec's "What the counter does not tell (I2)"). What waits is bounded by three independent limits (by default
  16,384 events, which is also the most one batch may hold; 4,096 batches, an empty one counting as one; and 256 MiB of
  accounted bytes), checked cheapest first and before anything is encoded. A batch that can never fit, over the event or
  the byte limit even with nothing waiting, comes back whole as `Rejected::TooLarge`; one that fits only when waiting
  batches have been answered comes back whole as `Rejected::Full`; a failed or closed producer returns
  `Rejected::Closed`. The producer keeps an accepted event as one buffer holding exactly its whole-event JSON, the bytes that
  the physical encoder writes and that reconciliation compares, and no decoded value, so its charge is that length plus a
  fixed record and does not depend on the JSON's shape: an event of at most 64 MiB (67,108,864 bytes, inclusive) is
  admitted by an empty producer whatever it holds, and one of more than 64 MiB that still fits the 256 MiB fails alone at its statement.
  The metadata (the caller's, the run's and the lineage's strings at their capacities, eight times, and a run name for up to
  1,000 statements) is charged as well. A batch holds one charge, shared by its queue entry, its plans, the attempt's copies
  and the reconciliation's rows, and the charge comes back when the last of them is dropped, so a transaction in flight,
  a committed prefix and an unknown outcome stay counted. An answer whose outcome is known (a commit, a failure whose
  outcome is known, or a drain of a batch that was not in doubt) is kept in the charge and sent once, after the bytes
  are returned, so a caller that holds the answer can submit again at once into the room that the answered batch held; an
  answer that says the outcome is unknown is sent at once, with the bytes still charged while a callback or a
  reconciliation owns a part of the batch. The counter is not a bound on process memory: the submitter's own
  input and serialization buffer, and the transient copies of the SQL and blob code, are outside it (the spec's "Admission
  and retained bytes"). The producer submits through the same retained write and unit of work as every callback (an
  internal typed entry that shares `RetainedWrite::attempt`'s implementation and episode) and reconciles through the
  snapshot helper that `Storage::read` also uses, so it adds no writer, trait or schema. Not here: numbering at handover, the
  counters at start and stop, the collector's buffer and its gaps, pruning, an export of the counter and every caller in the
  daemon (T16).
- **Receipts.** `wait` blocks and returns the closure's result. Dropping a receipt does not cancel the work: an
  accepted transaction still commits. Do not call `wait` on an async runtime thread. The internal event adapter
  (`sqlite/events/adapter.rs`) adapts it for event writes and prunes: `write_async` and `prune_async` queue the
  request with the caller's deadline, wait for the receipt on a blocking-pool thread, and answer at the deadline.
  A request still waiting then is withdrawn and answered `Overloaded`, and never commits (spec R128). One whose body
  had already started is answered with an error that says its outcome is unknown, since the commit is no longer
  ours to stop. Retrying such a request is safe for the stored rows only: an append is `ON CONFLICT DO NOTHING` per
  sequence number, so the repeat adds nothing already there, and a prune can be repeated. It is not safe for
  accounting. The repeat answers only what it did itself (an append reports `stored: 0, skipped: n`, a prune its
  own `deleted`), so the counts of the attempt whose answer was lost never reach the caller, and a caller that
  adds the answer to `events_pruned_count` (spec R62) under-counts. Do not derive counters from the answer of a
  retry. The blocking thread ends when the writer answers or drops the request. The synchronous `write` and
  `prune` stay for tests and threads that may block. Lease submissions are not adapted yet.
  Known limits, all unreachable while nothing calls the adapter and all tracked in issue 127 for the daemon
  wiring:
  - *Cancellation does not withdraw.* If the caller drops the future before its deadline (an outer timeout, a
    client disconnect), the request stays queued and commits later with nobody to answer. Wiring must either add a
    withdraw-on-drop guard or accept that cancellation is not refusal.
  - *Misuse panics after admission.* `write_async` queues the request before it spawns the wait and arms the
    timer. Called outside a Tokio runtime, or on one without the time driver, it panics after admission and the
    write still commits. It needs a runtime with the time driver enabled.
  - *A failed wait task is not settled.* If the blocking wait itself fails (the runtime shuts down or the task
    panics) the request is neither withdrawn nor reported as of unknown outcome; it may still commit while the
    caller is told only that the wait failed.
  - *Withdrawn requests keep their queue slot* until the writer reaches them. During a long stall, repeated
    timed-out retries can fill the bounded queue and make every lane, claims included, refuse new work. Back off
    between retries until the writer drains them; removing a withdrawn entry on the writer side needs a change in
    `writer.rs`, which PR 188 did not make (it landed, and no code removes a withdrawn entry from the queue).
  - *Dropping the runtime blocks* until the writer has reached every parked wait (700 ms in one probe with the
    writer stalled for that long). Shutdown must drain the writer before the runtime is dropped, or use
    `Runtime::shutdown_timeout`.
- **Close.** `WriterHandle::close` stops admission, is idempotent, and lets the worker drain what it accepted.
  Dropping the last `WriterHandle` clone does the same, including on an early return or an unwind. `submit` after
  close returns `WriterClosed`. Closures captured by a refused or abandoned job are dropped outside the queue lock.

**Read pool.** `ReadPool::open(&DataDir, Synchronous, size)` opens exactly `size` read-only connections
(`ReadPool::DEFAULT_CONNECTIONS` is 4), after schema setup. The caller supplies `size`; the
`storage.read_connections` setting of spec R98 is not wired to it yet.

- `read(deadline, closure)` waits for a free slot until `deadline` and then returns `Overloaded`. A free slot is
  taken before the elapsed time is checked, and the pool never opens more than `size` connections. The
  deadline bounds the wait for a slot, not the closure.
- The closure runs in one deferred transaction, so every statement sees the snapshot taken at its first statement.
  A later commit is not visible inside that call. A snapshot does not outlive the call.
- A failed read discards its connection, and the slot reopens on its next use. A connection returned inside an open
  transaction, including by a panic, is discarded the same way, so no reader inherits it. WAL readers do not block
  the writer.
- **Active reads and the passive checkpoint (R127; `sqlite/read_pool/active.rs`, landed in PR #424 as `e087144be`, not wired to the daemon).** Every
  read of the pool, and so every owned snapshot of `Storage::read`, registers its transaction with a start time, an
  interrupt handle and an expiry flag. `ReadPool::checkpoint()`, and `SqliteStorage::checkpoint()`, which runs it on a
  blocking task, refuse first with a latched failure state (R140), then open a connection of their own
  (`ConnectionRole::Checkpoint`, never the writer's and never one held by a read), run one
  `wal_checkpoint_v2(PASSIVE)` and take the backlog from its two frame counts: (frames in the log minus frames
  copied) times the page size; a database that is not in WAL mode answers -1 and gives no backlog. When the backlog is
  **over** 256 MiB, every registered read **older than** 30 s is flagged once, its running SQL is interrupted
  (`sqlite3_interrupt`) and the read answers `snapshot_expired`. Exactly 256 MiB or exactly 30 s leaves a read alone,
  and a long `-wal` file with a backlog of zero interrupts nothing. An interrupt has no effect between two statements,
  so a progress handler (every 1,000 virtual-machine steps) also refuses SQL that starts after the flag is set. The
  call returns a `CheckpointObservation` (frames in the log, frames copied, the backlog in bytes, the age of the oldest
  registered read, and how many reads it interrupted). The expiry belongs to the one owned snapshot: its call in flight
  ends, its later calls answer `snapshot_expired`, its connection is dropped and reopened on next use, and no other
  snapshot is touched. A raw error that a read meets at the same time is classified first, so concurrent corruption is
  answered as `storage_unavailable` and the expiry does not hide it. `snapshot_expired` is an ordinary result: it
  latches nothing and does not move the transient streak of pool reads.

**Limits of this slice** (follow-ups tracked in [issue 127](https://github.com/yuxhuang/r-orch/issues/127)):

- No replay of a closure. The writer retries only its own `BEGIN` (after `SQLITE_BUSY`, `SQLITE_LOCKED`, `SQLITE_FULL` or `SQLITE_IOERR`) and a `SQLITE_BUSY` `COMMIT` on the same transaction;
  every other SQL error goes to its receipt, after the policy's classification and its cleanup. The owner approved the
  policy on 2026-11-27 (spec record P, plan "Writer retry policy"); the implementation landed in PR #412 as `53136a969` and is the
  bullet "Retry and retained writes" above, with the one open question that the spec lists, and one producer that rebuilds work, the event producer below ("Event producer"), which is on `main` (PRs #420, #425 and #427) and is not wired to the daemon.
  The shared failure state, the classification of R128 and R140 and the `StorageUnavailable` answer of a latched writer
  are in `sqlite/writer/failure.rs`.
- A closure must not have a side effect outside the database (a file, a process, a message). The executor cannot detect
  one and cannot undo it when the request rolls back or is refused. Such effects belong in `intents` rows (ADR 0017
  decision 10). The rows exist (the `intents` table, and `sqlite/intents.rs` writes them in the caller's transaction,
  with no effect of their own), but nothing performs a pending intent after the commit yet: the performer is plan T13.
  Transaction control is no longer on this list: a closure's `COMMIT`, `ROLLBACK` or `BEGIN` cannot make a row durable
  ("Atomicity of a request" above), and a savepoint of its own is allowed. What stays with the caller is the trust the
  guard rests on. The executor classifies what reaches it from the closure: the closure's returned
  error, the typed cleanup unwind of a leaf, and what the closure reports with `FailureState::observe`. Those are the
  closure-side inputs, and a closure that catches an SQLite error and returns success without reporting it is not
  classified. The executor also classifies the results of its own transaction control (`BEGIN`, `COMMIT` and the
  rollback), which no closure can hide. A closure is trusted not to swallow an unwind of its own
  (`writer/contain.rs`).
- Claims always go first, so a steady stream of claims can delay every other lane. Bounded claim production is
  not implemented.
- The writer cuts no bulk work to 1,000 rows or 20 ms and merges nothing (ADR 0017 decision 9): it only counts the actual
  rows and elapsed time (the `COMMIT` included) of each transaction, and the producer that owns the input owns the cut, the kept tail and the merge. The
  event producer does this for run events (bullet "Event producer" above); pruning and the importer's chunks have
  no producer yet, and nothing calls the event producer from the daemon.
- The inactive SQLite expiry timer reads the last physical key for each project and family through
  `RowExpiryStore::read_expiry_anchor`. Unsupported stores refuse this read. The timer admits it through the
  same Stop fence as a page read. Each step reads up to 100 rows and writes through a separate Maintenance
  transaction. The driver yields between steps and keeps the last committed position on refusal. A round ends
  at the original upper bound even if that row disappears. The next period starts at completion. Restart
  during a round repeats it from the beginning.
- Nothing schedules a checkpoint. Automatic checkpointing is off, and there is no timer, no 64 MiB size trigger, no
  repeat while a backlog stays, no outcome record (R137), no commit-callback count of the backlog and no report of the
  backlog or the file's length (R126, `wal_bytes`, `orch db status`). A checkpoint runs only when a caller calls
  `checkpoint()` (the active-read bullet above); T15 owns the job that will, and the daemon does not call it. Wiring
  the executor to the daemon waits for that job.
- There is no query connection or authorizer for `orch db query` (R130) and no shutdown integration (R139).

---

## 7. Container and wiring

`crates/orch-engine/src/container.rs` retains two library assembly layers:

- `Engine` holds paths, configuration, store traits, the event bus, clock, ids and services.
- `FullEngine` adds process and adapter management, workspace/templates/skills, the orchestrator,
  lock and doctor service. It embeds `Engine` and exposes the same operation boundary.

`build_light(project_root)` and `build_full(project_root)` remain library helpers, with injectable
variants for tests and daemon assembly. They are not per-command CLI execution tiers. In production,
`crates/orch-daemon/src/lifecycle.rs` acquires ownership, builds the full engine with its child
process environment and spawn domain, creates the coordinator over that engine's boundary, and
runs `daemon_initialize` before admitting socket sessions. Initialization recovers execution state
and reads/rebuilds store indexes; context expiry is a separate startup operation.

The daemon's services, collectors and peer runtime share this engine. The CLI instead constructs
`Rpc` or a frontend connector; its dashboard uses `DaemonBackend`. No frontend constructs a light
engine as a read fallback. See §3.1 for the dependency boundary and its check's documented limits.

---

## 8. Test strategy

Four layers. Layers 1 and 2 are the acceptance gates; 3 and 4 are how individual packages prove themselves.

### 8.1 Layer 1 — unit and integration tests

Unit tests are inline `#[cfg(test)]` modules; integration tests live in each crate's `tests/`.

| Crate | Where | Notes |
|---|---|---|
| `orch-domain` | inline modules, `tests/` | Pure. |
| `orch-engine` | `tests/` + inline | Uses the in-memory fake stores from `test_support`. |
| `orch-infra` | `tests/` + inline | Mix of pure (fs-utils, index, scope) and process/IO (tempdirs, real `bash`). |
| `orch-cli` | `tests/` | Output formatting, flag parsing, serve logger, daemon clients and push; the real binary on temp projects. |
| `orch-tui` | `tests/` via `TestBackend` | See §8.4. |

**No test requires a real AI CLI.** Every adapter test injects a fake `ProcessManager` whose `spawn()` returns
in-memory pipes and drives it from outside (write bytes, signal exit), asserting exact argv and exact stdin
writes. Integration tests that need an agent that really runs use the `shell` adapter or a fake agent script
(§8.2).

The shared helper infrastructure is a `test-support` module in `orch-core` (behind a feature flag so it does
not ship):

- `make_task()`, `make_agent()`, `make_run()` with fixed defaults — including `make_agent()`'s
  `approval_policy: auto`, which is why so many tests observe `review → done` without an explicit approve, and
  `stall_timeout_ms: 300_000`.
- In-memory `Mutex<HashMap<_>>`-backed fakes for all 9 stores, cloning on read and write to prevent aliasing.
- `FakeProcessManager` (fixed pid 12345), `FakeAdapter` (takes a `Vec<AgentEvent>` to replay),
  `FakeWorkspaceManager`, `FakeTemplateEngine` (returns a constant), `FixedClock`, `SeqIdGenerator`.
- `build_deps(overrides)` assembling complete `OrchestratorDeps` with **real** services, event bus and
  registry — only the stores and I/O edges faked. Default `poll_interval_ms` of 100_000 so the tick loop never
  self-fires and tests drive ticks explicitly.

### 8.2 Layer 2 — binary-level tests

`crates/orch-cli/tests/` run the real `orch` binary (`assert_cmd`) against temporary projects and assert on
stdout, stderr, exit code and the resulting `.orchestry/` tree.

- **Each project is `git init`ed** with one commit, because worktree mode requires a repo.
- **Hermeticity.** Each test gets its own temp root, a cleared or explicit environment, and
  `ORCHESTRY_GLOBAL_CONFIG_PATH` inside it; `.cargo/config.toml` points the variable at `target/test-global/`
  for every cargo command so no test touches the developer's real `~/.orchestry`. Runner variables
  (`CARGO_TARGET_DIR`, `TMPDIR`, wrapper `PATH`s) must not leak in. Do not sandbox `HOME` around `cargo`
  itself: `RUSTUP_HOME` and `CARGO_HOME` default to paths under `HOME`, so a sandbox `HOME` makes rustup
  re-download the toolchain.
- **No real AI CLI is ever needed.** Agents use the `shell` adapter, or a **fake agent script** — a small
  `bash`/Rust binary on `PATH` under the name `claude`/`codex`/… that replays a recorded JSONL stream from a
  fixture file (`fixtures/fake-agents/`). This is how adapter-level behaviour (token accounting, `done`
  events, file-change extraction) gets exercised end to end. Unit tests inject a trait object; binary-level
  tests shim `PATH`. Keep the two mechanisms distinct.
- **Every YAML artifact the store round-trip test writes is read back** and compared, and its raw bytes are
  checked against the YAML 1.1 date grammar, so a bug of the form "a YAML 1.1 reader reads r-orch's bytes
  differently" is caught without a second parser (§5.3). The grammar check is only as good as the hand-measured
  table behind `is_yaml11_timestamp`.
- **Every `--once` test needs a bound.** A `serve --once` step can hang forever on the `review` trap: `review`
  is not terminal, so the poll loop waits for ever and there is no built-in timeout
  ([docs/RUNBOOK.md](RUNBOOK.md#serve---once-hangs-on-a-task-in-review)). A test that runs `--once` must drive
  every task it creates to a terminal status (`approval_policy: auto`, `review_criteria`, or an explicit
  `task approve` step) and run under a wall-clock timeout that reports a hang as a failure, not as a slow test.

### 8.3 Layer 3 — fixtures

| Fixture set | Contents | Asserts |
|---|---|---|
| `fixtures/prompts/*.txt` | Golden rendered prompts over the full branch matrix of the two default templates (with/without role, autonomous, goal_id, attempt>1, retry output empty/non-empty, feedback, shared_context, messages 0/1/n, goal description/tasks/progress) | Template rendering, **byte-exact**. The gate for §4.3. |
| `fixtures/adapters/<adapter>/*.jsonl` + `.expected.json` | Recorded or hand-written adapter output | Each adapter's stdout → `AgentEvent` sequence mapping, token extraction, error classification. |
| `fixtures/yaml/*.yml` | Representative and hazardous YAML documents | Round-trip stability of the on-disk format (§5.3). |
| `fixtures/shop/*.json` | Golden agent-shop and org-shop catalogue data | The catalogue data, byte-exact (`crates/orch-domain/tests/shop_catalogue.rs`). |

Golden fixtures change only in a reviewed commit that says why; a test failing against one is a regression until
shown otherwise.

### 8.4 Layer 4 — TUI tests

`ratatui::backend::TestBackend` renders into an in-memory buffer. The pattern:

```rust
let mut app = App::new(test_engine());
app.handle_key(KeyEvent::from(KeyCode::Char('A')));     // switch to agents
app.handle_key(KeyEvent::from(KeyCode::Char('N')));     // open the wizard
let mut term = Terminal::new(TestBackend::new(100, 30))?;
term.draw(|f| app.render(f))?;
assert_buffer_contains(term.backend().buffer(), "Agent name");
```

**Push the key, draw, assert — synchronously.** No sleeps. This keeps TUI tests deterministic, and
function keys (`KeyCode::F(1)`) are ordinary inputs.

What to test: the key-dispatch chain order; view switching and its blocked-while-detail-open rule; wizard step
sequencing, skip predicates and validation messages; command-bar completion vectors; filter pickers. What
**not** to test: exact glyphs, colours, or pixel layout.

### 8.5 CI shape

```
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace                       # layers 1 to 4
cargo deny check                             # supply chain — advisories, licences, bans
cargo xtask crate-graph                      # asserts the whole inter-crate edge set (§3.1)
```

`cargo xtask fixture-gen --check` (the generated 1.0 corpus under `fixtures/storage/generated` still
matches its generator) is not a separate CI step. `xtask/tests/fixture_gen.rs` runs it inside
`cargo test --workspace`, so layer 1 to 4 CI covers it.

`deny.toml` carries **two accepted advisories**, both *unmaintained* rather than vulnerable, and both
transitive with no alternative:

| Advisory | Crate | Via | Why accepted |
|---|---|---|---|
| RUSTSEC-2024-0449 | `unsafe-libyaml` | `serde_yaml_ng` | No API-compatible replacement (`serde-saphyr` has no `Value` model), and the amplification class is closed by the exact expanded-node pre-pass at the `read_yaml_value` chokepoint, measured refusing the worst known shape in 18 ms. Revisit if `serde-saphyr` gains a `Value` API (§4.2) |
| RUSTSEC-2026-0319 | `anymap2` | `liquid-core` | No alternative; `liquid` is the only maintained Liquid implementation for Rust (§4.3) and prompt rendering is byte-contract |

Each accepted advisory must name its mitigation and its revisit condition. An advisory accepted with neither
is a silent waiver, which is the failure mode an allowlist invites.

**Licences:** `MPL-2.0` is allowed for **`option-ext`** (transitive via `dirs`). MPL's copyleft is
**per-file** and the crate is used **unmodified**, so it imposes no obligation on our sources. Every
workspace member is `publish = false`, so none of this is a distribution question for the crates themselves.

---

## 9. Package ownership

The workspace was built as seven packages, WP-0 to WP-6. The names survive in code comments, ADRs and
`docs/TRAITS-FROZEN.md`; each owns a fixed set of directories.

### WP-0 — Foundation

**Owns:** `crates/orch-domain/**`, `crates/orch-core/**` (including `crates/orch-core/src/test_support/**`),
workspace `Cargo.toml`, `rust-toolchain.toml`.

**Holds:**
1. Every domain type with final serde attributes — declaration-order fields, `skip_serializing_if` on every
   optional, `Message::to_agent_id` emitting `null`.
2. `transitions`, `scope` (including `ScopeIndex`), `model_tiers`, and the `shop`/`default_agents` catalogue
   data.
3. `DomainError` with `exit_code()` and `hint()`.
4. **All `orch-core` traits, frozen** — §5 is the brief and `docs/TRAITS-FROZEN.md` the index.
5. `test_support`: entity factories, in-memory store fakes, `FakeProcessManager`, `FakeAdapter`,
   `FakeWorkspaceManager`, `FakeTemplateEngine`, `FixedClock`, `SeqIdGenerator`.

**Standing rule:** any package that finds itself **working around** a trait **files an amendment instead**.
Against a frozen surface the cheap local move is always to work around it — and the result is two caches with
different lifetimes over the same store, or duplicated invalidation logic, surfacing as an intermittent
invalid-transition error that no unit test reproduces (because `test_support`'s fakes clone on every read).
Working around a trait is a **defect**, not a shortcut.

### WP-1 — Storage and serialization

**Owns:** `crates/orch-infra/src/storage/**`.

**Holds:** `Paths` + `sanitize_id` + `find_project_root`; `fs_utils` (`atomic_write`, `write_json`, `write_yaml`
**with the timestamp guard**, `append_jsonl` with the PIPE_BUF rule, `read_jsonl`, `read_jsonl_tail`, the cached
`O_APPEND` handle map with its 10 s idle eviction); the index manager; all 9 store implementations; the
tick-scoped cached wrappers; `lock.rs`.

**Why riskiest:** it is the one package where being *subtly* wrong is invisible in-tree and only shows up as
corruption in a user's project. The timestamp-quoting hazard (§5.3) alone can silently break any other YAML
reader's message sorting.

### WP-2 — Adapters and process management

**Owns:** `crates/orch-infra/src/{adapters,process,models}/**`.

**Holds:** `ProcessManager` (setsid process groups, group-first kill, graceful kill, `is_alive`); the
`line_reader`; the bounded stderr tail; the event buffer with backpressure; all 8 adapters with exact argv and
parsing; `AdapterRegistry` preserving order; model discovery with its parsers and fallback lists.

**Stderr draining is structural, not per-adapter.** A child writing past one pipe buffer blocks forever if
nothing drains stderr. Draining lives in the **shared spawn path** so an adapter *cannot* forget it. Two
distinct behaviours, and the difference is observable:

- claude / codex / cursor / opencode / pi → drain **and keep** the bounded 4096-byte tail, which is appended
  to the error message and then classified.
- grok / antigravity → drain and **discard**. Do *not* attach the tail capture: appending it would change the
  error message text, the `classifyAdapterError` result, and the persisted `agent.last_error`.

### WP-3 — Templates, skills, workspace

**Owns:** `crates/orch-infra/src/{template,skills,workspace,clipboard}/**`, `fixtures/prompts/**`.

**Holds:** the Liquid-backed template engine with the §4.3 mitigations (always-present globals with explicit
nils; `shared_context` as an ordered pair array); both default templates; `build_prompt_context` and
`filter_relevant_context`; the skill loader; the workspace manager (worktree, isolated, cleanup,
`get_changed_files`) and the merge strategy; the clipboard service.

### WP-4 — Engine: services and orchestrator

**Owns:** `crates/orch-engine/**`.

**Holds:** `EventBus`; `TaskService`, `AgentService`, `RunService`, `GoalService`, `TeamService`,
`MessageService`, `AgentFactory`, `ReviewRunner`, `DoctorService`; the `Orchestrator` (tick loop, reconcile,
dispatch, collect, completion/failure handling, cascade failure, autonomous seeding, startup recovery,
shutdown); library assembly through `build_light` / `build_full`, with the daemon owning production wiring (§7). It is the largest package by behaviour density, with a long bug-fix
history; its regression tests are institutional memory, so add the test before changing the code it covers.

### WP-5 — CLI and serve mode

**Owns:** `crates/orch-cli/**`.

**Holds:** the clap command tree; `output` (glyphs, ASCII fallback, `print_table` with its exact padding,
`print_key_value`, the formatters); every command module with human, `--json` and `--yaml` rendering; the error
boundary and exit codes; `init`; `doctor` (the daemon's report, or a discovery note when none answers); `serve`
as the structured logger and its sink options (`serve/`), with `orch run`, `orch serve --once` and `orch logs` as
requests to the daemon (`commands/run.rs`); `update`/update-check; `editor` and `shop_picker`. It implements
`TuiBackend` over the daemon (`tui/backend.rs`, `DaemonBackend`) (§3.1).

### WP-6 — TUI

**Owns:** `crates/orch-tui/**`.

**Holds:** the four views with their lists and detail panels; the ordered key-dispatch chain; the command bar
with completion, suggestions and history; all wizards with their skip predicates and validation messages; help
overlay; both filter pickers; onboarding; toasts/bell/tab-flash; soft delete with undo; the fourteen palettes; the
80 ms batching, 2 KB detail caps and 500-entry LRU. Its tests use the in-crate `FakeBackend`.

The TUI is the **default command** (bare `orch` launches it), so it is most users' entire experience, and the
**wizard → entity field mapping is on-disk contract**: a wizard with an inverted skip predicate writes corrupt
data. The gate is therefore the counted `TestBackend` case inventory (`crates/orch-tui/TEST-COVERAGE.md`), not a
checklist: a shipped inverted `skip` predicate or a no-op filter picker would leave every other test green.

---

## 10. Trade-offs

**Optimizes for:** stable on-disk and CLI contracts, and determinism in testing. Every significant decision —
the trait crate, the injected clock/ID seams, the golden fixtures, the post-emit YAML quoting pass — buys one of
those two.

**Gives up:**

- **Some idiomatic purity.** `async-trait` and `Arc<dyn _>` everywhere instead of generics and static
  dispatch. The cost is a vtable call on I/O paths, which is free relative to the syscall; the benefit is a
  container that can be assembled at runtime and faked wholesale.
- **Coarse locking.** Holding a `tokio::sync::Mutex` across file I/O is not what you would design from
  scratch. It is long-standing behaviour, and its bug history is specifically about that serialization. At
  this scale (one process, tens of agents) there is no throughput argument for changing it, and a real one for
  not changing it.
- **Self-update, deliberately.** r-orch does not update itself at all; `orch update` reports the version and how
  to upgrade. A CLI overwriting its own executable as a side effect of `orch task list` is a supply-chain
  surface, not a feature. Users update r-orch the way they installed it.
- **Single-owner serialization rather than storage transactions.** Frontend operations share the daemon
  boundary, but an entity and its index still need separate writes; external writers bypass it (§2.1 N1–N3).
- **Shelling out to `git`** rather than linking libgit2 — slower per call, but it keeps exact command
  behaviour and exit codes, and it drops a C dependency.

---

## 11. Risks

| # | Risk | Severity | Mitigation / trigger |
|---|---|---|---|
| R1 | **YAML divergence** — timestamp quoting, merge keys, or a schema construct — making a file written by r-orch read differently by another YAML reader | **High** | Mitigated by the quoting guard, the hand-measured YAML 1.1 date table with its `fs_utils` unit tests, and the byte-level check in `store_round_trip.rs` (§5.3, §8.2); there is no independent YAML 1.1 reader in the test suite. Merge keys are resolved with `apply_merge()` on every read. Escalation trigger for a hand-written emitter: any artifact where the byte-level check finds a timestamp-shaped scalar that quoting cannot fix. |
| R2 | **`liquid` cannot reproduce prompt bytes** despite the mitigations | Medium-high | The golden prompts in `fixtures/prompts/` are the gate. Whitespace and truthiness already match, so the residual risk is a construct not enumerated. Fallback: a ~400-line renderer for 7 constructs. |
| R3 | **Orchestrator behaviour regression** — a race that was already fixed and is reintroduced | **High** | The orchestrator regression tests (`bugfixes`, `resilience`, `retry-race`, `parallel-race`, `endurance`) are the encoded institutional memory; add the test before changing the code it covers. |
| R4 | **Activity event loss** under high adapter output | Medium | The event-bus receiver logs lag; socket subscriptions can require resync and the dashboard caps its activity queue. Run events are appended directly by the collector, independently of dashboard delivery (§6.5). |
| R5 | **The trait surface is wrong**, forcing a cross-package rework | Medium | §5 is deliberately detailed so the freeze is informed. The trait crate is small, and `cargo` points at every break; changes go through an amendment (`docs/TRAITS-FROZEN.md`). |
| R6 | **Live/streaming behaviour is under-tested** — `tui`, watch-mode `serve`, `run --watch` and `logs --follow` cannot be fully expressed as one-shot binary tests | Medium-high | `serve --once` tests cover stall past timeout, killed mid-run and concurrency saturation; PTY-based tests cover the watch-mode shutdown paths. |
| R7 | **Adapter argv drift** — an external CLI changes its flags | Low | Snapshot tests pin our argv; real-CLI breakage is found by `orch doctor` and by users, not by the suite. |
| R8 | **`kstring` MSRV and similar toolchain friction** recurs as dependencies move | Low | `rust-toolchain.toml` pins the toolchain; `Cargo.lock` is committed; the `kstring = "2.0.2"` pin is commented with its reason. |
| R9 | **Process-group kill misbehaves** on some platform | Low | `process-endurance` tests spawn real `bash`/`sleep` and assert the tree dies; run them everywhere. |
| R10 | **An adapter that does not drain stderr deadlocks** on a chatty child once the pipe fills (~64 KB) | Medium | Structural mitigation: stderr draining is part of the **shared** spawn path (WP-2), so an adapter cannot forget it. Each adapter has a test that writes 256 KB to stderr and asserts completion. |

### Rollback

A release is rolled back by reinstalling the previous version (README, "Upgrading from v0.4.0 and rolling
back"). The meaningful failure mode is shipping something that corrupts a project's `.orchestry/` data, which
the YAML round-trip and format tests exist to prevent. The daemon does not make entity/index publication crash-atomic or fence direct filesystem writers
(§2.1 N1–N3). [docs/RUNBOOK.md](RUNBOOK.md) covers daemon lifecycle and recovery; its concurrent-MCP
procedure is marked as a legacy procedure.

---

## 12. Alternatives considered

**Single crate.** Simplest build, fastest compile. **Rejected:** the brief's hard requirement is that the
engine not depend on the CLI or TUI, and nothing but a crate boundary enforces that. Within a single crate it
would be a convention that decays in a month.

**Finer crate split (`orch-storage`, `orch-adapters`, `orch-templates`, …).** More enforcement, better
incremental compiles. **Rejected for now:** six more manifests to buy isolation the `orch-core` traits already
provide. The trait boundary makes extraction mechanical if adapter work becomes a bottleneck.

**No `orch-core`; put traits in `orch-domain`.** One fewer crate. **Rejected:** `orch-domain` would then
depend on `async-trait`, `futures` and `tokio` types, which destroys the "pure types, no I/O, no async"
property that makes the domain trivially testable and fast to compile.

**`serde_yaml` (deprecated) because it is the most battle-tested.** **Rejected:** it is archived; its own
version string says `+deprecated`. `serde_yaml_ng` is the same API, maintained, and verified against our real
data.

**Hand-written YAML emitter from the start** (via `saphyr`/`yaml-rust2`). Total control over scalar styles,
which is what R1 needs. **Rejected as the default:** it means hand-writing serialization for seven entity
types and reimplementing quoting rules we would then have to get right from scratch. The post-emit quoting
pass is ~20 lines in one function with a direct test. Kept as the documented escalation.

**Write our own Liquid subset renderer immediately.** Removes R2 entirely and is genuinely small — the default
templates use seven constructs and zero custom filters. **Rejected as the default:** measurement showed `liquid`
already handles whitespace and truthiness, which were the hard parts, and a maintained crate handles the
constructs we have not thought of in user-supplied templates. Kept as the WP-3 contingency with a defined
trigger.

**`git2`/libgit2 instead of shelling out.** Faster, no subprocess, typed errors. **Rejected:** the workspace
manager depends on exact `git` command lines and their exit codes, including `git worktree prune` and
`git merge --abort` semantics that libgit2 models differently. Shelling out is one fewer C dependency.

**`chrono` over `jiff`.** More ubiquitous, more examples. **Rejected narrowly:** we need exactly one format
(RFC 3339, millisecond precision, `Z`) and `jiff` expresses that without timezone-database coupling. This is
the decision I hold most loosely — `chrono` is a one-file change if `jiff` creates friction.

### TUI focus, snapshots and copy ownership

The dashboard keeps explicit pane focus separate from entity selection. Rendered hit maps publish actual
content rectangles, display-row navigation metrics and generations; key and mouse routing consume that frame.
Viewer and editor hooks each run once before legacy dispatch. Click-caused editor transitions invalidate stale
hits and suppress that exact footer before either hook or legacy actions; keyboard input remains independent.
All user quit routes converge on guarded exit, while signals restore the terminal without prompting.

Canonical message storage retains complete bodies under admission/count/text-allocation budgets. Live Raw
bodies use shared immutable Arcs so a pinned viewer reuses source ownership and survives record eviction.
Pending Strings charge capacity, live Arc text charges payload bytes, and IDs/previews charge String capacity.
Control blocks, incoming backend queues, domain objects, allocator arenas and temporary rendering allocations
are outside this component budget. One immutable viewer caches Human/Raw representations and only its active
row index; visible rows escape controls without altering copy bytes. These limits do not bound process RSS.

`TuiBackend` owns copy request/result contracts; orch-cli owns route selection, serialized OSC output and browser
glue; orch-infra owns the native worker. Only the viewer Tick hook drains shared results. Feedback is matched by
full origin and generation across viewer, editor and direct-field surfaces. Draft state belongs to the wizard
session and remains memory only. No frozen orch-core port, storage format or peer protocol changes.
See [ADR 0003](decisions/0003-tui-focus-viewer-and-clipboard-boundaries.md), the
[backend contract](../crates/orch-tui/BACKEND.md) and [operator guidance](RUNBOOK.md#copying-text-from-the-dashboard).

The retry port also provides complete snapshot-paged enumeration for recovery and
export (`RetryRead::read_retries`), alongside point and bounded due reads. Both
memory and file references delegate through their existing project session;
transaction-local `list_retries` sees its own writes. Pages use exclusive
`(due_at, task)` byte ordering, include future rows, and have no total-row cap.

---

## 13. Roadmap and platform scope

### Releases to 2.0

One release per phase; each leaves a single-machine install working from one start command. The 1.1 contract is
the [SQLite storage spec](specs/2026-11-20-sqlite-storage.md), its [plan](plans/2026-11-20-sqlite-storage.md) and
[ADR 0017](decisions/0017-sqlite-storage.md); the later phases have no spec yet.

| Release | Phase |
|---|---|
| 1.1 | Storage: SQLite replaces the file backend; a one-way import; `orch db`. |
| 1.2 | Evidence as stored records, text search (SQLite FTS5), live log follow. |
| 1.3 | HTTP/2 over TLS on loopback, with a token. |
| 1.4 | Authentication: enrolment, client certificates, a project list per identity. |
| 1.5 | Workers with fenced leases, a managed git hub, daemon-side landing, one daemon serving many projects (opt-in). |
| 2.0 | `orch-peer` is removed. |

### Linux only until 2.0

By the owner's ruling of 2026-11-23, every release above, from 1.1 through 2.0, is developed, tested, gated and
qualified on Linux only. GitHub's Linux CI is the gate, as before; the Linux development hosts and the Linux cold
gate carry the rest. No macOS check, Darwin or APFS row, macOS peer or hardware proof, or macOS suspend test
is required of any of these releases. The peer check on a second host is a Linux host.

- **Linux sleep/wake stays.** The fenced-lease check of a supervised process through a real suspend and resume
  of an isolated Linux host that the owner has authorized is not withdrawn (spec R42, issue 110). It is pending:
  nothing has been recorded. The injected-clock test of the lease code proves renewal ordering only.
- **Releases say so.** The README upgrade notes, the CHANGELOG and the release PR of each release through 2.0
  state that it was qualified on Linux only and that macOS is untested until after 2.0.

- **Product code is unchanged.** The macOS code paths described elsewhere in this document (for example the
  complete-spawn exclusion domain under "Daemon process admission") stay; the ruling is about what is run and
  required, not about what is compiled or removed.
- **macOS findings are deferred, not lost.** A failure or gap that occurs only on macOS is a GitHub issue in the
  [After 2.0](https://github.com/yuxhuang/r-orch/milestone/20) milestone, unless triage assigns another. A failure
  that Linux shows too is an ordinary Linux failure.
- **Earlier evidence stays.** Results taken on macOS before the ruling are kept as recorded and as what they
  measured. They are not current acceptance rows.
- **After 2.0** macOS compatibility is taken up as its own work. This page decides nothing about it.

The rule for contributors is in [AGENTS.md](../AGENTS.md), non-negotiable 10; the record of the ruling is record K
of the [storage spec](specs/2026-11-20-sqlite-storage.md).
