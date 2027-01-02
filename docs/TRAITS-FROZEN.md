# Frozen trait surface (end of WP-0)

Quick index of everything `orch-core` exports, for the five packages compiling
against it. Changing anything here needs an explicit amendment — it breaks
`orch-infra`, `orch-engine`, `orch-cli` and `orch-tui` at once.

> **Revised for the amendments in commit `aea84ca` / `946da84`.** Trait
> *signatures* are unchanged; three behavioural rules and the library-first
> dependency set were added. If you branched before this revision, the items
> that affect you are **§2's three storage rules** (a `save()` that preserves
> position is now a defect), the **`clippy.toml` stable-sort denial**, and the
> new **`[workspace.dependencies]` entries** in §10. Nothing else moved.
>
> **Amendment 1 changes one type.** `SpawnedChild`'s three pipes are now boxed
> `AsyncRead`/`AsyncWrite` trait objects instead of `tokio::process::Child*`
> handles — see [Amendment 1](#amendment-1--spawnedchild-stdio-is-boxed-wp-2)
> below. Build with `SpawnedChild::from_tokio(..)` and nothing else changes.
>
> **Amendment 3 removes seven `Send` bounds** from the additive v2 write side: `UnitOfWork` and its six write
> traits. Nothing else in `orch_core::store` moved — see
> [Amendment 3](#amendment-3--the-unit-of-work-stays-on-the-writers-thread) below.
>
> **Amendment 4 adds a companion workspace port**, `TaskWorkspaceManager`, beside `WorkspaceManager`, which does not
> change: no method, no bound, no serialised byte. It is recorded before its code — see
> [Amendment 4](#amendment-4--a-task-aware-workspace-port-beside-workspacemanager-t12) below.
>
> **Amendment 4 is revised (2026-11-29, ADR 0017 decision 31)** by the owner's disposition of the workspace-ownership
> escalation: the signatures below do not change, and rules 7 to 9 state what the implementors of the port may claim,
> remove and must refuse. The claim is the observation of the empty directory that the call's own exclusive create made;
> six same-user residuals are accepted for 1.1 and reassessed at 2.0.
>
> **Amendment 5 adds a companion held-process port**, `HeldProcessManager`, beside `ProcessManager`, which does not
> change: no method, no field of `SpawnOptions`, no bound. It is recorded before its code — see
> [Amendment 5](#amendment-5--a-held-process-port-beside-processmanager-t12) below.

Everything returns `orch_core::Result<T>` = `Result<T, orch_core::Error>` unless
stated otherwise. Every trait is `Send + Sync` and takes `&self`, never
`&mut self`: stores are shared as `Arc<dyn …>` and own their interior
mutability. The additive v2 write traits (`UnitOfWork` and the six it extends,
§2) are the exception: their changes take `&mut self` (some of their reads take `&self`), they were `Send` and not
`Sync`, and since Amendment 3 they are not `Send`.

---

## 1. `orch_core::error`

```rust
pub type Result<T> = std::result::Result<T, Error>;

pub enum Error {
    Domain(DomainError),                                  // keeps its exit code + hint
    Io     { context: String, path: Option<PathBuf>, source: std::io::Error },
    Serde  { context: String, path: Option<PathBuf>, source: Box<dyn Error + Send + Sync> },
    Command{ command: String, status: String, output: String },
    WorkspaceMergeIdentity { branch: String },
    Adapter(AdapterError),
}

impl Error {
    pub fn exit_code(&self) -> i32;            // Domain → its code; everything else → 1
    pub fn hint(&self) -> Option<String>;
    pub fn path(&self) -> Option<&Path>;
    pub fn io(context, path, source) -> Error;
    pub fn serde(context, path, source) -> Error;
    pub fn other(message) -> Error;            // DomainError::Other, exit 1
    pub fn invalid_arguments(message) -> Error; // exit 2
}
```

`From<DomainError>` and `From<AdapterError>` are implemented, so `?` works on
domain functions and adapter calls.

## 2. `orch_core::storage` — 10 traits

**Three rules every implementation owes the contract**, all added by the
amendments and all replicated by the fakes — so a fake-backed test will *not*
catch a store that skips one:

1. **`save` removes by id, then pushes to the end of `_index.json`.**
   Index order is *last-write* order. It is observable:
   `findBestAgent` breaks score ties by position in `AgentStore::list()`, so an
   in-place update that preserves position silently changes which agent runs a
   task. Applies to the five
   index-backed stores (task, agent, goal, context, message); `TeamStore` and
   `RunStore` have no index and scan their directories, so their order is
   filesystem enumeration order and is **not** contract.
2. **Sorts over index order must be stable.** `slice::sort_unstable`,
   `sort_unstable_by` and `sort_unstable_by_key` are **denied workspace-wide**
   in `clippy.toml` with that reason attached; the lint is verified to fire.
   Override only with an `#[allow]` and a one-line justification.
3. **Every YAML read must call `Value::apply_merge()`.** YAML merge keys (`<<`)
   are part of the config format, but `serde_yaml_ng` leaves `<<` as a literal
   `"<<"` key.
   Forgetting it makes a hand-authored `config.yml` silently fall back to
   `DEFAULT_CONFIG` for everything the merge supplied — while both trees still
   compare equal under the Rust parser. See "YAML emission evidence" below for the
   ready-made regression tests.

```rust
pub struct TaskFilter { pub status: Option<TaskStatus>, pub goal_id: Option<String> }
impl TaskFilter { fn with_status(..); fn with_goal(..); fn matches(&self, &Task) -> bool }

pub struct GoalFilter { pub status: Option<GoalStatus> }
impl GoalFilter { fn with_status(..); fn matches(&self, &Goal) -> bool }

pub struct ContextEntry { key, value, created_at, updated_at, ttl_ms?, expires_at? }
```

| Trait | Methods |
|---|---|
| `TaskStore` | `list(&TaskFilter) -> Vec<Task>`, `get(&str) -> Option<Task>`, `save(&Task)`, `delete(&str)` |
| `AgentStore` | `list() -> Vec<Agent>`, `get`, `get_by_name`, `save(&Agent)`, `delete` |
| `RunStore` | `save(&Run)`, `get`, `list_all`, `list_for_task`, `list_for_agent`, `append_event(&str, &RunEvent)`, `read_events`, `read_events_tail(&str, usize)`, **sync** `stream_events(&str, CancellationToken) -> BoxStream<'static, Result<RunEvent>>`, **sync** `close_run_events(&str)` |
| `StateStore` | `read() -> OrchestratorState`, `write(&OrchestratorState)` |
| `ConfigStore` | `read() -> OrchestratorConfig`, `write(&OrchestratorConfig)`, `get(&str) -> Option<Value>`, `set(&str, Value)` |
| `ContextStore` | `get(&str) -> Option<ContextEntry>`, `set(&str, &str, Option<u64>)`, `delete`, `list() -> Vec<ContextEntry>`, `get_all() -> IndexMap<String, String>` |
| `MessageStore` | `save(&Message)`, `get`, `list`, `list_pending(&str)`, `mark_delivered(&str)`, `delete`, `purge_expired() -> usize` |
| `GoalStore` | `list(&GoalFilter) -> Vec<Goal>`, `get`, `save(&Goal)`, `delete` |
| `TeamStore` | `save(&Team)`, `get`, `get_by_name`, `list`, `delete` |
| `GlobalConfigStore` | `read() -> GlobalConfig`, `write(&GlobalConfig)` |

**WP-1, read this:** `ConfigStore::get`/`set`/`write` must round-trip through the
**raw merged value**, not through `OrchestratorConfig`. The store deep-merges
plain objects, so unknown keys in `config.yml` survive a `config set`. Use
`orch_domain::{deep_merge, get_by_path, set_by_path}` on a
`serde_json::Value`, and deserialize the typed struct only for consumers.
`FakeConfigStore` does exactly this and has the test for it.

### Additive v2 event and lease contracts (ADR 0017 decision 3)

The existing v1 signatures remain active until T25. The additive `orch_core::store`
port is governed by the storage spec's "Storage port v2" and ADR 0017; it returns
`store::Result<T>`. Its `ReadSnapshot` and `UnitOfWork` supertraits are listed in
"Additive v2 port: entities, paging and operational families" below, which also
records the other families; this section holds the event and lease signatures.
All operations use the enclosing caller's project; authorization belongs to the
dispatcher. These operations are not yet wired into the running daemon.

```rust
// events::EventRead (async, &self)
read_events(run: &str, after_seq: u64, limit: usize) -> Result<Vec<SequencedEvent>>;
read_events_tail(run: &str, count: usize) -> Result<Vec<SequencedEvent>>;
read_event_gaps(run: &str) -> Result<Vec<EventGap>>;
// events::EventWrite (&mut self)
append_events(run: &str, lineage: &str, epoch: u64, batch: &[SequencedEvent]) -> Result<AppendResult>;
record_event_gap(run: &str, after_seq: u64, dropped: u64) -> Result<()>;
prune_events(run: &str, max_rows: usize) -> Result<PruneResult>;
// leases::LeaseRead (async, &self)
read_lease(task: &str) -> Result<Option<Lease>>;
read_agent_lease(agent: &str) -> Result<Option<Lease>>;
read_leases() -> Result<Vec<Lease>>;
read_lease_page(after: Option<&str>, limit: usize) -> Result<Vec<Lease>>; // default: Unrepresentable; ADR 0034
// leases::LeaseWrite (&mut self for changes; &self for reads)
allocate_claimed_run(run: orch_domain::Run, now_ms: i64) -> Result<ClaimedRunOutcome>;   // required; issue 441
claim_lease(new: &NewLease, now_ms: i64) -> Result<ClaimOutcome>;
renew_lease(task: &str, lineage: &str, epoch: u64, now_ms: i64) -> Result<Lease>;
release_lease(task: &str, lineage: &str, epoch: u64) -> Result<Lease>;
get_lease(task: &str) -> Result<Option<Lease>>;
get_agent_lease(agent: &str) -> Result<Option<Lease>>;
list_leases() -> Result<Vec<Lease>>;
```

`SequencedEvent` carries `seq` (positive, collector-assigned) and `RunEvent`.
`AppendResult` holds `stored` and `skipped`; first stored bytes win on duplicates.
`EventGap { after_seq, dropped }` names `(after_seq, after_seq + dropped]`.
Its key is `(project_id, run_id, after_seq)`: identical `dropped` replays are
no-ops; conflicting counts return `InvalidEvents` without changing any row.
`PruneResult { deleted, complete }` reports whether any event rows remain, retaining
gaps. Read/prune bounds are 1..=1000; a tail of zero is empty.
`NewLease { task, agent, run }` receives a backend-assigned lineage and epoch in
`Lease { task, agent, run, lineage, epoch, expires_at }`. Lease clocks use UTC
milliseconds from `Clock::now_ms()`; claims/renewals store checked
`now_ms + LEASE_MS`, where `LEASE_MS: i64 = 120_000`. A late renewal is allowed until explicit release
(AP12). Under [ADR 0034](decisions/0034-bounded-lease-roster.md), `claim_lease` and
`allocate_claimed_run` refuse any task, run or agent ID longer than 128 UTF-8 bytes before
a claim write on SQLite, the file reference or the test-support fake. The error names the
ID kind and limit. `ClaimOutcome` is `Granted(Lease)` or `Held(Lease)`; an occupied task, agent
or run is checked in that order and burns no epoch. `ClaimedRunOutcome`, declared beside it, is
`Granted { lease: Lease, record: Record }` or `Held(Lease)` (`Record` is `orch_core::store::Record`;
"Added for issue 441 (ADR 0020 decision 10)" below). Renew, release and append
refuse `StaleEpoch` for a missing lease, stale lineage/epoch or mismatching task
principal. Invalid event arguments return `InvalidEvents(String)`. Operation errors
leave the operation unchanged; a callback error rolls back the entire unit of work.

### Additive v2 port: entities, paging and operational families (ADR 0017 decision 3; ADR 0020)

Recorded from `crates/orch-core/src/store*` as of `main` at `07b5f967` plus the three additions of issue 109
(ADR 0020, "Added for issue 109" below) and the claimed-Run allocation of issue 441 (ADR 0020 decision 10, "Added
for issue 441 (ADR 0020 decision 10)" below): every public trait, trait method, type,
constant and free function, and every public inherent method (the shared validators an adapter calls for parity
are in the listings below, as one-line comments or as `fn` lines). The `test-support` fakes (`store::*::fake`) are
not listed; they are the memory reference, not the contract. This is the contract of the
spec's "Storage port v2", the amendments in it and ADR 0020. The v1 traits of the table above stay active, with
their three rules, until T25 removes the product file adapter; nothing in this section is wired into the running
daemon. Every operation below uses the enclosing caller's project (a key cannot select another), and none of them
authorizes: the dispatcher does.

Traits with `async fn` use `#[async_trait]`; the listings drop `pub` on traits and the `async_trait` attribute.

```rust
// store (store.rs)
pub struct Caller { pub principal: Principal, pub project: String }
pub enum Principal {                          // serde: tag "kind", snake_case
    Owner  { identity: String },
    Worker { identity: String },
    Task   { identity: String, task: String, run: String, lineage: String, epoch: u64 },
}
pub enum Lane { Claims, Entities, Events, Maintenance }      // choosing a lane grants nothing
pub type Result<T> = std::result::Result<T, StoreError>;
pub type WriteWork = Box<dyn FnOnce(&mut dyn UnitOfWork) -> Result<()> + Send + 'static>;   // owned: invoked once, on the writer

// The only entry points (async_trait). Backends serialize writers.
// Existing daemon-owned settlement contract (ADR 0020, R36).
trait CommitEvidence: Send + Sync + 'static {
    async fn committed(&self, snapshot: &dyn ReadSnapshot) -> Result<bool>;
}
trait Storage: Send + Sync {
    async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>>;
    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> Result<()>;
    async fn write_daemon_owned(
        &self, caller: Caller, lane: Lane, work: WriteWork, evidence: Arc<dyn CommitEvidence>,
    ) -> Result<()>;
}
// Blanket-implemented for every Storage: the typed result is returned only after commit.
trait StorageExt: Storage {
    async fn transaction<T, F>(&self, caller: Caller, lane: Lane, work: F) -> Result<T>
        where T: Send + 'static, F: FnOnce(&mut dyn UnitOfWork) -> Result<T> + Send + 'static;
}

// One committed state for every read through it, repeated page reads included.
trait ReadSnapshot: RetryTextRead + AttentionRead + EventRead + IntentRead + LeaseRead + RetryRead + Send + Sync {
    fn caller(&self) -> &Caller;
    async fn get(&self, kind: EntityKind, id: &str) -> Result<Option<Record>>;
    async fn list(&self, filter: &Filter, page: &PageRequest) -> Result<Page<Record>>;
}
// Synchronous, inside one transaction. An error from the callback discards every operation.
// Not `Send` (Amendment 3): lent to the callback as `&mut dyn UnitOfWork`, used on the thread that runs it.
trait UnitOfWork: AttentionWrite + EventWrite + IntentWrite + LeaseWrite + RequestKeyWrite + RetryWrite {
    fn caller(&self) -> &Caller;
    fn get(&self, kind: EntityKind, id: &str) -> Result<Option<Record>>;
    fn list(&self, filter: &Filter, page: &PageRequest) -> Result<Page<Record>>;
    fn create(&mut self, entity: Entity) -> Result<Record>;
    fn update(&mut self, entity: Entity, expected: Revision) -> Result<Record>;
    fn delete(&mut self, kind: EntityKind, id: &str, expected: Revision) -> Result<()>;
    fn move_to_end(&mut self, kind: EntityKind, id: &str, expected: Revision) -> Result<Record>;
}
```

`ReadSnapshot` has no request-key read: a stored result is read only by the writer, in the transaction of its change
(R74). `update`, `delete` and `move_to_end` take the `expected` revision the caller read; any other stored value,
or no row, is `StaleRevision { kind, id, expected, actual }` (`actual` is `None` for a missing row) and changes
nothing. `create` stores revision 1 and the next `position` of its project and family, `update` adds one to the
revision and keeps the position, `move_to_end` adds one to the revision and gives the next position, and `delete`
never lets a position be reused. A second `create` of an id is `AlreadyExists`, and a task id with the same ASCII
fold key as another is `IdAlias` (R117); every lookup is exact to the byte.

```rust
// store::entity
pub struct Revision(NonZeroU64);              // serde refuses 0; Revision::ONE; get() -> u64; next() -> Result<Revision>
pub enum EntityKind { Task, Goal, Agent, Team, Run, Message, Context, Config, Template }   // snake_case
pub struct ConfigEntry { pub key: String, pub value: String }        // project_config; the key is the id
pub struct TemplateEntry { pub name: String, pub body: String }      // templates; the name is the id
pub enum Entity {                             // serde: tag "kind", content "value", snake_case
    Task(Box<Task>), Goal(Box<Goal>), Agent(Box<Agent>), Team(Box<Team>), Run(Box<Run>),
    Message(Box<Message>), Context(ContextEntry), Config(ConfigEntry), Template(TemplateEntry),
}                                             // Entity::kind() -> EntityKind, Entity::id() -> &str
pub struct Record { pub entity: Entity, pub revision: Revision, pub position: u64 }

// store::page
pub struct Cursor(String);                    // Cursor::new refuses empty or over 512 bytes; as_str()
pub enum Sort { Default, Id, Position, Name, Priority, CreatedAt, UpdatedAt, Attempt }   // snake_case; Default is the default
pub enum Filter {                             // serde: tag "kind", snake_case
    Tasks { status: Option<TaskStatus>, goal: Option<String> },
    Goals { status: Option<GoalStatus> },
    Agents,
    Teams,
    Runs { task: Option<String>, agent: Option<String>, finished_since: Option<(i64, u64)> },
    Messages { recipient: Option<String>, participant: Option<String> },
    PendingMessages { recipient: String, now: String },    // serde kind "pending_messages"; kind() = Message
    Context { live_at: Option<String> },
    Config,
    Templates,
}                                             // Filter::kind() -> EntityKind
pub struct PageRequest { pub limit: usize, pub cursor: Option<Cursor>, pub sort: Sort, pub with_count: bool }
                                              // default: 100, no cursor, Sort::Default, no count; validate(): limit in 1..=1000
pub struct Page<T> { pub items: Vec<T>, pub next_cursor: Option<Cursor>, pub total: Option<u64> }
                                              // total counts rows matching the filter, before the cursor

// store::blob (independent of the entity transaction; publish bytes first, then register the hash in a unit of work)
trait BlobStore: Send + Sync {
    type Hash: Clone + Eq + Display + FromStr + Send + Sync;
    type Error: std::error::Error + Send + Sync + 'static;
    fn put(&self, bytes: &[u8]) -> Result<Self::Hash, Self::Error>;       // durable on return; equal bytes deduplicate
    fn get(&self, hash: &Self::Hash) -> Result<Vec<u8>, Self::Error>;     // verifies the hash; missing or corrupt is an error
    fn remove(&self, hash: &Self::Hash) -> Result<bool, Self::Error>;     // idempotent; the caller proves no reference remains
}
// Three provided methods and `BlobStreamHasher` were added for the bounded retry read: see "Added for the bounded retry read".
```

The sorts each family offers are the spec's table: tasks `Position`, `Priority`, `CreatedAt`, `UpdatedAt`; goals
`CreatedAt`; agents and teams `Name`; every family `Default` and `Id`; `Attempt` only for runs of one task (below);
a backend refuses any other combination as `InvalidPage`. A cursor is opaque, holds no snapshot, and is bound to its project, filter and sort.

```rust
// store::retries (RetryRead and RetryTextRead on ReadSnapshot, RetryWrite on UnitOfWork)
pub const MAX_DUE_RETRIES: usize = 1_000;
pub const MAX_RETRY_ERROR_BYTES: usize = 64 * 1024;       // 65,536: the inline threshold, not a limit on the text
pub struct Retry { pub task: String, pub attempt: u32 /* >= 1 */, pub due_at: i64 /* UTC ms, >= 0 */, pub error: String }
                                              // Retry::validate(&self) -> Result<()>: task not empty, attempt >= 1, due_at >= 0
pub struct RetryCursor { pub due_at: i64, pub task: String }   // RetryCursor::after(&Retry); validate()
pub struct RetryPage { pub rows: Vec<Retry>, pub next: Option<RetryCursor> }
pub fn check_limit(limit: usize) -> Result<()>;           // 1..=MAX_DUE_RETRIES
trait RetryRead: Send + Sync {
    async fn read_retry(&self, task: &str) -> Result<Option<Retry>>;
    async fn read_due_retries(&self, now_ms: i64, limit: usize) -> Result<Vec<Retry>>;
    async fn read_retries(&self, after: Option<&RetryCursor>, limit: usize) -> Result<RetryPage>;
}
trait RetryWrite {
    fn put_retry(&mut self, retry: &Retry) -> Result<()>;                 // inserts or replaces the whole row
    fn delete_retry(&mut self, task: &str) -> Result<bool>;               // a missing row is not an error
    fn get_retry(&self, task: &str) -> Result<Option<Retry>>;
    fn due_retries(&self, now_ms: i64, limit: usize) -> Result<Vec<Retry>>;
    fn list_retries(&self, after: Option<&RetryCursor>, limit: usize) -> Result<RetryPage>;
}
```

Retries: one row per task and project, no cap and no drop. A due row has `due_at <= now_ms`. Due and complete reads
return earliest deadline first, ties by task id compared as UTF-8 bytes; that is a read order and never dispatch
order. A read that would return a row whose long `error` cannot be resolved fails (below); a row it does not select is not
resolved, and the three async `RetryRead` methods of the file reference and the disk-backed fake read blobs on the
blocking boundary, not on the executor (behaviour, not a signature). The complete read follows `next` (exclusive keyset cursor; `Some` exactly when a row follows, so a walk never
ends on an empty page); pages of one snapshot see one committed state, and a unit of work sees its own writes. Put
replaces, where 1.0's enqueue kept the first row: a consumer that needs first-wins calls `get_retry` first, in the
same unit of work. An unparsable 1.0 deadline is mapped to due by the importer, not by the port.

```rust
// store::intents (IntentRead, IntentWrite)
pub const DONE_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1_000;   pub const MAX_ID_BYTES: usize = 128;   pub const MAX_ROWS: usize = 1_000;
pub enum IntentKind { ProcessStart, ProcessStop, WorkspaceRemove, BlobDelete }   // as_str(): "process.start" "process.stop" "workspace.remove" "blob.delete"; repeats_after_restart(): false for ProcessStart only
pub enum IntentPayload {                      // serde tag "kind", deny_unknown_fields
    ProcessStart { run: String }, ProcessStop { run: String }, WorkspaceRemove { task: String }, BlobDelete { hash: String },
}                                             // kind(), run(), validate()
pub fn check_bound(value: usize) -> Result<()>;           // 1..=MAX_ROWS; the bound both backends apply to reads and deletions
pub struct Intent { pub id: u64, pub payload: IntentPayload, pub created_at: i64, pub done_at: Option<i64> }
pub enum FinishOutcome { Finished, AlreadyDone }
trait IntentRead: Send + Sync {
    async fn read_intent(&self, id: u64) -> Result<Option<Intent>>;
    async fn read_pending_intents(&self, after: u64, limit: usize) -> Result<Vec<Intent>>;
}
trait IntentWrite {
    fn add_intent(&mut self, payload: &IntentPayload, now_ms: i64) -> Result<Intent>;
    fn finish_intent(&mut self, id: u64, now_ms: i64) -> Result<FinishOutcome>;
    fn delete_finished_intents(&mut self, now_ms: i64, max_rows: usize) -> Result<usize>;
    fn get_intent(&self, id: u64) -> Result<Option<Intent>>;
    fn list_pending_intents(&self, after: u64, limit: usize) -> Result<Vec<Intent>>;
}

// store::request_keys (RequestKeyWrite only)
pub const KEY_TTL_MS: i64 = 3_600_000;   pub const MAX_RESULT_BYTES: usize = 64 * 1024;   pub const MAX_ROWS: usize = 1_000;
pub const MIN_KEY_BYTES: usize = 16;   pub const MAX_KEY_BYTES: usize = 128;   pub const MAX_OP_BYTES: usize = 128;
pub struct RequestScope { /* identity, project, run, epoch, key */ }       // RequestScope::of(&Caller, key) -> Result<Self>
                                              // identity() -> &str, project() -> &str, run() -> &str ("" for owner or worker),
                                              // epoch() -> u64 (0 for owner or worker, otherwise 1..=i64::MAX), key() -> &str,
                                              // check_caller(&Caller) -> Result<()>: refuses a scope built for another caller
// The shape checks both backends make before they read or change anything:
pub fn check_key(key: &str) -> Result<()>;                // MIN_KEY_BYTES..=MAX_KEY_BYTES of A-Z a-z 0-9 _ -
pub fn check_request(op: &str, req_sha256: &str, now_ms: i64) -> Result<()>;   // op 1..=MAX_OP_BYTES of A-Z a-z 0-9 . _ -; 64 lowercase hex; check_now
pub fn check_now(now_ms: i64) -> Result<()>;              // UTC milliseconds, not before the epoch
pub fn expires_at(now_ms: i64) -> Result<i64>;            // checked now_ms + KEY_TTL_MS
pub fn check_bound(value: usize) -> Result<()>;           // 1..=MAX_ROWS, the bound on one expiry call
pub enum KeyCheck { New, Replay(String), ReplayWithoutResult, Mismatch }
trait RequestKeyWrite {
    fn check_request_key(&self, scope: &RequestScope, op: &str, req_sha256: &str, now_ms: i64) -> Result<KeyCheck>;
    fn store_request_key(&mut self, scope: &RequestScope, op: &str, req_sha256: &str, result: &str, now_ms: i64) -> Result<()>;
    fn delete_expired_request_keys(&mut self, now_ms: i64, max_rows: usize) -> Result<usize>;
}

// store::attention (AttentionRead, AttentionWrite; stranded lease: ADR 0035)
pub const MAX_ATTENTION_PAGE: usize = 1_000;   pub const MAX_ATTENTION_DELETE: usize = 1_000;
pub enum AttentionKind { DiskFloor, DispatchOffWithWork, StrandedLease }   pub enum Severity { Blocking, Warning }
pub enum DiskSubject { DataDirectory, ProjectWorkspaces { project: String } }
pub enum AttentionFacts {
    DiskFloor { subject: DiskSubject, free_bytes: u64, floor_bytes: u64 },
    DispatchOffWithWork { waiting_tasks: u64, oldest_waiting_at: i64 },
    StrandedLease { run: String, task: String, lineage: String, epoch: u64,
                    task_in_progress: bool, agent_busy: bool },
}                                             // kind() -> AttentionKind, validate(&self, project: &str, at: i64) -> Result<()>
                                              // (scope and facts, checked before even a duplicate-open lookup),
                                              // subject_id() -> String (the uniqueness key within kind and scope),
                                              // severity() -> Severity, title() -> &'static str,
                                              // detail() -> Result<String>, remedy() -> Result<&'static str> (both recheck ids)
pub struct Acknowledgement { pub identity: String, pub at: i64 }
pub enum ResolutionReason { DiskSpaceRecovered, DispatchEnabled, NoDispatchableWork }
                                              // validate(self, kind: AttentionKind) -> Result<()>: refuses a reason of another kind
pub struct Resolution { pub reason: ResolutionReason, pub at: i64 }
pub struct Attention { pub id: u64, pub facts: AttentionFacts, pub opened_at: i64,
                       pub acknowledgement: Option<Acknowledgement>, pub resolution: Option<Resolution>, pub revision: Revision }
                                              // check_transition_time(&self, at: i64) -> Result<()>: refuses a time before the last of opened, acknowledged, resolved
pub enum AttentionFilter { All, Open, Resolved }   // matches(self, &Attention) -> bool
pub struct AttentionCursor { /* project, filter, last id */ }   // after(project: &str, filter, id: u64) -> Self; check(&self, project, filter) -> Result<u64>
pub fn check_id(id: &str) -> Result<()>;                  // 1..=128 of A-Z a-z 0-9 _ -
pub fn check_time(at: i64) -> Result<()>;                 // UTC milliseconds, not before the epoch
pub fn check_limit(limit: usize) -> Result<()>;           // 1..=MAX_ATTENTION_PAGE (store::attention's; retries has its own)
pub struct AttentionPage { pub items: Vec<Attention>, pub next: Option<AttentionCursor> }
trait AttentionRead: Send + Sync {
    async fn read_attention(&self, id: u64) -> Result<Option<Attention>>;
    async fn read_attention_page(&self, filter: AttentionFilter, after: Option<&AttentionCursor>, limit: usize) -> Result<AttentionPage>;
}
trait AttentionWrite {
    fn get_attention(&self, id: u64) -> Result<Option<Attention>>;
    fn attention_page(&self, filter: AttentionFilter, after: Option<&AttentionCursor>, limit: usize) -> Result<AttentionPage>;
    fn open_attention(&mut self, facts: &AttentionFacts, at: i64) -> Result<Attention>;
    fn ack_attention(&mut self, id: u64, expected: Revision, at: i64) -> Result<Attention>;
    fn resolve_attention(&mut self, id: u64, expected: Revision, reason: ResolutionReason, at: i64) -> Result<Attention>;
    fn expire_attention(&mut self, cutoff: i64, limit: usize) -> Result<usize>;
}

// Errors (thiserror)
pub enum StoreError {
    StaleRevision { kind: EntityKind, id: String, expected: Revision, actual: Option<Revision> },
    AlreadyExists { kind: EntityKind, id: String },   IdAlias { existing: String, requested: String },
    InvalidPage(String),  InvalidCursor,  StaleEpoch,  InvalidEvents(String),  InvalidIntent(String),
    InvalidRetry(String), InvalidRequestKey(String),  InvalidAttention(String),
    StaleAttentionRevision { id: u64, expected: Revision, actual: Option<Revision> },
    Unrepresentable,                          // issue 441: a unit variant, no payload (see "Added for issue 441")
    InvalidFinish(String),
    CounterExhausted,  Backend(orch_core::Error),
}
```

The families' rules (time is always the caller's UTC milliseconds, the one exception being the ISO string that
`PendingMessages` carries below; bounds 1..=1,000; the first stored bytes win; a refusal caught and committed leaves
nothing) are in the spec's amendments for leases,
intents, attention and request keys. `orch_core::store::fake::FakeStorage` (feature `test-support`) is the memory
reference, and `orch_infra::storage::v2` the file reference; both run the same shared conformance suites, and neither
is wired into the daemon. The only `BlobStore` adapter in 1.1 is `orch_infra::blob::DiskBlobStore`.

The file reference also fixes what a persisted request-key document may hold (the spec's T8c request-keys amendment).
It adds no signature. A stored row's epoch is at most `i64::MAX`, the ceiling `RequestScope::of` applies, and its
`expires_at` is exactly `created_at + KEY_TTL_MS`, so a change to `KEY_TTL_MS` must migrate or reconcile the stored
rows in the same change. A row denies an unknown field and the collection that holds the rows ignores one. A negative
`now_ms` is refused on `check_request_key` as on `store_request_key`. The tie order of rows with an equal expiry in
`delete_expired_request_keys` is not observable through the port; T10 proves it on SQLite under issue 127.

#### Added for issue 441 (ADR 0020 decision 8)

One error variant and two inherent methods, all in `orch_core::store`. They are additive: no earlier signature
changes and nothing is removed. `StoreError` is not `#[non_exhaustive]`, so a consumer that matches it with no wildcard
arm must add the variant. The `test-support` fakes are not part of the contract and are not listed. The change lands
on the memory and file references and on SQLite's public converters; nothing is wired into the daemon, and no caller
in the engine matches the variant yet.

```rust
// store (store.rs)
impl Caller { pub fn validate_context_provenance(&self) -> Result<()>; }   // Err(StoreError::Unrepresentable)
// store::entity
impl Entity { pub fn validate_storage_input(&self) -> Result<()>; }        // Err(StoreError::Unrepresentable)
// StoreError::Unrepresentable            #[error("input cannot be represented by storage")]
```

- **The variant.** `StoreError::Unrepresentable` has no field. Its `Display` is exactly `input cannot be represented by
  storage`, its `Debug` is exactly `Unrepresentable`, and `std::error::Error::source` is `None`: it holds no input, no
  field name, no bound and no backend text. It says that the caller's value is outside the storage contract, so
  retrying the same value cannot succeed. A consumer matches the variant, never the message, does not reschedule that
  input, and does not infer permanence from `Backend` text or from any other variant.
- **What `Entity::validate_storage_input` refuses.** Only a `Task`; every other kind returns `Ok`.
  - `id`, `assignee` (when present), `goal_id` (when present), `created_at` and `updated_at` are at most 65,536 UTF-8
    bytes each. The unit is bytes: 32,768 two-byte characters are exactly at the bound. An empty value is valid.
  - `created_at` and `updated_at` must also be the canonical form `YYYY-MM-DDTHH:MM:SS.sssZ` (24 bytes, UTC, three
    fraction digits), from `0000-01-01T00:00:00.000Z` to `9999-12-30T22:00:00.999Z` inclusive. A string is accepted
    only if the core clock codec parses it and formats the instant back to the same bytes, so second precision, an
    offset, an expanded year, a month 13, a day that does not exist (`2026-02-30`), the next millisecond
    (`9999-12-30T22:00:01.000Z`) and `9999-12-31T23:59:59.999Z` are refused, and `2024-02-29T00:00:00.000Z` is accepted.
  - `title`, `description`, `feedback` and every other field have no new bound: text over 65,536 bytes still round
    trips (goal decision 7, R97).
- **What `Caller::validate_context_provenance` refuses.** The identity of an `Owner`, a `Worker` or a `Task` principal,
  and the `run` of a `Task` principal, over 65,536 UTF-8 bytes. The `task`, `lineage` and `epoch` of a `Task` principal
  are not persisted as Context provenance and are not checked. The check runs on `create` of a `Context` entity only.
  `update` never consults the caller for it, so an update keeps the persisted provenance as stored, whoever makes it
  and however long that caller's identity is. This check validates a value that is about to be stored; it grants no
  authority and does not replace the dispatcher's authorization (R132).
- **Where the memory and file references apply them.** `create` runs `validate_storage_input` for every kind, then
  `validate_context_provenance` for a Context, after the `AlreadyExists` and `IdAlias` checks and before the position is
  taken. `update` runs `validate_storage_input` after the stale-revision check and before the revision is advanced.
  `delete` and `move_to_end` take no entity and have no new refusal.
- **A refusal changes nothing.** The row, its revision and its position are as they were, and a refused `create` takes
  no position: the next `create` gets the position after the last stored one. Inside a unit of work the callback sees
  the error and may catch it; the refused operation wrote nothing, and other work in that unit commits as usual. When
  the callback returns the error, the whole unit rolls back, as for any other error.
- **SQLite.** Both public converters, `port` in `sqlite/storage/mod.rs` and `port` in `sqlite/entity_router.rs`, map
  `SqliteError::Unrepresentable(_)` to `StoreError::Unrepresentable` and drop its text. The mapping runs after the
  failure state has observed the native error, and that classifier treats `Unrepresentable` as an ordinary class
  that latches nothing (`sqlite/writer/failure.rs`), so a refusal does not retire the writer. Every other arm is as it
  was: a `SqliteError::Store` passes through, and any other native error becomes `StoreError::Backend` with a fixed
  message. **The mapping is wider than the reference adapters' checks:** it covers every native `Unrepresentable`,
  which also arises for entity encodings of the other families, for a message outside the schema's bounds on write, for
  a retry diagnostic whose stored document is over its bound (issue 546; the format of "Approved for issue 546" below
  removed that cause on SQLite), for cursor shapes, and for the identity of a claimed Run (below, and "Added for issue
  441 (ADR 0020 decision 10)"). Parity of the three adapters is stated and tested for the Task and Context rules above
  and for the identity of a Run that `allocate_claimed_run` made, and for nothing else.
- **Faults and damaged data stay distinct.** A fault of the backend is `Backend(orch_core::Error)`: an I/O failure of
  the file reference is `Backend(Error::Io)`, a statement failure on SQLite is `Backend` with the message `SQLite storage
  operation failed` and latches nothing, and a retry of the same call after the fault clears succeeds. Persisted data
  that does not decode is not an input refusal: the file reference answers `Backend(Error::Serde)` and leaves the
  document unchanged, and SQLite's stored-data damage is the fatal logical-corruption cause that fails the writer and
  answers `Backend` with the message `storage_unavailable`.
- **Approved AP5 amendment (proposed behavior).** [ADR 0036](decisions/0036-retained-storage-diagnostics.md)
  permits the `storage_unavailable: ` prefix and the
  [canonical failure detail](internal/retained-storage-diagnostics.md#message-format) only in the retained
  result converter for a structured failure backed by a genuine typed writer reply. The shared converter,
  availability check, submission refusal and lost-reply fallback retain their existing bare storage-unavailable
  text. The retained outcome supplies execution independently. Runtime proof is pending.
- **Not part of this record.** The identity of a claimed Run is not covered by decision 8's rules: a Run update that
  changes `task_id` or `agent_id` of a persisted claim is refused by SQLite's native guard (`Unrepresentable`, "claimed
  run identity"), and decision 8's change did not add the guard to the references. Decision 10 adds it, for a Run that
  `allocate_claimed_run` made, and the parity of that case is recorded in "Added for issue 441 (ADR 0020 decision 10)"
  below.
- **Task refusal order (issue 545, ADR 0020 decision 8).** All three adapters check the stored row and expected
  revision, then validate the caller's Task, then increment the revision. At the ceiling (`u64::MAX` for the
  references and `i64::MAX` for SQLite), a stale revision is `StaleRevision`. With a matching revision, an
  invalid value is `Unrepresentable` and a valid one is `CounterExhausted`. The `create` precedence of
  `AlreadyExists` and `IdAlias` over `Unrepresentable`, and SQLite's detection of a damaged counter during lookup,
  are verified from code. For other families, the existing precedence of `AlreadyExists` and `IdAlias` on
  `create`, and of a stale revision on `update` away from the ceiling, applies when a representability refusal
  also applies. The contract specifies no ceiling order for another family. The bound constants are duplicated
  between `orch-core` and the SQLite codec (issue 544).

#### Added for issue 441 (ADR 0020 decision 10)

One required method and one type are added to `orch_core::store::leases` by the change that carries this record. It is
the lead's decision of 28 November 2026 (option A). Nothing else changes: `claim_lease`, `renew_lease`,
`release_lease`, the reads and `ClaimOutcome` keep their signatures and contracts, and an ordinary `create` of a Run
still leaves the claim tuple absent. Nothing in the daemon or the engine calls the method: `claim_v2` still calls
`claim_lease` and an ordinary `create`, and moving it is T12's. A caller that implements `LeaseWrite` must add the
method. On the base the three implementers are the memory fake (`store/fake.rs`), the file reference
(`orch-infra/src/storage/v2.rs`) and SQLite's `Unit` (`sqlite/storage/ports.rs`).

```rust
// store::leases
pub enum ClaimedRunOutcome {                  // Debug, Clone, PartialEq
    Granted { lease: Lease, record: Record }, // the lease granted and the Run created
    Held(Lease),                              // the conflicting lease; nothing changed
}
pub trait LeaseWrite {
    fn allocate_claimed_run(&mut self, run: orch_domain::Run, now_ms: i64) -> Result<ClaimedRunOutcome>;
    /* claim_lease, renew_lease, release_lease, get_lease, get_agent_lease, list_leases: unchanged */
}
```

- **What a grant does.** The project and the principal come from the unit of work, and the task, the agent and the run
  identifiers from the `Run` (`task_id`, `agent_id`, `id`). The operation claims the lease as `claim_lease` does (the
  task's lease, then the agent's, then one that names this run; the same principal checks and fencing; `expires_at` is
  checked `now_ms + LEASE_MS`), creates the Run as `create` does (revision 1, next position of the family), issues
  the claim tuple `(run_no, 1, epoch, attempt_no)` from two durable per-task last-issued counters (a pristine counter
  is 0 and the first grant issues 1; `epoch` is the granted lease's, from the existing epoch allocator) and binds the
  Run's `task_id` and `agent_id`. `Run.attempt` is the caller's payload and is never read from or written to a counter.
  The caller supplies no tuple and `Run` has no field for one. The operation authorizes nothing: the dispatcher does.
- **`Held`.** The lease in the way is returned and nothing is consumed: no epoch, no counter, no Run, no position.
- **One operation, also when an error is caught.** A duplicate Run (`AlreadyExists`, as for `create`), a refused write,
  a checked overflow (`CounterExhausted`, of a counter or of `now_ms + LEASE_MS`) or a later failure restores the
  lease, the epoch, both counters, the binding, the record, its references and its position, also when the callback
  catches the error and commits other work in the same unit. A callback that returns the error rolls the unit back as
  for any other operation, and rolling back the unit of a successful grant undoes it.
- **The guard it adds.** On all three adapters an `update` of a bound Run that changes `task_id` or `agent_id` is
  `StoreError::Unrepresentable` (the payload-free variant of decision 8), leaving the row, its revision and its
  position as they were; an update that keeps both succeeds with the next revision. The binding survives the release
  of the lease and a reopen, and a successful `delete` of the Run removes it and keeps both counters. SQLite's native
  guard (`NativeError::ClaimedIdentity`) is unchanged and reads the stored tuple.
- **Damaged allocation state is not input.** A missing counter beside surviving claim history, a negative counter, a
  counter behind a surviving tuple and (on the references) a malformed binding are refused with nothing changed, as
  `StoreError::Backend` and never as `Unrepresentable`, and the operation never repairs a counter from the surviving
  rows. The refusal is an ordinary one that latches nothing, on all three adapters; the scope of the check differs, and
  the lead accepted it as built. The memory fake answers `Backend` for the allocation only, and judges the whole
  project's allocation state; the file reference answers `Backend` for every operation on that project's document,
  because it validates the allocation section when the document loads; SQLite judges the allocating task only and
  answers `Backend` with the message `SQLite storage operation failed` (a missing counter is `CounterMissing`, a
  negative one `CounterNegative`, one behind a surviving tuple `CounterBehind`, and an epoch not above a surviving
  tuple's `LeaseCorrupt`), restores the operation and does not retire the writer, so a healthy sibling task and the next
  unrelated write succeed. A malformed claim tuple on SQLite stays the fatal `EntityCorrupt` of R140 (`storage_unavailable`)
  and the native guard is unchanged. A duplicate Run beside damaged state is `Backend` on the references and
  `AlreadyExists` on SQLite, whose native create runs before its counters are bound; beside sound state all three answer
  `AlreadyExists`. The spec's "Claimed Run allocation (issue 441)" ("As built") has the evidence.
- **Not on the port.** The counters, the tuple and the binding are not readable through the port. No public operation
  seeds them: a legacy import (T21) or another verified bootstrap does it, and the tests seed each adapter through
  fixtures. The file reference's document gains a serde-defaulted `allocations` section, SQLite keeps the counters as
  rows of its `counters` table, and the memory fake keeps them in its private state. None of these is part of the
  contract.

#### Added for issue 109 (ADR 0020)

These three changes are implemented by the change that carries this record, on the memory and file references. Each is
an addition: no earlier signature changes, and nothing is removed. On `main` at `07b5f967` neither variant existed and
a retry `error` over 65,536 bytes was refused. The `test-support` fakes are not part of the contract and are not
listed.

```rust
// store::page
pub enum Filter { /* ..., */
    PendingMessages { recipient: String, now: String },    // serde kind "pending_messages"; Filter::kind() = Message
}
pub enum Sort { /* ..., */ Attempt }                       // serde "attempt"
```

- `Filter::PendingMessages { recipient, now }` selects messages with status `pending`, `to_agent_id == Some(recipient)`
  byte for byte, and `expires_at` absent or `expires_at >= now`, compared as strings. 1.0's `is_expired` is
  `expires_at < now`, so equality is pending, a broadcast (no recipient) is never pending, and an `expires_at` that is
  not a date is compared as text and never parsed. `now` is the caller's captured `Clock::now_iso()`; the port reads
  no clock and adds no validation. The filter runs before the count, the cursor and the page bound, so a page fills
  with matches and `total` counts matches. A cursor binds the recipient, `now`, the sort and the project. Order is the
  messages' default (`created_at`, `position`, id); the other sorts are those of `Filter::Messages` (`Default` and `Id`).
- `Sort::Attempt` is offered only for `Filter::Runs { task: Some(_), .. }`. It orders by `Run.attempt` numerically,
  descending, then run id bytes ascending. For `Runs` with no task, for any other family and for any other
  filter it is `InvalidPage`, before any paging work. The `Sort::Default` of a run list whose filter names a
  task (alone or beside an `agent`) is the same key (PR #225; the spec's "Run and goal default order"), so the default and
  `Attempt` list the same rows in the same order and are two sorts for a cursor. For a run list with no task,
  `Sort::Default` is `started_at` text descending, then id. The spec's earlier `run_no` is this sort: `Run` has no such
  field.
- `Retry.error` is the whole logical text. `MAX_RETRY_ERROR_BYTES` (65,536 UTF-8 bytes) is the inline
  threshold and `Retry::validate` no longer refuses longer text; the other checks stay. Longer text is published to the
  blob store before the row that carries its hash is committed, and a read returns the original text byte for byte. A
  failed publication, or a missing or corrupt blob when writing, fails the write and keeps the previous row. A
  reference that does not resolve on read is an error from `read_retry`, `read_due_retries`, `read_retries`,
  `get_retry`, `due_retries` and `list_retries` whenever the call would return that row, and never a shortened row.
  Rows, bounds, orders and first-wins handling are unchanged.
- Above one blob object the text is chunked. `DiskBlobStore` holds at most 67,108,864 bytes (64 MiB) per object, and
  that bound stays. Text of 65,537 to 67,108,864 bytes inclusive is one object named by the row's hash. Longer text keeps the SHA-256 of the whole value in the row, which no single object holds,
  plus an ordered mapping to chunk objects of at most 67,108,864 bytes each, with one entry per position (identical
  chunks repeat). A chunk may split a UTF-8 character: the joined bytes are verified against the whole-value hash
  and only then decoded. A read verifies every object and the whole value; a missing, corrupt or reordered chunk is
  an error. A write publishes every object before it commits the row and mapping together, and a failure on a later
  chunk keeps the previous row readable even if the caller catches the error and commits other work. Objects an
  interrupted write leaves follow the blob store's lifecycle. The mapping's physical encoding is the adapters'
  (`Retry`, `RetryRead` and `RetryWrite` keep the shape listed above). The reference adapters record it as
  `{sha256, chunks}`: the file reference's retry row holds an inline string, `{"sha256": H}` for one object, or
  `{"sha256": H, "chunks": [...]}` above 67,108,864 bytes (hashes are 64 lower-case hex digits, and chunks are cut at
  67,108,864 bytes); a stored mapping with any other field is refused when the document loads. No public type carries it, so this record has no new type to list; the types that hold it are
  private to each adapter, and T10 may choose another encoding that holds the same facts.

#### Added for the bounded retry read (ADR 0020 decision 9)

One trait, one supertrait edge, one error enum, one constant and a small set of types and helpers in
`orch_core::store::retries::stream` (a public module of `store::retries`), plus one trait and three defaulted methods
in `orch_core::store::blob`. They are additive: no earlier method signature changes, `RetryRead` keeps the six reads
listed above, and nothing is removed. One edge is not additive for an implementor of `ReadSnapshot`: it now has
`RetryTextRead` as a supertrait, so every implementation must provide the stream (the memory fake, the file reference
and SQLite do). The `test-support` fakes are not part of the contract and are not listed, except the two
`test-support` methods named below. Signatures read at commit `bdf99d96c` (tree `9c41bb6f`), which carries the three adapters
and the SQLite disk-fault observation described under "Errors on a stored object"; none of the signatures below differs from the
earlier integration commit `b85df7a1a`, because the repair added crate-private items only.

```rust
// store::retries::stream
pub const RETRY_STREAM_WINDOW_BYTES: usize = 65_536;         // the most bytes one sink callback receives

#[derive(Debug, thiserror::Error)]
pub enum RetryStreamError {                                   // every message is content-free
    Resource,                                                 // admission or allocation refused; never damage
    Cancelled,
    Corrupt,                                                  // stored text failed verification
    Store(StoreError),                                        // #[error(transparent)] #[from]; any ordinary store failure
}
pub type Result<T> = std::result::Result<T, RetryStreamError>;

#[derive(Debug, Clone, Copy)]
pub struct RetryTextRow<'a> { pub task: &'a str, pub attempt: u32, pub due_at: i64, pub bytes: u64 }  // bytes = logical UTF-8 length
pub trait RetryTextSink: Send + 'static {                     // called on the adapter's blocking boundary only
    fn begin(&mut self, row: RetryTextRow<'_>, admission: &RetryStreamAdmission) -> Result<()>;
    fn write(&mut self, bytes: &[u8], admission: &RetryStreamAdmission) -> Result<()>;   // <= RETRY_STREAM_WINDOW_BYTES; may split a UTF-8 character
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryTextPage { pub rows: usize, pub bytes: u64, pub next: Option<RetryCursor> }  // returned only after everything verified
#[async_trait]
pub trait RetryTextRead: Send + Sync {
    async fn read_retry_text(&self, after: Option<&RetryCursor>, limit: usize,
                             sink: Box<dyn RetryTextSink>, cancellation: CancellationToken) -> Result<RetryTextPage>;
}

#[derive(Clone)] pub struct RetryStreamAdmission(/* private */);   // clones share one counter
impl RetryStreamAdmission {
    pub fn new(bytes: usize) -> Self;
    pub fn reserve(&self, bytes: usize) -> Result<RetryStreamPermit>;     // checked; refusal is Resource and leaves no charge
    pub fn buffer(&self, bytes: usize) -> Result<RetryStreamBuffer>;      // fallible allocation; charges the Vec's real capacity
    #[cfg(any(test, feature = "test-support"))] pub fn used_bytes(&self) -> usize;            // fixture introspection
    #[cfg(any(test, feature = "test-support"))] pub fn fail_next_buffer_allocation(&self);    // the next `buffer` returns Resource
}
impl Default for RetryStreamAdmission { /* new(64 * 1024 * 1024) = 67,108,864 bytes */ }
pub struct RetryStreamPermit(/* private */);                  // not Clone; releases its bytes once, on drop
pub struct RetryStreamBuffer(/* private */);                  // fixed length; holds its charge until dropped
impl RetryStreamBuffer { pub fn as_mut_slice(&mut self) -> &mut [u8]; }

// Helpers the three adapters share (public so each adapter crate can call them)
pub fn copy_text(value: &str) -> Result<String>;              // fallible copy; the caller has charged its capacity
pub fn check_cancel(token: &CancellationToken) -> Result<()>; // Cancelled when the token has fired
pub struct RetryStreamSelection<'a> { pub keys: Vec<(&'a str, i64)>, pub more: bool, /* private permit */ }
pub fn select_retry_keys<'a>(rows: impl Iterator<Item = (&'a str, i64)>, after: Option<&RetryCursor>, limit: usize,
        admission: &RetryStreamAdmission, cancel: &CancellationToken) -> Result<RetryStreamSelection<'a>>;
#[derive(Default)] pub struct RetryStreamUtf8 { /* four carried bytes */ }
impl RetryStreamUtf8 { pub fn feed(&mut self, bytes: &[u8]) -> Result<()>; pub fn finish(&self) -> Result<()>; }
pub fn verify_retry_objects<'a, B: BlobStore + ?Sized>(store: &B, whole: &str,
        objects: impl Iterator<Item = (&'a str, u64)> + Clone, expected: u64, window: &mut [u8],
        cancel: &CancellationToken, consume: &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<()>;
// built for issue 546 (see "Approved for issue 546" below): the same check over a fallible pull cursor
pub fn verify_retry_object_stream<B: BlobStore + ?Sized>(store: &B, whole: &str,
        next: &mut dyn FnMut() -> Result<Option<(B::Hash, u64)>>, expected: u64, window: &mut [u8],
        cancel: &CancellationToken, consume: &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<()>;

// store (ReadSnapshot gains one supertrait; the order below is the declaration order)
pub trait ReadSnapshot: retries::stream::RetryTextRead + AttentionRead + EventRead + IntentRead + LeaseRead
    + RetryRead + Send + Sync { .. }

// store::blob (additive: three provided methods and one trait; `put`, `get`, `remove` and `Hash`/`Error` are unchanged)
pub trait BlobStreamHasher { fn update(&mut self, bytes: &[u8]); fn matches(&self, expected: &str) -> bool; }
pub trait BlobStore: Send + Sync {
    // ... Hash, Error, put, get, remove as listed in section 2 ...
    fn stream_len(&self, hash: &Self::Hash) -> retries::stream::Result<u64> { /* unsupported */ }
    fn read_windowed(&self, hash: &Self::Hash, window: &mut [u8], cancel: &CancellationToken,
                     consume: &mut dyn FnMut(&[u8]) -> retries::stream::Result<()>) -> retries::stream::Result<()> { /* unsupported */ }
    fn with_stream_hasher(&self, work: &mut dyn FnMut(&mut dyn BlobStreamHasher) -> retries::stream::Result<()>)
        -> retries::stream::Result<()> { /* unsupported */ }
}
```

- **Selection.** `read_retry_text(after, limit, ..)` selects the rows, the order and the cursor that
  `RetryRead::read_retries(after, limit)` selects from the same snapshot: earliest deadline first, ties by task id as
  UTF-8 bytes, `limit` in 1..=1,000, `next` exactly when a row follows. A row it does not select is not read; the row
  that decides `next` is looked at only far enough to know that it exists.
- **Provisional output.** `begin` and `write` receive bytes that are provisional until the call returns
  `Ok(RetryTextPage)`, including bytes of rows before one that fails. On any `Err`, on cancellation and on a dropped
  future the caller discards every byte of the page and keeps its cursor. There is no end-of-row callback and none is
  needed: `begin` carries the row's declared length (`RetryTextRow::bytes`), and the page result is provisional as a
  whole. `rows` is the number of rows delivered, `bytes` the checked sum of their logical lengths and `next` the page's
  next cursor.
- **Bytes, not `str`.** A window can end inside a UTF-8 character. The adapter validates UTF-8 across windows and
  objects; the sink must not assume a window is valid text.
- **Admission.** Each adapter owns one `RetryStreamAdmission` and keeps it across snapshots and concurrent reads;
  a call cannot supply its own. Each adapter creates it with `Default`, so the capacity of the counter is 64 MiB
  (67,108,864 bytes) per adapter instance, shared by every read on it; no setting changes it, and it is a bound on live
  working memory, never on the length of a text. It charges the live windows, selected-row metadata and the bytes a sink
  retains, and the adapter passes the same counter to both callbacks; a sink that retains bytes allocates them with
  `buffer`, or holds a `reserve` permit for as long as it holds the bytes. `buffer` charges the capacity the allocator
  returned, which can exceed the request. The counter does not cover allocator bookkeeping, what the database or the
  existing snapshots already hold, or the control allocations of a call, and the `Arc` of `new` is not allocated
  fallibly. It is a count of charged payload bytes, not process memory (RSS).
- **Recovering from `Resource` (issue 554).** `Resource` says that this call's working memory was refused, never that the
  text is damaged, and an adapter may refuse a `limit` that another serves: SQLite charges each selected row eight times
  its encoded document plus its task key plus 4,096 bytes, so 1,000 inline rows of 65,536 bytes are refused there (the
  reviewed probe: limit 126 served, 128, 200 and 1,000 refused) and served by the file reference. The admission is
  unchanged and the port never retries. A consumer recovers as the spec's "Recovering from `Resource`" and ADR 0020
  decision 9 state: only `Resource` permits another call, with `floor(limit / 2)`, on the same snapshot and with the
  unchanged `after` cursor, with a fresh provisional sink; it discards the whole failed page; it does not sleep, wait,
  reopen the snapshot, reset the counter or advance the cursor; a `Resource` at a limit of 1 is terminal (at most
  `1 + floor(log2(limit))` calls, 10 for 1,000) and is returned as `Resource`; every other error, `Cancelled` included,
  propagates at once; and it acts or advances only after `Ok(RetryTextPage)`. `Resource` itself does not retire a snapshot;
  the existing retirement rules still apply (expiry, a panic of the read operation, a fresh fatal or native SQL error, and
  a disk fault, below), and a later call on a retired snapshot fails with `Store(Backend)`. The signatures above do not
  change. The producer's public matrix shows the policy on a test-side loop on all four registrations
  (`all_adapters_limit_1000_large_inline_bounded_resource_recovery`: 1,001 inline rows; at `e05b4d0a7` on Linux SQLite was observed to serve a page of 125, which the test does not assert;
  `all_adapters_resource_recovery_discards_provisional_page_and_stops_at_one`: a sink `Resource` after bytes, 8 then 4, and
  a terminal `Resource` at limit 1 after 1,000 down to 1). No production consumer implements the policy yet, and the
  consumer's own proof and the controller's acceptance are owed.
- **Cancellation.** The adapter derives a child token of `cancellation`, holds its drop guard for the whole await,
  checks it before every read, before every callback and before it returns success, and keeps the snapshot and the
  admission charged until its worker has exited. A latched sink error is never turned into success.
- **Blob capability and refusal.** The three `BlobStore` methods have provided bodies that return
  `RetryStreamError::Store(StoreError::Backend(..))` whose message is `blob store does not support bounded streaming`.
  A store that implements only `put`, `get` and `remove` therefore compiles unchanged and refuses the stream; the stream
  never falls back to the whole `get`. `stream_len` must not fetch payload. `read_windowed` fills the caller's admitted
  window (1 to 65,536 bytes), checks cancellation before every read, before every callback and before it returns, and
  verifies the object's hash and length at its end. `with_stream_hasher` lends stack-owned incremental state for the
  whole-value hash, so no boxed hasher and no whole-value buffer is allocated. `orch_infra::blob::DiskBlobStore`
  implements all three; the memory fake in its disk-backed form calls whichever store it was given, so with a `DiskBlobStore`
it reads through that one.
- **Errors on a stored object.** With `DiskBlobStore`, a selected object that is missing, is a symbolic link, is not a
  regular file, has the wrong length or has the wrong hash is `Corrupt`; any other I/O error on it is
  `Store(Backend)` whose text is the constant `retry object access failed`. Neither carries a path, a hash or text.
  That is the disk helper's own error, and the file reference and the disk-backed fake return it as it is. On SQLite the
  same I/O error is also an observation of the snapshot's reader, and the reply the caller sees differs (no signature
  changes):
  - *A native I/O fault on a stored object* (any I/O kind except `NotFound`, which is `Corrupt`, raised while the bounded
    read opens the object, asks for its length or reads a window) is raised to the snapshot as a SQLite I/O error. The
    snapshot classifies it with the failure policy of the legacy retry reads (an ordinary, transient class that latches
    nothing), retires that snapshot's reader connection and answers the call with `Store(Backend)` whose text is the
    snapshot's ordinary retired-reader text, `SQLite storage operation failed`; if a fatal observation was made since the
    snapshot was requested the text is `storage_unavailable` instead. The disk helper's text above is replaced, not
    passed on. A later call on that snapshot is refused with `Store(Backend)` text `snapshot_expired`, the text of a snapshot
    whose worker has left. A snapshot taken after the fault clears reads the page.
  - *A sink's own error* is returned to the caller as the sink made it, including a `Store(Backend)` of the same class as
    a disk fault. It does not retire the snapshot, and the next read on that snapshot succeeds.
  - The origin is recorded privately and only at the disk operation, for one selected row's operation; the public error
    alone cannot tell the two apart. Cancellation, `Resource`, the `Corrupt` cases and interrupted-read retries are not
    observed and do not retire the snapshot.
  The test that shows reader retirement, recovery on a fresh snapshot and reuse after a sink error asserts the class of
  each error (`Store`) and the sequence of outcomes; the literal texts above are established by the source and by a one-off
  probe recorded in the plan's "Bounded retry text read", not by an assertion of that test.
- **Compatibility.** The whole-value reads of `RetryRead` and `RetryWrite` keep their signatures, orders and errors. The
  trait does not change what is stored: a row is the version-1 document and the chunk mapping of ADR 0020 decision 4.
  No format, schema or setting changes by this trait. (The physical layout of a retry's chunk list on SQLite is
  decided apart, by ADR 0020 decision 11: see "Approved for issue 546".)

Implemented by: `orch_core::store::fake::FakeStorage` (the logical form and the form with a retry blob store), the
`orch_infra::storage::v2::FileStorage` reference and `orch_infra::sqlite::SqliteStorage`, each on its `ReadSnapshot`
type. No production caller exists; the plan's "Bounded retry text read" records what evidence exists and what releases
the first read.

#### Approved for issue 546 (ADR 0020 decision 11): built by PR #578

**Status: approved by the lead on 2026-11-29 and built by PR #578 (migration 007), on `main` `aa7cb89c1`.**
The signature below is read from the PR's code (`crates/orch-core/src/store/retries/stream.rs`, a `pub fn` of the public
module `orch_core::store::retries::stream`); at `main` `55cc79e06` the function did not exist. `verify_retry_objects`
keeps its signature and is now a wrapper over it. Its tests are the 14 of `stream/pull_tests.rs`, and the SQLite
adapter's use of it is carried by `sqlite_cursor_interrupt_is_latched_as_native_sql_after_pull_verification` (plan,
"Where each vector is carried"). An independent code review passed with conditions on 2026-11-29, and hosted CI on the actual
merge is required before landing. The daemon does not use the SQLite adapter that calls the function.

```rust
// orch_core::store::retries::stream: additive; no existing item changes
pub fn verify_retry_object_stream<B: BlobStore + ?Sized>(
    store: &B, whole: &str,
    next: &mut dyn FnMut() -> Result<Option<(B::Hash, u64)>>,   // a fallible cursor: Ok(None) ends the list
    expected: u64, window: &mut [u8], cancel: &CancellationToken,
    consume: &mut dyn FnMut(&[u8]) -> Result<()>,
) -> Result<()>;
```

- **Why.** `verify_retry_objects` takes `objects: impl Iterator<Item = (&'a str, u64)> + Clone`, which a database cursor
  cannot satisfy without holding every hash in memory. That would bring a `Resource` that depends on the size of the
  text back to the bounded read of the SQLite retry format (spec, "Retry diagnostic format v2 (SQLite, issue 546)").
- **One verifier.** `verify_retry_objects` keeps its signature above and becomes a wrapper over the new function, so
  there is one verification. Native cursor failures, cancellation, a sink's failure, the incremental UTF-8 check and the
  check of the whole value's hash and length are preserved: success needs the last of them.
- **The cursor.** `next` yields the objects in list order, one per occurrence with repeats included. The SQLite adapter's
  `next` steps its row cursor; a statement failure is latched beside the disk observation that `ObservedRetryDisk` keeps
  and is returned as the native error after the call, so the public error stays as decision 9 defines it.
- **No other item changes.** No port trait, method, error variant, constant or admission rule is added or changed. The
  memory fake and the file reference are untouched.

#### Added for R126, R127 and R137: the write-ahead-log port (T15 prerequisite)

**Approval: owner, 2026-12-22, E448.** The owner approved this port, this entry and the SQLite implementation as
inactive code, under ADR 0017 decisions 3 and 23. The approval does not cover running the maintenance job, a timer,
production registration, activation or the migration that would store the job's due time. A further method on this or
another frozen trait needs a new owner decision.

**Result shape: 2026-12-22, E450, within the E448 approval.** The result of a successful call gains one closed value,
`extent`: the approved operation reports "everything copied" and "part of it" (R137), and the two frame counts alone
cannot tell them apart when commits arrive during the call. No method is added.

A separate port, so that the maintenance job can hold it without naming a backend. It is not a supertrait of `Storage`
and changes no existing item. It reports facts; scheduling, the names of a call's outcome, the timer and the reports are
the job's.

```rust
// orch_core::store::wal
pub struct WalFrames { pub log: u64, pub copied: u64 }
pub struct WalBacklog { pub bytes: Option<u64>, pub oldest_read: Option<Duration> }
pub enum CheckpointExtent { Complete, Remaining, Uncertain }
pub struct CheckpointFacts {
    pub before: Option<WalFrames>, pub after: WalFrames, pub extent: CheckpointExtent,
    pub oldest_read: Option<Duration>, pub interrupted_reads: usize,
}
pub enum CheckpointCall { Succeeded(CheckpointFacts), Busy, Failed }

pub trait WalStore: Send + Sync {        // #[async_trait]; both default to Unrepresentable
    fn wal_backlog(&self, caller: Caller) -> Result<WalBacklog>;
    async fn checkpoint_wal(&self, caller: Caller) -> Result<CheckpointCall>;
}
```

- **Callers.** Only an `Owner` principal is served; any other is refused with `Unrepresentable`. The log belongs to the
  whole database, so the caller's project selects nothing.
- **Backlog.** Frames not yet copied, times the page size, from the writer's commit callback and each checkpoint's result.
  No checkpoint is run to learn it and no file is read. Where the log's generation cannot be told it is the larger count.
  `None` means that nothing has reported since open. It still answers after storage has failed, and not after close.
- **One call.** A passive checkpoint on its own connection, followed by the R127 reader interruption. Calls are
  serialized. Admission is checked after acquiring the checkpoint slot and again after connection setup and the
  page-size query, immediately before starting PASSIVE. A close or fatal latch seen by either check refuses the call.
  The final check is the admission boundary. A later close or latch does not cancel already admitted work. The call
  keeps its data-directory guard through completion and observes any fatal result (R140) before releasing the slot.
- **Refusals and failures.** Admission refusals (close, a latched storage failure or a memory limit) return `Err`
  before PASSIVE. `SQLITE_BUSY` and `SQLITE_LOCKED` return `Busy`, including during setup. Other setup or checkpoint
  failures, and results without frame counts, return `Failed`. A setup failure can therefore return `Busy` or `Failed`
  without reaching PASSIVE. Neither outcome advances the R137 timer.
- **What is left.** `extent` is settled when the result is captured and counts the commits published by then.
  `Complete`: no frame was left. `Remaining`: frames were left, held back by a read or committed while the call ran.
  `Uncertain`: it cannot be told, because the writer was writing or the log may have started again during the call.
  Only `Complete` says that everything was copied, so `after.copied == after.log` alone says nothing of the kind.
- **Reads.** An `Uncertain` call interrupts no read. A read that holds back every frame while the writer keeps writing
  is interrupted by the first call that no write overlaps.
- **Credit.** `before` is present only when it is of the same generation as `after` and `extent` is not `Uncertain`. When
  it is `None` the frames copied by the call are unknown and none may be credited; so it is for the first call after
  open.

Implemented by `orch_infra::sqlite::SqliteStorage`. The file reference and the memory fake do not implement it. No
production caller exists.

## 3. `orch_core::adapter`

[Amendment 6](#amendment-6--usage-from-silent-codex-records-t28) proposes a provided method for T28.
[Amendment 7](#amendment-7--model-attribution-for-opencode-terminal-items) adds one provided
method for inactive OpenCode terminal model attribution.

```rust
pub enum AgentEventKind { Output, FileChange, Command, ToolCall, Error, Done }
impl AgentEventKind { fn as_str(); fn to_run_event_type(self) -> RunEventType }  // exact mapping

pub struct AgentEvent { kind, timestamp: String, data: Value, tokens: Option<TokenUsage>, error_kind: Option<AdapterErrorKind> }
pub struct AdapterTestResult { ok: bool, version?, error?, error_kind?, details? }
pub struct ExecuteParams { prompt, system_prompt?, workspace: PathBuf, env: BTreeMap<String,String>, config: AgentConfig, cancel: CancellationToken }
pub struct ExecuteHandle { pid: u32, events: BoxStream<'static, Result<AgentEvent, AdapterError>> }
pub struct AdapterError { message: String, kind: AdapterErrorKind, exit_code: Option<i32> }

pub trait Adapter {
    fn kind(&self) -> &'static str;
    async fn test(&self) -> AdapterTestResult;
    fn execute(&self, ExecuteParams) -> Result<ExecuteHandle, AdapterError>;   // NOT async
    async fn stop(&self, pid: u32) -> Result<()>;
}

pub struct AdapterRegistry;                    // Default + Clone
impl AdapterRegistry {
    fn register(&mut self, Arc<dyn Adapter>);  // replaces by kind, keeps position
    fn get(&self, &str) -> Option<&Arc<dyn Adapter>>;
    fn require(&self, &str) -> Result<&Arc<dyn Adapter>, DomainError>;
    fn has(&self, &str) -> bool;
    fn list(&self) -> Vec<&Arc<dyn Adapter>>;  // registration order (exact)
    fn kinds(&self) -> Vec<&'static str>;      // registration order (exact)
    fn len(&self) -> usize;  fn is_empty(&self) -> bool;
}
```

`execute` is sync on purpose: the orchestrator needs the PID to write
`state.running` before it consumes events, and the lifecycle listeners must be
attached before the stream is polled. Stream errors are `Err` **items**, so the
distinction between "an `error` event occurred" (continue) and "the
generator threw" (run failed) is kept — the thrown case is one `Err` item
followed by the end of the stream.

## 4. `orch_core::process`

```rust
pub enum Signal { Term, Kill, Int, Hup }
pub enum StdioMode { Ignore, Pipe }              // Ignore is the default
pub struct SpawnOptions { cwd: PathBuf, env: BTreeMap<String,String>, stdin: StdioMode,
                          inherit_env: EnvInheritance }  // filter on the inherited environment
pub struct ExitOutcome { code: Option<i32>, signal: Option<i32> }  // fn success(); fn is_affirmed() (ADR 0030)
pub struct ExitSignal;                           // Clone; fn wait().await, fn try_get()
pub struct ExitNotifier;                         // fn notify(ExitOutcome) — first call wins
impl ExitSignal { fn channel() -> (ExitNotifier, ExitSignal); fn resolved(ExitOutcome) -> ExitSignal }
// ADR 0030: additive, owner-only signalling of an unreaped child
impl ExitSignal { fn owned_channel() -> (ChildOwner, ExitSignal);
                  fn state(&self) -> ExitState;                       // Pending | Published(ExitOutcome) | Lost
                  fn signal_group(&self, Signal) -> PendingSignal }   // asks the owner; never signals by pid
pub struct ChildOwner;                           // fn next_request().await -> Option<SignalRequest>; fn notify(ExitOutcome)
pub struct SignalRequest;                        // fn signal() -> Signal; fn answer(GroupSignal)
pub struct PendingSignal;                        // fn outcome().await -> GroupSignal
pub enum GroupSignal { Delivered, Failed, Reaped, Unowned }
pub enum ExitState { Pending, Published(ExitOutcome), Lost }
pub type ChildReader = Box<dyn AsyncRead + Send + Unpin>;    // Amendment 1
pub type ChildWriter = Box<dyn AsyncWrite + Send + Unpin>;   // Amendment 1
pub struct SpawnedChild { pid: u32, stdout: Option<ChildReader>,
                          stderr: Option<ChildReader>, stdin: Option<ChildWriter>,
                          exit: ExitSignal }
impl SpawnedChild { fn from_tokio(pid, stdout, stderr, stdin, exit) -> SpawnedChild }
pub enum WorkspaceTool { Git, Rsync }            // ADR 0029

pub trait ProcessManager {
    fn is_alive(&self, pid: u32) -> bool;
    fn kill(&self, pid: u32, signal: Signal);
    async fn kill_with_grace(&self, pid: u32, grace: Duration);
    fn spawn(&self, command: &str, args: &[String], opts: SpawnOptions) -> Result<SpawnedChild>;
    // ADR 0029: provided; the default refuses and creates no child
    fn spawn_workspace_tool(&self, tool: WorkspaceTool, args: &[String], opts: SpawnOptions)
        -> Result<SpawnedChild>;
}

pub const DEFAULT_KILL_GRACE: Duration;   // 10 s
pub const KILL_POLL_INTERVAL: Duration;   // 200 ms
```

`stdout`/`stderr`/`stdin` are **boxed trait objects** (Amendment 1).
`SpawnedChild::from_tokio` wraps the real `tokio::process::Child*` handles, so
a real implementation is a one-line change from the original shape.

`spawn` does **not** handle cancellation — see the spec issue below.

`spawn` starts the child at once and takes its working directory as a `PathBuf`. The held start that T12 needs, and the
identity of a process that survives a restart, are a companion port,
[Amendment 5](#amendment-5--a-held-process-port-beside-processmanager-t12); the first four methods above stay as they are
until T24.

`spawn_workspace_tool` is the fifth method, added by
[ADR 0029](decisions/0029-workspace-tool-launch-on-process-manager.md) for the workspace code alone. Its provided body
refuses with `Err` (`workspace tool launch unsupported`) before any child exists and never forwards to `spawn`, so every
other implementation, `FakeProcessManager` included, compiles unchanged and refuses. Only `SystemProcessManager` and
`SnapshotEnvProcessManager` override it, and only on Linux. They pick `/usr/bin/git` or `/usr/bin/rsync`, take the
caller's arguments as separate argv entries, and after every environment layer replace the child's environment with
exactly `PATH=/usr/bin:/bin`, `LANG=C`, `LC_ALL=C`, `GIT_CONFIG_NOSYSTEM=1`, `GIT_CONFIG_SYSTEM=/dev/null` and
`GIT_CONFIG_GLOBAL=/dev/null`. Each uses the same gate, work lease (where it has one), process group and supervision as
its own `spawn`, and the child enters `opts.cwd` by path. Adapters and agent launches never call it.

`ExitSignal` gained owner-only signalling of an unreaped child in
[ADR 0030](decisions/0030-exit-signal-owner-only-group-signal.md), additive and with every existing method unchanged
(`channel`, `resolved`, `wait`, `try_get`, `ExitNotifier`, `SpawnedChild` and all five `ProcessManager` methods).
`owned_channel` makes a channel whose owner, the one task that holds and reaps the child, also receives requests.
`signal_group` never signals by pid or group id: it asks the owner, which signals the child's group only in the poll
in which it finds the child unreaped, so the id cannot have been reused, and answers `Delivered`, `Failed`, `Reaped`
or `Unowned`. `Delivered` means a signal was sent: to the child's group, or, when the group signal failed and the
signal is `Kill`, to the child alone through the owner's handle. It does not say which, and it never says that every
member received the signal or has exited. An exit signal without an owner (`channel`, `resolved`, or a dropped owner)
sends nothing: an affirmed published exit (`ExitOutcome::is_affirmed`, an exit code or a terminating signal) answers
`Reaped`, and anything else, including an unaffirmed `resolved` outcome, answers `Unowned`. `state` reads the evidence
without waiting and is a snapshot, never authority to signal; a notifier dropped without publishing is `Lost`, never
`Pending`. Settlement is separate from the answer: a tool is settled only by an affirmed exit of its leader and
independent proof that its group has no members, and `Delivered` supplies neither.

In production, `SystemProcessManager` and `SnapshotEnvProcessManager` create every child they spawn, ordinary children
included, with `owned_channel` and reap it through the owner; `kill` and `kill_with_grace` stay pid-keyed and are the
only way an ordinary child is signalled. A workspace tool is to be cancelled and shut down only through
`signal_group`. No production code calls `signal_group` or `state` yet, so no caller changes; the workspace slice that
consumes them lands separately.

## 5. `orch_core::workspace`

```rust
pub struct PrepareResult { path: String, branch: Option<String> }
pub enum MergeResult { Success, Conflict { conflict_info: String } }   // fn success(), fn conflict_info()

pub trait WorkspaceManager {
    async fn prepare(&self, &Task, &Agent, &OrchestratorConfig) -> Result<PrepareResult>;
    async fn merge_back(&self, branch: &str) -> Result<MergeResult>;
    async fn cleanup(&self, task_id: &str, branch: Option<&str>) -> Result<()>;
    fn validate(&self, workspace_path: &Path, project_root: &Path) -> Result<()>;   // sync
    async fn get_changed_files(&self, branch: &str) -> Result<Vec<String>>;
}
```

These five methods take a branch or a task id as text and know nothing of who is asking. They are the v1 port and stay
as they are until the file daemon goes (T24). The task-aware companion that T12 uses is
[Amendment 4](#amendment-4--a-task-aware-workspace-port-beside-workspacemanager-t12).

## 6. `orch_core::template`

```rust
pub trait TemplateEngine {
    async fn render(&self, template: &str, context: &PromptContext) -> Result<String>;
}

pub struct PromptContext { project, task, agent, agents, attempt: Option<i64>,
                           workspace_path, retry, feedback, shared_context, messages, goal }
// plus ProjectContext, TaskContext, AgentContext, AgentInfo, RetryContext,
// MessageContext, GoalContext, SharedContextEntry = (String, String)

pub const DEFAULT_RENDER_TIMEOUT_MS: u64 = 5_000;
pub const MAX_CONTEXT_ENTRIES: usize = 15;
```

**WP-3, read this.** `PromptContext` carries **no `skip_serializing_if`** — that
is ARCHITECTURE §4.3 mitigation 1 encoded in the type: every documented
variable is always present, and an absent optional is an explicit `nil`, which
Liquid treats exactly as liquidjs treats `undefined`. `shared_context` is an
**ordered `Vec<(String, String)>`**, which is mitigation 2: it renders
identically through `entry[0]`/`entry[1]` and pins the iteration order. Both
have tests in `template.rs`.

## 7. `orch_core::skills`

```rust
pub trait SkillLoader {
    async fn load_skills(&self, skill_names: &[String]) -> Result<String>;
    async fn list_available(&self) -> Result<Vec<String>>;
}

pub fn is_valid_skill_name(&str) -> bool;                  // ^[a-z0-9-]+$ — traversal defence
pub fn is_mcp_skill(&str) -> bool;                         // contains ':'
pub fn format_skills_block(&[(String, String)]) -> String; // the exact output format, §9.6
```

## 8. `orch_core::clock` / `orch_core::ids`

```rust
pub trait Clock { fn now_ms(&self) -> i64; fn now_iso(&self) -> String; }
pub fn iso_from_epoch_ms(ms: i64) -> String;   // `Date.toISOString()`, verified against node

pub trait IdGenerator { fn generate(&self, prefix: &str) -> String; }
pub fn is_well_formed_id(id: &str, prefix: &str) -> bool;
pub const ID_LENGTH: usize = 7;
pub const ID_ALPHABET_LEN: usize = 64;
```

## 9. `orch_core::test_support` (feature `test-support`)

Take it as `orch-core = { workspace = true, features = ["test-support"] }` under
`[dev-dependencies]` — the skeleton manifests already do.

| Item | Notes |
|---|---|
| `make_task()`, `make_agent()`, `make_run()` | Stock defaults. Override with struct-update syntax: `Task { status: Done, ..make_task() }`. `make_agent()` is `approval_policy: auto`, `stall_timeout_ms: 300_000`. |
| `Recorder<C>` | Replaces `vi.fn()` call assertions: `calls()`, `first()`, `last()`, `len()`, `matching(pred)`, `count_matching(pred)`, `contains(&c)`, `count_of(&c)`, `clear()`. Cloning shares the log. |
| `Faults` | Replaces `mockRejectedValue`: `fail_once`, `fail_next(n, msg)`, `fail_always`, `fail_once_with(DomainError)`, `clear()`, `is_armed()`. Queued failures beat the persistent one. |
| `FakeTaskStore`, `FakeAgentStore`, `FakeRunStore`, `FakeStateStore`, `FakeConfigStore`, `FakeContextStore`, `FakeMessageStore`, `FakeGoalStore`, `FakeTeamStore`, `FakeGlobalConfigStore` | Clone on read **and** write. Public `calls` + `faults`. `seed_*`/`peek_*`/`snapshot()` do not record. `saved()`/`written()` give the write history, which is what the orchestrator tests assert on. |
| `FakeProcessManager` | pid 12345, `is_alive → true`; `set_dead(pid)`, `set_all_dead(bool)`, `with_exit(ExitOutcome)`; `killed()`, `killed_with_grace()`, `spawned()`. **Since Amendment 1 it also drives the child's streams**: `with_stdout(bytes)`, `with_stdout_lines([..])`, `with_stderr(bytes)`, `set_stdout`/`set_stderr`, and `stdin_bytes()` / `stdin_text()` / `stdin_written().await` for what the adapter wrote. `stdin` is `Some` only for `StdioMode::Pipe`, as with the real manager. |
| `FakeAdapter` | `with_events([...])`, `failing_after([...], err)`, `with_kind`, `with_pid`, `set_events`, `set_execute_error`, `set_test_result`; `execute_calls`, `stop_calls`. Helpers `output_event`, `done_event`, `error_event` build canonical `data` shapes. |
| `FakeWorkspaceManager` | `prepare → { path: "/tmp/ws" }`, `merge_back → Success`; `set_prepare_result`, `set_merge_result`, `set_changed_files`; `merged()`, `cleaned()`. |
| `FakeTemplateEngine` | Renders `"rendered prompt"`; `returning(..)`, `set_output`, `contexts()`. |
| `FakeSkillLoader` | `with_skills([(name, content)])`; applies the real rules (MCP skipped, invalid names skipped, missing skipped) and formats through `format_skills_block`. |
| `FixedClock` | Starts at `FIXED_NOW_MS` (`FIXED_NOW_ISO`); `at(ms)`, `advance_ms(delta)`, `set_ms`. |
| `SeqIdGenerator` | `tsk_0000001`, `agt_0000001`, … — one counter per prefix; `starting_at(n)`, `issued(prefix)`. |

**`build_deps` / `TestOrchestrator` are not here.** They need
`OrchestratorDeps`, which lives in `orch-engine`; compose them there from the
parts above. Per ARCHITECTURE §8.1 that builder should default
`poll_interval_ms` to `100_000` so the tick loop never self-fires and tests
drive ticks explicitly.

---

## 10. `[workspace.dependencies]` — library-first set (ARCHITECTURE §4.8)

Verified on 2026-10-13 to resolve on rustc 1.94.1 **and** to `cargo check`
clean in one graph alongside our exact pins (ratatui 0.30.2, crossterm 0.29,
tokio 1.53, liquid 0.26.11 + kstring 2.0.2, nix 0.31, serde_yaml_ng 0.10,
jiff 0.2), with a **single** ratatui and a single crossterm. Declared but
unused, so the owning package does not have to touch the root manifest.

| Crate | Version | For |
|---|---|---|
| `process-wrap` | `10` (`tokio1`) | process groups / session spawn + group kill (WP-2). Keep `nix` for `kill(pid, 0)` liveness. |
| `tui-input` | `0.15` | single-line editing: command bar, `text` wizard steps (WP-6) |
| `unicode-segmentation` | `1.13` | grapheme segmentation, replacing `Intl.Segmenter` (WP-6) |
| `unicode-width` | `0.2` | display width (WP-6) |
| `arboard` | `3.6` | clipboard (WP-3); degrade to "empty" on any failure |
| `semver` | `1.0` | version comparison in the update check (WP-5) |
| `pretty_assertions` | `1.4` | diffs in test failures (dev-only) |
| `proptest` | `1.12` | property tests, if a package wants them (dev-only) |

### `tui-textarea` is rejected — **WP-6 read this**

`tui-textarea` 0.7.0, its latest release, **hard-depends on `ratatui 0.29.0`
and `crossterm 0.28.1`**:

```
tui-textarea 0.7.0 → ratatui 0.29.0, crossterm 0.28.1, unicode-width 0.2.0
```

Adding it puts two incompatible ratatui versions in the graph (measured: the
lockfile resolves `ratatui 0.29.0` *and* `0.30.2`), and a `TextArea` from it
cannot be rendered into a 0.30 `Frame` — the widget traits are different
types. It is therefore **not** in `[workspace.dependencies]`.

`tui-input` 0.15.5 *is* ratatui-0.30 compatible (verified: single ratatui
0.30.2 in the graph) but is **single-line only**. So the multi-line `textarea`
wizard steps have no off-the-shelf option on ratatui 0.30: either wrap
`tui-input` with your own line handling, or hand-roll the editor. §4.8 says to
say which in a code comment — this is the "no maintained crate fits" case, and
it is a finding, not a licence to skip the search.

## Amendments to the frozen surface

### Amendment 1 — `SpawnedChild` stdio is boxed (WP-2)

```rust
// before
pub struct SpawnedChild { pid: u32, stdout: Option<ChildStdout>,
                          stderr: Option<ChildStderr>, stdin: Option<ChildStdin>,
                          exit: ExitSignal }
// after
pub struct SpawnedChild { pid: u32, stdout: Option<ChildReader>,
                          stderr: Option<ChildReader>, stdin: Option<ChildWriter>,
                          exit: ExitSignal }
pub type ChildReader = Box<dyn AsyncRead + Send + Unpin>;
pub type ChildWriter = Box<dyn AsyncWrite + Send + Unpin>;
```

**Why.** `tokio::process::Child{Stdout,Stderr,Stdin}` cannot be constructed
without a process, so `FakeProcessManager` could only ever return `None` for
all three. That made two things untestable with an in-memory double: every
adapter's **event stream** (the parsing is the part under test, and
`FakeAdapter` bypasses it) and the two **stdin protocols** — codex's single
write of the combined prompt, and pi's one JSONL frame with stdin left open.
WP-2 worked around it inside `orch-infra` and the adapter suites do not need
this, but WP-4's orchestrator tests do: they want a real adapter driven by a
fake process.

**What it costs.** One `Box` per pipe per spawned child, and a `Debug` impl
written by hand rather than derived. Nothing else: `AsyncRead`/`AsyncWrite`
are the only things any consumer ever used these for.

**What changes for you.** Build the struct with
`SpawnedChild::from_tokio(pid, stdout, stderr, stdin, exit)`, which takes the
concrete handles and boxes them — a `ProcessManager` implementation is a
one-line change. Anything that *reads* a pipe is unaffected. `orch-infra`'s
`spawn_child` no longer boxes anything itself, and
`orch_infra::process::{ChildReader, ChildWriter}` are re-exports of these.

**Landed** on `wp2` together with the `FakeProcessManager` scripting support
and `crates/orch-infra/tests/fake_process_manager.rs`, which is the pattern
WP-4 should copy.

### Amendment 2 — `Adapter::prepare_effort` and the eco prompt context (token eco mode)

Proposed in [ADR 0010](decisions/0010-prompt-mode-and-effort-contract.md).

```rust
// added to orch_core::adapter
pub struct EffortPreparation { config: AgentConfig, diagnostics: Vec<String> }

pub trait Adapter {
    // kind, test, execute (still NOT async), stop: unchanged
    async fn prepare_effort(&self, params: &ExecuteParams)
        -> std::result::Result<EffortPreparation, AdapterError>;  // default: identity, no I/O
}

// added to orch_core::template
pub struct PromptContext { /* … as above … */, eco: Option<EcoContext> }
// plus EcoContext, EcoRosterRow, EcoRetry, EcoGoalTasks, GoalTaskRow;
// RetryContext.source_run_id, GoalContext.task_rows, TaskContext.depends_on
```

**Why.** OpenCode needs a bounded version and help check before it may
append `#<level>` to a model, and that check spawns processes, so it cannot
run inside synchronous `execute` without hiding work in the event stream.
The eco renderer needs inputs the normal templates never see.

**Rules.** The default method clones `params.config` unchanged and returns no
diagnostics; only OpenCode overrides it. The returned config may differ from
the input only by a cleared `effort`. Callers await it before `execute` and
pass the returned config on; the engine's dispatch is the only production
caller. A hook error goes through the same cleanup as a spawn error.

**Departure from the WP-3 rule.** `PromptContext.eco` is
`#[serde(default, skip_serializing_if = "Option::is_none")]`, and the new
`source_run_id`, `task_rows` and `depends_on` fields are `#[serde(skip)]`, so
the context a normal render sees is the same as before. Every variable the
normal templates use is still always present.

### Amendment 3 — the unit of work stays on the writer's thread

Decided in [ADR 0023](decisions/0023-unit-of-work-on-the-writer-thread.md); the contract and its obligations are the
storage spec's "Amendment 3: the unit of work stays on the writer's thread".

```rust
// before: each of the seven was Send
pub trait UnitOfWork: AttentionWrite + EventWrite + IntentWrite + LeaseWrite
    + RequestKeyWrite + RetryWrite + Send { .. }
pub trait AttentionWrite:  Send { .. }
pub trait EventWrite:      Send { .. }
pub trait IntentWrite:     Send { .. }
pub trait LeaseWrite:      Send { .. }
pub trait RequestKeyWrite: Send { .. }
pub trait RetryWrite:      Send { .. }
// after: none of the seven is Send
pub trait UnitOfWork: AttentionWrite + EventWrite + IntentWrite + LeaseWrite
    + RequestKeyWrite + RetryWrite { .. }
pub trait AttentionWrite  { .. }   // likewise EventWrite, IntentWrite, LeaseWrite,
                                   // RequestKeyWrite and RetryWrite
```

**Not changed.** `WriteWork` (`Box<dyn FnOnce(&mut dyn UnitOfWork) -> Result<()> + Send + 'static>`), `Storage: Send + Sync`,
`StorageExt` (`T: Send + 'static`, `F: … + Send + 'static`), `ReadSnapshot: … + Send + Sync` and every read trait
(`AttentionRead`, `EventRead`, `IntentRead`, `LeaseRead`, `RetryRead`, `RetryTextRead`: `Send + Sync`). No method of any trait changes.
The cursor rules (spec R10, the `Cursor` row and the Task cursor exception of issue 277) are not touched.

**Why.** The SQLite adapter's unit of work borrows the writer's open transaction, which cannot be `Send` (`rusqlite`'s
`Connection` is `Send` and not `Sync`). Nothing needs a unit of work to move between threads: the callback is the owned,
`Send` part of a write, and the unit is only lent to it.

**What it costs.** `dyn UnitOfWork` is no longer `Send`, so `&mut dyn UnitOfWork` is not `Send` either, and a consumer
can never hand the unit it was lent to another thread. That is the one thing the compiler enforces about the borrowed
view. Data borrowed from the unit, such as the `&Caller` that `caller()` returns, can cross threads, so rule 2 below is
kept by review for it. The reference types `Session` and `View` stay `Send` as concrete types; a callback does not see
them.

**Rules for a callback.**

1. It is an owned `Send + 'static` closure, invoked once on the writer when admitted, never replayed, and never
   invoked when the backend refuses admission. A retry by the writer of its own `BEGIN` or `COMMIT` does not invoke it
   again (spec R128, record P); work that must be redone is a new request. The SQLite adapter's `RetainedWrite`
   (`SqliteStorage::retained_write`, outside these traits) is how a producer that kept its input submits that new
   request after a confirmed noncommit; `Storage::write` itself is one attempt and has no retry of the callback. The first
   such producer is the SQLite event producer (`sqlite/events/producer.rs`), which is outside these traits too and changes
   none of them.
2. The `&mut dyn UnitOfWork` it receives, and anything borrowed from it, is used on the thread that runs it, and not
   after it returns. No thread, task or scope receives it.
3. Its body depends on no Tokio runtime: no `Handle::current()`, no `block_on`. `oneshot::Sender::send` needs none.
4. A panic in it is contained by the SQLite adapter: the transaction rolls back, the awaiting caller observes the
   panic, the writer thread survives and latches nothing, and the next write commits. The catch surrounds the
   invocation of the callback and nothing else. A leaf's failed savepoint cleanup is not a callback panic: it is
   observed under record L, operation and cleanup separately, and raised again, and the writer ends: `WriterClosed` and
   no latch when both causes are ordinary, a latch and `storage_unavailable` when either is fatal (spec "Amendment 3",
   records N and O).

**What changes for you.** Nothing at a call site that compiled before. Code that needs `UnitOfWork: Send` stops
compiling and needs a design review, not the bound back. The workspace compile check that the PR carrying the
seven-bound diff must pass is what shows that nothing on `main` is such code. That diff is the only source change.

### Amendment 4 — a task-aware workspace port beside `WorkspaceManager` (T12)

Decided in [ADR 0017](decisions/0017-sqlite-storage.md) decision 29 and, for rules 7 to 9, decision 31; the obligations
and tests are the storage spec's R145, its "Workspace port and process entry" and its "Claiming, filling and removing a
task's directory". **Recorded before its code:** `orch-core` has none of the names below
until the T12 core slice lands, and that slice may change a spelling only by amending this entry in the same PR.

```rust
// added to orch_core::workspace; nothing existing changes
pub enum LocalWorkspace {
    /// A worktree or an isolated copy: the directory of one task.
    TaskDirectory { display_path: String, branch: Option<String>, directory: WorkspaceDirectory },
    /// Shared mode: the trusted project root. No ownership claim is made for it.
    SharedRoot { project_root: PathBuf },
}

/// Process-local and owned. Not `Clone`, not `Serialize`, closes its descriptor on drop.
pub struct WorkspaceDirectory { /* opaque to orch-core */ }
impl WorkspaceDirectory {
    pub fn new(file: File, check: impl Fn(&File) -> Result<()> + Send + Sync + 'static) -> Self; // made by infrastructure
    pub fn recheck(&self) -> Result<()>;               // repeat the exact-name and device/inode check now
    pub fn checked_file(&self) -> Result<&File>;       // recheck, then lend the held descriptor to the spawner (R145 (4))
}

pub trait TaskWorkspaceManager: Send + Sync {                       // no default method
    async fn prepare_for_task(&self, &Task, &Agent, &OrchestratorConfig) -> Result<LocalWorkspace>;
    async fn changed_files_for_task(&self, task_id: &str, recorded_branch: &str) -> Result<Vec<String>>;
    async fn merge_back_for_task(&self, task_id: &str, recorded_branch: &str) -> Result<MergeResult>;
    async fn cleanup_for_task(&self, task_id: &str, recorded_branch: Option<&str>) -> Result<()>;
}
```

**Not changed.** `WorkspaceManager` keeps its five methods, gains no method, no supertrait and no blanket
implementation. `PrepareResult` keeps its two fields and its bytes (`{"path":…}`, plus `"branch"` only when set);
`MergeResult` and the five implementations of `WorkspaceManager` in the tree compile as they did: `GitWorkspaceManager`,
`FakeWorkspaceManager`, `GatedWorkspace` (in two engine test files) and `HeldWorkspace`. `ProcessManager`,
`SpawnOptions`, `ExecuteParams` and `Adapter` are not changed by this entry: how a held directory reaches a spawned child
is [Amendment 5](#amendment-5--a-held-process-port-beside-processmanager-t12). `orch-peer`'s wire protocol and files are not
touched. `validate` has no task-aware twin: the lexical containment check it makes is replaced, for a task's directory,
by the checks below.

**Why.** `merge_back(branch)` and `get_changed_files(branch)` receive a branch and nothing else. Both callers (the
collect path in `orchestrator/collect.rs` and the daemon's completion in `orchestrator/daemon/completion.rs`) hold the task
id and the proof's stored branch, and pass only the branch. A well-formed branch of task B and one of task A cannot be told
apart there, and parsing the id out of the branch validates a value against itself. A cache filled by `prepare` cannot carry
the id across a restart. `PrepareResult` is two strings, so nothing that was verified at prepare time reaches the process
that is spawned in the directory later.

**Rules.**

1. The task id is an argument of its own, taken from the run or lease that the engine has bound to the call, never from the
   branch, the proof, a stored path or a title. The engine refuses a recorded branch whose task segment is not that id before
   it calls the port; the port refuses it again, because it cannot trust its caller. The whole branch is checked: `orchestry/<task id>/`,
   then 1 to 40 characters of `a-z 0-9 -` or the id again (the fallback slug).
2. No method of the companion has a default body. A forward to a `WorkspaceManager` method is written by the implementor,
   after its own ownership checks, and is never inherited: a type that implements both traits shares nothing between
   them by default.
3. A refusal is `Err` (kind `workspace`), never `MergeResult::Conflict` and never an empty list, and it happens before any
   diff, merge, branch deletion or spawn. Failures that are not refusals keep their v1 answers: a `git merge` that fails is
   still a `Conflict` (and `merge --abort` runs only when git reported a conflict), and a `git diff` that fails is still an
   empty list.
4. `WorkspaceDirectory` is created by `prepare_for_task`, held by the engine until the held process exists (spec R96) and
   dropped on success, refusal, cancellation and failure to spawn. Its descriptor stays in the daemon process: no child
   inherits it, and no log, event or message carries it. It is never stored, sent, put in a prepare cache or kept
   across a restart; the engine prepares again from the trusted task and every check is repeated. `display_path` and
   `branch` are what the engine may store and show.
5. `prepare_for_task` returns the branch that the reused checkout actually holds, not one derived from the task's current
   title. `cleanup_for_task` deletes a branch only when `recorded_branch` is `Some` and passes rule 1.
6. The test double of the companion, in `orch_core::test_support`, applies rules 1 to 3 in memory and records no merge,
   listing or cleanup for a refused call. A double that accepts any pair would let an engine test pass without the check.

7. **Claim.** `prepare_for_task` claims a directory only through an exclusive create made in that same call: the empty,
   private directory that it observes on open after its own successful `mkdirat`. The open supplies a handle to the object
   observed and cannot show that the `mkdirat` created that inode; the `check` that `WorkspaceDirectory::new` receives is
   an observation of the exact name and the device and inode at that moment, not provenance. An empty directory that the
   call did not create, one left by a failure or a crash included, and every directory that cannot be verified as this
   task's checkout, is `Err` (kind `workspace`) and untouched, from `prepare_for_task` and from `cleanup_for_task`.
8. **Removal.** `cleanup_for_task` runs a read-only preflight that refuses an invalid relationship between the task, the
   recorded branch and the caller before any change. It then runs contents, name, administrative entry and branch, in that
   order, each only after the one before succeeded. It runs no `git worktree prune`, `git worktree remove` or `git branch
   -D`, deletes a branch only by Git's compare-and-delete on the full ref and the object id that the listing returned, and
   does not resume a removal after a partial failure: a state it cannot verify is `Err` (kind `workspace`) with what remains
   preserved. `Ok(())` means that the call removed what was the task's, or found nothing at the task's exact name and no
   listed recorded branch, or left an entry that is another name's alone. A partial completion is `Err`; the port has no
   other channel for it, and none is added.
9. **Accepted residuals.** For release 1.1 only, six same-user residuals are accepted: substitution at the claim, Git
   writes during a replacement, removal of a substituted empty directory, cleanup through a held descendant that moved
   outside the workspace, Git ref deletion, and Git's own recursive removal, by pathname, of what a failed or interrupted
   initialization made, which can remove the contents of a non-empty substitute at the workspace path; each is reassessed
   at 2.0. The implementors' guarantees are those of the spec's "Claiming, filling and removing a task's directory", and
   none of them promises that what Git's own cleanup removes is preserved. The creation and fill of a new directory by Git is
   not held on that account. No type, method, bound or error kind above changes.

**What it costs.** One more `Arc<dyn …>` in the engine's dependencies for the T12 lifecycle, a second set of fakes, and two
traits to keep in step until T24 removes the v1 port from the daemon.

**What changes for you.** Nothing at a call site of the v1 port; the file daemon keeps calling it unchanged until T24. A T12
caller of `merge_back`, `get_changed_files` or `cleanup` on the v1 port is a defect: the T12 equivalents of the collect
path and of daemon completion call the companion only.

### Amendment 5 — a held-process port beside `ProcessManager` (T12)

Decided in [ADR 0017](decisions/0017-sqlite-storage.md) decision 30; the obligations, the order of the steps and the tests
are the storage spec's R146 and its "Held process start". **Recorded before its code:** `orch-core` has none of the names
below until the T12 process slice lands, and that slice may change a spelling only by amending this entry in the same PR.

```rust
// added to orch_core::process; nothing existing changes
/// Who a process is, as the kernel reports it: the pid and a token that tells this process from a later one with the
/// same pid. Compared for equality only, never read as a time.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ProcessIdentity { pub pid: u32, pub start: ProcessStart }
pub struct ProcessStart(/* opaque text; Clone, Debug, Eq, Hash */);
impl ProcessStart { pub fn as_str(&self) -> &str; pub fn from_recorded(text: &str) -> Result<Self>; }
// The text is 1 to 256 UTF-8 bytes with no control character (U+0000..U+001F, U+007F..U+009F). The bound and the character
// rule are proposed, and stay so: the Run format applies them at `16c33a141` and the held core's source at `94e6adbf8` has
// the same predicate (a static comparison, not an integrated run), but they are written in two places and the owners' agreement
// is not recorded (the spec's open point 1 of "The start identity of a process"). `from_recorded` refuses any
// other text and keeps a valid one unchanged: no trim, no case fold, no normalisation. `as_str` returns what it holds. The
// producer builds a `ProcessStart` through the same rule, and the Run record stores the text exactly (rule 11).

/// Where the held child's working directory comes from.
pub enum HeldEntry<'a> {
    /// A task's directory. The child's cwd is the object that handle holds, checked again at the handoff.
    Directory(&'a WorkspaceDirectory),
    /// Shared mode: the trusted project root, entered by path as `spawn` does. No ownership claim.
    SharedRoot(&'a Path),
}

pub struct HeldSpawn<'a> {                    // `SpawnOptions` without `cwd`, plus the program
    pub command: &'a str,
    pub args: &'a [String],
    pub entry: HeldEntry<'a>,
    pub env: BTreeMap<String, String>,
    pub stdin: StdioMode,
    pub inherit_env: EnvInheritance,
}

/// One child that is created and cannot run its agent yet. Owned, not `Clone`, not `Serialize`.
pub struct HeldChild { /* opaque to orch-core: a boxed owner that the implementation supplies */ }
impl HeldChild {
    pub fn new(owner: Box<dyn HeldOwner>) -> Self;       // for implementations and doubles
    pub fn identity(&self) -> &ProcessIdentity;
    pub fn try_exit(&self) -> Option<ExitOutcome>;       // the child ended while held
    pub fn release(self) -> Result<SpawnedChild>;        // consumes; the agent starts; the ordinary supervisor owns the rest
    pub async fn abort(self) -> Result<()>;              // consumes; Ok only once the child is gone and reaped
}                                                        // Drop of an unreleased `HeldChild` aborts it and arranges the reap
pub trait HeldOwner: Send { /* identity, try_exit, release(self: Box<Self>), abort(self: Box<Self>) */ }

pub enum IdentifiedStop { NotRunning, Replaced, Stopped }   // Replaced: the pid is alive under another start; left alone

#[async_trait]
pub trait HeldProcessManager: Send + Sync {                  // no default method
    async fn spawn_held(&self, admission: Box<dyn SpawnReservation>, request: HeldSpawn<'_>) -> Result<HeldChild>;
    fn observe(&self, pid: u32) -> Result<Option<ProcessStart>>;      // None: no such process; no signal is sent
    async fn stop_identified(&self, identity: &ProcessIdentity, grace: Duration) -> Result<IdentifiedStop>;
}
```

**Not changed.** This amendment gives `ProcessManager` no method, no supertrait and no blanket implementation. The one
method that it gained later, the default-refusing `spawn_workspace_tool` of
[ADR 0029](decisions/0029-workspace-tool-launch-on-process-manager.md) (§4), is not part of this port, is not a held
start and is never an agent's launch.
`SpawnOptions` keeps its four fields (`cwd` stays a `PathBuf`), and `ExecuteParams`, `Adapter`, `SpawnedChild`, `ExitSignal`,
`SpawnAdmission`, `SpawnReservation` and `FakeProcessManager` compile as they did. Every implementation of `ProcessManager`
in the tree (`SystemProcessManager` and `SnapshotEnvProcessManager` in `orch-infra`, `FakeProcessManager` in `orch-core`,
and the test doubles of the other crates) needs no edit. The eight adapters spawn as they did, through `ProcessManager::spawn`: **how an adapter's chosen
command line reaches `spawn_held` is not decided by this entry** (spec "Held process start", open point 1) and no adapter
changes with it. `orch-peer` does not use this port.

**Why.** `spawn` returns a running child: a stop between the spawn and the commit of the run's pid leaves an agent that
no row names, on a workspace that recovery would hand to a second run (R96). A held child lets the engine commit first
and release after. `SpawnOptions.cwd` is a `PathBuf`, which a name lookup resolves when the child starts; the handle of
Amendment 4 is a descriptor, and only a port that takes it can enter the object that was checked. A pid alone cannot tell a
process from a later one that reuses it; R96, R100 and `process.stop` ask for the start time as well, and R41 as amended by R146 asks for the recorded start identity.

**Rules.**

1. **No default body, no forward.** A method of the companion that has no real implementation is not written to call
   `ProcessManager::spawn`. A type that implements both traits shares nothing between them by default. No `SIGSTOP` after
   a launch stands in for a held start: the executable that the agent is has not run when the child is returned.
2. **The child is held, and it is the agent.** `spawn_held` returns, without waiting for the agent to start, one child
   that leads its own process group as `spawn`'s children do (`Command::process_group(0)`), whose pid and start identity the kernel
   reported. Trusted setup may run before the return. The selected executable, its dynamic loader and any hook of
   either cannot run until `release`. The process that is released is the one that becomes the agent: the pid and the
   start identity do not change at the release.
3. **Admission.** `spawn_held` takes a reservation that the caller admitted (`try_admit` returned `true`) and consumes it.
   Its charge, and every other launch resource, are taken before the child is created, stay charged while the child is
   held, and are given back only when the child has been aborted and reaped or has passed, at `release`, to the ordinary
   supervision that a spawned child has. Exhaustion fails closed and creates no child. A job that the implementation
   submitted and that outlives the future that awaited it keeps the charge and the ownership of its child until the child
   is reaped.
4. **Entry.** `HeldEntry::Directory` is checked (`WorkspaceDirectory::checked_file`) before anything is created, and the
   child's working directory is the object that the borrowed descriptor holds, installed from that descriptor: no
   second path lookup, no display path, no `chdir` of the daemon. The call borrows the handle and keeps none of it: a
   descriptor that the implementation duplicates is close-on-exec and is closed on every exit of the call and of any job it
   submitted. A failed check is `Err` of kind `workspace` and creates no child. `HeldEntry::SharedRoot` is the one entry
   by path, because shared mode makes no ownership claim.
5. **Descriptors.** No descriptor of the daemon reaches the agent: not the directory handle, not the release channel, not a
   database, lock or log descriptor. The release channel is private to the child and its owner.
6. **Parent death and the channel.** A held child exits, without running the agent, when its parent process is gone or
   when the release channel is lost before `release`. A second holder of the channel's write end (a process that
   inherited a copy) must not keep it waiting: the exit does not rest on the channel closing alone.
7. **One release, one ownership.** `release` and `abort` consume the `HeldChild`; neither can be called twice, and a second
   release is a compile error, not a runtime refusal. If the child ended while held, `release` is `Err` and the agent
   never ran. Whichever of the two takes the owner first decides; the caller keeps the owner in a place that only one
   of them can empty (spec "Held process start", step 7). `release` returns the child's pipes and its `ExitSignal`:
   nothing of the child's output is readable before it.
8. **Reap.** Dropping an unreleased `HeldChild`, aborting it, a cancelled `spawn_held`, a refused commit and a failed setup
   each end with the child killed (its group) and reaped, even when the task that owned it has gone. `abort` is `Ok` only
   when that is done; a failure to confirm it is `Err`, and the drop path keeps trying.
9. **Identity.** `observe` reports the start identity of a live process, or `None`, and never signals. `stop_identified`
   signals the process group of `identity.pid` only when `observe` still reports `identity.start` for that pid; a pid under
   another start is `Replaced` and is not touched; the grace and the kill follow `kill_with_grace`. On Linux the start
   identity is built from what the kernel reports for the process (its start tick in `/proc/<pid>/stat` and the boot
   identity); the exact text is the implementation's, within the bounds of `ProcessStart` above, and a value of one boot is
   never equal to one of another. The identity that the engine records is the one its own held child reported; what `observe` returns later is compared with a record and never recorded, and no identity is made from a pid or a clock.
10. **The doubles.** `orch_core::test_support` gets a held process double that applies rules 1, 3, 4, 7 and 8 in memory:
    it refuses an unadmitted reservation and a directory whose recheck fails, creates no child for either, shows its
    agent's marker only after the one release, and kills nothing it did not create. A double that releases without a
    prior hold would let an engine test pass without the order.
11. **Recording.** The engine records a child's identity in the run it started, and nowhere else: the `Run` of the
    storage port has an optional `process_start` (`Option<String>`, in `orch-domain`, because `orch-core` depends on it and
    not the reverse) next to `pid`, and the SQLite detail and `runs.local` carry the same member (spec, "The start identity
    of a process"; ADR 0017 decision 30). The text that the producer's `ProcessStart` holds is the text that is stored and
    the text that `from_recorded` reads back, byte for byte. A run's pid is committed together with its identity and never
    without it, a stored identity without a pid is refused, and a run that records a pid and no identity has an unknown
    identity: `observe` can never match it, `stop_identified` is not called for it, and nothing writes one for it later.
    No existing trait signature of this surface changes for this rule: the `Run` field is a data change of `orch-domain`
    and the storage format, owned by the migration 004 slice. That `Run` side is built and inactive at `16c33a141`; nothing
    records an identity in it yet, and `ProcessStart` is not in the source tree at `16c33a141`.

**What it costs.** One more `Arc<dyn …>` in the engine's dependencies for the T12 lifecycle, a second process port and
fake to keep in step with the first until T24 removes the v1 launch from the daemon, and a trusted executable in the
held start that the path and process security review reads (spec "Held process start", open point 3).

**What changes for you.** Nothing at a call site of `ProcessManager`: the file daemon and the adapters spawn as they did.
A T12 launch that calls `ProcessManager::spawn` for an agent, or commits a pid before the child is held, is a defect.

### Amendment 6 — usage from silent Codex records (T28)

[ADR 0033](decisions/0033-codex-lifecycle-usage.md) proposes this additive
contract for [Adapter §3](#3-orch_coreadapter), before implementation.

```rust
// orch_core::usage, also re-exported at the crate root
#[derive(Clone)]
pub struct UsageFeed { /* private fields */ }
impl UsageFeed {
    pub fn new(kind: &'static str) -> Self;
    pub fn observe_dropped(&self, record: &serde_json::Value);
    pub fn drain_into(&self, usage: &mut RunUsage);
}

// Provided on Adapter. Result is std::result::Result.
fn execute_observing(
    &self,
    params: ExecuteParams,
    usage: UsageFeed,
) -> std::result::Result<ExecuteHandle, AdapterError> {
    let _ = usage;
    self.execute(params)
}
```

- The engine creates one feed for each observed local run and binds it to
  `Adapter::kind()`. Clones share one pending delta behind a synchronous
  mutex. Use no await while holding it and recover poisoned locks with
  `into_inner`. The default implementation leaves the feed empty and
  returns exactly what `execute` returns. The existing `execute`,
  `ExecuteParams`, `ExecuteHandle`, `AgentEvent`, `AgentEventKind` and
  stream item type keep their signatures and meanings.
- Codex uses the same launch and parser for both entry points.
  `execute_observing` offers the original decoded top-level record to the
  feed only on the parser's existing suppression path. Apply
  `RunUsage::observe_output` for Codex, including both starts and reports
  suppressed by the baseline diagnostic deduplicator. Do not mutate its
  emission state from silent observations. Emitted records take the
  existing event-observation path only. A nested item or `event.data.raw`
  never becomes a feed input.
- Retain only the latest valid value per counter and model in one pending
  delta. Counts use the existing Codex field validation and alias precedence.
  Explicit zero replaces the value. Absent or invalid values preserve it.
  Accept nonblank models of at most 65,536 UTF-8 bytes with no control
  characters, preserving their bytes. Keep no raw record, text or identifiers.
  No queue grows with the stream and the bound depends on validated metadata.
  The feed does not observe or replace `adapter_version`.
- Drain applies only present fields and clears the delta. The consumer
  drains immediately before `RunUsage::observe_event` and performs exactly
  one final accounting drain on every exit once observation begins. It
  finishes processing each yielded item before polling again. No stage may
  parse ahead of the current yield or buffer yielded items for later
  observation. The consumed prefix includes suppressed records already
  parsed, including those before an item discarded at shutdown. It includes
  a yielded item's fields only if the consumer observed that item.
- At exit the legacy collector publishes the drained usage once to its
  installed observer. The v2 coordinator transfers it once into the existing
  usage-bearing finish record when completion is authorized. OB-1 requires
  consumed-prefix evidence even on refusal, where the coordinator submits
  zero finishes and produces no substitute publication. Keep the baseline
  return, event order, custody and finish behavior, including the running
  row and lease left for restart when a stop wins. The drain grants no
  completion authority.
- The feed creates no event, tap record, prompt input, timestamp, progress,
  timer reset or write. Legacy tokens, stored and rendered diagnostics, retry
  inputs, event sequence, output bookkeeping and terminal outcome follow
  the existing stream. The [T28 plan](plans/2026-11-20-sqlite-storage.md#t28-codex-lifecycle-usage-accounting-887)
  binds the separate legacy and v2 proof obligations.

### Amendment 7 — model attribution for OpenCode terminal items

[ADR 0040](decisions/0040-opencode-item-model.md) records the approved
inactive contract for [Adapter §3](#3-orch_coreadapter) before implementation.

```rust
// Provided on Adapter. The tuple contains the PID and the event stream.
fn execute_observing_items(
    &self,
    params: ExecuteParams,
    usage: UsageFeed,
) -> std::result::Result<
    (u32, BoxStream<'static, std::result::Result<(AgentEvent, Option<String>), AdapterError>>),
    AdapterError,
>;
```

- The synchronous default delegates once to `execute_observing` with the
  supplied feed and returns the original PID. It maps successful stream
  items lazily to `(event, None)`, preserving order, end of stream, launch
  errors and stream error items. Existing implementors, handles and event
  types keep their contracts. The installed file path keeps calling
  `execute_observing`.
- Only OpenCode attaches an owned model string to a successful item for a
  terminal `step_finish` (`Done` or reported `Error`) whose part lacks a
  valid model. Apply existing OpenCode validation to both sources and keep
  valid bytes intact. The valid part wins, then the valid wrapper, then the
  prior model or unknown.
- The inactive collector applies the companion once when it consumes the
  event, with the existing event fold. Cutoff discards both together,
  including at final drain. `UsageFeed` continues to carry only suppressed
  records, including records parsed before a discarded item. An
  `AdapterError` stream item has no companion.
- The companion updates only the model. The original diagnostic bytes,
  event count, five nullable counters, legacy totals, classification and
  recovery keep their existing semantics. Installed records and formats
  stay unchanged. The amendment supplies no activation authority or 1.1
  release dependency. [#123](https://github.com/yuxhuang/r-orch/issues/123)
  remains open.

### Amendment 8 — retry deletion reporting (issue 876)

The [spec](specs/2026-11-20-sqlite-storage.md#paged-retry-dispatch-and-deletion-reporting)
owns the behaviour. The owner approved the single added frozen method, `RetryWrite::retry_point`, on
2026-12-26. The declarations below also specify the inactive retry-deletion attention facts.

```rust
// store::retries::RetryWrite. Required; no adapter defaults it.
// `None` is no row. The pair is the deadline and, for a diagnostic not proved
// readable, its class. It opens no diagnostic object.
fn retry_point(&self, task: &str) -> Result<Option<(i64, Option<DiagnosticClass>)>>;

// store::attention
pub enum RetryDeletionRoute { StandaloneDue, LocalClaim, OutboundClaim, ExhaustionRoot,
                              ExhaustionCascade, LiveFinish, RecoveredFinish }
pub enum DeadlineGate { Elapsed, Bypassed, NotApplicable }
pub enum DiagnosticClass { Damaged, UnverifiedExternal, UnverifiedBudget, UnverifiedRepresentation }
pub enum RetryOperation {                     // tagged by "kind"
    Claim { run: String, attempt: u32, epoch: u64 },
    Exhaustion { root: String, root_revision: u64, position: u32, count: u32 },
    Finish { run: String, epoch: Option<u64> },
}
// New members: AttentionKind::RetryDiagnosticDeleted;
// AttentionFacts::RetryDiagnosticDeleted { task: String, route: RetryDeletionRoute, due_at: i64,
//     gate: DeadlineGate, class: DiagnosticClass, operation: RetryOperation };
// ResolutionReason::Acknowledged.
```

- `task` and the `run` or `root` of an operation are a checked id of at most 64 bytes, or `sha256:` and
  the 64 lowercase hex digits of its SHA-256. `AttentionFacts::validate` refuses any other form.
- `open_attention` returns `InvalidAttention` when an item of this kind is already open with an equal
  subject. Other kinds keep returning the open item.
- `ack_attention` on this kind also resolves it, with reason `Acknowledged` and the same time, in one
  revision step. `ResolutionReason::validate`, and so `resolve_attention`, refuses `Acknowledged` for
  every kind. An adapter refuses a stored item of this kind that has one half without the other.

---

## Deviations from ARCHITECTURE §5, and why

1. **One `Error` type across the trait surface** instead of a per-module
   infrastructure enum (§5.7). Five packages share one `Result`, so nobody
   invents conversions, and the exit-code semantics are unchanged (`Domain`
   keeps its code, everything else is 1).
   The `source` chain is kept for `ORCHESTRY_DEBUG`.
2. **`AdapterRegistry` is an `IndexMap`, not a `Vec`** (§5.4). It is keyed by
   `kind`: re-registering a kind **replaces** it while `kinds()` still yields
   registration order. A `Vec` would duplicate.
   Order is still exact — `doctor` probes in it.
3. **`ProcessManager::kill` takes `orch_core::process::Signal`, not
   `nix::sys::signal::Signal`** (§5.5). Keeps `orch-core` platform-free;
   `orch-infra` maps it behind a `cfg(unix)` boundary (A3).
4. **`SpawnedChild::exit` is an `ExitSignal`, not a `BoxFuture`** (§5.5). §5.5
   itself requires an outcome that can be awaited more than once; a
   `BoxFuture` is consumed on first poll. `ExitSignal` is a `watch` receiver
   with `wait()`/`try_get()`.
5. **A 10th storage trait, `GlobalConfigStore`.** The TUI persists the palette and the activity filter;
   without a seam, WP-6's tests would write to the developer's real
   `~/.orchestry/`.
6. **`orch-domain` depends on `indexmap` and `serde_json`**, not only
   serde/thiserror (§3.1). `serde_json::Value` is unavoidable —
   `RunEvent.data` is free-form JSON, and the tolerant `state.json` read and the
   config deep-merge are value-tree operations. `indexmap` gives insertion
   order for `OrchestratorState.{claimed,running}` and
   `AgentConfig.env`; both are pure, dependency-light and no-I/O, so the
   "trivially testable, fast to compile" property is intact.
7. **`iso_from_epoch_ms` and `format_skills_block` live in `orch-core`**, not in
   `orch-infra`. Both are exact formats with a test vector; one implementation
   shared by the real component and the fake beats two.
8. **The three binaries are three one-line shims over `orch_cli::run()`**, not
   three `[[bin]]` targets sharing one `main.rs` (§3.2). Cargo warns on every
   build about the shared path and compiles it three times; §3.2 already
   offered this as the fallback.
9. **`ContextEntry` lives in `orch_core::storage`** rather than in
   `orch-domain`, whose module list in §3.3 has no `context`.

## Fakes implement real behaviour

The fakes do not stub these to empty returns, because a fake that lies costs
more than it saves. Do not assert on empty returns.

- `FakeRunStore::list_for_task` / `list_for_agent` — real filtering.
- `FakeRunStore::read_events_tail` — real tail of the stored events.
- `FakeRunStore::stream_events` — yields the stored events and ends (empty for
  an already-cancelled token).
- `FakeMessageStore::list` / `list_pending` — real sorting and filtering, minus
  the TTL-expiry check, which needs a clock. `purge_expired` returns 0 for the
  same reason.
- `FakeContextStore` — real key-ascending `list`, real `created_at`
  preservation across overwrites; entries never expire.
- `FakeProcessManager` — since Amendment 1, real in-memory pipes: scripted
  stdout/stderr and a captured stdin, so a real adapter can be driven by a
  fake process.

## YAML emission evidence

`crates/orch-domain/tests/yaml_emission.rs` pins what the frozen types actually
emit through `serde_yaml_ng`:

- **Every** timestamp field across `Task`, `Goal` and `Message` (`created_at`,
  `updated_at`, `expires_at`, `delivered_at`) comes out **unquoted**, so a YAML 1.1
  reader re-parses it as a date and `MessageStore.list()` fails. The guard is
  genuinely required, and the test names the exact field set it
  must cover.
- A user-supplied `description: 2026-10-13` is the same hazard, which is why
  the guard keys off the scalar grammar, not field names.
- `yes`/`no`/`on`/`off`/`true`/`false`/`null`/`123`/`1.5` as string values
  already round-trip correctly; the guard does **not** need to widen to them.
- `AgentConfig.env` round-trips in insertion order, and YAML key order matches
  struct declaration order.

`crates/orch-domain/tests/yaml_emission.rs` also pins the **merge-key
bifurcation**, measured not assumed:

- `serde_yaml_ng` leaves `<<` as a **literal key**: `scheduling.max_turns` and
  `scheduling.adapter` are simply **absent** from the parse.
- `Value::apply_merge()` resolves them (99 / `codex` / 5).
- `apply_merge()` is a **no-op** on every document r-orch itself writes, so WP-1
  can call it unconditionally on every read rather than sniffing for `<<`.


## Behaviour notes

Findings from the early work that still shape the code. Each is pinned by a test.

1. **`AgentEventKind` is not `RunEventType`.** The mapping is `AgentEventKind::to_run_event_type`.
2. **Not every `?` field is `skip_serializing_if`.** The rule holds for persisted records (with
   `Message.to_agent_id` as the sole exception) but must **not** apply to `PromptContext`, where ARCHITECTURE §4.3
   requires the opposite.
3. **`scope` is implemented over UTF-16 code units.** A Rust `String` cannot hold a lone surrogate, so its test
   exercises the radix-split-inside-a-surrogate-pair path with U+1F600 / U+1F601, which share the high surrogate
   `0xD83D`.
4. **`crates/orch-domain/tests/shop_skill_references.rs`** checks that every skill a shop role names exists in
   `skills/library/`, and that the `agt_creator` role prompt advertises exactly the skills that exist.
5. **Cancellation is part of the adapter spawn contract.** A cancelled run whose child is still alive would
   await `ExitSignal` **forever** unless something signals the child. `process/spawn.rs::kill_on_cancel` in
   `orch-infra`'s shared adapter spawn path sends it, so every adapter inherits it and a new adapter cannot
   forget it. The signal goes through `ProcessManager::kill`, which tries the process **group** first. **The
   orchestrator's grace-period kills are still required:** this path sends one `SIGTERM` and never escalates to
   `SIGKILL`.
6. **`task edit` and `agent edit` take no options.** Each serializes the entity into a `---` frontmatter temp
   file, spawns `$EDITOR` (then `$VISUAL`, then `vi`) on it, and parses what comes back, writing only the fields
   that changed. Nothing edited prints "No changes."; a non-zero editor exit reports `Editor exited with code N`.
   Tests reach both by setting `$EDITOR` to a script they write into a temp directory.
7. **`msg send` truncates by UTF-16 code units, and the file stays readable.** Subject is capped at 200 and body
   at 4000 code units. A two-unit character cut between its surrogates would store a lone surrogate, which
   `serde_json` cannot parse. The write side therefore truncates at the last whole character within the cap, so
   a message may be one unit shorter than the cap. The read side, `fs_utils::read_json`, repairs unpaired
   surrogate escapes to U+FFFD for **every** `.json` store, never fails a listing, and leaves the file alone; a
   re-save for another reason (drain marks delivered) may write the replacement character. A valid pair is
   passed through untouched. Pinned by the `message_service.rs` truncation tests and the
   `fs_utils::repair_lone_surrogates` unit tests, including a lone surrogate preceding a valid pair and the
   escaped-backslash case `\\ud83d`, which must not be read as an escape.
8. **`msg broadcast --team <nonexistent>` fans out to every agent** and persists the unknown `team_id` on each
   message. An implementation that validates the team id sends strictly fewer messages; changing this is a
   contract change.
9. **A message body is validated trimmed and stored untrimmed.** `'   '` is an error while `' padded '` is
   accepted and keeps both spaces on disk. The subject is neither trimmed nor validated: empty becomes the
   literal `(no subject)`.
10. **`review` is not terminal.** `serve --once` waits for every task to be terminal, and a task in `review` is
    not, because a task without `review_criteria` is auto-approved only when its agent's `approval_policy` is
    `auto`. A test that dispatches to agents without that policy needs `task approve` steps or auto-policy
    agents.

11. **`Orchestrator::stop()` aborted the task it was running in, so `serve`
    and `run --watch` ignored Ctrl+C.** `stop()` takes the stored watch-loop
    `JoinHandle` and aborts it — but both the signal arms and the tick circuit
    breaker call `stop()` **from inside that very task**, so it cancelled
    itself at the next await that actually pends. In the real binary that is
    the state save, which happens *before* the lock release and before
    `stopped.send(true)`, so `wait_for_stop()` never returned: `orch run
    --watch` and `orch serve` printed `Shutting down…` and then sat there
    until something killed them, leaving `.orchestry/orchestry.lock` behind.

    Invisible to the orchestrator's own tests, which is why it survived: with
    the in-memory fakes nothing inside `stop()` ever pends, so the task runs
    to completion even while cancelled, and `tests/resilience.rs` drives
    `handle_signal` from the *test* task rather than from the loop.

    Fixed by not aborting the watch task at all: `shutdown.cancel()` already
    stops future ticks, and the arm that called `stop()` breaks
    immediately after. The abort was cancelling the *tick* as well, and a
    tick cancelled between `atomic_write`'s temp file and its rename left
    `.orchestry/.state.json.<hash>.tmp` behind.

    Covered end to end by `crates/orch-cli/tests/watch_shutdown.rs`, at the
    only level where it is real: SIGINT to `run --watch`, SIGTERM to `serve`,
    both asserting the process exits and the lock file is gone.

12. **`kill(pid 0)` signals the caller's own process group.** Both
    `kill(-0)` and `kill(0)` do, in C and in node, so a stale or absent pid
    in `state.json` would have had the orchestrator SIGTERM itself along with
    every agent it started. `SystemProcessManager::kill` refuses pid 0 and
    `is_alive(0)` is false. A process that kills itself because a pid field was missing
    is not behaviour, and nothing observable depends on it. The test can only
    fail by killing the test runner.

13. **`orch tui` outlived its own terminal, at 100 % of a core.** Closing the
    terminal sends SIGHUP, which `crates/orch-cli/src/tui/command.rs` catches
    and turns into the `stop` flag the draw loop checks once a frame — so
    far, correct. But the loop was waiting for input in
    `crossterm::event::poll`, and crossterm's unix event source answers both
    `poll` and `read` by looping on the tty fd: a read of **0 bytes**, or an
    error that is neither `WouldBlock` nor `Interrupted`, neither produces an
    event nor breaks that loop (crossterm-0.29.0
    `src/event/source/unix/mio.rs`, the `TTY_TOKEN` arm). On a hung-up pty the
    fd is readable forever and every read is one of those two, so `poll` never
    returned at all. Measured: the `orch-tui` thread pinned one core at 101 %,
    the process re-parented to init, `.orchestry/orchestry.lock` still held
    and the agents it started orphaned — with the SIGHUP already recorded in a
    flag nobody would read again.

    Fixed by doing the *waiting* ourselves: `crates/orch-tui/src/tty.rs` is a
    `poll(2)` that reports `POLLHUP`, and crossterm is entered only once the
    terminal has data and has not hung up. Reading and parsing stay
    crossterm's, per ARCHITECTURE §4.8. The same check runs before every
    re-entry into crossterm inside the per-frame drain, and after a failed
    ioctl or frame write, so a terminal that goes away mid-frame is reported
    as the hangup it is rather than as a dashboard error.

    Two second-order details the fix has to carry. `POLLNVAL` means "fd not
    open", and which fd it is decides what that implies. The poll runs on
    **stdin** whenever stdin is a terminal — every terminal, every tmux pane,
    and `orch web`'s pty child — and on `/dev/tty` only when it is not,
    mirroring crossterm's own `tty_fd`. On stdin it means the terminal is gone,
    so it is treated as a hang-up. On `/dev/tty` it may instead be the
    documented macOS limitation that `poll(2)` does not work on that file, so
    only there does detection turn off for the session and the wait revert to
    crossterm's — the behaviour being replaced, not a new way to fail. The
    split is what keeps dead-tty detection working on the path a macOS user
    actually takes. And ratatui's `Terminal::drop`
    retries `show_cursor` and `eprintln!`s the failure, which on a closed
    stderr *panics*: that turned a closed terminal into "the dashboard
    panicked" and a non-zero exit, so `TerminalGuard::drop` skips that drop
    once it knows the terminal is gone.

    Invisible to every test above the binary: `TestBackend` never goes near
    crossterm's event source and a pipe has no hangup semantics. Covered by
    `crates/orch-cli/tests/tui_hangup.rs`, which runs the real binary on a
    real pty, lets it park in its wait, closes both master fds, and asserts it
    exits with status 0 and no lock left behind. Reverting
    `crates/orch-tui/src/runner.rs` fails it with "outlived its terminal by
    10s and had to be killed".

    `orch web` needed no separate fix: its pty child *is* `orch tui`, and its
    teardown (`crates/orch-cli/src/web/pty.rs`) sends SIGHUP while a reader
    thread still holds a dup of the master, so the child's tty never hangs up
    before it exits and the flag path was always reached. That path is now
    pinned by a test of its own in the same file.

### T17 AP1 amendment (ADR 0020 and ADR 0024)

On 2026-12-23 (01:55:50 UTC), the owner approved E454 with “T17 - yes to both”.
The AP1 approval covers three optional fields on existing storage filter variants for
inactive protocol 3. The separate AP4 approval covers R51's write outcome rule.
Protocol 2, activation, cursor limits, storage formats and any further port
field, method or type fall outside the approval.

Only the three optional fields in the filter listing are added. The
`finished_since` pair holds the captured UTC milliseconds and original unsigned
interval in milliseconds, in that order. Omission preserves the existing
serialized bytes and behavior, including the old Context form. Existing
constructors pass `None`. The ADRs define the predicates and cursor binding.

The listing also records the existing `Storage::write_daemon_owned`,
`CommitEvidence` and `StoreError::InvalidFinish` for the retained-write contract
in ADR 0020. It reflects the shipped signatures. Daemon-owned work has no
request deadline. After an unknown commit, evidence observes the unit's own rows
in a fresh committed snapshot of the original caller while write lanes are held.
`true` proves all writes durable, `false` proves none durable, and an error leaves
settlement undecided. Evidence must be repeatable and cancel-safe. Dropping the
caller's future leaves an admitted operation in the writer's care.
