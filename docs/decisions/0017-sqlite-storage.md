# 0017. SQLite is the only storage backend from release 1.1

- Status: proposed
- Date: 2026-11-20
- Spec: [SQLite storage for release 1.1](../specs/2026-11-20-sqlite-storage.md);
  plan: [SQLite storage for release 1.1](../plans/2026-11-20-sqlite-storage.md)
- Would supersede, on acceptance: the clauses of [0012](0012-daemon-owned-state.md) decision 1 and decision 9 that
  place project state, `daemon.json` and the default socket under `<project>/.orchestry/`; the clause of 0012
  decision 8 and its consequence that the operation boundary is "not a transaction upgrade"; and the storage
  section of `docs/TRAITS-FROZEN.md` (§2: the ten storage traits and their three rules). Everything else in 0012
  stands: one daemon owns state, no client opens it, nothing starts a daemon on its own, exit 7.
- Platform scope, 2026-11-23 (the spec's record K): every release from 1.1 through 2.0 is developed, tested and
  qualified on Linux only, and macOS compatibility follows 2.0 (the [After 2.0](https://github.com/yuxhuang/r-orch/milestone/20) milestone). No decision below
  changes. A sentence below that names macOS as a place a check still has to run is withdrawn, and one that
  records what a macOS run measured, or what the product does on macOS, is history and stays. The real-suspend
  check of decision 16 stays for Linux (an isolated, authorized Linux host; spec R42, issue 110) and is
  pending.
- Decisions 1 to 6 and 14 restate decisions the owner already took in the goal and are binding. Decisions 7 to 13
  and 15 to 31 are the design and stay proposed until the owner's approval gate. The numbers in decision 9 are
  the owner's to rule (the spec's AP13); no record shows that the owner set them.
- The owner's answers (2026-11-20 and 2026-11-21): every point of the spec is answered as recommended,
  except AP13, which is answered in its direction; the spec's "Owner's answers" has a row for every id and
  its record. Decision 16 follows the answer to AP11, decision 17 the answer to O1, decision 18 the answer
  to AP1, decision 12 the direction on AP13, the owner's ruling of 2026-11-21 on what a miss selects and
  the owner's two answers of the same day on how "one platform alone" is judged and on a further data set
  after a miss, with four answers given the same day under the owner's delegation on the list of kinds, on
  the whole data set and on what counts as further measurement (the spec's record H), and decisions 20 to
  25 the answers to AP14 to AP19 and D1 to D5. The owner later answered the fifth point of AP14 on
  2026-12-23 (decision 20). The owner still holds the deferred numbers and results of AP13 (decisions
  12 and 23) and the separate permission to use the live copy for the plan's task T4c. Acceptance of
  this ADR requires the owner to merge the PR that carries this corrected text.
- The owner's decision of 2026-11-21 on latency (the spec's record I;
  [issue 98](https://github.com/yuxhuang/r-orch/issues/98)): claim latency is not a concern of release 1.1.
  Decision 12 is amended by a dated note at its head: run events go into SQLite in batches, with no
  measurement as a condition and no fallback in 1.1. The measurement, both budgets and the selection of a path
  are deferred, and gate line 7 is retired. Their text is kept in decisions 9, 12 and 23 as a record, and the
  owner's ruling and the answers on AP13 are not withdrawn. The numbers and results of AP13, named above as
  still the owner's, are deferred with them, and nothing in 1.1 waits for them.
- Where this text stands: the first-review text of this ADR (decisions 1 to 19 as first drafted, before the
  review corrections and the owner's answers) reached `main` on 2026-11-21, when the owner merged the PR
  that carried it at revision `f5637805`. This text replaces it through a follow-up PR and is pending until
  that PR merges. The record does not say that the first merge accepts this ADR, and it is read here as not
  accepting it. Since then the corrected text (`34b3b4d`) reached `main` on 2026-11-22 (UTC) through that
  follow-up PR. The revision that adds the note of 2026-11-21 changes no status: what that merge means for
  the status of this ADR is for the approval gate to record.

## Context

orch 1.0 keeps a project's state as files under `.orchestry/`: one YAML or JSON document per entity, a
per-store `_index.json`, one `state.json`, and per-run `runs/<id>.json` and `runs/<id>.jsonl`. Facts read from
the code at `fb6a1e1` (v1.0.0):

- Every store offers get, save, list and delete on one entity (`crates/orch-core/src/storage.rs`). Nothing spans
  two entities, nothing checks a version, and every list returns everything.
- `save` removes the entity from `_index.json` and appends it, so index order is last-write order. That order is
  behaviour: `AgentService::find_best_in` sorts by score with a stable sort and takes the first agent, so ties go
  to the agent written longest ago. This is why ties between agents rotate.
- `state.json` is one document holding the running set, the claimed set, a retry queue capped at 100 entries
  that drops the oldest (`MAX_RETRY_QUEUE_SIZE`), and totals.
- A run event has no sequence number; a run records its tokens but neither the model nor the agent CLI version.
- ADR 0012 gave the daemon one operation boundary and said plainly that it is not a transaction: a crash between
  two file writes leaves the stores disagreeing.
- On the owner's live project (2026-11-19) run events take about 700 MB for 2,538 runs and task documents 68 MB
  for 2,979 tasks.

orch 2.0 needs things files cannot give without rebuilding a database by hand: a claim that two dispatchers
cannot both win, a lease with an epoch that fences a superseded run, multi-entity changes that are all-or-nothing
across a crash, lists that do not load everything, and a retried request that runs once. ADR 0012 rejected
"SQLite now" only because it would have combined two migrations; that reason ended when 1.0 shipped.

## Decision

1. **SQLite is the only backend from release 1.1.** The file backend leaves the product in the last PR of the
   stack. It stays in the test tree for one release as the conformance reference: a crate that only
   dev-dependencies may name, checked by `cargo xtask crate-graph`.

2. **Import is one-way.** `orch import` reads `<project>/.orchestry/` and never writes to it: it opens every
   source file read-only and creates no file there. The way back to 1.0 is that untouched directory with the
   1.0 binary. There is no export to the 1.0 format and no dual-write period.

3. **The engine reaches state only through storage port v2.** The port has units of work (one transaction),
   a revision on every entity that is checked on save, cursor-paged filtered lists, an explicit ordering column,
   claim operations, a batched event append, and a caller (principal and project) on every call. It no longer
   has the whole-document state store, the YAML merge-key rule, or "save moves the entity to the end of the
   index". The spec's "Storage port v2" section is the contract; `docs/TRAITS-FROZEN.md` §2 is rewritten from
   it in the PR that lands the port, and this ADR is the amendment that file requires.

4. **The schema is multi-project and 1.1 runs one project per daemon.** Every table except the daemon-wide ones
   has `project_id` in its primary key. Tables are `STRICT`. Times are UTC milliseconds. Ids keep their 1.0
   form.

5. **One data directory per daemon, mode 0700, held by an exclusive lock.** A second daemon pointed at it, and
   any offline command, refuses and names the holder. The directory is on a local disk; a network filesystem is
   refused at start.

6. **One writer, many readers.** One task performs every write, one transaction at a time, each opened with
   `BEGIN IMMEDIATE`. A pool of read-only connections serves reads, each read from one consistent snapshot.
   Connection settings: WAL journal, `synchronous = NORMAL` (`FULL` is a setting), foreign keys on, a busy
   timeout of 5 s. The busy timeout is a safety net: with one writer in one process it should never be reached,
   and reaching it is counted and reported.

7. **Migrations are numbered, forward-only and run at daemon start.** `schema_migrations` records each one.
   A database whose version is newer than the binary refuses to open and names both versions. There is no down
   migration. Before each pending migration the daemon copies the database, checks the copy and keeps the
   newest two (the spec's R124); the way back from a failed or a wrong migration is that copy. It is not a
   scheduled backup, which 1.1 does not have.

8. **1.1 creates 33 of the sketch's 50 tables.** A whole table that only a later phase uses arrives by a
   migration in that phase (17 tables and the FTS5 index). A column whose later addition could not be filled in
   truthfully, or would force a table rebuild, is present from 1.1: `runs.model` and `runs.adapter_version`,
   the landing columns and their `CHECK`s on `tasks`, the published and integration columns on `goals`,
   `task_epochs`, `position`, and `project_id` everywhere. The spec lists the tables and every difference from
   the sketch.

9. **The writer serves four lanes: claims first, the rest by deadline.** The lanes and the budgets for their waits are
   claims and lease work 50 ms, entity changes 200 ms, events 1 s, pruning and other maintenance 5 s. A queued
   claim always goes first. Among the other lanes the writer takes the earliest deadline (arrival plus the
   lane's wait), so none of them starves, and a bulk job queues one transaction at a time, so overdue bulk work
   cannot pile up ahead of anything. A claim therefore waits behind at most the one transaction in progress.
   That is an order and not a time: a running statement and a commit are not cut short, so whether a wait is
   met is a measured result (decision 12) and never a consequence of the lanes. Since 2026-11-21 no such
   measurement is part of release 1.1 (the note at the head of decision 12). The waiting event batches of
   all runs share one transaction, so the event lane puts at most one transaction ahead of an entity change.
   Bulk work (event batches, pruning, expiry, import) is cut into transactions of at most 1,000 rows or 20 ms.
   An operation that must be atomic is never cut; if it exceeds the bound it runs whole and is counted.

10. **Each multi-entity operation is one transaction, and its side effects are intent rows.** Starting a run,
    finishing a run, cancelling a task, pausing a goal, and a permanent failure with its cascade each commit
    once or not at all. Anything outside the database (start or stop a process, remove a workspace, delete a
    blob file) is written as a row in `intents` in the same transaction and performed after the commit. A
    stopped daemon finds unfinished intents at the next start. Every intent kind states whether it is repeated
    (idempotent ones) or resolved by recovery. Starting a process is never repeated: the process is created
    held, its pid is committed, and only then is it released, so startup recovery always knows what exists and
    treats it as 1.0's startup recovery does.

11. **Bytes are written before the row that names them.** A blob is written to `blobs/tmp/`, synced, renamed to
    `blobs/sha256/ab/cd/<hash>`, and only then referenced in a transaction. A crash leaves at worst an
    unreferenced file, which the sweep removes. Text up to 64 KiB may live in a column; larger or non-text
    bytes go behind the blob-store port, whose only adapter in 1.1 is files on disk.

    **Ordinary task attachments at the SQLite switch (E718).** Keep the local owner's CLI and MCP
    path arguments and their cwd and project-root resolution. Enforce authenticated owner authority
    for ordinary sources at the served boundary, with AP3 and existing session restrictions. Keep
    the protected data root and the regular file that supplies bytes bound by identity across
    replacement. Refuse uncertain provenance. Reserve the clipboard ticket namespace independently
    of lookup success, keep issuing-session custody and use exclusive random pasted-image names.
    Refuse mixed and ambiguous lists as a unit. Serialize in-flight attempts for the same key and
    repeat preflight on handoff so replay or body mismatch completes before source access. Keep the
    final transaction checks. Read ordinary files through EOF with a 64 MiB bound and accept empty files.
    Publish individually under deletion exclusion. Commit the task, revision, ordered names,
    registrations, references and successful key result together. A proved refusal preserves prior
    state and custody. Sweep newly unnamed objects and reconcile unknown outcomes under existing
    rules. Count every file before deduplication against a 256 MiB request limit.
    Check both limits at opening and on actual bytes read. Report both limits on either overrun. Retrieve new and
    imported bytes through the existing `task.attachment.read` operation. This decision requires no
    new wire operation or shape, schema, migration, upload path or permission.

12. **Run events go into SQLite, in batches, unless the measurement says otherwise.** *Amended by the
    owner's decision of 2026-11-21 (the spec's record I): in release 1.1 run events go into SQLite, in batches,
    and no measurement says otherwise. No claim-latency budget is met or measured in 1.1, no path is selected
    from a miss, the path that ships is not measured as built, and the fallback of per-run files is not
    built. Everything in this decision from "If the measured throughput cannot meet" on is kept as a record
    and is dormant: the owner's direction, ruling and answers in it are not withdrawn, and they have nothing
    to act on until latency is taken up again. The first run's figures are kept in
    [issue 98](https://github.com/yuxhuang/r-orch/issues/98).* A collector numbers its
    run's events from 1 and hands batches to the events lane; the append ignores a sequence number already
    stored, so a repeated batch is harmless. If the measured throughput cannot meet the claim-latency budget
    (deliverable D), events are kept as per-run files in the data directory, each named by a hash (decision 20),
    behind the same port operations and nothing else in this ADR changes. The first measurement missed its
    budget on macOS (50 ms at the 99th percentile and 100 ms at the worst, at 50 claims a second) and met it
    in a Linux container on the same machine; no figure from native Linux hardware exists yet. That result
    is kept as it is and is not measured away. On 2026-11-20 the owner chose, at the spec's point AP13, to
    revise the workload and the budget and to measure anew, in place of a diagnosis at the first budget, and
    set no numbers. The spec's "Event measurement" states the revised method before it runs: one claim a
    second, 1 to 24 event streams, a burst cell, 200 ms and 1,000 ms proposed, 660 s repetitions that each
    hold checkpoints by the production rule of decision 23, the claims around each checkpoint judged apart,
    and macOS hardware and native Linux hardware. Those numbers are proposed; they and the results return to
    the owner, and no budget is met until the owner accepts both. The owner's direction said that a miss of
    the revised budget selects the fallback. On 2026-11-21 the owner amended that sentence: every miss is
    kept and reported; a miss selects the fallback only when it is attributable to events; and a miss
    without events (claims alone, cell C0, a burst alone) or on one platform alone selects no event path and
    goes back to the owner. The spec applies those words and adds no test of cause. Before any path is
    chosen a data set must be eligible: no defect and no unknown correctness in any repetition, no
    required repetition invalid or without its backend, its settings, its timing check or its platform
    class shown, and coverage complete. That rule is the spec's proposal and not the owner's ruling. A data set that is
    not eligible selects no path, keeps its headline and its exit, and keeps every miss on its own axis.
    Where the ruling's words stop the spec proposes readings and marks them. How "one platform alone" is
    judged is no longer one of them. The spec set a reading by cell beside a reading by kind of limit,
    with the case in which the two differ, and on 2026-11-21 the owner chose the kind reading: a miss is
    shown by both platforms only when each missed the same kind of limit in the same population of the
    same cell, so two different kinds of miss in one cell, one on each platform, select no path and go
    back to the owner. The reading by cell is not adopted. The list of kinds was the spec's proposal
    when that answer was given. The owner answered a second question the same day: after a data set in which a mandatory
    repetition that is valid or on a host that was not idle has missed, no further data set is started
    without the owner's word, whatever its headline, and a data set that only fixes a defect is no
    exception. Both answers choose a rule; neither accepts a number, a limit, a method or a result.
    Independent reviews first read the text that carries them at revision `d2fe9b0`; the plan names them.
    Four more answers were given on 2026-11-21 under the owner's delegation; they are not the owner's own
    words, and the spec's record H gives the delegation. The five kinds are adopted and are operative: the
    match is made on the cell, the population and the kind together, and kinds named in a report beside a
    selection made without them do not apply the reading. A miss of the spec's steps 2 to 4 anywhere in a
    data set keeps it from selecting an event path, while an eligible data set in which every miss is a
    valid miss in a population that holds events, shown by both platforms in the same cell, population and
    kind, still selects the fallback. Starting the second platform's block after a mandatory miss on the
    first, and replacing an invalid set of five, or one on a host that was not idle, while such a miss
    stands, are each further measurement that needs the owner's word, with the old set and every miss
    kept. Neither answer changes a data set's headline or exit: a defect still comes first, with the other
    axes printed. No answer settles what is done with a block that is already running when a mandatory miss
    is seen or whether the blocks of two platforms may overlap, and no measurement campaign is started
    before those two are settled; nor does one settle which data set a block that the owner allows belongs to.
    Selecting a path is not permission to measure it and does not qualify it to ship. These answers
    too choose rules and accept no number, limit, method or result.
    A fallback that is
    selected is measured as built before anything ships on it, and only on the owner's word, and no figure
    shows it to be faster. Each data set gets one verdict from
    four axes reported apart (correctness, validity, coverage, budget), so that a miss on one platform with
    the other not yet run is a failure and incomplete at once. The measurement follows decisions 21 and 22
    of ADR 0013: it holds the host lease exclusively and samples the host, a budget met on a host that was
    not idle is no pass, and a miss there stands and selects no path. The limits for an idle host and the
    classes of the two platforms are proposals. The path that ships is
    measured by the same method before its PR merges. Two numbers of decision 9 stand beside the proposal
    and are not changed by it. The 50 ms is the target for a claim's wait before its transaction starts
    and gates nothing, where the proposed 200 ms runs from arrival to commit. The 1 s is the deadline
    that orders an event batch, where the proposed 5,000 ms limits an event's age. The experiment batches
    events over 50 ms and is no evidence about the shipped collector's 256 events or 250 ms; the run of
    the path that ships is. The spec's "Event measurement" says what is proposed for each and how each is
    reported; the owner rules on them with the numbers and the results, and no measured result is read
    differently on their account.

13. **A retried change runs once.** A request may carry a key. The key, scoped by (identity, project, run,
    epoch, key), is stored with a hash of the request and the result in the same transaction as the change, and
    kept for one hour. The same key with the same request returns the first result; with a different request
    it is refused. A result over 64 KiB is not kept: the replay says the change was made and returns no body.

14. **The scheduler only decides.** It sits behind an interface that maps open tasks to agents. The engine's
    claim transaction is what prevents a double dispatch, so a scheduler that is wrong or raced costs a wasted
    claim and never a second run. 1.1 ships one scheduler: today's in-memory logic with the same rules.

15. **Order is explicit.** `position` is a per-project integer that only grows. Creating an entity gives it the
    next value; an update leaves it alone; the port operation `move_to_end` gives it the next value. The engine
    calls `move_to_end` at exactly the call sites where 1.0's `save` reordering is observable (the list is
    deliverable B). Agent rotation is therefore the same as 1.0 and is now a line of engine code that a test
    names.
    The default orders of two lists are decided as follows (spec, "Run and goal default order"). A run list whose
    filter names a task, alone or beside an agent, is ordered by the run's numeric `attempt` descending, then by id;
    every other run list keeps the original `started_at` text descending, then id; the explicit sort `id` is the id
    ascending with any filter. A goal list is ordered by status rank; presence of `updated_at`, a present value first
    and a present empty text counting as present; the original `updated_at` text descending; `position`; id. Text is
    compared by its original UTF-8 bytes, and a cursor continues the same key.

    *Amended 2026-12-25.* Inactive protocol 3 adds read-only, optional `position` metadata to rows of six
    lists. A client can use it to apply the 1.0 ordering keys to the rows observed in a completed walk by
    `id`. If any row lacks the field, the whole walk keeps its received order. See the
    [protocol 3 list position reference](../reference/protocol-3-list-position.md).

16. **A restore installs a new copy ID and restore lineage. Each lineage and epoch pair is issued at most once.**
    The owner's decision of 2026-11-20 (the spec's AP11) sets the lease-fencing rule in gate line 9. The lineage is a
    random 128-bit id made with the database, replaced by every restore, kept by every other start, stored in
    `daemon_config` and held by every lease beside its epoch. Every lease-bound call carries both and is
    refused unless both equal the lease's (R77, R132). A call refused for an earlier lineage changes no row:
    a finish of an earlier lineage does not update even its own run, and a run that a restore brought back
    is closed by the daemon's recovery under the new lineage (R36). A task's next epoch comes from
    `task_epochs` alone. An epoch's number may repeat under another lineage, and nothing compares epochs
    across lineages.

    The [durable copy ID](../specs/2026-11-20-sqlite-storage.md#durable-copy-id) is the same 21-character
    value in the `generation` file and the `daemon_config` row keyed by `generation`. On a checked
    startup with neither record present, the daemon publishes and syncs the file before inserting the
    row. With a valid file alone, it re-syncs the file and directory and inserts the same ID. Ordinary
    starts keep a matching pair, and restore installs a fresh pair. A mismatch leaves both records
    intact and warns that backup and export are unavailable and that restoring an older backup repairs
    the problem. Other operations can proceed subject to their own checks. R41 startup recovery and
    in-memory cursor freshness use separate generation checks. R77 lease fencing uses lineage and epoch.

    The first draft of this decision took a floor for epochs from the clock (`generation * 2^20`, with the generation at least the
    UTC second) and concluded that a number was never issued twice. That does not hold: a backup restored
    onto a directory with no earlier state, while the clock is behind an earlier start, issues the same
    number again. The floor is withdrawn. The lease prototype (deliverable E) is still to confirm the
    mechanics. A restore also refuses while a recorded process lives (R100). That refusal is the only ground
    for sending a restored task out again in 1.1. The prototype's alternative, a waiting period of one lease
    after the restore, holds only where a holder stops itself at its deadline; 1.1's processes do not (the
    owner's answer to AP12 keeps R42), so time alone shows nothing here, and the alternative waits for 1.5.
    A restore replaces the state in steps that a stop cannot leave half done unseen (R138). The whole
    restored state is first built under a scratch name: the database already carries the new lineage and
    generation and has every lease of the backup ended, and the spool is empty. A database-only restore,
    of the copy made before a migration, is the exception for `blobs/` and `repos/`: it keeps the live
    ones, and no step stages, moves or removes them (R76, R124, R138). A synced marker is then
    written, the replaced state is moved aside and the staged state moved in by renames in a fixed order,
    and the marker is removed last. The marker is published whole, by a temporary file, a sync and a
    rename, for its first version and for the change of direction alike, so that a stop never leaves a
    part of one; one that fails its check fails closed and is recovered by hand. It lists which members
    the replaced state holds and which the staged state holds, the database's `-wal` and `-shm` among
    them. Every replaced member is moved out before any staged member is moved in, a continuation
    included, and a member that was never staged is never taken as moved in by its absence. Both
    directories of a rename are synced. The staged database is closed and its file is read once more,
    with no log beside it, to hold the new lineage, the new generation and no active lease; the marker
    holds the SHA-256 of that file. Before the marker is removed the layout is checked and the bytes of
    the database at its live name are compared with that hash, and a layout that the steps cannot have
    left keeps the marker and is refused. Nothing opens the live database with SQLite while the marker
    exists, so the last check leaves no file and a stop inside it is recovered by running it again.
    R138 also requires the daemon to refuse startup before opening SQLite while the marker stands.
    Recovery use depends on P1. After acquiring the existing lock without creating any entries and
    verifying the lock and directory identities, publish the holder immediately on the same inode,
    before further checks or hashing. R30 governs contention. Recovery checks the standing marker
    before secondary entry permissions, then validates direction, layout and all candidate temporaries
    before removing any. If only the last check remains, it must pass first. The inactive helper only
    classifies that case. Admission refusal preserves the marker, temporaries, scratch, pre-restore entries
    and members. The holder record inside `orch.lock` is separate. After admission remove eligible
    temporaries unread and sync the root, even with none to remove. Repeat admission after an interruption.
    While the marker exists nothing starts; `orch db restore --continue`
    finishes the restore and `--abandon` puts the replaced state back, byte for byte. An abandonment
    that was stopped during its cleanup, with the replaced state whole at the live names, is finished
    by `--abandon` whatever is left of the scratch directory. For a database-only restore it first
    requires that the scratch directory has no entry at either kept name, `blobs` or `repos`, whether a
    directory or anything else. The rest is removed unread. An abandonment is refused for a scratch
    directory that is gone only while the direction is still `forward`. All of this is promised for a
    stop of the process. After a loss of power it holds as far as the platform's sync had reached the
    medium: the spec names the call meant for each platform, proves none, and lists what can then be
    found, among it a state that no start recognises. A restore needs free
    space of the backup's size above the disk floor. So a database of one state never serves beside the
    blobs or the repositories of the other, apart from those that a database-only restore keeps, and a
    backup's leases are never active at a live name. What a
    restore does with a workspace that already stands is not part of this and stays the owner's (decision
    20).

17. **The project is named by a pointer file from 1.1.** `orch init` and `orch import` write `.orch-project`
    in the project directory, holding the project id and nothing else. The daemon's data directory is created as
    `<data home>/<name derived from the project directory>/` and recorded under the project id in
    `<data home>/projects/`, so a moved project directory still finds its state; the data home is
    `~/.orchestry/daemons` unless `ORCH_DATA_HOME` says otherwise, and `ORCH_DATA_DIR` names one directory
    outright. `daemon.json`
    and the socket move into the data directory's `run/`. `--project` and `ORCH_PROJECT`, which name a project
    without a directory, arrive when one daemon serves many projects (1.5). The frozen handshake envelope of
    0012 decision 6 does not change. This is open point 1 of the goal; the owner answered it as recommended.

18. **orch-peer keeps its wire protocol and its own files, and loses its direct reads of the 1.0 stores.**
    Decision 15 of the goal says orch-peer is not changed, or the spec says exactly what breaks. `orch-peer`
    runs inside the daemon on the engine. It reads `tasks/_index.json` and `messages/_index.json` itself, builds
    a `FileMessageStore`, and reads `state.json` through the state store; none of these survives decision 1.
    The spec names each place, and the owner approved adapting those places and nothing else (AP1), with the
    proof on a second host still due. Its other
    storage calls keep compiling against a facade with the 1.0 trait shapes, kept in `orch-engine` for
    `orch-peer` alone until 2.0. The peer protocol, the `remotes` files and `peer-id` stay as they are.

19. **The SQLite library is `rusqlite`, and `rusqlite_migration` runs the migrations.** `rusqlite` 0.41.1
    with the features `bundled`, `backup`, `cache`, `limits` and `hooks` and its default features off, and
    `rusqlite_migration` 2.7.0 with its default features off, both pinned exactly and used from `orch-infra`
    only. `limits` and `hooks` were added after the report's first version, for decisions 21, 23 and 24:
    they are the library's safe calls for run-time limits, the authorizer, the progress handler and the
    write-ahead log's commit callback. Both are parts of the crate and bring no other crate (in 0.41.1's
    manifest `limits = []`, `hooks = ["wal"]`, `wal = []`). The report's revision audits the five
    together: the features that resolve are `backup`, `bundled`, `cache`, `hashlink`, `hooks`, `limits`,
    `modern_sqlite` and `wal` and no other; `cargo deny check` on the whole workspace with the pair
    connected passes under the unchanged policy with no new warning, exception or licence allowance, and
    with the same packages as the three-feature set; and its probes of the limits, the authorizer, the
    progress handler, the interrupt, the untrusted-schema settings and the heap limit pass on macOS and in
    Linux containers of two architectures. No further feature is needed. Two calls that decision 23 uses,
    `wal_hook` and `wal_checkpoint_v2`, are in those features and were read in the library's source; the
    revision's probe does not run them. The revision is not yet delivered through its PR or independently
    reviewed. `load_extension` stays off. The report of deliverable C
    (`docs/sqlite-library.md`) holds the §4.8 check and its evidence: both crates maintained; a declared MSRV
    of 1.89 under the pinned toolchain; MIT and Apache-2.0, inside `deny.toml`'s allow-list; `cargo deny check`
    passing on the whole workspace with the two crates connected and no new exception; the bundled engine
    SQLite 3.54.1 running STRICT tables and FTS5 on macOS and Linux; and a safe online-backup API. 0.41 is not
    `rusqlite`'s newest line: the maintained migration runners stop at it, and a maintained runner is
    preferred to a hand-written one (ARCHITECTURE §4.8). Each migration is applied in its own transaction,
    which also writes its `schema_migrations` row. The versions and the advisories are checked again in the
    PR that adds the dependency.

20. **No value from outside the daemon names a file.** An id, a key, a name or a path that came from a request,
    a 1.0 source, an export file, a backup's manifest or a row of an imported or restored database is data in a
    column. Below the data directory, in a backup and in the data home's `projects/`, a path component is a
    fixed name of the layout, 64 hex digits of a SHA-256 the daemon computed (or its first two, as a shard
    directory), or a name the daemon generated. Archive entries follow that same backup layout. A run's event
    file (decision 12) is named by the SHA-256 over a fixed label, the project id and the run id, each id
    preceded by its length; a project's record by the SHA-256 of its id. One module in `orch-infra` reaches
    every such file, and writes the pointer file in the project directory: it opens the root once and then goes
    through directory descriptors, one name at a time, refusing links and special files, judging an entry by the
    descriptor it opened, and creating exclusively. It refuses a file with more than one hard link in a tree
    from elsewhere (an import source, a backup being restored) and before any append; reads below the data
    directory rely on the hash check instead, so that a hard-link snapshot of the directory does not stop the
    daemon. The importer reads its source the same way, by listing, and opens nothing that a document names. A
    pid, a workspace path or a project directory read from a 1.0 source is inert data. The legacy
    importer writes no lease or intent and signals nothing. A backup's process records can make a
    restore refuse and report. When asked to stop runs, a restore stops only the processes that the
    replaced state of this directory records (R100). The spec's
    [Filesystem names](../specs/2026-11-20-sqlite-storage.md#filesystem-names) holds the contract and test
    vectors. The one id
    that still names a directory is `workspaces/<task id>` in the project directory, 1.0's layout, with 1.0's
    reject-never-rewrite check, retained by the owner under AP14. A check of the id shows that it is
    one name, not that the directory is one task's: the review's second reading found that `tsk_Case` and
    `tsk_case` are two rows and, on a filesystem that folds case, one workspace and one branch. So the kept
    layout comes with an ownership rule. No two tasks of a project have ids that differ only in the case of
    ASCII letters: one rule on every platform, whatever the filesystem tells apart, kept by a unique index
    under SQLite's `NOCASE` collation, with the exact id still the key and no id ever lower-cased or
    rewritten. An import, from a 1.0 directory or from an export, and a restore refuse such a pair before
    they publish anything, together with a directory in `workspaces/` that the tasks they bring may not own.
    And before every reuse, merge, delete and cleanup a listing must hold the directory, or the branch,
    under exactly the task's name; a new workspace is an exclusive create. A filesystem that folds a name
    keeps the spelling it was created under, so what is reached through another spelling is seen as another
    name's and is never adopted or removed. The owner's 2026-11-21 answer settled the first four points of AP14.
    On 2026-12-23 the owner chose option one for the fifth point. Restore trusts the backup as this
    project's own state. It lists each existing workspace it would adopt under a restored task's exact
    id, discloses that trust and its risk, and proceeds on R78's typed confirmation or `--yes`.
    A backup made elsewhere can name an existing workspace, which the task's next run can enter and its
    cleanup can remove. Restore refuses a match under a different spelling. Archive import applies
    the same restore checks and consent (R117). T23 owes the switched-off synthetic test
    `db_backup_restore::restore_lists_the_workspaces_it_adopts_and_needs_confirmation`. Real-data restore,
    command wiring, #316, #596 and any new flag or format require separate authorization. This decision
    answers the security review's finding S2, which showed the first layout (`blobs/events/ab/<run id>`) leaving the data directory
    for a run id shaped like a path. The descriptor calls exist, without `unsafe`, in `nix`, which the workspace
    already depends on and already uses this way (`crates/orch-daemon/src/ops/transport.rs`); `orch-infra` needs
    its `fs` and `dir` features turned on, which adds no crate. The PR that adds the module does the §4.8 check
    on a capability-style crate such as `cap-std` before it settles on `nix`, and the contract is the same
    either way.

21. **Input from outside is measured before anything is built from it.** A 1.0 source file is content from
    elsewhere, whatever directory the owner named. Each limit is checked on the bytes or a parser's events, by code whose memory and stack do not depend on what the input says
    about itself, and no limit is a deadline. For a 1.0 document the limits are bytes, nesting depth, node
    count, aliases, and the nodes and bytes of the document as expanded, with one budget for every
    expansion whether an alias stands as a value or under a merge key; an explicit YAML tag is refused. The
    numbers are those of 1.0's own guarded reader where it has them (1 MiB, 64 aliases, 200,000 expanded
    nodes), so that a document 1.0 wrote always passes and aliases and merge keys are still resolved as 1.0
    resolved them; four rules are stricter than 1.0's reader. Three are new (tags, depth 64, expanded bytes
    4 MiB), and the spec's point AP15 puts them to the owner. The fourth is that a stream holds exactly one
    document: 1.0's reader allows at most one and reads a `config.yml` whose stream holds none as its
    defaults (the spec's fact F18). This decision said "three rules" until 2026-11-22 and was wrong in
    that. Whether such a `config.yml` is refused, with a statement that 1.0 read it, or is imported as the
    empty mapping is the spec's point T21-C1; the owner has not answered it, and the spec drafts the
    refusal from that point's default. An import checks its whole source, as its dry run does, before it
    writes anything. The spec's "Import bounds" holds the limits and test vectors. This decision
    answers security review finding S1. A 40,001-byte document could nest 20,000 deep and a 412-byte
    document could expand to 100,000,000 scalars inside the first draft's byte bound.

22. **A cutover refuses while 1.0 work may still run, and a 1.0 run after it is detected.** 1.0's own recovery
    keeps a local entry whose pid is alive and a remote entry whose peer is registered, and a 1.0 stop leaves
    both behind. Closing them would send their tasks out a second time. So the import refuses while a local
    process of a run exists or any remote run is recorded, and names it (R119); it does not trust the peer
    registry, since removing a peer there stops nothing on the peer. It asks only whether the pid's process
    exists and whether its process group still has a member, and never signals: 1.0 makes each agent the
    leader of its own group, a child can outlive the leader, and a 1.0 entry has no
    start time, so the pid may be another program's. The owner ends the work with the 1.0 daemon or names the
    run as ended. A run the import closed is never attached again (R120). The import keeps the size and hash
    of `state.json` and of each index, and a 1.1 start refuses when they have changed, because a 1.0 daemon
    ran meanwhile (R121). Where an index and an entity's file differ the file wins, since 1.0 writes it first
    (R122). The importer still writes nothing under `.orchestry/`.

23. **The writer never checkpoints, fails by class, and a finish is on disk before it is queued.** Automatic
    checkpointing is off on the writer's connection, and a second connection runs passive checkpoints, so no
    commit carries one (R126); a long pooled read is interrupted once the backlog is large (R127). Both rules
    act on the log's backlog, the frames not yet checkpointed, kept from the writer's commit callback and
    each checkpoint's result. Neither acts on the length of the log's file, which SQLite does not shorten
    after a checkpoint. With `synchronous = NORMAL` a commit is not synced and a checkpoint is; the proposal
    under AP13 is `fullfsync` and `checkpoint_fullfsync` on, so that on macOS a checkpoint's sync is a full
    flush and is measured as one. Since 2026-11-21 its cost is not measured in release 1.1, and both
    settings are built as the spec's R126 states them (the note at the head of decision 12). A failure from
    outside a transaction's logic is retried with nothing dropped, or fails the writer, which then refuses
    mutations and reports itself without the database (R128); an idle writer never fails for having nothing
    to commit. A run's finish is written to a spool file and
    synced before it waits for the writer, and recovery applies it before it judges the run, so a restart
    behind a locked or failing database does not turn a finished run into a cancelled one (R129). When the
    spool write itself fails, the finish is kept in memory, retried and reported, and is lost only if the
    daemon is stopped before the file or the commit succeeds; the stop names it. Three rules were added
    after the resilience review and the method challenge, and their times and counts are proposals. Every
    checkpoint call is recorded with what started it and with its outcome, and any call that succeeded
    moves the timer, so a call that the size rule started delays the next timer call (R137). A stop
    closes admission, finishes the transaction in progress and takes queued work until a deadline.
    It then interrupts remaining reads and waits for the running checkpoint, with the lock released
    last. Events handed over and not committed are recorded in the
    spool and become a gap row at the next start (R139). Check cancellation between backup and export
    steps. If a filesystem call is still blocked at the deadline, the daemon logs the pending operation
    and step and initiates process exit at that deadline without extending it. The kernel retains the lock
    until actual process exit, when a new owner can acquire it immediately. A joined in-process stop
    returns incomplete at the deadline and retains custody of unsettled work and the lock through
    settlement. Events are numbered at handover, and a start continues above everything committed
    and everything recorded (R61). No committed or recorded
    number is given again; a number that was given and lost, for example with a killed daemon or with the
    power under `synchronous = NORMAL`, can be, and no gap row says so. The ranges of a stop are taken after the
    writer's last transaction, and a start writes no gap row over a committed event. The record is published whole
    and merged with one that is already there, and it is removed only when its gap rows can no longer be
    lost with the power. And the classes cover every connection: corruption
    seen by a read, a checkpoint, a query or a backup fails the writer, other failures there are counted
    and do not, and checkpoints that keep failing or a backlog that stays are reported (R140). Proven logical
    corruption of a live task (decision 26) is in the same fatal class.

24. **`orch db query` reads fixed views under an authorizer; a backup stays in the data directory.** The
    command has its own read-only connection, an authorizer that denies by default, and run-time limits; it
    reads views that show no identity, token, stored request result or daemon setting (R74, R130). These are
    the `hooks` and `limits` features that decision 19 already names. `orch db backup` writes only into a
    directory it creates below `backups/`, mode 0700 with files 0600 (R75). The active parent shares
    the data directory's mount so that restore can rename replaced state into it. Refuse a crossing,
    including a bind mount, before storage or output changes. The refusal names `backups/`, tells the
    owner to correct the layout while stopped and idle, and gives export to another disk as the way to
    keep an external copy after the correction.
    Standalone backup measures the common filesystem before any backup bytes and before the manifest.
    It requires the floor plus remaining backup bytes. A separate workspaces filesystem is outside
    that budget. Export retains its existing checks. Before a migration the daemon makes its own
    copy (decision 7).

25. **Trust is turned on by named paths only, and an attention item holds no outside text.** `preapproval`
    is turned on by `policy.set`, `orch init`, the import of a 1.0 project whose agents use `auto`, and an
    import or a restore whose data has it on; every import and restore that turns it on names it in what the
    owner confirms, and none works in agent context, where `orch init` leaves it off (R133, following the owner's answer to AP5). An attention item's words
    are fixed for its kind (R131). A request key never applies to a credential operation, and authorization
    comes before a stored result is looked up (R134).

26. **A task is one typed detail record with derived projections, and its large text is behind explicit
    references.** Added 2026-11-23, after the owner's answers, by the lead's decision on the task mapping (option
    A of two); the owner's merge of this text ratifies it. The first migration's `tasks` row and its membership
    tables cannot hold the domain's `Task`: `workspace`, `proof`, the review lists and the optional `scope` and
    `attachments` have no column, the membership tables are keyed by value and so lose order, repeats and the
    difference between an absent and an empty list, and a text over 64 KiB needs references that a NOT NULL
    text column cannot discriminate. One numbered forward-only migration adds `task_details` (the complete typed
    task as strict JSON, the only authority) and `task_blob_refs` (project-scoped reachability and chunk
    rows). The `tasks` columns, the distinct membership sets and the `blobs` rows are derived from the same
    value in the same operation and are checked against the detail on every read. A text up to 65,536 UTF-8 bytes
    stays inline; a longer one becomes one blob object, or objects of 67,108,864 bytes when it is longer
    still, named by a tagged JSON object that no text can equal and by ordered rows; a detail that is itself over
    65,536 bytes is stored the same way. A write publishes its objects first and installs every row in one
    savepoint, so a failure, caught or not, leaves the old row and its references readable. The `blobs` rows are
    written by row-only registration of the objects already published, which needs one crate-visible change in
    T11's reference helper (the spec's "Blob helper change"); the helper's `register` publishes by itself and is private. A read in the
    selecting snapshot answers `SqliteError::TaskCorrupt { task, check, locator }`, a variant that this decision
    adds, for an unknown format, a missing or malformed detail, a projection that disagrees or a broken
    reference, and never rebuilds a task from unordered sets. The error holds the task id, a bounded check code
    and a bounded locator, and no value, key, path or backend message, and it is classified before any public
    conversion. R140 had no stored-data error; the lead's decision of the same day extends its failure policy to
    this one: proven corruption of live task data is fatal, because reopening a healthy connection reads the
    same damaged task and cannot repair it. A live read, a page, a snapshot, a unit of work or a verification,
    query, backup or export that validates tasks returns the failure, discards partial results and trips the
    shared writer failure state until a restart; an absent task, a caller's or revision refusal, an admission
    timeout and a transient read or object-access failure stay ordinary, and corruption found only in an external
    import, backup or export file refuses that operation and leaves the writer usable. On the writer a fatal
    cause is latched even when the callback catches it, and aborts the transaction; a failed rollback is
    classified in both causes, a fatal one on either side wins, any failed savepoint rollback forbids the enclosing
    commit, and an ordinary failure rolled back to its savepoint may be caught. Timestamps stay the canonical millisecond strings that the goal adapter accepts. The file reference and SQLite return equal tasks for every input that the reference accepts, a text of at most 67,108,864 bytes; the split of a larger text is SQLite-only, because the reference's blob store refuses more than that, and only SQLite tests it. The migration
    backfills nothing. A populated predecessor is refused before any copy or intermediate migration, and again in the
    migration's own transaction, so a refused start changes nothing and repeats without growing the copies (the spec's
    "Task format v1 (SQLite)"). The
    optional `Task` fields, `proof` and `workspace_mode` among them, are absent for `None`; a present `proof` always
    carries `files_changed`. A write follows three rules of the lead's decision of the same day: `create` derives the
    creator columns once from the caller's `Principal` (`Owner` is `owner`, `Worker` is `daemon`, `Task` is `agent` with
    its fenced run; the importer records `import`), a write that leaves `done` preserves `landing_state`, and a
    revision-checked `delete` removes the task's `task_attachments` rows in its savepoint while its blob registrations and
    bytes stay for the sweep (R60). The owner of the attachment path concurred in the last. The format
    writes only the columns it projects from the detail: `review`, `legacy_proof` and `outputs` are never written
    from a `Task`. 1.0's recorded proof, which the spec's "Import rules" had sent to `legacy_proof`, is imported as
    the task's `proof` in the detail and `legacy_proof` stays NULL. The lead ruled on 2026-11-23 that this amendment
    of the approved rule stands as documentation groundwork; the owner's merge of this text is the approval. The
    importer implementation (T21) and live-copy access stay held.

27. **The other seven entity families extend the task format: one typed detail per entity, with the same references,
    and Agent, Team and Run first.** Added 2026-11-23 by the lead's decision on the Agent, Team and Run mapping
    (option A of two); the owner's merge of this text ratifies it, except the derived items that its last sentence
    names. The first migration cannot hold these families:
    an agent's `status`, `current_task`, `capabilities` and `remote` have no column and `autonomous` cannot tell an
    absent value from `false`; a team's members and task pool are keyed by value, so order, repeats and per-occurrence
    `role` and `joined_at` are lost; a run's payload `attempt`, supplied token `total` and prompt text have no
    column, and its `NOT NULL` claim columns and unique `attempt_no` cannot store a run that no claim made or two
    payloads with one attempt; teams and runs have no position; names are `UNIQUE` though the entity port accepts
    equal names. A migration adds `entity_details` and `entity_blob_refs`, keyed by project, family and identity, and
    uses the task format's tag, chunk rows, validation and read checks unchanged. The detail is the authority and
    every native row, member row and reference row is a projection checked on read. An unsigned 64-bit value is
    exact in the detail and projects to a signed column only through `i64::MAX`; a time stays the caller's string
    and projects to milliseconds only when exact; a name index replaces the unique constraint; a team's members
    become ordinal-keyed rows; a run's `attempt` is its own column, ordered numerically for one task's runs, and its
    claim tuple is either absent together or complete and is allocated only by the claim path; a rendered prompt is
    always a blob named by `runs.prompt_sha256`. An identity over 65,536 bytes is found by its digest and compared on
    its original bytes. The migrations refuse a populated predecessor, atomically and without row content, because
    no predecessor row proves its payload, its positions or its allocator history. One owner holds the registry.
    Seven of the ten items in the spec's "Derived, to be confirmed" are restated above and are not ratified by the
    owner's merge: they are the writer's derivations, and they stand only when the migration owner confirms or amends
    them in the first PR that builds them. They are (1) the one shared `entity_details` and `entity_blob_refs` pair
    keyed by family, (2) the digest as the way an identity over 65,536 bytes is found, and its form, (3) the `env`
    encoding, (4) a rendered prompt always a blob named by `runs.prompt_sha256`, (5) a time projecting to
    milliseconds only when exact, (7) the ordinal-keyed team member rows, and (10) the refusal of any populated
    predecessor row. The other three, (6), (8) and (9), are not restated here and stay in the spec's list. Item (3),
    and the detail-bytes half of (4), were confirmed on 2026-11-23 by the author of the inactive byte codec, which
    builds them: `env` is an array of `[name, value]` pairs, and the `prompt` slot is always a tag. The owner of the
    migrations confirmed all ten items on 2026-11-24, in writing, for the bounded design of migration 004, the first
    schema slice, and the spec's "Physical schema of migration 004" records the forms: the names of the new columns are
    settled there (item 1 of "Open in this section"), and two amendments follow from them. Migration 004 rebuilds
    five tables, `team_tasks` as well as `agents`, `teams`, `team_members` and `runs`, because a team key over 65,536 bytes needs a key form
    there; and an identity over 65,536 bytes is found by its digest in a column that sits beside an explicit form
    column, so a literal text that looks like a digest cannot alias it; every digest column is checked to hold exactly 64 bytes
    of lowercase hexadecimal characters, which refuses a NUL suffix. The confirmation is of the design: migration 004
    is inactive, writes no entity row and runs on no real database before T24, the native CRUD, the page merge of inline and
    indirect keys and the second migration are not built, and its independent reviews and gates are separate.

28. **Context, Config, Template and Goal use the same format, with provenance and original-byte order.** Added
    2026-11-23 by the lead's decision on those four families (option A of two); the owner's merge ratifies it, except
    that it relies on the spec's derived item (1), the one shared `entity_details` and `entity_blob_refs` pair, which
    the migration owner has not confirmed: "the same format" and a migration that "creates none" hold only while that
    pair stays shared (the alternative "A separate detail and reference pair for each family", below). A context
    entry keeps its original `created_at` and `updated_at` and an optional `ttl_ms` and `expires_at` independently, with
    no inference of one from the other and no implicit expiry filter in the port; its provenance (the principal's kind and
    exact identity, and, apart from them, an optional agent and run) is bound on `create` from the authenticated caller,
    lives outside the detail, and is kept by an update or a move whoever makes it. Config and template identifiers are
    opaque text. A goal keeps its integration and publication columns across typed updates, and its original time
    strings replace the staged adapter's canonical-only limit. The identifier order, the goal's `created_at` order and
    its default order (status rank, a present `updated_at` before an absent one, the original `updated_at` text
    descending, position, id) compare original UTF-8 bytes, also for an indirect key, and a cursor continues the same
    total order before it limits a page.
    Positions are allocated per project and family, kept by an update, moved by `move_to_end` and never rewound by a
    delete. A second migration rebuilds the four tables and creates none.

29. **The workspace port is task-aware, and a process enters the directory that was checked.** Added 2026-11-28 by the
    lead's ruling on the T12 workspace port (option 1 of two; the owner's merge ratifies it). Decision 20 and the spec's
    R106 and R118 require that a directory or a branch be shown to be one task's before it is reused, entered, merged
    or removed. The 1.0 `WorkspaceManager` cannot show it: `merge_back(branch)` and `get_changed_files(branch)` receive a
    branch and no task id, both callers hold the id and pass only the stored branch, and a well-formed branch of one task
    cannot be told from the branch recorded for another. A prepare result is two strings, so what `prepare` verified is gone
    when the process is spawned in the directory. A companion port, `TaskWorkspaceManager`, sits beside the old one and
    changes none of it (`docs/TRAITS-FROZEN.md`, Amendment 4). Its merge, changed-files and cleanup take the task id and
    the recorded branch as two arguments, the id coming from the run or lease the engine bound to the call and never from
    the branch, the proof, a stored path or a title. The whole branch shape is checked against that id, including the id
    fallback slug, and the branch is acted on only when the repository's own listing of `refs/heads/` holds it, loose or
    packed, and then by the checked ref or the object it resolved to. A directory is one component below `workspaces/`,
    opened without following a link, listed from its held parent under exactly the id's bytes, the same device and inode as
    the entry at that name, created exclusively and checked again; a failed check removes only the empty directory that this
    call's own exclusive create made and observed (decision 31 of 2026-11-29 replaces the earlier phrase "provably the one
    just made", which no available primitive can satisfy, and states what the observation does not show). A reused checkout is judged by its own branch, after a title change too. The directory is
    held by a process-local handle from the preparation to the creation of the process, which is entered by that hold after
    the check is repeated; the handle is never stored or serialised, and after a restart the engine prepares again from the
    trusted task. The old port, `PrepareResult` and its bytes, shared mode, remote agents, the file daemon and orch-peer's
    protocol stay as they are until T24, and no method of the new port has a default body that reaches the old one.
    The docs, the core trait and its doubles, the confined-directory helper, the workspace implementation and the engine's
    process entry are five slices with five owners; mutually dependent changes land as one integration candidate. The
    decision releases the contract work only and moves no first-use or acceptance hold of T12. Three points are open (the
    spec's "Workspace port and process entry"): how a held directory reaches a child through `ExecuteParams` and
    `SpawnOptions` (decided by decision 30), how the review criteria at completion obtain a handle, and what shared mode
    carries.

30. **A process is created held, its identity is committed, and only then is it released.** Added 2026-11-29 by the
    lead's ruling on the T12 held process and directory entry (the owner's merge ratifies it). Decision 29 holds the checked
    directory until the process exists; the spec's R96 asks that the run's pid and start time be committed before the agent
    runs. `ProcessManager::spawn` does neither: it returns a child that already runs, and takes its working directory as a
    `PathBuf` that is looked up when the child starts. A stop between the spawn and the commit leaves an agent that no row
    names, on a workspace that recovery hands to a second run. A companion port, `HeldProcessManager`, sits beside
    `ProcessManager` and changes none of it (`docs/TRAITS-FROZEN.md`, Amendment 5; the spec's R146 and "Held process
    start"). It creates one child that leads its own process group and cannot run the agent's executable, its loader or
    their hooks, reports the kernel's pid and start identity, and takes the checked directory by borrowing its handle, so
    that the child's working directory is the object that was checked and not a name looked up again. The engine commits the
    run as `running`, with the pid, the start identity and the prompt's blob reference, in a second transaction that checks
    the run's expected revision and its lease; it then releases the child once, by consuming its owner, after a durable
    receipt. A commit whose outcome is unknown keeps the child held and is decided by a reread through a fresh snapshot
    that must match this transaction's result exactly; every other failure aborts the child and reaps it. A held child
    exits without running the agent when its daemon is gone or its release channel is lost, even if another process holds a
    copy of the channel. After a restart nothing holds release authority: recovery takes a recorded process to be alive
    only when its pid is observed with its recorded start identity, and never replays an earlier generation's start. The
    decision refines decision 29's open point 1: `ExecuteParams`, `SpawnOptions` and the adapters do not change, and how an
    adapter's command line reaches the held start is left open (the spec's open point 1 of "Held process start"). The
    start identity is recorded in the run: an amendment of 2026-11-29 (the lead's decision, task tsk_tlBG6Jd, option A)
    gives the `Run` an optional `process_start`, a member of its authoritative detail beside `pid`, and `runs.local`
    derives the same member beside `pid`. The held producer supplies it as opaque text of 1 to 256 bytes without a control
    character (the bound and the character rule are proposed here and stay proposed: the format owner built them at `16c33a141`
    and the held core's source applies the same predicate at `94e6adbf8`, a static comparison, but the rule is written in two
    places and the owners' agreement is not recorded; the spec's open point 1 of "The start identity of a process"), and the
    storage keeps its exact representation and validates it when it decodes it. The record is built and inactive at
    `16c33a141`; the spec's *Status* in that subsection says what was run and what is still held. A lease fences the
    operation and can expire or disappear while the run survives, so a column of `leases` would lose the identity; a table
    keyed by run would copy the run's association and add a consistency check; the JSON projection that exists takes the
    member, so migration 004 is not edited. The second transaction records the pid and the identity together and a pid
    never goes in without one: a token without a pid is refused, and a detail and a projection that disagree are a
    stored-data error. An identity that is absent (a run from before the amendment, or an import) is unknown, is
    preserved as absent through every round trip, and is never made up from a pid, a clock or a later observation. R41,
    R96, R100 and `process.stop` treat a pid as the recorded child, or signal it, only with a verified matching identity
    and the run or lease authority that each requires; a pid with no identity is not alive and is never signalled (the
    spec states this as the reading of "a verified matching identity" that the lifecycle owner confirms, open reading 3
    of "The start identity of a process"). An amendment of 2026-12-30 (E761, signed by the supervisor with three
    clarifications; amended on 2026-12-30 by E773 signed option 1 and clarified by E777 signed six points) adds one authority to that list: after claims are closed and every own worker is joined, the daemon
    that owns the data directory may stop, by `stop_identified` with 10 seconds of grace that every survivor of one stop
    shares, a local run that holds an earlier generation's lease in the directory's current lineage, under the same
    agreement of the detail, `local` and the observed identity, and never a replacement, a remote run, an imported or
    backup pid or a run in protected custody. Each survivor is settled immediately as soon as its own exit is confirmed,
    never waiting behind a slower sibling. The native stop keeps its 10-second grace, its T0 + 11 s writer cutoff (E868) and
    its 19-second answer bound. The stop writes no intent, so a crash before the settlement leaves the
    lease for R41; it confirms the original process gone before one fenced transaction applies R41's judgement of a run
    whose process is gone, with 1.0's shutdown result for an owned task (retry or failure, never cancellation, and R41's
    transfer rule before that). Under E773 option 1 and E777, a survivor whose exit is not confirmed before the T0 + 11 s writer
    cutoff is not settled in this stop, whatever used up the time (its own grace or the daemon's own workers before it):
    its rows and lease stay untouched, the stop maintains a live inventory (excluding settled siblings immediately) and
    names run, task and pid of each open case once before the 19-second bound and before returning — independently of
    pending reads, a late writer or a pending process manager — and exits 1. An entered settlement write whose outcome
    is unknown is reported as uncertain (neither open nor settled). Restart applies unchanged R41, which rechecks
    identity: a matching live survivor remains leased; only when its process is gone does R41 close the run and cancel
    the task it still owns, and then the operator retries it (no automatic retry; logs and notices never promise
    unconditional cancellation). Where the process cannot be observed, the records disagree, the authority is lost or
    the exit is unconfirmed, it likewise changes no row and no lease, names the case once before the bound and exits 1.
    Coverage begins when startup hands inventory to the stop: if a parked startup has supplied no inventory, the stop
    explicitly reports `inventory unavailable`, is unclean, exits 1 and never implies all cases were identified.
    Startup (R41) is unchanged and signals nothing on survivor judgement (existing replay of separately authorized
    `process.stop` intents at startup is unchanged). The
    import keeps R105 and R119: values from a source are data, and a 1.0 directory has no identity to import. The
    mechanism is the producer's, under `unsafe_code = "forbid"`. The core port and its double, the producer in `orch-infra`, and the
    engine's consumer have separate owners, as decision 29's slices do. The decision releases the contract work only and
    moves no first-use or acceptance hold of T12; the file daemon launches as before until T24.

31. **Release 1.1 claims the empty directory that it observes after its own successful create, and accepts six same-user
    residuals.** Added 2026-11-29 by the owner's disposition of the workspace-ownership escalation (option A, "amend the
    rule"), and extended the same day by the owner's disposition of escalation 14 (option 1, "accept as sixth risk").
    Decision 29 and the spec's R118 and R145 (2) let the daemon remove only a directory that is "provably the one
    just made". The producer design (task tsk_hlNhG0p) found that no primitive in the reviewed set can show it: `mkdirat`
    returns a status and no descriptor, so the open that follows supplies a handle to the object that it observed, and a
    same-user substitute with the same name, type, owner and mode is indistinguishable from the directory that `mkdirat`
    made. The owner ruled that for 1.1 the daemon may claim the empty workspace directory observed on open after its own
    successful `mkdirat`, and accepted five same-user residuals: substitution at the claim, Git writes during a
    replacement, removal of a substituted empty directory, recursive cleanup that goes on through a held descendant that
    has moved outside the workspace, and Git ref deletion. Each is reassessed at 2.0, when workers are separate
    processes. The independent security challenge (task tsk_QE-_0KC) accepted the actor assumption with narrower wording
    (a process with effective access to the namespaces in question, not every process of the same user id), accepted the
    primitive limits for the reviewed set only, and required corrections that this decision adopts. The claim is made only
    by the operation whose own `mkdirat` succeeded: an empty directory that this call did not create, however it came to be
    empty, is refused and preserved, because the ruling does not cover it. A removal begins with a read-only preflight that
    refuses an invalid relationship between the caller, the task and the recorded branch before anything is changed, and
    then runs contents, name, administrative entry and branch in that order, each phase only if the one before succeeded,
    with the administrative entry taken from the verified checkout's own two-way link and never inferred from a name. It
    does not resume after a partial failure: the proof that it destroys cannot be rebuilt, so a repeat refuses and
    preserves what remains. Descents refuse to cross a mount, failing closed, by `openat2` with `RESOLVE_NO_XDEV` where the
    helper's owner can use it. Foreign-task state, uncertain ownership, partial failure and ordinary mistakes keep the
    refusal and preservation of the binding decisions everywhere outside the six residuals. The sixth residual is Git's own
    recursive removal, by pathname, of what `git worktree add` and `git clone` made when they fail or are interrupted: the
    independent review found that during a failed or interrupted initialization Git can recursively remove a non-empty
    same-user substitute at the workspace path, and the contents are lost. The owner accepted it as the sixth named risk for
    1.1 beside the five above and asked that it be reassessed at 2.0 with them. The owner authorized neither a mechanism
    that excludes it nor a restriction of 1.1's creation and fill to shared mode and the reuse of a verified checkout, so
    the creation and fill of a new directory by Git is not held on this account, and a request for either alternative is a
    new owner decision. An ordinary failed fill leaves a missing name that is not a mismatch (in worktree mode Git removes
    the directory and its own administrative directory and leaves the branch), and the failure path removes contents and
    name only and never an administrative entry or a branch. The decision changes no core signature, no process port, no
    schema and no wire, moves no first-use, qualification, activation, integration or publication hold, and does not choose
    the isolation design of the owner's option C. The spec's "Claiming, filling and removing a task's directory" is the
    contract and holds the vectors.

    The 2.0 reassessment also covers concurrent changes to the data directory during restore by programs
    with the restoring user's own filesystem access. Risks reachable through backup contents, another user
    or an ordinary orch process still block restore qualification.

### Checked worktree merge conflicts

A conflict with a confirmed abort is settled as Review without closing admission. Git must have
reported unmerged index entries for the intended merge and the checked abort must have exited
successfully. The finish replaces the run warning with the conflict, publishes the integration
failure through the existing task summary, and refuses cancellation requests already waiting on
that run. Any uncertain Git failure keeps the warning and closes admission.

### Packed backup for export (owner, 2026-12-24)

The owner replaced the separate export format with a packed backup. O1 gives 1.1 one project
per data directory. Take a consistent SQLite copy, the blobs it names, and one manifest with
file hashes. Export packs it into an uncompressed 0600 archive and gives one line of notice.
Import into a data directory without a database uses confined extraction, the exact backup
layout and hash verification, followed by restore with confirmation and a new lineage.
Preflight both discovery entries and bind the authorized destination project directory in the
staged database. The backed-up path stays in the snapshot and grants no filesystem authority.
Keep the seven-member restore and complete the record and pointer under its durable marker.
Only recovery of that same marked import may continue after database installation. The whole
database carries SQL history, which grants no old-lineage authority.
[The storage spec](../specs/2026-11-20-sqlite-storage.md#an-export-file) specifies R80 and R113 to R115.

#### Archive recovery marker (2026-12-25)

Use a separate numbered document and writer for archive recovery. No released binary through
1.0.0 reads or writes the restore marker. Read the format number first and keep the 4 KiB cap.
The format 2 archive marker carries the project ID, the SHA-256 of the admitted archive and the
discovery transition in addition to the regular restore fields. The marker's project ID and
archive digest must match the separate recovery record. The marker's manifest digest binds the
retained input. Recovery parses the exact bounded manifest bytes that match that digest and
verifies the retained tree through confined, mount-refusing opens. It checks database files as
bytes and opens no SQLite connection.

The first writer shall store record format 1 as one JSON object of at most 64 MiB in
`archive-recovery/record.json`, a 0600 file beside the verified extracted `input/` in private
0700 scratch. At confirmation it records the exact `task_ids` from the verified snapshot, the
Linux kernel `boot_id`, the selected destination, the discovery expectations and the confirmed
workspace adoptions. The held data-directory lock, private scratch and marker binding protect
the task IDs along with the other record fields. Recovery uses those IDs for adoption checks.
Recheck the destination and required absences after consent before creating an absent record
parent through the checked data-home handle. Bind the created directory's identity. After
valid consent, a subsequent failure can leave that empty private parent. Require the canonical
UTF-8 mapping plus one newline and R107 syntax and byte limits even for a prospective record.
Sync the retained input through mount-refusing opens and durably publish the record before
the marker. Every rewrite records the current boot ID and identities that passed recovery
verification under the lock. Before publishing, check the same destination with exact live
identities. Sync the update before the action it authorizes. The writer replaces the record whole, through a synced temporary file in the
same scratch directory. A rewrite on a later boot records a staged discovery identity whose file
is not at its name as absent, so that publication binds a new file.

Recovery refuses a missing, unreadable or malformed recorded or current boot ID. On the same
boot, compare both device and inode with the recorded identity. Across boots, omit only the
comparison with the recorded device number. Canonical paths, inodes, applicable type and owner
checks and bound contents still apply. The current named and locked data-directory identities
must match exactly, and current mount and link checks still apply. After reboot, recovery
accepts an owner-selected replacement volume at the same path if its inodes and bound contents
match and the other checks pass. Those observations cannot distinguish it from the original.

Publish and sync the discovery transition before writing either discovery entry. Publish or
verify the project record and successfully sync its parent before publishing the pointer. Keep
the final syncs of both files and both parents, including a second sync of a shared parent.

Both recovery commands use existing destination and project selection and refuse drift.
Before the transition, abandonment alone may proceed when drift is confined to the two
discovery entries. It leaves both entries as found. The archive importer retires only proven
scratch at one private, exclusively created name outside the ordinary sweep. Establish marker
absence, sync the data directory and reclaim before checking for an existing database. Before a
record exists and after its removal leaves empty scratch, the proof is the exact name, directory
type, owner and mode under the lock. Identify and preserve unverifiable scratch in the refusal.

An unknown number reports that a newer orch wrote the marker. It gives no manual recovery
referral. T26 gives recognized archive recovery its own section and requires both discovery
entries to be finished and verified before manual marker removal. Qualify plain recovery first.
Archive import publishes only when its own recovery is complete and qualified. See the
[archive recovery reference](../reference/archive-recovery.md),
[format and recovery order](../specs/2026-11-20-sqlite-storage.md#archive-import-destination-and-recovery)
and [pending archive proofs](../plans/2026-11-20-sqlite-storage.md#archive-import-proof-plan).

### R119 owner statements in the import manifest

**Decision accepted for R119. Draft #1156 implements the repair. Linux CI qualification
is pending.**
Use a separate `assume_stopped` family in `import_manifest` to retain the owner's first
statement for each explicitly named run. Ordinary recovery keeps its own receipts and
digests. This adds an on-disk resume family with the existing table and state-plan digest.
The approval is limited to R119 and leaves the import and activation requirements in force.

Session begin reads the committed state prefix. Each owed statement is written in a
bounded transaction after the daemon's state checks. Completed verification uses each
retained statement's positive recording time, the same project's retained `state.json`
hash and that project's recovery proof for the run. It can detect inconsistent surviving
rows. A wholly missing statement cannot be inferred. Completed replay can repair a missing
pointer and creates no statements. A named local run whose process or group still exists
needs confirmation. On Linux the CLI may ask for `confirm import` on terminal stdin and
stderr after the initial refusal returns and releases its locks. The answer gives the
same consent as `--yes` for the original names, including a named run whose PID or finding
changes, and for R133 preapproval. The CLI discloses both before the answer. One fresh
pass can refuse again and asks no second question. Dry runs and redirected terminal
streams require `--yes` when confirmation is needed. Linux CI qualification is pending.

The previous importer refuses an unfinished destination containing this family. To roll
back, keep the unfinished destination intact and start a fresh import from the untouched
1.0 source into a fresh destination, or finish the import with a reader that supports the
family before reverting where the completed destination is independently known to be
compatible. There is no supported downgrade in place. The
[manifest reference](../specs/2026-11-20-sqlite-storage.md#r119-owner-statement-manifest)
defines the row and its limits.

## Alternatives considered

- **Keep files and add indexes, a journal and file locks.** Each 2.0 need (atomic claim, fencing, paging,
  idempotent requests) would be a hand-built piece of a database, against ARCHITECTURE §4.8.
- **Both backends for a release, kept in step.** Two writers of truth, a sync that can diverge, and double the
  test matrix, to buy a rollback that the untouched `.orchestry/` already gives.
- **A reversible import (export back to 1.0 files).** 1.1 records facts 1.0 has no place for (revisions,
  epochs, usage by model); a round trip would be lossy and would have to be tested as a product feature.
- **An embedded key-value store (redb, sled, LMDB).** No SQL for `orch db query`, no FTS5 for 1.2, and
  secondary indexes and filtered paging written by hand.
- **SQLx as the library.** Its asynchronous pool does not replace the priority writer orch needs in any
  case, and the checked driver has no safe wrapper for an online backup: that would take the raw handle and
  `unsafe`, which the workspace forbids.
- **Postgres now.** A second process to install, start and back up on a single-machine install that must work
  from one start command. It is listed after 2.0.
- **Several writer connections relying on the busy timeout.** Writers would wait in an order SQLite chooses,
  so a claim could wait behind a 5-second prune. One writer makes the order ours and makes lane budgets
  testable with a fake clock.
- **One database per project.** A claim and its lease would still be one database, but daemon-wide tables
  (identities, attention, request keys) would need a second file and cross-file transactions in 1.5.
- **Run events kept as JSONL for good.** No transaction with the run row, a second pruning and backup path,
  and no tail read by index. Kept only as the measured fallback of decision 12, and since 2026-11-21 not
  built in release 1.1 at all (the note at the head of decision 12).
- **Hold events out of SQLite until a latency measurement has passed.** Decision 12 as it stood until
  2026-11-21, with the fallback for a miss. Deferred by the owner on 2026-11-21, whose words are in the
  spec's record I: latency is not a concern of this phase. What that gate asked for before any product code
  stored an event is not built or run in release 1.1: a measurement campaign, a method with points still
  open, and a second event path as its fallback. Correctness and data safety gate release 1.1. The first
  run's miss on macOS is on record (issue 98), and this choice does not answer it.
- **An in-place conversion of `.orchestry/`.** It destroys the only rollback.
- **A reorder on every save, kept inside the port.** It is the 1.0 rule the owner removed: it makes every write
  an ordering side effect that no caller asked for and no index can serve.
- **Epochs as a plain counter, raised by a constant at restore.** It guesses how many epochs were issued after
  the backup; decision 16 does not need to know.
- **Keep ids in file names and validate them.** A check on every path builder holds only until one caller
  forgets it; 1.0's wire and domain id types check a length and nothing else. A name the daemon computes
  cannot be shaped by its input, whatever a later caller passes.
- **Hash only a directory prefix of the id.** The first layout: the basename was still the id, and it escaped.
- **A generated event-file name stored in a column.** As safe, but a column, a lookup before every append and a
  second thing for backup and export to keep in step; the derived hash needs none.
- **Resolve and compare paths (`canonicalize`, then a prefix test).** It races with a link planted between the
  check and the use, and it follows the link it was meant to refuse. Descriptor-relative calls do neither.
- **Name workspaces by a hash, with a mapping for the ones that exist.** No id would be a path component, and
  no project would be refused for two ids that differ only in case. But every agent would see a new path,
  the branch `orchestry/<task id>/...` would keep the same alias unless it changed too, and each mapped old
  name would still need the ownership rule that decision 20 now has. The rule alone is the smaller change;
  the owner kept the layout under AP14.
- **Refuse a pair of ids only where the filesystem folds case.** A project with such a pair would import on
  Linux, and its database, backup or export would then be refused on macOS: whether stored state is valid
  would depend on the disk under it, and a moved project directory would meet the alias later.
- **Lower-case every task id.** It rewrites ids that messages, branches, results and agents' own notes
  already hold, and two ids would still become one.
- **Record each workspace's device and inode as its owner.** It binds a task to one object, and breaks when
  the project directory is copied, restored from a file backup or moved to another disk, which changes every
  inode and no name. The listing answers the question that matters, under which name the object was made,
  and survives all three.
- **Rely on the parser libraries' own limits.** `serde_yaml_ng` stops at 128 nested collections, `serde_json`
  at 128, and both refuse the review's depth document today. Those are properties of two versions of two
  crates, not rules of this project, and neither counts what a document expands to.
- **Refuse every alias and merge key.** The simplest rule, and 1.0 resolves merge keys: a `config.yml` that
  a person wrote with `<<` would stop its project's import. The expansion is bounded instead.
- **A time limit on the parse.** 1.0 had one and removed it: it could not stop the work it timed, so a slow
  failure became one that never ended.
- **Run the parsers in a child process under operating-system limits.** A second defence worth having some
  day, and not a portable one: the review could not set a data-size limit on macOS. The budgets hold by
  construction on both platforms.
- **A separate logical export format.** A second row and blob encoding adds a reader, inventory
  and fidelity proofs even though 1.1 has one project per database. The owner chose a packed backup.
- **Close in-flight 1.0 state without looking at any process.** The first answer to the security review: no
  value of a source then chooses a process to examine. A run still at work on this machine or on a peer is
  then dispatched again, in the same workspace or with a second merge. Refusing costs a blocked import when
  a pid was reused or a peer is gone for good, which the owner clears by naming the run.
- **Stop surviving 1.0 processes from the import.** A 1.0 entry holds a pid and no start time, and the file
  that holds it is input. Nothing shows the process to be the run's.
- **An epoch floor taken from the clock.** The first draft of decision 16. It needs no new field, and its
  promise about numbers fails on a fresh directory with the clock set back. The owner chose the lineage.
- **A release between the engine's move and the switch, or SQLite chosen for each project in 1.1.** The red
  team's "path not taken". Neither is the two-backends-in-step design rejected above: each project would
  have one writer of truth. The first separates an engine regression from an import defect at the cost of a
  release; the second gives field use of the importer and two tiers of guarantees, and changes a binding
  decision of the goal. This ADR keeps one release; the spec's AP20 puts both to the owner.
- **Replace the state in place, part by part, with no marker.** What the first text of the restore implied.
  A stop between two parts leaves a database beside the other state's blobs with the lock released, and
  the next start cannot tell. Rejected for decision 16's staging and marker.
- **Keep the whole state in one directory and swap it with one rename.** Fewer renames. It still needs two
  (the old out, the new in) and so still needs the marker, since a start between them would find no state
  and make a new one; and it moves the database, which changes the layout that decision 5, the backup and
  the names of decision 20 all rest on. The marker makes several renames as safe as two.
- **Write the restore's marker in place, and tell what a stopped restore has left from where the staged
  parts lie.** The text read at `a914e78`. A stop between the marker's creation and its write left a marker
  that neither command could read. And a staged database has no `-wal`, so a missing staged `-wal` read as
  "moved in" could leave the new database beside the old log. Rejected for publication by rename and for
  the marker's list of members, with every replaced member moved out first.
- **Open the moved-in database for the restore's last check.** The text read at `3c50293`. Opening a
  database in write-ahead-log mode makes a `-wal` and a `-shm`, so a stop inside the check left both at
  a live name beside the new database, which is the layout that both commands must refuse, and nothing
  could finish the restore. Rejected for a check that reads files only: the staged file is read back
  before the marker is written, and its hash is compared afterwards.
- **Open it read-only and immutable, or call the check's own leftovers
  expected.** The first rests on what such a connection does with a database in write-ahead-log format
  in the bundled build, which the spec's F13 records from a report that is not yet delivered or
  reviewed; the second rests on what an interrupted connection leaves in a log. Neither is adopted,
  because the recovery of a restore should not depend on either, and the hash needs neither.
- **Refuse an abandonment whenever the scratch directory is gone.** The text read at `3c50293`. An
  abandonment removes that directory itself, before the marker, so one that was stopped there was
  refused by both commands. Rejected: the refusal holds under `forward` only, and under `back` the end
  of an abandonment is tested first.
- **Remove the stop record as soon as its gap rows commit.** Under `synchronous = NORMAL` a loss of power
  can take that commit back after the record is gone, and the gap is then lost without a trace. Rejected:
  the record stays until the rows are durable. The same question for a finish file is open (item O8 of
  the red team's review of `196f9087`, which is not the spec's open point O8).
- **Read "one platform alone" by cell and not by kind of limit.** Under it two different misses in one
  cell, one on each platform, select the fallback, although neither platform shows the other's miss. Not
  adopted: the owner was shown both readings and the case in which they differ, and chose the reading by
  kind on 2026-11-21 (decision 12). Neither reading shows a cause.
- **Let a data set that only fixes a defect start without the owner's word after a miss.** A data set
  with a defect has the headline of the defect whatever it missed, so a rule that reads the headline
  would let a second campaign follow a miss unasked. Not adopted: the owner answered "ask first" on
  2026-11-21, with no exception for the fix of a defect (decision 12).
- **Stop at any mandatory miss, select nothing, and keep the kinds as names in a report.** One rule in place
  of four
  answers: simpler to apply, and it asks the owner every time. It also removes the one case that the owner's
  ruling of 2026-11-21 decides, the selection of the fallback for a miss attributable to events, and so
  amends that ruling. Not adopted: the session that answers under the owner's delegation withdrew it for
  that reason, and the kinds stay operative with the fallback still selected for an eligible data set whose
  every miss both platforms show in one cell, population and kind (decision 12). The owner can choose it; it
  would be recorded as an amendment of the ruling.
- **Finish a frozen data set on both platforms although the first platform missed.** It completes the
  comparison across platforms in one campaign. Not adopted as the default: "ask first" must not depend on
  whether two platform blocks are called one data set, so the second block waits for the owner's word, and
  so does the replacement of a set of five while a mandatory miss stands (decision 12). The cost is that an
  early miss leaves the data set incomplete until the owner allows the rest. What is done with a block that
  is already running when the miss is seen is not decided here (decision 12).
- **Let any miss of the revised budget select the fallback.** The direction's first sentence. A miss in a
  cell with no events cannot show that moving events to files would help, and the fallback would then be
  built and miss the same way. The owner amended the sentence on 2026-11-21 (decision 12).
- **Add a test of cause to that ruling**: require that the cell without events passes in the same block, or
  add a cell with a burst and no events. The red team proposed both. Neither is in the owner's ruling, the
  first makes the choice depend on cells run hours apart, and the second changes the cells and their count.
  Not adopted; the spec applies the ruling's words and marks where it reads beyond them.
- **Count a run on a busy host as valid.** The earlier text of the method. It is realistic, and it lets a
  colleague's build decide a verdict that cannot be run again. ADR 0013 decision 22 already rules the other
  way for timing samples, and this ADR follows it without amending it.
- **Count a size checkpoint toward the two timer checkpoints**, or end the stop only when every queue is
  empty. The first would report coverage that the run did not have, and whether the coverage rule should
  change is left to a reviewed revision of the method. The second has no bound while the writer retries.
- **Automatic checkpointing left on.** SQLite's default, and what the first measurement ran with. The
  checkpoint then runs inside whichever commit crosses the threshold, a claim's included.
- **Diagnose at the first budget before anything else.** The recommendation until 2026-11-20: run the first
  experiment again with checkpointing moved off the writer and one event transaction for all runs. The owner
  chose a revised workload and budget instead. Both changes are in the design in any case (decisions 9 and
  23), and the revised method measures them with a real checkpoint in every repetition, which a 12 s cell
  with automatic checkpointing off never held.
- **Act on the length of the log's file.** One `stat` and no counting. The file keeps its length after every
  frame has been checkpointed, so a rule on it stays tripped until the daemon closes. Setting
  `journal_size_limit` would shorten the file when the log starts again; the backlog needs no such setting
  and is what a checkpoint and a held-back read actually change.
- **Let an earlier-lineage finish record its outcome on its own run.** It keeps usage for a run that a
  restore superseded. It is also a write by a caller that decision 16 calls stale, and what it may write
  would need its own contract. Recovery closes such a run instead.
- **Results kept in memory until they commit.** No file, and a daemon restarted behind a locked database
  loses the result and cancels the run.
- **`orch db query` on every table, guarded by reading the SQL.** A filter on text is a parser to keep
  correct; the authorizer sees what the statement does.
- **Skip or set aside a source file the import cannot read.** The import always finishes, and a task can be
  missing from 1.1 unnoticed. The spec's AP17 puts it to the owner.

- **A versioned envelope inside an existing column** (`outputs` or `legacy_proof`, or the opaque `review`).
  It avoids a migration and costs the meaning of a column that later phases own, a second reader for each
  phase, and a harder move later; it also leaves the reachability of objects to a scan of JSON. Rejected: the
  `outputs` and `legacy_proof` columns are kept for later phases (R19), `review` is named in no list, and a new
  table is cheaper than a competing meaning.
- **Only the missing fields in a side record, native rows authoritative for the rest.** Two authorities for
  one task: a row and its side record could each be right and still disagree, and order and repeats of a list
  would still need a place. Rejected for the single authority of decision 26.
- **Normalizing on write** (sorted or deduplicated lists, an absent list read as empty, a truncated or
  second-precision timestamp widened). It would make the reference and the adapter differ on the same typed
  value and would change what a task says. Rejected: the conformance suite compares equal values.
- **A prefix or a marker string in the native text columns for a referenced text.** A marker aliases user text,
  and a prefix keeps bytes that R97 moved out. Rejected for an explicit tag in the detail.
- **Return `TaskCorrupt` to the caller as an ordinary error and reopen the connection.** It is the class of a failed
  pooled read. Rejected: reopening a healthy connection reproduces the same damaged task and cannot repair it, so the
  writer would go on mutating, granting claims and checkpointing beside data that it knows is damaged. A transient
  failure, which a reopen can cure, is kept ordinary.

- **A versioned envelope in the existing columns of these families** (`agents.config`, `runs.local`, the `value` and
  `body` columns of context, config and templates). It saves a few native columns, but it repurposes columns that
  have a meaning, still needs a migration and metadata for positions, and makes every reader and the export read a
  second envelope. Rejected for the typed detail of decisions 26 to 28.
- **A separate detail and reference pair for each family.** Seven near-identical pairs of tables, seven sweeps and
  seven sets of diagnostic views. Rejected here for one pair keyed by family; this was the writer's alternative, and
  the migration owner chose the shared pair when confirming item 1 of the spec's "Derived, to be confirmed" on
  2026-11-24 (migration 004 creates it).
- **Refusing an identity over 65,536 bytes as unrepresentable, as the task format does.** Simpler, and consistent with
  the task's key columns. Rejected here because the decision requires an identifier order and a lookup that compare
  original bytes "including for indirect keys", and the decision for tasks has no such requirement.
- **A digest as the order of an indirect text, or a truncated prefix.** A digest has no lexical order and a prefix
  cannot order two texts that share it. Rejected: the reference compares bytes.
- **Take the owner out of the stored branch.** The id would be read from the value it is meant to validate, and the branch
  of task B recorded for task A passes. Rejected for decision 29: the id must arrive as an argument of its own.
- **A table from branch to task, filled by `prepare`.** It is gone after a restart, and a table that a later call trusts
  becomes the authority it was meant to check. Rejected: after a restart the engine prepares again from the trusted task.
- **Add the task id to the five `WorkspaceManager` methods.** One trait, but it changes five implementations and both
  callers of the file daemon, which stays active until T24, in the same change as the new rule. Rejected for a companion
  port that the T12 lifecycle alone uses.
- **A default method on the new trait that forwards to the old one.** An unchecked path would sit behind a checked name.
  Rejected: no method of the companion has a default body.
- **A prepare-only first slice, with merge and entry later (the ruling's option 2).** A smaller first diff that leaves the
  branch check of R106 and the entry without an owner and cannot close the slice's acceptance. Rejected.
- **Check the name again just before the spawn and enter by path.** The check and the entry are two lookups of a name, and
  an entry swapped between them is entered. Rejected for a held directory whose identity is checked at the handoff and
  that the child's working directory is taken from.
- **Record the start identity in a column of `leases` (decision 30).** A lease fences an operation and can expire or be
  released while the run survives, and the stop of a cancelled run runs after its lease is released; the identity would be
  gone when `process.stop` needs it. Rejected: the run is the record that outlives the lease.
- **Record it in a new table keyed by run (decision 30).** It repeats the run's association and adds a consistency check
  between two records of one process, and it is a migration. Rejected: the existing `runs.local` projection takes the member.
- **Fall back to the pid alone when no identity is reported (decision 30).** A pid is reused; the guarantee of R41, R96 and
  R100 is that a recorded process is the one that was started. Rejected: a start that cannot report an identity creates no
  child, and a run with a pid and no identity is not alive.
- **Keep "provably the one just made" and ship a partial milestone (the owner's option B for decision 31).** Creation, fill
  and removal stay held; no new directory could be claimed, so worktree and isolated preparation could not start on the T12
  port and T24 could activate only shared mode. Not chosen by the owner. A narrower form of it, shared mode and the reuse
  of a verified checkout only, is one way to answer the held effect of decision 31.
- **Change who the acting process is, so that the namespace is exclusive (the owner's option C).** A real boundary, but it
  needs privilege or `unsafe` code and new dependencies and changes how every agent runs; it is the worker model of 1.5,
  not 1.1. Not decided by decision 31.
- **Claim any empty directory found at the name, including one left by a failure or found after a restart (the producer
  design's D2).** It reads the owner's ruling, which covers the directory observed after the call's own successful
  `mkdirat`, as covering every empty directory, and would claim or remove an ordinary misplaced empty directory of another
  task. Rejected by the challenge; whether to extend the claim is the owner's (spec open point H2).
- **A staging directory published by `renameat2(RENAME_NOREPLACE)`.** Not more private against a process of the same
  user, the rename's source is a name so it can publish a substitute, and Git records the path it was given.
- **A marker file written into the new directory before Git fills it.** `git worktree add` and `git clone` refuse a
  directory that holds entries, and writing it changes an object that is not yet claimed.
- **Fill the directory without Git.** It would bind the fill, at the cost of an archive reader and an index writer: a new
  dependency or a hand-made parser of untrusted input.
- **Attest the created inode through a file-event or file-handle interface.** It needs `unsafe` code or a new dependency,
  both outside the grant, depends on the kernel version and the filesystem, and does nothing for removal, Git or the ref.
- **`git worktree remove` after the daemon removed the directory.** Git checks the path again by name and deletes the
  tree that answers it; the loss is not bounded to one empty directory.
- **Leave an empty directory for each task instead of removing the name.** It avoids the third residual, leaves one
  directory per task for ever and contradicts `workspace.remove`. It stays available as a stricter variant.
- **Compare the device number to keep the removal out of a mounted tree.** A bind mount of the same filesystem has the
  same device number, so contents could be traversed before the final unlink fails.

## Consequences

- A multi-entity operation is atomic across a crash, which 1.0 never was. The crash-point tests become possible
  and are required.
- Every project is imported once. The upgrade notes, dry run and resume cover the import. The upgrade
  notes also disclose the 64 MiB per-file and 256 MiB per-request limits before deduplication for new
  ordinary attachments and the exclusion of daemon
  private paths and aliases. The manual gives one CLI procedure for retrieving bytes from both new and
  imported attachments. Independent reviews and hosted parity for ordinary files and clipboard tickets
  are prerequisites for the switch, with file-reference cases retained until their named replacements pass.
- State is no longer greppable files. `orch db query` (read-only SQL) and `orch db export` replace reading
  the directory, and the RUNBOOK's file procedures are rewritten.
- A load-bearing dependency arrives: the SQLite library, chosen by deliverable C with the §4.8 check. It must
  bundle SQLite 3.37 or later (STRICT tables; `RETURNING` and `VACUUM INTO` are older) with FTS5 available for 1.2, and must
  let the workspace keep `unsafe_code` forbidden. Decision 19 names it.
- All writes share one thread of work. The budgets of decision 9 are promises that must be measured
  (deliverable D) and watched (`metrics.get`); the fallback of decision 12 exists because the promise might not
  hold for events. Since 2026-11-21 they are not measured in release 1.1 and no fallback is built. Release 1.1
  then ships one event path, with the first run's miss of the first budget on macOS on record (issue 98) and
  with `metrics.get` as the only watch on the waits.
- The numeric attempt order of a task-filtered run list, and a present empty goal `updated_at` ordering before an absent
  one, are the contract of the memory and file references too. PR #225 (squash `af0d43acd`, 2026-11-23) carried both
  references' code, the strengthened shared scenarios and the first text of decision 15 together; the goal rule changed
  code in the file reference only, because the memory fake already told the two apart. Whether a reference meets the
  contract is shown by those scenarios on its registration (`memory_v2`, `queued_memory_v2`, `file_v2`), not by this
  text, and the SQLite registration of the same scenarios is still T10's. Neither default is a 1.0 order, and
  [ADR 0020](0020-storage-consumer-contracts.md) decision 2 adds the explicit sort `Sort::Attempt` beside the
  task-filtered default.
- `docs/TRAITS-FROZEN.md` §2, ARCHITECTURE §1, §2.1, §5.1 to §5.3 and §6.1, and the RUNBOOK's storage
  procedures change. The stable-sort rule stays: the scheduler still sorts in memory.
- Backups become a product duty: database, blobs and repositories as one restorable point. A restore
  needs free space of the backup's size, and a restore that was stopped keeps the daemon from starting
  until it is continued or abandoned; the RUNBOOK must say so, and must give the manual recovery for a
  marker that fails its check.
- A stop can leave a gap in a run's events. A daemon that is killed records none, and the numbers of
  the events it held can be given again (R61). The RUNBOOK must explain that the daemon initiates
  process exit at the stop deadline (20 s proposed), and that a service manager can still see the
  process while a filesystem call blocks its exit. The kernel retains the lock until actual exit. A
  checkpoint that keeps failing, a backlog that stays, and corruption seen by
  any connection are shown by `orch status` and `orch doctor` and are not attention items.
- `orch-peer` is touched at the places decision 18 names, which the owner approved, and at one more place, which is not
  production code: the test module of `crates/orch-peer/src/worker.rs` builds a domain `Run` with every field named
  (`terminal`, line 1865 at `bb11e1cfa`), and gains `process_start: None` (the next consequence). Nothing else of the
  crate changes: no source, wire message or peer file, and no behaviour, so goal decision 15 is kept. That one edit is the
  lead's bounded grant for the run format, not the owner's approval of decision 18; the owner is asked only if the owner
  reads goal decision 15 as forbidding even a test initializer.
- The `Run` type of `orch-domain` and the Run detail format gain one optional member, `process_start` (decision 30). Every
  existing detail, `local` object and 1.0 file stays valid and byte-identical, and migration 004 is not edited. `Run` has
  no `Default`, so each literal of it that names every field needs the new member. `git grep -wF 'Run {' -- '*.rs'` at
  `bb11e1cfa` finds 129 lines in 52 files in eight crates and `xtask`, and 18 of them are such literals: one in
  `orch-domain`'s own test and 17 elsewhere (`orch-cli`, `orch-core`, `orch-engine`, `orch-peer`, `orch-tui` and `xtask`;
  two of them production code in `orch-engine`); the spec's *Compatibility* gives the split. The format owner added exactly
  `process_start: None` to those 17 (16 paths, built at `16c33a141`) under the lead's bounded grant (task tsk_-Csmo1N), so
  the owners were not asked one by one, and every other change in those files stays with them. A run
  that records a pid and no identity (one from before the amendment, or an import) is ended at recovery without a signal,
  and a process of which no identity was ever recorded is neither stopped nor seen by the restore guard.
- Files in the data directory can no longer be found by an id with `ls`: an event file (which exists only
  with the fallback, not built in release 1.1) and a project record
  are named by hashes, which the storage reference (`docs/storage.md`) must explain how to compute. A copy
  of a 1.0 project or of a backup made with hard links (some snapshot tools) is refused by the importer and
  by the restore and must be copied again as plain files; a backup never shares files with the live blob
  store by hard links. A hard-link snapshot of the data directory itself does not stop reads, but the daemon
  refuses to append to an event file that has a second link, since the append would change the snapshot.
- A 1.0 document that a person edited to hold an explicit tag, to nest deeper than 64 or to expand past 4 MiB
  was readable by 1.0 and stops the import, by name and before anything is written; the owner changes the
  document or keeps the project on 1.0. A legacy import reads its source twice.
- Archive import uses the same trust, scope and confirmation as restore. The mode 0600 archive still
  contains private project data, including machine details. The manifest detects file damage.
- Two task ids that differ only in the case of ASCII letters cannot live in one project, on any platform. 1.0's
  generated ids make that about 7 in 100,000 for a project of 3,000 tasks, and only a project kept on a
  filesystem that tells case apart can hold such a pair; its import is refused, naming both, until the owner
  removes one task with the 1.0 binary. Archive import uses the restore workspace consent. Preparing
  and cleaning up a workspace list `workspaces/` once each, which is a few thousand names at most.
- The data directory lives outside the project, so moving a project directory no longer moves its state. The
  pointer file and the record under the data home are what let the daemon find it again instead of offering a
  second import. `<project>/.orchestry/` must stay in place: it is still the handshake's project identity.
- A task costs two more tables and a stricter reader than the domain's serde, and a second write of the same
  text is deduplicated by hash. A write that publishes a large text holds the one writer for the time the files
  take. Everything that names an object (the sweep, `orch db verify`, a backup, an export and an import) reads
  `task_blob_refs` as well as `task_attachments` and `runs`, and owes the reconstruction of a split text
  (the plan's "T10 task mapping (format v1)").
- One damaged task stops the project's writes. A read that proves it corrupt fails the writer, and a restart that
  reads the same task fails it again until the task's data is repaired or the database is restored from a backup. The
  failure is reported from memory by `orch status` and `orch doctor` with the task, the check and the locator, and it is
  not an attention item. The shared failure state that does this is part of what remains of T10 and is held with
  issue 127; the writer on `main` does not have it.
- Seven more families cost two more tables, eight rebuilt tables and two migrations, in sequence after the task
  format's, and the same strict reader. A rendered prompt is always an object on disk, so a run costs one object read
  to show its prompt and equal prompts cost one object. Everything that names an object (the sweep, `orch db verify`, a
  backup, an export and an import) reads `entity_blob_refs` as well as `task_blob_refs`, `task_attachments` and `runs`.
- Two workspace traits exist until T24 removes the old one from the daemon, with two sets of doubles. The engine's T12
  lifecycle holds a directory handle for the short span between a preparation and a spawn, and must close it on every exit.
  The frozen `ExecuteParams` and `SpawnOptions` carry a path and no handle; decision 30 leaves them unchanged and takes the
  handle through the companion held-process port, so a child is started in the held directory through that port, and how an
  adapter's command line reaches the held start is still open (spec "Held process start", open point 1). The review criteria
  that run at completion need the same entry, and the port has no read-only open for them (spec "Workspace port and process
  entry", open point 2).
- Decision 31 accepts six same-user residuals for 1.1 only (substitution at the claim, Git writes during a replacement,
  removal of a substituted empty directory, cleanup through a held descendant that moved outside the workspace, Git ref
  deletion, and Git's own recursive removal of what a failed or interrupted initialization made, which can remove the
  contents of a non-empty substitute at the workspace path). Nothing in 1.1 closes any of them, and each is reassessed at 2.0
  when workers are separate processes. The
  confinement helper gains two removal operations, a claim inside the exclusive create and a mount-refusing open; the
  workspace implementation uses no `remove_dir_all`, `git worktree remove`, `git worktree prune` or `git branch -D`.
- A task whose attempt leaves an empty or partly filled directory fails with `workspace` at every later start, and its
  cleanup refuses the same directory, until a person looks at it and removes it; nothing resumes a removal whose proof it
  destroyed, and a stale administrative entry is removed by a person with `git worktree prune`. The removal fails closed in
  more cases than that, and ordinary events reach them: a crash between the removal's third and fourth phases, a directory
  removed by hand with its branch still listed, an agent that switches, renames or detaches its checkout's branch, and a
  failed fill whose Git cleanup left the branch each leave `cleanup_for_task` answering `workspace` until a person acts. A
  narrower rule that would remove a recorded branch when the directory and its administrative entry are both gone is not
  adopted; it is put to the lead and the challenge's author. What the intent performer does with an intent that keeps being
  refused is open (spec open point H5). In worktree mode, a project whose `.git` is a link file, or whose refs are not
  stored as files, gets `workspace` on the T12 port where 1.0 worked.
- A project whose `.orchestry` or `workspaces` directory is itself a mount point gets `workspace` from the T12 port in
  worktree and isolated modes where 1.0 served it, because the mount-refusing open covers every descent below the project
  root and the prefix is not exempt (spec open point H8). Shared mode is not affected. Whether the prefix may be trusted as
  the project root is trusted is a decision for the owner.
- A failed or interrupted fill can cost the contents of a non-empty same-user substitute at the workspace path (residual 6,
  accepted by the owner on 2026-11-29 on escalation 14). Nothing in 1.1 prevents, undoes or detects it before it happens; the post-command
  checks can detect it after the event. The creation and fill of a new directory by Git is not held on that account. The integration hold on the workspace implementation, with all its
  release evidence, and every process, first-use, qualification, activation and publication gate stand as before, and the
  owner's acceptance of the residual is not release evidence.
