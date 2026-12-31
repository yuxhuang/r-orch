# 0020. Storage port v2 consumer contracts: pending messages, per-task run order and whole retry text

- Status: proposed
- Date: 2026-11-23
- Issue: [#109](https://github.com/yuxhuang/r-orch/issues/109) (the T8 consumer follow-ups);
  spec: [SQLite storage for release 1.1](../specs/2026-11-20-sqlite-storage.md) ("Storage port v2", the
  "T8 consumer-contract amendment (issue 109)");
  plan: [SQLite storage for release 1.1](../plans/2026-11-20-sqlite-storage.md) ("T8 consumer contracts (issue 109)")
- Amends: nothing in [0017](0017-sqlite-storage.md). It adds to the port that decision 3 defines, applies decisions 7
  and 11 to the retry row, and is the ADR that `docs/TRAITS-FROZEN.md` requires for its record of the landed v2
  port. It supersedes no accepted ADR.
- Amended: decision 8 adds permanent input refusal (issue 441, 28 November 2026) and Task revision-ceiling
  precedence (issue 545, 29 November 2026). Decision 9 (2026-11-28)
  adds a bounded, verified streaming read of a retry's whole text for its first production consumer (T12) and records
  how that consumer recovers from `Resource` (issue 554), decision 10 (2026-11-28) gives the claimed-Run case that
  decision 8 held a contract: one lease operation that allocates a claimed Run (issue 441), and decision 11 (2026-11-29)
  decides the stored format of a retry diagnostic on SQLite (issue 546; built by PR #578, not yet qualified). Decisions 1
  to 7 stand as written; decision 9 adds a port trait and a supertrait edge and changes no signature of decisions 1 to 4;
  decision 10 adds one required method to `LeaseWrite` and changes no other signature. Decision 11 changes the physical
  layout of decision 4's mapping on SQLite alone, and adds one additive verifier to the frozen surface of decision 9's
  stream.
- Amended: decision 12 (2026-11-29) adds the finish operation of R36 to the port, as a contract that no adapter
  implements yet. It adds two traits, two supertrait edges and one error variant, and (the lead's decision of the same
  day on the finish's deadline) one method of `Storage`, the daemon-owned write entry; it changes no existing
  signature. It carries the lead's rulings of the two gaps of the stored formats that it first returned: gap G-1,
  which amends Entity format v1 for the five token columns of `runs`, and gap G-2, an inline result of at most 65,536
  bytes, both option A and neither with a migration. It also carries the lead's rulings of the same day on four
  points of the independent review: what a run's deletion takes (I3: the usage goes with the run, the result stays),
  where a replayed finish gets its error and tokens (I4), where the five token totals come from (I5), and the bound on the
  ids of a result (N5, checked at row 7 only when a result is to be stored). A later ruling of the same day, on a design
  of the fence of an unknown commit, adds one parameter to the write entry (a `CommitEvidence`), a registration in the
  writer for every unknown outcome, and a closure unit for a permanently refused run. Nothing in it is built, and it
  releases no hold.
- Amended: decision 12 (2026-12-28) records the R41 closure exception for a proven assignment transfer (PR #1595 D1),
  and the one case where the closure of a restore (R100) differs from R41.
- Amended: decision 13 requires paged retry deadlines, point write metadata and an atomic attention fact
  for deletion of a retry diagnostic whose readability was unproved. This amendment records the contract.
- Scope of the original decision: contracts, and the memory and file references that meet them. The change that carries this
  ADR implements decisions 1 to 4 in `orch-core`, the memory fake and the file reference and registers the shared
  tests on both (decision 6 names them). Nothing here is wired into the running daemon. When it was written no SQLite
  adapter carried these contracts; the spec records that the shared retry scenarios have run on SQLite since #385
  (`sqlite_retries_v2`), and the daemon still uses the file backend.

## Context

Facts read from `main` at `07b5f967`, the baseline before this change, after the retry enumeration (#191) and the
reference conformance reconciliation (#196) landed and #130 closed:

- **Pending messages.** `Filter::Messages { recipient }` selects by recipient only. 1.0's
  `MessageStore::list_pending` (`crates/orch-infra/src/storage/message.rs`) returns a message only when its status
  is `pending`, its `to_agent_id` is exactly the agent (a broadcast with no recipient is never pending for anyone)
  and it is not expired. `is_expired` is `expires_at < clock.now_iso()` on the two strings: strictly less, so a
  message whose expiry equals the clock is still pending, and an expiry that is not a date is compared as text,
  never parsed. A consumer that filtered a page client-side could miss every match on a page of rejected rows.
- **Per-task run order.** The port's `Sort` has no run order. The runs list defaults to `started_at` descending then
  id (PR #225 later made the default of a task-filtered list the numeric attempt order; see decision 2). The spec's table promised "per task: `run_no`", but `Run` has no `run_no`: it carries `attempt: u32`, and the
  schema's `run_no` and `attempt_no` columns are T10's.
- **Retry text.** `Retry::validate` refuses an `error` over 65,536 bytes
  (`crates/orch-core/src/store/retries.rs`). The spec's R97 requires text over 64 KiB, written through the API or
  imported, to be stored in the blob store and returned whole, goal decision 7 sets the 64 KB line, and ADR 0017
  decision 11 requires bytes to be published before the row that names them. 1.0's `RetryEntry.error` is unbounded.
  Issue 109's comment of 2026-11-22 suggested a diagnostic cap with the full text on the run row instead, and no
  ruling waived R97. `DiskBlobStore` (`crates/orch-infra/src/blob.rs`, `MAX_BLOB_BYTES`) accepts and returns at most
  67,108,864 bytes (64 MiB) per object, so a single object cannot hold the largest 1.0 errors.
- **Frozen record.** `docs/TRAITS-FROZEN.md` records only the additive event and lease signatures. Entities,
  paging, retries, intents, request keys, attention and the blob store landed without a record, and its sentence
  that `ReadSnapshot` extends `EventRead + LeaseRead` is out of date.
- **Verification names.** Some filters in the spec's rows for R7, R117 and R132 name tests that do not exist or
  cannot select one (`storage_conformance::...` is not a prefix of any test name, and a bare filter that matches
  nothing exits 0).

## Decision

1. **Pending messages are a port filter, applied before the page is cut.** Add the variant
   `Filter::PendingMessages { recipient: String, now: String }`. A message matches when its status is `pending`,
   `to_agent_id` is `Some(recipient)` byte for byte, and its `expires_at` is absent or `expires_at >= now` as a
   string comparison. Equality is therefore pending, which is 1.0's rule (`expires_at < now` is expired). `now` is
   the caller's captured `Clock::now_iso()`: the port reads no clock, parses no date and adds no validation, so an
   expiry that is not a date is compared as text exactly as 1.0 compared it. The filter runs before the count, the
   cursor and the bound, so a page fills with matches however many rejected rows precede them, and `total` counts
   matches. A cursor binds the recipient, the captured `now`, the sort and the project, so a cursor used with
   another `now` or recipient is refused. Order is the messages' default (`created_at`, `position`, id), and the
   family's other sorts are as for `Filter::Messages` (`Default` and `Id`).
2. **Per-task run order has an explicit sort, `Sort::Attempt`.** Add `Sort::Attempt`. It is offered only with
   `Filter::Runs { task: Some(_), .. }` (an `agent` filter may accompany it) and orders by `Run.attempt`
   numerically, descending, then the run id's bytes ascending. It is refused as `InvalidPage` before any paging
   work for `Runs` with no task, for every other family and for every other filter. The default of a run list whose
   filter names a task is the same key, but it is not decided here: PR #225 and the spec's "Run and goal default
   order" (the lead's decision of 2026-11-23) settled it, so `Attempt` is the explicit form of the order that list
   already has by default, and the two are different sorts for a cursor. `Sort::Default` for a run list with no task
   stays `started_at` descending, then id, so no caller of an untasked list changes. The spec's `run_no` in the sorts
   table is corrected to this: the port's number is `Run.attempt`, not a schema column.
3. **A retry owns its whole `error` text.** This is the lead's decision of 2026-11-23, option A of the two put to
   it, taken under goal decision 7, R97 and ADR 0017 decision 11. `Retry` keeps its shape, and
   `Retry.error` is the complete logical text, including for a retry that has no surviving run. The text is
   measured in UTF-8 bytes. Up to and including 65,536 bytes it may be stored inline. Above that, the writer
   publishes the complete bytes to the blob store first and commits the hash in the retry row, and a read resolves
   the hash and returns the original text byte for byte. A failed publication, or a missing or corrupt blob at
   write time, fails the write and leaves the previous row exactly as it was. A reference that cannot be resolved
   at read time is an error on `read_retry`, `read_due_retries`, `read_retries`, `get_retry`, `due_retries` and
   `list_retries`, never an empty, shortened or partial row. A call fails when a row it would return cannot be
   resolved; a row the call does not select (a future deadline in a due read, or a row past the limit) is not
   resolved, so a damaged row outside the selection never fails a read that does not return it. The three async
   snapshot reads of the file reference and the disk-backed fake do that resolution (blob reads of up to 64 MiB an
   object) on the blocking boundary, on a clone of the snapshot's retry state and never on the executor; a cancelled
   join is a typed storage error. Nothing truncates, and `Retry::validate` no longer refuses long text (it keeps refusing an empty task,
   attempt 0 and a deadline before the epoch). The
   transaction-local first-wins rule, the due and complete read orders, the 1..=1,000 bounds, the millisecond unit
   and the absence of any cap on rows do not change.
4. **Text above one blob object is split across ordered chunks.** This is the lead's decision of 2026-11-23, option A
   of the follow-up question about `DiskBlobStore`, which accepts and returns at most 67,108,864 bytes (64 MiB,
   `MAX_BLOB_BYTES`) per object. Size alone never refuses a valid diagnostic, and no object limit is raised.
   Three representations exist, chosen by the UTF-8 length of `Retry.error`:
   - up to and including 65,536 bytes: inline, as above;
   - 65,537 to 67,108,864 bytes inclusive: one blob object whose hash the row holds, unchanged by this decision, and
     every such row that exists stays readable;
   - more than 67,108,864 bytes: the row keeps the **whole-value hash** (the SHA-256 of the complete bytes, which
     no single object holds) and an **ordered mapping to chunks**, each chunk an existing blob object of at most
     67,108,864 bytes. The mapping records position, so a chunk that repeats, such as two identical chunks of
     one text, appears at each position it occupies. The split is by bytes: a UTF-8 character may straddle a
     boundary, and the value is decoded only after the chunks are joined.

   A read fetches and verifies every referenced object, joins them in order, verifies the whole-value hash and
   only then decodes. A missing, corrupt or reordered chunk, or a joined value whose hash is not the whole-value hash, is a read
   error. A write publishes every object it needs before the row and its mapping are
   committed together, atomically. If a later chunk fails after an earlier one was published, the previous row
   stays readable, including when the caller catches that error and commits other work in the same unit of work. An
   object left unreferenced by an interrupted or rolled-back write follows the blob store's existing lifecycle (a
   sweep may remove it). The physical encoding of the mapping is the adapters' to choose; this decision fixes what it
   must hold and when it is checked. The reference adapters' choice is the next paragraph, and T10 may choose another
   for SQLite so long as it holds the same facts.

   **The reference mapping.** The mapping is `{sha256, chunks}`: `sha256` is the SHA-256 of the complete UTF-8 value and
   `chunks` is the ordered list of the blob hashes that hold it, one entry per position, each the 64 lower-case hex
   digits that `BlobHash` prints. The file reference cuts every 67,108,864 bytes from the start, so every chunk but the
   last is exactly that size and the last is the remainder. The mapping adds no public type or constant to the port:
   `Retry` and the retry traits keep the shape `docs/TRAITS-FROZEN.md` lists, and the type that holds the mapping is
   private to each adapter.
   - *File reference.* A retry row's `error` in the project's document is one of three shapes, chosen by length: a
     JSON string (inline, at most 65,536 bytes); `{"sha256": H}` (one object, named `H`, which is also its content
     hash); or `{"sha256": H, "chunks": [C1, C2, ...]}` (more than 67,108,864 bytes, `H` the whole-value hash and
     each `Ci` an object in the project's blob store). A stored mapping with any other field, single or chunked, fails
     the load of the document as a parse error and leaves it unchanged.
   - *Memory fake.* `FakeStorage::default()` is the **logical** fake: it keeps the whole string in memory, never
     publishes, and makes no claim about backing, publication order or damaged references. A test that needs those
     builds the **disk-backed** fake with `FakeStorage::with_retry_blob_store(store, hash, chunk_bytes)` (feature
     `test-support`), which publishes through the injected `BlobStore`, cuts at the `chunk_bytes` it is given and keeps
     `{hash, chunks}` privately; the conformance fixture `blob_memory_backend` injects the disk adapter with
     `MAX_BLOB_BYTES` as the chunk size. In that form every text over 65,536 bytes has a chunk list, which is one entry
     when it fits one object.
   - *Order of events.* In the file reference and the disk-backed fake, `put_retry` publishes every object and reads
     each back and compares it before it stages the row, so a failed publication or a damaged object fails the call
     and leaves the staged row as it was. The row commits with the unit of work. A unit of work that rolls back, or a
     row that a later put replaces, leaves its objects unreferenced for the blob store's sweep.
5. **The frozen record follows the landed port.** `docs/TRAITS-FROZEN.md` records every public v2 trait, trait
   method, type, constant, free function and inherent method of `orch_core::store` that is on `main` (the
   `test-support` fakes are not listed), including the `ReadSnapshot` and `UnitOfWork` supertraits and the expected
   revision that `update`, `delete` and `move_to_end` take, and the three additions above once they land. The 1.0
   traits stay active and unchanged until T25 removes the product file adapter.
6. **Verification names follow the tests.** The spec's rows for R7, R117 and the caller part of R132 name the
   bare filters the tests have, with the registrations each must select, and the plan lists the 12 selections.
   The shared scenarios of this change are registered once and run on each reference:
   - the five consumer scenarios `pending_messages_filter_status_recipient_and_lexical_expiry`,
     `pending_messages_page_matches_before_count_cursor_and_bound`,
     `run_attempt_order_is_numeric_task_scoped_and_keeps_default`,
     `run_attempt_pages_keep_snapshot_and_bind_every_query_field` and
     `run_attempt_sort_refuses_every_unscoped_or_other_family_filter`, in `v2_consumers.rs`, registered as
     `memory_v2`, `queued_memory_v2` and `file_v2` (3 registrations each);
   - the three retry scenarios `retry_whole_text_round_trips_at_the_utf8_boundary_without_a_run`,
     `retry_whole_text_replacement_rolls_back_and_snapshots_keep_original` (which also replaces a long text by a short
     one and a short one by a long one) and `retry_chunked_text_survives_restore_without_a_run` (a 67,108,865-byte
     text and a fixture restore to a new lineage), added to the retry suite, which now has 21 scenarios registered as
     `memory_retries_v2`, `blob_memory_retries_v2` (the disk-backed fake) and `file_retries_v2`;
   - the physical, fault and boundary checks in `storage::v2::tests` of `orch-infra`: the file reference's backing
     (`retry_text_boundary_is_backed_before_the_hash_row_and_reopens_whole`), damaged and missing blobs
     (`retry_missing_and_corrupt_blobs_fail_all_read_paths_on_both_references`), a refused or damaged publication
     (`retry_publication_refusal_preserves_prior_rows_even_when_caught_on_both_references`), the 64 MiB object
     boundary, a damaged or missing tail chunk on all six retry reads and a reordered file mapping on all six
     (`retry_object_limit_is_not_a_diagnostic_cap_and_chunk_order_is_verified`), a later chunk failing
     (`retry_later_chunk_failure_keeps_prior_row_and_earlier_published_bytes`), repeated chunks
     (`retry_repeated_chunks_reconstruct_every_occurrence_on_both_references`), published bytes that survive a
     rollback with no row naming them (`retry_rollback_keeps_published_bytes_without_a_reference_on_both_backed_references`),
     a hand-made one-object row read after a reopen
     (`retry_existing_single_object_encoding_and_wrapper_extensions_remain_readable`), selection before resolution
     (`retry_selection_does_not_resolve_excluded_damaged_rows_on_both_references`: a healthy row and a damaged row past
     the deadline or the limit; due reads at a fixed `now` and at limit 1 succeed on every snapshot and unit-of-work
     read, the damaged row's point read and the page that reaches it fail, and, on a current-thread runtime, a guard
     on the blob store fails a snapshot read that touches a blob on the executor thread) and a hand-edited single or
     chunked mapping with an extra field
     (`retry_stored_text_unknown_fields_are_refused_for_single_and_chunked_objects`). The backing, one-object and
     unknown-field tests run the file reference only; the other seven each run the file reference and the disk-backed fake;
   - one private unit test in `orch-core`, `store::retries::fake::tests::reordered_retry_chunks_fail_every_memory_retry_read`
     (feature `test-support`). The disk-backed fake's chunk mapping is private, so a reordered mapping cannot be made
     through its port; the test swaps two chunks of that mapping and requires `get`, `due` and `page` of its private
     retry state, which all six port reads call, to fail the whole-value hash. Its blob store is a reversible
     text-name double, so it proves that guard and not SHA-256 or a damaged object, which the tests above do with
     the real `DiskBlobStore`.

   This ADR records the names and counts, not results: a run is a receipt of the PR that carries the change, and the
   head it belongs to is that PR's manifest. R8 to R15 and R97 keep the inventory that the #130 crosswalk
   reconciled.
7. **Who builds what.** This change implements decisions 1 to 4 in `orch-core`, the memory fake and the file
   reference, with the shared tests registered on both. T10 owns the SQLite representation of all three
   (the retry blob and chunk mapping, the `PendingMessages` statement, the attempt index) and the adapter registration of
   the shared suites. T12 owns the finish and enqueue caller and lease-bound finish, T14 the dispatch order, T21
   the legacy import (a whole 1.0 error, rebuilt into chunks when it needs them), and T23 the backup, restore and
   export round trip of every reachable chunk. Each consumer keeps the obligations listed in the plan.
8. **A caller value that storage cannot represent is a permanent, payload-free refusal (issue 441).** This is the
   lead's T12 first-use decision of 28 November 2026, and the lead's disposition of the same day (option A) for what
   issue 441 covers now. T12's first Task write and retry classification need to tell a caller input that can never be
   stored from a fault that may clear, and on SQLite the two were both `Backend` with a fixed message.
   - *The variant.* Add `StoreError::Unrepresentable`, a unit variant. Its text is constant, it has no source, and it
     carries no input, field name, bound or backend text. It says that retrying the same value cannot succeed.
   - *The contract it enforces now (ordinary entity input).* The memory fake, the file reference
     and SQLite refuse the same Task values and the same Context provenance and accept the same boundary values. A `Task`'s `id`, `assignee`, `goal_id`, `created_at` and `updated_at` are at
     most 65,536 UTF-8 bytes, and its two times are the canonical `YYYY-MM-DDTHH:MM:SS.sssZ` from
     `0000-01-01T00:00:00.000Z` to `9999-12-30T22:00:00.999Z`, inclusive (the spec's "Task format v1 (SQLite)",
     "Time", and "Staged SQLite goal timestamp and position limits"). A Context `create` refuses a caller whose identity,
     or whose Task run, is over 65,536 UTF-8 bytes, because both are stored as provenance; an `update` preserves the
     stored provenance and never reads the caller's. The references validate in `create` and `update`; SQLite already
     refused these values natively.
   - *Nothing changes when it refuses.* The row, revision and position are as before, no position is consumed, and a
     caught refusal leaves the rest of the unit of work intact; a returned one rolls the unit back.
   - *Task revision-ceiling precedence (issue 545).* The controller accepted this Task update order on 29 November
     2026. All three adapters check the stored row and the expected revision, validate the caller's value, then
     increment the revision. The first refusal wins. At the ceiling a stale revision is `StaleRevision`. With a
     matching revision an invalid value is `Unrepresentable` and a valid one is `CounterExhausted`. The ceiling is
     `u64::MAX` on the memory fake and file reference and `i64::MAX` on SQLite. Each refusal preserves the row,
     revision and position. SQLite checks for damaged stored counters during lookup, and on `create` the adapters
     check `AlreadyExists` and `IdAlias` before `Unrepresentable`. These last two checks are established by reading
     the code. The contract specifies no ceiling order for another family. `move_to_end` takes no value to validate.
   - *Mapping on SQLite.* Both public converters map the native `SqliteError::Unrepresentable` to the variant after
     the failure state has observed it, and drop its text. It is an ordinary class that latches nothing. Every other
     arm keeps its classification.
   - *Faults and damaged data stay apart.* A transient backend fault stays `Backend` and a retry after it clears
     succeeds; persisted data that fails to decode stays a decode error on the file reference and the fatal
     logical-corruption cause on SQLite. None of them is an input refusal.
   - *What the consumer does.* It matches the variant exhaustively, does not reschedule that input, and never infers
     permanence from the text of an error or from `Backend`. This decision adds no consumer and releases none.
   - *What is held.* The identity of a claimed Run is not covered. SQLite's native guard binds `task_id` and `agent_id`
     of a Run update to a persisted claim tuple and answers the same native refusal, which the converters now map; the
     two references have no such guard, ordinary entity creation produces no claim tuple, the port exposes no durable
     claim allocation, and the references remove a released lease, so the presence of a lease cannot tell them that a
     Run was claimed. The guard stays as it is and no reference metadata is added. T12's claim-allocation lifecycle
     task owns the case and must show, before the first path that relies on a claimed Run's identity is enabled, the
     same typed refusal and the same valid same-identity update on all three adapters (spec and plan). Issue 441 stays
     open for it, and the change that carries this decision refers to it and does not close it. This bullet describes the
     change that carried decision 8. Decision 10 is the contract that the held case needed: it supplies the durable
     claim allocation and the reference metadata that this bullet said did not exist. Its own proof, and not decision 8's
     change, is what the held case waits for.
   - *Release.* The first T12 Task write or retry classification that depends on this variant is released when the
     controller records a reviewed, accepted producer commit that is part of the consumer's base, and the public-port
     Linux tests across the three adapters for the same valid boundary and refused inputs, content-free errors,
     rollback and a separately classified backend fault have been run on it. The plan's "Permanent input refusal
     (issue 441)" lists them.
9. **The private retry read is a bounded, verified stream.** This is the lead's T12 first-use decision of
   2026-11-28. It keeps decision 3's promise (the whole text of a valid stored retry is recoverable, also after its
   run is gone) for the first production consumer, a diagnostic read, without a whole-text allocation and without a
   new logical-size ceiling. It adds one trait to `orch_core::store::retries::stream` and makes it a supertrait of
   `ReadSnapshot`; it changes no method signature. `read_retry`, `read_due_retries`, `read_retries`, `get_retry`,
   `due_retries` and `list_retries` keep their contract and their whole-value results, and a caller that accepts a whole
   `String` keeps using them. The memory fake (logical and disk-backed forms), the file reference and SQLite implement
   it. The inactive native start uses the stream for its diagnostic walk. Decision 13 removes that call and
   retains the separate diagnostic reader.
   - *The trait.* `RetryTextRead::read_retry_text(after, limit, sink, cancellation)` selects exactly the rows, the
     order and the next cursor that `RetryRead::read_retries(after, limit)` selects from the same snapshot, and
     delivers each row's text to a caller-supplied `RetryTextSink` in windows of at most 65,536 bytes
     (`RETRY_STREAM_WINDOW_BYTES`) instead of returning it. A window is a byte slice, not a `str`: a UTF-8 character
     may span two windows and two objects. Every byte and every chunk occurrence is delivered, in order, so identical
     chunks are delivered once per position. The sink's callbacks are synchronous, so a slow sink applies
     backpressure across rows. A row that the call does not select is not read, damaged or not, as in decision 3.
   - *Before any payload is read.* Every selected row is checked before the first byte reaches the sink, and the
     lengths are summed for the page with checked arithmetic (an overflow is `Resource`). Stored metadata that is not
     valid is damage (`Corrupt`). SQLite compares each chunk's declared size with the registered blob of the same
     snapshot and charges the encoded document before it decodes it (see admission). The disk-backed memory fake checks
     the chunk sizes it recorded when it wrote the row. The file reference stores no object length in a text (a
     single object records its hash, and a split text records the whole-value hash and the ordered chunk hashes), so
     it reads one from the object: after it has validated the syntax and structure of every selected reference, it
     opens each selected object through the confined directory, which refuses a symbolic link and a file that is not
     regular, and takes the length from the open descriptor (`BlobStore::stream_len`, metadata only). It reads no
     payload, hashing included, until the whole selected page has passed, so a page whose last reference fails reads
     nothing. Every adapter counts every occurrence of a repeated chunk and keeps the lengths for the verification,
     charged to the counter. This adds no stored field and no format.
   - *Verification.* While streaming, the adapter reopens each object by the same confined route, rechecks its type and
     its length against the length it kept (the declared size on SQLite), reads to the end of the object, and checks the object's hash, the whole
     value's hash and length, and the UTF-8 of the joined bytes incrementally across windows and objects (an invalid
     sequence, or a character cut at the end of the value, is damage). An object replaced between the preflight and the
     read, including by one of the same length, fails on the hash or on the length. Success needs the last of these
     checks. The sink's `begin` and `write` receive **provisional** bytes, including for rows before one that later
     fails. Only a returned `RetryTextPage` (the row count, the summed logical bytes and the next cursor) authorizes the
     consumer to publish its output or to advance its cursor. On any failure, a cancellation or a dropped future the
     consumer discards every provisional byte of the page and the cursor stays where it was. A consumer never collects
     the stream into an unbounded string and never acts on a prefix that was not verified.
   - *Admission, not a ceiling.* A request's logical length is never a reason to refuse. Each adapter owns one
     `RetryStreamAdmission`, a checked shared byte counter that it keeps across snapshots and concurrent reads, queued
     work included, and charges for the working memory that is live (a window, the selected rows' metadata, the bytes a
     sink retains). Its capacity is `RetryStreamAdmission::default()`, 64 MiB (67,108,864 bytes) per adapter instance,
     and no setting changes it. It hands the counter to both sink callbacks, so a sink that must hold bytes charges the
     same counter, and a caller cannot replace it. Allocation is fallible (`try_reserve_exact`). A charge or an
     allocation that fails is `RetryStreamError::Resource`, and no page completes. A permit is released exactly once,
     when the work that holds it exits, also after the requesting future was dropped. SQLite reserves, for each selected
     row, eight times the encoded document, plus the task key and 4,096 bytes, before it decodes the document, so a
     decoder's strings, chunk capacity and field keys are inside the charge before they are allocated. The counter
     covers payload and selection metadata: not allocator bookkeeping, not process memory, not the database, the
     existing snapshots or the control allocations of a call; the `Arc` of `new` is not allocated fallibly. On the
     synthetic page of five 2 MiB retries (10 MiB in all) that the public matrix reads, the highest charge a sink saw
     in its callbacks was 66,710 bytes on the memory fake in both forms, 67,245 on the file reference and 96,157 on
     SQLite. Those are charged bytes sampled at the callbacks, not measurements of resident memory. The allocation proof injects a refusal at the buffer
     allocation boundary of the counter (`fail_next_buffer_allocation`, `test-support` only): it shows that a refused
     buffer is `Resource` and releases its charge, and it does not simulate the process or the global allocator running
     out of memory.
   - *Cancellation.* The adapter derives a child of the caller's `CancellationToken` and holds its drop guard across the
     await, so dropping the future cancels its worker and cancelling one read never cancels another. The worker
     checks the token before each read, before each sink callback and before it returns success. The snapshot outlives
     the blocking work, and the worker's admission stays charged until the worker has actually exited. A test fills
     the adapter's counter from inside a blocked sink callback, then drops the future (or fires the token), and shows
     that the counter stays full, that a second read on the same adapter is refused with `Resource`, and that the
     counter returns to zero only after the callback has returned.
   - *Errors.* `RetryStreamError` has four content-free variants: `Resource` (admission or allocation, never damage),
     `Cancelled`, `Corrupt` (persisted data that fails verification) and `Store`
     (any ordinary `StoreError`, so the classifications of decision 3 and of #441 survive). A selected object that is
     missing, is not a regular file, has the wrong length or the wrong hash is `Corrupt`; an input or output fault on
     an object that is present is `Store(Backend)`. The disk helper's own text for it is the constant
     `retry object access failed`, which the file reference and the disk-backed fake return as it is; the SQLite reply is
     given under *A disk fault on SQLite*. A sink's error is latched: an implementation never returns success after a
     callback failed, and stops calling the sink once it sees cancellation.
   - *A disk fault on SQLite.* The snapshot's failure policy already retires a reader whose legacy retry read met a native
     I/O error on a stored object, so the stream does the same, or one disk fault would leave a snapshot usable through
     one public entry point and retired through the other. The public `Store(Backend)` error alone cannot say where it
     came from, because a sink can return the same class. The origin is therefore kept privately at the disk operation
     (the open, the length lookup and each window read of `DiskBlobStore`'s bounded read, for one selected row's
     objects) and forwarded to the SQLite adapter as an I/O error of the outer call. Only an I/O error of any kind but
     `NotFound` is forwarded (`NotFound` stays `Corrupt`); the missing, wrong-length and wrong-hash classifications,
     cancellation, `Resource`, the retry of an interrupted read and a sink's error are unchanged. The outer snapshot
     classifies the error as transient (it latches nothing), retires the reader connection and replies `Store(Backend)`
     with the snapshot's ordinary retired-reader text, `SQLite storage operation failed`, or `storage_unavailable` when
     a fatal observation was made since the snapshot was requested. The disk helper's inner text is replaced by it. A
     later call on the retired snapshot answers `snapshot_expired`; a snapshot taken after the fault clears reads the page.
     A sink's own error, even one of the same `Store(Backend)` class, is returned as the sink made it and retires
     nothing: the next read on that snapshot succeeds. No signature, stored form or setting changes; the observation is
     crate-private.
   - *The blob port.* `BlobStore` gains three provided methods (`stream_len`, `read_windowed`, `with_stream_hasher`) and
     the trait `BlobStreamHasher`, so a store written against the earlier port compiles unchanged. A store that does not
     implement them refuses the stream with `Store(Backend)` and a constant text, and the stream never falls back to
     the whole `get`. The hasher is lent to a closure on the stack, so no boxed hasher is allocated. `DiskBlobStore`
     implements all three.
   - *Recovering from `Resource` (issue [#554](https://github.com/yuxhuang/r-orch/issues/554)).* The admission above stays
     conservative: SQLite's charge of eight times the encoded document plus the task key plus 4,096 bytes is kept, as are the
     64 MiB shared counter, the 65,536-byte window and the whole text. The reviewer's probe showed what that costs: 1,000
     synthetic inline rows of 65,536 bytes are served on the file reference and refused with `Resource` on SQLite at limits
     128, 200 and 1,000, while limit 126 succeeds (127 was not probed; the producer's proof below observed limit 125 served at `e05b4d0a7` on Linux). The reviewer's alternative, a charge close to the decoded
     footprint, is not adopted here: this follow-up retains the conservative admission, and the controller's acceptance of that choice is still pending. The review's other
     option, a stated recovery for a refused page, is what this bullet records. The contract is therefore the consumer's, and the port does not retry. A `Resource`, and only a `Resource`, permits a call
     again with `floor(limit / 2)` on the same snapshot and the unchanged cursor, with a fresh provisional sink each time.
     The consumer discards the whole failed page, does not sleep, wait, reopen the snapshot, reset the counter or advance
     the cursor, and acts only after an `Ok`. A `Resource` at a limit of 1 is terminal (the sequence is finite: at most
     `1 + floor(log2(limit))` attempts, 10 for 1,000), and is returned as `Resource`. Every other error, `Cancelled`
     included, propagates at once. The full statement is the spec's "Recovering from `Resource`" under "Bounded read of a
     retry's text". Its proof is two tests of the public matrix `retry_stream.rs`, each on the four
     registrations (the plan's "Bounded retry text read"; 12 passed, 0 failed on Linux at `e05b4d0a7`, in the producer's run and again in the independent review). The first,
     `all_adapters_limit_1000_large_inline_bounded_resource_recovery`, seeds 1,001 inline rows of 65,536 bytes (the extra
     row forces a cursor even where 1,000 is admitted) and shows a successful full traversal by bounded reduction: the memory
     fake, its disk-backed form and the file reference serve limit 1,000, and SQLite refuses 1,000, 500 and 250 and then serves
     limit 125. That sequence is an observation at `e05b4d0a7` on Linux, printed by the test and not asserted by it, so a safe
     admission improvement may change it without failing the test. The test does not require one attempt to succeed at
     1,000 on any adapter. The second,
     `all_adapters_resource_recovery_discards_provisional_page_and_stops_at_one`, injects a sink `Resource` after bytes have
     been delivered (which proves recovery on every adapter whatever it admits), replays 8 then 4 from the unchanged cursor, shows a terminal `Resource` at limit 1 after 1,000, 500, 250,
     125, 62, 31, 15, 7, 3, 1 on all four, and then reads healthily at limit 1 from the same cursor and snapshot. Both loops
     are the tests' own and stand for the consumer. No production code implements the policy and no consumer exists, so this
     records a contract and its producer proof and releases nothing; the consumer's own implementation and proof, and the
     controller's acceptance, are owed.
   - *What stays as it was.* No stored format, schema or setting changes. The 4 MiB serialized-manifest limit on the
     SQLite write side, and the error a write over it returns, are not changed here: that disposition is decision 11's
     (issue [#546](https://github.com/yuxhuang/r-orch/issues/546); built by PR #578, which removed the limit and its error on SQLite), and the cap is no
     logical length ceiling and no reason to map a write refusal to this read's `Resource`.
   - *Owners and release.* A storage-port builder owns the trait and the three adapters; the T12 owner owns the first
     consumer and its bounded sink. This decision releases no production read. A read is released when the accepted
     trait and adapter commit is part of the consumer's candidate, the consuming call has passed the independent code
     review and the security review that its surface requires (the security reasoning and evidence stay private), the
     private Linux evidence that the plan's "Bounded retry text read" lists is recorded against that commit, with
     its actual limits, the controller has the proofs of the two deferred fixtures named there ([#511](https://github.com/yuxhuang/r-orch/issues/511),
     [#512](https://github.com/yuxhuang/r-orch/issues/512)), and the controller has accepted the `Resource` recovery
     policy in the consumer's own code and proof (the producer's public proof is named under *Recovering from `Resource`*). The other #449 items keep their own triggers.
10. **A claimed Run is allocated by one lease operation (issue 441).** This is the lead's decision of 28 November 2026
    (option A of the two put to it). Decision 8 held the identity of a claimed Run because the port had no durable
    claim allocation to build a guard from. This decision gives it one, so that all three adapters can refuse the same
    change with the same typed refusal. It is a contract for the port and its three adapters. No daemon path calls it,
    it wires nothing and it releases no consumer. The spec's "Claimed Run allocation (issue 441)" states it in full
    (requirement R144) and the plan's section of that name sequences it.
    - *The operation.* Add one required synchronous method to `LeaseWrite`, declared with `ClaimOutcome` in
      `orch-core`:
      `fn allocate_claimed_run(&mut self, run: orch_domain::Run, now_ms: i64) -> Result<ClaimedRunOutcome>`.
      `ClaimedRunOutcome` is `Granted { lease: Lease, record: Record }` or `Held(Lease)`. The project and the principal
      come from the unit of work, and the task, the agent and the run identifiers from the `Run` (`task_id`,
      `agent_id`, `id`). The operation applies the lease conflict order of `claim_lease` (the task's lease, then the
      agent's, then a lease already naming this run) and its principal checks and fencing. `Held` carries the
      conflicting lease and consumes nothing. A grant creates the Run, a native row on SQLite and a reference record
      on the others, with its initial revision and its position, binds its task and agent to the granted identity and
      returns the created `Record`. `claim_lease` keeps its lease-only contract, and an ordinary `create` of a Run
      still produces an absent claim tuple.
    - *One operation, even when an error is caught.* The grant runs inside one operation savepoint, or an equivalent
      staged mutation, within the caller's write transaction. A duplicate Run, a refused write, a checked overflow or any
      later failure restores the lease, the epoch, both counters, the binding, the record, its references and its
      position, also when the callback catches the error and commits other work. Rolling back the outer transaction
      undoes a successful grant. Option B, a separate claim followed by a fenced bind or create, is rejected: a caller
      that catches a failed bind would commit the lease alone.
    - *Two counters, per task.* Two independent last-issued counters, `run_no` and `attempt_no`, are kept per project and
      per full logical task identity. Their physical keys are injective in that identity, keep a literal identifier
      apart from an indirect one, and cannot collide with a position counter or a statistics counter. A pristine
      counter is 0 and the first grant issues 1. A grant is always counted: it advances both counters by checked
      arithmetic and persists the tuple `(run_no, counted = 1, epoch, attempt_no)`, where `epoch` is the granted
      lease's, from the existing `task_epochs` allocator. `Run.attempt` stays the caller's payload and the sort value of
      a task's runs ("Attempts in numeric order"). It is never read from, and never written to, a counter or a tuple.
    - *Where the state lives.* SQLite uses durable project counters. The memory fake and the file reference implement the
      same semantics: the file document gains an allocation section, serde-defaulted so that an earlier document reads
      as no claims and zero counters, that holds the validated counters and one binding per allocated Run. Ordinary
      records stay unclaimed. A binding survives the release of the lease and a reopen. A successful deletion of a Run
      removes its binding and keeps both counters, including after the task's last Run is gone. SQLite's native guard
      stays authoritative, and every adapter refuses an update of a bound Run that changes `task_id` or `agent_id` with
      the payload-free `StoreError::Unrepresentable` of decision 8, leaving the row and its revision as they were. An
      update that keeps both is valid.
    - *Bootstrap.* A legacy import, or another verified bootstrap of native state, seeds the `run_no` counter from the
      largest `run_no` of any tuple it brings, an uncounted one included, and the `attempt_no` counter from the largest
      non-null counted `attempt_no`, each as the greater of that value and any valid counter already kept. It keeps the
      imported start order, sparse attempt numbers, uncounted repeats and each Run's payload `attempt`, and leaves
      `task_epochs.next_epoch` above every imported epoch. An export and an import of native state carry the actual
      counters, those of a task with no Run left too. A bootstrap needs the complete authoritative input: where history
      could have been deleted and its high-water mark cannot be established, the transition is refused. This decision adds
      no public bootstrap operation. T21 wires the importer, and the producer's tests seed through synthetic fixtures; the
      refusal of an input whose history cannot be established is therefore T21's to build and prove, and the producer's
      change does not prove it.
    - *Damage is not input.* During an allocation, a missing counter beside surviving claim history, a malformed
      binding, a negative counter, or a counter behind a surviving tuple is stored-data damage: the operation is refused
      with nothing changed when it returns (an adapter may detect it after steps it takes inside the operation, and
      restores them), and it is never `Unrepresentable`. The refusal is an ordinary one, in the class of a damaged
      `task_epochs.next_epoch` or position counter: it fails that operation and latches nothing. It never repairs a
      counter by taking the maximum of the surviving rows, because a delete may have removed a number that was issued.
    - *What stays held.* This decision supplies the guard and its proof on the port. It does not wire the daemon: the
      engine's `claim_v2` reservation still calls `claim_lease` and an ordinary `create`, and moving it to this
      operation is T12's. Production dispatch on a claimed Run and the closing of issue 441 wait for T12's integrated
      lifecycle proof on a real run and the controller's acceptance of it.
    - *Owners and release.* One storage-port builder owns the method and the three adapters (`LeaseWrite` has exactly
      three implementers on the base: the memory fake, the file reference and SQLite). The decision releases that
      builder's inactive development. A required file outside that grant goes to the controller. The documentation
      writer owns this ADR, the spec, the plan and the changelog fragment, and builders do not edit them. T12's engine
      owner owns the consumer, T21 the importer wiring, T22 the `orch db verify` rules and T23 the export, restore and
      round trip of the counters. The proof the producer owes is in the spec's table of R144.
    - *As built (the sync of the producer's change; the spec's "Claimed Run allocation (issue 441)", "As built", and the
      plan's section of that name have the evidence).* The operation is implemented on the three adapters as the bullets
      above state. The physical state is: on SQLite, two rows of the project counter table for each task, named
      `claimed_run:run_no:<form>:<hex>` and `claimed_run:attempt_no:<form>:<hex>`, where `<form>` is 0 for a task id of
      at most 65,536 bytes and 1 for a longer one (the two forms of the `runs` key) and `<hex>` is the lowercase hex of
      the id's full UTF-8 bytes; in the file reference, an `allocations` section of the document with `watermarks` by
      task and `bindings` by Run; in the memory fake, the same two maps in its private state. The public proof is the
      standalone target `crates/orch-engine/tests/claimed_run_allocation` (47 tests: 13 scenarios on each of the
      three adapters and 8 reopen tests on the two persistent ones), with 15 tests of `orch-infra` and 4 of
      `orch-core` that read each adapter's own state. The public ports cannot read a counter, a tuple or a binding, and
      offer no per-step fault injection and no bootstrap, as this decision requires, so the counters are proved by
      the adapters' own tests, a late failure is proved natively on SQLite (a trigger that fails the bind after the
      lease, both counters and the Run were written), and the references prove the staged restore with a checked
      overflow and a duplicate. The lead's damage-scope decision of 28 November 2026 settled the three points on which the
      first build differed from this decision's text, and a fourth and a fifth were noted:
      1. *A damaged counter is an ordinary backend failure on SQLite, as the bullet above requires.* The first build raised the
         native `EntityCorrupt`, which the writer classifies as its fatal logical-corruption cause, so the allocation
         and the next, unrelated operation answered `storage_unavailable`. The producer repaired it, and the lead
         required it: a missing counter beside surviving claim history, a negative counter and a counter behind a
         surviving tuple are now `CounterMissing`, `CounterNegative` and `CounterBehind`, and a granted epoch that is not
         above a surviving tuple's is `LeaseCorrupt`. Each is an ordinary class: the operation answers `Backend` with the
         message `SQLite storage operation failed` (the answer for a damaged `task_epochs.next_epoch` and a damaged
         position counter), it is restored, the writer stays available, work of other tasks in the same callback commits,
         and the next unrelated create succeeds. A malformed native claim tuple stays the fatal `EntityCorrupt` of R140,
         and SQLite's native guard is unchanged. The memory fake and the file reference answer `Backend` and latch
         nothing. The proof is the SQLite damaged-state test, which runs the six kinds and two epoch controls through a
         real `SqliteStorage` (the first run of that regression failed, then passed).
      2. *The scope of the damage check differs, accepted as built.* Counters belong to a task within a project. SQLite
         checks the allocating task's rows, so a healthy sibling task allocates beside a damaged one. The memory fake
         validates the whole project's allocation state when it allocates, and the file reference validates the project's
         allocation section whenever its document loads, so the damage also refuses every other operation on that
         document, as its validated-read contract requires. T22 and T23 may rely on SQLite's scope and must allow for the
         file reference's wider refusal when they compare results.
      3. *Which refusal wins for a duplicate Run beside damage differs, accepted as built.* The memory fake and the file
         reference answer the damage, and SQLite answers `AlreadyExists`, because its native create runs before its
         counters are bound. For a duplicate Run with sound state all three answer `AlreadyExists`, and the public matrix
         proves it.
      4. *"Nothing changed when the operation returns" is the observable, not the absence of temporary writes.* On SQLite
         the lease and the Run are written inside the operation's savepoint before the counters are validated, and the
         savepoint restores them. A caller sees unchanged state on return and after a rollback of the savepoint.
      5. *The refusal of a bootstrap whose history cannot be established is T21's.* No operation of this change does it:
         the port has no bootstrap API, and the tests seed synthetic fixtures. The public matrix has no per-step failure
         case, as the decision requires no per-step fault injection; a caught duplicate and a caught clock overflow are
         public on all three adapters, a late SQL failure is proved natively on SQLite and the staged exhaustion on the
         references.
      The memory fake's hidden marks after the last Run of a task is deleted are asserted (`(2, 2)`, then `(3, 3)` on the
      next grant), and each field of a task principal (task, run, lineage, epoch) is refused with `StaleEpoch`, with
      nothing allocated, on all three adapters.

11. **A retry diagnostic keeps its chunk list in rows, not in its document (issue 546).** These are the lead's rulings of
    2026-11-29, taken after an independent data review and a red-team review of the design, and the lead's adjudication of
    their findings the same day. Decision 3 promised that a retry owns its whole `error` text and decision 4 that size
    alone never refuses a valid diagnostic. SQLite did not meet either: it wrote the ordered chunk list into the
    `retry_queue.error` document, 94 bytes per chunk, and refused a document over `MAX_STORED_BYTES` (4 MiB) with
    `Unrepresentable`. A text of 44,618 chunks and a tail of 1 to 9 bytes fits (4,194,304 bytes); a tail of 10 bytes
    does not (4,194,305), so the first refused length is 44,618 × 67,108,864 + 10 = 2,994,263,293,962 bytes, about
    2.72 TiB. The contract is the spec's "Retry diagnostic format v2 (SQLite, issue 546)"; the work is in the plan's
    section of the same name. The format is **built by PR #578** (migration 007, on `main` `aa7cb89c1`): the
    migration, readers, writer and verifier exist and have named tests (the plan's "Where each vector is carried"); at
    the pin, before the code, none existed. The daemon uses the file backend, and issue 546 stays open until the
    implementation is qualified: an independent code review passed with conditions on 2026-11-29 (the evidence below),
    and hosted CI on the actual merge is required before it lands.
    - *L1: the format.* Each indirect diagnostic stores one ordered row per chunk occurrence, repeats included, in a new
      table `retry_blob_refs` keyed by project, task and ordinal. The column keeps a header of at most 121 bytes:
      `{"v":2,"refs":{"sha256":H,"bytes":N}}`, used for every text over 65,536 bytes, also a single object. The v1 inline
      document stays byte-identical, and the acceptance of a v1 inline document stays the frozen reader's, explicit
      `null` members included. The serializer's `Unrepresentable` branch is removed. Replacement, deletion and rollback
      keep the queue row and its chunk rows in agreement. No port type, signature, threshold or blob-store rule changes,
      and the memory fake and the file reference are not touched.
    - *L2, option A: the migration converts.* The numbered migration converts each valid embedded manifest in its own
      transaction, preserving the whole hash, the byte count, the order and the multiplicity, without opening or writing
      an object. Existing damage stays observable damage, a missing registration included. Inside the transaction it
      compares the converted header and every ordered occurrence with the original, and it rolls back on an operational
      error or a mismatch, so the predecessor binary can still open the database. The next free migration number is
      taken at integration. *Ruling of 2026-11-29 on the review's second finding:* the rule applies to a native read
      failure of the stored text as well. A value within the 4 MiB SQL guard that is not valid UTF-8 fails to decode, is
      not a document refusal, and aborts the migration: all writes roll back and the version stays 6. A value over the
      guard is never decoded and stays in place. Document refusals and native failures keep the classification they have
      at the predecessor. No production change followed. The daemon then cannot start on that database, and each
      failing start adds a database copy (#104).
    - *L3, option A: a pull-based verifier.* `orch_core::store::retries::stream` gains `verify_retry_object_stream`,
      which takes a fallible cursor instead of a cloneable iterator. The bounded read then validates and delivers in one
      snapshot with bounded metadata memory. `verify_retry_objects` keeps its signature and becomes a wrapper, so there
      is one verifier. Without it, a list larger than the admission counter ends in `Resource`: roughly 500,000 chunks
      or 30 TiB by an estimate (about 130 bytes of memory per entry), not a measurement. The format does not depend on
      the verifier, and L1 and L2 stand without it.
    - *LD1: ordering.* T24 activation requires a verified commit of `main` that contains the migration. An activation
      before that reopens the rollback questions below and requires escalation.
    - *LD2: naming fails closed.* A read that enumerates names for a deletion on absence, or for a claim of a complete
      set, must first validate every retry row of its project in the same snapshot (`check_named_complete`). A damaged
      row blocks the sweep, a backup and an export of that project and nothing else, as `named_objects` does at the pin,
      and the hold ends when the row is replaced, removed or repaired. Rows of chunks with no header pin their objects.
    - *LD3: owners.* T15 owns the fail-closed sweep. T22 owns the report of every damaged row and orphan reference. T23
      owns the fail-closed backup and export, and a specified and tested cross-version restore under R77, R100 and R78
      against the replaced state. T24 owns the rollback statement and, with #104 and T21, the growth of database copies
      by repeated failed starts. Whole-value due reads still fail on selected damaged diagnostics. Decision 13
      specifies T12's replacement dispatch path. The first-use hold of T12 and existing T24 conditions still apply.
    - *Rollback.* The migration is forward only. The only window that relies on a revert is before any database is
      activated (LD1). After it committed on a database in use there is no way back in place, the older binary refuses
      the newer version, and the pre-migration copy (R124) is a database-only recovery point: it loses every later
      write and may name blobs that a later sweep has deleted. Restoring it is `orch db restore` and nothing else; which
      binary does that across schema versions is T23's to specify and is not specified yet. A backup before the upgrade
      (`orch db backup`, R75) is the restorable point of database and blobs.
    - *Evidence.* At the pin: source reading, a Python model and a scratch-database probe, none of which runs product
      code. In PR #578 each vector of the plan has a committed test, except the process-kill case of vector G6(b), which
      a private driver ran (a recorded check, not automated CI; only its ignored child helper is committed). The
      integrated runs, the first red of the fast gate, the independent review and the hosted CI of the first head are
      recorded in the spec's "Evidence for the migration 007 change". The review's I2 case (invalid UTF-8) has no
      committed test; a probe recorded there shows it.

12. **The finish of a run is one typed port operation (R36).** This is the lead's decision of 2026-11-29, option A of
    the question that the T12 engine work raised when it reached the finish transaction: the unit of work could not
    write a result row, a nullable usage or a project total, and could not tell the current lineage once a lease was
    gone. The engine was not allowed to write SQL of its own, and not allowed to keep those values in context or
    config rows, which would have been an on-disk contract that nobody decided. The contract is the spec's "The finish
    operation on the port"; the work is in the plan's "R36 finish port". Nothing is built: this decision fixes
    signatures and behaviour before the producer starts.
    - *The surface.* `orch_core::store::finish` adds `FinishWrite` (`finish_run`, `get_run_usage`, `get_run_result`,
      `get_totals`) as a supertrait of `UnitOfWork`, and `FinishRead` (the three reads) as a supertrait of
      `ReadSnapshot`. `StoreError` gains `InvalidFinish(String)`. The engine submits one daemon-owned `Lane::Entities` write (the write
      entry below), and the memory fake, the file reference and SQLite implement the same contract.
    - *Who decides what.* The engine decides policy inside the same unit of work and passes it as values: the run's
      outcome, the next `Task` and `Agent` with the revisions it read, the retry row, the totals to add, whether the
      workspace is removed. Storage decides the fence and applies the values. So the rule that a stale finish changes
      only its run is enforced where the lease is read, and no caller can apply half a finish.
    - *Sources the request cannot supply.* The current lineage, the run's claim (its task, its agent, its epoch), the
      live lease and whether the run is finished are read from storage in the transaction. The request's lineage and
      epoch are compared and never stored. A run's claim outlives its lease on all three adapters (decision 10), which
      is what lets a finish be judged after the release.
    - *Three fencing answers.* A lineage other than the current one, or a lease of the run under one, is refused and
      changes no row. The token of the run's live lease (its lineage and its epoch, R132) commits the whole finish. The
      token of the run's claim, when no lease names the run or a newer one does, changes that run's outcome and usage
      and nothing else. Any other token, a run that no allocation made and an unknown run are refused. The answers are values of `FinishOutcome`, not errors, so a
      consumer matches them exhaustively. A run that no allocation made cannot be finished by this operation, with or
      without a lease.
    - *Authority.* A finish is refused for every principal but the owner, the authority that reserved the run, which
      is the daemon's own supervisor in 1.1. The dispatcher's matrix is not changed. This is the one operation of the
      port that refuses a principal by its kind; the lead's decision asked for it.
    - *Replay.* The whole finish needs an unfinished run and finishes it in the same step, so it is applied at most
      once to a run, however many leases the run is given: a total, the agent's move, a retry and a result cannot
      repeat. A finished run's outcome is never rewritten. A later finish may only fill a usage field that is still
      unknown, and, when it holds a live lease on the finished run, release that lease (`ReleasedOnly`, the fourth
      value of `FinishOutcome` beside `Finished`, `RunOnly` and `Refused`).
    - *Unknown is not zero.* Usage is `RunUsage`, whose seven fields are each absent when unknown. A token total has no
      stored value until a finish reports that count.
    - *Rulings and recorded gaps.* The first draft of this decision returned two gaps to the lead; the lead ruled both on
      2026-11-29, option A each, and the spec carries the rulings. **G-1 (ruled A):** the five token columns of `runs`
      were all-or-nothing projections of `Run.tokens` in Entity format v1, and a differing native value was read as
      corruption, so a nullable count had no native home. Entity format v1 is amended: the finish owns the five columns,
      each independently; a new run row starts with them NULL; an ordinary update and a move preserve them; a read
      neither derives nor compares them; `tokens_total` stays the projection of `Run.tokens.total`; there is no
      backfill, no migration and no change of the domain. **G-2 (ruled A):** a result summary is inline UTF-8 of at most
      65,536 bytes in 1.1, refused as `Unrepresentable` before any write when longer, on every adapter; the engine
      bounds it at a character boundary, emits no spooled blob result, and carries full failure text in `Run.error` and
      `Retry.error` (R97). That is an exception to R97's whole-text promise for result summaries, stated in R97 and
      R129. **G-3, recorded, not decided:** the lineage of a released claim is not durable, which is sound while the
      daemon is the only caller and must be closed before 1.5 admits another. **G-4, recorded:** the names of the nine
      totals in `counters` are a proposal that the importer must share; the spec says that the five token deltas come
      from the finish's observed usage and that no total of the derived `total` exists.
    - *Rulings on the review's issues, with their boundaries.* The lead ruled four points on 2026-11-29, and each
      ruling decides what it says and nothing beyond it; the spec's "Rulings on the review's issues I3, I4 and I5 and nit
      N5, and on the fence design" holds them in one table. **I3 (option A):** usage belongs to the `Run` row and goes
      with it; a stored result belongs to the project and the run id and stays after the run's deletion, read by those
      two ids in a unit of work and in a committed snapshot with no live `Run` required; a `Run` created under the same
      id afterwards reads seven unknown usage fields and the original result, and a later finish under that id keeps the
      first result (first writer wins, pinned unconditionally). The engine's ids are unique for the life of the project and
      the engine never reuses one, so the port-level re-creation widens no engine rule. It changes no total, rotation,
      claim, retry, intent, schema, migration or signature. **I4:** a replayed finish takes `error`, `error_kind` and
      `Run.tokens` from the run as stored in the same unit of work, and takes them as absent where the run holds none;
      nothing is rebuilt, and the spool's format stays R129's. **I5:** the five token deltas are the finish's own usage
      counts, applied once by the whole finish, with unknown and zero kept apart; `Run.tokens.total` keeps its uses; the
      nine names stay G-4. **N5 (narrowed):** the inclusive 65,536-byte bound applies to the ids that the result row
      stores (the run id, the claim's task id, the stored task's goal id), at row 7 and only when a whole finish is about
      to store a result, before any write, and nothing is cut. A stale-epoch finish, a release-only finish and a finish
      with no result are not checked. The intent-name check of `remove_workspace` stays at row 5a. The goal id leg cannot
      fire, because a task's `goal_id` is bounded at 65,536 bytes by every create and update.
    - *What stays open.* The evidence against the producer's source (U-1) is a reading until the consumer's first case
      passes; one function for R41's judgement of a run and the live closure (U-5) is code that nobody has written; the
      builder verifies, and does not assume, that a lost wait for the writer's receipt happens only at a runtime shutdown
      (U-6) and that at most one retained episode is open at a time (U-7); what `leases.expire` does to an unrenewed lease
      is the maintenance job's (O-5); the rows that the closure leaves in three states (a lease that names a finished run; a task in
      progress that no run and no lease names after an absent run; and the same after a run that was not owned, which a
      start inherits) have no builder yet: T15, T13 with R41 and T22 own what ends and reports them, T13 owns proving the
      recovery and whether a remote run reaches the function, and no ownership of a remote run is assumed; 1.0's per-tick
      rule for such a task (`reconcile_orphaned_tasks`: `failed`, no ownership test) and the order in which the agent names
      a task relative to R35's transaction (a restart that finds a `preparing` run) are open, T13 with T14 and T12's
      builder to settle and prove;
      the usage of a run that the closure ends is T20's to cover or to disclose (O-3). G-3
      stays owner-only and G-4 belongs to the importer.
    - *The write entry and the fence of an unknown commit (E with O-4, ruled 2026-11-29).* `Storage` gains
      `write_daemon_owned(caller, lane, work, evidence)`, a required method that the three adapters implement, where
      `evidence` is an `Arc<dyn CommitEvidence>`, a one-method trait that the consumer implements by reading its own unit's
      rows. The method is `write` without a request deadline: once the work is accepted, elapsed request time alone cannot
      withdraw or roll it back. Its return type stays `Result<()>` and its meaning is strict: `Ok` is a known commit,
      `Err` is a known noncommit or a failed or closed writer, and the entry never returns while a commit is unknown and
      the writer is live. The adapter owns the settlement of an unknown commit, through the caller's cancellation: it opens a fresh
      read-only snapshot of the same `Caller`, asks the evidence at R128's intervals, and holds every lane meanwhile, and the
      writer's existing 60 s latch fails it closed. The writer registers every unknown outcome before it replies or admits
      another write, a result without a retry code included, and the registration grants no backoff, retry code,
      `SQLITE_IOERR` count or rebuild right. Every ask is interruptible at a failure and a shutdown. A lost join or a panic
      of the entry's own task while the writer lives cannot clear the hold: the writer fails closed. The entry never
      rebuilds the callback, which is consumed at most once. A failed writer admits no new write. At the port every failed-writer,
      overloaded, closed-writer and other adapter answer is a `StoreError::Backend` with a message, and the contract adds no
      variant: the consumer handles every `Err(Backend)` by one rule, and reads no text. The ordinary budgets, the
      lane order, the bounded queue (a full queue still refuses before admission), the caller's authority and the
      transaction's rollback are unchanged. On SQLite it is the retained write with no deadline followed by that settlement;
      the memory fake and the file reference use their ordinary transactional path and never ask the evidence. The R36
      finish goes through it, and the engine depends on the core port alone. The spec's "The daemon-owned write entry"
      holds the contract, its tests (D1 to D6, S1 to S16) and the evidence table of the finish.
    - *A permanently refused finish in a running daemon (O-2, O-6, O-7, O-8, O-9).* The supervisor closes the run by one
      more unit through the same entry, with its own evidence. The ordinary owned closure cancels the run and task,
      removes the task's retry row and idles the agent. The proven assignment transfer exception below frees the task.
      The closure schedules no automatic retry, and the spool file is removed
      only after that unit commits. R41's judgement of one run and the closure are one function. That the process has ended
      is a precondition of building the unit, since a transaction cannot observe a process; inside the transaction the unit
      binds the trusted handle's identities to the stored run, task, agent and lease. A newer claim protects its task, agent
      and lease; a task mismatch authorizes no change of a related row; for a missing run only a lease that the trusted
      supervisor handle identifies positively is released. The task, its retry row and the agent are written only when the
      stored task is in progress and the stored original agent's current task names it. The ordinary cancellation
      writes all three together. A task requeued by lease expiry or by an operator, or a deleted task, keeps its
      existing protection. `Refused(EarlierLineage)`
      gets no closure, and a valid file of that answer takes precedence over every removal at a start, whether the token is
      the stale one of a replaced state or a current one against a lease of another lineage, and whether or not the run is
      finished: it is discarded and counted only when the run is stored finished and no lease names it (the footprint of a
      restore's closure), and otherwise the file stays, no row changes, and an operator or R41 recovery is reported, with no
      claim that a live daemon converges on it and no retry as an ordinary finish. A file that fails its check is a
      different thing and is removed at a start. The usage, result, totals and rotation of a closed run are lost and no value
      is made up for it. Every `Err(Backend)` and `StaleRevision` of a submission is one logical finish's retry, paced at
      R128's intervals and bounded by one budget that the consumer owns across the fresh submissions (60 s from the first
      retry answer, not restarted by a submission); a finish that waits within its budget holds claims back until its disposition or its parking,
      admits no submission at or after the end of the budget, and keeps the hold through the settlement of a submission that
      was admitted before that end (the file is parked at once at the end of the budget only when no submission is outstanding,
      and otherwise at that submission's retry answer). `CounterExhausted` parks the file, is reported for the project and holds no
      claim. R129's row distinguishes the closure, the known no-op, the retry, the parked file and the terminal removal.
      Three states leave rows that the closure does not end (a lease that names a finished run; a task in progress that no run
      and no lease names, after an absent run; and the same after a run that was not owned); T15, T13 with R41 (a start
      included) and with T14 (the tick), and T22 own what ends and what reports them.
    - *Proven assignment transfer during old-run closure (2026-12-28, PR #1595 D1).* The draft RQ-12
      expectation strands the in-progress task and its original busy agent after releasing the old lease. The
      draft implementation instead cancels the reassigned task. Preserve the reassignment and clear the old
      claim in one transaction. Require a matching active attempt, exact fence, intact original task/agent pair,
      no newer claim and proof of a different canonical assignee. An alias of the original agent, an absent
      assignment or an unresolved identity gives no such proof. Close the old run once, release only its lease,
      idle and clear only its original agent, and free the task as `todo` with its current assignment, edits and
      attempt history. Preserve unrelated rows, including the new agent. Create no result, increment no attempt,
      schedule no retry and perform no second merge. Retain custody and record a diagnostic before redispatch
      if the effects or ownership are uncertain. Existing unleased, stale, superseded and terminal protections,
      explicit R37 task cancellation and ordinary V25 successful finish still apply. The
      [R41 exception](../specs/2026-11-20-sqlite-storage.md#proven-assignment-transfer-exception)
      specifies Linux proof of both the transfer and the genuinely missing ownership pair.
    - *The same judgement at a restore (2026-12-28, PR #1595).* R100 closes each leased run of a backup as R41
      closes a run whose process is gone, on stored metadata, in a function of its own because it opens no object
      store. It writes the task, its retry row and the agent only while the run owns them, applies the exception
      above, and treats any other lease of the original agent as a newer claim, as the live closure does. It ends a
      lease of any lineage as its run's own, and requires the backup's lineage only for a transfer. It differs in
      one case: a leased agent with no row, as a peer's has none, keeps the restore's cancellation of the task and
      removal of its retry row. Preserving those rows would leave every task that ran on another machine in
      progress with no run and no lease after each restore, which no start finds. A task that the ownership test
      preserves can be left in that state too; the restore's report counts the runs it ended and names no task.
    - *Prerequisite.* The claimed-run allocation of decision 10 (PR #573). The finish reads the claim that allocation
      writes, so the producer's base contains it.
    - *What it releases.* Nothing. The engine's finish and replay need a verified producer commit with its parity
      receipt, and T12's first-use holds and T24's activation conditions stay.

13. **Dispatch uses paged retry deadlines and records affected deletion atomically.** A tick needs the task
    and its deadline. A claim needs a point read in the write unit. Require the storage's own read behind the
    engine's seam for the tick and the port operation for the claim, both without hydration defaults,
    preserve candidate order and rotation, and remove the native start diagnostic walk.
    Keep the whole-value and verified stream contracts for diagnostic uses. A project-wide scan can prevent
    unrelated work from starting. Proving external readability at claim time would move diagnostic reads
    into the serial writer. This decision permits neither that work nor an allocation exception. It permits
    the bounded live inline decoder subject to its allocation and query-cost proof.

    A successful unattended deletion can commit before any live notice. Preserve one sanitized durable
    fact per affected row in the deletion unit and expose it by default on the existing authorized attention
    read. The third kind has no evaluator predicate. Acknowledgment resolves it and starts configured
    retention. Fact write failure, including an open equal-subject collision, rolls back the unit. A retained
    resolved equal-subject fact permits a distinct event. An event identifies its recorded operation.
    Association with a particular transition and settlement of a particular attempt require separate
    evidence. Keep unresolved linkage when that evidence is absent.

    The [spec](../specs/2026-11-20-sqlite-storage.md#paged-retry-dispatch-and-deletion-reporting) governs
    deadline, classification, visibility and attribution. The
    [plan](../plans/2026-11-20-sqlite-storage.md#paged-retry-dispatch-qualification) requires a future
    old-reader refusal migration, both-store proofs, T12 before T14 and separate claim, exhaustion and
    finish qualification before first use. This amendment authorizes the written contract only.

## Alternatives considered

- **Select pending messages by recipient and filter each page in the client.** A page of non-matching rows hides
  later matches and breaks the count. Rejected for decision 1's filter before the cut.
- **Let the backend read the clock.** The port reads none (every other time is passed in), a cursor would then
  have to survive a changing "now", and a test could not fix the time. Rejected for a caller-captured `now` that
  the cursor binds.
- **Parse `expires_at` and compare instants, or use a strict `>`.** The first direction proposed in the decision
  input. It changes 1.0's rule twice: equality was pending, and an expiry that does not parse was compared as
  text. Superseded by the paging design that read `message.rs`.
- **Order runs by the run id.** Ids are text, so `run_10` sorts before `run_2`. Rejected: no lexical stand-in for a
  number.
- **Reuse `started_at` for a per-task order, or add a `run_no` to `Run`.** The first is the order of every run list with no
  task and answers a different question (newest first, equal times by id). The second changes the domain type and the wire for a
  number the schema may derive. Neither is needed.
- **Option B for retry text: a capped diagnostic with the whole text kept elsewhere.** It would waive R97 for one
  field, needs an express owner amendment, and must keep the full text for a retry whose run row is gone, with its
  own read, import and export rules. Not adopted. Adopting it needs the owner's amendment of R97, which this ADR
  does not make.
- **Refuse retry text above one blob object (64 MiB).** It would make a valid diagnostic fail by size alone, and a
  1.0 queue entry larger than 64 MiB could not be imported whole. Rejected for decision 4.
- **Raise the blob object limit for retries.** `DiskBlobStore` applies the one 64 MiB bound to every object on put and
  get, and its callers rely on that bound for bounded reads. A separate limit would split that contract. Rejected for
  chunks of at most the existing size.
- **Keep refusing text over 64 KiB.** That fails a finish whose agent printed a long error, and fails the import of
  a 1.0 queue entry that 1.0 accepted. It leaves R97 unmet.
- **Truncate.** Forbidden by R97 and by the decision of 2026-11-23.
- **Leave SQLite's refusal a generic `Backend` error and let the consumer read the text.** The text is fixed and
  names no cause, so the consumer could not tell an input that fails every time from a fault that clears, and it would
  have to match a message to decide. Rejected for decision 8's typed variant.
- **Carry the field, the bound or the value in the variant.** It would put a caller's text into a log or a diagnostic
  (R101) and invite a consumer to branch on it. Rejected for a unit variant with a constant message.
- **Map the refusal on SQLite only.** The memory fake and the file reference would accept a Task that SQLite refuses,
  so a test could pass on a reference with an input that no real backend stores. Rejected: the references validate
  the same values, and the shared public tests run on all three.
- **Widen SQLite to accept what the references accepted.** A second-precision or offset time would sort differently as
  a native integer than as text, which the spec's "Task format v1 (SQLite)", "Time" rules out, and a key over 65,536
  bytes cannot be kept out of its native projection. Rejected: the format keeps its canonical form and bounds.
- **Close the claimed-Run case in this change by adding claim metadata to the references.** The port has no durable
  claim allocation, so the metadata would be invented outside the claim path that T12 owns. Rejected: the case is held
  with T12's lifecycle task and issue 441 stays open for it. (Decision 10 later adds the allocation and the metadata,
  inside one claim operation and under a contract that this change could not have written.)
- **Collect the text with the whole-value reads, or cap it for the diagnostic.** The whole-value reads allocate the
  whole text (and a page can hold 1,000 of them), and a cap is decision 3's option B again. Rejected for decision 9's
  stream, which keeps the promise and adds no ceiling.
- **Hand the sink a verified prefix as it arrives.** A hash can be checked only after the last byte, so a prefix is
  never known to be the stored text. Rejected: bytes are provisional until the page returns.
- **Let the caller supply the admission budget.** A caller could size a private budget per call and bypass the
  adapter's concurrent limit. Rejected: the adapter owns one budget across snapshots and reads.
- **Raise or remove the 64 KiB window, or read objects whole.** A whole-object read is the 64 MiB allocation that the
  stream exists to avoid. Rejected for a fixed window.
- **Store an object length in the file reference's text, or hash every object during the preflight.** The first
  changes the stored format; the second reads every payload twice and delivers nothing to a page that fails late.
  Rejected: the length comes from the open descriptor, and no payload is read before the page has passed.
- **Add an end-of-row callback.** The row's declared length arrives with `begin`, and the whole page is provisional,
  so a sink has nothing to learn from an end marker that it cannot also learn from the next `begin` or the returned
  page. Rejected: not needed.
- **Classify a disk fault from the public error.** The stream's `Store(Backend)` for an unreadable object and a sink's
  own `Store(Backend)` are the same class, so a mapping at the snapshot would retire a healthy reader for a failing sink,
  or leave a faulted one live. Rejected for a private observation at the disk operation, forwarded only from there.
- **Leave the stream's disk fault unobserved and defer the repair.** The legacy retry read already retires the snapshot on
  the same fault, so the two public entry points would disagree about one disk. Rejected by the controller's ruling of
  2026-11-28 before the final freeze.
- **Map a refused serialized-manifest write to `Resource`.** `Resource` is this read's statement about its own live
  memory; the write-side 4 MiB cap is a different contract, decided by decision 11 (issue #546).
- **Claim, then bind, as two operations (option B of decision 10).** A fenced bind or create after `claim_lease` in the
  same outer transaction is a smaller change to the lease API. It makes the caller carry the failure: a callback that
  catches a failed bind commits the lease with no Run, and the contract would have to split atomicity of the operation
  from atomicity of the transaction. Rejected for one operation that restores everything when it fails.
- **Derive the counters from the surviving rows, reuse the epoch as `run_no`, or take the tuple from the caller.** A
  maximum over surviving rows cannot know a number that a delete removed, so a number would be issued twice; the epoch
  is the fence, and a plain `claim_lease` advances it without creating a Run, so it is not a count of runs; and a
  caller's tuple would let ordinary input invent a claim. Rejected: durable per-task counters, written only by the allocation, with damage
  refused and never repaired in dispatch.
- **Infer a claimed Run in the references from a live lease.** The references drop a lease on release, so the guard
  would disappear exactly when decision 8's case needs it. Rejected for a binding that outlives the lease.
- **Keep the chunk list in the document and raise or remove the 4 MiB cap.** SQLite's own value limit (1,000,000,000
  bytes by default, not lowered in the connection setup; not verified for the bundled build flags) remains a ceiling near
  650 TiB, the whole list is read into memory at once, and the bounded read's charge grows with it. Rejected for rows.
- **Manifest segments: several rows that each hold a JSON list of at most 4 MiB.** It removes the cap but keeps the
  hand-written JSON list reader, adds rules for segment sizes, and saves only a row count, which costs nothing here.
  Rejected.
- **Publish the list itself to the blob store, recursively.** No schema change, but index objects need their own
  registration, sweep, export and verify rules, a windowed parser and a depth rule: a new pattern where the repository
  already has one. Rejected.
- **Reuse `task_blob_refs` or `entity_blob_refs`.** The spec says the retry mapping shares none of their tables, a retry
  may outlive its task, and `entity_blob_refs` has a closed family list. Rejected for `retry_blob_refs`.
- **Keep reading the v1 embedded list for ever and convert nothing.** No migration risk, but every consumer keeps two
  sources and the unbounded document parse stays. Rejected for the converting migration (L2).
- **Refuse a populated predecessor, as migrations 003 to 006 do.** Those refused because no faithful backfill existed.
  Here one exists, and a refusal would stop a daemon over a valid row. It is acceptable only while no database is
  activated, which LD1 makes a gate. Rejected.
- **Table-only naming, with the damaged rows reported later by `orch db verify`.** The report would come after the
  sweep, and a duplicated one-object manifest would yield no naming row, so its recoverable object would become
  disposable. Rejected for the whole-project check (LD2).
- **A marker table of the rows the migration left.** New schema and write-path upkeep, and it covers only damage that
  existed at migration time. Rejected for the stateless scan.
- **Check the conversion by tests alone.** Migration 006 checks its copy in the transaction; a defect outside the
  vectors would commit and surface days later. Rejected for the in-transaction comparison.
- **A common logical ceiling on all adapters.** It amends R97 and decision 4, which the owner has not done. Rejected.

- **Let the engine write the finish in SQL.** It breaks goal decision 3 (the engine reaches state only through the
  port) and leaves the memory fake and the file reference without the behaviour, so no shared test could run. Rejected
  by the lead (option B of the question).
- **Keep results, usage and totals in config or context rows.** An on-disk contract that nobody decided, invisible to
  `orch db verify`, the export and the importer. Rejected.
- **Small finish primitives that the engine composes (a fence query, a usage write, a result write, a totals add).**
  The fence would be advice: a caller could write a total after a stale answer, and "only that run's row" would hold
  by convention. Rejected for one operation that classifies before it writes.
- **Let storage compute the task's next status, the retry delay and the agent's totals.** That is engine policy (1.0's
  transitions, the retry backoff, auto-approval) and would put it under the port. Rejected: the engine passes values.
- **Answer the fencing outcomes as `StaleEpoch`.** One error for an earlier lineage, a stale epoch and a foreign token
  would leave the consumer unable to tell which spooled finish to remove and which run was written. Rejected for typed
  outcomes; `StaleEpoch` keeps its meaning for renew, release and append.
- **Rewrite a finished run's outcome on a late finish.** A cancelled run would become succeeded after the fact, and a
  replay could flip a status. Rejected: the first outcome stays and only unknown usage is filled.
- **Add a lineage column to `runs`, or keep a released lease as a tombstone.** Either makes the claim's lineage
  durable, and either is a migration. Not needed while the daemon is the only caller (G-3); left for the release that
  admits workers.
- **Decide G-1 or G-2 in the first draft of this record.** Both amend a format that an earlier decision of the lead
  fixed, so the draft returned them; the lead ruled both option A on 2026-11-29 and this record carries the rulings.
- **Remove a run's result with the run (I3, the rule of an earlier draft of this record).** It keeps `orch db verify`'s
  "a result row names a run" true, and it contradicts decision 10 of the goal, which keeps results, and the reader that the
  port offers, which the lead ruled must keep a result accessible after the run's deletion. Not taken.
- **G-1 option B: an optional `usage` member in the `Run` detail, with the columns derived from it.** It changes the
  domain type and every consumer of `Run`, as `process_start` did, to avoid one independent record in a row. Not taken.
- **G-1 option C: store all five token counts or none.** R86 requires a count that was not reported to be empty, so
  this needs the owner to amend R86. Not taken.
- **G-2 option B: a `/result` locator in the Run format. G-2 option C: a reference table by migration.** Both give a long
  result a native form at the price of a format change or a migration for a case 1.0 never produced (it cut a summary
  to 2,000 characters). Not taken.
- **Send the finish through `write` (option A of the deadline question).** On SQLite `write` gives every job its
  arrival plus the lane's budget (200 ms for `Entities`) as a deadline for the whole retained episode, the commit and
  its retries included, so a finish would be rolled back by elapsed request time after its callback ran once. The
  decision would describe a behaviour the adapter cannot provide. Rejected.
- **Let the engine call the SQLite adapter's retained write (option C).** It couples the engine to one adapter and
  bypasses the shared conformance boundary that decision 3 of the goal requires. Rejected.
- **Fence the whole finish on the epoch that the run's claim recorded.** The first draft did, and an independent
  review refuted it: R132 fences on the lease, and a standalone `claim_lease` can give an existing run a lease with a
  newer epoch, whose holder would have been refused and its finish discarded. Rejected: the lease is the fence, and
  the claim's epoch judges a token only where the lease cannot.
- **Treat a lease whose epoch differs from the claim's as corrupt data.** A port operation can write that state, and
  on SQLite the corruption class stops the writer. Rejected with the draft above.

- **Keep the entry as first signed, and call redelivery the reconciliation (R0).** The replay table makes a second
  delivery of the finish harmless, and the code review recommended it for 1.1. Rejected by the lead's fence ruling: the
  entry cannot tell an unknown commit from a rollback, it releases every lane before anything is read, and it is the
  blind redelivery that R128 forbids.
- **A typed `CommitUnknown` error and an unfenced read (R1).** The consumer could detect the case. Rejected: the fence
  is lost on return, so a read cannot attribute a finished run to this finish or to a cancel that ran in between, and a
  wrong read repeats or loses a write.
- **Hand the caller a token (T).** The caller would settle the unknown commit with a token of the writer's hold. Rejected:
  engine cancellation would become responsible for the availability of the whole writer, and any engine defect that kept
  a token could stall or fail it. It is larger than one parameter: a token protocol on three adapters.
- **A finish-specific storage entry that owns the `RunFinish` and rebuilds it.** It overturns the form that decision B
  chose (a generic entry and one callback), and the caller's cascade writes could not join the unit. Rejected.
- **Register the evidence from inside the callback, on `UnitOfWork`.** It changes the unit that every write uses and
  means nothing through `write`. Rejected.
- **Release the fence after a few failed reads and return "unknown".** The event producer does this after five tries.
  Rejected for the finish: elapsed time would end the fence, against decision B, and the consumer would need the state
  that the evidence removes.
- **For a refused finish: a sanitised second finish (no result, no flag, valid usage), a quarantine directory for the file,
  or waiting for the restart.** The first keeps usage and totals but needs a repair rule per defect, for paths that a
  correct engine cannot reach (the lead chose to fabricate nothing, O-3). The second adds a filesystem name under R101 and
  R102 and new backup and restore rules. The third leaves the run unfinished until a restart, which the lead's ruling
  excludes. Rejected.
- **Close the run as failed and send its task through the ordinary failure and retry path.** A retry would repeat work that
  the agent may already have committed, and a deterministic defect would loop. Rejected for R41's cancellation without an
  automatic retry.
- **A closure for `Refused(EarlierLineage)`.** The answer can come from a damaged lease in a store that no restore touched,
  and an automatic write on damaged lease data is the wrong default; R36 and R132 say a refused call changes no row.
  Rejected: the file is discarded only on proof of the restore's footprint, and otherwise kept and reported.
- **Treat `CounterExhausted` as permanent and close the run.** The ceiling is project-wide, so every later finish would be
  discarded one by one. Rejected: the file is parked and the error is reported for the project.
- **Hold claims for as long as a file is parked, and retry `CounterExhausted` at R128's intervals.** A ceiling is permanent,
  so the hold would never end and dispatch for the project would stop with only a report. Rejected: only a finish that waits
  within its budget holds claims (through the answer of a submission admitted within it), and a parked file holds none.
- **A typed `storage_unavailable` signal at the port.** It would let the consumer separate a failed writer from any other
  `Backend`. It needs a `StoreError` variant, which changes a frozen trait, and it is not needed: a failed writer refuses a
  fresh callback before it runs, so one rule is safe for every `Err(Backend)`. Rejected; classifying by error text is
  forbidden.
- **A writer-owned budget across submissions.** The writer would carry the episode of a logical finish through its fresh
  callbacks. It needs an identity of a logical operation in the entry, which is a port change. Rejected for the consumer's
  budget, which needs none; the writer's 60 s bound stays per submission.
- **Terminal removal before classification at a start.** A file that names no unfinished run would be removed first. A
  finished run with a damaged lease would then lose the repair record and the obligation. Rejected: a valid file is
  classified first, and only an invalid file is removed before that.
- **A closure that writes the task and the agent whatever their state.** 1.0's dead-entry recovery cancelled the task that a
  dead running entry named, whatever its status short of terminal, and tested no ownership (`force_task_cancelled`); only
  its sweep for an in-progress task that no entry names is conditioned on `in_progress`, and it ran only after the start
  had found a dead entry. A closure with no test would cancel a task that lease expiry or an operator had requeued.
  Rejected: the closure writes them only under the stored ownership test, a deliberate narrowing of 1.0. Its price is
  named in the consequences.

## Consequences

- A consumer asks for an agent's pending messages in one bounded call, with a stable cursor and an exact count, and
  a test can fix `now`. A message whose expiry equals `now` is delivered, and one with an unparsable expiry behaves
  as 1.0 behaved. A caller that needs a different notion of time passes a different string.
- `Filter` and `Sort` each gain one serde variant (`pending_messages`, `attempt`). A backend and a wire consumer
  that match them exhaustively must handle them. The 1.1 protocol is not published yet, so no frozen wire changes.
- A SQLite adapter must keep lexical semantics for both the expiry comparison and the attempt tie-break: the
  statement compares text under the binary collation, and an index that orders `attempt` descending then id
  ascending serves `Sort::Attempt` and the same key as the default of a task-filtered run list. For imported runs whose 1.0 attempt repeats within a task (the spec's
  `attempt_no` uncounted case), T10 must serve the 1.0 number that the entity returns as `Run.attempt`, with the id
  breaking ties. Which column holds it is T10's.
- Retry rows may now reference blobs, and above 64 MiB many of them. A backup, a restore and an export must carry
  every reachable chunk, in order, with the whole-value hash (T23). The blob sweep must not remove an object that a
  retry names directly or as a chunk, and the check of blob references must count a missing one as damage. A row
  count no longer bounds a page's bytes: a page of 1,000 rows can hold 1,000 large texts, and its memory cost is
  the callers' to watch, since no cap is added.
- Because a failed publication or an unreadable blob is an error, a consumer that reads every retry (recovery,
  `state.get`, export) can now fail on one damaged row. Whether recovery then skips,
  repairs or stops is T12's and T13's decision, and it is never silent.
- T21 can import any 1.0 retry error whole. T12 must call `get_retry` before `put_retry` to keep 1.0's first-wins
  enqueue (the shared round-trip scenario models two enqueue calls with that guard and does not test a production
  caller), and T14 must keep dispatching in candidate order and not due-row order.
- A consumer of decision 9's stream has three things to do that the whole-value reads did not ask of it: hold its output
  as provisional until `read_retry_text` returns, discard it on every error including `Cancelled`, and treat `Resource`
  as a statement about this call's memory and never about the stored text (`Corrupt` is the statement about the text). On
  `Resource` it halves the limit and tries again on the same snapshot and cursor, as the "Recovering from `Resource`"
  bullet of decision 9 states, and an adapter may refuse a limit that another adapter serves.
  The stream has no end-of-row callback: a row ends where the next `begin` is called or the page returns. Its
  cursor is the returned page's `next`, valid only on success. Which consumer policy follows each error is T12's.
- On SQLite a disk fault during the stream ends that snapshot, as it does for the whole-value reads. A consumer that
  sees `Store(Backend)` from `read_retry_text` can retry on a fresh snapshot, and must not read a different cause from
  the text: the texts above are diagnostics, and the same class also carries a sink's own error, which retires nothing.
  How the first consumer reacts is T12's.
- The stream is a port contract with three implementations and a public three-adapter test matrix (four registrations:
  the memory fake in its logical and disk-backed forms, the file reference and SQLite). The plan's "Bounded retry text
  read" lists the historical tests and commands. At that evidence pin no daemon path called the stream, so the evidence is synthetic and
  says nothing about a real diagnostic; the proofs of [#511](https://github.com/yuxhuang/r-orch/issues/511) (an
  unreadable object as an ordinary and as a privileged user) and [#512](https://github.com/yuxhuang/r-orch/issues/512)
  (snapshot admission after a large write) are deferred for this unused producer only and are owed before a runtime
  integration is accepted.
- Every implementor of `ReadSnapshot` must now implement `RetryTextRead`, and a `BlobStore` that implements only the
  three original methods refuses the stream. The first is a source change for any out-of-tree storage adapter; the
  second needs none.
- The chunk path is reference-port behaviour. This decision supplies no measurement above 64 MiB and no runtime
  evidence for any consumer, and it grants no publication or merge authority. The proof it requires is in the
  plan's "T8 consumer contracts (issue 109)".
- The baseline above is `main` at `07b5f967`: it refuses a retry error over 65,536 bytes and has neither variant.
  This change replaces that with the reference behavior of decisions 1 to 4. A reader of `main` before it merges sees
  the baseline, and the spec and the plan state the baseline wherever they state the contract.
- The reference tests do not simulate a SQLite adapter, a daemon consumer, a 1.0 import, a restore that copies files
  or a sweep of the blob store, so none of those is accepted by them. The chunked-text scenario's restore is the
  fixture's lineage switch, and a rolled-back unit's unreferenced bytes are shown to survive the rollback, not to be
  swept. The logical memory fake proves the port's logical rules only; publication and damaged references are proved
  by the file reference and the disk-backed fake, and a one-object row is a hand-made fixture of the documented form,
  because no earlier release wrote one.
- The request-key references have the dispositions of the follow-ups of PR 171 in the spec's request-keys amendment:
  a stored row's epoch is at most `i64::MAX`, the ceiling of `RequestScope::of`; the collection wrapper of the file
  document ignores an unknown field and a row denies one; the persisted check needs the one-hour TTL, so a change of
  `KEY_TTL_MS` migrates or reconciles earlier rows in the same change; and the tie order of rows with an equal expiry
  is a SQLite proof owned by T10 under issue 127. None of these adds a public type or a signature.
- `StoreError` gains a variant and is not `#[non_exhaustive]`, so a consumer that matches it without a wildcard arm
  must handle `Unrepresentable`. The memory fake and the file reference now refuse a `Task` whose times are not the
  canonical millisecond form, so a test that builds one through them uses canonical times: the shared factory's
  timestamp is `2025-01-01T00:00:00.000Z` for that reason, and the `claim_v2` test helper and one SQLite ordering test
  were adapted with it. The mixed-precision SQLite test keeps its deliberately invalid second-precision string, and
  asserts that the reference port refuses it before it shows the native ordering difference. A Run's opaque timestamps
  are not Task times and were not migrated.
- SQLite's variant is wider than the shared rule. Every native `SqliteError::Unrepresentable` that reaches a public
  converter becomes the public variant: also an entity encoding of another family, a message outside the schema's
  bounds on write, a retry diagnostic whose stored document is over its bound, a cursor shape, and the identity of a
  claimed Run (held above; decision 10 adds the guard to the references, for a Run that its operation allocated). The
  memory and file references do not enforce the others, and the shared tests prove parity for the Task and Context rules
  and, by decision 10, the identity of a Run that the allocation made. The retry diagnostic document bound needs no
  refusal on the references: decision 11 keeps R97's whole-text promise by removing it on SQLite, and built that in
  PR #578 (issue 546), so a retry write no longer has that cause.
- Issue 544 tracks duplicate bound constants in `orch-core` and the SQLite codec. Decision 8 now specifies the
  Task refusal order (#545). SQLite meets it by moving validation before the revision increment. Decision 11 keeps
  R97's whole-text promise for retry diagnostics (#546).
- Decision 11 gives up, for a path that R97 itself calls rare: a second table and a migration; the task id repeated in
  every chunk row; two rows for a single-object diagnostic instead of one; a permanent frozen v1 reader (kept in the
  migration's module) for a population that should be empty before activation; and one pass over a project's retry rows
  per sweep, backup or export, which the earlier design did not need. One damaged retry row holds the blob sweep of its
  whole project until it is replaced or removed: that costs disk space and never data. A write of very many chunks holds
  the writer for its inserts (100,000 rows took 0.5 s in the probe).
- Nothing here activates a consumer. The reference tests are the Linux public matrix `permanent_input` of `orch-infra`
  (21 scenarios on each of the three adapters, three fault and reopen tests on each durable adapter, and three ceiling
  tests on each durable adapter, for 75 tests), the private unit tests of `orch-core` and the file reference, and the
  migrated fixtures. The three private memory ceiling tests are in `store::fake::tests`. Test results belong to the
  corresponding review or verification receipt.
- `LeaseWrite` gains a required method, so every implementer must supply it: the memory fake, the file reference and
  SQLite are the three on the base, and a test double that implements the trait must too. This is a change to a trait
  that `docs/TRAITS-FROZEN.md` records, so the change that implements decision 10 updates that file with the method
  and `ClaimedRunOutcome` (the change did: "Added for issue 441 (ADR 0020 decision 10)"). `claim_lease`,
  `renew_lease`, `release_lease` and the reads keep their signatures and their contracts, and an ordinary `create` of a
  Run still leaves the claim tuple absent.
- The file reference's document gains an allocation section. It is serde-defaulted, so a document written before it
  reads as no claims with zero counters, and the section is validated on read like the rest of the document. No SQLite schema changes: the claim tuple columns, their
  `CHECK` and the three unique indexes exist, and the counters are rows of the project counter table.
- A caller that matches `ClaimedRunOutcome` exhaustively handles `Held`, and does not reschedule a stored-data damage
  refusal as it would an input refusal. `Unrepresentable` from this operation or from a later update of a bound Run
  means that the same input can never succeed, as decision 8 says.
- Nothing here activates a consumer or closes issue 441. The daemon continues to use the file backend and `claim_v2`
  continues to use `claim_lease` and an ordinary `create`. The proof that this decision requires is the public matrix
  of the spec's R144 on the three adapters, and a result is a receipt of the PR that carries the change.
- Decision 12 adds a source obligation and no stored format of its own: every implementor of `UnitOfWork` and of
  `ReadSnapshot` must implement the finish traits, every implementor of `Storage` must implement
  `write_daemon_owned` (a test double that wraps a `Storage` forwards it), and a consumer that matches `StoreError`
  without a wildcard must handle `InvalidFinish`. Its ruling of G-1 changes how Entity format v1 reads and writes five
  existing columns, with no schema change. `docs/TRAITS-FROZEN.md` records the signatures in the change that
  implements them.
- The finish is the first writer of `results`, of `runs.model` and `runs.adapter_version`, of the five token columns of
  `runs` and of the totals in `counters`. A backup, an export and `orch db verify` must carry and check them (T22,
  T23), and the importer writes the same totals (T21) and leaves the five columns of an imported run NULL. Under G-1
  Entity format v1 no longer derives the five columns: `orch db verify`, the export and the import preserve each
  independently and impose no sum with `Run.tokens`. An ordinary `delete` of a run removes its usage and leaves its
  result, which stays readable by project and run id (I3), so `orch db verify` must not require that a result row names a
  run and the backup and the export carry such rows; a total is never reduced by a delete.
- A consumer has one rule that storage cannot enforce for it: a unit of work that calls `finish_run` returns the
  error of a failed finish or writes nothing else, and adds the writes of a permanent failure only after `Finished`.
  It claims one lease per run and never writes a finished run back to an unfinished status. It builds the outcome of a
  replayed finish from the stored run where the spool record has no `error`, `error_kind` or `Run.tokens` (and
  rebuilds no error text that was never stored). It submits each finish through the write entry with an evidence that it
  authors against the producer's finish, in which "no effect" covers the whole unit, cascades included. For a finish that
  the request permanently refuses, or that answers `UnknownRun` or `NotTheClaim`, it closes the run by one more unit
  through the same entry and removes the file only after that unit commits, writing the run's task and agent only when the
  stored task is in progress and the agent's current task names it; for `EarlierLineage` it removes the file only
  on proof of the restore's footprint, before and above any generic removal at a start, and otherwise keeps it with no row
  changed; it handles every `Err(Backend)` alike, keeps the file for a paced retry inside one budget that it owns, and holds
  claims back only while a finish waits within that budget, or until the answer of a submission admitted within it. It never loops on a damaged state as an ordinary finish.
- The contract gives up a durable record of which lineage claimed a finished run, and a result longer than 65,536
  bytes in 1.1 (G-2, option A), an exception to R97's promise that a text over 64 KiB is stored whole, recorded in R97
  and R129 for result summaries alone. It also gives up the result, usage, totals and rotation of a run that the closure
  ends, and no value is made up for them (O-3).
- The write entry gives the finish a write that no request deadline withdraws, and a settlement of an unknown commit
  that the adapter owns. It gives up throughput during a rare fault: while an unknown commit is read back, every lane
  waits, for at most 60 s, and a read pool that stays saturated for that long fails the writer and needs a restart. The
  one change to a landed component is the writer's registration of every unknown outcome. While the entry runs, and
  while its retries last, it holds the writer as any retained operation does (R128), so a request of another lane waits
  and may meet its own deadline.
- The ownership test narrows the closure and R41 against 1.0. A run that is not owned while its task is still in progress
  (the agent missing, cleared or reassigned) is ended, and its task stays in progress with no run and no lease naming it,
  as does the task after an absent run; a start inherits this because R41's judgement and the closure are one function.
  T13 with R41 owns what ends that state and proving it, and T22 whether `orch db verify` reports it. 1.0 also ended it on
  a tick (`reconcile_orphaned_tasks` wrote `failed`, with no ownership test, and sent a `remote-ctl:` task to the mirror
  quarantine path); whether 1.1 keeps a tick rule, its status and its ownership test are T13's with T14's to settle and
  prove, and this decision grants no sweep authority. A stop while a run is `preparing` and its agent does not yet name the
  task is the same state if `Agent.current_task` is written after R35's commit, and an owned run (its task cancelled and its
  agent idled by the closure's owned case) if it is written inside it; which order holds is undecided and T13 pins and
  proves it, with the seeded snapshots in which the agent has no current task or names another task kept apart from the
  crash, since those preserve the task, its retry row and the agent under either order. 1.0 is no source for the order: a
  local 1.0 run had no running entry while `preparing` (the pid-zero entry is the remote branch's) and was ended alone. Whether a remote run
  reaches the function is unverified, and no ownership of a remote run is assumed.

## Amendment for T17 optional filters

On 2026-12-23 (01:55:50 UTC), the owner approved E454 with “T17 - yes to both”.
The AP1 approval covers three optional fields on existing storage filter variants for
inactive protocol 3. The separate AP4 approval covers R51's write outcome rule.
Protocol 2, activation, cursor limits, storage formats and any further port
field, method or type fall outside the approval.

The port adds `Runs.finished_since` as an optional pair of captured signed UTC
milliseconds and the original unsigned interval in milliseconds. With the field
present, apply the existing native UTC projection to finish times. Keep runs
with absent or unprojectable finish times, or a projected finish at or above
`as_of_ms.saturating_sub(min(since_ms, i64::MAX) as i64)`. Combine it with any
task and agent filters. Use this projection only for the new v3 run predicate.

`Messages.participant` matches the exact sender or recipient, including on
addressed broadcasts. A message without a recipient matches only its sender.
Return a self-addressed message once. Reject a filter with both `recipient`
and `participant` as `InvalidPage` before reading.

`Context.live_at` is the captured time formatted as a UTC string. Apply
Decision 1's inbox comparison to the stored expiry text. An absent expiry or
one lexically greater than or equal to the captured string is live. Imported
expiry text is compared verbatim. The inbox keeps its existing
`PendingMessages` predicate.

Apply the predicates in the snapshot before counting and cutting the page, on
SQLite, the file reference and the in-memory fake. Preserve the encodings and
behavior of all three filters when the new fields are omitted. See the [ADR
0024 amendment](0024-non-task-cursors.md#amendment-for-t17-filter-and-time-binding)
for continuation binding.
