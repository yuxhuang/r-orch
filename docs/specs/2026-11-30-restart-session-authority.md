# Restart session authority

Status: inactive storage foundation; runtime activation remains held.

SQLite issues a new daemon incarnation under the existing exclusive data-directory
owner. Migration 008 adds daemon-wide session history and a current-head row, plus
project-scoped restart bindings. The writer compares the prior head before issuing
a new random identity and increasing sequence. Restart sessions, cursor generations
and restore lineages remain distinct.

The lease port exposes typed sessions, execution identities and bindings. Its default
restart methods refuse, so file and memory adapters cannot manufacture authority.
SQLite burns startup admission once per held DataDir ownership, including rollback
and unknown outcomes. Release and reacquire the owner before another startup attempt.

A newly issued session may bind execution in its original transaction. Later units
require the exact current session activated by a known successful commit. The retained
receipt waiter publishes activation even if its waiting caller disappears. Discovery
of a committed row after an unknown outcome does not activate it.

Reserve the original execution identity with the exact project, task, agent, run,
lineage, epoch and expiry lease. Reattachment requires the immediate predecessor and
current incarnation, atomically consumes the prior binding and renews the lease.
Missing/changed evidence, stale lineage, replay and skipped incarnations refuse
without partial writes. Renewal keeps the original identity. No operation signals a
process or supplies an expiry-based holder self-deadline.

Local execution evidence comprises Linux boot UUID, PID and process start ticks.
Read the kernel at mutation time and refuse absent, dead, zombie or reused processes.
The future runtime must additionally bind this observation to its owned child.

Linux elapsed observation reads `/proc/uptime`, which includes suspend, using integer
centisecond parsing and boot UUID checks before and after the read. Its origin contains
the storage-issued session. `ElapsedGuard` stops permanently on origin mismatch,
regression or explicit failure. Equal samples are valid. `RestartElapsed` construction
requires the backend's known-active current session. UTC lease timestamps are separate.

Verification covers migration 007 to 008 and late-ledger rollback, reopen, exact binding,
owner reuse, unknown startup, original-unit binding, predecessor replay, Linux identity
and terminal elapsed observations. The synthetic process-exit tests use private paths
and the test executable; they are not physical suspend or second-host proof.

The file daemon remains active. Engine wiring, custody, transport, reservation,
full-set discovery refusal, Bound/Local consistency, restore/T23/AP14, physical Linux
suspend, second host and activation retain their existing owners and holds. C3 retains
tombstones and requires query-plan/history assessment before long-lived activation.
