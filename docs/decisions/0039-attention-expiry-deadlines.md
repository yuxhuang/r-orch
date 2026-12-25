# 0039. Store separate deadlines for attention expiry queues

- Status: accepted for the inactive due-time adapter
- Date: 2026-12-25

## Context

T15 needs to resume due work after restart (R43) and expire resolved attention items under their
retention policy (R84). Every expiry pass acts on one queue. A shared deadline would let a pass
for one queue postpone another queue's work.

## Decision

Store the daemon-wide deadline under `maintenance/attention.expire` and each named queue's deadline
under `maintenance/attention.expire/project/<project>` in `daemon_config`. An empty caller project
selects the daemon-wide key. Load, save and unknown-commit reconciliation select the same key.
The [SQLite storage spec](../specs/2026-11-20-sqlite-storage.md#schema-for-11) records the stored forms.

Under E563, settle one bounded deletion in the shared evaluator before the driver attempts a
separate deadline save. The pass deletes at most 1,000 rows from the selected queue in numeric ID
order, with resolution times strictly before its retention cutoff. A full batch is due again
at completion. A shorter batch, including an empty pass, is due 24 hours after completion.
The driver advances its deadline only on confirmation, and requires no save when the proposed
deadline already matches the confirmed one.

## Consequences

A stop before the save or a save that rolls back can leave committed deletions and the old
deadline. On reopen that deadline permits another bounded pass against the rows still eligible.
Rows already deleted are absent, and the cutoff boundary, unresolved rows and other queues are
outside the deletion. A successful replay saves the deadline computed from that pass.

The existing STRICT table admits both key forms without a migration. The default handler leaves
attention expiry unwired. Installed timer composition, binding the due store and evaluator to
the same queue, retention injection and production deadline saving remain first-use work.
