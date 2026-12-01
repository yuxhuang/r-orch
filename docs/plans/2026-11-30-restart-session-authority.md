# Restart foundation implementation plan

Status: inactive extraction; qualification is recorded in the PR and private receipt.

1. Verify the public finish commit and donor bundle; inspect actual imports. Use an
   independent main branch because restart does not import finish. Extract only the
   enumerated clock, lease, migration and storage hunks, preserving known-commit activation.
2. Add migration 008, typed fail-closed lease defaults, exact conditional SQL bindings,
   held-owner startup and terminal elapsed observations. Keep reservation declarations
   and all runtime/transport wiring outside this slice.
3. Preserve migration/reopen/process-exit, lock/session, local identity and peer challenge
   tests. Adapt the donor's private commit-control fixture to the existing instance-local
   writer hooks used by retained-write tests. Exercise both real commit and rollback
   with an unknown receipt; never substitute row discovery for authority.
4. Run focused Linux tests, development fast and formatting. Record failures and fixes.
   Keep the change below 5,000 lines or split at a compiling interface.
5. Freeze a normal draft with public base/head/tree and export contracts. Independent
   code/security review and successful actual-merge Linux check/test precede landing.
   Finish lands before restart; reservation consumes both verified foundations.

The [spec](../specs/2026-11-30-restart-session-authority.md) defines the behavior.
No private aggregate history, new dependency, FULL acceptance, merge or activation.
Retain prior reds and all physical suspend, second-host, custody and restore holds.
