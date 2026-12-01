# Native binding extraction plan

Status: native inactive foundation; live peer integration remains held.

1. Extract `ExecutionIdentity`, `PeerTransition`, all three `PeerAction` variants,
   `PeerAuthority`, `PeerLink` and `PeerChallenge` with restart declarations once.
   Include core elapsed origin/sample/guard and infra `SuspendElapsed` for consumers.
2. Extract strict peer codec and exact native binding SQL. Preserve legacy bytes,
   one-use challenge consumption, owner/link invalidation and elapsed rechecks.
3. Verify each mismatch and replay independently, plus reserve/reopen/reattach/renew,
   rollback/unknown receipts, terminal races, owner loss and clock failure. Run the
   restart and elapsed regressions and development fast in isolated Linux storage.
4. Publish a normal draft and exact frozen export inventory. Obtain independent code
   and security reviews and actual-merge Linux CI before landing. Any changed head
   needs delta review and fresh CI; main-only movement needs refreshed merge CI.
5. The peer producer consumes these exports for correlated Submit/Submitted, Attach,
   current live custody, complete discovery and invalidation. Reservation separately
   owns its declarations and finish-consuming close method. Neither is activated here.

No private aggregate history, new dependency, private FULL, merge or hold release.
Preserve C3, full-set refusal, Bound/Local consistency, original unknown-state/event reds,
closure/revocation findings, physical suspend/second-host and T23/AP14 restore obligations.
See the [spec](../specs/2026-11-30-native-peer-binding.md).
